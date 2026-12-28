//! Bounded ciphertext and fixed genesis. Cluster owns the directory, checks voter
//! membership and derives the physical ID from the expected consensus identity.
//! These facts say nothing about log validity or whether a store can open.

use super::{
    BTreeMap, CLOCK, EntityPath, Error, Facts, GroupIndexSecret, INDEX_EPOCH, Intent,
    NamespaceName, Record, RotationOperations, Scope, Timestamp, canonical_clock, group,
};
use crate::{
    durable::FORMAT_VERSION_KEY,
    encryption::{
        MAX_KEY, OVERHEAD,
        namespace::{
            BATCH_BYTES, CONTROL, Inventory,
            catalog::{MAX_QUEUES, MAX_SCALAR, binding, location},
        },
        open_value,
    },
};
use domain_scalars::{QueueConfig, QueueCounters, keys::TAG_ENTITY_METADATA};
mod genesis;
mod log;
pub use genesis::{Genesis, Placement};
pub use log::Log;

use super::VOTER_PROFILE as PROFILE;
const MAX_RECORDS: usize = 2 + MAX_QUEUES * 5;

/// One ordered image, consumed on refusal. No key selection, plaintext
/// access, or intermediate facts are available while collecting the rows.
pub struct Image {
    stopped: bool,
    control: Vec<u8>,
    records: Vec<(Vec<u8>, Vec<u8>)>,
    remaining: usize,
}

pub struct Catalog {
    namespace: NamespaceName,
    clock: Timestamp,
    queues: BTreeMap<EntityPath, QueuePair>,
}

pub struct QueuePair {
    pub generation: u64,
    pub config: QueueConfig,
    pub counters: Option<QueueCounters>,
    pub shadow_counters: Option<QueueCounters>,
}

impl Catalog {
    pub fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }

    pub fn clock(&self) -> Timestamp {
        self.clock
    }

    pub fn queues(&self) -> &BTreeMap<EntityPath, QueuePair> {
        &self.queues
    }
}

impl Image {
    /// Check both native keys and reported sizes before fetching either value.
    /// Construction repeats these checks on the actual bytes.
    pub fn preflight_meta(meta: [(&[u8], usize); 2]) -> Result<(), Error> {
        let [(marker, profile_len), (key, control_len)] = meta;
        if marker != FORMAT_VERSION_KEY || profile_len != size_of::<u32>() {
            return Err(Error::EnvelopeVersion);
        }
        if key != CONTROL {
            return Err(Error::Corrupt);
        }
        Inventory::entries_len(control_len)?;
        if marker.len() + profile_len + key.len() + control_len > BATCH_BYTES {
            return Err(Error::Limit);
        }
        Ok(())
    }

    /// The entire metadata keyspace, in native order.
    pub fn new(meta: [(&[u8], &[u8]); 2]) -> Result<Self, Error> {
        let [(marker, profile), (key, control)] = meta;
        Self::preflight_meta([(marker, profile.len()), (key, control.len())])?;
        if profile != PROFILE.to_be_bytes() {
            return Err(Error::EnvelopeVersion);
        }
        Ok(Self {
            stopped: false,
            control: control.to_vec(),
            records: Vec::new(),
            remaining: BATCH_BYTES - marker.len() - profile.len() - key.len() - control.len(),
        })
    }

    /// The same physical budget, with exact log addresses admitted as well.
    pub fn stopped(meta: [(&[u8], &[u8]); 2]) -> Result<Self, Error> {
        Ok(Self {
            stopped: true,
            ..Self::new(meta)?
        })
    }

    /// Check the next native row against this image's remaining budget.
    pub fn preflight_record(&self, key: &[u8], frame_len: usize) -> Result<(), Error> {
        if self.records.len() >= MAX_RECORDS
            || !(1..=MAX_KEY).contains(&key.len())
            || frame_len > self.remaining.saturating_sub(key.len())
        {
            return Err(Error::Limit);
        }
        let range = log::sizes(key, self.stopped)?;
        if !frame_len
            .checked_sub(OVERHEAD)
            .is_some_and(|len| range.contains(&len))
        {
            return Err(Error::Limit);
        }
        if self
            .records
            .last()
            .is_some_and(|(previous, _)| previous.as_slice() >= key)
        {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    pub fn record(mut self, key: &[u8], frame: &[u8]) -> Result<Self, Error> {
        self.preflight_record(key, frame.len())?;
        self.remaining -= key.len() + frame.len();
        self.records.push((key.to_vec(), frame.to_vec()));
        Ok(self)
    }

    pub fn verify(
        self,
        namespace: &NamespaceName,
        fingerprint: [u8; 32],
        voter_id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<Catalog, Error> {
        if self.stopped {
            return Err(Error::Address);
        }
        self.open_image(namespace, fingerprint, voter_id, operations, active, index)
            .map(|(catalog, _)| catalog)
    }

    /// Physical evidence only. Cluster must still validate replica identity,
    /// frontiers, ownership and every original before accepting this image.
    pub fn authenticate(
        self,
        namespace: &NamespaceName,
        fingerprint: [u8; 32],
        voter_id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<(Catalog, Vec<Log>), Error> {
        if !self.stopped {
            return Err(Error::Address);
        }
        let (catalog, logs) =
            self.open_image(namespace, fingerprint, voter_id, operations, active, index)?;
        if !logs.iter().any(|row| matches!(row, Log::Replica(_)))
            || !logs.iter().any(|row| matches!(row, Log::HardState(_)))
        {
            return Err(Error::Corrupt);
        }
        Ok((catalog, logs))
    }

    fn open_image(
        self,
        namespace: &NamespaceName,
        fingerprint: [u8; 32],
        voter_id: [u8; 32],
        operations: &dyn RotationOperations,
        active: u64,
        index: &GroupIndexSecret,
    ) -> Result<(Catalog, Vec<Log>), Error> {
        let common = group(namespace, fingerprint)?.0;
        let mut physical = Scope::new(namespace.as_str().into(), voter_id)?;
        physical.profile = PROFILE;
        let (inventory, _) =
            Inventory::recover(&physical, operations, &self.control, Intent::Resume(active))?;
        let open = |record: Record<'_>, key: &[u8], frame: Vec<u8>| {
            open_value(&physical, record, key, frame, |id| inventory.keys.get(&id))
        };

        // The exact controls bound the only permitted range of ordered rows.
        // Confirm both authorities before opening even the first live head.
        let mut rows = self.records.into_iter();
        let (first, time) = rows.next().ok_or(Error::Corrupt)?;
        let (last, confirmation) = rows.next_back().ok_or(Error::Corrupt)?;
        if first != CLOCK || last != INDEX_EPOCH {
            return Err(Error::Corrupt);
        }
        let clock = canonical_clock(&open(Record::Clock, CLOCK, time)?)?;
        index.verify(&common, &open(Record::Owner, INDEX_EPOCH, confirmation)?)?;

        // Endpoint rows sort before their owner. Authenticate all heads
        // before deriving either endpoint's generation.
        let mut facts = Facts::default();
        let mut endpoints = Vec::new();
        let mut logs = Vec::new();
        for (key, frame) in rows {
            match key.as_slice() {
                [0xf0..=0xf2, ..] if self.stopped => {
                    let value = open(log::record(&key)?, &key, frame)?;
                    logs.push(log::decode(&key, &value)?);
                }
                [TAG_ENTITY_METADATA, ..] => {
                    location(namespace.as_str(), &key)?;
                    facts.observe(&key, &open(Record::Owner, &key, frame)?)?;
                }
                _ => endpoints.push((key, frame)),
            }
        }
        for (key, frame) in endpoints {
            // The scalar allowlist rejects every foreign family, including
            // all F0/F1/F2 rows, regardless of framing or apparent contents.
            let (owner, target) = location(namespace.as_str(), &key)?;
            let generation = facts
                .0
                .get(&owner)
                .and_then(|head| head.generation)
                .ok_or(Error::Corrupt)?;
            let context = binding(&key, owner, target, generation);
            facts.observe(&key, &open(context.record(), &key, frame)?)?;
        }
        let queues = facts
            .0
            .into_iter()
            .map(|(owner, pending)| {
                let queue = pending.checked()?;
                Ok((
                    owner,
                    QueuePair {
                        generation: queue.generation,
                        config: queue.config,
                        counters: pending.counters,
                        shadow_counters: pending.shadow_counters,
                    },
                ))
            })
            .collect::<Result<_, Error>>()?;
        Ok((
            Catalog {
                namespace: namespace.clone(),
                clock,
                queues,
            },
            logs,
        ))
    }
}
