//! Semantic checks only. The complete ordered logical image and the independent
//! index confirmation fact must come from the stopped owner. No physical trust,
//! writer, replay position or authority to serve is established here.

use std::{num::NonZeroU64, sync::Arc};

use domain::{
    CommandKind, DurableProposal, DurableProposalAuthority, EntityBindingKind, IndexedWriter,
    NamespaceName, ReplicatedProposal, Timestamp, snapshot_validation::validate_complete_state,
};
use domain_scalars::{
    head::{Kind, decode_live},
    identifier::primary,
    keys::{
        CLOCK, TAG_ENTITY_METADATA, TAG_QUEUE_CONFIG, TAG_QUEUE_COUNTERS, catalog_entity_parts,
    },
};
use storage::{ConsensusBackend, Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

use super::{ApplicationError as Error, ApplicationLimits, composition::error};
use crate::{
    Journal,
    consensus::{ConsensusIdentity, ConsensusStore, EntryKind, RetainedLogLimits, entry_kind},
    journal,
};

#[cfg(test)]
mod tests;

type Row = (Key, Value);

// Opaque identity of the confirmed index, independent of the local voter.
// These are fixture facts, never secret material or a confirmation codec.
#[derive(Clone, PartialEq, Eq)]
struct IndexIdentity {
    version: NonZeroU64,
    id: [u8; 32],
}

#[derive(Clone, PartialEq, Eq)]
struct Confirmation {
    namespace: NamespaceName,
    group: [u8; 32],
    index: IndexIdentity,
}

fn validate(
    rows: &[Row],
    confirmation: Option<&Confirmation>,
    identity: &ConsensusIdentity,
    local: u64,
    index: &IndexIdentity,
    limits: ApplicationLimits,
    retained: RetainedLogLimits,
) -> Result<(), Error> {
    check_image(rows, identity.namespace(), limits)?;
    let fact = confirmation.ok_or(Error::Corrupt("missing index confirmation"))?;
    if &fact.namespace != identity.namespace()
        || fact.group != identity.fingerprint()
        || &fact.index != index
    {
        return Err(Error::Corrupt("foreign group or index confirmation"));
    }

    let catalog = &rows[..rows.partition_point(|(k, _)| k[0] < 0xf0)];
    let clock = validate_complete_state(catalog)
        .map_err(|err| Error::Validation(err.to_string()))?
        .catalog()
        .clock()
        .ok_or(Error::Corrupt("missing Clock"))?;

    // Keep the bootstrap Clock outside ordinary empty-store admission. The
    // complete catalog above and the zero-applied rule below own that check.
    let f0 = Family::new(rows, 0xf0);
    let f1 = Family::new(rows, 0xf1);
    let version = IndexedWriter::persisted_owner_version(&f1)?;
    if version.is_some_and(|v| v != 1) {
        return Err(Error::Corrupt("unsupported indexed owner"));
    }
    let writer = IndexedWriter::open(f1)?;
    let applied = writer.applied_index()?;
    if applied == 0 && (version.is_some() || catalog.len() != 1 || clock != Timestamp::UNIX_EPOCH) {
        return Err(Error::Corrupt("populated zero-applied image"));
    }
    let journal = Journal::open(f0.clone())?;
    if journal.snapshot_anchor()?.is_some() {
        return Err(Error::Corrupt("anchored journal"));
    }
    let appended = journal.last_appended_index()?;
    let committed = journal.committed_index()?;
    if applied > committed || committed > appended {
        return Err(Error::Corrupt("journal and indexed frontiers out of order"));
    }

    // ConsensusStore checks the replica root, HardState, contiguous log and
    // canonical originals (including placement) through the last retained row.
    let store = ConsensusStore::open(
        Raft(Family::new(rows, 0xf2)),
        identity.clone(),
        local,
        retained,
    )?;
    let commit = store.hard_state()?.commit;
    let mut ordinal = 0;
    let mut latest_time = Timestamp::UNIX_EPOCH;
    for position in 1..=store.last_index()? {
        let entry = store
            .read_entries(position, 1)?
            .pop()
            .ok_or(Error::Corrupt("missing F2 entry"))?;
        if entry_kind(&entry) == EntryKind::Blank {
            continue;
        }
        let proposal = queue_original(&entry.data)?;
        if position > commit {
            continue;
        }
        ordinal += 1;
        if ordinal <= appended {
            let key = journal::entry_key(ordinal);
            let raw = f0.get(&key)?.ok_or(Error::Corrupt("missing F0 entry"))?;
            if journal::decode_entry(&key, &raw)?.payload() != entry.data.as_ref() {
                return Err(Error::Corrupt("F0 differs from committed F2 original"));
            }
        }
        if ordinal <= applied {
            latest_time = latest_time.max(proposal.command().issued_at);
            if ordinal == applied {
                writer.verify_latest_applied(&proposal)?;
            }
        }
    }
    if appended > ordinal {
        return Err(Error::Corrupt("F0 exceeds committed proposal count"));
    }
    if clock > latest_time {
        return Err(Error::Corrupt("Clock exceeds applied original times"));
    }
    Ok(())
}

fn check_image(
    rows: &[Row],
    namespace: &NamespaceName,
    limits: ApplicationLimits,
) -> Result<(), Error> {
    if rows.len() > limits.max_rows {
        return Err(Error::Limits);
    }
    let mut remaining = limits.max_image_bytes;
    for (i, (key, value)) in rows.iter().enumerate() {
        if key.len() > limits.max_key_bytes || value.len() > limits.max_value_bytes {
            return Err(Error::Limits);
        }
        remaining = remaining
            .checked_sub(key.len())
            .and_then(|n| n.checked_sub(value.len()))
            .ok_or(Error::Limits)?;
        if i > 0 && rows[i - 1].0 >= *key {
            return Err(Error::Corrupt("duplicate or unordered row"));
        }
        match key.first().copied() {
            Some(0) if key == CLOCK => {}
            Some(TAG_QUEUE_CONFIG | TAG_QUEUE_COUNTERS | TAG_ENTITY_METADATA) => {
                let (ns, _) =
                    catalog_entity_parts(key).ok_or(Error::Corrupt("invalid queue key"))?;
                if &ns != namespace {
                    return Err(Error::Corrupt("foreign queue namespace"));
                }
                // Ordinary snapshot validation also admits retired owners.
                if key[0] == TAG_ENTITY_METADATA && decode_live(value, Kind::Queue).is_err() {
                    return Err(Error::Corrupt("expected live queue head"));
                }
            }
            Some(0xf0) => journal::validate_snapshot_namespace(key)?,
            // The two openers inspect their entire tags, including foreign keys.
            Some(0xf1 | 0xf2) => {}
            _ => return Err(Error::Corrupt("unowned stopped image row")),
        }
    }
    Ok(())
}

fn queue_original(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let ReplicatedProposal::Command(proposal) = ReplicatedProposal::decode(bytes)? else {
        return Err(Error::InvalidProposal);
    };
    let command = proposal.command();
    if !primary(&command.entity) {
        return Err(Error::InvalidProposal);
    }
    match (&command.kind, proposal.authority()) {
        (
            CommandKind::CreateQueue { .. } | CommandKind::UpdateQueue { .. },
            DurableProposalAuthority::Unbound,
        ) => {}
        // Never compare to or recapture the current generation. Stale originals
        // must reach deterministic refusal at apply with their original digest.
        (CommandKind::UpdateQueue { .. }, DurableProposalAuthority::Bound(binding))
            if binding.kind() == EntityBindingKind::Queue
                && binding.owner() == &command.entity
                && binding.target() == &command.entity
                && binding.namespace() == &command.namespace
                && binding.generation() != 0 => {}
        _ => return Err(Error::InvalidProposal),
    }
    Ok(proposal)
}

#[derive(Clone)]
struct Family(Arc<[Row]>);

impl Family {
    fn new(rows: &[Row], tag: u8) -> Self {
        let first = rows.partition_point(|(k, _)| k[0] < tag);
        let end = rows.partition_point(|(k, _)| k[0] <= tag);
        Self(Arc::from(&rows[first..end]))
    }
}

impl StateStore for Family {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        Ok(self
            .0
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()
            .map(|i| self.0[i].1.clone()))
    }
    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        let first = self
            .0
            .partition_point(|(k, _)| k.as_slice() < prefix.max(start));
        Ok(self.0[first..]
            .iter()
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit)
            .cloned()
            .collect())
    }
    fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
        Err(error("immutable stopped family"))
    }
    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(error("no family snapshot"))
    }
}

struct Raft(Family);

impl ConsensusBackend for Raft {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.0.get(key)
    }
    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        self.0.scan_from(prefix, start, limit)
    }
    fn apply(&mut self, _: WriteBatch) -> Result<(), StorageError> {
        Err(error("immutable stopped Raft family"))
    }
}
