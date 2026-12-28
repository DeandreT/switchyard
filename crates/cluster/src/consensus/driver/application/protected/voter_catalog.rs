//! Private, non-serving qualification. Catalog-only inspection is separate
//! from stopped acceptance and never a fallback.

use super::super::{ApplicationError, ApplicationLimits, stopped_queue};
use super::{ConsensusIdentity, Path, scope_id};
use crate::consensus::RetainedLogLimits;
use domain_scalars::{codec, head, indexed, keys};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, UserValue};
use storage::encryption::{
    Error, RotationOperations,
    catalog::{
        GroupIndexSecret,
        voter::{Catalog, Image, Log},
    },
};
use storage::{Key, Value, consensus_codec as raft, journal_codec as journal};

mod genesis;

fn native_size(space: &Keyspace, key: &[u8]) -> Result<usize, Error> {
    space
        .size_of(key)
        .map_err(|_| Error::Corrupt)?
        .map(|len| len as usize)
        .ok_or(Error::Corrupt)
}

fn fetch(space: &Keyspace, key: &[u8], size: usize) -> Result<UserValue, Error> {
    #[cfg(test)]
    tests::FETCHES.with(|count| count.set(count.get() + 1));
    space
        .get(key)
        .map_err(|_| Error::Corrupt)?
        .filter(|value| value.len() == size)
        .ok_or(Error::Corrupt)
}

fn inspect(
    path: &Path,
    expected: &ConsensusIdentity,
    local: u64,
    operations: &dyn RotationOperations,
    active: u64,
    index: &GroupIndexSecret,
) -> Result<Catalog, Error> {
    if !expected.contains(local) {
        return Err(Error::Address);
    }
    let group = expected.fingerprint();
    let (_db, image) = enumerate(path, Inspection::CatalogOnly)?;
    image.verify(
        expected.namespace(),
        group,
        scope_id(&group, local),
        operations,
        active,
        index,
    )
}

enum Inspection {
    CatalogOnly,
    Stopped,
}

fn enumerate(path: &Path, mode: Inspection) -> Result<(Database, Image), Error> {
    // Pinned Fjall's recover never initializes a directory. Return its native
    // lock to the owner together with this exact bounded image.
    let refused = |_: fjall::Error| Error::Corrupt;
    let db = Database::recover(Database::builder(path).into_config()).map_err(refused)?;
    let image = read_locked(&db, mode)?;
    Ok((db, image))
}

fn read_locked(db: &Database, mode: Inspection) -> Result<Image, Error> {
    let refused = |_: fjall::Error| Error::Corrupt;
    let names = db.list_keyspace_names();
    if names.len() != 2
        || !["meta", "records"]
            .iter()
            .all(|name| names.iter().any(|n| n.as_bytes() == name.as_bytes()))
    {
        return Err(Error::Corrupt);
    }
    // Only look up existing names under exclusion: keyspace() can create.
    let existing = |name| {
        db.keyspace(name, KeyspaceCreateOptions::default)
            .map_err(refused)
    };
    let meta = existing("meta")?;
    let records = existing("records")?;
    let mut rows = meta.iter();
    let mut next = || rows.next().ok_or(Error::Corrupt)?.key().map_err(refused);
    let marker = next()?;
    let key = next()?;
    if rows.next().is_some() {
        return Err(Error::Corrupt);
    }
    // Guard::into_inner can load external blobs. Under exclusive custody
    // size_of and get see the same logical row as the key-only cursor.
    let profile_len = native_size(&meta, &marker)?;
    let control_len = native_size(&meta, &key)?;
    Image::preflight_meta([(&marker, profile_len), (&key, control_len)])?;
    let profile = fetch(&meta, &marker, profile_len)?;
    let control = fetch(&meta, &key, control_len)?;
    let meta_rows: [(&[u8], &[u8]); 2] = [(&marker, &profile), (&key, &control)];
    let mut image = match mode {
        Inspection::CatalogOnly => Image::new(meta_rows)?,
        Inspection::Stopped => Image::stopped(meta_rows)?,
    };
    // Preflight every row, including reserved families, in native order.
    for row in records.iter() {
        let key = row.key().map_err(refused)?;
        let len = native_size(&records, &key)?;
        image.preflight_record(&key, len)?;
        let frame = fetch(&records, &key, len)?;
        image = image.record(&key, &frame)?;
    }
    Ok(image)
}

struct Stopped<'a> {
    expected: &'a ConsensusIdentity,
    local: u64,
    operations: &'a dyn RotationOperations,
    active: u64,
    index: &'a GroupIndexSecret,
    limits: ApplicationLimits,
    retained: RetainedLogLimits,
}

impl Stopped<'_> {
    fn accept(&self, path: &Path) -> Result<(), ApplicationError> {
        if !self.expected.contains(self.local) {
            return Err(ApplicationError::Corrupt("foreign voter"));
        }
        let (_db, image) = enumerate(path, Inspection::Stopped).map_err(physical)?;
        self.validate(path, image)
    }

    fn validate(&self, path: &Path, image: Image) -> Result<(), ApplicationError> {
        let Self {
            expected,
            local,
            operations,
            active,
            index,
            limits,
            retained,
        } = *self;
        let group = expected.fingerprint();
        let (catalog, logs) = image
            .authenticate(
                expected.namespace(),
                group,
                scope_id(&group, local),
                operations,
                active,
                index,
            )
            .map_err(physical)?;
        let rows = logical(&catalog, logs).map_err(physical)?;
        let result = stopped_queue::validate_rows(&rows, expected, local, limits, retained);
        tests::stopped::check_exclusion(path);
        result
    }
}

fn physical(_: Error) -> ApplicationError {
    ApplicationError::Corrupt("sealed voter image")
}

// Canonical codecs are bijective over the accepted profile. Preserve explicit
// zero counters and absence separately, and emit only observed log members.
fn logical(catalog: &Catalog, logs: Vec<Log>) -> Result<Vec<(Key, Value)>, Error> {
    let ns = catalog.namespace();
    let mut rows = vec![(
        keys::clock(),
        codec::encode(&catalog.clock()).map_err(|_| Error::Corrupt)?,
    )];
    for (owner, pair) in catalog.queues() {
        let head = head::Record {
            generation: pair.generation,
            kind: head::Kind::Queue,
            retired: false,
        };
        rows.push((
            keys::entity_metadata(ns, owner),
            codec::encode(&head).map_err(|_| Error::Corrupt)?,
        ));
        let shadow = owner.dead_letter_queue().map_err(|_| Error::Address)?;
        for (target, config, counters) in [
            (owner, pair.config, pair.counters),
            (
                &shadow,
                pair.config.dead_letter_shadow(),
                pair.shadow_counters,
            ),
        ] {
            rows.push((
                keys::queue_config(ns, target),
                codec::queue::encode_endpoint(target, &config).map_err(|_| Error::Corrupt)?,
            ));
            if let Some(value) = counters {
                rows.push((
                    keys::queue_counters(ns, target),
                    codec::encode(&value).map_err(|_| Error::Corrupt)?,
                ));
            }
        }
    }
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    for log in logs {
        rows.push(match log {
            Log::JournalRoot(v) => {
                let (key, bytes) = journal::root(v);
                (key, bytes.to_vec())
            }
            Log::Frontier(i) => (
                journal::metadata_key(journal::FRONTIER_TAG),
                journal::encode_frontier(i),
            ),
            Log::Original(i, bytes) => (
                journal::entry_key(i),
                journal::encode_entry(i, &bytes).map_err(|_| Error::Corrupt)?,
            ),
            Log::Owner(v) => (indexed::owner_key(), indexed::encode_owner_version(v)),
            Log::Checkpoint(c) => (indexed::checkpoint_key(), indexed::encode_checkpoint(c)),
            Log::Replica(root) => (
                raft::key(raft::ROOT),
                raft::encode_root(&root).map_err(|_| Error::Corrupt)?,
            ),
            Log::HardState(hs) => (
                raft::key(raft::HARD_STATE),
                raft::encode_hard_state(&hs).map_err(|_| Error::Corrupt)?,
            ),
            Log::Entry(entry) => (
                raft::entry_key(entry.index),
                raft::encode_entry(&entry).map_err(|_| Error::Corrupt)?,
            ),
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests;
