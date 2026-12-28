//! Fresh-only, non-serving qualification under the same custody as inspection.
use super::*;
use std::{fs, path::PathBuf};
use storage::encryption::catalog::voter::{Genesis, Placement};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Failure {
    Refused,
    // Earlier voters may stand. Never retry even if the failed commit
    // appears to have left an empty directory.
    Uncertain(u64),
    PublishedInvalid(u64),
}

struct Destination {
    path: PathBuf,
    db: Database,
    meta: Keyspace,
    records: Keyspace,
}

impl Destination {
    fn reserve(path: PathBuf) -> Result<Self, Failure> {
        // The existence preflight alone cannot reserve a name. Neither an
        // empty directory nor an interrupted Fjall creation is reusable.
        fs::create_dir(&path).map_err(|_| Failure::Refused)?;
        let db = Database::create_new(Database::builder(&path).into_config())
            .map_err(|_| Failure::Refused)?;
        let meta = db
            .keyspace("meta", KeyspaceCreateOptions::default)
            .map_err(|_| Failure::Refused)?;
        let records = db
            .keyspace("records", KeyspaceCreateOptions::default)
            .map_err(|_| Failure::Refused)?;
        Ok(Self {
            path,
            db,
            meta,
            records,
        })
    }

    fn publish(&self, genesis: &Genesis) -> fjall::Result<()> {
        let mut batch = self
            .db
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        for (key, value) in genesis.meta() {
            batch.insert(&self.meta, key.as_slice(), value.as_slice());
        }
        for (key, value) in genesis.records() {
            batch.insert(&self.records, key.as_slice(), value.as_slice());
        }
        batch.commit()
    }
}

pub(super) fn create(
    root: &Path,
    expected: &ConsensusIdentity,
    operations: &dyn RotationOperations,
    active: u64,
    index: &GroupIndexSecret,
) -> Result<(), Failure> {
    // A single trusted canonical parent and validated nonzero, unique IDs
    // make duplicate selections and foreign voters unrepresentable.
    let canonical = root.canonicalize().map_err(|_| Failure::Refused)?;
    if root.as_os_str() != canonical.as_os_str() || !root.is_dir() {
        return Err(Failure::Refused);
    }
    let paths = expected
        .voters()
        .each_ref()
        .map(|v| root.join(format!("voter-{}", v.id)));
    for path in &paths {
        if !matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound) {
            return Err(Failure::Refused);
        }
    }
    let destinations = paths
        .into_iter()
        .map(Destination::reserve)
        .collect::<Result<Vec<_>, _>>()?;
    let placement = Placement {
        cluster: expected.cluster(),
        group: expected.group(),
        namespace: expected.namespace(),
        voters: expected.voters().each_ref().map(|v| (v.id, v.endpoint)),
    };
    let mut prepared = Vec::with_capacity(3);
    for (voter, destination) in expected.voters().iter().zip(&destinations) {
        let reader = Stopped {
            expected,
            local: voter.id,
            operations,
            active,
            index,
            limits: ApplicationLimits::default(),
            retained: RetainedLogLimits::default(),
        };
        let genesis = placement
            .genesis(voter.id, operations, active, index)
            .map_err(|_| Failure::Refused)?;
        let meta = genesis
            .meta()
            .each_ref()
            .map(|(k, v)| (k.as_slice(), v.as_slice()));
        let image = Image::stopped(meta)
            .and_then(|image| {
                genesis
                    .records()
                    .iter()
                    .try_fold(image, |image, (k, v)| image.record(k, v))
            })
            .map_err(|_| Failure::Refused)?;
        reader
            .validate(&destination.path, image)
            .map_err(|_| Failure::Refused)?;
        prepared.push((destination, reader, genesis));
    }

    for (destination, reader, genesis) in &prepared {
        destination
            .publish(genesis)
            .and_then(|()| {
                tests::genesis::acknowledge(
                    reader.local,
                    destinations.iter().map(|d| d.path.as_path()),
                )
            })
            .map_err(|_| Failure::Uncertain(reader.local))?;
    }
    // Inspect the actual persisted members without dropping and reacquiring
    // any lock, including those of already checked voters.
    for (destination, reader, _) in prepared {
        let image = read_locked(&destination.db, Inspection::Stopped)
            .map_err(|_| Failure::PublishedInvalid(reader.local))?;
        reader
            .validate(&destination.path, image)
            .map_err(|_| Failure::PublishedInvalid(reader.local))?;
    }
    Ok(())
}
