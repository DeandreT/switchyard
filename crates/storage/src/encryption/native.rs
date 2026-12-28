use std::{fs, path::Path};

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};

use super::{Error, MAX_EPOCHS, Scope};
use crate::{
    Key, Mutation, StorageError, Value, WriteBatch,
    durable::{
        FORMAT_VERSION_KEY, META_KEYSPACE, RECORDS_KEYSPACE, require_format,
        require_known_inventory,
    },
};

fn backend(operation: &'static str, error: &dyn std::error::Error) -> StorageError {
    StorageError::Backend {
        operation,
        detail: error.to_string(),
    }
}

fn entry(guard: fjall::Guard) -> Result<(Key, Value), StorageError> {
    let (key, value) = guard
        .into_inner()
        .map_err(|err| backend("read a scanned record", &err))?;
    Ok((key.to_vec(), value.to_vec()))
}

// Keep the directory lock and both keyspaces together for the fixture's
// lifetime. No Clone, StateStore, or access to the underlying handles.
pub(super) struct ProtectedNative {
    database: Database,
    records: Keyspace,
    meta: Keyspace,
}

impl ProtectedNative {
    pub(super) fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.records
            .get(key)
            .map(|value| value.map(|bytes| bytes.to_vec()))
            .map_err(|err| backend("read a record", &err))
    }

    pub(super) fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let mut rows = Vec::new();
        let first = prefix.max(start).to_vec();
        for guard in self.records.range(first..).take(limit) {
            let row = entry(guard)?;
            if !row.0.starts_with(prefix) {
                break;
            }
            rows.push(row);
        }
        Ok(rows)
    }

    pub(super) fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        self.records
            .prefix(prefix)
            .take(limit)
            .map(|guard| {
                guard
                    .key()
                    .map(|key| key.to_vec())
                    .map_err(|err| backend("read a record key", &err))
            })
            .collect()
    }

    pub(super) fn apply(&self, records: WriteBatch) -> Result<(), StorageError> {
        self.commit(WriteBatch::default(), records, "commit a batch")
    }

    #[cfg(any(test, feature = "namespace-catalog-fixture"))]
    pub(super) fn namespace_control(&self, address: &[u8]) -> Result<fjall::UserValue, Error> {
        // Recovery already checked the marker. Require exactly one other
        // entry, without going through the legacy epoch enumeration limit.
        let mut entries = self.meta.iter().map(|guard| {
            guard
                .into_inner()
                .map_err(|err| backend("read namespace metadata", &err))
        });
        let (marker, _) = entries.next().transpose()?.ok_or(Error::Corrupt)?;
        let (key, value) = entries.next().transpose()?.ok_or(Error::Corrupt)?;
        if &marker[..] != FORMAT_VERSION_KEY
            || &key[..] != address
            || entries.next().transpose()?.is_some()
        {
            return Err(Error::Corrupt);
        }
        Ok(value)
    }

    #[cfg(any(test, feature = "namespace-catalog-fixture"))]
    pub(super) fn namespace_catalog(&self, key: &[u8]) -> Result<Option<fjall::UserValue>, Error> {
        self.records
            .get(key)
            .map_err(|err| backend("read namespace owner", &err).into())
    }

    #[cfg(any(test, feature = "namespace-catalog-fixture"))]
    pub(super) fn namespace_page(
        &self,
        start: Key,
        limit: usize,
    ) -> impl Iterator<Item = Result<fjall::KvPair, Error>> {
        self.records.range(start..).take(limit).map(|guard| {
            guard
                .into_inner()
                .map_err(|err| backend("read namespace record", &err).into())
        })
    }

    pub(super) fn require_empty_fixture(&self) -> Result<(), Error> {
        if !self.fixture_inventory()?.is_empty() || self.records.iter().next().is_some() {
            return Err(Error::NotFresh);
        }
        Ok(())
    }

    pub(super) fn create(path: &Path, scope: &Scope) -> Result<Self, Error> {
        match fs::read_dir(path) {
            Ok(mut entries) => {
                if entries.next().is_some() {
                    return Err(Error::NotFresh);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(backend("inspect fixture directory", &err).into()),
        }
        let database = Database::builder(path)
            .open()
            .map_err(|error| backend("open the store directory", &error))?;
        let names = database.list_keyspace_names();
        if !names.is_empty() {
            require_known_inventory(&names)?;
        }
        let native = Self::open_keyspaces(database)?;
        native.initialize_marker(scope)?;
        native.verify_creation(scope)?;
        Ok(native)
    }

    pub(super) fn recover(path: &Path, scope: &Scope) -> Result<Self, Error> {
        // The pinned recover path never creates a database. Under the lock,
        // exact inventory makes both subsequent keyspace lookups noncreating.
        let database = Database::recover(Database::builder(path).into_config())
            .map_err(|err| backend("recover an existing store directory", &err))?;
        require_known_inventory(&database.list_keyspace_names())?;
        let native = Self::open_keyspaces(database)?;
        let marker = native
            .meta
            .get(FORMAT_VERSION_KEY)
            .map_err(|err| backend("read fixture format", &err))?
            .ok_or(Error::Corrupt)?;
        require_format(&marker, scope.profile)?;
        Ok(native)
    }

    fn open_keyspaces(database: Database) -> Result<Self, StorageError> {
        let meta = database
            .keyspace(META_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|error| backend("open the metadata keyspace", &error))?;
        let records = database
            .keyspace(RECORDS_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|error| backend("open the record keyspace", &error))?;
        Ok(Self {
            database,
            records,
            meta,
        })
    }

    fn initialize_marker(&self, scope: &Scope) -> Result<(), StorageError> {
        if let Some(marker) = self
            .meta
            .get(FORMAT_VERSION_KEY)
            .map_err(|err| backend("read the store format version", &err))?
        {
            return require_format(&marker, scope.profile);
        }
        if self.meta.iter().next().map(entry).transpose()?.is_some()
            || self.records.iter().next().map(entry).transpose()?.is_some()
        {
            return Err(StorageError::CorruptMetadata {
                detail: "unversioned store contains existing records or metadata".into(),
            });
        }
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(
            &self.meta,
            FORMAT_VERSION_KEY,
            scope.profile.to_be_bytes().to_vec(),
        );
        batch
            .commit()
            .map_err(|err| backend("stamp the store format version", &err))
    }

    // Only fresh creation requires a marker-only snapshot. Recovered stores
    // also contain the caller's protected inventory.
    fn verify_creation(&self, scope: &Scope) -> Result<(), StorageError> {
        require_known_inventory(&self.database.list_keyspace_names())?;
        let meta = self
            .database
            .keyspace(META_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|err| backend("inspect the metadata keyspace", &err))?;
        let records = self
            .database
            .keyspace(RECORDS_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|err| backend("inspect the record keyspace", &err))?;
        if meta.id() != self.meta.id() || records.id() != self.records.id() {
            return Err(StorageError::CorruptMetadata {
                detail:
                    "snapshot provenance requires the original meta and records keyspace handles"
                        .into(),
            });
        }
        let snapshot = self.database.snapshot();
        let mut metadata = snapshot.iter(&self.meta);
        let (key, marker) = metadata.next().map(entry).transpose()?.ok_or_else(|| {
            StorageError::CorruptMetadata {
                detail: "snapshot provenance requires the format version marker".into(),
            }
        })?;
        if key.as_slice() != FORMAT_VERSION_KEY || metadata.next().map(entry).transpose()?.is_some()
        {
            return Err(StorageError::CorruptMetadata {
                detail: "snapshot provenance requires only the format version marker".into(),
            });
        }
        require_format(&marker, scope.profile)
    }

    pub(super) fn fixture_inventory(&self) -> Result<Vec<(Key, Value)>, Error> {
        self.meta
            .iter()
            .take(MAX_EPOCHS + 3)
            .map(|guard| entry(guard).map_err(Error::from))
            .filter(|row| !matches!(row, Ok((key, _)) if key.as_slice() == FORMAT_VERSION_KEY))
            .collect()
    }

    pub(super) fn persist_fixture_key(&self, key: Key, wrapped: Value) -> Result<(), Error> {
        self.publish_fixture(
            WriteBatch::default().put(key, wrapped),
            WriteBatch::default(),
        )
    }

    pub(super) fn publish_fixture(
        &self,
        metadata: WriteBatch,
        records: WriteBatch,
    ) -> Result<(), Error> {
        self.commit(metadata, records, "publish fixture metadata or records")?;
        Ok(())
    }

    fn commit(
        &self,
        metadata: WriteBatch,
        records: WriteBatch,
        operation: &'static str,
    ) -> Result<(), StorageError> {
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        for (space, writes) in [(&self.meta, metadata), (&self.records, records)] {
            for mutation in writes.into_mutations() {
                match mutation {
                    Mutation::Put { key, value } => batch.insert(space, key, value),
                    Mutation::Delete { key } => batch.remove(space, key),
                }
            }
        }
        batch.commit().map_err(|err| backend(operation, &err))
    }
}
