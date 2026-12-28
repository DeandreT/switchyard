use std::{fs, path::Path};

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

use super::{Error, MAX_EPOCHS, Scope};
use crate::{
    Key, Mutation, StorageError, Value, WriteBatch,
    durable::{
        FORMAT_VERSION_KEY, META_KEYSPACE, RECORDS_KEYSPACE, check_or_stamp_format, read_entry,
        read_record, recover_existing, require_format, require_known_inventory, scan_record_keys,
        scan_records,
    },
};

// Keep the directory lock and both keyspaces together for the fixture's
// lifetime. No Clone, StateStore, or access to the underlying handles.
pub(super) struct ProtectedNative {
    database: Database,
    records: Keyspace,
    meta: Keyspace,
}

impl ProtectedNative {
    pub(super) fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        read_record(&self.records, key)
    }

    pub(super) fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        scan_records(&self.records, prefix, start, limit)
    }

    pub(super) fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        scan_record_keys(&self.records, prefix, limit)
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
                .map_err(|err| StorageError::backend("read namespace metadata", &err))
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
            .map_err(|err| StorageError::backend("read namespace owner", &err).into())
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
                .map_err(|err| StorageError::backend("read namespace record", &err).into())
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
            Err(err) => return Err(StorageError::backend("inspect fixture directory", &err).into()),
        }
        let database = Database::builder(path)
            .open()
            .map_err(|error| StorageError::backend("open the store directory", &error))?;
        if !database.list_keyspace_names().is_empty() {
            require_known_inventory(&database)?;
        }
        let meta = database
            .keyspace(META_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|error| StorageError::backend("open the metadata keyspace", &error))?;
        let records = database
            .keyspace(RECORDS_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(|error| StorageError::backend("open the record keyspace", &error))?;
        check_or_stamp_format(&database, &meta, &records, scope.profile)?;
        Ok(Self {
            database,
            records,
            meta,
        })
    }

    pub(super) fn recover(path: &Path, scope: &Scope) -> Result<Self, Error> {
        let (database, meta, records) = recover_existing(path)?;
        let marker = meta
            .get(FORMAT_VERSION_KEY)
            .map_err(|err| StorageError::backend("read fixture format", &err))?
            .ok_or(Error::Corrupt)?;
        require_format(&marker, scope.profile)?;
        Ok(Self {
            database,
            meta,
            records,
        })
    }

    pub(super) fn fixture_inventory(&self) -> Result<Vec<(Key, Value)>, Error> {
        self.meta
            .iter()
            .take(MAX_EPOCHS + 3)
            .map(|guard| read_entry(guard).map_err(Error::from))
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
        batch
            .commit()
            .map_err(|err| StorageError::backend(operation, &err))
    }
}
