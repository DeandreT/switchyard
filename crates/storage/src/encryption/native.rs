use std::{fs, path::Path};

use fjall::PersistMode;

use super::{FORMAT_VERSION_KEY, FjallStore, read_entry, recover_existing, require_format};
use crate::{
    Key, Mutation, StorageError, Value, WriteBatch,
    encryption::{Error, MAX_EPOCHS},
};

impl FjallStore {
    #[cfg(any(test, feature = "namespace-catalog-fixture"))]
    pub(crate) fn namespace_control(&self, address: &[u8]) -> Result<fjall::UserValue, Error> {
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
    pub(crate) fn namespace_catalog(&self, key: &[u8]) -> Result<Option<fjall::UserValue>, Error> {
        self.records
            .get(key)
            .map_err(|err| StorageError::backend("read namespace owner", &err).into())
    }

    #[cfg(any(test, feature = "namespace-catalog-fixture"))]
    pub(crate) fn namespace_page(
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

    pub(crate) fn require_empty_fixture(&self) -> Result<(), Error> {
        if !self.fixture_inventory()?.is_empty() || self.records.iter().next().is_some() {
            return Err(Error::NotFresh);
        }
        Ok(())
    }

    pub(crate) fn create_envelope_fixture(path: &Path, profile: u32) -> Result<Self, Error> {
        match fs::read_dir(path) {
            Ok(mut entries) => {
                if entries.next().is_some() {
                    return Err(Error::NotFresh);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(StorageError::backend("inspect fixture directory", &err).into()),
        }
        Self::open_profile(path, profile).map_err(Error::from)
    }

    pub(crate) fn recover_envelope_fixture(path: &Path, profile: u32) -> Result<Self, Error> {
        let (database, meta, records) = recover_existing(path)?;
        let marker = meta
            .get(FORMAT_VERSION_KEY)
            .map_err(|err| StorageError::backend("read fixture format", &err))?
            .ok_or(Error::Corrupt)?;
        require_format(&marker, profile)?;
        Ok(Self {
            database,
            meta,
            records,
            directory: path.to_path_buf(),
        })
    }

    pub(crate) fn fixture_inventory(&self) -> Result<Vec<(Key, Value)>, Error> {
        self.meta
            .iter()
            .take(MAX_EPOCHS + 3)
            .map(|guard| read_entry(guard).map_err(Error::from))
            .filter(|row| !matches!(row, Ok((key, _)) if key.as_slice() == FORMAT_VERSION_KEY))
            .collect()
    }

    pub(crate) fn persist_fixture_key(&self, key: Key, wrapped: Value) -> Result<(), Error> {
        self.publish_fixture(
            WriteBatch::default().put(key, wrapped),
            WriteBatch::default(),
        )
    }

    pub(crate) fn publish_fixture(
        &self,
        metadata: WriteBatch,
        records: WriteBatch,
    ) -> Result<(), Error> {
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        for (space, writes) in [(&self.meta, metadata), (&self.records, records)] {
            for mutation in writes.into_mutations() {
                match mutation {
                    Mutation::Put { key, value } => batch.insert(space, key, value),
                    Mutation::Delete { key } => batch.remove(space, key),
                }
            }
        }
        batch.commit().map_err(|err| {
            StorageError::backend("publish fixture metadata or records", &err).into()
        })
    }
}
