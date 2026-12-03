use std::{fs, path::Path};

use fjall::PersistMode;

use super::{FORMAT_VERSION_KEY, FjallStore, read_entry, recover_existing, require_format};
use crate::{
    Key, StorageError, Value,
    encryption::{Error, MAX_EPOCHS},
};

impl FjallStore {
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
            .take(MAX_EPOCHS + 2)
            .map(|guard| read_entry(guard).map_err(Error::from))
            .filter(|row| !matches!(row, Ok((key, _)) if key.as_slice() == FORMAT_VERSION_KEY))
            .collect()
    }

    pub(crate) fn persist_fixture_key(&self, key: Key, wrapped: Value) -> Result<(), Error> {
        let mut batch = self.database.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&self.meta, key, wrapped);
        batch
            .commit()
            .map_err(|err| StorageError::backend("persist fixture key inventory", &err).into())
    }
}
