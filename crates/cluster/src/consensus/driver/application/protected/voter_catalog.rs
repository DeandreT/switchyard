//! Private catalog-only inspection. Never a stopped Raft opener or fallback.

use super::{ConsensusIdentity, Path, scope_id};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, UserValue};
use storage::encryption::{
    Error, RotationOperations,
    catalog::{
        GroupIndexSecret,
        voter::{Catalog, Image},
    },
};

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
    // Pinned Fjall's recover never initializes a directory. Its native lock
    // stays held through the last provider call and all catalog checks.
    let refused = |_: fjall::Error| Error::Corrupt;
    let db = Database::recover(Database::builder(path).into_config()).map_err(refused)?;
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
    let mut image = Image::new([(&marker, &profile), (&key, &control)])?;
    // Preflight every row, including reserved families, in native order.
    for row in records.iter() {
        let key = row.key().map_err(refused)?;
        let len = native_size(&records, &key)?;
        image.preflight_record(&key, len)?;
        let frame = fetch(&records, &key, len)?;
        image = image.record(&key, &frame)?;
    }
    image.verify(
        expected.namespace(),
        group,
        scope_id(&group, local),
        operations,
        active,
        index,
    )
}

#[cfg(test)]
mod tests;
