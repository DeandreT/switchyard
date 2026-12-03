use std::{
    collections::BTreeMap,
    ops::Bound::{Included, Unbounded},
    sync::{Arc, Mutex},
};

use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

type Rows = BTreeMap<Key, Option<Value>>;

/// Private read-through view for ordinary planners. Only successful operation
/// batches enter the view, and neither the view nor its batch escapes the owner.
#[derive(Clone)]
pub(super) struct Staged<S> {
    base: S,
    rows: Arc<Mutex<Rows>>,
}

impl<S: StateStore> Staged<S> {
    pub fn new(base: S) -> Self {
        Self {
            base,
            rows: Arc::default(),
        }
    }

    pub fn stage(&self, batch: WriteBatch) -> Result<(), StorageError> {
        let mut rows = self.rows.lock().map_err(|_| StorageError::LockPoisoned)?;
        for mutation in batch.into_mutations() {
            match mutation {
                Mutation::Put { key, value } => rows.insert(key, Some(value)),
                Mutation::Delete { key } => rows.insert(key, None),
            };
        }
        Ok(())
    }

    pub fn take_batch(&self) -> Result<WriteBatch, StorageError> {
        let rows = std::mem::take(&mut *self.rows.lock().map_err(|_| StorageError::LockPoisoned)?);
        let mut batch = WriteBatch::default();
        for (key, value) in rows {
            match value {
                Some(value) => batch.push_put(key, value),
                None => batch.push_delete(key),
            }
        }
        Ok(batch)
    }
}

fn unsupported(operation: &'static str) -> StorageError {
    StorageError::Backend {
        operation,
        detail: "private transaction planning view".into(),
    }
}

impl<S: StateStore> StateStore for Staged<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        if let Some(value) = self
            .rows
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?
            .get(key)
        {
            return Ok(value.clone());
        }
        self.base.get(key)
    }

    fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
        Err(unsupported("apply"))
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(unsupported("snapshot"))
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let start = start.max(prefix);
        let rows = self.rows.lock().map_err(|_| StorageError::LockPoisoned)?;
        let staged = rows
            .range::<[u8], _>((Included(start), Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix));
        // Only tombstones can shorten the base page. Request at most one extra
        // base row per matching tombstone, never an unbounded snapshot.
        let deleted = staged.clone().filter(|(_, value)| value.is_none()).count();
        let mut merged: BTreeMap<_, _> = self
            .base
            .scan_from(prefix, start, limit.saturating_add(deleted))?
            .into_iter()
            .collect();
        for (key, value) in staged {
            if let Some(value) = value {
                merged.insert(key.clone(), value.clone());
            } else {
                merged.remove(key);
            }
        }
        Ok(merged.into_iter().take(limit).collect())
    }
}
