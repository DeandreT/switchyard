use std::{
    collections::BTreeMap,
    ops::Bound::{Included, Unbounded},
    sync::{Arc, Mutex},
};

use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

use super::budget::{GroupTransactionBudget, GroupTransactionLimits, TransactionBudgetKind};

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

fn budget_sentinel() -> StorageError {
    StorageError::Backend {
        operation: "transaction_budget",
        detail: "deterministic transaction planning ceiling exhausted".into(),
    }
}

/// Budget-enforcing read-through overlay for placement-group transactions.
///
/// Charges physical key visits and raw key+value bytes across both base and
/// overlay reads/scans, and charges every generated mutation and its bytes
/// (deletes charge their key) before coalescing into the overlay map.
#[derive(Clone)]
pub(super) struct BudgetedStaged<S> {
    base: S,
    rows: Arc<Mutex<Rows>>,
    budget: Arc<Mutex<GroupTransactionBudget>>,
}

impl<S: StateStore> BudgetedStaged<S> {
    pub(super) fn new(base: S, limits: GroupTransactionLimits) -> Self {
        Self {
            base,
            rows: Arc::default(),
            budget: Arc::new(Mutex::new(GroupTransactionBudget::new(limits))),
        }
    }

    pub(super) fn budget(&self) -> &Arc<Mutex<GroupTransactionBudget>> {
        &self.budget
    }

    pub(super) fn budget_exceeded(&self) -> Option<TransactionBudgetKind> {
        self.budget
            .lock()
            .ok()
            .and_then(|budget| budget.exceeded())
    }

    pub(super) fn stage(&self, batch: WriteBatch) -> Result<(), Result<TransactionBudgetKind, StorageError>> {
        let mut budget = self
            .budget
            .lock()
            .map_err(|_| Err(StorageError::LockPoisoned))?;
        let mut rows = self
            .rows
            .lock()
            .map_err(|_| Err(StorageError::LockPoisoned))?;
        for mutation in batch.into_mutations() {
            match mutation {
                Mutation::Put { key, value } => {
                    budget
                        .charge_mutation(key.len(), value.len())
                        .map_err(Ok)?;
                    rows.insert(key, Some(value));
                }
                Mutation::Delete { key } => {
                    budget.charge_mutation(key.len(), 0).map_err(Ok)?;
                    rows.insert(key, None);
                }
            }
        }
        Ok(())
    }

    pub(super) fn has_mutations(&self) -> Result<bool, StorageError> {
        Ok(!self
            .rows
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?
            .is_empty())
    }

    pub(super) fn take_batch(&self) -> Result<WriteBatch, StorageError> {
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

    fn charge_visit_and_bytes(&self, visits: usize, bytes: usize) -> Result<(), StorageError> {
        let mut budget = self.budget.lock().map_err(|_| StorageError::LockPoisoned)?;
        budget
            .charge_key_visits(visits)
            .map_err(|_| budget_sentinel())?;
        budget
            .charge_read_bytes(bytes)
            .map_err(|_| budget_sentinel())?;
        Ok(())
    }

    fn remaining_visits(&self) -> Result<usize, StorageError> {
        let budget = self.budget.lock().map_err(|_| StorageError::LockPoisoned)?;
        if budget.exceeded().is_some() {
            return Err(budget_sentinel());
        }
        Ok(budget.remaining_key_visits())
    }
}

impl<S: StateStore> StateStore for BudgetedStaged<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        let overlay_hit = {
            let rows = self.rows.lock().map_err(|_| StorageError::LockPoisoned)?;
            rows.get(key).cloned()
        };
        if let Some(value) = overlay_hit {
            let bytes = key
                .len()
                .checked_add(value.as_ref().map_or(0, Vec::len))
                .ok_or_else(budget_sentinel)?;
            self.charge_visit_and_bytes(1, bytes)?;
            return Ok(value);
        }
        let value = self.base.get(key)?;
        let bytes = key
            .len()
            .checked_add(value.as_ref().map_or(0, Vec::len))
            .ok_or_else(budget_sentinel)?;
        self.charge_visit_and_bytes(1, bytes)?;
        Ok(value)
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
        let (staged_entries, deleted) = {
            let mut budget = self.budget.lock().map_err(|_| StorageError::LockPoisoned)?;
            let rows = self.rows.lock().map_err(|_| StorageError::LockPoisoned)?;
            let mut entries = Vec::new();
            let mut deleted = 0usize;
            for (key, value) in rows
                .range::<[u8], _>((Included(start), Unbounded))
                .take_while(|(key, _)| key.starts_with(prefix))
            {
                let bytes = key
                    .len()
                    .checked_add(value.as_ref().map_or(0, Vec::len))
                    .ok_or_else(budget_sentinel)?;
                budget
                    .charge_key_visits(1)
                    .map_err(|_| budget_sentinel())?;
                budget
                    .charge_read_bytes(bytes)
                    .map_err(|_| budget_sentinel())?;
                if value.is_none() {
                    deleted = deleted.saturating_add(1);
                }
                entries.push((key.clone(), value.clone()));
            }
            (entries, deleted)
        };
        let remaining = self.remaining_visits()?;
        let base_limit = limit
            .saturating_add(deleted)
            .min(remaining.saturating_add(1));
        let base_entries = self.base.scan_from(prefix, start, base_limit)?;
        if base_entries.is_empty() && staged_entries.is_empty() {
            self.charge_visit_and_bytes(1, prefix.len())?;
            return Ok(Vec::new());
        }
        for (key, value) in &base_entries {
            let bytes = key
                .len()
                .checked_add(value.len())
                .ok_or_else(budget_sentinel)?;
            self.charge_visit_and_bytes(1, bytes)?;
        }
        let mut merged: BTreeMap<Key, Value> = base_entries.into_iter().collect();
        for (key, value) in staged_entries {
            if let Some(value) = value {
                merged.insert(key, value);
            } else {
                merged.remove(&key);
            }
        }
        Ok(merged.into_iter().take(limit).collect())
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (staged_entries, deleted) = {
            let mut budget = self.budget.lock().map_err(|_| StorageError::LockPoisoned)?;
            let rows = self.rows.lock().map_err(|_| StorageError::LockPoisoned)?;
            let mut entries = Vec::new();
            let mut deleted = 0usize;
            for (key, value) in rows
                .range::<[u8], _>((Included(prefix), Unbounded))
                .take_while(|(key, _)| key.starts_with(prefix))
            {
                budget
                    .charge_key_visits(1)
                    .map_err(|_| budget_sentinel())?;
                budget
                    .charge_read_bytes(key.len())
                    .map_err(|_| budget_sentinel())?;
                if value.is_none() {
                    deleted = deleted.saturating_add(1);
                }
                entries.push((key.clone(), value.is_some()));
            }
            (entries, deleted)
        };
        let remaining = self.remaining_visits()?;
        let base_limit = limit
            .saturating_add(deleted)
            .min(remaining.saturating_add(1));
        let base_keys = self.base.scan_keys(prefix, base_limit)?;
        if base_keys.is_empty() && staged_entries.is_empty() {
            self.charge_visit_and_bytes(1, prefix.len())?;
            return Ok(Vec::new());
        }
        for key in &base_keys {
            self.charge_visit_and_bytes(1, key.len())?;
        }
        let mut merged: std::collections::BTreeSet<Key> = base_keys.into_iter().collect();
        for (key, present) in staged_entries {
            if present {
                merged.insert(key);
            } else {
                merged.remove(&key);
            }
        }
        Ok(merged.into_iter().take(limit).collect())
    }
}
