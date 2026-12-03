//! Standalone owner for a single non-finite topic and its physical copies.

mod account;
#[cfg(test)]
mod tests;

use std::{num::NonZeroU64, path::Path, sync::Arc};

use storage::{
    Key, MemoryStore, StateStore, StorageError, StoreSnapshot, TopicChargeFjallStore,
    TopicChargeFjallWriter, Value, WriteBatch,
};
use thiserror::Error;

use crate::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, EntityBinding,
    EntityBindingKind, EntityPath, NamespaceName, StateMachine, keys,
    machine::{PreparationFailure, decode_catalog_owner},
};

use super::{ChargeLocation, TopicAccountingError, TopicOwner, TopicUsage};

#[derive(Debug, Error)]
pub enum TopicLedgerError {
    #[error(transparent)]
    Accounting(#[from] TopicAccountingError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("topic accounting requires an empty store")]
    NotEmpty,
    #[error("the selected topic ledger has no usage row")]
    MissingUsage,
    #[error("the command is outside the selected topic ledger")]
    UnsupportedCommand,
    #[error("the topic ledger stopped after an ambiguous write")]
    Unusable,
}

enum Backend {
    Memory(MemoryStore),
    Fjall(TopicChargeFjallWriter),
}

/// A read-only cloneable store view for the ordinary command planner. Its
/// physical backend never leaves the ledger, and the planner cannot apply.
#[derive(Clone)]
struct PlannerStore(Arc<Backend>, TopicOwner);

impl StateStore for PlannerStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.get(key),
            Backend::Fjall(store) => store.get(key),
        }
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let rows = match &*self.0 {
            Backend::Memory(store) => store.scan_from(prefix, start, limit),
            Backend::Fjall(store) => store.scan_from(prefix, start, limit),
        }?;
        for (key, value) in &rows {
            account::validate_scanned_index(self, &self.1, key, value).map_err(
                |error| match error {
                    TopicLedgerError::Storage(error) => error,
                    error => StorageError::CorruptMetadata {
                        detail: error.to_string(),
                    },
                },
            )?;
        }
        Ok(rows)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.snapshot(),
            Backend::Fjall(store) => store.snapshot(),
        }
    }

    fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
        Err(StorageError::Backend {
            operation: "apply",
            detail: "topic accounting planner is read-only".into(),
        })
    }
}

/// Explicit accounting writer; no normal Broker or indexed entry point opens
/// this owner. This increment accepts only an empty image and cannot retire it.
pub struct TopicLedger {
    store: PlannerStore,
    owner: TopicOwner,
    usable: bool,
}

impl TopicLedger {
    pub fn memory(namespace: NamespaceName, topic: EntityPath) -> Result<Self, TopicLedgerError> {
        Self::new(Backend::Memory(MemoryStore::default()), namespace, topic)
    }

    pub fn create_fjall(
        directory: impl AsRef<Path>,
        namespace: NamespaceName,
        topic: EntityPath,
    ) -> Result<Self, TopicLedgerError> {
        let owner = TopicOwner::new(namespace, topic, NonZeroU64::MIN)?;
        let store =
            TopicChargeFjallStore::create_writer(directory)?.ok_or(TopicLedgerError::NotEmpty)?;
        Ok(Self::with_backend(Backend::Fjall(store), owner))
    }

    fn new(
        backend: Backend,
        namespace: NamespaceName,
        topic: EntityPath,
    ) -> Result<Self, TopicLedgerError> {
        Ok(Self::with_backend(
            backend,
            TopicOwner::new(namespace, topic, NonZeroU64::MIN)?,
        ))
    }

    fn with_backend(backend: Backend, owner: TopicOwner) -> Self {
        Self {
            store: PlannerStore(Arc::new(backend), owner.clone()),
            owner,
            usable: true,
        }
    }

    pub fn usage(&self) -> Result<TopicUsage, TopicLedgerError> {
        self.ensure_usable()?;
        let raw = self
            .store
            .get(&self.owner.usage_key())?
            .ok_or(TopicLedgerError::MissingUsage)?;
        Ok(TopicUsage::decode(&self.owner, &raw)?)
    }

    /// Logical inspection only; no raw or ordinary writer can be extracted.
    pub fn snapshot(&self) -> Result<StoreSnapshot, TopicLedgerError> {
        Ok(self.store.snapshot()?)
    }

    pub fn bind(&self, target: &EntityPath) -> Result<EntityBinding, TopicLedgerError> {
        self.ensure_usable()?;
        self.check_target(&self.owner.namespace, target)?;
        Ok(StateMachine::new(self.store.clone()).bind_entity(&self.owner.namespace, target)?)
    }

    pub fn apply(&mut self, command: &Command) -> Result<CommandOutcome, TopicLedgerError> {
        self.apply_inner(command, None)
    }

    pub fn apply_bound(
        &mut self,
        bound: &BoundCommand,
    ) -> Result<CommandOutcome, TopicLedgerError> {
        self.apply_inner(bound.command(), Some(bound.binding()))
    }

    fn ensure_usable(&self) -> Result<(), TopicLedgerError> {
        if !self.usable {
            return Err(TopicLedgerError::Unusable);
        }
        Ok(())
    }

    fn check_target(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<ChargeLocation, TopicLedgerError> {
        if namespace == &self.owner.namespace
            && let Some(location) = self.owner.location(target)?
        {
            return Ok(location);
        }
        Err(TopicLedgerError::UnsupportedCommand)
    }

    fn apply_inner(
        &mut self,
        command: &Command,
        binding: Option<&EntityBinding>,
    ) -> Result<CommandOutcome, TopicLedgerError> {
        self.ensure_usable()?;
        let location = self.check_target(&command.namespace, &command.entity)?;
        if matches!(
            command.kind,
            CommandKind::CreateQueue { .. }
                | CommandKind::BeginEntityRetirement
                | CommandKind::ContinueEntityRetirement { .. }
        ) {
            return Err(TopicLedgerError::UnsupportedCommand);
        }
        let head_key = keys::entity_metadata(&self.owner.namespace, &self.owner.topic);
        let initial = match self.store.get(&head_key)? {
            Some(head) => {
                let generation = decode_catalog_owner(&head, EntityBindingKind::Topic)?;
                if generation != self.owner.generation.get() {
                    return Err(TopicAccountingError::WrongGeneration.into());
                }
                false
            }
            None => {
                if location != ChargeLocation::Scheduled
                    || binding.is_some()
                    || !matches!(command.kind, CommandKind::CreateTopic { .. })
                {
                    return Err(BrokerError::TopicNotFound.into());
                }
                true
            }
        };
        let current = if initial {
            TopicUsage::default()
        } else {
            self.usage()?
        };
        let (outcome, mut batch) = {
            let machine = StateMachine::new(self.store.clone());
            match binding {
                Some(binding) => machine.prepare_bound(command, binding),
                None => machine.prepare(command),
            }
            .map_err(PreparationFailure::into_broker)?
        };
        if batch.is_empty() {
            return Ok(outcome);
        }
        account::stage(&self.store, &self.owner, current, initial, &mut batch)?;
        self.usable = false;
        let backend = Arc::get_mut(&mut self.store.0).ok_or(TopicLedgerError::Unusable)?;
        match backend {
            Backend::Memory(store) => store.apply(batch)?,
            Backend::Fjall(store) => store.apply_accounting_batch(batch)?,
        }
        self.usable = true;
        Ok(outcome)
    }
}
