//! Standalone owner for a single topic and its physical copies.

mod account;
mod recovery;
#[cfg(test)]
mod tests;

use std::{num::NonZeroU64, path::Path, sync::Arc};

use storage::{
    Key, MemoryStore, StateStore, StorageError, StoreSnapshot, TopicChargeFjallStore,
    TopicChargeFjallWriter, Value, WriteBatch,
};
use thiserror::Error;

use crate::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogError, AdminCatalogKind, AdminCatalogPage,
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, EntityBinding,
    EntityBindingKind, EntityPath, NamespaceName, RetirementCursor, StateMachine, Timestamp, keys,
    machine::{PreparationFailure, decode_catalog_head},
};

use super::{ChargeLocation, TopicAccountingError, TopicOwner, TopicUsage};

#[derive(Debug, Error)]
pub enum TopicLedgerError {
    #[error(transparent)]
    Accounting(#[from] TopicAccountingError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Catalog(#[from] AdminCatalogError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("topic ledger commit outcome is unknown: {0}")]
    Commit(StorageError),
    #[error(transparent)]
    Image(#[from] crate::snapshot_validation::SnapshotCompleteStateError),
    #[error("topic accounting requires an empty store")]
    NotEmpty,
    #[error("the selected topic ledger has no usage row")]
    MissingUsage,
    #[error("topic would retain {required_bytes} bytes, exceeding its {limit_bytes}-byte limit")]
    QuotaExceeded {
        limit_bytes: u64,
        required_bytes: u64,
    },
    #[error("the command is outside the selected topic ledger")]
    UnsupportedCommand,
    #[error("the topic ledger stopped after an ambiguous write")]
    Unusable,
}

enum Backend {
    Memory(MemoryStore),
    FreshFjall(TopicChargeFjallWriter),
    ResumedFjall(recovery::ResumedFjall),
}

impl Backend {
    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        match self {
            Self::Memory(store) => store.apply(batch),
            Self::FreshFjall(store) => store.apply_accounting_batch(batch),
            Self::ResumedFjall(store) => store.apply(batch),
        }
    }
}

/// A read-only cloneable store view for the ordinary command planner. Its
/// physical backend never leaves the ledger, and the planner cannot apply.
#[derive(Clone)]
struct PlannerStore(Arc<Backend>);

impl StateStore for PlannerStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.get(key),
            Backend::FreshFjall(store) => store.get(key),
            Backend::ResumedFjall(store) => store.view().get(key),
        }
    }

    fn scan_keys(&self, prefix: &[u8], limit: usize) -> Result<Vec<Key>, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.scan_keys(prefix, limit),
            Backend::FreshFjall(store) => store.scan_keys(prefix, limit),
            Backend::ResumedFjall(store) => store.view().scan_keys(prefix, limit),
        }
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.scan_from(prefix, start, limit),
            Backend::FreshFjall(store) => store.scan_from(prefix, start, limit),
            Backend::ResumedFjall(store) => store.view().scan_from(prefix, start, limit),
        }
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        match &*self.0 {
            Backend::Memory(store) => store.snapshot(),
            Backend::FreshFjall(store) => store.snapshot(),
            Backend::ResumedFjall(store) => store.view().snapshot(),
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
/// this owner.
pub struct TopicLedger {
    store: PlannerStore,
    owner: TopicOwner,
    limit: Option<NonZeroU64>,
    usable: bool,
}

impl TopicLedger {
    pub fn memory(namespace: NamespaceName, topic: EntityPath) -> Result<Self, TopicLedgerError> {
        Self::memory_with_limit(namespace, topic, None)
    }

    pub fn memory_with_limit(
        namespace: NamespaceName,
        topic: EntityPath,
        limit: Option<NonZeroU64>,
    ) -> Result<Self, TopicLedgerError> {
        let owner = TopicOwner::new(namespace, topic, NonZeroU64::MIN)?;
        Ok(Self::with_backend(
            Backend::Memory(MemoryStore::default()),
            owner,
            limit,
        ))
    }

    pub fn create_fjall(
        directory: impl AsRef<Path>,
        namespace: NamespaceName,
        topic: EntityPath,
    ) -> Result<Self, TopicLedgerError> {
        Self::create_fjall_with_limit(directory, namespace, topic, None)
    }

    pub fn create_fjall_with_limit(
        directory: impl AsRef<Path>,
        namespace: NamespaceName,
        topic: EntityPath,
        limit: Option<NonZeroU64>,
    ) -> Result<Self, TopicLedgerError> {
        let owner = TopicOwner::new(namespace, topic, NonZeroU64::MIN)?;
        let store =
            TopicChargeFjallStore::create_writer(directory)?.ok_or(TopicLedgerError::NotEmpty)?;
        Ok(Self::with_backend(Backend::FreshFjall(store), owner, limit))
    }

    /// Resume the exact owner from a complete, verified format-5 image.
    /// Missing totals, pending jobs with invalid authority, and mismatched
    /// charges refuse; validation never repairs the image.
    pub fn reopen_fjall(
        directory: impl AsRef<Path>,
        namespace: NamespaceName,
        topic: EntityPath,
    ) -> Result<Self, TopicLedgerError> {
        let owner = TopicOwner::new(namespace, topic, NonZeroU64::MIN)?;
        let (writer, profile) = recovery::reopen_fjall(directory.as_ref(), owner)?;
        Ok(Self::with_backend(
            Backend::ResumedFjall(writer),
            profile.owner,
            profile.limit,
        ))
    }

    fn with_backend(backend: Backend, owner: TopicOwner, limit: Option<NonZeroU64>) -> Self {
        Self {
            store: PlannerStore(Arc::new(backend)),
            owner,
            limit,
            usable: true,
        }
    }

    pub fn max_size_bytes(&self) -> Option<NonZeroU64> {
        self.limit
    }

    pub fn namespace(&self) -> &NamespaceName {
        &self.owner.namespace
    }

    pub fn topic_path(&self) -> &EntityPath {
        &self.owner.topic
    }

    pub fn admin_topic(&self) -> Result<Option<AdminCatalogEntry>, TopicLedgerError> {
        self.ensure_usable()?;
        let topic = StateMachine::new(self.store.clone())
            .admin_topic(&self.owner.namespace, &self.owner.topic)?;
        topic.map(|topic| self.project_topic(topic)).transpose()
    }

    pub fn admin_catalog_page(
        &self,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, TopicLedgerError> {
        self.ensure_usable()?;
        let mut page = StateMachine::new(self.store.clone()).admin_catalog_page(
            &self.owner.namespace,
            kind,
            after,
            limit,
        )?;
        page.entries = page
            .entries
            .into_iter()
            .map(|entry| match entry {
                AdminCatalogEntry::Topic(topic) => self.project_topic(topic),
                entry => Ok(entry),
            })
            .collect::<Result<_, _>>()?;
        Ok(page)
    }

    fn project_topic(
        &self,
        topic: crate::AdminTopic,
    ) -> Result<AdminCatalogEntry, TopicLedgerError> {
        Ok(match self.limit {
            None => AdminCatalogEntry::Topic(topic),
            Some(limit) => AdminCatalogEntry::FiniteTopic {
                topic,
                max_size_bytes: limit.get(),
                used_logical_bytes: self.usage()?.bytes(),
            },
        })
    }

    pub fn last_applied_time(&self) -> Result<Timestamp, TopicLedgerError> {
        self.ensure_usable()?;
        Ok(StateMachine::new(self.store.clone()).last_applied_time()?)
    }

    pub fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, TopicLedgerError> {
        self.ensure_usable()?;
        Ok(StateMachine::new(self.store.clone()).queues_after(after, limit)?)
    }

    pub fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, TopicLedgerError> {
        self.ensure_usable()?;
        Ok(StateMachine::new(self.store.clone()).topics_after(after, limit)?)
    }

    pub fn usage(&self) -> Result<TopicUsage, TopicLedgerError> {
        self.ensure_usable()?;
        let raw = self
            .store
            .get(&self.owner.usage_key())?
            .ok_or(TopicLedgerError::MissingUsage)?;
        let (usage, limit) = TopicUsage::decode_profile(&self.owner, &raw)?;
        if limit != self.limit {
            return Err(TopicAccountingError::CorruptRecord.into());
        }
        Ok(usage)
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

    pub fn validate_binding(&self, binding: &EntityBinding) -> Result<(), TopicLedgerError> {
        self.ensure_usable()?;
        self.check_target(binding.namespace(), binding.target())?;
        Ok(StateMachine::new(self.store.clone()).validate_binding(binding)?)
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

    pub fn retirement_generation(
        &self,
        target: &EntityPath,
    ) -> Result<Option<u64>, TopicLedgerError> {
        self.ensure_usable()?;
        self.check_target(&self.owner.namespace, target)?;
        Ok(StateMachine::new(self.store.clone())
            .retirement_generation(&self.owner.namespace, target)?)
    }

    pub fn next_retirement(
        &self,
        after: Option<&RetirementCursor>,
    ) -> Result<Option<RetirementCursor>, TopicLedgerError> {
        self.ensure_usable()?;
        Ok(StateMachine::new(self.store.clone()).next_retirement(&self.owner.namespace, after)?)
    }

    pub fn retirement_complete(&self, binding: &EntityBinding) -> Result<bool, TopicLedgerError> {
        self.ensure_usable()?;
        let location = self.check_target(binding.namespace(), binding.target())?;
        if !StateMachine::new(self.store.clone()).retirement_complete(binding)? {
            return Ok(false);
        }
        account::ensure_no_charges(&self.store, &self.owner, &location, &WriteBatch::default())?;
        if location == ChargeLocation::Scheduled && self.usage()? != TopicUsage::default() {
            return Err(TopicAccountingError::CorruptRecord.into());
        }
        Ok(true)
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
        if matches!(command.kind, CommandKind::CreateQueue { .. }) {
            return Err(TopicLedgerError::UnsupportedCommand);
        }
        let retiring = matches!(command.kind, CommandKind::ContinueEntityRetirement { .. });
        let head_key = keys::entity_metadata(&self.owner.namespace, &self.owner.topic);
        let (initial, retired) = match self.store.get(&head_key)? {
            Some(head) => {
                let (kind, generation, retired) = decode_catalog_head(&head)?;
                if kind != EntityBindingKind::Topic || generation != self.owner.generation.get() {
                    return Err(TopicAccountingError::WrongGeneration.into());
                }
                (false, retired)
            }
            None => {
                if location != ChargeLocation::Scheduled
                    || binding.is_some()
                    || !matches!(command.kind, CommandKind::CreateTopic { .. })
                {
                    return Err(BrokerError::TopicNotFound.into());
                }
                (true, false)
            }
        };
        let current = if initial {
            TopicUsage::default()
        } else {
            self.usage()?
        };
        let (outcome, mut batch) = {
            let machine = StateMachine::new(self.store.clone()).with_topic_accounting(&self.owner);
            match binding {
                Some(binding) => machine.prepare_bound(command, binding),
                None => machine.prepare(command),
            }
            .map_err(PreparationFailure::into_broker)?
        };
        if batch.is_empty() {
            return Ok(outcome);
        }
        let updated = account::stage(
            &self.store,
            &self.owner,
            current,
            initial,
            retiring,
            self.limit,
            &mut batch,
        )?;
        if matches!(
            outcome,
            CommandOutcome::EntityRetirementProgress { complete: true, .. }
        ) {
            account::ensure_no_charges(&self.store, &self.owner, &location, &batch)?;
            if location == ChargeLocation::Scheduled && updated != TopicUsage::default() {
                return Err(TopicAccountingError::CorruptRecord.into());
            }
        }
        let recreated = if retired && outcome == CommandOutcome::TopicCreated {
            account::ensure_no_charges(&self.store, &self.owner, &location, &batch)?;
            if updated != TopicUsage::default() {
                return Err(TopicAccountingError::CorruptRecord.into());
            }
            let mut owner = self.owner.clone();
            owner.generation = owner
                .generation
                .checked_add(1)
                .ok_or(TopicAccountingError::Arithmetic)?;
            batch.push_put(
                owner.usage_key(),
                updated.encode_profile(&owner, self.limit),
            );
            Some(owner)
        } else {
            None
        };
        self.usable = false;
        let backend = Arc::get_mut(&mut self.store.0).ok_or(TopicLedgerError::Unusable)?;
        backend.apply(batch).map_err(TopicLedgerError::Commit)?;
        if let Some(owner) = recreated {
            self.owner = owner;
        }
        self.usable = true;
        Ok(outcome)
    }
}
