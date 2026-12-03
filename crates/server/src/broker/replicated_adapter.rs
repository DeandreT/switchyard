//! The server broker's only path to a replicated store is the primary router.

use std::time::Duration;

use cluster::consensus::driver::{
    application::ApplicationResult,
    primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadValue, TimerEntityKind},
};
use domain::IndexedApplyOutcome;
use tokio::{runtime::Handle, time::Instant};

use super::*;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) struct ReplicatedAdapter {
    router: PrimaryRouter,
    runtime: Handle,
}

impl ReplicatedAdapter {
    pub(super) fn new(router: PrimaryRouter, runtime: Handle) -> Self {
        Self { router, runtime }
    }

    fn read(&self, namespace: &NamespaceName, query: ReadQuery) -> Result<ReadValue, PrimaryError> {
        self.runtime
            .block_on(
                self.router
                    .read(namespace, query, Instant::now() + REQUEST_TIMEOUT),
            )
            .map(|result| result.value)
    }

    fn timer_entities(
        &self,
        kind: TimerEntityKind,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        let namespace = self.router.namespace();
        let cursor = match after {
            Some((owner, entity)) if owner == namespace => Some(entity.clone()),
            Some(_) => return Err(PrimaryError::WrongNamespace.into()),
            None => None,
        };
        match self.read(
            namespace,
            ReadQuery::TimerEntities {
                kind,
                after: cursor,
                limit,
            },
        )? {
            ReadValue::TimerEntities(entities) => Ok(entities
                .into_iter()
                .map(|entity| (namespace.clone(), entity))
                .collect()),
            value => Err(unexpected(value)),
        }
    }
}

impl OwnerAdapter for ReplicatedAdapter {
    fn admin_get(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        let query = match target {
            EntityTarget::Entity(path) => ReadQuery::AdminEntity(path),
            EntityTarget::Subscription { topic, name, .. } => {
                ReadQuery::AdminSubscription { topic, name }
            }
        };
        match self.read(namespace, query).map_err(admin_error)? {
            ReadValue::AdminEntry(entry) => Ok(entry),
            value => Err(ServiceError::Backend(unexpected(value).into())),
        }
    }

    fn admin_list(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        let query = ReadQuery::AdminCatalog {
            kind,
            after: after.cloned(),
            limit,
        };
        match self.read(namespace, query).map_err(admin_error)? {
            ReadValue::AdminPage(page) => Ok(page),
            value => Err(ServiceError::Backend(unexpected(value).into())),
        }
    }

    fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, ProposeError> {
        match self.read(namespace, ReadQuery::BindEntity(target.clone())) {
            Ok(ReadValue::Binding(binding)) => Ok(binding),
            Ok(value) => Err(unexpected(value)),
            Err(PrimaryError::Read(error)) => Err(error.into()),
            Err(error) => Err(error.into()),
        }
    }

    fn propose(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        applied_outcome(self.runtime.block_on(self.router.propose(
            namespace,
            target.clone(),
            kind,
            Instant::now() + REQUEST_TIMEOUT,
        ))?)
    }

    fn propose_bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        applied_outcome(self.runtime.block_on(self.router.propose_bound(
            binding.clone(),
            kind,
            Instant::now() + REQUEST_TIMEOUT,
        ))?)
    }

    fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.timer_entities(TimerEntityKind::Queue, after, limit)
    }

    fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.timer_entities(TimerEntityKind::Topic, after, limit)
    }

    fn last_applied_time(&self) -> Result<Timestamp, ProposeError> {
        match self.read(self.router.namespace(), ReadQuery::LastAppliedTime)? {
            ReadValue::LastAppliedTime(time) => Ok(time),
            value => Err(unexpected(value)),
        }
    }
}

fn applied_outcome(result: ApplicationResult) -> Result<CommandOutcome, ProposeError> {
    match result.outcome {
        IndexedApplyOutcome::Applied(outcome) => {
            let operation = match &outcome {
                CommandOutcome::QueueCreated => Some("create"),
                CommandOutcome::Sent { .. } => Some("send"),
                CommandOutcome::Completed => Some("complete"),
                _ => None,
            };
            if let Some(operation) = operation {
                tracing::debug!(
                    target: "switchyard_local_restart",
                    operation,
                    term = result.term,
                    raft_index = result.raft_index,
                    application_ordinal = result.application_ordinal,
                    "local replicated mutation applied"
                );
            }
            Ok(outcome)
        }
        IndexedApplyOutcome::Refused(error) => Err(error.into()),
        // Even a historical receipt would not prove what the mutation did.
        IndexedApplyOutcome::AlreadyApplied => Err(PrimaryError::Unknown.into()),
    }
}

fn admin_error(error: PrimaryError) -> AdminError {
    match error {
        PrimaryError::Catalog(error) => ServiceError::Catalog(error),
        error => ServiceError::Backend(ProposeError::from(error).into()),
    }
}

fn unexpected(value: ReadValue) -> ProposeError {
    ProposeError::UnexpectedOutcome {
        outcome: format!("{value:?}"),
    }
}
