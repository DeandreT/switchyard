//! The server broker's only path to a replicated store is the primary router.

use std::time::Duration;

use cluster::consensus::driver::{
    application::ApplicationResult,
    primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadValue, TimerEntityKind},
};
use domain::{BrokerError, IndexedApplyOutcome};
use tokio::{runtime::Handle, time::Instant};

use super::*;

/// Default caller-originated budget for replicated broker requests that did not
/// supply an explicit tighter deadline. Captured at ingress before broker
/// queueing and never restarted on dequeue or forwarding.
pub const DEFAULT_REPLICATED_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) struct ReplicatedAdapter {
    router: PrimaryRouter,
    runtime: Handle,
}

impl ReplicatedAdapter {
    pub(super) fn new(router: PrimaryRouter, runtime: Handle) -> Self {
        Self { router, runtime }
    }

    fn read(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        control: &RequestControl,
    ) -> Result<ReadValue, PrimaryError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(PrimaryError::Unavailable);
        }
        let deadline = control.bounded_deadline(DEFAULT_REPLICATED_REQUEST_TIMEOUT);
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable);
        }
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = control.cancelled() => Err(PrimaryError::Unavailable),
                result = self.router.read(namespace, query, deadline) => {
                    result.map(|result| result.value)
                }
            }
        })
    }

    fn timer_entities(
        &self,
        kind: TimerEntityKind,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        control: &RequestControl,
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
            control,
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
    fn default_request_timeout(&self) -> Option<Duration> {
        Some(DEFAULT_REPLICATED_REQUEST_TIMEOUT)
    }

    fn native_subscription_rules_with_context(
        &mut self,
        _: native_rules::Scope,
        _: native_rules::Operation,
        control: &RequestControl,
    ) -> Result<native_rules::Reply, native_rules::Error> {
        if control.is_cancelled() || control.is_expired() {
            return Err(native_rules::Error::Unavailable);
        }
        Err(native_rules::Error::Unsupported)
    }

    fn write_finite_topic_with_context(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: FiniteTopicWrite,
        control: &RequestControl,
    ) -> Result<TopicConfig, AdminError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(admin_error(PrimaryError::Unavailable));
        }
        Err(ServiceError::Unsupported(UnsupportedFeature::Capacity))
    }

    fn atom_queue_write_with_context(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: QueueWrite,
        control: &RequestControl,
    ) -> Result<QueueConfig, AdminError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(admin_error(PrimaryError::Unavailable));
        }
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }

    fn atom_topic_write_with_context(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: TopicWrite,
        control: &RequestControl,
    ) -> Result<TopicConfig, AdminError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(admin_error(PrimaryError::Unavailable));
        }
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }

    fn atom_subscription_write_with_context(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: SubscriptionName,
        _: SubscriptionWrite,
        control: &RequestControl,
    ) -> Result<SubscriptionConfig, AdminError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(admin_error(PrimaryError::Unavailable));
        }
        // Refuse before submission for both match-all and initial-SQL `$Default`
        // subscription writes: never downgrade initial SQL to match-all, split
        // create-then-update, or fall back to a local writer.
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }

    fn atom_rule_read_with_context(
        &self,
        _: &NamespaceName,
        _: &EntityPath,
        _: &SubscriptionName,
        _: RuleQuery,
        control: &RequestControl,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        if control.is_cancelled() || control.is_expired() {
            return Err(pre_admission_atom_refusal(control));
        }
        Err(Refusal::Unsupported)
    }

    fn atom_rule_write_with_context(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: &SubscriptionName,
        _: RuleMutation,
        control: &RequestControl,
    ) -> Result<Vec<u8>, Refusal> {
        if control.is_cancelled() || control.is_expired() {
            return Err(pre_admission_atom_refusal(control));
        }
        // Refuse before submission for Create, Delete, and `UpdateDefaultSql`:
        // never upsert, delete-then-create, or fall back to a local writer.
        Err(Refusal::Unsupported)
    }

    fn admin_retire_with_context(
        &mut self,
        _: EntityBinding,
        control: &RequestControl,
    ) -> Result<RetirementStart, RetirementError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(RetirementError::Propose(PrimaryError::Unavailable.into()));
        }
        Err(RetirementError::Unsupported)
    }

    fn admin_retirement_status_with_context(
        &self,
        _: RetirementReceipt,
        control: &RequestControl,
    ) -> Result<RetirementStatus, RetirementError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(RetirementError::Propose(PrimaryError::Unavailable.into()));
        }
        Err(RetirementError::Unsupported)
    }

    fn admin_get(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        self.admin_get_with_context(namespace, target, &RequestControl::new())
    }

    fn admin_get_with_context(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
        control: &RequestControl,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        let query = match target {
            EntityTarget::Entity(path) => ReadQuery::AdminEntity(path),
            EntityTarget::Subscription { topic, name, .. } => {
                ReadQuery::AdminSubscription { topic, name }
            }
        };
        match self.read(namespace, query, control).map_err(admin_error)? {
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
        self.admin_list_with_context(namespace, kind, after, limit, &RequestControl::new())
    }

    fn admin_list_with_context(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
        control: &RequestControl,
    ) -> Result<AdminCatalogPage, AdminError> {
        let query = ReadQuery::AdminCatalog {
            kind,
            after: after.cloned(),
            limit,
        };
        match self.read(namespace, query, control).map_err(admin_error)? {
            ReadValue::AdminPage(page) => Ok(page),
            value => Err(ServiceError::Backend(unexpected(value).into())),
        }
    }

    fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, ProposeError> {
        self.bind_entity_with_context(namespace, target, &RequestControl::new())
    }

    fn bind_entity_with_context(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        control: &RequestControl,
    ) -> Result<EntityBinding, ProposeError> {
        match self.read(namespace, ReadQuery::BindEntity(target.clone()), control) {
            Ok(ReadValue::Binding(binding)) => Ok(binding),
            Ok(value) => Err(unexpected(value)),
            Err(PrimaryError::Read(error)) => Err(error.into()),
            Err(error) => Err(error.into()),
        }
    }

    fn ready_sequences(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, ProposeError> {
        self.ready_sequences_with_context(namespace, target, limit, &RequestControl::new())
    }

    fn ready_sequences_with_context(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        limit: usize,
        control: &RequestControl,
    ) -> Result<Vec<SequenceNumber>, ProposeError> {
        match self.read(
            namespace,
            ReadQuery::ReadySequences {
                entity: target.clone(),
                limit,
            },
            control,
        ) {
            Ok(ReadValue::ReadySequences(sequences)) => Ok(sequences),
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
        self.propose_with_context(namespace, target, kind, &RequestControl::new())
    }

    fn propose_with_context(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
        control: &RequestControl,
    ) -> Result<CommandOutcome, ProposeError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(PrimaryError::Unavailable.into());
        }
        let deadline = control.bounded_deadline(DEFAULT_REPLICATED_REQUEST_TIMEOUT);
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable.into());
        }
        reject_unrepresentable_replicated_command(&kind)?;
        applied_outcome(
            self.runtime.block_on(self.router.propose(
                namespace,
                target.clone(),
                kind,
                deadline,
            ))?,
        )
    }

    fn propose_bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        self.propose_bound_with_context(binding, kind, &RequestControl::new())
    }

    fn propose_bound_with_context(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
        control: &RequestControl,
    ) -> Result<CommandOutcome, ProposeError> {
        if control.is_cancelled() || control.is_expired() {
            return Err(PrimaryError::Unavailable.into());
        }
        let deadline = control.bounded_deadline(DEFAULT_REPLICATED_REQUEST_TIMEOUT);
        if Instant::now() >= deadline {
            return Err(PrimaryError::Unavailable.into());
        }
        reject_unrepresentable_replicated_command(&kind)?;
        applied_outcome(self.runtime.block_on(self.router.propose_bound(
            binding.clone(),
            kind,
            deadline,
        ))?)
    }

    fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.queues_after_with_context(after, limit, &RequestControl::new())
    }

    fn queues_after_with_context(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        control: &RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.timer_entities(TimerEntityKind::Queue, after, limit, control)
    }

    fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.topics_after_with_context(after, limit, &RequestControl::new())
    }

    fn topics_after_with_context(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        control: &RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.timer_entities(TimerEntityKind::Topic, after, limit, control)
    }

    fn last_applied_time(&self) -> Result<Timestamp, ProposeError> {
        self.last_applied_time_with_context(&RequestControl::new())
    }

    fn last_applied_time_with_context(
        &self,
        control: &RequestControl,
    ) -> Result<Timestamp, ProposeError> {
        match self.read(self.router.namespace(), ReadQuery::LastAppliedTime, control)? {
            ReadValue::LastAppliedTime(time) => Ok(time),
            value => Err(unexpected(value)),
        }
    }
}

/// Ordinary replicated routes never select `finite_topic` or
/// `capacity_test_adapter` fallbacks; finite queue capacity commands have no
/// replicated retained-byte ledger and fail before proposal submission.
fn reject_unrepresentable_replicated_command(kind: &CommandKind) -> Result<(), ProposeError> {
    match kind {
        CommandKind::CreateQueue { config } if config.capacity.is_finite() => {
            Err(BrokerError::CapacityStateUnsupported.into())
        }
        CommandKind::UpdateQueue { update } if update.capacity.is_some() => {
            Err(BrokerError::CapacityStateUnsupported.into())
        }
        _ => Ok(()),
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

#[cfg(test)]
mod tests {
    use domain::{
        AdminCatalogError, QUEUE_CAPACITY_GRANULARITY_BYTES, QueueCapacity, QueueConfigUpdate,
        RuleFilter, RuleName,
    };

    use super::*;

    #[test]
    fn finite_queue_capacity_commands_refuse_before_submission() {
        let finite_create = CommandKind::CreateQueue {
            config: QueueConfig {
                capacity: QueueCapacity::Finite {
                    max_size_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
                },
                ..QueueConfig::default()
            },
        };
        assert_eq!(
            reject_unrepresentable_replicated_command(&finite_create),
            Err(ProposeError::Broker(BrokerError::CapacityStateUnsupported))
        );

        for capacity in [
            QueueCapacity::Finite {
                max_size_bytes: QUEUE_CAPACITY_GRANULARITY_BYTES,
            },
            QueueCapacity::NonFinite,
        ] {
            let update = CommandKind::UpdateQueue {
                update: QueueConfigUpdate {
                    capacity: Some(capacity),
                    ..QueueConfigUpdate::default()
                },
            };
            assert_eq!(
                reject_unrepresentable_replicated_command(&update),
                Err(ProposeError::Broker(BrokerError::CapacityStateUnsupported))
            );
        }

        for ordinary in [
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
            CommandKind::UpdateQueue {
                update: QueueConfigUpdate {
                    max_delivery_count: Some(5),
                    ..QueueConfigUpdate::default()
                },
            },
            CommandKind::CreateRule {
                name: RuleName::new("custom").unwrap(),
                filter: RuleFilter::True,
            },
        ] {
            assert_eq!(reject_unrepresentable_replicated_command(&ordinary), Ok(()));
        }
    }

    #[test]
    fn already_applied_never_reports_success() {
        let already = ApplicationResult {
            term: 2,
            raft_index: 5,
            application_ordinal: 4,
            outcome: IndexedApplyOutcome::AlreadyApplied,
        };
        assert_eq!(
            applied_outcome(already),
            Err(ProposeError::Primary(PrimaryError::Unknown)),
            "AlreadyApplied must remain unknown rather than implying success"
        );

        let refused = ApplicationResult {
            term: 2,
            raft_index: 6,
            application_ordinal: 5,
            outcome: IndexedApplyOutcome::Refused(BrokerError::QueueAlreadyExists),
        };
        assert_eq!(
            applied_outcome(refused),
            Err(ProposeError::Broker(BrokerError::QueueAlreadyExists))
        );

        let applied = ApplicationResult {
            term: 2,
            raft_index: 7,
            application_ordinal: 6,
            outcome: IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated),
        };
        assert_eq!(applied_outcome(applied), Ok(CommandOutcome::QueueCreated));
    }

    #[test]
    fn admin_error_preserves_catalog_and_primary_boundaries() {
        assert_eq!(
            admin_error(PrimaryError::Catalog(AdminCatalogError::InvalidCursor)),
            ServiceError::Catalog(AdminCatalogError::InvalidCursor)
        );
        assert_eq!(
            admin_error(PrimaryError::Unavailable),
            ServiceError::Backend(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            )))
        );
        assert_eq!(
            admin_error(PrimaryError::Unknown),
            ServiceError::Backend(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unknown
            )))
        );
    }
}
