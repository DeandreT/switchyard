//! Isolated #537 placement-group transaction broker adapter over one immutable
//! fixed-group [`PrimaryRouter`].
//!
//! Keeps ordinary entity bind/send/receive/management operations delegated to
//! [`BrokerHandle`] while routing `#537` / V17 target validation and atomic
//! transaction submission directly through [`FixedPlacement`] and waking local
//! receivers only after indexed apply succeeds.

use cluster::consensus::{
    FixedPlacement, PlacementResolutionError,
    driver::{
        application::ApplicationResult,
        primary::{PrimaryError, PrimaryRouter},
    },
};
use domain::{
    CommandKind, CommandOutcome, EntityBinding, EntityPath, IndexedApplyOutcome, NamespaceName,
    PlacementBoundAuthority, PlacementGroupTransaction, TransactionPlacement,
    TransactionTargetRole,
};
use protocol_amqp::{BrokerRejection, ManagedConnectionActor, RequestControl};
use tokio::time::Instant;

use super::{BrokerHandle, DEFAULT_REPLICATED_REQUEST_TIMEOUT};

/// Replicated protocol-edge adapter enabling `#537` immutable placement-group
/// transactions without local standalone fallback.
#[derive(Clone)]
pub struct PlacementGroupTransactionBroker {
    inner: BrokerHandle,
    router: PrimaryRouter,
}

impl PlacementGroupTransactionBroker {
    /// Pairs a replicated [`BrokerHandle`] with the immutable [`PrimaryRouter`]
    /// for the same fixed Raft group.
    pub fn new(inner: BrokerHandle, router: PrimaryRouter) -> Self {
        Self { inner, router }
    }

    pub fn handle(&self) -> &BrokerHandle {
        &self.inner
    }

    pub fn router(&self) -> &PrimaryRouter {
        &self.router
    }

    pub fn placement(&self) -> FixedPlacement {
        FixedPlacement::from_router(&self.router)
    }

    /// Validates a placement-bound transaction target under caller-originated
    /// [`RequestControl`] deadline and pre-admission cancellation.
    pub async fn validate_transaction_target_with_control(
        &self,
        authority: PlacementBoundAuthority,
        role: TransactionTargetRole,
        control: RequestControl,
    ) -> Result<(), BrokerRejection> {
        control.check_pre_admission()?;
        let deadline = control.bounded_deadline(DEFAULT_REPLICATED_REQUEST_TIMEOUT);
        if Instant::now() >= deadline {
            return Err(BrokerRejection::QuorumUnavailable);
        }
        let placement = FixedPlacement::from_router(&self.router);
        tokio::select! {
            biased;
            () = control.cancelled() => Err(BrokerRejection::RequestRetired),
            result = placement.validate_transaction_target(
                &self.router,
                &authority,
                role,
                deadline,
            ) => result.map_err(map_placement_error),
        }
    }

    /// Submits one placement-group transaction under caller-originated
    /// [`RequestControl`]. Pre-admission cancellation or deadline expiry fails
    /// closed before admission, shortening the transaction lease deadline by
    /// [`DEFAULT_REPLICATED_REQUEST_TIMEOUT`]; once admitted, the original runs
    /// to its result without retracting or masking
    /// [`BrokerRejection::MutationOutcomeUnknown`].
    pub async fn submit_placement_group_transaction_with_control(
        &self,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
        control: RequestControl,
    ) -> Result<(), BrokerRejection> {
        control.check_pre_admission()?;
        let effective_deadline = effective_transaction_deadline(deadline, &control);
        if Instant::now() >= effective_deadline {
            return Err(BrokerRejection::QuorumUnavailable);
        }
        if !control.try_admit() {
            return Err(control
                .check_pre_admission()
                .err()
                .unwrap_or(BrokerRejection::QuorumUnavailable));
        }
        self.submit_placement_group_transaction_admitted(transaction, effective_deadline)
            .await
    }

    async fn submit_placement_group_transaction_admitted(
        &self,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
    ) -> Result<(), BrokerRejection> {
        let namespace = transaction.placement().namespace().clone();
        let placement = FixedPlacement::from_router(&self.router);
        let result = placement
            .propose_transaction(&self.router, transaction, deadline)
            .await
            .map_err(map_placement_error)?;
        match result {
            ApplicationResult {
                outcome:
                    IndexedApplyOutcome::Applied(CommandOutcome::TransactionCommitted {
                        deliverable_entities,
                        ..
                    }),
                ..
            } => {
                for entity in &deliverable_entities {
                    self.inner.notify_deliverable(&namespace, entity);
                }
                Ok(())
            }
            ApplicationResult {
                outcome: IndexedApplyOutcome::Refused(error),
                ..
            } => Err(BrokerRejection::Refused(error)),
            ApplicationResult {
                outcome: IndexedApplyOutcome::AlreadyApplied,
                ..
            } => Err(BrokerRejection::MutationOutcomeUnknown),
            ApplicationResult {
                outcome: IndexedApplyOutcome::Applied(other),
                ..
            } => Err(BrokerRejection::Unavailable(format!(
                "placement-group transaction produced an unexpected outcome: {other:?}"
            ))),
        }
    }
}

impl protocol_amqp::Broker for PlacementGroupTransactionBroker {
    fn for_managed_connection(&self, actor: ManagedConnectionActor) -> Self {
        Self {
            inner: <BrokerHandle as protocol_amqp::Broker>::for_managed_connection(
                &self.inner,
                actor,
            ),
            router: self.router.clone(),
        }
    }

    fn supports_queue_transactions(&self) -> bool {
        false
    }

    fn transaction_placement(&self) -> Option<TransactionPlacement> {
        Some(
            FixedPlacement::from_router(&self.router)
                .transaction_placement()
                .clone(),
        )
    }

    async fn validate_transaction_target(
        &self,
        authority: PlacementBoundAuthority,
        role: TransactionTargetRole,
    ) -> Result<(), BrokerRejection> {
        let control = self.inner.current_control(None);
        self.validate_transaction_target_with_control(authority, role, control)
            .await
    }

    async fn submit_placement_group_transaction(
        &self,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
    ) -> Result<(), BrokerRejection> {
        let control = self.inner.current_control(None);
        self.submit_placement_group_transaction_with_control(transaction, deadline, control)
            .await
    }

    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::bind_entity(&self.inner, namespace, entity).await
    }

    async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::bind_entity_with_control(
            &self.inner,
            namespace,
            entity,
            control,
        )
        .await
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::submit_bound(&self.inner, binding, kind).await
    }

    async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::submit_bound_with_control(
            &self.inner,
            binding,
            kind,
            control,
        )
        .await
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::submit(&self.inner, namespace, entity, kind).await
    }

    async fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        <BrokerHandle as protocol_amqp::Broker>::submit_with_control(
            &self.inner,
            namespace,
            entity,
            kind,
            control,
        )
        .await
    }

    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl std::future::Future<Output = ()> + Send {
        self.inner.wait_until_deliverable(namespace, entity)
    }
}

fn effective_transaction_deadline(lease_deadline: Instant, control: &RequestControl) -> Instant {
    lease_deadline.min(control.bounded_deadline(DEFAULT_REPLICATED_REQUEST_TIMEOUT))
}

fn map_placement_error(error: PlacementResolutionError) -> BrokerRejection {
    match error {
        PlacementResolutionError::Authority(error) => {
            BrokerRejection::Refused(error.into_broker_error())
        }
        PlacementResolutionError::Primary(PrimaryError::Read(error)) => {
            BrokerRejection::Refused(error)
        }
        PlacementResolutionError::Primary(PrimaryError::Policy(_)) => BrokerRejection::PolicyDenied,
        PlacementResolutionError::Primary(PrimaryError::Unavailable) => {
            BrokerRejection::QuorumUnavailable
        }
        PlacementResolutionError::Primary(PrimaryError::Unknown) => {
            BrokerRejection::MutationOutcomeUnknown
        }
        error @ (PlacementResolutionError::MissingPlacement
        | PlacementResolutionError::WrongNamespace
        | PlacementResolutionError::GroupMismatch
        | PlacementResolutionError::VoterMismatch
        | PlacementResolutionError::PlacementMismatch
        | PlacementResolutionError::EmptyIntent
        | PlacementResolutionError::Primary(
            PrimaryError::WrongNamespace
            | PrimaryError::PlacementMismatch
            | PrimaryError::InvalidCommand(_)
            | PrimaryError::InvalidRead
            | PrimaryError::UnstagedReceiveDelete,
        )) => BrokerRejection::InvalidRequest(error.to_string()),
        other => BrokerRejection::Unavailable(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use auth::policy_admin::PolicyAdminError;

    use super::*;

    #[test]
    fn transaction_deadline_clamps_loose_lease_to_fixed_group_ceiling_and_preserves_tighter_bounds()
    {
        let origin = Instant::now();
        let loose_lease = origin + Duration::from_secs(60);
        let control = RequestControl::from_origin(origin, None);
        assert_eq!(
            effective_transaction_deadline(loose_lease, &control),
            origin + DEFAULT_REPLICATED_REQUEST_TIMEOUT,
            "60s controller lease must be shortened by the fixed-group call ceiling"
        );

        let tight_lease = origin + Duration::from_millis(250);
        assert_eq!(
            effective_transaction_deadline(tight_lease, &control),
            tight_lease,
            "tighter controller lease deadline must be preserved"
        );

        let tight_control =
            RequestControl::from_origin(origin, Some(origin + Duration::from_millis(100)));
        assert_eq!(
            effective_transaction_deadline(tight_lease, &tight_control),
            origin + Duration::from_millis(100),
            "tighter RequestControl deadline must win over lease deadline"
        );
    }

    #[test]
    fn placement_errors_preserve_policy_unknown_and_unavailability_boundaries() {
        assert_eq!(
            map_placement_error(PlacementResolutionError::Primary(PrimaryError::Policy(
                PolicyAdminError::Unauthenticated,
            ))),
            BrokerRejection::PolicyDenied
        );
        assert_eq!(
            map_placement_error(PlacementResolutionError::Primary(PrimaryError::Unknown)),
            BrokerRejection::MutationOutcomeUnknown
        );
        assert_eq!(
            map_placement_error(PlacementResolutionError::Primary(PrimaryError::Unavailable)),
            BrokerRejection::QuorumUnavailable
        );
    }
}
