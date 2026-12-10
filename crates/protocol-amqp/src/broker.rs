//! What the protocol edge needs from the broker.
//!
//! The edge submits commands and reports what came back. It never names a
//! storage backend, holds a state machine, or decides an order — that all sits
//! behind this trait, so replacing a single node's command bus with a Raft group
//! is invisible here.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use domain::{
    BrokerError, CommandKind, CommandOutcome, EntityBinding, EntityPath, NamespaceName,
    PlacementBoundAuthority, PlacementGroupTransaction, QueueTransaction, SessionDelivery,
    SessionHold, TransactionPlacement, TransactionTargetRole,
};
use tokio::{sync::Notify, time::Instant};

const CONTROL_PENDING: u8 = 0;
const CONTROL_CANCELLED: u8 = 1;
const CONTROL_ADMITTED: u8 = 2;

/// Caller-originated monotonic deadline and pre-admission cancellation gate.
///
/// The origin instant and optional deadline are captured once at ingress and
/// never restarted after queueing or forwarding. Cancellation is strictly
/// pre-admission: once an owner transitions the gate to admitted, cancellation
/// cannot retract or imply rollback of the admitted original.
#[derive(Clone, Debug)]
pub struct RequestControl {
    originated_at: Instant,
    deadline: Option<Instant>,
    state: Arc<AtomicU8>,
    notify: Arc<Notify>,
}

impl Default for RequestControl {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestControl {
    /// Captures the caller's monotonic ingress instant without an explicit deadline.
    pub fn new() -> Self {
        Self::from_origin(Instant::now(), None)
    }

    /// Captures an explicit caller-originated monotonic deadline.
    pub fn with_deadline(deadline: Instant) -> Self {
        Self::from_origin(Instant::now(), Some(deadline))
    }

    /// Constructs a control from an already-captured origin instant and optional deadline.
    pub fn from_origin(originated_at: Instant, deadline: Option<Instant>) -> Self {
        Self {
            originated_at,
            deadline,
            state: Arc::new(AtomicU8::new(CONTROL_PENDING)),
            notify: Arc::new(Notify::new()),
        }
    }

    /// When this request originated at ingress.
    pub fn originated_at(&self) -> Instant {
        self.originated_at
    }

    /// Explicit caller deadline, if one was supplied or materialized.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Resolves the caller's monotonic deadline bounded by `originated_at + max_timeout`.
    ///
    /// Tighter caller deadlines are preserved; looser or omitted deadlines clamp
    /// at `originated_at + max_timeout` so queued or forwarded work never restarts
    /// or exceeds the server's ingress-anchored ceiling.
    pub fn bounded_deadline(&self, max_timeout: Duration) -> Instant {
        let ceiling = self
            .originated_at
            .checked_add(max_timeout)
            .unwrap_or_else(|| self.originated_at + Duration::from_secs(60 * 60 * 24 * 365));
        match self.deadline {
            Some(deadline) => deadline.min(ceiling),
            None => ceiling,
        }
    }

    /// Materializes and clamps the deadline to `originated_at + max_timeout`
    /// while sharing the same cancellation gate.
    pub fn with_bounded_timeout(&self, max_timeout: Duration) -> Self {
        Self {
            originated_at: self.originated_at,
            deadline: Some(self.bounded_deadline(max_timeout)),
            state: Arc::clone(&self.state),
            notify: Arc::clone(&self.notify),
        }
    }

    /// Returns a view sharing the same cancellation gate, constrained to the
    /// earlier origin and tighter deadline.
    pub fn narrow(&self, originated_at: Instant, deadline: Option<Instant>) -> Self {
        let originated_at = self.originated_at.min(originated_at);
        let deadline = match (self.deadline, deadline) {
            (Some(current), Some(other)) => Some(current.min(other)),
            (Some(current), None) => Some(current),
            (None, Some(other)) => Some(other),
            (None, None) => None,
        };
        Self {
            originated_at,
            deadline,
            state: Arc::clone(&self.state),
            notify: Arc::clone(&self.notify),
        }
    }

    /// Cancels this request only if it has not yet crossed an admission gate.
    ///
    /// Returns `true` if cancellation definitely won before admission (or was
    /// already cancelled), and `false` once an owner has admitted the request.
    pub fn cancel_before_admission(&self) -> bool {
        match self.state.compare_exchange(
            CONTROL_PENDING,
            CONTROL_CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                self.notify.notify_waiters();
                true
            }
            Err(CONTROL_CANCELLED) => true,
            Err(_) => false,
        }
    }

    /// Atomically transitions the request across the admission gate if it has
    /// neither been cancelled nor expired.
    pub fn try_admit(&self) -> bool {
        if self.is_expired() {
            return false;
        }
        self.state
            .compare_exchange(
                CONTROL_PENDING,
                CONTROL_ADMITTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == CONTROL_CANCELLED
    }

    pub fn is_admitted(&self) -> bool {
        self.state.load(Ordering::Acquire) == CONTROL_ADMITTED
    }

    pub fn is_expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// Fails closed before admission when cancelled or expired.
    pub fn check_pre_admission(&self) -> Result<(), BrokerRejection> {
        if self.is_cancelled() {
            return Err(BrokerRejection::RequestRetired);
        }
        if self.is_expired() {
            return Err(BrokerRejection::QuorumUnavailable);
        }
        Ok(())
    }

    /// Resolves once pre-admission cancellation has occurred.
    pub async fn cancelled(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

/// Why a command did not produce an outcome.
///
/// The distinction matters on the wire: a refusal is the client's answer and
/// carries a condition it can act on, while an unavailable broker is the
/// node's problem and the client should try again elsewhere.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BrokerRejection {
    /// The broker considered the command and refused it.
    Refused(BrokerError),
    /// The request could not enter the configured broker's command path.
    InvalidRequest(String),
    /// The broker could not be reached, or failed for a reason of its own.
    Unavailable(String),
    /// The fixed group could not admit the request. A failed link binding
    /// should be retried by reattaching, before retaining link authority.
    QuorumUnavailable,
    /// Request custody retired before this command reached the broker.
    RequestRetired,
    /// The original may already have committed. It is unsafe to retry it.
    MutationOutcomeUnknown,
    /// Namespace policy denied the operation (revoked, stale epoch, expired, or insufficient role).
    PolicyDenied,
    /// A presented workload certificate's nonrenewable connection lease ended.
    #[cfg(feature = "workload-tls")]
    AuthorizationExpired,
}

impl std::fmt::Display for BrokerRejection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(error) => write!(formatter, "{error}"),
            Self::InvalidRequest(detail) => write!(formatter, "broker request refused: {detail}"),
            Self::Unavailable(detail) => write!(formatter, "broker unavailable: {detail}"),
            Self::QuorumUnavailable => {
                formatter.write_str("primary or quorum unavailable before admission")
            }
            Self::RequestRetired => formatter.write_str(
                "broker unavailable: management request retired before bound submission",
            ),
            Self::MutationOutcomeUnknown => formatter
                .write_str("mutation may have committed or applied; do not automatically resubmit"),
            Self::PolicyDenied => formatter.write_str("operation denied by namespace policy"),
            #[cfg(feature = "workload-tls")]
            Self::AuthorizationExpired => {
                formatter.write_str("connection authorization has expired")
            }
        }
    }
}

impl std::error::Error for BrokerRejection {}

impl BrokerRejection {
    /// The AMQP condition to report this as.
    pub fn condition(&self) -> &'static str {
        match self {
            Self::Refused(error) => crate::condition_for(error),
            Self::InvalidRequest(_) => crate::INVALID_FIELD,
            // Not the client's fault and worth retrying, which is what this
            // condition tells an SDK.
            Self::Unavailable(_) | Self::QuorumUnavailable | Self::RequestRetired => {
                crate::RESOURCE_LOCKED
            }
            Self::MutationOutcomeUnknown => crate::INTERNAL_ERROR,
            Self::PolicyDenied => "amqp:unauthorized-access",
            #[cfg(feature = "workload-tls")]
            Self::AuthorizationExpired => "amqp:unauthorized-access",
        }
    }
}

pub trait Broker: Clone + Send + Sync + 'static {
    /// Returns a connection-scoped broker view carrying the managed CBS
    /// connection's verified actor handle for owner-side revalidation.
    fn for_managed_connection(&self, _actor: crate::ManagedConnectionActor) -> Self {
        self.clone()
    }
    /// Whether this owner can discharge a standalone transaction. The
    /// replicated and capacity writers do not share this local contract.
    fn supports_queue_transactions(&self) -> bool {
        false
    }

    fn validate_queue_transaction_binding(
        &self,
        _binding: EntityBinding,
    ) -> impl Future<Output = Result<(), BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::InvalidRequest(
                "queue transactions are unsupported".into(),
            ))
        }
    }

    fn submit_queue_transaction(
        &self,
        _transaction: QueueTransaction,
    ) -> impl Future<Output = Result<(), BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::InvalidRequest(
                "queue transactions are unsupported".into(),
            ))
        }
    }

    /// Immutable placement-group identity when this broker serves the #537
    /// placement-group transaction profile. Returns `None` for local or
    /// unsupported owners so there is never an implicit local fallback.
    fn transaction_placement(&self) -> Option<TransactionPlacement> {
        None
    }

    fn validate_transaction_target(
        &self,
        _authority: PlacementBoundAuthority,
        _role: TransactionTargetRole,
    ) -> impl Future<Output = Result<(), BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::InvalidRequest(
                "placement-group transactions are unsupported".into(),
            ))
        }
    }

    fn submit_placement_group_transaction(
        &self,
        _transaction: PlacementGroupTransaction,
        _deadline: tokio::time::Instant,
    ) -> impl Future<Output = Result<(), BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::InvalidRequest(
                "placement-group transactions are unsupported".into(),
            ))
        }
    }

    /// Captures immutable authority on the broker owner. Unsupported adapters
    /// refuse; resolving names locally is not an equivalent implementation.
    fn bind_entity(
        &self,
        _namespace: NamespaceName,
        _entity: EntityPath,
    ) -> impl Future<Output = Result<EntityBinding, BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::Unavailable(
                "entity binding is unsupported".into(),
            ))
        }
    }

    /// Captures immutable authority under a caller-originated deadline and
    /// pre-admission cancellation gate.
    fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> impl Future<Output = Result<EntityBinding, BrokerRejection>> + Send {
        async move {
            control.check_pre_admission()?;
            self.bind_entity(namespace, entity).await
        }
    }

    /// Applies through captured authority, never through a name-based fallback.
    fn submit_bound(
        &self,
        _binding: EntityBinding,
        _kind: CommandKind,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send {
        async {
            Err(BrokerRejection::Unavailable(
                "bound submission is unsupported".into(),
            ))
        }
    }

    /// Applies through captured authority under a caller-originated deadline
    /// and pre-admission cancellation gate.
    fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send {
        async move {
            control.check_pre_admission()?;
            self.submit_bound(binding, kind).await
        }
    }

    /// Applies one command and reports what it produced.
    ///
    /// The future is required to be `Send` because a link is driven from a task
    /// the runtime may move between threads.
    fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send;

    /// Applies one command under a caller-originated deadline and pre-admission
    /// cancellation gate.
    fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send {
        async move {
            control.check_pre_admission()?;
            self.submit(namespace, entity, kind).await
        }
    }

    /// Resolves once something on the entity may have become deliverable.
    ///
    /// "May have": a wakeup is a hint to ask again, not a claim. Spurious
    /// wakeups are allowed, a wakeup for a message another link wins is
    /// expected, and a caller must pair this with its own timeout because a
    /// wakeup can be lost when several waiters share one entity.
    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl Future<Output = ()> + Send;
}

/// A session delivery keeps the grant that acquired its message lock.
pub(crate) async fn submit_delivery<B: Broker>(
    broker: &B,
    binding: &EntityBinding,
    kind: CommandKind,
    session: Option<&SessionHold>,
) -> Result<CommandOutcome, BrokerRejection> {
    let kind = wrap_delivery_command(kind, session)?;
    broker.submit_bound(binding.clone(), kind).await
}

/// Applies a delivery operation under a caller-originated [`RequestControl`],
/// preserving the original entity binding and any acquiring session hold.
pub(crate) async fn submit_delivery_with_control<B: Broker>(
    broker: &B,
    binding: &EntityBinding,
    kind: CommandKind,
    session: Option<&SessionHold>,
    control: RequestControl,
) -> Result<CommandOutcome, BrokerRejection> {
    let kind = wrap_delivery_command(kind, session)?;
    broker
        .submit_bound_with_control(binding.clone(), kind, control)
        .await
}

fn wrap_delivery_command(
    kind: CommandKind,
    session: Option<&SessionHold>,
) -> Result<CommandKind, BrokerRejection> {
    match session {
        Some(hold) => Ok(CommandKind::SessionDelivery(
            SessionDelivery::new(hold.clone(), kind)
                .ok_or_else(|| BrokerRejection::Unavailable("invalid delivery operation".into()))?,
        )),
        None => Ok(kind),
    }
}

/// Authority carried by a receiving link and its retained delivery capabilities.
/// Session holds keep the authority captured before their acceptance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ReceivingAuthority {
    Ordinary(EntityBinding),
    Session(EntityBinding),
}

impl ReceivingAuthority {
    pub(crate) fn binding(&self) -> &EntityBinding {
        match self {
            Self::Ordinary(binding) | Self::Session(binding) => binding,
        }
    }
    pub(crate) async fn submit<B: Broker>(
        &self,
        broker: &B,
        _namespace: NamespaceName,
        _entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        match self {
            Self::Ordinary(binding) | Self::Session(binding) => {
                broker.submit_bound(binding.clone(), kind).await
            }
        }
    }
    pub(crate) async fn submit_with_control<B: Broker>(
        &self,
        broker: &B,
        _namespace: NamespaceName,
        _entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        match self {
            Self::Ordinary(binding) | Self::Session(binding) => {
                broker
                    .submit_bound_with_control(binding.clone(), kind, control)
                    .await
            }
        }
    }
}

/// Opaque, owner-created authority for qualified synthetic-outcome fixtures.
#[cfg(test)]
pub(crate) fn test_binding(namespace: NamespaceName, entity: EntityPath) -> EntityBinding {
    let machine = domain::StateMachine::new(storage::MemoryStore::default());
    let (owner, subscription) = match crate::parse_attachment(entity.as_str()).unwrap() {
        crate::Attachment::Queue(owner) | crate::Attachment::DeadLetter(owner) => (owner, None),
        crate::Attachment::Subscription {
            topic,
            subscription,
        }
        | crate::Attachment::SubscriptionDeadLetter {
            topic,
            subscription,
        } => (topic, Some(subscription)),
    };
    machine
        .apply(&domain::Command::new(
            namespace.clone(),
            owner.clone(),
            domain::Timestamp::from_millis(0),
            if subscription.is_some() {
                CommandKind::CreateTopic {
                    config: domain::TopicConfig::default(),
                }
            } else {
                CommandKind::CreateQueue {
                    config: domain::QueueConfig::default(),
                }
            },
        ))
        .unwrap();
    if let Some(name) = subscription {
        machine
            .apply(&domain::Command::new(
                namespace.clone(),
                owner,
                domain::Timestamp::from_millis(0),
                CommandKind::CreateSubscription {
                    name,
                    config: domain::SubscriptionConfig::default(),
                },
            ))
            .unwrap();
    }
    machine.bind_entity(&namespace, &entity).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct NameOnly;

    impl Broker for NameOnly {
        async fn submit(
            &self,
            _: NamespaceName,
            _: EntityPath,
            _: CommandKind,
        ) -> Result<CommandOutcome, BrokerRejection> {
            panic!("bound operations must never forward to names");
        }

        async fn deliverable(&self, _: &NamespaceName, _: &EntityPath) {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn unsupported_bound_operations_fail_closed_without_name_fallback() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let binding = test_binding(namespace.clone(), entity.clone());
        assert!(matches!(
            NameOnly.bind_entity(namespace, entity).await,
            Err(BrokerRejection::Unavailable(_))
        ));
        assert!(matches!(
            NameOnly
                .submit_bound(binding, CommandKind::ActivateScheduled)
                .await,
            Err(BrokerRejection::Unavailable(_))
        ));
    }

    #[test]
    fn a_refusal_carries_the_condition_of_the_error_behind_it() {
        let refused = BrokerRejection::Refused(BrokerError::QueueNotFound);
        assert_eq!(refused.condition(), crate::NOT_FOUND);
        assert_eq!(refused.to_string(), BrokerError::QueueNotFound.to_string());
    }

    #[test]
    fn an_unreachable_broker_is_not_reported_as_the_clients_mistake() {
        let unavailable = BrokerRejection::Unavailable(String::from("stopped"));
        assert_eq!(unavailable.condition(), crate::RESOURCE_LOCKED);
        assert!(unavailable.to_string().contains("stopped"));
    }

    #[tokio::test(start_paused = true)]
    async fn request_control_preserves_origin_deadline_and_fences_admission() {
        let origin = Instant::now();
        let control = RequestControl::new();
        assert_eq!(control.originated_at(), origin);
        assert_eq!(control.deadline(), None);

        tokio::time::advance(Duration::from_secs(2)).await;
        // Materializing a 3-second bounded timeout after 2 seconds leaves 1 second,
        // never restarting a fresh 3-second window from the current instant.
        let materialized = control.with_bounded_timeout(Duration::from_secs(3));
        assert_eq!(
            materialized.deadline(),
            Some(origin + Duration::from_secs(3))
        );
        assert!(!materialized.is_expired());

        // Looser explicit caller deadlines clamp down to originated_at + max_timeout,
        // while tighter caller deadlines stay untouched.
        let loose = RequestControl::from_origin(origin, Some(origin + Duration::from_secs(3_600)));
        assert_eq!(
            loose.bounded_deadline(Duration::from_secs(3)),
            origin + Duration::from_secs(3)
        );
        assert_eq!(
            loose
                .with_bounded_timeout(Duration::from_secs(3))
                .deadline(),
            Some(origin + Duration::from_secs(3))
        );
        let tight = RequestControl::from_origin(origin, Some(origin + Duration::from_millis(500)));
        assert_eq!(
            tight.bounded_deadline(Duration::from_secs(3)),
            origin + Duration::from_millis(500)
        );

        // Narrowing never extends an existing tighter deadline.
        let narrowed = materialized.narrow(Instant::now(), Some(origin + Duration::from_secs(10)));
        assert_eq!(narrowed.deadline(), Some(origin + Duration::from_secs(3)));
        assert_eq!(narrowed.originated_at(), origin);

        // Pre-admission cancellation wins before admission and blocks try_admit.
        assert!(control.cancel_before_admission());
        assert!(materialized.is_cancelled());
        assert!(narrowed.is_cancelled());
        assert!(!materialized.try_admit());
        assert_eq!(
            materialized.check_pre_admission(),
            Err(BrokerRejection::RequestRetired)
        );

        // Once admitted, pre-admission cancellation cannot retract admission.
        let admitted = RequestControl::with_deadline(Instant::now() + Duration::from_secs(5));
        assert!(admitted.try_admit());
        assert!(admitted.is_admitted());
        assert!(!admitted.cancel_before_admission());
        assert!(!admitted.is_cancelled());

        // An expired request cannot cross try_admit.
        let expiring = RequestControl::with_deadline(Instant::now() + Duration::from_secs(1));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(expiring.is_expired());
        assert!(!expiring.try_admit());
        assert_eq!(
            expiring.check_pre_admission(),
            Err(BrokerRejection::QuorumUnavailable)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_broker_defaults_refuse_cancelled_and_expired_before_invocation() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let binding = test_binding(namespace.clone(), entity.clone());

        let cancelled = RequestControl::new();
        assert!(cancelled.cancel_before_admission());
        assert_eq!(
            NameOnly
                .submit_with_control(
                    namespace.clone(),
                    entity.clone(),
                    CommandKind::ActivateScheduled,
                    cancelled.clone(),
                )
                .await,
            Err(BrokerRejection::RequestRetired),
            "cancelled default submit must refuse before calling inner submit"
        );
        assert_eq!(
            NameOnly
                .bind_entity_with_control(namespace.clone(), entity.clone(), cancelled.clone())
                .await,
            Err(BrokerRejection::RequestRetired)
        );
        assert_eq!(
            NameOnly
                .submit_bound_with_control(
                    binding.clone(),
                    CommandKind::ActivateScheduled,
                    cancelled,
                )
                .await,
            Err(BrokerRejection::RequestRetired)
        );

        let expired = RequestControl::with_deadline(Instant::now());
        assert_eq!(
            NameOnly
                .submit_with_control(namespace, entity, CommandKind::ActivateScheduled, expired,)
                .await,
            Err(BrokerRejection::QuorumUnavailable)
        );
    }

    #[derive(Clone, Default)]
    struct RecordingBoundBroker {
        submitted: Arc<std::sync::Mutex<Vec<(EntityBinding, CommandKind)>>>,
    }

    impl Broker for RecordingBoundBroker {
        async fn submit(
            &self,
            _: NamespaceName,
            _: EntityPath,
            _: CommandKind,
        ) -> Result<CommandOutcome, BrokerRejection> {
            panic!("bound delivery helpers must never fall back to name-based submit");
        }

        async fn submit_bound(
            &self,
            binding: EntityBinding,
            kind: CommandKind,
        ) -> Result<CommandOutcome, BrokerRejection> {
            self.submitted.lock().unwrap().push((binding, kind));
            Ok(CommandOutcome::Completed)
        }

        async fn deliverable(&self, _: &NamespaceName, _: &EntityPath) {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delivery_and_receiving_authority_helpers_enforce_pre_admission_control() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let binding = test_binding(namespace.clone(), entity.clone());
        let session = SessionHold::new(
            domain::SessionId::new("cart").unwrap(),
            domain::LockToken::new(7),
        );
        let broker = RecordingBoundBroker::default();
        let complete = CommandKind::Complete {
            sequence: domain::SequenceNumber::new(3),
            lock_token: domain::LockToken::new(9),
        };

        let cancelled = RequestControl::new();
        assert!(cancelled.cancel_before_admission());
        assert_eq!(
            submit_delivery_with_control(
                &broker,
                &binding,
                complete.clone(),
                Some(&session),
                cancelled.clone(),
            )
            .await,
            Err(BrokerRejection::RequestRetired)
        );
        let expired = RequestControl::with_deadline(Instant::now());
        assert_eq!(
            submit_delivery_with_control(
                &broker,
                &binding,
                complete.clone(),
                Some(&session),
                expired.clone(),
            )
            .await,
            Err(BrokerRejection::QuorumUnavailable)
        );
        assert!(matches!(
            submit_delivery_with_control(
                &broker,
                &binding,
                CommandKind::ActivateScheduled,
                Some(&session),
                RequestControl::new(),
            )
            .await,
            Err(BrokerRejection::Unavailable(_))
        ));
        assert!(broker.submitted.lock().unwrap().is_empty());

        assert_eq!(
            submit_delivery_with_control(
                &broker,
                &binding,
                complete.clone(),
                Some(&session),
                RequestControl::new(),
            )
            .await,
            Ok(CommandOutcome::Completed)
        );
        let recorded = broker.submitted.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, binding);
        assert_eq!(
            recorded[0].1,
            CommandKind::SessionDelivery(SessionDelivery::new(session, complete).unwrap())
        );

        let ordinary = ReceivingAuthority::Ordinary(binding.clone());
        let held = ReceivingAuthority::Session(binding);
        for authority in [&ordinary, &held] {
            assert_eq!(
                authority
                    .submit_with_control(
                        &broker,
                        namespace.clone(),
                        entity.clone(),
                        CommandKind::ActivateScheduled,
                        cancelled.clone(),
                    )
                    .await,
                Err(BrokerRejection::RequestRetired)
            );
            assert_eq!(
                authority
                    .submit_with_control(
                        &broker,
                        namespace.clone(),
                        entity.clone(),
                        CommandKind::ActivateScheduled,
                        expired.clone(),
                    )
                    .await,
                Err(BrokerRejection::QuorumUnavailable)
            );
            assert_eq!(
                authority
                    .submit_with_control(
                        &broker,
                        namespace.clone(),
                        entity.clone(),
                        CommandKind::ActivateScheduled,
                        RequestControl::new(),
                    )
                    .await,
                Ok(CommandOutcome::Completed)
            );
        }
        assert_eq!(broker.submitted.lock().unwrap().len(), 3);
    }
}
