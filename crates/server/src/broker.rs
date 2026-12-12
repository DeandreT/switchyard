//! The one owner of the state machine.
//!
//! [`domain::StateMachine::apply`] reads the records a command touches and then
//! commits one batch. That is atomic against a crash but not against a second
//! caller: two threads applying at once can both read the same counter and both
//! write from it, so one message's sequence number silently overwrites another's.
//! Every command therefore goes through a single owner thread, and callers hand
//! it work rather than touching the machine themselves.
//!
//! That is also the shape consensus imposes later. A replicated node takes its
//! order from the log instead of from this channel, but there is still exactly
//! one thing applying commands in one order.
//!
//! A request carries the command's *intent*, not a finished command. Stamping
//! happens on the owner thread, because a timestamp chosen before queueing could
//! reach the machine out of order and be refused.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
    thread::{self, JoinHandle},
    time::Duration,
};

use admin_api::{
    EntityTarget, ServiceError, UnsupportedFeature,
    atom::{
        https::Refusal,
        queue::QueueWrite,
        rules::{RuleMutation, RuleQuery},
        subscription::SubscriptionWrite,
        topic::{FiniteTopicWrite, TopicWrite},
    },
    native_rules,
};
use cluster::consensus::driver::primary::{MAX_READY_SEQUENCES, PrimaryError, PrimaryRouter};
use domain::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogKind, AdminCatalogPage, CommandKind,
    CommandOutcome, EntityBinding, EntityBindingKind, EntityPath, NamespaceName, QueueConfig,
    QueueTransaction, RuleDefinition, SequenceNumber, SubscriptionConfig, SubscriptionName,
    Timestamp, TopicConfig,
};
use protocol_amqp::RequestControl;
use storage::StateStore;
use thiserror::Error;
use tokio::sync::Notify;
use tracing::debug;

use crate::{AdminError, Clock, LocalProposer, ProposeError};

mod admin_retirement;
use admin_retirement::Cleanup;
pub use admin_retirement::{RetirementError, RetirementReceipt, RetirementStart, RetirementStatus};
mod owner_adapter;
use owner_adapter::{LocalAdapter, OwnerAdapter};
#[cfg(feature = "capacity-conservation-test-support")]
pub(crate) mod capacity_test_adapter;
mod fair;
mod finite_topic;
pub use fair::{FairBroker, FairConfigError};
use fair::{Lane, Schedule};
mod placement_transaction;
pub use placement_transaction::PlacementGroupTransactionBroker;
mod replicated_adapter;
mod subscription_rules;
pub use replicated_adapter::DEFAULT_REPLICATED_REQUEST_TIMEOUT;
use replicated_adapter::ReplicatedAdapter;

tokio::task_local! {
    static CALL_CONTEXT: RequestControl;
}

/// Runs `future` with a caller-originated [`RequestControl`] active for any
/// [`BrokerHandle`] calls made on this task (for example across trait
/// boundaries such as `EntityBackend` or Atom handlers).
pub async fn with_request_control<F: std::future::Future>(
    control: RequestControl,
    future: F,
) -> F::Output {
    CALL_CONTEXT.scope(control, future).await
}

pub(crate) fn current_request_control() -> RequestControl {
    CALL_CONTEXT
        .try_with(Clone::clone)
        .unwrap_or_else(|_| RequestControl::new())
}

/// Commands that may be waiting ahead of a caller's own.
///
/// Bounded, so a flood of clients cannot grow the queue without limit. A full
/// queue makes senders wait, which is the backpressure the protocol edge turns
/// into flow control.
const COMMAND_QUEUE_DEPTH: usize = 1_024;

struct QueuedRequest {
    request: Request,
    control: RequestControl,
}

impl QueuedRequest {
    fn stop() -> Self {
        Self {
            request: Request::Stop,
            control: RequestControl::new(),
        }
    }
}

enum Request {
    FiniteTopicWrite {
        namespace: NamespaceName,
        path: EntityPath,
        write: FiniteTopicWrite,
        reply: flume::Sender<Result<TopicConfig, AdminError>>,
    },
    AtomQueueWrite {
        namespace: NamespaceName,
        path: EntityPath,
        write: QueueWrite,
        reply: flume::Sender<Result<QueueConfig, AdminError>>,
    },
    AtomTopicWrite {
        namespace: NamespaceName,
        path: EntityPath,
        write: TopicWrite,
        reply: flume::Sender<Result<TopicConfig, AdminError>>,
    },
    AtomSubscriptionWrite {
        namespace: NamespaceName,
        topic: EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
        reply: flume::Sender<Result<SubscriptionConfig, AdminError>>,
    },
    AtomRuleRead {
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        query: RuleQuery,
        reply: flume::Sender<Result<Vec<RuleDefinition>, Refusal>>,
    },
    AtomRuleWrite {
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        mutation: RuleMutation,
        reply: flume::Sender<Result<Vec<u8>, Refusal>>,
    },
    NativeSubscriptionRules {
        scope: native_rules::Scope,
        operation: native_rules::Operation,
        reply: flume::Sender<Result<native_rules::Reply, native_rules::Error>>,
    },
    AdminGet {
        namespace: NamespaceName,
        target: EntityTarget,
        reply: flume::Sender<Result<Option<AdminCatalogEntry>, AdminError>>,
    },
    AdminList {
        namespace: NamespaceName,
        kind: AdminCatalogKind,
        after: Option<AdminCatalogCursor>,
        limit: usize,
        reply: flume::Sender<Result<AdminCatalogPage, AdminError>>,
    },
    NativeEntityUpdate {
        namespace: NamespaceName,
        path: EntityPath,
        command: Box<CommandKind>,
        reply: flume::Sender<Result<CommandOutcome, AdminError>>,
    },
    AdminRetire {
        expected_kind: EntityBindingKind,
        binding: EntityBinding,
        reply: flume::Sender<Result<RetirementStart, RetirementError>>,
    },
    AdminRetirementStatus {
        receipt: RetirementReceipt,
        reply: flume::Sender<Result<RetirementStatus, RetirementError>>,
    },
    Bind {
        namespace: NamespaceName,
        entity: EntityPath,
        reply: flume::Sender<Result<EntityBinding, ProposeError>>,
    },
    ReadySequences {
        namespace: NamespaceName,
        entity: EntityPath,
        limit: usize,
        reply: flume::Sender<Result<Vec<SequenceNumber>, ProposeError>>,
    },
    ApplyBound {
        binding: EntityBinding,
        kind: Box<CommandKind>,
        reply: flume::Sender<Result<CommandOutcome, ProposeError>>,
        receipt_trace: tracing::Span,
    },
    ApplyQueueTransaction {
        transaction: QueueTransaction,
        reply: flume::Sender<Result<(), protocol_amqp::BrokerRejection>>,
    },
    ValidateQueueTransactionBinding {
        binding: EntityBinding,
        reply: flume::Sender<Result<(), protocol_amqp::BrokerRejection>>,
    },
    Apply {
        namespace: NamespaceName,
        entity: EntityPath,
        kind: Box<CommandKind>,
        reply: flume::Sender<Result<CommandOutcome, ProposeError>>,
    },
    /// Reading which queues exist does not race the way applying does, but it
    /// goes through the owner anyway so that a handle needs no type parameter
    /// and the protocol edge never has to name a backend.
    ListQueues {
        after: Option<(NamespaceName, EntityPath)>,
        limit: usize,
        reply: flume::Sender<Result<Vec<(NamespaceName, EntityPath)>, ProposeError>>,
    },
    /// Topics are catalogued separately because only scheduled activation runs
    /// against them; queue expiry and lock maintenance do not apply.
    ListTopics {
        after: Option<(NamespaceName, EntityPath)>,
        limit: usize,
        reply: flume::Sender<Result<Vec<(NamespaceName, EntityPath)>, ProposeError>>,
    },
    /// The highest timestamp the machine has applied. Readiness and
    /// diagnostics need it, and it is what a caller compares its own clock
    /// against.
    LastApplied {
        reply: flume::Sender<Result<Timestamp, ProposeError>>,
    },
    Stop,
}

/// Wakes the links waiting on an entity when a command makes it worth asking
/// again.
///
/// One notify per entity, permit-style: a notification with nobody waiting is
/// kept and satisfies the next waiter immediately, which is what closes the gap
/// between a receive that found nothing and the wait that follows it.
#[derive(Debug, Default)]
struct Watchers {
    entities: Mutex<HashMap<(NamespaceName, EntityPath), Arc<Notify>>>,
}

impl Watchers {
    fn watch(&self, namespace: &NamespaceName, entity: &EntityPath) -> Arc<Notify> {
        let mut entities = self
            .entities
            .lock()
            .expect("the watcher lock is not poisoned");
        Arc::clone(
            entities
                .entry((namespace.clone(), entity.clone()))
                .or_default(),
        )
    }

    fn notify(&self, namespace: &NamespaceName, entity: &EntityPath) {
        let entities = self
            .entities
            .lock()
            .expect("the watcher lock is not poisoned");
        // Nothing is created here: an entity nobody has ever waited on needs no
        // notification.
        if let Some(notify) = entities.get(&(namespace.clone(), entity.clone())) {
            notify.notify_one();
        }
    }

    /// Wakes the concrete receive paths made deliverable by an outcome.
    ///
    /// A queue command affects the entity it was submitted against. A topic
    /// publish is different: the topic itself is never receivable, and fanout
    /// may populate several subscriptions. The domain returns those paths so
    /// every already-waiting subscription link gets its own permit.
    fn notify_outcome(
        &self,
        namespace: &NamespaceName,
        submitted_entity: &EntityPath,
        outcome: &CommandOutcome,
    ) {
        match outcome {
            CommandOutcome::Published { subscriptions, .. } => {
                for entity in subscriptions {
                    self.notify(namespace, entity);
                }
            }
            CommandOutcome::ScheduledActivated {
                deliverable_entities,
                ..
            }
            | CommandOutcome::TransactionCommitted {
                deliverable_entities,
                ..
            } => {
                for entity in deliverable_entities {
                    self.notify(namespace, entity);
                }
            }
            outcome if makes_deliverable(outcome) => {
                self.notify(namespace, submitted_entity);
            }
            _ => {}
        }
    }
}

/// Whether applying this outcome may have made something deliverable, which is
/// what a waiting link wants to be woken for.
fn makes_deliverable(outcome: &CommandOutcome) -> bool {
    match outcome {
        CommandOutcome::Sent { .. } => true,
        CommandOutcome::DuplicateSuppressed { .. } => false,
        CommandOutcome::BatchSent { stored, .. } => *stored > 0,
        CommandOutcome::Abandoned { dead_lettered } => !dead_lettered,
        CommandOutcome::LocksExpired {
            returned_to_ready, ..
        }
        | CommandOutcome::LocksExpiredWithReschedules {
            returned_to_ready, ..
        } => *returned_to_ready > 0,
        CommandOutcome::SessionReleased => true,
        CommandOutcome::SessionLocksExpired { released } => *released > 0,
        _ => false,
    }
}

/// A cheap, shared way to reach the broker.
///
/// Cloning is how every connection, link, and timer gets one; they all queue
/// onto the same owner.
#[derive(Clone, Debug)]
pub struct BrokerHandle {
    pub(crate) timer_ingress: Option<cluster::consensus::driver::primary::IngressToken>,
    pub(crate) timer_view: Option<Arc<crate::observability::View>>,
    requests: Arc<RequestSlot>,
    fair_wake: Option<flume::Sender<()>>,
    watchers: Arc<Watchers>,
    retirement_namespace: Option<NamespaceName>,
    supports_queue_transactions: bool,
    allows_native_admin_create: bool,
    default_request_timeout: Option<Duration>,
}

/// The one request sender every handle shares, emptied when the broker stops.
///
/// Flume keeps a buffered request, and the reply sender inside it, for as long
/// as any request sender lives. If every handle kept its own sender, a caller
/// whose request was queued behind `Stop` would wait for a reply until the last
/// handle anywhere in the process dropped. Handles instead borrow a sender only
/// to queue a request and drop it before waiting. Once the broker empties this
/// slot and its owner exits, no sender remains, so the channel and the requests
/// still buffered in it are freed and their callers see
/// [`SubmitError::BrokerStopped`].
#[derive(Debug)]
struct RequestSlot(RwLock<Option<flume::Sender<QueuedRequest>>>);

impl RequestSlot {
    fn sender(&self) -> Option<flume::Sender<QueuedRequest>> {
        // A poisoned slot reports a stopped broker rather than guessing.
        self.0.read().ok().and_then(|sender| sender.clone())
    }

    fn take(&self) -> Option<flume::Sender<QueuedRequest>> {
        match self.0.write() {
            Ok(mut sender) => sender.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        }
    }
}

impl BrokerHandle {
    pub(crate) fn allows_native_admin_create(&self) -> bool {
        self.allows_native_admin_create
    }

    fn current_control(&self, explicit: Option<RequestControl>) -> RequestControl {
        let base = explicit
            .or_else(|| CALL_CONTEXT.try_with(Clone::clone).ok())
            .unwrap_or_default();
        match self.default_request_timeout {
            Some(timeout) => base.with_bounded_timeout(timeout),
            None => base,
        }
    }

    /// Queues `request`, dropping the borrowed sender before the caller waits
    /// for its reply; see [`RequestSlot`].
    async fn enqueue(&self, request: Request) -> Result<(), SubmitError> {
        let control = self.current_control(None);
        self.enqueue_with_control(request, control).await
    }

    async fn enqueue_with_control(
        &self,
        request: Request,
        control: RequestControl,
    ) -> Result<(), SubmitError> {
        let is_stop = matches!(request, Request::Stop);
        if !is_stop && (control.is_cancelled() || control.is_expired()) {
            return Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable,
            )));
        }
        let requests = self.requests.sender().ok_or(SubmitError::BrokerStopped)?;
        let deadline = (!is_stop).then(|| control.deadline()).flatten();
        let watcher = control.clone();
        let queued = QueuedRequest { request, control };
        if let Some(wake) = &self.fair_wake {
            return fair::enqueue(&requests, queued, wake);
        }
        if is_stop {
            return requests
                .send_async(queued)
                .await
                .map_err(|_| SubmitError::BrokerStopped);
        }
        let send = requests.send_async(queued);
        match deadline {
            Some(deadline) => {
                tokio::select! {
                    biased;
                    () = watcher.cancelled() => Err(SubmitError::Propose(ProposeError::Primary(
                        PrimaryError::Unavailable,
                    ))),
                    result = tokio::time::timeout_at(deadline, send) => match result {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(_)) => Err(SubmitError::BrokerStopped),
                        Err(_) => Err(SubmitError::Propose(ProposeError::Primary(
                            PrimaryError::Unavailable,
                        ))),
                    },
                }
            }
            None => {
                tokio::select! {
                    biased;
                    () = watcher.cancelled() => Err(SubmitError::Propose(ProposeError::Primary(
                        PrimaryError::Unavailable,
                    ))),
                    result = send => result.map_err(|_| SubmitError::BrokerStopped),
                }
            }
        }
    }

    #[cfg(test)]
    fn enqueue_blocking(&self, request: Request) -> Result<(), SubmitError> {
        let control = self.current_control(None);
        self.enqueue_blocking_with_control(request, control)
    }

    fn enqueue_blocking_with_control(
        &self,
        request: Request,
        control: RequestControl,
    ) -> Result<(), SubmitError> {
        let is_stop = matches!(request, Request::Stop);
        if !is_stop && (control.is_cancelled() || control.is_expired()) {
            return Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable,
            )));
        }
        let requests = self.requests.sender().ok_or(SubmitError::BrokerStopped)?;
        let queued = QueuedRequest { request, control };
        if let Some(wake) = &self.fair_wake {
            return fair::enqueue(&requests, queued, wake);
        }
        if is_stop {
            return requests
                .send(queued)
                .map_err(|_| SubmitError::BrokerStopped);
        }
        match queued.control.deadline() {
            Some(deadline) => {
                requests
                    .send_deadline(queued, deadline.into_std())
                    .map_err(|error| match error {
                        flume::SendTimeoutError::Timeout(_) => {
                            SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable))
                        }
                        flume::SendTimeoutError::Disconnected(_) => SubmitError::BrokerStopped,
                    })
            }
            None => requests
                .send(queued)
                .map_err(|_| SubmitError::BrokerStopped),
        }
    }

    pub(crate) async fn atom_queue_write(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: QueueWrite,
    ) -> Result<QueueConfig, AdminError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::AtomQueueWrite {
            namespace,
            path,
            write,
            reply,
        })
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    pub(crate) async fn atom_topic_write(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: TopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::AtomTopicWrite {
            namespace,
            path,
            write,
            reply,
        })
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    pub(crate) async fn atom_subscription_write(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
    ) -> Result<SubscriptionConfig, AdminError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::AtomSubscriptionWrite {
            namespace,
            topic,
            name,
            write,
            reply,
        })
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    pub(crate) async fn atom_rule_read(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        query: RuleQuery,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        let control = self.current_control(None);
        let (reply, result) = flume::bounded(1);
        self.enqueue_with_control(
            Request::AtomRuleRead {
                namespace,
                topic,
                subscription,
                query,
                reply,
            },
            control.clone(),
        )
        .await
        .map_err(|error| atom_enqueue_refusal(error, &control))?;
        result.recv_async().await.map_err(|_| Refusal::Retiring)?
    }

    pub(crate) async fn atom_rule_write(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        mutation: RuleMutation,
    ) -> Result<Vec<u8>, Refusal> {
        let control = self.current_control(None);
        let (reply, result) = flume::bounded(1);
        self.enqueue_with_control(
            Request::AtomRuleWrite {
                namespace,
                topic,
                subscription,
                mutation,
                reply,
            },
            control.clone(),
        )
        .await
        .map_err(|error| atom_enqueue_refusal(error, &control))?;
        result.recv_async().await.map_err(|_| Refusal::Retiring)?
    }

    pub(crate) async fn admin_get(
        &self,
        namespace: NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        let control = self.current_control(None);
        self.admin_get_with_control(namespace, target, control)
            .await
    }

    pub(crate) async fn admin_get_with_control(
        &self,
        namespace: NamespaceName,
        target: EntityTarget,
        control: RequestControl,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        let control = self.current_control(Some(control));
        let (reply, result) = flume::bounded(1);
        self.enqueue_with_control(
            Request::AdminGet {
                namespace,
                target,
                reply,
            },
            control,
        )
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    pub(crate) async fn admin_list(
        &self,
        namespace: NamespaceName,
        kind: AdminCatalogKind,
        after: Option<AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        let control = self.current_control(None);
        self.admin_list_with_control(namespace, kind, after, limit, control)
            .await
    }

    pub(crate) async fn admin_list_with_control(
        &self,
        namespace: NamespaceName,
        kind: AdminCatalogKind,
        after: Option<AdminCatalogCursor>,
        limit: usize,
        control: RequestControl,
    ) -> Result<AdminCatalogPage, AdminError> {
        let control = self.current_control(Some(control));
        let (reply, result) = flume::bounded(1);
        self.enqueue_with_control(
            Request::AdminList {
                namespace,
                kind,
                after,
                limit,
                reply,
            },
            control,
        )
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    /// Applies a command, blocking the calling thread until it commits.
    ///
    /// For callers with a thread of their own, such as the timer worker. An
    /// async caller uses [`BrokerHandle::submit`] instead, since this would hold
    /// an executor thread for the length of an fsync.
    pub fn submit_blocking(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(None);
        self.submit_blocking_with_control(namespace, entity, kind, control)
    }

    /// Applies a command on a blocking thread under a caller-originated [`RequestControl`].
    pub fn submit_blocking_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, outcome) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::Apply {
                namespace,
                entity,
                kind: Box::new(kind),
                reply,
            },
            control,
        )?;
        outcome
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Applies a command without blocking the caller's executor.
    pub async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(None);
        self.submit_with_control(namespace, entity, kind, control)
            .await
    }

    /// Applies a command under a caller-originated monotonic deadline and
    /// pre-admission cancellation gate.
    pub async fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, outcome) = flume::bounded(1);
        self.enqueue_with_control(
            Request::Apply {
                namespace,
                entity,
                kind: Box::new(kind),
                reply,
            },
            control,
        )
        .await?;
        outcome
            .recv_async()
            .await
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Resolves a live entity binding on the owner without stamping a command.
    pub fn bind_entity_blocking(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, SubmitError> {
        let control = self.current_control(None);
        self.bind_entity_blocking_with_control(namespace, entity, control)
    }

    /// Resolves a live entity binding on a blocking thread under [`RequestControl`].
    pub fn bind_entity_blocking_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, binding) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::Bind {
                namespace,
                entity,
                reply,
            },
            control,
        )?;
        binding
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Resolves a live entity binding without blocking the caller's executor.
    pub async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, SubmitError> {
        let control = self.current_control(None);
        self.bind_entity_with_control(namespace, entity, control)
            .await
    }

    /// Resolves a live entity binding under a caller-originated [`RequestControl`].
    pub async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, binding) = flume::bounded(1);
        self.enqueue_with_control(
            Request::Bind {
                namespace,
                entity,
                reply,
            },
            control,
        )
        .await?;
        binding
            .recv_async()
            .await
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Probes ready sequence numbers through the owner's consistent read path
    /// without acquiring any message locks or sampling the primary clock.
    pub async fn ready_sequences(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, SubmitError> {
        let control = self.current_control(None);
        self.ready_sequences_with_control(namespace, entity, limit, control)
            .await
    }

    /// Probes ready sequence numbers under a caller-originated [`RequestControl`].
    pub async fn ready_sequences_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        limit: usize,
        control: RequestControl,
    ) -> Result<Vec<SequenceNumber>, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, sequences) = flume::bounded(1);
        self.enqueue_with_control(
            Request::ReadySequences {
                namespace,
                entity,
                limit,
                reply,
            },
            control,
        )
        .await?;
        sequences
            .recv_async()
            .await
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Probes ready sequence numbers on a blocking thread without acquiring locks.
    pub fn ready_sequences_blocking(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, SubmitError> {
        let control = self.current_control(None);
        let (reply, sequences) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::ReadySequences {
                namespace,
                entity,
                limit,
                reply,
            },
            control,
        )?;
        sequences
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Applies a command through its retained entity binding on the owner.
    pub fn submit_bound_blocking(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(None);
        self.submit_bound_blocking_with_control(binding, kind, control)
    }

    /// Applies a bound command on a blocking thread under [`RequestControl`].
    pub fn submit_bound_blocking_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, outcome) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::ApplyBound {
                binding,
                kind: Box::new(kind),
                reply,
                receipt_trace: tracing::Span::none(),
            },
            control,
        )?;
        outcome
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Applies a bound command without blocking the caller's executor.
    pub async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(None);
        self.submit_bound_with_control(binding, kind, control).await
    }

    /// Applies a bound command under a caller-originated [`RequestControl`].
    pub async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, outcome) = flume::bounded(1);
        let receipt_trace = match kind {
            CommandKind::Receive { .. } | CommandKind::ReceiveUnderSessionLock { .. } => {
                tracing::Span::current()
            }
            _ => tracing::Span::none(),
        };
        self.enqueue_with_control(
            Request::ApplyBound {
                binding,
                kind: Box::new(kind),
                reply,
                receipt_trace,
            },
            control,
        )
        .await?;
        outcome
            .recv_async()
            .await
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// The highest timestamp the machine has applied.
    pub fn last_applied_blocking(&self) -> Result<Timestamp, SubmitError> {
        let control = self.current_control(None);
        self.last_applied_blocking_with_control(control)
    }

    /// The highest timestamp the machine has applied, under [`RequestControl`].
    pub fn last_applied_blocking_with_control(
        &self,
        control: RequestControl,
    ) -> Result<Timestamp, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, applied) = flume::bounded(1);
        self.enqueue_blocking_with_control(Request::LastApplied { reply }, control)?;
        applied
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Subscribes to a possible delivery change; callers must recheck through
    /// their retained authority rather than treating a wakeup as permission.
    pub fn wait_until_deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl std::future::Future<Output = ()> + Send {
        let notify = self.watchers.watch(namespace, entity);
        async move { notify.notified().await }
    }

    pub(crate) fn notify_deliverable(&self, namespace: &NamespaceName, entity: &EntityPath) {
        self.watchers.notify(namespace, entity);
    }

    /// Every queue in the store, up to `limit`, in key order.
    pub fn queues_blocking(
        &self,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, SubmitError> {
        self.queues_after_blocking(None, limit)
    }

    /// Queues strictly after `after`, up to `limit`, in key order.
    pub fn queues_after_blocking(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, SubmitError> {
        let control = self.current_control(None);
        self.queues_after_blocking_with_control(after, limit, control)
    }

    /// Queues strictly after `after`, up to `limit`, under [`RequestControl`].
    pub fn queues_after_blocking_with_control(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        control: RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, queues) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::ListQueues {
                after: after.cloned(),
                limit,
                reply,
            },
            control,
        )?;
        queues
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }

    /// Topics strictly after `after`, up to `limit`, in key order.
    pub fn topics_after_blocking(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, SubmitError> {
        let control = self.current_control(None);
        self.topics_after_blocking_with_control(after, limit, control)
    }

    /// Topics strictly after `after`, up to `limit`, under [`RequestControl`].
    pub fn topics_after_blocking_with_control(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        control: RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, SubmitError> {
        let control = self.current_control(Some(control));
        let (reply, topics) = flume::bounded(1);
        self.enqueue_blocking_with_control(
            Request::ListTopics {
                after: after.cloned(),
                limit,
                reply,
            },
            control,
        )?;
        topics
            .recv()
            .map_err(|_| SubmitError::BrokerStopped)?
            .map_err(SubmitError::Propose)
    }
}

/// The owner thread, and the handle onto it.
#[derive(Debug)]
pub struct Broker {
    handle: BrokerHandle,
    owner: Option<JoinHandle<()>>,
}

impl Broker {
    /// Starts the owner thread for `proposer`.
    pub fn spawn<S: StateStore, C: Clock>(proposer: LocalProposer<S, C>) -> Self {
        Self::spawn_core(LocalAdapter(proposer), None)
    }

    /// Explicit local owner mode for transport-free administration. This owner
    /// resumes persisted retirement jobs only in the supplied namespace.
    pub fn spawn_with_admin_retirement<S: StateStore, C: Clock>(
        proposer: LocalProposer<S, C>,
        namespace: NamespaceName,
    ) -> Self {
        Self::spawn_core(LocalAdapter(proposer), Some(Cleanup::new(namespace)))
    }

    /// Explicit local replication path. The replica owners and their runtime
    /// must outlive the broker; clones retain only the common request sender.
    pub fn spawn_replicated(router: PrimaryRouter, runtime: tokio::runtime::Handle) -> Self {
        let token = router.ingress_token();
        let mut broker = Self::spawn_core(ReplicatedAdapter::new(router, runtime), None);
        broker.handle.timer_ingress = token;
        broker
    }

    /// Explicit nondefault-feature test path. Normal spawn always selects the
    /// ordinary adapter, including in all-features builds of the shipped node.
    #[cfg(feature = "capacity-conservation-test-support")]
    pub fn spawn_capacity_test<S: StateStore, C: Clock>(
        proposer: capacity_test_adapter::CapacityTestProposer<S, C>,
    ) -> Self {
        Self::spawn_core(proposer, None)
    }

    fn spawn_core(proposer: impl OwnerAdapter, cleanup: Option<Cleanup>) -> Self {
        let (mut handle, lane) = Lane::new(proposer, COMMAND_QUEUE_DEPTH, None);
        handle.retirement_namespace = cleanup.as_ref().map(|cleanup| cleanup.namespace().clone());
        let owner = Self::start_owner(vec![lane], cleanup, None);
        Self {
            handle,
            owner: Some(owner),
        }
    }

    fn start_owner<P: OwnerAdapter>(
        mut lanes: Vec<Lane<P>>,
        mut cleanup: Option<Cleanup>,
        mut schedule: Option<Schedule>,
    ) -> JoinHandle<()> {
        thread::Builder::new()
            .name(String::from("switchyard-broker"))
            .spawn(move || {
                loop {
                    let (index, queued) = match (&mut schedule, &mut cleanup) {
                        (Some(fair), _) => match fair.next(&lanes) {
                            Some(turn) => turn,
                            None => break,
                        },
                        (None, Some(cleanup)) => match cleanup.receive(&lanes[0].incoming) {
                            Ok(Some(queued)) => (0, queued),
                            Ok(None) => {
                                cleanup.run_due(&mut lanes[0].proposer);
                                continue;
                            }
                            Err(_) => break,
                        },
                        (None, None) => match lanes[0].incoming.recv() {
                            Ok(queued) => (0, queued),
                            Err(_) => break,
                        },
                    };
                    let QueuedRequest { request, control } = queued;
                    let Lane {
                        proposer, watching, ..
                    } = &mut lanes[index];
                    match request {
                        Request::FiniteTopicWrite {
                            namespace,
                            path,
                            write,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.write_finite_topic_with_context(
                                    &namespace, &path, write, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AtomQueueWrite {
                            namespace,
                            path,
                            write,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.atom_queue_write_with_context(
                                    &namespace, &path, write, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AtomTopicWrite {
                            namespace,
                            path,
                            write,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.atom_topic_write_with_context(
                                    &namespace, &path, write, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AtomSubscriptionWrite {
                            namespace,
                            topic,
                            name,
                            write,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.atom_subscription_write_with_context(
                                    &namespace, &topic, name, write, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AtomRuleRead {
                            namespace,
                            topic,
                            subscription,
                            query,
                            reply,
                        } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(pre_admission_atom_refusal(&control))
                            } else {
                                proposer.atom_rule_read_with_context(
                                    &namespace,
                                    &topic,
                                    &subscription,
                                    query,
                                    &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AtomRuleWrite {
                            namespace,
                            topic,
                            subscription,
                            mutation,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_atom_refusal(&control))
                            } else {
                                proposer.atom_rule_write_with_context(
                                    &namespace,
                                    &topic,
                                    &subscription,
                                    mutation,
                                    &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::NativeSubscriptionRules {
                            scope,
                            operation,
                            reply,
                        } => {
                            let is_read = matches!(
                                operation,
                                native_rules::Operation::Get(_)
                                    | native_rules::Operation::List { .. }
                            );
                            let admitted = if is_read {
                                !(control.is_cancelled() || control.is_expired())
                            } else {
                                control.try_admit()
                            };
                            let result = if !admitted {
                                Err(native_rules::Error::Unavailable)
                            } else {
                                proposer.native_subscription_rules_with_context(
                                    scope, operation, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AdminGet {
                            namespace,
                            target,
                            reply,
                        } => {
                            // Both queue/topic probes are inside this one owner
                            // turn; no queued mutation can run between them.
                            let entry = if control.is_cancelled() || control.is_expired() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.admin_get_with_context(&namespace, target, &control)
                            };
                            let _ = reply.send(entry);
                        }
                        Request::AdminList {
                            namespace,
                            kind,
                            after,
                            limit,
                            reply,
                        } => {
                            let page = if control.is_cancelled() || control.is_expired() {
                                Err(pre_admission_admin_error())
                            } else {
                                proposer.admin_list_with_context(
                                    &namespace,
                                    kind,
                                    after.as_ref(),
                                    limit,
                                    &control,
                                )
                            };
                            let _ = reply.send(page);
                        }
                        Request::NativeEntityUpdate {
                            namespace,
                            path,
                            command,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_admin_error())
                            } else {
                                admin_retirement::update(
                                    proposer, &namespace, path, *command, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::AdminRetire {
                            expected_kind,
                            binding,
                            reply,
                        } => {
                            let result = if !control.try_admit() {
                                Err(RetirementError::Propose(PrimaryError::Unavailable.into()))
                            } else {
                                Cleanup::authorize(cleanup.as_ref(), expected_kind, &binding)
                                    .and_then(|()| {
                                        proposer.admin_retire_with_context(binding, &control)
                                    })
                            };
                            let _ = reply.send(result);
                        }
                        Request::AdminRetirementStatus { receipt, reply } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(RetirementError::Propose(PrimaryError::Unavailable.into()))
                            } else {
                                Cleanup::authorize(
                                    cleanup.as_ref(),
                                    receipt.binding().kind(),
                                    receipt.binding(),
                                )
                                .and_then(|()| {
                                    proposer.admin_retirement_status_with_context(receipt, &control)
                                })
                            };
                            let _ = reply.send(result);
                        }
                        Request::Bind {
                            namespace,
                            entity,
                            reply,
                        } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.bind_entity_with_context(&namespace, &entity, &control)
                            };
                            let _ = reply.send(result);
                        }
                        Request::ReadySequences {
                            namespace,
                            entity,
                            limit,
                            reply,
                        } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.ready_sequences_with_context(
                                    &namespace, &entity, limit, &control,
                                )
                            };
                            let _ = reply.send(result);
                        }
                        Request::ApplyBound {
                            binding,
                            kind,
                            reply,
                            receipt_trace,
                        } => {
                            let outcome = if !control.try_admit() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                receipt_trace.in_scope(|| {
                                    proposer.propose_bound_with_context(&binding, *kind, &control)
                                })
                            };
                            if let Ok(outcome) = outcome.as_ref() {
                                watching.notify_outcome(
                                    binding.namespace(),
                                    binding.target(),
                                    outcome,
                                );
                            }
                            let _ = reply.send(outcome);
                        }
                        Request::ApplyQueueTransaction { transaction, reply } => {
                            let result = if !control.try_admit() {
                                Err(pre_admission_broker_rejection(&control))
                            } else {
                                let binding = transaction.binding().clone();
                                proposer
                                    .propose_queue_transaction(transaction)
                                    .map(|outcomes| {
                                        if outcomes.iter().any(makes_deliverable) {
                                            watching.notify(binding.namespace(), binding.target());
                                        }
                                    })
                            };
                            let _ = reply.send(result);
                        }
                        Request::ValidateQueueTransactionBinding { binding, reply } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(pre_admission_broker_rejection(&control))
                            } else {
                                proposer.validate_queue_transaction_binding(&binding)
                            };
                            let _ = reply.send(result);
                        }
                        Request::Apply {
                            namespace,
                            entity,
                            kind,
                            reply,
                        } => {
                            let outcome = if !control.try_admit() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.propose_with_context(&namespace, &entity, *kind, &control)
                            };
                            if let Ok(outcome) = outcome.as_ref() {
                                watching.notify_outcome(&namespace, &entity, outcome);
                            }
                            // A caller that stopped waiting is not an error: the
                            // command still applied, and it gave up, not us.
                            let _ = reply.send(outcome);
                        }
                        Request::ListQueues {
                            after,
                            limit,
                            reply,
                        } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.queues_after_with_context(after.as_ref(), limit, &control)
                            };
                            let _ = reply.send(result);
                        }
                        Request::ListTopics {
                            after,
                            limit,
                            reply,
                        } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.topics_after_with_context(after.as_ref(), limit, &control)
                            };
                            let _ = reply.send(result);
                        }
                        Request::LastApplied { reply } => {
                            let result = if control.is_cancelled() || control.is_expired() {
                                Err(PrimaryError::Unavailable.into())
                            } else {
                                proposer.last_applied_time_with_context(&control)
                            };
                            let _ = reply.send(result);
                        }
                        Request::Stop => break,
                    }
                    if let Some(cleanup) = cleanup.as_mut() {
                        cleanup.run_due(proposer);
                    }
                }
                debug!("broker owner thread stopped");
            })
            .expect("the broker owner thread can be spawned")
    }

    pub fn handle(&self) -> BrokerHandle {
        self.handle.clone()
    }
}

impl Drop for Broker {
    /// Stops the owner even if handles are still outstanding, then waits for the
    /// command it was applying to finish.
    ///
    /// Emptying the shared slot first means no handle queues anything new:
    /// callers after this point get [`SubmitError::BrokerStopped`] at once.
    /// Every request queued ahead of `Stop` still applies and is answered.
    /// Queueing the stop rather than only closing the channel is what makes
    /// this terminate while a sender is mid-send. Once the owner breaks it
    /// drops the receiver; the last borrowed sender then goes with its send, so
    /// a request that slipped in behind `Stop` is freed and its caller released
    /// rather than left waiting on outstanding handles.
    fn drop(&mut self) {
        if let Some(requests) = self.handle.requests.take() {
            let _ = requests.send(QueuedRequest::stop());
        }
        if let Some(owner) = self.owner.take() {
            let _ = owner.join();
        }
    }
}

fn pre_admission_admin_error() -> AdminError {
    ServiceError::Backend(SubmitError::Propose(ProposeError::Primary(
        PrimaryError::Unavailable,
    )))
}

fn pre_admission_atom_refusal(control: &RequestControl) -> Refusal {
    if control.is_cancelled() {
        Refusal::Retiring
    } else {
        Refusal::Deadline
    }
}

fn atom_enqueue_refusal(error: SubmitError, control: &RequestControl) -> Refusal {
    match error {
        SubmitError::BrokerStopped => Refusal::Retiring,
        SubmitError::Propose(_) => pre_admission_atom_refusal(control),
    }
}

fn pre_admission_broker_rejection(control: &RequestControl) -> protocol_amqp::BrokerRejection {
    if control.is_cancelled() {
        protocol_amqp::BrokerRejection::RequestRetired
    } else {
        protocol_amqp::BrokerRejection::QuorumUnavailable
    }
}

fn normalize_bound_command(kind: CommandKind) -> CommandKind {
    // Serving creates session-owned locks. Historic V1 receives are still
    // applied verbatim by the domain/replay path.
    match kind {
        CommandKind::Receive {
            mode: domain::ReceiveMode::PeekLock,
            session: Some(session),
            lock_duration_millis: None,
        } => CommandKind::ReceiveUnderSessionLock {
            session,
            deferred_sequences: None,
        },
        CommandKind::ReceiveDeferred {
            sequences,
            mode: domain::ReceiveMode::PeekLock,
            session: Some(session),
            lock_duration_millis: None,
        } => CommandKind::ReceiveUnderSessionLock {
            session,
            deferred_sequences: Some(sequences),
        },
        kind => kind,
    }
}

/// The broker as the protocol edge sees it.
///
/// Separating a refusal from an unreachable broker is what lets the edge report
/// a condition the client can act on instead of a generic failure.
impl protocol_amqp::Broker for BrokerHandle {
    fn supports_queue_transactions(&self) -> bool {
        self.supports_queue_transactions
    }

    async fn validate_queue_transaction_binding(
        &self,
        binding: EntityBinding,
    ) -> Result<(), protocol_amqp::BrokerRejection> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::ValidateQueueTransactionBinding { binding, reply })
            .await
            .map_err(protocol_rejection)?;
        result
            .recv_async()
            .await
            .map_err(|_| protocol_rejection(SubmitError::BrokerStopped))?
    }

    async fn submit_queue_transaction(
        &self,
        transaction: QueueTransaction,
    ) -> Result<(), protocol_amqp::BrokerRejection> {
        use protocol_amqp::BrokerRejection;

        if !self.supports_queue_transactions {
            return Err(BrokerRejection::InvalidRequest(
                "queue transactions are unsupported".into(),
            ));
        }
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::ApplyQueueTransaction { transaction, reply })
            .await
            .map_err(protocol_rejection)?;
        result
            .recv_async()
            .await
            .map_err(|_| BrokerRejection::MutationOutcomeUnknown)?
    }

    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, protocol_amqp::BrokerRejection> {
        BrokerHandle::bind_entity(self, namespace, entity)
            .await
            .map_err(protocol_rejection)
    }

    async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, protocol_amqp::BrokerRejection> {
        BrokerHandle::bind_entity_with_control(self, namespace, entity, control.clone())
            .await
            .map_err(|error| protocol_rejection_with_control(error, &control))
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, protocol_amqp::BrokerRejection> {
        BrokerHandle::submit_bound(self, binding, normalize_bound_command(kind))
            .await
            .map_err(protocol_rejection)
    }

    async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, protocol_amqp::BrokerRejection> {
        BrokerHandle::submit_bound_with_control(
            self,
            binding,
            normalize_bound_command(kind),
            control.clone(),
        )
        .await
        .map_err(|error| protocol_rejection_with_control(error, &control))
    }

    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl std::future::Future<Output = ()> + Send {
        self.wait_until_deliverable(namespace, entity)
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, protocol_amqp::BrokerRejection> {
        BrokerHandle::submit(self, namespace, entity, kind)
            .await
            .map_err(protocol_rejection)
    }

    async fn submit_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, protocol_amqp::BrokerRejection> {
        BrokerHandle::submit_with_control(self, namespace, entity, kind, control.clone())
            .await
            .map_err(|error| protocol_rejection_with_control(error, &control))
    }
}

fn protocol_rejection_with_control(
    error: SubmitError,
    control: &RequestControl,
) -> protocol_amqp::BrokerRejection {
    if control.is_cancelled()
        && matches!(
            error,
            SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable))
        )
    {
        return protocol_amqp::BrokerRejection::RequestRetired;
    }
    protocol_rejection(error)
}

fn protocol_rejection(error: SubmitError) -> protocol_amqp::BrokerRejection {
    match error {
        SubmitError::Propose(ProposeError::Broker(refused)) => {
            protocol_amqp::BrokerRejection::Refused(refused)
        }
        SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unknown) | ProposeError::LocalTopicOutcomeUnknown,
        ) => protocol_amqp::BrokerRejection::MutationOutcomeUnknown,
        SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)) => {
            protocol_amqp::BrokerRejection::QuorumUnavailable
        }
        SubmitError::Propose(ProposeError::Primary(
            refused @ (PrimaryError::WrongNamespace
            | PrimaryError::InvalidCommand(_)
            | PrimaryError::UnstagedReceiveDelete
            | PrimaryError::InvalidRead),
        )) => protocol_amqp::BrokerRejection::InvalidRequest(refused.to_string()),
        other => protocol_amqp::BrokerRejection::Unavailable(other.to_string()),
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum SubmitError {
    #[error("the broker is not running")]
    BrokerStopped,
    #[error(transparent)]
    Propose(#[from] ProposeError),
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use domain::StateMachine;
    use storage::MemoryStore;

    use super::*;
    use crate::ManualClock;

    #[test]
    fn unknown_mutation_outcome_is_not_advertised_as_retryable_unavailability() {
        let unknown = protocol_rejection(ProposeError::from(PrimaryError::Unknown).into());
        let unavailable = protocol_rejection(ProposeError::from(PrimaryError::Unavailable).into());
        assert_eq!(
            unknown,
            protocol_amqp::BrokerRejection::MutationOutcomeUnknown
        );
        assert_eq!(unknown.condition(), protocol_amqp::INTERNAL_ERROR);
        assert_eq!(
            unavailable,
            protocol_amqp::BrokerRejection::QuorumUnavailable
        );
        assert_eq!(unavailable.condition(), protocol_amqp::RESOURCE_LOCKED);
    }

    fn names() -> (NamespaceName, EntityPath) {
        (
            NamespaceName::new("tenant").expect("a valid namespace"),
            EntityPath::new("orders").expect("a valid entity path"),
        )
    }

    fn broker() -> Broker {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        let (namespace, entity) = names();
        broker
            .handle()
            .submit_blocking(
                namespace,
                entity,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .expect("the queue is created");
        broker
    }

    fn send(handle: &BrokerHandle, message_id: &str) -> Result<SequenceNumber, SubmitError> {
        let (namespace, entity) = names();
        match handle.submit_blocking(
            namespace,
            entity,
            CommandKind::Send {
                message_id: message_id.to_owned(),
                body: Vec::new(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )? {
            CommandOutcome::Sent { sequence } => Ok(sequence),
            other => panic!("expected a send outcome, got {other:?}"),
        }
    }

    #[test]
    fn a_command_applies_and_reports_its_outcome() -> Result<(), SubmitError> {
        let broker = broker();
        assert_eq!(send(&broker.handle(), "first")?, SequenceNumber::new(1));
        assert_eq!(send(&broker.handle(), "second")?, SequenceNumber::new(2));
        Ok(())
    }

    #[test]
    fn duplicate_suppression_wakes_only_for_messages_that_were_stored() {
        assert!(!makes_deliverable(&CommandOutcome::DuplicateSuppressed {
            sequence: domain::SequenceNumber::new(2),
        }));
        assert!(!makes_deliverable(&CommandOutcome::BatchSent {
            sequences: vec![domain::SequenceNumber::new(3)],
            stored: 0,
        }));
        assert!(makes_deliverable(&CommandOutcome::BatchSent {
            sequences: vec![
                domain::SequenceNumber::new(4),
                domain::SequenceNumber::new(5),
            ],
            stored: 1,
        }));
    }

    #[tokio::test]
    async fn a_publish_wakes_every_populated_subscription_but_not_the_topic() {
        let watchers = Watchers::default();
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let topic = EntityPath::new("billing").expect("valid topic");
        let accounting =
            EntityPath::new("billing/subscriptions/accounting").expect("valid subscription");
        let analytics =
            EntityPath::new("billing/subscriptions/analytics").expect("valid subscription");

        let topic_waiter = watchers.watch(&namespace, &topic);
        let accounting_waiter = watchers.watch(&namespace, &accounting);
        let analytics_waiter = watchers.watch(&namespace, &analytics);
        watchers.notify_outcome(
            &namespace,
            &topic,
            &CommandOutcome::Published {
                sequences: vec![SequenceNumber::new(1)],
                subscriptions: vec![accounting, analytics],
            },
        );

        tokio::time::timeout(crate::test_deadline::WAIT, accounting_waiter.notified())
            .await
            .expect("the first populated subscription is notified");
        tokio::time::timeout(crate::test_deadline::WAIT, analytics_waiter.notified())
            .await
            .expect("the second populated subscription is notified");
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                topic_waiter.notified(),
            )
            .await
            .is_err(),
            "a publish must not wake the non-receivable topic"
        );
    }

    #[tokio::test]
    async fn scheduled_topic_activation_wakes_populated_subscriptions_not_the_topic() {
        let watchers = Watchers::default();
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let topic = EntityPath::new("billing").expect("valid topic");
        let accounting =
            EntityPath::new("billing/subscriptions/accounting").expect("valid subscription");

        let topic_waiter = watchers.watch(&namespace, &topic);
        let accounting_waiter = watchers.watch(&namespace, &accounting);
        watchers.notify_outcome(
            &namespace,
            &topic,
            &CommandOutcome::ScheduledActivated {
                activated: 1,
                deliverable_entities: vec![accounting],
            },
        );

        tokio::time::timeout(crate::test_deadline::WAIT, accounting_waiter.notified())
            .await
            .expect("the populated subscription is notified");
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                topic_waiter.notified(),
            )
            .await
            .is_err(),
            "scheduled topic activation must not wake the non-receivable topic"
        );
    }

    #[tokio::test]
    async fn scheduled_queue_activation_wakes_the_queue_but_empty_activation_does_not() {
        let watchers = Watchers::default();
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let queue = EntityPath::new("orders").expect("valid queue");
        let queue_waiter = watchers.watch(&namespace, &queue);

        watchers.notify_outcome(
            &namespace,
            &queue,
            &CommandOutcome::ScheduledActivated {
                activated: 0,
                deliverable_entities: Vec::new(),
            },
        );
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                queue_waiter.notified(),
            )
            .await
            .is_err(),
            "an empty activation must not wake a waiting receiver"
        );

        watchers.notify_outcome(
            &namespace,
            &queue,
            &CommandOutcome::ScheduledActivated {
                activated: 1,
                deliverable_entities: vec![queue.clone()],
            },
        );
        tokio::time::timeout(crate::test_deadline::WAIT, queue_waiter.notified())
            .await
            .expect("the activated queue is notified");
    }

    #[test]
    fn a_rejection_reaches_the_caller_that_asked_for_it() {
        let broker = broker();
        let (namespace, entity) = names();
        assert_eq!(
            broker.handle().submit_blocking(
                namespace,
                entity,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            ),
            Err(SubmitError::Propose(ProposeError::Broker(
                domain::BrokerError::QueueAlreadyExists
            )))
        );
    }

    #[test]
    fn listing_queues_reaches_the_same_owner() -> Result<(), SubmitError> {
        let broker = broker();
        let (namespace, entity) = names();
        // A queue and the dead-letter shadow it casts, in key order.
        assert_eq!(
            broker.handle().queues_blocking(16)?,
            vec![
                (namespace.clone(), entity.clone()),
                (
                    namespace,
                    entity.dead_letter_queue().expect("a valid shadow")
                ),
            ]
        );
        Ok(())
    }

    #[test]
    fn concurrent_senders_never_share_a_sequence_number() {
        const SENDERS: u64 = 8;
        const EACH: u64 = 32;

        let broker = broker();
        let sequences = thread::scope(|scope| {
            let workers: Vec<_> = (0..SENDERS)
                .map(|sender| {
                    let handle = broker.handle();
                    scope.spawn(move || {
                        (0..EACH)
                            .map(|index| {
                                send(&handle, &format!("sender-{sender}-{index}"))
                                    .expect("the send applies")
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| worker.join().expect("a sender thread finishes"))
                .collect::<BTreeSet<_>>()
        });

        // Every sender got a distinct sequence and together they cover the range
        // exactly. Applying from more than one thread would lose some to a
        // read-modify-write race and repeat others.
        assert_eq!(sequences.len() as u64, SENDERS * EACH);
        assert_eq!(
            sequences.iter().next_back(),
            Some(&SequenceNumber::new(SENDERS * EACH))
        );
    }

    #[test]
    fn an_outstanding_handle_does_not_keep_a_stopped_broker_alive() {
        let broker = broker();
        let orphan = broker.handle();

        // Dropping the broker has to stop the owner even though `orphan` still
        // holds a sender, and has to return rather than wait on it.
        drop(broker);
        assert_eq!(send(&orphan, "first"), Err(SubmitError::BrokerStopped));
        assert_eq!(orphan.queues_blocking(16), Err(SubmitError::BrokerStopped));
    }

    #[tokio::test]
    async fn an_async_caller_reaches_the_same_owner() -> Result<(), SubmitError> {
        let broker = broker();
        let (namespace, entity) = names();
        let outcome = broker
            .handle()
            .submit(
                namespace,
                entity,
                CommandKind::Send {
                    message_id: String::from("first"),
                    body: Vec::new(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )
            .await?;

        assert_eq!(
            outcome,
            CommandOutcome::Sent {
                sequence: SequenceNumber::new(1)
            }
        );
        Ok(())
    }

    struct PausedClock {
        entered: std::sync::mpsc::Sender<()>,
        resume: Mutex<std::sync::mpsc::Receiver<()>>,
        first: std::sync::atomic::AtomicBool,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Clock for PausedClock {
        fn now(&self) -> Timestamp {
            use std::sync::atomic::Ordering;
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.first.swap(false, Ordering::SeqCst) {
                self.entered.send(()).expect("the test waits for admission");
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(crate::test_deadline::WAIT)
                    .expect("the test releases the owner");
            }
            Timestamp::from_millis(1_000)
        }
    }

    fn paused_broker<S: StateStore>(
        store: S,
    ) -> (
        Broker,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let (entered, waiting) = std::sync::mpsc::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store),
            PausedClock {
                entered,
                resume: Mutex::new(paused),
                first: std::sync::atomic::AtomicBool::new(true),
                calls: calls.clone(),
            },
        ));
        (broker, waiting, resume, calls)
    }

    fn enqueue_queue(
        handle: &BrokerHandle,
        entity: &str,
    ) -> flume::Receiver<Result<CommandOutcome, ProposeError>> {
        let (reply, result) = flume::bounded(1);
        handle
            .enqueue_blocking(Request::Apply {
                namespace: names().0,
                entity: EntityPath::new(entity).unwrap(),
                kind: Box::new(CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                }),
                reply,
            })
            .unwrap();
        result
    }

    async fn full_channel_cancellation<P: testkit::StoreProvider>(provider: P) {
        use admin_api::{
            CreateEntityRequest, EntityAddress, EntityKind, EntityOptions, GetEntityRequest,
        };
        use std::{
            future::Future,
            sync::atomic::Ordering,
            task::{Context, Poll, Waker},
        };

        let store = provider.open().unwrap();
        let (broker, entered, resume, calls) = paused_broker(store.clone());
        let handle = broker.handle();
        let first = enqueue_queue(&handle, "orders");
        entered.recv_timeout(crate::test_deadline::WAIT).unwrap();
        for _ in 0..COMMAND_QUEUE_DEPTH {
            let (reply, _cancelled) = flume::bounded(1);
            handle
                .requests
                .sender()
                .unwrap()
                .try_send(QueuedRequest {
                    request: Request::Bind {
                        namespace: names().0,
                        entity: names().1,
                        reply,
                    },
                    control: RequestControl::new(),
                })
                .unwrap();
        }
        assert_eq!(
            handle.requests.sender().unwrap().len(),
            1_024,
            "the production queue bound is unchanged"
        );
        let service = crate::AdminService::new(names().0, handle.clone());
        let mut pending = Box::pin(service.create(CreateEntityRequest {
            namespace: "tenant".into(),
            address: EntityAddress::Entity {
                path: "unadmitted".into(),
            },
            kind: EntityKind::Queue,
            options: EntityOptions::default(),
        }));
        let waker = Waker::noop();
        assert!(matches!(
            pending.as_mut().poll(&mut Context::from_waker(waker)),
            Poll::Pending
        ));
        assert_eq!(handle.requests.sender().unwrap().len(), COMMAND_QUEUE_DEPTH);
        drop(pending);
        resume.send(()).unwrap();
        assert_eq!(first.recv().unwrap().unwrap(), CommandOutcome::QueueCreated);
        assert!(matches!(
            service
                .get(GetEntityRequest {
                    namespace: "tenant".into(),
                    address: EntityAddress::Entity {
                        path: "unadmitted".into()
                    },
                })
                .await,
            Err(ServiceError::NotFound { .. })
        ));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "cancelled unadmitted Create never stamped"
        );
        let before = store.snapshot().unwrap();
        drop(service);
        drop(handle);
        drop(broker);
        drop(store);
        assert_eq!(provider.open().unwrap().snapshot().unwrap(), before);
    }

    fn queued_stop<P: testkit::StoreProvider>(provider: P) {
        let store = provider.open().unwrap();
        let (broker, entered, resume, _) = paused_broker(store.clone());
        let handle = broker.handle();
        let first = enqueue_queue(&handle, "first");
        entered.recv_timeout(crate::test_deadline::WAIT).unwrap();
        let ahead = enqueue_queue(&handle, "ahead");
        handle
            .requests
            .sender()
            .unwrap()
            .send(QueuedRequest::stop())
            .unwrap();
        let behind = enqueue_queue(&handle, "behind");
        resume.send(()).unwrap();
        let timeout = crate::test_deadline::WAIT;
        assert_eq!(
            first.recv_timeout(timeout).unwrap().unwrap(),
            CommandOutcome::QueueCreated
        );
        assert_eq!(
            ahead.recv_timeout(timeout).unwrap().unwrap(),
            CommandOutcome::QueueCreated
        );
        // Join the owner before testing admission through a retained handle.
        drop(broker);
        assert_eq!(
            handle.last_applied_blocking(),
            Err(SubmitError::BrokerStopped)
        );
        // Flume frees a buffered request only once no sender remains. Handles
        // hold none of their own, so the waiter behind Stop is released while
        // `handle` is still alive rather than when the last handle drops.
        assert!(matches!(
            behind.recv_timeout(timeout),
            Err(flume::RecvTimeoutError::Disconnected)
        ));
        drop(handle);
        let machine = StateMachine::new(store.clone());
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("first").unwrap())
                .unwrap()
                .is_some()
        );
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("ahead").unwrap())
                .unwrap()
                .is_some()
        );
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("behind").unwrap())
                .unwrap()
                .is_none()
        );
        let before = store.snapshot().unwrap();
        drop(machine);
        drop(store);
        assert_eq!(provider.open().unwrap().snapshot().unwrap(), before);
    }

    #[tokio::test]
    async fn memory_full_channel_cancellation_does_not_admit_create() {
        full_channel_cancellation(testkit::MemoryProvider::new()).await;
    }

    #[tokio::test]
    async fn fjall_full_channel_cancellation_does_not_admit_create() {
        full_channel_cancellation(testkit::DurableProvider::temporary().unwrap()).await;
    }

    /// An async caller whose request queued behind `Stop` is answered
    /// `BrokerStopped` once the owner exits, even though other handles, the
    /// ones a listener or timer would hold, are still alive.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_async_waiter_behind_stop_is_released_while_handles_live() {
        let store = MemoryStore::default();
        let (broker, entered, resume, _) = paused_broker(store.clone());
        let handle = broker.handle();
        let retained = broker.handle();
        let first = enqueue_queue(&handle, "first");
        entered.recv_timeout(crate::test_deadline::WAIT).unwrap();
        handle
            .requests
            .sender()
            .unwrap()
            .send(QueuedRequest::stop())
            .unwrap();
        let waiter = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .submit(
                        names().0,
                        EntityPath::new("behind").unwrap(),
                        CommandKind::CreateQueue {
                            config: QueueConfig::default(),
                        },
                    )
                    .await
            }
        });
        let deadline = std::time::Instant::now() + crate::test_deadline::WAIT;
        while handle.requests.sender().map_or(0, |sender| sender.len()) < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the async request never queued behind Stop"
            );
            tokio::task::yield_now().await;
        }
        resume.send(()).unwrap();
        tokio::task::spawn_blocking(move || drop(broker))
            .await
            .unwrap();
        assert_eq!(
            first.recv_timeout(crate::test_deadline::WAIT).unwrap(),
            Ok(CommandOutcome::QueueCreated),
            "work admitted ahead of Stop completes"
        );
        assert_eq!(
            tokio::time::timeout(crate::test_deadline::WAIT, waiter)
                .await
                .expect("the waiter behind Stop is released")
                .unwrap(),
            Err(SubmitError::BrokerStopped)
        );
        assert_eq!(
            retained
                .submit(
                    names().0,
                    EntityPath::new("later").unwrap(),
                    CommandKind::CreateQueue {
                        config: QueueConfig::default(),
                    },
                )
                .await,
            Err(SubmitError::BrokerStopped),
            "a stopped broker admits nothing new"
        );
        let machine = StateMachine::new(store);
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("behind").unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn memory_queued_stop_preserves_only_work_ahead() {
        queued_stop(testkit::MemoryProvider::new());
    }

    #[test]
    fn fjall_queued_stop_preserves_only_work_ahead() {
        queued_stop(testkit::DurableProvider::temporary().unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pre_admission_cancelled_and_expired_queued_requests_never_stamp_or_apply() {
        use std::sync::atomic::Ordering;

        let store = MemoryStore::default();
        let (broker, entered, resume, calls) = paused_broker(store.clone());
        let handle = broker.handle();
        let first = enqueue_queue(&handle, "first");
        entered.recv_timeout(crate::test_deadline::WAIT).unwrap();

        // Queue one mutation and cancel it BEFORE dequeue; queue another whose
        // monotonic deadline expires BEFORE dequeue.
        let cancelled = RequestControl::new();
        let cancelled_call = tokio::spawn({
            let handle = handle.clone();
            let control = cancelled.clone();
            async move {
                handle
                    .submit_with_control(
                        names().0,
                        EntityPath::new("cancelled-in-queue").unwrap(),
                        CommandKind::CreateQueue {
                            config: QueueConfig::default(),
                        },
                        control,
                    )
                    .await
            }
        });
        let expiring_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        let expiring = RequestControl::with_deadline(expiring_deadline);
        let expired_call = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .submit_with_control(
                        names().0,
                        EntityPath::new("expired-in-queue").unwrap(),
                        CommandKind::CreateQueue {
                            config: QueueConfig::default(),
                        },
                        expiring,
                    )
                    .await
            }
        });

        let wait_deadline = std::time::Instant::now() + crate::test_deadline::WAIT;
        while handle.requests.sender().map_or(0, |sender| sender.len()) < 2 {
            assert!(std::time::Instant::now() < wait_deadline);
            tokio::task::yield_now().await;
        }
        assert!(cancelled.cancel_before_admission());
        tokio::time::sleep_until(expiring_deadline + Duration::from_millis(10)).await;
        resume.send(()).unwrap();

        assert_eq!(
            first.recv_timeout(crate::test_deadline::WAIT).unwrap(),
            Ok(CommandOutcome::QueueCreated)
        );
        assert_eq!(
            cancelled_call.await.unwrap(),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            )))
        );
        assert_eq!(
            expired_call.await.unwrap(),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            )))
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "pre-admission cancelled or expired requests must never stamp"
        );
        let machine = StateMachine::new(store);
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("cancelled-in-queue").unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            machine
                .admin_queue(&names().0, &EntityPath::new("expired-in-queue").unwrap())
                .unwrap()
                .is_none()
        );
        drop(broker);
    }

    #[tokio::test]
    async fn ready_sequences_probe_acquires_no_locks_and_enforces_bounds() -> Result<(), SubmitError>
    {
        let broker = broker();
        let handle = broker.handle();
        let (namespace, entity) = names();
        assert_eq!(
            handle
                .ready_sequences(namespace.clone(), entity.clone(), 8)
                .await?,
            Vec::new()
        );
        let first = send(&handle, "one")?;
        let second = send(&handle, "two")?;
        assert_eq!(
            handle
                .ready_sequences(namespace.clone(), entity.clone(), 8)
                .await?,
            vec![first, second]
        );
        // Probe acquired no lock, so PeekLock still receives the first message.
        let binding = handle
            .bind_entity(namespace.clone(), entity.clone())
            .await?;
        let received = handle
            .submit_bound(
                binding,
                CommandKind::Receive {
                    mode: domain::ReceiveMode::PeekLock,
                    lock_duration_millis: None,
                    session: None,
                },
            )
            .await?;
        assert!(matches!(
            received,
            CommandOutcome::Received(Some(delivery)) if delivery.sequence == first
        ));
        assert_eq!(
            handle
                .ready_sequences(namespace.clone(), entity.clone(), 0)
                .await,
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::InvalidRead
            )))
        );
        assert_eq!(
            handle
                .ready_sequences(namespace, entity, MAX_READY_SEQUENCES + 1)
                .await,
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::InvalidRead
            )))
        );
        Ok(())
    }

    #[tokio::test]
    async fn with_request_control_propagates_deadline_through_admin_service() {
        use admin_api::{CreateEntityRequest, EntityAddress, EntityKind, EntityOptions};

        let store = MemoryStore::default();
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store.clone()),
            ManualClock::at(1_000),
        ));
        let service = crate::AdminService::new(names().0, broker.handle());
        let expired = RequestControl::with_deadline(tokio::time::Instant::now());
        let outcome = with_request_control(
            expired,
            service.create(CreateEntityRequest {
                namespace: "tenant".into(),
                address: EntityAddress::Entity {
                    path: "expired-admin".into(),
                },
                kind: EntityKind::Queue,
                options: EntityOptions::default(),
            }),
        )
        .await;
        assert_eq!(
            outcome,
            Err(ServiceError::Backend(SubmitError::Propose(
                ProposeError::Primary(PrimaryError::Unavailable)
            )))
        );
        assert!(
            StateMachine::new(store)
                .admin_queue(&names().0, &EntityPath::new("expired-admin").unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn expired_admin_retire_and_status_stay_pre_admission_unavailable_not_unknown() {
        use admin_api::EntityBackend;

        let store = MemoryStore::default();
        let broker = Broker::spawn_with_admin_retirement(
            LocalProposer::new(StateMachine::new(store.clone()), ManualClock::at(1_000)),
            names().0,
        );
        let handle = broker.handle();
        let (namespace, entity) = names();
        handle
            .submit(
                namespace.clone(),
                entity.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .await
            .unwrap();
        let binding = handle
            .bind_entity(namespace.clone(), entity.clone())
            .await
            .unwrap();

        let expired = RequestControl::with_deadline(tokio::time::Instant::now());
        assert_eq!(
            with_request_control(
                expired.clone(),
                handle.admin_retire(EntityBindingKind::Queue, binding.clone()),
            )
            .await,
            Err(RetirementError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
        // EntityBackend::retire must report pre-admission Unavailable, never Unknown.
        assert_eq!(
            with_request_control(
                expired.clone(),
                EntityBackend::retire(&handle, binding.clone())
            )
            .await,
            Err(ServiceError::Backend(SubmitError::Propose(
                ProposeError::Primary(PrimaryError::Unavailable)
            ))),
        );
        // Queue was never retired; retiring live now succeeds and status with expired
        // control also reports Unavailable instead of BrokerStopped.
        let RetirementStart::Hidden(receipt) = handle
            .admin_retire(EntityBindingKind::Queue, binding)
            .await
            .unwrap()
        else {
            panic!("expected queue retirement to hide immediately");
        };
        assert_eq!(
            with_request_control(expired, handle.admin_retirement_status(receipt)).await,
            Err(RetirementError::Propose(ProposeError::Primary(
                PrimaryError::Unavailable
            ))),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn replicated_handle_clamps_loose_caller_deadlines_to_ingress_ceiling() {
        let broker = broker();
        let mut handle = broker.handle();
        handle.default_request_timeout = Some(DEFAULT_REPLICATED_REQUEST_TIMEOUT);

        let origin = tokio::time::Instant::now();
        let loose = RequestControl::from_origin(origin, Some(origin + Duration::from_secs(3_600)));
        let tight = RequestControl::from_origin(origin, Some(origin + Duration::from_millis(250)));

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            handle.current_control(Some(loose)).deadline(),
            Some(origin + DEFAULT_REPLICATED_REQUEST_TIMEOUT),
            "loose caller deadline must clamp to originated_at + default ceiling"
        );
        assert_eq!(
            handle.current_control(Some(tight)).deadline(),
            Some(origin + Duration::from_millis(250)),
            "tighter caller deadline must be preserved"
        );
    }

    #[test]
    fn normalize_bound_command_rewrites_only_session_peek_lock_without_override() {
        let session = domain::SessionHold::new(
            domain::SessionId::new("cart").unwrap(),
            domain::LockToken::new(11),
        );
        assert_eq!(
            normalize_bound_command(CommandKind::Receive {
                mode: domain::ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: Some(session.clone()),
            }),
            CommandKind::ReceiveUnderSessionLock {
                session: session.clone(),
                deferred_sequences: None,
            }
        );
        let sequences = vec![SequenceNumber::new(4), SequenceNumber::new(9)];
        assert_eq!(
            normalize_bound_command(CommandKind::ReceiveDeferred {
                sequences: sequences.clone(),
                mode: domain::ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: Some(session.clone()),
            }),
            CommandKind::ReceiveUnderSessionLock {
                session: session.clone(),
                deferred_sequences: Some(sequences.clone()),
            }
        );

        let direct_receive = CommandKind::Receive {
            mode: domain::ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: Some(session.clone()),
        };
        assert_eq!(
            normalize_bound_command(direct_receive.clone()),
            direct_receive
        );

        let direct_deferred = CommandKind::ReceiveDeferred {
            sequences,
            mode: domain::ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: Some(session.clone()),
        };
        assert_eq!(
            normalize_bound_command(direct_deferred.clone()),
            direct_deferred
        );

        let overridden = CommandKind::Receive {
            mode: domain::ReceiveMode::PeekLock,
            lock_duration_millis: Some(5_000),
            session: Some(session),
        };
        assert_eq!(normalize_bound_command(overridden.clone()), overridden);
    }

    #[test]
    fn protocol_rejection_with_control_distinguishes_cancelled_expired_unknown_and_unstaged() {
        let cancelled = RequestControl::new();
        assert!(cancelled.cancel_before_admission());
        let active = RequestControl::new();

        assert_eq!(
            protocol_rejection_with_control(
                ProposeError::from(PrimaryError::Unavailable).into(),
                &cancelled,
            ),
            protocol_amqp::BrokerRejection::RequestRetired
        );
        assert_eq!(
            protocol_rejection_with_control(
                ProposeError::from(PrimaryError::Unavailable).into(),
                &active,
            ),
            protocol_amqp::BrokerRejection::QuorumUnavailable
        );
        assert_eq!(
            protocol_rejection_with_control(
                ProposeError::from(PrimaryError::Unknown).into(),
                &cancelled,
            ),
            protocol_amqp::BrokerRejection::MutationOutcomeUnknown,
            "an unknown committed outcome must never be reclassified as pre-admission retirement"
        );
        let unstaged = protocol_rejection_with_control(
            ProposeError::from(PrimaryError::UnstagedReceiveDelete).into(),
            &active,
        );
        assert!(matches!(
            unstaged,
            protocol_amqp::BrokerRejection::InvalidRequest(_)
        ));
        assert_eq!(unstaged.condition(), protocol_amqp::INVALID_FIELD);
    }
}
