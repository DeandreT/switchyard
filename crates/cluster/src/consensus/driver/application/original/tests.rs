use super::*;
use domain::{
    Command, CommandKind, CommandOutcome, DurableProposal, EntityPath, IndexedApplyOutcome,
    IndexedWriter, NamespaceName, QueueConfig, Timestamp,
};
use std::{
    pin::Pin,
    sync::Weak,
    task::{Context as TaskContext, Wake, Waker},
};
use storage::MemoryStore;
use tracing::{Event, Subscriber, field};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

type Task<F> = Mutex<Option<Pin<Box<F>>>>;

// The receiver stores this waker, so only borrow the task through a Weak.
struct Inline<F>(Weak<Task<F>>);

impl<F: Future<Output = ()> + Send + 'static> Wake for Inline<F> {
    fn wake(self: Arc<Self>) {
        let task = self.0.upgrade().unwrap();
        let mut wait = task.lock().unwrap().take().unwrap();
        assert!(
            wait.as_mut()
                .poll(&mut TaskContext::from_waker(Waker::noop()))
                .is_ready()
        );
    }
}

fn deliver_inline(wait: impl Future<Output = ()> + Send + 'static, publish: impl FnOnce()) {
    let task = Arc::new(Mutex::new(Some(Box::pin(wait))));
    let waker = Waker::from(Arc::new(Inline(Arc::downgrade(&task))));
    assert!(
        task.lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .as_mut()
            .poll(&mut TaskContext::from_waker(&waker))
            .is_pending()
    );
    publish();
    assert!(task.lock().unwrap().is_none(), "send must wake the waiter");
}

const CHARGE: usize = 32;

fn blocked(pool: &Arc<Pool>) {
    assert_eq!(pool.usage(), (1, CHARGE));
    assert!(matches!(pool.reserve(CHARGE), Err(ApplicationError::Busy)));
}

fn reuse(pool: &Arc<Pool>) {
    let _next = pool.reserve(CHARGE).unwrap();
    blocked(pool);
}

fn indexed_entry() -> raft::eraftpb::Entry {
    raft::eraftpb::Entry {
        term: 2,
        index: 5,
        data: vec![1].into(),
        context: vec![2].into(),
        ..Default::default()
    }
}

fn applied() -> IndexedApplyOutcome {
    IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
}

fn refused() -> IndexedApplyOutcome {
    IndexedApplyOutcome::Refused(domain::BrokerError::SessionNotSupported)
}

fn indexed_delivery(pool: Arc<Pool>, outcome: IndexedApplyOutcome) {
    let entry = indexed_entry();
    let shared = Shared::new(pool.clone());
    let (original, mut receipt) = Original::new(
        entry.data.to_vec(),
        entry.context.to_vec(),
        entry.term,
        pool.reserve(CHARGE).unwrap(),
    );
    shared.track(original, entry.index);
    blocked(&pool);
    let expected = outcome.clone();
    deliver_inline(
        async move {
            let result = receipt.wait().await.unwrap();
            assert_eq!(
                (result.term, result.raft_index, result.application_ordinal),
                (2, 5, 3)
            );
            assert_eq!(result.outcome, expected);
            reuse(&pool);
            assert!(matches!(
                receipt.wait().await,
                Err(ApplicationError::Receipt)
            ));
        },
        || shared.complete(&entry, 3, 2, true, outcome),
    );
    shared.advance(entry.index);
    assert_eq!(shared.pool.usage(), (0, 0));
}

fn managed_delivery(pool: Arc<Pool>, outcome: ManagedAppliedOutcome, check: fn(ManagedCompletion)) {
    let entry = indexed_entry();
    let shared = Shared::new(pool.clone());
    let (original, mut receipt) = Original::new_managed(
        entry.data.to_vec(),
        entry.context.to_vec(),
        entry.term,
        pool.reserve(CHARGE).unwrap(),
    );
    shared.track(original, entry.index);
    blocked(&pool);
    deliver_inline(
        async move {
            check(receipt.wait().await.unwrap());
            reuse(&pool);
            assert!(matches!(
                receipt.wait().await,
                Err(ApplicationError::Receipt)
            ));
        },
        || shared.complete_managed(&entry, 3, 2, true, outcome),
    );
    shared.advance(entry.index);
    assert_eq!(shared.pool.usage(), (0, 0));
}

#[test]
fn indexed_wait_reuses_credit_inside_send() {
    indexed_delivery(Pool::new(1, CHARGE * 2), applied());
    indexed_delivery(Pool::new(2, CHARGE), refused());
}

#[test]
fn managed_wait_reuses_credit_inside_send() {
    managed_delivery(
        Pool::new(2, CHARGE),
        ManagedAppliedOutcome::Command(applied()),
        |result| {
            let ManagedCompletion::Command(value) = result else {
                panic!("expected command")
            };
            assert_eq!(
                (value.term, value.raft_index, value.application_ordinal),
                (2, 5, 3)
            );
            assert_eq!(value.outcome, applied());
        },
    );
    managed_delivery(
        Pool::new(1, CHARGE * 2),
        ManagedAppliedOutcome::Command(refused()),
        |result| {
            let ManagedCompletion::Command(value) = result else {
                panic!("expected refusal")
            };
            assert_eq!(value.outcome, refused());
        },
    );
    managed_delivery(
        Pool::new(2, CHARGE),
        ManagedAppliedOutcome::PolicyMutationRefused(PolicyAdminError::Denied),
        |result| {
            assert!(matches!(
                result,
                ManagedCompletion::PolicyMutation(PolicyMutationResult {
                    term: 2,
                    raft_index: 5,
                    application_ordinal: 3,
                    outcome: PolicyMutationOutcome::Refused(PolicyAdminError::Denied)
                })
            ));
        },
    );
    managed_delivery(
        Pool::new(1, CHARGE * 2),
        ManagedAppliedOutcome::AuthorizedCommandRefused(PolicyAdminError::Denied),
        |result| {
            assert!(matches!(
                result,
                ManagedCompletion::AuthorizedPolicyRefused {
                    term: 2,
                    raft_index: 5,
                    application_ordinal: 3,
                    error: PolicyAdminError::Denied
                }
            ));
        },
    );
}

#[tokio::test]
async fn cancelled_wait_keeps_unread_credit_until_consumption_or_discard() {
    use futures_util::FutureExt;

    let entry = indexed_entry();
    let ordinary = Shared::new(Pool::new(1, CHARGE * 2));
    let (original, mut receipt) = Original::new(
        entry.data.to_vec(),
        entry.context.to_vec(),
        entry.term,
        ordinary.pool.reserve(CHARGE).unwrap(),
    );
    ordinary.track(original, entry.index);
    assert!(receipt.wait().now_or_never().is_none());
    blocked(&ordinary.pool);
    ordinary.complete(&entry, 3, 2, true, refused());
    ordinary.advance(entry.index);
    blocked(&ordinary.pool);
    assert_eq!(receipt.wait().await.unwrap().outcome, refused());
    reuse(&ordinary.pool);

    let managed = Shared::new(Pool::new(2, CHARGE));
    let (original, mut receipt) = Original::new_managed(
        entry.data.to_vec(),
        entry.context.to_vec(),
        entry.term,
        managed.pool.reserve(CHARGE).unwrap(),
    );
    managed.track(original, entry.index);
    assert!(receipt.wait().now_or_never().is_none());
    blocked(&managed.pool);
    managed.complete_managed(
        &entry,
        3,
        2,
        true,
        ManagedAppliedOutcome::Command(applied()),
    );
    managed.advance(entry.index);
    blocked(&managed.pool);
    drop(receipt);
    reuse(&managed.pool);
}

#[derive(Default)]
struct Outcome(Option<String>);

impl field::Visit for Outcome {
    fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {}

    fn record_str(&mut self, field: &field::Field, value: &str) {
        if matches!(field.name(), "outcome" | "event") {
            self.0 = Some(value.to_owned());
        }
    }
}

struct Outcomes(Arc<Mutex<Vec<String>>>);

impl<S: Subscriber> Layer<S> for Outcomes {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if matches!(
            event.metadata().target(),
            "switchyard_receipt" | "switchyard_publication"
        ) {
            let mut outcome = Outcome::default();
            event.record(&mut outcome);
            self.0.lock().unwrap().extend(outcome.0);
        }
    }
}

#[test]
fn indexed_queue_create_reports_queue_created() {
    let proposal = DurableProposal::unbound(Command::new(
        NamespaceName::new("tenant").unwrap(),
        EntityPath::new("sessions").unwrap(),
        Timestamp::from_millis(1),
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    ));
    let outcome = IndexedWriter::open(MemoryStore::default())
        .unwrap()
        .apply(1, &proposal)
        .unwrap();
    assert_eq!(
        outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );

    let mut entry = raft::eraftpb::Entry::default();
    entry.set_term(1);
    entry.set_index(1);
    entry.set_data(proposal.encode().unwrap().into());
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Outcomes(outcomes.clone()));
    tracing::subscriber::with_default(subscriber, || {
        let pool = Pool::new(1, entry.data.len());
        let credit = pool.reserve(entry.data.len()).unwrap();
        let shared = Shared::new(pool);
        let span =
            tracing::debug_span!(target: "switchyard_receipt", "forwarded_session_queue_create");
        let (original, mut receipt) =
            span.in_scope(|| Original::new(entry.data.to_vec(), Vec::new(), 1, credit));
        shared.track(original, 1);
        let pool = shared.pool.clone();
        let bytes = entry.data.len();
        let observed = outcomes.clone();
        deliver_inline(
            async move {
                assert_eq!(receipt.wait().await.unwrap().outcome, applied());
                let _next = pool.reserve(bytes).unwrap();
                observed.lock().unwrap().push("consumed".into());
            },
            || shared.complete(&entry, 1, 1, true, outcome),
        );
    });
    #[cfg(not(feature = "consensus-publication-observation"))]
    assert_eq!(*outcomes.lock().unwrap(), ["consumed", "queue created"]);
    #[cfg(feature = "consensus-publication-observation")]
    assert_eq!(
        *outcomes.lock().unwrap(),
        ["publish_result", "consumed", "result_sent", "queue created"]
    );
}

#[test]
fn guarded_application_error_publishes_typed_unknown_before_cleanup() {
    use crate::consensus::{
        ConsensusIdentity, Voter,
        driver::{
            AdmissionError, DriverError, DriverOptions, Failure,
            application::{ApplicationLimits, Hub, Policy, projection::Projection, validation},
            engine::Engine,
        },
    };
    use raft::eraftpb::{Entry, HardState};
    use storage::{ConsensusMemoryStore, StorageError};
    use tokio::sync::oneshot::error::TryRecvError;

    let namespace = NamespaceName::new("tenant").unwrap();
    let proposal = DurableProposal::unbound(Command::new(
        namespace.clone(),
        EntityPath::new("q").unwrap(),
        Timestamp::from_millis(1),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ));
    let data = proposal.encode().unwrap();
    let context = vec![9; 32];
    let identity = ConsensusIdentity::new(
        "application".into(),
        "typed-unknown".into(),
        namespace,
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: ([127, 0, 0, 1], 35101 + i as u16).into(),
        }),
    )
    .unwrap();
    let limits = ApplicationLimits::default();
    let options = DriverOptions::default();
    let charge = limits.original_charge().unwrap();
    let hub = Hub::new(Box::new(ConsensusMemoryStore::default()), limits);
    let pool = Pool::new(1, charge);
    let shared = Shared::new(pool.clone());
    let validated = validation::open(&hub, identity.clone(), 1, options.retained, true).unwrap();
    let (mut store, projection) = Projection::new(validated, shared).unwrap();
    // Seed the state after admission and commit, with application still pending.
    store
        .persist(
            &[Entry {
                index: 1,
                term: 1,
                data: data.clone().into(),
                context: context.clone().into(),
                ..Default::default()
            }],
            Some(&HardState {
                term: 1,
                vote: 1,
                commit: 1,
                ..Default::default()
            }),
        )
        .unwrap();
    let codec = options.validate(&identity, 1).unwrap();
    let mut engine = Engine::new_with_policy(
        store,
        options,
        codec,
        Policy::Committed(Box::new(projection)),
    )
    .unwrap();
    let (original, mut receipt) = Original::new(data, context, 1, pool.reserve(charge).unwrap());
    engine.application.track(original, 1).unwrap();
    let receiver = receipt.receiver.as_mut().unwrap();
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(pool.usage(), (1, charge));
    assert!(engine.application_work());

    let returned_error: Result<(), DriverError> = Err(DriverError::Application(
        ApplicationError::Storage(StorageError::Backend {
            operation: "indexed apply",
            detail: "precomputed error value".into(),
        }),
    ));
    assert_eq!(
        engine.guarded(|_| returned_error),
        Err(AdmissionError::Failed)
    );
    assert!(engine.status.retired && !engine.status.accepting_proposals);
    assert_eq!(engine.status.failure, Some(Failure::Application));
    // Receipt::wait maps a closed sender to Unknown too; require the actual message.
    assert!(matches!(
        receiver.try_recv(),
        Ok(Err(ApplicationError::Unknown))
    ));

    engine.application_turn();
    assert_eq!(engine.status.applied, 0);
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Closed)));
    drop(receipt);
    assert_eq!(pool.usage(), (1, charge), "owner still holds the original");
    engine.application.stop();
    assert_eq!(pool.usage(), (0, 0));
}
