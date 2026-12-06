use super::*;
use domain::{
    Command, CommandKind, CommandOutcome, DurableProposal, EntityPath, IndexedApplyOutcome,
    IndexedWriter, NamespaceName, QueueConfig, Timestamp,
};
use storage::MemoryStore;
use tracing::{Event, Subscriber, field};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

#[derive(Default)]
struct Outcome(Option<String>);

impl field::Visit for Outcome {
    fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {}

    fn record_str(&mut self, field: &field::Field, value: &str) {
        if field.name() == "outcome" {
            self.0 = Some(value.to_owned());
        }
    }
}

struct Outcomes(Arc<Mutex<Vec<String>>>);

impl<S: Subscriber> Layer<S> for Outcomes {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() == "switchyard_receipt" {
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
        shared.complete(&entry, 1, 1, true, outcome);
        let delivered = receipt
            .receiver
            .as_mut()
            .unwrap()
            .try_recv()
            .unwrap()
            .unwrap();
        assert_eq!(
            delivered.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
    });
    assert_eq!(*outcomes.lock().unwrap(), ["queue created"]);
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
