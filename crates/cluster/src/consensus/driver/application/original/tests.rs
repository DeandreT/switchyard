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
