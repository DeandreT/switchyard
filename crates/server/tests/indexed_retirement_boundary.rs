//! Exercise ordinary consensus admission without granting it standalone V12.

use std::time::Duration;

use cluster::{
    CommittedReplay, Journal, ReplayError,
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverError, DriverOptions,
            application::{ApplicationError, ApplicationLimits, ApplicationOwner},
        },
    },
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposal, DurableProposalError,
    EntityPath, IndexedApplyOutcome, IndexedRetirementProposal, IndexedWriter, NamespaceName,
    QueueConfig, StateMachine, Timestamp, snapshot_validation::validate_complete_state,
};
use storage::{
    ConsensusBackend, ConsensusFjallStore, ConsensusMemoryStore, Key, MemoryStore, StateStore,
    StoreSnapshot, Value, WriteBatch,
};
use testkit::{DurableProvider, StoreProvider};

const DEADLINE: Duration = Duration::from_secs(15);

fn identity(namespace: &NamespaceName) -> ConsensusIdentity {
    let sockets: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    ConsensusIdentity::new(
        "standalone-retirement".into(),
        format!("fixture-{}", sockets[0].local_addr().unwrap().port()),
        namespace.clone(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: sockets[i].local_addr().unwrap(),
        }),
    )
    .unwrap()
}

fn options() -> DriverOptions {
    DriverOptions {
        tick_interval: None,
        ..DriverOptions::default()
    }
}

fn rows(provider: &DurableProvider) -> Vec<(Key, Value)> {
    let store = ConsensusFjallStore::open(provider.path()).unwrap();
    let rows = store.scan_from(&[], &[], 64).unwrap();
    assert!(
        rows.len() < 64,
        "the exact fixture image must fit in one page"
    );
    rows
}

async fn startup_from_standalone_image(
    namespace: &NamespaceName,
    image: &StoreSnapshot,
) -> DriverError {
    let mut backend = ConsensusMemoryStore::default();
    let mut batch = WriteBatch::default();
    for (key, value) in image.entries() {
        batch.push_put(key.clone(), value.clone());
    }
    backend.apply(batch).unwrap();
    let opening = ApplicationOwner::bind(
        identity(namespace),
        1,
        options(),
        ApplicationLimits::default(),
        false,
        || Ok(backend),
    );
    match tokio::time::timeout(DEADLINE, opening).await.unwrap() {
        Err(error) => error,
        Ok((mut unexpected, _)) => {
            tokio::time::timeout(DEADLINE, unexpected.finish())
                .await
                .unwrap();
            panic!("standalone retirement image must not acquire consensus authority");
        }
    }
}

#[tokio::test]
async fn actual_general_submission_and_replay_refuse_same_bytes_that_standalone_applies_once() {
    let local = DurableProvider::temporary().unwrap().preserving_failures();
    let cluster = DurableProvider::temporary().unwrap().preserving_failures();
    let namespace = NamespaceName::new("retirement").unwrap();
    let queue = EntityPath::new("q").unwrap();
    let store = local.open().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    let machine = StateMachine::new(store.clone());
    let create = DurableProposal::unbound(Command::new(
        namespace.clone(),
        queue.clone(),
        Timestamp::from_millis(1),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ));
    writer.apply(1, &create).unwrap();
    let binding = machine.bind_entity(&namespace, &queue).unwrap();
    let original = IndexedRetirementProposal::begin(binding, Timestamp::from_millis(2)).unwrap();
    let bytes = original.encode().unwrap();

    // Bootstrap, stop, and take an exact baseline of the physical F2 store
    // before exercising the same normal byte submission as general callers.
    let voter = identity(&namespace);
    let open = |fresh| {
        ApplicationOwner::bind(
            voter.clone(),
            1,
            options(),
            ApplicationLimits::default(),
            fresh,
            || ConsensusFjallStore::open(cluster.path()),
        )
    };
    let (mut owner, _) = tokio::time::timeout(DEADLINE, open(true))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(DEADLINE, owner.finish())
        .await
        .unwrap();
    drop(owner);
    let baseline = rows(&cluster);
    assert!(!baseline.is_empty());
    assert!(baseline.iter().all(|(key, _)| key[0] == 0xf2));

    let (mut owner, admission) = tokio::time::timeout(DEADLINE, open(false))
        .await
        .unwrap()
        .unwrap();
    let before = admission.driver_status();
    assert_eq!(before.pending_events, 0);
    assert!(matches!(
        admission.submit(bytes.clone(), Vec::new(), before.term),
        Err(ApplicationError::InvalidProposal)
    ));
    assert_eq!(admission.driver_status(), before);
    let status = admission.status();
    assert_eq!(
        (
            status.originals,
            status.original_bytes,
            status.projected,
            status.applied_ordinal
        ),
        (0, 0, 0, 0)
    );
    tokio::time::timeout(DEADLINE, owner.finish())
        .await
        .unwrap();
    drop(admission);
    drop(owner);
    assert_eq!(rows(&cluster), baseline);

    // A raw journal can hold opaque bytes, but ordinary committed replay must
    // reject the version before producing an applied checkpoint or domain row.
    let raw = MemoryStore::default();
    let mut journal = Journal::open(raw.clone()).unwrap();
    journal.append(1, &bytes).unwrap();
    journal.commit(1).unwrap();
    let committed = raw.snapshot().unwrap();
    assert!(matches!(
        CommittedReplay::open(raw.clone()),
        Err(ReplayError::Proposal {
            index: 1,
            source: DurableProposalError::UnsupportedVersion(12)
        }),
    ));
    assert_eq!(raw.snapshot().unwrap(), committed);

    let restored = IndexedRetirementProposal::decode(&bytes).unwrap();
    assert_eq!(restored, original);
    assert_eq!(
        writer.apply_retirement(2, &restored).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementStarted { generation: 1 }),
    );
    let pending = store.snapshot().unwrap();
    assert!(matches!(
        startup_from_standalone_image(&namespace, &pending).await,
        DriverError::Application(ApplicationError::Corrupt(
            "unowned physical row or closed capacity fence"
        )),
    ));
    assert_eq!(
        machine.bind_entity(&namespace, &queue),
        Err(BrokerError::EntityNotFound)
    );
    drop(writer);
    drop(machine);
    drop(store);

    let store = local.open().unwrap();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer.verify_latest_retirement(&restored).unwrap();
    assert_eq!(
        writer.apply_retirement(2, &restored).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    assert_eq!(store.snapshot().unwrap(), pending);
    let finish = IndexedRetirementProposal::continuation(
        namespace.clone(),
        queue.clone(),
        1,
        Timestamp::from_millis(3),
    )
    .unwrap();
    assert_eq!(
        writer.apply_retirement(3, &finish).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementProgress {
            deleted: 0,
            complete: true
        }),
    );
    let completed = store.snapshot().unwrap();
    validate_complete_state(completed.entries()).unwrap();
    assert_eq!(
        StateMachine::new(store).bind_entity(&namespace, &queue),
        Err(BrokerError::EntityNotFound)
    );
    // The completed 11 tombstone passes domain/catalog validation. It does
    // not supply missing quorum history or become a live consensus profile.
    assert!(matches!(
        startup_from_standalone_image(&namespace, &completed).await,
        DriverError::Application(ApplicationError::Replay(ReplayError::AppliedAhead {
            applied: 3,
            committed: 0
        })),
    ));
}
