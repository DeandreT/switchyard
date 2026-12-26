//! Actual Broker handles, administration and timer against the quorum owner.
//! The separate-process runtime and protocol lifecycle have their own fixture.

#![cfg_attr(test, recursion_limit = "256")]

use std::{net::TcpListener, time::Duration};

use admin_api::{
    CreateEntityRequest, EntityAddress, EntityKind, EntityOptions, GetEntityRequest,
    ListEntitiesRequest, ServiceError,
    atom::{
        https::Refusal, queue_delete::QueueDeleteBackend,
        subscription_delete::SubscriptionDeleteBackend,
    },
};
use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions, Role,
        application::ApplicationLimits,
        primary::{PrimaryClock, PrimaryError, PrimaryOwner, PrimaryRouter},
    },
};
use domain::{
    AdminCatalogKind, CommandKind, CommandOutcome, EntityBindingKind, EntityPath, NamespaceName,
    ReceiveMode, SequenceNumber, Timestamp,
};
use server::{
    AdminService, Broker, Clock, ManualClock, ProposeError, RetirementError, SubmitError,
    TimerWorker,
};
use storage::ConsensusFjallStore;
use tokio::{runtime::Handle, task::JoinSet, time::timeout};

#[path = "../src/test_deadline.rs"]
mod test_deadline;
use test_deadline::WAIT;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloned_consumers_use_only_the_quorum_owner() {
    let directory = tempfile::tempdir().unwrap();
    let namespace = NamespaceName::new("tenant").unwrap();
    let queue = EntityPath::new("orders").unwrap();
    let listeners: [_; 3] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let placement = ConsensusIdentity::new(
        "broker-fixture".into(),
        "fixed-group".into(),
        namespace.clone(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: listeners[i].local_addr().unwrap(),
        }),
    )
    .unwrap();
    drop(listeners);

    let clock = ManualClock::at(1_000);
    let options = DriverOptions {
        tick_interval: Some(Duration::from_millis(30)),
        election_ticks: 300,
        ..DriverOptions::default()
    };
    let mut limits = ApplicationLimits {
        max_originals: 4,
        ..ApplicationLimits::default()
    };
    limits.original_bytes = limits.original_charge().unwrap() * limits.max_originals;
    let mut owners = JoinSet::new();
    let mut replicas = Vec::new();
    for voter in placement.voters() {
        let store = directory.path().join(format!("store-{}", voter.id));
        let clock = clock.clone();
        let (mut owner, replica) = PrimaryOwner::bind(
            placement.clone(),
            voter.id,
            options.clone(),
            limits,
            PrimaryClock::new(move || clock.now(), 500),
            true,
            || ConsensusFjallStore::open(store),
        )
        .await
        .unwrap();
        replicas.push(replica);
        owners.spawn(async move {
            let report = owner.run().await;
            assert!(owner.error().is_none(), "owner failed: {:?}", owner.error());
            report
        });
    }
    let replicas: [_; 3] = replicas.try_into().ok().unwrap();
    replicas[0].campaign().unwrap().wait().await.unwrap();
    timeout(WAIT, async {
        loop {
            let status = replicas[0].driver_status();
            if status.role == Role::Leader && status.applied > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the elected owner applied a current-term entry");

    let router = PrimaryRouter::new(placement, replicas.clone(), 2).unwrap();
    let broker = Broker::spawn_replicated(router, Handle::current());
    let sender = broker.handle();
    let receiver = sender.clone();
    let admin = AdminService::new(namespace.clone(), sender.clone());
    let address = EntityAddress::Entity {
        path: queue.to_string(),
    };
    let definition = admin
        .create(CreateEntityRequest {
            namespace: namespace.to_string(),
            address: address.clone(),
            kind: EntityKind::Queue,
            options: EntityOptions::default(),
        })
        .await
        .unwrap();
    let get = || GetEntityRequest {
        namespace: namespace.to_string(),
        address: address.clone(),
    };
    assert_eq!(admin.get(get()).await.unwrap(), definition);
    let page = admin
        .list(ListEntitiesRequest {
            namespace: namespace.to_string(),
            kind: AdminCatalogKind::All,
            limit: 8,
            continuation: None,
        })
        .await
        .unwrap();
    assert_eq!(page.entities.as_slice(), std::slice::from_ref(&definition));

    let binding = receiver
        .bind_entity(namespace.clone(), queue.clone())
        .await
        .unwrap();
    assert_eq!(
        sender
            .bind_queue_delete(namespace.clone(), queue.clone())
            .await,
        Err(Refusal::Unsupported),
    );
    let child = queue
        .subscription(&domain::SubscriptionName::new("workers").unwrap())
        .unwrap();
    assert_eq!(
        sender
            .bind_subscription_delete(namespace.clone(), child)
            .await,
        Err(Refusal::Unsupported),
    );
    assert_eq!(
        sender
            .admin_retire(EntityBindingKind::Queue, binding.clone())
            .await,
        Err(RetirementError::Unsupported),
    );
    assert!(matches!(
        sender
            .submit_bound(binding.clone(), CommandKind::BeginEntityRetirement)
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::InvalidCommand(_),
        ))),
    ));
    assert_eq!(admin.get(get()).await.unwrap(), definition);
    assert_eq!(
        sender
            .submit_bound(
                binding.clone(),
                CommandKind::Send {
                    message_id: "scheduled".into(),
                    body: b"quorum fixture".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                    envelope: None,
                },
            )
            .await
            .unwrap(),
        CommandOutcome::Sent {
            sequence: SequenceNumber::new(1),
        }
    );
    let receive = || CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: None,
        session: None,
    };
    assert_eq!(
        receiver.submit_bound(binding.clone(), receive()).await,
        Ok(CommandOutcome::Received(None))
    );
    clock.set(2_000);
    let timer_handle = broker.handle();
    let sweep = tokio::task::spawn_blocking(move || {
        let report = TimerWorker::new(&timer_handle).sweep_once().unwrap();
        let applied = timer_handle.last_applied_blocking().unwrap();
        (report, applied)
    })
    .await
    .unwrap();
    assert_eq!(sweep.0.scheduled_activated, 1);
    assert_eq!(sweep.0.commands_failed, 0);
    assert_eq!(sweep.1, Timestamp::from_millis(2_000));

    let CommandOutcome::Received(Some(delivery)) = receiver
        .submit_bound(binding.clone(), receive())
        .await
        .unwrap()
    else {
        panic!("expected a real locked delivery");
    };
    assert_eq!(delivery.body, b"quorum fixture");
    assert_eq!(
        sender
            .submit_bound(
                binding.clone(),
                CommandKind::Complete {
                    sequence: delivery.sequence,
                    lock_token: delivery.lock.unwrap().token,
                },
            )
            .await,
        Ok(CommandOutcome::Completed)
    );
    assert_eq!(
        receiver.submit_bound(binding, receive()).await,
        Ok(CommandOutcome::Received(None))
    );

    let ordinal = replicas[0].status().applied_ordinal;
    assert!(ordinal >= 7);
    timeout(WAIT, async {
        while replicas
            .iter()
            .any(|r| r.status().applied_ordinal < ordinal)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all stores applied the consumer's committed originals");

    replicas[1].retire();
    replicas[2].retire();
    assert_eq!(
        admin.get(get()).await,
        Err(ServiceError::Backend(SubmitError::Propose(
            ProposeError::Primary(PrimaryError::Unavailable)
        ))),
        "a broker clone cannot read its local catalog without the group"
    );
    assert_eq!(replicas[0].status().applied_ordinal, ordinal);

    tokio::task::spawn_blocking(move || drop(broker))
        .await
        .unwrap();
    replicas[0].retire();
    while let Some(result) = timeout(WAIT, owners.join_next()).await.unwrap() {
        let report = result.unwrap();
        assert_eq!(report.panics, 0);
    }
    assert_eq!(
        receiver.bind_entity(namespace, queue).await,
        Err(SubmitError::BrokerStopped)
    );
}
