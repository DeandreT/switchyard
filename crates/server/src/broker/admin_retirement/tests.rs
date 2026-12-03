use std::{
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use domain::{
    MessageInput, QueueConfig, SequenceNumber, StateMachine, SubscriptionConfig, SubscriptionName,
    TopicConfig, keys,
};
use testkit::{DurableProvider, MemoryProvider, StoreProvider};

use super::*;
use crate::{ManualClock, test_deadline::WAIT};

fn create_queue(handle: &BrokerHandle, ns: &NamespaceName, queue: &EntityPath) {
    assert_eq!(
        handle.submit_blocking(
            ns.clone(),
            queue.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ),
        Ok(CommandOutcome::QueueCreated),
    );
}

async fn wait_complete(handle: &BrokerHandle, receipt: &RetirementReceipt) {
    tokio::time::timeout(WAIT, async {
        while handle
            .admin_retirement_status(receipt.clone())
            .await
            .unwrap()
            == RetirementStatus::Cleaning
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the owner finishes its persisted cleanup");
}

fn owner_with_cleanup_parked(store: &storage::MemoryStore, namespace: &NamespaceName) -> Broker {
    let mut cleanup = Cleanup::new(namespace.clone());
    // Make interim results deterministic; scheduled cleanup is exercised
    // after this owner stops.
    cleanup.due = Instant::now() + WAIT;
    Broker::spawn_core(
        LocalAdapter(LocalProposer::new(
            StateMachine::new(store.clone()),
            ManualClock::at(10),
        )),
        Some(cleanup),
    )
}

struct PauseHideAndFirstContinuation {
    calls: AtomicUsize,
    entered: flume::Sender<usize>,
    resume: flume::Receiver<()>,
}

impl Clock for PauseHideAndFirstContinuation {
    fn now(&self) -> Timestamp {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call < 2 {
            self.entered.send(call).unwrap();
            self.resume.recv_timeout(WAIT).unwrap();
        }
        Timestamp::from_millis(10)
    }
}

async fn dropped_request_and_pending_reopen(provider: impl StoreProvider) {
    let ns = NamespaceName::new("tenant").unwrap();
    let queue = EntityPath::new("orders").unwrap();
    let store = provider.open().unwrap();
    let mut messages = Vec::new();
    for index in 0..96 {
        messages.push(MessageInput {
            message_id: format!("order-{index}"),
            ..Default::default()
        });
    }
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(store.clone()),
        ManualClock::at(10),
    ));
    let handle = broker.handle();
    create_queue(&handle, &ns, &queue);
    assert!(matches!(
        handle.submit_blocking(
            ns.clone(),
            queue.clone(),
            CommandKind::SendBatch { messages }
        ),
        Ok(CommandOutcome::BatchSent { stored: 96, .. }),
    ));
    let binding = handle.bind_entity(ns.clone(), queue.clone()).await.unwrap();
    let before = store.snapshot().unwrap();
    assert_eq!(
        handle
            .admin_retire(EntityBindingKind::Queue, binding.clone())
            .await,
        Err(RetirementError::Unsupported),
    );
    assert_eq!(
        handle
            .submit_bound(binding.clone(), CommandKind::BeginEntityRetirement)
            .await,
        Err(SubmitError::Propose(
            BrokerError::InvalidEntityBinding.into()
        )),
    );
    assert_eq!(store.snapshot().unwrap(), before);
    drop(broker);

    let (entered, waiting) = flume::bounded(1);
    let (resume, paused) = flume::bounded(1);
    let machine = StateMachine::new(store.clone());
    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(
            StateMachine::new(store.clone()),
            PauseHideAndFirstContinuation {
                calls: AtomicUsize::new(0),
                entered,
                resume: paused,
            },
        ),
        ns.clone(),
    );
    let stopped_handle = broker.handle();
    let mut call = Box::pin(stopped_handle.admin_retire(EntityBindingKind::Queue, binding.clone()));
    assert_eq!(
        call.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Pending,
    );
    assert_eq!(waiting.recv_timeout(WAIT).unwrap(), 0, "hide is gated");
    assert_eq!(store.snapshot().unwrap(), before);
    drop(call);
    resume.send(()).unwrap();
    assert_eq!(
        waiting.recv_timeout(WAIT).unwrap(),
        1,
        "the owner proceeds to the separately gated cleanup despite reply loss",
    );
    assert!(machine.admin_queue(&ns, &queue).unwrap().is_none());
    assert!(!machine.retirement_complete(&binding).unwrap());
    assert_eq!(
        machine.retirement_generation(&ns, &queue).unwrap(),
        Some(binding.generation()),
    );

    stopped_handle.enqueue_blocking(Request::Stop).unwrap();
    resume.send(()).unwrap();
    drop(broker);
    assert_eq!(
        store
            .scan_keys(&keys::message_prefix(&ns, &queue), 96)
            .unwrap()
            .len(),
        96 - domain::MAX_RETIREMENT_KEYS as usize,
    );
    assert!(!machine.retirement_complete(&binding).unwrap());
    assert_eq!(
        stopped_handle
            .admin_retire(EntityBindingKind::Queue, binding.clone())
            .await,
        Err(RetirementError::BrokerStopped),
    );
    drop(machine);
    drop(store);

    let store = provider.open().unwrap();
    let machine = StateMachine::new(store.clone());
    assert!(!machine.retirement_complete(&binding).unwrap());
    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store.clone()), ManualClock::at(20)),
        ns.clone(),
    );
    let handle = broker.handle();
    // The previous requester discarded its receipt. This binds the status
    // assertion to the exact hide observed before shutdown.
    let receipt = RetirementReceipt(binding.clone());
    wait_complete(&handle, &receipt).await;
    assert_eq!(machine.retirement_generation(&ns, &queue).unwrap(), None,);
    assert!(machine.ready_sequences(&ns, &queue, 1).unwrap().is_empty());
    create_queue(&handle, &ns, &queue);
    let recreated = handle.bind_entity(ns.clone(), queue.clone()).await.unwrap();
    assert_eq!(recreated.generation(), binding.generation() + 1);
    let before = store.snapshot().unwrap();
    let stale = RetirementError::Propose(BrokerError::StaleEntityBinding.into());
    assert_eq!(
        handle.admin_retire(EntityBindingKind::Queue, binding).await,
        Err(stale.clone()),
    );
    assert_eq!(handle.admin_retirement_status(receipt).await, Err(stale));
    assert_eq!(store.snapshot().unwrap(), before);
    assert_eq!(
        handle
            .submit(
                ns,
                queue,
                CommandKind::SendBatch {
                    messages: vec![MessageInput {
                        message_id: "fresh".into(),
                        ..Default::default()
                    }],
                }
            )
            .await
            .unwrap(),
        CommandOutcome::BatchSent {
            sequences: vec![SequenceNumber::new(97)],
            stored: 1,
        },
    );
}

#[tokio::test]
async fn memory_owner_keeps_custody_after_request_loss_and_restart() {
    dropped_request_and_pending_reopen(MemoryProvider::new()).await;
}

#[tokio::test]
async fn fjall_owner_keeps_custody_after_request_loss_and_reopen() {
    dropped_request_and_pending_reopen(DurableProvider::temporary().unwrap()).await;
}

#[test]
fn cleanup_completes_selected_pre_cursor_and_forward_jobs_during_new_arrivals() {
    let ns = NamespaceName::new("tenant").unwrap();
    let original = EntityPath::new("orders").unwrap();
    let proposer = LocalProposer::new(
        StateMachine::new(storage::MemoryStore::default()),
        ManualClock::at(10),
    );
    let create = |path: &EntityPath| {
        proposer
            .propose(
                &ns,
                path,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .unwrap();
        proposer.bind_entity(&ns, path).unwrap()
    };
    let binding = create(&original);
    proposer
        .propose(
            &ns,
            &original,
            CommandKind::SendBatch {
                messages: (0..96)
                    .map(|index| MessageInput {
                        message_id: format!("order-{index}"),
                        ..Default::default()
                    })
                    .collect(),
            },
        )
        .unwrap();
    assert!(matches!(
        begin(&proposer, binding.clone()),
        Ok(RetirementStart::Hidden(_)),
    ));
    let machine = proposer.machine();
    let mut scan = CleanupScan::default();
    assert!(page(&proposer, &ns, &mut scan).unwrap());
    assert!(!machine.retirement_complete(&binding).unwrap());

    // The first turn already selected `orders`; `a-1` now sorts behind it.
    let behind = EntityPath::new("a-1").unwrap();
    let behind_binding = create(&behind);
    proposer
        .propose(
            &ns,
            &behind,
            CommandKind::SendBatch {
                messages: vec![MessageInput {
                    message_id: "behind".into(),
                    ..Default::default()
                }],
            },
        )
        .unwrap();
    assert!(matches!(
        begin(&proposer, behind_binding.clone()),
        Ok(RetirementStart::Hidden(_)),
    ));
    let forward = EntityPath::new(format!("z-{:03}", FORWARD_JOBS_PER_REVISIT - 1)).unwrap();
    let forward_binding = create(&forward);
    proposer
        .propose(
            &ns,
            &forward,
            CommandKind::SendBatch {
                messages: (0..40)
                    .map(|index| MessageInput {
                        message_id: format!("forward-{index}"),
                        ..Default::default()
                    })
                    .collect(),
            },
        )
        .unwrap();
    assert!(matches!(
        begin(&proposer, forward_binding.clone()),
        Ok(RetirementStart::Hidden(_)),
    ));
    for index in 0..FORWARD_JOBS_PER_REVISIT + 3 {
        let path = EntityPath::new(format!("z-{index:03}")).unwrap();
        if path != forward {
            assert!(matches!(
                begin(&proposer, create(&path)),
                Ok(RetirementStart::Hidden(_)),
            ));
        }
        assert!(page(&proposer, &ns, &mut scan).unwrap());
        // New work keeps the suffix nonempty, including on the revisit turn.
        assert!(machine.retirement_generation(&ns, &path).unwrap().is_some());
        if index == 2 {
            assert!(machine.retirement_complete(&binding).unwrap());
            assert!(!machine.retirement_complete(&behind_binding).unwrap());
        }
    }
    assert!(machine.retirement_complete(&behind_binding).unwrap());
    assert!(!machine.retirement_complete(&forward_binding).unwrap());

    // Keep adding jobs ahead of the revisit cursor but below its saved end.
    // The forward job needs two pages and must finish before that range drains.
    for index in 0..4 {
        let path = EntityPath::new(format!("b-{index:03}")).unwrap();
        assert!(matches!(
            begin(&proposer, create(&path)),
            Ok(RetirementStart::Hidden(_)),
        ));
        assert!(page(&proposer, &ns, &mut scan).unwrap());
        assert!(machine.retirement_generation(&ns, &path).unwrap().is_some());
        if index == 0 {
            assert!(!machine.retirement_complete(&forward_binding).unwrap());
            let ready = machine.ready_sequences(&ns, &forward, 40).unwrap();
            assert!(!ready.is_empty() && ready.len() < 40);
        }
    }
    assert!(machine.retirement_complete(&forward_binding).unwrap());
    let visited = EntityPath::new("b-001").unwrap();
    assert_eq!(machine.retirement_generation(&ns, &visited).unwrap(), None);
}

#[tokio::test]
async fn owner_rejects_wrong_authority_and_reports_topic_and_child_outcomes() {
    let store = storage::MemoryStore::default();
    let ns = NamespaceName::new("tenant").unwrap();
    let foreign_ns = NamespaceName::new("tenant-other").unwrap();
    let topic = EntityPath::new("orders").unwrap();
    let child_name = SubscriptionName::new("independent").unwrap();
    let cascade_name = SubscriptionName::new("cascade").unwrap();
    let child = topic.subscription(&child_name).unwrap();
    let cascade = topic.subscription(&cascade_name).unwrap();
    let foreign_job = EntityPath::new("pending").unwrap();
    let broker = owner_with_cleanup_parked(&store, &foreign_ns);
    let handle = broker.handle();
    create_queue(&handle, &foreign_ns, &foreign_job);
    let foreign_job_binding = handle
        .bind_entity(foreign_ns.clone(), foreign_job.clone())
        .await
        .unwrap();
    assert!(matches!(
        handle
            .admin_retire(EntityBindingKind::Queue, foreign_job_binding.clone())
            .await,
        Ok(RetirementStart::Hidden(_)),
    ));
    drop(broker);

    let broker = owner_with_cleanup_parked(&store, &ns);
    let handle = broker.handle();
    create_queue(&handle, &foreign_ns, &topic);
    assert_eq!(
        handle.submit_blocking(
            ns.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            }
        ),
        Ok(CommandOutcome::TopicCreated),
    );
    for (name, path) in [(child_name, &child), (cascade_name, &cascade)] {
        assert_eq!(
            handle.submit_blocking(
                ns.clone(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name,
                    config: SubscriptionConfig::default(),
                }
            ),
            Ok(CommandOutcome::SubscriptionCreated {
                entity: path.clone()
            }),
        );
    }
    let parent = handle.bind_entity(ns.clone(), topic.clone()).await.unwrap();
    let backing = handle.bind_entity(ns.clone(), child.clone()).await.unwrap();
    let shadow = handle
        .bind_entity(ns.clone(), child.dead_letter_queue().unwrap())
        .await
        .unwrap();
    let foreign = handle
        .bind_entity(foreign_ns.clone(), topic.clone())
        .await
        .unwrap();
    let before = store.snapshot().unwrap();
    for (kind, binding, error) in [
        (
            EntityBindingKind::Queue,
            parent.clone(),
            RetirementError::KindMismatch,
        ),
        (
            EntityBindingKind::Subscription,
            shadow,
            RetirementError::NotOwner,
        ),
        (
            EntityBindingKind::Queue,
            foreign.clone(),
            RetirementError::ForeignNamespace,
        ),
    ] {
        assert_eq!(handle.admin_retire(kind, binding).await, Err(error));
    }
    assert_eq!(store.snapshot().unwrap(), before);
    let RetirementStart::Hidden(child_receipt) = handle
        .admin_retire(EntityBindingKind::Subscription, backing)
        .await
        .unwrap()
    else {
        panic!("the subscription is independently hidden")
    };
    assert_eq!(
        handle.admin_retirement_status(child_receipt.clone()).await,
        Ok(RetirementStatus::Cleaning),
    );
    let before = store.snapshot().unwrap();
    assert_eq!(
        handle
            .admin_retire(EntityBindingKind::Topic, parent.clone())
            .await,
        Ok(RetirementStart::WaitingForSubscription { entity: child }),
    );
    assert_eq!(store.snapshot().unwrap(), before);
    drop(broker);

    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store.clone()), ManualClock::at(20)),
        ns.clone(),
    );
    let handle = broker.handle();
    wait_complete(&handle, &child_receipt).await;
    let RetirementStart::Hidden(parent_receipt) = handle
        .admin_retire(EntityBindingKind::Topic, parent)
        .await
        .unwrap()
    else {
        panic!("the topic is hidden after its independent child completes")
    };
    assert_eq!(
        handle.bind_entity(ns, cascade).await,
        Err(SubmitError::Propose(BrokerError::EntityNotFound.into())),
    );
    wait_complete(&handle, &parent_receipt).await;
    assert_eq!(
        handle.bind_entity(foreign_ns.clone(), topic).await,
        Ok(foreign),
    );
    drop(broker);
    assert_eq!(
        StateMachine::new(store)
            .retirement_generation(&foreign_ns, &foreign_job)
            .unwrap(),
        Some(foreign_job_binding.generation()),
    );
}
