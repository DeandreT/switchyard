//! Actual local broker custody, timer retries, and retained finite identity.

use std::{error::Error, num::NonZeroU64, time::Duration};

use admin_api::{
    CreateEntityRequest, EntityAddress, EntityKind, EntityOptions, ServiceError, UnsupportedFeature,
};
use amqp::{
    Body, ClientConnection as Connection, ClientReceiver as Receiver, ClientSender as Sender,
    ClientSession as Session, Message, MessageAnnotations, MessageId, Outcome, Properties, Value,
};
use domain::{
    BrokerError, Command, CommandKind, CommandOutcome, EntityBindingKind, EntityPath,
    MessageContent, NamespaceName, SequenceNumber, SubscriptionConfig, SubscriptionName, Timestamp,
    TopicConfig, topic_accounting::TopicLedger,
};
use server::{
    Broker, BrokerHandle, ManualClock, ProposeError, RetirementStart, RetirementStatus,
    SubmitError, TimerWorker,
};
use tokio::{net::TcpListener, time::timeout};

#[path = "../src/test_deadline.rs"]
mod test_deadline;

use test_deadline::WAIT;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

const START: u64 = 1_000;
const DUE: u64 = 2_000;

fn identity() -> Result<(NamespaceName, EntityPath)> {
    Ok((NamespaceName::new("tenant")?, EntityPath::new("events")?))
}

fn create_topic() -> CommandKind {
    CommandKind::CreateTopic {
        config: TopicConfig::default(),
    }
}

fn create_child(name: &str) -> Result<CommandKind> {
    Ok(CommandKind::CreateSubscription {
        name: SubscriptionName::new(name)?,
        config: SubscriptionConfig::default(),
    })
}

fn message(id: &str, bytes: usize, due: bool) -> Message {
    let mut message = Message::builder()
        .properties(Properties {
            message_id: Some(id.to_owned().into()),
            ..Properties::default()
        })
        .body(Body::Data(vec![vec![42; bytes].into()]))
        .build();
    if due {
        let mut annotations = MessageAnnotations::default();
        annotations.insert(
            "x-opt-scheduled-enqueue-time",
            Value::Timestamp((DUE as i64).into()),
        );
        message.message_annotations = Some(annotations);
    }
    message
}

fn content(message: &Message) -> Result<CommandKind> {
    Ok(CommandKind::SendContent {
        content: MessageContent::Amqp(amqp::encode_message(message)?),
    })
}

fn measure(children: &[&str], copies: &[&Message]) -> Result<u64> {
    let (namespace, path) = identity()?;
    let mut ledger = TopicLedger::memory(namespace.clone(), path.clone())?;
    let mut apply = |kind| {
        ledger.apply(&Command::new(
            namespace.clone(),
            path.clone(),
            Timestamp::from_millis(START),
            kind,
        ))
    };
    apply(create_topic())?;
    for name in children {
        apply(create_child(name)?)?;
    }
    for copy in copies {
        apply(content(copy)?)?;
    }
    Ok(ledger.usage()?.bytes())
}

fn definitions(handle: &BrokerHandle, children: &[&str]) -> Result {
    let (namespace, path) = identity()?;
    assert_eq!(
        handle.submit_blocking(namespace.clone(), path.clone(), create_topic())?,
        CommandOutcome::TopicCreated,
    );
    for name in children {
        assert!(matches!(
            handle.submit_blocking(namespace.clone(), path.clone(), create_child(name)?)?,
            CommandOutcome::SubscriptionCreated { .. },
        ));
    }
    Ok(())
}

fn peek(
    handle: &BrokerHandle,
    namespace: &NamespaceName,
    path: &EntityPath,
) -> Result<Vec<String>> {
    let CommandOutcome::Peeked(rows) = handle.submit_blocking(
        namespace.clone(),
        path.clone(),
        CommandKind::Peek {
            from_sequence: SequenceNumber::new(1),
            max_messages: 10,
            session: None,
        },
    )?
    else {
        panic!("expected a peek page")
    };
    Ok(rows.into_iter().map(|row| row.message_id).collect())
}

async fn wait_until_empty(
    handle: &BrokerHandle,
    namespace: &NamespaceName,
    paths: &[EntityPath],
) -> Result {
    timeout(WAIT, async {
        let mut checks = tokio::time::interval(Duration::from_millis(10));
        loop {
            checks.tick().await;
            let mut empty = true;
            for path in paths {
                empty &= peek(handle, namespace, path)?.is_empty();
            }
            if empty {
                return Ok::<_, Box<dyn Error>>(());
            }
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread")]
async fn finite_fjall_amqp_due_refusal_retries_after_actual_settlement() -> Result {
    let (namespace, path) = identity()?;
    let directory = tempfile::tempdir()?;
    let fill = message("filler", 800, false);
    let due = message("due", 800, true);
    let children = ["one", "two"];
    let child_paths = [
        path.subscription(&SubscriptionName::new("one")?)?,
        path.subscription(&SubscriptionName::new("two")?)?,
    ];
    let initially_used = measure(&children, &[&fill, &due])?;
    // Permit the fixture's two PeekLock transfers, without having room for the
    // extra fan-out while both earlier copies still occupy the ledger.
    let limit = NonZeroU64::new(initially_used + 128).unwrap();
    let ledger = TopicLedger::create_fjall_with_limit(
        directory.path(),
        namespace.clone(),
        path.clone(),
        Some(limit),
    )?;
    let clock = ManualClock::at(START);
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let handle = broker.handle();
    definitions(&handle, &children)?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("amqp://{}", listener.local_addr()?);
    let listener_namespace = namespace.clone();
    let listener_handle = handle.clone();
    let server = tokio::spawn(async move {
        protocol_amqp::AmqpListener::new(listener_handle, listener_namespace)
            .serve(listener)
            .await
    });
    let mut connection = timeout(
        WAIT,
        Connection::builder()
            .container_id("finite-topic-qualification")
            .open(address.as_str()),
    )
    .await??;
    let mut session = timeout(WAIT, Session::begin(&mut connection)).await??;
    let mut sender = timeout(WAIT, Sender::attach(&mut session, "topic", path.as_str())).await??;
    assert!(matches!(
        timeout(WAIT, sender.send(fill)).await??,
        Outcome::Accepted(_)
    ));
    assert!(matches!(
        timeout(WAIT, sender.send(due)).await??,
        Outcome::Accepted(_)
    ));

    let worker = TimerWorker::new(&handle);
    assert_eq!(
        worker.sweep_once()?.topic_activations_deferred_for_capacity,
        0
    );
    clock.set(DUE);
    let report = worker.sweep_once()?;
    assert_eq!(report.scheduled_activated, 0);
    assert_eq!(report.topic_activations_deferred_for_capacity, 1);
    assert_eq!(report.commands_failed, 0);
    assert!(!report.work_remaining);
    assert_eq!(
        handle.last_applied_blocking()?,
        Timestamp::from_millis(START)
    );
    assert_eq!(peek(&handle, &namespace, &path)?, ["due"]);
    for child in &child_paths {
        assert_eq!(peek(&handle, &namespace, child)?, ["filler"]);
    }

    let mut first = timeout(
        WAIT,
        Receiver::attach(&mut session, "one", "events/Subscriptions/one"),
    )
    .await??;
    let mut second = timeout(
        WAIT,
        Receiver::attach(&mut session, "two", "events/Subscriptions/two"),
    )
    .await??;
    for receiver in [&mut first, &mut second] {
        let delivery = timeout(WAIT, receiver.recv()).await??;
        assert_eq!(
            delivery
                .message()
                .properties
                .as_ref()
                .unwrap()
                .message_id
                .as_ref(),
            Some(&MessageId::from("filler"))
        );
        timeout(WAIT, receiver.accept(&delivery)).await??;
    }
    wait_until_empty(&handle, &namespace, &child_paths).await?;
    let report = worker.sweep_once()?;
    assert_eq!(report.scheduled_activated, 1);
    assert_eq!(report.topic_activations_deferred_for_capacity, 0);
    assert!(peek(&handle, &namespace, &path)?.is_empty());
    for receiver in [&mut first, &mut second] {
        let delivery = timeout(WAIT, receiver.recv()).await??;
        assert_eq!(
            delivery
                .message()
                .properties
                .as_ref()
                .unwrap()
                .message_id
                .as_ref(),
            Some(&MessageId::from("due"))
        );
        timeout(WAIT, receiver.accept(&delivery)).await??;
    }
    wait_until_empty(&handle, &namespace, &child_paths).await?;
    timeout(WAIT, connection.close()).await??;
    server.abort();
    drop(broker);
    assert!(matches!(
        storage::FjallStore::open(directory.path()),
        Err(storage::StorageError::UnsupportedStoreFormat {
            found: storage::TOPIC_CHARGE_STORE_FORMAT,
            expected: storage::ACTIVE_STORE_FORMAT,
        })
    ));
    let reopened = TopicLedger::reopen_fjall(directory.path(), namespace, path)?;
    assert_eq!(reopened.max_size_bytes(), Some(limit));
    assert_eq!(reopened.usage()?.bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn finite_fjall_owner_retires_and_recreates_the_v2_generation() -> Result {
    let (namespace, path) = identity()?;
    let directory = tempfile::tempdir()?;
    let small = message("small", 32, false);
    let exact = NonZeroU64::new(measure(&["one"], &[&small])?).unwrap();
    let clock = ManualClock::at(START);
    let ledger = TopicLedger::create_fjall_with_limit(
        directory.path(),
        namespace.clone(),
        path.clone(),
        Some(exact),
    )?;
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let handle = broker.handle();
    definitions(&handle, &["one"])?;
    let original = handle.bind_entity(namespace.clone(), path.clone()).await?;
    handle
        .submit_bound(original.clone(), content(&small)?)
        .await?;
    let RetirementStart::Hidden(receipt) = handle
        .admin_retire(EntityBindingKind::Topic, original.clone())
        .await?
    else {
        panic!("the topic should be hidden")
    };
    timeout(WAIT, async {
        let mut checks = tokio::time::interval(Duration::from_millis(10));
        loop {
            checks.tick().await;
            if handle.admin_retirement_status(receipt.clone()).await? == RetirementStatus::Complete
            {
                return Ok::<_, server::RetirementError>(());
            }
        }
    })
    .await??;
    drop(broker);
    let cleaned = TopicLedger::reopen_fjall(directory.path(), namespace.clone(), path.clone())?;
    assert_eq!(cleaned.usage()?.charges(), 0);
    assert_eq!(cleaned.usage()?.bytes(), 0);
    assert_eq!(cleaned.max_size_bytes(), Some(exact));

    let broker = Broker::spawn_finite_topic(cleaned, clock)?;
    let handle = broker.handle();
    definitions(&handle, &["one"])?;
    assert_eq!(
        handle
            .submit_bound(original.clone(), content(&small)?)
            .await,
        Err(SubmitError::Propose(BrokerError::StaleEntityBinding.into())),
    );
    let next = handle.bind_entity(namespace.clone(), path.clone()).await?;
    assert_eq!(next.generation(), original.generation() + 1);
    handle.submit_bound(next.clone(), content(&small)?).await?;
    assert!(matches!(
        handle.submit_bound(next, content(&small)?).await,
        Err(SubmitError::Propose(ProposeError::Broker(BrokerError::RetainedCapacityExceeded { limit, .. })))
            if limit == exact.get()
    ));
    drop(broker);
    let reopened = TopicLedger::reopen_fjall(directory.path(), namespace, path.clone())?;
    assert_eq!(reopened.max_size_bytes(), Some(exact));
    assert_eq!(
        reopened.bind(&path)?.generation(),
        original.generation() + 1
    );
    assert_eq!(reopened.usage()?.bytes(), exact.get());
    Ok(())
}

#[tokio::test]
async fn finite_memory_owner_serializes_competing_bound_proposals() -> Result {
    let (namespace, path) = identity()?;
    let first = message("first", 32, false);
    let other = message("other", 32, false);
    let exact = NonZeroU64::new(measure(&["one"], &[&first])?).unwrap();
    let ledger = TopicLedger::memory_with_limit(namespace.clone(), path.clone(), Some(exact))?;
    let broker = Broker::spawn_finite_topic(ledger, ManualClock::at(START))?;
    let handle = broker.handle();
    definitions(&handle, &["one"])?;
    let binding = handle.bind_entity(namespace.clone(), path.clone()).await?;
    let (left, right) = tokio::join!(
        handle.submit_bound(binding.clone(), content(&first)?),
        handle.submit_bound(binding, content(&other)?),
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let refusal = left.err().or_else(|| right.err());
    assert!(matches!(
        refusal,
        Some(SubmitError::Propose(ProposeError::Broker(
            BrokerError::RetainedCapacityExceeded { .. }
        )))
    ));
    let child = path.subscription(&SubscriptionName::new("one")?)?;
    assert_eq!(peek(&handle, &namespace, &child)?.len(), 1);
    assert!(!protocol_amqp::Broker::supports_queue_transactions(&handle));
    Ok(())
}

#[tokio::test]
async fn finite_fjall_native_admin_create_refuses_without_persisting_definitions() -> Result {
    let (namespace, path) = identity()?;
    let directory = tempfile::tempdir()?;
    let clock = ManualClock::at(START);
    let limit = NonZeroU64::new(4_096);
    let fresh = || {
        TopicLedger::create_fjall_with_limit(
            directory.path(),
            namespace.clone(),
            path.clone(),
            limit,
        )
    };
    let resume = || TopicLedger::reopen_fjall(directory.path(), namespace.clone(), path.clone());
    let inspect = || storage::TopicChargeFjallStore::open(directory.path())?.snapshot();

    let ledger = fresh()?;
    let empty = ledger.snapshot()?;
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let service = server::AdminService::new(namespace.clone(), broker.handle());
    assert!(matches!(
        service
            .create(CreateEntityRequest {
                namespace: namespace.as_str().into(),
                address: EntityAddress::Entity {
                    path: path.as_str().into()
                },
                kind: EntityKind::Topic,
                options: EntityOptions::default(),
            })
            .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        ))
    ));
    drop(broker);
    assert_eq!(inspect()?, empty);

    // Only the internal broker submission may provision this owner.
    let broker = Broker::spawn_finite_topic(fresh()?, clock.clone())?;
    assert_eq!(
        broker
            .handle()
            .submit_blocking(namespace.clone(), path.clone(), create_topic())?,
        CommandOutcome::TopicCreated,
    );
    drop(broker);
    let ledger = resume()?;
    let topic_only = ledger.snapshot()?;
    let broker = Broker::spawn_finite_topic(ledger, clock.clone())?;
    let service = server::AdminService::new(namespace.clone(), broker.handle());
    assert!(matches!(
        service
            .create(CreateEntityRequest {
                namespace: namespace.as_str().into(),
                address: EntityAddress::Subscription {
                    topic: path.as_str().into(),
                    name: "one".into()
                },
                kind: EntityKind::Subscription,
                options: EntityOptions::default(),
            })
            .await,
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile
        ))
    ));
    drop(broker);
    assert_eq!(inspect()?, topic_only);

    let broker = Broker::spawn_finite_topic(resume()?, clock)?;
    let child = path.subscription(&SubscriptionName::new("one")?)?;
    assert_eq!(
        broker
            .handle()
            .submit_blocking(namespace.clone(), path.clone(), create_child("one")?)?,
        CommandOutcome::SubscriptionCreated {
            entity: child.clone()
        },
    );
    drop(broker);
    assert!(resume()?.bind(&child).is_ok());
    Ok(())
}
