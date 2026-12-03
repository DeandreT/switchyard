use std::error::Error;

use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, DeadLetterReason, Delivery,
    DurableProposal, DurableProposalError, EntityPath, MessageContent, MessageState, NamespaceName,
    RawMessage, ReceiveMode, SequenceNumber, SessionDelivery, SessionHold, SessionId, StateMachine,
    SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig, keys,
    snapshot_validation::validate_complete_state,
};
use storage::StateStore;
use testkit::{DurableProvider, MemoryProvider, StoreProvider};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

fn raw(id: &str, session_id: Option<&SessionId>, due: Option<u64>) -> MessageContent {
    MessageContent::Raw(RawMessage {
        message_id: id.into(),
        body: id.as_bytes().to_vec(),
        session_id: session_id.cloned(),
        scheduled_enqueue_at: due.map(Timestamp::from_millis),
        ..RawMessage::default()
    })
}

fn session_fanout<P: StoreProvider>(provider: P) -> Result {
    let ns = NamespaceName::new("tenant")?;
    let topic = EntityPath::new("orders")?;
    let name = SubscriptionName::new("grouped")?;
    let grouped = topic.subscription(&name)?;
    let plain = topic.subscription(&SubscriptionName::new("plain")?)?;
    let shadow = grouped.dead_letter_queue()?;
    let cart = SessionId::new("Cart")?;
    let other = SessionId::new("Other")?;
    let command = |entity: &EntityPath, at, kind| {
        Command::new(ns.clone(), entity.clone(), Timestamp::from_millis(at), kind)
    };
    let machine = StateMachine::new(provider.open()?);
    machine.apply(&command(
        &topic,
        1,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    ))?;
    let legacy = DurableProposal::unbound(command(
        &topic,
        2,
        CommandKind::SendContent {
            content: raw("legacy", Some(&cart), None),
        },
    ));
    assert_eq!(&legacy.encode()?[..8], b"SWDP\0\0\0\x04");
    assert_eq!(
        machine.apply(DurableProposal::decode(&legacy.encode()?)?.command()),
        Err(BrokerError::TopicSessionNotSupported),
    );
    // Schedule before either subscription exists, using a real durable intent.
    let topic_binding = machine.bind_entity(&ns, &topic)?;
    let original = DurableProposal::bound(BoundCommand::new(
        topic_binding.clone(),
        command(
            &topic,
            2,
            CommandKind::PublishSessionContent {
                messages: vec![
                    raw("scheduled", Some(&cart), Some(30)),
                    raw("missing-due", None, Some(30)),
                ],
            },
        ),
    ))?;
    let bytes = original.encode()?;
    assert_eq!(&bytes[..8], b"SWDP\0\0\0\x0e");
    assert_eq!(DurableProposal::decode(&bytes)?, original);
    let mut unsupported = bytes.clone();
    unsupported[7] = 12;
    assert_eq!(
        DurableProposal::decode(&unsupported),
        Err(DurableProposalError::UnsupportedVersion(12))
    );
    assert_eq!(
        machine.apply_bound(&BoundCommand::new(
            topic_binding,
            original.command().clone()
        ))?,
        CommandOutcome::Published {
            sequences: vec![SequenceNumber::new(1), SequenceNumber::new(2)],
            subscriptions: vec![],
        },
    );
    assert_eq!(
        machine
            .store()
            .get(&keys::topic_config(&ns, &topic))?
            .unwrap()[0],
        3
    );
    validate_complete_state(machine.store().snapshot()?.entries())?;
    drop(machine);
    let machine = StateMachine::new(provider.open()?);
    let create = DurableProposal::unbound(command(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name,
            config: SubscriptionConfig {
                requires_session: true,
                dead_lettering_on_filter_evaluation_exceptions: false,
                ..SubscriptionConfig::default()
            },
        },
    ));
    let encoded = create.encode()?;
    assert_eq!(&encoded[..8], b"SWDP\0\0\0\x0e");
    assert_eq!(DurableProposal::decode(&encoded)?, create);
    machine.apply(DurableProposal::decode(&encoded)?.command())?;
    machine.apply(&command(
        &topic,
        4,
        CommandKind::CreateSubscription {
            name: SubscriptionName::new("plain")?,
            config: SubscriptionConfig::default(),
        },
    ))?;
    assert_eq!(
        machine
            .store()
            .get(&keys::queue_config(&ns, &grouped))?
            .unwrap()[0],
        5
    );
    assert!(
        !machine
            .queue_config(&ns, &shadow)?
            .unwrap()
            .requires_session
    );

    let before = machine.store().snapshot()?;
    assert!(matches!(
        machine.apply(&command(
            &topic,
            5,
            CommandKind::PublishSessionContent {
                messages: vec![
                    raw("never-staged", Some(&cart), None),
                    MessageContent::AmqpTextIds(vec![0xff])
                ],
            }
        )),
        Err(BrokerError::MessageContent(_))
    ));
    assert_eq!(machine.store().snapshot()?, before);
    assert_eq!(
        machine.apply(&command(
            &topic,
            6,
            CommandKind::PublishSessionContent {
                messages: vec![
                    raw("first", Some(&cart), None),
                    raw("other", Some(&other), None),
                    raw("second", Some(&cart), None),
                    raw("missing", None, None)
                ],
            }
        ))?,
        CommandOutcome::Published {
            sequences: (3..=6).map(SequenceNumber::new).collect(),
            subscriptions: vec![grouped.clone(), plain.clone(), shadow.clone()],
        },
    );
    assert_eq!(
        machine.apply(&command(&topic, 30, CommandKind::ActivateScheduled))?,
        CommandOutcome::ScheduledActivated {
            activated: 2,
            deliverable_entities: vec![grouped.clone(), plain.clone(), shadow.clone()],
        },
    );
    assert!(machine.scheduled_sequences(&ns, &topic, 8)?.is_empty());
    assert!(machine.ready_sequences(&ns, &grouped, 8)?.is_empty());
    assert_eq!(
        machine.ready_sequences(&ns, &plain, 8)?,
        (3..=8).map(SequenceNumber::new).collect::<Vec<_>>(),
    );
    for n in [6, 8] {
        let record = machine
            .message(&ns, &shadow, SequenceNumber::new(n))?
            .unwrap();
        assert_eq!(
            record.dead_letter.unwrap().reason,
            DeadLetterReason::Application("Session ID is null".into())
        );
        assert_eq!(
            (record.session_id, record.expires_at, record.state),
            (None, None, MessageState::Ready)
        );
    }
    let accept = |id: &SessionId| CommandKind::AcceptSession {
        session_id: Some(id.clone()),
        lock_duration_millis: None,
    };
    let CommandOutcome::SessionAccepted(Some(grant)) =
        machine.apply(&command(&grouped, 31, accept(&cart)))?
    else {
        panic!("grouped subscription granted Cart")
    };
    assert_eq!(
        machine.apply(&command(&grouped, 32, accept(&cart))),
        Err(BrokerError::SessionAlreadyLocked {
            session_id: cart.clone()
        }),
    );
    assert!(matches!(
        machine.apply(&command(&grouped, 32, accept(&other)))?,
        CommandOutcome::SessionAccepted(Some(_)),
    ));
    let binding = machine.bind_entity(&ns, &grouped)?;
    let receive = |hold: &SessionHold, at| -> Result<Delivery> {
        let CommandOutcome::Received(Some(delivery)) = machine.apply_bound(&BoundCommand::new(
            binding.clone(),
            command(
                &grouped,
                at,
                CommandKind::Receive {
                    mode: ReceiveMode::PeekLock,
                    lock_duration_millis: None,
                    session: Some(hold.clone()),
                },
            ),
        ))?
        else {
            panic!("session delivery")
        };
        Ok(delivery)
    };
    let hold = grant.hold();
    for (at, expected) in [(33, "first"), (34, "second"), (35, "scheduled")] {
        let delivery = receive(&hold, at)?;
        assert_eq!(delivery.body, expected.as_bytes());
        let complete = CommandKind::Complete {
            sequence: delivery.sequence,
            lock_token: delivery.lock.unwrap().token,
        };
        let kind =
            CommandKind::SessionDelivery(SessionDelivery::new(hold.clone(), complete).unwrap());
        assert_eq!(
            machine.apply_bound(&BoundCommand::new(
                binding.clone(),
                command(&grouped, at, kind)
            ))?,
            CommandOutcome::Completed
        );
    }
    validate_complete_state(machine.store().snapshot()?.entries())?;
    // A real bounded retirement can remove session rows, session-ready
    // indexes and the shadow without opening up any live partial subscription.
    let CommandOutcome::EntityRetirementStarted { generation } =
        machine.apply_bound(&BoundCommand::new(
            binding,
            command(&grouped, 36, CommandKind::BeginEntityRetirement),
        ))?
    else {
        panic!("retirement starts")
    };
    assert!(matches!(
        machine.apply(&command(
            &grouped,
            37,
            CommandKind::ContinueEntityRetirement { generation }
        ))?,
        CommandOutcome::EntityRetirementProgress { complete: true, .. },
    ));
    assert!(machine.queue_config(&ns, &grouped)?.is_none());
    assert_eq!(machine.ready_sequences(&ns, &plain, 8)?.len(), 6);
    validate_complete_state(machine.store().snapshot()?.entries())?;
    Ok(())
}

#[test]
fn memory_session_subscriptions_route_activate_settle_and_retire() -> Result {
    session_fanout(MemoryProvider::new())
}

#[test]
fn fjall_session_subscriptions_route_activate_settle_and_retire() -> Result {
    session_fanout(DurableProvider::temporary()?)
}
