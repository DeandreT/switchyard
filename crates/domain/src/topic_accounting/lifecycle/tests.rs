use std::collections::BTreeMap;

mod retirement;

use super::*;
use crate::{
    CommandKind as C, CommandOutcome as O, DEFAULT_RULE_NAME, LockToken, MAX_TOPIC_SUBSCRIPTIONS,
    MessageContent, MessageRecord, RawMessage, ReceiveMode, RuleFilter, RuleName, SequenceNumber,
    SessionHold, SessionId, SqlRuleAction, SubscriptionConfig, SubscriptionName, Timestamp,
    TopicConfig, codec,
    topic_accounting::{ChargeId, TopicCharge},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn ledger(durable: bool) -> Result<(TopicLedger, Option<tempfile::TempDir>)> {
    let namespace = NamespaceName::new("tenant")?;
    let path = EntityPath::new("orders")?;
    if durable {
        let directory = tempfile::tempdir()?;
        let ledger = TopicLedger::create_fjall(directory.path(), namespace, path)?;
        return Ok((ledger, Some(directory)));
    }
    Ok((TopicLedger::memory(namespace, path)?, None))
}

fn topic(ledger: &mut TopicLedger, dedupe: bool) -> Result {
    let path = ledger.owner.topic.clone();
    assert_eq!(
        run(
            ledger,
            &path,
            1,
            C::CreateTopic {
                config: TopicConfig {
                    requires_duplicate_detection: dedupe,
                    ..TopicConfig::default()
                },
            }
        )?,
        O::TopicCreated,
    );
    assert_eq!(ledger.usage()?, TopicUsage::default());
    Ok(())
}

fn child(ledger: &mut TopicLedger, name: &str, config: SubscriptionConfig) -> Result<EntityPath> {
    let path = ledger.owner.topic.clone();
    let O::SubscriptionCreated { entity } = run(
        ledger,
        &path,
        2,
        C::CreateSubscription {
            name: SubscriptionName::new(name)?,
            config,
        },
    )?
    else {
        panic!("expected a subscription")
    };
    Ok(entity)
}

fn run(
    ledger: &mut TopicLedger,
    endpoint: &EntityPath,
    time: u64,
    kind: C,
) -> std::result::Result<O, TopicLedgerError> {
    ledger.apply(&Command::new(
        ledger.owner.namespace.clone(),
        endpoint.clone(),
        Timestamp::from_millis(time),
        kind,
    ))
}

fn raw(id: &str, at: Option<u64>, ttl: Option<u64>) -> C {
    C::SendContent {
        content: MessageContent::Raw(RawMessage {
            message_id: id.into(),
            body: vec![42; 10],
            scheduled_enqueue_at: at.map(Timestamp::from_millis),
            time_to_live_millis: ttl,
            ..RawMessage::default()
        }),
    }
}

fn sequence(outcome: O) -> SequenceNumber {
    let O::Published { sequences, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(sequences.len(), 1);
    sequences[0]
}

fn receive(mode: ReceiveMode) -> C {
    C::Receive {
        mode,
        lock_duration_millis: None,
        session: None,
    }
}

fn oracle(ledger: &TopicLedger) -> Result<BTreeMap<(String, u64), u64>> {
    // Enumerate persisted physical key/value lengths independently, without
    // the writer's row classifier, group planner or footprint calculator.
    let snapshot = ledger.snapshot()?;
    let generation = |path: &EntityPath| -> Result<NonZeroU64> {
        let key = keys::entity_metadata(&ledger.owner.namespace, path);
        let entries = snapshot.entries();
        let index = entries
            .binary_search_by(|(candidate, _)| candidate.cmp(&key))
            .unwrap();
        let (kind, generation, _) = decode_catalog_head(&entries[index].1)?;
        assert_eq!(kind, EntityBindingKind::Subscription);
        Ok(NonZeroU64::new(generation).unwrap())
    };
    let mut raw_groups = BTreeMap::<(String, u64), u64>::new();
    let mut charges = BTreeMap::new();
    for (key, value) in snapshot.entries() {
        match key[0] {
            0x03..=0x07 | 0x09 | 0x0B => {
                let (namespace, path) = keys::entity_scope_parts(key).unwrap();
                assert_eq!(namespace, ledger.owner.namespace.as_str());
                let id = u64::from_be_bytes(key[key.len() - 8..].try_into()?);
                *raw_groups.entry((path.into(), id)).or_default() +=
                    u64::try_from(key.len() + value.len())?;
            }
            0x16 => {
                let id = ledger.owner.parse_charge_key(key)?;
                let (path, generation) = match id.location() {
                    ChargeLocation::Scheduled => (ledger.owner.topic.clone(), None),
                    ChargeLocation::Subscription(name) => {
                        let backing = ledger.owner.topic.subscription(name)?;
                        let generation = generation(&backing)?;
                        (backing, Some(generation))
                    }
                    ChargeLocation::DeadLetter(name) => {
                        let backing = ledger.owner.topic.subscription(name)?;
                        (backing.dead_letter_queue()?, Some(generation(&backing)?))
                    }
                };
                let charge = TopicCharge::decode(&ledger.owner, &id, generation, value)?;
                assert!(
                    charges
                        .insert(
                            (path.to_string(), id.sequence().as_u64()),
                            charge.bytes().get()
                        )
                        .is_none()
                );
            }
            _ => {}
        }
    }
    assert_eq!(raw_groups, charges);
    assert_eq!(ledger.usage()?.charges(), u64::try_from(raw_groups.len())?);
    assert_eq!(ledger.usage()?.bytes(), raw_groups.values().sum());
    Ok(raw_groups)
}

fn messages_at(ledger: &TopicLedger, endpoint: &EntityPath) -> Result<Vec<MessageRecord>> {
    let prefix = keys::message_prefix(&ledger.owner.namespace, endpoint);
    ledger
        .snapshot()?
        .entries()
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(_, value)| Ok(codec::message::decode(value)?))
        .collect()
}

fn lifecycle(durable: bool) -> Result {
    let (mut ledger, directory) = ledger(durable)?;
    topic(&mut ledger, true)?;
    let parent = ledger.owner.topic.clone();
    let normal = child(&mut ledger, "normal", SubscriptionConfig::default())?;
    let expires = child(
        &mut ledger,
        "expires",
        SubscriptionConfig {
            dead_lettering_on_message_expiration: false,
            ..SubscriptionConfig::default()
        },
    )?;
    let unmatched = child(&mut ledger, "unmatched", SubscriptionConfig::default())?;
    run(
        &mut ledger,
        &unmatched,
        3,
        C::DeleteRule {
            name: RuleName::new(DEFAULT_RULE_NAME)?,
        },
    )?;
    run(
        &mut ledger,
        &unmatched,
        3,
        C::CreateRule {
            name: RuleName::new("never")?,
            filter: RuleFilter::False,
        },
    )?;

    let cancelled = sequence(run(
        &mut ledger,
        &parent,
        4,
        raw("cancel", Some(100), None),
    )?);
    let due = sequence(run(
        &mut ledger,
        &parent,
        5,
        raw("due", Some(20), Some(10)),
    )?);
    let scheduled = oracle(&ledger)?;
    assert_eq!(scheduled.len(), 2);
    assert!(scheduled.keys().all(|(path, _)| path == parent.as_str()));
    let before = ledger.snapshot()?;
    assert!(
        run(
            &mut ledger,
            &parent,
            6,
            C::CancelScheduled {
                sequences: vec![cancelled, SequenceNumber::new(9_000)],
            }
        )
        .is_err()
    );
    assert_eq!(ledger.snapshot()?, before);
    run(
        &mut ledger,
        &parent,
        6,
        C::CancelScheduled {
            sequences: vec![cancelled],
        },
    )?;
    assert_eq!(oracle(&ledger)?.keys().next().unwrap().1, due.as_u64());
    assert!(matches!(
        run(&mut ledger, &parent, 20, C::ActivateScheduled)?,
        O::ScheduledActivated { activated: 1, .. }
    ));
    let ready = oracle(&ledger)?;
    assert_eq!(ready.len(), 2);
    assert!(
        !ready
            .keys()
            .any(|(path, _)| path == parent.as_str() || path == unmatched.as_str())
    );
    let ordinary_seq = messages_at(&ledger, &normal)?[0].sequence;
    let O::Received(Some(delivery)) =
        run(&mut ledger, &normal, 21, receive(ReceiveMode::PeekLock))?
    else {
        panic!("expected locked copy")
    };
    let lock = delivery.lock.unwrap().token;
    oracle(&ledger)?;
    run(
        &mut ledger,
        &normal,
        22,
        C::RenewLock {
            sequence: ordinary_seq,
            lock_token: lock,
            lock_duration_millis: Some(50),
        },
    )?;
    oracle(&ledger)?;
    let before = ledger.snapshot()?;
    assert!(
        run(
            &mut ledger,
            &normal,
            23,
            C::Complete {
                sequence: ordinary_seq,
                lock_token: LockToken::new(lock.as_u64() + 1),
            }
        )
        .is_err()
    );
    assert_eq!(ledger.snapshot()?, before);
    run(
        &mut ledger,
        &normal,
        23,
        C::Defer {
            sequence: ordinary_seq,
            lock_token: lock,
            replacement_envelope: None,
        },
    )?;
    oracle(&ledger)?;

    // Deferred TTL moves to the exact shadow; the other sibling simply expires.
    run(
        &mut ledger,
        &normal,
        31,
        C::ReceiveDeferred {
            sequences: vec![ordinary_seq],
            mode: ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: None,
        },
    )?;
    run(&mut ledger, &expires, 31, C::ExpireMessages)?;
    let dlq = normal.dead_letter_queue()?;
    let charges = oracle(&ledger)?;
    assert_eq!(charges.len(), 1);
    assert_eq!(charges.keys().next().unwrap().0, dlq.as_str());
    run(
        &mut ledger,
        &dlq,
        32,
        receive(ReceiveMode::ReceiveAndDelete),
    )?;
    assert!(oracle(&ledger)?.is_empty());

    // Duplicate suppression and metadata never add retained message bytes.
    run(&mut ledger, &parent, 33, raw("due", None, None))?;
    assert!(oracle(&ledger)?.is_empty());
    sequence(run(&mut ledger, &parent, 34, raw("finish", None, None))?);
    let O::Received(Some(delivery)) =
        run(&mut ledger, &normal, 35, receive(ReceiveMode::PeekLock))?
    else {
        panic!("expected locked copy")
    };
    let bound = ledger.bind(&normal)?;
    assert_eq!(
        ledger.apply_bound(&BoundCommand::new(
            bound,
            Command::new(
                ledger.owner.namespace.clone(),
                normal,
                Timestamp::from_millis(36),
                C::Complete {
                    sequence: delivery.sequence,
                    lock_token: delivery.lock.unwrap().token
                },
            )
        ))?,
        O::Completed
    );
    assert_eq!(oracle(&ledger)?.len(), 1);
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &parent,
            37,
            C::CreateQueue {
                config: crate::QueueConfig::default()
            }
        ),
        Err(TopicLedgerError::UnsupportedCommand)
    ));
    assert_eq!(ledger.snapshot()?, before);
    drop(ledger);
    if let Some(directory) = directory {
        let reopened = TopicChargeFjallStore::open(directory.path())?;
        assert_eq!(reopened.snapshot()?, before);
        drop(reopened);
        assert!(matches!(
            TopicLedger::create_fjall(directory.path(), NamespaceName::new("tenant")?, parent),
            Err(TopicLedgerError::NotEmpty)
        ));
    }
    Ok(())
}

#[test]
fn memory_schedules_ttl_and_settlement_conserve_topic_charges() -> Result {
    lifecycle(false)
}

#[test]
fn fjall_schedules_ttl_and_settlement_conserve_topic_charges() -> Result {
    lifecycle(true)
}

fn action_and_session(durable: bool) -> Result {
    let (mut ledger, _directory) = ledger(durable)?;
    topic(&mut ledger, false)?;
    let parent = ledger.owner.topic.clone();
    let action = child(&mut ledger, "action", SubscriptionConfig::default())?;
    let session = child(
        &mut ledger,
        "session",
        SubscriptionConfig {
            requires_session: true,
            ..SubscriptionConfig::default()
        },
    )?;
    run(
        &mut ledger,
        &action,
        3,
        C::CreateRuleWithAction {
            name: RuleName::new("change")?,
            filter: RuleFilter::True,
            action: SqlRuleAction::new("SET user.flag = TRUE"),
        },
    )?;
    let original = [0, 0x53, 0x75, 0xa0, 1, b'x'];
    run(
        &mut ledger,
        &parent,
        4,
        C::SendContent {
            content: MessageContent::Amqp(original.to_vec()),
        },
    )?;
    let action_records = messages_at(&ledger, &action)?;
    assert_eq!(action_records.len(), 2);
    assert!(action_records.iter().any(|row| {
        row.envelope
            .as_ref()
            .unwrap()
            .filter_properties()
            .application_properties
            .contains_key("flag")
    }));
    assert_eq!(oracle(&ledger)?.len(), 3);

    run(
        &mut ledger,
        &parent,
        5,
        C::PublishSessionContent {
            messages: vec![MessageContent::Raw(RawMessage {
                session_id: Some(SessionId::new("group-a")?),
                ..RawMessage::default()
            })],
        },
    )?;
    let session_ready = messages_at(&ledger, &session)?;
    assert_eq!(session_ready.len(), 1);
    let snapshot = ledger.snapshot()?;
    assert!(snapshot.entries().iter().any(|(key, _)| {
        key == &keys::session_ready(
            &ledger.owner.namespace,
            &session,
            session_ready[0].session_id.as_ref().unwrap(),
            session_ready[0].sequence,
        )
    }));
    let action_dlq = action.dead_letter_queue()?;
    let failures = messages_at(&ledger, &action_dlq)?;
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].dead_letter.as_ref().unwrap().reason.as_str(),
        "ActionException"
    );
    assert_eq!(oracle(&ledger)?.len(), 6);
    let before = ledger.snapshot()?;
    assert!(
        run(
            &mut ledger,
            &parent,
            6,
            C::SendContentBatch {
                messages: vec![
                    MessageContent::Amqp(original.to_vec()),
                    MessageContent::Amqp(vec![0xff])
                ],
            }
        )
        .is_err()
    );
    assert_eq!(ledger.snapshot()?, before);
    Ok(())
}

#[test]
fn memory_actions_error_dlq_and_session_siblings_charge_the_actual_rows() -> Result {
    action_and_session(false)
}

#[test]
fn fjall_actions_error_dlq_and_session_siblings_charge_the_actual_rows() -> Result {
    action_and_session(true)
}

fn seed(ledger: &mut TopicLedger, batch: WriteBatch) -> Result {
    match Arc::get_mut(&mut ledger.store.0).unwrap() {
        Backend::Memory(store) => store.apply(batch)?,
        Backend::Fjall(store) => store.apply_accounting_batch(batch)?,
    }
    Ok(())
}

fn seed_topology(ledger: &mut TopicLedger, first: &EntityPath) -> Result {
    let n = ledger.owner.namespace.clone();
    let parent = ledger.owner.topic.clone();
    let value = |key: Vec<u8>| ledger.store.get(&key).unwrap().unwrap();
    let config = value(keys::queue_config(&n, first));
    let shadow = value(keys::queue_config(&n, &first.dead_letter_queue()?));
    let head = value(keys::entity_metadata(&n, first));
    let default = RuleName::new(DEFAULT_RULE_NAME)?;
    let rule = value(keys::subscription_rule(&n, first, &default));
    // Clone exact ordinary creation bytes to populate the full supported
    // catalog in one fixture batch. The actual planner validates and fans
    // out through all 2,000 membership, backing, shadow, head and rule rows.
    let mut batch = WriteBatch::default();
    for index in 1..MAX_TOPIC_SUBSCRIPTIONS {
        let name = SubscriptionName::new(format!("s{index:04}"))?;
        let path = parent.subscription(&name)?;
        batch.push_put(
            keys::topic_subscription(&n, &parent, &name),
            codec::encode(&path)?,
        );
        batch.push_put(keys::queue_config(&n, &path), config.clone());
        batch.push_put(
            keys::queue_config(&n, &path.dead_letter_queue()?),
            shadow.clone(),
        );
        batch.push_put(keys::entity_metadata(&n, &path), head.clone());
        batch.push_put(keys::subscription_rule(&n, &path, &default), rule.clone());
    }
    seed(ledger, batch)
}

fn full_topology(durable: bool) -> Result {
    let (mut ledger, _directory) = ledger(durable)?;
    topic(&mut ledger, false)?;
    let first = child(&mut ledger, "s0000", SubscriptionConfig::default())?;
    seed_topology(&mut ledger, &first)?;
    let parent = ledger.owner.topic.clone();
    let O::Published { subscriptions, .. } = run(&mut ledger, &parent, 3, raw("all", None, None))?
    else {
        panic!("expected a topic publish")
    };
    assert_eq!(subscriptions.len(), MAX_TOPIC_SUBSCRIPTIONS);
    assert_eq!(oracle(&ledger)?.len(), MAX_TOPIC_SUBSCRIPTIONS);
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &parent,
            4,
            C::CreateSubscription {
                name: SubscriptionName::new("over")?,
                config: SubscriptionConfig::default(),
            }
        ),
        Err(TopicLedgerError::Broker(
            BrokerError::SubscriptionLimitExceeded { .. }
        ))
    ));
    assert_eq!(ledger.snapshot()?, before);
    Ok(())
}

#[test]
fn memory_real_two_thousand_child_fanout_has_two_thousand_charges() -> Result {
    full_topology(false)
}

#[test]
fn fjall_real_two_thousand_child_fanout_has_two_thousand_charges() -> Result {
    full_topology(true)
}

fn failed_plan(durable: bool) -> Result {
    let (mut ledger, _directory) = ledger(durable)?;
    topic(&mut ledger, false)?;
    let first = child(&mut ledger, "first", SubscriptionConfig::default())?;
    let parent = ledger.owner.topic.clone();
    let sequence = sequence(run(&mut ledger, &parent, 3, raw("held", None, None))?);
    let O::Received(Some(delivery)) = run(&mut ledger, &first, 4, receive(ReceiveMode::PeekLock))?
    else {
        panic!("expected locked delivery")
    };
    let id = ChargeId::new(
        ChargeLocation::Subscription(SubscriptionName::new("first")?),
        sequence,
    )?;
    let key = ledger.owner.charge_key(&id);
    seed(&mut ledger, WriteBatch::default().delete(key))?;
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &first,
            5,
            C::Complete {
                sequence,
                lock_token: delivery.lock.unwrap().token,
            }
        ),
        Err(TopicLedgerError::Accounting(
            TopicAccountingError::CorruptRecord
        ))
    ));
    assert_eq!(ledger.snapshot()?, before);
    Ok(())
}

#[test]
fn memory_missing_charge_refuses_settlement_without_a_partial_write() -> Result {
    failed_plan(false)
}

#[test]
fn fjall_missing_charge_refuses_settlement_without_a_partial_write() -> Result {
    failed_plan(true)
}

fn corrupt_selected_indexes(durable: bool) -> Result {
    let (mut ledger, _directory) = ledger(durable)?;
    topic(&mut ledger, false)?;
    let ordinary = child(&mut ledger, "ordinary", SubscriptionConfig::default())?;
    let session_backing = child(
        &mut ledger,
        "session",
        SubscriptionConfig {
            requires_session: true,
            ..SubscriptionConfig::default()
        },
    )?;
    let parent = ledger.owner.topic.clone();
    let namespace = ledger.owner.namespace.clone();
    let expiry_seq = sequence(run(&mut ledger, &parent, 3, raw("held", None, Some(100)))?);
    let early = keys::expiry(&namespace, &ordinary, Timestamp::from_millis(4), expiry_seq);
    seed(
        &mut ledger,
        WriteBatch::default().put(early.clone(), Vec::new()),
    )?;
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(&mut ledger, &ordinary, 5, C::ExpireMessages),
        Err(TopicLedgerError::Broker(BrokerError::Storage(
            StorageError::CorruptMetadata { .. }
        )))
    ));
    assert_eq!(ledger.snapshot()?, before);
    seed(&mut ledger, WriteBatch::default().delete(early))?;
    let clean = ledger.snapshot()?;
    assert!(matches!(
        run(&mut ledger, &ordinary, 5, C::ExpireMessages)?,
        O::MessagesExpired {
            dead_lettered: 0,
            deleted: 0,
            ..
        }
    ));
    assert_eq!(ledger.snapshot()?, clean);

    // This key is prefetched even while it is too early to use. A sweep
    // must leave it alone until due, when its missing primary is an error.
    let missing = SequenceNumber::new(9_000);
    let future = keys::expiry(&namespace, &ordinary, Timestamp::from_millis(50), missing);
    seed(
        &mut ledger,
        WriteBatch::default().put(future.clone(), Vec::new()),
    )?;
    let before = ledger.snapshot()?;
    assert_eq!(
        run(&mut ledger, &ordinary, 5, C::ExpireMessages)?,
        O::MessagesExpired {
            dead_lettered: 0,
            deleted: 0,
            index_entries_retired: 0,
        },
    );
    assert_eq!(ledger.snapshot()?, before);
    assert!(matches!(
        run(&mut ledger, &ordinary, 50, C::ExpireMessages),
        Err(TopicLedgerError::Broker(BrokerError::DanglingIndexEntry { sequence }))
            if sequence == missing
    ));
    assert_eq!(ledger.snapshot()?, before);
    seed(&mut ledger, WriteBatch::default().delete(future))?;

    let actual = SessionId::new("actual")?;
    let other = SessionId::new("other")?;
    let session_seq = sequence(run(
        &mut ledger,
        &parent,
        6,
        C::PublishSessionContent {
            messages: vec![MessageContent::Raw(RawMessage {
                session_id: Some(actual.clone()),
                ..RawMessage::default()
            })],
        },
    )?);
    let O::SessionAccepted(Some(accepted)) = run(
        &mut ledger,
        &session_backing,
        7,
        C::AcceptSession {
            session_id: Some(other.clone()),
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected an empty named grant")
    };
    let foreign = keys::session_ready(&namespace, &session_backing, &other, session_seq);
    seed(
        &mut ledger,
        WriteBatch::default().put(foreign.clone(), Vec::new()),
    )?;
    let before = ledger.snapshot()?;
    let receive = C::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: None,
        session: Some(SessionHold::new(accepted.session_id, accepted.lock.token)),
    };
    assert!(matches!(
        run(&mut ledger, &session_backing, 8, receive.clone()),
        Err(TopicLedgerError::Broker(BrokerError::Storage(
            StorageError::CorruptMetadata { .. }
        )))
    ));
    assert_eq!(ledger.snapshot()?, before);
    seed(&mut ledger, WriteBatch::default().delete(foreign))?;
    assert_eq!(
        run(&mut ledger, &session_backing, 8, receive)?,
        O::Received(None)
    );
    let O::SessionAccepted(Some(accepted)) = run(
        &mut ledger,
        &session_backing,
        9,
        C::AcceptSession {
            session_id: Some(actual),
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected the actual session grant")
    };
    let count = oracle(&ledger)?.len();
    // Both keys match the held session's prefix, but the valid copy sorts
    // first. The prefetched second key must not interfere with delivery.
    let later = keys::session_ready(&namespace, &session_backing, &accepted.session_id, missing);
    seed(
        &mut ledger,
        WriteBatch::default().put(later.clone(), Vec::new()),
    )?;
    let receive = C::Receive {
        mode: ReceiveMode::ReceiveAndDelete,
        lock_duration_millis: None,
        session: Some(SessionHold::new(accepted.session_id, accepted.lock.token)),
    };
    let O::Received(Some(delivery)) = run(&mut ledger, &session_backing, 10, receive.clone())?
    else {
        panic!("expected the actual copy")
    };
    assert_eq!(delivery.sequence, session_seq);
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(&mut ledger, &session_backing, 11, receive),
        Err(TopicLedgerError::Broker(BrokerError::DanglingIndexEntry { sequence }))
            if sequence == missing
    ));
    assert_eq!(ledger.snapshot()?, before);
    seed(&mut ledger, WriteBatch::default().delete(later))?;
    assert_eq!(oracle(&ledger)?.len(), count - 1);
    Ok(())
}

#[test]
fn memory_corrupt_selected_expiry_and_session_indexes_refuse_atomically() -> Result {
    corrupt_selected_indexes(false)
}

#[test]
fn fjall_corrupt_selected_expiry_and_session_indexes_refuse_atomically() -> Result {
    corrupt_selected_indexes(true)
}

#[test]
fn activation_stages_the_physical_rows_and_ledger_in_one_batch() -> Result {
    let (mut ledger, _) = ledger(false)?;
    topic(&mut ledger, false)?;
    let child = child(&mut ledger, "one", SubscriptionConfig::default())?;
    let parent = ledger.owner.topic.clone();
    let placeholder = sequence(run(&mut ledger, &parent, 3, raw("due", Some(5), None))?);
    let before = ledger.snapshot()?;
    let command = Command::new(
        ledger.owner.namespace.clone(),
        parent.clone(),
        Timestamp::from_millis(5),
        C::ActivateScheduled,
    );
    let (_, mut batch) = StateMachine::new(ledger.store.clone())
        .with_topic_accounting(&ledger.owner)
        .prepare(&command)
        .map_err(PreparationFailure::into_broker)?;
    account::stage(
        &ledger.store,
        &ledger.owner,
        ledger.usage()?,
        false,
        false,
        &mut batch,
    )?;
    assert_eq!(ledger.snapshot()?, before);

    let old_primary = keys::message(&ledger.owner.namespace, &parent, placeholder);
    let old_charge = ledger
        .owner
        .charge_key(&ChargeId::new(ChargeLocation::Scheduled, placeholder)?);
    let new = SequenceNumber::new(placeholder.as_u64() + 1);
    let new_primary = keys::message(&ledger.owner.namespace, &child, new);
    let new_charge = ledger.owner.charge_key(&ChargeId::new(
        ChargeLocation::Subscription(SubscriptionName::new("one")?),
        new,
    )?);
    for key in [old_primary, old_charge] {
        assert!(batch.mutations().iter().any(|mutation| matches!(
            mutation, storage::Mutation::Delete { key: deleted } if deleted == &key
        )));
    }
    for key in [new_primary, new_charge, ledger.owner.usage_key()] {
        assert!(batch.mutations().iter().any(|mutation| matches!(
            mutation, storage::Mutation::Put { key: put, .. } if put == &key
        )));
    }
    seed(&mut ledger, batch)?;
    assert_eq!(oracle(&ledger)?.len(), 1);
    Ok(())
}
