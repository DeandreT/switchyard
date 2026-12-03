//! Actual retirement over task-owned stores; no manual head edits to simulate removal.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, Delivery, EntityBinding,
    EntityPath, MAX_RETIREMENT_KEYS, MAX_SUBSCRIPTION_NAME_CHARACTERS, MAX_TOPIC_SUBSCRIPTIONS,
    NamespaceName, QueueConfig, ReceiveMode, RuleFilter, RuleName, SequenceNumber, SessionHold,
    SessionId, StateMachine, SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig, codec,
    keys,
    snapshot_validation::{SnapshotCatalogError, validate_catalog, validate_complete_state},
};
use storage::{Key, MemoryStore, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};
use testkit::{DurableProvider, StoreProvider};

fn path(value: &str) -> EntityPath {
    EntityPath::new(value).unwrap()
}

fn tenant() -> NamespaceName {
    NamespaceName::new("fixture").unwrap()
}

fn command(owner: &EntityPath, kind: CommandKind) -> Command {
    Command::new(tenant(), owner.clone(), Timestamp::from_millis(10), kind)
}

fn run<S: StateStore>(
    machine: &StateMachine<S>,
    owner: &EntityPath,
    kind: CommandKind,
) -> CommandOutcome {
    machine.apply(&command(owner, kind)).unwrap()
}

fn send(id: &str, session: Option<&SessionId>, schedule: bool) -> CommandKind {
    CommandKind::Send {
        message_id: id.to_owned(),
        body: id.as_bytes().to_vec(),
        time_to_live_millis: Some(20_000),
        session_id: session.cloned(),
        scheduled_enqueue_at: schedule.then(|| Timestamp::from_millis(500)),
        envelope: None,
    }
}

fn bind<S: StateStore>(machine: &StateMachine<S>, owner: &EntityPath) -> EntityBinding {
    machine.bind_entity(&tenant(), owner).unwrap()
}

fn begin<S: StateStore>(
    machine: &StateMachine<S>,
    binding: &EntityBinding,
) -> Result<CommandOutcome, BrokerError> {
    machine.apply_bound(&BoundCommand::new(
        binding.clone(),
        command(binding.target(), CommandKind::BeginEntityRetirement),
    ))
}

fn step<S: StateStore>(
    machine: &StateMachine<S>,
    owner: &EntityPath,
    generation: u64,
) -> (u32, bool) {
    let CommandOutcome::EntityRetirementProgress { deleted, complete } = run(
        machine,
        owner,
        CommandKind::ContinueEntityRetirement { generation },
    ) else {
        panic!("expected cleanup progress");
    };
    assert!(deleted <= MAX_RETIREMENT_KEYS);
    (deleted, complete)
}

fn finish<S: StateStore>(machine: &StateMachine<S>, owner: &EntityPath) {
    let generation = machine
        .retirement_generation(&tenant(), owner)
        .unwrap()
        .unwrap();
    for _ in 0..32 {
        if step(machine, owner, generation).1 {
            assert_eq!(
                machine.retirement_generation(&tenant(), owner).unwrap(),
                None
            );
            return;
        }
    }
    panic!("fixture cleanup did not finish within 32 pages");
}

fn accept<S: StateStore>(
    machine: &StateMachine<S>,
    owner: &EntityPath,
    session_id: &SessionId,
) -> SessionHold {
    let CommandOutcome::SessionAccepted(Some(accepted)) = run(
        machine,
        owner,
        CommandKind::AcceptSession {
            session_id: Some(session_id.clone()),
            lock_duration_millis: None,
        },
    ) else {
        panic!("expected acceptance");
    };
    SessionHold::new(accepted.session_id, accepted.lock.token)
}

fn receive<S: StateStore>(
    machine: &StateMachine<S>,
    owner: &EntityPath,
    hold: Option<&SessionHold>,
) -> Delivery {
    let CommandOutcome::Received(Some(delivery)) = run(
        machine,
        owner,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: hold.cloned(),
        },
    ) else {
        panic!("expected delivery");
    };
    delivery
}

fn dead_letter<S: StateStore>(machine: &StateMachine<S>, owner: &EntityPath, delivery: Delivery) {
    run(
        machine,
        owner,
        CommandKind::DeadLetter {
            sequence: delivery.sequence,
            lock_token: delivery.lock.unwrap().token,
            reason: "fixture".into(),
            description: String::new(),
            replacement_envelope: None,
        },
    );
}

fn owned_rows(image: &StoreSnapshot, namespace: &NamespaceName, owner: &EntityPath) -> Vec<Key> {
    image
        .entries()
        .iter()
        .filter(|(key, _)| {
            keys::entity_scope_parts(key) == Some((namespace.as_str(), owner.as_str()))
        })
        .map(|(key, _)| key.clone())
        .collect()
}

fn assert_key_scan<S: StateStore>(store: &S, owner: &EntityPath) {
    let prefix = keys::message_prefix(&tenant(), owner);
    let value_scan = store.scan_prefix(&prefix, 100).unwrap();
    for limit in [0, 1, 7, 64, 100] {
        let expected: Vec<_> = value_scan
            .iter()
            .take(limit)
            .map(|(key, _)| key.clone())
            .collect();
        assert_eq!(store.scan_keys(&prefix, limit).unwrap(), expected);
    }
}

fn assert_only_tombstones<S: StateStore>(machine: &StateMachine<S>, owner: &EntityPath) {
    let shadow = owner.dead_letter_queue().unwrap();
    let image = machine.store().snapshot().unwrap();
    let mut expected = vec![keys::entity_metadata(&tenant(), owner)];
    if machine
        .store()
        .get(&keys::queue_counters(&tenant(), owner))
        .unwrap()
        .is_some()
    {
        expected.insert(0, keys::queue_counters(&tenant(), owner));
    }
    assert_eq!(owned_rows(&image, &tenant(), owner), expected);
    assert!(
        owned_rows(&image, &tenant(), &shadow)
            .iter()
            .all(|key| { key == &keys::queue_counters(&tenant(), &shadow) })
    );
}

#[test]
fn durable_queue_pages_hide_state_and_fence_old_sessions_deliveries_and_schedules() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let machine = StateMachine::new(provider.open().unwrap());
    let owner = path("orders");
    let neighbor = path("orders/archive");
    let other_namespace = NamespaceName::new("fixture-other").unwrap();
    let shadow = owner.dead_letter_queue().unwrap();
    let session_id = SessionId::new("cart").unwrap();
    let create = CommandKind::CreateQueue {
        config: QueueConfig {
            requires_session: true,
            requires_duplicate_detection: true,
            ..QueueConfig::default()
        },
    };
    run(&machine, &owner, create.clone());
    run(&machine, &neighbor, create.clone());
    run(
        &machine,
        &neighbor,
        send("neighbor", Some(&session_id), false),
    );
    for kind in [
        create.clone(),
        send("namespace neighbor", Some(&session_id), false),
    ] {
        machine
            .apply(&Command::new(
                other_namespace.clone(),
                owner.clone(),
                Timestamp::from_millis(10),
                kind,
            ))
            .unwrap();
    }

    for id in ["locked", "deferred", "dlq"] {
        run(&machine, &owner, send(id, Some(&session_id), false));
    }
    let hold = accept(&machine, &owner, &session_id);
    run(
        &machine,
        &owner,
        CommandKind::SetSessionState {
            session: hold.clone(),
            state: b"old state".to_vec(),
        },
    );
    let locked = receive(&machine, &owner, Some(&hold));
    let deferred = receive(&machine, &owner, Some(&hold));
    run(
        &machine,
        &owner,
        CommandKind::Defer {
            sequence: deferred.sequence,
            lock_token: deferred.lock.unwrap().token,
            replacement_envelope: None,
        },
    );
    dead_letter(&machine, &owner, receive(&machine, &owner, Some(&hold)));
    let dlq_locked = receive(&machine, &shadow, None);
    let CommandOutcome::Sent {
        sequence: scheduled,
    } = run(&machine, &owner, send("schedule", Some(&session_id), true))
    else {
        panic!("expected scheduled placeholder");
    };
    for index in 0..70 {
        run(
            &machine,
            &owner,
            send(&format!("backlog-{index}"), Some(&session_id), false),
        );
    }

    let before = machine.store().snapshot().unwrap();
    assert_key_scan(machine.store(), &owner);
    let binding = bind(&machine, &owner);
    let shadow_binding = bind(&machine, &shadow);
    assert_eq!(
        begin(&machine, &shadow_binding),
        Err(BrokerError::InvalidEntityBinding)
    );
    assert_eq!(
        machine.apply(&command(&owner, CommandKind::BeginEntityRetirement)),
        Err(BrokerError::InvalidEntityBinding),
    );
    assert_eq!(machine.store().snapshot().unwrap(), before);
    assert_eq!(
        begin(&machine, &binding).unwrap(),
        CommandOutcome::EntityRetirementStarted { generation: 1 }
    );
    assert_eq!(machine.admin_queue(&tenant(), &owner).unwrap(), None);
    assert_eq!(machine.queue_config(&tenant(), &shadow).unwrap(), None);
    assert_eq!(
        machine.validate_binding(&shadow_binding),
        Err(BrokerError::StaleEntityBinding)
    );
    assert_eq!(
        machine.apply(&command(
            &owner,
            CommandKind::Complete {
                sequence: locked.sequence,
                lock_token: locked.lock.unwrap().token,
            }
        )),
        Err(BrokerError::QueueNotFound),
    );
    let hidden = machine.store().snapshot().unwrap();
    for kind in [CommandKind::ExpireMessages, CommandKind::ExpireSessionLocks] {
        assert_eq!(
            machine.apply(&Command::new(
                tenant(),
                owner.clone(),
                Timestamp::from_millis(50_000),
                kind,
            )),
            Err(BrokerError::QueueNotFound),
        );
    }
    assert_eq!(machine.store().snapshot().unwrap(), hidden);
    assert_eq!(
        machine.apply(&command(&owner, create.clone())),
        Err(BrokerError::EntityAlreadyExists)
    );
    assert_eq!(step(&machine, &owner, 1), (MAX_RETIREMENT_KEYS, false));
    drop(machine);

    let machine = StateMachine::new(provider.open().unwrap());
    assert_key_scan(machine.store(), &owner);
    assert_eq!(
        machine.retirement_generation(&tenant(), &owner).unwrap(),
        Some(1)
    );
    assert_eq!(machine.admin_queue(&tenant(), &owner).unwrap(), None);
    assert!(matches!(
        validate_catalog(machine.store().snapshot().unwrap().entries()),
        Err(SnapshotCatalogError::UnsupportedTag { tag: 0x14, .. })
    ));
    finish(&machine, &owner);
    assert_only_tombstones(&machine, &owner);
    let after = machine.store().snapshot().unwrap();
    validate_complete_state(after.entries()).unwrap();
    for endpoint in [&owner, &shadow] {
        let key = keys::queue_counters(&tenant(), endpoint);
        let original = before
            .entries()
            .iter()
            .find(|(candidate, _)| candidate == &key)
            .unwrap();
        assert_eq!(
            machine.store().get(&key).unwrap().as_ref(),
            Some(&original.1)
        );
    }
    for (namespace, endpoint) in [(tenant(), &neighbor), (other_namespace, &owner)] {
        let rows = owned_rows(&before, &namespace, endpoint);
        assert_eq!(owned_rows(&after, &namespace, endpoint), rows);
        for key in rows {
            let original = before
                .entries()
                .iter()
                .find(|(candidate, _)| candidate == &key)
                .unwrap();
            assert_eq!(
                machine.store().get(&key).unwrap().as_ref(),
                Some(&original.1)
            );
        }
    }
    drop(machine);

    let machine = StateMachine::new(provider.open().unwrap());
    run(&machine, &owner, create);
    let fresh = bind(&machine, &owner);
    assert_eq!(fresh.generation(), 2);
    assert_eq!(
        begin(&machine, &binding),
        Err(BrokerError::StaleEntityBinding)
    );
    assert_eq!(
        machine.validate_binding(&shadow_binding),
        Err(BrokerError::StaleEntityBinding)
    );
    let CommandOutcome::Sent { sequence } =
        run(&machine, &owner, send("locked", Some(&session_id), false))
    else {
        panic!("duplicate history must be reset");
    };
    assert!(sequence > scheduled);
    let fresh_hold = accept(&machine, &owner, &session_id);
    assert!(fresh_hold.token.as_u64() > hold.token.as_u64());
    assert!(
        machine
            .session_state(&tenant(), &owner, &session_id)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        machine.apply(&command(
            &owner,
            CommandKind::ReleaseSession { session: hold }
        )),
        Err(BrokerError::SessionLockNotHeld { .. })
    ));
    assert_eq!(
        machine.apply(&command(
            &owner,
            CommandKind::CancelScheduled {
                sequences: vec![scheduled]
            }
        )),
        Err(BrokerError::MessageNotFound {
            sequence: scheduled
        }),
    );
    dead_letter(
        &machine,
        &owner,
        receive(&machine, &owner, Some(&fresh_hold)),
    );
    let new_dlq = receive(&machine, &shadow, None);
    assert!(new_dlq.lock.unwrap().token.as_u64() > dlq_locked.lock.unwrap().token.as_u64());
    let replacement = machine.store().snapshot().unwrap();
    assert_eq!(
        machine.apply(&command(
            &owner,
            CommandKind::ContinueEntityRetirement { generation: 1 }
        )),
        Err(BrokerError::StaleEntityBinding),
    );
    assert_eq!(
        machine.apply(&command(
            &shadow,
            CommandKind::Complete {
                sequence: dlq_locked.sequence,
                lock_token: dlq_locked.lock.unwrap().token,
            }
        )),
        Err(BrokerError::MessageNotFound {
            sequence: dlq_locked.sequence
        }),
    );
    assert_eq!(machine.store().snapshot().unwrap(), replacement);
}

#[test]
fn durable_child_retirement_preserves_siblings_and_topic_retirement_cascades_exact_members() {
    let provider = DurableProvider::temporary().unwrap().preserving_failures();
    let machine = StateMachine::new(provider.open().unwrap());
    let topic = path("events");
    let near_topic = path("events-v2");
    let child_name = SubscriptionName::new("workers").unwrap();
    let sibling_name = SubscriptionName::new("workers-extra").unwrap();
    let child = topic.subscription(&child_name).unwrap();
    let sibling = topic.subscription(&sibling_name).unwrap();
    let near_child = near_topic.subscription(&child_name).unwrap();
    let near_shadow = near_child.dead_letter_queue().unwrap();
    let namespace = tenant();
    let neighbor_rows = |image: &StoreSnapshot| {
        image
            .entries()
            .iter()
            .filter(|(key, _)| {
                [&near_topic, &near_child, &near_shadow]
                    .into_iter()
                    .any(|path| {
                        keys::entity_scope_parts(key) == Some((namespace.as_str(), path.as_str()))
                    })
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    let config = TopicConfig {
        requires_duplicate_detection: true,
        ..TopicConfig::default()
    };
    let create = |name: &SubscriptionName| CommandKind::CreateSubscription {
        name: name.clone(),
        config: SubscriptionConfig::default(),
    };
    for parent in [&topic, &near_topic] {
        run(&machine, parent, CommandKind::CreateTopic { config });
        run(&machine, parent, create(&child_name));
    }
    run(&machine, &topic, create(&sibling_name));
    let custom_rule = RuleName::new("custom").unwrap();
    run(
        &machine,
        &child,
        CommandKind::CreateRule {
            name: custom_rule.clone(),
            filter: RuleFilter::False,
        },
    );
    for (parent, id) in [(&topic, "original"), (&near_topic, "neighbor")] {
        run(&machine, parent, send(id, None, false));
    }
    let child_shadow = child.dead_letter_queue().unwrap();
    dead_letter(&machine, &child, receive(&machine, &child, None));
    let old_dlq = receive(&machine, &child_shadow, None);
    let old_child = bind(&machine, &child);
    let old_topic = bind(&machine, &topic);
    assert_eq!(
        begin(&machine, &old_child).unwrap(),
        CommandOutcome::EntityRetirementStarted { generation: 1 }
    );
    assert_eq!(
        machine
            .admin_subscription(&tenant(), &topic, &child_name)
            .unwrap(),
        None
    );
    assert_eq!(
        machine.subscriptions(&tenant(), &topic, 32).unwrap(),
        vec![sibling.clone()]
    );
    let before = machine.store().snapshot().unwrap();
    assert_eq!(
        begin(&machine, &old_topic).unwrap(),
        CommandOutcome::EntityRetirementWaitingForSubscription {
            entity: child.clone()
        },
    );
    assert_eq!(machine.store().snapshot().unwrap(), before);
    assert_eq!(
        machine.apply(&command(&topic, create(&child_name))),
        Err(BrokerError::EntityAlreadyExists)
    );
    assert!(matches!(
        run(&machine, &topic, send("active sibling", None, false)),
        CommandOutcome::Published { subscriptions, .. } if subscriptions == [sibling.clone()]
    ));
    finish(&machine, &child);
    assert_only_tombstones(&machine, &child);
    run(&machine, &topic, create(&child_name));
    assert_eq!(bind(&machine, &child).generation(), 2);
    assert_eq!(machine.rules(&tenant(), &child, 0, 32).unwrap().len(), 1);
    assert_eq!(
        machine.validate_binding(&old_child),
        Err(BrokerError::StaleEntityBinding)
    );
    run(
        &machine,
        &child,
        CommandKind::CreateRule {
            name: custom_rule,
            filter: RuleFilter::False,
        },
    );
    run(&machine, &topic, send("fresh child", None, false));
    let locked = receive(&machine, &child, None);
    run(&machine, &topic, send("scheduled", None, true));
    for id in 0..16 {
        run(
            &machine,
            &topic,
            send(&format!("child-backlog-{id}"), None, false),
        );
    }
    let neighbors_before = neighbor_rows(&machine.store().snapshot().unwrap());
    assert_eq!(
        begin(&machine, &old_topic).unwrap(),
        CommandOutcome::EntityRetirementStarted { generation: 1 }
    );
    assert_eq!(machine.admin_topic(&tenant(), &topic).unwrap(), None);
    assert_eq!(
        machine
            .admin_subscription(&tenant(), &topic, &child_name)
            .unwrap(),
        None
    );
    assert_eq!(
        machine
            .admin_subscription(&tenant(), &topic, &sibling_name)
            .unwrap(),
        None
    );
    assert_eq!(
        machine.retirement_generation(&tenant(), &child).unwrap(),
        None
    );
    let hidden = machine.store().snapshot().unwrap();
    let initial_work = owned_rows(&hidden, &namespace, &topic);
    let job_key = initial_work
        .iter()
        .find(|key| key.first() == Some(&0x14))
        .unwrap();
    let initial_job = machine.store().get(job_key).unwrap().unwrap();
    assert_eq!(step(&machine, &topic, 1), (MAX_RETIREMENT_KEYS, false));
    // This page exhausts the topic's own rows but only partly cleans the first
    // subscription. The pending job's only mutable field is its owner cursor.
    let partial = machine.store().snapshot().unwrap();
    let advanced_job = machine.store().get(job_key).unwrap().unwrap();
    assert_ne!(advanced_job, initial_job);
    let is_cleanup_key = |key: &Key| matches!(key.first(), Some(0x03..=0x0d | 0x10));
    assert!(
        !owned_rows(&partial, &namespace, &topic)
            .iter()
            .any(is_cleanup_key)
    );
    assert!(
        owned_rows(&partial, &namespace, &child)
            .iter()
            .any(is_cleanup_key)
    );
    drop(machine);

    let machine = StateMachine::new(provider.open().unwrap());
    assert_eq!(machine.store().snapshot().unwrap(), partial);
    assert_eq!(machine.store().get(job_key).unwrap(), Some(advanced_job));
    finish(&machine, &topic);
    for owner in [&topic, &child, &sibling] {
        assert_only_tombstones(&machine, owner);
    }
    let cleaned = machine.store().snapshot().unwrap();
    validate_complete_state(cleaned.entries()).unwrap();
    assert_eq!(neighbor_rows(&cleaned), neighbors_before);
    assert_eq!(
        machine.subscriptions(&tenant(), &near_topic, 32).unwrap(),
        vec![near_child.clone()]
    );
    assert_eq!(receive(&machine, &near_child, None).message_id, "neighbor");
    run(&machine, &topic, CommandKind::CreateTopic { config });
    run(&machine, &topic, create(&child_name));
    assert_eq!(bind(&machine, &topic).generation(), 2);
    assert_eq!(bind(&machine, &child).generation(), 3);
    assert_eq!(
        machine.validate_binding(&old_topic),
        Err(BrokerError::StaleEntityBinding)
    );
    assert_eq!(machine.rules(&tenant(), &child, 0, 32).unwrap().len(), 1);
    let CommandOutcome::Published { sequences, .. } =
        run(&machine, &topic, send("original", None, false))
    else {
        panic!("expected fresh publication");
    };
    assert_eq!(sequences.len(), 1);
    assert!(sequences[0] > locked.sequence);
    let fresh = receive(&machine, &child, None);
    run(&machine, &topic, send("new dead letter", None, false));
    dead_letter(&machine, &child, receive(&machine, &child, None));
    let new_dlq = receive(&machine, &child_shadow, None);
    let replacement = machine.store().snapshot().unwrap();
    for (endpoint, old, current) in [(&child, locked, fresh), (&child_shadow, old_dlq, new_dlq)] {
        let old_token = old.lock.unwrap().token;
        assert!(current.lock.unwrap().token.as_u64() > old_token.as_u64());
        assert_eq!(
            machine.apply(&command(
                endpoint,
                CommandKind::Complete {
                    sequence: current.sequence,
                    lock_token: old_token,
                }
            )),
            Err(BrokerError::LockTokenMismatch {
                sequence: current.sequence
            }),
        );
    }
    assert_eq!(machine.store().snapshot().unwrap(), replacement);
}

#[test]
fn topic_retirement_accepts_the_full_catalog_and_refuses_malformed_or_overfull_membership() {
    let store = MemoryStore::default();
    let machine = StateMachine::new(store.clone());
    let namespace = tenant();
    let topic = path("wide-topic");
    let seed_name = SubscriptionName::new(format!(
        "{:0width$}",
        0,
        width = MAX_SUBSCRIPTION_NAME_CHARACTERS
    ))
    .unwrap();
    let seed = topic.subscription(&seed_name).unwrap();
    let default_rule = RuleName::new(domain::DEFAULT_RULE_NAME).unwrap();
    run(
        &machine,
        &topic,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    );
    run(
        &machine,
        &topic,
        CommandKind::CreateSubscription {
            name: seed_name.clone(),
            config: SubscriptionConfig::default(),
        },
    );

    // Replicate profiles from one ordinary creation instead of doing a
    // full membership validation for each of 2,000 fixture creations.
    let profile = store
        .get(&keys::queue_config(&namespace, &seed))
        .unwrap()
        .unwrap();
    let shadow = store
        .get(&keys::queue_config(
            &namespace,
            &seed.dead_letter_queue().unwrap(),
        ))
        .unwrap()
        .unwrap();
    let head = store
        .get(&keys::entity_metadata(&namespace, &seed))
        .unwrap()
        .unwrap();
    let rule = store
        .get(&keys::subscription_rule(&namespace, &seed, &default_rule))
        .unwrap()
        .unwrap();
    let member_key = |index| {
        let name = SubscriptionName::new(format!(
            "{index:0width$}",
            width = MAX_SUBSCRIPTION_NAME_CHARACTERS
        ))
        .unwrap();
        (
            keys::topic_subscription(&namespace, &topic, &name),
            topic.subscription(&name).unwrap(),
        )
    };
    let mut batch = WriteBatch::default();
    for index in 1..MAX_TOPIC_SUBSCRIPTIONS {
        let (key, child) = member_key(index);
        batch.push_put(key, codec::membership::encode(&child, true).unwrap());
        batch.push_put(keys::queue_config(&namespace, &child), profile.clone());
        batch.push_put(
            keys::queue_config(&namespace, &child.dead_letter_queue().unwrap()),
            shadow.clone(),
        );
        batch.push_put(keys::entity_metadata(&namespace, &child), head.clone());
        batch.push_put(
            keys::subscription_rule(&namespace, &child, &default_rule),
            rule.clone(),
        );
    }
    store.apply(batch).unwrap();
    let healthy = store.snapshot().unwrap();
    validate_complete_state(healthy.entries()).unwrap();
    let binding = bind(&machine, &topic);

    let seed_key = keys::topic_subscription(&namespace, &topic, &seed_name);
    store
        .apply(WriteBatch::default().put(seed_key.clone(), vec![0xff]))
        .unwrap();
    let invalid = store.snapshot().unwrap();
    assert_eq!(
        begin(&machine, &binding),
        Err(BrokerError::EntityMetadataCorrupt)
    );
    assert_eq!(store.snapshot().unwrap(), invalid);

    let (extra_key, extra) = member_key(MAX_TOPIC_SUBSCRIPTIONS);
    store
        .apply(
            WriteBatch::default()
                .put(seed_key, codec::membership::encode(&seed, true).unwrap())
                .put(
                    extra_key.clone(),
                    codec::membership::encode(&extra, true).unwrap(),
                ),
        )
        .unwrap();
    let overfull = store.snapshot().unwrap();
    assert_eq!(
        begin(&machine, &binding),
        Err(BrokerError::TopicTopologyCorrupt)
    );
    assert_eq!(store.snapshot().unwrap(), overfull);
    store
        .apply(WriteBatch::default().delete(extra_key))
        .unwrap();
    assert_eq!(store.snapshot().unwrap(), healthy);

    assert_eq!(
        begin(&machine, &binding).unwrap(),
        CommandOutcome::EntityRetirementStarted { generation: 1 }
    );
    assert_eq!(machine.admin_topic(&namespace, &topic).unwrap(), None);
    let (_, last) = member_key(MAX_TOPIC_SUBSCRIPTIONS - 1);
    assert_eq!(machine.queue_config(&namespace, &last).unwrap(), None);
    assert_eq!(step(&machine, &topic, 1), (7, false));
    drop(machine);
    let reopened = StateMachine::new(store.clone());
    assert_eq!(step(&reopened, &topic, 1), (8, false));
    for _ in 2..=MAX_TOPIC_SUBSCRIPTIONS {
        if step(&reopened, &topic, 1).1 {
            assert_only_tombstones(&reopened, &last);
            validate_complete_state(store.snapshot().unwrap().entries()).unwrap();
            return;
        }
    }
    panic!("wide topic cursor failed to finish");
}

#[derive(Clone, Default)]
struct FaultStore {
    inner: MemoryStore,
    fail_next: Arc<AtomicBool>,
}

impl StateStore for FaultStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.inner.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(StorageError::LockPoisoned);
        }
        self.inner.apply(batch)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.inner.snapshot()
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }
}

#[test]
fn failed_hide_and_purge_leave_exact_state_and_capacity_owned_data_is_excluded() {
    let machine = StateMachine::new(FaultStore::default());
    let owner = path("queue");
    let shadow = owner.dead_letter_queue().unwrap();
    run(
        &machine,
        &owner,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    );
    run(&machine, &owner, send("first", None, false));
    let head = keys::entity_metadata(&tenant(), &owner);
    let original_head = machine.store().get(&head).unwrap().unwrap();
    machine
        .store()
        .apply(WriteBatch::default().put(head.clone(), vec![0xff]))
        .unwrap();
    let invalid = machine.store().snapshot().unwrap();
    let regressed = Command::new(
        tenant(),
        owner.clone(),
        Timestamp::from_millis(9),
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        },
    );
    assert_eq!(
        machine.apply(&regressed),
        Err(BrokerError::ClockRegression {
            last_applied: Timestamp::from_millis(10),
            proposed: Timestamp::from_millis(9),
        })
    );
    assert_eq!(machine.store().snapshot().unwrap(), invalid);
    machine
        .store()
        .apply(WriteBatch::default().put(head, original_head))
        .unwrap();
    let neighbor = path("queue-other");
    run(
        &machine,
        &neighbor,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    );
    run(&machine, &neighbor, send("neighbor", None, false));
    for id in 0..70 {
        run(
            &machine,
            &owner,
            send(&format!("remaining-{id}"), None, false),
        );
    }
    // The adapter uses the trait's value-reading fallback; its wrapped
    // MemoryStore implements the same prefix contract with keys only.
    assert_key_scan(machine.store(), &owner);
    assert_key_scan(&machine.store().inner, &owner);
    let binding = bind(&machine, &owner);
    let active = machine.store().snapshot().unwrap();
    machine.store().fail_next.store(true, Ordering::SeqCst);
    assert_eq!(
        begin(&machine, &binding),
        Err(StorageError::LockPoisoned.into())
    );
    assert_eq!(machine.store().snapshot().unwrap(), active);
    assert_eq!(machine.validate_binding(&binding), Ok(()));

    let original = keys::message(&tenant(), &shadow, SequenceNumber::new(1));
    let isolated = domain::capacity_fence::data_key(&original).unwrap();
    let mut batch = WriteBatch::default();
    batch.push_put(isolated.clone(), b"excluded".to_vec());
    machine.store().apply(batch).unwrap();
    let damaged = machine.store().snapshot().unwrap();
    assert_eq!(
        begin(&machine, &binding),
        Err(BrokerError::CapacityStateCorrupt)
    );
    assert_eq!(machine.store().snapshot().unwrap(), damaged);
    let mut batch = WriteBatch::default();
    batch.push_delete(isolated);
    machine.store().apply(batch).unwrap();
    begin(&machine, &binding).unwrap();

    let hidden = machine.store().snapshot().unwrap();
    let no_op = command(
        &owner,
        CommandKind::ContinueEntityRetirement { generation: 2 },
    );
    assert_eq!(machine.apply(&no_op), Err(BrokerError::StaleEntityBinding));
    let advance = command(
        &owner,
        CommandKind::ContinueEntityRetirement { generation: 1 },
    );
    machine.store().fail_next.store(true, Ordering::SeqCst);
    assert_eq!(
        machine.apply(&advance),
        Err(StorageError::LockPoisoned.into())
    );
    assert_eq!(machine.store().snapshot().unwrap(), hidden);
    assert_eq!(
        machine.retirement_generation(&tenant(), &owner).unwrap(),
        Some(1)
    );
    assert_eq!(step(&machine, &owner, 1), (MAX_RETIREMENT_KEYS, false));
    let reopened = StateMachine::new(machine.store().clone());
    drop(machine);
    assert_key_scan(reopened.store(), &owner);
    assert_key_scan(&reopened.store().inner, &owner);
    finish(&reopened, &owner);
    assert_only_tombstones(&reopened, &owner);
}
