use super::*;
use crate::MAX_RETIREMENT_KEYS;

fn begin(
    ledger: &mut TopicLedger,
    binding: &EntityBinding,
    time: u64,
) -> std::result::Result<O, TopicLedgerError> {
    ledger.apply_bound(&BoundCommand::new(
        binding.clone(),
        Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            Timestamp::from_millis(time),
            C::BeginEntityRetirement,
        ),
    ))
}

fn page(ledger: &mut TopicLedger, binding: &EntityBinding, time: u64) -> Result<bool> {
    let O::EntityRetirementProgress { deleted, complete } = run(
        ledger,
        binding.target(),
        time,
        C::ContinueEntityRetirement {
            generation: binding.generation(),
        },
    )?
    else {
        panic!("expected retirement progress")
    };
    assert!(deleted <= MAX_RETIREMENT_KEYS);
    Ok(complete)
}

fn reopen(ledger: TopicLedger, directory: Option<&tempfile::TempDir>) -> Result<TopicLedger> {
    let before = ledger.snapshot()?;
    let Some(directory) = directory else {
        let profile = recovery::validate(before.clone(), ledger.owner.clone())?;
        assert_eq!(profile.owner, ledger.owner);
        assert_eq!(profile.limit, ledger.max_size_bytes());
        assert_eq!(ledger.snapshot()?, before);
        return Ok(ledger);
    };
    let owner = ledger.owner.clone();
    drop(ledger);
    let resumed = TopicLedger::reopen_fjall(
        directory.path(),
        owner.namespace.clone(),
        owner.topic.clone(),
    )?;
    assert_eq!(resumed.snapshot()?, before);
    assert_eq!(resumed.owner, owner);
    Ok(resumed)
}

fn dead_letter_one(ledger: &mut TopicLedger, endpoint: &EntityPath, at: u64) -> Result {
    let O::Received(Some(delivery)) = run(ledger, endpoint, at, receive(ReceiveMode::PeekLock))?
    else {
        panic!("expected a copy to dead-letter")
    };
    run(
        ledger,
        endpoint,
        at,
        C::DeadLetter {
            sequence: delivery.sequence,
            lock_token: delivery.lock.unwrap().token,
            reason: "fixture".into(),
            description: String::new(),
            replacement_envelope: None,
        },
    )?;
    Ok(())
}

fn interrupted_subscription(durable: bool) -> Result {
    let (mut ledger, directory) = ledger(durable)?;
    topic(&mut ledger, true)?;
    let parent = ledger.owner.topic.clone();
    let removed = child(&mut ledger, "removed", SubscriptionConfig::default())?;
    let sibling = child(&mut ledger, "removed-next", SubscriptionConfig::default())?;
    let shadow = removed.dead_letter_queue()?;
    for i in 0..35 {
        run(
            &mut ledger,
            &parent,
            3,
            raw(&format!("copy-{i}"), None, Some(500)),
        )?;
    }
    run(&mut ledger, &parent, 3, raw("pending", Some(500), None))?;
    dead_letter_one(&mut ledger, &removed, 4)?;
    let O::Received(Some(held)) = run(&mut ledger, &removed, 4, receive(ReceiveMode::PeekLock))?
    else {
        panic!("expected a held copy")
    };
    assert!(held.lock.is_some());
    let binding = ledger.bind(&removed)?;
    let shadow_binding = ledger.bind(&shadow)?;
    let topic_binding = ledger.bind(&parent)?;
    let original = oracle(&ledger)?;
    let before = ledger.snapshot()?;
    assert!(matches!(
        begin(&mut ledger, &shadow_binding, 5),
        Err(TopicLedgerError::Broker(BrokerError::InvalidEntityBinding))
    ));
    assert_eq!(ledger.snapshot()?, before);
    assert_eq!(
        begin(&mut ledger, &binding, 5)?,
        O::EntityRetirementStarted {
            generation: binding.generation()
        }
    );
    assert_eq!(oracle(&ledger)?, original);
    assert_eq!(
        begin(&mut ledger, &topic_binding, 5)?,
        O::EntityRetirementWaitingForSubscription {
            entity: removed.clone()
        }
    );
    assert_eq!(
        ledger.retirement_generation(&removed)?,
        Some(binding.generation())
    );
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &removed,
            6,
            C::ContinueEntityRetirement {
                generation: binding.generation() + 1,
            }
        ),
        Err(TopicLedgerError::Broker(BrokerError::StaleEntityBinding))
    ));
    assert_eq!(ledger.snapshot()?, before);

    assert!(!page(&mut ledger, &binding, 6)?);
    let remaining = oracle(&ledger)?;
    assert!(remaining.len() < original.len());
    assert!(remaining.keys().any(|(path, _)| path == removed.as_str()));
    assert!(remaining.keys().any(|(path, _)| path == shadow.as_str()));
    assert!(!ledger.retirement_complete(&binding)?);
    let mut ledger = reopen(ledger, directory.as_ref())?;
    assert_eq!(oracle(&ledger)?, remaining);
    assert!(page(&mut ledger, &binding, 7)?);
    assert!(ledger.retirement_complete(&binding)?);
    assert_eq!(ledger.retirement_generation(&removed)?, None);
    let untouched: BTreeMap<_, _> = original
        .into_iter()
        .filter(|((path, _), _)| path == sibling.as_str() || path == parent.as_str())
        .collect();
    assert_eq!(oracle(&ledger)?, untouched);
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &removed,
            7,
            C::ContinueEntityRetirement {
                generation: binding.generation(),
            }
        ),
        Err(TopicLedgerError::Broker(BrokerError::StaleEntityBinding))
    ));
    assert_eq!(ledger.snapshot()?, before);

    run(
        &mut ledger,
        &parent,
        8,
        C::CreateSubscription {
            name: SubscriptionName::new("removed")?,
            config: SubscriptionConfig::default(),
        },
    )?;
    assert_eq!(
        ledger.bind(&removed)?.generation(),
        binding.generation() + 1
    );
    assert!(matches!(
        begin(&mut ledger, &binding, 8),
        Err(TopicLedgerError::Broker(BrokerError::StaleEntityBinding))
    ));
    run(&mut ledger, &parent, 9, raw("recreated-child", None, None))?;
    assert_eq!(oracle(&ledger)?.len(), untouched.len() + 2);
    reopen(ledger, directory.as_ref())?;
    Ok(())
}

#[test]
fn memory_interrupted_subscription_releases_only_its_physical_records() -> Result {
    interrupted_subscription(false)
}

#[test]
fn fjall_interrupted_subscription_resumes_writer_and_preserves_siblings() -> Result {
    interrupted_subscription(true)
}

fn topic_cascade(durable: bool) -> Result {
    let (mut ledger, directory) = ledger(durable)?;
    topic(&mut ledger, false)?;
    let n = ledger.owner.namespace.clone();
    let parent = ledger.owner.topic.clone();
    let first = child(&mut ledger, "s0000", SubscriptionConfig::default())?;
    seed_topology(&mut ledger, &first)?;
    run(&mut ledger, &parent, 3, raw("all", None, Some(5_000)))?;
    run(&mut ledger, &parent, 3, raw("pending", Some(5_000), None))?;
    dead_letter_one(&mut ledger, &first, 4)?;
    let original = oracle(&ledger)?;
    assert_eq!(original.len(), MAX_TOPIC_SUBSCRIPTIONS + 1);
    let binding = ledger.bind(&parent)?;
    let child_binding = ledger.bind(&first)?;
    let neighboring_topic = EntityPath::new("orders-next")?;
    let before = ledger.snapshot()?;
    assert!(matches!(
        run(
            &mut ledger,
            &neighboring_topic,
            5,
            C::ContinueEntityRetirement { generation: 1 }
        ),
        Err(TopicLedgerError::UnsupportedCommand)
    ));
    assert_eq!(ledger.snapshot()?, before);
    assert!(matches!(
        begin(&mut ledger, &binding, 5)?,
        O::EntityRetirementStarted { .. }
    ));
    assert!(!ledger.retirement_complete(&child_binding)?);
    assert_eq!(oracle(&ledger)?, original);

    // A private raw fixture puts a real neighboring schedule and its ledger
    // rows on the same backend to prove the page's exact keyspace boundary.
    // The isolated writer does not adopt those rows on recovery.
    let mut neighbor = TopicLedger::memory(n.clone(), neighboring_topic.clone())?;
    topic(&mut neighbor, false)?;
    run(
        &mut neighbor,
        &neighboring_topic,
        3,
        raw("neighbor", Some(5_000), None),
    )?;
    let mut inject = WriteBatch::default();
    let mut remove = WriteBatch::default();
    let neighbor = neighbor.snapshot()?;
    let clock = keys::clock();
    let rows = neighbor.entries().iter().filter(|(key, _)| key != &clock);
    for (key, value) in rows.clone() {
        inject.push_put(key.clone(), value.clone());
        remove.push_delete(key.clone());
    }
    seed(&mut ledger, inject)?;
    assert!(!page(&mut ledger, &binding, 6)?);
    for (key, value) in rows {
        assert_eq!(ledger.store.get(key)?.as_ref(), Some(value));
    }
    seed(&mut ledger, remove)?;

    let remaining = oracle(&ledger)?;
    assert!(!remaining.is_empty() && remaining.len() < original.len());
    assert!(!remaining.keys().any(|(path, _)| path == parent.as_str()));
    let mut ledger = reopen(ledger, directory.as_ref())?;
    assert_eq!(oracle(&ledger)?, remaining);
    let mut previous = ledger.usage()?.bytes();
    for index in 0..MAX_TOPIC_SUBSCRIPTIONS {
        let complete = page(&mut ledger, &binding, 7)?;
        let current = ledger.usage()?.bytes();
        assert!(current <= previous);
        previous = current;
        if complete {
            break;
        }
        if index == 128 {
            assert!(!oracle(&ledger)?.is_empty());
            ledger = reopen(ledger, directory.as_ref())?;
        }
    }
    assert!(ledger.retirement_complete(&binding)?);
    assert!(ledger.retirement_complete(&child_binding)?);
    assert!(oracle(&ledger)?.is_empty());
    let mut ledger = reopen(ledger, directory.as_ref())?;
    assert!(ledger.retirement_complete(&binding)?);
    run(
        &mut ledger,
        &parent,
        8,
        C::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    assert_eq!(ledger.bind(&parent)?.generation(), binding.generation() + 1);
    assert!(matches!(
        begin(&mut ledger, &binding, 8),
        Err(TopicLedgerError::Broker(BrokerError::StaleEntityBinding))
    ));
    run(
        &mut ledger,
        &parent,
        9,
        C::CreateSubscription {
            name: SubscriptionName::new("s0000")?,
            config: SubscriptionConfig::default(),
        },
    )?;
    assert_eq!(
        ledger.bind(&first)?.generation(),
        child_binding.generation() + 1
    );
    run(&mut ledger, &parent, 10, raw("new-incarnation", None, None))?;
    assert_eq!(oracle(&ledger)?.len(), 1);
    let ledger = reopen(ledger, directory.as_ref())?;
    assert_eq!(ledger.owner.namespace, n);
    Ok(())
}

#[test]
fn memory_topic_cascade_conserves_real_two_thousand_child_topology() -> Result {
    topic_cascade(false)
}

#[test]
fn fjall_topic_cascade_resumes_real_two_thousand_child_topology() -> Result {
    topic_cascade(true)
}

fn corrupt_image(durable: bool) -> Result {
    for fault in [
        "missing usage",
        "wrong usage",
        "missing charge",
        "stale charge",
        "orphan index",
        "bad job",
        "foreign charge",
    ] {
        let (mut ledger, directory) = ledger(durable)?;
        topic(&mut ledger, false)?;
        let n = ledger.owner.namespace.clone();
        let parent = ledger.owner.topic.clone();
        let endpoint = child(&mut ledger, "one", SubscriptionConfig::default())?;
        let sequence = sequence(run(&mut ledger, &parent, 3, raw("ordinary", None, None))?);
        let binding = ledger.bind(&endpoint)?;
        begin(&mut ledger, &binding, 4)?;
        let id = ChargeId::new(
            ChargeLocation::Subscription(SubscriptionName::new("one")?),
            sequence,
        )?;
        let key = ledger.owner.charge_key(&id);
        let raw = ledger.store.get(&key)?.unwrap();
        let bytes = TopicCharge::decode(&ledger.owner, &id, Some(NonZeroU64::MIN), &raw)?.bytes();
        let batch = match fault {
            "missing usage" => WriteBatch::default().delete(ledger.owner.usage_key()),
            "wrong usage" => WriteBatch::default().put(
                ledger.owner.usage_key(),
                TopicUsage::new(bytes.get() + 1, 1)?.encode(&ledger.owner),
            ),
            "missing charge" => WriteBatch::default().delete(key),
            "stale charge" => WriteBatch::default().put(
                key,
                TopicCharge::new(bytes, NonZeroU64::new(2)).encode(&ledger.owner, &id)?,
            ),
            "orphan index" => WriteBatch::default().put(
                keys::ready(&n, &endpoint, SequenceNumber::new(sequence.as_u64() + 1)),
                Vec::new(),
            ),
            "bad job" => {
                WriteBatch::default().put(keys::entity_retirement(&n, &endpoint), vec![0xff])
            }
            "foreign charge" => {
                let other =
                    TopicOwner::new(n.clone(), EntityPath::new("orders-next")?, NonZeroU64::MIN)?;
                WriteBatch::default().put(
                    other.charge_key(&id),
                    TopicCharge::new(bytes, Some(NonZeroU64::MIN)).encode(&other, &id)?,
                )
            }
            _ => unreachable!(),
        };
        seed(&mut ledger, batch)?;
        let before = ledger.snapshot()?;
        if matches!(
            fault,
            "missing usage"
                | "wrong usage"
                | "missing charge"
                | "stale charge"
                | "orphan index"
                | "bad job"
        ) {
            assert!(page(&mut ledger, &binding, 5).is_err(), "{fault}");
            assert_eq!(ledger.snapshot()?, before, "{fault}");
        }
        if let Some(directory) = directory {
            drop(ledger);
            assert!(
                TopicLedger::reopen_fjall(directory.path(), n, parent).is_err(),
                "{fault}"
            );
            let inspector = TopicChargeFjallStore::open(directory.path())?;
            assert_eq!(inspector.snapshot()?, before, "{fault}");
        } else {
            assert!(
                recovery::validate(before.clone(), ledger.owner.clone()).is_err(),
                "{fault}"
            );
            assert_eq!(ledger.snapshot()?, before, "{fault}");
        }
    }
    Ok(())
}

#[test]
fn memory_recovery_proof_and_retirement_refuse_corruption_without_writes() -> Result {
    corrupt_image(false)?;
    refuses_partial_frontier(false)
}

#[test]
fn fjall_reopen_and_retirement_refuse_corruption_without_writes() -> Result {
    corrupt_image(true)?;
    refuses_partial_frontier(true)
}

fn refuses_partial_frontier(durable: bool) -> Result {
    for fault in ["session index", "duplicate index", "message token"] {
        let (mut ledger, directory) = ledger(durable)?;
        topic(&mut ledger, true)?;
        let n = ledger.owner.namespace.clone();
        let parent = ledger.owner.topic.clone();
        let session_scoped = fault == "session index";
        let endpoint = child(
            &mut ledger,
            "one",
            SubscriptionConfig {
                requires_session: session_scoped,
                ..SubscriptionConfig::default()
            },
        )?;
        let owner_path = if fault == "duplicate index" {
            &parent
        } else {
            &endpoint
        };
        run(&mut ledger, &parent, 3, raw("ordinary", None, None))?;
        let bad = match fault {
            "session index" => {
                let session_id = SessionId::new("held")?;
                let O::SessionAccepted(Some(session)) = run(
                    &mut ledger,
                    &endpoint,
                    4,
                    C::AcceptSession {
                        session_id: Some(session_id.clone()),
                        lock_duration_millis: None,
                    },
                )?
                else {
                    panic!("expected a named grant")
                };
                WriteBatch::default().delete(keys::session_lock(
                    &n,
                    &endpoint,
                    session.lock.locked_until,
                    &session_id,
                ))
            }
            "duplicate index" => {
                let raw = ledger
                    .store
                    .get(&keys::duplicate_id(&n, &parent, "ordinary"))?
                    .unwrap();
                let expires_at = codec::decode(&raw)?;
                WriteBatch::default()
                    .delete(keys::duplicate_expiry(&n, &parent, expires_at, "ordinary"))
            }
            "message token" => {
                let O::Received(Some(delivery)) =
                    run(&mut ledger, &endpoint, 4, receive(ReceiveMode::PeekLock))?
                else {
                    panic!("expected a held delivery")
                };
                let key = keys::queue_counters(&n, &endpoint);
                let mut counters: crate::QueueCounters =
                    codec::decode(&ledger.store.get(&key)?.unwrap())?;
                counters.next_lock_token = delivery.lock.unwrap().token.as_u64();
                WriteBatch::default().put(key, codec::encode(&counters)?)
            }
            _ => unreachable!(),
        };
        let binding = ledger.bind(owner_path)?;
        begin(&mut ledger, &binding, 5)?;
        ledger = reopen(ledger, directory.as_ref())?;
        seed(&mut ledger, bad)?;
        let corrupt = ledger.snapshot()?;
        if let Some(directory) = directory {
            drop(ledger);
            assert!(
                TopicLedger::reopen_fjall(directory.path(), n, parent).is_err(),
                "{fault}"
            );
            assert_eq!(
                TopicChargeFjallStore::open(directory.path())?.snapshot()?,
                corrupt,
                "{fault}"
            );
        } else {
            assert!(
                recovery::validate(corrupt.clone(), ledger.owner.clone()).is_err(),
                "{fault}"
            );
            assert_eq!(ledger.snapshot()?, corrupt, "{fault}");
        }
    }
    Ok(())
}

#[test]
fn fjall_resume_does_not_create_an_image_or_adopt_an_ordinary_store() -> Result {
    let directory = tempfile::tempdir()?;
    let missing = directory.path().join("missing");
    let n = NamespaceName::new("tenant")?;
    let parent = EntityPath::new("orders")?;
    assert!(TopicLedger::reopen_fjall(&missing, n.clone(), parent.clone()).is_err());
    assert!(!missing.exists());

    let ordinary_directory = directory.path().join("ordinary");
    let ordinary = storage::FjallStore::open(&ordinary_directory)?;
    let before = ordinary.snapshot()?;
    drop(ordinary);
    assert!(TopicLedger::reopen_fjall(&ordinary_directory, n, parent).is_err());
    let ordinary = storage::FjallStore::open(&ordinary_directory)?;
    assert_eq!(ordinary.snapshot()?, before);
    Ok(())
}
