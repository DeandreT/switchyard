#![cfg(feature = "capacity-conservation-test-support")]

#[path = "support/capacity_oracle.rs"]
mod oracle;

use domain::{
    BoundCommand, BrokerError, Command, CommandKind as C, CommandOutcome as O, DurableProposal,
    EntityPath, IndexedApplyError, IndexedApplyOutcome, MessageContent, MessageState,
    NamespaceName, QueueCapacity, QueueConfig, QueueConfigError, QueueConfigUpdate, RawMessage,
    ReceiveMode, SequenceNumber, StateMachine, Timestamp, TopicConfig,
    capacity_conservation::{CapacityHarness, CapacityIndexedHarness, TestOriginal},
    capacity_fence::CapacityIntent,
    keys,
    retained_accounting::{CapacityOwner, keys::usage},
};
use sha2::{Digest, Sha256};
use storage::{MemoryStore, StateStore, StoreSnapshot, WriteBatch};
use testkit::{DurableProvider, MemoryProvider, StoreProvider};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
const LIMIT: u64 = 1024 * 1024;

fn owner() -> Result<CapacityOwner> {
    Ok(CapacityOwner::new(
        NamespaceName::new("tenant")?,
        EntityPath::new("orders")?,
        1,
    )?)
}

fn intent(owner: &CapacityOwner, time: u64, kind: C) -> Result<CapacityIntent> {
    Ok(CapacityIntent::capture(
        owner.clone(),
        DurableProposal::unbound(Command::new(
            owner.namespace().clone(),
            owner.parent().clone(),
            Timestamp::from_millis(time),
            kind,
        )),
    )?)
}

fn create(limit: u64) -> C {
    C::CreateQueue {
        config: QueueConfig {
            capacity: QueueCapacity::Finite {
                max_size_bytes: limit,
            },
            ..QueueConfig::default()
        },
    }
}

fn resize(limit: u64) -> C {
    C::UpdateQueue {
        update: QueueConfigUpdate {
            capacity: Some(QueueCapacity::Finite {
                max_size_bytes: limit,
            }),
            ..QueueConfigUpdate::default()
        },
    }
}

fn raw(id: &str, size: usize, scheduled: bool) -> MessageContent {
    MessageContent::Raw(RawMessage {
        message_id: id.into(),
        body: vec![7; size],
        scheduled_enqueue_at: scheduled.then(|| Timestamp::from_millis(100)),
        ..RawMessage::default()
    })
}

fn send(id: &str, size: usize) -> C {
    C::SendContent {
        content: raw(id, size, false),
    }
}

fn batch(last_size: usize) -> C {
    C::SendContentBatch {
        messages: vec![raw("fourth", 175_000, false), raw("fifth", last_size, true)],
    }
}

fn fit_size(owner: &CapacityOwner) -> Result<usize> {
    // Measure a real candidate under a larger cap, then use the independent
    // encoded-footprint oracle to derive the exact final scheduled message.
    let store = MemoryStore::default();
    let mut writer = CapacityHarness::create(store.clone(), &intent(owner, 1, create(2 * LIMIT))?)?;
    for (time, id) in [(2, "first"), (3, "second"), (4, "third")] {
        writer.apply(&intent(owner, time, send(id, 230_000))?)?;
    }
    writer.apply(&intent(owner, 7, batch(175_000))?)?;
    let observed = oracle::observe(store.snapshot()?.entries(), owner);
    let unused = LIMIT - observed.usage.committed_bytes()?;
    let (endpoint, scheduled) = &observed.messages[&SequenceNumber::new(5)];
    let mut candidate = scheduled.clone();
    candidate
        .body
        .resize(candidate.body.len() + usize::try_from(unused)?, 7);
    let other = observed.usage.committed_bytes()? - observed.ceilings[&candidate.sequence];
    assert_eq!(other + oracle::ceiling(owner, endpoint, &candidate), LIMIT);
    Ok(candidate.body.len())
}

fn checkpoint_only(before: &StoreSnapshot, after: &StoreSnapshot) {
    let delta = before
        .entries()
        .iter()
        .zip(after.entries())
        .filter(|(a, b)| a != b)
        .collect::<Vec<_>>();
    assert_eq!(before.entries().len(), after.entries().len());
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].0.0, b"\xF1switchyard/replay\0\x01");
    assert_eq!(delta[0].0.0, delta[0].1.0);
}

fn strict_admission<P: StoreProvider>(provider: P) -> Result {
    use IndexedApplyOutcome::{AlreadyApplied, Applied, Refused};

    let owner = owner()?;
    let fit_size = fit_size(&owner)?;
    let store = provider.open()?;
    let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
    let owned = |time, kind| intent(&owner, time, kind).map(TestOriginal::Owned);
    let observe = |store: &P::Store| -> Result<oracle::Observation> {
        Ok(oracle::observe(store.snapshot()?.entries(), &owner))
    };

    assert_eq!(writer.applied_index()?, 0);
    assert!(store.snapshot()?.entries().is_empty());
    assert_eq!(
        writer.apply(1, &owned(1, create(LIMIT))?)?,
        Applied(O::QueueCreated)
    );
    assert_eq!(observe(&store)?.usage.committed_bytes()?, 0);
    for (index, id) in [(2, "first"), (3, "second"), (4, "third")] {
        writer.apply(index, &owned(index, send(id, 230_000))?)?;
    }
    let before = store.snapshot()?;
    let over = owned(5, batch(fit_size + 1))?;
    assert_eq!(
        writer.apply(5, &over)?,
        Refused(BrokerError::RetainedCapacityExceeded {
            committed: LIMIT + 1,
            limit: LIMIT,
        })
    );
    checkpoint_only(&before, &store.snapshot()?);
    assert_eq!(writer.apply(5, &over)?, AlreadyApplied);
    assert_eq!(
        writer.apply(5, &owned(5, batch(fit_size))?),
        Err(IndexedApplyError::ConflictingProposal { index: 5 })
    );
    let before = store.snapshot()?;
    let maximum_bytes = QueueConfig::default().max_message_bytes;
    assert_eq!(
        writer.apply(6, &owned(6, send("oversized", maximum_bytes + 1))?)?,
        Refused(BrokerError::MessageTooLarge {
            body_bytes: maximum_bytes + 1,
            maximum_bytes,
        })
    );
    checkpoint_only(&before, &store.snapshot()?);
    assert_eq!(
        writer.apply(7, &owned(7, batch(fit_size))?)?,
        Applied(O::BatchSent {
            sequences: vec![SequenceNumber::new(4), SequenceNumber::new(5)],
            stored: 2,
        })
    );
    let exact = observe(&store)?;
    assert_eq!(exact.usage.committed_bytes()?, LIMIT);
    assert!(exact.usage.retained_bytes() < LIMIT);
    assert!(exact.usage.reserved_growth_bytes() > 0);
    assert_eq!(exact.messages.len(), 5);
    assert_eq!(
        exact.messages[&SequenceNumber::new(5)].1.state,
        MessageState::Scheduled
    );

    writer.apply(8, &owned(8, resize(2 * LIMIT))?)?;
    writer.apply(
        9,
        &owned(
            9,
            C::SendContent {
                content: raw("sixth", 1, true),
            },
        )?,
    )?;
    let before = store.snapshot()?;
    let above = observe(&store)?.usage.committed_bytes()?;
    assert_eq!(
        writer.apply(10, &owned(10, resize(LIMIT))?)?,
        Refused(BrokerError::RetainedCapacityExceeded {
            committed: above,
            limit: LIMIT,
        })
    );
    checkpoint_only(&before, &store.snapshot()?);

    // Remove only the extra commitment, then shrink to the exact same live
    // ceiling. Use the scheduled cancellation path to refund an existing row.
    writer.apply(
        11,
        &owned(
            11,
            C::CancelScheduled {
                sequences: vec![SequenceNumber::new(6)],
            },
        )?,
    )?;
    assert_eq!(observe(&store)?.usage.committed_bytes()?, LIMIT);
    assert_eq!(
        writer.apply(12, &owned(12, resize(LIMIT))?)?,
        Applied(O::QueueUpdated)
    );
    let saved = store.snapshot()?;
    drop(writer);
    drop(store);

    let store = provider.open()?;
    assert_eq!(store.snapshot()?, saved);
    let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
    assert_eq!(writer.applied_index()?, 12);
    assert!(matches!(
        writer.apply(
            13,
            &owned(
                13,
                C::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: None,
                },
            )?,
        )?,
        Applied(O::Received(Some(_)))
    ));
    assert_eq!(observe(&store)?.messages.len(), 4);
    Ok(())
}

#[test]
fn memory_exact_batch_resize_and_reopen() -> Result {
    strict_admission(MemoryProvider::new())
}

#[test]
fn fjall_exact_batch_resize_and_reopen() -> Result {
    strict_admission(DurableProvider::temporary()?)
}

#[test]
fn indexed_usage_faults_are_not_checkpointed() -> Result {
    let owner = owner()?;
    let store = MemoryStore::default();
    let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
    writer.apply(1, &TestOriginal::Owned(intent(&owner, 1, create(LIMIT))?))?;
    let key = usage(&owner);
    let original = store.get(&key)?.unwrap();
    let quota_candidate = TestOriginal::Owned(intent(&owner, 2, send("valid", 1))?);
    let mut bad_checksum = original.clone();
    bad_checksum[71] ^= 1;
    let mut old_format = original.clone();
    old_format[5] = 0;
    let mut overflow = original[..40].to_vec();
    overflow[16..24].copy_from_slice(&u64::MAX.to_be_bytes());
    overflow[24..32].copy_from_slice(&1u64.to_be_bytes());
    overflow[32..40].copy_from_slice(&1u64.to_be_bytes());
    let mut digest = Sha256::new();
    digest.update(b"switchyard retained usage v1\0");
    digest.update(&key);
    digest.update(&overflow);
    overflow.extend_from_slice(&digest.finalize());
    for (raw, error) in [
        (None, BrokerError::CapacityUsageMissing),
        (Some(bad_checksum), BrokerError::CapacityStateCorrupt),
        (Some(old_format), BrokerError::CapacityStateUnsupported),
        (Some(overflow), BrokerError::CapacityArithmeticCorrupt),
    ] {
        store.apply(match raw {
            Some(value) => WriteBatch::default().put(key.clone(), value),
            None => WriteBatch::default().delete(key.clone()),
        })?;
        let before = store.snapshot()?;
        assert_eq!(
            writer.apply(2, &quota_candidate),
            Err(IndexedApplyError::Domain(error))
        );
        assert_eq!(writer.applied_index()?, 1);
        assert_eq!(store.snapshot()?, before);
    }
    store.apply(WriteBatch::default().put(key, original))?;
    assert!(matches!(
        writer.apply(2, &quota_candidate)?,
        IndexedApplyOutcome::Applied(O::Sent { .. })
    ));
    Ok(())
}

#[test]
fn creation_refuses_unsupported_profiles_and_never_adopts_v7() -> Result {
    let owner = owner()?;
    let store = MemoryStore::default();
    let C::CreateQueue { config } = create(LIMIT) else {
        unreachable!()
    };
    for (session, duplicate, error) in [
        (true, false, QueueConfigError::FiniteCapacityWithSessions),
        (
            false,
            true,
            QueueConfigError::FiniteCapacityWithDuplicateDetection,
        ),
    ] {
        let create = intent(
            &owner,
            1,
            C::CreateQueue {
                config: QueueConfig {
                    requires_session: session,
                    requires_duplicate_detection: duplicate,
                    ..config
                },
            },
        )?;
        assert!(matches!(
            CapacityHarness::create(store.clone(), &create),
            Err(BrokerError::QueueConfig(actual)) if actual == error
        ));
        assert!(store.snapshot()?.entries().is_empty());
    }

    let original = intent(&owner, 1, create(LIMIT))?;
    assert_eq!(original.original().encode()?[4..8], 7u32.to_be_bytes());
    let wrapped = original.encode()?;
    assert_eq!(wrapped[4..8], 11u32.to_be_bytes());
    assert_eq!(CapacityIntent::decode(&wrapped)?, original);
    StateMachine::new(store.clone()).apply(original.original().command())?;
    let legacy = store.snapshot()?;
    assert!(matches!(
        CapacityHarness::open_created(store.clone(), owner.clone()),
        Err(BrokerError::CapacityStateUnsupported)
    ));
    assert!(matches!(
        CapacityHarness::create(store.clone(), &original),
        Err(BrokerError::QueueAlreadyExists)
    ));
    assert_eq!(store.snapshot()?, legacy);
    assert!(store.get(&usage(&owner))?.is_none());
    Ok(())
}

#[test]
fn indexed_admission_reopens_ordinary_same_name_without_adoption() -> Result {
    use IndexedApplyOutcome::{AlreadyApplied, Applied, Refused};

    let owner = owner()?;
    let ordinary = |time, kind| {
        TestOriginal::Ordinary(DurableProposal::unbound(Command::new(
            owner.namespace().clone(),
            owner.parent().clone(),
            Timestamp::from_millis(time),
            kind,
        )))
    };
    let finite = TestOriginal::Owned(intent(&owner, 3, create(LIMIT))?);
    for (create_ordinary, created, collision) in [
        (
            C::CreateQueue {
                config: QueueConfig::default(),
            },
            O::QueueCreated,
            BrokerError::QueueAlreadyExists,
        ),
        (
            C::CreateTopic {
                config: TopicConfig::default(),
            },
            O::TopicCreated,
            BrokerError::EntityAlreadyExists,
        ),
    ] {
        let provider = DurableProvider::temporary()?;
        let store = provider.open()?;
        let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
        assert_eq!(
            writer.apply(1, &ordinary(1, create_ordinary))?,
            Applied(created)
        );
        writer.apply(2, &ordinary(2, send("legacy", 1)))?;
        let before = store.snapshot()?;
        assert_eq!(writer.apply(3, &finite)?, Refused(collision));
        let committed = store.snapshot()?;
        checkpoint_only(&before, &committed);
        assert!(store.get(&usage(&owner))?.is_none());
        drop(writer);
        drop(store);

        let store = provider.open()?;
        let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
        assert_eq!(writer.applied_index()?, 3);
        assert_eq!(writer.apply(3, &finite)?, AlreadyApplied);
        assert_eq!(store.snapshot()?, committed);
        assert!(store.get(&usage(&owner))?.is_none());
        let queued = match writer.apply(
            4,
            &ordinary(
                4,
                C::SendContent {
                    content: raw("after-reopen", 1, true),
                },
            ),
        )? {
            Applied(O::Sent { sequence }) => sequence,
            Applied(O::Published { sequences, .. }) => {
                assert_eq!(sequences.len(), 1);
                sequences[0]
            }
            outcome => panic!("unexpected ordinary send result: {outcome:?}"),
        };
        assert_eq!(queued, SequenceNumber::new(2));
        drop(writer);

        let key = keys::queue_counters(owner.namespace(), owner.parent());
        store.apply(WriteBatch::default().put(key, vec![0xff]))?;
        let malformed = store.snapshot()?;
        assert!(matches!(
            CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone()),
            Err(IndexedApplyError::Domain(BrokerError::CapacityStateCorrupt))
        ));
        assert_eq!(store.snapshot()?, malformed);
    }
    Ok(())
}

#[test]
fn malformed_topic_profile_is_not_a_checkpointable_collision() -> Result {
    let owner = owner()?;
    let store = MemoryStore::default();
    let mut writer = CapacityIndexedHarness::open_for_admission(store.clone(), owner.clone())?;
    let topic = TestOriginal::Ordinary(DurableProposal::unbound(Command::new(
        owner.namespace().clone(),
        owner.parent().clone(),
        Timestamp::from_millis(1),
        C::CreateTopic {
            config: TopicConfig::default(),
        },
    )));
    assert_eq!(
        writer.apply(1, &topic)?,
        IndexedApplyOutcome::Applied(O::TopicCreated)
    );
    let key = keys::topic_config(owner.namespace(), owner.parent());
    let profile = store.get(&key)?.unwrap();
    store.apply(WriteBatch::default().put(key.clone(), vec![0xff]))?;
    let malformed = store.snapshot()?;
    let finite = TestOriginal::Owned(intent(&owner, 2, create(LIMIT))?);
    assert_eq!(
        writer.apply(2, &finite),
        Err(IndexedApplyError::Domain(BrokerError::CapacityStateCorrupt))
    );
    assert_eq!(writer.applied_index()?, 1);
    assert_eq!(store.snapshot()?, malformed);

    store.apply(WriteBatch::default().put(key, profile))?;
    let healthy = store.snapshot()?;
    assert_eq!(
        writer.apply(2, &finite)?,
        IndexedApplyOutcome::Refused(BrokerError::EntityAlreadyExists)
    );
    checkpoint_only(&healthy, &store.snapshot()?);
    Ok(())
}

#[test]
fn retired_ordinary_frontiers_are_not_reset_by_finite_creation() -> Result {
    let owner = owner()?;
    let provider = DurableProvider::temporary()?;
    let store = provider.open()?;
    let machine = StateMachine::new(store.clone());
    let command = |time, kind| {
        Command::new(
            owner.namespace().clone(),
            owner.parent().clone(),
            Timestamp::from_millis(time),
            kind,
        )
    };
    let ordinary = C::CreateQueue {
        config: QueueConfig::default(),
    };
    let receive = C::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: None,
        session: None,
    };
    machine.apply(&command(1, ordinary.clone()))?;
    let old_binding = machine.bind_entity(owner.namespace(), owner.parent())?;
    machine.apply(&command(2, send("old", 1)))?;
    let O::Received(Some(old)) = machine.apply(&command(3, receive.clone()))? else {
        panic!("expected original locked delivery");
    };
    let old_lock = old.lock.unwrap();
    assert_eq!(
        machine.apply_bound(&BoundCommand::new(
            old_binding.clone(),
            command(4, C::BeginEntityRetirement)
        ))?,
        O::EntityRetirementStarted { generation: 1 }
    );
    assert!(matches!(
        machine.apply(&command(5, C::ContinueEntityRetirement { generation: 1 }))?,
        O::EntityRetirementProgress { complete: true, .. }
    ));
    let frontier = keys::queue_counters(owner.namespace(), owner.parent());
    assert!(store.get(&frontier)?.is_some());
    let retired = store.snapshot()?;
    drop(machine);
    drop(store);

    let store = provider.open()?;
    let successor = CapacityOwner::new(owner.namespace().clone(), owner.parent().clone(), 2)?;
    assert_eq!(store.snapshot()?, retired);
    assert!(matches!(
        CapacityHarness::create(store.clone(), &intent(&successor, 6, create(LIMIT))?),
        Err(BrokerError::CapacityStateUnsupported)
    ));
    assert_eq!(store.snapshot()?, retired);
    assert!(store.get(&usage(&owner))?.is_none());

    let machine = StateMachine::new(store.clone());
    machine.apply(&command(7, ordinary))?;
    assert_eq!(
        machine
            .bind_entity(owner.namespace(), owner.parent())?
            .generation(),
        2
    );
    machine.apply(&command(8, send("replacement", 1)))?;
    let O::Received(Some(new)) = machine.apply(&command(9, receive))? else {
        panic!("expected replacement locked delivery");
    };
    assert_eq!(new.sequence.as_u64(), old.sequence.as_u64() + 1);
    assert_eq!(
        new.lock.unwrap().token.as_u64(),
        old_lock.token.as_u64() + 1
    );

    let replacement_locked = store.snapshot()?;
    assert_eq!(
        machine.apply_bound(&BoundCommand::new(
            old_binding,
            command(
                10,
                C::Complete {
                    sequence: old.sequence,
                    lock_token: old_lock.token,
                }
            )
        )),
        Err(BrokerError::StaleEntityBinding)
    );
    assert_eq!(store.snapshot()?, replacement_locked);
    Ok(())
}
