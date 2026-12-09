//! Immutable transaction placement, retained authority, and topic-graph
//! inheritance validation on both storage backends.
//!
//! Raw metadata edits in corruption tests are task-owned fault injection; they
//! do not imply an unindexed repair or replicated retirement API.

use std::{
    error::Error,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, DurableProposal,
    EntityBindingKind, EntityPath, LockToken, MAX_ENTITY_PATH_BYTES, MAX_NAMESPACE_NAME_BYTES,
    MAX_SUBSCRIPTION_NAME_CHARACTERS, NamespaceName, PlacementBoundAuthority, QueueCapacity,
    QueueConfig, ReceiveMode, RuleFilter, RuleName, SequenceNumber, SqlRuleAction, SqlRuleFilter,
    StateMachine, SubscriptionConfig, SubscriptionName, Timestamp, TopicConfig,
    TransactionPlacement, TransactionPlacementError, TransactionTargetRole, capacity_fence, codec,
    keys, parse_canonical_subscription_path,
    retained_accounting::{CapacityOwner, RetainedUsage, keys::usage, usage_codec},
};
use serde::Serialize;
use storage::{Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};
use testkit::{MemoryProvider, StoreProvider};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Debug, Default)]
struct Trace {
    gets: Vec<Key>,
    scans: usize,
    applies: usize,
}

#[derive(Clone, Debug)]
struct Observed<S> {
    inner: S,
    trace: Arc<Mutex<Trace>>,
    fail_reads: Arc<AtomicBool>,
}

impl<S: StateStore> StateStore for Observed<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.trace.lock().expect("trace").gets.push(key.to_vec());
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(StorageError::Backend {
                operation: "get",
                detail: "injected read fault".into(),
            });
        }
        self.inner.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        self.trace.lock().expect("trace").applies += 1;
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
        self.trace.lock().expect("trace").scans += 1;
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(StorageError::Backend {
                operation: "scan_from",
                detail: "injected scan fault".into(),
            });
        }
        self.inner.scan_from(prefix, start, limit)
    }
}

struct Fixture<P: StoreProvider> {
    namespace: NamespaceName,
    placement: TransactionPlacement,
    machine: StateMachine<Observed<P::Store>>,
    provider: P,
}

impl<P: StoreProvider> Fixture<P> {
    fn new(provider: P) -> TestResult<Self> {
        Self::with_placement(provider, "tenant", [0x11; 32])
    }

    fn with_placement(provider: P, namespace: &str, fingerprint: [u8; 32]) -> TestResult<Self> {
        let namespace = NamespaceName::new(namespace)?;
        let placement = TransactionPlacement::new(namespace.clone(), fingerprint);
        Ok(Self {
            namespace,
            placement,
            machine: StateMachine::new(Observed {
                inner: provider.open()?,
                trace: Arc::default(),
                fail_reads: Arc::default(),
            }),
            provider,
        })
    }

    fn reopen(self) -> TestResult<Self> {
        let Self {
            namespace,
            placement,
            machine,
            provider,
        } = self;
        drop(machine);
        Ok(Self {
            namespace,
            placement,
            machine: StateMachine::new(Observed {
                inner: provider.open()?,
                trace: Arc::default(),
                fail_reads: Arc::default(),
            }),
            provider,
        })
    }

    fn raw(&self) -> &P::Store {
        &self.machine.store().inner
    }

    fn reset(&self) {
        *self.machine.store().trace.lock().expect("trace") = Trace::default();
    }

    fn trace(&self) -> Trace {
        self.machine.store().trace.lock().expect("trace").clone()
    }

    fn apply(&self, entity: &EntityPath, at: u64, kind: CommandKind) -> TestResult<CommandOutcome> {
        Ok(self.machine.apply(&Command::new(
            self.namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(at),
            kind,
        ))?)
    }

    fn bind(&self, entity: &EntityPath) -> TestResult<PlacementBoundAuthority> {
        let binding = self.machine.bind_entity(&self.namespace, entity)?;
        Ok(self.placement.bind_authority(binding)?)
    }

    fn assert_read_only_no_clock<T>(&self, action: impl FnOnce() -> T) -> T {
        let before = self.raw().snapshot().expect("snapshot");
        self.reset();
        let output = action();
        let trace = self.trace();
        assert_eq!(trace.applies, 0, "resolution must not write");
        assert!(
            !trace.gets.contains(&keys::clock()),
            "resolution must not observe Clock"
        );
        assert_eq!(self.raw().snapshot().expect("snapshot"), before);
        output
    }

    fn assert_zero_io<T>(&self, action: impl FnOnce() -> T) -> T {
        let output = self.assert_read_only_no_clock(action);
        let trace = self.trace();
        assert!(trace.gets.is_empty(), "expected zero store gets: {trace:?}");
        assert_eq!(trace.scans, 0, "expected zero store scans: {trace:?}");
        output
    }

    fn retire_complete(&self, authority: &PlacementBoundAuthority, at: u64) -> TestResult {
        let CommandOutcome::EntityRetirementStarted { generation } =
            self.machine.apply_bound(&BoundCommand::new(
                authority.binding().clone(),
                Command::new(
                    self.namespace.clone(),
                    authority.target().clone(),
                    Timestamp::from_millis(at),
                    CommandKind::BeginEntityRetirement,
                ),
            ))?
        else {
            panic!("expected retirement start");
        };
        assert_eq!(generation, authority.generation());
        loop {
            let outcome = self.apply(
                authority.target(),
                at + 1,
                CommandKind::ContinueEntityRetirement { generation },
            )?;
            if matches!(
                outcome,
                CommandOutcome::EntityRetirementProgress { complete: true, .. }
            ) {
                return Ok(());
            }
        }
    }
}

fn time(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn canonical_positive_resolution_and_topic_inheritance_without_clock_or_writes<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    let topic = EntityPath::new("events")?;
    let alpha_name = SubscriptionName::new("alpha")?;
    let beta_name = SubscriptionName::new("beta")?;
    let gamma_name = SubscriptionName::new("gamma")?;
    let delta_name = SubscriptionName::new("delta")?;

    let queue_config = QueueConfig {
        max_message_bytes: 4_096,
        ..QueueConfig::default()
    };
    let topic_config = TopicConfig {
        max_message_bytes: 8_192,
        ..TopicConfig::default()
    };
    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: queue_config,
        },
    )?;
    fixture.apply(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: topic_config,
        },
    )?;
    fixture.apply(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name: alpha_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        4,
        CommandKind::CreateSubscription {
            name: beta_name.clone(),
            config: SubscriptionConfig {
                dead_lettering_on_filter_evaluation_exceptions: false,
                ..SubscriptionConfig::default()
            },
        },
    )?;
    fixture.apply(
        &topic,
        5,
        CommandKind::CreateSubscription {
            name: gamma_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;

    let alpha = topic.subscription(&alpha_name)?;
    let beta = topic.subscription(&beta_name)?;
    let gamma = topic.subscription(&gamma_name)?;

    // Make beta a nonmatching destination and give gamma a SQL filter + SQL action.
    fixture.apply(
        &beta,
        6,
        CommandKind::DeleteRule {
            name: RuleName::new("$Default")?,
        },
    )?;
    fixture.apply(
        &beta,
        7,
        CommandKind::CreateRule {
            name: RuleName::new("never")?,
            filter: RuleFilter::False,
        },
    )?;
    fixture.apply(
        &gamma,
        8,
        CommandKind::CreateRuleWithAction {
            name: RuleName::new("tag")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("priority > 1")),
            action: SqlRuleAction::new("SET routed = 'yes'"),
        },
    )?;

    let queue_auth = fixture.bind(&queue)?;
    let topic_auth = fixture.bind(&topic)?;
    let alpha_auth = fixture.bind(&alpha)?;

    let resolved_queue = fixture.assert_read_only_no_clock(|| {
        fixture
            .machine
            .resolve_transaction_queue(&fixture.placement, &queue_auth)
    })?;
    assert_eq!(resolved_queue.placement(), &fixture.placement);
    assert_eq!(resolved_queue.config(), queue_config);
    assert_eq!(
        resolved_queue.dead_letter_shadow().shadow_path(),
        &queue.dead_letter_queue()?
    );
    assert_eq!(
        resolved_queue.dead_letter_shadow().shadow_config(),
        QueueConfig {
            max_delivery_count: u32::MAX,
            default_time_to_live_millis: None,
            requires_session: false,
            requires_duplicate_detection: false,
            dead_lettering_on_message_expiration: true,
            capacity: QueueCapacity::NonFinite,
            ..queue_config
        }
    );
    assert_eq!(
        resolved_queue.dead_letter_shadow().placement(),
        &fixture.placement
    );

    let resolved_topic = fixture.assert_read_only_no_clock(|| {
        fixture
            .machine
            .resolve_transaction_topic(&fixture.placement, &topic_auth)
    })?;
    assert_eq!(resolved_topic.placement(), &fixture.placement);
    assert_eq!(resolved_topic.config(), topic_config);
    assert_eq!(resolved_topic.subscriptions().len(), 3);
    assert_eq!(
        resolved_topic
            .subscriptions()
            .iter()
            .map(|sub| sub.authority().target().clone())
            .collect::<Vec<_>>(),
        vec![alpha.clone(), beta.clone(), gamma.clone()]
    );
    for sub in resolved_topic.subscriptions() {
        assert_eq!(sub.placement(), &fixture.placement);
        assert_eq!(sub.parent(), &topic_auth);
        assert_eq!(
            sub.dead_letter_shadow().shadow_path(),
            &sub.authority().target().dead_letter_queue()?
        );
        assert_eq!(sub.dead_letter_shadow().placement(), &fixture.placement);
    }
    assert!(resolved_topic.subscriptions()[0].dead_lettering_on_filter_evaluation_exceptions());
    assert!(!resolved_topic.subscriptions()[1].dead_lettering_on_filter_evaluation_exceptions());
    assert_eq!(resolved_topic.subscriptions()[2].rule_count(), 2);
    assert_eq!(resolved_topic.subscriptions()[2].sql_rule_count(), 1);

    let resolved_sub = fixture.assert_read_only_no_clock(|| {
        fixture
            .machine
            .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
    })?;
    assert_eq!(resolved_sub.placement(), &fixture.placement);
    assert_eq!(resolved_sub.parent(), &topic_auth);
    assert_eq!(resolved_sub.topic_config(), topic_config);
    assert_eq!(
        resolved_sub.dead_letter_shadow().shadow_path(),
        &alpha.dead_letter_queue()?
    );

    // Multi-entity same-group batch resolution validates every target cleanly.
    let batch = fixture.assert_read_only_no_clock(|| {
        fixture.machine.resolve_transaction_targets(
            &fixture.placement,
            &[
                (&queue_auth, TransactionTargetRole::QueueSend),
                (&topic_auth, TransactionTargetRole::TopicPublish),
                (&alpha_auth, TransactionTargetRole::SubscriptionSettle),
                (&queue_auth, TransactionTargetRole::QueueSettle),
            ],
        )
    })?;
    assert_eq!(batch.len(), 4);

    // Topic graph changes keep existing explicit subscription bindings valid,
    // while transactional topic resolution inspects the new complete graph.
    fixture.apply(
        &topic,
        9,
        CommandKind::CreateSubscription {
            name: delta_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    let delta = topic.subscription(&delta_name)?;
    let fixture = fixture.reopen()?;
    fixture.assert_read_only_no_clock(|| {
        fixture
            .machine
            .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
    })?;
    let updated_topic = fixture.assert_read_only_no_clock(|| {
        fixture
            .machine
            .resolve_transaction_topic(&fixture.placement, &topic_auth)
    })?;
    assert_eq!(
        updated_topic
            .subscriptions()
            .iter()
            .map(|sub| sub.authority().target().clone())
            .collect::<Vec<_>>(),
        vec![alpha, beta, delta, gamma]
    );
    Ok(())
}

fn cross_namespace_cross_group_and_wrong_kind_or_path_refuse_without_io_or_clock<
    P: StoreProvider,
>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    let other_queue = EntityPath::new("billing")?;
    let topic = EntityPath::new("events")?;
    let sub_name = SubscriptionName::new("audit")?;
    let sub = topic.subscription(&sub_name)?;

    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name: sub_name,
            config: SubscriptionConfig::default(),
        },
    )?;

    let queue_auth = fixture.bind(&queue)?;
    let topic_auth = fixture.bind(&topic)?;
    let sub_auth = fixture.bind(&sub)?;

    // Other group with the SAME canonical namespace AND EQUAL local generation (1).
    let other_group_placement = TransactionPlacement::new(fixture.namespace.clone(), [0x22; 32]);
    let other_store = StateMachine::new(MemoryProvider::new().open()?);
    other_store.apply(&Command::new(
        fixture.namespace.clone(),
        queue.clone(),
        time(1),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ))?;
    let other_group_binding = other_store.bind_entity(&fixture.namespace, &queue)?;
    assert_eq!(other_group_binding.generation(), queue_auth.generation());
    let other_group_auth = other_group_placement.bind_authority(other_group_binding)?;
    let err = fixture
        .assert_zero_io(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &other_group_auth)
        })
        .unwrap_err();
    assert_eq!(err, TransactionPlacementError::PlacementMismatch);
    assert!(err.is_clean_refusal());

    // Foreign namespace refuses before any store I/O.
    let foreign_ns = NamespaceName::new("other-tenant")?;
    let foreign_placement = TransactionPlacement::new(foreign_ns.clone(), [0x11; 32]);
    assert_eq!(
        foreign_placement.bind_authority(queue_auth.binding().clone()),
        Err(TransactionPlacementError::WrongNamespace)
    );
    let foreign_store = StateMachine::new(MemoryProvider::new().open()?);
    foreign_store.apply(&Command::new(
        foreign_ns.clone(),
        queue.clone(),
        time(1),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    ))?;
    let foreign_auth =
        foreign_placement.bind_authority(foreign_store.bind_entity(&foreign_ns, &queue)?)?;
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &foreign_auth)
        }),
        Err(TransactionPlacementError::WrongNamespace)
    );

    // Multi-target batch checks all placement scopes before any store I/O.
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.resolve_transaction_targets(
                &fixture.placement,
                &[
                    (&queue_auth, TransactionTargetRole::QueueSend),
                    (&other_group_auth, TransactionTargetRole::QueueSend),
                ],
            )
        }),
        Err(TransactionPlacementError::PlacementMismatch)
    );

    // Mismatched root kind refuses before any store I/O.
    for (auth, role, expected) in [
        (
            &queue_auth,
            TransactionTargetRole::TopicPublish,
            EntityBindingKind::Topic,
        ),
        (
            &queue_auth,
            TransactionTargetRole::SubscriptionSettle,
            EntityBindingKind::Subscription,
        ),
        (
            &topic_auth,
            TransactionTargetRole::QueueSend,
            EntityBindingKind::Queue,
        ),
        (
            &topic_auth,
            TransactionTargetRole::QueueSettle,
            EntityBindingKind::Queue,
        ),
        (
            &topic_auth,
            TransactionTargetRole::SubscriptionSettle,
            EntityBindingKind::Subscription,
        ),
        (
            &sub_auth,
            TransactionTargetRole::QueueSend,
            EntityBindingKind::Queue,
        ),
        (
            &sub_auth,
            TransactionTargetRole::QueueSettle,
            EntityBindingKind::Queue,
        ),
        (
            &sub_auth,
            TransactionTargetRole::TopicPublish,
            EntityBindingKind::Topic,
        ),
    ] {
        let err = fixture
            .assert_zero_io(|| {
                fixture
                    .machine
                    .resolve_transaction_target(&fixture.placement, auth, role)
            })
            .unwrap_err();
        assert_eq!(
            err,
            TransactionPlacementError::WrongEntityKind {
                expected,
                found: auth.kind(),
            }
        );
        assert!(err.is_clean_refusal());
    }

    // Mismatched target path & non-canonical path checks.
    assert_eq!(
        queue_auth.require_scope(&fixture.placement, &other_queue),
        Err(TransactionPlacementError::TargetPathMismatch)
    );
    assert_eq!(
        queue_auth.require_matching_binding(topic_auth.binding()),
        Err(TransactionPlacementError::TargetPathMismatch)
    );
    for invalid in [
        EntityPath::new("orders/$management")?,
        EntityPath::new("orders/subscriptions")?,
        EntityPath::new("orders/subscriptions/a/subscriptions/b")?,
    ] {
        assert_eq!(
            TransactionTargetRole::QueueSend.validate_target_path(&invalid),
            Err(TransactionPlacementError::InvalidTargetPath)
        );
        assert_eq!(
            TransactionTargetRole::SubscriptionSettle.validate_target_path(&invalid),
            Err(TransactionPlacementError::InvalidTargetPath)
        );
        assert!(parse_canonical_subscription_path(&invalid).is_none());
    }
    Ok(())
}

fn stale_retirement_and_recreation_refuse_including_equal_sequence_and_lock_token<
    P: StoreProvider,
>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let gen1 = fixture.bind(&queue)?;
    fixture.apply(
        &queue,
        2,
        CommandKind::Send {
            message_id: "m1".into(),
            body: b"v1".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(delivery1)) = fixture.apply(
        &queue,
        3,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        },
    )?
    else {
        panic!("expected gen1 delivery");
    };
    let seq1 = delivery1.sequence;
    let tok1 = delivery1.lock.expect("lock").token;
    assert_eq!((seq1, tok1), (SequenceNumber::new(1), LockToken::new(1)));

    // Begin retirement and finish cleanup.
    fixture.retire_complete(&gen1, 4)?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &gen1)
        })
        .unwrap_err();
    assert_eq!(err, TransactionPlacementError::StaleAuthority);
    assert!(err.is_clean_refusal());

    // Recreate queue at the exact same path (generation 2). Switchyard retains
    // queue counters across retirement, so verify stale refusal on normal
    // recreation first, then also test a fixture where generation 2 holds a
    // numerically equal (sequence=1, lock_token=1) locked delivery.
    fixture.apply(
        &queue,
        6,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let gen2 = fixture.bind(&queue)?;
    assert_eq!(gen2.generation(), 2);
    fixture.apply(
        &queue,
        7,
        CommandKind::Send {
            message_id: "m2".into(),
            body: b"v2".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(delivery2)) = fixture.apply(
        &queue,
        8,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        },
    )?
    else {
        panic!("expected gen2 delivery");
    };
    assert_eq!(delivery2.sequence, SequenceNumber::new(2));
    assert_eq!(delivery2.lock.expect("lock").token, LockToken::new(2));

    // Old explicit binding never upgrades to the recreated incarnation.
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture.machine.resolve_transaction_target(
                &fixture.placement,
                &gen1,
                TransactionTargetRole::QueueSettle,
            )
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );
    assert_eq!(
        gen2.require_matching_binding(gen1.binding()),
        Err(TransactionPlacementError::StaleAuthority)
    );

    // Task-owned equal-sequence / equal-lock-token control: even if generation 2
    // holds a numerically identical (SequenceNumber(1), LockToken(1)) delivery,
    // generation 1's retained binding is still refused as stale before Clock/writes.
    let equal_control = Fixture::new(MemoryProvider::new())?;
    equal_control.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    equal_control.raw().apply(WriteBatch::default().put(
        keys::entity_metadata(&equal_control.namespace, &queue),
        raw_head(2, 0, false)?,
    ))?;
    let equal_gen2 = equal_control.bind(&queue)?;
    assert_eq!(equal_gen2.generation(), 2);
    equal_control.apply(
        &queue,
        2,
        CommandKind::Send {
            message_id: "eq-1".into(),
            body: b"equal-seq-token".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(equal_delivery)) = equal_control.apply(
        &queue,
        3,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        },
    )?
    else {
        panic!("expected equal control delivery");
    };
    assert_eq!(equal_delivery.sequence, seq1);
    assert_eq!(equal_delivery.lock.expect("lock").token, tok1);
    assert_eq!(
        equal_control.assert_read_only_no_clock(|| {
            equal_control.machine.resolve_transaction_target(
                &equal_control.placement,
                &gen1,
                TransactionTargetRole::QueueSettle,
            )
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );
    assert_eq!(
        equal_gen2.require_matching_binding(gen1.binding()),
        Err(TransactionPlacementError::StaleAuthority)
    );

    // Retire gen2 queue and recreate the same path as a Topic (gen3).
    fixture.retire_complete(&gen2, 9)?;
    fixture.apply(
        &queue,
        11,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    let topic_gen3 = fixture.bind(&queue)?;
    assert_eq!(topic_gen3.generation(), 3);
    assert_eq!(topic_gen3.kind(), EntityBindingKind::Topic);
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &gen2)
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );

    // Subscription retirement + recreation and parent topic retirement invalidate stale bindings.
    let sub_name = SubscriptionName::new("audit")?;
    fixture.apply(
        &queue,
        12,
        CommandKind::CreateSubscription {
            name: sub_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    let sub_path = queue.subscription(&sub_name)?;
    let sub_gen1 = fixture.bind(&sub_path)?;
    fixture.retire_complete(&sub_gen1, 13)?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &sub_gen1)
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );
    fixture.apply(
        &queue,
        15,
        CommandKind::CreateSubscription {
            name: sub_name,
            config: SubscriptionConfig::default(),
        },
    )?;
    let sub_gen2 = fixture.bind(&sub_path)?;
    assert_eq!(sub_gen2.generation(), 2);
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &sub_gen1)
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );

    // Retiring the topic retires both topic and live child subscription atomically.
    fixture.retire_complete(&topic_gen3, 16)?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_topic(&fixture.placement, &topic_gen3)
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &sub_gen2)
        }),
        Err(TransactionPlacementError::StaleAuthority)
    );
    Ok(())
}

fn shadow_aliases_and_unsupported_profiles_refuse_cleanly_without_writes_or_clock<
    P: StoreProvider,
>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    let session_queue = EntityPath::new("session-orders")?;
    let finite_queue = EntityPath::new("finite-orders")?;
    let v4_queue = EntityPath::new("v4-orders")?;
    let topic = EntityPath::new("events")?;
    let session_sub_name = SubscriptionName::new("grouped")?;

    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &session_queue,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply(
        &finite_queue,
        3,
        CommandKind::CreateQueue {
            config: QueueConfig {
                capacity: QueueCapacity::Finite {
                    max_size_bytes: 1024 * 1024,
                },
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply(
        &v4_queue,
        4,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        5,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        6,
        CommandKind::CreateSubscription {
            name: session_sub_name.clone(),
            config: SubscriptionConfig {
                requires_session: true,
                ..SubscriptionConfig::default()
            },
        },
    )?;
    let session_sub = topic.subscription(&session_sub_name)?;
    // Even if the session subscription has RuleFilter::False (nonmatching),
    // TopicPublish must still refuse the unsupported profile cleanly.
    fixture.apply(
        &session_sub,
        7,
        CommandKind::DeleteRule {
            name: RuleName::new("$Default")?,
        },
    )?;
    fixture.apply(
        &session_sub,
        8,
        CommandKind::CreateRule {
            name: RuleName::new("never")?,
            filter: RuleFilter::False,
        },
    )?;

    // Capture real DLQ shadow bindings via bind_entity and verify shadow alias refusal.
    let queue_dlq_auth = fixture.bind(&queue.dead_letter_queue()?)?;
    let sub_dlq_auth = fixture.bind(&session_sub.dead_letter_queue()?)?;
    assert!(queue_dlq_auth.is_shadow());
    assert!(sub_dlq_auth.is_shadow());
    for (auth, role) in [
        (&queue_dlq_auth, TransactionTargetRole::QueueSend),
        (&queue_dlq_auth, TransactionTargetRole::QueueSettle),
        (&queue_dlq_auth, TransactionTargetRole::TopicPublish),
        (&sub_dlq_auth, TransactionTargetRole::SubscriptionSettle),
    ] {
        let err = fixture
            .assert_zero_io(|| {
                fixture
                    .machine
                    .resolve_transaction_target(&fixture.placement, auth, role)
            })
            .unwrap_err();
        assert_eq!(err, TransactionPlacementError::ShadowAlias);
        assert!(err.is_clean_refusal());
    }

    // Healthy session queue, legacy V3 finite queue, session subscription, and
    // topic with a nonmatching session subscription all refuse cleanly as UnsupportedProfile.
    let session_q_auth = fixture.bind(&session_queue)?;
    let finite_q_auth = fixture.bind(&finite_queue)?;
    let session_sub_auth = fixture.bind(&session_sub)?;
    let topic_auth = fixture.bind(&topic)?;
    for (auth, role) in [
        (&session_q_auth, TransactionTargetRole::QueueSend),
        (&finite_q_auth, TransactionTargetRole::QueueSend),
        (&session_sub_auth, TransactionTargetRole::SubscriptionSettle),
        (&topic_auth, TransactionTargetRole::TopicPublish),
    ] {
        let err = fixture
            .assert_read_only_no_clock(|| {
                fixture
                    .machine
                    .resolve_transaction_target(&fixture.placement, auth, role)
            })
            .unwrap_err();
        assert_eq!(err, TransactionPlacementError::UnsupportedProfile);
        assert!(err.is_clean_refusal());
    }

    // Seed a healthy V4 capacity-owned finite queue and verify clean UnsupportedProfile.
    let v4_auth = fixture.bind(&v4_queue)?;
    let owner = CapacityOwner::new(fixture.namespace.clone(), v4_queue.clone(), 1)?;
    let v4_config = QueueConfig {
        capacity: QueueCapacity::Finite {
            max_size_bytes: 1024 * 1024,
        },
        ..QueueConfig::default()
    };
    let v4_shadow = QueueConfig {
        max_delivery_count: u32::MAX,
        default_time_to_live_millis: None,
        requires_session: false,
        requires_duplicate_detection: false,
        dead_lettering_on_message_expiration: true,
        capacity: QueueCapacity::NonFinite,
        ..v4_config
    };
    fixture.raw().apply(
        WriteBatch::default()
            .put(
                keys::queue_config(&fixture.namespace, owner.parent()),
                capacity_fence::encode_profile(&owner, owner.parent(), &v4_config)?,
            )
            .put(
                keys::queue_config(&fixture.namespace, owner.shadow()),
                capacity_fence::encode_profile(&owner, owner.shadow(), &v4_shadow)?,
            )
            .put(
                usage(&owner),
                usage_codec::encode(&owner, RetainedUsage::new(1, 0, 0, 0)?)?,
            ),
    )?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &v4_auth)
        })
        .unwrap_err();
    assert_eq!(err, TransactionPlacementError::UnsupportedProfile);
    assert!(err.is_clean_refusal());

    // Dropping the V4 usage row turns healthy V4 refusal into an infrastructure fault.
    fixture
        .raw()
        .apply(WriteBatch::default().delete(usage(&owner)))?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &v4_auth)
        })
        .unwrap_err();
    assert_eq!(
        err,
        TransactionPlacementError::Fault(BrokerError::CapacityUsageMissing)
    );
    assert!(err.is_infrastructure_fault());
    Ok(())
}

#[derive(Serialize)]
struct RawOwnerHead {
    generation: u64,
    kind: u8,
    retired: bool,
}

fn raw_head(generation: u64, kind: u8, retired: bool) -> TestResult<Value> {
    Ok(codec::encode(&RawOwnerHead {
        generation,
        kind,
        retired,
    })?)
}

fn missing_or_foreign_parent_member_profile_and_corrupt_metadata_are_infrastructure_faults<
    P: StoreProvider,
>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    let topic = EntityPath::new("events")?;
    let alpha_name = SubscriptionName::new("alpha")?;
    let beta_name = SubscriptionName::new("beta")?;

    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name: alpha_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        4,
        CommandKind::CreateSubscription {
            name: beta_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    let alpha = topic.subscription(&alpha_name)?;
    let beta = topic.subscription(&beta_name)?;
    // Make beta nonmatching to prove corrupt nonmatching destinations are never pruned.
    fixture.apply(
        &beta,
        5,
        CommandKind::DeleteRule {
            name: RuleName::new("$Default")?,
        },
    )?;
    fixture.apply(
        &beta,
        6,
        CommandKind::CreateRule {
            name: RuleName::new("never")?,
            filter: RuleFilter::False,
        },
    )?;

    let queue_auth = fixture.bind(&queue)?;
    let topic_auth = fixture.bind(&topic)?;
    let alpha_auth = fixture.bind(&alpha)?;
    let ns = &fixture.namespace;

    // 1. Stray shadow owner head on queue -> Fault(EntityMetadataCorrupt).
    let q_shadow_head_key = keys::entity_metadata(ns, &queue.dead_letter_queue()?);
    fixture
        .raw()
        .apply(WriteBatch::default().put(q_shadow_head_key.clone(), raw_head(1, 0, false)?))?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &queue_auth)
        })
        .unwrap_err();
    assert_eq!(
        err,
        TransactionPlacementError::Fault(BrokerError::EntityMetadataCorrupt)
    );
    assert!(err.is_infrastructure_fault());
    fixture
        .raw()
        .apply(WriteBatch::default().delete(q_shadow_head_key))?;

    // 2. Drifted queue DLQ shadow profile -> Fault(EntityMetadataCorrupt).
    let q_shadow_key = keys::queue_config(ns, &queue.dead_letter_queue()?);
    let saved_q_shadow = fixture.raw().get(&q_shadow_key)?.expect("shadow");
    let drifted = QueueConfig {
        max_message_bytes: 128,
        ..QueueConfig::default()
    };
    fixture
        .raw()
        .apply(WriteBatch::default().put(q_shadow_key.clone(), codec::queue::encode(&drifted)?))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &queue_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::EntityMetadataCorrupt
        ))
    );
    fixture
        .raw()
        .apply(WriteBatch::default().put(q_shadow_key, saved_q_shadow))?;

    // 3. Stray topic_subscription under queue -> Fault(EntityMetadataCorrupt).
    let stray_member_key = keys::topic_subscription(ns, &queue, &alpha_name);
    fixture.raw().apply(WriteBatch::default().put(
        stray_member_key.clone(),
        codec::membership::encode(&queue.subscription(&alpha_name)?, true)?,
    ))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_queue(&fixture.placement, &queue_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::EntityMetadataCorrupt
        ))
    );
    fixture
        .raw()
        .apply(WriteBatch::default().delete(stray_member_key))?;

    // 4. Missing parent topic_config with live child -> Fault(TopicTopologyCorrupt).
    let topic_key = keys::topic_config(ns, &topic);
    let saved_topic = fixture.raw().get(&topic_key)?.expect("topic config");
    fixture
        .raw()
        .apply(WriteBatch::default().delete(topic_key.clone()))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::TopicTopologyCorrupt
        ))
    );
    fixture
        .raw()
        .apply(WriteBatch::default().put(topic_key, saved_topic))?;

    // 5. Missing canonical membership row -> Fault(TopicTopologyCorrupt).
    let alpha_member_key = keys::topic_subscription(ns, &topic, &alpha_name);
    let saved_alpha_member = fixture.raw().get(&alpha_member_key)?.expect("member");
    fixture
        .raw()
        .apply(WriteBatch::default().delete(alpha_member_key.clone()))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::TopicTopologyCorrupt
        ))
    );

    // 6. Foreign membership record naming beta under alpha's key -> Fault on BOTH sub and topic.
    fixture.raw().apply(WriteBatch::default().put(
        alpha_member_key.clone(),
        codec::membership::encode(&beta, true)?,
    ))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::TopicTopologyCorrupt
        ))
    );
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_topic(&fixture.placement, &topic_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::TopicTopologyCorrupt
        ))
    );
    fixture
        .raw()
        .apply(WriteBatch::default().put(alpha_member_key, saved_alpha_member))?;

    // 7. Nonmatching subscription (beta) with corrupt rule -> TopicPublish refuses with Fault (no pruning).
    let beta_rule_key = keys::subscription_rule(ns, &beta, &RuleName::new("never")?);
    let saved_beta_rule = fixture.raw().get(&beta_rule_key)?.expect("rule");
    fixture
        .raw()
        .apply(WriteBatch::default().put(beta_rule_key.clone(), vec![0xFF]))?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_topic(&fixture.placement, &topic_auth)
        })
        .unwrap_err();
    assert!(err.is_infrastructure_fault(), "expected fault, got {err:?}");
    fixture
        .raw()
        .apply(WriteBatch::default().put(beta_rule_key, saved_beta_rule))?;

    // 8. Nonmatching subscription (beta) with missing DLQ shadow -> Fault, even if an earlier
    // subscription (a-session) has UnsupportedProfile (corruption must not be masked).
    let early_session_name = SubscriptionName::new("a-session")?;
    fixture.apply(
        &topic,
        7,
        CommandKind::CreateSubscription {
            name: early_session_name,
            config: SubscriptionConfig {
                requires_session: true,
                ..SubscriptionConfig::default()
            },
        },
    )?;
    // Healthy session subscription produces clean UnsupportedProfile before corruption.
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_topic(&fixture.placement, &topic_auth)
        }),
        Err(TransactionPlacementError::UnsupportedProfile)
    );
    let beta_shadow_key = keys::queue_config(ns, &beta.dead_letter_queue()?);
    let saved_beta_shadow = fixture.raw().get(&beta_shadow_key)?.expect("beta shadow");
    fixture
        .raw()
        .apply(WriteBatch::default().delete(beta_shadow_key.clone()))?;
    let err = fixture
        .assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_topic(&fixture.placement, &topic_auth)
        })
        .unwrap_err();
    assert_eq!(
        err,
        TransactionPlacementError::Fault(BrokerError::TopicTopologyCorrupt)
    );
    assert!(err.is_infrastructure_fault());
    fixture
        .raw()
        .apply(WriteBatch::default().put(beta_shadow_key, saved_beta_shadow))?;

    // 9. Dangling subscription (missing backing queue) -> Fault(DanglingSubscription).
    let alpha_backing_key = keys::queue_config(ns, &alpha);
    let saved_alpha_backing = fixture.raw().get(&alpha_backing_key)?.expect("backing");
    fixture
        .raw()
        .apply(WriteBatch::default().delete(alpha_backing_key.clone()))?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture
                .machine
                .resolve_transaction_subscription(&fixture.placement, &alpha_auth)
        }),
        Err(TransactionPlacementError::Fault(
            BrokerError::DanglingSubscription {
                entity: alpha.clone()
            }
        ))
    );
    fixture
        .raw()
        .apply(WriteBatch::default().put(alpha_backing_key, saved_alpha_backing))?;

    // 10. Storage I/O fault propagates as Fault(BrokerError::Storage(_)).
    fixture
        .machine
        .store()
        .fail_reads
        .store(true, Ordering::SeqCst);
    let err = fixture
        .machine
        .resolve_transaction_queue(&fixture.placement, &queue_auth)
        .unwrap_err();
    assert!(matches!(
        err,
        TransactionPlacementError::Fault(BrokerError::Storage(_))
    ));
    assert!(err.is_infrastructure_fault());
    fixture
        .machine
        .store()
        .fail_reads
        .store(false, Ordering::SeqCst);
    Ok(())
}

fn maximum_composite_paths_and_frozen_binding_bytes_remain_unchanged<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let fixture =
        Fixture::with_placement(provider, &"n".repeat(MAX_NAMESPACE_NAME_BYTES), [0xAB; 32])?;
    let queue = EntityPath::new("q".repeat(MAX_ENTITY_PATH_BYTES))?;
    let topic = EntityPath::new("t".repeat(MAX_ENTITY_PATH_BYTES))?;
    let sub_name = SubscriptionName::new("s".repeat(MAX_SUBSCRIPTION_NAME_CHARACTERS))?;
    let sub = topic.subscription(&sub_name)?;

    fixture.apply(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name: sub_name,
            config: SubscriptionConfig::default(),
        },
    )?;

    let q_auth = fixture.bind(&queue)?;
    let t_auth = fixture.bind(&topic)?;
    let s_auth = fixture.bind(&sub)?;

    let fixture = fixture.reopen()?;
    assert!(
        fixture
            .assert_read_only_no_clock(|| {
                fixture
                    .machine
                    .resolve_transaction_queue(&fixture.placement, &q_auth)
            })
            .is_ok()
    );
    assert!(
        fixture
            .assert_read_only_no_clock(|| {
                fixture
                    .machine
                    .resolve_transaction_topic(&fixture.placement, &t_auth)
            })
            .is_ok()
    );
    assert!(
        fixture
            .assert_read_only_no_clock(|| {
                fixture
                    .machine
                    .resolve_transaction_subscription(&fixture.placement, &s_auth)
            })
            .is_ok()
    );

    // Independently verify frozen SWDP V1 bound proposal and legacy command bytes
    // are completely unchanged by PlacementBoundAuthority.
    let small_fixture = Fixture::new(MemoryProvider::new())?;
    let orders = EntityPath::new("orders")?;
    small_fixture.apply(
        &orders,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let binding = small_fixture
        .machine
        .bind_entity(&small_fixture.namespace, &orders)?;
    let authority = small_fixture.placement.bind_authority(binding.clone())?;
    let cmd = Command::new(
        small_fixture.namespace.clone(),
        orders.clone(),
        time(42),
        CommandKind::Complete {
            sequence: SequenceNumber::new(1),
            lock_token: LockToken::new(1),
        },
    );
    let golden_command = [
        1, 6, b't', b'e', b'n', b'a', b'n', b't', 6, b'o', b'r', b'd', b'e', b'r', b's', 42, 11, 1,
        1,
    ];
    assert_eq!(codec::encode(&cmd)?, golden_command);
    let direct_bytes = DurableProposal::bound(BoundCommand::new(binding, cmd.clone()))?.encode()?;
    let via_authority_bytes =
        DurableProposal::bound(BoundCommand::new(authority.into_binding(), cmd))?.encode()?;
    assert_eq!(via_authority_bytes, direct_bytes);
    assert_eq!(&via_authority_bytes[..8], b"SWDP\0\0\0\x01");
    Ok(())
}

macro_rules! for_each_backend {
    ($($case:ident,)+) => {
        mod memory {
            $(#[test] fn $case() -> super::TestResult {
                super::$case(::testkit::MemoryProvider::new())
            })+
        }
        mod durable {
            $(#[test] fn $case() -> super::TestResult {
                super::$case(::testkit::DurableProvider::temporary()?)
            })+
        }
    };
}

for_each_backend! {
    canonical_positive_resolution_and_topic_inheritance_without_clock_or_writes,
    cross_namespace_cross_group_and_wrong_kind_or_path_refuse_without_io_or_clock,
    stale_retirement_and_recreation_refuse_including_equal_sequence_and_lock_token,
    shadow_aliases_and_unsupported_profiles_refuse_cleanly_without_writes_or_clock,
    missing_or_foreign_parent_member_profile_and_corrupt_metadata_are_infrastructure_faults,
    maximum_composite_paths_and_frozen_binding_bytes_remain_unchanged,
}
