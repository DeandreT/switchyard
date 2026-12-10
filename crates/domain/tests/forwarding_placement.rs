//! Forwarding placement, retained authority, source/destination quota
//! ownership, acknowledged-destination completion, and cross-placement atomic
//! refusal tests on both storage backends (#40 / #513).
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
    BoundCommand, BrokerError, CONTENT_LIMITS, Command, CommandKind, CommandOutcome,
    DestinationAcknowledgement, DestinationChargeRule, DestinationCommitEffect,
    DestinationCommitProof, DestinationDeliveryOutcome, DestinationDeliveryStatus,
    DestinationQuotaCharge, DestinationRetryableRefusal, DestinationTerminalRefusal,
    DuplicateDeliveryQuotaRule, EntityBindingKind, EntityPath, ForwardingAtomicityRequirement,
    ForwardingCompletionError, ForwardingDeliveryGuarantee, ForwardingDestinationRole,
    ForwardingOperationId, ForwardingPlacementError, ForwardingQuotaAccount, ForwardingQuotaError,
    ForwardingRequest, ForwardingSide, ForwardingSourceRole, ForwardingTopology,
    GroupTransactionBuildError, MAX_FORWARDING_HOPS, NamespaceName, PlacementBoundAuthority,
    PlacementGroupTransaction, PlacementTransactionOperation, QueueCapacity, QueueConfig,
    RuleFilter, RuleName, SequenceNumber, SourceCompletionDecision, SourceOutboxChargeRule,
    SourceOutboxReleaseRule, SqlRuleAction, SqlRuleFilter, StateMachine, SubscriptionConfig,
    SubscriptionName, Timestamp, TopicConfig, TransactionPlacement, TransactionPlacementError,
    capacity_fence, check_forwarding_hop_count, keys, plan_cross_placement_forwarding,
    reject_forwarding_in_atomic_transaction_amqp, require_same_placement_atomic_scope,
    retained_accounting::{CapacityOwner, RetainedUsage, keys::usage, usage_codec},
};
use message_content::{
    AnnotationKey, Binary, Body, Content, Field, MessageId, Properties, Symbol, Text, Value, Width,
    encode_content,
};
use storage::{Key, StateStore, StorageError, StoreSnapshot, Value as StoreValue, WriteBatch};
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
    fn get(&self, key: &[u8]) -> Result<Option<StoreValue>, StorageError> {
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
    ) -> Result<Vec<(Key, StoreValue)>, StorageError> {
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
        assert_eq!(trace.applies, 0, "forwarding planning must not write");
        assert!(
            !trace.gets.contains(&keys::clock()),
            "forwarding planning must not observe Clock"
        );
        assert_eq!(self.raw().snapshot().expect("snapshot"), before);
        output
    }

    fn assert_zero_io<T>(&self, action: impl FnOnce() -> T) -> T {
        let output = self.assert_read_only_no_clock(action);
        let trace = self.trace();
        assert!(trace.gets.is_empty(), "expected zero gets: {trace:?}");
        assert_eq!(trace.scans, 0, "expected zero scans: {trace:?}");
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

fn text(value: &str) -> Text {
    Text {
        text: value.into(),
        width: Width::One,
    }
}

fn amqp_bytes(annotation: Option<(&str, &str)>) -> Vec<u8> {
    let message_annotations = annotation.map(|(key, val)| {
        vec![(
            AnnotationKey::Symbol(Symbol {
                text: key.into(),
                width: Width::One,
            }),
            Value::String(text(val)),
        )]
    });
    let content = Content {
        message_annotations,
        properties: Some(Properties {
            message_id: Field::Value(MessageId::String(text("fwd-msg-1"))),
            ..Default::default()
        }),
        body: Body::Data(vec![Binary {
            bytes: b"payload".to_vec(),
            width: Width::One,
        }]),
        ..Default::default()
    };
    encode_content(&content, CONTENT_LIMITS).expect("encode amqp")
}

fn supported_same_placement_forwarding_and_reopen_without_clock_or_writes<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let src_queue = EntityPath::new("intake")?;
    let dst_queue = EntityPath::new("downstream")?;
    let src_topic = EntityPath::new("events-in")?;
    let dst_topic = EntityPath::new("events-out")?;
    let sub_name = SubscriptionName::new("relay")?;
    let dst_sub_a = SubscriptionName::new("alpha")?;
    let dst_sub_b = SubscriptionName::new("beta")?;

    fixture.apply(
        &src_queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 8_192,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply(
        &dst_queue,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 4_096,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply(
        &src_topic,
        3,
        CommandKind::CreateTopic {
            config: TopicConfig {
                max_message_bytes: 12_288,
                ..TopicConfig::default()
            },
        },
    )?;
    fixture.apply(
        &src_topic,
        4,
        CommandKind::CreateSubscription {
            name: sub_name.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    fixture.apply(
        &dst_topic,
        5,
        CommandKind::CreateTopic {
            config: TopicConfig {
                max_message_bytes: 6_144,
                ..TopicConfig::default()
            },
        },
    )?;
    fixture.apply(
        &dst_topic,
        6,
        CommandKind::CreateSubscription {
            name: dst_sub_a.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    fixture.apply(
        &dst_topic,
        7,
        CommandKind::CreateSubscription {
            name: dst_sub_b.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    let dst_sub_b_path = dst_topic.subscription(&dst_sub_b)?;
    fixture.apply(
        &dst_sub_b_path,
        8,
        CommandKind::CreateRuleWithAction {
            name: RuleName::new("enrich")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("priority > 2")),
            action: SqlRuleAction::new("SET routed = 'ok'"),
        },
    )?;

    let src_sub = src_topic.subscription(&sub_name)?;
    let src_q_auth = fixture.bind(&src_queue)?;
    let dst_q_auth = fixture.bind(&dst_queue)?;
    let src_t_auth = fixture.bind(&src_topic)?;
    let dst_t_auth = fixture.bind(&dst_topic)?;
    let src_s_auth = fixture.bind(&src_sub)?;

    let fixture = fixture.reopen()?;

    // 1. Queue -> Queue
    let q_to_q = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                src_q_auth.clone(),
                ForwardingDestinationRole::Queue,
                dst_q_auth.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert_eq!(q_to_q.topology(), ForwardingTopology::SamePlacement);
    assert_eq!(
        q_to_q.guarantee(),
        ForwardingDeliveryGuarantee::AtLeastOnceIdempotent
    );
    assert!(!q_to_q.can_plan_as_atomic_transaction());
    assert_eq!(
        q_to_q.require_atomic_transaction_eligibility(),
        Err(ForwardingPlacementError::ForwardingAtomicityUnsupported)
    );
    assert_eq!(
        q_to_q.quota().source().admitted_by(),
        ForwardingSide::Source
    );
    assert!(!q_to_q.quota().source().charges_destination_quota());
    assert!(!q_to_q.quota().source().reserves_destination_capacity());
    assert_eq!(
        q_to_q.quota().source().charge_rule(),
        SourceOutboxChargeRule::AtomicWithSourceCommit
    );
    assert_eq!(
        q_to_q.quota().source().release_rule(),
        SourceOutboxReleaseRule::OnlyAfterVerifiedDestinationAcknowledgement
    );
    assert_eq!(
        q_to_q.quota().destination().admitted_by(),
        ForwardingSide::Destination
    );
    assert!(!q_to_q.quota().destination().charges_source_quota());
    assert_eq!(
        q_to_q.quota().destination().charge_rule(),
        DestinationChargeRule::AtFirstDestinationCommitOnly
    );
    assert_eq!(
        q_to_q.quota().destination().duplicate_rule(),
        DuplicateDeliveryQuotaRule::ZeroSecondEffectAndZeroSecondCharge
    );
    assert_eq!(q_to_q.quota().source().max_message_bytes(), 8_192);
    assert_eq!(q_to_q.quota().destination().max_message_bytes(), 4_096);
    assert_eq!(q_to_q.quota().effective_max_message_bytes(), 4_096);
    assert!(q_to_q.quota().has_asymmetric_message_size_limits());

    // 2. QueueDeadLetter -> Topic (binds to parent queue, exposes inherited shadow)
    let dlq_to_t = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::QueueDeadLetter,
                src_q_auth.clone(),
                ForwardingDestinationRole::Topic,
                dst_t_auth.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert!(dlq_to_t.source().role().is_dead_letter_origin());
    assert_eq!(
        dlq_to_t
            .source()
            .dead_letter_shadow()
            .expect("inherited shadow")
            .shadow_path(),
        &src_queue.dead_letter_queue()?
    );
    assert_eq!(dlq_to_t.destination().subscription_count(), Some(2));
    assert_eq!(dlq_to_t.quota().destination().subscription_count(), Some(2));

    // 3. Subscription -> Queue & SubscriptionDeadLetter -> Topic
    let sub_to_q = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Subscription,
                src_s_auth.clone(),
                ForwardingDestinationRole::Queue,
                dst_q_auth.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert_eq!(sub_to_q.source().parent_topic(), Some(&src_t_auth));
    assert_eq!(
        sub_to_q.quota().source().owner().parent_topic(),
        Some(&src_t_auth)
    );
    assert_eq!(sub_to_q.quota().source().max_message_bytes(), 12_288);

    let sub_dlq_to_t = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::SubscriptionDeadLetter,
                src_s_auth,
                ForwardingDestinationRole::Topic,
                dst_t_auth.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert!(sub_dlq_to_t.source().role().is_dead_letter_origin());
    assert_eq!(
        sub_dlq_to_t
            .source()
            .dead_letter_shadow()
            .expect("inherited sub shadow")
            .shadow_path(),
        &src_sub.dead_letter_queue()?
    );

    // 4. TopicTransfer -> Queue and TopicTransfer -> Topic
    let topic_to_q = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::TopicTransfer,
                src_t_auth.clone(),
                ForwardingDestinationRole::Queue,
                dst_q_auth,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert!(topic_to_q.source().dead_letter_shadow().is_none());

    let topic_to_topic = fixture.assert_read_only_no_clock(|| {
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::TopicTransfer,
                src_t_auth,
                ForwardingDestinationRole::Topic,
                dst_t_auth,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
    })?;
    assert_eq!(topic_to_topic.destination().subscription_count(), Some(2));
    Ok(())
}

fn supported_cross_placement_forwarding_across_two_distinct_groups<P: StoreProvider>(
    source_provider: P,
    dest_provider: P,
) -> TestResult {
    let source = Fixture::with_placement(source_provider, "tenant", [0x11; 32])?;
    let dest = Fixture::with_placement(dest_provider, "tenant", [0x22; 32])?;

    let shared_name = EntityPath::new("orders")?;
    let src_topic = EntityPath::new("events")?;
    let sub_name = SubscriptionName::new("bridge")?;
    let src_sub = src_topic.subscription(&sub_name)?;
    let dst_topic = EntityPath::new("events-sink")?;

    source.apply(
        &shared_name,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 16_384,
                ..QueueConfig::default()
            },
        },
    )?;
    source.apply(
        &src_topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig {
                max_message_bytes: 16_384,
                ..TopicConfig::default()
            },
        },
    )?;
    source.apply(
        &src_topic,
        3,
        CommandKind::CreateSubscription {
            name: sub_name,
            config: SubscriptionConfig::default(),
        },
    )?;

    dest.apply(
        &shared_name,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 4_096,
                ..QueueConfig::default()
            },
        },
    )?;
    dest.apply(
        &dst_topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig {
                max_message_bytes: 8_192,
                ..TopicConfig::default()
            },
        },
    )?;
    dest.apply(
        &dst_topic,
        3,
        CommandKind::CreateSubscription {
            name: SubscriptionName::new("consumer")?,
            config: SubscriptionConfig::default(),
        },
    )?;

    let src_q_auth = source.bind(&shared_name)?;
    let src_sub_auth = source.bind(&src_sub)?;
    let src_t_auth = source.bind(&src_topic)?;
    let dst_q_auth = dest.bind(&shared_name)?;
    let dst_t_auth = dest.bind(&dst_topic)?;

    let source = source.reopen()?;
    let dest = dest.reopen()?;

    // Even when both placement groups contain an entity spelled "orders", they
    // have distinct immutable placement fingerprints and are NOT a self-loop.
    let q_to_q = source.assert_read_only_no_clock(|| {
        dest.assert_read_only_no_clock(|| {
            plan_cross_placement_forwarding(
                &source.machine,
                &source.placement,
                &dest.machine,
                &dest.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    src_q_auth.clone(),
                    ForwardingDestinationRole::Queue,
                    dst_q_auth.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        })
    })?;
    assert_eq!(q_to_q.topology(), ForwardingTopology::CrossPlacement);
    assert_eq!(
        q_to_q.guarantee(),
        ForwardingDeliveryGuarantee::AtLeastOnceIdempotent
    );
    assert!(!q_to_q.can_plan_as_atomic_transaction());
    assert_eq!(
        q_to_q.require_atomic_transaction_eligibility(),
        Err(ForwardingPlacementError::CrossPlacementAtomicityUnsupported)
    );
    assert_eq!(q_to_q.source().placement(), &source.placement);
    assert_eq!(q_to_q.destination().placement(), &dest.placement);

    // Subscription (group 1) -> Topic (group 2)
    let sub_to_topic = source.assert_read_only_no_clock(|| {
        dest.assert_read_only_no_clock(|| {
            plan_cross_placement_forwarding(
                &source.machine,
                &source.placement,
                &dest.machine,
                &dest.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Subscription,
                    src_sub_auth,
                    ForwardingDestinationRole::Topic,
                    dst_t_auth.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        })
    })?;
    assert_eq!(sub_to_topic.topology(), ForwardingTopology::CrossPlacement);
    assert_eq!(sub_to_topic.source().parent_topic(), Some(&src_t_auth));
    assert_eq!(sub_to_topic.destination().subscription_count(), Some(1));

    // QueueDeadLetter (group 1) -> Topic (group 2) and TopicTransfer (group 1) -> Queue (group 2)
    let dlq_to_topic = plan_cross_placement_forwarding(
        &source.machine,
        &source.placement,
        &dest.machine,
        &dest.placement,
        &ForwardingRequest::new(
            ForwardingSourceRole::QueueDeadLetter,
            src_q_auth,
            ForwardingDestinationRole::Topic,
            dst_t_auth,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
    )?;
    assert_eq!(dlq_to_topic.topology(), ForwardingTopology::CrossPlacement);

    let transfer_to_queue = plan_cross_placement_forwarding(
        &source.machine,
        &source.placement,
        &dest.machine,
        &dest.placement,
        &ForwardingRequest::new(
            ForwardingSourceRole::TopicTransfer,
            src_t_auth,
            ForwardingDestinationRole::Queue,
            dst_q_auth,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
    )?;
    assert_eq!(
        transfer_to_queue.topology(),
        ForwardingTopology::CrossPlacement
    );
    Ok(())
}

fn source_and_destination_admission_quota_ownership_and_acknowledged_completion<
    P: StoreProvider,
>(
    source_provider: P,
    dest_provider: P,
) -> TestResult {
    let source = Fixture::with_placement(source_provider, "tenant", [0x11; 32])?;
    let dest = Fixture::with_placement(dest_provider, "tenant", [0x22; 32])?;
    let src_q = EntityPath::new("src")?;
    let dst_q = EntityPath::new("dst")?;
    let dst_t = EntityPath::new("dst-topic")?;

    source.apply(
        &src_q,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 8_192,
                ..QueueConfig::default()
            },
        },
    )?;
    dest.apply(
        &dst_q,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 4_096,
                ..QueueConfig::default()
            },
        },
    )?;
    dest.apply(
        &dst_t,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;

    let src_auth = source.bind(&src_q)?;
    let dst_auth = dest.bind(&dst_q)?;
    let dst_topic_auth = dest.bind(&dst_t)?;

    let plan = plan_cross_placement_forwarding(
        &source.machine,
        &source.placement,
        &dest.machine,
        &dest.placement,
        &ForwardingRequest::new(
            ForwardingSourceRole::Queue,
            src_auth.clone(),
            ForwardingDestinationRole::Queue,
            dst_auth.clone(),
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
    )?;

    let op_id = plan.operation_id(SequenceNumber::new(1))?;
    let op_id_2 = plan.operation_id(SequenceNumber::new(2))?;
    let op_id_3 = plan.operation_id(SequenceNumber::new(3))?;

    assert_eq!(
        ForwardingQuotaAccount::new(plan.quota().source().owner().clone(), Some(0)),
        Err(ForwardingQuotaError::InvalidZeroLimit)
    );
    let src_acct = ForwardingQuotaAccount::new(plan.quota().source().owner().clone(), Some(1_024))?;
    let dst_acct =
        ForwardingQuotaAccount::new(plan.quota().destination().owner().clone(), Some(1_024))?;

    // Cross-side billing is impossible.
    assert_eq!(
        dst_acct.admit_source_outbox(&plan, &op_id, 512, 256),
        Err(ForwardingQuotaError::WrongSide {
            expected: ForwardingSide::Source,
            found: ForwardingSide::Destination,
        })
    );
    assert_eq!(
        src_acct.admit_destination_delivery(&plan, &op_id, 512, 256),
        Err(ForwardingQuotaError::WrongSide {
            expected: ForwardingSide::Destination,
            found: ForwardingSide::Source,
        })
    );

    // Refused source admission leaves zero partial charge.
    assert_eq!(
        src_acct.admit_source_outbox(&plan, &op_id, 8_193, 256),
        Err(ForwardingQuotaError::MessageTooLarge {
            side: ForwardingSide::Source,
            message_bytes: 8_193,
            max_message_bytes: 8_192,
        })
    );
    assert_eq!(
        src_acct.admit_source_outbox(&plan, &op_id, 512, 0),
        Err(ForwardingQuotaError::ZeroCharge)
    );
    assert_eq!(
        src_acct.admit_source_outbox(&plan, &op_id, 512, 1_025),
        Err(ForwardingQuotaError::QuotaExceeded {
            side: ForwardingSide::Source,
            committed: 0,
            additional: 1_025,
            limit: 1_024,
        })
    );
    assert_eq!(src_acct.committed_bytes(), 0);
    assert_eq!(src_acct.active_obligations(), 0);

    // Source commits TWO concurrent obligations: op 1 (600B) and op 2 (424B = 1024B total).
    // Op 1 carries a 6 KiB payload (valid at source <= 8 KiB, too large at dest > 4 KiB).
    let src_after_op1 = src_acct.admit_source_outbox(&plan, &op_id, 6_000, 600)?;
    assert_eq!(
        src_after_op1.admit_source_outbox(&plan, &op_id, 512, 100),
        Err(ForwardingQuotaError::DuplicateSourceObligation {
            sequence: SequenceNumber::new(1),
        })
    );
    let src_two_open = src_after_op1.admit_source_outbox(&plan, &op_id_2, 512, 424)?;
    assert_eq!(src_two_open.committed_bytes(), 1_024);
    assert_eq!(src_two_open.active_obligations(), 2);
    assert_eq!(
        src_two_open.pending_source_charge(SequenceNumber::new(1)),
        Some(600)
    );
    assert_eq!(
        src_two_open.pending_source_charge(SequenceNumber::new(2)),
        Some(424)
    );
    assert_eq!(dst_acct.committed_bytes(), 0);

    // Destination independently rejects oversized message and over-limit quota with zero charge.
    assert_eq!(
        dst_acct.admit_destination_delivery(&plan, &op_id, 6_000, 512),
        Err(ForwardingQuotaError::MessageTooLarge {
            side: ForwardingSide::Destination,
            message_bytes: 6_000,
            max_message_bytes: 4_096,
        })
    );
    assert_eq!(
        dst_acct.admit_destination_delivery(&plan, &op_id, 512, 1_025),
        Err(ForwardingQuotaError::QuotaExceeded {
            side: ForwardingSide::Destination,
            committed: 0,
            additional: 1_025,
            limit: 1_024,
        })
    );
    assert_eq!(dst_acct.committed_bytes(), 0);

    // Non-acknowledgement outcomes MUST retain source custody and quota.
    for non_completing in [
        DestinationDeliveryOutcome::MissingAcknowledgement,
        DestinationDeliveryOutcome::Ambiguous,
        DestinationDeliveryOutcome::RetryableRefusal(
            DestinationRetryableRefusal::DestinationUnavailable,
        ),
        DestinationDeliveryOutcome::RetryableRefusal(
            DestinationRetryableRefusal::DestinationQuotaExceeded,
        ),
        DestinationDeliveryOutcome::RetryableRefusal(
            DestinationRetryableRefusal::DeadlineExpiredBeforeAdmission,
        ),
    ] {
        let decision = plan.evaluate_source_completion(&op_id, &non_completing)?;
        assert_eq!(decision, SourceCompletionDecision::RetainPendingForRetry);
        // Retryable / ambiguous outcomes CANNOT reclaim source quota via terminal disposition.
        assert_eq!(
            src_two_open.reclaim_source_outbox_for_terminal_disposition(&op_id, &decision),
            Err(ForwardingQuotaError::InvalidTerminalReclamation)
        );
    }
    for terminal in [
        DestinationTerminalRefusal::StaleDestinationAuthority,
        DestinationTerminalRefusal::MessageTooLargeForDestination,
        DestinationTerminalRefusal::UnsupportedDestinationProfile,
    ] {
        let decision = plan.evaluate_source_completion(
            &op_id,
            &DestinationDeliveryOutcome::TerminalRefusal(terminal),
        )?;
        assert_eq!(
            decision,
            SourceCompletionDecision::RetainForTerminalDisposition(terminal)
        );
        // Explicit source-side terminal disposition reclaims ONLY op 1's 600B charge,
        // leaving op 2's 424B obligation intact and refusing a second reclamation.
        let reclaimed =
            src_two_open.reclaim_source_outbox_for_terminal_disposition(&op_id, &decision)?;
        assert_eq!(reclaimed.committed_bytes(), 424);
        assert_eq!(reclaimed.active_obligations(), 1);
        assert_eq!(
            reclaimed.reclaim_source_outbox_for_terminal_disposition(&op_id, &decision),
            Err(ForwardingQuotaError::ObligationNotPending {
                sequence: SequenceNumber::new(1),
            })
        );
    }

    // Destination commits first delivery for op 1 up to full limit, then idempotent duplicate
    // presentation of op 1 creates ZERO second effect and ZERO second charge even at 100% quota,
    // while a distinct op 3 is refused at full limit.
    let (dst_full, status1, charge1) =
        dst_acct.admit_destination_delivery(&plan, &op_id, 512, 1_024)?;
    assert_eq!(status1, DestinationDeliveryStatus::FirstCommit);
    assert_eq!(
        charge1,
        DestinationQuotaCharge::ChargedOnce { bytes: 1_024 }
    );
    assert_eq!(dst_full.committed_bytes(), 1_024);
    assert_eq!(dst_full.active_obligations(), 1);
    assert!(dst_full.has_committed_destination_operation(&op_id));
    assert!(!dst_full.has_committed_destination_operation(&op_id_3));

    assert_eq!(
        dst_full.admit_destination_delivery(&plan, &op_id_3, 512, 1),
        Err(ForwardingQuotaError::QuotaExceeded {
            side: ForwardingSide::Destination,
            committed: 1_024,
            additional: 1,
            limit: 1_024,
        })
    );
    let (dst_retry, status2, charge2) =
        dst_full.admit_destination_delivery(&plan, &op_id, 512, 1_024)?;
    assert_eq!(
        status2,
        DestinationDeliveryStatus::DuplicateAlreadyCommitted
    );
    assert_eq!(charge2, DestinationQuotaCharge::ZeroDuplicate);
    assert_eq!(dst_retry, dst_full);

    // Malformed / forged / mismatched acknowledgements strictly refuse.
    let valid_commit = DestinationCommitProof {
        term: 2,
        commit_index: 15,
        effect: DestinationCommitEffect::QueueEnqueued {
            sequence: SequenceNumber::new(1),
        },
    };
    assert_eq!(
        ForwardingOperationId::new(src_auth.clone(), SequenceNumber::new(0)),
        Err(ForwardingCompletionError::InvalidOperationId)
    );
    assert_eq!(
        DestinationAcknowledgement::first_commit(
            op_id.clone(),
            dst_auth.clone(),
            DestinationCommitProof {
                term: 0,
                ..valid_commit
            },
            1_024,
        ),
        Err(ForwardingCompletionError::MissingCommitEvidence)
    );
    assert_eq!(
        DestinationAcknowledgement::first_commit(
            op_id.clone(),
            dst_auth.clone(),
            DestinationCommitProof {
                commit_index: 0,
                ..valid_commit
            },
            1_024,
        ),
        Err(ForwardingCompletionError::MissingCommitEvidence)
    );
    assert_eq!(
        DestinationAcknowledgement::first_commit(
            op_id.clone(),
            dst_auth.clone(),
            DestinationCommitProof {
                effect: DestinationCommitEffect::QueueEnqueued {
                    sequence: SequenceNumber::new(0),
                },
                ..valid_commit
            },
            1_024,
        ),
        Err(ForwardingCompletionError::MissingCommitEvidence)
    );
    assert_eq!(
        DestinationAcknowledgement::first_commit(
            op_id.clone(),
            dst_auth.clone(),
            DestinationCommitProof {
                effect: DestinationCommitEffect::TopicPublished {
                    sequence: SequenceNumber::new(1),
                    copied_subscriptions: 1,
                },
                ..valid_commit
            },
            1_024,
        ),
        Err(ForwardingCompletionError::DestinationEffectKindMismatch)
    );
    assert_eq!(
        DestinationAcknowledgement::first_commit(op_id.clone(), dst_auth.clone(), valid_commit, 0),
        Err(ForwardingCompletionError::InvalidFirstCommitQuotaCharge)
    );
    assert_eq!(
        DestinationAcknowledgement::new(
            op_id.clone(),
            dst_auth.clone(),
            valid_commit,
            DestinationDeliveryStatus::DuplicateAlreadyCommitted,
            DestinationQuotaCharge::ChargedOnce { bytes: 1_024 },
        ),
        Err(ForwardingCompletionError::InconsistentDuplicateQuotaCharge)
    );

    // Wrong operation sequence, wrong destination entity, wrong placement, stale generation refuse.
    let wrong_seq_ack = DestinationAcknowledgement::first_commit(
        plan.operation_id(SequenceNumber::new(2))?,
        dst_auth.clone(),
        valid_commit,
        1_024,
    )?;
    assert_eq!(
        plan.verify_destination_acknowledgement(&op_id, &wrong_seq_ack),
        Err(ForwardingCompletionError::OperationIdMismatch)
    );

    let wrong_dst_ack = DestinationAcknowledgement::first_commit(
        op_id.clone(),
        dst_topic_auth,
        DestinationCommitProof {
            effect: DestinationCommitEffect::TopicPublished {
                sequence: SequenceNumber::new(1),
                copied_subscriptions: 0,
            },
            ..valid_commit
        },
        1_024,
    )?;
    assert_eq!(
        plan.verify_destination_acknowledgement(&op_id, &wrong_dst_ack),
        Err(ForwardingCompletionError::DestinationAuthorityMismatch)
    );

    let wrong_dst_placement_auth =
        TransactionPlacement::new(NamespaceName::new("tenant")?, [0x99; 32])
            .bind_authority(dst_auth.binding().clone())?;
    let wrong_dst_placement_ack = DestinationAcknowledgement::first_commit(
        op_id.clone(),
        wrong_dst_placement_auth,
        valid_commit,
        1_024,
    )?;
    assert_eq!(
        plan.verify_destination_acknowledgement(&op_id, &wrong_dst_placement_ack),
        Err(ForwardingCompletionError::DestinationPlacementMismatch)
    );

    // Valid first-commit and duplicate-commit acknowledgements both complete op 1,
    // releasing ONLY op 1's 600B charge; a second/duplicate completion for op 1
    // MUST NOT release op 2's 424B charge!
    let first_ack = DestinationAcknowledgement::first_commit(
        op_id.clone(),
        dst_auth.clone(),
        valid_commit,
        600,
    )?;
    let dup_ack = DestinationAcknowledgement::duplicate_commit(
        op_id.clone(),
        dst_auth.clone(),
        valid_commit,
    )?;
    let op2_ack =
        DestinationAcknowledgement::first_commit(op_id_2.clone(), dst_auth, valid_commit, 424)?;

    let SourceCompletionDecision::Complete(verified_first) = plan
        .evaluate_source_completion(&op_id, &DestinationDeliveryOutcome::acknowledged(first_ack))?
    else {
        panic!("expected first completion");
    };
    assert_eq!(
        verified_first.status(),
        DestinationDeliveryStatus::FirstCommit
    );
    let SourceCompletionDecision::Complete(verified_dup) = plan
        .evaluate_source_completion(&op_id, &DestinationDeliveryOutcome::acknowledged(dup_ack))?
    else {
        panic!("expected duplicate completion");
    };
    assert_eq!(
        verified_dup.status(),
        DestinationDeliveryStatus::DuplicateAlreadyCommitted
    );

    // Destination account cannot release source quota.
    assert_eq!(
        dst_full.release_source_outbox(&verified_first),
        Err(ForwardingQuotaError::WrongSide {
            expected: ForwardingSide::Source,
            found: ForwardingSide::Destination,
        })
    );
    // Releasing op 1 removes exact 600B and leaves op 2 (424B) pending.
    let src_after_op1_release = src_two_open.release_source_outbox(&verified_first)?;
    assert_eq!(src_after_op1_release.committed_bytes(), 424);
    assert_eq!(src_after_op1_release.active_obligations(), 1);
    // Presenting a duplicate ack for already-released op 1 MUST fail cleanly and
    // leave op 2's 424B obligation completely untouched!
    assert_eq!(
        src_after_op1_release.release_source_outbox(&verified_dup),
        Err(ForwardingQuotaError::ObligationNotPending {
            sequence: SequenceNumber::new(1),
        })
    );
    assert_eq!(src_after_op1_release.committed_bytes(), 424);
    assert_eq!(src_after_op1_release.active_obligations(), 1);

    // Releasing op 2 completes the remaining 424B obligation cleanly.
    let SourceCompletionDecision::Complete(verified_op2) = plan
        .evaluate_source_completion(&op_id_2, &DestinationDeliveryOutcome::acknowledged(op2_ack))?
    else {
        panic!("expected op2 completion");
    };
    let src_empty = src_after_op1_release.release_source_outbox(&verified_op2)?;
    assert_eq!(src_empty.committed_bytes(), 0);
    assert_eq!(src_empty.active_obligations(), 0);

    // Hop-count bound prevents unbounded transitive forwarding cycles (A -> B -> A).
    for hop in 0..MAX_FORWARDING_HOPS {
        assert_eq!(check_forwarding_hop_count(hop), Ok(hop + 1));
    }
    assert_eq!(
        check_forwarding_hop_count(MAX_FORWARDING_HOPS),
        Err(ForwardingPlacementError::HopLimitExceeded {
            hops: MAX_FORWARDING_HOPS,
            maximum: MAX_FORWARDING_HOPS,
        })
    );

    // Stale generation on recreated destination cannot produce an ack matching gen-1 plan.
    dest.retire_complete(plan.destination().authority(), 10)?;
    dest.apply(
        &dst_q,
        12,
        CommandKind::CreateQueue {
            config: QueueConfig {
                max_message_bytes: 4_096,
                ..QueueConfig::default()
            },
        },
    )?;
    let dst_gen2 = dest.bind(&dst_q)?;
    assert_eq!(dst_gen2.generation(), 2);
    let gen2_ack =
        DestinationAcknowledgement::first_commit(op_id.clone(), dst_gen2, valid_commit, 64)?;
    assert_eq!(
        plan.verify_destination_acknowledgement(&op_id, &gen2_ack),
        Err(ForwardingCompletionError::DestinationAuthorityMismatch)
    );
    Ok(())
}

fn refuses_cross_placement_and_forwarding_atomic_transactions_with_zero_io<P: StoreProvider>(
    source_provider: P,
    dest_provider: P,
) -> TestResult {
    let source = Fixture::with_placement(source_provider, "tenant", [0x11; 32])?;
    let dest = Fixture::with_placement(dest_provider, "tenant", [0x22; 32])?;
    let foreign = Fixture::with_placement(MemoryProvider::new(), "foreign", [0x33; 32])?;

    let q1 = EntityPath::new("q1")?;
    let q2 = EntityPath::new("q2")?;
    source.apply(
        &q1,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    source.apply(
        &q2,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    dest.apply(
        &q2,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    foreign.apply(
        &q2,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;

    let src_q1 = source.bind(&q1)?;
    let src_q2 = source.bind(&q2)?;
    let dst_q2 = dest.bind(&q2)?;
    let foreign_q2 = foreign.bind(&q2)?;
    let shadow_q1 = source.placement.bind_authority(
        source
            .machine
            .bind_entity(&source.namespace, &q1.dead_letter_queue()?)?,
    )?;

    // 1. Cross-placement forwarding requesting AtomicCommit refuses with ZERO I/O.
    let cross_atomic = source.assert_zero_io(|| {
        dest.assert_zero_io(|| {
            plan_cross_placement_forwarding(
                &source.machine,
                &source.placement,
                &dest.machine,
                &dest.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    src_q1.clone(),
                    ForwardingDestinationRole::Queue,
                    dst_q2.clone(),
                    ForwardingAtomicityRequirement::AtomicCommit,
                ),
            )
        })
    });
    assert_eq!(
        cross_atomic,
        Err(ForwardingPlacementError::CrossPlacementAtomicityUnsupported)
    );
    assert!(
        cross_atomic
            .unwrap_err()
            .is_cross_placement_atomicity_refusal()
    );

    // 2. Same-placement forwarding requesting AtomicCommit also refuses with ZERO I/O.
    let same_atomic = source.assert_zero_io(|| {
        source.machine.plan_same_placement_forwarding(
            &source.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                src_q1.clone(),
                ForwardingDestinationRole::Queue,
                src_q2.clone(),
                ForwardingAtomicityRequirement::AtomicCommit,
            ),
        )
    });
    assert_eq!(
        same_atomic,
        Err(ForwardingPlacementError::ForwardingAtomicityUnsupported)
    );

    // 3. Explicit atomic transaction scope guard refuses cross-placement, foreign, empty, shadow.
    assert_eq!(
        require_same_placement_atomic_scope(&source.placement, &[]),
        Err(ForwardingPlacementError::EmptyAtomicScope)
    );
    assert_eq!(
        require_same_placement_atomic_scope(&source.placement, &[&src_q1, &dst_q2]),
        Err(ForwardingPlacementError::CrossPlacementAtomicityUnsupported)
    );
    assert_eq!(
        require_same_placement_atomic_scope(&source.placement, &[&src_q1, &foreign_q2]),
        Err(ForwardingPlacementError::WrongNamespace)
    );
    assert_eq!(
        require_same_placement_atomic_scope(&source.placement, &[&shadow_q1]),
        Err(ForwardingPlacementError::ShadowAlias {
            side: ForwardingSide::Source,
        })
    );
    assert_eq!(
        require_same_placement_atomic_scope(&source.placement, &[&src_q1, &src_q2]),
        Ok(())
    );

    // 4. PlacementGroupTransaction itself refuses cross-placement authority at construction.
    let clean_amqp = amqp_bytes(None);
    assert_eq!(
        PlacementGroupTransaction::new(
            source.placement.clone(),
            vec![
                PlacementTransactionOperation::SendAmqp {
                    authority: src_q1,
                    bytes: clean_amqp.clone(),
                },
                PlacementTransactionOperation::SendAmqp {
                    authority: dst_q2,
                    bytes: clean_amqp.clone(),
                },
            ],
        ),
        Err(GroupTransactionBuildError::Placement {
            index: 1,
            source: TransactionPlacementError::PlacementMismatch,
        })
    );

    // 5. AMQP forwarding/transfer annotations are refused for atomic transaction planning.
    assert_eq!(
        reject_forwarding_in_atomic_transaction_amqp(&clean_amqp),
        Ok(())
    );
    for annotation in [
        "x-opt-transfer-destination",
        "com.microsoft:transfer-destination",
        "com.microsoft:transfer-destination-address",
        "x-opt-via-partition-key",
    ] {
        let forwarded_amqp = amqp_bytes(Some((annotation, "q2")));
        assert_eq!(
            reject_forwarding_in_atomic_transaction_amqp(&forwarded_amqp),
            Err(ForwardingPlacementError::ForwardingAtomicityUnsupported),
            "annotation {annotation} must be rejected in atomic transaction planning"
        );
    }
    let malformed = reject_forwarding_in_atomic_transaction_amqp(b"\xff\x00\x01").unwrap_err();
    assert!(matches!(
        malformed,
        ForwardingPlacementError::InvalidAmqp { .. }
    ));
    assert!(malformed.is_clean_refusal());
    assert!(!malformed.is_infrastructure_fault());
    Ok(())
}

fn refuses_wrong_namespace_group_shadow_subscription_destination_and_self_loops_zero_io<
    P: StoreProvider,
>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let foreign = Fixture::with_placement(MemoryProvider::new(), "foreign", [0x33; 32])?;
    let other_group = TransactionPlacement::new(NamespaceName::new("tenant")?, [0x99; 32]);

    let queue = EntityPath::new("orders")?;
    let other_queue = EntityPath::new("archive")?;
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
        &other_queue,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        3,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &topic,
        4,
        CommandKind::CreateSubscription {
            name: sub_name,
            config: SubscriptionConfig::default(),
        },
    )?;
    foreign.apply(
        &other_queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;

    let q_auth = fixture.bind(&queue)?;
    let other_q_auth = fixture.bind(&other_queue)?;
    let t_auth = fixture.bind(&topic)?;
    let sub_auth = fixture.bind(&sub)?;
    let q_shadow_auth = fixture.bind(&queue.dead_letter_queue()?)?;
    let sub_shadow_auth = fixture.bind(&sub.dead_letter_queue()?)?;
    let foreign_auth = foreign.bind(&other_queue)?;
    let wrong_group_auth = other_group.bind_authority(other_q_auth.binding().clone())?;

    // Cross-namespace forwarding refuses with zero I/O.
    assert_eq!(
        fixture.assert_zero_io(|| {
            foreign.assert_zero_io(|| {
                plan_cross_placement_forwarding(
                    &fixture.machine,
                    &fixture.placement,
                    &foreign.machine,
                    &foreign.placement,
                    &ForwardingRequest::new(
                        ForwardingSourceRole::Queue,
                        q_auth.clone(),
                        ForwardingDestinationRole::Queue,
                        foreign_auth.clone(),
                        ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                    ),
                )
            })
        }),
        Err(ForwardingPlacementError::WrongNamespace)
    );

    // Authority from another placement group refuses against expected placement with zero I/O.
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    wrong_group_auth.clone(),
                    ForwardingDestinationRole::Queue,
                    q_auth.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::PlacementMismatch {
            side: ForwardingSide::Source,
        })
    );
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    q_auth.clone(),
                    ForwardingDestinationRole::Queue,
                    wrong_group_auth,
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::PlacementMismatch {
            side: ForwardingSide::Destination,
        })
    );

    // Direct shadow aliases refuse on source and destination with zero I/O.
    for shadow in [&q_shadow_auth, &sub_shadow_auth] {
        assert_eq!(
            fixture.assert_zero_io(|| {
                fixture.machine.plan_same_placement_forwarding(
                    &fixture.placement,
                    &ForwardingRequest::new(
                        ForwardingSourceRole::QueueDeadLetter,
                        shadow.clone(),
                        ForwardingDestinationRole::Queue,
                        other_q_auth.clone(),
                        ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                    ),
                )
            }),
            Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Source,
            })
        );
        assert_eq!(
            fixture.assert_zero_io(|| {
                fixture.machine.plan_same_placement_forwarding(
                    &fixture.placement,
                    &ForwardingRequest::new(
                        ForwardingSourceRole::Queue,
                        q_auth.clone(),
                        ForwardingDestinationRole::Queue,
                        shadow.clone(),
                        ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                    ),
                )
            }),
            Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Destination,
            })
        );
    }

    // Direct subscription destination refuses cleanly with zero I/O.
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    q_auth.clone(),
                    ForwardingDestinationRole::Queue,
                    sub_auth.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::IneligibleDestinationKind {
            found: EntityBindingKind::Subscription,
        })
    );

    // Wrong entity kinds refuse with zero I/O.
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    t_auth.clone(),
                    ForwardingDestinationRole::Queue,
                    other_q_auth.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::WrongEntityKind {
            side: ForwardingSide::Source,
            expected: EntityBindingKind::Queue,
            found: EntityBindingKind::Topic,
        })
    );
    assert_eq!(
        fixture.assert_zero_io(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    q_auth.clone(),
                    ForwardingDestinationRole::Topic,
                    other_q_auth,
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::WrongEntityKind {
            side: ForwardingSide::Destination,
            expected: EntityBindingKind::Topic,
            found: EntityBindingKind::Queue,
        })
    );

    // Immediate self-forwarding and subscription->parent-topic loops refuse with zero I/O.
    for req in [
        ForwardingRequest::new(
            ForwardingSourceRole::Queue,
            q_auth.clone(),
            ForwardingDestinationRole::Queue,
            q_auth.clone(),
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
        ForwardingRequest::new(
            ForwardingSourceRole::QueueDeadLetter,
            q_auth.clone(),
            ForwardingDestinationRole::Queue,
            q_auth,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
        ForwardingRequest::new(
            ForwardingSourceRole::TopicTransfer,
            t_auth.clone(),
            ForwardingDestinationRole::Topic,
            t_auth.clone(),
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
        ForwardingRequest::new(
            ForwardingSourceRole::Subscription,
            sub_auth.clone(),
            ForwardingDestinationRole::Topic,
            t_auth.clone(),
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
        ForwardingRequest::new(
            ForwardingSourceRole::SubscriptionDeadLetter,
            sub_auth,
            ForwardingDestinationRole::Topic,
            t_auth,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        ),
    ] {
        assert_eq!(
            fixture.assert_zero_io(|| {
                fixture
                    .machine
                    .plan_same_placement_forwarding(&fixture.placement, &req)
            }),
            Err(ForwardingPlacementError::SelfForwarding)
        );
    }
    Ok(())
}

fn stale_authority_unsupported_profiles_and_corruption_isolation<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let fixture = Fixture::new(provider)?;
    let src_q = EntityPath::new("src")?;
    let dst_q = EntityPath::new("dst")?;
    let session_q = EntityPath::new("sess")?;
    let finite_q = EntityPath::new("finite")?;
    let fenced_q = EntityPath::new("fenced")?;
    let session_topic = EntityPath::new("session-topic")?;
    let corrupt_q = EntityPath::new("corrupt")?;

    for q in [&src_q, &dst_q, &fenced_q, &corrupt_q] {
        fixture.apply(
            q,
            1,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
    }
    fixture.apply(
        &session_q,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply(
        &finite_q,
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
        &session_topic,
        4,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply(
        &session_topic,
        5,
        CommandKind::CreateSubscription {
            name: SubscriptionName::new("s1")?,
            config: SubscriptionConfig {
                requires_session: true,
                ..SubscriptionConfig::default()
            },
        },
    )?;

    let src_gen1 = fixture.bind(&src_q)?;
    let dst_gen1 = fixture.bind(&dst_q)?;
    let session_auth = fixture.bind(&session_q)?;
    let finite_auth = fixture.bind(&finite_q)?;
    let fenced_auth = fixture.bind(&fenced_q)?;
    let session_topic_auth = fixture.bind(&session_topic)?;
    let corrupt_auth = fixture.bind(&corrupt_q)?;

    // 1. Retire + recreate source queue -> gen-1 is stale, gen-2 succeeds.
    fixture.retire_complete(&src_gen1, 10)?;
    assert_eq!(
        fixture.assert_read_only_no_clock(|| {
            fixture.machine.plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    src_gen1.clone(),
                    ForwardingDestinationRole::Queue,
                    dst_gen1.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
        }),
        Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Source,
        })
    );
    fixture.apply(
        &src_q,
        12,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let src_gen2 = fixture.bind(&src_q)?;
    assert_eq!(src_gen2.generation(), 2);
    assert_eq!(
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                src_gen1,
                ForwardingDestinationRole::Queue,
                dst_gen1.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        ),
        Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Source,
        })
    );
    assert!(
        fixture
            .machine
            .plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    src_gen2.clone(),
                    ForwardingDestinationRole::Queue,
                    dst_gen1.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
            .is_ok()
    );

    // 2. Retire destination queue -> stale destination authority refuses cleanly.
    fixture.retire_complete(&dst_gen1, 20)?;
    assert_eq!(
        fixture.machine.plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                src_gen2.clone(),
                ForwardingDestinationRole::Queue,
                dst_gen1,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        ),
        Err(ForwardingPlacementError::StaleAuthority {
            side: ForwardingSide::Destination,
        })
    );

    // Recreate dst_q for remaining checks.
    fixture.apply(
        &dst_q,
        22,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let dst_gen2 = fixture.bind(&dst_q)?;

    // 3. Unsupported profiles (session, metadata-finite, V4 capacity-fenced, session topic sub).
    let fenced_owner = CapacityOwner::new(
        fixture.namespace.clone(),
        fenced_q.clone(),
        fenced_auth.generation(),
    )?;
    let fenced_cfg = QueueConfig {
        capacity: QueueCapacity::Finite {
            max_size_bytes: 1024 * 1024,
        },
        ..QueueConfig::default()
    };
    let fenced_shadow = QueueConfig {
        max_delivery_count: u32::MAX,
        default_time_to_live_millis: None,
        requires_session: false,
        requires_duplicate_detection: false,
        dead_lettering_on_message_expiration: true,
        capacity: QueueCapacity::NonFinite,
        ..fenced_cfg
    };
    fixture.raw().apply(
        WriteBatch::default()
            .put(
                keys::queue_config(&fixture.namespace, fenced_owner.parent()),
                capacity_fence::encode_profile(&fenced_owner, fenced_owner.parent(), &fenced_cfg)?,
            )
            .put(
                keys::queue_config(&fixture.namespace, fenced_owner.shadow()),
                capacity_fence::encode_profile(
                    &fenced_owner,
                    fenced_owner.shadow(),
                    &fenced_shadow,
                )?,
            )
            .put(
                usage(&fenced_owner),
                usage_codec::encode(
                    &fenced_owner,
                    RetainedUsage::new(fenced_auth.generation(), 0, 0, 0)?,
                )?,
            ),
    )?;

    for (unsupported_src, expected_side) in [
        (session_auth.clone(), ForwardingSide::Source),
        (finite_auth.clone(), ForwardingSide::Source),
        (fenced_auth.clone(), ForwardingSide::Source),
    ] {
        let err = fixture
            .machine
            .plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    unsupported_src,
                    ForwardingDestinationRole::Queue,
                    dst_gen2.clone(),
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
            .unwrap_err();
        assert_eq!(
            err,
            ForwardingPlacementError::UnsupportedProfile {
                side: expected_side,
            }
        );
        assert!(err.is_clean_refusal());
        assert!(!err.is_infrastructure_fault());
    }
    for (unsupported_dst, role) in [
        (session_auth, ForwardingDestinationRole::Queue),
        (finite_auth, ForwardingDestinationRole::Queue),
        (fenced_auth, ForwardingDestinationRole::Queue),
        (session_topic_auth, ForwardingDestinationRole::Topic),
    ] {
        let err = fixture
            .machine
            .plan_same_placement_forwarding(
                &fixture.placement,
                &ForwardingRequest::new(
                    ForwardingSourceRole::Queue,
                    src_gen2.clone(),
                    role,
                    unsupported_dst,
                    ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
                ),
            )
            .unwrap_err();
        assert_eq!(
            err,
            ForwardingPlacementError::UnsupportedProfile {
                side: ForwardingSide::Destination,
            }
        );
        assert!(err.is_clean_refusal());
        assert!(!err.is_infrastructure_fault());
    }

    // 4. Verified metadata corruption and storage faults isolate strictly into Fault.
    fixture.raw().apply(WriteBatch::default().put(
        keys::entity_metadata(&fixture.namespace, &corrupt_q),
        vec![0xFF, 0xFE, 0xFD],
    ))?;
    let corrupt_err = fixture
        .machine
        .plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                corrupt_auth,
                ForwardingDestinationRole::Queue,
                dst_gen2.clone(),
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
        .unwrap_err();
    assert!(corrupt_err.is_infrastructure_fault());
    assert!(!corrupt_err.is_clean_refusal());
    assert_eq!(
        corrupt_err.into_broker_error(),
        BrokerError::EntityMetadataCorrupt
    );

    // Injected read I/O failure also classifies as an infrastructure fault.
    fixture
        .machine
        .store()
        .fail_reads
        .store(true, Ordering::SeqCst);
    let io_err = fixture
        .machine
        .plan_same_placement_forwarding(
            &fixture.placement,
            &ForwardingRequest::new(
                ForwardingSourceRole::Queue,
                src_gen2,
                ForwardingDestinationRole::Queue,
                dst_gen2,
                ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
            ),
        )
        .unwrap_err();
    assert!(io_err.is_infrastructure_fault());
    assert!(!io_err.is_clean_refusal());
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

macro_rules! for_each_backend_pair {
    ($($case:ident,)+) => {
        mod memory_pair {
            $(#[test] fn $case() -> super::TestResult {
                super::$case(::testkit::MemoryProvider::new(), ::testkit::MemoryProvider::new())
            })+
        }
        mod durable_pair {
            $(#[test] fn $case() -> super::TestResult {
                super::$case(
                    ::testkit::DurableProvider::temporary()?,
                    ::testkit::DurableProvider::temporary()?,
                )
            })+
        }
    };
}

for_each_backend! {
    supported_same_placement_forwarding_and_reopen_without_clock_or_writes,
    refuses_wrong_namespace_group_shadow_subscription_destination_and_self_loops_zero_io,
    stale_authority_unsupported_profiles_and_corruption_isolation,
}

for_each_backend_pair! {
    supported_cross_placement_forwarding_across_two_distinct_groups,
    source_and_destination_admission_quota_ownership_and_acknowledged_completion,
    refuses_cross_placement_and_forwarding_atomic_transactions_with_zero_io,
}
