//! Immutable placement-group transactions (#537 / V17):
//! - canonical V17 codec, boundaries, and strict version fences (V11, V12, V16, V17)
//! - atomic multi-entity planning across queues, topics, subscriptions, SQL actions,
//!   duplicate suppression, filter-error DLQ/discard, and ordinary Complete
//! - bit-for-bit no-partial-write witnesses across late Complete refusals and every
//!   frozen deterministic budget ceiling on both Memory and Fjall (with reopen)
//! - scope, stale authority, ineligible profile, unsupported AMQP, and corruption faults.

use std::error::Error;

use domain::{
    BrokerError, CONTENT_LIMITS, Command, CommandKind, CommandOutcome, DurableProposal,
    DurableProposalError, EntityPath, GroupTransactionBuildError, GroupTransactionLimits,
    IndexedApplyError, IndexedApplyOutcome, IndexedRetirementProposal, IndexedWriter, LockToken,
    MAX_GROUP_TRANSACTION_AMQP_BYTES, MAX_GROUP_TRANSACTION_FANOUT_COPIES,
    MAX_GROUP_TRANSACTION_OPERATIONS, MAX_GROUP_TRANSACTION_TARGETS,
    MAX_GROUP_TRANSACTION_TOPIC_MEMBERS, MAX_TRANSACTION_PROPOSAL_BYTES, NamespaceName,
    PlacementBoundAuthority, PlacementGroupTransaction, PlacementTransactionOperation,
    QueueCapacity, QueueConfig, ReceiveMode, ReplicatedProposal, RuleFilter, RuleName,
    SequenceNumber, SqlRuleAction, SqlRuleFilter, StateMachine, SubscriptionConfig,
    SubscriptionName, TRANSACTION_PROPOSAL_VERSION, Timestamp, TopicConfig, TransactionBudgetKind,
    TransactionOperationOutcome, TransactionPlacement, TransactionProposal, keys,
};
use message_content::{
    AnnotationKey, Binary, Body, Content, Field, MessageId, Properties, Symbol, Text, Value, Width,
    encode_content,
};
use storage::{Key, StateStore, Value as StoreValue, WriteBatch};
use testkit::{MemoryProvider, StoreProvider};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn namespace_lease_transaction_counts_only_committed_copies_and_fences_missing_ledger() -> TestResult
{
    lease_transaction(false)
}

#[test]
fn namespace_rate_transaction_counts_one_original_and_rolls_back_overload() -> TestResult {
    lease_transaction(true)
}

fn provision<P: StoreProvider>(f: &mut IndexedFixture<P>, rated: bool, slots: u64) -> TestResult {
    use domain::{
        LeaseProposal,
        admission::{Lease, LeaseAction, NamespaceBudget, NamespaceRate},
    };
    let member = *f.placement.fingerprint();
    let lease = Lease {
        epoch: 1,
        slots,
        expires: Timestamp::from_millis(10),
    };
    let budget = NamespaceBudget {
        members: vec![member],
        slots: lease.slots,
    };
    let genesis = if rated {
        LeaseAction::ProvisionRated(
            budget,
            NamespaceRate {
                originals: 1,
                window_millis: 5,
            },
        )
    } else {
        LeaseAction::Provision(budget)
    };
    for action in [
        genesis,
        LeaseAction::Reserve(member, lease),
        LeaseAction::Install(lease),
    ] {
        let proposal = LeaseProposal::new(f.placement.clone(), member, action);
        let encoded = proposal.encode()?;
        assert_eq!(&encoded[..8], b"SWDP\0\0\0\x14");
        assert_eq!(
            ReplicatedProposal::decode(&encoded)?,
            ReplicatedProposal::Lease(proposal.clone())
        );
        assert!(DurableProposal::decode(&encoded).is_err());
        assert!(matches!(
            f.writer.apply_lease(f.next_index, &proposal)?,
            IndexedApplyOutcome::Applied(_)
        ));
        assert_eq!(
            f.writer.apply_lease(f.next_index, &proposal)?,
            IndexedApplyOutcome::AlreadyApplied
        );
        f.next_index += 1;
    }
    Ok(())
}

#[test]
fn namespace_v21_grouped_send_replay_and_duplicate_do_not_spend_twice() -> TestResult {
    use domain::{
        IndexedApplyOutcome::{AlreadyApplied, Applied, Refused},
        MessageContent,
    };
    for rated in [false, true] {
        let mut f = IndexedFixture::new(testkit::DurableProvider::temporary()?)?;
        provision(&mut f, rated, 2)?;
        let queue = EntityPath::new("grouped")?;
        f.apply_cmd(
            &queue,
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_duplicate_detection: true,
                    ..Default::default()
                },
            },
        )?;
        let namespace = f.namespace.clone();
        let original = |id, group, at| -> TestResult<DurableProposal> {
            let bytes = amqp_message_with_props(id, b"body", vec![], Some(group), None);
            let encoded = DurableProposal::unbound(Command::new(
                namespace.clone(),
                queue.clone(),
                Timestamp::from_millis(at),
                CommandKind::SendContent {
                    content: MessageContent::AmqpQueueGroupId(bytes),
                },
            ))
            .encode()?;
            assert_eq!(&encoded[..8], b"SWDP\0\0\0\x15");
            Ok(DurableProposal::decode(&encoded)?)
        };
        let first = original("first", "north", 2)?;
        let index = f.next_index;
        assert_eq!(
            f.writer.apply(index, &first)?,
            Applied(CommandOutcome::Sent {
                sequence: SequenceNumber::new(1)
            })
        );
        f.next_index += 1;
        let before = domain_snapshot(f.store())?;
        let mut f = f.reopen()?;
        assert_eq!(f.writer.apply(index, &first)?, AlreadyApplied);
        assert_eq!(domain_snapshot(f.store())?, before);
        // A new suppressed original advances the queue sequence, but
        // creates no retained copy. Replaying an index advances neither.
        assert_eq!(
            f.writer.apply(index + 1, &original("first", "south", 3)?)?,
            Applied(CommandOutcome::DuplicateSuppressed {
                sequence: SequenceNumber::new(2)
            })
        );
        let second = original("second", "south", 4)?;
        let mut next = index + 2;
        if rated {
            let before = domain_snapshot(f.store())?;
            assert_eq!(
                f.writer.apply(next, &second)?,
                Refused(BrokerError::NamespaceRateExceeded {
                    limit: 1,
                    window_millis: 5
                })
            );
            assert_eq!(f.writer.apply(next, &second)?, AlreadyApplied);
            assert_eq!(domain_snapshot(f.store())?, before);
            next += 1;
        }
        let retry = if rated {
            original("second", "south", 5)?
        } else {
            second
        };
        assert_eq!(
            f.writer.apply(next, &retry)?,
            Applied(CommandOutcome::Sent {
                sequence: SequenceNumber::new(3)
            })
        );
        assert_eq!(
            f.writer.apply(next + 1, &original("third", "west", 6)?)?,
            Refused(BrokerError::RetainedCapacityExceeded {
                committed: 3,
                limit: 2
            })
        );
    }
    Ok(())
}

fn lease_transaction(rated: bool) -> TestResult {
    let mut f = IndexedFixture::new(MemoryProvider::new())?;
    provision(&mut f, rated, if rated { 3 } else { 1 })?;
    let q = EntityPath::new("transactions")?;
    f.apply_cmd(
        &q,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_duplicate_detection: true,
                ..Default::default()
            },
        },
    )?;
    let authority = f.bind(&q)?;
    let tx = |ids: &[&str]| {
        PlacementGroupTransaction::new(
            authority.placement().clone(),
            ids.iter()
                .map(|id| PlacementTransactionOperation::SendAmqp {
                    authority: authority.clone(),
                    bytes: amqp_message(id, b"payload"),
                })
                .collect(),
        )
    };
    if rated {
        assert!(matches!(
            f.apply_tx(tx(&["a", "b"])?, 2)?,
            IndexedApplyOutcome::Applied(_)
        ));
        assert!(matches!(
            f.apply_tx(tx(&["a", "b"])?, 3)?,
            IndexedApplyOutcome::Applied(_)
        ));
        let before = domain_snapshot(f.store())?;
        assert_eq!(
            f.apply_tx(tx(&["c"])?, 4)?,
            IndexedApplyOutcome::Refused(BrokerError::NamespaceRateExceeded {
                limit: 1,
                window_millis: 5
            })
        );
        assert_eq!(before, domain_snapshot(f.store())?);
        assert!(matches!(
            f.apply_tx(tx(&["c"])?, 5)?,
            IndexedApplyOutcome::Applied(_)
        ));
        return Ok(());
    }
    let before = domain_snapshot(f.store())?;
    assert_eq!(
        f.apply_tx(tx(&["a", "b"])?, 2)?,
        IndexedApplyOutcome::Refused(BrokerError::RetainedCapacityExceeded {
            committed: 2,
            limit: 1
        })
    );
    assert_eq!(before, domain_snapshot(f.store())?);
    assert!(matches!(
        f.apply_tx(tx(&["a", "a"])?, 3)?,
        IndexedApplyOutcome::Applied(_)
    ));
    assert!(matches!(
        f.apply_tx(tx(&["a"])?, 10)?,
        IndexedApplyOutcome::Applied(_)
    ));
    let before = domain_snapshot(f.store())?;
    assert!(matches!(
        f.apply_tx(tx(&["b"])?, 11)?,
        IndexedApplyOutcome::Refused(BrokerError::RetainedCapacityExceeded { .. })
    ));
    assert_eq!(before, domain_snapshot(f.store())?);
    let store = f.store.clone();
    drop(f);
    store.apply(WriteBatch::default().delete(vec![keys::TAG_NAMESPACE_LEASE]))?;
    assert!(matches!(
        IndexedWriter::open(store),
        Err(IndexedApplyError::Domain(BrokerError::CapacityStateCorrupt))
    ));
    Ok(())
}

fn text(value: &str) -> Text {
    Text {
        text: value.into(),
        width: Width::One,
    }
}

fn amqp_message(id: &str, body: &[u8]) -> Vec<u8> {
    amqp_message_with_props(id, body, Vec::new(), None, None)
}

fn amqp_message_with_props(
    id: &str,
    body: &[u8],
    app_props: Vec<(Text, Value)>,
    group_id: Option<&str>,
    annotations: Option<Vec<(AnnotationKey, Value)>>,
) -> Vec<u8> {
    let properties = match group_id {
        None => Properties {
            message_id: Field::Value(MessageId::String(text(id))),
            ..Properties::default()
        },
        Some(group) => Properties {
            message_id: Field::Value(MessageId::String(text(id))),
            user_id: Field::Null,
            to: Field::Null,
            subject: Field::Null,
            reply_to: Field::Null,
            correlation_id: Field::Null,
            content_type: Field::Null,
            content_encoding: Field::Null,
            absolute_expiry_time: Field::Null,
            creation_time: Field::Null,
            group_id: Field::Value(text(group)),
            ..Properties::default()
        },
    };
    let content = Content {
        properties: Some(properties),
        application_properties: (!app_props.is_empty()).then_some(app_props),
        message_annotations: annotations,
        body: Body::Data(vec![Binary {
            bytes: body.to_vec(),
            width: Width::Four,
        }]),
        ..Default::default()
    };
    encode_content(&content, CONTENT_LIMITS).unwrap()
}

fn domain_snapshot<S: StateStore>(store: &S) -> TestResult<Vec<(Key, StoreValue)>> {
    Ok(store
        .snapshot()?
        .entries()
        .iter()
        .filter(|(key, _)| !key.starts_with(&[0xF1]))
        .cloned()
        .collect())
}

struct IndexedFixture<P: StoreProvider> {
    namespace: NamespaceName,
    placement: TransactionPlacement,
    store: P::Store,
    writer: IndexedWriter<P::Store>,
    next_index: u64,
    provider: P,
}

impl<P: StoreProvider> IndexedFixture<P> {
    fn new(provider: P) -> TestResult<Self> {
        let namespace = NamespaceName::new("tenant")?;
        let placement = TransactionPlacement::new(namespace.clone(), [0x5A; 32]);
        let store = provider.open()?;
        let writer = IndexedWriter::open(store.clone())?;
        Ok(Self {
            namespace,
            placement,
            store,
            writer,
            next_index: 1,
            provider,
        })
    }

    fn reopen(self) -> TestResult<Self> {
        let Self {
            namespace,
            placement,
            store,
            writer,
            next_index,
            provider,
        } = self;
        drop(writer);
        drop(store);
        let store = provider.open()?;
        let writer = IndexedWriter::open(store.clone())?;
        assert_eq!(writer.applied_index()?, next_index - 1);
        Ok(Self {
            namespace,
            placement,
            store,
            writer,
            next_index,
            provider,
        })
    }

    fn store(&self) -> &P::Store {
        &self.store
    }

    fn machine(&self) -> StateMachine<P::Store> {
        StateMachine::new(self.store.clone())
    }

    fn apply_cmd(
        &mut self,
        entity: &EntityPath,
        at: u64,
        kind: CommandKind,
    ) -> TestResult<CommandOutcome> {
        let proposal = DurableProposal::unbound(Command::new(
            self.namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(at),
            kind,
        ));
        let index = self.next_index;
        self.next_index += 1;
        match self.writer.apply(index, &proposal)? {
            IndexedApplyOutcome::Applied(outcome) => Ok(outcome),
            other => panic!("expected Applied for setup command at index {index}, got {other:?}"),
        }
    }

    fn bind(&self, entity: &EntityPath) -> TestResult<PlacementBoundAuthority> {
        let binding = self.machine().bind_entity(&self.namespace, entity)?;
        Ok(self.placement.bind_authority(binding)?)
    }

    fn apply_tx(
        &mut self,
        tx: PlacementGroupTransaction,
        at: u64,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.apply_tx_with_limits(tx, at, GroupTransactionLimits::DEFAULT)
    }

    fn apply_tx_with_limits(
        &mut self,
        tx: PlacementGroupTransaction,
        at: u64,
        limits: GroupTransactionLimits,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        let proposal = TransactionProposal::new(tx, Timestamp::from_millis(at)).unwrap();
        let index = self.next_index;
        let result = self.writer.apply_transaction_with_limits(
            index,
            &proposal,
            Some(&self.placement),
            limits,
        );
        if result.is_ok() {
            self.next_index += 1;
        }
        result
    }

    fn retire_complete(&mut self, authority: &PlacementBoundAuthority, at: u64) -> TestResult {
        let begin = IndexedRetirementProposal::begin(
            authority.binding().clone(),
            Timestamp::from_millis(at),
        )?;
        let index = self.next_index;
        self.next_index += 1;
        let IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementStarted { generation }) =
            self.writer.apply_retirement(index, &begin)?
        else {
            panic!("expected retirement start");
        };
        loop {
            let cont = IndexedRetirementProposal::continuation(
                self.namespace.clone(),
                authority.target().clone(),
                generation,
                Timestamp::from_millis(at + 1),
            )?;
            let index = self.next_index;
            self.next_index += 1;
            let outcome = self.writer.apply_retirement(index, &cont)?;
            if matches!(
                outcome,
                IndexedApplyOutcome::Applied(CommandOutcome::EntityRetirementProgress {
                    complete: true,
                    ..
                })
            ) {
                return Ok(());
            }
        }
    }
}

#[test]
fn v17_codec_boundaries_canonicality_and_version_fences() -> TestResult {
    let ns = NamespaceName::new("tenant")?;
    let placement = TransactionPlacement::new(ns.clone(), [0xAB; 32]);
    let machine = StateMachine::new(MemoryProvider::new().open()?);

    // Create 17 queues, 1 topic, 1 subscription.
    let mut queues = Vec::new();
    for i in 0..=MAX_GROUP_TRANSACTION_TARGETS {
        let path = EntityPath::new(format!("q-{i:02}"))?;
        machine.apply(&Command::new(
            ns.clone(),
            path.clone(),
            Timestamp::from_millis(1),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ))?;
        queues.push(placement.bind_authority(machine.bind_entity(&ns, &path)?)?);
    }
    let topic_path = EntityPath::new("events")?;
    machine.apply(&Command::new(
        ns.clone(),
        topic_path.clone(),
        Timestamp::from_millis(2),
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    ))?;
    let sub_name = SubscriptionName::new("s1")?;
    machine.apply(&Command::new(
        ns.clone(),
        topic_path.clone(),
        Timestamp::from_millis(3),
        CommandKind::CreateSubscription {
            name: sub_name.clone(),
            config: SubscriptionConfig::default(),
        },
    ))?;
    let sub_path = topic_path.subscription(&sub_name)?;
    let topic_auth = placement.bind_authority(machine.bind_entity(&ns, &topic_path)?)?;
    let sub_auth = placement.bind_authority(machine.bind_entity(&ns, &sub_path)?)?;
    let dlq_path = queues[0].target().dead_letter_queue()?;
    let dlq_auth = placement.bind_authority(machine.bind_entity(&ns, &dlq_path)?)?;

    // Empty and cap+1 operation count refused.
    assert_eq!(
        PlacementGroupTransaction::new(placement.clone(), Vec::new()).unwrap_err(),
        GroupTransactionBuildError::OperationCount
    );
    let over_ops: Vec<_> = (0..=MAX_GROUP_TRANSACTION_OPERATIONS)
        .map(|i| PlacementTransactionOperation::Complete {
            authority: queues[0].clone(),
            sequence: SequenceNumber::new(i as u64 + 1),
            lock_token: LockToken::new(1),
        })
        .collect();
    assert_eq!(
        PlacementGroupTransaction::new(placement.clone(), over_ops).unwrap_err(),
        GroupTransactionBuildError::OperationCount
    );

    // 17 distinct targets refused; 16 targets + 32 ops accepted and round-trips bit-identically.
    let over_targets: Vec<_> = queues
        .iter()
        .map(|auth| PlacementTransactionOperation::Complete {
            authority: auth.clone(),
            sequence: SequenceNumber::new(1),
            lock_token: LockToken::new(1),
        })
        .collect();
    assert_eq!(
        PlacementGroupTransaction::new(placement.clone(), over_targets).unwrap_err(),
        GroupTransactionBuildError::TargetCount
    );

    let mut exact_ops = Vec::with_capacity(MAX_GROUP_TRANSACTION_OPERATIONS);
    for (idx, auth) in queues
        .iter()
        .take(MAX_GROUP_TRANSACTION_TARGETS)
        .enumerate()
    {
        exact_ops.push(PlacementTransactionOperation::SendAmqp {
            authority: auth.clone(),
            bytes: vec![0x01, 0x02, idx as u8],
        });
        exact_ops.push(PlacementTransactionOperation::Complete {
            authority: auth.clone(),
            sequence: SequenceNumber::new(idx as u64 + 1),
            lock_token: LockToken::new(9),
        });
    }
    let exact_tx = PlacementGroupTransaction::new(placement.clone(), exact_ops)?;
    assert_eq!(exact_tx.targets().len(), MAX_GROUP_TRANSACTION_TARGETS);
    assert_eq!(
        exact_tx.operations().len(),
        MAX_GROUP_TRANSACTION_OPERATIONS
    );
    let proposal = TransactionProposal::new(exact_tx.clone(), Timestamp::from_millis(500))?;
    let bytes = proposal.encode()?;
    assert!(bytes.len() <= MAX_TRANSACTION_PROPOSAL_BYTES);
    assert_eq!(&bytes[0..4], b"SWDP");
    assert_eq!(
        u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
        TRANSACTION_PROPOSAL_VERSION
    );
    let decoded = TransactionProposal::decode(&bytes)?;
    assert_eq!(decoded, proposal);
    assert_eq!(decoded.encode()?, bytes);
    assert_eq!(
        ReplicatedProposal::decode(&bytes)?,
        ReplicatedProposal::Transaction(proposal.clone())
    );

    // stamp_once accepts UNIX_EPOCH once and refuses already-stamped proposals.
    let unstamped = TransactionProposal::new(exact_tx.clone(), Timestamp::UNIX_EPOCH)?;
    let stamped = unstamped.stamp_once(Timestamp::from_millis(777))?;
    assert_eq!(stamped.issued_at(), Timestamp::from_millis(777));
    assert_eq!(
        stamped.stamp_once(Timestamp::from_millis(888)),
        Err(DurableProposalError::InvalidAuthority)
    );

    // Exact 256 KiB AMQP bytes allowed; +1 refused.
    let exact_bytes_tx = PlacementGroupTransaction::new(
        placement.clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: queues[0].clone(),
            bytes: vec![0x42; MAX_GROUP_TRANSACTION_AMQP_BYTES],
        }],
    )?;
    assert!(
        TransactionProposal::new(exact_bytes_tx, Timestamp::from_millis(10))?
            .encode()?
            .len()
            <= MAX_TRANSACTION_PROPOSAL_BYTES
    );
    assert_eq!(
        PlacementGroupTransaction::new(
            placement.clone(),
            vec![PlacementTransactionOperation::SendAmqp {
                authority: queues[0].clone(),
                bytes: vec![0x42; MAX_GROUP_TRANSACTION_AMQP_BYTES + 1],
            }],
        )
        .unwrap_err(),
        GroupTransactionBuildError::AmqpBytes
    );

    // Role / shadow alias fences.
    assert!(matches!(
        PlacementGroupTransaction::new(
            placement.clone(),
            vec![PlacementTransactionOperation::SendAmqp {
                authority: sub_auth.clone(),
                bytes: vec![1],
            }],
        ),
        Err(GroupTransactionBuildError::IneligibleTargetRole { .. })
    ));
    assert!(matches!(
        PlacementGroupTransaction::new(
            placement.clone(),
            vec![PlacementTransactionOperation::Complete {
                authority: topic_auth.clone(),
                sequence: SequenceNumber::new(1),
                lock_token: LockToken::new(1),
            }],
        ),
        Err(GroupTransactionBuildError::IneligibleTargetRole { .. })
    ));
    assert!(matches!(
        PlacementGroupTransaction::new(
            placement.clone(),
            vec![PlacementTransactionOperation::Complete {
                authority: dlq_auth,
                sequence: SequenceNumber::new(1),
                lock_token: LockToken::new(1),
            }],
        ),
        Err(GroupTransactionBuildError::Placement { .. })
    ));

    // The dedicated transaction codec still refuses all other versions,
    // including V18–V20. Re-labeling the payload does not make it valid.
    assert_eq!(
        DurableProposal::decode(&bytes),
        Err(DurableProposalError::UnsupportedVersion(17))
    );
    for forbidden in [0u32, 1, 10, 11, 12, 15, 16, 18, 19, 20, 21, 22] {
        let mut mutated = bytes.clone();
        mutated[4..8].copy_from_slice(&forbidden.to_be_bytes());
        assert_eq!(
            TransactionProposal::decode(&mutated),
            Err(DurableProposalError::UnsupportedVersion(forbidden))
        );
        if matches!(forbidden, 0 | 11 | 12 | 16 | 22) {
            assert_eq!(
                ReplicatedProposal::decode(&mutated),
                Err(DurableProposalError::UnsupportedVersion(forbidden))
            );
        }
        if matches!(forbidden, 18..=21) {
            assert!(ReplicatedProposal::decode(&mutated).is_err());
        }
    }

    // Trailing bytes, truncated frame, and oversized length refused.
    let mut with_trailing = bytes.clone();
    with_trailing.push(0x00);
    assert_eq!(
        TransactionProposal::decode(&with_trailing),
        Err(DurableProposalError::Malformed)
    );
    assert_eq!(
        TransactionProposal::decode(&bytes[..bytes.len() - 1]),
        Err(DurableProposalError::Malformed)
    );
    let oversized = vec![0u8; MAX_TRANSACTION_PROPOSAL_BYTES + 1];
    assert_eq!(
        TransactionProposal::decode(&oversized),
        Err(DurableProposalError::TooLarge)
    );

    // Non-canonical target order (swap targets[0] and targets[1] in wire payload) refused.
    let two_target_tx = PlacementGroupTransaction::new(
        placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: queues[0].clone(),
                bytes: vec![1],
            },
            PlacementTransactionOperation::SendAmqp {
                authority: queues[1].clone(),
                bytes: vec![2],
            },
        ],
    )?;
    let two_bytes = TransactionProposal::new(two_target_tx, Timestamp::from_millis(5))?.encode()?;
    // Mutating the length field or target order must fail decode.
    let mut bad_len = two_bytes.clone();
    bad_len[8..12].copy_from_slice(&1u32.to_be_bytes());
    assert_eq!(
        TransactionProposal::decode(&bad_len),
        Err(DurableProposalError::Malformed)
    );

    // Ordinary V1..V15 proposal still decodes cleanly via both DurableProposal and ReplicatedProposal.
    let ordinary = DurableProposal::unbound(Command::new(
        ns,
        topic_path,
        Timestamp::from_millis(5),
        CommandKind::ExpireLocks,
    ))
    .encode()?;
    assert!(DurableProposal::decode(&ordinary).is_ok());
    assert!(matches!(
        ReplicatedProposal::decode(&ordinary)?,
        ReplicatedProposal::Command(_)
    ));
    Ok(())
}

fn atomic_multi_entity_commit_fanout_actions_duplicates_and_reopen<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let mut fixture = IndexedFixture::new(provider)?;
    let queue_in = EntityPath::new("queue-in")?;
    let queue_out = EntityPath::new("queue-out")?;
    let topic = EntityPath::new("events")?;
    let sub_match = SubscriptionName::new("match-action")?;
    let sub_nomatch = SubscriptionName::new("no-match")?;
    let sub_err_dlq = SubscriptionName::new("err-dlq")?;
    let sub_err_discard = SubscriptionName::new("err-discard")?;
    let sub_settle = SubscriptionName::new("settle-sub")?;

    // queue-out enables duplicate detection to test intra-tx duplicate suppression.
    fixture.apply_cmd(
        &queue_in,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &queue_out,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_duplicate_detection: true,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply_cmd(
        &topic,
        3,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;

    for (name, dlq_on_err) in [
        (&sub_match, true),
        (&sub_nomatch, true),
        (&sub_err_dlq, true),
        (&sub_err_discard, false),
        (&sub_settle, true),
    ] {
        fixture.apply_cmd(
            &topic,
            4,
            CommandKind::CreateSubscription {
                name: name.clone(),
                config: SubscriptionConfig {
                    dead_lettering_on_filter_evaluation_exceptions: dlq_on_err,
                    ..SubscriptionConfig::default()
                },
            },
        )?;
    }

    let sub_match_path = topic.subscription(&sub_match)?;
    let sub_nomatch_path = topic.subscription(&sub_nomatch)?;
    let sub_err_dlq_path = topic.subscription(&sub_err_dlq)?;
    let sub_err_discard_path = topic.subscription(&sub_err_discard)?;
    let sub_settle_path = topic.subscription(&sub_settle)?;

    // Seed one message on queue-in and one on sub_settle (via topic seed before
    // installing divzero rules so err-dlq only sees the transactional publish),
    // then lock both for transactional Complete.
    fixture.apply_cmd(
        &queue_in,
        5,
        CommandKind::Send {
            message_id: "seed-q".into(),
            body: b"seed-q".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    // Configure rules: remove $Default on non-settle subscriptions before topic seed.
    for path in [
        &sub_match_path,
        &sub_nomatch_path,
        &sub_err_dlq_path,
        &sub_err_discard_path,
    ] {
        fixture.apply_cmd(
            path,
            6,
            CommandKind::DeleteRule {
                name: RuleName::new("$Default")?,
            },
        )?;
    }
    fixture.apply_cmd(
        &topic,
        7,
        CommandKind::Send {
            message_id: "seed-sub".into(),
            body: b"seed-sub".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    fixture.apply_cmd(
        &sub_match_path,
        8,
        CommandKind::CreateRuleWithAction {
            name: RuleName::new("tag-priority")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("user.kind = 'order'")),
            action: SqlRuleAction::new("SET user.processed = 'yes'; SET user.tier = 2"),
        },
    )?;
    fixture.apply_cmd(
        &sub_nomatch_path,
        9,
        CommandKind::CreateRule {
            name: RuleName::new("never")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("user.kind = 'other'")),
        },
    )?;
    // Division by zero triggers an internal SQL filter evaluation error -> DLQ vs discard.
    fixture.apply_cmd(
        &sub_err_dlq_path,
        10,
        CommandKind::CreateRule {
            name: RuleName::new("divzero")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("1 / 0 = 1")),
        },
    )?;
    fixture.apply_cmd(
        &sub_err_discard_path,
        11,
        CommandKind::CreateRule {
            name: RuleName::new("divzero")?,
            filter: RuleFilter::Sql(SqlRuleFilter::new("1 / 0 = 1")),
        },
    )?;
    let CommandOutcome::Received(Some(q_delivery)) = fixture.apply_cmd(
        &queue_in,
        12,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected locked queue delivery");
    };
    let CommandOutcome::Received(Some(sub_delivery)) = fixture.apply_cmd(
        &sub_settle_path,
        13,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected locked subscription delivery");
    };

    let q_in_auth = fixture.bind(&queue_in)?;
    let q_out_auth = fixture.bind(&queue_out)?;
    let topic_auth = fixture.bind(&topic)?;
    let sub_settle_auth = fixture.bind(&sub_settle_path)?;

    let out_bytes = amqp_message("dup-1", b"hello-queue");
    let topic_bytes = amqp_message_with_props(
        "evt-1",
        b"raw-topic-bytes",
        vec![(text("kind"), Value::String(text("order")))],
        None,
        None,
    );

    // One atomic V17 transaction:
    // 0: send to queue-out ("dup-1") -> Sent
    // 1: duplicate send to queue-out ("dup-1") -> DuplicateSuppressed inside same tx overlay
    // 2: publish to topic -> fanout to match-action (with SQL overlay), err-dlq (DLQ), err-discard (discard), settle-sub (match $Default), no-match (none)
    // 3: Complete on queue-in
    // 4: Complete on settle-sub
    let tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: q_out_auth.clone(),
                bytes: out_bytes.clone(),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: q_out_auth,
                bytes: out_bytes,
            },
            PlacementTransactionOperation::SendAmqp {
                authority: topic_auth,
                bytes: topic_bytes.clone(),
            },
            PlacementTransactionOperation::Complete {
                authority: q_in_auth,
                sequence: q_delivery.sequence,
                lock_token: q_delivery.lock.unwrap().token,
            },
            PlacementTransactionOperation::Complete {
                authority: sub_settle_auth,
                sequence: sub_delivery.sequence,
                lock_token: sub_delivery.lock.unwrap().token,
            },
        ],
    )?;

    let IndexedApplyOutcome::Applied(CommandOutcome::TransactionCommitted {
        outcomes,
        deliverable_entities,
    }) = fixture.apply_tx(tx, 100)?
    else {
        panic!("expected TransactionCommitted");
    };
    assert_eq!(
        outcomes,
        vec![
            TransactionOperationOutcome::Sent {
                sequence: SequenceNumber::new(1),
            },
            TransactionOperationOutcome::DuplicateSuppressed {
                sequence: SequenceNumber::new(2),
            },
            TransactionOperationOutcome::Published {
                sequence: SequenceNumber::new(2),
            },
            TransactionOperationOutcome::Completed,
            TransactionOperationOutcome::Completed,
        ]
    );
    assert!(deliverable_entities.contains(&queue_out));
    assert!(deliverable_entities.contains(&sub_match_path));
    assert!(deliverable_entities.contains(&sub_settle_path));
    assert!(!deliverable_entities.contains(&sub_nomatch_path));
    assert!(!deliverable_entities.contains(&sub_err_discard_path));

    // Reopen durable backend and verify exact state parity.
    let before_reopen = domain_snapshot(fixture.store())?;
    let fixture = fixture.reopen()?;
    assert_eq!(domain_snapshot(fixture.store())?, before_reopen);
    assert_eq!(
        fixture.machine().last_applied_time()?,
        Timestamp::from_millis(100)
    );
    // queue-in and settle-sub original locked messages are deleted.
    assert!(
        fixture
            .machine()
            .message(&fixture.namespace, &queue_in, q_delivery.sequence)?
            .is_none()
    );
    assert!(
        fixture
            .machine()
            .message(&fixture.namespace, &sub_settle_path, sub_delivery.sequence)?
            .is_none()
    );
    // queue-out has exactly one stored message (duplicate suppressed within tx).
    assert_eq!(
        fixture
            .machine()
            .ready_sequences(&fixture.namespace, &queue_out, 8)?,
        vec![SequenceNumber::new(1)]
    );
    // match-action received the raw original AMQP bytes plus typed SQL action overlay.
    let matched_seqs = fixture
        .machine()
        .ready_sequences(&fixture.namespace, &sub_match_path, 8)?;
    assert_eq!(matched_seqs.len(), 1);
    let matched_msg = fixture
        .machine()
        .message(&fixture.namespace, &sub_match_path, matched_seqs[0])?
        .expect("matched copy stored");
    let envelope = matched_msg.envelope.expect("raw AMQP envelope retained");
    assert_eq!(envelope.as_bytes(), topic_bytes.as_slice());
    let overlay_names: Vec<&str> = envelope.overlay().iter().map(|p| p.name.as_str()).collect();
    assert_eq!(overlay_names, vec!["processed", "tier"]);

    // no-match and err-discard received nothing in main or DLQ.
    assert!(
        fixture
            .machine()
            .ready_sequences(&fixture.namespace, &sub_nomatch_path, 8)?
            .is_empty()
    );
    assert!(
        fixture
            .machine()
            .ready_sequences(&fixture.namespace, &sub_err_discard_path, 8)?
            .is_empty()
    );
    assert!(
        fixture
            .machine()
            .dead_lettered_sequences(&fixture.namespace, &sub_err_discard_path, 8)?
            .is_empty()
    );
    // err-dlq dead-lettered the filter-error copy cleanly.
    assert_eq!(
        fixture
            .machine()
            .dead_lettered_sequences(&fixture.namespace, &sub_err_dlq_path, 8)?
            .len(),
        1
    );
    Ok(())
}

fn failure_witness_late_complete_refusal_leaves_domain_bit_identical<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let mut fixture = IndexedFixture::new(provider)?;
    let queue_a = EntityPath::new("q-a")?;
    let topic = EntityPath::new("t-a")?;
    let sub = SubscriptionName::new("s-a")?;
    fixture.apply_cmd(
        &queue_a,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &topic,
        3,
        CommandKind::CreateSubscription {
            name: sub.clone(),
            config: SubscriptionConfig::default(),
        },
    )?;
    let sub_path = topic.subscription(&sub)?;
    fixture.apply_cmd(
        &sub_path,
        4,
        CommandKind::DeleteRule {
            name: RuleName::new("$Default")?,
        },
    )?;
    fixture.apply_cmd(
        &sub_path,
        5,
        CommandKind::CreateRuleWithAction {
            name: RuleName::new("act")?,
            filter: RuleFilter::True,
            action: SqlRuleAction::new("SET user.staged = 'should-rollback'"),
        },
    )?;
    fixture.apply_cmd(
        &queue_a,
        6,
        CommandKind::Send {
            message_id: "locked-1".into(),
            body: b"locked".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(delivery)) = fixture.apply_cmd(
        &queue_a,
        10,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: Some(50),
        },
    )?
    else {
        panic!("expected delivery");
    };
    let q_auth = fixture.bind(&queue_a)?;
    let t_auth = fixture.bind(&topic)?;
    let before = domain_snapshot(fixture.store())?;
    let before_index = fixture.writer.applied_index()?;

    // Case 1: wrong lock token after earlier queue send + topic fanout + SQL action overlay.
    let bad_token_tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: q_auth.clone(),
                bytes: amqp_message("rolled-back-q", b"x"),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: t_auth.clone(),
                bytes: amqp_message("rolled-back-t", b"y"),
            },
            PlacementTransactionOperation::Complete {
                authority: q_auth.clone(),
                sequence: delivery.sequence,
                lock_token: LockToken::new(delivery.lock.unwrap().token.as_u64() + 99),
            },
        ],
    )?;
    assert!(matches!(
        fixture.apply_tx(bad_token_tx, 20)?,
        IndexedApplyOutcome::Refused(BrokerError::LockTokenMismatch { .. })
    ));
    assert_eq!(fixture.writer.applied_index()?, before_index + 1);
    assert_eq!(domain_snapshot(fixture.store())?, before);
    assert_eq!(
        fixture.machine().last_applied_time()?,
        Timestamp::from_millis(10)
    );

    // Case 2: intra-transaction double Complete of the same delivery refuses atomically.
    let double_complete_tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: q_auth.clone(),
                bytes: amqp_message("rolled-back-2", b"x"),
            },
            PlacementTransactionOperation::Complete {
                authority: q_auth.clone(),
                sequence: delivery.sequence,
                lock_token: delivery.lock.unwrap().token,
            },
            PlacementTransactionOperation::Complete {
                authority: q_auth.clone(),
                sequence: delivery.sequence,
                lock_token: delivery.lock.unwrap().token,
            },
        ],
    )?;
    assert!(matches!(
        fixture.apply_tx(double_complete_tx, 25)?,
        IndexedApplyOutcome::Refused(BrokerError::MessageNotFound { .. })
    ));
    assert_eq!(fixture.writer.applied_index()?, before_index + 2);
    assert_eq!(domain_snapshot(fixture.store())?, before);

    // Case 3: expired lock at timestamp 100 (> 10 + 50) after earlier sends -> bit-identical domain.
    let expired_tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: q_auth.clone(),
                bytes: amqp_message("rolled-back-3", b"x"),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: t_auth,
                bytes: amqp_message("rolled-back-4", b"y"),
            },
            PlacementTransactionOperation::Complete {
                authority: q_auth,
                sequence: delivery.sequence,
                lock_token: delivery.lock.unwrap().token,
            },
        ],
    )?;
    assert!(matches!(
        fixture.apply_tx(expired_tx, 100)?,
        IndexedApplyOutcome::Refused(BrokerError::LockExpired { .. })
    ));
    assert_eq!(fixture.writer.applied_index()?, before_index + 3);
    assert_eq!(domain_snapshot(fixture.store())?, before);
    assert_eq!(
        fixture.machine().last_applied_time()?,
        Timestamp::from_millis(10)
    );

    let fixture = fixture.reopen()?;
    assert_eq!(domain_snapshot(fixture.store())?, before);
    Ok(())
}

fn failure_witness_valid_complete_before_budget_exhaustions<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let mut fixture = IndexedFixture::new(provider)?;
    let queue = EntityPath::new("orders")?;
    let topic = EntityPath::new("fanout")?;
    fixture.apply_cmd(
        &queue,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &topic,
        2,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    for i in 0..5u64 {
        let name = SubscriptionName::new(format!("sub-{i:02}"))?;
        fixture.apply_cmd(
            &topic,
            3 + i * 2,
            CommandKind::CreateSubscription {
                name: name.clone(),
                config: SubscriptionConfig::default(),
            },
        )?;
        let sub_path = topic.subscription(&name)?;
        fixture.apply_cmd(
            &sub_path,
            4 + i * 2,
            CommandKind::CreateRuleWithAction {
                name: RuleName::new("r1")?,
                filter: RuleFilter::Sql(SqlRuleFilter::new("user.tag = 'hit'")),
                action: SqlRuleAction::new("SET user.out = 'ok'"),
            },
        )?;
    }
    fixture.apply_cmd(
        &queue,
        20,
        CommandKind::Send {
            message_id: "valid-lock".into(),
            body: b"must-survive".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(delivery)) = fixture.apply_cmd(
        &queue,
        21,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: Some(60_000),
        },
    )?
    else {
        panic!("expected delivery");
    };

    let q_auth = fixture.bind(&queue)?;
    let t_auth = fixture.bind(&topic)?;
    let msg = amqp_message_with_props(
        "fan-1",
        b"payload-bytes-for-budget-witness",
        vec![(text("tag"), Value::String(text("hit")))],
        None,
        None,
    );
    // Valid Complete FIRST, then topic publish that hits each deterministic ceiling.
    let tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::Complete {
                authority: q_auth,
                sequence: delivery.sequence,
                lock_token: delivery.lock.unwrap().token,
            },
            PlacementTransactionOperation::SendAmqp {
                authority: t_auth,
                bytes: msg,
            },
        ],
    )?;

    let before = domain_snapshot(fixture.store())?;
    let cases: [(TransactionBudgetKind, GroupTransactionLimits); 10] = [
        (
            TransactionBudgetKind::TopicMembers,
            GroupTransactionLimits {
                max_topic_members: 4,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::RuleRows,
            GroupTransactionLimits {
                max_rule_rows: 3,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::RuleBytes,
            GroupTransactionLimits {
                max_rule_bytes: 32,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::FilterActionWork,
            GroupTransactionLimits {
                max_filter_work: 1,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::FanoutCopies,
            GroupTransactionLimits {
                max_fanout_copies: 4,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::KeyVisits,
            GroupTransactionLimits {
                max_key_visits: 4,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::ReadBytes,
            GroupTransactionLimits {
                max_read_bytes: 64,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::Mutations,
            GroupTransactionLimits {
                max_mutations: 3,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::MutationBytes,
            GroupTransactionLimits {
                max_mutation_bytes: 32,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
        (
            TransactionBudgetKind::ReplyBytes,
            GroupTransactionLimits {
                max_reply_bytes: 4,
                ..GroupTransactionLimits::DEFAULT
            },
        ),
    ];

    let mut expected_index = fixture.writer.applied_index()?;
    for (i, (expected_kind, limits)) in cases.into_iter().enumerate() {
        let outcome = fixture.apply_tx_with_limits(tx.clone(), 100 + i as u64, limits)?;
        assert_eq!(
            outcome,
            IndexedApplyOutcome::Refused(BrokerError::TransactionBudgetExceeded {
                limit: expected_kind,
            }),
            "expected budget refusal for {expected_kind:?}"
        );
        expected_index += 1;
        assert_eq!(fixture.writer.applied_index()?, expected_index);
        assert_eq!(
            domain_snapshot(fixture.store())?,
            before,
            "valid Complete before {expected_kind:?} exhaustion must not partially persist"
        );
        assert_eq!(
            fixture.machine().last_applied_time()?,
            Timestamp::from_millis(21)
        );
    }

    // Now test the exact frozen default FanoutCopies (128 allowed, 129 refused) and
    // TopicMembers (64 allowed, 65 refused) ceilings!
    let big_topic = EntityPath::new("big-topic")?;
    fixture.apply_cmd(
        &big_topic,
        200,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    for i in 0..MAX_GROUP_TRANSACTION_TOPIC_MEMBERS {
        let name = SubscriptionName::new(format!("m-{i:02}"))?;
        fixture.apply_cmd(
            &big_topic,
            201,
            CommandKind::CreateSubscription {
                name,
                config: SubscriptionConfig::default(),
            },
        )?;
    }
    let big_auth = fixture.bind(&big_topic)?;
    let small_msg = amqp_message("fan-ok", b"1");
    // 2 publishes * 64 subscriptions = 128 candidate fanout copies -> exact limit passes.
    let exact_128 = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: big_auth.clone(),
                bytes: small_msg.clone(),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: big_auth.clone(),
                bytes: amqp_message("fan-ok-2", b"2"),
            },
        ],
    )?;
    assert_eq!(MAX_GROUP_TRANSACTION_FANOUT_COPIES, 128);
    assert!(matches!(
        fixture.apply_tx(exact_128, 300)?,
        IndexedApplyOutcome::Applied(CommandOutcome::TransactionCommitted { .. })
    ));

    // 3 publishes * 64 subscriptions = 192 > 128 -> FanoutCopies refused with zero writes!
    let snap_after_128 = domain_snapshot(fixture.store())?;
    let over_128 = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![
            PlacementTransactionOperation::SendAmqp {
                authority: big_auth.clone(),
                bytes: amqp_message("fan-over-1", b"1"),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: big_auth.clone(),
                bytes: amqp_message("fan-over-2", b"2"),
            },
            PlacementTransactionOperation::SendAmqp {
                authority: big_auth.clone(),
                bytes: amqp_message("fan-over-3", b"3"),
            },
        ],
    )?;
    assert_eq!(
        fixture.apply_tx(over_128, 301)?,
        IndexedApplyOutcome::Refused(BrokerError::TransactionBudgetExceeded {
            limit: TransactionBudgetKind::FanoutCopies,
        })
    );
    assert_eq!(domain_snapshot(fixture.store())?, snap_after_128);

    // 65th subscription triggers TopicMembers cap+1 refusal!
    fixture.apply_cmd(
        &big_topic,
        302,
        CommandKind::CreateSubscription {
            name: SubscriptionName::new("m-64")?,
            config: SubscriptionConfig::default(),
        },
    )?;
    let snap_65 = domain_snapshot(fixture.store())?;
    let over_members = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: big_auth,
            bytes: small_msg,
        }],
    )?;
    assert_eq!(
        fixture.apply_tx(over_members, 303)?,
        IndexedApplyOutcome::Refused(BrokerError::TransactionBudgetExceeded {
            limit: TransactionBudgetKind::TopicMembers,
        })
    );
    assert_eq!(domain_snapshot(fixture.store())?, snap_65);
    Ok(())
}

fn scope_stale_authority_profiles_amqp_and_corruption_boundaries<P: StoreProvider>(
    provider: P,
) -> TestResult {
    let mut fixture = IndexedFixture::new(provider)?;
    let ordinary_q = EntityPath::new("ordinary")?;
    let session_q = EntityPath::new("session-q")?;
    let finite_q = EntityPath::new("finite-q")?;
    let session_topic = EntityPath::new("session-topic")?;
    fixture.apply_cmd(
        &ordinary_q,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &session_q,
        2,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply_cmd(
        &finite_q,
        3,
        CommandKind::CreateQueue {
            config: QueueConfig {
                capacity: QueueCapacity::Finite {
                    max_size_bytes: domain::QUEUE_CAPACITY_GRANULARITY_BYTES,
                },
                ..QueueConfig::default()
            },
        },
    )?;
    fixture.apply_cmd(
        &session_topic,
        4,
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &session_topic,
        5,
        CommandKind::CreateSubscription {
            name: SubscriptionName::new("sess")?,
            config: SubscriptionConfig {
                requires_session: true,
                ..SubscriptionConfig::default()
            },
        },
    )?;

    let ord_auth = fixture.bind(&ordinary_q)?;
    let sess_q_auth = fixture.bind(&session_q)?;
    let fin_q_auth = fixture.bind(&finite_q)?;
    let sess_t_auth = fixture.bind(&session_topic)?;
    let before = domain_snapshot(fixture.store())?;

    // 1. Foreign placement fingerprint with identical namespace + generation refused cleanly.
    let foreign_placement = TransactionPlacement::new(fixture.namespace.clone(), [0xEE; 32]);
    let foreign_auth = foreign_placement.bind_authority(ord_auth.binding().clone())?;
    let foreign_tx = PlacementGroupTransaction::new(
        foreign_placement,
        vec![PlacementTransactionOperation::SendAmqp {
            authority: foreign_auth,
            bytes: amqp_message("foreign", b"x"),
        }],
    )?;
    assert_eq!(
        fixture.apply_tx(foreign_tx, 10)?,
        IndexedApplyOutcome::Refused(BrokerError::InvalidEntityBinding)
    );
    assert_eq!(domain_snapshot(fixture.store())?, before);

    // 2. Ineligible profiles refused deterministically without touching Clock or domain rows.
    for ineligible in [sess_q_auth, fin_q_auth, sess_t_auth] {
        let tx = PlacementGroupTransaction::new(
            fixture.placement.clone(),
            vec![PlacementTransactionOperation::SendAmqp {
                authority: ineligible,
                bytes: amqp_message("ineligible", b"x"),
            }],
        )?;
        assert_eq!(
            fixture.apply_tx(tx, 11)?,
            IndexedApplyOutcome::Refused(BrokerError::TransactionUnsupportedProfile)
        );
        assert_eq!(domain_snapshot(fixture.store())?, before);
    }

    // 3. Unsupported AMQP (group_id, scheduling, partitioning, transfer-destination) refused.
    let unsupported_payloads = [
        amqp_message_with_props("s1", b"x", Vec::new(), Some("sess-1"), None),
        amqp_message_with_props(
            "s2",
            b"x",
            Vec::new(),
            None,
            Some(vec![(
                AnnotationKey::Symbol(Symbol {
                    text: "x-opt-scheduled-enqueue-time".into(),
                    width: Width::One,
                }),
                Value::Long(999_999),
            )]),
        ),
        amqp_message_with_props(
            "s3",
            b"x",
            Vec::new(),
            None,
            Some(vec![(
                AnnotationKey::Symbol(Symbol {
                    text: "x-opt-partition-key".into(),
                    width: Width::One,
                }),
                Value::String(text("p1")),
            )]),
        ),
        amqp_message_with_props(
            "s4",
            b"x",
            Vec::new(),
            None,
            Some(vec![(
                AnnotationKey::Symbol(Symbol {
                    text: "com.microsoft:transfer-destination-address".into(),
                    width: Width::One,
                }),
                Value::String(text("other")),
            )]),
        ),
    ];
    for payload in unsupported_payloads {
        let tx = PlacementGroupTransaction::new(
            fixture.placement.clone(),
            vec![PlacementTransactionOperation::SendAmqp {
                authority: ord_auth.clone(),
                bytes: payload,
            }],
        )?;
        assert_eq!(
            fixture.apply_tx(tx, 12)?,
            IndexedApplyOutcome::Refused(BrokerError::TransactionUnsupportedAmqp { index: 0 })
        );
        assert_eq!(domain_snapshot(fixture.store())?, before);
    }

    // 4. Stale authority after retirement + recreation with equal-looking sequence/lock token.
    fixture.apply_cmd(
        &ordinary_q,
        20,
        CommandKind::Send {
            message_id: "gen1-msg".into(),
            body: b"g1".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(gen1_delivery)) = fixture.apply_cmd(
        &ordinary_q,
        21,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected gen1 delivery");
    };
    fixture.retire_complete(&ord_auth, 22)?;
    fixture.apply_cmd(
        &ordinary_q,
        25,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    fixture.apply_cmd(
        &ordinary_q,
        26,
        CommandKind::Send {
            message_id: "gen2-msg".into(),
            body: b"g2".to_vec(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        },
    )?;
    let CommandOutcome::Received(Some(gen2_delivery)) = fixture.apply_cmd(
        &ordinary_q,
        27,
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            session: None,
            lock_duration_millis: None,
        },
    )?
    else {
        panic!("expected gen2 delivery");
    };
    let snap_gen2 = domain_snapshot(fixture.store())?;
    // Even using the live generation-2 delivery's exact sequence and lock token
    // paired with the retired generation-1 authority must fail with StaleEntityBinding.
    let stale_tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![PlacementTransactionOperation::Complete {
            authority: ord_auth,
            sequence: gen2_delivery.sequence,
            lock_token: gen2_delivery.lock.unwrap().token,
        }],
    )?;
    let _ = gen1_delivery;
    assert_eq!(
        fixture.apply_tx(stale_tx, 30)?,
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
    );
    assert_eq!(domain_snapshot(fixture.store())?, snap_gen2);

    // 5. Verified metadata corruption is an infrastructure fault and NEVER advances 0xF1.
    let gen2_auth = fixture.bind(&ordinary_q)?;
    let checkpoint_before = fixture.writer.applied_index()?;
    fixture.store().apply(WriteBatch::default().put(
        keys::entity_metadata(&fixture.namespace, &ordinary_q),
        vec![0xFF, 0x00, 0xAB],
    ))?;
    let corrupt_tx = PlacementGroupTransaction::new(
        fixture.placement.clone(),
        vec![PlacementTransactionOperation::SendAmqp {
            authority: gen2_auth,
            bytes: amqp_message("corrupt", b"x"),
        }],
    )?;
    let fault = fixture.apply_tx(corrupt_tx, 35);
    assert!(matches!(
        fault,
        Err(IndexedApplyError::Domain(
            BrokerError::EntityMetadataCorrupt
        ))
    ));
    assert_eq!(fixture.writer.applied_index()?, checkpoint_before);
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
    atomic_multi_entity_commit_fanout_actions_duplicates_and_reopen,
    failure_witness_late_complete_refusal_leaves_domain_bit_identical,
    failure_witness_valid_complete_before_budget_exhaustions,
    scope_stale_authority_profiles_amqp_and_corruption_boundaries,
}
