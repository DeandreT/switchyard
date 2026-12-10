use super::*;
use domain::{EntityPath, LockToken, SequenceNumber};

fn namespace(value: &str) -> NamespaceName {
    NamespaceName::new(value).unwrap()
}

fn binding(namespace: &NamespaceName, path: &str) -> EntityBinding {
    crate::broker::test_binding(namespace.clone(), EntityPath::new(path).unwrap())
}

fn send(bytes: usize) -> Result<TransactionOperation> {
    Ok(TransactionOperation::SendAmqp {
        bytes: vec![0; bytes],
    })
}

#[test]
fn connection_and_primary_scope_are_checked_and_failed_stage_marks_for_rollback() {
    let namespace = namespace("tenant");
    let connection = Registry::new(namespace.clone());
    let other_connection = Registry::new(namespace.clone());
    let now = Instant::now();
    let controller = connection.controller().unwrap();
    let other_controller = other_connection.controller().unwrap();
    let id = controller.declare(now).unwrap();
    let other_id = other_controller.declare(now).unwrap();
    assert_ne!(id, other_id);
    let primary = binding(&namespace, "first");
    assert!(matches!(
        other_connection.stage(&id, primary.clone(), send(1), now),
        Err(Refusal::Unknown)
    ));
    assert!(matches!(
        connection.stage(
            &controller.declare(now).unwrap(),
            binding(&NamespaceName::new("another").unwrap(), "first"),
            send(1),
            now
        ),
        Err(Refusal::Scope)
    ));
    connection.stage(&id, primary, send(1), now).unwrap();
    assert!(matches!(
        connection.stage(&id, binding(&namespace, "second"), send(1), now),
        Err(Refusal::Scope)
    ));
    assert!(matches!(
        controller.discharge(&id, false, now),
        Err(Refusal::Rollback)
    ));
    assert!(matches!(
        controller.discharge(&id, false, now),
        Err(Refusal::Rollback)
    ));
    assert!(matches!(
        controller.discharge(&id, true, now),
        Err(Refusal::Reused)
    ));
}

#[test]
fn exact_limits_and_lease_release_keep_registry_bounded() {
    let namespace = namespace("tenant");
    let connection = Registry::new(namespace.clone());
    let controller = connection.controller().unwrap();
    let now = Instant::now();
    let ids: Vec<_> = (0..MAX_ACTIVE)
        .map(|_| controller.declare(now).unwrap())
        .collect();
    assert!(matches!(controller.declare(now), Err(Refusal::Capacity)));
    let primary = binding(&namespace, "orders");
    connection
        .stage(
            &ids[0],
            primary.clone(),
            send(MAX_TRANSACTION_SEND_BYTES),
            now,
        )
        .unwrap();
    for sequence in 1..MAX_TRANSACTION_OPERATIONS {
        connection
            .stage(
                &ids[0],
                primary.clone(),
                Ok(TransactionOperation::Complete {
                    binding: primary.clone(),
                    sequence: SequenceNumber::new(sequence as u64),
                    lock_token: LockToken::new(1),
                }),
                now,
            )
            .unwrap();
    }
    assert!(matches!(
        connection.stage(&ids[0], primary.clone(), send(0), now),
        Err(Refusal::Capacity)
    ));
    assert!(matches!(
        connection.stage(&ids[1], primary, send(MAX_TRANSACTION_SEND_BYTES + 1), now),
        Err(Refusal::Capacity)
    ));
    connection.expire(now + LEASE);
    assert!(matches!(
        controller.discharge(&ids[0], true, now + LEASE),
        Err(Refusal::Expired)
    ));
    assert!(controller.declare(now + LEASE).is_ok());
}

#[test]
fn duplicate_discharge_never_reuses_the_original_and_close_discards_staged_work() {
    let namespace = namespace("tenant");
    let registry = Registry::new(namespace.clone());
    let controller = registry.controller().unwrap();
    let now = Instant::now();
    let id = controller.declare(now).unwrap();
    registry
        .stage(&id, binding(&namespace, "orders"), send(1), now)
        .unwrap();
    let Discharge::Apply { original, .. } = controller.discharge(&id, false, now).unwrap() else {
        panic!("expected one original");
    };
    assert!(matches!(
        controller.discharge(&id, false, now),
        Err(Refusal::Busy)
    ));
    assert!(matches!(
        controller.discharge(&id, true, now),
        Err(Refusal::Busy)
    ));
    original.finish(Ok(())).unwrap();
    assert!(matches!(
        controller.discharge(&id, false, now),
        Ok(Discharge::Done)
    ));
    assert!(matches!(
        controller.discharge(&id, true, now),
        Err(Refusal::Reused)
    ));

    let ambiguous = controller.declare(now).unwrap();
    registry
        .stage(&ambiguous, binding(&namespace, "orders"), send(1), now)
        .unwrap();
    let Discharge::Apply { original, .. } = controller.discharge(&ambiguous, false, now).unwrap()
    else {
        panic!("expected one original");
    };
    drop(original);
    assert!(matches!(
        controller.discharge(&ambiguous, false, now),
        Err(Refusal::Broker(BrokerRejection::MutationOutcomeUnknown))
    ));
    let aborted = controller.declare(now).unwrap();
    assert!(matches!(
        controller.discharge(&aborted, true, now),
        Ok(Discharge::Done)
    ));
    assert!(matches!(
        controller.discharge(&aborted, true, now),
        Ok(Discharge::Done)
    ));
    let closing = controller.declare(now).unwrap();
    registry
        .stage(&closing, binding(&namespace, "orders"), send(1), now)
        .unwrap();
    registry.close();
    assert!(matches!(
        controller.discharge(&closing, false, now),
        Err(Refusal::Unknown)
    ));
    assert!(matches!(controller.declare(now), Err(Refusal::Unknown)));
}

fn placement(ns: &str, byte: u8) -> TransactionPlacement {
    TransactionPlacement::new(namespace(ns), [byte; 32])
}

fn queue_pair_different_generations(
    ns: &NamespaceName,
    path: &str,
) -> (EntityBinding, EntityBinding) {
    let entity = EntityPath::new(path).unwrap();
    let machine = domain::StateMachine::new(storage::MemoryStore::default());
    machine
        .apply(&domain::Command::new(
            ns.clone(),
            entity.clone(),
            domain::Timestamp::from_millis(1),
            domain::CommandKind::CreateQueue {
                config: domain::QueueConfig::default(),
            },
        ))
        .unwrap();
    let first = machine.bind_entity(ns, &entity).unwrap();
    let domain::CommandOutcome::EntityRetirementStarted { generation } = machine
        .apply_bound(&domain::BoundCommand::new(
            first.clone(),
            domain::Command::new(
                ns.clone(),
                entity.clone(),
                domain::Timestamp::from_millis(2),
                domain::CommandKind::BeginEntityRetirement,
            ),
        ))
        .unwrap()
    else {
        panic!("expected retirement start");
    };
    loop {
        let outcome = machine
            .apply(&domain::Command::new(
                ns.clone(),
                entity.clone(),
                domain::Timestamp::from_millis(3),
                domain::CommandKind::ContinueEntityRetirement { generation },
            ))
            .unwrap();
        if matches!(
            outcome,
            domain::CommandOutcome::EntityRetirementProgress { complete: true, .. }
        ) {
            break;
        }
    }
    machine
        .apply(&domain::Command::new(
            ns.clone(),
            entity.clone(),
            domain::Timestamp::from_millis(4),
            domain::CommandKind::CreateQueue {
                config: domain::QueueConfig::default(),
            },
        ))
        .unwrap();
    let second = machine.bind_entity(ns, &entity).unwrap();
    assert_ne!(first, second);
    (first, second)
}

#[test]
fn placement_group_stages_up_to_sixteen_targets_and_rejects_cap_plus_one() {
    let ns = namespace("tenant");
    let group = placement("tenant", 0x42);
    let registry = Registry::new_placement_group(group.clone());
    assert_eq!(registry.placement(), Some(&group));
    let controller = registry.controller().unwrap();
    let now = Instant::now();

    let tx = controller.declare(now).unwrap();
    for i in 0..MAX_GROUP_TRANSACTION_TARGETS {
        let target = binding(&ns, &format!("q-{i}"));
        registry.stage(&tx, target, send(4), now).unwrap();
    }
    // 17th distinct target fails with Capacity and marks rollback-only.
    let overflow = binding(&ns, "q-overflow");
    assert!(matches!(
        registry.stage(&tx, overflow, send(4), now),
        Err(Refusal::Capacity)
    ));
    assert!(matches!(
        controller.discharge(&tx, false, now),
        Err(Refusal::Rollback)
    ));

    // Exact 16 targets + 32 operations builds one PlacementGroupTransaction with canonical permissions.
    let exact = controller.declare(now).unwrap();
    for i in 0..MAX_GROUP_TRANSACTION_TARGETS {
        let target = binding(&ns, &format!("exact-{i}"));
        registry
            .stage(&exact, target.clone(), send(4), now)
            .unwrap();
        registry
            .stage(
                &exact,
                target.clone(),
                Ok(TransactionOperation::Complete {
                    binding: target,
                    sequence: SequenceNumber::new(i as u64 + 1),
                    lock_token: LockToken::new(i as u64 + 1),
                }),
                now,
            )
            .unwrap();
    }
    // 33rd operation on an already-present target still hits the 32-op ceiling.
    let extra_op_target = binding(&ns, "exact-0");
    assert!(matches!(
        registry.stage(&exact, extra_op_target, send(1), now),
        Err(Refusal::Capacity)
    ));
    assert!(matches!(
        controller.discharge(&exact, false, now),
        Err(Refusal::Rollback)
    ));

    // Exact 32 operations across 16 targets discharges as PlacementGroup.
    let commit = controller.declare(now).unwrap();
    for i in 0..MAX_GROUP_TRANSACTION_TARGETS {
        let target = binding(&ns, &format!("ok-{i}"));
        registry
            .stage(&commit, target.clone(), send(4), now)
            .unwrap();
        registry
            .stage(
                &commit,
                target.clone(),
                Ok(TransactionOperation::Complete {
                    binding: target,
                    sequence: SequenceNumber::new(i as u64 + 1),
                    lock_token: LockToken::new(i as u64 + 1),
                }),
                now,
            )
            .unwrap();
    }
    let Discharge::Apply {
        plan:
            DischargePlan::PlacementGroup {
                transaction,
                permissions,
            },
        original,
        ..
    } = controller.discharge(&commit, false, now).unwrap()
    else {
        panic!("expected placement-group discharge plan");
    };
    assert_eq!(transaction.targets().len(), MAX_GROUP_TRANSACTION_TARGETS);
    assert_eq!(
        transaction.operations().len(),
        MAX_GROUP_TRANSACTION_OPERATIONS
    );
    assert_eq!(permissions.len(), MAX_GROUP_TRANSACTION_TARGETS);
    assert!(permissions.iter().all(|(_, send, listen)| *send && *listen));
    original.finish(Ok(())).unwrap();
}

#[test]
fn placement_group_rejects_conflicting_binding_shadow_and_byte_overflow() {
    let ns = namespace("tenant");
    let group = placement("tenant", 0x55);
    let registry = Registry::new_placement_group(group);
    let controller = registry.controller().unwrap();
    let now = Instant::now();

    let (gen1, gen2) = queue_pair_different_generations(&ns, "orders");
    let tx_conflict = controller.declare(now).unwrap();
    registry.stage(&tx_conflict, gen1, send(4), now).unwrap();
    assert!(matches!(
        registry.stage(&tx_conflict, gen2, send(4), now),
        Err(Refusal::Scope)
    ));
    assert!(matches!(
        controller.discharge(&tx_conflict, false, now),
        Err(Refusal::Rollback)
    ));

    // DLQ shadow alias is refused as Scope.
    let tx_shadow = controller.declare(now).unwrap();
    let dlq = binding(&ns, "orders/$deadletterqueue");
    assert!(matches!(
        registry.stage(
            &tx_shadow,
            dlq.clone(),
            Ok(TransactionOperation::Complete {
                binding: dlq,
                sequence: SequenceNumber::new(1),
                lock_token: LockToken::new(1),
            }),
            now,
        ),
        Err(Refusal::Scope)
    ));
    assert!(matches!(
        controller.discharge(&tx_shadow, false, now),
        Err(Refusal::Rollback)
    ));

    // AMQP byte ceiling: exact 256 KiB allowed, +1 refused.
    let tx_bytes = controller.declare(now).unwrap();
    let target = binding(&ns, "bytes");
    registry
        .stage(
            &tx_bytes,
            target.clone(),
            send(MAX_GROUP_TRANSACTION_AMQP_BYTES),
            now,
        )
        .unwrap();
    assert!(matches!(
        registry.stage(&tx_bytes, target, send(1), now),
        Err(Refusal::Capacity)
    ));
    assert!(matches!(
        controller.discharge(&tx_bytes, false, now),
        Err(Refusal::Rollback)
    ));
}

#[test]
fn mark_rollback_only_poisons_only_recognized_live_open_transactions() {
    let ns = namespace("tenant");
    let registry = Registry::new_placement_group(placement("tenant", 0x77));
    let controller = registry.controller().unwrap();
    let now = Instant::now();

    let healthy = controller.declare(now).unwrap();
    let poisoned = controller.declare(now).unwrap();
    let committing = controller.declare(now).unwrap();
    let target = binding(&ns, "orders");
    registry
        .stage(&healthy, target.clone(), send(4), now)
        .unwrap();
    registry
        .stage(&poisoned, target.clone(), send(4), now)
        .unwrap();
    registry.stage(&committing, target, send(4), now).unwrap();

    // Unknown or malformed transaction IDs fail cleanly without poisoning healthy or poisoned.
    let unknown = TransactionId::new(Binary::from(999_999u64.to_be_bytes().to_vec())).unwrap();
    let malformed = TransactionId::new(Binary::from(vec![1, 2, 3])).unwrap();
    assert!(matches!(
        registry.mark_rollback_only(&unknown, now),
        Err(Refusal::Unknown)
    ));
    assert!(matches!(
        registry.mark_rollback_only(&malformed, now),
        Err(Refusal::Unknown)
    ));

    // Poisoning `poisoned` marks only it rollback-only.
    registry.mark_rollback_only(&poisoned, now).unwrap();
    assert!(matches!(
        controller.discharge(&poisoned, false, now),
        Err(Refusal::Rollback)
    ));

    // Already-committing transaction returns Busy and is never mutated.
    let Discharge::Apply { original, .. } = controller.discharge(&committing, false, now).unwrap()
    else {
        panic!("expected committing discharge");
    };
    assert!(matches!(
        registry.mark_rollback_only(&committing, now),
        Err(Refusal::Busy)
    ));
    original.finish(Ok(())).unwrap();
    assert!(matches!(
        registry.mark_rollback_only(&committing, now),
        Err(Refusal::Unknown)
    ));

    // `healthy` remained completely unaffected and can still commit.
    let Discharge::Apply { original, .. } = controller.discharge(&healthy, false, now).unwrap()
    else {
        panic!("expected healthy discharge");
    };
    original.finish(Ok(())).unwrap();
}
