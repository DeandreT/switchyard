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
