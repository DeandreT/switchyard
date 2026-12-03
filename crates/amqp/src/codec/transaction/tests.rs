use crate::{Accepted, Error, ErrorCondition, Fields, Modified, Rejected, Released, decode_value};

use super::super::take_described;
use super::*;

fn id(length: usize) -> TransactionId {
    TransactionId::new(Binary::from(vec![7; length])).unwrap()
}

fn wire(value: Value) -> Value {
    decode_value(&serde_amqp::to_vec(&value).unwrap()).unwrap()
}

#[test]
fn transaction_values_use_exact_numeric_descriptors() {
    let coordinator =
        Coordinator::new(Some(Array::from(vec![Symbol::from(LOCAL_TRANSACTIONS)]))).unwrap();
    let value = wire(coordinator.to_value());
    assert_eq!(take_described(value.clone()).unwrap().0, 0x30);
    assert_eq!(Coordinator::from_value(value).unwrap(), coordinator);

    // Independently spell the list0 form clients send as an AMQP-value
    // section's body, then exercise the peer decoder before typed parsing.
    let declare_bytes = [0x00, 0x53, 0x31, 0x45];
    assert_eq!(
        Control::from_value(decode_value(&declare_bytes).unwrap()).unwrap(),
        Control::Declare
    );
    assert_eq!(
        serde_amqp::to_vec(&Control::Declare.to_value()).unwrap(),
        declare_bytes
    );

    for fail in [false, true] {
        let discharge = Control::Discharge { id: id(16), fail };
        let value = wire(discharge.to_value());
        assert_eq!(take_described(value.clone()).unwrap().0, 0x32);
        assert_eq!(Control::from_value(value).unwrap(), discharge);
    }
    let declared = Declared { id: id(16) };
    let value = wire(declared.to_value());
    assert_eq!(take_described(value.clone()).unwrap().0, 0x33);
    assert_eq!(Declared::from_value(value).unwrap(), declared);

    for outcome in [
        None,
        Some(Outcome::Accepted(Accepted)),
        Some(Outcome::Rejected(Rejected {
            error: Some(Error::new(
                ErrorCondition::Custom(Symbol::from("amqp:transaction:rollback")),
                "rollback",
                None,
            )),
        })),
        Some(Outcome::Released(Released)),
        Some(Outcome::Modified(Modified {
            delivery_failed: Some(true),
            undeliverable_here: Some(false),
            message_annotations: Some(Fields::from_iter([(
                Symbol::from("reason"),
                Value::Uint(8),
            )])),
        })),
    ] {
        let state = TransactionalState {
            id: id(16),
            outcome,
        };
        let value = wire(state.to_value().unwrap());
        assert_eq!(take_described(value.clone()).unwrap().0, 0x34);
        assert_eq!(TransactionalState::from_value(value).unwrap(), state);
    }
}

fn symbolic(name: &str, fields: Vec<Value>) -> Value {
    Value::Described(Box::new(serde_amqp::described::Described {
        descriptor: Descriptor::Name(Symbol::from(name)),
        value: Value::List(fields),
    }))
}

#[test]
fn scalar_capability_and_symbolic_descriptors_follow_the_standard() {
    let mut coordinator = vec![0x00, 0x53, 0x30, 0xc0, 0x1a, 1, 0xa3, 0x17];
    coordinator.extend_from_slice(b"amqp:local-transactions");
    let value = decode_value(&coordinator).unwrap();
    let expected =
        Coordinator::new(Some(Array::from(vec![Symbol::from(LOCAL_TRANSACTIONS)]))).unwrap();
    assert_eq!(Coordinator::from_value(value).unwrap(), expected);
    assert_eq!(
        Coordinator::from_value(wire(symbolic(
            "amqp:coordinator:list",
            vec![Value::Symbol(Symbol::from(LOCAL_TRANSACTIONS))]
        )))
        .unwrap(),
        expected,
    );
    assert_eq!(
        Coordinator::new(Some(Array::from(Vec::new()))).unwrap(),
        Coordinator::default()
    );
    assert_eq!(
        Control::from_value(wire(symbolic("amqp:declare:list", vec![]))).unwrap(),
        Control::Declare
    );
    let value = wire(symbolic(
        "amqp:discharge:list",
        vec![Value::Binary(id(4).0)],
    ));
    assert_eq!(
        Control::from_value(value).unwrap(),
        Control::Discharge {
            id: id(4),
            fail: false
        }
    );
    let value = wire(symbolic("amqp:declared:list", vec![Value::Binary(id(4).0)]));
    assert_eq!(Declared::from_value(value).unwrap(), Declared { id: id(4) });
    let value = wire(symbolic(
        "amqp:transactional-state:list",
        vec![
            Value::Binary(id(4).0),
            symbolic("amqp:released:list", vec![]),
        ],
    ));
    assert_eq!(
        TransactionalState::from_value(value).unwrap(),
        TransactionalState {
            id: id(4),
            outcome: Some(Outcome::Released(Released))
        },
    );
}

#[test]
fn invalid_fields_global_ids_and_overlong_ids_refuse() {
    let id_value = Value::Binary(id(1).0);
    for value in [
        described(DECLARE, Value::List(vec![Value::String("global".into())])),
        described(DISCHARGE, Value::List(vec![])),
        described(
            DISCHARGE,
            Value::List(vec![Value::String("wrong type".into())]),
        ),
        described(
            DISCHARGE,
            Value::List(vec![id_value.clone(), Value::Ubyte(1)]),
        ),
        described(
            DISCHARGE,
            Value::List(vec![id_value.clone(), Value::Null, Value::Null]),
        ),
    ] {
        assert!(Control::from_value(wire(value)).is_err());
    }
    for length in [0, MAX_TRANSACTION_ID_BYTES + 1] {
        let fields = Value::List(vec![Value::Binary(Binary::from(vec![0; length]))]);
        assert!(Declared::from_value(wire(described(DECLARED, fields))).is_err());
    }
    assert_eq!(
        id(MAX_TRANSACTION_ID_BYTES).as_bytes().len(),
        MAX_TRANSACTION_ID_BYTES
    );

    for symbol in [String::new(), "s".repeat(MAX_CAPABILITY_BYTES + 1)] {
        let capabilities = Some(Array::from(vec![Symbol::from(symbol)]));
        let value = described(COORDINATOR, Value::List(vec![symbol_array(&capabilities)]));
        assert!(Coordinator::from_value(wire(value)).is_err());
    }
    let capabilities = Some(Array::from(vec![
        Symbol::from("local");
        MAX_CAPABILITIES + 1
    ]));
    assert!(Coordinator::new(capabilities).is_err());
    assert!(
        Coordinator::from_value(described(
            COORDINATOR,
            Value::List(vec![Value::Symbol(Symbol::from("locál"))]),
        ))
        .is_err()
    );
}

#[test]
fn transactional_wrappers_cannot_enter_ordinary_admission_or_nest_recursively() {
    let coordinator = wire(Coordinator::default().to_value());
    assert!(super::super::target_from_value(coordinator).is_err());
    let state = TransactionalState {
        id: id(16),
        outcome: Some(Outcome::Accepted(Accepted)),
    };
    let state = wire(state.to_value().unwrap());
    assert!(delivery_state_from_value(state.clone()).is_err());
    let declared = wire(Declared { id: id(16) }.to_value());
    assert!(delivery_state_from_value(declared.clone()).is_err());
    for outcome in [
        state,
        declared,
        described(ACCEPTED, Value::List(vec![Value::Bool(true)])),
        described(
            REJECTED,
            Value::List(vec![described(
                ERROR,
                Value::List(vec![
                    Value::Symbol(Symbol::from("amqp:internal-error")),
                    Value::Null,
                    Value::Null,
                    Value::Bool(false),
                ]),
            )]),
        ),
    ] {
        let value = described(
            TRANSACTIONAL_STATE,
            Value::List(vec![Value::Binary(id(1).0), outcome]),
        );
        assert!(TransactionalState::from_value(wire(value)).is_err());
    }
}

#[test]
fn complete_ordinary_frames_do_not_accept_transaction_types() {
    use super::super::{ATTACH, DISPOSITION, TRANSFER, decode_frame};
    let state = TransactionalState {
        id: id(2),
        outcome: None,
    }
    .to_value()
    .unwrap();
    for (descriptor, fields, expected) in [
        (
            ATTACH,
            vec![
                Value::String("control".into()),
                Value::Uint(0),
                Value::Bool(false),
                Value::Null,
                Value::Null,
                Value::Null,
                Coordinator::default().to_value(),
            ],
            "terminus is not an AMQP target",
        ),
        (
            TRANSFER,
            vec![
                Value::Uint(0),
                Value::Uint(0),
                Value::Binary(Binary::from(vec![1])),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                state.clone(),
            ],
            "unknown delivery state",
        ),
        (
            DISPOSITION,
            vec![
                Value::Bool(true),
                Value::Uint(0),
                Value::Null,
                Value::Bool(true),
                state,
            ],
            "unknown delivery state",
        ),
    ] {
        let performative = serde_amqp::to_vec(&described(descriptor, Value::List(fields))).unwrap();
        let mut frame = u32::try_from(8 + performative.len())
            .unwrap()
            .to_be_bytes()
            .to_vec();
        frame.extend_from_slice(&[2, 0, 0, 0]);
        frame.extend(performative);
        let error = decode_frame(&frame).unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}
