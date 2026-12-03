use domain::{CONTENT_LIMITS, MessageContent, MessageRecordFormat};
use message_content::{
    AnnotationKey, Binary, Body, Content, Field, Header, MessageId, Properties, Symbol, Text,
    Value, Width, decode_content, encode_content,
};

use super::*;

const UUID: [u8; 16] = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];
const BODY: &[u8] = b"original body";

fn text(value: &str) -> Text {
    Text {
        text: value.into(),
        width: Width::One,
    }
}

fn original() -> Content {
    Content {
        header: Some(Header {
            durable: Field::Value(true),
            priority: Field::Null,
            ttl: Field::Value(10_000),
            ..Default::default()
        }),
        properties: Some(Properties {
            message_id: Field::Value(MessageId::Uuid(UUID)),
            user_id: Field::Null,
            to: Field::Value(text("opaque-to-property")),
            subject: Field::Value(text("preserve me")),
            ..Default::default()
        }),
        application_properties: Some(vec![(text("origin"), Value::String(text("kept")))]),
        body: Body::Data(vec![Binary {
            bytes: BODY.to_vec(),
            width: Width::One,
        }]),
        ..Default::default()
    }
}

fn encoded(content: &Content) -> Vec<u8> {
    encode_content(content, CONTENT_LIMITS).unwrap()
}

fn symbolic_body_encoding() -> Vec<u8> {
    // The ordinary encoder emits numeric section descriptors. This valid
    // symbolic spelling will differ if ingress reconstructs the original.
    let canonical = encoded(&original());
    let mut numeric_tail = vec![0x00, 0x53, 0x75, 0xa0, u8::try_from(BODY.len()).unwrap()];
    numeric_tail.extend_from_slice(BODY);
    let mut result = canonical
        .strip_suffix(numeric_tail.as_slice())
        .unwrap()
        .to_vec();
    let descriptor = b"amqp:data:binary";
    result.extend_from_slice(&[0x00, 0xa3, u8::try_from(descriptor.len()).unwrap()]);
    result.extend_from_slice(descriptor);
    result.extend_from_slice(&numeric_tail[3..]);
    let decoded = decode_content(&result, CONTENT_LIMITS).unwrap();
    assert_eq!(decoded, original());
    assert_eq!(encoded(&decoded), canonical);
    assert_ne!(result, canonical);
    result
}

fn amqp(bytes: &[u8]) -> Op {
    Op::SendAmqp {
        bytes: bytes.to_vec(),
    }
}

fn retained_original<P: StoreProvider>(provider: P) {
    let mut queue = Queue::new(provider.open().unwrap(), QueueConfig::default());
    queue.transact(2, vec![send("initial", 1)]).unwrap();
    let token = queue.receive(3, 1);

    let original = symbolic_body_encoding();
    let expected = MessageContent::AmqpTextIds(original.clone())
        .derive()
        .unwrap();
    assert_eq!(
        queue
            .transact(4, vec![complete(&queue.binding, 1, token), amqp(&original)])
            .unwrap(),
        [
            CommandOutcome::Completed,
            CommandOutcome::Sent { sequence: seq(2) }
        ],
    );
    let image = queue.image();
    let binding = queue.binding.clone();
    drop(queue);

    let queue = Queue {
        machine: StateMachine::new(provider.open().unwrap()),
        binding,
    };
    assert_eq!(queue.image(), image);
    assert_eq!(queue.ready(), [seq(2)]);
    assert_eq!(queue.machine.last_applied_time().unwrap(), time(4));
    assert!(
        queue
            .machine
            .message(queue.binding.namespace(), queue.binding.target(), seq(1))
            .unwrap()
            .is_none()
    );
    let message = queue
        .machine
        .message(queue.binding.namespace(), queue.binding.target(), seq(2))
        .unwrap()
        .unwrap();
    assert_eq!(message.format, MessageRecordFormat::V3);
    assert_eq!(message.message_id, expected.message_id);
    assert_eq!(
        message.message_id,
        "Uuid([0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255])"
    );
    assert_eq!(message.expires_at, Some(time(10_004)));
    let envelope = message.envelope.unwrap();
    assert_eq!(envelope.as_bytes(), original);
    assert_eq!(
        envelope.filter_properties().message_id.as_deref(),
        Some("00112233-4455-6677-8899-aabbccddeeff")
    );
    assert_eq!(
        envelope.filter_properties(),
        expected.envelope.unwrap().filter_properties()
    );
}

#[test]
fn mixed_commit_preserves_exact_amqp_envelope_and_projection_across_reopen() {
    retained_original(MemoryProvider::new());
    retained_original(DurableProvider::temporary().unwrap());
}

fn bounded_failure<P: StoreProvider>(provider: P) {
    let mut queue = Queue::new(provider.open().unwrap(), QueueConfig::default());
    queue.transact(2, vec![send("initial", 1)]).unwrap();
    let token = queue.receive(3, 1);
    let before = queue.image();
    let bytes = encoded(&original());
    let remainder = MAX_TRANSACTION_SEND_BYTES - bytes.len();
    assert_eq!(
        queue.transact(
            4,
            vec![
                amqp(&bytes),
                send("", remainder + 1),
                complete(&queue.binding, 1, token)
            ]
        ),
        Err(TransactionError::SendBytes),
    );
    assert_eq!(
        queue.transact(
            4,
            vec![
                amqp(&bytes),
                complete(&queue.binding, 1, token),
                amqp(&[0xff])
            ]
        ),
        Err(TransactionError::Operation {
            index: 2,
            source: BrokerError::MessageContent(
                MessageContent::AmqpTextIds(vec![0xff])
                    .derive()
                    .unwrap_err()
            ),
        }),
    );
    assert_eq!(
        queue.transact(
            4,
            vec![
                amqp(&bytes),
                send("", remainder),
                complete(&queue.binding, 1, LockToken::new(token.as_u64() + 1))
            ]
        ),
        Err(TransactionError::Operation {
            index: 2,
            source: BrokerError::LockTokenMismatch { sequence: seq(1) }
        }),
    );
    assert_eq!(queue.image(), before);
    let binding = queue.binding.clone();
    drop(queue);
    let mut queue = Queue {
        machine: StateMachine::new(provider.open().unwrap()),
        binding,
    };
    assert_eq!(queue.image(), before);
    assert_eq!(
        queue
            .transact(
                4,
                vec![
                    amqp(&bytes),
                    send("", remainder),
                    complete(&queue.binding, 1, token)
                ]
            )
            .unwrap(),
        [
            CommandOutcome::Sent { sequence: seq(2) },
            CommandOutcome::Sent { sequence: seq(3) },
            CommandOutcome::Completed
        ],
    );
}

#[test]
fn exact_mixed_budget_and_late_malformed_or_stale_lock_roll_back_on_both_stores() {
    bounded_failure(MemoryProvider::new());
    bounded_failure(DurableProvider::temporary().unwrap());
}

#[test]
fn scheduled_session_and_forwarding_content_cannot_enter_the_plan() {
    let mut queue = Queue::new(storage::MemoryStore::default(), QueueConfig::default());
    let before = queue.image();
    let mut scoped = original();
    scoped.properties = Some(Properties {
        message_id: Field::Null,
        user_id: Field::Null,
        to: Field::Null,
        subject: Field::Null,
        reply_to: Field::Null,
        correlation_id: Field::Null,
        content_type: Field::Null,
        content_encoding: Field::Null,
        absolute_expiry_time: Field::Null,
        creation_time: Field::Null,
        group_id: Field::Value(text("session")),
        ..Default::default()
    });
    assert_eq!(
        queue.transact(2, vec![send("earlier", 1), amqp(&encoded(&scoped))]),
        Err(TransactionError::UnsupportedAmqp { index: 1 }),
    );
    for annotation in ["x-opt-scheduled-enqueue-time", "x-opt-via-partition-key"] {
        let mut scoped = original();
        scoped.message_annotations = Some(vec![(
            AnnotationKey::Symbol(Symbol {
                text: annotation.into(),
                width: Width::One,
            }),
            Value::Timestamp(200),
        )]);
        assert_eq!(
            queue.transact(2, vec![send("earlier", 1), amqp(&encoded(&scoped))]),
            Err(TransactionError::UnsupportedAmqp { index: 1 }),
        );
    }
    assert_eq!(queue.image(), before);
}
