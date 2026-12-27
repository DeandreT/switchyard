//! One loopback client. Only the internal voter route is authenticated.

use super::{Group, Mode, exercise, test_deadline, transfer};
use amqp::{
    Accepted, AnnotationKey, Attach, Begin, Body, Close, DeliveryState, Detach, Disposition, End,
    Flow, Frame, MessageId, Open, Performative, ProtocolHeader, ReceiverSettleMode, Role,
    SenderSettleMode, Source, Target, Transfer, Uuid, Value, decode_message, read_frame,
    read_protocol_header, write_frame, write_protocol_header,
};
use domain::{BrokerError, CommandKind, EntityBinding, LockToken, SequenceNumber};
use protocol_amqp::{AmqpListener, AmqpListenerExit};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_follower_confirms_amqp_settlement_across_restart() {
    timeout(test_deadline::WAIT, exercise(Mode::Amqp))
        .await
        .expect("protected AMQP deadline");
}

const SEND: u32 = 0;
const RECEIVE: u32 = 1;
const MESSAGES: [(&str, Option<&str>); 2] = [("plain", None), ("grouped", Some("north"))];
type Receipt = (SequenceNumber, LockToken);

pub(super) async fn exchange(group: &Group, binding: &EntityBinding) -> [Receipt; 2] {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let mut service = AmqpListener::new(group.broker.handle(), binding.namespace().clone())
        .into_tcp_service(socket);
    let retirement = service.retirement_handle();
    let listener = tokio::spawn(async move {
        service.serve().await;
        service.finish().await;
        assert!(matches!(
            service.take_exit(),
            Some(AmqpListenerExit::Complete(Ok(())))
        ));
    });

    // Drive the raw peer inline so no client reader or writer can outlive Close.
    let mut peer = Peer(TcpStream::connect(address).await.unwrap());
    peer.open().await;
    let queue = binding.target().as_str();
    peer.attach(queue, Role::Sender).await;
    let (Performative::Flow(flow), _) = peer.read().await else {
        panic!("missing sender credit");
    };
    assert_eq!(flow.handle, Some(SEND));
    assert_eq!(flow.delivery_count, Some(0));
    assert!(flow.link_credit.unwrap() >= 2);
    for (id, (name, group)) in [0_u32, 1].into_iter().zip(MESSAGES) {
        peer.send(id, transfer(name, group)).await;
    }
    peer.attach(queue, Role::Receiver).await;
    let receipts = [peer.receive(0).await, peer.receive(1).await];
    assert_ne!(receipts[0].1, receipts[1].1);
    peer.close().await;
    retirement.request();
    listener.await.unwrap();
    receipts
}

pub(super) async fn verify_restart(
    group: Group,
    retained: u64,
    binding: EntityBinding,
    receipts: [Receipt; 2],
) {
    assert_eq!(group.frontier().await.1, retained);
    let handle = group.broker.handle();
    let ns = binding.namespace().clone();
    let queue = binding.target().clone();
    let live = handle.bind_entity(ns.clone(), queue.clone()).await.unwrap();
    assert_eq!(live, binding);
    assert!(
        handle
            .ready_sequences(ns, queue, 2)
            .await
            .unwrap()
            .is_empty()
    );
    drop(handle);
    // A surviving lock would hide the sequence but accept its original token.
    for (sequence, lock_token) in receipts {
        group
            .indexed_refusal(
                "after restart",
                &live,
                CommandKind::Complete {
                    sequence,
                    lock_token,
                },
                BrokerError::MessageNotFound { sequence },
            )
            .await;
    }
    group.finish(retained, 2, 2).await;
}

struct Peer(TcpStream);

impl Peer {
    async fn write(&mut self, performative: Performative, payload: Vec<u8>) {
        write_frame(
            &mut self.0,
            &Frame::Amqp {
                channel: 0,
                performative: Some(performative),
                payload,
            },
        )
        .await
        .unwrap();
    }

    async fn read(&mut self) -> (Performative, Vec<u8>) {
        loop {
            match read_frame(&mut self.0).await.unwrap() {
                Frame::Amqp {
                    channel: 0,
                    performative: None,
                    ..
                } => {}
                Frame::Amqp {
                    channel: 0,
                    performative: Some(frame),
                    payload,
                } => return (frame, payload),
                other => panic!("unexpected AMQP frame: {other:?}"),
            }
        }
    }

    async fn open(&mut self) {
        write_protocol_header(&mut self.0, ProtocolHeader::AMQP)
            .await
            .unwrap();
        assert_eq!(
            read_protocol_header(&mut self.0).await.unwrap(),
            ProtocolHeader::AMQP
        );
        self.write(Performative::Open(Open::new("protected-client")), vec![])
            .await;
        assert!(matches!(self.read().await.0, Performative::Open(_)));
        self.write(Performative::Begin(Begin::default()), vec![])
            .await;
        assert!(matches!(
            self.read().await.0,
            Performative::Begin(Begin {
                remote_channel: Some(0),
                next_outgoing_id: 0,
                ..
            })
        ));
    }

    async fn attach(&mut self, queue: &str, role: Role) {
        let sending = role == Role::Sender;
        let request = Attach {
            name: if sending { "send" } else { "receive" }.into(),
            handle: if sending { SEND } else { RECEIVE },
            role,
            snd_settle_mode: SenderSettleMode::Unsettled,
            rcv_settle_mode: if sending {
                ReceiverSettleMode::First
            } else {
                ReceiverSettleMode::Second
            },
            source: (!sending).then(|| Source::new(queue)),
            target: sending.then(|| Target::new(queue)),
            unsettled: None,
            incomplete_unsettled: false,
            initial_delivery_count: sending.then_some(0),
            max_message_size: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        self.write(Performative::Attach(Box::new(request.clone())), vec![])
            .await;
        let Performative::Attach(reply) = self.read().await.0 else {
            panic!("missing Attach reply");
        };
        assert_eq!(reply.name, request.name);
        assert_eq!(reply.handle, request.handle);
        assert_eq!(reply.role, request.role.opposite());
        assert_eq!(reply.snd_settle_mode, request.snd_settle_mode);
        assert_eq!(reply.rcv_settle_mode, request.rcv_settle_mode);
        if sending {
            assert_eq!(reply.target.unwrap().address.as_deref(), Some(queue));
        } else {
            assert_eq!(reply.initial_delivery_count, Some(0));
            let source = reply.source.unwrap();
            assert_eq!(source.address.as_deref(), Some(queue));
            assert!(source.filter.is_none());
        }
    }

    async fn send(&mut self, id: u32, payload: Vec<u8>) {
        self.write(
            Performative::Transfer(Transfer {
                handle: SEND,
                delivery_id: Some(id),
                delivery_tag: Some(id.to_be_bytes().to_vec().into()),
                message_format: Some(0),
                settled: Some(false),
                more: false,
                rcv_settle_mode: None,
                state: None,
                resume: false,
                aborted: false,
                batchable: false,
            }),
            payload,
        )
        .await;
        self.accepted(Role::Receiver, id).await;
    }

    async fn accepted(&mut self, role: Role, id: u32) {
        let Performative::Disposition(reply) = self.read().await.0 else {
            panic!("missing disposition for {id}");
        };
        assert_eq!(reply.role, role);
        assert_eq!(reply.first, id);
        assert_eq!(reply.last.unwrap_or(reply.first), id);
        assert!(reply.settled);
        assert_eq!(reply.state, Some(DeliveryState::Accepted(Accepted)));
    }

    async fn receive(&mut self, count: u32) -> Receipt {
        // Each small message fits one frame; both outgoing transfers have finished.
        self.write(
            Performative::Flow(Flow {
                next_incoming_id: Some(count),
                next_outgoing_id: 2,
                incoming_window: 2048,
                outgoing_window: 2048,
                handle: Some(RECEIVE),
                delivery_count: Some(count),
                link_credit: Some(1),
                ..Default::default()
            }),
            vec![],
        )
        .await;
        let (Performative::Transfer(frame), payload) = self.read().await else {
            panic!("expected an unsettled delivery");
        };
        assert_eq!(frame.handle, RECEIVE);
        assert!(!frame.more && !frame.aborted && !frame.resume);
        assert!(!frame.settled.unwrap_or(false));
        assert_ne!(frame.rcv_settle_mode, Some(ReceiverSettleMode::First));
        let id = frame.delivery_id.unwrap();
        assert_eq!(id, count);
        let message = decode_message(&payload).unwrap();
        let (name, group) = MESSAGES[count as usize];
        let properties = message.properties.unwrap();
        assert_eq!(properties.message_id, Some(MessageId::from(name)));
        assert_eq!(properties.group_id.as_deref(), group);
        assert_eq!(
            message.body,
            Body::Data(vec![name.as_bytes().to_vec().into()])
        );
        let sequence = i64::from(count) + 1;
        assert_eq!(
            message
                .message_annotations
                .unwrap()
                .get(&AnnotationKey::from("x-opt-sequence-number")),
            Some(&Value::Long(sequence))
        );
        let tag = frame.delivery_tag.unwrap();
        let bytes: &[u8] = tag.as_ref();
        let bytes: [u8; 16] = bytes.try_into().unwrap();
        assert_eq!(&bytes[..8], &[0; 8]);
        assert_eq!(
            message
                .delivery_annotations
                .unwrap()
                .get(&AnnotationKey::from("x-opt-lock-token")),
            Some(&Value::Uuid(Uuid::from(bytes)))
        );
        let token = LockToken::new(u64::from_be_bytes(bytes[8..].try_into().unwrap()));
        self.write(
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: id,
                last: None,
                settled: false,
                state: Some(DeliveryState::Accepted(Accepted)),
                batchable: false,
            }),
            vec![],
        )
        .await;
        self.accepted(Role::Sender, id).await;
        (SequenceNumber::new(sequence as u64), token)
    }

    async fn close(mut self) {
        for request in [
            Performative::Detach(Detach {
                handle: RECEIVE,
                closed: true,
                error: None,
            }),
            Performative::Detach(Detach {
                handle: SEND,
                closed: true,
                error: None,
            }),
            Performative::End(End::default()),
            Performative::Close(Close::default()),
        ] {
            self.write(request.clone(), vec![]).await;
            assert_eq!(self.read().await.0, request);
        }
    }
}
