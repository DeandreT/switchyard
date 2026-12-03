//! Wire qualification for the opt-in coordinator, using a scoped local SAS
//! policy and the real serialized Memory/Fjall broker owner.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use amqp::{
    Accepted, Attach, Begin, Body, Close, DeliveryState, Detach, Disposition, Flow, Frame, Message,
    Open, Outcome, Performative, Properties, ProtocolHeader, ReceiverSettleMode, Role, SaslCode,
    SaslInit, SaslPerformative, SenderSettleMode, Source, Symbol, Target, Transfer, Value,
    encode_message, read_protocol_header, read_transaction_frame,
    transaction::{
        Control, Coordinator, Declared, LOCAL_TRANSACTIONS, MULTIPLE_SESSION_TRANSACTIONS,
        MULTIPLE_TRANSACTION_SESSIONS, TransactionId, TransactionalState,
    },
    write_frame, write_protocol_header,
};
use auth::{PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule};
use domain::{
    CommandKind, CommandOutcome, EntityPath, MAX_TRANSACTION_OPERATIONS,
    MAX_TRANSACTION_SEND_BYTES, NamespaceName, QueueConfig, SequenceNumber, StateMachine,
    TopicConfig,
};
use protocol_amqp::{
    AmqpListener, AmqpListenerExit, AmqpListenerRetirement, SharedAccessAuthentication,
};
use server::{Broker, LocalProposer, ManualClock};
use storage::{Key, StateStore, StorageError, StoreSnapshot, Value as StoredValue, WriteBatch};
use testkit::{DurableProvider, MemoryProvider, StoreProvider};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};

#[path = "../src/test_deadline.rs"]
mod test_deadline;
use test_deadline::WAIT;

const HOST: &str = "tenant.servicebus.windows.net";
const COORDINATOR: u32 = 0;
const ORDERS: u32 = 1;
const OTHER: u32 = 2;
const CONSUMER: u32 = 3;

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn entity(name: &str) -> EntityPath {
    EntityPath::new(name).unwrap()
}

fn message(id: &str, body: usize) -> Vec<u8> {
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                ..Properties::default()
            })
            .body(Body::Data(vec![
                vec![7; body].into(),
                vec![0, 255, 1].into(),
            ]))
            .build(),
    )
    .unwrap()
}

struct Node {
    broker: Broker,
    clock: ManualClock,
    address: SocketAddr,
    retirement: AmqpListenerRetirement,
    listener: JoinHandle<AmqpListenerExit>,
}

impl Node {
    async fn start(store: impl StateStore) -> Self {
        let clock = ManualClock::at(1_000);
        let broker = Broker::spawn(LocalProposer::new(StateMachine::new(store), clock.clone()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shared_key = || SharedAccessKey::new("transaction-fixture-key").unwrap();
        let policy = SharedAccessPolicy::new([
            SharedAccessRule::new(
                "client",
                ResourceScope::namespace(HOST).unwrap(),
                shared_key(),
                None,
                PermissionSet::SEND | PermissionSet::LISTEN,
            )
            .unwrap(),
            SharedAccessRule::new(
                "send-orders",
                ResourceScope::entity(HOST, "orders").unwrap(),
                shared_key(),
                None,
                PermissionSet::SEND,
            )
            .unwrap(),
        ])
        .unwrap();
        let authentication = SharedAccessAuthentication::new(policy, HOST).unwrap();
        let mut service = AmqpListener::new(broker.handle(), namespace())
            .with_shared_access_authentication(authentication)
            .with_local_queue_transactions()
            .into_tcp_service(listener);
        let retirement = service.retirement_handle();
        let listener = tokio::spawn(async move {
            service.serve().await;
            service.finish().await;
            service.take_exit().expect("original TCP listener exit")
        });
        Self {
            broker,
            clock,
            address,
            retirement,
            listener,
        }
    }

    fn apply(&self, queue: &str, command: CommandKind) -> CommandOutcome {
        self.broker
            .handle()
            .submit_blocking(namespace(), entity(queue), command)
            .unwrap()
    }

    fn queue(&self, queue: &str) {
        self.apply(
            queue,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        );
    }

    fn seed(&self, queue: &str, label: &str) {
        self.apply(
            queue,
            CommandKind::Send {
                message_id: label.into(),
                body: label.as_bytes().to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        );
    }

    async fn stop(mut self) {
        self.retirement.request();
        let result = timeout(WAIT, &mut self.listener)
            .await
            .expect("TCP originals joined")
            .unwrap();
        match result {
            AmqpListenerExit::Complete(Ok(())) => {}
            AmqpListenerExit::Complete(Err(error)) => panic!("listener returned {error}"),
            AmqpListenerExit::ReportOnly(_) => panic!("listener diagnostics failed"),
        }
        drop(self.broker);
    }
}

struct Wire {
    stream: TcpStream,
    next_id: u32,
    transfer_count: u32,
}

impl Wire {
    async fn connect(address: SocketAddr, rule: &str) -> Self {
        let mut stream = timeout(WAIT, TcpStream::connect(address))
            .await
            .unwrap()
            .unwrap();
        write_protocol_header(&mut stream, ProtocolHeader::SASL)
            .await
            .unwrap();
        assert_eq!(
            read_protocol_header(&mut stream).await.unwrap(),
            ProtocolHeader::SASL
        );
        assert!(matches!(
            read_transaction_frame(&mut stream).await.unwrap(),
            Frame::Sasl(SaslPerformative::Mechanisms(_))
        ));
        write_frame(
            &mut stream,
            &Frame::Sasl(SaslPerformative::Init(SaslInit {
                mechanism: Symbol::from("PLAIN"),
                hostname: Some(HOST.into()),
                initial_response: Some(
                    format!("\0{rule}\0transaction-fixture-key")
                        .into_bytes()
                        .into(),
                ),
            })),
        )
        .await
        .unwrap();
        let Frame::Sasl(SaslPerformative::Outcome(sasl)) =
            read_transaction_frame(&mut stream).await.unwrap()
        else {
            panic!("expected SASL outcome");
        };
        assert_eq!(sasl.code, SaslCode::Ok);
        write_protocol_header(&mut stream, ProtocolHeader::AMQP)
            .await
            .unwrap();
        assert_eq!(
            read_protocol_header(&mut stream).await.unwrap(),
            ProtocolHeader::AMQP
        );
        let mut wire = Self {
            stream,
            next_id: 0,
            transfer_count: 0,
        };
        wire.write(
            0,
            Performative::Open(Open::new("transaction-test")),
            Vec::new(),
        )
        .await;
        let (Performative::Open(open), _) = wire.read(0).await else {
            panic!("expected Open")
        };
        assert!(open.offered_capabilities.is_none());
        wire.begin(0).await;
        wire
    }

    async fn begin(&mut self, channel: u16) {
        self.write(channel, Performative::Begin(Begin::default()), Vec::new())
            .await;
        assert!(matches!(self.read(channel).await.0, Performative::Begin(_)));
    }

    async fn write(&mut self, channel: u16, performative: Performative, payload: Vec<u8>) {
        timeout(
            WAIT,
            write_frame(
                &mut self.stream,
                &Frame::Amqp {
                    channel,
                    performative: Some(performative),
                    payload,
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();
    }

    async fn read(&mut self, expected_channel: u16) -> (Performative, Vec<u8>) {
        timeout(WAIT, async {
            loop {
                match read_transaction_frame(&mut self.stream).await.unwrap() {
                    Frame::Amqp {
                        performative: None | Some(Performative::Flow(_)),
                        ..
                    } => {}
                    Frame::Amqp {
                        channel,
                        performative: Some(performative),
                        payload,
                    } => {
                        assert_eq!(channel, expected_channel);
                        return (performative, payload);
                    }
                    frame => panic!("unexpected frame {frame:?}"),
                }
            }
        })
        .await
        .expect("AMQP response")
    }

    async fn attach(
        &mut self,
        channel: u16,
        handle: u32,
        source: Option<Source>,
        target: Option<Target>,
        role: Role,
    ) -> Attach {
        let sender = role == Role::Sender;
        self.write(
            channel,
            Performative::Attach(Box::new(Attach {
                name: format!("link-{channel}-{handle}"),
                handle,
                role,
                source,
                target,
                snd_settle_mode: SenderSettleMode::Unsettled,
                rcv_settle_mode: if sender {
                    ReceiverSettleMode::First
                } else {
                    ReceiverSettleMode::Second
                },
                initial_delivery_count: sender.then_some(0),
                unsettled: None,
                incomplete_unsettled: false,
                max_message_size: None,
                offered_capabilities: None,
                desired_capabilities: None,
                properties: None,
            })),
            Vec::new(),
        )
        .await;
        let (Performative::Attach(response), _) = self.read(channel).await else {
            panic!("expected Attach")
        };
        assert_eq!(response.handle, handle);
        *response
    }

    async fn coordinator(&mut self) {
        let response = self
            .attach(
                0,
                COORDINATOR,
                None,
                Some(Target::coordinator(Coordinator::default())),
                Role::Sender,
            )
            .await;
        let capabilities = response
            .target
            .as_ref()
            .and_then(Target::as_coordinator)
            .and_then(Coordinator::capabilities)
            .expect("installed coordinator capabilities");
        assert_eq!(
            capabilities.as_slice(),
            &[
                Symbol::from(LOCAL_TRANSACTIONS),
                Symbol::from(MULTIPLE_SESSION_TRANSACTIONS),
                Symbol::from(MULTIPLE_TRANSACTION_SESSIONS),
            ]
        );
    }

    async fn sender(&mut self, channel: u16, handle: u32, address: &str) {
        self.attach(
            channel,
            handle,
            None,
            Some(Target::new(address)),
            Role::Sender,
        )
        .await;
    }

    async fn receive(&mut self, queue: &str) -> u32 {
        self.attach(0, CONSUMER, Some(Source::new(queue)), None, Role::Receiver)
            .await;
        self.write(
            0,
            Performative::Flow(Flow {
                handle: Some(CONSUMER),
                delivery_count: Some(0),
                link_credit: Some(1),
                incoming_window: 2048,
                outgoing_window: 2048,
                next_outgoing_id: self.transfer_count,
                ..Flow::default()
            }),
            Vec::new(),
        )
        .await;
        let (Performative::Transfer(transfer), _) = self.read(0).await else {
            panic!("expected delivery")
        };
        assert_eq!(transfer.handle, CONSUMER);
        assert!(!transfer.more);
        transfer.delivery_id.unwrap()
    }

    async fn complete(&mut self, id: &TransactionId, delivery: u32) -> DeliveryState {
        self.complete_with_settlement(id, delivery, false).await;
        self.disposition(0, Role::Sender, delivery).await
    }

    async fn complete_with_settlement(&mut self, id: &TransactionId, delivery: u32, settled: bool) {
        self.write(
            0,
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: delivery,
                last: None,
                settled,
                state: Some(DeliveryState::Transactional(TransactionalState {
                    id: id.clone(),
                    outcome: Some(Outcome::Accepted(Accepted)),
                })),
                batchable: false,
            }),
            Vec::new(),
        )
        .await;
    }

    async fn detach_consumer(&mut self) {
        self.write(
            0,
            Performative::Detach(Detach {
                handle: CONSUMER,
                closed: true,
                error: None,
            }),
            Vec::new(),
        )
        .await;
        assert!(matches!(self.read(0).await.0, Performative::Detach(_)));
    }

    async fn disposition(&mut self, channel: u16, role: Role, delivery: u32) -> DeliveryState {
        let (Performative::Disposition(disposition), _) = self.read(channel).await else {
            panic!("expected disposition")
        };
        assert_eq!(disposition.role, role);
        assert_eq!(disposition.first, delivery);
        assert!(disposition.settled);
        disposition.state.unwrap()
    }

    async fn transfer(
        &mut self,
        channel: u16,
        handle: u32,
        payload: Vec<u8>,
        transactional: Option<&TransactionId>,
        fragmented: bool,
    ) -> u32 {
        let id = self.next_id;
        self.next_id += 1;
        let split = if fragmented {
            payload.len() / 2
        } else {
            payload.len()
        };
        let mut transfer = Transfer {
            handle,
            delivery_id: Some(id),
            delivery_tag: Some(id.to_be_bytes().to_vec().into()),
            message_format: Some(0),
            settled: Some(false),
            more: fragmented,
            rcv_settle_mode: None,
            resume: false,
            aborted: false,
            batchable: false,
            state: transactional.map(|id| {
                DeliveryState::Transactional(TransactionalState {
                    id: id.clone(),
                    outcome: None,
                })
            }),
        };
        self.write(
            channel,
            Performative::Transfer(transfer.clone()),
            payload[..split].to_vec(),
        )
        .await;
        self.transfer_count += u32::from(channel == 0);
        if fragmented {
            transfer.delivery_id = None;
            transfer.delivery_tag = None;
            transfer.message_format = None;
            transfer.more = false;
            transfer.state = None;
            self.write(
                channel,
                Performative::Transfer(transfer),
                payload[split..].to_vec(),
            )
            .await;
            self.transfer_count += u32::from(channel == 0);
        }
        id
    }

    async fn stage(
        &mut self,
        channel: u16,
        handle: u32,
        id: &TransactionId,
        payload: Vec<u8>,
        fragmented: bool,
    ) -> DeliveryState {
        let delivery = self
            .transfer(channel, handle, payload, Some(id), fragmented)
            .await;
        self.disposition(channel, Role::Receiver, delivery).await
    }

    async fn control_transfer(&mut self, control: Control) -> u32 {
        let wire = encode_message(
            &Message::builder()
                .body(Body::Value(control.to_value()))
                .build(),
        )
        .unwrap();
        self.transfer(0, COORDINATOR, wire, None, false).await
    }

    async fn declare(&mut self) -> DeliveryState {
        let delivery = self.control_transfer(Control::Declare).await;
        self.disposition(0, Role::Receiver, delivery).await
    }

    async fn transaction(&mut self) -> TransactionId {
        let DeliveryState::Declared(Declared { id }) = self.declare().await else {
            panic!("expected Declared")
        };
        id
    }

    async fn discharge(&mut self, id: &TransactionId, fail: bool) -> DeliveryState {
        let delivery = self
            .control_transfer(Control::Discharge {
                id: id.clone(),
                fail,
            })
            .await;
        self.disposition(0, Role::Receiver, delivery).await
    }

    async fn close(mut self) {
        self.write(0, Performative::Close(Close::default()), Vec::new())
            .await;
        assert!(matches!(self.read(0).await.0, Performative::Close(_)));
    }
}

fn assert_staged(state: DeliveryState, id: &TransactionId) {
    assert_eq!(
        state,
        DeliveryState::Transactional(TransactionalState {
            id: id.clone(),
            outcome: Some(Outcome::Accepted(Accepted)),
        })
    );
}

fn assert_rejected(state: DeliveryState, condition: Option<&str>) {
    let rejected = match state {
        DeliveryState::Rejected(rejected)
        | DeliveryState::Transactional(TransactionalState {
            outcome: Some(Outcome::Rejected(rejected)),
            ..
        }) => rejected,
        other => panic!("expected rejection, got {other:?}"),
    };
    if let Some(condition) = condition {
        assert_eq!(
            rejected.error.unwrap().condition.as_symbol().as_str(),
            condition
        );
    }
}

fn assert_accepted(state: DeliveryState) {
    assert_eq!(state, DeliveryState::Accepted(Accepted));
}

async fn qualify(provider: impl StoreProvider) {
    let store = provider.open().unwrap();
    let inspect = StateMachine::new(store.clone());
    let next = Arc::new(Mutex::new(None));
    let node = Node::start(ObservedStore {
        inner: store,
        next: next.clone(),
    })
    .await;
    node.queue("orders");
    node.queue("other");
    node.queue("settled");
    node.apply(
        "sessions",
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    );
    node.apply(
        "topic",
        CommandKind::CreateTopic {
            config: TopicConfig::default(),
        },
    );
    node.seed("orders", "complete-me");
    node.seed("other", "do-not-complete");
    node.seed("settled", "do-not-settle");
    let mut owner = Wire::connect(node.address, "client").await;
    owner.coordinator().await;
    owner.begin(1).await;
    owner.sender(1, ORDERS, "orders").await;
    owner.sender(1, OTHER, "other").await;

    let original = message("original-bytes", 64);
    let transaction = owner.transaction().await;
    let received = owner.receive("orders").await;
    assert_staged(
        owner
            .stage(1, ORDERS, &transaction, original.clone(), true)
            .await,
        &transaction,
    );
    assert_staged(owner.complete(&transaction, received).await, &transaction);
    assert!(
        inspect
            .ready_sequences(&namespace(), &entity("orders"), 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        inspect
            .message(&namespace(), &entity("orders"), SequenceNumber::new(1))
            .unwrap()
            .is_some()
    );
    assert_accepted(owner.discharge(&transaction, false).await);
    assert_accepted(owner.discharge(&transaction, false).await);
    assert_rejected(
        owner.discharge(&transaction, true).await,
        Some("amqp:transaction:unknown-id"),
    );
    assert_rejected(
        owner
            .stage(1, ORDERS, &transaction, message("reused", 1), false)
            .await,
        Some("amqp:transaction:unknown-id"),
    );
    owner.detach_consumer().await;

    let unsupported = owner.transaction().await;
    let delivery = owner.receive("settled").await;
    assert_staged(
        owner
            .stage(
                1,
                ORDERS,
                &unsupported,
                message("rollback-unobservable-completion", 1),
                false,
            )
            .await,
        &unsupported,
    );
    owner
        .complete_with_settlement(&unsupported, delivery, true)
        .await;
    let (Performative::Detach(detach), _) = owner.read(0).await else {
        panic!("expected receiver refusal")
    };
    assert_eq!(detach.handle, CONSUMER);
    assert_eq!(
        detach.error.unwrap().condition.as_symbol().as_str(),
        "amqp:invalid-field"
    );
    owner
        .write(
            0,
            Performative::Detach(Detach {
                handle: CONSUMER,
                closed: true,
                error: None,
            }),
            Vec::new(),
        )
        .await;
    assert_rejected(
        owner.discharge(&unsupported, false).await,
        Some("amqp:transaction:rollback"),
    );

    let pending = owner.transaction().await;
    let mut foreign = Wire::connect(node.address, "client").await;
    foreign.coordinator().await;
    foreign.sender(0, ORDERS, "orders").await;
    assert_rejected(
        foreign.discharge(&pending, false).await,
        Some("amqp:transaction:unknown-id"),
    );
    assert_rejected(
        foreign
            .stage(0, ORDERS, &pending, message("foreign", 1), false)
            .await,
        Some("amqp:transaction:unknown-id"),
    );
    foreign.close().await;
    let other_delivery = owner.receive("other").await;
    assert_staged(
        owner
            .stage(1, ORDERS, &pending, message("cross-queue", 1), false)
            .await,
        &pending,
    );
    assert_rejected(
        owner.complete(&pending, other_delivery).await,
        Some("amqp:transaction:rollback"),
    );
    assert_rejected(
        owner.discharge(&pending, false).await,
        Some("amqp:transaction:rollback"),
    );
    owner.detach_consumer().await;

    for (handle, path) in [(4, "sessions"), (5, "topic")] {
        owner.sender(1, handle, path).await;
        let unsupported = owner.transaction().await;
        assert_rejected(
            owner
                .stage(1, handle, &unsupported, message("unsupported", 1), false)
                .await,
            None,
        );
        assert_accepted(owner.discharge(&unsupported, true).await);
    }
    let mut scoped = Wire::connect(node.address, "send-orders").await;
    scoped.coordinator().await;
    scoped
        .sender(0, ORDERS, "amqps://another.servicebus.windows.net/orders")
        .await;
    assert!(matches!(
        scoped.read(0).await.0,
        Performative::Detach(Detach { error: Some(_), .. })
    ));
    scoped.close().await;

    let mut active = Vec::new();
    for _ in 0..8 {
        active.push(owner.transaction().await);
    }
    assert_rejected(owner.declare().await, Some("amqp:resource-limit-exceeded"));
    let count_limited = &active[0];
    for _ in 0..MAX_TRANSACTION_OPERATIONS {
        assert_staged(
            owner
                .stage(1, ORDERS, count_limited, message("count", 1), false)
                .await,
            count_limited,
        );
    }
    assert_rejected(
        owner
            .stage(1, ORDERS, count_limited, message("over-count", 1), false)
            .await,
        Some("amqp:resource-limit-exceeded"),
    );
    assert_rejected(
        owner.discharge(count_limited, false).await,
        Some("amqp:transaction:rollback"),
    );
    let byte_limited = &active[1];
    let large = message("bytes", MAX_TRANSACTION_SEND_BYTES / 2);
    assert_staged(
        owner
            .stage(1, ORDERS, byte_limited, large.clone(), false)
            .await,
        byte_limited,
    );
    assert_rejected(
        owner.stage(1, ORDERS, byte_limited, large, false).await,
        Some("amqp:resource-limit-exceeded"),
    );
    assert_accepted(owner.discharge(byte_limited, true).await);
    assert_accepted(owner.discharge(byte_limited, true).await);
    let expired = &active[2];
    assert_staged(
        owner
            .stage(1, ORDERS, expired, message("expired", 1), false)
            .await,
        expired,
    );
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    tokio::time::resume();
    assert_rejected(
        owner.discharge(expired, false).await,
        Some("amqp:transaction:timeout"),
    );

    node.seed("orders", "unlocked-late");
    let late = owner.transaction().await;
    let received = owner.receive("orders").await;
    assert_staged(
        owner
            .stage(
                1,
                ORDERS,
                &late,
                message("rollback-before-complete", 1),
                false,
            )
            .await,
        &late,
    );
    assert_staged(owner.complete(&late, received).await, &late);
    node.clock
        .set(1_000 + domain::DEFAULT_LOCK_DURATION_MILLIS + 1);
    node.apply("orders", CommandKind::ExpireLocks);
    let rejection = owner.discharge(&late, false).await;
    assert_rejected(rejection.clone(), Some("amqp:transaction:rollback"));
    assert_eq!(owner.discharge(&late, false).await, rejection);
    owner.detach_consumer().await;

    let partial = owner.transaction().await;
    assert_staged(
        owner
            .stage(
                1,
                ORDERS,
                &partial,
                message("must-rollback-with-partial", 1),
                false,
            )
            .await,
        &partial,
    );
    let delivery_id = owner.next_id;
    owner.next_id += 1;
    let mut transfer = Transfer {
        handle: ORDERS,
        delivery_id: Some(delivery_id),
        delivery_tag: Some(delivery_id.to_be_bytes().to_vec().into()),
        message_format: Some(0),
        settled: Some(false),
        more: true,
        rcv_settle_mode: None,
        state: Some(DeliveryState::Transactional(TransactionalState {
            id: partial.clone(),
            outcome: None,
        })),
        resume: false,
        aborted: false,
        batchable: false,
    };
    let unfinished = message("partial", 4);
    owner
        .write(
            1,
            Performative::Transfer(transfer.clone()),
            unfinished[..4].to_vec(),
        )
        .await;
    owner
        .control_transfer(Control::Discharge {
            id: partial.clone(),
            fail: false,
        })
        .await;
    let (Performative::Detach(detach), _) = owner.read(0).await else {
        panic!("expected coordinator rollback Detach")
    };
    assert_eq!(detach.handle, COORDINATOR);
    assert_eq!(
        detach.error.unwrap().condition.as_symbol().as_str(),
        "amqp:transaction:rollback"
    );
    owner
        .write(
            0,
            Performative::Detach(Detach {
                handle: COORDINATOR,
                closed: true,
                error: None,
            }),
            Vec::new(),
        )
        .await;
    transfer.more = false;
    owner
        .write(
            1,
            Performative::Transfer(transfer),
            unfinished[4..].to_vec(),
        )
        .await;
    assert_rejected(
        owner.disposition(1, Role::Receiver, delivery_id).await,
        Some("amqp:transaction:unknown-id"),
    );
    owner.coordinator().await;
    assert_rejected(
        owner.discharge(&partial, false).await,
        Some("amqp:transaction:unknown-id"),
    );

    let ambiguous = owner.transaction().await;
    let message_with_lost_reply = message("persisted-once", 1);
    assert_staged(
        owner
            .stage(
                1,
                ORDERS,
                &ambiguous,
                message_with_lost_reply.clone(),
                false,
            )
            .await,
        &ambiguous,
    );
    *next.lock().unwrap() = Some(ApplyAction::LoseReply);
    let answer = owner.discharge(&ambiguous, false).await;
    assert_rejected(answer.clone(), Some("amqp:internal-error"));
    assert_eq!(owner.discharge(&ambiguous, false).await, answer);

    let closed = owner.transaction().await;
    assert_staged(
        owner
            .stage(1, ORDERS, &closed, message("never-discharge", 1), false)
            .await,
        &closed,
    );
    owner.close().await;
    let mut replacement = Wire::connect(node.address, "client").await;
    replacement.coordinator().await;
    assert_rejected(
        replacement.discharge(&closed, false).await,
        Some("amqp:transaction:unknown-id"),
    );
    replacement.close().await;
    drop(inspect);
    node.stop().await;

    let reopened = StateMachine::new(provider.open().unwrap());
    let retained = reopened
        .message(&namespace(), &entity("orders"), SequenceNumber::new(2))
        .unwrap()
        .unwrap();
    assert_eq!(retained.envelope.unwrap().as_bytes(), original);
    assert_eq!(
        reopened
            .ready_sequences(&namespace(), &entity("orders"), 40)
            .unwrap(),
        vec![
            SequenceNumber::new(2),
            SequenceNumber::new(3),
            SequenceNumber::new(4)
        ]
    );
    assert!(
        reopened
            .message(&namespace(), &entity("orders"), SequenceNumber::new(1))
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .message(&namespace(), &entity("other"), SequenceNumber::new(1))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        reopened
            .message(&namespace(), &entity("orders"), SequenceNumber::new(4))
            .unwrap()
            .unwrap()
            .envelope
            .unwrap()
            .as_bytes(),
        message_with_lost_reply
    );
    assert!(
        reopened
            .message(&namespace(), &entity("settled"), SequenceNumber::new(1))
            .unwrap()
            .is_some()
    );
}

#[derive(Clone)]
struct ObservedStore<S> {
    inner: S,
    next: Arc<Mutex<Option<ApplyAction>>>,
}

enum ApplyAction {
    Pause(ApplyGate),
    LoseReply,
}

struct ApplyGate {
    entered: oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl<S: StateStore> StateStore for ObservedStore<S> {
    fn get(&self, key: &[u8]) -> Result<Option<StoredValue>, StorageError> {
        self.inner.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        let action = self.next.lock().unwrap().take();
        match action {
            Some(ApplyAction::Pause(gate)) => {
                let _ = gate.entered.send(());
                let _ = gate.release.recv();
            }
            Some(ApplyAction::LoseReply) => {
                self.inner.apply(batch)?;
                return Err(StorageError::Backend {
                    operation: "report apply result",
                    detail: "fixture deliberately lost the original result after commit".into(),
                });
            }
            None => {}
        }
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
    ) -> Result<Vec<(Key, StoredValue)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }
}

async fn shutdown_drains_original(provider: impl StoreProvider) {
    let next = Arc::new(Mutex::new(None));
    let node = Node::start(ObservedStore {
        inner: provider.open().unwrap(),
        next: next.clone(),
    })
    .await;
    node.queue("orders");
    let mut client = Wire::connect(node.address, "client").await;
    client.coordinator().await;
    client.sender(0, ORDERS, "orders").await;
    let committing = client.transaction().await;
    let only_staged = client.transaction().await;
    assert_staged(
        client
            .stage(0, ORDERS, &committing, message("original", 1), false)
            .await,
        &committing,
    );
    assert_staged(
        client
            .stage(0, ORDERS, &only_staged, message("discarded", 1), false)
            .await,
        &only_staged,
    );

    let (entered, observed) = oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    *next.lock().unwrap() = Some(ApplyAction::Pause(ApplyGate {
        entered,
        release: waiting,
    }));
    client
        .control_transfer(Control::Discharge {
            id: committing,
            fail: false,
        })
        .await;
    timeout(WAIT, observed)
        .await
        .expect("discharge reached the original apply")
        .unwrap();
    node.retirement.request();
    timeout(WAIT, async {
        while read_transaction_frame(&mut client.stream).await.is_ok() {}
    })
    .await
    .expect("native socket retired");
    assert!(
        !node.listener.is_finished(),
        "listener returned before the original apply completed"
    );
    release.send(()).unwrap();
    node.stop().await;
    let reopened = StateMachine::new(provider.open().unwrap());
    assert_eq!(
        reopened
            .ready_sequences(&namespace(), &entity("orders"), 10)
            .unwrap(),
        vec![SequenceNumber::new(1)]
    );
    assert_eq!(
        reopened
            .message(&namespace(), &entity("orders"), SequenceNumber::new(1))
            .unwrap()
            .unwrap()
            .message_id,
        "original"
    );
}

#[tokio::test]
async fn authenticated_tcp_transactions_memory() {
    qualify(MemoryProvider::new()).await;
}

#[tokio::test]
async fn authenticated_tcp_transactions_fjall() {
    qualify(DurableProvider::temporary().unwrap()).await;
}

#[tokio::test]
async fn admitted_tcp_discharge_survives_listener_retirement_memory() {
    shutdown_drains_original(MemoryProvider::new()).await;
}

#[tokio::test]
async fn admitted_tcp_discharge_survives_listener_retirement_fjall() {
    shutdown_drains_original(DurableProvider::temporary().unwrap()).await;
}
