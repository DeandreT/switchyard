use super::{AuthNode, HOST, KEY, RULE, SaslProfile, WAIT, body};
use amqp::{
    Attach, Begin, ClientReceiver as Receiver, ClientSession as Session, Close, Detach,
    ErrorCondition, FilterSet, Frame, Message, Open, Outcome, Performative, Properties,
    ProtocolHeader, ReceiverSettleMode, Role, SaslCode, SaslOutcome, SaslPerformative,
    SenderSettleMode, Source, Symbol, Value, read_frame, read_protocol_header, write_frame,
    write_protocol_header,
};
use auth::{PermissionSet, ResourceScope};
use domain::{EntityPath, MessageState, NamespaceName, SequenceNumber, SessionId, StateMachine};
use std::error::Error;
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};
use tokio_rustls::client::TlsStream;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contended_named_session_replies_with_null_source_then_detach() -> Result {
    timeout(WAIT, verify_contention()).await?
}

async fn verify_contention() -> Result {
    let plain = || SaslProfile::Plain {
        username: RULE.into(),
        password: KEY.into(),
    };
    let namespace = NamespaceName::new("tenant")?;
    let queue = EntityPath::new("orders")?;
    let session_id = SessionId::new("red")?;
    let node = AuthNode::start_with_seed(
        ResourceScope::namespace(HOST)?,
        PermissionSet::SEND | PermissionSet::LISTEN,
        WAIT,
        Some(session_id.clone()),
    )
    .await?;
    let source = Source::builder()
        .address("orders")
        .filter(FilterSet::from_iter([(
            Symbol::from(protocol_amqp::SESSION_FILTER),
            Value::String("red".into()),
        )]))
        .build();

    let mut connection = node.connect_with_profile(plain()).await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut holder = Receiver::builder()
        .name("holder")
        .source(source.clone())
        .attach(&mut session)
        .await?;
    assert_eq!(holder.source().as_ref(), Some(&source));
    let original = holder.recv().await?;
    assert_eq!(original.message().body, body("seed"));
    let machine = StateMachine::new(node.store.clone());
    let grant = || machine.session(&namespace, &queue, &session_id);
    let first_grant = grant()?;
    let first_lock = first_grant
        .as_ref()
        .and_then(|record| record.lock)
        .expect("the successful receiver holds the session");
    let first_delivery = machine.message(&namespace, &queue, SequenceNumber::new(1))?;
    assert!(matches!(
        first_delivery.as_ref().map(|record| &record.state),
        Some(MessageState::SessionLocked { session_token, .. }) if *session_token == first_lock.token
    ));

    let mut rival = node.connect_tls().await?;
    write_protocol_header(&mut rival, ProtocolHeader::SASL).await?;
    rival.flush().await?;
    assert_eq!(
        read_protocol_header(&mut rival).await?,
        ProtocolHeader::SASL
    );
    assert!(matches!(
        read_frame(&mut rival).await?,
        Frame::Sasl(SaslPerformative::Mechanisms(_))
    ));
    write_frame(
        &mut rival,
        &Frame::Sasl(SaslPerformative::Init(plain().init())),
    )
    .await?;
    rival.flush().await?;
    assert!(matches!(
        read_frame(&mut rival).await?,
        Frame::Sasl(SaslPerformative::Outcome(SaslOutcome {
            code: SaslCode::Ok,
            ..
        }))
    ));
    write_protocol_header(&mut rival, ProtocolHeader::AMQP).await?;
    rival.flush().await?;
    assert_eq!(
        read_protocol_header(&mut rival).await?,
        ProtocolHeader::AMQP
    );
    assert!(matches!(
        exchange(&mut rival, Performative::Open(Open::new("rival"))).await?,
        Performative::Open(_)
    ));
    assert!(matches!(
        exchange(&mut rival, Performative::Begin(Begin::default())).await?,
        Performative::Begin(_)
    ));
    let reply = exchange(
        &mut rival,
        Performative::Attach(Box::new(Attach {
            name: "rival".into(),
            handle: 0,
            role: Role::Receiver,
            snd_settle_mode: SenderSettleMode::Unsettled,
            rcv_settle_mode: ReceiverSettleMode::First,
            source: Some(source),
            target: None,
            unsettled: None,
            incomplete_unsettled: false,
            initial_delivery_count: None,
            max_message_size: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        })),
    )
    .await?;
    let Performative::Attach(attach) = reply else {
        panic!("expected a refusing Attach before Detach, got {reply:?}");
    };
    assert_eq!(attach.name, "rival");
    assert_eq!(attach.role, Role::Sender);
    assert_eq!(attach.handle, 0);
    assert!(
        attach.source.is_none(),
        "refusing Attach echoed the requested source"
    );
    let Performative::Detach(detach) = read(&mut rival).await? else {
        panic!("refusing Attach must be followed by Detach, without a Transfer");
    };
    assert_eq!(detach.handle, attach.handle);
    assert!(detach.closed);
    assert_eq!(
        detach.error.map(|error| error.condition),
        Some(ErrorCondition::Custom(Symbol::from(
            protocol_amqp::SESSION_CANNOT_BE_LOCKED
        )))
    );
    send(
        &mut rival,
        Performative::Detach(Detach {
            handle: 0,
            closed: true,
            error: None,
        }),
    )
    .await?;
    assert!(matches!(
        exchange(&mut rival, Performative::Close(Close { error: None })).await?,
        Performative::Close(_)
    ));

    assert_eq!(grant()?, first_grant);
    assert_eq!(
        machine.message(&namespace, &queue, SequenceNumber::new(1))?,
        first_delivery
    );
    holder.accept(&original).await?;
    let mut sender = super::Sender::attach(&mut session, "after-refusal", "orders").await?;
    assert!(matches!(
        sender
            .send(
                Message::builder()
                    .properties(Properties {
                        group_id: Some("red".into()),
                        ..Properties::default()
                    })
                    .body(body("still held"))
                    .build()
            )
            .await?,
        Outcome::Accepted(_)
    ));
    let next = holder.recv().await?;
    assert_eq!(next.message().body, body("still held"));
    assert_eq!(grant()?, first_grant);
    holder.accept(&next).await?;
    connection.close().await?;
    Ok(())
}

async fn send(peer: &mut TlsStream<TcpStream>, performative: Performative) -> Result {
    write_frame(
        peer,
        &Frame::Amqp {
            channel: 0,
            performative: Some(performative),
            payload: Vec::new(),
        },
    )
    .await?;
    peer.flush().await?;
    Ok(())
}

async fn read(peer: &mut TlsStream<TcpStream>) -> Result<Performative> {
    let frame = read_frame(peer).await?;
    match frame {
        Frame::Amqp {
            channel: 0,
            performative: Some(performative),
            ..
        } => Ok(performative),
        other => Err(format!("expected AMQP performative on channel zero, got {other:?}").into()),
    }
}

async fn exchange(
    peer: &mut TlsStream<TcpStream>,
    performative: Performative,
) -> Result<Performative> {
    send(peer, performative).await?;
    read(peer).await
}
