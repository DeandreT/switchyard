//! Native session commands over a real follower, independent of scheduled work.

use amqp::{AnnotationKey, ApplicationProperties, Array, OrderedMap, Uuid};
use domain::{LockToken, Timestamp};

use super::*;

const LINK: &str = "renewed-session";
const REPLIES: &str = "session-renewal-replies";
const SESSION: &str = "cart";

#[tokio::test]
async fn follower_renews_and_completes_original_session_delivery_on_three_stores() -> Result {
    // Preserve the original closed stores and all phase/server logs when a
    // wire operation, deadline, or offline assertion fails.
    let fixture = tempfile::Builder::new()
        .prefix("switchyard-local-session-")
        .disable_cleanup(true)
        .tempdir()?;
    println!(
        "local session renewal fixture: {}",
        fixture.path().display()
    );
    timeout(Duration::from_secs(75), qualify_session(fixture.path())).await??;
    fixture.close()?;
    Ok(())
}

async fn qualify_session(root: &Path) -> Result {
    let cert = write_admin_identity(root)?;
    let auth = admin_tls::sign(admin_tls::claims("operator"));
    let (endpoints, voters) = reserve_placement();
    // Reuse the ordinary deployment and defer the first timer tick beyond
    // this fixture, on the ingress too. No scheduled/TTL workload is needed.
    let quiet_timer = |command: &mut Command| {
        command.args(["--sweep-interval-millis", "120000"]);
    };
    eprintln!("session phase: start three fresh ordinary replicas");
    let mut first = Process::start_with(root, 1, &endpoints, &voters, quiet_timer)?;
    let mut second = Process::start_with(root, 2, &endpoints, &voters, quiet_timer)?;
    let initial = first
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    let leader = log_field(&initial, "leader").unwrap();
    let term = log_field(&initial, "term").unwrap();
    assert!((1..=2).contains(&leader));
    let mut ingress = Process::start_with(root, 3, &endpoints, &voters, quiet_timer)?;
    let observed = ingress
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    assert_eq!(log_field(&observed, "leader"), Some(leader));
    assert_eq!(log_field(&observed, "term"), Some(term));
    println!("session ingress voter=3 leader={leader} term={term}");

    let mut admin = admin_tls::client(ingress.admin, &cert, "localhost").await?;
    let queue = timeout(
        WAIT,
        admin.create_entity(admin_tls::request(create("sessions"), &auth)),
    )
    .await??
    .into_inner();
    let (sequence, token, deadline) = timeout(WAIT, renew_and_complete(ingress.amqp)).await??;

    // Keep the group online through the terminal exchange and normal catalog
    // reads. The offline checks below, not a forwarded read, prove application
    // reached each individual store.
    eprintln!("session phase: catalog reads, then natural joined shutdowns");
    timeout(WAIT, async {
        let mut first_admin = admin_tls::client(first.admin, &cert, "localhost").await?;
        let mut second_admin = admin_tls::client(second.admin, &cert, "localhost").await?;
        for (voter, client) in [
            (1, &mut first_admin),
            (2, &mut second_admin),
            (3, &mut admin),
        ] {
            assert_catalog(voter, client, &auth, std::slice::from_ref(&queue)).await?;
        }
        Ok::<_, Box<dyn Error>>(())
    })
    .await??;
    // Let quiet replication advance under the existing deadline. Only the
    // persisted applied prefix below qualifies any voter.
    sleep(Duration::from_secs(1)).await;
    ingress.signal()?;
    let ingress_result = ingress.wait().await?;
    first.signal()?;
    second.signal()?;
    let first_result = first.wait().await?;
    let second_result = second.wait().await?;
    for (voter, (exit, log)) in [(1, first_result), (2, second_result), (3, ingress_result)] {
        let joined = assert_shutdown(exit, &log);
        assert_eq!(log_field(joined, "term"), Some(term));
        assert_eq!(
            log_field(joined, "clock_samples").unwrap() > 0,
            voter == leader
        );
        if voter == 3 {
            assert_eq!(log_field(joined, "leader"), Some(leader));
        }
        println!("session voter={voter} exit={exit}; {joined}");
    }
    assert_session_originals(
        &[
            persisted(&first.store)?,
            persisted(&second.store)?,
            persisted(&ingress.store)?,
        ],
        sequence,
        token,
        deadline,
    )
}

async fn renew_and_complete(address: SocketAddr) -> Result<(SequenceNumber, LockToken, Timestamp)> {
    eprintln!("session phase: send ready message and acquire original grant through voter 3");
    let mut connection = Connection::builder()
        .container_id("session-renewal-follower")
        .open(format!("amqp://{address}").as_str())
        .await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut sender = Sender::attach(&mut session, "session-renewal-sender", "sessions").await?;
    assert!(matches!(
        sender
            .send(message("held for renewal", Some(SESSION)))
            .await?,
        Outcome::Accepted(_)
    ));
    let mut filter = FilterSet::default();
    filter.insert(
        Symbol::from(protocol_amqp::SESSION_FILTER),
        Value::String(SESSION.into()),
    );
    let mut receiver = Receiver::builder()
        .name(LINK)
        .source(Source::builder().address("sessions").filter(filter).build())
        .attach(&mut session)
        .await?;
    let delivery = receiver.recv().await.map_err(|error| {
        format!(
            "native session Receive: {error}; peer detach={:?}",
            receiver.detach_error()
        )
    })?;
    assert_message(delivery.message(), "held for renewal");
    let annotations = delivery.message().message_annotations.as_ref().unwrap();
    let Some(Value::Long(sequence)) =
        annotations.get(&AnnotationKey::from("x-opt-sequence-number"))
    else {
        panic!("the original transfer has a sequence");
    };
    let sequence = SequenceNumber::new(u64::try_from(*sequence)?);
    let Some(Value::Timestamp(old_deadline)) =
        annotations.get(&AnnotationKey::from("x-opt-locked-until"))
    else {
        panic!("the original transfer has the session deadline");
    };
    let Some(Value::Uuid(token)) = delivery
        .message()
        .delivery_annotations
        .as_ref()
        .and_then(|annotations| annotations.get(&AnnotationKey::from("x-opt-lock-token")))
    else {
        panic!("the original transfer has a lock token");
    };
    let token_bytes: [u8; 16] = token.clone().into();
    assert_eq!(&token_bytes[..8], &[0; 8]);
    let lock_token = LockToken::new(u64::from_be_bytes(token_bytes[8..].try_into()?));

    let mut replies = Receiver::builder()
        .name("session-renewal-responses")
        .source("sessions/$management")
        .target(REPLIES)
        .attach(&mut session)
        .await?;
    let mut requests = Sender::attach(
        &mut session,
        "session-renewal-requests",
        "sessions/$management",
    )
    .await?;
    let session_id = (
        Value::String(protocol_amqp::SESSION_ID.into()),
        Value::String(SESSION.into()),
    );
    let renewed = management(
        &mut requests,
        &mut replies,
        protocol_amqp::RENEW_SESSION_LOCK_OPERATION,
        OrderedMap::from_iter([session_id.clone()]),
    )
    .await?;
    let Body::Value(Value::Map(body)) = renewed.body else {
        panic!("session renewal has a map response");
    };
    let Some(Value::Timestamp(deadline)) =
        body.get(&Value::String(protocol_amqp::EXPIRATION.into()))
    else {
        panic!("session renewal has a deadline");
    };
    assert!(deadline.milliseconds() > old_deadline.milliseconds());
    let deadline = Timestamp::from_millis(u64::try_from(deadline.milliseconds())?);
    let completed = management(
        &mut requests,
        &mut replies,
        protocol_amqp::UPDATE_DISPOSITION_OPERATION,
        OrderedMap::from_iter([
            session_id,
            (
                Value::String(protocol_amqp::LOCK_TOKENS.into()),
                Value::Array(Array::from(vec![Value::Uuid(Uuid::from(token_bytes))])),
            ),
            (
                Value::String("disposition-status".into()),
                Value::String("completed".into()),
            ),
        ]),
    )
    .await?;
    assert_eq!(completed.body, Body::Value(Value::Null));
    receiver.close().await?;
    connection.close().await?;
    Ok((sequence, lock_token, deadline))
}

async fn management(
    requests: &mut Sender,
    replies: &mut Receiver,
    operation: &'static str,
    fields: OrderedMap<Value, Value>,
) -> Result<Message> {
    let request = Message::builder()
        .properties(Properties {
            message_id: Some(operation.to_owned().into()),
            reply_to: Some(REPLIES.into()),
            ..Properties::default()
        })
        .application_properties(
            ApplicationProperties::builder()
                .insert(protocol_amqp::OPERATION_PROPERTY, operation)
                .insert(protocol_amqp::ASSOCIATED_LINK_NAME_PROPERTY, LINK)
                .build(),
        )
        .body(Body::Value(Value::Map(fields)))
        .build();
    assert!(matches!(
        requests.send(request).await?,
        Outcome::Accepted(_)
    ));
    let response = replies.recv().await?;
    let message = response.message().clone();
    assert_eq!(
        message
            .properties
            .as_ref()
            .and_then(|properties| properties.correlation_id.clone()),
        Some(operation.to_owned().into())
    );
    assert_eq!(
        message
            .application_properties
            .as_ref()
            .unwrap()
            .get(protocol_amqp::STATUS_CODE_PROPERTY),
        Some(&Value::Int(200)),
        "{operation}: {message:?}"
    );
    println!("session wire voter=3 operation={operation} status=200");
    replies.accept(&response).await?;
    Ok(message)
}

fn assert_session_originals(
    replicas: &[(Vec<Vec<u8>>, StateMachine<MemoryStore>); 3],
    sequence: SequenceNumber,
    token: LockToken,
    deadline: Timestamp,
) -> Result {
    let ns = NamespaceName::new(NAMESPACE)?;
    let entity = EntityPath::new("sessions")?;
    let common = replicas
        .iter()
        .map(|(originals, _)| originals.len())
        .min()
        .unwrap();
    let prefix = &replicas[0].0[..common];
    for (originals, _) in replicas {
        assert_eq!(&originals[..common], prefix);
    }
    let proposals = prefix
        .iter()
        .map(|original| DurableProposal::decode(original))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let (received, grant) = proposals
        .iter()
        .enumerate()
        .find_map(|(index, proposal)| match &proposal.command().kind {
            CommandKind::ReceiveUnderSessionLock {
                session,
                deferred_sequences: None,
            } if proposal.command().entity == entity => Some((index, session)),
            _ => None,
        })
        .ok_or("each store must include the original V15 session receive")?;
    assert_eq!(grant.session_id.as_str(), SESSION);
    assert_eq!(&prefix[received][4..8], &15u32.to_be_bytes());
    let authority = proposals[received].authority();
    let DurableProposalAuthority::Bound(binding) = authority else {
        panic!("the V15 original retained its binding");
    };
    let accepted = proposals[..received]
        .iter()
        .position(|proposal| {
            proposal.authority() == authority
                && matches!(&proposal.command().kind,
                CommandKind::AcceptSession { session_id: Some(session_id), .. }
                    if session_id == &grant.session_id)
        })
        .ok_or("bound session acceptance must precede V15 receive")?;
    let renewed = proposals.iter().enumerate().skip(received + 1).find_map(|(index, proposal)| {
        (proposal.authority() == authority
            && matches!(&proposal.command().kind,
                CommandKind::RenewSessionLock { session, lock_duration_millis: None } if session == grant)
            && proposal.command().issued_at.saturating_add_millis(SESSION_LOCK_MILLIS) == deadline)
            .then_some(index)
    }).ok_or("same bound grant must have the broker-confirmed renewal")?;
    let completed = proposals.iter().enumerate().skip(renewed + 1).find_map(|(index, proposal)| {
        (proposal.authority() == authority
            && matches!(&proposal.command().kind, CommandKind::SessionDelivery(operation)
                if operation.hold() == grant && matches!(operation.operation(),
                    CommandKind::Complete { sequence: actual, lock_token } if *actual == sequence && *lock_token == token)))
            .then_some(index)
    }).ok_or("each store must include the V13 completion of the original token")?;
    assert_eq!(&prefix[completed][4..8], &13u32.to_be_bytes());
    for (voter, (originals, machine)) in replicas.iter().enumerate() {
        assert_eq!(&machine.bind_entity(&ns, &entity)?, binding);
        assert!(machine.message(&ns, &entity, sequence)?.is_none());
        println!(
            "session offline voter={} applied_originals={} accept={} receive_v15={} renew={} complete_v13={} generation={} session_token={} delivery_token={} sequence={}",
            voter + 1,
            originals.len(),
            accepted + 1,
            received + 1,
            renewed + 1,
            completed + 1,
            binding.generation(),
            grant.token,
            token,
            sequence,
        );
    }
    Ok(())
}
