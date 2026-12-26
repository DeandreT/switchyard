//! Real `switchyard` processes, each with its own listeners and Fjall store.
#![cfg(target_os = "linux")]

mod admin_tls;
#[path = "local_replicated_server/create_evidence.rs"]
mod create_evidence;
#[path = "local_replicated_server/custody.rs"]
mod custody;
#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[path = "local_replicated_server/group.rs"]
mod group;
#[path = "local_replicated_server/native_publication.rs"]
mod native_publication;
mod operator;
#[cfg(all(feature = "local-partition-test-support", debug_assertions))]
#[path = "local_replicated_server/partition.rs"]
mod partition;

#[path = "local_replicated_server/session_renewal.rs"]
mod session_renewal;

use std::{
    error::Error,
    fs::{self, File},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus},
    time::Duration,
};

use admin_api::wire::{self, EntityKind, entity_service_client::EntityServiceClient};
use amqp::{
    Attach, Begin, Body, ClientConnection as Connection, ClientReceiver as Receiver,
    ClientSender as Sender, ClientSession as Session, FilterSet, Flow, Frame, Header, Message,
    MessageAnnotations, Open, Outcome, Performative, Properties, ProtocolHeader,
    ReceiverSettleMode, Role, SenderSettleMode, Source, Symbol, Value, read_frame,
    read_protocol_header, write_frame, write_protocol_header,
};
use cluster::{
    CommittedReplay, Journal,
    consensus::{
        ConsensusIdentity, ConsensusStore, RetainedLogLimits, Voter, raft::eraftpb::Entry,
    },
};
use domain::{
    CommandKind, DeadLetterReason, DurableProposal, DurableProposalAuthority, EntityPath,
    NamespaceName, ReceiveMode, SequenceNumber, StateMachine,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value as Json, json};
use server::{Clock, SystemClock};
use storage::{
    ConsensusBackend, ConsensusFjallStore, ConsensusMemoryStore, Key, MemoryStore, StateStore,
    Value as StoreValue, WriteBatch,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};
use tonic::{Code, transport::Channel};

use create_evidence::{Create, observe_create};
use custody::{REPLICA_JOINED, SHUTDOWN_COMPLETE, inspection_copy};
use endpoints::EndpointLease;
use group::Group;
#[path = "local_replicated_server/restart_setup.rs"]
mod restart_setup;
use restart_setup::{
    create_restart_queue, finish_failed_restart_group, replica_fixture, restart_command,
    retain_fixture, start_restart_group,
};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;
const WAIT: Duration = Duration::from_secs(60);
const SHUTDOWN_SECONDS: u64 = 10;
const SESSION_LOCK_MILLIS: u64 = 120_000;
const NAMESPACE: &str = "tenant";
// The catalog sweep should visit scheduled `orders` before the TTL queue and its shadow.
const TTL_QUEUE: &str = "ttl-expiry";

struct Process {
    child: Child,
    amqp: SocketAddr,
    admin: SocketAddr,
    store: PathBuf,
    log: PathBuf,
    graceful_only: bool,
}

impl Process {
    fn start_with(
        root: &Path,
        voter: usize,
        endpoints: &[SocketAddr; 12],
        voters: &[Json],
        configure: impl FnOnce(&mut Command),
    ) -> Result<Self> {
        Self::start_with_default_timers(root, voter, endpoints, voters, |command| {
            configure(command);
            if !command
                .get_args()
                .any(|arg| arg == "--sweep-interval-millis")
            {
                // In the consumer fixture only voter 3's timer should tick.
                let sweep = if voter == 3 { "1000" } else { "120000" };
                command.args(["--sweep-interval-millis", sweep]);
            }
        })
    }

    fn start_with_default_timers(
        root: &Path,
        voter: usize,
        endpoints: &[SocketAddr; 12],
        voters: &[Json],
        configure: impl FnOnce(&mut Command),
    ) -> Result<Self> {
        Self::spawn(root, voter, voter, endpoints, Some(voters), 0, configure)
    }

    fn reopen(
        root: &Path,
        voter: usize,
        endpoints: &[SocketAddr; 12],
        generation: u32,
    ) -> Result<Self> {
        Self::reopen_from(root, voter, voter, endpoints, generation)
    }

    fn reopen_from(
        root: &Path,
        voter: usize,
        store_voter: usize,
        endpoints: &[SocketAddr; 12],
        generation: u32,
    ) -> Result<Self> {
        Self::spawn(
            root,
            voter,
            store_voter,
            endpoints,
            None,
            generation,
            |command| {
                restart_command(command);
                if generation == 2 && voter == store_voter {
                    command
                        .env(
                            "RUST_LOG",
                            "info,switchyard_local_restart=debug,switchyard::local_replication=debug,switchyard_receipt=debug",
                        )
                        .env("SWITCHYARD_TRACE_RECEIVE_LINK", "after-restart")
                        .env("SWITCHYARD_TRACE_RECEIVE_ENTITY", "orders");
                }
            },
        )
    }

    fn spawn(
        root: &Path,
        voter: usize,
        store_voter: usize,
        endpoints: &[SocketAddr; 12],
        voters: Option<&[Json]>,
        generation: u32,
        configure: impl FnOnce(&mut Command),
    ) -> Result<Self> {
        let store = root.join(format!("store-{store_voter}"));
        let log = if voters.is_some() {
            root.join(format!("voter-{voter}.log"))
        } else {
            root.join(format!(
                "voter-{voter}-reopen-{generation}-store-{store_voter}.log"
            ))
        };
        let placement = root.join(format!("placement-{voter}.json"));
        if let Some(voters) = voters {
            fs::write(
                &placement,
                serde_json::to_vec(&json!({
                    "cluster": "server-fixture",
                    "group": "orders",
                    "local": voter,
                    "voters": voters,
                }))?,
            )?;
        }
        let amqp = endpoints[4 * (voter - 1) + 2];
        let admin = endpoints[4 * (voter - 1) + 3];
        let file = File::create(&log)?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_switchyard"));
        command
            .args([
                "--mode",
                "development",
                "--voters",
                "3",
                "--namespace",
                NAMESPACE,
                "--storage",
                "fjall",
                "--local-replication",
            ])
            .arg(placement)
            .arg("--data-dir")
            .arg(&store)
            .args([
                "--listen",
                &amqp.to_string(),
                "--admin-listen",
                &admin.to_string(),
                "--shutdown-timeout-secs",
                &SHUTDOWN_SECONDS.to_string(),
                "--admission-timeout-secs",
                "30",
            ])
            .arg("--admin-tls-certificate")
            .arg(root.join("cert.pem"))
            .arg("--admin-tls-private-key")
            .arg(root.join("key.pem"))
            .arg("--admin-jwt-policy-file")
            .arg(root.join("policy.json"))
            .env(
                "RUST_LOG",
                "info,server::timer=debug,server::admin_listener=debug,switchyard::local_replication=debug",
            )
            .env("NO_COLOR", "1")
            .env("TOKIO_WORKER_THREADS", "2")
            .env_remove("SWITCHYARD_TEST_HOLD_REPLICA_OPEN")
            .env_remove("SWITCHYARD_TEST_PARTITION_PIPE")
            .env_remove("SWITCHYARD_TEST_NATIVE_PERSISTENCE_PIPE")
            .stdout(file.try_clone()?)
            .stderr(file);
        if voters.is_none() {
            command.arg("--local-replication-reopen");
        }
        if std::env::var_os("SWITCHYARD_TRACE_RECEIVE_WITNESS").is_some() {
            command
                .env(
                    "RUST_LOG",
                    "info,server::timer=debug,server::admin_listener=debug,switchyard::local_replication=debug,switchyard_receipt=debug",
                )
                .env("SWITCHYARD_TRACE_RECEIVE_LINK", "scheduled")
                .env("SWITCHYARD_TRACE_RECEIVE_ENTITY", "orders");
        }
        configure(&mut command);
        let child = command.spawn()?;
        eprintln!(
            "native start pid={} utc={}",
            child.id(),
            time::OffsetDateTime::now_utc()
        );
        Ok(Self {
            child,
            amqp,
            admin,
            store,
            log,
            graceful_only: false,
        })
    }

    async fn wait_log(&mut self, predicate: impl FnMut(&str) -> bool) -> Result<String> {
        self.wait_log_within(WAIT, predicate).await
    }

    async fn wait_log_within(
        &mut self,
        wait: Duration,
        mut predicate: impl FnMut(&str) -> bool,
    ) -> Result<String> {
        timeout(wait, async {
            loop {
                let log = fs::read_to_string(&self.log)?;
                if let Some(line) = log.lines().find(|line| predicate(line)) {
                    return Ok(line.to_owned());
                }
                if let Some(status) = self.child.try_wait()? {
                    return Err(format!("{} exited {status}:\n{log}", self.log.display()).into());
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|error| format!("waiting for {}: {error}", self.log.display()))?
    }

    fn signal(&self) -> Result {
        kill_process(Pid::from_child(&self.child), Signal::TERM)?;
        Ok(())
    }

    async fn wait(&mut self) -> Result<(ExitStatus, String)> {
        let status = timeout(WAIT, async {
            loop {
                if let Some(status) = self.child.try_wait()? {
                    return Ok::<_, std::io::Error>(status);
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await??;
        Ok((status, fs::read_to_string(&self.log)?))
    }
}

fn log_field(line: &str, key: &str) -> Option<u64> {
    line.split_whitespace()
        .find_map(|part| part.strip_prefix(key)?.strip_prefix('='))?
        .parse()
        .ok()
}

fn verify_shutdown(status: ExitStatus, log: &str) -> Result<&str> {
    if !status.success() {
        return Err(format!("voter shutdown exited with {status}").into());
    }
    verify_shutdown_trace(log, false)
}

fn verify_shutdown_trace(log: &str, owner_failed: bool) -> Result<&str> {
    // On owner failure, `Running::failed` already reaped the replica task
    // before the process began draining transports.
    let (early, late): (&[&str], &[&str]) = if owner_failed {
        (&[REPLICA_JOINED], &[])
    } else {
        (
            &[],
            &[REPLICA_JOINED, "shutdown stage finished stage=replica"],
        )
    };
    let mut previous = None;
    let transport = [
        "shutdown stage finished stage=listener-admission",
        "shutdown stage finished stage=protocol-cleanup",
        "shutdown stage finished stage=timer",
        "shutdown stage finished stage=broker",
        "local forwarding owner joined",
        "shutdown stage finished stage=forwarding",
    ];
    for needle in early
        .iter()
        .copied()
        .chain(transport)
        .chain(late.iter().copied())
        .chain([SHUTDOWN_COMPLETE])
    {
        let mut matching = log.match_indices(needle);
        let (position, _) = matching
            .next()
            .ok_or_else(|| format!("missing shutdown marker: {needle}"))?;
        if matching.next().is_some() || previous.is_some_and(|before| before >= position) {
            return Err(format!("duplicate or out-of-order shutdown marker: {needle}").into());
        }
        previous = Some(position);
    }
    let completed = log
        .lines()
        .find(|line| line.contains(SHUTDOWN_COMPLETE))
        .ok_or("missing shutdown completion")?;
    let elapsed = log_field(completed, "elapsed_millis").ok_or("missing shutdown duration")?;
    if elapsed >= SHUTDOWN_SECONDS * 1000 {
        return Err("shutdown completion did not record a duration within the budget".into());
    }
    log.lines()
        .find(|line| line.contains(REPLICA_JOINED))
        .ok_or_else(|| "missing local replica join".into())
}

fn assert_shutdown(status: ExitStatus, log: &str) -> &str {
    verify_shutdown(status, log).unwrap_or_else(|error| panic!("{error}:\n{log}"))
}

fn write_admin_identity(path: &Path) -> Result<String> {
    let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec!["localhost".into()])?;
    let cert = cert.pem();
    fs::write(path.join("cert.pem"), &cert)?;
    fs::write(path.join("key.pem"), key_pair.serialize_pem())?;
    fs::write(path.join("policy.json"), admin_tls::policy().to_string())?;
    Ok(cert)
}

fn voter_placement(endpoints: &[SocketAddr; 12]) -> Vec<Json> {
    endpoints
        .as_chunks::<4>()
        .0
        .iter()
        .enumerate()
        .map(|(i, addresses)| {
            json!({
                "id": i + 1,
                "raft": addresses[0],
                "forward": addresses[1],
            })
        })
        .collect()
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn signal_during_replica_open_keeps_the_original_and_deadline() -> Result {
    restart_setup::released_replica_open().await
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn signal_during_held_replica_open_exits_at_the_original_deadline() -> Result {
    restart_setup::held_replica_open().await
}

fn create(path: &str) -> wire::CreateEntityRequest {
    wire::CreateEntityRequest {
        namespace: NAMESPACE.into(),
        path: path.into(),
        kind: EntityKind::Queue as i32,
        requires_session: (path == "sessions").then_some(true),
        lock_duration_millis: (path == "sessions").then_some(SESSION_LOCK_MILLIS),
        ..Default::default()
    }
}

async fn assert_catalog(
    voter: usize,
    admin: &mut EntityServiceClient<Channel>,
    token: &str,
    expected: &[wire::Entity],
) -> Result {
    eprintln!("quorum read: voter {voter} ListEntities");
    let listed = admin
        .list_entities(admin_tls::request(admin_tls::list(), token))
        .await?
        .into_inner()
        .entities;
    assert_eq!(listed.len(), expected.len());
    for entity in expected {
        eprintln!("quorum read: voter {voter} GetEntity {}", entity.path);
        let get = wire::GetEntityRequest {
            namespace: NAMESPACE.into(),
            path: entity.path.clone(),
            ..Default::default()
        };
        assert_eq!(
            &admin
                .get_entity(admin_tls::request(get, token))
                .await?
                .into_inner(),
            entity
        );
        assert!(listed.contains(entity));
    }
    Ok(())
}

fn message(id: &str, group: Option<&str>) -> Message {
    Message::builder()
        .properties(Properties {
            message_id: Some(id.into()),
            group_id: group.map(str::to_owned),
            ..Default::default()
        })
        .body(Body::Data(vec![id.as_bytes().to_vec().into()]))
        .build()
}

fn assert_message(message: &Message, expected: &str) {
    assert_eq!(
        message
            .properties
            .as_ref()
            .and_then(|properties| properties.message_id.as_ref()),
        Some(&expected.into()),
    );
    let Body::Data(sections) = &message.body else {
        panic!("expected AMQP data");
    };
    let bytes: Vec<_> = sections
        .iter()
        .flat_map(|section| section.iter().copied())
        .collect();
    assert_eq!(bytes, expected.as_bytes());
}

async fn perform(
    peer: &mut TcpStream,
    channel: u16,
    command: Performative,
) -> Result<Performative> {
    write_frame(
        peer,
        &Frame::Amqp {
            channel,
            performative: Some(command),
            payload: Vec::new(),
        },
    )
    .await?;
    let Frame::Amqp {
        performative: Some(reply),
        ..
    } = read_frame(peer).await?
    else {
        return Err("expected a peer performative".into());
    };
    Ok(reply)
}

async fn assert_direct_refusal(address: SocketAddr) -> Result {
    // The test client always advertises a finite limit. Use raw Attach to
    // actually exercise an absent max-message-size on a presettled link.
    let mut peer = TcpStream::connect(address).await?;
    write_protocol_header(&mut peer, ProtocolHeader::AMQP).await?;
    assert_eq!(read_protocol_header(&mut peer).await?, ProtocolHeader::AMQP);
    assert!(matches!(
        perform(&mut peer, 0, Performative::Open(Open::new("direct-delete"))).await?,
        Performative::Open(_)
    ));
    assert!(matches!(
        perform(&mut peer, 1, Performative::Begin(Begin::default())).await?,
        Performative::Begin(_)
    ));
    let attach = Attach {
        name: "direct-delete".into(),
        handle: 0,
        role: Role::Receiver,
        snd_settle_mode: SenderSettleMode::Settled,
        rcv_settle_mode: ReceiverSettleMode::First,
        source: Some(Source::builder().address("orders").build()),
        target: None,
        unsettled: None,
        incomplete_unsettled: false,
        initial_delivery_count: None,
        max_message_size: None,
        offered_capabilities: None,
        desired_capabilities: None,
        properties: None,
    };
    assert!(matches!(
        perform(&mut peer, 1, Performative::Attach(Box::new(attach))).await?,
        Performative::Attach(_)
    ));
    let flow = Flow {
        incoming_window: u32::MAX,
        outgoing_window: u32::MAX,
        handle: Some(0),
        delivery_count: Some(0),
        link_credit: Some(1),
        ..Flow::default()
    };
    let Performative::Detach(detach) = perform(&mut peer, 1, Performative::Flow(flow)).await?
    else {
        return Err("unstaged destructive receive did not detach".into());
    };
    assert!(
        detach
            .error
            .and_then(|error| error.description)
            .is_some_and(|description| description.contains("requires a staged peek-lock"))
    );
    Ok(())
}

async fn unsettled_and_staged(
    session: &mut Session,
    sender: &mut Sender,
    ingress: SocketAddr,
) -> Result {
    let mut receiver = Receiver::attach(session, "ordinary", "orders").await?;
    assert!(matches!(
        sender.send(message("retry", None)).await?,
        Outcome::Accepted(_)
    ));
    let first = receiver.recv().await?;
    assert_message(first.message(), "retry");
    receiver.release(&first).await?;
    let second = receiver.recv().await?;
    assert_message(second.message(), "retry");
    assert_eq!(second.message().header.as_ref().unwrap().delivery_count, 1);
    receiver.accept(&second).await?;
    receiver.close().await?;

    assert!(matches!(
        sender.send(message("staged", None)).await?,
        Outcome::Accepted(_)
    ));
    assert_direct_refusal(ingress).await?;
    let mut staged = Receiver::builder()
        .name("bounded-delete")
        .source("orders")
        .sender_settle_mode(SenderSettleMode::Settled)
        .max_message_size(Some(4096))
        .attach(session)
        .await?;
    assert_message(staged.recv().await?.message(), "staged");
    staged.close().await?;
    Ok(())
}

async fn session_delivery(session: &mut Session) -> Result<Receiver> {
    let mut sender = Sender::attach(session, "session-sender", "sessions").await?;
    assert!(matches!(
        sender.send(message("session", Some("cart"))).await?,
        Outcome::Accepted(_)
    ));
    let mut filter = FilterSet::default();
    filter.insert(
        Symbol::from(protocol_amqp::SESSION_FILTER),
        Value::String("cart".into()),
    );
    let mut receiver = Receiver::builder()
        .name("held-session")
        .source(
            amqp::Source::builder()
                .address("sessions")
                .filter(filter)
                .build(),
        )
        .attach(session)
        .await?;
    let delivery = receiver.recv().await?;
    assert_message(delivery.message(), "session");
    receiver.accept(&delivery).await?;
    // SIGTERM, rather than the fixture, closes this link and releases the grant.
    Ok(receiver)
}

async fn timer_delivery(session: &mut Session, orders: &mut Sender) -> Result {
    eprintln!("timer phase: send TTL message");
    let mut expiry = Sender::attach(session, "ttl-sender", TTL_QUEUE).await?;
    let mut ttl = message("expires", None);
    ttl.header = Some(Header {
        ttl: Some(1500),
        ..Header::default()
    });
    assert!(matches!(expiry.send(ttl).await?, Outcome::Accepted(_)));

    eprintln!("timer phase: attach receiver and submit scheduled send");
    let mut receiver = Receiver::attach(session, "scheduled", "orders").await?;
    let mut scheduled = message("scheduled", None);
    let due = i64::try_from(SystemClock.now().as_millis())? + 3000;
    let mut annotations = MessageAnnotations::default();
    annotations.insert("x-opt-scheduled-enqueue-time", Value::Timestamp(due.into()));
    scheduled.message_annotations = Some(annotations);
    assert!(matches!(
        orders.send(scheduled).await?,
        Outcome::Accepted(_)
    ));
    let describe = |receiver: &Receiver, error: amqp::EngineError| {
        let detach = receiver.detach_error();
        let condition = detach.as_ref().map(|error| &error.condition);
        format!(
            "voter=3 link=scheduled waiting Receive failed: {error}; detach condition={condition:?}"
        )
    };
    match timeout(Duration::from_millis(200), receiver.recv()).await {
        Err(_) => {}
        Ok(Err(error)) => return Err(describe(&receiver, error).into()),
        Ok(Ok(_)) => return Err("scheduled transfer arrived during the no-delivery probe".into()),
    }
    eprintln!("timer phase: await activated AMQP transfer");
    let activated = receiver
        .recv()
        .await
        .map_err(|error| describe(&receiver, error))?;
    if std::env::var_os("SWITCHYARD_TRACE_RECEIVE_WITNESS").is_some() {
        eprintln!("receipt client voter=3 link=scheduled transfer received");
    }
    assert_message(activated.message(), "scheduled");
    assert!(SystemClock.now().as_millis() >= u64::try_from(due)?);
    receiver.accept(&activated).await?;
    receiver.close().await?;
    eprintln!("timer phase: activated transfer accepted");
    Ok(())
}

/// Read the *closed* format-4 directory. Copy only domain and indexed journal
/// rows to memory, so validation cannot replay or repair the original store.
fn persisted(path: &Path) -> Result<(Vec<Vec<u8>>, StateMachine<MemoryStore>)> {
    let mut batch = WriteBatch::default();
    for (key, value) in retained_rows(path)? {
        if matches!(key[0], 0..=0x11 | 0xf0 | 0xf1) {
            batch.push_put(key, value);
        }
    }
    let mirror = MemoryStore::default();
    mirror.apply(batch)?;
    let replay = CommittedReplay::open(mirror.clone())?;
    let applied = replay.applied_index()?;
    assert!(applied > 0);
    let journal = Journal::open(mirror.clone())?;
    let mut originals = Vec::new();
    for start in (1..=applied).step_by(64) {
        for entry in journal.read_committed(start, 64)? {
            if entry.index() <= applied {
                originals.push(entry.payload().to_vec());
            }
        }
    }
    assert_eq!(originals.len() as u64, applied);
    Ok((originals, StateMachine::new(mirror)))
}

fn retained_rows(path: &Path) -> Result<Vec<(Key, StoreValue)>> {
    let store = ConsensusFjallStore::reopen(path)?;
    let mut cursor = Vec::new();
    let mut rows = Vec::new();
    loop {
        let page = store.scan_from(b"", &cursor, 64)?;
        let Some((last, _)) = page.last() else {
            break;
        };
        assert!(
            rows.len() + page.len() <= 4096,
            "fixture exceeded its inspection bound"
        );
        cursor = last.clone();
        cursor.push(0);
        rows.extend(page);
    }
    Ok(rows)
}

fn retained_raft(
    path: &Path,
    identity: &ConsensusIdentity,
    local: u64,
) -> Result<ConsensusStore<ConsensusMemoryStore>> {
    let mut memory = ConsensusMemoryStore::default();
    let mut batch = WriteBatch::default();
    for (key, value) in retained_rows(path)? {
        if key[0] == 0xf2 {
            batch.push_put(key, value);
        }
    }
    memory.apply(batch)?;
    Ok(ConsensusStore::open(
        memory,
        identity.clone(),
        local,
        RetainedLogLimits::default(),
    )?)
}

fn committed_original(
    store: &ConsensusStore<ConsensusMemoryStore>,
    term: u64,
    index: u64,
) -> Result<Vec<u8>> {
    assert!(store.hard_state()?.commit >= index);
    let entry = store
        .read_entries(index, 1)?
        .pop()
        .expect("committed original");
    assert_eq!((entry.term, entry.index), (term, index));
    Ok(entry.data.to_vec())
}

fn committed_prefix(
    store: &ConsensusStore<ConsensusMemoryStore>,
    through: u64,
) -> Result<Vec<Entry>> {
    assert!(store.hard_state()?.commit >= through);
    let mut prefix = Vec::new();
    for start in (1..=through).step_by(64) {
        let limit = (through - start + 1).min(64) as usize;
        let page = store.read_entries(start, limit)?;
        assert_eq!(page.len(), limit);
        prefix.extend(page);
    }
    Ok(prefix)
}

fn assert_persisted(
    replicas: &[(Vec<Vec<u8>>, StateMachine<MemoryStore>); 3],
    leader: usize,
    leader_samples: u64,
) -> Result {
    let common = replicas
        .iter()
        .map(|(originals, _)| originals.len())
        .min()
        .unwrap();
    let leader_log = &replicas[leader - 1].0;
    assert_eq!(leader_samples, leader_log.len() as u64);
    let expected = &leader_log[..common];
    for (originals, _) in replicas {
        assert_eq!(&originals[..common], expected);
    }
    let ns = NamespaceName::new(NAMESPACE)?;
    let orders = EntityPath::new("orders")?;
    let sessions = EntityPath::new("sessions")?;
    let expiry = EntityPath::new(TTL_QUEUE)?;
    let sequence = SequenceNumber::new(1);
    for (_, machine) in replicas {
        for sequence in 1..=4 {
            assert!(
                machine
                    .message(&ns, &orders, SequenceNumber::new(sequence))?
                    .is_none()
            );
        }
        assert!(machine.message(&ns, &sessions, sequence)?.is_none());
        assert!(machine.message(&ns, &expiry, sequence)?.is_none());
        let dead = machine
            .dead_lettered_message(&ns, &expiry, sequence)?
            .expect("timer moved TTL message");
        assert_eq!(dead.message_id, "expires");
        assert_eq!(
            dead.dead_letter.unwrap().reason,
            DeadLetterReason::TimeToLiveExpired
        );
    }
    let proposals: Vec<_> = expected
        .iter()
        .map(|bytes| DurableProposal::decode(bytes))
        .collect::<std::result::Result<_, _>>()?;
    assert!(
        proposals
            .windows(2)
            .all(|pair| pair[0].command().issued_at <= pair[1].command().issued_at)
    );
    assert_eq!(
        proposals
            .iter()
            .filter(|proposal| matches!(proposal.command().kind, CommandKind::CreateQueue { .. }))
            .count(),
        3
    );
    assert_eq!(
        proposals
            .iter()
            .filter(|proposal| matches!(proposal.command().kind, CommandKind::SendContent { .. }))
            .count(),
        5
    );
    assert!(!proposals.iter().any(|proposal| matches!(
        proposal.command().kind,
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        } | CommandKind::ReceiveDeferred {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        }
    )));
    let (bytes, complete) = expected
        .iter()
        .zip(&proposals)
        .find(|(_, proposal)| {
            matches!(&proposal.command().kind, CommandKind::SessionDelivery(delivery)
            if matches!(delivery.operation(), CommandKind::Complete { .. }))
        })
        .expect("a shared indexed session completion");
    assert_eq!(&bytes[4..8], &13u32.to_be_bytes());
    let DurableProposalAuthority::Bound(binding) = complete.authority() else {
        panic!("V13 completion lost its entity binding");
    };
    assert_eq!(
        binding,
        &replicas[leader - 1].1.bind_entity(&ns, &sessions)?
    );
    let CommandKind::SessionDelivery(completed) = &complete.command().kind else {
        unreachable!()
    };
    let (bytes, _) = expected
        .iter()
        .zip(&proposals)
        .find(|(_, proposal)| {
            proposal.authority() == complete.authority()
                && matches!(&proposal.command().kind,
                    CommandKind::ReceiveUnderSessionLock { session, deferred_sequences: None }
                    if session == completed.hold()
                )
        })
        .expect("the bound session receive retained the completed grant");
    assert_eq!(&bytes[4..8], &15u32.to_be_bytes());
    assert!(
        leader_log.iter().any(|bytes| matches!(
            DurableProposal::decode(bytes).unwrap().command().kind,
            CommandKind::ReleaseSession { ref session } if session == completed.hold()
        )),
        "shutdown cleanup released the original grant"
    );
    let persisted_session = replicas[leader - 1]
        .1
        .session(&ns, &sessions, &completed.hold().session_id)?
        .expect("session record was applied");
    assert!(
        persisted_session.lock.is_none(),
        "shutdown must clear the held grant"
    );
    println!(
        "three persisted projections share {common} exact applied originals, including V13 and V15"
    );
    Ok(())
}

#[tokio::test]
async fn follower_serves_real_consumers_and_joins_three_stores() -> Result {
    let _group = Group::Follower.acquire().await?;
    timeout(Duration::from_secs(75), qualify()).await?
}

#[tokio::test]
async fn voter_and_group_restart_keep_the_original_native_message() -> Result {
    let _group = Group::Restart.acquire().await?;
    timeout(Duration::from_secs(75), qualify_reopen()).await?
}

async fn stop_restart_group(nodes: &mut [Process; 3], phase: &str) -> Result {
    for node in &*nodes {
        node.signal()?;
    }
    for (index, node) in nodes.iter_mut().enumerate() {
        let (status, log) = node.wait().await?;
        println!(
            "voter {} {phase}: {status}; {}",
            index + 1,
            assert_shutdown(status, &log)
        );
    }
    Ok(())
}

async fn mutation_position(process: &mut Process, operation: &str) -> Result<(u64, u64)> {
    let operation = format!("operation=\"{operation}\"");
    let line = process
        .wait_log(|line| {
            line.contains("local replicated mutation applied") && line.contains(&operation)
        })
        .await?;
    let term = log_field(&line, "term").ok_or("missing mutation term")?;
    let index = log_field(&line, "raft_index").ok_or("missing mutation index")?;
    Ok((term, index))
}

async fn wait_locally_applied(process: &mut Process, index: u64) -> Result {
    process
        .wait_log(|line| {
            line.contains("local replicated apply advanced")
                && log_field(line, "applied").is_some_and(|applied| applied >= index)
        })
        .await?;
    Ok(())
}

async fn assert_reopened_catalog(
    voter: usize,
    admin: &mut EntityServiceClient<Channel>,
    token: &str,
    entity: &wire::Entity,
) -> Result {
    // A recovered applied index does not prove that the new leader has
    // committed in its current term. The caller owns the read phase deadline.
    loop {
        match assert_catalog(voter, admin, token, std::slice::from_ref(entity)).await {
            Err(error)
                if error
                    .downcast_ref::<tonic::Status>()
                    .is_some_and(|status| status.code() == Code::Unavailable) =>
            {
                sleep(Duration::from_millis(25)).await;
            }
            result => return result,
        }
    }
}

async fn qualify_reopen() -> Result {
    let mut fixture = replica_fixture("switchyard-replicated-reopen-")?;
    let root = fixture.path();
    println!("local replicated restart fixture: {}", root.display());
    let cert = write_admin_identity(root)?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let placement = voter_placement(endpoints);
    let namespace = NamespaceName::new(NAMESPACE)?;
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        namespace.clone(),
        std::array::from_fn(|i| Voter {
            id: (i + 1) as u64,
            endpoint: endpoints[4 * i],
        }),
    )?;
    let (mut nodes, mut admin) =
        start_restart_group(root, endpoints, &placement, 3, &cert, &token).await?;
    let setup_deadline = Instant::now() + WAIT;
    let entity = create_restart_queue(&mut nodes, 3, &mut admin, &token, setup_deadline).await?;
    drop(admin);
    timeout_at(setup_deadline, async {
        let mut connection = Connection::builder()
            .container_id("before-restart-sender")
            .open(&format!("amqp://{}", nodes[2].amqp))
            .await?;
        let mut session = Session::begin(&mut connection).await?;
        let mut sender = Sender::attach(&mut session, "before-restart", "orders").await?;
        let outcome = sender
            .send(message("retained-through-restart", None))
            .await?;
        assert!(matches!(outcome, Outcome::Accepted(_)));
        connection.close().await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await??;
    let (send_term, send_index) = mutation_position(&mut nodes[2], "send").await?;
    timeout(WAIT, async {
        let [first, second, _] = &mut nodes;
        tokio::try_join!(
            wait_locally_applied(first, send_index),
            wait_locally_applied(second, send_index),
        )
    })
    .await??;
    println!("send term={send_term} index={send_index} observed_applied_voters=1,2");

    eprintln!("restart phase: retire and reopen voter 3 on its original store");
    nodes[2].signal()?;
    let (status, log) = nodes[2].wait().await?;
    println!(
        "voter 3 initial: {status}; {}",
        assert_shutdown(status, &log)
    );
    nodes[2] = Process::reopen(root, 3, endpoints, 1)?;
    nodes[2]
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    timeout(WAIT, async {
        let mut admin = admin_tls::client(nodes[2].admin, &cert, "localhost").await?;
        assert_reopened_catalog(3, &mut admin, &token, &entity).await
    })
    .await??;

    eprintln!("restart phase: retire the full fixed group");
    stop_restart_group(&mut nodes, "before group restart").await?;
    let mut before_restart = Vec::new();
    for (index, node) in nodes.iter().enumerate() {
        let copy = inspection_copy(&node.store)?;
        let store = retained_raft(copy.path(), &identity, (index + 1) as u64)?;
        before_restart.push((store.hard_state()?.commit, store));
    }
    before_restart.sort_by_key(|(commit, _)| *commit);
    let (majority_commit, majority) = &before_restart[1];
    assert!(
        *majority_commit >= send_index,
        "accepted send missing from a durable majority"
    );
    let prefix = committed_prefix(majority, *majority_commit)?;
    assert_eq!(
        committed_prefix(&before_restart[2].1, *majority_commit)?,
        prefix
    );
    let original_send = committed_original(majority, send_term, send_index)?;
    assert!(matches!(
        DurableProposal::decode(&original_send)?.command().kind,
        CommandKind::SendContent { .. }
    ));
    println!("retained send term={send_term} index={send_index} majority_commit={majority_commit}");

    eprintln!("restart phase: reopened singleton must still refuse a quorum read");
    nodes[0] = Process::reopen(root, 1, endpoints, 2)?;
    nodes[0]
        .wait_log(|line| line.contains("accepting AMQP connections"))
        .await?;
    timeout(WAIT, async {
        let mut admin = admin_tls::client(nodes[0].admin, &cert, "localhost").await?;
        let refused = admin
            .list_entities(admin_tls::request(admin_tls::list(), &token))
            .await
            .expect_err("reopen does not confer a quorum");
        assert_eq!(refused.code(), Code::Unavailable);
        Ok::<_, Box<dyn Error>>(())
    })
    .await??;
    nodes[1] = Process::reopen(root, 2, endpoints, 2)?;
    nodes[1]
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    eprintln!("restart phase: two reopened voters serve quorum reads before voter 3");
    timeout(WAIT, async {
        let mut admin = admin_tls::client(nodes[1].admin, &cert, "localhost").await?;
        assert_reopened_catalog(2, &mut admin, &token, &entity).await
    })
    .await??;
    nodes[2] = Process::reopen(root, 3, endpoints, 2)?;
    for (index, node) in nodes.iter_mut().enumerate() {
        node.wait_log(|line| line.contains("local replica observed primary"))
            .await?;
        timeout(WAIT, async {
            let mut admin = admin_tls::client(node.admin, &cert, "localhost").await?;
            assert_reopened_catalog(index + 1, &mut admin, &token, &entity).await
        })
        .await??;
    }

    eprintln!("restart phase: settle the accepted pre-restart AMQP message");
    let result = timeout(WAIT, receive_restarted_message(nodes[2].amqp))
        .await
        .unwrap_or_else(|error| Err(error.into()));
    if let Err(error) = result {
        eprintln!("restart AMQP original failed: {error:?}; retiring reopened voters");
        finish_failed_restart_group(&mut nodes).await;
        return Err(error);
    }
    let (complete_term, complete_index) = mutation_position(&mut nodes[2], "complete").await?;
    timeout(WAIT, async {
        for node in &mut nodes {
            wait_locally_applied(node, complete_index).await?;
        }
        Ok::<_, Box<dyn Error>>(())
    })
    .await??;
    println!("settlement term={complete_term} index={complete_index} applied_voters=3");

    stop_restart_group(&mut nodes, "after group restart").await?;
    let mut projections = Vec::new();
    let mut original_complete = None;
    for (index, node) in nodes.iter().enumerate() {
        let store = retained_raft(&node.store, &identity, (index + 1) as u64)?;
        assert_eq!(committed_prefix(&store, *majority_commit)?, prefix);
        let complete = committed_original(&store, complete_term, complete_index)?;
        assert!(matches!(
            DurableProposal::decode(&complete)?.command().kind,
            CommandKind::Complete { .. }
        ));
        if let Some(original) = &original_complete {
            assert_eq!(&complete, original);
        } else {
            original_complete = Some(complete);
        }
        projections.push(persisted(&node.store)?);
    }
    let orders = EntityPath::new("orders")?;
    let common = projections.iter().map(|(log, _)| log.len()).min().unwrap();
    let (expected, _) = &projections[0];
    let expected = &expected[..common];
    assert!(expected.contains(&original_send));
    assert!(expected.contains(&original_complete.expect("committed completion")));
    for (originals, machine) in &projections {
        assert_eq!(&originals[..common], expected);
        assert!(
            machine
                .message(&namespace, &orders, SequenceNumber::new(1))?
                .is_none()
        );
    }
    let mut sent = 0;
    let mut completed = 0;
    for bytes in expected {
        match &DurableProposal::decode(bytes)?.command().kind {
            CommandKind::SendContent { .. } => sent += 1,
            CommandKind::Complete { .. } => completed += 1,
            _ => {}
        }
    }
    assert_eq!((sent, completed), (1, 1));
    fixture.disable_cleanup(retain_fixture());
    Ok(())
}

async fn receive_restarted_message(amqp: SocketAddr) -> Result {
    eprintln!("restart AMQP voter 3: open connection to {amqp}");
    let mut connection = Connection::builder()
        .container_id("after-restart-receiver")
        .open(&format!("amqp://{amqp}"))
        .await?;
    eprintln!("restart AMQP voter 3: Begin session");
    let mut session = Session::begin(&mut connection).await?;
    eprintln!("restart AMQP voter 3: Attach after-restart to orders");
    let mut receiver = Receiver::attach(&mut session, "after-restart", "orders").await?;
    let result: Result = async {
        eprintln!("restart AMQP voter 3: Attach returned; await original Transfer");
        let delivery = receiver.recv().await?;
        eprintln!("restart AMQP voter 3: Transfer received");
        assert_message(delivery.message(), "retained-through-restart");
        eprintln!("restart AMQP voter 3: submit Accepted disposition");
        receiver.accept(&delivery).await?;
        eprintln!("restart AMQP voter 3: Accepted disposition call returned; close receiver");
        receiver.close().await?;
        Ok(())
    }
    .await;
    if result.is_err() {
        eprintln!(
            "restart AMQP voter 3: peer Detach error={:?}",
            receiver.detach_error()
        );
    }
    result?;
    eprintln!("restart AMQP voter 3: receiver close returned; close connection");
    connection.close().await?;
    Ok(())
}

#[tokio::test]
async fn reopen_refuses_another_voters_store_before_logical_writes() -> Result {
    let _group = Group::WrongVoter.acquire().await?;
    timeout(Duration::from_secs(75), async {
        let mut fixture = replica_fixture("switchyard-replicated-reopen-refusal-")?;
        let root = fixture.path();
        println!(
            "local replicated reopen refusal fixture: {}",
            root.display()
        );
        let cert = write_admin_identity(root)?;
        let token = admin_tls::sign(admin_tls::claims("operator"));
        let lease = EndpointLease::reserve()?;
        let endpoints = lease.addresses();
        let placement = voter_placement(endpoints);
        let (mut nodes, mut admin) =
            start_restart_group(root, endpoints, &placement, 2, &cert, &token).await?;
        create_restart_queue(&mut nodes, 2, &mut admin, &token, Instant::now() + WAIT).await?;
        drop(admin);
        let (_, created_index) = mutation_position(&mut nodes[1], "create").await?;
        wait_locally_applied(&mut nodes[1], created_index).await?;
        stop_restart_group(&mut nodes, "before wrong-voter reopen").await?;
        let source = &nodes[1].store;
        let before = retained_rows(inspection_copy(source)?.path())?;
        assert!(before.iter().any(|(key, _)| key[0] == 0xf2));
        assert!(before.iter().any(|(key, _)| key[0] == 0x01));
        let mut wrong = Process::reopen_from(root, 1, 2, endpoints, 1)?;
        assert_eq!(&wrong.store, source);
        let (status, log) = wrong.wait().await?;
        assert_eq!(status.code(), Some(1), "{status}:\n{log}");
        assert!(log.contains("phase=Refused storage=Unready"), "{log}");
        assert!(
            log.contains("persisted consensus identity differs"),
            "{log}"
        );
        assert!(!log.contains("accepting AMQP connections"), "{log}");
        assert_eq!(retained_rows(inspection_copy(source)?.path())?, before);
        println!(
            "voter 1 wrong-store reopen exited {status}; voter 2 retained all {} logical rows",
            before.len()
        );
        fixture.disable_cleanup(retain_fixture());
        Ok(())
    })
    .await?
}

async fn qualify() -> Result {
    let mut root = replica_fixture("switchyard-local-server-")?;
    let path = root.path();
    println!("local replicated server fixture: {}", path.display());
    let cert = write_admin_identity(path)?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let tls = operator::setup(path);
    let start = |voter| {
        Process::start_with(path, voter, endpoints, &voters, |command| {
            if voter == 3 {
                command
                    .args(["--operator-listen", "127.0.0.1:0"])
                    .arg("--operator-tls-certificate")
                    .arg(path.join("ops.pem"))
                    .arg("--operator-tls-private-key")
                    .arg(path.join("ops-key.pem"))
                    .arg("--operator-jwt-policy-file")
                    .arg(path.join("ops.json"));
            }
            command
                .env("SWITCHYARD_TRACE_SESSION_QUEUE_CREATE", "1")
                .env(
                    "RUST_LOG",
                    "info,server::observability=debug,server::timer=debug,server::admin_listener=debug,switchyard::local_replication=debug,switchyard_receipt=debug",
                );
        })
    };
    let mut first = start(1)?;
    first
        .wait_log(|line| line.contains("accepting AMQP connections"))
        .await?;
    let mut first_admin = admin_tls::client(first.admin, &cert, "localhost").await?;
    let before = first_admin
        .create_entity(admin_tls::request(create("no-quorum"), &token))
        .await
        .unwrap_err();
    assert_eq!(before.code(), Code::Unavailable);
    let isolated = first
        .wait_log(|line| {
            line.contains("replicated readiness changed") && line.contains("authority=Unready")
        })
        .await?;
    assert!(isolated.contains("aggregate=Unready"));
    println!("no quorum: {isolated}");
    let mut second = start(2)?;
    let initial = first
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    let leader = usize::try_from(log_field(&initial, "leader").unwrap())?;
    assert!((1..=2).contains(&leader));
    let term = log_field(&initial, "term").unwrap();
    let mut ingress = start(3)?;
    let observed = ingress
        .wait_log(|line| line.contains("local replica observed primary"))
        .await?;
    assert_eq!(log_field(&observed, "leader"), Some(leader as u64));
    assert_eq!(log_field(&observed, "term"), Some(term));
    let sampled = ingress
        .wait_log(|line| {
            line.contains("replicated readiness changed")
                && line.contains("authority=Ready")
                && line.contains("applied=Ready")
                && line.contains("caught_up=Ready")
        })
        .await?;
    assert!(sampled.contains("aggregate=Unknown"));
    assert!(
        sampled.contains("storage=Ready keys=NotRequired trust=Ready"),
        "{sampled}"
    );
    println!("follower with quorum: {sampled}");
    assert!(!fs::read_to_string(&first.log)?.contains("operator HTTPS bound"));
    let bound = ingress
        .wait_log(|line| line.contains("operator HTTPS bound"))
        .await?;
    let address = bound
        .split_whitespace()
        .find_map(|part| part.strip_prefix("address="))
        .ok_or("operator address missing")?
        .parse()?;
    let auth = operator::bearer("operator");
    for denied in [
        String::new(),
        format!("Authorization: Bearer {token}\r\n"),
        "Authorization: SharedAccessSignature invalid\r\n".into(),
        operator::bearer("sender"),
        operator::bearer("foreign"),
        operator::bearer("entity"),
        auth.repeat(2),
    ] {
        assert_eq!(
            operator::get(&tls, address, "/metrics", &denied).await,
            (401, String::new())
        );
    }
    ingress
        .wait_log(|line| line.contains("aggregate=Ready"))
        .await?;
    assert_eq!(
        operator::get(&tls, address, "/ready", &auth).await,
        (200, "1\n".into())
    );
    let (status, metrics) = operator::get(&tls, address, "/metrics", &auth).await;
    assert_eq!(status, 200);
    assert!(metrics.contains("check=\"aggregate\",state=\"Ready\""));
    println!(
        "authenticated follower before create, timer activation, TTL and catalog read:\n{metrics}"
    );
    let mut admin = admin_tls::client(ingress.admin, &cert, "localhost").await?;
    let mut catalog = Vec::new();
    for (queue, operation) in [
        ("orders", Create::FollowerOrders),
        (TTL_QUEUE, Create::FollowerTtl),
    ] {
        catalog.push(
            observe_create(
                operation,
                [&first, &second, &ingress],
                admin.create_entity(admin_tls::request(create(queue), &token)),
            )
            .await?
            .into_inner(),
        );
    }
    eprintln!("follower phase: scheduled delivery and TTL expiry");
    let mut connection = Connection::builder()
        .container_id("follower-consumer")
        .open(format!("amqp://{}", ingress.amqp).as_str())
        .await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut sender = Sender::attach(&mut session, "orders-sender", "orders").await?;
    // Complete timer work before adding a session queue or running the
    // settlement traffic. Each extra queue and shadow adds five originals
    // per sweep; an early sweep may visit orders before its message is due.
    let timer_wait = Duration::from_secs(15);
    timeout(timer_wait, timer_delivery(&mut session, &mut sender))
        .await
        .map_err(|_| "timer phase did not finish within its 15-second budget")??;
    ingress
        .wait_log_within(timer_wait, |line| {
            line.contains("sweep applied timer work")
                && log_field(line, "scheduled_activated") == Some(1)
        })
        .await?;
    ingress
        .wait_log_within(timer_wait, |line| {
            line.contains("sweep applied timer work")
                && log_field(line, "messages_dead_lettered") == Some(1)
        })
        .await?;
    eprintln!(
        "follower phase: voter 3 at {} CreateEntity tenant/sessions (once)",
        ingress.admin
    );
    let began = Instant::now();
    let sessions = observe_create(
        Create::FollowerSessions,
        [&first, &second, &ingress],
        admin.create_entity(admin_tls::request(create("sessions"), &token)),
    )
    .await;
    eprintln!(
        "follower phase: voter 3 CreateEntity tenant/sessions returned {:?} after {:?}",
        sessions
            .as_ref()
            .map(|_| Code::Ok)
            .unwrap_or_else(|status| status.code()),
        began.elapsed(),
    );
    catalog.push(sessions?.into_inner());
    // Compare the whole catalog after its writes have committed, before
    // parked receiving links add Receive traffic during the same ReadIndex work.
    eprintln!("quorum read phase: compare catalogs from all three listeners");
    let mut second_admin = admin_tls::client(second.admin, &cert, "localhost").await?;
    assert_catalog(3, &mut admin, &token, &catalog).await?;
    assert_catalog(1, &mut first_admin, &token, &catalog).await?;
    assert_catalog(2, &mut second_admin, &token, &catalog).await?;
    eprintln!("follower phase: unsettled and staged receive");
    timeout(
        WAIT,
        unsettled_and_staged(&mut session, &mut sender, ingress.amqp),
    )
    .await??;
    eprintln!("follower phase: held session receive and settlement");
    let _held = timeout(WAIT, session_delivery(&mut session)).await??;

    let mut handshaking = TcpStream::connect(ingress.amqp).await?;
    handshaking.write_all(b"AMQP\0\x01\0\0").await?;
    let mut header = [0; 8];
    timeout(WAIT, handshaking.read_exact(&mut header)).await??;
    assert_eq!(&header, b"AMQP\0\x01\0\0");
    eprintln!("shutdown phase: signal follower with the held session and incomplete handshake");
    ingress.signal()?;
    let (ingress_exit, ingress_log) = ingress
        .wait_for_follower_shutdown(std::io::stderr())
        .await?;
    let mut last = [0; 1];
    assert_eq!(timeout(WAIT, handshaking.read(&mut last)).await??, 0);
    eprintln!("shutdown phase: signal the other two voters");
    first.signal()?;
    second.signal()?;
    let (first_exit, first_log) = first.wait().await?;
    let (second_exit, second_log) = second.wait().await?;
    let mut leader_samples = 0;
    for (i, (exit, log)) in [
        (first_exit, first_log),
        (second_exit, second_log),
        (ingress_exit, ingress_log),
    ]
    .iter()
    .enumerate()
    {
        let joined = assert_shutdown(*exit, log);
        let samples = log_field(joined, "clock_samples").unwrap();
        assert_eq!(log_field(joined, "term"), Some(term));
        assert_eq!(samples > 0, i + 1 == leader);
        if i + 1 == leader {
            leader_samples = samples;
        }
        if i == 2 {
            assert_eq!(log_field(joined, "leader"), Some(leader as u64));
        }
        println!("voter {}: {exit}; {joined}", i + 1);
    }
    assert_persisted(
        &[
            persisted(&first.store)?,
            persisted(&second.store)?,
            persisted(&ingress.store)?,
        ],
        leader,
        leader_samples,
    )?;
    root.disable_cleanup(retain_fixture());
    Ok(())
}
