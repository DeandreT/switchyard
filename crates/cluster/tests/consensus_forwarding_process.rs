//! Typed requests enter a real follower process with its own Fjall owner.
//! The control pipes select fixture actions, never the leader for a request.

use std::{
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cluster::{
    Journal,
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverOptions, Role,
            application::ApplicationLimits,
            primary::{
                ForwardOwner, ForwardPlacement, PrimaryClock, PrimaryError, PrimaryOwner,
                PrimaryRouter, ReadQuery, ReadValue,
            },
        },
    },
};
use domain::{
    CommandKind, CommandOutcome, DurableProposal, DurableProposalAuthority, EntityPath,
    IndexedApplyOutcome, NamespaceName, QueueConfig, ReceiveMode, SequenceNumber, SessionDelivery,
    SessionHold, SessionId, Timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use storage::{ConsensusBackend, ConsensusFjallStore, MemoryStore, StateStore, WriteBatch};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{Instant, sleep, timeout},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const CONTROL_BYTES: usize = 4096;
const DELIVERY_ORIGINALS: u64 = 7;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(4)
}

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn queue() -> EntityPath {
    EntityPath::new("orders").unwrap()
}

fn session() -> SessionId {
    SessionId::new("Cart").unwrap()
}

#[derive(Serialize, Deserialize)]
struct Config {
    root: PathBuf,
    raft: [SocketAddr; 3],
    forward: [SocketAddr; 3],
}

impl Config {
    fn identity(&self) -> ConsensusIdentity {
        ConsensusIdentity::new(
            "loopback-fixture".into(),
            "fixed-primary".into(),
            namespace(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: self.raft[i],
            }),
        )
        .unwrap()
    }

    fn store(&self, id: u64) -> PathBuf {
        self.root.join(format!("store-{id}"))
    }
}

async fn line(input: &mut (impl AsyncRead + Unpin)) -> Result<String> {
    let mut bytes = Vec::new();
    while bytes.len() < CONTROL_BYTES {
        let byte = input.read_u8().await?;
        if byte == b'\n' {
            return Ok(String::from_utf8(bytes)?);
        }
        bytes.push(byte);
    }
    Err("control line limit".into())
}

async fn emit(id: u64, value: Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(&json!({
        "id": id, "pid": std::process::id(), "value": value
    }))?;
    assert!(bytes.len() + 2 < CONTROL_BYTES);
    bytes.insert(0, b'@');
    bytes.push(b'\n');
    let mut output = tokio::io::stdout();
    output.write_all(&bytes).await?;
    output.flush().await?;
    Ok(())
}

async fn consumers(router: &PrimaryRouter) -> Result<Value> {
    let ns = namespace();
    let q = queue();
    assert!(matches!(
        router
            .propose(&ns, q.clone(), CommandKind::ExpireLocks, Instant::now())
            .await,
        Err(PrimaryError::Unavailable)
    ));
    let created = router
        .propose(
            &ns,
            q.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    ..Default::default()
                },
            },
            deadline(),
        )
        .await?;
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    let ReadValue::Binding(binding) = router
        .read(&ns, ReadQuery::BindEntity(q.clone()), deadline())
        .await?
        .value
    else {
        panic!("missing forwarded binding");
    };
    let session = session();
    let sent = router
        .propose_bound(
            binding.clone(),
            CommandKind::Send {
                message_id: "original".into(),
                body: b"held across processes".to_vec(),
                time_to_live_millis: None,
                session_id: Some(session.clone()),
                scheduled_enqueue_at: None,
                envelope: None,
            },
            deadline(),
        )
        .await?;
    assert_eq!(sent.application_ordinal, created.application_ordinal + 1);
    let accepted = router
        .propose_bound(
            binding.clone(),
            CommandKind::AcceptSession {
                session_id: Some(session),
                lock_duration_millis: None,
            },
            deadline(),
        )
        .await?;
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(accepted))) =
        accepted.outcome
    else {
        panic!("the elected owner did not accept a session");
    };
    let hold = accepted.hold();
    let unstaged = router
        .propose_bound(
            binding.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: Some(hold.clone()),
            },
            deadline(),
        )
        .await;
    assert!(matches!(unstaged, Err(PrimaryError::UnstagedReceiveDelete)));
    eprintln!("follower ingress: lock-taking receive");
    let locked = router
        .propose_bound(
            binding.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: Some(hold.clone()),
            },
            deadline(),
        )
        .await
        .map_err(|error| format!("lock-taking receive: {error}"))?;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = locked.outcome
    else {
        panic!("no forwarded delivery");
    };
    assert_eq!(delivery.body, b"held across processes");
    let sequence = delivery.sequence;
    let deferral = SessionDelivery::new(
        hold.clone(),
        CommandKind::Defer {
            sequence,
            lock_token: delivery.lock.unwrap().token,
            replacement_envelope: None,
        },
    )
    .unwrap();
    eprintln!("follower ingress: V13 deferral");
    let deferred = router
        .propose_bound(
            binding.clone(),
            CommandKind::SessionDelivery(deferral),
            deadline(),
        )
        .await
        .map_err(|error| format!("V13 deferral: {error}"))?;
    assert_eq!(
        deferred.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Deferred)
    );
    let receive_deferred = |mode| CommandKind::ReceiveDeferred {
        sequences: vec![sequence],
        mode,
        lock_duration_millis: None,
        session: Some(hold.clone()),
    };
    let unstaged = router
        .propose_bound(
            binding.clone(),
            receive_deferred(ReceiveMode::ReceiveAndDelete),
            deadline(),
        )
        .await;
    assert!(matches!(unstaged, Err(PrimaryError::UnstagedReceiveDelete)));
    eprintln!("follower ingress: peek-lock by deferred sequence");
    let staged = router
        .propose_bound(
            binding.clone(),
            receive_deferred(ReceiveMode::PeekLock),
            deadline(),
        )
        .await
        .map_err(|error| format!("peek-lock by deferred sequence: {error}"))?;
    let IndexedApplyOutcome::Applied(CommandOutcome::DeferredReceived(deliveries)) = staged.outcome
    else {
        panic!("the deferred message was not available after the refused request");
    };
    let [delivery] = deliveries.as_slice() else {
        panic!("expected one retained deferred message");
    };
    assert_eq!(delivery.sequence, sequence);
    assert_eq!(delivery.body, b"held across processes");
    let lock = delivery.lock.unwrap().token;
    let complete = CommandKind::Complete {
        sequence: delivery.sequence,
        lock_token: lock,
    };
    eprintln!("follower ingress: V13 completion");
    let finished = router
        .propose_bound(
            binding.clone(),
            CommandKind::SessionDelivery(SessionDelivery::new(hold.clone(), complete).unwrap()),
            deadline(),
        )
        .await
        .map_err(|error| format!("V13 completion: {error}"))?;
    assert_eq!(
        finished.application_ordinal,
        created.application_ordinal + DELIVERY_ORIGINALS - 1
    );
    assert_eq!(
        finished.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    eprintln!("follower ingress: consistent read after completion");
    let read = router
        .read(&ns, ReadQuery::LastAppliedTime, deadline())
        .await
        .map_err(|error| format!("consistent applied time after completion: {error}"))?;
    assert_eq!(read.term, finished.term);
    assert!(read.applied_index >= read.read_index && read.read_index >= finished.raft_index);
    // The primary's distinct clock, never the ingress voter's clock.
    assert_eq!(
        read.value,
        ReadValue::LastAppliedTime(Timestamp::from_millis(1_000))
    );
    let visible = router
        .read(
            &ns,
            ReadQuery::ReadySequences {
                entity: q,
                limit: 4,
            },
            deadline(),
        )
        .await?;
    assert_eq!(visible.value, ReadValue::ReadySequences(Vec::new()));
    Ok(json!({
        "ordinal": finished.application_ordinal,
        "raft": finished.raft_index,
        "generation": binding.generation(),
        "grant": hold.token.as_u64(),
        "lock": lock.as_u64(),
        "sequence": delivery.sequence.as_u64(),
    }))
}

async fn sql_refusals(router: &PrimaryRouter, create: bool) -> Result<Value> {
    use domain::{
        BrokerError, RuleConfigError, RuleFilter, RuleName, SqlActionCompileError, SqlCompileError,
        SqlRuleAction, SqlRuleFilter, SubscriptionName,
    };

    let ns = namespace();
    let topic = EntityPath::new("events").unwrap();
    let sub = SubscriptionName::new("copy").unwrap();
    let target = topic.subscription(&sub)?;
    if create {
        router
            .propose(
                &ns,
                topic.clone(),
                CommandKind::CreateTopic {
                    config: Default::default(),
                },
                deadline(),
            )
            .await?;
        router
            .propose(
                &ns,
                topic,
                CommandKind::CreateSubscription {
                    name: sub,
                    config: Default::default(),
                },
                deadline(),
            )
            .await?;
    }
    let ReadValue::Binding(binding) = router
        .read(&ns, ReadQuery::BindEntity(target), deadline())
        .await?
        .value
    else {
        panic!("missing subscription binding");
    };
    let name = RuleName::new("invalid-rule").unwrap();
    let mut exact = Vec::new();
    for (kind, error) in [
        (
            CommandKind::CreateRule {
                name: name.clone(),
                filter: RuleFilter::Sql(SqlRuleFilter::new("bogus(foo)")),
            },
            RuleConfigError::Sql(SqlCompileError::Unsupported {
                feature: "function",
            }),
        ),
        (
            CommandKind::CreateRuleWithAction {
                name,
                filter: RuleFilter::True,
                action: SqlRuleAction::new("SET sys.Label = 'unsupported'"),
            },
            RuleConfigError::SqlAction(SqlActionCompileError::Sql(SqlCompileError::Unsupported {
                feature: "SQL action property scope",
            })),
        ),
    ] {
        let refusal = BrokerError::RuleConfig(error);
        let result = router
            .propose_bound(binding.clone(), kind, deadline())
            .await
            .map_err(|error| format!("SQL refusal witness ({refusal}): {error}"))?;
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Refused(refusal.clone())
        );
        exact.push(refusal.to_string());
    }
    Ok(json!(exact))
}

#[derive(Serialize, Deserialize)]
enum Control {
    Status,
    Campaign,
    Consumers,
    SqlRefusals {
        create: bool,
    },
    #[cfg(feature = "consensus-driver-testkit")]
    LoseReply,
    #[cfg(feature = "consensus-driver-testkit")]
    ObserveUnknown,
    Stop,
}

async fn child(config: Config, id: u64) -> Result<()> {
    let placement = ForwardPlacement::new(config.identity(), config.forward)?;
    let samples = Arc::new(AtomicU64::new(0));
    let counter = samples.clone();
    let options = DriverOptions {
        tick_interval: Some(Duration::from_millis(30)),
        election_ticks: 300,
        ..Default::default()
    };
    let (mut owner, replica) = PrimaryOwner::bind(
        config.identity(),
        id,
        options,
        ApplicationLimits::default(),
        PrimaryClock::new(
            move || {
                counter.fetch_add(1, Ordering::Relaxed);
                Timestamp::from_millis(id * 1_000)
            },
            500,
        ),
        true,
        || ConsensusFjallStore::open(config.store(id)),
    )
    .await?;
    let (mut forwarding, router) = ForwardOwner::bind(placement, replica.clone()).await?;
    #[cfg(feature = "consensus-driver-testkit")]
    let lose_next_reply = forwarding.mutation_reply_loss();
    #[cfg(feature = "consensus-driver-testkit")]
    let forwards = forwarding.mutation_forward_count();
    let mut input = tokio::io::stdin();
    // Serial libtest leaves its test-name prefix on stdout without a newline.
    println!();
    emit(id, json!("ready")).await?;

    // Retain both originals through canceled serve borrowers. The fixtures
    // stop them explicitly after the last routed operation.
    let stop = async {
        loop {
            let cmd: Control = serde_json::from_str(&line(&mut input).await?)?;
            let value = match cmd {
                Control::Status => {
                    let status = replica.driver_status();
                    json!({
                        "leader": status.leader_id,
                        "role": format!("{:?}", status.role),
                        "applied": status.applied,
                        "ordinal": replica.status().applied_ordinal,
                        "samples": samples.load(Ordering::Relaxed),
                    })
                }
                Control::Campaign => {
                    replica.campaign()?.wait().await?;
                    json!("campaigned")
                }
                Control::Consumers => {
                    assert_eq!(replica.driver_status().role, Role::Follower);
                    assert_eq!(replica.driver_status().leader_id, 1);
                    consumers(&router).await?
                }
                Control::SqlRefusals { create } => sql_refusals(&router, create).await?,
                #[cfg(feature = "consensus-driver-testkit")]
                Control::ObserveUnknown => {
                    let before = forwards();
                    let result = router
                        .propose(
                            &namespace(),
                            queue(),
                            CommandKind::Send {
                                message_id: "lost-reply".into(),
                                body: vec![1],
                                time_to_live_millis: None,
                                session_id: Some(session()),
                                scheduled_enqueue_at: None,
                                envelope: None,
                            },
                            deadline(),
                        )
                        .await;
                    assert!(matches!(result, Err(PrimaryError::Unknown)));
                    json!({"outcome": "unknown", "forwards": forwards() - before})
                }
                Control::Stop => break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(()),
                #[cfg(feature = "consensus-driver-testkit")]
                Control::LoseReply => {
                    lose_next_reply();
                    json!("armed")
                }
            };
            emit(id, value).await?;
        }
    };
    tokio::select! {
        result = stop => result?,
        outcome = owner.run() => return Err(format!("primary stopped early: {outcome:?}").into()),
        outcome = forwarding.serve() => return Err(format!("forwarding stopped early: {outcome:?}").into()),
    }
    let report = forwarding.finish().await;
    assert_eq!(report.panicked, 0);
    let raft = owner.finish().await;
    assert_eq!((raft.panics, raft.listener_errors), (0, 0));
    assert!(owner.error().is_none(), "{:?}", owner.error());
    emit(id, json!({"stopped": true, "joined": report.joined})).await
}

#[tokio::test]
async fn forwarding_child() {
    let Some(path) = std::env::var_os("SWITCHYARD_FORWARDING_FIXTURE") else {
        return;
    };
    let id = std::env::var("SWITCHYARD_FORWARDING_VOTER")
        .unwrap()
        .parse()
        .unwrap();
    let config = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    child(config, id).await.unwrap();
}

struct Process {
    id: u64,
    pid: u32,
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
}

impl Process {
    fn spawn(path: &Path, id: u64) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "forwarding_child", "--nocapture"])
            .env("SWITCHYARD_FORWARDING_FIXTURE", path)
            .env("SWITCHYARD_FORWARDING_VOTER", id.to_string())
            .env("SWITCHYARD_TRACE_FORWARDING", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self {
            id,
            pid: child.id().unwrap(),
            input: child.stdin.take().unwrap(),
            output: child.stdout.take().unwrap(),
            child,
        })
    }

    async fn response(&mut self) -> Result<Value> {
        timeout(CONTROL_TIMEOUT, async {
            for _ in 0..8 {
                let text = line(&mut self.output).await?;
                if let Some(text) = text.strip_prefix('@') {
                    let packet: Value = serde_json::from_str(text)?;
                    assert_eq!(packet["id"], self.id);
                    assert_eq!(packet["pid"], self.pid);
                    return Ok(packet["value"].clone());
                }
            }
            Err("no fixture response".into())
        })
        .await?
    }

    async fn command(&mut self, command: Control) -> Result<Value> {
        let mut bytes = serde_json::to_vec(&command)?;
        bytes.push(b'\n');
        timeout(CONTROL_TIMEOUT, self.input.write_all(&bytes)).await??;
        self.response().await
    }

    async fn until(&mut self, condition: impl Fn(&Value) -> bool) -> Result<Value> {
        timeout(CONTROL_TIMEOUT, async {
            loop {
                let status = self.command(Control::Status).await?;
                if condition(&status) {
                    return Ok(status);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }

    async fn stop(mut self) -> Result<Value> {
        let done = self.command(Control::Stop).await?;
        assert_eq!(done["stopped"], true);
        let status = timeout(CONTROL_TIMEOUT, self.child.wait()).await??;
        assert!(status.success());
        println!(
            "joined voter {} (pid {}): {status}; {done}",
            self.id, self.pid
        );
        Ok(done)
    }
}

fn originals(path: PathBuf) -> Result<Vec<Vec<u8>>> {
    // Only inspect after the child has joined and released the native store.
    let store = ConsensusFjallStore::open(path)?;
    let rows = store.scan_from(&[0xf0], &[0xf0], 32)?;
    assert!(rows.len() < 32);
    let mirror = MemoryStore::default();
    let mut batch = WriteBatch::default();
    for (key, value) in rows {
        batch.push_put(key, value);
    }
    mirror.apply(batch)?;
    Ok(Journal::open(mirror)?
        .read_committed(1, 16)?
        .iter()
        .map(|entry| entry.payload().to_vec())
        .collect())
}

#[tokio::test]
async fn follower_forwards_v13_and_consistent_read_across_three_processes() -> Result<()> {
    let directory = tempfile::Builder::new()
        .prefix("switchyard-forwarding-")
        .disable_cleanup(std::env::var_os("SWITCHYARD_RETAIN_FORWARDING_FIXTURE").is_some())
        .tempdir()?;
    let root = directory.path();
    println!("forwarding fixture: {}", root.display());
    let sockets: [_; 6] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let config = Config {
        root: root.to_path_buf(),
        raft: std::array::from_fn(|i| sockets[i].local_addr().unwrap()),
        forward: std::array::from_fn(|i| sockets[3 + i].local_addr().unwrap()),
    };
    let path = root.join("fixture.json");
    std::fs::write(&path, serde_json::to_vec(&config)?)?;
    drop(sockets);
    let (mut leader, mut ingress, mut other) = (
        Process::spawn(&path, 1)?,
        Process::spawn(&path, 2)?,
        Process::spawn(&path, 3)?,
    );
    assert_eq!(leader.response().await?, "ready");
    assert_eq!(ingress.response().await?, "ready");
    assert_eq!(other.response().await?, "ready");
    assert_ne!(leader.pid, ingress.pid);
    assert_ne!(leader.pid, other.pid);
    assert_ne!(ingress.pid, other.pid);

    assert_eq!(leader.command(Control::Campaign).await?, "campaigned");
    leader
        .until(|status| status["role"] == "Leader" && status["applied"].as_u64().unwrap() > 0)
        .await?;
    ingress
        .until(|status| status["role"] == "Follower" && status["leader"] == 1)
        .await?;

    // Wrong placement is rejected before payload admission.
    let mut foreign = TcpStream::connect(config.forward[0]).await?;
    foreign.write_all(&[0; 56]).await?;
    assert_eq!(timeout(CONTROL_TIMEOUT, foreign.read_u8()).await??, 2);
    drop(foreign);
    assert_eq!(leader.command(Control::Status).await?["samples"], 0);

    let completed = ingress.command(Control::Consumers).await?;
    assert_eq!(completed["ordinal"], DELIVERY_ORIGINALS);
    assert_eq!(completed["sequence"], 1);
    for process in [&mut leader, &mut ingress, &mut other] {
        let status = process
            .until(|status| status["ordinal"] == DELIVERY_ORIGINALS)
            .await?;
        assert_eq!(status["applied"], completed["raft"]);
        assert_eq!(
            status["samples"],
            if process.id == 1 {
                DELIVERY_ORIGINALS
            } else {
                0
            }
        );
    }
    #[cfg(feature = "consensus-driver-testkit")]
    {
        assert_eq!(leader.command(Control::LoseReply).await?, "armed");
        let lost = ingress.command(Control::ObserveUnknown).await?;
        assert_eq!(lost, json!({"outcome": "unknown", "forwards": 1}));
        println!("voter 2 lost-reply observation: {lost}");
        for process in [&mut leader, &mut ingress, &mut other] {
            let status = process
                .until(|status| {
                    status["ordinal"]
                        .as_u64()
                        .is_some_and(|ordinal| ordinal > DELIVERY_ORIGINALS)
                })
                .await?;
            assert_eq!(status["ordinal"], DELIVERY_ORIGINALS + 1);
            assert_eq!(
                status["samples"],
                if process.id == 1 {
                    DELIVERY_ORIGINALS + 1
                } else {
                    0
                }
            );
        }
    }
    let local_errors = leader
        .command(Control::SqlRefusals { create: true })
        .await?;
    let forwarded_errors = ingress
        .command(Control::SqlRefusals { create: false })
        .await?;
    assert_eq!(local_errors, forwarded_errors);
    println!("voter 1 and voter 2 observed the same typed SQL refusals: {forwarded_errors}");
    // Two local catalog originals and four deterministic indexed refusals.
    let expected = DELIVERY_ORIGINALS + 6 + u64::from(cfg!(feature = "consensus-driver-testkit"));
    for process in [&mut leader, &mut ingress, &mut other] {
        let status = process
            .until(|status| status["ordinal"] == expected)
            .await?;
        assert_eq!(
            status["samples"],
            if process.id == 1 { expected } else { 0 }
        );
    }
    let leader_report = leader.stop().await?;
    assert!(leader_report["joined"].as_u64().unwrap() >= 9);
    ingress.stop().await?;
    other.stop().await?;

    let retained = originals(config.store(1))?;
    assert_eq!(retained.len() as u64, expected);
    assert_eq!(retained, originals(config.store(2))?);
    assert_eq!(retained, originals(config.store(3))?);
    let bytes = &retained[DELIVERY_ORIGINALS as usize - 1];
    assert_eq!(&bytes[4..8], &13u32.to_be_bytes());
    let proposal = DurableProposal::decode(bytes)?;
    assert_eq!(proposal.command().issued_at, Timestamp::from_millis(1_000));
    let DurableProposalAuthority::Bound(binding) = proposal.authority() else {
        panic!("V13 must retain bound entity authority");
    };
    assert_eq!(
        binding.generation(),
        completed["generation"].as_u64().unwrap()
    );
    assert_eq!(binding.target(), &queue());
    let CommandKind::SessionDelivery(delivery) = &proposal.command().kind else {
        panic!("V13 must retain the original session grant");
    };
    assert_eq!(
        *delivery.hold(),
        SessionHold::new(
            session(),
            domain::LockToken::new(completed["grant"].as_u64().unwrap())
        )
    );
    assert_eq!(
        *delivery.operation(),
        CommandKind::Complete {
            sequence: SequenceNumber::new(1),
            lock_token: domain::LockToken::new(completed["lock"].as_u64().unwrap()),
        }
    );
    #[cfg(feature = "consensus-driver-testkit")]
    {
        let original = DurableProposal::decode(&retained[DELIVERY_ORIGINALS as usize])?;
        assert!(matches!(
            &original.command().kind,
            CommandKind::Send { message_id, .. } if message_id == "lost-reply"
        ));
    }
    Ok(())
}
