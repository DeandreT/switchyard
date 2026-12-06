//! One ordinary native success through three real TCP/Fjall voters.
//! The existing owners run in one test process so normal retirement needs no OS signal.

#[allow(dead_code)]
#[path = "../../tests/admin_tls/mod.rs"]
mod admin_tls;

use std::{
    io::{self, Write},
    sync::Mutex,
};

use admin_api::wire;
use auth::{JwtPolicy, ResourceScope};
use cluster::{
    CommittedReplay, Journal,
    consensus::{ConsensusStore, RetainedLogLimits},
};
use domain::{CommandKind, DurableProposal, EntityPath, StateMachine};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use server::{AdminListenerService, AdminTlsConfig};
use storage::{ConsensusBackend, ConsensusMemoryStore, MemoryStore, StateStore, WriteBatch};
use tokio::{net::TcpListener, time::timeout};
use tracing_subscriber::fmt::MakeWriter;

use super::*;

const VOTERS: [u64; 3] = [1, 2, 3];
const WAIT: Duration = Duration::from_secs(10);
const QUEUE: &str = "healthy-create";

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
struct Trace {
    lines: Mutex<Vec<String>>,
}

struct TraceWriter(Arc<Trace>);

struct Line {
    trace: Arc<Trace>,
    bytes: Vec<u8>,
}

impl<'a> MakeWriter<'a> for TraceWriter {
    type Writer = Line;

    fn make_writer(&'a self) -> Self::Writer {
        Line {
            trace: self.0.clone(),
            bytes: Vec::new(),
        }
    }
}

impl Write for Line {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        let mut lines = self.trace.lines.lock().unwrap();
        // Retain one overflow marker; verification rejects a truncated trace.
        if lines.len() < 129 {
            lines.push(String::from_utf8_lossy(&self.bytes).trim().to_owned());
        }
    }
}

fn is_event(line: &str, kind: &str) -> bool {
    field(line, "event") == Some(kind)
}

fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split_ascii_whitespace().find_map(|word| {
        let (key, value) = word.split_once('=')?;
        (key == name).then_some(value.trim_matches('"'))
    })
}

fn number(line: &str, name: &str) -> Option<u64> {
    field(line, name)?.parse().ok()
}

impl Trace {
    async fn wait(&self, ready: impl Fn(&[String]) -> bool) -> Result {
        timeout(WAIT, async {
            loop {
                if ready(&self.lines.lock().unwrap()) {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        Ok(())
    }

    fn leader(lines: &[String]) -> Option<u64> {
        let mut terms = VOTERS.map(|voter| {
            let line = lines.iter().rev().find(|line| {
                is_event(line, "durable_commit") && number(line, "voter") == Some(voter)
            })?;
            Some((number(line, "term")?, number(line, "leader")?))
        });
        let (term, leader) = terms[0].take()?;
        (term > 0 && VOTERS.contains(&leader) && terms[1..] == [Some((term, leader)); 2])
            .then_some(leader)
    }

    fn all_applied(lines: &[String]) -> bool {
        VOTERS.into_iter().all(|voter| {
            lines.iter().any(|line| {
                is_event(line, "indexed_apply")
                    && number(line, "voter") == Some(voter)
                    && field(line, "queue_created") == Some("true")
            })
        })
    }

    fn verify(&self) -> (u64, u64, u64) {
        let lines = self.lines.lock().unwrap();
        assert!(lines.len() <= 128, "incomplete publication trace");
        for (seq, line) in lines.iter().enumerate() {
            println!("publication_observation seq={seq} {line}");
        }
        let unique = |kind, predicate: &dyn Fn(&str) -> bool| {
            let mut found = lines
                .iter()
                .enumerate()
                .filter(|(_, line)| is_event(line, kind) && predicate(line));
            let observed = found.next().unwrap_or_else(|| panic!("missing {kind}"));
            assert!(found.next().is_none(), "duplicate {kind}");
            observed
        };
        let (sent, result) = unique("result_sent", &|_| true);
        assert_eq!(field(result, "delivered"), Some("true"));
        let term = number(result, "term").unwrap();
        let index = number(result, "index").unwrap();
        let ordinal = number(result, "ordinal").unwrap();
        assert_eq!(ordinal, 1, "expected the only application original");
        let same =
            |line: &str| number(line, "term") == Some(term) && number(line, "index") == Some(index);
        let (stepped, response) = unique("response_committed", &same);
        let leader = number(response, "voter").unwrap();
        let follower = number(response, "peer").unwrap();
        assert!(VOTERS.contains(&leader) && VOTERS.contains(&follower));
        assert_ne!(leader, follower);
        let voter_at_index = |line: &str, voter| same(line) && number(line, "voter") == Some(voter);
        let (leader_append, _) = unique("persisted_append", &|line| voter_at_index(line, leader));
        let (follower_append, _) =
            unique("persisted_append", &|line| voter_at_index(line, follower));
        let staged = lines
            .iter()
            .position(|line| {
                is_event(line, "response_staged")
                    && voter_at_index(line, follower)
                    && number(line, "peer") == Some(leader)
            })
            .expect("no matching follower response");
        let (commit, durable) = unique("durable_commit", &|line| voter_at_index(line, leader));
        assert_eq!(number(durable, "leader"), Some(leader));
        let (publish, publication) = unique("publish_result", &same);
        assert_eq!(number(publication, "ordinal"), Some(ordinal));
        let (client, response) = unique("client_ok", &|_| true);
        let ingress = number(response, "ingress").unwrap();
        assert!(VOTERS.contains(&ingress));
        assert_ne!(ingress, leader, "Create did not cross the forwarding link");
        // The oneshot send can wake its borrower before the result_sent event.
        assert!(publish < sent && publish < client);
        assert!(leader_append < stepped);
        assert!(follower_append < staged && staged < stepped && stepped < commit);
        for voter in VOTERS {
            let (append, _) = unique("persisted_append", &|line| voter_at_index(line, voter));
            let (apply, applied) = unique("indexed_apply", &|line| voter_at_index(line, voter));
            assert_eq!(number(applied, "ordinal"), Some(ordinal));
            assert_eq!(field(applied, "queue_created"), Some("true"));
            assert!(append < apply);
            if voter == leader {
                assert!(commit < apply && apply < publish);
            }
        }
        println!(
            "publication_verified term={term} index={index} ordinal={ordinal} leader={leader} decisive_follower={follower}"
        );
        (term, index, ordinal)
    }
}

fn verify_retained(
    directory: &Path,
    identity: &ConsensusIdentity,
    (term, index, ordinal): (u64, u64, u64),
) -> Result {
    let mut original = None;
    for voter in VOTERS {
        let store = ConsensusFjallStore::reopen(directory.join(format!("voter-{voter}")))?;
        let rows = store.scan_from(b"", b"", 64)?;
        assert!(rows.len() < 64, "retained read exceeded the fixture bound");
        let mut consensus = ConsensusMemoryStore::default();
        let mut raft_rows = WriteBatch::default();
        let mut applied_rows = WriteBatch::default();
        for (key, value) in rows {
            if key.first() == Some(&0xf2) {
                raft_rows.push_put(key, value);
            } else {
                applied_rows.push_put(key, value);
            }
        }
        consensus.apply(raft_rows)?;
        let raft = ConsensusStore::open(
            consensus,
            identity.clone(),
            voter,
            RetainedLogLimits::default(),
        )?;
        assert_eq!(
            (raft.hard_state()?.term, raft.hard_state()?.commit),
            (term, index)
        );
        let entry = raft
            .read_entries(index, 1)?
            .pop()
            .ok_or("missing committed original")?;
        assert_eq!((entry.term, entry.index), (term, index));
        assert_eq!(raft.last_index()?, index);
        let proposal = DurableProposal::decode(&entry.data)?;
        assert_eq!(&proposal.command().namespace, identity.namespace());
        assert_eq!(proposal.command().entity.as_str(), QUEUE);
        let CommandKind::CreateQueue { config } = &proposal.command().kind else {
            return Err("retained entry is not the original Create".into());
        };

        let applied = MemoryStore::default();
        applied.apply(applied_rows)?;
        assert_eq!(
            CommittedReplay::open(applied.clone())?.applied_index()?,
            ordinal
        );
        let journal = Journal::open(applied.clone())?;
        let projected = journal
            .read_committed(ordinal, 1)?
            .pop()
            .ok_or("missing projection")?;
        assert!(
            projected.payload() == entry.data.as_ref(),
            "projected original does not match the committed entry"
        );
        let machine = StateMachine::new(applied);
        assert_eq!(
            machine
                .queue_config(identity.namespace(), &EntityPath::new(QUEUE)?)?
                .as_ref(),
            Some(config)
        );
        let bytes = (entry.data.to_vec(), entry.context.to_vec());
        match &original {
            Some(previous) => assert!(&bytes == previous, "different retained originals"),
            None => original = Some(bytes),
        }
        println!(
            "publication_retained voter={voter} term={term} index={index} ordinal={ordinal} exact_original_and_effect=true"
        );
    }
    Ok(())
}

async fn join_brokers_and_owners(
    owners: Vec<(Broker, Running)>,
    broker_joins: &mut Vec<JoinHandle<()>>,
    runtime_joins: &mut Vec<JoinHandle<OwnerResult>>,
) -> Result {
    let deadline = Instant::now() + WAIT;
    let (brokers, mut owners): (Vec<_>, Vec<_>) = owners.into_iter().unzip();
    broker_joins.extend(
        brokers
            .into_iter()
            .map(|broker| tokio::task::spawn_blocking(move || drop(broker))),
    );
    let mut first_failure: Result = Ok(());
    for task in broker_joins.iter_mut() {
        first_failure = first_failure.and(join_before(deadline, task).await);
    }
    // Keep untaken handles in the caller if a deadline expires. Use the same
    // normal owner stop protocol; no process signals or forced store close.
    let phases: [fn(&mut Running) -> Option<OwnerTask>; 2] = [
        |owner: &mut Running| owner.forwarding.take(),
        |owner: &mut Running| owner.primary.take(),
    ];
    for phase in phases {
        let start = runtime_joins.len();
        for owner in &mut owners {
            if let Some(OwnerTask { stop, task }) = phase(owner) {
                let _ = stop.send(());
                runtime_joins.push(task);
            }
        }
        for task in &mut runtime_joins[start..] {
            let result = join_before(deadline, task)
                .await
                .and_then(|result| result.map_err(Into::into));
            first_failure = first_failure.and(result);
        }
    }
    first_failure
}

async fn join_before<T>(deadline: Instant, task: &mut JoinHandle<T>) -> Result<T> {
    Ok(tokio::time::timeout_at(deadline, task).await??)
}

#[tokio::test]
#[ignore = "explicit healthy publication observation; run only this selector"]
async fn native_create_publishes_after_observed_durable_majority_and_apply() -> Result {
    let trace = Arc::new(Trace::default());
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("off,switchyard_publication=debug")
        .with_ansi(false)
        .without_time()
        .with_writer(TraceWriter(trace.clone()))
        .finish();
    // The test uses a current-thread runtime: all observable owner turns share
    // this subscriber. No other process is monitored or asked to stop.
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let root = tempfile::tempdir()?;
    let namespace = NamespaceName::new("tenant")?;
    let mut slots = Vec::new();
    for _ in VOTERS {
        slots.push((
            std::net::TcpListener::bind("127.0.0.1:0")?,
            std::net::TcpListener::bind("127.0.0.1:0")?,
        ));
    }
    let identity = ConsensusIdentity::new(
        "fixture".into(),
        "publication".into(),
        namespace.clone(),
        std::array::from_fn(|i| Voter {
            id: VOTERS[i],
            endpoint: slots[i].0.local_addr().expect("bound raft listener"),
        }),
    )?;
    let forwarding = ForwardPlacement::new(
        identity.clone(),
        std::array::from_fn(|i| slots[i].1.local_addr().expect("bound forwarding listener")),
    )?;
    let CertifiedKey { cert, key_pair } = generate_simple_self_signed(vec!["localhost".into()])?;
    let pem = cert.pem();
    let tls =
        protocol_amqp::tls_server_config(pem.as_bytes(), key_pair.serialize_pem().as_bytes())?;
    let policy = JwtPolicy::from_json(&admin_tls::policy().to_string())?;
    let admin = AdminTlsConfig::new(
        tls,
        policy,
        ResourceScope::namespace("tenant.servicebus.windows.net")?,
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let mut owners = Vec::new();
    let mut admin_drained = true;
    let mut live_admin = None;
    let mutation: Result = async {
        for (voter, reserved) in VOTERS.into_iter().zip(slots) {
            drop(reserved);
            owners.push(
                Configuration {
                    local: voter,
                    identity: identity.clone(),
                    forwarding: forwarding.clone(),
                    directory: root.path().join(format!("voter-{voter}")),
                    reopen: false,
                }
                .start(WAIT)
                .await?,
            );
        }
        trace.wait(|lines| Trace::leader(lines).is_some()).await?;
        let leader = Trace::leader(&trace.lines.lock().unwrap()).ok_or("no current leader")?;
        let ingress = VOTERS.into_iter().find(|&voter| voter != leader).unwrap();
        let broker = &owners[(ingress - 1) as usize].0;
        let mut service =
            AdminListenerService::new(listener, admin, broker.handle(), namespace, WAIT);
        let retire = service.retirement_handle();
        let (_, result) = tokio::join!(service.serve(), async {
            let result = timeout(WAIT, async {
                let mut client = admin_tls::client(address, &pem, "localhost").await?;
                let request = wire::CreateEntityRequest {
                    namespace: "tenant".into(),
                    path: QUEUE.into(),
                    kind: wire::EntityKind::Queue as i32,
                    ..Default::default()
                };
                let grant = admin_tls::sign(admin_tls::claims("operator"));
                let entity = client
                    .create_entity(admin_tls::request(request, &grant))
                    .await?
                    .into_inner();
                if entity.namespace != "tenant"
                    || entity.path != QUEUE
                    || entity.kind != wire::EntityKind::Queue as i32
                {
                    return Err("native Create did not return the requested entity".into());
                }
                tracing::debug!(target: "switchyard_publication", event = "client_ok", ingress);
                Ok::<(), Box<dyn std::error::Error>>(())
            })
            .await;
            retire.request();
            result
        });
        if timeout(WAIT, service.finish()).await.is_err() {
            admin_drained = false;
            live_admin = Some(service);
            return Err("native listener did not join within its drain budget".into());
        }
        if let Some(error) = service.take_failure() {
            return Err(error.into());
        }
        result??;
        trace.wait(Trace::all_applied).await
    }
    .await;

    let mut broker_joins = Vec::new();
    let mut runtime_joins = Vec::new();
    let joined = join_brokers_and_owners(owners, &mut broker_joins, &mut runtime_joins).await;
    if !admin_drained || joined.is_err() {
        let retained = root.keep();
        eprintln!(
            "publication fixture retained without verified closure: {}",
            retained.display()
        );
        joined?;
        return mutation;
    }
    drop(live_admin);
    mutation?;
    let proof = trace.verify();
    verify_retained(root.path(), &identity, proof)?;
    Ok(())
}
