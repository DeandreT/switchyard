//! Real native RPCs and ordinary AMQP over fixed loopback voters. The
//! inherited pipe controls delivery of existing packets; it cannot run a
//! command, campaign a core, manufacture a reply, or open a store.

use std::{
    io::{Read, Seek, SeekFrom, Write},
    process::{ChildStdin, Stdio},
};

use cluster::consensus::{ConsensusIdentity, ConsensusStore, RetainedLogLimits, Voter};
use serde::Deserialize;
use storage::ConsensusMemoryStore;

use super::*;

#[path = "native_crash_recovery.rs"]
mod native_crash_recovery;
#[path = "native_reply_boundaries.rs"]
mod native_reply_boundaries;
#[path = "old_term_create_replay.rs"]
mod old_term_create_replay;

const GROUP_TIME: Duration = Duration::from_secs(75);
const CHILD_LOG_TAIL: u64 = 8192;

#[derive(Deserialize)]
struct Status {
    role: String,
    term: u64,
    leader: u64,
    last: u64,
    commit: u64,
    applied: u64,
    confirmed_reads: u64,
    tail: Option<(u64, u64)>,
    read: Option<(u64, [u8; 16])>,
    saved: Option<(u64, [u8; 16])>,
    saved_digest: Option<[u8; 32]>,
    replies_observed: u32,
}

struct VoterProcess {
    process: Process,
    input: ChildStdin,
    next: u16,
}

impl VoterProcess {
    async fn start(
        path: &Path,
        index: usize,
        endpoints: &[SocketAddr; 12],
        voters: &[Json],
    ) -> Result<Self> {
        Self::start_with(path, index, endpoints, voters, |command| {
            command.args(["--sweep-interval-millis", "120000"]);
        })
        .await
    }

    async fn start_with(
        path: &Path,
        index: usize,
        endpoints: &[SocketAddr; 12],
        voters: &[Json],
        configure: impl FnOnce(&mut Command),
    ) -> Result<Self> {
        let mut process = Process::start_with(path, index + 1, endpoints, voters, |command| {
            command
                .env("SWITCHYARD_TEST_PARTITION_PIPE", "1")
                .stdin(Stdio::piped());
            configure(command);
        })?;
        let input = process
            .child
            .stdin
            .take()
            .expect("inherited partition pipe");
        let voter = Self {
            process,
            input,
            next: 1,
        };
        let pid = voter.process.child.id();
        let exe_link = format!("/proc/{pid}/exe");
        let harness = std::env::current_exe()?;
        // A freshly spawned child can still have the test harness executable.
        let executable = timeout(WAIT, async {
            loop {
                let executable = fs::read_link(&exe_link)?;
                if executable != harness {
                    return Ok::<_, std::io::Error>(executable);
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|error| format!("waiting for switchyard pid={pid} to exec: {error}"))??;
        assert_eq!(
            executable,
            fs::canonicalize(env!("CARGO_BIN_EXE_switchyard"))?
        );
        println!(
            "started partition voter {}: pid={pid} executable={} log={}",
            index + 1,
            executable.display(),
            voter.process.log.display()
        );
        Ok(voter)
    }

    async fn ready(&mut self) -> Result {
        let mut listening = false;
        let mut controls = false;
        self.process
            .wait_log(|line| {
                listening |= line.contains("accepting AMQP connections");
                controls |= line.contains("partition fixture controls ready");
                listening && controls
            })
            .await
            .map_err(|error| {
                format!("local startup readiness (AMQP={listening}, controls={controls}): {error}")
            })?;
        println!("local startup ready: {}", self.process.log.display());
        Ok(())
    }

    async fn control(&mut self, opcode: u8, argument: [u8; 32]) -> Result<Status> {
        let id = self.next;
        self.next += 1;
        let mut frame = [0; 35];
        frame[..2].copy_from_slice(&id.to_be_bytes());
        frame[2] = opcode;
        frame[3..].copy_from_slice(&argument);
        self.input.write_all(&frame)?;
        let line = self
            .process
            .wait_log(|line| {
                line.strip_prefix("PARTITION ")
                    .and_then(|json| serde_json::from_str::<Json>(json).ok())
                    .is_some_and(|status| status["id"] == id)
            })
            .await
            .map_err(|error| {
                format!(
                    "partition pipe command {} #{id}: {error}",
                    char::from(opcode)
                )
            })?;
        let json = line.strip_prefix("PARTITION ").expect("partition receipt");
        if opcode != b'?' {
            println!(
                "partition command {} {}: {json}",
                self.process.store.display(),
                char::from(opcode)
            );
        }
        Ok(serde_json::from_str(json)?)
    }

    async fn set(&mut self, opcode: u8, value: u8) -> Result<Status> {
        let mut argument = [0; 32];
        argument[0] = value;
        self.control(opcode, argument).await
    }

    async fn await_status(
        &mut self,
        phase: &str,
        accepts: impl Fn(&Status) -> bool,
    ) -> Result<Status> {
        self.await_status_interval(phase, Duration::from_millis(50), accepts)
            .await
    }

    async fn await_status_interval(
        &mut self,
        phase: &str,
        interval: Duration,
        accepts: impl Fn(&Status) -> bool,
    ) -> Result<Status> {
        let waited = timeout(WAIT, async {
            loop {
                let status = self.set(b'?', 0).await?;
                if accepts(&status) {
                    return Ok(status);
                }
                sleep(interval).await;
            }
        })
        .await;
        waited
            .map_err(|error| format!("{phase}: {error}"))?
            .map_err(|error: Box<dyn Error>| format!("{phase}: {error}").into())
    }
}

impl Drop for VoterProcess {
    fn drop(&mut self) {
        let status = self.process.child.try_wait();
        if matches!(&status, Ok(Some(exit)) if exit.success()) {
            return;
        }
        let log = (|| -> std::io::Result<Vec<u8>> {
            let mut file = File::open(&self.process.log)?;
            file.seek(SeekFrom::Start(
                file.metadata()?.len().saturating_sub(CHILD_LOG_TAIL),
            ))?;
            let mut excerpt = Vec::new();
            file.take(CHILD_LOG_TAIL).read_to_end(&mut excerpt)?;
            Ok(excerpt)
        })();
        let excerpt = match log {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(error) => format!("child log unavailable: {error}"),
        };
        eprintln!(
            "partition voter pid={} log={} observed status={status:?}; last {CHILD_LOG_TAIL} bytes:\n{excerpt}",
            self.process.child.id(),
            self.process.log.display(),
        );
    }
}

async fn partition(nodes: &mut [VoterProcess], solo: usize) -> Result {
    assert_eq!(nodes.len(), 3);
    assert!(solo < 3);
    for (index, node) in nodes.iter_mut().enumerate() {
        let mask = if index == solo {
            0b111 ^ (1 << solo)
        } else {
            1 << solo
        };
        node.set(b'b', mask).await?;
    }
    Ok(())
}

async fn heal(nodes: &mut [VoterProcess]) -> Result {
    for node in nodes {
        node.set(b'b', 0).await?;
    }
    Ok(())
}

async fn assert_unavailable(admin: &mut EntityServiceClient<Channel>, token: &str, name: &str) {
    let read = admin
        .list_entities(admin_tls::request(admin_tls::list(), token))
        .await
        .unwrap_err();
    let mutation = admin
        .create_entity(admin_tls::request(create(name), token))
        .await
        .unwrap_err();
    assert_eq!(read.code(), Code::Unavailable, "{read}");
    assert_eq!(mutation.code(), Code::Unavailable, "{mutation}");
    println!("minority original responses: read={read}; mutation={mutation}");
}

async fn create_queue(
    admin: &mut EntityServiceClient<Channel>,
    token: &str,
    name: &str,
) -> Result<wire::Entity> {
    Ok(admin
        .create_entity(admin_tls::request(create(name), token))
        .await?
        .into_inner())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_three_process_quorum_partition_heals_losing_tail_and_fences_old_read_replies()
-> Result {
    timeout(GROUP_TIME, qualify_partition()).await?
}

async fn qualify_partition() -> Result {
    let mut root = replica_fixture("switchyard-native-partition-")?;
    println!("partition fixture: {}", root.path().display());
    let cert = write_admin_identity(root.path())?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let mut one = VoterProcess::start(root.path(), 0, endpoints, &voters).await?;
    one.ready().await?;
    let mut two = VoterProcess::start(root.path(), 1, endpoints, &voters).await?;
    two.ready().await?;
    let initial = one
        .await_status("elect first pair", |s| {
            s.leader != 0 && s.applied == s.commit && s.commit != 0
        })
        .await?;
    let original = usize::try_from(initial.leader)? - 1;
    assert!(original < 2);
    let mut three = VoterProcess::start(root.path(), 2, endpoints, &voters).await?;
    three.ready().await?;
    let mut nodes = [one, two, three];
    for node in &mut nodes {
        node.await_status("initial election", |s| {
            s.term == initial.term && s.leader == initial.leader && s.applied >= initial.commit
        })
        .await?;
    }
    let [mut admin_one, mut admin_two, mut admin_three] = [
        admin_tls::client(nodes[0].process.admin, &cert, "localhost").await?,
        admin_tls::client(nodes[1].process.admin, &cert, "localhost").await?,
        admin_tls::client(nodes[2].process.admin, &cert, "localhost").await?,
    ];
    let mut catalog = vec![create_queue(&mut admin_three, &token, "partition-prefix").await?];
    let mut original_admin = if original == 0 {
        admin_one.clone()
    } else {
        admin_two.clone()
    };

    // Hold an actual reply from voter 3. Voter 2 or 1 supplies the original
    // barrier's real confirmation, while the owned original reply is retained.
    let (prefix_term, prefix_context) = nodes[original]
        .set(b'?', 0)
        .await?
        .read
        .expect("prefix create emitted its own ReadIndex");
    assert_eq!(prefix_term, initial.term);
    let mut hold = [0; 32];
    hold[0] = u8::try_from(original + 1)?;
    hold[1..17].copy_from_slice(&prefix_context);
    nodes[2].control(b'h', hold).await?;
    original_admin
        .list_entities(admin_tls::request(admin_tls::list(), &token))
        .await?;
    let old_read = nodes[original].set(b'?', 0).await?.read;
    let saved = nodes[2]
        .await_status("retain old reply", |s| s.saved.is_some())
        .await?;
    let (old_term, old_context) = saved.saved.unwrap();
    let digest = saved.saved_digest.expect("retained original reply digest");
    assert_eq!(old_term, initial.term);
    assert_eq!(Some((old_term, old_context)), old_read);
    assert!(old_context > prefix_context);
    println!(
        "retained Raft read reply from voter 3: term={old_term} context={old_context:?} sha256={digest:02x?}"
    );

    // First orientation: incumbent stays with its healthy majority.
    partition(&mut nodes, 2).await?;
    assert_unavailable(&mut admin_three, &token, "partition-refused-follower").await;
    catalog.push(create_queue(&mut original_admin, &token, "partition-surviving").await?);
    assert_catalog(original + 1, &mut original_admin, &token, &catalog).await?;
    let incumbent = nodes[original].set(b'?', 0).await?;
    assert_eq!(
        (incumbent.term, incumbent.role.as_str()),
        (old_term, "Leader")
    );
    heal(&mut nodes).await?;
    for node in &mut nodes {
        node.await_status("replicate the common prefix", |s| {
            s.applied >= incumbent.commit
        })
        .await?;
    }

    // Reverse orientation at the first real outgoing append carrying this
    // original. It is durably present on the incumbent and never sent to
    // either other voter. The native create is invoked exactly once.
    nodes[original].set(b'l', 0).await?;
    let losing =
        original_admin.create_entity(admin_tls::request(create("partition-loser"), &token));
    let isolate = async {
        let status = nodes[original]
            .await_status("persist the losing original", |s| s.tail.is_some())
            .await?;
        let (term, index) = status.tail.unwrap();
        assert_eq!(term, old_term);
        assert_eq!(status.last, index);
        assert_eq!(status.commit, incumbent.commit);
        assert_eq!(status.applied, incumbent.commit);
        assert_eq!(index, incumbent.commit + 1);
        println!(
            "original losing native create persisted but not committed: voter={} term={term} raft_index={index} commit={}",
            original + 1,
            status.commit
        );
        partition(&mut nodes, original).await?;
        Ok::<_, Box<dyn Error>>(index)
    };
    let (losing_reply, losing_index) = tokio::join!(losing, isolate);
    let losing_index = losing_index?;
    let losing_reply = losing_reply.unwrap_err();
    assert_eq!(losing_reply.code(), Code::Internal, "{losing_reply}");
    assert!(
        losing_reply
            .message()
            .contains("do not automatically resubmit")
    );
    println!("losing original client response: {losing_reply}");

    let other = 1 - original;
    let majority = nodes[other]
        .await_status("elect replacement majority", |s| {
            s.term > old_term
                && s.leader != 0
                && s.leader != initial.leader
                && s.commit > incumbent.commit
                && s.applied >= s.commit
        })
        .await?;
    let successor = usize::try_from(majority.leader)? - 1;
    let mut majority_admin = if successor == 2 {
        if other == 0 {
            admin_one.clone()
        } else {
            admin_two.clone()
        }
    } else {
        admin_three.clone()
    };
    println!(
        "replacement majority: voter={} term={} commit={}",
        successor + 1,
        majority.term,
        majority.commit
    );
    assert_unavailable(&mut original_admin, &token, "partition-refused-incumbent").await;
    catalog.push(create_queue(&mut majority_admin, &token, "partition-winning").await?);
    assert_catalog(
        if successor == 2 { other + 1 } else { 3 },
        &mut majority_admin,
        &token,
        &catalog,
    )
    .await?;
    let mut connection = Connection::builder()
        .container_id("partition-winning")
        .open(
            format!(
                "amqp://{}",
                nodes[if successor == 2 { other } else { 2 }].process.amqp
            )
            .as_str(),
        )
        .await?;
    let mut session = Session::begin(&mut connection).await?;
    let mut sender = Sender::attach(&mut session, "partition-sender", "partition-winning").await?;
    assert!(matches!(
        sender.send(message("winning-message", None)).await?,
        Outcome::Accepted(_)
    ));
    sender.close().await?;
    session.end().await?;
    connection.close().await?;
    let won = nodes[successor].set(b'?', 0).await?;
    assert!(won.commit > losing_index);
    let still_isolated = nodes[original].set(b'?', 0).await?;
    assert_eq!(still_isolated.term, old_term);
    assert_eq!(still_isolated.last, losing_index);
    assert_eq!(still_isolated.commit, incumbent.commit);
    assert_eq!(still_isolated.applied, incumbent.commit);
    println!(
        "pre-heal voter {} still retains uncommitted index {losing_index} in term {old_term}",
        original + 1
    );
    heal(&mut nodes).await?;
    for node in &mut nodes {
        node.await_status("heal and apply the winner", |s| s.applied >= won.commit)
            .await?;
    }

    // Elect the original voter in a later term on real TCP. The noncandidate
    // partner's vote responses still flow, but its own campaigns cannot win.
    let partner = 3 - original - successor;
    nodes[partner].set(b'v', 1).await?;
    partition(&mut nodes, successor).await?;
    let newer = nodes[original]
        .await_status("old recipient becomes a newer primary", |s| {
            s.role == "Leader"
                && s.term > majority.term
                && s.commit > won.commit
                && s.applied >= s.commit
        })
        .await?;
    nodes[partner].set(b'v', 0).await?;
    heal(&mut nodes).await?;
    for (i, node) in nodes.iter_mut().enumerate() {
        node.await_status("newer term after heal", |s| {
            s.term == newer.term && s.leader == initial.leader
        })
        .await?;
        if i != original {
            node.set(b'm', 1).await?;
        }
    }
    nodes[original].control(b'w', digest).await?;
    let before = nodes[original].set(b'?', 0).await?;
    let fresh = original_admin.list_entities(admin_tls::request(admin_tls::list(), &token));
    tokio::pin!(fresh);
    let guarded = async {
        let fresh_status = nodes[original]
            .await_status("new original emitted its ReadIndex heartbeat", |s| {
                s.read != before.read && s.read.is_some_and(|(term, _)| term == newer.term)
            })
            .await?;
        let (_, fresh_context) = fresh_status.read.unwrap();
        assert_ne!(fresh_context, old_context);
        assert_eq!(fresh_status.confirmed_reads, before.confirmed_reads);
        for count in 1..=2 {
            nodes[2].set(b'r', 0).await?;
            let observed = nodes[original]
                .await_status("old reply actually stepped on the newer recipient", |s| {
                    s.replies_observed == count
                })
                .await?;
            assert_eq!(observed.term, newer.term);
            assert_eq!(observed.role, "Leader");
            assert_eq!(observed.confirmed_reads, before.confirmed_reads);
            println!(
                "old ReadIndex reply #{count} processed: term={old_term} context={old_context:?}; fresh term={} context={fresh_context:?} still unconfirmed",
                newer.term
            );
        }
        Ok::<_, Box<dyn Error>>(())
    };
    tokio::select! {
        biased;
        result = &mut fresh => panic!("new original returned before fresh quorum: {result:?}"),
        result = guarded => result?,
    }
    for (i, node) in nodes.iter_mut().enumerate() {
        if i != original {
            node.set(b'm', 0).await?;
        }
    }
    let listed = fresh.await?.into_inner().entities;
    assert_eq!(listed.len(), catalog.len());
    assert!(catalog.iter().all(|value| listed.contains(value)));
    let after = nodes[original].set(b'?', 0).await?;
    assert_eq!(after.confirmed_reads, before.confirmed_reads + 1);
    assert_catalog(1, &mut admin_one, &token, &catalog).await?;
    assert_catalog(2, &mut admin_two, &token, &catalog).await?;
    assert_catalog(3, &mut admin_three, &token, &catalog).await?;

    for node in &mut nodes {
        node.await_status("all three final durable frontiers", |s| {
            s.commit == after.commit && s.last == after.commit && s.applied == after.applied
        })
        .await?;
    }
    for node in &nodes {
        node.process.signal()?;
    }
    for node in &mut nodes {
        let (status, log) = node.process.wait().await?;
        let joined = assert_shutdown(status, &log);
        println!(
            "{} naturally joined: {joined}",
            node.process.store.display()
        );
    }

    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|i| Voter {
            id: (i + 1) as u64,
            endpoint: endpoints[4 * i],
        }),
    )?;
    let mut previous = None;
    for (i, node) in nodes.iter().enumerate() {
        let path = &node.process.store;
        let (originals, machine) = persisted(path)?;
        let namespace = identity.namespace();
        for name in [
            "partition-prefix",
            "partition-surviving",
            "partition-winning",
        ] {
            assert!(
                machine
                    .queue_config(namespace, &EntityPath::new(name)?)?
                    .is_some()
            );
        }
        for name in [
            "partition-loser",
            "partition-refused-follower",
            "partition-refused-incumbent",
        ] {
            assert!(
                machine
                    .queue_config(namespace, &EntityPath::new(name)?)?
                    .is_none()
            );
        }
        let message = machine
            .message(
                namespace,
                &EntityPath::new("partition-winning")?,
                SequenceNumber::new(1),
            )?
            .expect("winning AMQP original");
        assert_eq!(message.message_id, "winning-message");
        // ConsensusStore expects only its own key family. Copy the physical F2
        // records verbatim for validation, without bootstrapping or replay.
        let physical = ConsensusFjallStore::open(path)?;
        let f2_rows = physical.scan_from(&[0xf2], &[0xf2], 64)?;
        assert!(f2_rows.len() < 64, "fixture retained F2 row bound");
        assert_eq!(f2_rows.len() as u64, after.commit + 2);
        let mut batch = WriteBatch::default();
        for (key, value) in f2_rows {
            batch.push_put(key, value);
        }
        let mut f2 = ConsensusMemoryStore::default();
        f2.apply(batch)?;
        let f2 = ConsensusStore::open(
            f2,
            identity.clone(),
            (i + 1) as u64,
            RetainedLogLimits::default(),
        )?;
        assert_eq!(f2.hard_state()?.commit, after.commit);
        assert_eq!(f2.last_index()?, after.commit);
        let entries = f2.read_entries(1, 64)?;
        let replaced = &entries[usize::try_from(losing_index - 1)?];
        assert_eq!(replaced.index, losing_index);
        assert!(replaced.term > old_term);
        let replacement_term = replaced.term;
        let committed: Vec<_> = entries
            .iter()
            .filter(|entry| !entry.data.is_empty())
            .map(|entry| entry.data.to_vec())
            .collect();
        assert_eq!(
            originals, committed,
            "F0/F1 originals differ from winning F2 entries"
        );
        let projection = machine.store().snapshot()?;
        if let Some((expected, expected_projection)) = &previous {
            assert_eq!(
                &entries, expected,
                "physical replicas disagree on winning entries"
            );
            assert_eq!(
                &projection, expected_projection,
                "physical replicas disagree on application effects"
            );
        } else {
            previous = Some((entries, projection));
        }
        println!(
            "reopened voter {}: commit={} applied={} losing_index={} replacement_term={replacement_term}",
            i + 1,
            after.commit,
            after.applied,
            losing_index
        );
    }
    root.disable_cleanup(retain_fixture());
    Ok(())
}
