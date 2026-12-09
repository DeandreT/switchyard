//! Crash after a native Create commits but before either survivor projects it.

use super::*;
use admin_api::rpc::MUTATION_OUTCOME_UNKNOWN;
use domain::IndexedWriter;
use std::os::unix::process::ExitStatusExt;

const QUEUE: &str = "native-crash-recovery";
const LOCK_MILLIS: u64 = 45_000;
const FIXTURE_WINDOW: Duration = Duration::from_secs(150);
// Both waits and the pause share each voter's 256 commands over 75 seconds.
const PIPE_POLL_INTERVAL: Duration = Duration::from_millis(300);

struct Fixture(tempfile::TempDir);

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(self.0.path().join("key.pem"))
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("could not remove ephemeral fixture TLS key: {error}");
        }
    }
}

fn retain() -> bool {
    std::env::var_os("SWITCHYARD_RETAIN_LOCAL_SERVER_FIXTURE").is_some()
}

async fn fresh_baseline(voters: &mut [(usize, VoterProcess)]) -> Result<Status> {
    let [(_, a), (_, b), (_, c)] = voters else {
        unreachable!("exactly three fresh voters");
    };
    timeout(WAIT, async {
        loop {
            let (first, second, third) =
                tokio::try_join!(a.set(b'?', 0), b.set(b'?', 0), c.set(b'?', 0))?;
            // A startup election can supersede any sample before the other
            // voters catch up. Compare fresh samples from the same round.
            if first.term > 0
                && (1..=3).contains(&first.leader)
                && first.commit > 0
                && [&first, &second, &third].iter().all(|s| {
                    (s.term, s.leader, s.commit) == (first.term, first.leader, first.commit)
                        && s.applied >= s.commit
                        && s.last == s.commit
                })
            {
                return Ok(first);
            }
            sleep(PIPE_POLL_INTERVAL).await;
        }
    })
    .await
    .map_err(|error| format!("common fresh prefix: {error}"))?
}

async fn orderly_stop(phase: &str, voters: &mut [(usize, &mut Process)]) -> Result {
    let deadline = Instant::now() + Duration::from_secs(SHUTDOWN_SECONDS);
    let mut result = Ok(());
    for (_, process) in &mut *voters {
        let signal = match process.child.try_wait() {
            Ok(None) => process.signal(),
            Ok(Some(status)) => Err(format!("voter exited before {phase}: {status}").into()),
            Err(error) => Err(error.into()),
        };
        result = result.and(signal);
    }
    for (voter, process) in voters {
        let observed: Result = async {
            let status = loop {
                let status = process.child.try_wait()?;
                if Instant::now() > deadline {
                    return Err(format!("voter {voter} reap exceeded the {phase} deadline").into());
                }
                if let Some(status) = status {
                    break status;
                }
                sleep(Duration::from_millis(25)).await;
            };
            let log = fs::read_to_string(&process.log)?;
            verify_shutdown(status, &log)?;
            println!(
                "native_crash_clean_exit phase={phase} voter={voter} pid={} raw_status={} reaped=true",
                process.child.id(),
                status.into_raw()
            );
            Ok(())
        }
        .await;
        result = result.and(observed);
    }
    result
}

async fn crash_after_commit(
    a: usize,
    owner: &mut VoterProcess,
    b: usize,
    follower: &mut VoterProcess,
    baseline: &Status,
    mut admin: EntityServiceClient<Channel>,
    token: &str,
) -> Result {
    let term = baseline.term;
    let before = baseline.commit;
    let index = before + 1;
    let unchanged = |s: &Status| {
        s.term == term
            && s.leader == a as u64
            && s.last == before
            && s.commit == before
            && s.applied == before
    };
    let (owner_status, follower_status) =
        tokio::try_join!(owner.set(b'A', 1), follower.set(b'A', 1))?;
    if !unchanged(&owner_status) || !unchanged(&follower_status) {
        return Err("fresh prefix changed before issuing the paused Create".into());
    }
    let mut request = create(QUEUE);
    request.lock_duration_millis = Some(LOCK_MILLIS);
    let original = admin.create_entity(admin_tls::request(request, token));
    tokio::pin!(original);
    let committed = |s: &Status| {
        s.term == term
            && s.leader == a as u64
            && s.last == index
            && s.commit == index
            && s.applied == before
    };
    let both = timeout(WAIT, async {
        loop {
            let (leader, replica) = tokio::try_join!(owner.set(b'?', 0), follower.set(b'?', 0))?;
            // One Create was sent. A later election invalidates this crash
            // boundary; do not wait for its old term or submit another RPC.
            if leader.term > term || replica.term > term {
                return Err("election superseded the paused Create commit witness".into());
            }
            if leader.role == "Leader"
                && replica.role == "Follower"
                && committed(&leader)
                && committed(&replica)
            {
                return Ok::<_, Box<dyn Error>>(());
            }
            sleep(PIPE_POLL_INTERVAL).await;
        }
    });
    tokio::select! {
        biased;
        reply = &mut original => return Err(format!("Create ended before both commit witnesses: {reply:?}").into()),
        result = both => result.map_err(|error| format!("both commit witnesses: {error}"))??,
    };
    // Send both kills before waiting for either exit; never release either pipe.
    let kill_owner = owner.process.child.kill();
    let kill_follower = follower.process.child.kill();
    println!(
        "native_crash_committed leader={a} follower={b} term={term} index={index} applied={before} client_calls=1"
    );
    kill_owner.and(kill_follower)?;
    for (voter, node) in [(a, owner), (b, follower)] {
        let (status, log) =
            timeout(Duration::from_secs(SHUTDOWN_SECONDS), node.process.wait()).await??;
        assert_eq!(status.signal(), Some(9), "{status}");
        assert!(!log.contains(SHUTDOWN_COMPLETE));
        println!(
            "native_crash_killed voter={voter} pid={} raw_status={} signal=9 reaped=true",
            node.process.child.id(),
            status.into_raw()
        );
    }
    let reply = timeout(WAIT, original)
        .await?
        .expect_err("paused Create returned success");
    let outcome = if reply.code() == Code::Internal && reply.message() == MUTATION_OUTCOME_UNKNOWN {
        "outcome-unknown"
    } else if (reply.source().is_some()
        && matches!(
            reply.code(),
            Code::Unknown | Code::Unavailable | Code::Internal | Code::Cancelled
        ))
        || (reply.code() == Code::Unknown
            && reply
                .message()
                .starts_with("protocol error: missing grpc-status trailer"))
    {
        "interrupted"
    } else {
        return Err(format!("unexpected terminal native Create status: {reply}").into());
    };
    println!(
        "native_crash_client outcome={outcome} code={:?} client_calls=1 resubmissions=0 message={:?}",
        reply.code(),
        reply.message()
    );
    Ok(())
}

fn inspect_unapplied(
    process: &Process,
    identity: &ConsensusIdentity,
    voter: usize,
    commit: u64,
) -> Result<Vec<Entry>> {
    let mut copy = inspection_copy(&process.store)?;
    copy.disable_cleanup(retain());
    let raft = retained_raft(copy.path(), identity, voter as u64)?;
    assert_eq!(raft.hard_state()?.commit, commit);
    assert_eq!(raft.last_index()?, commit);
    let prefix = committed_prefix(&raft, commit)?;
    let mut rows = WriteBatch::default();
    for (key, value) in retained_rows(copy.path())? {
        if matches!(key[0], 0..=0x11 | 0xf0 | 0xf1) {
            rows.push_put(key, value);
        }
    }
    let mirror = MemoryStore::default();
    mirror.apply(rows)?;
    assert_eq!(IndexedWriter::open(mirror.clone())?.applied_index()?, 0);
    assert_eq!(Journal::open(mirror.clone())?.last_appended_index()?, 0);
    assert!(
        StateMachine::new(mirror)
            .queue_config(identity.namespace(), &EntityPath::new(QUEUE)?)?
            .is_none()
    );
    Ok(prefix)
}

async fn reopen(root: &Path, voter: usize, endpoints: &[SocketAddr; 12]) -> Result<Process> {
    let mut process = Process::spawn(root, voter, voter, endpoints, None, 1, |command| {
        restart_command(command);
        command.env(
            "RUST_LOG",
            "info,switchyard_local_restart=debug,switchyard::local_replication=debug,switchyard_publication=debug",
        );
    })?;
    process
        .wait_log(|line| line.contains("accepting AMQP connections"))
        .await?;
    let pid = process.child.id();
    let executable = fs::read_link(format!("/proc/{pid}/exe"))?;
    assert_eq!(
        executable,
        fs::canonicalize(env!("CARGO_BIN_EXE_switchyard"))?
    );
    println!(
        "native_crash_reopened voter={voter} pid={pid} executable={} log={}",
        executable.display(),
        process.log.display(),
    );
    Ok(process)
}

async fn read_recovered(process: &Process, cert: &str, token: &str) -> Result<wire::Entity> {
    timeout(WAIT, async {
        let mut admin = admin_tls::client(process.admin, cert, "localhost").await?;
        let listed = loop {
            match admin
                .list_entities(admin_tls::request(admin_tls::list(), token))
                .await
            {
                Ok(reply) => break reply.into_inner().entities,
                Err(refused) if refused.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(25)).await;
                }
                Err(error) => return Err(error.into()),
            }
        };
        let get = wire::GetEntityRequest {
            namespace: NAMESPACE.into(),
            path: QUEUE.into(),
            ..Default::default()
        };
        let queue = admin
            .get_entity(admin_tls::request(get, token))
            .await?
            .into_inner();
        assert_eq!(
            (
                queue.namespace.as_str(),
                queue.path.as_str(),
                queue.kind,
                queue.lock_duration_millis
            ),
            (
                NAMESPACE,
                QUEUE,
                EntityKind::Queue as i32,
                Some(LOCK_MILLIS)
            )
        );
        assert_eq!(listed.as_slice(), std::slice::from_ref(&queue));
        Ok(queue)
    })
    .await?
}

async fn wait_rejoined_prefix(voters: [&Process; 3], minimum: u64) -> Result<u64> {
    timeout(WAIT, async {
        loop {
            let [a, b, c] = voters.map(|voter| -> Result<_> {
                let log = fs::read_to_string(&voter.log)?;
                let leadership = log
                    .lines()
                    .rev()
                    .find(|line| line.contains("local replica changed leadership"));
                let commit = log
                    .lines()
                    .rev()
                    .find(|line| line.contains("event=\"durable_commit\""));
                let applied = log
                    .lines()
                    .rev()
                    .find(|line| line.contains("local replicated apply advanced"))
                    .and_then(|line| log_field(line, "applied"));
                Ok((|| {
                    let (leadership, commit, applied) = (leadership?, commit?, applied?);
                    let term = log_field(commit, "term")?;
                    let leader = log_field(commit, "leader")?;
                    let index = log_field(commit, "index")?;
                    // The apply log can lag an election. Compare the durable
                    // commit in the observed epoch, then check its projection.
                    (log_field(leadership, "term") == Some(term)
                        && log_field(leadership, "leader") == Some(leader)
                        && applied >= index)
                        .then_some((term, leader, index))
                })())
            });
            let (a, b, c) = (a?, b?, c?);
            if let Some((term, leader, index)) = a
                && term > 0
                && leader > 0
                && index >= minimum
                && a == b
                && a == c
            {
                return Ok(index);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|error| format!("common rejoined prefix: {error}"))?
}

fn inspect_recovered(
    voters: &[(usize, &Process)],
    identity: &ConsensusIdentity,
    crashed: &[Entry],
) -> Result {
    let original = crashed.last().expect("exact committed Create entry");
    let proposal = DurableProposal::decode(&original.data)?;
    let command = proposal.command();
    let CommandKind::CreateQueue { config } = &command.kind else {
        return Err("retained F2 original is not CreateQueue".into());
    };
    let mut expected = None;
    for &(voter, process) in voters {
        let mut copy = inspection_copy(&process.store)?;
        copy.disable_cleanup(retain());
        let raft = retained_raft(copy.path(), identity, voter as u64)?;
        let commit = raft.hard_state()?.commit;
        assert!(
            commit > original.index,
            "missing post-restart committed epoch"
        );
        assert_eq!(raft.last_index()?, commit);
        let prefix = committed_prefix(&raft, commit)?;
        assert_eq!(&prefix[..crashed.len()], crashed);
        assert!(
            prefix[crashed.len()..]
                .iter()
                .all(|entry| entry.data.is_empty())
        );
        let (originals, machine) = persisted(copy.path())?;
        assert_eq!(originals.len(), 1);
        assert_eq!(originals[0].as_slice(), original.data.as_ref());
        IndexedWriter::open(machine.store().clone())?.verify_latest_applied(&proposal)?;
        assert_eq!(
            machine
                .queue_config(identity.namespace(), &command.entity)?
                .as_ref(),
            Some(config)
        );
        let state = (prefix, machine.store().snapshot()?);
        if let Some(expected) = &expected {
            assert_eq!(&state, expected);
        } else {
            expected = Some(state);
        }
        println!(
            "native_crash_retained voter={voter} term={} index={} ordinal=1 commit={commit}",
            original.term, original.index
        );
    }
    println!(
        "native_crash_agreement voters=3 term={} index={} ordinal=1 originals=1 queue_effects=1 resubmissions=0",
        original.term, original.index
    );
    Ok(())
}

async fn qualify(root: &Path) -> Result {
    let cert = write_admin_identity(root)?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let placement = voter_placement(endpoints);
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|slot| Voter {
            id: (slot + 1) as u64,
            endpoint: endpoints[4 * slot],
        }),
    )?;
    let mut voters = Vec::new();
    for slot in 0..3 {
        let node =
            VoterProcess::start_with(root, slot, endpoints, &placement, restart_command).await?;
        voters.push((slot + 1, node));
    }
    for (_, node) in &mut voters {
        node.ready().await?;
    }
    let baseline = fresh_baseline(&mut voters).await?;
    // Label the actual elected owner A; C is a caught-up follower, whatever its ID.
    voters.rotate_left(usize::try_from(baseline.leader)? - 1);
    let (c, mut third) = voters.pop().expect("third voter");
    let [(a, owner), (b, follower)] = voters.as_mut_slice() else {
        unreachable!("exactly two survivors");
    };
    let (a, b) = (*a, *b);
    orderly_stop("before-create", &mut [(c, &mut third.process)]).await?;
    let admin = admin_tls::client(owner.process.admin, &cert, "localhost").await?;
    crash_after_commit(a, owner, b, follower, &baseline, admin, &token).await?;
    let term = baseline.term;
    let index = baseline.commit + 1;

    // Only inspect independent copies; the ordinary CLI must open each original first.
    let prefix = inspect_unapplied(&owner.process, &identity, a, index)?;
    assert_eq!(
        inspect_unapplied(&follower.process, &identity, b, index)?,
        prefix
    );
    assert_eq!(
        inspect_unapplied(&third.process, &identity, c, index - 1)?,
        prefix[..prefix.len() - 1]
    );
    let original = prefix.last().expect("committed Create");
    assert_eq!((original.term, original.index), (term, index));
    assert!(original.context.is_empty());
    assert!(
        prefix[..prefix.len() - 1]
            .iter()
            .all(|entry| entry.data.is_empty())
    );
    let proposal = DurableProposal::decode(&original.data)?;
    let command = proposal.command();
    assert_eq!(
        (&command.namespace, command.entity.as_str()),
        (identity.namespace(), QUEUE)
    );
    assert!(
        matches!(&command.kind, CommandKind::CreateQueue { config } if config.lock_duration_millis == LOCK_MILLIS)
    );
    println!(
        "native_crash_unapplied leader={a} follower={b} third={c} term={term} index={index} ordinal=1 survivors_f1=0 survivors_queues=0 third_commit={}",
        index - 1
    );

    let mut first = reopen(root, a, endpoints).await?;
    // The driver initializes its applied frontier from Projection::recover
    // before serving. No other voter has restarted or can supply an append.
    let first_apply = first
        .wait_log(|line| line.contains("local replicated apply advanced"))
        .await?;
    assert_eq!(log_field(&first_apply, "applied"), Some(index));
    println!(
        "native_crash_singleton_recovered voter={a} term={term} index={index} ordinal=1 peers_started=0"
    );
    let mut reader = admin_tls::client(first.admin, &cert, "localhost").await?;
    let read = timeout(
        WAIT,
        reader.list_entities(admin_tls::request(admin_tls::list(), &token)),
    )
    .await?
    .expect_err("startup recovery granted a singleton a quorum read");
    assert_eq!(read.code(), Code::Unavailable);
    assert_eq!(read.message(), "entity backend unavailable");
    println!("native_crash_singleton_refused voter={a} list=Unavailable peers_started=0");
    drop(reader);

    let mut second = reopen(root, b, endpoints).await?;
    let majority = read_recovered(&second, &cert, &token).await?;
    let ready = second
        .wait_log(|line| {
            line.contains("local replicated apply advanced")
                && log_field(line, "applied").is_some_and(|applied| applied > index)
        })
        .await?;
    let frontier = log_field(&ready, "applied").expect("new majority applied frontier");
    wait_locally_applied(&mut first, frontier).await?;
    println!(
        "native_crash_majority voters={a},{b} ingress={b} third={c} third_started=false term={term} index={index} applied={frontier} get=OK list=OK resubmissions=0"
    );

    let mut rejoined = reopen(root, c, endpoints).await?;
    wait_locally_applied(&mut rejoined, frontier).await?;
    assert_eq!(read_recovered(&rejoined, &cert, &token).await?, majority);
    // Quorum reads work as soon as a majority catches up. Before closing
    // stores, also wait for the third voter to apply any later election entries.
    let rejoined_frontier = wait_rejoined_prefix([&first, &second, &rejoined], frontier).await?;
    println!(
        "native_crash_rejoin voter={c} term={term} index={index} applied_through={rejoined_frontier} get=OK list=OK"
    );
    orderly_stop(
        "after-rejoin",
        &mut [(a, &mut first), (b, &mut second), (c, &mut rejoined)],
    )
    .await?;
    inspect_recovered(
        &[(a, &first), (b, &second), (c, &rejoined)],
        &identity,
        &prefix,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_native_create_recovers_on_startup_and_rejoins() -> Result {
    let mut fixture = Fixture(replica_fixture("switchyard-native-crash-recovery-")?);
    println!("native_crash_fixture stores={}", fixture.0.path().display());
    timeout(FIXTURE_WINDOW, qualify(fixture.0.path())).await??;
    fixture.0.disable_cleanup(retain());
    Ok(())
}
