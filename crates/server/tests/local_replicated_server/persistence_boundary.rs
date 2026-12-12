//! An ordinary native Create whose first Raft append reaches only local disk.

use std::{io::Write, os::unix::process::ExitStatusExt, process::Stdio};

use admin_api::rpc::MUTATION_OUTCOME_UNKNOWN;
use cluster::consensus::driver::testing::NATIVE_PERSISTENCE_CREATE_QUEUE;
use sha2::{Digest, Sha256};

use super::*;

const HELD: &str = "native persistence held after SyncAll";
const INJECTED: &str =
    "durable storage failed to acknowledge native fixture persistence: injected after SyncAll";

struct HeldAppend {
    voter: u64,
    term: u64,
    index: u64,
    digest: String,
}

fn ready_leader(logs: &[String]) -> Option<(u64, u64)> {
    let (term, leader) = startup_leader(logs)?;
    logs.iter()
        .all(|log| {
            log.lines()
                .rev()
                .find(|line| line.contains("local replica changed leadership"))
                .is_some_and(|line| {
                    log_field(line, "term") == Some(term)
                        && log_field(line, "leader") == Some(leader)
                })
                && log
                    .lines()
                    .any(|line| line.contains("local replica observed primary"))
        })
        .then_some((term, leader))
}

async fn submit_once(
    nodes: &mut [Process],
    cert: &str,
    faulted: &mut Option<u64>,
) -> Result<HeldAppend> {
    let (term, voter) = observe(nodes, ready_leader).await?;
    let owner = &mut nodes[usize::try_from(voter - 1)?];
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let mut admin = timeout(WAIT, admin_tls::client(owner.admin, cert, "localhost")).await??;
    let create = create(NATIVE_PERSISTENCE_CREATE_QUEUE);
    println!(
        "native persistence client submit count=1 voter={voter} queue={NAMESPACE}/{NATIVE_PERSISTENCE_CREATE_QUEUE}"
    );
    let mut reply = std::pin::pin!(admin.create_entity(admin_tls::request(create, &token)));
    let held_line = observe(std::slice::from_mut(owner), |logs| {
        logs[0]
            .split_inclusive('\n')
            .find(|line| line.starts_with(HELD) && line.ends_with('\n'))
            .map(|line| line.trim_end().to_owned())
    });
    let held = tokio::select! {
        biased;
        reply = &mut reply => return Err(format!("native Create completed before persistence release: {reply:?}").into()),
        held = held_line => held?,
    };
    let original = HeldAppend {
        voter,
        term: log_field(&held, "term").ok_or("missing original term")?,
        index: log_field(&held, "index").ok_or("missing original index")?,
        digest: held
            .split_whitespace()
            .find_map(|part| part.strip_prefix("sha256="))
            .ok_or("missing original digest")?
            .into(),
    };
    require(
        original.term == term,
        "held append has a different term than the selected leader",
    )?;
    require(
        original.digest.len() == 64 && original.digest.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid held original digest",
    )?;
    if let Ok(result) = timeout(Duration::from_millis(100), &mut reply).await {
        return Err(
            format!("native Create completed while persistence was held: {result:?}").into(),
        );
    }
    println!("native persistence client pending at the held backend write: voter={voter} {held}");
    let mut pipe = owner
        .child
        .stdin
        .take()
        .ok_or("missing fixture release pipe")?;
    pipe.write_all(b"f")?;
    drop(pipe);
    *faulted = Some(voter);
    let status = match timeout(WAIT, reply).await? {
        Ok(reply) => {
            return Err(
                format!("native Create returned OK after persistence error: {reply:?}").into(),
            );
        }
        Err(status) => status,
    };
    println!(
        "native persistence client reply code={:?} message={:?} submits=1",
        status.code(),
        status.message()
    );
    if status.code() != Code::Internal || status.message() != MUTATION_OUTCOME_UNKNOWN {
        return Err(format!("expected outcome-unknown Internal for the original: {status}").into());
    }
    Ok(original)
}

async fn join_voters(nodes: &mut [Process], faulted: Option<u64>) -> Result<Vec<String>> {
    let mut signals = Ok(());
    for (voter, node) in VOTERS.into_iter().zip(&mut *nodes) {
        drop(node.child.stdin.take());
        let process = match node.child.try_wait() {
            Ok(None) if Some(voter) != faulted => node.signal(),
            Ok(Some(status)) if Some(voter) != faulted => {
                Err(format!("voter {voter} exited before requested shutdown: {status}").into())
            }
            Ok(_) => Ok(()),
            Err(error) => Err(error.into()),
        };
        signals = signals.and(process);
    }
    let deadline = Instant::now() + WAIT;
    let mut logs = Vec::with_capacity(nodes.len());
    for (voter, node) in VOTERS.into_iter().zip(&mut *nodes) {
        let (status, log) = match timeout_at(deadline, node.wait()).await {
            Ok(Ok(waited)) => waited,
            result => {
                let error = format!("voter {voter} was not joined: {result:?}");
                eprintln!("{error}");
                signals = signals.and(Err(error.into()));
                continue;
            }
        };
        println!(
            "native persistence joined voter={voter} pid={} raw_status={}",
            node.child.id(),
            status.into_raw()
        );
        let checked = if Some(voter) == faulted {
            require(
                status.code() == Some(1)
                    && log.contains("phase=Uncertain storage=Unready")
                    && log.matches(HELD).count() == 1
                    && log.split_once(SHUTDOWN_COMPLETE).is_some_and(|(_, after)| {
                        after.lines().any(|line| {
                            line.starts_with("switchyard: ") && line.ends_with(INJECTED)
                        })
                    }),
                "faulted voter did not exit from the injected failure after shutdown",
            )
            .and_then(|()| verify_shutdown_trace(&log, true).map(|_| ()))
        } else {
            require(
                !log.contains(HELD),
                "another voter reached the persistence hold",
            )
            .and_then(|()| verify_shutdown(status, &log).map(|_| ()))
        };
        signals = signals.and(checked);
        logs.push(log);
    }
    signals?;
    Ok(logs)
}

fn verify_closed(
    nodes: &[Process],
    logs: &[String],
    identity: &ConsensusIdentity,
    held: &HeldAppend,
) -> Result {
    let entity = EntityPath::new(NATIVE_PERSISTENCE_CREATE_QUEUE)?;
    let mut projection = None;
    for ((voter, node), log) in VOTERS.into_iter().zip(nodes).zip(logs) {
        let copy = inspection_copy(&node.store)?;
        let raft = retained_raft(copy.path(), identity, voter)?;
        let commit = raft.hard_state()?.commit;
        let last = raft.last_index()?;
        assert!((1..held.index).contains(&commit));
        if voter == held.voter {
            assert_eq!(last, held.index);
            assert!(
                log.lines().any(|line| {
                    event(line, "append_staged")
                        && log_field(line, "voter") == Some(voter)
                        && log_field(line, "term") == Some(held.term)
                        && log_field(line, "index").is_some_and(|index| index < held.index)
                }),
                "fixture did not observe startup append staging"
            );
        }
        assert!(
            (1..=64).contains(&last),
            "unexpected fresh fixture log length"
        );
        let mut originals = 0;
        for entry in raft.read_entries(1, usize::try_from(last)?)? {
            if entry.data.is_empty() {
                continue;
            }
            let proposal = DurableProposal::decode(&entry.data)?;
            let command = proposal.command();
            originals += 1;
            assert_eq!(command.entity, entity);
            assert_eq!(voter, held.voter);
            assert_eq!((entry.term, entry.index), (held.term, held.index));
            assert_eq!(format!("{:x}", Sha256::digest(&entry.data)), held.digest);
            assert!(entry.context.is_empty());
            assert_eq!(&command.namespace, identity.namespace());
            assert!(matches!(command.kind, CommandKind::CreateQueue { .. }));
            assert!(matches!(
                proposal.authority(),
                DurableProposalAuthority::Unbound
            ));
        }
        assert_eq!(originals, usize::from(voter == held.voter));

        let mut batch = WriteBatch::default();
        for (key, value) in retained_rows(copy.path())? {
            if matches!(key[0], 0..=0x11 | 0xf0 | 0xf1) {
                batch.push_put(key, value);
            }
        }
        match &projection {
            Some(baseline) => assert_eq!(&batch, baseline, "voter {voter} projection differs"),
            None => projection = Some(batch.clone()),
        }
        let mirror = MemoryStore::default();
        mirror.apply(batch)?;
        let replay = CommittedReplay::open(mirror.clone())?;
        assert_eq!(
            (
                replay.last_appended_index()?,
                replay.committed_index()?,
                replay.applied_index()?
            ),
            (0, 0, 0)
        );
        assert!(
            StateMachine::new(mirror)
                .queue_config(identity.namespace(), &entity)?
                .is_none()
        );
        assert!(!log.lines().any(|line| {
            [
                "append_staged",
                "indexed_apply",
                "publish_result",
                "result_sent",
                "forwarded_reply",
            ]
            .into_iter()
            .any(|kind| event(line, kind))
                && log_field(line, "term") == Some(held.term)
                && log_field(line, "index") == Some(held.index)
        }));
        println!(
            "native persistence closed voter={voter} commit={commit} last={last} originals={originals} applied_ordinal=0 queue_absent=true"
        );
    }
    Ok(())
}

#[tokio::test]
async fn native_create_reports_unknown_after_local_persistence_error() -> Result {
    let root = tempfile::Builder::new()
        .prefix("switchyard-native-persistence-")
        .disable_cleanup(true)
        .tempdir()?;
    println!("native persistence fixture {}", root.path().display());
    let cert = write_admin_identity(root.path())?;
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|i| Voter {
            id: VOTERS[i],
            endpoint: endpoints[i * 4],
        }),
    )?;
    let mut nodes = Vec::new();
    let mut faulted = None;
    let observed = async {
        for voter in 1..=3 {
            let node = Process::start_with_default_timers(
                root.path(),
                voter,
                endpoints,
                &voters,
                |command| {
                    // Keep background catalog reads outside the bounded run so
                    // they cannot take the only original credit from the Create.
                    command
                        .args(["--sweep-interval-millis", "300000"])
                        .env(
                            "RUST_LOG",
                            format!("{VOTER_LOG_FILTER},switchyard_native_persistence=debug"),
                        )
                        .env("SWITCHYARD_TEST_NATIVE_PERSISTENCE_PIPE", "1")
                        .stdin(Stdio::piped());
                },
            )?;
            println!(
                "native persistence started voter={voter} pid={}",
                node.child.id()
            );
            nodes.push(node);
        }
        submit_once(&mut nodes, &cert, &mut faulted).await
    }
    .await;
    let joined = join_voters(&mut nodes, faulted).await;
    if let Err(error) = &joined {
        eprintln!("native persistence cleanup failed: {error}");
    }
    let held = observed?;
    verify_closed(&nodes, &joined?, &identity, &held)?;
    if std::env::var_os("SWITCHYARD_RETAIN_LOCAL_SERVER_FIXTURE").is_none() {
        root.close()?;
    }
    println!(
        "native persistence verified voter={} term={} index={} sha256={} persisted_voters=1 staged_voters=0 applied_voters=0",
        held.voter, held.term, held.index, held.digest
    );
    Ok(())
}
