//! Native TLS originals against three owned switchyard binaries. Recovery uses
//! the ordinary retained-directory CLI and never reissues an ambiguous create.

use std::{os::unix::process::ExitStatusExt, process::Stdio};

use super::{partition::VoterProcess, *};

const FIXTURE_TIME: Duration = Duration::from_secs(75);

fn spawn(
    root: &Path,
    voter: usize,
    endpoints: &[SocketAddr; 12],
    placement: Option<&[Json]>,
    generation: u32,
) -> Result<VoterProcess> {
    let process = Process::spawn(
        root,
        voter,
        voter,
        endpoints,
        placement,
        generation,
        |command| {
            restart_command(command);
            command
            .stdin(Stdio::piped())
            .env("SWITCHYARD_TEST_RECOVERY_PIPE", "1")
            .env("SWITCHYARD_TRACE_FORWARDING", "1")
            .env(
                "RUST_LOG",
                "info,switchyard_local_restart=debug,switchyard_local_recovery=debug,switchyard::local_replication=debug",
            );
        },
    )?;
    VoterProcess::with_pipe(process, voter, "recovery")
}

async fn admin(node: &VoterProcess, cert: &str) -> Result<EntityServiceClient<Channel>> {
    Ok(admin_tls::client(node.process.admin, cert, "localhost").await?)
}

async fn refusal(admin: &mut EntityServiceClient<Channel>, token: &str) {
    let error = admin
        .create_entity(admin_tls::request(create("explicit-refusal"), token))
        .await
        .expect_err("singleton mutation cannot be admitted");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(error.message(), "entity backend unavailable");
    println!("native pre-admission original: {error}");
}

fn assert_unknown(error: tonic::Status) {
    assert_eq!(error.code(), Code::Internal, "{error}");
    assert_eq!(
        error.message(),
        "mutation may have committed or applied; do not automatically resubmit"
    );
    println!("native ambiguous original: {error}");
}

async fn stop(node: &mut VoterProcess) -> Result {
    node.process.signal()?;
    joined(node).await
}

async fn joined(node: &mut VoterProcess) -> Result {
    let (exit, log) = node.process.wait().await?;
    println!(
        "{}: {exit}; {}",
        node.process.log.display(),
        assert_shutdown(exit, &log)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_originals_fence_persistence_report_ambiguity_and_recover_committed_apply() -> Result
{
    timeout(FIXTURE_TIME, qualify()).await?
}

async fn qualify() -> Result {
    let directory = replica_fixture("switchyard-native-recovery-")?;
    let root = directory.path();
    println!("native recovery fixture: {}", root.display());
    let cert = write_admin_identity(root)?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let (endpoints, placement) = reserve_placement();
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|slot| Voter {
            id: (slot + 1) as u64,
            endpoint: endpoints[slot * 4],
        }),
    )?;

    let mut first = spawn(root, 1, &endpoints, Some(&placement), 0)?;
    first.ready().await?;
    refusal(&mut admin(&first, &cert).await?, &token).await;
    let mut second = spawn(root, 2, &endpoints, Some(&placement), 0)?;
    second.ready().await?;
    let elected = first
        .await_status("fresh first pair elected", |status| {
            status.leader != 0 && status.applied > 0
        })
        .await?;
    let first_leader = usize::try_from(elected.leader)?;
    assert!((1..=2).contains(&first_leader));
    let mut third = spawn(root, 3, &endpoints, Some(&placement), 0)?;
    third.ready().await?;
    let (mut leader, mut follower, mut other) = if first_leader == 1 {
        (first, second, third)
    } else {
        (second, first, third)
    };
    let follower_id = 3 - first_leader;
    let mut direct = admin(&leader, &cert).await?;
    let mut ingress = admin(&follower, &cert).await?;
    let created = direct
        .create_entity(admin_tls::request(create("prefix"), &token))
        .await?
        .into_inner();
    let baseline = leader.set(b'?', 0).await?;
    let index = baseline.commit + 1;
    for node in [&mut follower, &mut other] {
        node.await_status("prefix applied on both followers", |status| {
            status.applied == baseline.applied && status.leader == elected.leader
        })
        .await?;
        let mut argument = [0; 32];
        argument[..8].copy_from_slice(&index.to_be_bytes());
        node.control(b'D', argument).await?;
    }
    leader.set(b'A', 1).await?;
    {
        let original = direct.create_entity(admin_tls::request(create("durable-gated"), &token));
        tokio::pin!(original);
        let held = async {
            let (one, two) = tokio::try_join!(
                follower.await_status("first follower reached append before SyncAll", |status| {
                    status.recovery.as_ref().unwrap().held_index == Some(index)
                }),
                other.await_status("second follower reached append before SyncAll", |status| {
                    status.recovery.as_ref().unwrap().held_index == Some(index)
                })
            )?;
            let owner = leader.set(b'?', 0).await?;
            assert_eq!(
                (owner.term, owner.last, owner.commit, owner.applied),
                (baseline.term, index, baseline.commit, baseline.applied)
            );
            for blocked in [one, two] {
                assert_eq!(
                    (blocked.last, blocked.commit, blocked.applied),
                    (baseline.last, baseline.commit, baseline.applied)
                );
            }
            println!(
                "before durability: owner persisted term={} index={index}; both followers held before SyncAll; commit/apply={}",
                baseline.term, baseline.commit
            );
            Ok::<_, Box<dyn Error>>(())
        };
        tokio::select! {
            biased;
            reply = &mut original => panic!("native original replied before durable majority: {reply:?}"),
            evidence = held => evidence?,
        }
        let releases = async {
            tokio::try_join!(follower.set(b'U', 0), other.set(b'U', 0))?;
            leader
                .await_status(
                    "durable quorum but original apply remains gated",
                    |status| status.commit == index && status.applied == baseline.applied,
                )
                .await?;
            Ok::<_, Box<dyn Error>>(())
        };
        tokio::select! {
            biased;
            reply = &mut original => panic!("native original replied before indexed apply: {reply:?}"),
            evidence = releases => evidence?,
        }
        println!(
            "majority committed original index={index}; still unapplied, native reply pending"
        );
        leader.set(b'A', 0).await?;
        assert_eq!(original.await?.into_inner().path, "durable-gated");
    }
    let (term, acknowledged) = last_create(&mut leader, index).await?;
    assert_eq!((term, acknowledged), (baseline.term, index));

    let forwarded = follower.set(b'?', 0).await?.recovery.unwrap().forwards;
    leader.set(b'L', 0).await?;
    assert_unknown(
        ingress
            .create_entity(admin_tls::request(create("lost-reply"), &token))
            .await
            .expect_err("fixture drops the real applied reply once"),
    );
    let dropped = leader
        .process
        .wait_log(|line| {
            line.contains("fixture drops applied reply")
                && line.contains(&format!("raft_index={}", index + 1))
        })
        .await?;
    assert!(
        dropped.contains("ordinal=3 outcome=QueueCreated"),
        "{dropped}"
    );
    println!("lost indexed reply from primary: {dropped}");
    assert_eq!(
        follower.set(b'?', 0).await?.recovery.unwrap().forwards,
        forwarded + 1
    );
    let observed = ingress
        .get_entity(admin_tls::request(
            wire::GetEntityRequest {
                namespace: NAMESPACE.into(),
                path: "lost-reply".into(),
                ..Default::default()
            },
            &token,
        ))
        .await?
        .into_inner();
    assert_eq!(observed.path, "lost-reply");

    // Drop only the gRPC borrower after observing the actual committed original.
    // The retained native administration task still owns its backend response.
    leader.set(b'A', 1).await?;
    let cancel_at = index + 2;
    {
        let mut caller = admin(&leader, &cert).await?;
        let mut call =
            Box::pin(caller.create_entity(admin_tls::request(create("canceled"), &token)));
        tokio::select! {
            biased;
            reply = &mut call => panic!("original returned before caller cancellation: {reply:?}"),
            evidence = leader.await_status("canceled original durably committed but not applied", |status|
                status.commit == cancel_at && status.applied == cancel_at - 1) => { evidence?; }
        }
        drop(call);
        drop(caller);
    }
    leader
        .process
        .wait_log(|line| line.contains("native caller canceled while original remained owned"))
        .await?;
    leader.set(b'A', 0).await?;
    let canceled = leader
        .process
        .wait_log(|line| {
            line.contains("native original completed after its caller canceled")
                && line.contains("success=true")
        })
        .await?;
    println!("canceled native borrower, retained reply after indexed completion: {canceled}");
    assert_eq!(
        last_create(&mut leader, cancel_at).await?,
        (baseline.term, cancel_at)
    );

    // Keep both survivor applications behind this entry as well. Stop the
    // failed original after its genuine F2/F0 writes, inspect the actual gap,
    // and reopen a fixed majority on exactly those retained stores.
    let fail_at = index + 3;
    for node in [&mut leader, &mut follower, &mut other] {
        node.await_status("cancel original applied by survivors", |status| {
            status.applied == cancel_at
        })
        .await?;
        node.set(b'A', 1).await?;
    }
    leader.set(b'F', 0).await?;
    {
        let original = direct.create_entity(admin_tls::request(create("recovered"), &token));
        tokio::pin!(original);
        let committed = async {
            for node in [&mut leader, &mut follower, &mut other] {
                node.await_status("fault original durably committed without apply", |status| {
                    status.commit == fail_at && status.applied == cancel_at
                })
                .await?;
            }
            Ok::<_, Box<dyn Error>>(())
        };
        tokio::select! {
            biased;
            reply = &mut original => panic!("native original returned before fault boundary: {reply:?}"),
            evidence = committed => evidence?,
        }
        leader.set(b'A', 0).await?;
        assert_unknown(
            original
                .await
                .expect_err("fixture-injected disk failure must never acknowledge success"),
        );
    }
    let (exit, log) = leader.process.wait().await?;
    assert!(!exit.success() && exit.code().is_some(), "{exit}: {log}");
    assert!(
        log.contains("refusing original indexed batch before SyncAll")
            && log.contains("injected pre-indexed SyncAll failure")
            && log.contains("local replica and store joined"),
        "{log}"
    );
    println!(
        "faulted original naturally exited {exit} after fixture-injected indexed write failure; not a clean success or physical failure"
    );
    // This one owned PID deliberately crashes with a persisted but unapplied
    // entry. Reap it before inspecting/reopening; do not claim graceful stop.
    other.process.child.kill()?;
    let (exit, log) = other.process.wait().await?;
    assert_eq!(exit.signal(), Some(9), "{exit}: {log}");
    assert!(!log.contains("shutdown complete"), "{log}");
    println!("voter 3 intentional fixture crash after durable commit, original PID reaped: {exit}");
    stop(&mut follower).await?;

    let faulted_store = retained_raft(&leader.process.store, &identity, first_leader as u64)?;
    let faulted_original = committed_original(&faulted_store, baseline.term, fail_at)?;
    assert_eq!(
        DurableProposal::decode(&faulted_original)?
            .command()
            .entity
            .as_str(),
        "recovered"
    );
    let (before, machine) = persisted(&leader.process.store)?;
    let ordinal = faulted_store.application_ordinal(fail_at)?.unwrap();
    assert_eq!(before.len() as u64, ordinal - 1);
    let journal = Journal::open(machine.store().clone())?;
    assert_eq!(journal.committed_index()?, ordinal);
    assert_eq!(
        journal.read_committed(ordinal, 1)?[0].payload(),
        faulted_original
    );
    assert!(
        machine
            .queue_config(identity.namespace(), &EntityPath::new("recovered")?)?
            .is_none()
    );
    let follower_store = retained_raft(&follower.process.store, &identity, follower_id as u64)?;
    assert_eq!(
        committed_original(&follower_store, baseline.term, fail_at)?,
        faulted_original
    );
    let (_, machine) = persisted(&follower.process.store)?;
    assert!(
        machine
            .queue_config(identity.namespace(), &EntityPath::new("recovered")?)?
            .is_none()
    );
    let crashed_store = retained_raft(&other.process.store, &identity, 3)?;
    assert_eq!(
        committed_original(&crashed_store, baseline.term, fail_at)?,
        faulted_original
    );
    let (_, machine) = persisted(&other.process.store)?;
    assert!(
        machine
            .queue_config(identity.namespace(), &EntityPath::new("recovered")?)?
            .is_none()
    );
    println!(
        "offline pre-restart majority: exact F2 original term={} index={fail_at} committed, faulted leader F0 ordinal={ordinal} committed but F1/domain not applied",
        baseline.term
    );

    follower = spawn(root, follower_id, &endpoints, None, 1)?;
    follower.ready().await?;
    other = spawn(root, 3, &endpoints, None, 1)?;
    other.ready().await?;
    follower
        .await_status(
            "reopened surviving majority applied the original",
            |status| {
                status.term > baseline.term
                    && status.leader != 0
                    && status.commit > fail_at
                    && status.applied == status.commit
            },
        )
        .await?;
    let mut surviving = admin(&follower, &cert).await?;
    let catalog = surviving
        .list_entities(admin_tls::request(admin_tls::list(), &token))
        .await?
        .into_inner()
        .entities;
    assert_eq!(catalog.len(), 5);
    assert!(catalog.contains(&created));
    for name in ["durable-gated", "lost-reply", "canceled", "recovered"] {
        assert!(catalog.iter().any(|entity| entity.path == name), "{name}");
    }
    leader = spawn(root, first_leader, &endpoints, None, 1)?;
    leader.ready().await?;
    let expected = follower.set(b'?', 0).await?.commit;
    for node in [&mut leader, &mut follower, &mut other] {
        node.await_status("all three reopened voters caught up", |status| {
            status.commit == expected && status.last == expected && status.applied == expected
        })
        .await?;
    }
    for node in [&leader, &follower, &other] {
        node.process.signal()?;
    }
    for node in [&mut leader, &mut follower, &mut other] {
        joined(node).await?;
    }

    let mut prior = None;
    for (id, node) in [
        (first_leader, &leader),
        (follower_id, &follower),
        (3, &other),
    ] {
        let raft = retained_raft(&node.process.store, &identity, id as u64)?;
        let (applied, machine) = persisted(&node.process.store)?;
        let prefix = committed_prefix(&raft, expected)?;
        assert_eq!(raft.hard_state()?.commit, expected);
        assert_eq!(raft.last_index()?, expected);
        assert_eq!(
            committed_original(&raft, baseline.term, fail_at)?,
            faulted_original
        );
        assert_eq!(
            applied,
            prefix
                .iter()
                .filter(|entry| !entry.data.is_empty())
                .map(|entry| entry.data.to_vec())
                .collect::<Vec<_>>()
        );
        let mut originals = Vec::new();
        for bytes in &applied {
            let original = DurableProposal::decode(bytes)?;
            assert!(matches!(
                original.command().kind,
                CommandKind::CreateQueue { .. }
            ));
            assert!(matches!(
                original.authority(),
                DurableProposalAuthority::Unbound
            ));
            assert_eq!(&original.command().namespace, identity.namespace());
            originals.push(original.command().entity.as_str().to_owned());
        }
        assert_eq!(
            originals,
            [
                "prefix",
                "durable-gated",
                "lost-reply",
                "canceled",
                "recovered"
            ]
        );
        assert!(
            machine
                .queue_config(identity.namespace(), &EntityPath::new("explicit-refusal")?)?
                .is_none()
        );
        let rows = machine.store().snapshot()?;
        if let Some((prior_prefix, prior_rows)) = &prior {
            assert_eq!(&prefix, prior_prefix);
            assert_eq!(&rows, prior_rows);
        } else {
            prior = Some((prefix, rows));
        }
        println!(
            "native recovery voter {id}: matching retained F2/F0/F1 and domain, commit/applied={expected}, exactly five originals"
        );
    }
    Ok(())
}

async fn last_create(node: &mut VoterProcess, index: u64) -> Result<(u64, u64)> {
    let line = node
        .process
        .wait_log(|line| {
            line.contains("local replicated mutation applied")
                && line.contains("operation=\"create\"")
                && log_field(line, "raft_index") == Some(index)
        })
        .await?;
    println!("native indexed original: {line}");
    assert!(log_field(&line, "application_ordinal").is_some());
    Ok((
        log_field(&line, "term").ok_or("missing original term")?,
        index,
    ))
}
