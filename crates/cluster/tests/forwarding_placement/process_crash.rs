//! Post-apply process death of both private forwarding owners.

use std::{
    net::TcpListener,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Stdio,
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::{Child, Command as ChildCommand},
};

use super::*;

const CHILD: &str = "delivery_worker::process_crash::forwarding_crash_child";
const PHASE_ENV: &str = "SWITCHYARD_FORWARDING_CRASH_PHASE";
const ROOT_ENV: &str = "SWITCHYARD_FORWARDING_CRASH_ROOT";
const RECORD: &str = "forwarding_crash_witness ";
const RENDEZVOUS: Duration = Duration::from_secs(90);
const MAX_OUTPUT: u64 = 16 * 1024;

fn spawn_child(root: &Path, phase: &str) -> Child {
    ChildCommand::new(std::env::current_exe().unwrap())
        .args([CHILD, "--exact", "--nocapture", "--test-threads=1"])
        .env(ROOT_ENV, root)
        .env(PHASE_ENV, phase)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn witness(child: &mut Child) -> Result<Value, Box<dyn std::error::Error>> {
    let mut output = BufReader::new(child.stdout.as_mut().unwrap().take(MAX_OUTPUT));
    timeout(RENDEZVOUS, async {
        let mut line = String::new();
        loop {
            line.clear();
            if output.read_line(&mut line).await? == 0 {
                return Err("fixture exited or exceeded the rendezvous output bound".into());
            }
            print!("{line}");
            if let Some(record) = line.trim_end().strip_prefix(RECORD) {
                return Ok(serde_json::from_str(record)?);
            }
        }
    })
    .await?
}

#[tokio::test(flavor = "current_thread")]
async fn delivery_worker_retries_after_process_kill() {
    let fixture = tempfile::Builder::new()
        .prefix("switchyard-forwarding-crash-")
        .tempdir()
        .unwrap();
    let root = fixture.path();
    let sockets: [TcpListener; 6] =
        std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let endpoints: [[SocketAddr; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|i| sockets[group * 3 + i].local_addr().unwrap())
    });
    std::fs::write(
        root.join("endpoints.json"),
        serde_json::to_vec(&endpoints).unwrap(),
    )
    .unwrap();
    drop(sockets);

    let mut original = spawn_child(root, "commit");
    let original_pid = original.id().unwrap();
    let observed = witness(&mut original).await;
    let live = original.try_wait().unwrap().is_none();
    // Target only this Child. Do not ask its owners to retire, release a
    // shutdown gate, or let the test function return.
    if live {
        original.start_kill().unwrap();
    }
    let exited = timeout(WAIT, original.wait()).await.unwrap().unwrap();
    let observed = observed.expect("original forwarding crash rendezvous");
    assert_eq!(observed["phase"], "post_apply_before_source_ack");
    assert_eq!(observed["pid"], original_pid);
    assert_eq!(observed["store_root"], json!(root));
    assert!(live, "fixture was not live at the rendezvous");
    assert_eq!(exited.signal(), Some(9), "{exited}");
    println!(
        "forwarding_crash_exit pid={original_pid} raw_status={} signal=9 reaped=true",
        exited.into_raw()
    );
    std::fs::write(
        root.join("original.json"),
        serde_json::to_vec(&observed).unwrap(),
    )
    .unwrap();

    let mut recovery = spawn_child(root, "recover");
    let recovery_pid = recovery.id().unwrap();
    let observed_recovery = witness(&mut recovery).await;
    if observed_recovery.is_err() && recovery.try_wait().unwrap().is_none() {
        recovery.start_kill().unwrap();
    }
    let exited = timeout(WAIT, recovery.wait()).await.unwrap().unwrap();
    let observed_recovery = observed_recovery.expect("recovered forwarding crash rendezvous");
    assert_eq!(observed_recovery["pid"], recovery_pid);
    assert_eq!(observed_recovery["phase"], "recovered");
    assert_eq!(observed_recovery["original_pid"], original_pid);
    assert_eq!(observed_recovery["store_root"], observed["store_root"]);
    assert_eq!(observed_recovery["receipt"], observed["receipt"]);
    assert!(exited.success(), "{exited}");
    println!(
        "forwarding_recovery_exit pid={recovery_pid} raw_status={} reaped=true",
        exited.into_raw()
    );
}

// The parent invokes this exact libtest in each fresh process.
#[tokio::test(flavor = "current_thread")]
async fn forwarding_crash_child() {
    let Ok(phase) = std::env::var(PHASE_ENV) else {
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
    let endpoints: [[SocketAddr; 3]; 2] =
        serde_json::from_slice(&std::fs::read(root.join("endpoints.json")).unwrap()).unwrap();
    let fresh = phase == "commit";
    assert!(fresh || phase == "recover");
    let mut source = Graph::start(
        StoreDirectory::Process(root.join("source")),
        "crash-source",
        tenant(),
        endpoints[0],
        true,
        fresh,
    )
    .await;
    let mut destination = Graph::start(
        StoreDirectory::Process(root.join("destination")),
        "crash-destination",
        tenant(),
        endpoints[1],
        true,
        fresh,
    )
    .await;
    let leader = if fresh { 0 } else { 1 };
    source.elect(leader).await;
    destination.elect(leader).await;
    let source_router = source.router(3);
    let destination_router = destination.router(3);
    let from = path("from");
    let to = path("to");
    if fresh {
        create_queue(&source_router, &from, false).await;
        create_queue(&destination_router, &to, true).await;
    }
    let route = route(
        &source_router,
        &from,
        &destination_router,
        &to,
        ForwardingDestinationRole::Queue,
    )
    .await;
    let from_authority = route.plan().source().authority();
    let to_authority = route.plan().destination().authority();
    let mut worker = ForwardingDeliveryWorker::new(
        source_router.clone(),
        from_authority.clone(),
        vec![destination_router.clone()],
    )
    .unwrap();
    let message = clean_amqp_message("one-original", b"forward across process death");
    let charge = message.len() as u64;

    if fresh {
        let (sequence, source_charge) = source_commit(
            &source_router,
            &route,
            ForwardingSourceMutation::SendAmqp { bytes: message },
        )
        .await;
        assert_eq!((sequence, source_charge), (SequenceNumber::new(1), charge));
        configure(
            &destination_router,
            to_authority,
            std::slice::from_ref(from_authority.placement()),
            charge,
        )
        .await;
        let source_last = source.leader_last_index(leader);
        // Keep source completion before admission using its real clock fence.
        // Quorum reads are unstamped; the worker gets a genuine FirstCommit
        // receipt and cannot append the acknowledgement while this fence holds.
        source.clocks[leader].now.store(0, Ordering::SeqCst);
        let mut attempts = worker.run_page(deadline()).await.unwrap();
        assert_eq!(attempts.len(), 1);
        let attempt = attempts.pop().unwrap();
        let Attempt::SourceUnconfirmed {
            acknowledgement,
            error:
                PrimaryError::ClockRegression {
                    now: Timestamp::UNIX_EPOCH,
                    ..
                },
        } = attempt.outcome
        else {
            panic!(
                "source completion did not stop before admission: {:?}",
                attempt.outcome
            )
        };
        assert_eq!(attempt.operation, *acknowledgement.operation_id());
        assert_eq!(
            acknowledgement.status(),
            DestinationDeliveryStatus::FirstCommit
        );
        assert_eq!(
            acknowledgement.quota_charge(),
            DestinationQuotaCharge::ChargedOnce { bytes: charge }
        );
        assert_eq!(
            acknowledgement.effect(),
            DestinationCommitEffect::QueueEnqueued { sequence }
        );
        assert_eq!(
            destination.leader_last_index(leader),
            acknowledgement.destination_commit_index()
        );
        assert_eq!(source.leader_last_index(leader), source_last);
        assert_eq!(ready(&destination_router, &to).await, [sequence]);
        assert!(ready(&source_router, &from).await.is_empty());
        let (source_quota, destination_quota) = held_quotas(
            &source_router,
            from_authority,
            &destination_router,
            to_authority,
            charge,
        )
        .await;
        assert_eq!(
            pending_identity(&source_router, from_authority, to_authority, charge).await,
            operation(acknowledgement.operation_id())
        );
        source.wait_for_all_applied(source_last).await;
        destination
            .wait_for_all_applied(acknowledgement.destination_commit_index())
            .await;
        emit(json!({
            "phase": "post_apply_before_source_ack",
            "pid": std::process::id(),
            "store_root": root,
            "source_last": source_last,
            "source_ack_entries": 0,
            "original_sends": 1,
            "source_quota": source_quota,
            "destination_quota": destination_quota,
            "receipt": receipt(&acknowledgement),
            "status": acknowledgement.status(),
            "charge": acknowledgement.quota_charge(),
        }));
        timeout(RENDEZVOUS, std::future::pending::<()>())
            .await
            .expect("parent did not terminate the live fixture");
        drop((source, destination));
    } else {
        let original: Value =
            serde_json::from_slice(&std::fs::read(root.join("original.json")).unwrap()).unwrap();
        let sequence = SequenceNumber::new(1);
        assert_eq!(ready(&destination_router, &to).await, [sequence]);
        assert!(ready(&source_router, &from).await.is_empty());
        let (source_before, destination_before) = held_quotas(
            &source_router,
            from_authority,
            &destination_router,
            to_authority,
            charge,
        )
        .await;
        assert_eq!(source_before, original["source_quota"]);
        assert_eq!(destination_before, original["destination_quota"]);
        assert_eq!(
            pending_identity(&source_router, from_authority, to_authority, charge).await,
            original["receipt"]["operation"]
        );
        let destination_term = destination.replicas[leader].driver_status().term;
        assert!(destination_term > original["receipt"]["term"].as_u64().unwrap());
        let mut attempts = worker.run_page(deadline()).await.unwrap();
        assert_eq!(attempts.len(), 1);
        let attempt = attempts.pop().unwrap();
        let Attempt::Completed {
            acknowledgement,
            released_bytes,
        } = attempt.outcome
        else {
            panic!("recovered worker did not complete: {:?}", attempt.outcome)
        };
        assert_eq!(attempt.operation, *acknowledgement.operation_id());
        assert_eq!(receipt(&acknowledgement), original["receipt"]);
        assert_eq!(
            acknowledgement.status(),
            DestinationDeliveryStatus::DuplicateAlreadyCommitted
        );
        assert_eq!(
            acknowledgement.quota_charge(),
            DestinationQuotaCharge::ZeroDuplicate
        );
        assert_eq!(released_bytes, charge);
        assert!(worker.run_page(deadline()).await.unwrap().is_empty());
        let replayed_ack = DestinationDeliveryOutcome::acknowledged((*acknowledgement).clone());
        let repeated = source_router
            .complete_forwarding_obligation(
                from_authority.clone(),
                sequence,
                &replayed_ack,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            repeated.outcome,
            IndexedApplyOutcome::Refused(BrokerError::ForwardingObligationNotPending { sequence },)
        );
        let settled = source_ledger(&source_router, from_authority).await;
        assert_eq!(
            (
                settled.active_obligations,
                settled.committed_bytes,
                settled.next_obligation_sequence
            ),
            (0, 0, SequenceNumber::new(2))
        );
        let destination_after = destination_quota(&destination_router, to_authority).await;
        assert_eq!(
            (
                destination_after.committed_operations,
                destination_after.committed_bytes,
                destination_after.limit_bytes
            ),
            (1, charge, charge)
        );
        assert_eq!(ready(&destination_router, &to).await, [sequence]);
        let received = destination_router
            .propose_bound(
                to_authority.binding().clone(),
                CommandKind::Receive {
                    mode: domain::ReceiveMode::PeekLock,
                    lock_duration_millis: None,
                    session: None,
                },
                deadline(),
            )
            .await
            .unwrap();
        let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(received))) =
            received.outcome
        else {
            panic!("expected the original destination copy")
        };
        assert_eq!(received.sequence, sequence);
        assert_eq!(received.envelope.unwrap().as_bytes(), message);
        source.finish().await;
        destination.finish().await;
        emit(json!({
            "phase": "recovered",
            "pid": std::process::id(),
            "store_root": root,
            "original_pid": original["pid"],
            "reopened_voters_per_group": 3,
            "destination_current_term": destination_term,
            "receipt": receipt(&acknowledgement),
            "status": acknowledgement.status(),
            "charge": acknowledgement.quota_charge(),
            "released_bytes": released_bytes,
            "source_pending": settled.active_obligations,
            "source_bytes": settled.committed_bytes,
            "destination_effects": destination_after.committed_operations,
            "destination_bytes": destination_after.committed_bytes,
            "repeated_ack": "not_pending",
            "original_send_resubmissions": 0,
        }));
    }
}

async fn held_quotas(
    source: &PrimaryRouter,
    from: &PlacementBoundAuthority,
    destination: &PrimaryRouter,
    to: &PlacementBoundAuthority,
    charge: u64,
) -> (Value, Value) {
    let ledger = source_ledger(source, from).await;
    let quota = destination_quota(destination, to).await;
    assert_eq!(
        (
            ledger.active_obligations,
            ledger.committed_bytes,
            ledger.next_obligation_sequence
        ),
        (1, charge, SequenceNumber::new(2))
    );
    assert_eq!(
        (
            quota.committed_operations,
            quota.committed_bytes,
            quota.limit_bytes
        ),
        (1, charge, charge)
    );
    (
        json!({"pending": ledger.active_obligations, "bytes": ledger.committed_bytes, "next": ledger.next_obligation_sequence}),
        json!({"effects": quota.committed_operations, "bytes": quota.committed_bytes, "limit": quota.limit_bytes}),
    )
}

async fn pending_identity(
    router: &PrimaryRouter,
    source: &PlacementBoundAuthority,
    destination: &PlacementBoundAuthority,
    charge: u64,
) -> Value {
    let result = router
        .read(
            router.namespace(),
            ReadQuery::ForwardingPending {
                source: Box::new(source.clone()),
                after: None,
                limit: 2,
            },
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::ForwardingPending(entries) = result.value else {
        panic!("expected pending page")
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].plan().destination().authority(), destination);
    assert_eq!(entries[0].charged_bytes(), charge);
    operation(entries[0].operation_id())
}

fn authority(authority: &PlacementBoundAuthority) -> Value {
    json!({
        "namespace": authority.namespace(),
        "placement": authority.placement().fingerprint(),
        "owner": authority.owner(),
        "target": authority.target(),
        "kind": format!("{:?}", authority.kind()),
        "generation": authority.generation(),
    })
}

fn operation(id: &domain::ForwardingOperationId) -> Value {
    json!({
        "source": authority(id.source_authority()),
        "sequence": id.obligation_sequence(),
    })
}

fn receipt(ack: &DestinationAcknowledgement) -> Value {
    json!({
        "operation": operation(ack.operation_id()),
        "destination": authority(ack.destination_authority()),
        "term": ack.destination_term(),
        "index": ack.destination_commit_index(),
        "effect": ack.effect(),
    })
}

fn emit(record: Value) {
    use std::io::Write;
    let mut output = std::io::stdout().lock();
    writeln!(output, "\n{RECORD}{record}").unwrap();
    output.flush().unwrap();
}
