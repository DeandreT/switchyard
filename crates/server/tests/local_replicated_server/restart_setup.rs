//! Startup and shutdown controls for the explicit retained-store witnesses.

use std::{fs, net::SocketAddr, path::Path, process::Command, time::Duration};

use admin_api::wire::{self, entity_service_client::EntityServiceClient};
use serde_json::Value as Json;
use tokio::time::{Instant, sleep, timeout_at};
use tonic::{Code, transport::Channel};

use super::{Create, Process, Result, WAIT, admin_tls, create, observe_create};
#[cfg(debug_assertions)]
use super::{EndpointLease, voter_placement};

pub(super) fn retain_fixture() -> bool {
    std::env::var_os("SWITCHYARD_RETAIN_LOCAL_SERVER_FIXTURE").is_some()
}

pub(super) fn replica_fixture(prefix: &str) -> std::io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(prefix)
        .disable_cleanup(true)
        .tempdir()
}

pub(super) fn restart_command(command: &mut Command) {
    // Keep timer originals out of the retained-store restart fixtures.
    command.args(["--sweep-interval-millis", "300000"]).env(
        "RUST_LOG",
        "info,switchyard_local_restart=debug,switchyard::local_replication=debug",
    );
}

pub(super) async fn start_restart_group(
    root: &Path,
    endpoints: &[SocketAddr; 12],
    placement: &[Json],
    ingress: usize,
    cert: &str,
    token: &str,
) -> Result<([Process; 3], EntityServiceClient<Channel>)> {
    let mut nodes = Vec::with_capacity(3);
    let deadline = Instant::now() + WAIT;
    let started: Result<_> = async {
        for voter in 1..=3 {
            eprintln!("fresh startup: voter {voter}, waiting for local serving");
            let began = Instant::now();
            nodes.push(Process::start_with(
                root,
                voter,
                endpoints,
                placement,
                restart_command,
            )?);
            // Sockets bind before storage opens. This local serving log,
            // unlike an observed primary, needs no other voter to start.
            timeout_at(
                deadline,
                nodes[voter - 1].wait_log(|line| line.contains("accepting AMQP connections")),
            )
            .await
            .map_err(|error| format!("fresh startup voter {voter}, local serving: {error}"))??;
            eprintln!(
                "fresh startup: voter {voter} serving after {:?}",
                began.elapsed()
            );
        }
        eprintln!("fresh readiness: voter {ingress} authenticated ListEntities");
        timeout_at(deadline, async {
            let mut admin = admin_tls::client(nodes[ingress - 1].admin, cert, "localhost").await?;
            loop {
                match admin
                    .list_entities(admin_tls::request(admin_tls::list(), token))
                    .await
                {
                    Ok(list) if list.get_ref().entities.is_empty() => return Ok(admin),
                    Ok(_) => return Err("fresh catalog unexpectedly contains entities".into()),
                    Err(error) if error.code() == Code::Unavailable => {
                        sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        })
        .await
        .map_err(|error| format!("fresh readiness voter {ingress}, consistent List: {error}"))?
    }
    .await;
    match started {
        Ok(admin) => Ok((
            nodes
                .try_into()
                .map_err(|_| "expected three fresh originals")?,
            admin,
        )),
        Err(error) => {
            finish_failed_restart_group(&mut nodes).await;
            Err(error)
        }
    }
}

pub(super) async fn finish_failed_restart_group(nodes: &mut [Process]) {
    for node in &*nodes {
        if let Err(error) = node.signal() {
            eprintln!("{}: could not signal original: {error}", node.log.display());
        }
    }
    // Keep attempting to join every original even if a sibling could not drain.
    let deadline = Instant::now() + WAIT;
    for node in nodes {
        let result = timeout_at(deadline, node.wait())
            .await
            .unwrap_or_else(|error| Err(error.into()));
        let (status, log) = match result {
            Ok((status, log)) => (status.to_string(), log),
            Err(error) => (
                error.to_string(),
                fs::read_to_string(&node.log).unwrap_or_default(),
            ),
        };
        eprintln!(
            "{}: {status}; retained store if enabled: {}",
            node.log.display(),
            node.store.display(),
        );
        let tail: Vec<_> = log.lines().rev().take(16).collect();
        for line in tail.into_iter().rev() {
            eprintln!("{line}");
        }
    }
}

pub(super) async fn create_restart_queue(
    nodes: &mut [Process; 3],
    voter: usize,
    admin: &mut EntityServiceClient<Channel>,
    token: &str,
    deadline: Instant,
) -> Result<wire::Entity> {
    let began = Instant::now();
    eprintln!("fresh mutation: voter {voter} CreateEntity tenant/orders (once)");
    let attempt = timeout_at(
        deadline,
        observe_create(
            if voter == 2 {
                Create::WrongVoter
            } else {
                Create::Restart
            },
            nodes.each_ref(),
            admin.create_entity(admin_tls::request(create("orders"), token)),
        ),
    )
    .await;
    let elapsed = began.elapsed();
    let result: Result<_> = match attempt {
        Ok(Ok(reply)) => {
            eprintln!("fresh mutation: voter {voter} CreateEntity returned OK after {elapsed:?}");
            Ok(reply.into_inner())
        }
        Ok(Err(status)) => Err(status.into()),
        Err(deadline) => Err(deadline.into()),
    };
    if result.is_err() {
        finish_failed_restart_group(nodes).await;
    }
    result
}

#[cfg(debug_assertions)]
async fn signal_while_replica_open_is_held(
    root: &Path,
    lease: &EndpointLease,
) -> Result<(Process, std::process::ChildStdin, Instant)> {
    super::write_admin_identity(root)?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let mut process = Process::start_with(root, 1, endpoints, &voters, |command| {
        command
            .stdin(std::process::Stdio::piped())
            .env("SWITCHYARD_TEST_HOLD_REPLICA_OPEN", "1");
    })?;
    let hold = process.child.stdin.take().expect("piped fixture gate");
    process
        .wait_log(|line| line.contains("phase=Recovering storage=Unready"))
        .await?;
    process
        .wait_log(|line| line.contains("replica store open held for fixture"))
        .await?;
    let signal_at = Instant::now();
    process.signal()?;
    process
        .wait_log(|line| line.contains("shutting down during replica startup"))
        .await?;
    Ok((process, hold, signal_at))
}

#[cfg(debug_assertions)]
pub(super) async fn released_replica_open() -> Result {
    use storage::{ConsensusBackend, ConsensusFjallStore};

    let mut root = replica_fixture("switchyard-released-replica-open-")?;
    let blank = ConsensusFjallStore::open(root.path().join("store-1"))?;
    assert!(blank.scan_from(b"", b"", 1)?.is_empty());
    drop(blank);
    println!(
        "released startup fixture: {}; closed format-4 store with no authority or logical rows",
        root.path().display()
    );
    let lease = EndpointLease::reserve()?;
    let (mut process, hold, signal_at) =
        signal_while_replica_open_is_held(root.path(), &lease).await?;
    drop(hold);
    let (status, log) = process.wait().await?;
    println!(
        "released startup original: {status} after {:?}\n{log}",
        signal_at.elapsed()
    );
    assert!(status.success(), "{log}");
    assert!(!log.contains("accepting AMQP connections"), "{log}");
    let startup = log.find("shutdown stage finished stage=replica-startup");
    let joined = log.find("local replica and store joined");
    assert!(startup.is_some() && startup < joined, "{log}");
    assert!(joined < log.find("shutdown complete"), "{log}");
    assert!(
        super::retained_rows(&process.store)?
            .iter()
            .any(|(key, _)| key[0] == 0xf2)
    );
    root.disable_cleanup(retain_fixture());
    Ok(())
}

#[cfg(debug_assertions)]
pub(super) async fn held_replica_open() -> Result {
    let mut root = replica_fixture("switchyard-held-replica-open-")?;
    assert!(!root.path().join("store-1").exists());
    println!(
        "held startup fixture: {}; absent store",
        root.path().display()
    );
    let lease = EndpointLease::reserve()?;
    let (mut process, hold, signal_at) =
        signal_while_replica_open_is_held(root.path(), &lease).await?;
    let shutdown_wait = Duration::from_secs(15);
    let (status, log) = timeout_at(signal_at + shutdown_wait, process.wait()).await??;
    drop(hold);
    let elapsed = signal_at.elapsed();
    println!("held startup original: {status} after {elapsed:?}\n{log}");
    assert!(
        (Duration::from_secs(super::SHUTDOWN_SECONDS)..=shutdown_wait).contains(&elapsed),
        "held original exit observed outside the shutdown window: {elapsed:?}\n{log}"
    );
    assert_eq!(
        status.code(),
        Some(i32::from(server::SHUTDOWN_EXPIRED_EXIT_CODE)),
        "{log}"
    );
    assert!(
        log.contains("the shutdown budget expired during the replica-startup stage"),
        "{log}"
    );
    assert!(
        log.lines()
            .any(|line| line.contains("stage=replica-startup")
                && super::log_field(line, "budget_secs") == Some(super::SHUTDOWN_SECONDS)),
        "{log}"
    );
    assert!(!log.contains("accepting AMQP connections"), "{log}");
    assert!(!log.contains("shutdown complete"), "{log}");
    assert!(!process.store.exists(), "{log}");
    root.disable_cleanup(retain_fixture());
    Ok(())
}
