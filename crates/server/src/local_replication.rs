//! Explicit, same-host fixed-group startup. The broker only receives a router.

#[cfg(all(
    feature = "local-partition-test-support",
    target_os = "linux",
    debug_assertions
))]
mod partition;
#[cfg(all(
    feature = "local-partition-test-support",
    target_os = "linux",
    debug_assertions
))]
mod persistence_fixture;

use std::{
    fs::File,
    future::pending,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions,
        application::ApplicationLimits,
        primary::{
            ForwardOwner, ForwardPlacement, PrimaryClock, PrimaryOwner, PrimaryReplica,
            PrimaryRouter,
        },
    },
};
use domain::NamespaceName;
use serde::Deserialize;
use server::{
    Broker, Clock, DEFAULT_MAX_CLOCK_REGRESSION_MILLIS, ShutdownBudget, ShutdownExpired,
    ShutdownStage, StartupError, SystemClock, observability::StorageState,
};
use storage::ConsensusFjallStore;
use tokio::{
    runtime::Handle,
    sync::oneshot,
    task::{JoinError, JoinHandle},
    time::{Instant, sleep},
};
use tracing::{Level, debug, enabled, info};

const MAX_PLACEMENT_BYTES: u64 = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementFile {
    cluster: String,
    group: String,
    local: u64,
    voters: [VoterFile; 3],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VoterFile {
    id: u64,
    raft: SocketAddr,
    forward: SocketAddr,
}

pub(super) struct Configuration {
    local: u64,
    identity: ConsensusIdentity,
    forwarding: ForwardPlacement,
    directory: PathBuf,
    reopen: bool,
}

impl Configuration {
    pub(super) fn load(
        path: &Path,
        voters: u16,
        directory: PathBuf,
        namespace: NamespaceName,
        listen: SocketAddr,
        [admin, operator]: [Option<SocketAddr>; 2],
        reopen: bool,
    ) -> Result<Self, StartupError> {
        if voters != 3 {
            return Err(invalid("requires --voters 3"));
        }
        let listeners = [Some(listen), admin, operator];
        if listeners.into_iter().flatten().any(
            |address| !matches!(address, SocketAddr::V4(address) if address.ip().is_loopback()),
        ) {
            return Err(invalid(
                "client listeners require explicit IPv4 loopback addresses",
            ));
        }
        for (index, address) in listeners.iter().enumerate() {
            if address.is_some_and(|a| a.port() != 0) && listeners[..index].contains(address) {
                return Err(invalid("client listeners must use distinct addresses"));
            }
        }
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| file.take(MAX_PLACEMENT_BYTES + 1).read_to_end(&mut bytes))
            .map_err(invalid)?;
        if bytes.len() as u64 > MAX_PLACEMENT_BYTES {
            return Err(invalid("placement file exceeds 4096 bytes"));
        }
        let mut file: PlacementFile = serde_json::from_slice(&bytes).map_err(invalid)?;
        file.voters.sort_by_key(|voter| voter.id);
        let forwarding = file.voters.each_ref().map(|voter| voter.forward);
        let voters = file.voters.map(|voter| Voter {
            id: voter.id,
            endpoint: voter.raft,
        });
        for address in listeners.into_iter().flatten() {
            if forwarding.contains(&address) || voters.iter().any(|voter| voter.endpoint == address)
            {
                return Err(invalid(
                    "client listeners must be separate from peer endpoints",
                ));
            }
        }
        let identity =
            ConsensusIdentity::new(file.cluster, file.group, namespace, voters).map_err(invalid)?;
        if !identity.contains(file.local) {
            return Err(invalid("local voter is not in the placement"));
        }
        let forwarding = ForwardPlacement::new(identity.clone(), forwarding).map_err(invalid)?;
        Ok(Self {
            local: file.local,
            identity,
            forwarding,
            directory,
            reopen,
        })
    }

    pub(super) async fn start(
        self,
        shutdown_timeout: Duration,
    ) -> Result<(Broker, Running, PrimaryRouter), StartupError> {
        let Self {
            local,
            identity,
            forwarding,
            directory,
            reopen,
        } = self;
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        let fixture = partition::Pipe::open(local, &identity).map_err(invalid)?;
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        let persistence =
            persistence_fixture::control(&identity, reopen, fixture.is_some()).map_err(invalid)?;
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        let controlled = fixture.is_some();
        let listener = forwarding.bind(local).await.map_err(runtime_error)?;
        let samples = Arc::new(AtomicU64::new(0));
        let clock = PrimaryClock::new(|| SystemClock.now(), DEFAULT_MAX_CLOCK_REGRESSION_MILLIS)
            .with_stamp_counter(samples.clone());
        debug!(phase = ?StorageState::Recovering, storage = ?StorageState::Recovering.check(), "replica storage dependency");
        let (primary, replica) = PrimaryOwner::bind(
            identity,
            local,
            DriverOptions::default(),
            ApplicationLimits::default(),
            clock,
            !reopen,
            || {
                #[cfg(debug_assertions)]
                if std::env::var_os("SWITCHYARD_TEST_HOLD_REPLICA_OPEN").is_some() {
                    // Closing the fixture's pipe releases the native open.
                    info!("replica store open held for fixture");
                    let _ = std::io::stdin().read_exact(&mut [0]);
                }
                let open = || {
                    if reopen {
                        ConsensusFjallStore::reopen(directory)
                    } else {
                        ConsensusFjallStore::open(directory)
                    }
                };
                #[cfg(all(
                    feature = "local-partition-test-support",
                    target_os = "linux",
                    debug_assertions
                ))]
                let open = || partition::observe_store_open(controlled, open);
                let store = open()?;
                #[cfg(all(
                    feature = "local-partition-test-support",
                    target_os = "linux",
                    debug_assertions
                ))]
                let store = persistence_fixture::Backend::new(store, persistence);
                Ok(store)
            },
        )
        .await
        .inspect_err(|error| {
            let phase = StorageState::failed_open(error);
            debug!(?phase, storage = ?phase.check(), "replica storage dependency");
        })
        .map_err(runtime_error)?;
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        let fixture = fixture.map(|pipe| {
            eprintln!("partition fixture durable replica initialized");
            let control = primary.network_control();
            control.enable_process_fixture();
            (pipe, control)
        });
        #[cfg(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        ))]
        let forwarded = match &fixture {
            Some((_, control)) => listener.attach_partition(replica.clone(), control.clone()),
            None => listener.attach(replica.clone()),
        };
        #[cfg(not(all(
            feature = "local-partition-test-support",
            target_os = "linux",
            debug_assertions
        )))]
        let forwarded = listener.attach(replica.clone());
        let mut running = Running {
            primary: Some(OwnerTask::spawn(|stop| {
                #[cfg(all(
                    feature = "local-partition-test-support",
                    target_os = "linux",
                    debug_assertions
                ))]
                let observation = replica.clone();
                let run = run_primary(primary, replica, local, samples, stop);
                #[cfg(all(
                    feature = "local-partition-test-support",
                    target_os = "linux",
                    debug_assertions
                ))]
                let run = partition::with_controls(run, fixture, observation);
                run
            })),
            forwarding: None,
        };
        let (forwarding, router) = match forwarded {
            Ok(bound) => bound,
            Err(error) => {
                let budget = ShutdownBudget::new(Instant::now(), shutdown_timeout);
                match running.finish(&budget).await {
                    Ok(result) => result?,
                    Err(expired) => super::abandon_shutdown(expired, shutdown_timeout),
                }
                return Err(runtime_error(error));
            }
        };
        running.forwarding = Some(OwnerTask::spawn(|stop| run_forwarding(forwarding, stop)));
        Ok((
            Broker::spawn_replicated(router.clone(), Handle::current()),
            running,
            router,
        ))
    }
}

fn invalid(error: impl std::fmt::Display) -> StartupError {
    StartupError::LocalReplicationConfiguration(error.to_string())
}

fn runtime_error(error: impl std::fmt::Display) -> StartupError {
    StartupError::Runtime(format!("local replication: {error}"))
}

type OwnerResult = Result<(), StartupError>;

struct OwnerTask {
    stop: oneshot::Sender<()>,
    task: JoinHandle<OwnerResult>,
}

impl OwnerTask {
    fn spawn<F>(run: impl FnOnce(oneshot::Receiver<()>) -> F) -> Self
    where
        F: Future<Output = OwnerResult> + Send + 'static,
    {
        let (stop, requested) = oneshot::channel();
        Self {
            stop,
            task: tokio::spawn(run(requested)),
        }
    }

    async fn stop(self) -> OwnerResult {
        let _ = self.stop.send(());
        self.task.await.map_err(runtime_error)?
    }
}

pub(super) struct Running {
    forwarding: Option<OwnerTask>,
    primary: Option<OwnerTask>,
}

impl Running {
    /// Await only a borrower of each join handle. A server-side accept pump or
    /// signal can win the select without detaching either original owner.
    pub(super) async fn failed(&mut self) -> StartupError {
        let (result, finished) = tokio::select! {
            result = join(&mut self.forwarding) => (result, &mut self.forwarding),
            result = join(&mut self.primary) => (result, &mut self.primary),
        };
        finished.take();
        match result {
            Ok(Err(error)) => error,
            Err(error) => runtime_error(error),
            Ok(Ok(())) => runtime_error("an owner stopped before shutdown was requested"),
        }
    }

    pub(super) async fn finish(
        &mut self,
        budget: &ShutdownBudget,
    ) -> Result<OwnerResult, ShutdownExpired> {
        let forwarding = match self.forwarding.take() {
            Some(task) => budget.stage(ShutdownStage::Forwarding, task.stop()).await?,
            None => Ok(()),
        };
        let primary = match self.primary.take() {
            Some(task) => budget.stage(ShutdownStage::Replica, task.stop()).await?,
            None => Ok(()),
        };
        Ok(forwarding.and(primary))
    }
}

async fn join(task: &mut Option<OwnerTask>) -> Result<OwnerResult, JoinError> {
    match task {
        Some(owner) => (&mut owner.task).await,
        None => pending().await,
    }
}

async fn run_forwarding(mut owner: ForwardOwner, stop: oneshot::Receiver<()>) -> OwnerResult {
    let early = tokio::select! {
        _ = stop => None,
        result = owner.serve() => Some(result),
    };
    let report = owner.finish().await;
    info!(?report, "local forwarding owner joined");
    if report.panicked != 0 {
        return Err(runtime_error("a forwarding exchange panicked"));
    }
    match early {
        Some(Err(error)) => Err(runtime_error(error)),
        Some(Ok(())) => Err(runtime_error("forwarding stopped serving")),
        None => Ok(()),
    }
}

async fn run_primary(
    mut owner: PrimaryOwner,
    replica: PrimaryReplica,
    local: u64,
    samples: Arc<AtomicU64>,
    stop: oneshot::Receiver<()>,
) -> OwnerResult {
    // Ask the same live driver to retire rather than canceling and reentering
    // its transport pump. The owner processes the fence and joins its receipts.
    let (requested, report) = tokio::select! {
        biased;
        outcome = async {
            let mut run = std::pin::pin!(owner.run());
            tokio::select! {
                biased;
                _ = stop => {
                    debug!(local, "local replica retirement requested");
                    replica.retire();
                    (true, run.await)
                }
                report = &mut run => (false, report),
            }
        } => outcome,
        never = observe_primary(&replica, local) => match never {},
    };
    debug!(
        local,
        ?report,
        "local replica driver and peer transport joined"
    );
    let status = replica.driver_status();
    if status.storage_uncertain || replica.status().uncertain {
        debug!(phase = ?StorageState::Uncertain, storage = ?StorageState::Uncertain.check(), "replica storage dependency");
    }
    let result = match owner.error() {
        Some(error) => Err(runtime_error(error)),
        None if !requested || report.panics != 0 || report.listener_errors != 0 => Err(
            runtime_error("replica stopped serving or peer transport failed"),
        ),
        None => Ok(()),
    };
    tokio::task::spawn_blocking(move || drop(owner))
        .await
        .map_err(runtime_error)?;
    info!(
        local,
        term = status.term,
        leader = status.leader_id,
        applied = status.applied,
        clock_samples = samples.load(Ordering::Relaxed),
        ?report,
        "local replica and store joined"
    );
    result
}

// Diagnostic only; requests still wait for quorum through the normal router.
async fn observe_primary(replica: &PrimaryReplica, local: u64) -> std::convert::Infallible {
    let trace = enabled!(Level::DEBUG);
    let trace_apply = enabled!(target: "switchyard_local_restart", Level::DEBUG);
    let mut observed = false;
    let mut prior = None;
    let mut applied = None;
    loop {
        let status = replica.driver_status();
        let epoch = (status.term, status.role, status.leader_id);
        if trace && prior != Some(epoch) {
            debug!(
                local,
                term = status.term,
                role = ?status.role,
                leader = status.leader_id,
                commit = status.observed_commit,
                applied = status.applied,
                "local replica changed leadership"
            );
            prior = Some(epoch);
        }
        if trace_apply && applied != Some(status.applied) {
            debug!(target: "switchyard_local_restart", local, applied = status.applied, "local replicated apply advanced");
            applied = Some(status.applied);
        }
        if !observed && status.leader_id != 0 && status.applied != 0 {
            info!(
                local,
                term = status.term,
                leader = status.leader_id,
                "local replica observed primary"
            );
            if !trace && !trace_apply {
                break;
            }
            observed = true;
        }
        sleep(Duration::from_millis(50)).await;
    }
    pending().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn occupied_forwarding_port_leaves_store_unopened() {
        let reserve = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let raft: [_; 3] = std::array::from_fn(|_| reserve());
        let forward: [_; 3] = std::array::from_fn(|_| reserve());
        let identity = ConsensusIdentity::new(
            "fixture".into(),
            "group".into(),
            NamespaceName::new("development").unwrap(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: raft[i].local_addr().unwrap(),
            }),
        )
        .unwrap();
        let forwarding = ForwardPlacement::new(
            identity.clone(),
            forward.each_ref().map(|s| s.local_addr().unwrap()),
        )
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("must-not-open");
        let config = Configuration {
            local: 1,
            identity,
            forwarding,
            directory: directory.clone(),
            reopen: false,
        };
        drop(raft);
        assert!(config.start(Duration::from_secs(10)).await.is_err());
        assert!(!directory.exists());
        drop(forward);
    }

    #[test]
    fn load_refuses_invalid_placement_voters_and_colliding_listeners() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("must-not-exist");
        let namespace = NamespaceName::new("tenant").unwrap();
        let listen: SocketAddr = "127.0.0.1:45672".parse().unwrap();
        let admin: SocketAddr = "127.0.0.1:45673".parse().unwrap();

        let write_placement = |name: &str, content: &str| {
            let path = root.path().join(name);
            std::fs::write(&path, content).unwrap();
            path
        };

        let valid_json = r#"{
            "cluster": "fixture",
            "group": "orders",
            "local": 1,
            "voters": [
                {"id": 1, "raft": "127.0.0.1:45001", "forward": "127.0.0.1:45002"},
                {"id": 2, "raft": "127.0.0.1:45011", "forward": "127.0.0.1:45012"},
                {"id": 3, "raft": "127.0.0.1:45021", "forward": "127.0.0.1:45022"}
            ]
        }"#;
        let valid_path = write_placement("valid.json", valid_json);
        assert!(
            Configuration::load(
                &valid_path,
                3,
                data_dir.clone(),
                namespace.clone(),
                listen,
                [Some(admin), None],
                false,
            )
            .is_ok()
        );

        // An offline voter's sockets remain reserved even when bind would succeed.
        for operator in [
            listen,
            admin,
            "127.0.0.1:45011".parse().unwrap(),
            "127.0.0.1:45012".parse().unwrap(),
        ] {
            assert!(matches!(
                Configuration::load(
                    &valid_path,
                    3,
                    data_dir.clone(),
                    namespace.clone(),
                    listen,
                    [Some(admin), Some(operator)],
                    false,
                ),
                Err(StartupError::LocalReplicationConfiguration(_))
            ));
        }

        // Wrong voter counts (1, 2, 4, 5) are refused.
        for voters in [0, 1, 2, 4, 5] {
            assert!(matches!(
                Configuration::load(
                    &valid_path,
                    voters,
                    data_dir.clone(),
                    namespace.clone(),
                    listen,
                    [Some(admin), None],
                    false,
                ),
                Err(StartupError::LocalReplicationConfiguration(_))
            ));
        }

        // Missing placement file is refused.
        assert!(matches!(
            Configuration::load(
                &root.path().join("missing.json"),
                3,
                data_dir.clone(),
                namespace.clone(),
                listen,
                [Some(admin), None],
                false,
            ),
            Err(StartupError::LocalReplicationConfiguration(_))
        ));

        // Non-loopback listeners, duplicate client listeners, and peer-port collisions are refused.
        for (bad_listen, bad_admin) in [
            ("0.0.0.0:45672".parse().unwrap(), Some(admin)),
            (listen, Some("0.0.0.0:45673".parse().unwrap())),
            (listen, Some(listen)),
            ("127.0.0.1:45001".parse().unwrap(), Some(admin)),
            (listen, Some("127.0.0.1:45012".parse().unwrap())),
        ] {
            assert!(matches!(
                Configuration::load(
                    &valid_path,
                    3,
                    data_dir.clone(),
                    namespace.clone(),
                    bad_listen,
                    [bad_admin, None],
                    false,
                ),
                Err(StartupError::LocalReplicationConfiguration(_))
            ));
        }

        // Invalid placement contents: fewer than 3 voters, duplicate voter ID,
        // voter ID 0, local absent from placement, unknown field, oversized file.
        let oversized = " ".repeat((MAX_PLACEMENT_BYTES + 1) as usize);
        let invalid_cases = [
            (
                "two-voters.json",
                r#"{"cluster":"fixture","group":"orders","local":1,"voters":[
                    {"id":1,"raft":"127.0.0.1:45001","forward":"127.0.0.1:45002"},
                    {"id":2,"raft":"127.0.0.1:45011","forward":"127.0.0.1:45012"}
                ]}"#,
            ),
            (
                "duplicate-id.json",
                r#"{"cluster":"fixture","group":"orders","local":1,"voters":[
                    {"id":1,"raft":"127.0.0.1:45001","forward":"127.0.0.1:45002"},
                    {"id":1,"raft":"127.0.0.1:45011","forward":"127.0.0.1:45012"},
                    {"id":3,"raft":"127.0.0.1:45021","forward":"127.0.0.1:45022"}
                ]}"#,
            ),
            (
                "zero-id.json",
                r#"{"cluster":"fixture","group":"orders","local":1,"voters":[
                    {"id":0,"raft":"127.0.0.1:45001","forward":"127.0.0.1:45002"},
                    {"id":1,"raft":"127.0.0.1:45011","forward":"127.0.0.1:45012"},
                    {"id":3,"raft":"127.0.0.1:45021","forward":"127.0.0.1:45022"}
                ]}"#,
            ),
            (
                "missing-local.json",
                r#"{"cluster":"fixture","group":"orders","local":9,"voters":[
                    {"id":1,"raft":"127.0.0.1:45001","forward":"127.0.0.1:45002"},
                    {"id":2,"raft":"127.0.0.1:45011","forward":"127.0.0.1:45012"},
                    {"id":3,"raft":"127.0.0.1:45021","forward":"127.0.0.1:45022"}
                ]}"#,
            ),
            (
                "unknown-field.json",
                r#"{"cluster":"fixture","group":"orders","local":1,"extra":true,"voters":[
                    {"id":1,"raft":"127.0.0.1:45001","forward":"127.0.0.1:45002"},
                    {"id":2,"raft":"127.0.0.1:45011","forward":"127.0.0.1:45012"},
                    {"id":3,"raft":"127.0.0.1:45021","forward":"127.0.0.1:45022"}
                ]}"#,
            ),
            ("oversized.json", oversized.as_str()),
        ];
        for (name, body) in invalid_cases {
            let path = write_placement(name, body);
            assert!(
                matches!(
                    Configuration::load(
                        &path,
                        3,
                        data_dir.clone(),
                        namespace.clone(),
                        listen,
                        [Some(admin), None],
                        false,
                    ),
                    Err(StartupError::LocalReplicationConfiguration(_))
                ),
                "{name} must be refused"
            );
        }
        assert!(
            !data_dir.exists(),
            "refused placement validation must never create a store directory"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn replica_uses_only_the_budget_left_after_forwarding() {
        let mut owners = Running {
            forwarding: Some(OwnerTask::spawn(|stop| async move {
                let _ = stop.await;
                sleep(Duration::from_secs(3)).await;
                Ok(())
            })),
            primary: Some(OwnerTask::spawn(|stop| async move {
                let _ = stop.await;
                sleep(Duration::from_secs(2)).await;
                Ok(())
            })),
        };
        let start = Instant::now();
        let budget = ShutdownBudget::new(start, Duration::from_secs(10));
        budget
            .stage(ShutdownStage::Broker, sleep(Duration::from_secs(6)))
            .await
            .unwrap();
        assert!(matches!(
            owners.finish(&budget).await,
            Err(ShutdownExpired {
                stage: ShutdownStage::Replica
            })
        ));
        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }
}
