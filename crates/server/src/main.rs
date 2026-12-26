#![forbid(unsafe_code)]
// Tests can inherit the protected owner through Cargo feature unification.
#![cfg_attr(
    any(test, feature = "protected-broker-test-support"),
    recursion_limit = "256"
)]

use std::{
    fs,
    io::{self, Read, Write},
    net::SocketAddr,
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    process::{self, ExitCode},
    time::Duration,
};

use admin_api::atom::https::{
    Configuration as AtomConfiguration, HttpsListener, Retirement as AtomRetirement,
};
use clap::{Parser, ValueEnum};
use cluster::{ClusterConfig, DeploymentMode};
use protocol_amqp::{
    AmqpListener, AmqpListenerExit, AmqpListenerFailure, AmqpListenerRetirement,
    DEFAULT_ADMISSION_TIMEOUT, ServerIdentity, SharedAccessAuthentication, namespace_from_hostname,
};
#[cfg(debug_assertions)]
use server::TimerWorker;
use server::{
    AdminListenerService, AdminRetirement, AdminTlsConfig, Broker, BrokerHandle,
    DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_SWEEP_INTERVAL, LocalProposer, NodeState,
    SHUTDOWN_EXPIRED_EXIT_CODE, Shutdown, ShutdownBudget, ShutdownExpired, ShutdownStage,
    ShutdownTrigger, StartupError, StorageChoice, SystemClock, TimerThread, serve_all_transports,
    shut_down_all_transports, stop_timer_and_broker,
};
use tokio::time::Instant;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

mod local_replication;
mod production_replication;
#[cfg(feature = "workload-tls")]
mod workload_startup;

#[derive(Debug, Parser)]
#[command(
    name = "switchyard",
    version,
    about = "Azure Service Bus-compatible message broker"
)]
struct Arguments {
    #[arg(long, value_enum, default_value_t = ModeArgument::Development)]
    mode: ModeArgument,

    #[arg(long, value_enum, default_value_t = StorageArgument::Memory)]
    storage: StorageArgument,

    /// Where the durable backend keeps its state. Required with `--storage fjall`.
    #[arg(long)]
    data_dir: Option<PathBuf>,

    #[arg(long, default_value_t = 1)]
    voters: u16,

    /// Private fixed-group loopback placement file for local qualification.
    #[arg(long, hide = true, value_name = "PATH")]
    local_replication: Option<PathBuf>,

    /// Reopen this voter's retained store instead of bootstrapping it.
    #[arg(long, hide = true, requires = "local_replication")]
    local_replication_reopen: bool,

    /// Preflight fixed-three production placement. Serving remains unavailable.
    #[arg(
        long,
        value_name = "PATH",
        requires = "namespace",
        conflicts_with = "local_replication"
    )]
    production_replication: Option<PathBuf>,

    #[arg(long, default_value_t = DEFAULT_SWEEP_INTERVAL.as_millis() as u64)]
    sweep_interval_millis: u64,

    /// AMQP transport exposed by this listener.
    #[arg(long, value_enum, default_value_t = TransportArgument::AmqpTcp)]
    transport: TransportArgument,

    /// Where to accept AMQP connections. Defaults to 443 for WebSockets, 5671
    /// for AMQP/TLS, and 5672 for development plaintext.
    #[arg(long)]
    listen: Option<SocketAddr>,

    /// PEM certificate chain for AMQP over TLS or WebSockets.
    #[arg(long, value_name = "PATH")]
    tls_certificate: Option<PathBuf>,

    /// PEM private key corresponding to --tls-certificate.
    #[arg(long, value_name = "PATH")]
    tls_private_key: Option<PathBuf>,

    /// Name of the namespace-wide shared-access rule.
    #[arg(long)]
    shared_access_key_name: Option<String>,

    /// File containing the shared-access key. The key is never accepted as a
    /// command-line value because process arguments are commonly observable.
    #[arg(long, value_name = "PATH")]
    shared_access_key_file: Option<PathBuf>,

    /// Offline AMQP JWT policy with pinned public keys and locally bound rights.
    /// Requires TLS; independent of the native administration policy.
    #[arg(long, value_name = "PATH")]
    jwt_policy_file: Option<PathBuf>,

    /// Immutable local client-certificate policy for AMQP TLS/WSS (restart to rotate).
    #[cfg(feature = "workload-tls")]
    #[arg(long, value_name = "PATH")]
    amqp_workload_policy_file: Option<PathBuf>,

    /// Most live sockets the listener holds at once, counting TLS, WebSocket
    /// upgrade and AMQP handshakes as well as open connections. At the limit
    /// new peers wait in the OS backlog until a held connection ends.
    /// Unbounded when omitted.
    #[arg(long, value_name = "COUNT")]
    max_connections: Option<NonZeroUsize>,

    /// Seconds an accepted socket has to finish TLS, any WebSocket upgrade,
    /// SASL and AMQP Open, as one budget that is not reset between stages.
    /// A connection still handshaking at the deadline is closed.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = default_admission_timeout_secs()
    )]
    admission_timeout_secs: NonZeroU64,

    /// Seconds the whole shutdown may take after SIGTERM or SIGINT: stopping
    /// admission, draining connections, and joining the timer and owners. A
    /// shutdown that overruns exits with status 3 without waiting further.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = default_shutdown_timeout_secs()
    )]
    shutdown_timeout_secs: NonZeroU64,

    /// The namespace this node serves. A hostname is accepted and its first
    /// label taken, so a deployment can name namespaces in DNS.
    #[arg(long, default_value = "development")]
    namespace: String,

    /// Explicitly enable native EntityService administration on this TLS/h2 address.
    #[arg(long)]
    admin_listen: Option<SocketAddr>,

    /// Enable ordinary local Update and resumable Delete on the native listener.
    #[arg(long, requires = "admin_listen", conflicts_with = "local_replication")]
    admin_entity_lifecycle: bool,

    /// PEM certificate chain for the native administration listener.
    #[arg(long, value_name = "PATH")]
    admin_tls_certificate: Option<PathBuf>,

    /// PEM private key for --admin-tls-certificate (never a command-line secret).
    #[arg(long, value_name = "PATH")]
    admin_tls_private_key: Option<PathBuf>,

    /// Offline JWT policy JSON with pinned public keys and local scope/rights bindings.
    #[arg(long, value_name = "PATH")]
    admin_jwt_policy_file: Option<PathBuf>,

    /// Restricted loopback HTTPS for local replicated readiness and metrics.
    #[arg(long, requires_all = ["local_replication", "operator_tls_certificate", "operator_tls_private_key", "operator_jwt_policy_file"])]
    operator_listen: Option<SocketAddr>,
    #[arg(long, requires = "operator_listen")]
    operator_tls_certificate: Option<PathBuf>,
    #[arg(long, requires = "operator_listen")]
    operator_tls_private_key: Option<PathBuf>,
    #[arg(long, requires = "operator_listen")]
    operator_jwt_policy_file: Option<PathBuf>,

    #[cfg(feature = "workload-tls")]
    #[arg(long, value_name = "PATH")]
    admin_workload_policy_file: Option<PathBuf>,

    /// Opt in to HTTPS/HTTP1 Atom for supported entity definitions.
    #[arg(long)]
    atom_listen: Option<SocketAddr>,
    #[arg(long, value_name = "PATH")]
    atom_tls_certificate: Option<PathBuf>,
    #[arg(long, value_name = "PATH")]
    atom_tls_private_key: Option<PathBuf>,
    #[arg(long, value_name = "PATH")]
    atom_jwt_policy_file: Option<PathBuf>,
    #[cfg(feature = "workload-tls")]
    #[arg(long, value_name = "PATH")]
    atom_workload_policy_file: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ModeArgument {
    Development,
    Production,
}

impl From<ModeArgument> for DeploymentMode {
    fn from(value: ModeArgument) -> Self {
        match value {
            ModeArgument::Development => Self::Development,
            ModeArgument::Production => Self::Production,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum StorageArgument {
    Memory,
    Fjall,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum TransportArgument {
    #[value(name = "amqp-tcp")]
    AmqpTcp,
    #[value(name = "amqp-websockets")]
    AmqpWebSockets,
}

fn storage_choice(arguments: &Arguments) -> Result<StorageChoice, StartupError> {
    match arguments.storage {
        StorageArgument::Memory => Ok(StorageChoice::Memory),
        StorageArgument::Fjall => arguments
            .data_dir
            .clone()
            .map(|directory| StorageChoice::Durable { directory })
            .ok_or(StartupError::MissingDataDirectory),
    }
}

fn load_tls_config(
    mode: DeploymentMode,
    certificate_path: Option<&Path>,
    private_key_path: Option<&Path>,
) -> Result<Option<ServerIdentity>, StartupError> {
    Ok(load_tls_identity(mode, certificate_path, private_key_path)?.map(|(identity, _)| identity))
}

fn load_tls_identity(
    mode: DeploymentMode,
    certificate_path: Option<&Path>,
    private_key_path: Option<&Path>,
) -> Result<Option<(ServerIdentity, Vec<u8>)>, StartupError> {
    let (certificate_path, private_key_path) = match (certificate_path, private_key_path) {
        (None, None) if mode == DeploymentMode::Production => {
            return Err(StartupError::TlsRequiredInProduction);
        }
        (None, None) => return Ok(None),
        (Some(certificate), Some(private_key)) => (certificate, private_key),
        _ => return Err(StartupError::IncompleteTlsConfiguration),
    };

    let certificate = read_tls_file(certificate_path)?;
    let private_key = read_tls_file(private_key_path)?;
    Ok(Some((
        ServerIdentity::new(&certificate, &private_key)?,
        private_key,
    )))
}

fn read_tls_file(path: &Path) -> Result<Vec<u8>, StartupError> {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(64 * 1024 + 1).read_to_end(&mut bytes))
        .map_err(|error| StartupError::ReadTlsCredentials {
            path: path.to_path_buf(),
            detail: error.to_string(),
        })?;
    if bytes.len() > 64 * 1024 {
        return Err(StartupError::Runtime(
            "TLS credential exceeds its bound".into(),
        ));
    }
    Ok(bytes)
}

fn load_admin_config(arguments: &Arguments) -> Result<Option<AdminTlsConfig>, StartupError> {
    #[cfg(feature = "workload-tls")]
    if arguments.admin_workload_policy_file.is_some() {
        return workload_startup::admin(arguments).map(Some);
    }
    let invalid = || {
        StartupError::AdminConfiguration(String::from(
            "requires explicit --admin-listen, --admin-tls-certificate, --admin-tls-private-key and --admin-jwt-policy-file",
        ))
    };
    let paths = match (
        arguments.admin_listen,
        arguments.admin_tls_certificate.as_deref(),
        arguments.admin_tls_private_key.as_deref(),
        arguments.admin_jwt_policy_file.as_deref(),
    ) {
        (None, None, None, None) => return Ok(None),
        (Some(_), Some(cert), Some(key), Some(policy)) => (cert, key, policy),
        _ => return Err(invalid()),
    };
    let identity = ServerIdentity::new(&read_tls_file(paths.0)?, &read_tls_file(paths.1)?)?;
    // Match the offline profile's 64 KiB bound, reading one extra byte so an
    // oversized file is refused by the policy parser rather than truncated.
    let mut json = String::new();
    fs::File::open(paths.2)
        .and_then(|file| file.take(64 * 1024 + 1).read_to_string(&mut json))
        .map_err(|_| {
            StartupError::AdminConfiguration(String::from(
                "could not read native administration JWT policy",
            ))
        })?;
    let policy = auth::JwtPolicy::from_json(&json)
        .map_err(|error| StartupError::AdminConfiguration(error.to_string()))?;
    let host = if arguments.namespace.contains('.') {
        arguments.namespace.to_ascii_lowercase()
    } else {
        format!("{}.servicebus.windows.net", arguments.namespace)
    };
    let root = auth::ResourceScope::namespace(&host)?;
    AdminTlsConfig::from_identity(identity, policy, root).map(Some)
}

fn load_atom_config(arguments: &Arguments) -> Result<Option<AtomConfiguration>, StartupError> {
    #[cfg(feature = "workload-tls")]
    if arguments.atom_workload_policy_file.is_some() {
        return workload_startup::atom(arguments).map(Some);
    }
    let (cert, key, policy) = match (
        arguments.atom_listen,
        arguments.atom_tls_certificate.as_deref(),
        arguments.atom_tls_private_key.as_deref(),
        arguments.atom_jwt_policy_file.as_deref(),
    ) {
        (None, None, None, None) => return Ok(None),
        (Some(_), Some(cert), Some(key), Some(policy)) => (cert, key, policy),
        _ => {
            return Err(StartupError::AtomConfiguration(
                "requires listen, certificate, private-key and policy-file options",
            ));
        }
    };
    let read = |path: &Path, limit: u64| -> Result<Vec<u8>, StartupError> {
        let mut bytes = Vec::new();
        fs::File::open(path)
            .and_then(|file| file.take(limit + 1).read_to_end(&mut bytes))
            .map_err(|_| StartupError::AtomConfiguration("could not read credential file"))?;
        if bytes.len() as u64 > limit {
            return Err(StartupError::AtomConfiguration(
                "credential file exceeds its bound",
            ));
        }
        Ok(bytes)
    };
    let certificate = read(cert, 64 * 1024)?;
    let private_key = read(key, 16 * 1024)?;
    let json = read(policy, 64 * 1024)?;
    let json = std::str::from_utf8(&json)
        .map_err(|_| StartupError::AtomConfiguration("invalid policy file"))?;
    let policy = auth::JwtPolicy::from_json(json)
        .map_err(|_| StartupError::AtomConfiguration("invalid policy file"))?;
    let namespace = namespace_from_hostname(&arguments.namespace)?;
    let host = if arguments.namespace.contains('.') {
        arguments.namespace.to_ascii_lowercase()
    } else {
        format!("{}.servicebus.windows.net", arguments.namespace)
    };
    let root = auth::ResourceScope::namespace(&host)
        .map_err(|_| StartupError::AtomConfiguration("invalid namespace authority"))?;
    AtomConfiguration::new(&certificate, &private_key, policy, namespace, root)
        .map(Some)
        .map_err(|_| StartupError::AtomConfiguration("invalid TLS identity or namespace authority"))
}

fn listen_address(
    configured: Option<SocketAddr>,
    transport: TransportArgument,
    tls: bool,
) -> SocketAddr {
    configured.unwrap_or_else(|| {
        SocketAddr::from((
            [127, 0, 0, 1],
            match (transport, tls) {
                (TransportArgument::AmqpWebSockets, _) => protocol_amqp::AMQP_WEBSOCKET_PORT,
                (TransportArgument::AmqpTcp, true) => protocol_amqp::AMQP_TLS_PORT,
                (TransportArgument::AmqpTcp, false) => 5672,
            },
        ))
    })
}

fn validate_transport_security(
    transport: TransportArgument,
    tls: bool,
) -> Result<(), StartupError> {
    if transport == TransportArgument::AmqpWebSockets && !tls {
        Err(StartupError::WebSocketsRequireTls)
    } else {
        Ok(())
    }
}

fn load_shared_access_authentication(
    mode: DeploymentMode,
    tls: bool,
    namespace: &str,
    key_name: Option<&str>,
    key_path: Option<&Path>,
) -> Result<Option<SharedAccessAuthentication>, StartupError> {
    let (key_name, key_path) = match (key_name, key_path) {
        (None, None) if mode == DeploymentMode::Production => {
            return Err(StartupError::AuthenticationRequiredInProduction);
        }
        (None, None) => return Ok(None),
        (Some(key_name), Some(key_path)) => (key_name, key_path),
        _ => return Err(StartupError::IncompleteSharedAccessPolicy),
    };
    if !tls {
        return Err(StartupError::AuthenticationRequiresTls);
    }

    let key = fs::read_to_string(key_path).map_err(|error| StartupError::ReadSharedAccessKey {
        path: key_path.to_path_buf(),
        detail: error.to_string(),
    })?;
    let key = key.trim_end_matches(['\r', '\n']);
    let host = if namespace.contains('.') {
        namespace.to_ascii_lowercase()
    } else {
        format!("{namespace}.servicebus.windows.net")
    };
    let rule = auth::SharedAccessRule::new(
        key_name,
        auth::ResourceScope::namespace(&host)?,
        auth::SharedAccessKey::new(key)?,
        None,
        auth::PermissionSet::MANAGE,
    )?;
    Ok(Some(SharedAccessAuthentication::new(
        auth::SharedAccessPolicy::new([rule])?,
        host,
    )?))
}

fn load_amqp_authentication(
    arguments: &Arguments,
    mode: DeploymentMode,
    tls: bool,
) -> Result<Option<SharedAccessAuthentication>, StartupError> {
    let Some(path) = arguments.jwt_policy_file.as_deref() else {
        return load_shared_access_authentication(
            mode,
            tls,
            &arguments.namespace,
            arguments.shared_access_key_name.as_deref(),
            arguments.shared_access_key_file.as_deref(),
        );
    };
    if !tls {
        return Err(StartupError::JwtConfiguration("requires a TLS listener"));
    }
    // JWT can be configured without a SAS rule. Explicitly supplied partial SAS
    // configuration still refuses; a JWT policy never hides a broken SAS rule.
    let sas = load_shared_access_authentication(
        DeploymentMode::Development,
        tls,
        &arguments.namespace,
        arguments.shared_access_key_name.as_deref(),
        arguments.shared_access_key_file.as_deref(),
    )?;
    let (policy, _) = load_amqp_policy(path)?;
    let authentication = match sas {
        Some(authentication) => authentication,
        None => {
            let host = if arguments.namespace.contains('.') {
                arguments.namespace.to_ascii_lowercase()
            } else {
                format!("{}.servicebus.windows.net", arguments.namespace)
            };
            SharedAccessAuthentication::new(auth::SharedAccessPolicy::default(), host)?
        }
    };
    Ok(Some(authentication.with_jwt_policy(policy)))
}

fn load_amqp_policy(path: &Path) -> Result<(auth::JwtPolicy, String), StartupError> {
    let mut json = String::new();
    fs::File::open(path)
        .and_then(|file| file.take(64 * 1024 + 1).read_to_string(&mut json))
        .map_err(|_| StartupError::JwtConfiguration("could not read policy file"))?;
    let policy = auth::JwtPolicy::from_json(&json)
        .map_err(|_| StartupError::JwtConfiguration("policy file is invalid"))?;
    Ok((policy, json))
}

#[derive(Debug, PartialEq)]
enum Startup<'a> {
    DevelopmentStandalone,
    DevelopmentReplicated(&'a Path),
    ProductionReplicated(&'a Path),
    ProductionWithoutPlacement,
}

impl Arguments {
    fn startup(&self) -> Result<Startup<'_>, StartupError> {
        match (
            self.mode,
            self.local_replication.as_deref(),
            self.production_replication.as_deref(),
        ) {
            (_, Some(_), Some(_)) | (ModeArgument::Development, _, Some(_)) => {
                Err(StartupError::ProductionReplicationConfiguration(
                    "requires production mode without local replication",
                ))
            }
            (ModeArgument::Development, None, None) => Ok(Startup::DevelopmentStandalone),
            (ModeArgument::Development, Some(path), None) => {
                Ok(Startup::DevelopmentReplicated(path))
            }
            (ModeArgument::Production, Some(_), None) => Err(
                StartupError::LocalReplicationConfiguration("requires development mode".into()),
            ),
            (ModeArgument::Production, None, None) => Ok(Startup::ProductionWithoutPlacement),
            (ModeArgument::Production, None, Some(path)) => Ok(Startup::ProductionReplicated(path)),
        }
    }
}

/// Reports why startup failed in the words the error was written in, rather
/// than in the derived debug form `Termination` would print. A shutdown that
/// finishes within its budget exits successfully.
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("switchyard: {error}");
            ExitCode::FAILURE
        }
    }
}

fn default_admission_timeout_secs() -> NonZeroU64 {
    NonZeroU64::new(DEFAULT_ADMISSION_TIMEOUT.as_secs())
        .expect("the default budget is whole nonzero seconds")
}

fn default_shutdown_timeout_secs() -> NonZeroU64 {
    NonZeroU64::new(DEFAULT_SHUTDOWN_TIMEOUT.as_secs())
        .expect("the default budget is whole nonzero seconds")
}

fn run() -> Result<(), StartupError> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .init();

    let arguments = Arguments::parse();
    let mode = DeploymentMode::from(arguments.mode);
    let startup = arguments.startup()?;
    if let Startup::ProductionReplicated(path) = startup {
        return production_replication::run(&arguments, path);
    }
    let cluster = ClusterConfig {
        mode,
        voters: arguments.voters,
    };
    // Refuse an unsafe or malformed listener before opening a data directory.
    #[cfg(not(feature = "workload-tls"))]
    let tls = load_tls_config(
        mode,
        arguments.tls_certificate.as_deref(),
        arguments.tls_private_key.as_deref(),
    )?;
    #[cfg(feature = "workload-tls")]
    let tls = if arguments.amqp_workload_policy_file.is_some() {
        None
    } else {
        load_tls_config(
            mode,
            arguments.tls_certificate.as_deref(),
            arguments.tls_private_key.as_deref(),
        )?
    };
    #[cfg(not(feature = "workload-tls"))]
    let secure = tls.is_some();
    #[cfg(feature = "workload-tls")]
    let secure = tls.is_some() || arguments.amqp_workload_policy_file.is_some();
    validate_transport_security(arguments.transport, secure)?;
    #[cfg(feature = "workload-tls")]
    let authentication_mode = if arguments.amqp_workload_policy_file.is_some() {
        DeploymentMode::Development
    } else {
        mode
    };
    #[cfg(not(feature = "workload-tls"))]
    let authentication_mode = mode;
    let shared_access_authentication =
        load_amqp_authentication(&arguments, authentication_mode, secure)?;
    let listen = listen_address(arguments.listen, arguments.transport, secure);
    let admin_config = load_admin_config(&arguments)?;
    let atom_config = load_atom_config(&arguments)?;
    let namespace = namespace_from_hostname(&arguments.namespace)?;
    let storage = storage_choice(&arguments)?;
    let operator = arguments
        .operator_listen
        .map(|address| {
            server::observability::operator::Operator::load(
                address,
                &arguments.namespace,
                arguments
                    .operator_tls_certificate
                    .as_deref()
                    .expect("required by clap"),
                arguments
                    .operator_tls_private_key
                    .as_deref()
                    .expect("required by clap"),
                arguments
                    .operator_jwt_policy_file
                    .as_deref()
                    .expect("required by clap"),
            )
            .map_err(|reason| StartupError::LocalReplicationConfiguration(reason.into()))
        })
        .transpose()?;
    let local = if let Startup::DevelopmentReplicated(path) = startup {
        let StorageChoice::Durable { directory } = &storage else {
            return Err(StartupError::LocalReplicationConfiguration(
                "requires --storage fjall and a separate --data-dir per voter".into(),
            ));
        };
        if arguments.transport != TransportArgument::AmqpTcp || arguments.atom_listen.is_some() {
            return Err(StartupError::LocalReplicationConfiguration(
                "this profile exposes only native AMQP TCP and native administration".into(),
            ));
        }
        Some(local_replication::Configuration::load(
            path,
            arguments.voters,
            directory.clone(),
            namespace.clone(),
            listen,
            [arguments.admin_listen, arguments.operator_listen],
            arguments.local_replication_reopen,
        )?)
    } else {
        None
    };
    #[cfg(feature = "workload-tls")]
    let (prepared_amqp, broker_slot) = workload_startup::amqp(
        &arguments,
        namespace.clone(),
        tls,
        shared_access_authentication,
    )?;
    if startup == Startup::ProductionWithoutPlacement {
        cluster.validate()?;
        return Err(match storage {
            StorageChoice::Memory => StartupError::MemoryStorageInProduction,
            StorageChoice::Durable { .. } => StartupError::ReplicationUnavailableInProduction,
        });
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| StartupError::Runtime(error.to_string()))?;
    let standalone = if startup == Startup::DevelopmentStandalone {
        Some(server::open(cluster, storage)?)
    } else {
        None
    };

    info!(
        ?mode,
        voters = arguments.voters,
        storage = ?arguments.storage,
        transport = ?arguments.transport,
        "configuration is valid"
    );
    // Preserve standalone startup custody: a bind failure still tears down
    // the already-started timer and broker within the shutdown budget.
    let mut broker = standalone.map(|state| match (state, arguments.admin_entity_lifecycle) {
        (NodeState::Memory(machine), false) => {
            Broker::spawn(LocalProposer::new(machine, SystemClock))
        }
        (NodeState::Durable(machine), false) => {
            Broker::spawn(LocalProposer::new(machine, SystemClock))
        }
        (NodeState::Memory(machine), true) => Broker::spawn_with_admin_retirement(
            LocalProposer::new(machine, SystemClock),
            namespace.clone(),
        ),
        (NodeState::Durable(machine), true) => Broker::spawn_with_admin_retirement(
            LocalProposer::new(machine, SystemClock),
            namespace.clone(),
        ),
    });
    let sweep_interval = Duration::from_millis(arguments.sweep_interval_millis);
    let mut timer = broker
        .as_ref()
        .map(|owner| spawn_timer(owner.handle(), sweep_interval))
        .transpose()
        .map_err(|error| StartupError::Runtime(error.to_string()))?;
    let mut replication = None;
    let shutdown_timeout = Duration::from_secs(arguments.shutdown_timeout_secs.get());
    let trigger = ShutdownTrigger::default();

    let served = runtime.block_on(async {
        // Registered before any replica or client listener exists, so a signal
        // during startup waits for the original owner rather than killing the
        // process outright.
        let mut signals =
            ProcessSignals::register().map_err(|error| StartupError::Runtime(error.to_string()))?;
        let (handle, observation) = if let Some(config) = local {
            // Validate, open/recover storage, and start the sole immutable
            // replication owner before any client socket binds or listens.
            // Native open can block. Keep its original task and observe
            // signals while it owns the stores and peer sockets.
            let runtime = tokio::runtime::Handle::current();
            let mut startup = tokio::task::spawn_blocking(move || {
                runtime.block_on(config.start(shutdown_timeout))
            });
            let joined = tokio::select! {
                biased;
                Some(signal) = signals.next() => {
                    trigger.request();
                    info!(signal = %signal, "shutting down during replica startup");
                    let budget = ShutdownBudget::new(trigger.started().unwrap_or_else(Instant::now), shutdown_timeout);
                    match budget.stage(ShutdownStage::ReplicaStartup, startup).await {
                        Ok(joined) => joined,
                        Err(expired) => abandon_shutdown(expired, shutdown_timeout),
                    }
                }
                joined = &mut startup => joined,
            };
            let (owner, owners, router) = joined.map_err(|error| StartupError::Runtime(error.to_string()))??;
            let observer = server::observability::Observer::local(router, trigger.clone(), sweep_interval);
            let handle = owner.handle();
            broker = Some(owner);
            replication = Some(owners);
            if trigger.started().is_some() {
                // Signal arrived during replica startup before any client
                // socket bound or timer started. Retire broker and replica
                // under the same budget without binding client listeners.
                let started = trigger.started().unwrap_or_else(Instant::now);
                let budget = ShutdownBudget::new(started, shutdown_timeout);
                if let Err(expired) = stop_timer_and_broker(&budget, &mut timer, &mut broker).await {
                    abandon_shutdown(expired, shutdown_timeout);
                }
                let owners = finish_replication(&budget, &mut replication, shutdown_timeout).await;
                info!(
                    elapsed_millis =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "shutdown complete"
                );
                return owners;
            }
            (handle, Some(observer))
        } else {
            (broker.as_ref().expect("standalone broker was started").handle(), None)
        };
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(|error| StartupError::Listen {
                address: listen.to_string(),
                detail: error.to_string(),
            })?;
        let address = listener.local_addr().unwrap_or(listen);
        // Bind all client sockets only after the owner is ready and before
        // starting any transport's serving tasks. A later bind failure drops
        // earlier sockets, with no detached service.
        let admin_bound = match (arguments.admin_listen, admin_config) {
            (Some(address), Some(config)) => {
                let socket = tokio::net::TcpListener::bind(address).await.map_err(|error| StartupError::Listen { address: address.to_string(), detail: error.to_string() })?;
                Some((socket, config))
            },
            _ => None,
        };
        let atom_bound = match (arguments.atom_listen, atom_config) {
            (Some(address), Some(config)) => {
                let socket = tokio::net::TcpListener::bind(address).await.map_err(|_| StartupError::AtomConfiguration("could not bind listener"))?;
                info!(address = %socket.local_addr().map_err(|error| StartupError::Runtime(error.to_string()))?, "Atom HTTPS listener bound");
                Some((socket, config))
            },
            _ => None,
        };
        #[cfg(feature = "workload-tls")]
        broker_slot
            .set(handle.clone())
            .map_err(|_| StartupError::Runtime("AMQP broker already installed".into()))?;

        // Every configured socket is bound before any serving family starts.
        let mut admin = admin_bound.map(|(socket, config)| AdminListenerService::new(socket, config, handle.clone(), namespace.clone(), Duration::from_secs(arguments.admission_timeout_secs.get())));
        if let Some(service) = &admin { info!(address = %service.local_addr().map_err(|error| StartupError::Runtime(error.to_string()))?, "native administration TLS listener bound; authenticated RPC required for readiness"); }
        let mut atom = atom_bound.map(|(socket, config)| HttpsListener::with_handler(socket, config,
            std::sync::Arc::new(ScopedAtomHandler(
                admin_api::atom::subscription::SubscriptionDefinitions::new(
                    namespace.clone(), handle.clone(), server::classify_admin_error,
                ),
            ))));
        if atom.is_some() { info!("Atom HTTPS boundary bound; ordinary queue, topic and subscription definitions"); }
        if trigger.started().is_none() {
            info!(address = %address, namespace = %namespace, tls = secure, transport = ?arguments.transport, max_connections = ?arguments.max_connections, admission_timeout_secs = arguments.admission_timeout_secs, shutdown_timeout_secs = arguments.shutdown_timeout_secs, "accepting AMQP connections");
        }
        #[cfg(not(feature = "workload-tls"))]
        let mut service = {
        let amqp = AmqpListener::new(handle.clone(), namespace).with_admission_timeout(
            Duration::from_secs(arguments.admission_timeout_secs.get()),
        );
        let amqp = match arguments.max_connections {
            Some(limit) => amqp.with_max_connections(limit),
            None => amqp,
        };
        let amqp = match tls {
            Some(config) => amqp.with_server_identity(config),
            None => amqp,
        };
        let amqp = match shared_access_authentication {
            Some(authentication) => amqp.with_shared_access_authentication(authentication),
            None => amqp,
        };
        match arguments.transport {
            TransportArgument::AmqpTcp => amqp.into_tcp_service(listener),
            TransportArgument::AmqpWebSockets => amqp.into_wss_service(listener),
        }
        };
        #[cfg(feature = "workload-tls")]
        let mut service = prepared_amqp.into_service(listener, arguments.transport);
        let observation = observation.map(|observer| observer.with_listeners(&service, admin.as_ref()));
        let operator = if let Some(config) = operator {
            let view = observation.as_ref().expect("local replication required").view();
            let listener = config.bind(view).await.map_err(|error| StartupError::Runtime(error.to_string()))?;
            info!(address = %listener.address().map_err(|error| StartupError::Runtime(error.to_string()))?, "operator HTTPS bound");
            Some(listener)
        } else { None };
        if let Some(observer) = &observation {
            timer = Some(spawn_timer(observer.timer_handle(handle), sweep_interval)
                .map_err(|error| StartupError::Runtime(error.to_string()))?);
        }
        let timer_retirement = timer.as_ref().map(TimerThread::retirement_handle);
        let (stop_signals, stopped) = tokio::sync::oneshot::channel();
        let signal_task = tokio::spawn({
            let trigger = trigger.clone();
            let retirement = service.retirement_handle();
            let admin_retirement = admin.as_ref().map(AdminListenerService::retirement_handle);
            let atom_retirement = atom.as_ref().map(HttpsListener::retirement_handle);
            let timer_retirement = timer_retirement.clone();
            async move {
                tokio::select! {
                    () = forward_signals(signals, trigger, retirement, admin_retirement, atom_retirement, timer_retirement.as_deref()) => {},
                    _ = stopped => {},
                }
            }
        });

        // All original owners stay here if select cancels another accept
        // borrower. Any terminal transport retires the others immediately.
        let replication_error = if trigger.started().is_some() {
            // A startup signal retired admission before these pumps ever ran.
            None
        } else {
            let serving = serve_all_transports(&mut service, admin.as_mut(), atom.as_mut(), &trigger);
            if let Some(owners) = replication.as_mut() {
                let observer = observation.expect("replicated supervisor");
                tokio::select! {
                    error = async move {
                        match operator {
                            Some(listener) => listener.serve().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        trigger.request();
                        Some(StartupError::Runtime(error.to_string()))
                    }
                    never = observer.run() => match never {},
                    () = serving => None,
                    error = owners.failed() => {
                        trigger.request();
                        Some(error)
                    }
                }
            } else {
                serving.await;
                None
            }
        };
        let started = trigger.started().unwrap_or_else(Instant::now);
        let budget = ShutdownBudget::new(started, shutdown_timeout);
        if let Some(timer) = timer_retirement.as_ref() { timer.signal(); }
        service.retirement_handle().request();
        if let Some(admin) = admin.as_ref() { admin.retirement_handle().request(); }
        if let Some(atom) = atom.as_ref() { atom.retirement_handle().request(); }
        let result = match shut_down_all_transports(&budget, &mut service, admin.as_mut(), atom.as_mut(), &mut timer, &mut broker).await {
            Ok(exit) => {
                let owners = finish_replication(&budget, &mut replication, shutdown_timeout).await;
                info!(
                    elapsed_millis =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "shutdown complete"
                );
                replication_error.map_or(owners, Err).and_then(|()| match exit {
                    Some(AmqpListenerExit::Complete(Err(AmqpListenerFailure::Accept(error)))) => {
                        Err(StartupError::Runtime(error.to_string()))
                    }
                    _ => match admin.as_mut().and_then(AdminListenerService::take_failure) {
                        Some(error) => Err(StartupError::Runtime(error.to_string())),
                        None => match atom.as_mut().and_then(HttpsListener::take_failure) {
                            Some(_) => Err(StartupError::Runtime(String::from("Atom HTTPS transport failed"))),
                            None => Ok(()),
                        },
                    },
                })
            }
            Err(expired) => abandon_shutdown(expired, shutdown_timeout),
        };
        let _ = stop_signals.send(());
        signal_task.await.map_err(|error| StartupError::Runtime(error.to_string()))?;
        result
    });

    // Reached with owners still running only when startup failed inside the
    // runtime; a completed shutdown has joined them all. The
    // signal handlers are still installed, so this teardown gets the same
    // budget rather than an unbounded wait nobody can interrupt.
    if timer.is_some() || broker.is_some() || replication.is_some() {
        let budget = ShutdownBudget::new(
            trigger.started().unwrap_or_else(Instant::now),
            shutdown_timeout,
        );
        let stopped = runtime.block_on(stop_timer_and_broker(&budget, &mut timer, &mut broker));
        if let Err(expired) = stopped {
            if let Err(error) = &served {
                eprintln!("switchyard: {error}");
            }
            abandon_shutdown(expired, shutdown_timeout);
        }
        let owners = runtime.block_on(finish_replication(
            &budget,
            &mut replication,
            shutdown_timeout,
        ));
        if served.is_ok() {
            return owners;
        }
    }
    served
}

struct ScopedAtomHandler<H>(H);

impl<H: admin_api::atom::https::Handler> admin_api::atom::https::Handler for ScopedAtomHandler<H> {
    fn select(
        &self,
        head: &admin_api::atom::https::AuthorizedHead,
    ) -> Result<admin_api::atom::https::BodyMode, admin_api::atom::https::Refusal> {
        self.0.select(head)
    }

    fn handle(
        &self,
        request: admin_api::atom::https::AuthorizedRequest,
    ) -> admin_api::atom::https::HandlerFuture<'_> {
        let control = server::RequestControl::with_deadline(request.head().deadline());
        Box::pin(server::with_request_control(
            control,
            self.0.handle(request),
        ))
    }
}

async fn finish_replication(
    budget: &ShutdownBudget,
    replication: &mut Option<local_replication::Running>,
    shutdown_timeout: Duration,
) -> Result<(), StartupError> {
    if let Some(mut owners) = replication.take() {
        match owners.finish(budget).await {
            Ok(result) => result,
            Err(expired) => abandon_shutdown(expired, shutdown_timeout),
        }
    } else {
        Ok(())
    }
}

/// The variable a debug build reads to hold the timer stage open for that
/// many milliseconds after the timer is told to stop. Tests use it to stall
/// shutdown from outside the process; release builds ignore it.
#[cfg(debug_assertions)]
const STALL_TIMER_VARIABLE: &str = "SWITCHYARD_TEST_STALL_TIMER_MILLIS";

fn spawn_timer(handle: BrokerHandle, interval: Duration) -> io::Result<TimerThread> {
    #[cfg(debug_assertions)]
    if let Some(stall) = std::env::var(STALL_TIMER_VARIABLE)
        .ok()
        .and_then(|millis| millis.parse().ok())
        .map(Duration::from_millis)
    {
        use std::sync::Arc;

        let latch = Arc::new(Shutdown::default());
        let thread = std::thread::Builder::new()
            .name(String::from("switchyard-timer"))
            .spawn({
                let latch = Arc::clone(&latch);
                move || {
                    TimerWorker::new(&handle).run(interval, &latch);
                    std::thread::sleep(stall);
                }
            })?;
        return Ok(TimerThread::new(latch, thread));
    }
    TimerThread::spawn(handle, interval)
}

/// Leaves the remaining stages running and exits at once with the status
/// reserved for an expired shutdown. Nothing is settled on the way out; work
/// the broker never committed was never acknowledged.
fn abandon_shutdown(expired: ShutdownExpired, budget: Duration) -> ! {
    error!(
        stage = %expired.stage,
        budget_secs = budget.as_secs(),
        "shutdown budget expired; exiting without finishing the remaining stages"
    );
    eprintln!("switchyard: {expired}");
    let _ = io::stdout().flush();
    process::exit(i32::from(SHUTDOWN_EXPIRED_EXIT_CODE))
}

/// SIGTERM and SIGINT, the two requests to stop.
#[cfg(unix)]
struct ProcessSignals {
    terminate: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl ProcessSignals {
    fn register() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    async fn next(&mut self) -> Option<&'static str> {
        tokio::select! {
            received = self.terminate.recv() => received.map(|()| "SIGTERM"),
            received = self.interrupt.recv() => received.map(|()| "SIGINT"),
        }
    }
}

/// Ctrl-C, the only request to stop a Windows host delivers. Registered
/// here, before the listener binds, like the Unix signals.
#[cfg(windows)]
struct ProcessSignals {
    ctrl_c: tokio::signal::windows::CtrlC,
}

#[cfg(windows)]
impl ProcessSignals {
    fn register() -> io::Result<Self> {
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    async fn next(&mut self) -> Option<&'static str> {
        self.ctrl_c.recv().await.map(|()| "ctrl-c")
    }
}

/// Starts shutdown on the first signal; later ones join it.
async fn forward_signals(
    mut signals: ProcessSignals,
    trigger: ShutdownTrigger,
    retirement: AmqpListenerRetirement,
    admin_retirement: Option<AdminRetirement>,
    atom_retirement: Option<AtomRetirement>,
    timer: Option<&Shutdown>,
) {
    while let Some(signal) = signals.next().await {
        if trigger.request() {
            if let Some(timer) = timer {
                timer.signal();
            }
            info!(signal = %signal, "shutting down");
            retirement.request();
            if let Some(admin) = admin_retirement.as_ref() {
                admin.request();
            }
            if let Some(atom) = atom_retirement.as_ref() {
                atom.request();
            }
        } else {
            info!(signal = %signal, "shutdown already in progress");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_selects_only_explicit_replication_profiles() {
        let defaults = Arguments::try_parse_from(["switchyard"]).unwrap();
        assert_eq!(defaults.startup().unwrap(), Startup::DevelopmentStandalone);
        let local =
            Arguments::try_parse_from(["switchyard", "--local-replication", "placement"]).unwrap();
        assert_eq!(
            local.startup().unwrap(),
            Startup::DevelopmentReplicated(Path::new("placement"))
        );
        let args = [
            "switchyard",
            "--namespace",
            "tenant",
            "--production-replication",
            "placement",
        ];
        assert!(Arguments::try_parse_from(args).unwrap().startup().is_err());
        let production =
            Arguments::try_parse_from(args.into_iter().chain(["--mode", "production"])).unwrap();
        assert_eq!(
            production.startup().unwrap(),
            Startup::ProductionReplicated(Path::new("placement"))
        );
        assert!(
            Arguments::try_parse_from(args.into_iter().chain(["--local-replication", "local"]))
                .is_err()
        );
        assert!(
            Arguments::try_parse_from([
                "switchyard",
                "--mode",
                "production",
                "--production-replication",
                "placement"
            ])
            .is_err()
        );
    }

    #[test]
    fn operator_is_opt_in_and_requires_the_full_local_profile() {
        assert!(
            Arguments::try_parse_from(["switchyard"])
                .unwrap()
                .operator_listen
                .is_none()
        );
        assert!(
            Arguments::try_parse_from(["switchyard", "--operator-listen", "127.0.0.1:0"]).is_err()
        );
        assert!(
            Arguments::try_parse_from(["switchyard", "--operator-jwt-policy-file", "policy"])
                .is_err()
        );
    }

    #[test]
    fn production_refuses_plaintext_before_startup() {
        assert!(matches!(
            load_tls_config(DeploymentMode::Production, None, None),
            Err(StartupError::TlsRequiredInProduction)
        ));
    }

    #[test]
    fn a_partial_tls_identity_is_refused() {
        assert!(matches!(
            load_tls_config(
                DeploymentMode::Development,
                Some(Path::new("certificate.pem")),
                None
            ),
            Err(StartupError::IncompleteTlsConfiguration)
        ));
    }

    #[test]
    fn listener_defaults_follow_the_transport() {
        assert_eq!(
            listen_address(None, TransportArgument::AmqpTcp, false).port(),
            5672
        );
        assert_eq!(
            listen_address(None, TransportArgument::AmqpTcp, true).port(),
            protocol_amqp::AMQP_TLS_PORT
        );
        assert_eq!(
            listen_address(None, TransportArgument::AmqpWebSockets, true).port(),
            protocol_amqp::AMQP_WEBSOCKET_PORT
        );
    }

    #[test]
    fn the_connection_limit_is_unbounded_unless_a_positive_count_is_given() {
        let parse = |extra: &[&str]| {
            Arguments::try_parse_from(["switchyard"].iter().chain(extra))
                .map(|arguments| arguments.max_connections)
        };
        assert_eq!(parse(&[]).unwrap(), None);
        assert_eq!(
            parse(&["--max-connections", "64"]).unwrap(),
            NonZeroUsize::new(64)
        );
        for invalid in ["0", "-1", "many", ""] {
            assert!(
                parse(&["--max-connections", invalid]).is_err(),
                "{invalid:?} is refused"
            );
        }
    }

    #[test]
    fn the_admission_timeout_defaults_to_sixty_seconds_and_refuses_zero() {
        let parse = |extra: &[&str]| {
            Arguments::try_parse_from(["switchyard"].iter().chain(extra))
                .map(|arguments| arguments.admission_timeout_secs.get())
        };
        assert_eq!(parse(&[]).unwrap(), 60);
        assert_eq!(
            Duration::from_secs(parse(&[]).unwrap()),
            DEFAULT_ADMISSION_TIMEOUT
        );
        assert_eq!(parse(&["--admission-timeout-secs", "5"]).unwrap(), 5);
        for invalid in ["0", "-1", "soon", "1.5", ""] {
            assert!(
                parse(&["--admission-timeout-secs", invalid]).is_err(),
                "{invalid:?} is refused"
            );
        }
    }

    #[test]
    fn the_shutdown_timeout_defaults_to_thirty_seconds_and_refuses_zero() {
        let parse = |extra: &[&str]| {
            Arguments::try_parse_from(["switchyard"].iter().chain(extra))
                .map(|arguments| arguments.shutdown_timeout_secs.get())
        };
        assert_eq!(parse(&[]).unwrap(), 30);
        assert_eq!(
            Duration::from_secs(parse(&[]).unwrap()),
            DEFAULT_SHUTDOWN_TIMEOUT
        );
        assert_eq!(parse(&["--shutdown-timeout-secs", "5"]).unwrap(), 5);
        for invalid in ["0", "-1", "soon", "1.5", ""] {
            assert!(
                parse(&["--shutdown-timeout-secs", invalid]).is_err(),
                "{invalid:?} is refused"
            );
        }
    }

    #[test]
    fn an_expired_shutdown_has_its_own_exit_status() {
        assert_ne!(SHUTDOWN_EXPIRED_EXIT_CODE, 0);
        assert_ne!(
            ExitCode::from(SHUTDOWN_EXPIRED_EXIT_CODE),
            ExitCode::FAILURE,
            "a refused startup and an overrun shutdown are told apart"
        );
    }

    #[test]
    fn websockets_are_never_exposed_without_tls() {
        assert_eq!(
            validate_transport_security(TransportArgument::AmqpWebSockets, false),
            Err(StartupError::WebSocketsRequireTls)
        );
        assert_eq!(
            validate_transport_security(TransportArgument::AmqpWebSockets, true),
            Ok(())
        );
    }

    #[test]
    fn production_requires_authentication_after_tls_is_configured() {
        assert!(matches!(
            load_shared_access_authentication(
                DeploymentMode::Production,
                true,
                "tenant.servicebus.windows.net",
                None,
                None,
            ),
            Err(StartupError::AuthenticationRequiredInProduction)
        ));
    }

    #[test]
    fn authentication_is_never_sent_over_plaintext() {
        assert!(matches!(
            load_shared_access_authentication(
                DeploymentMode::Development,
                false,
                "tenant.servicebus.windows.net",
                Some("rule"),
                Some(Path::new("key")),
            ),
            Err(StartupError::AuthenticationRequiresTls)
        ));
    }

    #[test]
    fn jwt_configuration_requires_tls_before_reading_policy() {
        let arguments =
            Arguments::try_parse_from(["switchyard", "--jwt-policy-file", "missing-policy.json"])
                .unwrap();
        assert!(matches!(
            load_amqp_authentication(&arguments, DeploymentMode::Development, false),
            Err(StartupError::JwtConfiguration("requires a TLS listener"))
        ));
    }

    #[test]
    fn jwt_does_not_hide_incomplete_shared_access_configuration() {
        let arguments = Arguments::try_parse_from([
            "switchyard",
            "--jwt-policy-file",
            "missing-policy.json",
            "--shared-access-key-name",
            "rule",
        ])
        .unwrap();
        assert!(matches!(
            load_amqp_authentication(&arguments, DeploymentMode::Production, true),
            Err(StartupError::IncompleteSharedAccessPolicy)
        ));
    }

    #[test]
    fn invalid_oversized_or_non_utf8_jwt_policy_is_bounded_and_redacted() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("policy.json");
        let arguments =
            Arguments::try_parse_from(["switchyard", "--jwt-policy-file", path.to_str().unwrap()])
                .unwrap();
        for bytes in [
            b"private-fixture-content-not-valid-json".to_vec(),
            vec![b'x'; 64 * 1024 + 2],
            vec![0xff],
        ] {
            fs::write(&path, bytes).unwrap();
            let error = load_amqp_authentication(&arguments, DeploymentMode::Development, true)
                .unwrap_err();
            assert!(matches!(error, StartupError::JwtConfiguration(_)));
            assert!(!error.to_string().contains("private-fixture-content"));
            assert!(!format!("{error:?}").contains("private-fixture-content"));
        }
    }

    #[test]
    fn no_jwt_policy_preserves_the_production_authentication_refusal() {
        let arguments = Arguments::try_parse_from(["switchyard"]).unwrap();
        assert!(matches!(
            load_amqp_authentication(&arguments, DeploymentMode::Production, true),
            Err(StartupError::AuthenticationRequiredInProduction)
        ));
    }
}
