//! Production preflight. No development transport, owner or storage opener.

use std::{
    fs::{self, File},
    io::{ErrorKind, Read},
    net::SocketAddr,
    path::Path,
};

use auth::ResourceScope;
use cluster::{
    DeploymentMode,
    consensus::{ConsensusIdentity, Voter},
};
use protocol_amqp::{ServerIdentity, SharedAccessAuthentication, namespace_from_hostname};
use serde::Deserialize;
use server::{
    StartupError::{self, ProductionReplicationConfiguration as invalid},
    StorageChoice,
};

use super::{
    Arguments, TransportArgument, listen_address, load_amqp_policy, load_tls_config, storage_choice,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Placement {
    cluster: String,
    group: String,
    local: u64,
    startup: Intent,
    voters: [Member; 3],
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Intent {
    Bootstrap,
    Reopen,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    id: u64,
    raft: SocketAddr,
}

impl Placement {
    fn read(path: &Path) -> Result<Self, StartupError> {
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| file.take(4097).read_to_end(&mut bytes))
            .map_err(|_| invalid("cannot read placement"))?;
        if bytes.len() > 4096 {
            return Err(invalid("placement exceeds 4096 bytes"));
        }
        let malformed = invalid("expected fixed-three placement with bootstrap or reopen intent");
        // Serde also accepts positional arrays for structs and tagged objects
        // for unit variants. Require named fields and a single string intent.
        let shape: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|_| malformed.clone())?;
        if !shape["startup"].is_string()
            || !shape["voters"]
                .as_array()
                .is_some_and(|members| members.iter().all(serde_json::Value::is_object))
        {
            return Err(malformed);
        }
        // Decode from the original bytes so duplicate fields remain errors.
        serde_json::from_slice(&bytes).map_err(|_| malformed)
    }
}

impl Intent {
    // Check only directory shape. The protected owner must still verify the
    // original store and identity under its exclusive custody at open time.
    fn check(&self, directory: &Path) -> Result<(), StartupError> {
        let populated = match directory.symlink_metadata() {
            Ok(metadata) if metadata.is_dir() => fs::read_dir(directory)
                .and_then(|mut entries| entries.next().transpose())
                .map_err(|_| invalid("cannot inspect data directory"))?
                .is_some(),
            Err(error) if error.kind() == ErrorKind::NotFound => false,
            _ => return Err(invalid("cannot inspect data directory")),
        };
        match (self, populated) {
            (Self::Bootstrap, true) => Err(invalid(
                "bootstrap requires an absent or empty data directory",
            )),
            (Self::Reopen, false) => Err(invalid("reopen requires a populated data directory")),
            _ => Ok(()),
        }
    }
}

fn client_policy(arguments: &Arguments) -> Result<SharedAccessAuthentication, StartupError> {
    let path = arguments
        .jwt_policy_file
        .as_deref()
        .ok_or(invalid("requires --jwt-policy-file"))?;
    let mut host = arguments.namespace.to_ascii_lowercase();
    if !host.contains('.') {
        host.push_str(".servicebus.windows.net");
    }
    if host.len() > 253
        || host.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(invalid("invalid namespace authority"));
    }
    let root = ResourceScope::namespace(&host)?;
    let (policy, json) = load_amqp_policy(path)?;
    // JwtPolicy exposes individual bindings by subject. Enumerate subjects
    // from the same validated bytes, using only the policy's parsed scopes.
    #[derive(Deserialize)]
    struct Subjects {
        bindings: Vec<Binding>,
    }
    #[derive(Deserialize)]
    struct Binding {
        subject: String,
    }
    let subjects: Subjects =
        serde_json::from_str(&json).map_err(|_| invalid("invalid bindings"))?;
    if subjects.bindings.iter().any(|binding| {
        policy
            .configured_binding(&binding.subject)
            .is_none_or(|(scope, _)| !root.contains(scope))
    }) {
        return Err(invalid(
            "JWT bindings must belong to the configured namespace",
        ));
    }
    Ok(
        SharedAccessAuthentication::new(auth::SharedAccessPolicy::default(), host)?
            .with_jwt_policy(policy),
    )
}

pub(super) fn run(arguments: &Arguments, path: &Path) -> Result<(), StartupError> {
    if arguments.voters != 3 {
        return Err(invalid("requires --voters 3"));
    }
    let StorageChoice::Durable { directory } = storage_choice(arguments)? else {
        return Err(StartupError::MemoryStorageInProduction);
    };
    if directory.as_os_str().is_empty() {
        return Err(StartupError::MissingDataDirectory);
    }
    if arguments.transport != TransportArgument::AmqpTcp
        || arguments.shared_access_key_name.is_some()
        || arguments.shared_access_key_file.is_some()
        || arguments.admin_listen.is_some()
        || arguments.admin_tls_certificate.is_some()
        || arguments.admin_tls_private_key.is_some()
        || arguments.admin_jwt_policy_file.is_some()
        || arguments.atom_listen.is_some()
        || arguments.atom_tls_certificate.is_some()
        || arguments.atom_tls_private_key.is_some()
        || arguments.atom_jwt_policy_file.is_some()
    {
        return Err(invalid(
            "only AMQP TCP with TLS and scoped JWT is supported",
        ));
    }
    #[cfg(feature = "workload-tls")]
    if arguments.amqp_workload_policy_file.is_some()
        || arguments.admin_workload_policy_file.is_some()
        || arguments.atom_workload_policy_file.is_some()
    {
        return Err(invalid("workload policies are unsupported"));
    }
    let tls = load_tls_config(
        DeploymentMode::Production,
        arguments.tls_certificate.as_deref(),
        arguments.tls_private_key.as_deref(),
    )?
    .ok_or(StartupError::TlsRequiredInProduction)?;
    let authentication = client_policy(arguments)?;
    let namespace = namespace_from_hostname(&arguments.namespace)?;
    let placement = Placement::read(path)?;
    let listen = concrete(listen_address(arguments.listen, arguments.transport, true))?;
    for member in &placement.voters {
        if concrete(member.raft)? == listen {
            return Err(invalid(
                "client address must be separate from peer endpoints",
            ));
        }
    }
    let voters = placement.voters.map(|member| Voter {
        id: member.id,
        endpoint: member.raft,
    });
    let identity = ConsensusIdentity::new(placement.cluster, placement.group, namespace, voters)
        .map_err(|_| invalid("invalid cluster, group, voter IDs or Raft endpoints"))?;
    if !identity.contains(placement.local) {
        return Err(invalid("local voter is not in the placement"));
    }
    placement.startup.check(&directory)?;
    start(
        identity,
        placement.local,
        placement.startup,
        &directory,
        listen,
        tls,
        authentication,
    )
}

fn concrete(address: SocketAddr) -> Result<SocketAddr, StartupError> {
    let ip = address.ip();
    if address.port() == 0
        || ip.is_unspecified()
        || ip.is_multicast()
        || matches!(ip, std::net::IpAddr::V4(v4) if v4.is_broadcast())
        || ip != ip.to_canonical()
    {
        return Err(invalid("requires concrete unicast endpoints"));
    }
    Ok(address)
}

fn start(
    _identity: ConsensusIdentity,
    _local: u64,
    _intent: Intent,
    _directory: &Path,
    _listen: SocketAddr,
    _tls: ServerIdentity,
    _authentication: SharedAccessAuthentication,
) -> Result<(), StartupError> {
    Err(StartupError::ProductionReplicationUnavailable)
}
