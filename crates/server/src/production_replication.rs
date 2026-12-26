//! Production preflight. No development transport, owner or storage opener.

use std::{
    fs::{self, File},
    io::{ErrorKind, Read},
    net::SocketAddr,
    path::Path,
};

use auth::{ResourceScope, policy_admin::transport::valid_destination_syntax};
use cluster::{
    DeploymentMode,
    consensus::{ConsensusIdentity, Voter, driver::primary::ForwardPlacement},
    transport::{PreparedVoterTls, VoterPlacement, VoterTrust},
};
use domain::NamespaceName;
use protocol_amqp::{ServerIdentity, SharedAccessAuthentication, namespace_from_hostname};
use serde::Deserialize;
use server::{
    StartupError::{self, ProductionReplicationConfiguration as invalid},
    StorageChoice,
};

use super::{
    Arguments, TransportArgument, listen_address, load_amqp_policy, load_tls_identity,
    storage_choice,
};

mod credentials;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Placement {
    cluster: String,
    group: String,
    local: u64,
    startup: Intent,
    voters: Members,
    peer_tls: Option<credentials::Files>,
}

// Decode the entire array as one format. Null, partial and mixed records
// cannot be mistaken for a legacy placement.
#[derive(Deserialize)]
#[serde(untagged)]
enum Members {
    Complete(Box<[Member; 3]>),
    Legacy([LegacyMember; 3]),
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Intent {
    Bootstrap,
    Reopen,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyMember {
    id: u64,
    raft: SocketAddr,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    id: u64,
    raft: SocketAddr,
    forward: SocketAddr,
    server_dns: String,
    principal: String,
}

struct PreparedPeers {
    placement: VoterPlacement,
    forwarding: [SocketAddr; 3],
    credentials: Option<PreparedVoterTls>,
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
            || shape
                .get("peer_tls")
                .is_some_and(|tls| !tls["raft"].is_object() || !tls["forward"].is_object())
            || !shape["voters"]
                .as_array()
                .is_some_and(|members| members.iter().all(serde_json::Value::is_object))
        {
            return Err(malformed);
        }
        // Decode from the original bytes so duplicate fields remain errors.
        serde_json::from_slice(&bytes).map_err(|_| malformed)
    }

    fn prepare(
        self,
        namespace: NamespaceName,
        listen: SocketAddr,
        directory: &Path,
    ) -> Result<(PreparedPeers, Option<credentials::Files>), StartupError> {
        let (voters, complete) = match self.voters {
            Members::Legacy(members) => (
                members.map(|m| Voter {
                    id: m.id,
                    endpoint: m.raft,
                }),
                None,
            ),
            Members::Complete(mut members) => {
                // Keep the whole record together until forwarding is in identity order.
                members.sort_by_key(|m| m.id);
                (
                    members.each_ref().map(|m| Voter {
                        id: m.id,
                        endpoint: m.raft,
                    }),
                    Some(*members),
                )
            }
        };
        let check_peer = |address: SocketAddr| {
            concrete(address)?;
            if address.ip() == listen.ip() && address.port() == listen.port() {
                return Err(invalid(
                    "client address must be separate from peer endpoints",
                ));
            }
            Ok(())
        };
        for voter in &voters {
            check_peer(voter.endpoint)?;
        }
        let identity = ConsensusIdentity::new(self.cluster, self.group, namespace, voters)
            .map_err(|_| invalid("invalid cluster, group, voter IDs or Raft endpoints"))?;
        if !identity.contains(self.local) {
            return Err(invalid("local voter is not in the placement"));
        }
        let Some(members) = complete else {
            if self.peer_tls.is_some() {
                return Err(invalid("peer TLS requires complete voter placement"));
            }
            self.startup.check(directory)?;
            return Err(StartupError::ProductionReplicationUnavailable);
        };
        let forwarding = members.each_ref().map(|m| m.forward);
        for address in forwarding {
            check_peer(address)?;
        }
        ForwardPlacement::validate_tls_endpoints(&identity, forwarding)
            .map_err(|_| invalid("Raft and forwarding endpoints must be distinct"))?;
        let trust = members.map(|m| VoterTrust {
            id: m.id,
            server_dns: m.server_dns,
            principal: m.principal,
        });
        if trust
            .iter()
            .any(|v| !valid_destination_syntax(&v.server_dns, &v.principal))
        {
            return Err(invalid("invalid voter server_dns or principal"));
        }
        let placement = VoterPlacement::new(identity, trust)
            .map_err(|_| invalid("voter DNS names and principals must be unique"))?;
        self.startup.check(directory)?;
        Ok((
            PreparedPeers {
                placement,
                forwarding,
                credentials: None,
            },
            self.peer_tls,
        ))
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

fn client_policy(
    arguments: &Arguments,
) -> Result<(SharedAccessAuthentication, ResourceScope), StartupError> {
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
    Ok((
        SharedAccessAuthentication::new(auth::SharedAccessPolicy::default(), host)?
            .with_jwt_policy(policy),
        root,
    ))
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
    let (tls, amqp_key) = load_tls_identity(
        DeploymentMode::Production,
        arguments.tls_certificate.as_deref(),
        arguments.tls_private_key.as_deref(),
    )?
    .ok_or(StartupError::TlsRequiredInProduction)?;
    let (authentication, root) = client_policy(arguments)?;
    let namespace = namespace_from_hostname(&arguments.namespace)?;
    let placement = Placement::read(path)?;
    let listen = concrete(listen_address(arguments.listen, arguments.transport, true))?;
    let local = placement.local;
    let intent = placement.startup;
    let (mut peers, files) = placement.prepare(namespace, listen, &directory)?;
    if let Some(files) = files {
        peers.credentials = Some(files.prepare(path, &root, &amqp_key, &peers.placement, local)?);
    }
    start(
        peers,
        local,
        intent,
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
    PreparedPeers {
        placement: _placement,
        forwarding: _forwarding,
        credentials: _credentials,
    }: PreparedPeers,
    _local: u64,
    _intent: Intent,
    _directory: &Path,
    _listen: SocketAddr,
    _tls: ServerIdentity,
    _authentication: SharedAccessAuthentication,
) -> Result<(), StartupError> {
    Err(StartupError::ProductionReplicationUnavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preparation_keeps_every_endpoint_and_trust_record_in_voter_order() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("placement.json");
        let directory = temp.path().join("absent");
        for order in [[91, 7, 24], [24, 91, 7], [7, 24, 91]] {
            let voters = order.map(|id| {
                json!({
                    "id":id, "raft":format!("192.0.2.{id}:7000"),
                    "forward":format!("192.0.2.{}:8000", 100-id),
                    "server_dns":format!("node{id}.example"),
                    "principal":format!("spiffe://example/node/{id}")
                })
            });
            let manifest = json!({
                "cluster":"test", "group":"orders", "local":24, "startup":"bootstrap", "voters":voters
            });
            fs::write(&path, manifest.to_string()).unwrap();
            let (peers, _) = Placement::read(&path)
                .unwrap()
                .prepare(
                    namespace_from_hostname("tenant").unwrap(),
                    "127.0.0.1:5671".parse().unwrap(),
                    &directory,
                )
                .unwrap();
            for (index, id) in [7, 24, 91].into_iter().enumerate() {
                let voter = &peers.placement.identity().voters()[index];
                assert_eq!(voter.id, id);
                assert_eq!(voter.endpoint.to_string(), format!("192.0.2.{id}:7000"));
                assert_eq!(
                    peers.forwarding[index].to_string(),
                    format!("192.0.2.{}:8000", 100 - id)
                );
                let trust = peers.placement.voter(id).unwrap();
                assert_eq!(trust.server_dns, format!("node{id}.example"));
                assert_eq!(trust.principal, format!("spiffe://example/node/{id}"));
            }
        }
    }
}
