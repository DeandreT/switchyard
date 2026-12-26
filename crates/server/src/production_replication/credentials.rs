//! File-only peer inputs. Neither policy is installed on a client listener.
use super::*;
use auth::{
    policy_admin::transport::PreparedForwardClientTls,
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use cluster::transport::{PROTECTED_FORWARD_ALPN, RAFT_ALPN, TransportLimits};
use rustls::pki_types::{PrivateKeyDer, pem::PemObject};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Files {
    raft: Pair,
    forward: Pair,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    server_policy: String,
    server_chain: String,
    server_key: String,
    client_domain: String,
    client_root: String,
    client_chain: String,
    client_key: String,
}

impl Files {
    pub(super) fn prepare(
        self,
        manifest: &Path,
        namespace: &ResourceScope,
        amqp_key: &[u8],
        placement: &VoterPlacement,
        local: u64,
    ) -> Result<PreparedVoterTls, StartupError> {
        // Keep library diagnostics (including TLS traces) out of operator output.
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            let directory = manifest.parent()?;
            let excluded = public_key(amqp_key)?;
            let raft = self.raft.load(directory, namespace, &excluded, RAFT_ALPN)?;
            let forward =
                self.forward
                    .load(directory, namespace, &excluded, PROTECTED_FORWARD_ALPN)?;
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .ok()?
                .block_on(PreparedVoterTls::prepare(placement, local, raft, forward))
                .ok()
        })
        .ok_or(invalid("invalid local peer TLS credentials"))
    }
}

impl Pair {
    fn load(
        self,
        directory: &Path,
        namespace: &ResourceScope,
        excluded: &[u8],
        protocol: &[u8],
    ) -> Option<(PreparedWorkloadTls, PreparedForwardClientTls)> {
        let read = |name: &str, limit: u64| {
            if name.is_empty()
                || name.len() > 128
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
            {
                return None;
            }
            let path = directory.join(name);
            if !path.symlink_metadata().ok()?.is_file() {
                return None;
            }
            let mut bytes = Vec::new();
            File::open(path)
                .ok()?
                .take(limit + 1)
                .read_to_end(&mut bytes)
                .ok()?;
            (bytes.len() as u64 <= limit).then_some(bytes)
        };
        let policy = String::from_utf8(read(&self.server_policy, 256 * 1024)?).ok()?;
        let parsed = WorkloadPolicy::from_json(&policy, namespace.clone()).ok()?;
        // Require an explicit choice even though WorkloadPolicy defaults to required.
        if serde_json::from_str::<serde_json::Value>(&policy).ok()?["client_auth"] != "required" {
            return None;
        }
        let server_key = read(&self.server_key, 32 * 1024)?;
        let client_key = read(&self.client_key, 32 * 1024)?;
        if public_key(&server_key)? == excluded || public_key(&client_key)? == excluded {
            return None;
        }
        let timeout = TransportLimits::default().io_timeout;
        let server = PreparedWorkloadTls::new(
            parsed,
            &read(&self.server_chain, 64 * 1024)?,
            &server_key,
            vec![protocol.to_vec()],
            timeout,
        )
        .ok()?;
        let domain = String::from_utf8(read(&self.client_domain, 255)?).ok()?;
        let client = PreparedForwardClientTls::new(
            domain.trim_end_matches(['\r', '\n']),
            &[&read(&self.client_root, 64 * 1024)?],
            &read(&self.client_chain, 64 * 1024)?,
            &client_key,
            vec![protocol.to_vec()],
            timeout,
        )
        .ok()?;
        Some((server, client))
    }
}

// Compare the loaded keys, so copying or re-encoding the AMQP key cannot
// turn it into independent peer material.
fn public_key(pem: &[u8]) -> Option<Vec<u8>> {
    let key = PrivateKeyDer::from_pem_slice(pem).ok()?;
    let signer = rustls::crypto::ring::sign::any_supported_type(&key).ok()?;
    Some(signer.public_key()?.as_ref().to_vec())
}
