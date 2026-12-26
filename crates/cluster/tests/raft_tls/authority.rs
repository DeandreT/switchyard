use auth::{
    ResourceScope,
    policy_admin::transport::PreparedForwardClientTls,
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use cluster::{
    consensus::ConsensusIdentity,
    transport::{RAFT_ALPN, RaftTls, VoterPlacement, VoterTrust},
};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use serde_json::json;

use std::time::Duration;
const WAIT: Duration = Duration::from_secs(20);
const DOMAIN: &str = "raft.internal";
const SCOPE: &str = "amqps://tenant.servicebus.windows.net";

pub(super) fn voter(id: u64) -> VoterTrust {
    VoterTrust {
        id,
        server_dns: format!("voter-{id}.{DOMAIN}"),
        principal: format!("spiffe://{DOMAIN}/tenant/voter/{id}"),
    }
}

pub(super) struct Authority(pub(super) Certificate, KeyPair);

impl Authority {
    pub(super) fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().unwrap();
        Self(params.self_signed(&key).unwrap(), key)
    }

    fn leaf(&self, id: u64, dns: Option<String>, expired: bool) -> (String, String) {
        let mut params = CertificateParams::default();
        params
            .subject_alt_names
            .push(SanType::URI(voter(id).principal.try_into().unwrap()));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![if let Some(name) = dns {
            params
                .subject_alt_names
                .push(SanType::DnsName(name.try_into().unwrap()));
            ExtendedKeyUsagePurpose::ServerAuth
        } else {
            ExtendedKeyUsagePurpose::ClientAuth
        }];
        if expired {
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let key = KeyPair::generate().unwrap();
        let leaf = params.signed_by(&key, &self.0, &self.1).unwrap();
        (leaf.pem(), key.serialize_pem())
    }

    pub(super) fn server(&self, id: u64, dns: String, alpn: Vec<Vec<u8>>) -> PreparedWorkloadTls {
        let bindings = [1, 2, 3, 4].map(|id| {
            json!({
                "principal": voter(id).principal, "scope": SCOPE, "permissions": ["send"]
            })
        });
        let config = json!({
            "version": 1, "trust_domain": DOMAIN, "roots_pem": [self.0.pem()],
            "client_auth": "required", "bindings": bindings
        });
        let policy =
            WorkloadPolicy::from_json(&config.to_string(), ResourceScope::parse(SCOPE).unwrap())
                .unwrap();
        let (cert, key) = self.leaf(id, Some(dns), false);
        PreparedWorkloadTls::new(policy, cert.as_bytes(), key.as_bytes(), alpn, WAIT).unwrap()
    }

    pub(super) fn client(
        &self,
        issuer: &Self,
        id: u64,
        expired: bool,
        alpn: Vec<Vec<u8>>,
    ) -> PreparedForwardClientTls {
        let (cert, key) = issuer.leaf(id, None, expired);
        PreparedForwardClientTls::new(
            DOMAIN,
            &[self.0.pem().as_bytes()],
            cert.as_bytes(),
            key.as_bytes(),
            alpn,
            WAIT,
        )
        .unwrap()
    }

    pub(super) fn tls(&self, identity: &ConsensusIdentity, id: u64) -> RaftTls {
        RaftTls::new(
            VoterPlacement::new(identity.clone(), [3, 1, 2].map(voter)).unwrap(),
            self.server(id, voter(id).server_dns, vec![RAFT_ALPN.to_vec()]),
            self.client(self, id, false, vec![RAFT_ALPN.to_vec()]),
        )
        .unwrap()
    }
}
