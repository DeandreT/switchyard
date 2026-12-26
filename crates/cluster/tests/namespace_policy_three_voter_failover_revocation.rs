//! Behavioral proof #3 for issue #534:
//! `namespace_policy_three_voter_failover_revocation`
//!
//! Spawns a REAL three-process private quorum (`std::env::current_exe()`), each
//! owning its own persistent Fjall store (`ConsensusFjallStore`), its own
//! `PrimaryOwner::bind_managed`, and its own mutual-TLS `ManagedForwardOwner`
//! bound to an ephemeral CA and distinct per-voter SPIFFE identities.
//!
//! Proves:
//! - Unauthenticated `SWLOCAL1` loopback forwarding (`ForwardOwner`) strictly
//!   refuses managed policy mutations, authorized reads/mutations, and
//!   `ReadQuery::NamespacePolicy`;
//! - Actual follower-to-owner mTLS forwarding rejects:
//!   (a) a peer with no client certificate,
//!   (b) a valid mTLS peer whose cert belongs to another voter ID, and
//!   (c) a valid mTLS voter sending absent/empty actor evidence —
//!   incrementing rejection counters with zero business/policy side effects;
//! - Live retained actor at Follower 2 operates before revocation, then across
//!   steward revocation AND actual Raft leader failover to Voter 3 in a higher
//!   term, Follower 2's forwarding to the new primary denies the revoked
//!   retained actor (`BindingEpochMismatch`) while unaffected `bob` succeeds
//!   and unrelated namespaces fail with `WrongNamespace`;
//! - Lost post-admission reply (`lose_next_mutation_reply()`) surfaces
//!   `PrimaryError::Unknown` with ZERO transparent retry (forwards count +1),
//!   and subsequent authoritative `GetPolicy` readback confirms commit;
//! - Stopping 2 voters leaves Voter 2 in a 1-of-3 minority where reads and
//!   mutations fail closed with `PrimaryError::Unavailable`;
//! - Reopening all 3 persistent Fjall stores from disk confirms byte-identical
//!   `0x17` policy state, passing `validate_complete_state_with_namespace_policy`,
//!   failing closed under ordinary unmanaged `validate_complete_state`, and
//!   zero persisted JWT/private-key material.

#[path = "namespace_policy_three_voter_failover_revocation/proof.rs"]
mod proof;

use std::{
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use auth::{
    JwtPolicy, ResourceScope,
    policy_admin::{
        BindingEpoch, BindingId, CanonicalGrant, NamespacePolicyRecord, OperationalRole,
        PolicyAdminError, PolicyRevision, StewardCommand, VerifyProfile, VerifyProfileId,
        transport::PreparedForwardClientTls,
    },
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use cluster::consensus::{
    ConsensusIdentity, Voter,
    driver::{
        DriverOptions, Role,
        application::{
            ApplicationLimits, AuthorizedMutationOutcome, ManagedPolicyProfile,
            PolicyMutationOutcome,
        },
        primary::{
            ForwardPlacement, MANAGED_FORWARD_ALPN, ManagedForwardListener, ManagedForwardOwner,
            ManagedForwardPlacement, ManagedForwardTls, PrimaryClock, PrimaryError, PrimaryOwner,
            ReadQuery, ReadValue, managed_forward_hello_bytes,
        },
    },
};
use domain::{
    CommandKind, CommandOutcome, EntityPath, IndexedApplyOutcome, NamespaceName, QueueConfig,
    Timestamp, keys,
    snapshot_validation::{
        SnapshotCatalogError, SnapshotCompleteStateError, SnapshotStateError,
        validate_complete_state, validate_complete_state_with_namespace_policy,
    },
};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use storage::{ConsensusBackend, ConsensusFjallStore};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{Instant, sleep, timeout},
};
use tokio_rustls::TlsConnector;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const CONTROL_BYTES: usize = 8192;
const TRUST_DOMAIN: &str = "switchyard.internal";
const ROOT: &str = "amqps://tenant.servicebus.windows.net";
const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
const ISSUER: &str = "https://issuer.example/";
const AUDIENCE: &str = "urn:switchyard:tenant";

// Public jsonwebtoken v11.1.0 RSA PKCS1 test-only key material.
const MODULUS: &str = "yRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4l4sggh5_CYYi_cvI-SXVT9kPWSKXxJXBXd_4LkvcPuUakBoAkfh-eiFVMh2VrUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG_AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi-yUod-j8MtvIj812dkS4QMiRVN_by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQ";
const PRIVATE_DER: &str = concat!(
    "MIIEpAIBAAKCAQEAyRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTL",
    "UTv4l4sggh5/CYYi/cvI+SXVT9kPWSKXxJXBXd/4LkvcPuUakBoAkfh+eiFVMh2V",
    "rUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8H",
    "oGfG/AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBI",
    "Mc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi+yUod+j8MtvIj812dkS4QMiRVN/",
    "by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQIDAQABAoIBAHREk0I0O9DvECKd",
    "WUpAmF3mY7oY9PNQiu44Yaf+AoSuyRpRUGTMIgc3u3eivOE8ALX0BmYUO5JtuRNZ",
    "Dpvt4SAwqCnVUinIf6C+eH/wSurCpapSM0BAHp4aOA7igptyOMgMPYBHNA1e9A7j",
    "E0dCxKWMl3DSWNyjQTk4zeRGEAEfbNjHrq6YCtjHSZSLmWiG80hnfnYos9hOr5Jn",
    "LnyS7ZmFE/5P3XVrxLc/tQ5zum0R4cbrgzHiQP5RgfxGJaEi7XcgherCCOgurJSS",
    "bYH29Gz8u5fFbS+Yg8s+OiCss3cs1rSgJ9/eHZuzGEdUZVARH6hVMjSuwvqVTFaE",
    "8AgtleECgYEA+uLMn4kNqHlJS2A5uAnCkj90ZxEtNm3E8hAxUrhssktY5XSOAPBl",
    "xyf5RuRGIImGtUVIr4HuJSa5TX48n3Vdt9MYCprO/iYl6moNRSPt5qowIIOJmIjY",
    "2mqPDfDt/zw+fcDD3lmCJrFlzcnh0uea1CohxEbQnL3cypeLt+WbU6kCgYEAzSp1",
    "9m1ajieFkqgoB0YTpt/OroDx38vvI5unInJlEeOjQ+oIAQdN2wpxBvTrRorMU6P0",
    "7mFUbt1j+Co6CbNiw+X8HcCaqYLR5clbJOOWNR36PuzOpQLkfK8woupBxzW9B8gZ",
    "mY8rB1mbJ+/WTPrEJy6YGmIEBkWylQ2VpW8O4O0CgYEApdbvvfFBlwD9YxbrcGz7",
    "MeNCFbMz+MucqQntIKoKJ91ImPxvtc0y6e/Rhnv0oyNlaUOwJVu0yNgNG117w0g4",
    "t/+Q38mvVC5xV7/cn7x9UMFk6MkqVir3dYGEqIl/OP1grY2Tq9HtB5iyG9L8NIam",
    "QOLMyUqqMUILxdthHyFmiGkCgYEAn9+PjpjGMPHxL0gj8Q8VbzsFtou6b1deIRRA",
    "2CHmSltltR1gYVTMwXxQeUhPMmgkMqUXzs4/WijgpthY44hK1TaZEKIuoxrS70nJ",
    "4WQLf5a9k1065fDsFZD6yGjdGxvwEmlGMZgTwqV7t1I4X0Ilqhav5hcs5apYL7gn",
    "PYPeRz0CgYALHCj/Ji8XSsDoF/MhVhnGdIs2P99NNdmo3R2Pv0CuZbDKMU559LJH",
    "UvrKS8WkuWRDuKrz1W/EQKApFjDGpdqToZqriUFQzwy7mR3ayIiogzNtHcvbDHx8",
    "oFnGY0OFksX/ye0/XGpy2SFxYRwGU98HPYeBvAQQrVjdkzfy7BmXQQ==",
);

fn now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(8)
}

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn sign_jwt(subject: &str, iat: u64, exp: u64) -> String {
    let header = json!({"alg": "RS256", "kid": "key-1", "typ": "switchyard+jwt"});
    let claims = json!({
        "iss": ISSUER,
        "sub": subject,
        "aud": AUDIENCE,
        "iat": iat,
        "exp": exp,
        "roles": ["manage"],
        "scope": "send listen manage"
    });
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let key = RsaKeyPair::from_der(&STANDARD.decode(PRIVATE_DER).unwrap()).unwrap();
    let mut signature = vec![0; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        input.as_bytes(),
        &mut signature,
    )
    .unwrap();
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
}

fn build_verify_profile() -> VerifyProfile {
    let config = json!({
        "version": 1,
        "issuer": ISSUER,
        "audience": AUDIENCE,
        "keys": [{
            "kid": "key-1",
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "n": MODULUS,
            "e": "AQAB"
        }],
        "bindings": [
            {"subject": "steward", "scope": ROOT, "permissions": ["send", "listen", "manage"]},
            {"subject": "admin", "scope": ROOT, "permissions": ["send", "listen", "manage"]},
            {"subject": "alice", "scope": ROOT, "permissions": ["send", "listen"]},
            {"subject": "bob", "scope": ROOT, "permissions": ["send", "listen"]}
        ]
    });
    let jwt_policy = JwtPolicy::from_json(&config.to_string()).unwrap();
    VerifyProfile::new(
        VerifyProfileId::new("offline-jwt-v1").unwrap(),
        jwt_policy,
        ResourceScope::parse(ROOT).unwrap(),
    )
    .unwrap()
}

#[derive(Clone, Serialize, Deserialize)]
struct VoterCerts {
    principal: String,
    dns_name: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Config {
    root: PathBuf,
    raft: [SocketAddr; 3],
    forward: [SocketAddr; 3],
    ca_cert_pem: String,
    ca_cert_der: Vec<u8>,
    voters: [VoterCerts; 3],
    base_sec: u64,
}

impl Config {
    fn identity(&self) -> ConsensusIdentity {
        ConsensusIdentity::new(
            "managed-failover-cluster".into(),
            "managed-group-1".into(),
            namespace(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: self.raft[i],
            }),
        )
        .unwrap()
    }

    fn forward_placement(&self) -> ManagedForwardPlacement {
        ManagedForwardPlacement::new(
            self.identity(),
            self.forward,
            std::array::from_fn(|i| self.voters[i].principal.clone()),
            std::array::from_fn(|i| self.voters[i].dns_name.clone()),
        )
        .unwrap()
    }

    fn store(&self, id: u64) -> PathBuf {
        self.root.join(format!("store-{id}"))
    }

    fn voter_tls(&self, id: u64) -> ManagedForwardTls {
        let idx = (id - 1) as usize;
        let bindings: Vec<_> = self
            .voters
            .iter()
            .map(|v| {
                json!({
                    "principal": v.principal,
                    "scope": ROOT,
                    "permissions": ["send"]
                })
            })
            .collect();
        let workload_json = json!({
            "version": 1,
            "trust_domain": TRUST_DOMAIN,
            "roots_pem": [self.ca_cert_pem],
            "client_auth": "required",
            "bindings": bindings
        });
        let policy = WorkloadPolicy::from_json(
            &workload_json.to_string(),
            ResourceScope::parse(ROOT).unwrap(),
        )
        .unwrap();
        let server = PreparedWorkloadTls::new(
            policy,
            self.voters[idx].server_cert_pem.as_bytes(),
            self.voters[idx].server_key_pem.as_bytes(),
            vec![MANAGED_FORWARD_ALPN.to_vec()],
            Duration::from_secs(10),
        )
        .unwrap();
        let client = PreparedForwardClientTls::new(
            TRUST_DOMAIN,
            &[self.ca_cert_pem.as_bytes()],
            self.voters[idx].client_cert_pem.as_bytes(),
            self.voters[idx].client_key_pem.as_bytes(),
            vec![MANAGED_FORWARD_ALPN.to_vec()],
            Duration::from_secs(10),
        )
        .unwrap();
        ManagedForwardTls { server, client }
    }
}

fn generate_cluster_config(
    root: PathBuf,
    raft: [SocketAddr; 3],
    forward: [SocketAddr; 3],
) -> Config {
    let base_sec = now_sec();
    let now = base_sec as i64;
    let mut ca_params = CertificateParams::default();
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "switchyard-test-ca");
    ca_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
    ca_params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let voters = std::array::from_fn(|i| {
        let id = i as u64 + 1;
        let principal = format!("spiffe://{TRUST_DOMAIN}/ns/tenant/voter/{id}");
        let dns_name = format!("voter-{id}.{TRUST_DOMAIN}");

        let mut server_params = CertificateParams::default();
        server_params
            .distinguished_name
            .push(DnType::CommonName, dns_name.clone());
        server_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
        server_params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
        server_params.subject_alt_names = vec![
            SanType::DnsName(dns_name.clone().try_into().unwrap()),
            SanType::URI(principal.clone().try_into().unwrap()),
        ];
        server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let server_key = KeyPair::generate().unwrap();
        let server_cert = server_params
            .signed_by(&server_key, &ca_cert, &ca_key)
            .unwrap();

        let mut client_params = CertificateParams::default();
        client_params
            .distinguished_name
            .push(DnType::CommonName, format!("voter-{id}-client"));
        client_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
        client_params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
        // Sole SPIFFE URI SAN required by `auth::workload` client certificate policy.
        client_params.subject_alt_names = vec![SanType::URI(principal.clone().try_into().unwrap())];
        client_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let client_key = KeyPair::generate().unwrap();
        let client_cert = client_params
            .signed_by(&client_key, &ca_cert, &ca_key)
            .unwrap();

        VoterCerts {
            principal,
            dns_name,
            server_cert_pem: server_cert.pem(),
            server_key_pem: server_key.serialize_pem(),
            client_cert_pem: client_cert.pem(),
            client_key_pem: client_key.serialize_pem(),
        }
    });

    Config {
        root,
        raft,
        forward,
        ca_cert_pem: ca_cert.pem(),
        ca_cert_der: ca_cert.der().to_vec(),
        voters,
        base_sec,
    }
}

#[derive(Serialize, Deserialize)]
enum Control {
    Status,
    Campaign,
    BootstrapAndSetup,
    RevokeAlice { revision: u64, alice_id: u64 },
    VerifyPostFailover { alice_id: u64, expected_leader: u64 },
    LoseNextReply,
    RegrantWithLostReply { revision: u64, alice_id: u64 },
    VerifyRegrant { revision: u64, alice_id: u64 },
    VerifyMinorityRefusal,
    VerifyLoopbackRefusal,
    Stop,
}

async fn read_line(input: &mut (impl AsyncRead + Unpin)) -> Result<String> {
    let mut bytes = Vec::new();
    while bytes.len() < CONTROL_BYTES {
        let byte = input.read_u8().await?;
        if byte == b'\n' {
            return Ok(String::from_utf8(bytes)?);
        }
        bytes.push(byte);
    }
    Err("control line limit".into())
}

async fn emit(id: u64, value: Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(&json!({
        "id": id,
        "pid": std::process::id(),
        "value": value,
    }))?;
    assert!(bytes.len() + 2 < CONTROL_BYTES);
    bytes.insert(0, b'@');
    bytes.push(b'\n');
    let mut output = tokio::io::stdout();
    output.write_all(&bytes).await?;
    output.flush().await?;
    Ok(())
}

async fn child(config: Config, id: u64, fresh: bool) -> Result<()> {
    let capture = proof::Capture::install();
    let identity = config.identity();
    let ns = namespace();
    let verify_profile = build_verify_profile();
    let profile = ManagedPolicyProfile::new(&identity, verify_profile.clone()).unwrap();
    let authority = profile.authority().clone();
    let root_scope = ResourceScope::parse(ROOT).unwrap();
    let orders_scope = ResourceScope::parse(ORDERS).unwrap();
    let base_sec = config.base_sec;
    let clock = PrimaryClock::new(move || Timestamp::from_millis(base_sec * 1_000), 500);
    let options = DriverOptions {
        tick_interval: Some(Duration::from_millis(25)),
        election_ticks: 20,
        ..Default::default()
    };
    let mut limits = ApplicationLimits {
        max_originals: 4,
        ..Default::default()
    };
    limits.original_bytes = 4 * limits.original_charge().unwrap();

    let store_path = config.store(id);
    let (mut owner, replica) = PrimaryOwner::bind_managed(
        identity.clone(),
        id,
        options,
        limits,
        clock,
        fresh,
        profile.clone(),
        move || {
            if fresh {
                ConsensusFjallStore::open(store_path)
            } else {
                ConsensusFjallStore::reopen(store_path)
            }
        },
    )
    .await?;

    let placement = config.forward_placement();
    let listener = ManagedForwardListener::bind(placement.address(id).unwrap()).await?;
    let tls = config.voter_tls(id);
    let mut forwarding =
        ManagedForwardOwner::new(placement.clone(), id, replica.clone(), listener, tls)?;
    let fwd_handle = forwarding.handle();
    let router = forwarding.router();

    let steward_actor = verify_profile
        .authenticate_jwt(
            &sign_jwt("steward", base_sec - 60, base_sec + 3000),
            base_sec,
        )
        .unwrap();
    let admin_actor = verify_profile
        .authenticate_jwt(&sign_jwt("admin", base_sec - 60, base_sec + 3000), base_sec)
        .unwrap();
    let alice_base_actor = verify_profile
        .authenticate_jwt(&sign_jwt("alice", base_sec - 60, base_sec + 3000), base_sec)
        .unwrap();
    let bob_actor = verify_profile
        .authenticate_jwt(&sign_jwt("bob", base_sec - 60, base_sec + 3000), base_sec)
        .unwrap();
    let mut retained_alice_epoch1: Option<auth::policy_admin::SealedActor> = None;

    let mut input = tokio::io::stdin();
    // Serial libtest leaves its test-name prefix on stdout without a newline.
    println!();
    emit(id, json!("ready")).await?;

    // One caller window per mutation. Drain it even on success, before any
    // later lost-reply capture. Only policy mutations emit stage events.
    macro_rules! mutation {
        ($operation:ident, $call:expr) => {{
            let before = proof::snapshot(id, replica.driver_status());
            let forwards = fwd_handle.forwards();
            capture.begin();
            let result = $call.await;
            let events = capture.events();
            match result {
                Ok(reply) => reply,
                Err(error) => {
                    let refusal = proof::refusal(
                        proof::Operation::$operation,
                        &error,
                        before,
                        proof::snapshot(id, replica.driver_status()),
                        fwd_handle.forwards() - forwards,
                        events,
                    );
                    emit(id, json!({"refusal": refusal})).await?;
                    return Err("managed mutation failed".into());
                }
            }
        }};
    }

    let stop = async {
        loop {
            let cmd: Control = serde_json::from_str(&read_line(&mut input).await?)?;
            let value = match cmd {
                Control::Status => {
                    let ds = replica.driver_status();
                    json!({
                        "id": id,
                        "leader": ds.leader_id,
                        "role": format!("{:?}", ds.role),
                        "term": ds.term,
                        "last": ds.observed_last,
                        "commit": ds.observed_commit,
                        "applied": ds.applied,
                        "ordinal": replica.status().applied_ordinal,
                        "forwards": fwd_handle.forwards(),
                        "rejected_unauthenticated": fwd_handle.rejected_unauthenticated(),
                        "rejected_mismatched_voter": fwd_handle.rejected_mismatched_voter(),
                        "route": proof::route(id, ds),
                        "events": capture.events(),
                    })
                }
                Control::Campaign => {
                    replica.campaign()?.wait().await?;
                    json!("campaigned")
                }
                Control::VerifyLoopbackRefusal => {
                    // Build an unauthenticated SWLOCAL1 ForwardOwner over 3 fresh loopback ports
                    // and prove that PrimaryRouter refuses ALL managed calls on Target::Loopback.
                    let socks: [_; 3] =
                        std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
                    let addrs: [SocketAddr; 3] =
                        std::array::from_fn(|i| socks[i].local_addr().unwrap());
                    drop(socks);
                    let lb_placement = ForwardPlacement::new(identity.clone(), addrs).unwrap();
                    let lb_listener = lb_placement.bind(id).await.unwrap();
                    let (mut lb_owner, lb_router) = lb_listener.attach(replica.clone()).unwrap();
                    assert_eq!(
                        lb_router
                            .bootstrap_namespace_policy(
                                &ns,
                                authority.clone(),
                                vec![verify_profile.principal_for_subject("steward").unwrap()],
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Unavailable
                    );
                    assert_eq!(
                        lb_router
                            .read(&ns, ReadQuery::NamespacePolicy, deadline())
                            .await
                            .unwrap_err(),
                        PrimaryError::InvalidRead
                    );
                    assert_eq!(
                        lb_router
                            .read_authorized(
                                &ns,
                                ReadQuery::NamespacePolicy,
                                steward_actor.clone(),
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Unavailable
                    );
                    assert_eq!(
                        lb_router
                            .propose_authorized(
                                &ns,
                                EntityPath::new("orders").unwrap(),
                                CommandKind::CreateQueue {
                                    config: QueueConfig::default(),
                                },
                                admin_actor.clone(),
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Unavailable
                    );
                    let report = lb_owner.finish().await;
                    assert_eq!(report.panicked, 0);
                    json!("loopback_refused")
                }
                Control::BootstrapAndSetup => {
                    assert_eq!(replica.driver_status().role, Role::Follower);
                    let boot = mutation!(
                        Bootstrap,
                        router.bootstrap_namespace_policy(
                            &ns,
                            authority.clone(),
                            vec![verify_profile.principal_for_subject("steward").unwrap()],
                            deadline(),
                        )
                    );
                    assert!(matches!(
                        boot.outcome,
                        PolicyMutationOutcome::Applied(r) if r.revision == PolicyRevision::INITIAL
                    ));

                    let enroll_admin = mutation!(
                        EnrollAdmin,
                        router.mutate_namespace_policy(
                            &ns,
                            steward_actor.clone(),
                            StewardCommand::EnrollBinding {
                                expected_revision: PolicyRevision::new(1).unwrap(),
                                principal: verify_profile.principal_for_subject("admin").unwrap(),
                                grants: vec![
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::EntityManage,
                                    )
                                    .unwrap(),
                                ],
                            },
                            deadline(),
                        )
                    );
                    let PolicyMutationOutcome::Applied(r_admin) = enroll_admin.outcome else {
                        panic!("admin enroll failed");
                    };
                    let enroll_alice = mutation!(
                        EnrollFirstOperational,
                        router.mutate_namespace_policy(
                            &ns,
                            steward_actor.clone(),
                            StewardCommand::EnrollBinding {
                                expected_revision: r_admin.revision,
                                principal: verify_profile.principal_for_subject("alice").unwrap(),
                                grants: vec![
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Send,
                                    )
                                    .unwrap(),
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Listen,
                                    )
                                    .unwrap(),
                                ],
                            },
                            deadline(),
                        )
                    );
                    let PolicyMutationOutcome::Applied(r_alice) = enroll_alice.outcome else {
                        panic!("alice enroll failed");
                    };
                    let alice_id = r_alice.binding_id.unwrap();
                    let enroll_bob = mutation!(
                        EnrollSecondOperational,
                        router.mutate_namespace_policy(
                            &ns,
                            steward_actor.clone(),
                            StewardCommand::EnrollBinding {
                                expected_revision: r_alice.revision,
                                principal: verify_profile.principal_for_subject("bob").unwrap(),
                                grants: vec![
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Send,
                                    )
                                    .unwrap(),
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Listen,
                                    )
                                    .unwrap(),
                                ],
                            },
                            deadline(),
                        )
                    );
                    let PolicyMutationOutcome::Applied(r_bob) = enroll_bob.outcome else {
                        panic!("bob enroll failed");
                    };

                    // Create queue `orders` through Follower 2 -> mTLS -> Leader 1.
                    let created = mutation!(
                        CreateQueue,
                        router.propose_authorized(
                            &ns,
                            EntityPath::new("orders").unwrap(),
                            CommandKind::CreateQueue {
                                config: QueueConfig::default(),
                            },
                            admin_actor.clone(),
                            deadline(),
                        )
                    );
                    assert_eq!(
                        created.outcome,
                        AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
                            CommandOutcome::QueueCreated
                        ))
                    );

                    // Pin alice's live retained actor at (alice_id, epoch 1) and send m1 through Follower 2!
                    let alice_pinned =
                        alice_base_actor.with_pinned_binding(alice_id, BindingEpoch::INITIAL);
                    let sent = mutation!(
                        FirstRetainedSend,
                        router.propose_authorized(
                            &ns,
                            EntityPath::new("orders").unwrap(),
                            CommandKind::Send {
                                message_id: "m1-before-revoke".into(),
                                body: b"forwarded-over-mtls".to_vec(),
                                time_to_live_millis: None,
                                session_id: None,
                                scheduled_enqueue_at: None,
                                envelope: None,
                            },
                            alice_pinned.clone(),
                            deadline(),
                        )
                    );
                    assert!(matches!(
                        sent.outcome,
                        AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
                            CommandOutcome::Sent { .. }
                        ))
                    ));
                    retained_alice_epoch1 = Some(alice_pinned);

                    // Verify legacy unauthenticated propose is rejected on Target::ManagedForward.
                    assert_eq!(
                        router
                            .propose(
                                &ns,
                                EntityPath::new("orders").unwrap(),
                                CommandKind::ExpireLocks,
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Policy(PolicyAdminError::Unauthenticated)
                    );
                    // Verify unrelated namespace is rejected.
                    let foreign_ns = NamespaceName::new("other-tenant").unwrap();
                    assert_eq!(
                        router
                            .read_authorized(
                                &foreign_ns,
                                ReadQuery::NamespacePolicy,
                                steward_actor.clone(),
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::WrongNamespace
                    );

                    json!({
                        "revision": r_bob.revision.get(),
                        "alice_id": alice_id.get(),
                        "bob_id": r_bob.binding_id.unwrap().get(),
                        "forwards": fwd_handle.forwards(),
                    })
                }
                Control::RevokeAlice { revision, alice_id } => {
                    let res = mutation!(
                        Revoke,
                        router.mutate_namespace_policy(
                            &ns,
                            steward_actor.clone(),
                            StewardCommand::RevokeBinding {
                                expected_revision: PolicyRevision::new(revision).unwrap(),
                                binding_id: BindingId::new(alice_id).unwrap(),
                            },
                            deadline(),
                        )
                    );
                    let PolicyMutationOutcome::Applied(receipt) = res.outcome else {
                        panic!("expected revocation to apply");
                    };
                    assert_eq!(receipt.binding_epoch, Some(BindingEpoch::new(2).unwrap()));
                    json!({ "revision": receipt.revision.get(), "term": res.term, "index": res.raft_index })
                }
                Control::VerifyPostFailover {
                    alice_id,
                    expected_leader,
                } => {
                    assert_eq!(replica.driver_status().role, Role::Follower);
                    assert_eq!(replica.driver_status().leader_id, expected_leader);
                    let alice_pinned = retained_alice_epoch1.clone().unwrap_or_else(|| {
                        alice_base_actor.with_pinned_binding(
                            BindingId::new(alice_id).unwrap(),
                            BindingEpoch::INITIAL,
                        )
                    });
                    // Revoked live retained actor at follower is DENIED on the new primary (Voter 3)!
                    assert_eq!(
                        router
                            .propose_authorized(
                                &ns,
                                EntityPath::new("orders").unwrap(),
                                CommandKind::Send {
                                    message_id: "alice-after-failover-denied".into(),
                                    body: b"must-not-commit".to_vec(),
                                    time_to_live_millis: None,
                                    session_id: None,
                                    scheduled_enqueue_at: None,
                                    envelope: None,
                                },
                                alice_pinned.clone(),
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Policy(PolicyAdminError::BindingEpochMismatch)
                    );
                    assert_eq!(
                        router
                            .read_authorized(
                                &ns,
                                ReadQuery::BindEntity(EntityPath::new("orders").unwrap()),
                                alice_pinned,
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Policy(PolicyAdminError::BindingEpochMismatch)
                    );
                    // Unaffected bob succeeds on the new primary (Voter 3)!
                    let bob_sent = router
                        .propose_authorized(
                            &ns,
                            EntityPath::new("orders").unwrap(),
                            CommandKind::Send {
                                message_id: "bob-after-failover".into(),
                                body: b"bob-ok-new-leader".to_vec(),
                                time_to_live_millis: None,
                                session_id: None,
                                scheduled_enqueue_at: None,
                                envelope: None,
                            },
                            bob_actor.clone(),
                            deadline(),
                        )
                        .await?;
                    assert!(matches!(
                        bob_sent.outcome,
                        AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
                            CommandOutcome::Sent { .. }
                        ))
                    ));
                    json!({ "term": bob_sent.term, "ordinal": bob_sent.application_ordinal })
                }
                Control::LoseNextReply => {
                    capture.begin();
                    fwd_handle.lose_next_mutation_reply();
                    json!({"armed": true, "route": proof::route(id, replica.driver_status())})
                }
                Control::RegrantWithLostReply { revision, alice_id } => {
                    capture.begin();
                    let before = proof::route(id, replica.driver_status());
                    let before_forwards = fwd_handle.forwards();
                    let result = router
                        .mutate_namespace_policy(
                            &ns,
                            steward_actor.clone(),
                            StewardCommand::RegrantBinding {
                                expected_revision: PolicyRevision::new(revision).unwrap(),
                                binding_id: BindingId::new(alice_id).unwrap(),
                                grants: vec![
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Send,
                                    )
                                    .unwrap(),
                                    CanonicalGrant::new(
                                        &root_scope,
                                        orders_scope.clone(),
                                        OperationalRole::Listen,
                                    )
                                    .unwrap(),
                                ],
                            },
                            deadline(),
                        )
                        .await;
                    let outcome = match result {
                        Err(PrimaryError::Unknown) => "Unknown",
                        Err(PrimaryError::Unavailable) => "Unavailable",
                        Err(_) => "other error",
                        Ok(_) => "reply",
                    };
                    json!({
                        "before": before, "after": proof::route(id, replica.driver_status()),
                        "delta": fwd_handle.forwards().checked_sub(before_forwards),
                        "outcome": outcome, "events": capture.events(),
                    })
                }
                Control::VerifyRegrant { revision, alice_id } => {
                    // Authoritative GetPolicy readback confirms the regrant committed at epoch 3!
                    let ReadValue::NamespacePolicy(view) = router
                        .read_authorized(
                            &ns,
                            ReadQuery::NamespacePolicy,
                            steward_actor.clone(),
                            deadline(),
                        )
                        .await?
                        .value
                    else {
                        panic!("expected RedactedPolicyView");
                    };
                    let alice_slot = view
                        .bindings
                        .iter()
                        .find(|b| b.binding_id == alice_id)
                        .expect("alice binding slot");
                    assert!(alice_slot.active);
                    assert_eq!(alice_slot.epoch, 3);
                    assert_eq!(view.revision, revision + 1);
                    // Old epoch-1 retained actor is STILL refused even after epoch-3 regrant!
                    let old_alice = retained_alice_epoch1.clone().unwrap_or_else(|| {
                        alice_base_actor.with_pinned_binding(
                            BindingId::new(alice_id).unwrap(),
                            BindingEpoch::INITIAL,
                        )
                    });
                    assert_eq!(
                        router
                            .propose_authorized(
                                &ns,
                                EntityPath::new("orders").unwrap(),
                                CommandKind::Send {
                                    message_id: "old-epoch1-still-dead".into(),
                                    body: b"no".to_vec(),
                                    time_to_live_millis: None,
                                    session_id: None,
                                    scheduled_enqueue_at: None,
                                    envelope: None,
                                },
                                old_alice,
                                deadline(),
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Policy(PolicyAdminError::BindingEpochMismatch)
                    );
                    json!({ "revision": view.revision, "alice_epoch": alice_slot.epoch })
                }
                Control::VerifyMinorityRefusal => {
                    let short = Instant::now() + Duration::from_millis(1200);
                    assert_eq!(
                        router
                            .read_authorized(
                                &ns,
                                ReadQuery::NamespacePolicy,
                                steward_actor.clone(),
                                short,
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Unavailable
                    );
                    let short2 = Instant::now() + Duration::from_millis(1200);
                    assert_eq!(
                        router
                            .propose_authorized(
                                &ns,
                                EntityPath::new("orders").unwrap(),
                                CommandKind::Send {
                                    message_id: "minority-denied".into(),
                                    body: b"no-quorum".to_vec(),
                                    time_to_live_millis: None,
                                    session_id: None,
                                    scheduled_enqueue_at: None,
                                    envelope: None,
                                },
                                bob_actor.clone(),
                                short2,
                            )
                            .await
                            .unwrap_err(),
                        PrimaryError::Unavailable
                    );
                    json!("minority_refused")
                }
                Control::Stop => break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(()),
            };
            emit(id, value).await?;
        }
    };

    tokio::select! {
        result = stop => result?,
        report = forwarding.run() => return Err(format!("forwarding exited early: {report:?}").into()),
        report = owner.run() => return Err(format!("primary exited early: {report:?}").into()),
    }
    let fwd_report = forwarding.finish().await;
    assert_eq!(fwd_report.panics, 0);
    let raft_report = owner.finish().await;
    assert_eq!((raft_report.panics, raft_report.listener_errors), (0, 0));
    assert!(owner.error().is_none(), "{:?}", owner.error());
    emit(id, json!({"stopped": true, "joined": fwd_report.joined})).await
}

#[tokio::test]
async fn managed_failover_child() {
    let Some(path) = std::env::var_os("SWITCHYARD_MANAGED_FAILOVER_CONFIG") else {
        return;
    };
    let id: u64 = std::env::var("SWITCHYARD_MANAGED_FAILOVER_VOTER")
        .unwrap()
        .parse()
        .unwrap();
    let fresh = std::env::var("SWITCHYARD_MANAGED_FAILOVER_FRESH")
        .map(|v| v != "0")
        .unwrap_or(true);
    let config: Config = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    child(config, id, fresh).await.unwrap();
}

struct Process {
    id: u64,
    pid: u32,
    fresh: bool,
    reaped: bool,
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
}

impl Process {
    fn spawn(config_path: &Path, id: u64, fresh: bool) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "managed_failover_child", "--nocapture"])
            .env("SWITCHYARD_MANAGED_FAILOVER_CONFIG", config_path)
            .env("SWITCHYARD_MANAGED_FAILOVER_VOTER", id.to_string())
            .env(
                "SWITCHYARD_MANAGED_FAILOVER_FRESH",
                if fresh { "1" } else { "0" },
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        let pid = child.id().expect("child pid");
        let input = child.stdin.take().expect("child stdin");
        let output = child.stdout.take().expect("child stdout");
        let process = Self {
            id,
            pid,
            fresh,
            reaped: false,
            child,
            input,
            output,
        };
        process.receipt(None);
        Ok(process)
    }

    fn receipt(&self, status: Option<ExitStatus>) {
        use std::io::Write;

        #[cfg(unix)]
        let signal = status.and_then(|s| std::os::unix::process::ExitStatusExt::signal(&s));
        #[cfg(not(unix))]
        let signal: Option<i32> = None;
        let receipt = json!({
            "event": if status.is_some() { "reap" } else { "start" },
            "voter": self.id, "pid": self.pid, "fresh": self.fresh,
            "utc_ms": SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
            "exit": status.and_then(|s| s.code()), "signal": signal,
        });
        // Bypass libtest capture even on success; never panic during unwinding.
        let _ = writeln!(std::io::stderr().lock(), "VOTER_RECEIPT {receipt}");
    }

    async fn wait(&mut self) -> Result<ExitStatus> {
        let status = timeout(CONTROL_TIMEOUT, self.child.wait()).await??;
        self.reaped = true;
        self.receipt(Some(status));
        Ok(status)
    }

    async fn read_event(&mut self) -> Result<Value> {
        timeout(CONTROL_TIMEOUT, async {
            loop {
                let text = read_line(&mut self.output).await?;
                if let Some(payload) = text.strip_prefix('@') {
                    let parsed: Value = serde_json::from_str(payload)?;
                    assert_eq!(parsed["id"], json!(self.id));
                    return Ok(parsed["value"].clone());
                }
            }
        })
        .await?
    }

    async fn call(&mut self, cmd: &Control) -> Result<Value> {
        let mut raw = serde_json::to_vec(cmd)?;
        raw.push(b'\n');
        timeout(CONTROL_TIMEOUT, async {
            self.input.write_all(&raw).await?;
            self.input.flush().await?;
            Ok::<_, std::io::Error>(())
        })
        .await??;
        let reply = self.read_event().await?;
        if let Some(refusal) = reply.get("refusal") {
            eprintln!("managed mutation failed: {refusal}");
            // Let libtest report the actual failure instead of racing Drop's kill.
            let status = self.wait().await?;
            return Err(format!("voter {} exited with {status}: {refusal}", self.id).into());
        }
        Ok(reply)
    }

    async fn stop(mut self) -> Result<()> {
        let ack = self.call(&Control::Stop).await?;
        assert_eq!(ack["stopped"], json!(true));
        let status = self.wait().await?;
        assert!(status.success(), "voter {} exited with {status}", self.id);
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        // Only the multi-thread parent owns Processes. Finish the actual wait
        // on early returns and assertion unwinds before removing the stores.
        let _ = self.child.start_kill();
        let result =
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(self.wait()));
        if result.is_err() {
            use std::io::Write;
            let _ = writeln!(std::io::stderr().lock(), "voter {} wait failed", self.id);
        }
    }
}

async fn run_negative_mtls_probes(config: &Config, target_voter: u64) -> Result<()> {
    let placement = config.forward_placement();
    let target_addr = placement.address(target_voter).unwrap();
    let target_dns = placement.dns_name(target_voter).unwrap();
    let target_principal = placement.principal(target_voter).unwrap();

    // Probe A: raw TLS client with NO client certificate -> rejected by mTLS server.
    let mut roots = RootCertStore::empty();
    roots.add(rustls::pki_types::CertificateDer::from(
        config.ca_cert_der.clone(),
    ))?;
    let mut no_client_auth_cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])?
            .with_root_certificates(roots)
            .with_no_client_auth();
    no_client_auth_cfg.alpn_protocols = vec![MANAGED_FORWARD_ALPN.to_vec()];
    let tcp_a = TcpStream::connect(target_addr).await?;
    let probe_a_res = TlsConnector::from(Arc::new(no_client_auth_cfg))
        .connect(ServerName::try_from(target_dns.to_owned())?, tcp_a)
        .await;
    if let Ok(mut stream) = probe_a_res {
        // Under TLS 1.3 the CertificateRequired alert may arrive on first read/write.
        let hello = managed_forward_hello_bytes(&placement, 2, target_voter);
        let _ = stream.write_all(&hello).await;
        let _ = stream.flush().await;
        let mut byte = [0u8; 1];
        assert!(
            stream.read_exact(&mut byte).await.is_err(),
            "server must reject TLS client with no client cert"
        );
    }

    // Probe B: valid mTLS client presenting Voter 3's cert claiming sender_id = 2 -> REFUSE (2).
    let voter3_client = config.voter_tls(3).client;
    let tcp_b = TcpStream::connect(target_addr).await?;
    let mut stream_b = voter3_client
        .connect_before(tcp_b, target_dns, target_principal, deadline())
        .await?;
    let spoofed_hello = managed_forward_hello_bytes(&placement, 2, target_voter);
    stream_b.write_all(&spoofed_hello).await?;
    stream_b.flush().await?;
    let ack_b = stream_b.read_u8().await?;
    assert_eq!(ack_b, 2, "mismatched voter cert must receive REFUSE byte");

    // Probe C: valid mTLS client presenting Voter 2's cert sends WireRequest::AuthorizedRead
    // (variant 3) for ReadQuery::NamespacePolicy (variant 7) with EMPTY actor bytes (len 0)!
    let voter2_client = config.voter_tls(2).client;
    let tcp_c = TcpStream::connect(target_addr).await?;
    let mut stream_c = voter2_client
        .connect_before(tcp_c, target_dns, target_principal, deadline())
        .await?;
    let valid_hello = managed_forward_hello_bytes(&placement, 2, target_voter);
    stream_c.write_all(&valid_hello).await?;
    stream_c.flush().await?;
    let ack_c = stream_c.read_u8().await?;
    assert_eq!(ack_c, 1, "valid voter hello must receive READY byte");
    let empty_actor_frame: [u8; 3] = [3, 7, 0];
    stream_c.write_u32(empty_actor_frame.len() as u32).await?;
    stream_c.write_all(&empty_actor_frame).await?;
    stream_c.flush().await?;
    let reply_len = stream_c.read_u32().await? as usize;
    assert!(reply_len > 0 && reply_len < 4096);
    let mut reply_buf = vec![0u8; reply_len];
    stream_c.read_exact(&mut reply_buf).await?;

    Ok(())
}

fn scan_all_rows(store: &impl ConsensusBackend) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    let mut cursor = Vec::new();
    loop {
        let page = store.scan_from(&[], &cursor, 64).unwrap();
        if page.is_empty() {
            break;
        }
        let mut next_cursor = page.last().unwrap().0.clone();
        next_cursor.push(0);
        rows.extend(page);
        cursor = next_cursor;
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn namespace_policy_three_voter_failover_revocation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let raft_socks: [_; 3] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let fwd_socks: [_; 3] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let raft: [SocketAddr; 3] = std::array::from_fn(|i| raft_socks[i].local_addr().unwrap());
    let forward: [SocketAddr; 3] = std::array::from_fn(|i| fwd_socks[i].local_addr().unwrap());
    drop(raft_socks);
    drop(fwd_socks);

    let config = generate_cluster_config(dir.path().to_path_buf(), raft, forward);
    let config_path = dir.path().join("cluster-config.json");
    std::fs::write(&config_path, serde_json::to_vec(&config)?)?;

    // 1. Spawn three distinct OS voter processes.
    let mut p1 = Process::spawn(&config_path, 1, true)?;
    let mut p2 = Process::spawn(&config_path, 2, true)?;
    let mut p3 = Process::spawn(&config_path, 3, true)?;
    assert_ne!(p1.pid, p2.pid);
    assert_ne!(p2.pid, p3.pid);
    assert_ne!(p1.pid, p3.pid);
    assert_eq!(p1.read_event().await?, json!("ready"));
    assert_eq!(p2.read_event().await?, json!("ready"));
    assert_eq!(p3.read_event().await?, json!("ready"));

    // 2. Elect Voter 1 as initial leader in term T1.
    p1.call(&Control::Campaign).await?;
    let term1 = timeout(CONTROL_TIMEOUT, async {
        loop {
            let s1 = p1.call(&Control::Status).await?;
            let s2 = p2.call(&Control::Status).await?;
            if let Some(term) = proof::elected(1, &s1, &s2, 0, 0) {
                break Ok::<u64, Box<dyn std::error::Error + Send + Sync>>(term);
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;

    // 3. Prove unauthenticated SWLOCAL1 loopback forwarding rejects managed operations.
    assert_eq!(
        p2.call(&Control::VerifyLoopbackRefusal).await?,
        json!("loopback_refused")
    );

    // 4. Follower 2 bootstraps policy, enrolls principals, creates `orders`, and
    //    captures alice's live retained epoch-1 actor (all forwarded over real mTLS to Leader 1).
    let setup = p2.call(&Control::BootstrapAndSetup).await?;
    let rev = setup["revision"].as_u64().unwrap();
    let alice_id = setup["alice_id"].as_u64().unwrap();
    let bob_id = setup["bob_id"].as_u64().unwrap();
    assert!(setup["forwards"].as_u64().unwrap() >= 5);

    // 5. Real mTLS negative probes against Leader 1 (no client cert, mismatched voter cert,
    //    and absent/empty actor evidence) — zero ordinal side effects!
    let before_probes = p1.call(&Control::Status).await?;
    let ord_before_probes = before_probes["ordinal"].as_u64().unwrap();
    let unauth_before = before_probes["rejected_unauthenticated"].as_u64().unwrap();
    let mismatch_before = before_probes["rejected_mismatched_voter"].as_u64().unwrap();
    run_negative_mtls_probes(&config, 1).await?;
    timeout(CONTROL_TIMEOUT, async {
        loop {
            let s = p1.call(&Control::Status).await?;
            if s["rejected_unauthenticated"].as_u64().unwrap() >= unauth_before + 2
                && s["rejected_mismatched_voter"].as_u64().unwrap() > mismatch_before
            {
                assert_eq!(
                    s["ordinal"].as_u64().unwrap(),
                    ord_before_probes,
                    "rejected mTLS/actor probes must have zero side effects"
                );
                break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;

    // 6. Steward revokes alice through Follower 2, then stop Leader 1 cleanly so
    //    Voter 3 wins REAL Raft leader failover on {2, 3} in a higher term T2 > T1!
    let revoked = p2
        .call(&Control::RevokeAlice {
            revision: rev,
            alice_id,
        })
        .await?;
    let rev_after_revoke = revoked["revision"].as_u64().unwrap();
    let revoke_term = revoked["term"].as_u64().unwrap();
    let prefix = revoked["index"].as_u64().unwrap();
    assert!(revoke_term >= term1 && prefix > 0);

    p1.stop().await?;
    // Allow Voter 1's check_quorum lease to lapse; elect a new leader in {2, 3}
    // in a higher term T2 > T1 and route all post-failover traffic through the
    // remaining follower over real mTLS!
    let (new_leader, term2) = timeout(CONTROL_TIMEOUT, async {
        loop {
            let s2 = p2.call(&Control::Status).await?;
            let s3 = p3.call(&Control::Status).await?;
            if let Some(t3) = proof::elected(3, &s3, &s2, revoke_term, prefix) {
                break Ok::<(u64, u64), Box<dyn std::error::Error + Send + Sync>>((3, t3));
            }
            if let Some(t2) = proof::elected(2, &s2, &s3, revoke_term, prefix) {
                break Ok::<(u64, u64), Box<dyn std::error::Error + Send + Sync>>((2, t2));
            }
            if s3["role"] == "Follower" && s2["role"] == "Follower" {
                let _ = p3.call(&Control::Campaign).await;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert!(term2 > term1);

    let (leader_proc, follower_proc) = if new_leader == 3 {
        (&mut p3, &mut p2)
    } else {
        (&mut p2, &mut p3)
    };

    // 7. Follower routes alice's retained epoch-1 actor to NEW leader -> DENIED,
    //    while unaffected bob succeeds on NEW leader!
    let post_failover = follower_proc
        .call(&Control::VerifyPostFailover {
            alice_id,
            expected_leader: new_leader,
        })
        .await?;
    assert_eq!(post_failover["term"].as_u64().unwrap(), term2);

    // 8. Lost post-admission reply on NEW leader -> follower sees Unknown with zero
    //    blind retry, then authoritative GetPolicy readback confirms epoch-3 regrant!
    let regrant_checked = match proof::regrant(
        leader_proc,
        follower_proc,
        term2,
        rev_after_revoke,
        alice_id,
    )
    .await
    {
        Ok(checked) => checked,
        Err(error) => {
            eprintln!("{error}");
            return Err(error);
        }
    };
    let final_revision = regrant_checked["revision"].as_u64().unwrap();
    assert_eq!(regrant_checked["alice_epoch"].as_u64().unwrap(), 3);

    // 9. Restart Voter 1 from its persistent Fjall store (`fresh: false`) so it rejoins
    //    as follower in T2 and all THREE persistent voters converge to the same applied ordinal!
    let mut p1 = Process::spawn(&config_path, 1, false)?;
    assert_eq!(p1.read_event().await?, json!("ready"));
    let leader_ordinal = leader_proc.call(&Control::Status).await?["ordinal"]
        .as_u64()
        .unwrap();
    timeout(CONTROL_TIMEOUT, async {
        loop {
            let s1 = p1.call(&Control::Status).await?;
            let s2 = p2.call(&Control::Status).await?;
            let s3 = p3.call(&Control::Status).await?;
            if s1["ordinal"].as_u64().unwrap() >= leader_ordinal
                && s2["ordinal"].as_u64().unwrap() >= leader_ordinal
                && s3["ordinal"].as_u64().unwrap() >= leader_ordinal
            {
                break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;

    // 10. Stop Voters 1 and 3 cleanly -> Voter 2 is now a 1-of-3 MINORITY and must
    //     refuse reads and mutations with PrimaryError::Unavailable!
    p1.stop().await?;
    p3.stop().await?;
    assert_eq!(
        p2.call(&Control::VerifyMinorityRefusal).await?,
        json!("minority_refused")
    );
    p2.stop().await?;

    // 11. Reopen ALL THREE persistent Fjall stores from disk and verify:
    //     - Byte-identical `0x17` namespace policy record across all 3 stores;
    //     - Decoded revision & binding states match (`alice` active epoch 3, `bob` active epoch 1);
    //     - Opt-in `validate_complete_state_with_namespace_policy` PASSES on all 3 stores;
    //     - Ordinary `validate_complete_state` FAILS CLOSED on tag `0x17` on all 3 stores;
    //     - Zero private key material persisted anywhere in any store!
    let ns = namespace();
    let verify_profile = build_verify_profile();
    let expected_authority = ManagedPolicyProfile::new(&config.identity(), verify_profile)
        .unwrap()
        .authority()
        .clone();
    let policy_key = keys::namespace_policy(&ns);
    let mut reference_bytes: Option<Vec<u8>> = None;

    for voter_id in 1..=3u64 {
        let store = ConsensusFjallStore::reopen(config.store(voter_id))?;
        let raw_policy = store
            .get(&policy_key)?
            .expect("missing 0x17 namespace policy record on disk");
        if let Some(prev) = &reference_bytes {
            assert_eq!(
                prev, &raw_policy,
                "voter {voter_id} 0x17 policy record diverged from peers"
            );
        } else {
            let record = NamespacePolicyRecord::decode(&raw_policy)?;
            assert_eq!(record.authority(), &expected_authority);
            assert_eq!(record.revision().get(), final_revision);
            let alice_slot = record
                .binding_by_id(BindingId::new(alice_id).unwrap())
                .expect("alice slot");
            assert_eq!(alice_slot.epoch(), BindingEpoch::new(3).unwrap());
            let bob_slot = record
                .binding_by_id(BindingId::new(bob_id).unwrap())
                .expect("bob slot");
            assert_eq!(bob_slot.epoch(), BindingEpoch::INITIAL);
            reference_bytes = Some(raw_policy);
        }

        let all_rows = scan_all_rows(&store);
        let mut logical_rows = Vec::new();
        for (k, v) in &all_rows {
            assert!(
                !v.windows(32).any(|w| w == &PRIVATE_DER.as_bytes()[..32]),
                "private key material leaked to disk on voter {voter_id}"
            );
            if k.first().copied().is_some_and(|tag| tag < 0xF0) {
                logical_rows.push((k.clone(), v.clone()));
            }
        }
        assert!(matches!(
            validate_complete_state(&logical_rows),
            Err(SnapshotCompleteStateError::State(
                SnapshotStateError::Catalog(SnapshotCatalogError::UnsupportedTag {
                    tag: keys::TAG_NAMESPACE_POLICY,
                    ..
                })
            ))
        ));
        validate_complete_state_with_namespace_policy(&logical_rows, |row_ns, bytes| {
            if row_ns != &ns {
                return Err("wrong namespace");
            }
            let decoded = NamespacePolicyRecord::decode(bytes).map_err(|_| "invalid policy")?;
            if decoded.authority() != &expected_authority {
                return Err("authority mismatch");
            }
            Ok(())
        })?;
    }

    Ok(())
}
