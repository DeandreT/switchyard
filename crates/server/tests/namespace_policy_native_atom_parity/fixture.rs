//! Private TLS, 3-voter durable Fjall Raft, and SWMFWD1 forwarding fixture
//! for `namespace_policy_native_atom_parity`.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use admin_api::{
    atom::https::{
        Address, AuthorizedHead, AuthorizedRequest, BodyMode, Configuration as AtomConfiguration,
        Handler, HandlerFuture, HttpsListener, Limits, Profile, Refusal,
    },
    wire::{self, namespace_policy_service_client::NamespacePolicyServiceClient},
};
use auth::{
    JwtPolicy, ResourceScope,
    policy_admin::{
        NamespacePolicyRecord, OperationalRole, RedactedPolicyView, VerifyProfile, VerifyProfileId,
        transport::PreparedForwardClientTls,
    },
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use cluster::{
    ClusterConfig, DeploymentMode,
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverOptions, Role,
            application::{ApplicationLimits, ManagedPolicyProfile},
            primary::{
                MANAGED_FORWARD_ALPN, ManagedForwardHandle, ManagedForwardListener,
                ManagedForwardOwner, ManagedForwardPlacement, ManagedForwardTls, PrimaryClock,
                PrimaryOwner, PrimaryReplica, PrimaryRouter,
            },
        },
    },
};
use domain::{
    NamespaceName, Timestamp, keys,
    snapshot_validation::{
        SnapshotCatalogError, SnapshotCompleteStateError, SnapshotStateError,
        validate_complete_state, validate_complete_state_with_namespace_policy,
    },
};
use hyper::Method;
use protocol_amqp::tls_server_config;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName},
};
use serde_json::json;
use server::{
    ClusterPolicyBackend, ManagedAdminListenerService, ManagedAdminTlsConfig, StartupError,
    StorageChoice, managed_atom_handler, open,
};
use storage::{ConsensusBackend, ConsensusFjallStore};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_rustls::TlsConnector;
use tonic::{
    Request,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub(super) const TRUST_DOMAIN: &str = "switchyard.internal";
pub(super) const ROOT: &str = "amqps://tenant.servicebus.windows.net";
pub(super) const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
pub(super) const FOREIGN_ROOT: &str = "amqps://other.servicebus.windows.net";
pub(super) const ISSUER: &str = "https://issuer.example/";
pub(super) const AUDIENCE: &str = "urn:switchyard:tenant";
pub(super) const ATOM_POLICY_TARGET: &str =
    "/$switchyard/namespace-policy?api-version=switchyard-policy-v1";
pub(super) const ATOM_ORDERS_TARGET: &str = "/orders?api-version=2024-05&enrich=False";
pub(super) const ATOM_OTHER_TARGET: &str = "/other?api-version=2024-05&enrich=False";

// Public jsonwebtoken v11.1.0 RSA PKCS1 test-only key material.
pub(super) const MODULUS: &str = "yRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4l4sggh5_CYYi_cvI-SXVT9kPWSKXxJXBXd_4LkvcPuUakBoAkfh-eiFVMh2VrUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG_AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi-yUod-j8MtvIj812dkS4QMiRVN_by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQ";
pub(super) const PRIVATE_DER: &str = concat!(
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

pub(super) fn now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_secs()
}

fn live_clock() -> PrimaryClock {
    PrimaryClock::new(
        || {
            let millis = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock")
                .as_millis() as u64;
            Timestamp::from_millis(millis)
        },
        500,
    )
}

pub(super) fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

pub(super) fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

pub(super) fn sign_jwt(subject: &str, iat: u64, exp: u64) -> String {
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

pub(super) fn build_verify_profile() -> VerifyProfile {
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
            {"subject": "steward-a", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "steward-b", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "root-setup", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "root-mgr", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "unaffected-mgr", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "root-env-entity-grant", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "entity-mgr", "scope": ORDERS, "permissions": ["manage"]},
            {"subject": "parity-op", "scope": ROOT, "permissions": ["send", "listen", "manage"]},
            {"subject": "atom-enrolled", "scope": ROOT, "permissions": ["send"]},
            {"subject": "send-only", "scope": ROOT, "permissions": ["send", "manage"]},
            {"subject": "legacy-root-mgr", "scope": ROOT, "permissions": ["manage"]},
            {"subject": "foreign-mgr", "scope": FOREIGN_ROOT, "permissions": ["manage"]}
        ]
    });
    let jwt = JwtPolicy::from_json(&config.to_string()).unwrap();
    VerifyProfile::new(
        VerifyProfileId::new("offline-jwt-v1").unwrap(),
        jwt,
        ResourceScope::parse(ROOT).unwrap(),
    )
    .unwrap()
}

struct VoterCerts {
    principal: String,
    dns_name: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
}

pub(super) struct ClusterFixtureConfig {
    root: PathBuf,
    raft: [SocketAddr; 3],
    forward: [SocketAddr; 3],
    pub(super) ca_cert_pem: String,
    pub(super) ca_cert_der: CertificateDer<'static>,
    endpoint_cert_chain_pem: String,
    endpoint_key_pem: String,
    voters: [VoterCerts; 3],
}

impl ClusterFixtureConfig {
    pub(super) fn generate(root: PathBuf, raft: [SocketAddr; 3], forward: [SocketAddr; 3]) -> Self {
        let now = now_sec() as i64;
        let mut ca_params = CertificateParams::default();
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "switchyard-parity-ca");
        ca_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
        ca_params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let mut endpoint_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
        endpoint_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
        endpoint_params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
        endpoint_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        endpoint_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let endpoint_key = KeyPair::generate().unwrap();
        let endpoint_cert = endpoint_params
            .signed_by(&endpoint_key, &ca_cert, &ca_key)
            .unwrap();

        let voters = std::array::from_fn(|i| {
            let id = i as u64 + 1;
            let principal = format!("spiffe://{TRUST_DOMAIN}/ns/tenant/voter/{id}");
            let dns_name = format!("voter-{id}.{TRUST_DOMAIN}");

            let mut server_params = CertificateParams::default();
            server_params
                .distinguished_name
                .push(DnType::CommonName, dns_name.clone());
            server_params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
            server_params.not_after =
                time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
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
            client_params.not_after =
                time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
            client_params.subject_alt_names =
                vec![SanType::URI(principal.clone().try_into().unwrap())];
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

        Self {
            root,
            raft,
            forward,
            ca_cert_pem: ca_cert.pem(),
            ca_cert_der: ca_cert.der().clone(),
            endpoint_cert_chain_pem: format!("{}{}", endpoint_cert.pem(), ca_cert.pem()),
            endpoint_key_pem: endpoint_key.serialize_pem(),
            voters,
        }
    }

    pub(super) fn identity(&self) -> ConsensusIdentity {
        ConsensusIdentity::new(
            "managed-parity-cluster".into(),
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

    fn store_dir(&self, id: u64) -> PathBuf {
        self.root.join(format!("voter-{id}"))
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

pub(super) struct RunningVoter {
    id: u64,
    pub(super) replica: PrimaryReplica,
    pub(super) fwd_handle: ManagedForwardHandle,
    pub(super) router: PrimaryRouter,
    owner_task: JoinHandle<()>,
    fwd_task: JoinHandle<()>,
}

impl RunningVoter {
    pub(super) async fn start(
        config: &ClusterFixtureConfig,
        verify_profile: &VerifyProfile,
        id: u64,
        fresh: bool,
    ) -> TestResult<Self> {
        let identity = config.identity();
        let profile = ManagedPolicyProfile::new(&identity, verify_profile.clone())?;
        let options = DriverOptions {
            // Drive elections and catch-up explicitly. A wall-clock election can
            // make the endpoint voter the leader instead of exercising forwarding.
            tick_interval: None,
            election_ticks: 20,
            ..Default::default()
        };
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..Default::default()
        };
        limits.original_bytes = 4 * limits.original_charge().unwrap();

        let store_path = config.store_dir(id);
        let (mut owner, replica) = PrimaryOwner::bind_managed(
            identity,
            id,
            options,
            limits,
            live_clock(),
            fresh,
            profile,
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
            ManagedForwardOwner::new(placement, id, replica.clone(), listener, tls)?;
        let fwd_handle = forwarding.handle();
        let router = forwarding.router();

        let owner_task = tokio::spawn(async move {
            let _ = owner.run().await;
            let _ = owner.finish().await;
        });
        let fwd_task = tokio::spawn(async move {
            let _ = forwarding.run().await;
            let _ = forwarding.finish().await;
        });

        Ok(Self {
            id,
            replica,
            fwd_handle,
            router,
            owner_task,
            fwd_task,
        })
    }

    pub(super) async fn stop(self) -> TestResult {
        self.fwd_handle.stop();
        self.replica.retire();
        timeout(Duration::from_secs(10), self.fwd_task).await??;
        timeout(Duration::from_secs(10), self.owner_task).await??;
        Ok(())
    }

    // After 1 stops, campaigning 3 first clears its leader hint while 2
    // still ignores pre-votes under the old lease. Then 2 can win instead.
    // Order the real pre-votes the other way around: let 2 clear its hint
    // and observe its request at 3 while 3 still remembers 1.
    pub(super) async fn fail_over_to(&self, successor: &Self, term: u64) -> TestResult<u64> {
        let deadline = Instant::now() + Duration::from_secs(15);
        timeout_at(deadline, self.replica.campaign()?.wait()).await??;
        loop {
            let peer = successor.replica.driver_status();
            if self.replica.driver_status().role == Role::PreCandidate
                && peer.last_peer_from == self.id
                && peer.last_peer_term == term + 1
                && peer.term == term
                && peer.leader_id == 1
            {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!("pre-vote did not reach successor: {peer:?}").into());
            }
            sleep(Duration::from_millis(25)).await;
        }
        elect(&[self, successor], successor.id, term + 1, deadline).await
    }
}

pub(super) async fn wait_for_leader(
    voters: &[&RunningVoter],
    expected_id: u64,
    min_term: u64,
) -> TestResult<u64> {
    elect(
        voters,
        expected_id,
        min_term,
        Instant::now() + Duration::from_secs(15),
    )
    .await
}

async fn elect(
    voters: &[&RunningVoter],
    expected_id: u64,
    min_term: u64,
    deadline: Instant,
) -> TestResult<u64> {
    let target = voters.iter().find(|v| v.id == expected_id).unwrap();
    let mut next_campaign = Instant::now();
    loop {
        let status = target.replica.driver_status();
        if status.role == Role::Leader
            && status.term >= min_term
            && voters
                .iter()
                .all(|v| v.replica.driver_status().leader_id == expected_id)
        {
            return Ok(status.term);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for voter {expected_id} to lead at term >= {min_term}"
            )
            .into());
        }
        if status.role == Role::Leader {
            timeout_at(deadline, target.replica.tick()?.wait()).await??;
        } else if Instant::now() >= next_campaign {
            timeout_at(deadline, target.replica.campaign()?.wait()).await??;
            next_campaign = Instant::now() + Duration::from_millis(250);
        }
        sleep(Duration::from_millis(25)).await;
    }
}

pub(super) struct AtomHoldGate {
    arm: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

impl AtomHoldGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            arm: Mutex::new(None),
        })
    }

    pub(super) fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.arm.lock().unwrap() = Some((entered_tx, release_rx));
        (entered_rx, release_tx)
    }
}

/// Thin test wrapper holding an admitted Atom `GET /orders` right after
/// `Boundary::authorize` + `select` and before the quorum owner read.
struct GatedAtomHandler<H> {
    inner: H,
    gate: Arc<AtomHoldGate>,
}

impl<H: Handler> Handler for GatedAtomHandler<H> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        self.inner.select(head)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        let should_hold = request.head().method() == Method::GET
            && request.head().profile() == Profile::DefinitionSingleton
            && matches!(
                request.head().address(),
                Address::Entity(path) if path.as_str() == "orders"
            );
        let gate = Arc::clone(&self.gate);
        Box::pin(async move {
            let pending = if should_hold {
                gate.arm.lock().unwrap().take()
            } else {
                None
            };
            if let Some((entered, release)) = pending {
                let _ = entered.send(());
                let _ = release.await;
            }
            self.inner.handle(request).await
        })
    }
}

pub(super) struct RunningEndpoints {
    pub(super) native_addr: SocketAddr,
    pub(super) atom_addr: SocketAddr,
    pub(super) atom_gate: Arc<AtomHoldGate>,
    native_retire: server::ManagedAdminRetirement,
    atom_retire: admin_api::atom::https::Retirement,
    native_task: JoinHandle<()>,
    atom_task: JoinHandle<()>,
}

impl RunningEndpoints {
    pub(super) async fn start(
        config: &ClusterFixtureConfig,
        verify_profile: VerifyProfile,
        router: PrimaryRouter,
    ) -> TestResult<Self> {
        let ns = namespace();
        let backend =
            ClusterPolicyBackend::new(router).with_default_timeout(Duration::from_secs(6));

        let native_tls = tls_server_config(
            config.endpoint_cert_chain_pem.as_bytes(),
            config.endpoint_key_pem.as_bytes(),
        )?;
        let native_cfg = ManagedAdminTlsConfig::new(native_tls, verify_profile.clone(), &ns)?;
        let native_sock = TcpListener::bind("127.0.0.1:0").await?;
        let mut native_listener = ManagedAdminListenerService::new(
            native_sock,
            native_cfg,
            backend.clone(),
            ns.clone(),
            Duration::from_secs(10),
        )?;
        let native_addr = native_listener.local_addr()?;
        let native_retire = native_listener.retirement_handle();
        let native_task = tokio::spawn(async move {
            native_listener.serve().await;
            native_listener.finish().await;
            assert!(native_listener.take_failure().is_none());
        });

        let atom_cfg = AtomConfiguration::managed_policy(
            config.endpoint_cert_chain_pem.as_bytes(),
            config.endpoint_key_pem.as_bytes(),
            verify_profile.clone(),
            ns.clone(),
        )?
        .with_limits(Limits::default())?;
        let atom_gate = AtomHoldGate::new();
        let atom_handler = GatedAtomHandler {
            inner: managed_atom_handler(ns, verify_profile, backend)?,
            gate: Arc::clone(&atom_gate),
        };
        let atom_sock = TcpListener::bind("127.0.0.1:0").await?;
        let mut atom_listener =
            HttpsListener::with_handler(atom_sock, atom_cfg, Arc::new(atom_handler));
        let atom_addr = atom_listener.local_addr()?;
        let atom_retire = atom_listener.retirement_handle();
        let atom_task = tokio::spawn(async move {
            atom_listener.serve().await;
            atom_listener.finish().await;
            assert!(atom_listener.take_failure().is_none());
        });

        Ok(Self {
            native_addr,
            atom_addr,
            atom_gate,
            native_retire,
            atom_retire,
            native_task,
            atom_task,
        })
    }

    pub(super) async fn stop(self) -> TestResult {
        self.native_retire.request();
        self.atom_retire.request();
        timeout(Duration::from_secs(10), self.native_task).await??;
        timeout(Duration::from_secs(10), self.atom_task).await??;
        Ok(())
    }
}

pub(super) async fn connect_native_channel(addr: SocketAddr, ca_pem: &str) -> TestResult<Channel> {
    let channel = Endpoint::from_shared(format!("https://{addr}"))?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(ca_pem))
                .domain_name("localhost"),
        )?
        .connect()
        .await?;
    Ok(channel)
}

pub(super) fn bearer_req<T>(body: T, token: &str) -> Request<T> {
    let mut req = Request::new(body);
    req.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    req
}

pub(super) struct AtomHttpResponse {
    pub(super) status: u16,
    pub(super) headers: BTreeMap<String, String>,
    pub(super) body: Vec<u8>,
}

pub(super) async fn atom_http(
    addr: SocketAddr,
    ca_der: &CertificateDer<'static>,
    method: &str,
    target: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> TestResult<AtomHttpResponse> {
    let mut roots = RootCertStore::empty();
    roots.add(ca_der.clone())?;
    let mut tls_cfg =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
    tls_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = TlsConnector::from(Arc::new(tls_cfg));
    let tcp = TcpStream::connect(addr).await?;
    let mut tls = connector
        .connect(ServerName::try_from("localhost")?, tcp)
        .await?;

    let mut wire =
        format!("{method} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(token) = token {
        wire.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !body.is_empty() {
        wire.push_str("Content-Type: application/atom+xml; charset=utf-8\r\n");
        wire.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    for (name, value) in extra_headers {
        wire.push_str(&format!("{name}: {value}\r\n"));
    }
    wire.push_str("\r\n");

    tls.write_all(wire.as_bytes()).await?;
    if !body.is_empty() {
        // The server may reply (401/413) and close before draining an
        // unauthenticated or oversized body.
        let _ = tls.write_all(body).await;
    }
    let _ = tls.flush().await;

    let mut raw = Vec::new();
    let _ = tls.read_to_end(&mut raw).await;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("incomplete HTTP response")?;
    let head = std::str::from_utf8(&raw[..split])?;
    let body = raw[split + 4..].to_vec();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("missing status line")?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or("missing status code")?
        .parse()?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    Ok(AtomHttpResponse {
        status,
        headers,
        body,
    })
}

pub(super) fn wire_policy_to_redacted(wire: wire::NamespacePolicy) -> RedactedPolicyView {
    RedactedPolicyView {
        cluster: wire.cluster,
        group: wire.group,
        namespace: wire.namespace,
        namespace_root: wire.namespace_root,
        verify_profile_id: wire.verify_profile_id,
        revision: wire.revision,
        steward_ids: wire.steward_ids,
        bindings: wire
            .bindings
            .into_iter()
            .map(|b| auth::policy_admin::RedactedBindingView {
                binding_id: b.binding_id,
                principal_digest: b.principal_digest.try_into().expect("32-byte digest"),
                is_steward: b.is_steward,
                epoch: b.epoch,
                active: b.active,
                grants: b
                    .grants
                    .into_iter()
                    .map(|g| auth::policy_admin::RedactedGrantView {
                        scope: g.scope,
                        role: match wire::PolicyOperationalRole::try_from(g.role).unwrap() {
                            wire::PolicyOperationalRole::Send => OperationalRole::Send,
                            wire::PolicyOperationalRole::Listen => OperationalRole::Listen,
                            wire::PolicyOperationalRole::EntityManage => {
                                OperationalRole::EntityManage
                            }
                            wire::PolicyOperationalRole::Unspecified => {
                                panic!("unexpected unspecified role")
                            }
                        },
                    })
                    .collect(),
            })
            .collect(),
    }
}

pub(super) fn assert_no_secrets_in_bytes(bytes: &[u8], forbidden: &[&str]) {
    let text = String::from_utf8_lossy(bytes);
    for secret in forbidden {
        assert!(
            !text.contains(secret),
            "forbidden secret/principal fragment {secret:?} leaked into reply"
        );
    }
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

pub(super) fn assert_persisted_stores_identical(
    config: &ClusterFixtureConfig,
    verify_profile: &VerifyProfile,
    expected_revision: u64,
    forbidden_secrets: &[&str],
) -> TestResult {
    let ns = namespace();
    let expected_authority = ManagedPolicyProfile::new(&config.identity(), verify_profile.clone())?
        .authority()
        .clone();
    let policy_key = keys::namespace_policy(&ns);
    let mut reference: Option<Vec<u8>> = None;

    for voter_id in 1..=3u64 {
        let store = ConsensusFjallStore::reopen(config.store_dir(voter_id))?;
        let raw = store
            .get(&policy_key)?
            .expect("missing persisted 0x17 namespace policy record");
        if let Some(prev) = &reference {
            assert_eq!(prev, &raw, "voter {voter_id} 0x17 record diverged");
        } else {
            let decoded = NamespacePolicyRecord::decode(&raw)?;
            assert_eq!(decoded.authority(), &expected_authority);
            assert_eq!(decoded.revision().get(), expected_revision);
            reference = Some(raw);
        }

        let all_rows = scan_all_rows(&store);
        let mut logical_rows = Vec::new();
        for (k, v) in &all_rows {
            for secret in forbidden_secrets {
                assert!(
                    !v.windows(secret.len()).any(|w| w == secret.as_bytes()),
                    "secret fragment leaked to Fjall store on voter {voter_id}"
                );
            }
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

pub(super) async fn wait_for_applied(voters: &[&RunningVoter], min_applied: u64) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if voters
            .iter()
            .all(|v| v.replica.status().applied_raft >= min_applied)
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                format!("timed out waiting for all voters to apply >= {min_applied}").into(),
            );
        }
        for voter in voters {
            if voter.replica.driver_status().role == Role::Leader {
                timeout_at(deadline, voter.replica.tick()?.wait()).await??;
            }
        }
        sleep(Duration::from_millis(25)).await;
    }
}

pub(super) async fn enroll_native_binding(
    client: &mut NamespacePolicyServiceClient<Channel>,
    expected_rev: u64,
    subject: &str,
    scope: &str,
    role: wire::PolicyOperationalRole,
    token: &str,
) -> TestResult<(u64, u64)> {
    let receipt = client
        .enroll_binding(bearer_req(
            wire::EnrollBindingRequest {
                namespace: "tenant".into(),
                expected_revision: expected_rev,
                principal: Some(wire::PolicyPrincipal {
                    issuer: ISSUER.into(),
                    subject: subject.into(),
                }),
                grants: vec![wire::PolicyGrant {
                    scope: scope.into(),
                    role: role.into(),
                }],
            },
            token,
        ))
        .await?
        .into_inner();
    Ok((receipt.revision, receipt.binding_id.unwrap()))
}

pub(super) async fn assert_production_and_closed_defaults_intact(
    tmp_root: &Path,
    config: &ClusterFixtureConfig,
    verify_profile: &VerifyProfile,
    steward_jwt: &str,
) -> TestResult {
    // 1. Production mode remains strictly unactivated.
    assert_eq!(
        open(
            ClusterConfig {
                mode: DeploymentMode::Production,
                voters: 3,
            },
            StorageChoice::Durable {
                directory: tmp_root.join("prod-refused"),
            },
        )
        .err(),
        Some(StartupError::ReplicationUnavailableInProduction)
    );
    // 2. Default Atom listener (`HttpsListener::new` -> `ClosedRoutes`) keeps
    // `/$switchyard/namespace-policy` strictly closed (`501 Not Implemented`).
    let atom_cfg = AtomConfiguration::new(
        config.endpoint_cert_chain_pem.as_bytes(),
        config.endpoint_key_pem.as_bytes(),
        verify_profile.jwt_policy().clone(),
        namespace(),
        verify_profile.namespace_root().clone(),
    )?;
    let sock = TcpListener::bind("127.0.0.1:0").await?;
    let mut closed = HttpsListener::new(sock, atom_cfg);
    let closed_addr = closed.local_addr()?;
    let retire = closed.retirement_handle();
    let task = tokio::spawn(async move {
        closed.serve().await;
        closed.finish().await;
        assert!(closed.take_failure().is_none());
    });
    let resp = atom_http(
        closed_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_POLICY_TARGET,
        Some(steward_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(resp.status, 501);
    retire.request();
    timeout(Duration::from_secs(5), task).await??;
    Ok(())
}
