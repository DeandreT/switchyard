//! Behavioral proof #2 for issue #534:
//! `namespace_policy_retained_cbs_revocation`
//!
//! Exercises a real TLS `AmqpListener` configured with
//! `SharedAccessAuthentication::managed_jwt`, real AMQP 1.0 `$cbs` JWT
//! authorization and retained Sender/Receiver links, backed by a real 3-voter
//! managed `PrimaryOwner` / `PrimaryRouter` quorum over Fjall stores.
//!
//! Proves:
//! - Managed listener disables SASL `PLAIN`, CBS SAS tokens, and AMQP
//!   `$management` links;
//! - Before revocation: retained Sender/Receiver links over TLS send, receive
//!   (PeekLock), and settle (`Complete`) cleanly through quorum;
//! - Ingress-queued operation whose credential expires against owner
//!   `PrimaryClock` before the barrier fails pre-admission with
//!   `CredentialExpired` (zero Raft append / zero ordinal advance);
//! - Ordered outcomes across revocation index `R`:
//!   - `I < R` commits & applies once,
//!   - `R` commits revocation (`epoch 1 -> 2`),
//!   - `I' > R` commits after `R` and hits the deterministic refusal
//!     checkpoint advancing the `0xF1` ordinal with zero business effect,
//!   - subsequent authorized operation succeeds cleanly after checkpoint;
//! - Prompt detachment & cleanup custody of retained AMQP links even while
//!   their JWT remains unexpired;
//! - Post-revocation stale CBS refresh, principal-switch refresh, and link
//!   reattach are refused;
//! - Unaffected principal on a separate retained TLS connection continues
//!   sending, receiving, and settling cleanly;
//! - Explicit `RegrantBinding` advances epoch (`2 -> 3`), never silently
//!   revives old epoch-1 links/actors (`BindingEpochMismatch`), and allows a
//!   fresh CBS authorization and fresh links at epoch 3.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use amqp::{
    ApplicationProperties, Body, ClientConnection as Connection, ClientReceiver as Receiver,
    ClientSender as Sender, ClientSession as Session, Message, Outcome, Properties, SaslInit,
    Symbol, Value,
};
use auth::{
    JwtPolicy, ResourceScope,
    policy_admin::{
        BindingEpoch, CanonicalGrant, NamespacePolicyRecord, OperationalRole, PolicyAdminError,
        PolicyMutation, PolicyRevision, StewardCommand, VerifyProfile, VerifyProfileId,
    },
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
            ManagedSubmissionOutcome, PolicyMutationOutcome,
        },
        primary::{
            PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica, PrimaryRouter, ReadQuery,
            ReadValue,
        },
    },
};
use domain::{
    Command, CommandKind, CommandOutcome, DurableProposal, EntityBinding, EntityPath,
    IndexedApplyOutcome, ManagedProposal, NamespaceName, QueueConfig, Timestamp,
};
use protocol_amqp::{
    AmqpListener, AmqpListenerExit, AmqpListenerFailure, Broker, BrokerRejection, CBS_NODE,
    ManagedConnectionActor, ManagedPolicySource, SharedAccessAuthentication, tls_server_config,
};
use rcgen::{
    CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair, KeyUsagePurpose, SanType,
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::json;
use storage::ConsensusFjallStore;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tokio_rustls::TlsConnector;

const WAIT: Duration = Duration::from_secs(20);
const HOST: &str = "tenant.servicebus.windows.net";
const ROOT: &str = "amqps://tenant.servicebus.windows.net";
const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
const ISSUER: &str = "https://issuer.example/";
const AUDIENCE: &str = "urn:switchyard:tenant";
const JWT_TOKEN_TYPE: &str = "jwt";
const SAS_TOKEN_TYPE: &str = "servicebus.windows.net:sastoken";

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
    Instant::now() + WAIT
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
            {"subject": "bob", "scope": ROOT, "permissions": ["send", "listen"]},
            {"subject": "short-lived", "scope": ROOT, "permissions": ["send", "listen"]}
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

fn build_localhost_tls() -> (rustls::ServerConfig, TlsConnector) {
    let now = now_sec() as i64;
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    params.not_before = time::OffsetDateTime::from_unix_timestamp(now - 60).unwrap();
    params.not_after = time::OffsetDateTime::from_unix_timestamp(now + 7200).unwrap();
    params.subject_alt_names = vec![SanType::DnsName("localhost".try_into().unwrap())];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();

    let server_tls =
        tls_server_config(cert.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let client_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    (server_tls, TlsConnector::from(Arc::new(client_config)))
}

struct ProfilePolicySource {
    profile: ManagedPolicyProfile,
}

impl ManagedPolicySource for ProfilePolicySource {
    fn current_policy(&self) -> Option<Arc<NamespacePolicyRecord>> {
        self.profile.latest_observed()
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.profile.subscribe()
    }
}

#[derive(Clone)]
struct ManagedClusterBroker {
    router: PrimaryRouter,
    actor: Option<ManagedConnectionActor>,
    deliverable: Arc<Notify>,
    empty_receives: Arc<AtomicU64>,
}

impl ManagedClusterBroker {
    fn new(router: PrimaryRouter) -> Self {
        Self {
            router,
            actor: None,
            deliverable: Arc::new(Notify::new()),
            empty_receives: Arc::new(AtomicU64::new(0)),
        }
    }

    fn map_primary_error(error: PrimaryError) -> BrokerRejection {
        match error {
            PrimaryError::Policy(_) => BrokerRejection::PolicyDenied,
            PrimaryError::Read(err) => BrokerRejection::Refused(err),
            PrimaryError::Unavailable => BrokerRejection::QuorumUnavailable,
            PrimaryError::Unknown => BrokerRejection::MutationOutcomeUnknown,
            other => BrokerRejection::InvalidRequest(other.to_string()),
        }
    }

    fn map_outcome(outcome: AuthorizedMutationOutcome) -> Result<CommandOutcome, BrokerRejection> {
        match outcome {
            AuthorizedMutationOutcome::PolicyRefused(_) => Err(BrokerRejection::PolicyDenied),
            AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(ok)) => Ok(ok),
            AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Refused(err)) => {
                Err(BrokerRejection::Refused(err))
            }
            AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::AlreadyApplied) => {
                Err(BrokerRejection::MutationOutcomeUnknown)
            }
        }
    }

    fn role_hint(kind: &CommandKind) -> OperationalRole {
        match kind {
            CommandKind::Send { .. }
            | CommandKind::SendBatch { .. }
            | CommandKind::SendContent { .. }
            | CommandKind::SendContentBatch { .. }
            | CommandKind::PublishSessionContent { .. }
            | CommandKind::CancelScheduled { .. } => OperationalRole::Send,
            CommandKind::CreateQueue { .. }
            | CommandKind::UpdateQueue { .. }
            | CommandKind::CreateTopic { .. }
            | CommandKind::UpdateTopic { .. }
            | CommandKind::CreateSubscription { .. }
            | CommandKind::UpdateSubscription { .. }
            | CommandKind::CreateRule { .. }
            | CommandKind::CreateRuleWithAction { .. }
            | CommandKind::DeleteRule { .. }
            | CommandKind::ListRules { .. } => OperationalRole::EntityManage,
            _ => OperationalRole::Listen,
        }
    }

    fn is_delivery_producer(kind: &CommandKind) -> bool {
        matches!(
            kind,
            CommandKind::Send { .. }
                | CommandKind::SendBatch { .. }
                | CommandKind::SendContent { .. }
                | CommandKind::SendContentBatch { .. }
                | CommandKind::PublishSessionContent { .. }
                | CommandKind::Abandon { .. }
                | CommandKind::AbandonWithPatch { .. }
        )
    }
}

impl Broker for ManagedClusterBroker {
    fn for_managed_connection(&self, actor: ManagedConnectionActor) -> Self {
        Self {
            router: self.router.clone(),
            actor: Some(actor),
            deliverable: Arc::clone(&self.deliverable),
            empty_receives: Arc::clone(&self.empty_receives),
        }
    }

    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, BrokerRejection> {
        let Some(handle) = self.actor.as_ref() else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let Some(actor) = handle
            .actor_for_entity(entity.as_str(), OperationalRole::Send)
            .or_else(|| handle.latest_actor())
        else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let read = self
            .router
            .read_authorized(&namespace, ReadQuery::BindEntity(entity), actor, deadline())
            .await
            .map_err(Self::map_primary_error)?;
        match read.value {
            ReadValue::Binding(binding) => Ok(binding),
            _ => Err(BrokerRejection::Unavailable("unexpected read value".into())),
        }
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let Some(handle) = self.actor.as_ref() else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let Some(actor) = handle
            .actor_for_entity(binding.target().as_str(), Self::role_hint(&kind))
            .or_else(|| handle.latest_actor())
        else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let notify = Self::is_delivery_producer(&kind);
        let result = self
            .router
            .propose_bound_authorized(binding, kind, actor, deadline())
            .await
            .map_err(Self::map_primary_error)?;
        let outcome = Self::map_outcome(result.outcome)?;
        if matches!(outcome, CommandOutcome::Received(None)) {
            self.empty_receives.fetch_add(1, Ordering::SeqCst);
        }
        if notify {
            self.deliverable.notify_waiters();
        }
        Ok(outcome)
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let Some(handle) = self.actor.as_ref() else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let Some(actor) = handle
            .actor_for_entity(entity.as_str(), Self::role_hint(&kind))
            .or_else(|| handle.latest_actor())
        else {
            return Err(BrokerRejection::PolicyDenied);
        };
        let notify = Self::is_delivery_producer(&kind);
        let result = self
            .router
            .propose_authorized(&namespace, entity, kind, actor, deadline())
            .await
            .map_err(Self::map_primary_error)?;
        let outcome = Self::map_outcome(result.outcome)?;
        if matches!(outcome, CommandOutcome::Received(None)) {
            self.empty_receives.fetch_add(1, Ordering::SeqCst);
        }
        if notify {
            self.deliverable.notify_waiters();
        }
        Ok(outcome)
    }

    async fn deliverable(&self, _: &NamespaceName, _: &EntityPath) {
        self.deliverable.notified().await;
    }
}

async fn wait_for(label: &str, condition: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {label}"));
}

async fn connect_tls_anonymous(
    address: SocketAddr,
    tls: &TlsConnector,
    container_id: &str,
) -> Connection {
    let tcp = TcpStream::connect(address).await.unwrap();
    let stream = tls
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            tcp,
        )
        .await
        .unwrap();
    Connection::builder()
        .container_id(container_id)
        .sasl(SaslInit {
            mechanism: Symbol::from("ANONYMOUS"),
            initial_response: None,
            hostname: Some(HOST.into()),
        })
        .open_with_stream(stream)
        .await
        .unwrap()
}

async fn put_token(
    session: &mut Session,
    req_id: &str,
    reply_addr: &str,
    token_type: &str,
    resource: &str,
    token: String,
) -> i32 {
    let mut requests = Sender::attach(session, format!("cbs-req-{req_id}"), CBS_NODE)
        .await
        .unwrap();
    let mut replies = Receiver::builder()
        .name(format!("cbs-rep-{req_id}"))
        .source(CBS_NODE)
        .target(reply_addr)
        .attach(session)
        .await
        .unwrap();
    requests
        .send(
            Message::builder()
                .properties(Properties {
                    message_id: Some(req_id.into()),
                    reply_to: Some(reply_addr.into()),
                    ..Properties::default()
                })
                .application_properties(
                    ApplicationProperties::builder()
                        .insert("operation", "put-token")
                        .insert("type", token_type)
                        .insert("name", resource)
                        .build(),
                )
                .body(Body::Value(Value::String(token)))
                .build(),
        )
        .await
        .unwrap();
    let reply = timeout(WAIT, replies.recv()).await.unwrap().unwrap();
    let properties = reply.message().application_properties.as_ref().unwrap();
    let Some(Value::Int(status)) = properties.get("status-code") else {
        panic!("missing status-code in CBS reply");
    };
    let status = *status;
    replies.accept(&reply).await.unwrap();
    requests.close().await.unwrap();
    replies.close().await.unwrap();
    status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_policy_retained_cbs_revocation() {
    let base_sec = now_sec();
    let clock_ms = Arc::new(AtomicU64::new(base_sec * 1_000));
    let verify_profile = build_verify_profile();

    // 1. Start a real 3-voter managed consensus quorum backed by Fjall stores.
    let dir = tempfile::tempdir().unwrap();
    let sockets: [_; 3] =
        std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let ns = namespace();
    let identity = ConsensusIdentity::new(
        "amqp-revocation-cluster".into(),
        "amqp-group-1".into(),
        ns.clone(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: sockets[i].local_addr().unwrap(),
        }),
    )
    .unwrap();
    drop(sockets);
    let profile = ManagedPolicyProfile::new(&identity, verify_profile.clone()).unwrap();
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
    let mut replicas = Vec::new();
    let mut owners: Vec<JoinHandle<PrimaryOwner>> = Vec::new();
    for i in 0..3usize {
        let clock_ref = Arc::clone(&clock_ms);
        let clock = PrimaryClock::new(
            move || Timestamp::from_millis(clock_ref.load(Ordering::SeqCst)),
            500,
        );
        let store_path = dir.path().join(format!("store-{i}"));
        let (mut owner, replica) = PrimaryOwner::bind_managed(
            identity.clone(),
            i as u64 + 1,
            options.clone(),
            limits,
            clock,
            true,
            profile.clone(),
            || ConsensusFjallStore::open(store_path),
        )
        .await
        .unwrap();
        replicas.push(replica);
        owners.push(tokio::spawn(async move {
            let _ = owner.run().await;
            owner
        }));
    }
    let replicas: [PrimaryReplica; 3] = replicas.try_into().ok().expect("three replicas");
    replicas[0].campaign().unwrap().wait().await.unwrap();
    wait_for("leader elected", || {
        let s = replicas[0].driver_status();
        s.role == Role::Leader && s.leader_id == 1 && s.applied >= 1
    })
    .await;
    let router = PrimaryRouter::new(identity.clone(), replicas.clone(), 1).unwrap();

    // 2. Bootstrap policy & enroll admin (EntityManage), alice (Send+Listen),
    //    bob (Send+Listen), and short-lived (Send+Listen), then create queue `orders`.
    let authority = profile.authority().clone();
    let root_scope = ResourceScope::parse(ROOT).unwrap();
    let orders_scope = ResourceScope::parse(ORDERS).unwrap();
    let steward_jwt = sign_jwt("steward", base_sec - 60, base_sec + 3000);
    let steward_actor = verify_profile
        .authenticate_jwt(&steward_jwt, base_sec)
        .unwrap();

    let boot = router
        .bootstrap_namespace_policy(
            &ns,
            authority,
            vec![verify_profile.principal_for_subject("steward").unwrap()],
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        boot.outcome,
        PolicyMutationOutcome::Applied(r) if r.revision == PolicyRevision::INITIAL
    ));

    let enroll = |rev: u64, subject: &str, roles: &[OperationalRole]| {
        let grants = roles
            .iter()
            .map(|&role| CanonicalGrant::new(&root_scope, orders_scope.clone(), role).unwrap())
            .collect();
        let principal = verify_profile.principal_for_subject(subject).unwrap();
        let router = router.clone();
        let ns = ns.clone();
        let steward_actor = steward_actor.clone();
        async move {
            let res = router
                .mutate_namespace_policy(
                    &ns,
                    steward_actor,
                    StewardCommand::EnrollBinding {
                        expected_revision: PolicyRevision::new(rev).unwrap(),
                        principal,
                        grants,
                    },
                    deadline(),
                )
                .await
                .unwrap();
            let PolicyMutationOutcome::Applied(receipt) = res.outcome else {
                panic!("enroll failed: {:?}", res.outcome);
            };
            (receipt.revision.get(), receipt.binding_id.unwrap())
        }
    };
    let (rev, _admin_id) = enroll(1, "admin", &[OperationalRole::EntityManage]).await;
    let (rev, alice_id) = enroll(
        rev,
        "alice",
        &[OperationalRole::Send, OperationalRole::Listen],
    )
    .await;
    let (rev, _bob_id) = enroll(
        rev,
        "bob",
        &[OperationalRole::Send, OperationalRole::Listen],
    )
    .await;
    let (rev, _short_id) = enroll(
        rev,
        "short-lived",
        &[OperationalRole::Send, OperationalRole::Listen],
    )
    .await;

    let admin_actor = verify_profile
        .authenticate_jwt(&sign_jwt("admin", base_sec - 60, base_sec + 3000), base_sec)
        .unwrap();
    let created = router
        .propose_authorized(
            &ns,
            EntityPath::new("orders").unwrap(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            admin_actor,
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        created.outcome,
        AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
            CommandOutcome::QueueCreated
        ))
    );

    // 3. Prove ingress-queued operation expiring against owner PrimaryClock
    //    before the barrier fails pre-admission with CredentialExpired (zero ordinal advance).
    let short_jwt = sign_jwt("short-lived", base_sec - 10, base_sec + 30);
    let short_actor = verify_profile
        .authenticate_jwt(&short_jwt, base_sec)
        .unwrap();
    // Valid at base_sec:
    assert!(
        router
            .read_authorized(
                &ns,
                ReadQuery::BindEntity(EntityPath::new("orders").unwrap()),
                short_actor.clone(),
                deadline(),
            )
            .await
            .is_ok()
    );
    let ordinal_before_expiry = replicas[0].status().applied_ordinal;
    // Advance owner PrimaryClock past short_actor's +30s expiry (+60s still leaves alice/bob/steward live!):
    clock_ms.store((base_sec + 60) * 1_000, Ordering::SeqCst);
    assert_eq!(
        router
            .read_authorized(
                &ns,
                ReadQuery::BindEntity(EntityPath::new("orders").unwrap()),
                short_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::CredentialExpired)
    );
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::Send {
                    message_id: "expired-before-barrier".into(),
                    body: b"expired".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
                short_actor,
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::CredentialExpired)
    );
    assert_eq!(
        replicas[0].status().applied_ordinal,
        ordinal_before_expiry,
        "pre-admission expiry refusal must not append to Raft or advance ordinal"
    );

    // 4. Start the real TLS AmqpListener with managed_jwt backed by the 3-voter quorum!
    let (server_tls, client_tls) = build_localhost_tls();
    let broker = ManagedClusterBroker::new(router.clone());
    let policy_source = Arc::new(ProfilePolicySource {
        profile: profile.clone(),
    });
    let auth_cfg =
        SharedAccessAuthentication::managed_jwt(verify_profile.clone(), policy_source).unwrap();
    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = tcp_listener.local_addr().unwrap();
    let mut service = AmqpListener::new(broker.clone(), ns.clone())
        .with_tls(server_tls)
        .with_shared_access_authentication(auth_cfg)
        .into_tcp_service(tcp_listener);

    let scenario = async {
        // 4a. Managed listener refuses SASL PLAIN!
        let plain_tcp = TcpStream::connect(address).await.unwrap();
        let plain_tls = client_tls
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                plain_tcp,
            )
            .await
            .unwrap();
        let plain_open = Connection::builder()
            .container_id("plain-denied")
            .sasl(SaslInit {
                mechanism: Symbol::from("PLAIN"),
                initial_response: Some(b"\0steward\0secret".to_vec().into()),
                hostname: Some(HOST.into()),
            })
            .open_with_stream(plain_tls)
            .await;
        assert!(
            plain_open.is_err(),
            "managed listener must reject SASL PLAIN"
        );

        // 4b. Open TLS AMQP connection for alice; CBS rejects SAS token!
        let mut alice_conn = connect_tls_anonymous(address, &client_tls, "alice-conn").await;
        let mut alice_session = Session::begin(&mut alice_conn).await.unwrap();
        assert_eq!(
            put_token(
                &mut alice_session,
                "sas-denied",
                "alice-reply",
                SAS_TOKEN_TYPE,
                ORDERS,
                "SharedAccessSignature sr=amqps%3A%2F%2Ftenant.servicebus.windows.net%2Forders&sig=bad&se=9999999999&skn=root".into(),
            )
            .await,
            401,
            "managed CBS must refuse SAS tokens"
        );

        // 4c. Authenticate alice with unexpired RS256 JWT (exp = base_sec + 3000).
        let alice_jwt = sign_jwt("alice", base_sec - 60, base_sec + 3000);
        let bob_jwt = sign_jwt("bob", base_sec - 60, base_sec + 3000);
        assert_eq!(
            put_token(
                &mut alice_session,
                "alice-jwt-1",
                "alice-reply",
                JWT_TOKEN_TYPE,
                ORDERS,
                alice_jwt.clone(),
            )
            .await,
            202
        );

        // Managed mode disables AMQP `$management` links!
        let mut mgmt_sender =
            Sender::attach(&mut alice_session, "alice-mgmt", "orders/$management")
                .await
                .unwrap();
        assert!(
            timeout(
                WAIT,
                mgmt_sender.send(
                    Message::builder()
                        .body(Body::Value(Value::String("denied".into())))
                        .build(),
                )
            )
            .await
            .unwrap()
            .is_err(),
            "managed mode must disable AMQP $management links"
        );

        // 4d. Before revocation: alice sends, receives (PeekLock), and settles Complete!
        let mut alice_sender = Sender::attach(&mut alice_session, "alice-send", "orders")
            .await
            .unwrap();
        let mut alice_receiver = Receiver::attach(&mut alice_session, "alice-recv", "orders")
            .await
            .unwrap();
        assert!(matches!(
            timeout(
                WAIT,
                alice_sender.send(
                    Message::builder()
                        .properties(Properties {
                            message_id: Some("alice-before".into()),
                            ..Properties::default()
                        })
                        .body(Body::Value(Value::String("before-revoke".into())))
                        .build(),
                )
            )
            .await
            .unwrap()
            .unwrap(),
            Outcome::Accepted(_)
        ));
        let delivered = timeout(WAIT, alice_receiver.recv()).await.unwrap().unwrap();
        assert_eq!(
            delivered
                .message()
                .properties
                .as_ref()
                .and_then(|p| p.message_id.clone()),
            Some("alice-before".into())
        );
        timeout(WAIT, alice_receiver.accept(&delivered))
            .await
            .unwrap()
            .unwrap();

        // 4e. Connect independent unaffected principal bob on a second TLS AMQP connection
        //     and attach retained Sender + Receiver links on `orders` BEFORE revocation R.
        let mut bob_conn = connect_tls_anonymous(address, &client_tls, "bob-conn").await;
        let mut bob_session = Session::begin(&mut bob_conn).await.unwrap();
        assert_eq!(
            put_token(
                &mut bob_session,
                "bob-jwt-1",
                "bob-reply",
                JWT_TOKEN_TYPE,
                ORDERS,
                bob_jwt.clone(),
            )
            .await,
            202
        );
        let empty_before_bob = broker.empty_receives.load(Ordering::SeqCst);
        let mut bob_sender = Sender::attach(&mut bob_session, "bob-send", "orders")
            .await
            .unwrap();
        let mut bob_receiver = Receiver::attach(&mut bob_session, "bob-recv", "orders")
            .await
            .unwrap();
        // Wait for bob_receiver's initial empty Receive poll to complete and park on
        // `deliverable` so it cannot interleave with the exact I < R < I' sequence below.
        wait_for("bob receiver parked on empty queue", || {
            broker.empty_receives.load(Ordering::SeqCst) > empty_before_bob
        })
        .await;

        // 5. Ordered outcomes across revocation index R (`I < R`, `R`, `I' > R`):
        //    Submit three consecutive V16 proposals directly into the leader's
        //    Raft log for alice's pinned epoch-1 actor:
        //      I  (< R): Send("ordered-before-R") -> commits & applies once
        //      R:        RevokeBinding(alice_id)  -> commits revocation (epoch 1 -> 2)
        //      I' (> R): Send("ordered-after-R")  -> commits deterministic refusal
        //                                            checkpoint advancing ordinal with
        //                                            ZERO business effect!
        let alice_pinned_epoch1 = verify_profile
            .authenticate_jwt(&alice_jwt, base_sec)
            .unwrap()
            .with_pinned_binding(alice_id, BindingEpoch::INITIAL);
        let alice_evidence = alice_pinned_epoch1.encode_evidence().unwrap();
        let leader_term = replicas[0].driver_status().term;
        let t_base = clock_ms.load(Ordering::SeqCst);

        let p_before = ManagedProposal::authorized_command(
            alice_evidence.clone(),
            DurableProposal::unbound(Command::new(
                ns.clone(),
                EntityPath::new("orders").unwrap(),
                Timestamp::from_millis(t_base + 1),
                CommandKind::Send {
                    message_id: "ordered-before-R".into(),
                    body: b"before-R".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )),
        )
        .unwrap();
        let p_revoke = ManagedProposal::policy_mutation(
            ns.clone(),
            Timestamp::from_millis(t_base + 2),
            PolicyMutation::Steward {
                actor: steward_actor.clone(),
                command: StewardCommand::RevokeBinding {
                    expected_revision: PolicyRevision::new(rev).unwrap(),
                    binding_id: alice_id,
                },
            }
            .encode()
            .unwrap(),
        )
        .unwrap();
        let p_after = ManagedProposal::authorized_command(
            alice_evidence,
            DurableProposal::unbound(Command::new(
                ns.clone(),
                EntityPath::new("orders").unwrap(),
                Timestamp::from_millis(t_base + 3),
                CommandKind::Send {
                    message_id: "ordered-after-R".into(),
                    body: b"after-R-must-not-enqueue".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )),
        )
        .unwrap();

        let mut r_before = replicas[0].submit_managed(&p_before, leader_term).unwrap();
        let mut r_revoke = replicas[0].submit_managed(&p_revoke, leader_term).unwrap();
        let mut r_after = replicas[0].submit_managed(&p_after, leader_term).unwrap();

        let out_before = timeout(WAIT, r_before.wait()).await.unwrap().unwrap();
        let out_revoke = timeout(WAIT, r_revoke.wait()).await.unwrap().unwrap();
        let out_after = timeout(WAIT, r_after.wait()).await.unwrap().unwrap();

        let (before_idx, before_ord, before_seq) = match out_before {
            ManagedSubmissionOutcome::Command(res) => match res.outcome {
                IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) => {
                    (res.raft_index, res.application_ordinal, sequence)
                }
                other => panic!("expected Sent for I < R: {other:?}"),
            },
            other => panic!("expected Command for I < R: {other:?}"),
        };
        let (revoke_idx, revoke_ord, rev_after_revoke) = match out_revoke {
            ManagedSubmissionOutcome::PolicyMutation(res) => match res.outcome {
                PolicyMutationOutcome::Applied(receipt) => {
                    assert_eq!(receipt.binding_id, Some(alice_id));
                    assert_eq!(receipt.binding_epoch, Some(BindingEpoch::new(2).unwrap()));
                    (
                        res.raft_index,
                        res.application_ordinal,
                        receipt.revision.get(),
                    )
                }
                other => panic!("expected Applied revocation for R: {other:?}"),
            },
            other => panic!("expected PolicyMutation for R: {other:?}"),
        };
        assert!(before_idx < revoke_idx);
        assert_eq!(revoke_ord, before_ord + 1);

        match out_after {
            ManagedSubmissionOutcome::AuthorizedPolicyRefused {
                raft_index,
                application_ordinal,
                error,
                ..
            } => {
                assert!(raft_index > revoke_idx);
                assert_eq!(
                    application_ordinal,
                    revoke_ord + 1,
                    "committed refusal at I' > R must advance 0xF1 ordinal checkpoint"
                );
                assert_eq!(error, PolicyAdminError::BindingEpochMismatch);
            }
            other => panic!("expected deterministic AuthorizedPolicyRefused at I' > R: {other:?}"),
        }

        // Subsequent authorized operation by bob succeeds cleanly after the refusal checkpoint!
        let bob_actor = verify_profile.authenticate_jwt(&bob_jwt, base_sec).unwrap();
        let bob_after_cp = router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::Send {
                    message_id: "bob-after-checkpoint".into(),
                    body: b"after-cp".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
                bob_actor.clone(),
                deadline(),
            )
            .await
            .unwrap();
        let AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
            CommandOutcome::Sent {
                sequence: bob_after_seq,
            },
        )) = bob_after_cp.outcome
        else {
            panic!("expected bob send after checkpoint to succeed");
        };
        assert_eq!(
            bob_after_cp.application_ordinal,
            revoke_ord + 2,
            "subsequent operation must proceed right after refusal checkpoint"
        );
        // Confirm ONLY `before_seq` and `bob_after_seq` exist in `orders` (NEVER `ordered-after-R`!).
        let ReadValue::ReadySequences(seqs) = router
            .read_authorized(
                &ns,
                ReadQuery::ReadySequences {
                    entity: EntityPath::new("orders").unwrap(),
                    limit: 16,
                },
                bob_actor,
                deadline(),
            )
            .await
            .unwrap()
            .value
        else {
            panic!("expected ReadySequences");
        };
        assert_eq!(seqs, vec![before_seq, bob_after_seq]);

        // 6. Prompt detachment of alice's retained AMQP links even though alice's JWT
        //    is still unexpired (~50 minutes left)!
        assert!(
            timeout(WAIT, alice_receiver.recv())
                .await
                .expect("revoked receiver link must detach promptly")
                .is_err(),
            "revoked retained receiver must fail"
        );
        assert!(
            timeout(
                WAIT,
                alice_sender.send(
                    Message::builder()
                        .body(Body::Value(Value::String("after-revoke-send".into())))
                        .build(),
                )
            )
            .await
            .expect("revoked sender link must detach promptly")
            .is_err(),
            "revoked retained sender must fail"
        );

        // 7. Post-revocation refusals on alice's retained connection:
        //    - stale refresh with alice's unexpired JWT -> 401
        //    - principal switch attempt using bob's valid JWT -> 401
        //    - reattaching a new sender/receiver link -> denied
        assert_eq!(
            put_token(
                &mut alice_session,
                "alice-stale-refresh",
                "alice-reply",
                JWT_TOKEN_TYPE,
                ORDERS,
                alice_jwt.clone(),
            )
            .await,
            401,
            "stale CBS refresh cannot resurrect a revoked binding"
        );
        assert_eq!(
            put_token(
                &mut alice_session,
                "alice-switch-to-bob",
                "alice-reply",
                JWT_TOKEN_TYPE,
                ORDERS,
                bob_jwt.clone(),
            )
            .await,
            401,
            "retained connection cannot switch principal on CBS refresh"
        );
        let mut reattach_sender = Sender::attach(&mut alice_session, "alice-reattach", "orders")
            .await
            .unwrap();
        assert!(
            timeout(
                WAIT,
                reattach_sender.send(
                    Message::builder()
                        .body(Body::Value(Value::String("reattach-denied".into())))
                        .build(),
                )
            )
            .await
            .unwrap()
            .is_err()
        );

        // 8. Unaffected principal bob drains both messages (`ordered-before-R` &
        //    `bob-after-checkpoint`) and continues sending/receiving cleanly!
        broker.deliverable.notify_waiters();
        for _ in 0..2 {
            let del = timeout(WAIT, bob_receiver.recv()).await.unwrap().unwrap();
            timeout(WAIT, bob_receiver.accept(&del))
                .await
                .unwrap()
                .unwrap();
        }
        assert!(matches!(
            timeout(
                WAIT,
                bob_sender.send(
                    Message::builder()
                        .properties(Properties {
                            message_id: Some("bob-still-live".into()),
                            ..Properties::default()
                        })
                        .body(Body::Value(Value::String("still-live".into())))
                        .build(),
                )
            )
            .await
            .unwrap()
            .unwrap(),
            Outcome::Accepted(_)
        ));
        let bob_live = timeout(WAIT, bob_receiver.recv()).await.unwrap().unwrap();
        timeout(WAIT, bob_receiver.accept(&bob_live))
            .await
            .unwrap()
            .unwrap();
        // Close bob's receiver before step 9 so alice's fresh epoch-3 receiver deterministically
        // receives her own message without competing for deliveries on `orders`.
        let _ = bob_sender.close().await;
        let _ = bob_receiver.close().await;
        let _ = bob_session.end().await;
        let _ = bob_conn.close().await;

        // 9. Explicit RegrantBinding advances epoch (2 -> 3):
        //    - old epoch-1 pinned actor NEVER silently revives (BindingEpochMismatch)
        //    - fresh CBS authorization + fresh links at epoch 3 succeed!
        let regrant = router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::RegrantBinding {
                    expected_revision: PolicyRevision::new(rev_after_revoke).unwrap(),
                    binding_id: alice_id,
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
            .await
            .unwrap();
        let PolicyMutationOutcome::Applied(regrant_receipt) = regrant.outcome else {
            panic!("expected regrant to apply");
        };
        assert_eq!(
            regrant_receipt.binding_epoch,
            Some(BindingEpoch::new(3).unwrap())
        );

        // Old epoch-1 actor stays dead!
        assert_eq!(
            router
                .propose_authorized(
                    &ns,
                    EntityPath::new("orders").unwrap(),
                    CommandKind::Send {
                        message_id: "old-epoch-1-dead".into(),
                        body: b"stale".to_vec(),
                        time_to_live_millis: None,
                        session_id: None,
                        scheduled_enqueue_at: None,
                        envelope: None,
                    },
                    alice_pinned_epoch1,
                    deadline(),
                )
                .await
                .unwrap_err(),
            PrimaryError::Policy(PolicyAdminError::BindingEpochMismatch),
            "regrant must not silently revive old epoch-1 pinned links/actors"
        );

        // Fresh TLS AMQP connection + fresh CBS put-token + fresh links at epoch 3 succeed!
        let mut alice_fresh_conn =
            connect_tls_anonymous(address, &client_tls, "alice-epoch3-conn").await;
        let mut alice_fresh_session = Session::begin(&mut alice_fresh_conn).await.unwrap();
        assert_eq!(
            put_token(
                &mut alice_fresh_session,
                "alice-epoch3-jwt",
                "alice-e3-reply",
                JWT_TOKEN_TYPE,
                ORDERS,
                alice_jwt,
            )
            .await,
            202
        );
        let mut alice_e3_sender =
            Sender::attach(&mut alice_fresh_session, "alice-e3-send", "orders")
                .await
                .unwrap();
        let mut alice_e3_receiver =
            Receiver::attach(&mut alice_fresh_session, "alice-e3-recv", "orders")
                .await
                .unwrap();
        assert!(matches!(
            timeout(
                WAIT,
                alice_e3_sender.send(
                    Message::builder()
                        .properties(Properties {
                            message_id: Some("alice-epoch-3".into()),
                            ..Properties::default()
                        })
                        .body(Body::Value(Value::String("epoch-3-ok".into())))
                        .build(),
                )
            )
            .await
            .unwrap()
            .unwrap(),
            Outcome::Accepted(_)
        ));
        let e3_del = timeout(WAIT, alice_e3_receiver.recv())
            .await
            .unwrap()
            .unwrap();
        timeout(WAIT, alice_e3_receiver.accept(&e3_del))
            .await
            .unwrap()
            .unwrap();

        let _ = alice_e3_sender.close().await;
        let _ = alice_e3_receiver.close().await;
        let _ = alice_fresh_session.end().await;
        let _ = alice_fresh_conn.close().await;
        let _ = alice_session.end().await;
        let _ = alice_conn.close().await;
    };

    tokio::select! {
        () = scenario => {}
        () = service.serve() => panic!("AMQP listener exited before scenario finished"),
    }
    timeout(WAIT, service.finish())
        .await
        .expect("listener finish timed out");
    assert!(matches!(
        service.take_exit(),
        Some(AmqpListenerExit::Complete(
            Ok(()) | Err(AmqpListenerFailure::Returned(_))
        ))
    ));

    for replica in &replicas {
        replica.retire();
    }
    for handle in owners {
        let mut owner = timeout(WAIT, handle).await.unwrap().unwrap();
        let report = owner.finish().await;
        assert_eq!((report.panics, report.listener_errors), (0, 0));
        assert!(owner.error().is_none(), "{:?}", owner.error());
    }
}
