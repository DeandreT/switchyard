//! Behavioral proof #1 for issue #534:
//! `namespace_policy_bounds_identity_and_authority`
//!
//! Exercises the real 3-voter managed `PrimaryOwner` + `PrimaryRouter` over
//! persistent Fjall stores (`ConsensusFjallStore`), covering:
//! - Canonical codec round-trip, persistence under tag `0x17`, restart reopen,
//!   opt-in `validate_complete_state_with_namespace_policy`, and fail-closed
//!   unmanaged rejection of `0x17` and V16 proposals;
//! - Malformed, unknown-version, unknown-role, non-canonical, oversized, and
//!   64-slot (tombstone-counted) / 8-grant bounds;
//! - Exact namespace, sibling-path (`orders` vs `orders-archive`), and exact
//!   `(issuer, subject)` identity separation (no issuer aliasing);
//! - One-time bootstrap, bootstrap race, and concurrent same-revision edits
//!   (deterministic `StaleRevision` refusal checkpoint advancing ordinal with
//!   zero state mutation, followed by valid edit at the new revision);
//! - Least-privilege stewardship (immutable steward, no self-elevation, no
//!   legacy Manage bypass, `EntityManage` disjoint from `Send`/`Listen`,
//!   non-disclosure on denied policy mutations);
//! - Zero secret, private key, or raw principal leakage in retained V16
//!   entries, `RedactedPolicyView`, errors, or `Debug` output.

#![recursion_limit = "256"]

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use auth::{
    JwtPolicy, ResourceScope,
    policy_admin::{
        BindingEpoch, BindingId, CanonicalGrant, MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING,
        MAX_RECORD_BYTES, NamespacePolicyRecord, OperationalRole, PolicyAdminError, PolicyMutation,
        PolicyRevision, PrincipalTuple, StewardCommand, VerifyProfile, VerifyProfileId,
    },
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use cluster::consensus::{
    ConsensusIdentity, ConsensusStore, RetainedLogLimits, Voter,
    driver::{
        DriverOptions, Role,
        application::{
            ApplicationLimits, AuthorizedMutationOutcome, ManagedPolicyProfile,
            ManagedSubmissionOutcome, PolicyMutationOutcome, PolicyMutationResult,
        },
        primary::{
            PrimaryClock, PrimaryError, PrimaryOwner, PrimaryReplica, PrimaryRouter, ReadQuery,
            ReadValue,
        },
    },
};
use domain::{
    CommandKind, CommandOutcome, DurableProposal, EntityPath, IndexedApplyOutcome, ManagedProposal,
    NamespaceName, QueueConfig, Timestamp, keys,
    snapshot_validation::{
        SnapshotCatalogError, SnapshotCompleteStateError, SnapshotStateError,
        validate_complete_state, validate_complete_state_with_namespace_policy,
    },
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::json;
use storage::{ConsensusBackend, ConsensusFjallStore};
use tokio::{
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(20);
const HOST: &str = "tenant.servicebus.windows.net";
const ROOT: &str = "amqps://tenant.servicebus.windows.net";
const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
const ORDERS_ARCHIVE: &str = "amqps://tenant.servicebus.windows.net/orders-archive";
const OTHER_ROOT: &str = "amqps://other.servicebus.windows.net";
const ISSUER: &str = "https://issuer.example/";
const AUDIENCE: &str = "urn:switchyard:tenant";
const NOW_SEC: u64 = 1_700_000_000;
const NOW_MS: u64 = NOW_SEC * 1_000;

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

fn deadline() -> Instant {
    Instant::now() + WAIT
}

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").unwrap()
}

fn sign_jwt(subject: &str, issuer: &str, iat: u64, exp: u64) -> String {
    let header = json!({"alg": "RS256", "kid": "key-1", "typ": "switchyard+jwt"});
    let claims = json!({
        "iss": issuer,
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

fn build_verify_profile(subjects: &[(&str, &str, &[&str])]) -> VerifyProfile {
    let bindings: Vec<_> = subjects
        .iter()
        .map(|(subject, scope, perms)| {
            json!({
                "subject": subject,
                "scope": scope,
                "permissions": perms,
            })
        })
        .collect();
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
        "bindings": bindings
    });
    let jwt_policy = JwtPolicy::from_json(&config.to_string()).unwrap();
    VerifyProfile::new(
        VerifyProfileId::new("offline-jwt-v1").unwrap(),
        jwt_policy,
        ResourceScope::parse(ROOT).unwrap(),
    )
    .unwrap()
}

#[derive(Clone)]
struct ManualClock {
    now_ms: Arc<AtomicU64>,
}

impl ManualClock {
    fn new(now_ms: u64) -> Self {
        Self {
            now_ms: Arc::new(AtomicU64::new(now_ms)),
        }
    }

    fn primary(&self) -> PrimaryClock {
        let now_ms = Arc::clone(&self.now_ms);
        PrimaryClock::new(
            move || Timestamp::from_millis(now_ms.load(Ordering::SeqCst)),
            500,
        )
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

// JoinSet aborts the worker if an assertion unwinds the fixture. On normal
// shutdown finish any admitted tick before retiring even the first replica.
struct LeaderHeartbeats {
    stop: oneshot::Sender<()>,
    worker: JoinSet<()>,
}

impl LeaderHeartbeats {
    fn start(leader: &PrimaryReplica) -> Self {
        let leader = leader.clone();
        let term = leader.driver_status().term;
        let (stop, mut stopped) = oneshot::channel();
        let mut worker = JoinSet::new();
        worker.spawn(async move {
            let period = DriverOptions::default().tick_interval.unwrap();
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return,
                    _ = sleep(period) => {}
                }
                let s = leader.driver_status();
                assert_eq!((s.role, s.leader_id, s.term), (Role::Leader, 1, term));
                let mut tick = leader.tick().expect("admit leader tick");
                timeout(WAIT, tick.wait())
                    .await
                    .expect("leader tick deadline")
                    .expect("complete leader tick");
                let s = leader.driver_status();
                assert_eq!((s.role, s.leader_id, s.term), (Role::Leader, 1, term));
            }
        });
        Self { stop, worker }
    }

    async fn finish(mut self) {
        let stopped = self.stop.send(());
        timeout(WAIT, self.worker.join_next())
            .await
            .expect("heartbeat shutdown deadline")
            .unwrap()
            .expect("leader heartbeats");
        stopped.expect("heartbeat worker stopped early");
    }
}

#[derive(Debug)]
enum Edit {
    Applied(u64),
    StaleCommitted,
    StaleBeforeAdmission,
    Unavailable,
    Unknown,
    OtherRefusal,
    OtherError,
}

fn summarize_edit(result: Result<PolicyMutationResult, PrimaryError>) -> Edit {
    match result {
        Ok(r) => match r.outcome {
            PolicyMutationOutcome::Applied(receipt) => Edit::Applied(receipt.revision.get()),
            PolicyMutationOutcome::Refused(PolicyAdminError::StaleRevision) => Edit::StaleCommitted,
            PolicyMutationOutcome::Refused(_) => Edit::OtherRefusal,
        },
        Err(PrimaryError::Policy(PolicyAdminError::StaleRevision)) => Edit::StaleBeforeAdmission,
        Err(PrimaryError::Unavailable) => Edit::Unavailable,
        Err(PrimaryError::Unknown) => Edit::Unknown,
        Err(_) => Edit::OtherError,
    }
}

struct ManagedCluster {
    dir: tempfile::TempDir,
    identity: ConsensusIdentity,
    profile: ManagedPolicyProfile,
    replicas: [PrimaryReplica; 3],
    owners: Vec<JoinHandle<PrimaryOwner>>,
}

impl ManagedCluster {
    async fn start(verify_profile: VerifyProfile) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sockets: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let identity = ConsensusIdentity::new(
            "policy-proof-cluster".into(),
            "policy-group-1".into(),
            namespace(),
            std::array::from_fn(|i| Voter {
                id: i as u64 + 1,
                endpoint: sockets[i].local_addr().unwrap(),
            }),
        )
        .unwrap();
        drop(sockets);
        let profile = ManagedPolicyProfile::new(&identity, verify_profile).unwrap();
        let clock = ManualClock::new(NOW_MS);
        let options = DriverOptions {
            // This proof campaigns voter 1 explicitly and requires it throughout
            // enrollment. Don't turn uneven task scheduling into an election.
            tick_interval: None,
            ..Default::default()
        };
        let mut limits = ApplicationLimits {
            max_originals: 4,
            ..Default::default()
        };
        limits.original_bytes = 4 * limits.original_charge().unwrap();
        let mut replicas = Vec::new();
        let mut owners = Vec::new();
        for i in 0..3usize {
            let store_path = dir.path().join(format!("store-{i}"));
            let (mut owner, replica) = PrimaryOwner::bind_managed(
                identity.clone(),
                i as u64 + 1,
                options.clone(),
                limits,
                clock.primary(),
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
        let cluster = Self {
            dir,
            identity,
            profile,
            replicas,
            owners,
        };
        cluster.elect_voter(0).await;
        cluster
    }

    async fn elect_voter(&self, idx: usize) {
        self.replicas[idx].campaign().unwrap().wait().await.unwrap();
        let expected_id = idx as u64 + 1;
        wait_for("leader elected and committed term", || {
            let s = self.replicas[idx].driver_status();
            s.role == Role::Leader && s.applied >= 1 && s.leader_id == expected_id
        })
        .await;
    }

    fn router(&self, ingress: u64) -> PrimaryRouter {
        PrimaryRouter::new(self.identity.clone(), self.replicas.clone(), ingress).unwrap()
    }

    async fn shutdown(self) -> (tempfile::TempDir, ConsensusIdentity, Vec<PrimaryOwner>) {
        for replica in &self.replicas {
            replica.retire();
        }
        let mut closed = Vec::with_capacity(3);
        for handle in self.owners {
            let mut owner = timeout(WAIT, handle).await.unwrap().unwrap();
            let report = owner.finish().await;
            assert_eq!((report.panics, report.listener_errors), (0, 0));
            assert!(owner.error().is_none(), "{:?}", owner.error());
            closed.push(owner);
        }
        (self.dir, self.identity, closed)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_policy_bounds_identity_and_authority() {
    // 1. Build a 64-subject profile (1 steward + 63 operational workers).
    let mut subjects: Vec<(String, String, Vec<&'static str>)> = Vec::with_capacity(64);
    subjects.push((
        "steward-alpha".into(),
        ROOT.into(),
        vec!["send", "listen", "manage"],
    ));
    subjects.push((
        "legacy-root-admin".into(),
        ROOT.into(),
        vec!["send", "listen", "manage"],
    ));
    subjects.push((
        "entity-admin".into(),
        ROOT.into(),
        vec!["send", "listen", "manage"],
    ));
    subjects.push((
        "sender-orders".into(),
        ROOT.into(),
        vec!["send", "listen", "manage"],
    ));
    subjects.push((
        "listener-orders".into(),
        ROOT.into(),
        vec!["send", "listen", "manage"],
    ));
    for i in 0..(MAX_BINDING_SLOTS - 5) {
        subjects.push((format!("worker-{i:02}"), ROOT.into(), vec!["send"]));
    }
    assert_eq!(subjects.len(), MAX_BINDING_SLOTS);
    let subject_refs: Vec<(&str, &str, &[&str])> = subjects
        .iter()
        .map(|(s, sc, p)| (s.as_str(), sc.as_str(), p.as_slice()))
        .collect();
    let verify_profile = build_verify_profile(&subject_refs);

    let cluster = ManagedCluster::start(verify_profile.clone()).await;
    let heartbeats = LeaderHeartbeats::start(&cluster.replicas[0]);
    let router = cluster.router(2); // enter through follower 2
    let ns = namespace();
    let authority = cluster.profile.authority().clone();
    let root_scope = ResourceScope::parse(ROOT).unwrap();
    let orders_scope = ResourceScope::parse(ORDERS).unwrap();
    let archive_scope = ResourceScope::parse(ORDERS_ARCHIVE).unwrap();

    let steward_jwt = sign_jwt("steward-alpha", ISSUER, NOW_SEC - 60, NOW_SEC + 3000);
    let steward_actor = verify_profile
        .authenticate_jwt(&steward_jwt, NOW_SEC)
        .unwrap();
    let legacy_admin_jwt = sign_jwt("legacy-root-admin", ISSUER, NOW_SEC - 60, NOW_SEC + 3000);
    let legacy_admin_actor = verify_profile
        .authenticate_jwt(&legacy_admin_jwt, NOW_SEC)
        .unwrap();
    let entity_admin_jwt = sign_jwt("entity-admin", ISSUER, NOW_SEC - 60, NOW_SEC + 3000);
    let entity_admin_actor = verify_profile
        .authenticate_jwt(&entity_admin_jwt, NOW_SEC)
        .unwrap();
    let sender_jwt = sign_jwt("sender-orders", ISSUER, NOW_SEC - 60, NOW_SEC + 3000);
    let sender_actor = verify_profile
        .authenticate_jwt(&sender_jwt, NOW_SEC)
        .unwrap();
    let listener_jwt = sign_jwt("listener-orders", ISSUER, NOW_SEC - 60, NOW_SEC + 3000);
    let listener_actor = verify_profile
        .authenticate_jwt(&listener_jwt, NOW_SEC)
        .unwrap();

    // 2. Pre-bootstrap operational calls and unauthenticated legacy calls fail closed.
    assert_eq!(
        router
            .propose(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Unauthenticated)
    );
    assert_eq!(
        router
            .read_authorized(
                &ns,
                ReadQuery::NamespacePolicy,
                steward_actor.clone(),
                deadline()
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::PolicyUnavailable)
    );
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                legacy_admin_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::PolicyUnavailable)
    );

    // 3. Wrong namespace and issuer-alias principals are refused.
    let foreign_ns = NamespaceName::new("other-tenant").unwrap();
    assert_eq!(
        router
            .bootstrap_namespace_policy(
                &foreign_ns,
                authority.clone(),
                vec![
                    verify_profile
                        .principal_for_subject("steward-alpha")
                        .unwrap()
                ],
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::WrongNamespace
    );
    let alias_issuer = PrincipalTuple::new(
        verify_profile.id().clone(),
        "https://issuer.example", // missing trailing slash != ISSUER
        "steward-alpha",
    )
    .unwrap();
    assert_eq!(
        router
            .bootstrap_namespace_policy(&ns, authority.clone(), vec![alias_issuer], deadline(),)
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::ProfileMismatch)
    );
    // JWT with issuer alias fails authentication before sealing.
    let aliased_jwt = sign_jwt(
        "steward-alpha",
        "https://issuer.example",
        NOW_SEC - 60,
        NOW_SEC + 3000,
    );
    assert!(
        verify_profile
            .authenticate_jwt(&aliased_jwt, NOW_SEC)
            .is_err()
    );

    // 4. Concurrent one-time bootstrap race: at most one succeeds (revision 1),
    //    the other fails with AlreadyBootstrapped.
    let steward_principal = verify_profile
        .principal_for_subject("steward-alpha")
        .unwrap();
    let (b1, b2) = tokio::join!(
        router.bootstrap_namespace_policy(
            &ns,
            authority.clone(),
            vec![steward_principal.clone()],
            deadline(),
        ),
        router.bootstrap_namespace_policy(
            &ns,
            authority.clone(),
            vec![steward_principal.clone()],
            deadline(),
        ),
    );
    let mut applied_bootstraps = 0usize;
    let mut already_bootstrapped = 0usize;
    for res in [b1, b2] {
        match res {
            Ok(r) if matches!(r.outcome, PolicyMutationOutcome::Applied(rec) if rec.revision == PolicyRevision::INITIAL) =>
            {
                applied_bootstraps += 1;
            }
            Ok(r)
                if r.outcome
                    == PolicyMutationOutcome::Refused(PolicyAdminError::AlreadyBootstrapped) =>
            {
                already_bootstrapped += 1;
            }
            Err(PrimaryError::Policy(PolicyAdminError::AlreadyBootstrapped)) => {
                already_bootstrapped += 1;
            }
            other => panic!("unexpected bootstrap race outcome: {other:?}"),
        }
    }
    assert_eq!(applied_bootstraps, 1);
    assert_eq!(already_bootstrapped, 1);

    // Third bootstrap strictly fails pre-admission.
    assert_eq!(
        router
            .bootstrap_namespace_policy(
                &ns,
                authority.clone(),
                vec![steward_principal.clone()],
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::AlreadyBootstrapped)
    );

    // 5. Steward authority, legacy root-manage non-bypass, self-elevation,
    //    steward immutability, and non-disclosure on denied policy access.
    let ReadValue::NamespacePolicy(initial_view) = router
        .read_authorized(
            &ns,
            ReadQuery::NamespacePolicy,
            steward_actor.clone(),
            deadline(),
        )
        .await
        .unwrap()
        .value
    else {
        panic!("expected RedactedPolicyView");
    };
    assert_eq!(initial_view.revision, 1);
    assert_eq!(initial_view.steward_ids, vec![1]);

    // Legacy root-manage principal (not enrolled as steward) CANNOT read or mutate policy
    // AND receives identical `Denied` even for a stale revision or nonexistent target binding!
    assert_eq!(
        router
            .read_authorized(
                &ns,
                ReadQuery::NamespacePolicy,
                legacy_admin_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                legacy_admin_actor.clone(),
                StewardCommand::RevokeBinding {
                    expected_revision: PolicyRevision::new(999).unwrap(),
                    binding_id: BindingId::new(42).unwrap(),
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied),
        "denied actor must not learn revision or target existence"
    );
    // Legacy root-manage principal ALSO cannot create a queue without committed EntityManage binding.
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                legacy_admin_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );

    // Steward CANNOT perform operational actions (CreateQueue / Send / Listen).
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                steward_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );
    // Steward CANNOT self-elevate by enrolling its own principal as operational.
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::EnrollBinding {
                    expected_revision: PolicyRevision::new(1).unwrap(),
                    principal: steward_principal.clone(),
                    grants: vec![
                        CanonicalGrant::new(
                            &root_scope,
                            orders_scope.clone(),
                            OperationalRole::Send
                        )
                        .unwrap(),
                    ],
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::DuplicatePrincipal)
    );
    // Steward slot is immutable (cannot revoke, replace, or regrant binding 1).
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::RevokeBinding {
                    expected_revision: PolicyRevision::new(1).unwrap(),
                    binding_id: BindingId::new(1).unwrap(),
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::StewardImmutable)
    );
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::ReplaceGrants {
                    expected_revision: PolicyRevision::new(1).unwrap(),
                    binding_id: BindingId::new(1).unwrap(),
                    grants: vec![
                        CanonicalGrant::new(
                            &root_scope,
                            orders_scope.clone(),
                            OperationalRole::Send
                        )
                        .unwrap(),
                    ],
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::StewardImmutable)
    );

    // 6. Enroll disjoint operational roles:
    //    - entity-admin: EntityManage on orders + orders-archive
    //    - sender-orders: Send on orders ONLY (not orders-archive)
    //    - listener-orders: Listen on orders ONLY
    let enroll_entity_admin = router
        .mutate_namespace_policy(
            &ns,
            steward_actor.clone(),
            StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(1).unwrap(),
                principal: verify_profile
                    .principal_for_subject("entity-admin")
                    .unwrap(),
                grants: vec![
                    CanonicalGrant::new(
                        &root_scope,
                        orders_scope.clone(),
                        OperationalRole::EntityManage,
                    )
                    .unwrap(),
                    CanonicalGrant::new(
                        &root_scope,
                        archive_scope.clone(),
                        OperationalRole::EntityManage,
                    )
                    .unwrap(),
                ],
            },
            deadline(),
        )
        .await
        .unwrap();
    let PolicyMutationOutcome::Applied(ea_receipt) = enroll_entity_admin.outcome else {
        panic!("expected entity-admin enrollment to apply");
    };
    assert_eq!(ea_receipt.revision.get(), 2);

    // Two concurrent steward edits targeting the SAME revision (2):
    // one enrolls sender-orders, one enrolls listener-orders.
    let (e1, e2) = tokio::join!(
        router.mutate_namespace_policy(
            &ns,
            steward_actor.clone(),
            StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(2).unwrap(),
                principal: verify_profile
                    .principal_for_subject("sender-orders")
                    .unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root_scope, orders_scope.clone(), OperationalRole::Send)
                        .unwrap(),
                ],
            },
            deadline(),
        ),
        router.mutate_namespace_policy(
            &ns,
            steward_actor.clone(),
            StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(2).unwrap(),
                principal: verify_profile
                    .principal_for_subject("listener-orders")
                    .unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root_scope, orders_scope.clone(), OperationalRole::Listen)
                        .unwrap(),
                ],
            },
            deadline(),
        ),
    );
    let (missing_subject, missing_role) = match (summarize_edit(e1), summarize_edit(e2)) {
        (Edit::Applied(3), Edit::StaleCommitted | Edit::StaleBeforeAdmission) => {
            ("listener-orders", OperationalRole::Listen)
        }
        (Edit::StaleCommitted | Edit::StaleBeforeAdmission, Edit::Applied(3)) => {
            ("sender-orders", OperationalRole::Send)
        }
        (first, second) => panic!("concurrent edits: first={first:?}, second={second:?}"),
    };
    // Subsequent valid edit targeting revision 3 succeeds!
    let follow_up = router
        .mutate_namespace_policy(
            &ns,
            steward_actor.clone(),
            StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(3).unwrap(),
                principal: verify_profile
                    .principal_for_subject(missing_subject)
                    .unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root_scope, orders_scope.clone(), missing_role).unwrap(),
                ],
            },
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        follow_up.outcome,
        PolicyMutationOutcome::Applied(r) if r.revision.get() == 4
    ));

    // Also prove deterministic COMMITTED `StaleRevision` checkpoint via two
    // back-to-back V16 mutations queued on the current leader at revision 4:
    let leader_term = cluster.replicas[0].driver_status().term;
    let p_a = ManagedProposal::policy_mutation(
        ns.clone(),
        Timestamp::from_millis(NOW_MS + 1),
        PolicyMutation::Steward {
            actor: steward_actor.clone(),
            command: StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(4).unwrap(),
                principal: verify_profile.principal_for_subject("worker-00").unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root_scope, orders_scope.clone(), OperationalRole::Send)
                        .unwrap(),
                ],
            },
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
    let p_b = ManagedProposal::policy_mutation(
        ns.clone(),
        Timestamp::from_millis(NOW_MS + 2),
        PolicyMutation::Steward {
            actor: steward_actor.clone(),
            command: StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::new(4).unwrap(),
                principal: verify_profile.principal_for_subject("worker-01").unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root_scope, orders_scope.clone(), OperationalRole::Send)
                        .unwrap(),
                ],
            },
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
    let mut r_a = cluster.replicas[0]
        .submit_managed(&p_a, leader_term)
        .unwrap();
    let mut r_b = cluster.replicas[0]
        .submit_managed(&p_b, leader_term)
        .unwrap();
    let res_a = timeout(WAIT, r_a.wait()).await.unwrap().unwrap();
    let res_b = timeout(WAIT, r_b.wait()).await.unwrap().unwrap();
    match res_a {
        ManagedSubmissionOutcome::PolicyMutation(r) => {
            assert!(matches!(
                r.outcome,
                PolicyMutationOutcome::Applied(rec) if rec.revision.get() == 5
            ));
            let ord_a = r.application_ordinal;
            match res_b {
                ManagedSubmissionOutcome::PolicyMutation(r2) => {
                    assert_eq!(
                        r2.outcome,
                        PolicyMutationOutcome::Refused(PolicyAdminError::StaleRevision),
                        "committed stale revision must deterministically refuse"
                    );
                    assert_eq!(
                        r2.application_ordinal,
                        ord_a + 1,
                        "deterministic refusal must advance 0xF1 checkpoint ordinal"
                    );
                }
                other => panic!("expected PolicyMutation refusal: {other:?}"),
            }
        }
        other => panic!("expected PolicyMutation applied: {other:?}"),
    }

    // 7. Role separation & sibling scope separation (`orders` vs `orders-archive`):
    //    - EntityManage creates both queues, but CANNOT Send or Listen.
    for q in ["orders", "orders-archive"] {
        let created = router
            .propose_authorized(
                &ns,
                EntityPath::new(q).unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                entity_admin_actor.clone(),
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
    }
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::Send {
                    message_id: "entity-admin-cannot-send".into(),
                    body: b"no".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
                entity_admin_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );
    // Send role cannot CreateQueue, cannot Listen, and cannot Send to sibling `orders-archive`!
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders-new").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                sender_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders-archive").unwrap(),
                CommandKind::Send {
                    message_id: "sibling-denied".into(),
                    body: b"no".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
                sender_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied),
        "grant on orders must not match sibling orders-archive"
    );
    // Send on `orders` succeeds!
    let sent = router
        .propose_authorized(
            &ns,
            EntityPath::new("orders").unwrap(),
            CommandKind::Send {
                message_id: "m1".into(),
                body: b"ok".to_vec(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
            sender_actor.clone(),
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        sent.outcome,
        AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
            CommandOutcome::Sent { .. }
        ))
    ));
    // Listener cannot Send, can read/receive on orders, and cannot touch policy.
    assert_eq!(
        router
            .propose_authorized(
                &ns,
                EntityPath::new("orders").unwrap(),
                CommandKind::Send {
                    message_id: "listen-cannot-send".into(),
                    body: b"no".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
                listener_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );
    assert_eq!(
        router
            .read_authorized(
                &ns,
                ReadQuery::NamespacePolicy,
                listener_actor.clone(),
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::Denied)
    );

    // 8. Bounds: 8 grants per binding cap, cross-namespace scope refusal,
    //    64-slot total binding cap (including stewards & tombstones!).
    let nine_grants: Vec<CanonicalGrant> = (0..=MAX_GRANTS_PER_BINDING)
        .map(|i| {
            CanonicalGrant::new(
                &root_scope,
                ResourceScope::entity(HOST, format!("q-{i}")).unwrap(),
                OperationalRole::Send,
            )
            .unwrap()
        })
        .collect();
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::EnrollBinding {
                    expected_revision: PolicyRevision::new(5).unwrap(),
                    principal: verify_profile.principal_for_subject("worker-01").unwrap(),
                    grants: nine_grants,
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::GrantLimitExceeded)
    );
    assert_eq!(
        CanonicalGrant::new(
            &root_scope,
            ResourceScope::parse(OTHER_ROOT).unwrap(),
            OperationalRole::Send,
        ),
        Err(PolicyAdminError::AuthorityMismatch)
    );

    // Fill remaining slots up to 64 total bindings (currently 5 slots: steward, entity-admin,
    // sender-orders, listener-orders, worker-00; enroll legacy-root-admin + worker-01..worker-58).
    let mut rev = 5u64;
    let mut remaining_subjects: Vec<String> = vec!["legacy-root-admin".into()];
    for i in 1..(MAX_BINDING_SLOTS - 5) {
        remaining_subjects.push(format!("worker-{i:02}"));
    }
    for subject in &remaining_subjects {
        let res = router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::EnrollBinding {
                    expected_revision: PolicyRevision::new(rev).unwrap(),
                    principal: verify_profile.principal_for_subject(subject).unwrap(),
                    grants: vec![
                        CanonicalGrant::new(
                            &root_scope,
                            orders_scope.clone(),
                            OperationalRole::Send,
                        )
                        .unwrap(),
                    ],
                },
                deadline(),
            )
            .await
            .unwrap();
        let PolicyMutationOutcome::Applied(r) = res.outcome else {
            panic!("failed enrolling {subject}: {:?}", res.outcome);
        };
        rev = r.revision.get();
    }
    let ReadValue::NamespacePolicy(full_view) = router
        .read_authorized(
            &ns,
            ReadQuery::NamespacePolicy,
            steward_actor.clone(),
            deadline(),
        )
        .await
        .unwrap()
        .value
    else {
        panic!("expected RedactedPolicyView");
    };
    assert_eq!(full_view.bindings.len(), MAX_BINDING_SLOTS);
    assert_eq!(full_view.revision, rev);

    // Revoke one worker slot -> becomes tombstone; 64-slot cap STILL refuses a 65th principal!
    let target_worker_id = BindingId::new(full_view.bindings.last().unwrap().binding_id).unwrap();
    let rev_res = router
        .mutate_namespace_policy(
            &ns,
            steward_actor.clone(),
            StewardCommand::RevokeBinding {
                expected_revision: PolicyRevision::new(rev).unwrap(),
                binding_id: target_worker_id,
            },
            deadline(),
        )
        .await
        .unwrap();
    let PolicyMutationOutcome::Applied(rev_receipt) = rev_res.outcome else {
        panic!("expected revoke to apply");
    };
    rev = rev_receipt.revision.get();
    assert_eq!(
        rev_receipt.binding_epoch,
        Some(BindingEpoch::new(2).unwrap())
    );

    let extra_principal =
        PrincipalTuple::new(verify_profile.id().clone(), ISSUER, "worker-65-over-cap").unwrap();
    assert_eq!(
        router
            .mutate_namespace_policy(
                &ns,
                steward_actor.clone(),
                StewardCommand::EnrollBinding {
                    expected_revision: PolicyRevision::new(rev).unwrap(),
                    principal: extra_principal,
                    grants: vec![
                        CanonicalGrant::new(
                            &root_scope,
                            orders_scope.clone(),
                            OperationalRole::Send
                        )
                        .unwrap(),
                    ],
                },
                deadline(),
            )
            .await
            .unwrap_err(),
        PrimaryError::Policy(PolicyAdminError::SlotLimitExceeded),
        "tombstone slot must still count toward the 64-slot total cap"
    );

    // 9. Canonical codec, unknown version/role, malformed, and oversized fail closed.
    let ReadValue::NamespacePolicy(redacted_view) = router
        .read_authorized(
            &ns,
            ReadQuery::NamespacePolicy,
            steward_actor.clone(),
            deadline(),
        )
        .await
        .unwrap()
        .value
    else {
        panic!("expected RedactedPolicyView");
    };
    let latest_record = cluster.profile.latest_observed().unwrap();
    let canonical_bytes = latest_record.encode().unwrap();
    assert!(canonical_bytes.len() <= MAX_RECORD_BYTES);
    assert_eq!(
        NamespacePolicyRecord::decode(&canonical_bytes).unwrap(),
        *latest_record
    );
    // Unknown version
    let mut bad_ver = canonical_bytes.clone();
    bad_ver[4..8].copy_from_slice(&99u32.to_be_bytes());
    assert_eq!(
        NamespacePolicyRecord::decode(&bad_ver),
        Err(PolicyAdminError::UnknownVersion)
    );
    // Trailing garbage (malformed)
    let mut trailing = canonical_bytes.clone();
    trailing.push(0);
    assert_eq!(
        NamespacePolicyRecord::decode(&trailing),
        Err(PolicyAdminError::Malformed)
    );
    // Non-canonical uppercase scope host fails closed.
    let mut non_canonical = canonical_bytes.clone();
    let needle = b"tenant.servicebus.windows.net";
    let pos = non_canonical
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("host bytes present");
    non_canonical[pos..pos + 6].copy_from_slice(b"TENANT");
    assert_eq!(
        NamespacePolicyRecord::decode(&non_canonical),
        Err(PolicyAdminError::InvalidInput)
    );
    // Oversized record
    let oversized = vec![0u8; MAX_RECORD_BYTES + 1];
    assert_eq!(
        NamespacePolicyRecord::decode(&oversized),
        Err(PolicyAdminError::TooLarge)
    );
    // Malformed / truncated record
    assert_eq!(
        NamespacePolicyRecord::decode(&canonical_bytes[..12]),
        Err(PolicyAdminError::Malformed)
    );
    // Unknown role tag in policy mutation payload
    let valid_mut = PolicyMutation::Steward {
        actor: steward_actor.clone(),
        command: StewardCommand::EnrollBinding {
            expected_revision: PolicyRevision::new(1).unwrap(),
            principal: verify_profile.principal_for_subject("worker-00").unwrap(),
            grants: vec![
                CanonicalGrant::new(&root_scope, orders_scope.clone(), OperationalRole::Send)
                    .unwrap(),
            ],
        },
    }
    .encode()
    .unwrap();
    let mut bad_role = valid_mut.clone();
    *bad_role.last_mut().unwrap() = 0xFF;
    assert_eq!(
        PolicyMutation::decode(&bad_role),
        Err(PolicyAdminError::UnknownRole)
    );
    // Ordinary DurableProposal::decode rejects V16 proposals.
    let v16_bytes = p_a.encode().unwrap();
    assert!(DurableProposal::decode(&v16_bytes).is_err());

    // 10. Zero secret / key / raw principal leakage in RedactedPolicyView, Debug, and errors.
    let view_json = serde_json::to_string(&redacted_view).unwrap();
    let actor_debug = format!("{steward_actor:?}");
    let principal_debug = format!("{steward_principal:?}");
    let profile_debug = format!("{:?}", cluster.profile);
    let record_debug = format!("{latest_record:?}");
    let err_display = format!(
        "{} {:?}",
        PrimaryError::Policy(PolicyAdminError::Denied),
        PrimaryError::Policy(PolicyAdminError::BindingEpochMismatch)
    );
    for surface in [
        &view_json,
        &actor_debug,
        &principal_debug,
        &profile_debug,
        &record_debug,
        &err_display,
    ] {
        for forbidden in [
            "steward-alpha",
            "sender-orders",
            "worker-00",
            ISSUER,
            MODULUS,
            &PRIVATE_DER[..32],
            &steward_jwt,
        ] {
            assert!(
                !surface.contains(forbidden),
                "sensitive material leaked into diagnostic/read surface"
            );
        }
    }

    // 11. Wait for all 3 replicas to apply the latest commit, shut down cleanly,
    //     verify reopen persistence AND inspect raw Fjall stores on disk!
    let target_ordinal = cluster.replicas[0].status().applied_ordinal;
    wait_for("all three replicas applied latest policy", || {
        cluster
            .replicas
            .iter()
            .all(|r| r.status().applied_ordinal >= target_ordinal)
    })
    .await;

    let previous_last = cluster.replicas[0].driver_status().observed_last;
    heartbeats.finish().await;
    let (dir, identity, owners) = cluster.shutdown().await;

    // Reopen all 3 ClosedPrimaryOwners and verify policy survives restart cleanly.
    let mut reopened_handles = Vec::new();
    let mut reopened_replicas = Vec::new();
    for owner in owners {
        let closed = owner.into_closed().ok().expect("closed primary owner");
        let (mut reopened, replica) = closed.reopen().await.unwrap();
        reopened_replicas.push(replica);
        reopened_handles.push(tokio::spawn(async move {
            let _ = reopened.run().await;
            reopened
        }));
    }
    let reopened_replicas: [PrimaryReplica; 3] = reopened_replicas
        .try_into()
        .ok()
        .expect("three reopened replicas");
    reopened_replicas[0]
        .campaign()
        .unwrap()
        .wait()
        .await
        .unwrap();
    // ReadIndex requires a current-term commit. The recovered log already
    // has applied entries, so wait for the new leader's blank entry.
    wait_for("reopened leader applied current-term blank", || {
        let s = reopened_replicas[0].driver_status();
        s.role == Role::Leader && s.leader_id == 1 && s.applied > previous_last
    })
    .await;
    let heartbeats = LeaderHeartbeats::start(&reopened_replicas[0]);
    let reopened_router =
        PrimaryRouter::new(identity.clone(), reopened_replicas.clone(), 2).unwrap();
    let ReadValue::NamespacePolicy(after_reopen) = reopened_router
        .read_authorized(
            &ns,
            ReadQuery::NamespacePolicy,
            steward_actor.clone(),
            deadline(),
        )
        .await
        .unwrap()
        .value
    else {
        panic!("expected RedactedPolicyView after reopen");
    };
    assert_eq!(after_reopen, redacted_view);

    heartbeats.finish().await;
    for replica in &reopened_replicas {
        replica.retire();
    }
    for handle in reopened_handles {
        let mut owner = timeout(WAIT, handle).await.unwrap().unwrap();
        let report = owner.finish().await;
        assert_eq!((report.panics, report.listener_errors), (0, 0));
    }

    // 12. Direct on-disk inspection of all 3 Fjall stores:
    //     - tag `0x17` bytes are byte-identical across all 3 voters,
    //     - opt-in `validate_complete_state_with_namespace_policy` PASSES,
    //     - unmanaged `validate_complete_state` FAILS CLOSED on tag `0x17`,
    //     - unmanaged `ConsensusStore::open` FAILS CLOSED on managed V16 log entries,
    //     - zero JWT bearer tokens or private key bytes exist anywhere in raw store bytes!
    let mut disk_policy_bytes: Option<Vec<u8>> = None;
    for i in 0..3usize {
        let store = ConsensusFjallStore::reopen(dir.path().join(format!("store-{i}"))).unwrap();
        let policy_key = keys::namespace_policy(&ns);
        let stored_policy = store.get(&policy_key).unwrap().expect("0x17 policy row");
        assert_eq!(stored_policy, canonical_bytes);
        if let Some(prev) = &disk_policy_bytes {
            assert_eq!(prev, &stored_policy, "voters diverged on 0x17 bytes");
        } else {
            disk_policy_bytes = Some(stored_policy);
        }

        // Collect all logical (non-F0/F1/F2) rows for snapshot validation AND scan all rows
        // (including F0/F1/F2!) for zero secret/token/key leakage.
        let all_rows = scan_all_rows(&store);
        let mut logical_rows = Vec::new();
        for (k, v) in &all_rows {
            // Confirm no raw JWT bearer token or RSA private key bytes persisted anywhere!
            assert!(
                !v.windows(steward_jwt.len())
                    .any(|w| w == steward_jwt.as_bytes()),
                "JWT bearer token must never be persisted"
            );
            assert!(
                !v.windows(sender_jwt.len())
                    .any(|w| w == sender_jwt.as_bytes()),
                "operational JWT bearer token must never be persisted"
            );
            assert!(
                !v.windows(32).any(|w| w == &PRIVATE_DER.as_bytes()[..32]),
                "private key material must never be persisted"
            );
            if k.first().copied().is_some_and(|tag| tag < 0xF0) {
                logical_rows.push((k.clone(), v.clone()));
            }
        }

        // Ordinary unmanaged snapshot validator rejects tag `0x17`.
        let unmanaged_err = validate_complete_state(&logical_rows).unwrap_err();
        assert!(
            matches!(
                unmanaged_err,
                SnapshotCompleteStateError::State(SnapshotStateError::Catalog(
                    SnapshotCatalogError::UnsupportedTag {
                        tag: keys::TAG_NAMESPACE_POLICY,
                        ..
                    }
                ))
            ),
            "unmanaged validator must fail closed on 0x17: {unmanaged_err:?}"
        );

        // Opt-in managed validator accepts the complete state cleanly.
        validate_complete_state_with_namespace_policy(&logical_rows, |row_ns, bytes| {
            if row_ns != &ns {
                return Err("unexpected namespace");
            }
            let decoded = NamespacePolicyRecord::decode(bytes).map_err(|_| "invalid policy")?;
            if decoded.authority() != &authority {
                return Err("authority mismatch");
            }
            Ok(())
        })
        .unwrap();

        // Unmanaged ConsensusStore::open fails closed on managed V16 entries.
        assert!(
            ConsensusStore::open(
                store,
                identity.clone(),
                i as u64 + 1,
                RetainedLogLimits::default(),
            )
            .is_err(),
            "unmanaged ConsensusStore::open must refuse V16 managed entries"
        );
    }
}
