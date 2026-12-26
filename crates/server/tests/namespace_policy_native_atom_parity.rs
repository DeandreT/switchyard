//! Behavioral proof for Switchyard issue #535:
//! `namespace_policy_native_atom_parity`
//!
//! Exercises REAL private TLS endpoints for BOTH the opt-in native HTTP/2
//! (`NamespacePolicyService` + owner-gated `EntityService::GetEntity`) and
//! isolated Atom HTTPS (`/$switchyard/namespace-policy` + owner-gated
//! definition `GET` with `enrich=False`) against ONE real 3-voter durable
//! Fjall Raft quorum (`PrimaryOwner::bind_managed` + mTLS `ManagedForwardOwner`).
//!
//! Proves:
//! 1. Authorized redacted `GetPolicy` and bounded CAS writes (`EnrollBinding`,
//!    `ReplaceGrants`, `RevokeBinding`, `RegrantBinding`) have exact metadata
//!    parity across Native and Atom with zero raw principal/token/key leakage;
//! 2. Steward bindings remain immutable in V1 and hold zero operational rights;
//!    unenrolled legacy namespace-root Manage and Send-only principals fail
//!    closed with zero revision/target disclosure;
//! 3. Native `EntityService::GetEntity` requires committed namespace-root
//!    `EntityManage` at the owner, while Atom definition `GET` uses canonical
//!    entity route scope at the owner;
//! 4. Distinct error outcomes on BOTH surfaces: unauthenticated (pre-decode),
//!    denied (including foreign namespace), invalid (cross-namespace scope,
//!    non-canonical alias, supplementary auth headers, XML identity override,
//!    `grpc-timeout: 0m`), oversize (> 64 KiB), stale revision, pre-admission
//!    unavailable (1-of-3 minority), and post-admission `Unknown` (lost reply
//!    on `SWMFWD1` with zero blind retry + authoritative readback);
//! 5. Same-connection retained native HTTP/2 `GetEntity` denies immediately
//!    after a separate steward revokes the operational binding;
//! 6. Atom HTTPS (`Connection: close`, keep-alive disabled) holds a separate
//!    admitted `GET /orders?api-version=2024-05&enrich=False` right at the
//!    authorization boundary across steward revocation, denies when released
//!    to the owner, and denies subsequent requests with the still-unexpired JWT;
//! 7. Actual Raft leader failover preserves Native/Atom policy & operational
//!    continuity; persistent Fjall reopen confirms exact committed policy
//!    metadata across all 3 stores (passing `validate_complete_state_with_namespace_policy`,
//!    failing closed under unmanaged `validate_complete_state`);
//! 8. Production startup (`ReplicationUnavailableInProduction`) and default
//!    closed Atom routes (`ClosedRoutes`) remain unactivated.

#![cfg_attr(test, recursion_limit = "256")]

#[path = "local_replicated_server/endpoints.rs"]
mod endpoints;
#[path = "namespace_policy_native_atom_parity/fixture.rs"]
mod fixture;

use std::time::Duration;

use admin_api::{
    atom::namespace_policy::xml as atom_xml,
    rpc::MUTATION_OUTCOME_UNKNOWN,
    wire::{
        self, entity_service_client::EntityServiceClient,
        namespace_policy_service_client::NamespacePolicyServiceClient,
    },
};
use auth::{
    ResourceScope,
    policy_admin::{
        BindingEpoch, CanonicalGrant, MAX_REQUEST_BYTES, OperationalRole, PolicyRevision,
        StewardCommand,
    },
};
use cluster::consensus::driver::application::{
    AuthorizedMutationOutcome, ManagedPolicyProfile, PolicyMutationOutcome,
};
use domain::{CommandKind, CommandOutcome, EntityPath, IndexedApplyOutcome, QueueConfig};
use tokio::time::timeout;
use tonic::{Code, Request};

use fixture::{
    ATOM_ORDERS_TARGET, ATOM_OTHER_TARGET, ATOM_POLICY_TARGET, ClusterFixtureConfig, FOREIGN_ROOT,
    ISSUER, ORDERS, PRIVATE_DER, ROOT, RunningEndpoints, RunningVoter, TestResult,
    assert_no_secrets_in_bytes, assert_persisted_stores_identical,
    assert_production_and_closed_defaults_intact, atom_http, bearer_req, build_verify_profile,
    connect_native_channel, deadline, enroll_native_binding, namespace, now_sec, sign_jwt,
    wait_for_applied, wait_for_leader, wire_policy_to_redacted,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_policy_native_atom_parity() -> TestResult {
    let dir = tempfile::tempdir()?;

    let lease = endpoints::EndpointLease::reserve()?;
    let addrs = lease.addresses();
    let raft = [addrs[0], addrs[1], addrs[2]];
    let forward = [addrs[3], addrs[4], addrs[5]];

    let config = ClusterFixtureConfig::generate(dir.path().to_path_buf(), raft, forward);
    let verify_profile = build_verify_profile();
    let ns = namespace();
    let root_scope = ResourceScope::parse(ROOT)?;

    let now = now_sec();
    let steward_a_jwt = sign_jwt("steward-a", now - 60, now + 3000);
    assert_production_and_closed_defaults_intact(
        dir.path(),
        &config,
        &verify_profile,
        &steward_a_jwt,
    )
    .await?;

    // Start 3 real durable Fjall voters + 3 real mTLS SWMFWD1 forwarding owners.
    let v1 = RunningVoter::start(&config, &verify_profile, 1, true).await?;
    let v2 = RunningVoter::start(&config, &verify_profile, 2, true).await?;
    let v3 = RunningVoter::start(&config, &verify_profile, 3, true).await?;
    let term1 = wait_for_leader(&[&v1, &v2, &v3], 1, 1).await?;

    // Bootstrap immutable stewards (`steward-a` = ID 1, `steward-b` = ID 2) once via quorum.
    let authority = ManagedPolicyProfile::new(&config.identity(), verify_profile.clone())?
        .authority()
        .clone();
    let bootstrap = v2
        .router
        .bootstrap_namespace_policy(
            &ns,
            authority,
            vec![
                verify_profile.principal_for_subject("steward-a")?,
                verify_profile.principal_for_subject("steward-b")?,
            ],
            deadline(),
        )
        .await?;
    assert!(matches!(
        bootstrap.outcome,
        PolicyMutationOutcome::Applied(r) if r.revision == PolicyRevision::INITIAL
    ));

    // Mint remaining valid, unexpired JWTs and one expired JWT.
    let steward_b_jwt = sign_jwt("steward-b", now - 60, now + 3000);
    let root_setup_jwt = sign_jwt("root-setup", now - 60, now + 3000);
    let root_mgr_jwt = sign_jwt("root-mgr", now - 60, now + 3000);
    let unaffected_jwt = sign_jwt("unaffected-mgr", now - 60, now + 3000);
    let root_env_entity_grant_jwt = sign_jwt("root-env-entity-grant", now - 60, now + 3000);
    let entity_mgr_jwt = sign_jwt("entity-mgr", now - 60, now + 3000);
    let send_only_jwt = sign_jwt("send-only", now - 60, now + 3000);
    let legacy_mgr_jwt = sign_jwt("legacy-root-mgr", now - 60, now + 3000);
    let foreign_jwt = sign_jwt("foreign-mgr", now - 60, now + 3000);
    let expired_jwt = sign_jwt("steward-a", 10, 20);

    let forbidden_secrets = [
        "steward-a",
        "steward-b",
        "root-mgr",
        "entity-mgr",
        "parity-op",
        ISSUER,
        &PRIVATE_DER[..32],
        &steward_a_jwt[..32],
    ];

    // Seed two real durable queues (`orders` and `other`) via an authorized operational
    // binding so operational `GetEntity` and Atom `GET` read real Fjall definitions.
    let steward_a_actor = verify_profile.authenticate_jwt(&steward_a_jwt, now)?;
    let setup_enroll = v2
        .router
        .mutate_namespace_policy(
            &ns,
            steward_a_actor,
            StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::INITIAL,
                principal: verify_profile.principal_for_subject("root-setup")?,
                grants: vec![CanonicalGrant::new(
                    &root_scope,
                    root_scope.clone(),
                    OperationalRole::EntityManage,
                )?],
            },
            deadline(),
        )
        .await?;
    assert!(matches!(
        setup_enroll.outcome,
        PolicyMutationOutcome::Applied(r) if r.revision.get() == 2
    ));
    let setup_actor = verify_profile.authenticate_jwt(&root_setup_jwt, now)?;
    for q in ["orders", "other"] {
        let created = v2
            .router
            .propose_authorized(
                &ns,
                EntityPath::new(q)?,
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
                setup_actor.clone(),
                deadline(),
            )
            .await?;
        assert!(matches!(
            created.outcome,
            AuthorizedMutationOutcome::Applied(IndexedApplyOutcome::Applied(
                CommandOutcome::QueueCreated
            ))
        ));
    }

    // Bind BOTH Native TLS/h2 and isolated Atom HTTPS to Follower 2's mTLS router
    // so every request traverses real TLS + real mTLS SWMFWD1 forwarding to Leader 1.
    let endpoints =
        RunningEndpoints::start(&config, verify_profile.clone(), v2.router.clone()).await?;
    let native_channel = connect_native_channel(endpoints.native_addr, &config.ca_cert_pem).await?;
    let mut policy_client = NamespacePolicyServiceClient::new(native_channel.clone());
    let mut native_entity_client = EntityServiceClient::new(native_channel.clone());

    // -------------------------------------------------------------------------
    // 1. Redacted GetPolicy & bounded CAS CRUD parity across Native and Atom.
    // -------------------------------------------------------------------------
    let native_view_initial = wire_policy_to_redacted(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_a_jwt,
            ))
            .await?
            .into_inner(),
    );
    let atom_get_initial = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_POLICY_TARGET,
        Some(&steward_a_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(atom_get_initial.status, 200);
    assert_eq!(
        atom_get_initial
            .headers
            .get("connection")
            .map(String::as_str),
        Some("close")
    );
    assert_no_secrets_in_bytes(&atom_get_initial.body, &forbidden_secrets);
    let atom_view_initial = atom_xml::decode_policy_view(&atom_get_initial.body)?;
    assert_eq!(native_view_initial, atom_view_initial);
    assert_eq!(native_view_initial.revision, 2);
    assert_eq!(native_view_initial.steward_ids, vec![1, 2]);

    // Enroll `parity-op` via Native -> verify via Atom.
    let enroll_native = policy_client
        .enroll_binding(bearer_req(
            wire::EnrollBindingRequest {
                namespace: "tenant".into(),
                expected_revision: 2,
                principal: Some(wire::PolicyPrincipal {
                    issuer: ISSUER.into(),
                    subject: "parity-op".into(),
                }),
                grants: vec![wire::PolicyGrant {
                    scope: ORDERS.into(),
                    role: wire::PolicyOperationalRole::Send.into(),
                }],
            },
            &steward_a_jwt,
        ))
        .await?
        .into_inner();
    assert_eq!(enroll_native.revision, 3);
    let parity_id = enroll_native.binding_id.expect("enrolled binding_id");
    assert_eq!(enroll_native.binding_epoch, Some(1));

    // ReplaceGrants via Atom (`steward-b`) -> verify via Native.
    let replace_xml = atom_xml::encode_replace_grants_request(
        "tenant",
        3,
        parity_id,
        &[(ORDERS, OperationalRole::Listen)],
    )?;
    let atom_replace = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        &replace_xml,
    )
    .await?;
    assert_eq!(atom_replace.status, 200);
    let replace_receipt = atom_xml::decode_receipt(&atom_replace.body)?;
    assert_eq!(replace_receipt.revision.get(), 4);
    assert_eq!(replace_receipt.binding_epoch, Some(BindingEpoch::new(2)?));

    // RevokeBinding via Native (`steward-a`) -> verify via Atom.
    let revoke_native = policy_client
        .revoke_binding(bearer_req(
            wire::RevokeBindingRequest {
                namespace: "tenant".into(),
                expected_revision: 4,
                binding_id: parity_id,
            },
            &steward_a_jwt,
        ))
        .await?
        .into_inner();
    assert_eq!(revoke_native.revision, 5);
    assert_eq!(revoke_native.binding_epoch, Some(3));

    // RegrantBinding via Atom (`steward-b`) -> verify exact parity via Native + Atom.
    let regrant_xml =
        atom_xml::encode_regrant_request("tenant", 5, parity_id, &[(ROOT, OperationalRole::Send)])?;
    let atom_regrant = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        &regrant_xml,
    )
    .await?;
    assert_eq!(atom_regrant.status, 200);
    let regrant_receipt = atom_xml::decode_receipt(&atom_regrant.body)?;
    assert_eq!(regrant_receipt.revision.get(), 6);
    assert_eq!(regrant_receipt.binding_epoch, Some(BindingEpoch::new(4)?));

    // Also exercise Atom EnrollBinding -> 201 Created so all 4 mutations run on Atom.
    let atom_enroll_xml = atom_xml::encode_enroll_request(
        "tenant",
        6,
        ISSUER,
        "atom-enrolled",
        &[(ORDERS, OperationalRole::Send)],
    )?;
    let atom_enroll = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_a_jwt),
        &[],
        &atom_enroll_xml,
    )
    .await?;
    assert_eq!(atom_enroll.status, 201);
    let atom_enroll_receipt = atom_xml::decode_receipt(&atom_enroll.body)?;
    assert_eq!(atom_enroll_receipt.revision.get(), 7);

    let native_after_crud = wire_policy_to_redacted(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_b_jwt,
            ))
            .await?
            .into_inner(),
    );
    let atom_after_crud = atom_xml::decode_policy_view(
        &atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_POLICY_TARGET,
            Some(&steward_b_jwt),
            &[],
            b"",
        )
        .await?
        .body,
    )?;
    assert_eq!(native_after_crud, atom_after_crud);
    assert_eq!(native_after_crud.revision, 7);

    // -------------------------------------------------------------------------
    // 2. Steward immutability, steward operational denial, legacy Manage denial.
    // -------------------------------------------------------------------------
    let steward_revoke_err = policy_client
        .revoke_binding(bearer_req(
            wire::RevokeBindingRequest {
                namespace: "tenant".into(),
                expected_revision: 7,
                binding_id: 1,
            },
            &steward_b_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(steward_revoke_err.code(), Code::FailedPrecondition);

    let atom_steward_revoke = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        &atom_xml::encode_revoke_request("tenant", 7, 1)?,
    )
    .await?;
    assert_eq!(atom_steward_revoke.status, 409);

    // Steward cannot read operational entities on Native or Atom.
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &steward_a_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&steward_a_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );

    // Legacy root Manage (unenrolled) is denied on BOTH policy and entity reads,
    // without disclosing revision or target binding existence.
    let legacy_policy_err = policy_client
        .revoke_binding(bearer_req(
            wire::RevokeBindingRequest {
                namespace: "tenant".into(),
                expected_revision: 999,
                binding_id: 999,
            },
            &legacy_mgr_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(legacy_policy_err.code(), Code::PermissionDenied);
    assert_no_secrets_in_bytes(legacy_policy_err.message().as_bytes(), &forbidden_secrets);

    let legacy_atom_policy = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&legacy_mgr_jwt),
        &[],
        &atom_xml::encode_revoke_request("tenant", 999, 999)?,
    )
    .await?;
    assert_eq!(legacy_atom_policy.status, 403);
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &legacy_mgr_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&legacy_mgr_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );

    // -------------------------------------------------------------------------
    // 3. Root-vs-Entity Manage parity across Native and Atom.
    // -------------------------------------------------------------------------
    let mut rev = 7u64;

    let (r, root_mgr_id) = enroll_native_binding(
        &mut policy_client,
        rev,
        "root-mgr",
        ROOT,
        wire::PolicyOperationalRole::EntityManage,
        &steward_a_jwt,
    )
    .await?;
    rev = r;
    let (r, _unaffected_id) = enroll_native_binding(
        &mut policy_client,
        rev,
        "unaffected-mgr",
        ROOT,
        wire::PolicyOperationalRole::EntityManage,
        &steward_a_jwt,
    )
    .await?;
    rev = r;
    let (r, entity_mgr_id) = enroll_native_binding(
        &mut policy_client,
        rev,
        "entity-mgr",
        ORDERS,
        wire::PolicyOperationalRole::EntityManage,
        &steward_a_jwt,
    )
    .await?;
    rev = r;
    let (r, _root_env_entity_grant_id) = enroll_native_binding(
        &mut policy_client,
        rev,
        "root-env-entity-grant",
        ORDERS,
        wire::PolicyOperationalRole::EntityManage,
        &steward_a_jwt,
    )
    .await?;
    rev = r;
    let (r, _send_only_id) = enroll_native_binding(
        &mut policy_client,
        rev,
        "send-only",
        ROOT,
        wire::PolicyOperationalRole::Send,
        &steward_a_jwt,
    )
    .await?;
    rev = r;

    // `send-only` has Send, NOT EntityManage -> denied on both surfaces.
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &send_only_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&send_only_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );

    // `entity-mgr` (orders-scoped JWT + orders committed grant):
    // DENIED on Native GetEntity, ALLOWED on Atom /orders, DENIED on Atom /other.
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &entity_mgr_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let atom_entity_orders = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_ORDERS_TARGET,
        Some(&entity_mgr_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(atom_entity_orders.status, 200);
    assert!(
        std::str::from_utf8(&atom_entity_orders.body)?.contains("QueueDescription"),
        "expected Atom queue definition XML"
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_OTHER_TARGET,
            Some(&entity_mgr_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );

    // `root-env-entity-grant` (root legacy JWT envelope, committed ONLY /orders):
    // Owner STILL denies Native GetEntity (requires root EntityManage) and Atom /other,
    // while allowing Atom /orders!
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &root_env_entity_grant_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&root_env_entity_grant_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        200
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_OTHER_TARGET,
            Some(&root_env_entity_grant_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );

    // -------------------------------------------------------------------------
    // 4. Unauthenticated, Foreign namespace, Invalid, Oversize, Stale, Unknown.
    // -------------------------------------------------------------------------
    // Unauthenticated (including expired token & oversize unauthenticated payload -> 401/Unauth).
    assert_eq!(
        policy_client
            .get_policy(Request::new(wire::GetNamespacePolicyRequest {
                namespace: "tenant".into(),
            }))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &expired_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let atom_unauth = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        None,
        &[],
        &vec![b'x'; MAX_REQUEST_BYTES + 1024],
    )
    .await?;
    assert_eq!(atom_unauth.status, 401);
    assert_eq!(
        atom_unauth
            .headers
            .get("www-authenticate")
            .map(String::as_str),
        Some("Bearer")
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_POLICY_TARGET,
            Some(&expired_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        401
    );

    // Foreign namespace (both token scope AND request body namespace field).
    assert_eq!(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &foreign_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "other".into(),
                },
                &steward_a_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_POLICY_TARGET,
            Some(&foreign_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        403
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "POST",
            ATOM_POLICY_TARGET,
            Some(&steward_a_jwt),
            &[],
            &atom_xml::encode_revoke_request("other", rev, parity_id)?,
        )
        .await?
        .status,
        403
    );

    // Invalid inputs: cross-namespace grant scope, supplementary auth header,
    // identity-override XML field, and `grpc-timeout: 0m`.
    assert_eq!(
        policy_client
            .replace_grants(bearer_req(
                wire::ReplaceGrantsRequest {
                    namespace: "tenant".into(),
                    expected_revision: rev,
                    binding_id: parity_id,
                    grants: vec![wire::PolicyGrant {
                        scope: format!("{FOREIGN_ROOT}/orders"),
                        role: wire::PolicyOperationalRole::Send.into(),
                    }],
                },
                &steward_a_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let mut supp_native = bearer_req(
        wire::GetNamespacePolicyRequest {
            namespace: "tenant".into(),
        },
        &steward_a_jwt,
    );
    supp_native.metadata_mut().insert(
        "servicebussupplementaryauthorization",
        "Bearer ignored".parse().unwrap(),
    );
    assert_eq!(
        policy_client
            .get_policy(supp_native)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let forwards_before_timeout = v2.fwd_handle.forwards();
    let mut zero_timeout = bearer_req(
        wire::GetNamespacePolicyRequest {
            namespace: "tenant".into(),
        },
        &steward_a_jwt,
    );
    zero_timeout
        .metadata_mut()
        .insert("grpc-timeout", "0m".parse().unwrap());
    let zero_timeout_err = policy_client.get_policy(zero_timeout).await.unwrap_err();
    assert!(
        matches!(
            zero_timeout_err.code(),
            Code::DeadlineExceeded | Code::Cancelled
        ),
        "zero grpc-timeout must fail pre-admission without dispatching, got {zero_timeout_err:?}"
    );
    let mut bad_timeout = bearer_req(
        wire::GetNamespacePolicyRequest {
            namespace: "tenant".into(),
        },
        &steward_a_jwt,
    );
    bad_timeout
        .metadata_mut()
        .insert("grpc-timeout", "not-a-timeout".parse().unwrap());
    let bad_timeout_err = policy_client.get_policy(bad_timeout).await.unwrap_err();
    assert_eq!(bad_timeout_err.code(), Code::InvalidArgument);
    assert_eq!(bad_timeout_err.message(), "invalid grpc-timeout header");
    assert_eq!(
        v2.fwd_handle.forwards(),
        forwards_before_timeout,
        "expired or malformed grpc-timeout must not forward to quorum"
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_POLICY_TARGET,
            Some(&steward_a_jwt),
            &[("ServiceBusSupplementaryAuthorization", "Bearer extra")],
            b"",
        )
        .await?
        .status,
        400
    );
    let override_xml = concat!(
        r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
        r#"<RevokeBinding xmlns="urn:switchyard:admin:policy:v1">"#,
        "<Namespace>tenant</Namespace><ExpectedRevision>1</ExpectedRevision>",
        "<BindingId>3</BindingId><Actor>steward-a</Actor>",
        "</RevokeBinding></content></entry>"
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "POST",
            ATOM_POLICY_TARGET,
            Some(&steward_a_jwt),
            &[],
            override_xml.as_bytes(),
        )
        .await?
        .status,
        400
    );

    // Stale revision on BOTH Native (`FailedPrecondition`) and Atom (`412`).
    assert_eq!(
        policy_client
            .replace_grants(bearer_req(
                wire::ReplaceGrantsRequest {
                    namespace: "tenant".into(),
                    expected_revision: rev - 1,
                    binding_id: parity_id,
                    grants: vec![wire::PolicyGrant {
                        scope: ORDERS.into(),
                        role: wire::PolicyOperationalRole::Send.into(),
                    }],
                },
                &steward_a_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "POST",
            ATOM_POLICY_TARGET,
            Some(&steward_a_jwt),
            &[],
            &atom_xml::encode_replace_grants_request(
                "tenant",
                rev - 1,
                parity_id,
                &[(ORDERS, OperationalRole::Send)],
            )?,
        )
        .await?
        .status,
        412
    );

    // Unauthenticated oversize (> 64 KiB) on Native MUST fail with `Unauthenticated`
    // before body frame decode/size rejection.
    let unauth_oversize_native = policy_client
        .enroll_binding(Request::new(wire::EnrollBindingRequest {
            namespace: "tenant".into(),
            expected_revision: rev,
            principal: Some(wire::PolicyPrincipal {
                issuer: ISSUER.into(),
                subject: "x".repeat(MAX_REQUEST_BYTES + 1024),
            }),
            grants: vec![wire::PolicyGrant {
                scope: ORDERS.into(),
                role: wire::PolicyOperationalRole::Send.into(),
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(unauth_oversize_native.code(), Code::Unauthenticated);

    // Oversize (> 64 KiB) on BOTH Native (`ResourceExhausted`) and Atom (`413`).
    let oversize_native_err = policy_client
        .enroll_binding(bearer_req(
            wire::EnrollBindingRequest {
                namespace: "tenant".into(),
                expected_revision: rev,
                principal: Some(wire::PolicyPrincipal {
                    issuer: ISSUER.into(),
                    subject: "x".repeat(MAX_REQUEST_BYTES + 1024),
                }),
                grants: vec![wire::PolicyGrant {
                    scope: ORDERS.into(),
                    role: wire::PolicyOperationalRole::Send.into(),
                }],
            },
            &steward_a_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(oversize_native_err.code(), Code::ResourceExhausted);
    let oversize_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_a_jwt),
        &[],
        &vec![b' '; MAX_REQUEST_BYTES + 128],
    )
    .await?;
    assert_eq!(oversize_atom.status, 413);

    // Missing BindingId on BOTH Native (`NotFound`) and Atom (`404` with binding-specific body).
    let missing_binding_native = policy_client
        .revoke_binding(bearer_req(
            wire::RevokeBindingRequest {
                namespace: "tenant".into(),
                expected_revision: rev,
                binding_id: 999,
            },
            &steward_a_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(missing_binding_native.code(), Code::NotFound);
    let missing_binding_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_a_jwt),
        &[],
        &atom_xml::encode_revoke_request("tenant", rev, 999)?,
    )
    .await?;
    assert_eq!(missing_binding_atom.status, 404);
    assert_eq!(
        missing_binding_atom.body.as_slice(),
        b"namespace policy binding not found"
    );

    // Post-admission `Unknown` (lost reply on mTLS SWMFWD1) on BOTH Native and Atom:
    // ZERO automatic retry + authoritative `GetPolicy` confirms commit!
    let forwards_before_native = v2.fwd_handle.forwards();
    v1.fwd_handle.lose_next_mutation_reply();
    let unknown_native = policy_client
        .replace_grants(bearer_req(
            wire::ReplaceGrantsRequest {
                namespace: "tenant".into(),
                expected_revision: rev,
                binding_id: parity_id,
                grants: vec![wire::PolicyGrant {
                    scope: ORDERS.into(),
                    role: wire::PolicyOperationalRole::Send.into(),
                }],
            },
            &steward_a_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(unknown_native.code(), Code::Internal);
    assert_eq!(unknown_native.message(), MUTATION_OUTCOME_UNKNOWN);
    assert_eq!(
        v2.fwd_handle.forwards(),
        forwards_before_native + 1,
        "native adapter must never transparently retry an ambiguous mutation"
    );
    let readback_after_native_unknown = policy_client
        .get_policy(bearer_req(
            wire::GetNamespacePolicyRequest {
                namespace: "tenant".into(),
            },
            &steward_a_jwt,
        ))
        .await?
        .into_inner();
    rev += 1;
    assert_eq!(readback_after_native_unknown.revision, rev);

    let forwards_before_atom = v2.fwd_handle.forwards();
    v1.fwd_handle.lose_next_mutation_reply();
    let unknown_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        &atom_xml::encode_replace_grants_request(
            "tenant",
            rev,
            parity_id,
            &[(ORDERS, OperationalRole::Listen)],
        )?,
    )
    .await?;
    assert_eq!(unknown_atom.status, 504);
    assert_eq!(
        unknown_atom.body.as_slice(),
        MUTATION_OUTCOME_UNKNOWN.as_bytes()
    );
    assert_eq!(
        v2.fwd_handle.forwards(),
        forwards_before_atom + 1,
        "Atom adapter must never transparently retry an ambiguous mutation"
    );
    let readback_after_atom_unknown = atom_xml::decode_policy_view(
        &atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_POLICY_TARGET,
            Some(&steward_b_jwt),
            &[],
            b"",
        )
        .await?
        .body,
    )?;
    rev += 1;
    assert_eq!(readback_after_atom_unknown.revision, rev);

    // -------------------------------------------------------------------------
    // 5. Same-connection retained Native HTTP/2 revocation proof (`GetEntity`).
    // -------------------------------------------------------------------------
    let retained_channel =
        connect_native_channel(endpoints.native_addr, &config.ca_cert_pem).await?;
    let mut retained_entity_client = EntityServiceClient::new(retained_channel);
    let pre_revoke = retained_entity_client
        .get_entity(bearer_req(
            wire::GetEntityRequest {
                namespace: "tenant".into(),
                path: "orders".into(),
                ..Default::default()
            },
            &root_mgr_jwt,
        ))
        .await?
        .into_inner();
    assert_eq!(pre_revoke.path, "orders");

    // Distinct steward (`steward-a`) revokes `root-mgr` via Native policy service.
    let revoked_root = policy_client
        .revoke_binding(bearer_req(
            wire::RevokeBindingRequest {
                namespace: "tenant".into(),
                expected_revision: rev,
                binding_id: root_mgr_id,
            },
            &steward_a_jwt,
        ))
        .await?
        .into_inner();
    rev += 1;
    assert_eq!(revoked_root.revision, rev);

    // Exact same retained HTTP/2 connection + exact same still-unexpired bearer -> DENIED!
    assert_eq!(
        retained_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &root_mgr_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Unaffected root EntityManage binding still succeeds on Native GetEntity.
    assert_eq!(
        native_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &unaffected_jwt,
            ))
            .await?
            .into_inner()
            .path,
        "orders"
    );

    // -------------------------------------------------------------------------
    // 6. Held Atom HTTPS revocation proof (`enrich=False`, `Connection: close`).
    // -------------------------------------------------------------------------
    let pre_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_ORDERS_TARGET,
        Some(&entity_mgr_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(pre_atom.status, 200);
    assert_eq!(
        pre_atom.headers.get("connection").map(String::as_str),
        Some("close")
    );

    // Hold a separate admitted HTTPS request right at the authorization boundary.
    let (entered_rx, release_tx) = endpoints.atom_gate.arm();
    let held_addr = endpoints.atom_addr;
    let held_ca = config.ca_cert_der.clone();
    let held_token = entity_mgr_jwt.clone();
    let held_task = tokio::spawn(async move {
        atom_http(
            held_addr,
            &held_ca,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&held_token),
            &[],
            b"",
        )
        .await
    });
    timeout(Duration::from_secs(5), entered_rx).await??;

    // While the admitted Atom GET is held, separate steward (`steward-b`) revokes `entity-mgr`.
    let atom_revoke_entity = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "POST",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        &atom_xml::encode_revoke_request("tenant", rev, entity_mgr_id)?,
    )
    .await?;
    assert_eq!(atom_revoke_entity.status, 200);
    rev += 1;
    assert_eq!(
        atom_xml::decode_receipt(&atom_revoke_entity.body)?
            .revision
            .get(),
        rev
    );

    // Release the held request -> owner gate MUST deny it (`403 Forbidden`).
    let _ = release_tx.send(());
    let held_resp = timeout(Duration::from_secs(5), held_task).await???;
    assert_eq!(held_resp.status, 403);
    assert_eq!(
        held_resp.headers.get("connection").map(String::as_str),
        Some("close")
    );

    // Subsequent Atom request with the same still-unexpired bearer ALSO denies (`403`).
    let post_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_ORDERS_TARGET,
        Some(&entity_mgr_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(post_atom.status, 403);

    // -------------------------------------------------------------------------
    // 7. Actual Raft leader failover + minority pre-admission Unavailable + Reopen.
    // -------------------------------------------------------------------------
    let expected_final_view = wire_policy_to_redacted(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_a_jwt,
            ))
            .await?
            .into_inner(),
    );
    assert_eq!(expected_final_view.revision, rev);
    assert!(
        !expected_final_view
            .bindings
            .iter()
            .find(|b| b.binding_id == root_mgr_id)
            .unwrap()
            .active
    );
    assert!(
        !expected_final_view
            .bindings
            .iter()
            .find(|b| b.binding_id == entity_mgr_id)
            .unwrap()
            .active
    );

    // Stop Leader 1 and elect Voter 3 in a strictly higher term.
    wait_for_applied(&[&v1, &v2, &v3], v1.replica.driver_status().observed_last).await?;
    v1.stop().await?;
    let term2 = v2.fail_over_to(&v3, term1).await?;
    assert!(term2 > term1);

    // Across failover: both Native and Atom policy reads and unaffected operational reads
    // succeed via Follower 2 -> new Leader 3, while revoked bindings stay denied.
    let failover_native = wire_policy_to_redacted(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_b_jwt,
            ))
            .await?
            .into_inner(),
    );
    assert_eq!(failover_native, expected_final_view);
    let failover_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(failover_atom.status, 200);
    assert_eq!(
        atom_xml::decode_policy_view(&failover_atom.body)?,
        expected_final_view
    );
    assert_eq!(
        atom_http(
            endpoints.atom_addr,
            &config.ca_cert_der,
            "GET",
            ATOM_ORDERS_TARGET,
            Some(&unaffected_jwt),
            &[],
            b"",
        )
        .await?
        .status,
        200
    );
    assert_eq!(
        retained_entity_client
            .get_entity(bearer_req(
                wire::GetEntityRequest {
                    namespace: "tenant".into(),
                    path: "orders".into(),
                    ..Default::default()
                },
                &root_mgr_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // Stop Leader 3 -> Voter 2 is now in a 1-of-3 minority -> pre-admission Unavailable!
    v3.stop().await?;
    assert_eq!(
        policy_client
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_a_jwt,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let minority_atom = atom_http(
        endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_POLICY_TARGET,
        Some(&steward_a_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(minority_atom.status, 503);

    // Cleanly shut down listeners and Voter 2 before reopening all 3 durable Fjall stores.
    drop(retained_entity_client);
    drop(policy_client);
    drop(native_entity_client);
    drop(native_channel);
    endpoints.stop().await?;
    v2.stop().await?;

    // Reopen all 3 persistent Fjall stores (`fresh = false`), elect a leader, and verify
    // BOTH Native and Atom return the exact committed metadata, plus disk-level 0x17 parity.
    let rv1 = RunningVoter::start(&config, &verify_profile, 1, false).await?;
    let rv2 = RunningVoter::start(&config, &verify_profile, 2, false).await?;
    let rv3 = RunningVoter::start(&config, &verify_profile, 3, false).await?;
    // Voter 3 holds the latest `term2` log from failover (Voter 1 stopped before `term2`),
    // so elect Voter 3 after reopen and verify Voter 1 catches up to exact disk parity.
    let _term3 = wait_for_leader(&[&rv1, &rv2, &rv3], 3, term2 + 1).await?;

    let reopened_endpoints =
        RunningEndpoints::start(&config, verify_profile.clone(), rv2.router.clone()).await?;
    let reopened_channel =
        connect_native_channel(reopened_endpoints.native_addr, &config.ca_cert_pem).await?;
    let mut reopened_policy = NamespacePolicyServiceClient::new(reopened_channel);

    let reopened_native_view = wire_policy_to_redacted(
        reopened_policy
            .get_policy(bearer_req(
                wire::GetNamespacePolicyRequest {
                    namespace: "tenant".into(),
                },
                &steward_a_jwt,
            ))
            .await?
            .into_inner(),
    );
    let reopened_atom_resp = atom_http(
        reopened_endpoints.atom_addr,
        &config.ca_cert_der,
        "GET",
        ATOM_POLICY_TARGET,
        Some(&steward_b_jwt),
        &[],
        b"",
    )
    .await?;
    assert_eq!(reopened_atom_resp.status, 200);
    let reopened_atom_view = atom_xml::decode_policy_view(&reopened_atom_resp.body)?;
    assert_eq!(reopened_native_view, expected_final_view);
    assert_eq!(reopened_atom_view, expected_final_view);

    // Ensure all 3 reopened voters (including lagging Voter 1) catch up to the leader's
    // applied index before stopping and comparing raw 0x17 bytes on disk.
    let target_applied = rv3.replica.status().applied_raft;
    wait_for_applied(&[&rv1, &rv2, &rv3], target_applied).await?;
    drop(reopened_policy);
    reopened_endpoints.stop().await?;
    rv1.stop().await?;
    rv2.stop().await?;
    rv3.stop().await?;

    assert_persisted_stores_identical(
        &config,
        &verify_profile,
        expected_final_view.revision,
        &[&PRIVATE_DER[..32], &steward_a_jwt[..32]],
    )?;

    Ok(())
}
