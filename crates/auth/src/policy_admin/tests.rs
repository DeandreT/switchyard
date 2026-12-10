use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::json;

use super::*;
use crate::{JwtPolicy, ResourceScope};

const ISSUER: &str = "https://issuer.example/";
const AUDIENCE: &str = "urn:switchyard:tenant";
const ROOT: &str = "amqps://tenant.servicebus.windows.net";
const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
const ORDERS_ARCHIVE: &str = "amqps://tenant.servicebus.windows.net/orders-archive";
const OTHER_ROOT: &str = "amqps://other.servicebus.windows.net";
const NOW_SEC: u64 = 1_700_000_000;
const NOW_MS: u64 = NOW_SEC * 1000;

fn test_rsa_key() -> RsaKeyPair {
    let der = STANDARD
        .decode(crate::jwt::tests::PRIVATE_DER)
        .expect("decode RSA test key");
    RsaKeyPair::from_der(&der).expect("parse RSA test key")
}

fn sign_jwt(subject: &str, iat: u64, exp: u64) -> String {
    let header = json!({
        "alg": "RS256",
        "kid": "key-1",
        "typ": "switchyard+jwt"
    });
    let claims = json!({
        "iss": ISSUER,
        "sub": subject,
        "aud": AUDIENCE,
        "iat": iat,
        "exp": exp,
        "roles": ["ClusterAdministrator", "NamespaceAdministrator"]
    });
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string()),
    );
    let key = test_rsa_key();
    let mut sig = vec![0u8; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        input.as_bytes(),
        &mut sig,
    )
    .expect("sign JWT");
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig))
}

fn make_profile(extra_bindings: &[(&str, &str, &[&str])]) -> (PolicyAuthority, VerifyProfile) {
    let mut bindings = vec![
        json!({"subject": "steward-1", "scope": ROOT, "permissions": ["manage"]}),
        json!({"subject": "steward-no-root", "scope": ORDERS, "permissions": ["manage"]}),
        json!({"subject": "legacy-root-admin", "scope": ROOT, "permissions": ["manage"]}),
        json!({"subject": "op-sender", "scope": ORDERS, "permissions": ["send"]}),
        json!({"subject": "op-listener", "scope": ROOT, "permissions": ["listen"]}),
        json!({"subject": "op-manager", "scope": ROOT, "permissions": ["manage"]}),
    ];
    for (sub, scope, perms) in extra_bindings {
        bindings.push(json!({"subject": sub, "scope": scope, "permissions": perms}));
    }
    let config = json!({
        "version": 1,
        "issuer": ISSUER,
        "audience": AUDIENCE,
        "keys": [{
            "kid": "key-1",
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "n": crate::jwt::tests::MODULUS,
            "e": "AQAB"
        }],
        "bindings": bindings
    });
    let jwt = JwtPolicy::from_json(&config.to_string()).expect("valid jwt policy");
    let root = ResourceScope::parse(ROOT).expect("valid root");
    let profile_id = VerifyProfileId::new("profile-v1").expect("valid profile id");
    let authority = PolicyAuthority::new(
        "cluster-a",
        "group-1",
        "tenant",
        root.clone(),
        profile_id.clone(),
    )
    .expect("valid authority");
    let profile = VerifyProfile::new(profile_id, jwt, root).expect("valid profile");
    (authority, profile)
}

fn bootstrap(authority: &PolicyAuthority, profile: &VerifyProfile) -> NamespacePolicyRecord {
    let steward = profile.principal_for_subject("steward-1").unwrap();
    let (record, receipt) = apply_policy_mutation(
        authority,
        profile,
        None,
        &PolicyMutation::Bootstrap {
            authority: authority.clone(),
            stewards: vec![steward],
        },
        NOW_MS,
    )
    .expect("bootstrap succeeds");
    assert_eq!(receipt.revision, PolicyRevision::INITIAL);
    record
}

#[test]
fn canonical_codec_round_trip_and_fail_closed_decode() {
    let (authority, profile) = make_profile(&[]);
    let record = bootstrap(&authority, &profile);
    let steward_actor = profile
        .authenticate_jwt(&sign_jwt("steward-1", NOW_SEC - 10, NOW_SEC + 300), NOW_SEC)
        .unwrap();
    let op_principal = profile.principal_for_subject("op-sender").unwrap();
    let orders = ResourceScope::parse(ORDERS).unwrap();
    let grant = CanonicalGrant::new(authority.namespace_root(), orders, OperationalRole::Send)
        .expect("valid grant");

    let (record, receipt) = apply_policy_mutation(
        &authority,
        &profile,
        Some(&record),
        &PolicyMutation::Steward {
            actor: steward_actor,
            command: StewardCommand::EnrollBinding {
                expected_revision: PolicyRevision::INITIAL,
                principal: op_principal,
                grants: vec![grant],
            },
        },
        NOW_MS,
    )
    .expect("enroll succeeds");
    assert_eq!(receipt.revision.get(), 2);
    assert_eq!(receipt.binding_id.unwrap().get(), 2);
    assert_eq!(receipt.binding_epoch.unwrap().get(), 1);

    let encoded = record.encode().expect("encode canonical");
    assert_eq!(NamespacePolicyRecord::decode(&encoded).unwrap(), record);

    // Trailing byte is rejected.
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert_eq!(
        NamespacePolicyRecord::decode(&trailing),
        Err(PolicyAdminError::Malformed)
    );

    // Unknown version is rejected.
    let mut bad_version = encoded.clone();
    bad_version[4..8].copy_from_slice(&2u32.to_be_bytes());
    assert_eq!(
        NamespacePolicyRecord::decode(&bad_version),
        Err(PolicyAdminError::UnknownVersion)
    );

    // Unknown role tag is rejected.
    let mut bad_role = encoded.clone();
    *bad_role.last_mut().unwrap() = 99;
    assert_eq!(
        NamespacePolicyRecord::decode(&bad_role),
        Err(PolicyAdminError::UnknownRole)
    );

    // Oversized > 64 KiB rejected before decode.
    assert_eq!(
        NamespacePolicyRecord::decode(&vec![0u8; MAX_RECORD_BYTES + 1]),
        Err(PolicyAdminError::TooLarge)
    );

    // Redacted view omits raw principal strings and issuers.
    let redacted = record.redacted_view().unwrap();
    let redacted_json = serde_json::to_string(&redacted).unwrap();
    assert!(!redacted_json.contains("steward-1"));
    assert!(!redacted_json.contains("op-sender"));
    assert!(!redacted_json.contains(ISSUER));
    let debug_text = format!("{record:?}");
    assert!(!debug_text.contains("steward-1"));
    assert!(!debug_text.contains("op-sender"));
}

#[test]
fn least_privilege_stewardship_and_non_disclosure() {
    let (authority, profile) = make_profile(&[]);
    let record = bootstrap(&authority, &profile);

    let steward_actor = profile
        .authenticate_jwt(&sign_jwt("steward-1", NOW_SEC - 10, NOW_SEC + 300), NOW_SEC)
        .unwrap();
    let legacy_admin = profile
        .authenticate_jwt(
            &sign_jwt("legacy-root-admin", NOW_SEC - 10, NOW_SEC + 300),
            NOW_SEC,
        )
        .unwrap();
    let op_manager = profile
        .authenticate_jwt(
            &sign_jwt("op-manager", NOW_SEC - 10, NOW_SEC + 300),
            NOW_SEC,
        )
        .unwrap();

    let root = authority.namespace_root().clone();
    let orders = ResourceScope::parse(ORDERS).unwrap();
    let orders_archive = ResourceScope::parse(ORDERS_ARCHIVE).unwrap();

    // Legacy root Manage NOT enrolled as steward cannot read or mutate policy,
    // and fails with Denied even when passing a stale revision or missing ID.
    assert_eq!(
        authorize_steward(&authority, &record, &legacy_admin, NOW_MS),
        Err(PolicyAdminError::Denied)
    );
    assert_eq!(
        apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: legacy_admin,
                command: StewardCommand::RevokeBinding {
                    expected_revision: PolicyRevision::new(999).unwrap(),
                    binding_id: BindingId::new(999).unwrap(),
                },
            },
            NOW_MS,
        ),
        Err(PolicyAdminError::Denied)
    );

    // Steward cannot perform operational data or entity management actions
    // despite holding legacy namespace-root Manage in JWT envelope.
    for role in [
        OperationalRole::Send,
        OperationalRole::Listen,
        OperationalRole::EntityManage,
    ] {
        assert_eq!(
            authorize_operational(&authority, &record, &steward_actor, &orders, role, NOW_MS),
            Err(PolicyAdminError::Denied)
        );
    }

    // Steward cannot edit its own steward slot or re-enroll itself (no self-elevation).
    assert_eq!(
        apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: steward_actor.clone(),
                command: StewardCommand::ReplaceGrants {
                    expected_revision: record.revision(),
                    binding_id: BindingId::new(1).unwrap(),
                    grants: vec![
                        CanonicalGrant::new(&root, orders.clone(), OperationalRole::Send).unwrap()
                    ],
                },
            },
            NOW_MS,
        ),
        Err(PolicyAdminError::StewardImmutable)
    );
    assert_eq!(
        apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: steward_actor.clone(),
                command: StewardCommand::EnrollBinding {
                    expected_revision: record.revision(),
                    principal: profile.principal_for_subject("steward-1").unwrap(),
                    grants: vec![
                        CanonicalGrant::new(&root, orders.clone(), OperationalRole::Send).unwrap()
                    ],
                },
            },
            NOW_MS,
        ),
        Err(PolicyAdminError::DuplicatePrincipal)
    );

    // Enroll op-manager with EntityManage ONLY on orders: grants neither Send,
    // Listen, sibling orders-archive, nor policy admin.
    let (record, _) = apply_policy_mutation(
        &authority,
        &profile,
        Some(&record),
        &PolicyMutation::Steward {
            actor: steward_actor,
            command: StewardCommand::EnrollBinding {
                expected_revision: record.revision(),
                principal: profile.principal_for_subject("op-manager").unwrap(),
                grants: vec![
                    CanonicalGrant::new(&root, orders.clone(), OperationalRole::EntityManage)
                        .unwrap(),
                ],
            },
        },
        NOW_MS,
    )
    .unwrap();

    assert!(
        authorize_operational(
            &authority,
            &record,
            &op_manager,
            &orders,
            OperationalRole::EntityManage,
            NOW_MS,
        )
        .is_ok()
    );
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &op_manager,
            &orders,
            OperationalRole::Send,
            NOW_MS,
        ),
        Err(PolicyAdminError::Denied)
    );
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &op_manager,
            &orders,
            OperationalRole::Listen,
            NOW_MS,
        ),
        Err(PolicyAdminError::Denied)
    );
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &op_manager,
            &orders_archive,
            OperationalRole::EntityManage,
            NOW_MS,
        ),
        Err(PolicyAdminError::Denied)
    );
    assert_eq!(
        authorize_steward(&authority, &record, &op_manager, NOW_MS),
        Err(PolicyAdminError::Denied)
    );
}

#[test]
fn revoke_tombstone_immutability_regrant_epoch_and_slot_cap() {
    // JwtPolicy allows up to 64 total bindings, so build a dedicated 64-binding profile.
    let mut bindings =
        vec![json!({"subject": "steward-1", "scope": ROOT, "permissions": ["manage"]})];
    for i in 0..63 {
        bindings.push(
            json!({"subject": format!("worker-{i}"), "scope": ORDERS, "permissions": ["send"]}),
        );
    }
    let config = json!({
        "version": 1,
        "issuer": ISSUER,
        "audience": AUDIENCE,
        "keys": [{
            "kid": "key-1",
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "n": crate::jwt::tests::MODULUS,
            "e": "AQAB"
        }],
        "bindings": bindings
    });
    let jwt = JwtPolicy::from_json(&config.to_string()).unwrap();
    let root = ResourceScope::parse(ROOT).unwrap();
    let orders = ResourceScope::parse(ORDERS).unwrap();
    let profile_id = VerifyProfileId::new("profile-cap").unwrap();
    let authority = PolicyAuthority::new(
        "cluster-a",
        "group-1",
        "tenant",
        root.clone(),
        profile_id.clone(),
    )
    .unwrap();
    let profile = VerifyProfile::new(profile_id, jwt, root.clone()).unwrap();
    let mut record = bootstrap(&authority, &profile);
    let steward_actor = profile
        .authenticate_jwt(&sign_jwt("steward-1", NOW_SEC - 10, NOW_SEC + 300), NOW_SEC)
        .unwrap();

    // Fill all 63 operational slots (1 steward + 63 operational = 64 total).
    for i in 0..63 {
        let p = profile
            .principal_for_subject(&format!("worker-{i}"))
            .unwrap();
        let (next, _) = apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: steward_actor.clone(),
                command: StewardCommand::EnrollBinding {
                    expected_revision: record.revision(),
                    principal: p,
                    grants: vec![
                        CanonicalGrant::new(&root, orders.clone(), OperationalRole::Send).unwrap(),
                    ],
                },
            },
            NOW_MS,
        )
        .unwrap();
        record = next;
    }
    assert_eq!(record.bindings().len(), MAX_BINDING_SLOTS);

    // Revoke worker-0 (binding ID 2): slot becomes tombstone, epoch advances 1 -> 2.
    let worker0_actor = profile
        .authenticate_jwt(&sign_jwt("worker-0", NOW_SEC - 10, NOW_SEC + 300), NOW_SEC)
        .unwrap();
    let auth_before = authorize_operational(
        &authority,
        &record,
        &worker0_actor,
        &orders,
        OperationalRole::Send,
        NOW_MS,
    )
    .unwrap();
    assert_eq!(auth_before.binding_id.get(), 2);
    assert_eq!(auth_before.binding_epoch.get(), 1);
    let pinned_old =
        worker0_actor.with_pinned_binding(auth_before.binding_id, auth_before.binding_epoch);

    let (record, rev_receipt) = apply_policy_mutation(
        &authority,
        &profile,
        Some(&record),
        &PolicyMutation::Steward {
            actor: steward_actor.clone(),
            command: StewardCommand::RevokeBinding {
                expected_revision: record.revision(),
                binding_id: auth_before.binding_id,
            },
        },
        NOW_MS,
    )
    .unwrap();
    assert_eq!(rev_receipt.binding_epoch.unwrap().get(), 2);
    assert_eq!(record.bindings().len(), MAX_BINDING_SLOTS);

    // Re-enrolling revoked worker-0 is rejected (tombstone uniqueness!).
    assert_eq!(
        apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: steward_actor.clone(),
                command: StewardCommand::EnrollBinding {
                    expected_revision: record.revision(),
                    principal: profile.principal_for_subject("worker-0").unwrap(),
                    grants: vec![
                        CanonicalGrant::new(&root, orders.clone(), OperationalRole::Send).unwrap(),
                    ],
                },
            },
            NOW_MS,
        ),
        Err(PolicyAdminError::DuplicatePrincipal)
    );

    // Regranting worker-0 advances epoch 2 -> 3; old pinned epoch 1 stays dead!
    let (record, regrant_receipt) = apply_policy_mutation(
        &authority,
        &profile,
        Some(&record),
        &PolicyMutation::Steward {
            actor: steward_actor,
            command: StewardCommand::RegrantBinding {
                expected_revision: record.revision(),
                binding_id: auth_before.binding_id,
                grants: vec![
                    CanonicalGrant::new(&root, orders.clone(), OperationalRole::Send).unwrap(),
                ],
            },
        },
        NOW_MS,
    )
    .unwrap();
    assert_eq!(regrant_receipt.binding_epoch.unwrap().get(), 3);
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &pinned_old,
            &orders,
            OperationalRole::Send,
            NOW_MS,
        ),
        Err(PolicyAdminError::BindingEpochMismatch)
    );
    let auth_after = authorize_operational(
        &authority,
        &record,
        &worker0_actor,
        &orders,
        OperationalRole::Send,
        NOW_MS,
    )
    .unwrap();
    assert_eq!(auth_after.binding_epoch.get(), 3);

    // Cross-namespace scope is refused on grant creation.
    let other_scope = ResourceScope::parse(OTHER_ROOT).unwrap();
    assert_eq!(
        CanonicalGrant::new(&root, other_scope, OperationalRole::Send),
        Err(PolicyAdminError::AuthorityMismatch)
    );
}

#[test]
fn issuer_aliases_legacy_envelope_upper_bound_and_counter_overflow_fail_closed() {
    let (authority, profile) = make_profile(&[]);
    let record = bootstrap(&authority, &profile);
    let steward_actor = profile
        .authenticate_jwt(&sign_jwt("steward-1", NOW_SEC - 10, NOW_SEC + 300), NOW_SEC)
        .unwrap();

    // Issuer alias without trailing slash or with uppercase host is NOT identical.
    for alias in ["https://issuer.example", "HTTPS://ISSUER.EXAMPLE/"] {
        let aliased = PrincipalTuple::new(profile.id().clone(), alias, "op-sender").unwrap();
        assert!(!profile.contains_principal(&aliased));
        assert_eq!(
            apply_policy_mutation(
                &authority,
                &profile,
                Some(&record),
                &PolicyMutation::Steward {
                    actor: steward_actor.clone(),
                    command: StewardCommand::EnrollBinding {
                        expected_revision: record.revision(),
                        principal: aliased,
                        grants: vec![
                            CanonicalGrant::new(
                                authority.namespace_root(),
                                authority.namespace_root().clone(),
                                OperationalRole::Send,
                            )
                            .unwrap()
                        ],
                    },
                },
                NOW_MS,
            ),
            Err(PolicyAdminError::ProfileMismatch)
        );
    }

    // Legacy JWT envelope acts as an upper bound: op-sender has committed root
    // Send, but legacy JWT binding only covers /orders -> /billing is denied.
    let (record, _) = apply_policy_mutation(
        &authority,
        &profile,
        Some(&record),
        &PolicyMutation::Steward {
            actor: steward_actor.clone(),
            command: StewardCommand::EnrollBinding {
                expected_revision: record.revision(),
                principal: profile.principal_for_subject("op-sender").unwrap(),
                grants: vec![
                    CanonicalGrant::new(
                        authority.namespace_root(),
                        authority.namespace_root().clone(),
                        OperationalRole::Send,
                    )
                    .unwrap(),
                ],
            },
        },
        NOW_MS,
    )
    .unwrap();

    let sender_token = sign_jwt("op-sender", NOW_SEC - 10, NOW_SEC + 10);
    let sender_actor = profile.authenticate_jwt(&sender_token, NOW_SEC).unwrap();
    let encoded_actor = sender_actor.encode_evidence().unwrap();
    assert_eq!(
        SealedActor::decode_evidence(&encoded_actor).unwrap(),
        sender_actor
    );
    // Sealed evidence never embeds raw bearer token bytes.
    assert!(
        !encoded_actor
            .windows(sender_token.len().min(32))
            .any(|w| w == &sender_token.as_bytes()[..sender_token.len().min(32)])
    );

    let orders = ResourceScope::parse(ORDERS).unwrap();
    let billing = ResourceScope::parse("amqps://tenant.servicebus.windows.net/billing").unwrap();
    assert!(
        authorize_operational(
            &authority,
            &record,
            &sender_actor,
            &orders,
            OperationalRole::Send,
            NOW_MS,
        )
        .is_ok()
    );
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &sender_actor,
            &billing,
            OperationalRole::Send,
            NOW_MS,
        ),
        Err(PolicyAdminError::Denied)
    );
    // Exact expiry boundary: exp is exclusive.
    assert_eq!(
        authorize_operational(
            &authority,
            &record,
            &sender_actor,
            &orders,
            OperationalRole::Send,
            (NOW_SEC + 10) * 1000,
        ),
        Err(PolicyAdminError::CredentialExpired)
    );

    // Counter overflow fails closed instead of wrapping.
    let mut overflow_record = record;
    overflow_record.revision = PolicyRevision::new(u64::MAX).unwrap();
    assert_eq!(
        apply_policy_mutation(
            &authority,
            &profile,
            Some(&overflow_record),
            &PolicyMutation::Steward {
                actor: steward_actor,
                command: StewardCommand::RevokeBinding {
                    expected_revision: PolicyRevision::new(u64::MAX).unwrap(),
                    binding_id: BindingId::new(2).unwrap(),
                },
            },
            NOW_MS,
        ),
        Err(PolicyAdminError::CounterOverflow)
    );
}

#[test]
fn apply_policy_mutation_enforces_redacted_view_reply_budget() {
    let short_root = ResourceScope::parse("amqps://a.b").unwrap();
    let short_issuer = "https://a";
    let mut bindings_json = vec![json!({
        "subject": "s",
        "scope": "amqps://a.b",
        "permissions": ["manage"]
    })];
    for i in 1..64usize {
        bindings_json.push(json!({
            "subject": format!("u{i}"),
            "scope": "amqps://a.b",
            "permissions": ["send"]
        }));
    }
    let policy = JwtPolicy::from_json(
        &json!({
            "version": 1,
            "issuer": short_issuer,
            "audience": "aud",
            "keys": [{
                "kid": "key-1",
                "kty": "RSA",
                "alg": "RS256",
                "use": "sig",
                "n": crate::jwt::tests::MODULUS,
                "e": "AQAB"
            }],
            "bindings": bindings_json
        })
        .to_string(),
    )
    .unwrap();
    let profile = VerifyProfile::new(
        VerifyProfileId::new("p").unwrap(),
        policy,
        short_root.clone(),
    )
    .unwrap();
    let authority =
        PolicyAuthority::new("c", "g", "a", short_root.clone(), profile.id().clone()).unwrap();
    let steward = profile.principal_for_subject("s").unwrap();
    let (mut record, _) = apply_policy_mutation(
        &authority,
        &profile,
        None,
        &PolicyMutation::Bootstrap {
            authority: authority.clone(),
            stewards: vec![steward],
        },
        NOW_MS,
    )
    .unwrap();

    let token = {
        let header = json!({"alg": "RS256", "kid": "key-1", "typ": "switchyard+jwt"});
        let claims = json!({
            "iss": short_issuer,
            "sub": "s",
            "aud": "aud",
            "iat": NOW_SEC - 10,
            "exp": NOW_SEC + 60
        });
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let key = test_rsa_key();
        let mut sig = vec![0; key.public().modulus_len()];
        key.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input.as_bytes(),
            &mut sig,
        )
        .unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig))
    };
    let actor = profile.authenticate_jwt(&token, NOW_SEC).unwrap();

    let mut hit_too_large = false;
    for i in 1..64usize {
        let grants: Vec<CanonicalGrant> = (0..8usize)
            .map(|g| {
                let path = format!("{}-{}-{}", i, g, "x".repeat(240));
                let scope = ResourceScope::entity("a.b", &path).unwrap();
                CanonicalGrant::new(&short_root, scope, OperationalRole::Send).unwrap()
            })
            .collect();
        let principal = profile.principal_for_subject(&format!("u{i}")).unwrap();
        match apply_policy_mutation(
            &authority,
            &profile,
            Some(&record),
            &PolicyMutation::Steward {
                actor: actor.clone(),
                command: StewardCommand::EnrollBinding {
                    expected_revision: record.revision(),
                    principal,
                    grants,
                },
            },
            NOW_MS,
        ) {
            Ok((next, _)) => {
                // Every accepted mutation must remain readable within MAX_REPLY_BYTES.
                assert!(next.redacted_view().is_ok());
                record = next;
            }
            Err(PolicyAdminError::TooLarge) => {
                hit_too_large = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert!(
        hit_too_large,
        "expected byte budget rejection before slot cap"
    );
    assert!(record.redacted_view().is_ok());
}
