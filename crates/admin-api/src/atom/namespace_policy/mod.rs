//! Opt-in Switchyard-owned Atom HTTPS handler for `/$switchyard/namespace-policy`
//! and owner-gated operational entity/subscription definition `GET` (`enrich=False`).
//!
//! Installed explicitly on an isolated [`crate::atom::https::HttpsListener`]
//! configured with [`crate::atom::https::Configuration::managed_policy`].
//! Preserves all existing Atom routes when not installed and never falls back
//! to legacy local policy or unmanaged entity reads.

pub mod xml;

pub use xml::MAX_ATOM_POLICY_REPLY_BYTES;

use auth::policy_admin::{MAX_REPLY_BYTES, MAX_REQUEST_BYTES, VerifyProfile};
use domain::{AdminCatalogEntry, NamespaceName};
use hyper::{Method, StatusCode};

use crate::{
    EntityTarget,
    atom::{
        https::{
            Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile,
            Refusal, Reply,
        },
        queue, subscription_get, topic,
        xml::valid_scalar,
    },
    policy_admin::{EntityReadScope, PolicyBackend, PolicyBackendError, PolicyConflictKind},
};

/// Opt-in Atom HTTPS handler routing `/$switchyard/namespace-policy` and
/// owner-gated operational definition `GET` through one [`PolicyBackend`].
pub struct NamespacePolicyAtomHandler<P> {
    namespace: NamespaceName,
    verify_profile: VerifyProfile,
    backend: P,
}

impl<P: PolicyBackend> NamespacePolicyAtomHandler<P> {
    pub fn new(
        namespace: NamespaceName,
        verify_profile: VerifyProfile,
        backend: P,
    ) -> Result<Self, crate::atom::https::ConfigurationError> {
        let root = verify_profile.namespace_root();
        if root.path().next().is_some() || root.host().split('.').next() != Some(namespace.as_str())
        {
            return Err(crate::atom::https::ConfigurationError);
        }
        Ok(Self {
            namespace,
            verify_profile,
            backend,
        })
    }

    pub fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }
}

impl<P: PolicyBackend> Handler for NamespacePolicyAtomHandler<P> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        if head.sealed_actor().is_none() {
            return Err(Refusal::Unauthenticated);
        }
        match (head.method(), head.address(), head.profile()) {
            (&Method::GET, Address::NamespacePolicy, Profile::NamespacePolicyGet) => {
                Ok(BodyMode::Empty)
            }
            (&Method::POST, Address::NamespacePolicy, Profile::NamespacePolicyMutate) => {
                Ok(BodyMode::Bytes)
            }
            (&Method::GET, Address::Entity(path), Profile::DefinitionSingleton)
                if valid_scalar(path.as_str()) =>
            {
                Ok(BodyMode::Empty)
            }
            (&Method::GET, Address::Subscription { topic, name }, Profile::DefinitionSingleton)
                if valid_scalar(topic.as_str()) && valid_scalar(name.as_str()) =>
            {
                Ok(BodyMode::Empty)
            }
            (_, _, Profile::RuntimeUnavailable) => Err(Refusal::RuntimeUnavailable),
            _ => Err(Refusal::Unsupported),
        }
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            if head.namespace() != &self.namespace {
                return Err(Refusal::Forbidden);
            }
            let actor = head
                .sealed_actor()
                .cloned()
                .ok_or(Refusal::Unauthenticated)?;

            match (head.method(), head.address(), head.profile()) {
                (&Method::GET, Address::NamespacePolicy, Profile::NamespacePolicyGet) => {
                    if !request.body().is_empty() {
                        return Err(Refusal::Encoding);
                    }
                    let view = self
                        .backend
                        .get_policy(self.namespace.clone(), actor)
                        .await
                        .map_err(policy_refusal)?;
                    let bytes = xml::encode_policy_view(&view).map_err(|_| Refusal::Internal)?;
                    if bytes.len() > MAX_ATOM_POLICY_REPLY_BYTES {
                        return Err(Refusal::Internal);
                    }
                    Ok(Reply::definition(StatusCode::OK, bytes))
                }
                (&Method::POST, Address::NamespacePolicy, Profile::NamespacePolicyMutate) => {
                    if request.body().len() > MAX_REQUEST_BYTES {
                        return Err(Refusal::TooLarge);
                    }
                    let parsed = xml::decode_mutation_request(
                        request.body(),
                        &self.namespace,
                        &self.verify_profile,
                    )
                    .map_err(policy_refusal)?;
                    let receipt = self
                        .backend
                        .mutate_policy(parsed.namespace, actor, parsed.command)
                        .await
                        .map_err(policy_refusal)?;
                    let bytes = xml::encode_receipt(receipt).map_err(|_| Refusal::Internal)?;
                    if bytes.len() > MAX_REPLY_BYTES {
                        return Err(Refusal::Internal);
                    }
                    let status = if parsed.is_enroll {
                        StatusCode::CREATED
                    } else {
                        StatusCode::OK
                    };
                    Ok(Reply::definition(status, bytes))
                }
                (&Method::GET, Address::Entity(path), Profile::DefinitionSingleton) => {
                    if !request.body().is_empty() {
                        return Err(Refusal::Encoding);
                    }
                    let entry = self
                        .backend
                        .get_entity_authorized(
                            self.namespace.clone(),
                            EntityTarget::Entity(path.clone()),
                            EntityReadScope::CanonicalRoute,
                            actor,
                        )
                        .await
                        .map_err(policy_refusal)?
                        .ok_or(Refusal::NotFound)?;
                    match entry {
                        AdminCatalogEntry::Queue(q) if &q.path == path => {
                            queue::reply(StatusCode::OK, q.config, path)
                        }
                        AdminCatalogEntry::Topic(t) if &t.path == path => {
                            topic::reply(StatusCode::OK, t.config, path)
                        }
                        AdminCatalogEntry::FiniteTopic { .. } => Err(Refusal::Unsupported),
                        _ => Err(Refusal::Internal),
                    }
                }
                (
                    &Method::GET,
                    Address::Subscription {
                        topic: topic_path,
                        name,
                    },
                    Profile::DefinitionSingleton,
                ) => {
                    if !request.body().is_empty() {
                        return Err(Refusal::Encoding);
                    }
                    let composite = topic_path
                        .subscription(name)
                        .map_err(|_| Refusal::Invalid)?;
                    let entry = self
                        .backend
                        .get_entity_authorized(
                            self.namespace.clone(),
                            EntityTarget::Subscription {
                                topic: topic_path.clone(),
                                name: name.clone(),
                                path: composite.clone(),
                            },
                            EntityReadScope::CanonicalRoute,
                            actor,
                        )
                        .await
                        .map_err(policy_refusal)?
                        .ok_or(Refusal::NotFound)?;
                    match entry {
                        AdminCatalogEntry::Subscription(s) if s.path == composite => {
                            subscription_get::definition_reply(StatusCode::OK, name, s.config)
                        }
                        _ => Err(Refusal::Internal),
                    }
                }
                _ => Err(Refusal::Unsupported),
            }
        })
    }
}

fn policy_refusal(error: PolicyBackendError) -> Refusal {
    match error {
        PolicyBackendError::Unauthenticated => Refusal::Unauthenticated,
        PolicyBackendError::Denied => Refusal::Forbidden,
        PolicyBackendError::Invalid => Refusal::Invalid,
        PolicyBackendError::TooLarge => Refusal::TooLarge,
        PolicyBackendError::Conflict(PolicyConflictKind::StaleRevision) => {
            Refusal::PreconditionFailed
        }
        PolicyBackendError::Conflict(PolicyConflictKind::BindingNotFound) => {
            Refusal::BindingNotFound
        }
        PolicyBackendError::Conflict(_) => Refusal::Conflict,
        PolicyBackendError::NotFound => Refusal::NotFound,
        PolicyBackendError::Unavailable => Refusal::Unavailable,
        PolicyBackendError::Unknown => Refusal::OutcomeUnknown,
        PolicyBackendError::Internal => Refusal::Internal,
    }
}

#[cfg(test)]
mod tests {
    use auth::{
        JwtPolicy, ResourceScope,
        policy_admin::{
            BindingEpoch, BindingId, OperationalRole, PolicyMutationReceipt, PolicyRevision,
            RedactedBindingView, RedactedGrantView, RedactedPolicyView, VerifyProfileId,
        },
    };
    use serde_json::json;

    use super::*;

    const ROOT: &str = "amqps://tenant.servicebus.windows.net";
    const ORDERS: &str = "amqps://tenant.servicebus.windows.net/orders";
    const ISSUER: &str = "https://issuer.example/";
    const AUDIENCE: &str = "urn:switchyard:tenant";
    const MODULUS: &str = "yRE6rHuNR0QbHO3H3Kt2pOKGVhQqGZXInOduQNxXzuKlvQTLUTv4l4sggh5_CYYi_cvI-SXVT9kPWSKXxJXBXd_4LkvcPuUakBoAkfh-eiFVMh2VrUyWyj3MFl0HTVF9KwRXLAcwkREiS3npThHRyIxuy0ZMeZfxVL5arMhw1SRELB8HoGfG_AtH89BIE9jDBHZ9dLelK9a184zAf8LwoPLxvJb3Il5nncqPcSfKDDodMFBIMc4lQzDKL5gvmiXLXB1AGLm8KBjfE8s3L5xqi-yUod-j8MtvIj812dkS4QMiRVN_by2h3ZY8LYVGrqZXZTcgn2ujn8uKjXLZVD5TdQ";

    fn profile() -> VerifyProfile {
        let policy = JwtPolicy::from_json(
            &json!({
                "version": 1,
                "issuer": ISSUER,
                "audience": AUDIENCE,
                "keys": [{"kid": "key-1", "kty": "RSA", "alg": "RS256", "use": "sig", "n": MODULUS, "e": "AQAB"}],
                "bindings": [
                    {"subject": "steward", "scope": ROOT, "permissions": ["manage"]},
                    {"subject": "operator", "scope": ORDERS, "permissions": ["manage"]}
                ]
            })
            .to_string(),
        )
        .unwrap();
        VerifyProfile::new(
            VerifyProfileId::new("profile-1").unwrap(),
            policy,
            ResourceScope::parse(ROOT).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn atom_policy_xml_round_trips_views_receipts_and_rejects_identity_override() {
        let view = RedactedPolicyView {
            cluster: "cluster-1".into(),
            group: "group-1".into(),
            namespace: "tenant".into(),
            namespace_root: ROOT.into(),
            verify_profile_id: "profile-1".into(),
            revision: 3,
            steward_ids: vec![1],
            bindings: vec![
                RedactedBindingView {
                    binding_id: 1,
                    principal_digest: [0xAB; 32],
                    is_steward: true,
                    epoch: 1,
                    active: true,
                    grants: Vec::new(),
                },
                RedactedBindingView {
                    binding_id: 2,
                    principal_digest: [0xCD; 32],
                    is_steward: false,
                    epoch: 2,
                    active: true,
                    grants: vec![RedactedGrantView {
                        scope: ORDERS.into(),
                        role: OperationalRole::EntityManage,
                    }],
                },
            ],
        };
        let encoded = xml::encode_policy_view(&view).unwrap();
        assert_eq!(xml::decode_policy_view(&encoded).unwrap(), view);

        let receipt = PolicyMutationReceipt {
            revision: PolicyRevision::new(4).unwrap(),
            binding_id: Some(BindingId::new(2).unwrap()),
            binding_epoch: Some(BindingEpoch::new(3).unwrap()),
        };
        let encoded_receipt = xml::encode_receipt(receipt).unwrap();
        assert_eq!(xml::decode_receipt(&encoded_receipt).unwrap(), receipt);

        let bound = NamespaceName::new("tenant").unwrap();
        let vp = profile();

        // Valid enroll round-trips.
        let enroll_xml = xml::encode_enroll_request(
            "tenant",
            1,
            ISSUER,
            "operator",
            &[(ORDERS, OperationalRole::EntityManage)],
        )
        .unwrap();
        let parsed = xml::decode_mutation_request(&enroll_xml, &bound, &vp).unwrap();
        assert!(parsed.is_enroll);
        assert_eq!(parsed.namespace, bound);

        // Foreign namespace in XML body refuses as Denied (403).
        let foreign_xml = xml::encode_revoke_request("other", 2, 2).unwrap();
        assert_eq!(
            xml::decode_mutation_request(&foreign_xml, &bound, &vp),
            Err(PolicyBackendError::Denied)
        );

        // Request-body identity override (<Actor>) refuses as Invalid (400).
        let override_xml = concat!(
            r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
            r#"<RevokeBinding xmlns="urn:switchyard:admin:policy:v1">"#,
            "<Namespace>tenant</Namespace><ExpectedRevision>1</ExpectedRevision>",
            "<BindingId>2</BindingId><Actor>steward</Actor>",
            "</RevokeBinding></content></entry>"
        );
        assert_eq!(
            xml::decode_mutation_request(override_xml.as_bytes(), &bound, &vp),
            Err(PolicyBackendError::Invalid)
        );

        // Oversize XML refuses as TooLarge (413).
        let huge = vec![b' '; MAX_REQUEST_BYTES + 1];
        assert_eq!(
            xml::decode_mutation_request(&huge, &bound, &vp),
            Err(PolicyBackendError::TooLarge)
        );

        // Missing policy binding maps to dedicated 404 BindingNotFound message.
        let missing = policy_refusal(PolicyBackendError::Conflict(
            PolicyConflictKind::BindingNotFound,
        ));
        assert_eq!(missing, Refusal::BindingNotFound);
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            missing.message_text(),
            b"namespace policy binding not found"
        );
    }

    #[derive(Clone)]
    struct StaticViewBackend {
        view: RedactedPolicyView,
    }

    impl PolicyBackend for StaticViewBackend {
        async fn get_policy(
            &self,
            _namespace: NamespaceName,
            _actor: auth::policy_admin::SealedActor,
        ) -> Result<RedactedPolicyView, PolicyBackendError> {
            Ok(self.view.clone())
        }

        async fn mutate_policy(
            &self,
            _namespace: NamespaceName,
            _actor: auth::policy_admin::SealedActor,
            _command: auth::policy_admin::StewardCommand,
        ) -> Result<PolicyMutationReceipt, PolicyBackendError> {
            Err(PolicyBackendError::Unavailable)
        }

        async fn get_entity_authorized(
            &self,
            _namespace: NamespaceName,
            _target: EntityTarget,
            _scope: EntityReadScope,
            _actor: auth::policy_admin::SealedActor,
        ) -> Result<Option<AdminCatalogEntry>, PolicyBackendError> {
            Err(PolicyBackendError::Unavailable)
        }
    }

    #[tokio::test]
    async fn atom_policy_handles_dense_committed_view_and_maps_reply_overflow_to_internal() {
        use auth::policy_admin::{MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING};
        use base64::{
            Engine as _,
            engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
        };
        use ring::{
            rand::SystemRandom,
            signature::{RSA_PKCS1_SHA256, RsaKeyPair},
        };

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

        let bound = NamespaceName::new("tenant").unwrap();
        let vp = profile();
        let header = json!({"alg": "RS256", "kid": "key-1", "typ": "switchyard+jwt"});
        let claims = json!({
            "iss": ISSUER,
            "sub": "steward",
            "aud": AUDIENCE,
            "iat": 1_700_000_000u64,
            "exp": 1_700_000_600u64
        });
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let key = RsaKeyPair::from_der(&STANDARD.decode(PRIVATE_DER).unwrap()).unwrap();
        let mut sig = vec![0; key.public().modulus_len()];
        key.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input.as_bytes(),
            &mut sig,
        )
        .unwrap();
        let jwt = format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig));
        let actor = vp.authenticate_jwt(&jwt, 1_700_000_100).unwrap();

        // Dense valid policy: 64 bindings × 8 grants with ordinary 47-byte scopes
        // (~28 KiB canonical postcard <= MAX_REPLY_BYTES, > 64 KiB Atom XML).
        let dense_bindings: Vec<RedactedBindingView> = (1..=MAX_BINDING_SLOTS as u64)
            .map(|id| RedactedBindingView {
                binding_id: id,
                principal_digest: [id as u8; 32],
                is_steward: id == 1,
                epoch: 1,
                active: true,
                grants: if id == 1 {
                    Vec::new()
                } else {
                    (0..MAX_GRANTS_PER_BINDING)
                        .map(|g| RedactedGrantView {
                            scope: format!("{ROOT}/orders-{g:02}"),
                            role: OperationalRole::EntityManage,
                        })
                        .collect()
                },
            })
            .collect();
        let dense_view = RedactedPolicyView {
            cluster: "cluster-1".into(),
            group: "group-1".into(),
            namespace: "tenant".into(),
            namespace_root: ROOT.into(),
            verify_profile_id: "profile-1".into(),
            revision: 64,
            steward_ids: vec![1],
            bindings: dense_bindings,
        };
        assert!(dense_view.encoded_len().unwrap() <= MAX_REPLY_BYTES);

        let handler = NamespacePolicyAtomHandler::new(
            bound.clone(),
            vp.clone(),
            StaticViewBackend {
                view: dense_view.clone(),
            },
        )
        .unwrap();
        let reply = handler
            .handle(AuthorizedRequest::test_namespace_policy_get(
                bound.clone(),
                vp.namespace_root().clone(),
                actor.clone(),
            ))
            .await
            .expect("dense valid policy must succeed over Atom GET");
        assert_eq!(reply.status(), StatusCode::OK);
        assert!(
            reply.bytes().len() > MAX_REPLY_BYTES,
            "dense policy XML should exceed 64 KiB binary postcard limit"
        );
        assert!(reply.bytes().len() <= MAX_ATOM_POLICY_REPLY_BYTES);
        assert_eq!(xml::decode_policy_view(reply.bytes()).unwrap(), dense_view);

        // Server-side reply overflow (> 64 KiB canonical view) MUST return HTTP 500
        // (Refusal::Internal), NEVER HTTP 413 (Refusal::TooLarge).
        let long_scope = format!("{ROOT}/{}", "a".repeat(200));
        let oversized_bindings: Vec<RedactedBindingView> = (1..=MAX_BINDING_SLOTS as u64)
            .map(|id| RedactedBindingView {
                binding_id: id,
                principal_digest: [id as u8; 32],
                is_steward: false,
                epoch: 1,
                active: true,
                grants: (0..MAX_GRANTS_PER_BINDING)
                    .map(|g| RedactedGrantView {
                        scope: format!("{long_scope}-{g:02}"),
                        role: OperationalRole::Send,
                    })
                    .collect(),
            })
            .collect();
        let oversized_view = RedactedPolicyView {
            cluster: "cluster-1".into(),
            group: "group-1".into(),
            namespace: "tenant".into(),
            namespace_root: ROOT.into(),
            verify_profile_id: "profile-1".into(),
            revision: 65,
            steward_ids: vec![1],
            bindings: oversized_bindings,
        };
        assert!(oversized_view.encoded_len().unwrap() > MAX_REPLY_BYTES);
        let overflow_handler = NamespacePolicyAtomHandler::new(
            bound.clone(),
            vp.clone(),
            StaticViewBackend {
                view: oversized_view,
            },
        )
        .unwrap();
        let err = overflow_handler
            .handle(AuthorizedRequest::test_namespace_policy_get(
                bound,
                vp.namespace_root().clone(),
                actor,
            ))
            .await
            .err()
            .expect("oversized server reply must fail closed");
        assert_eq!(err, Refusal::Internal);
        assert_eq!(err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
