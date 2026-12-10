//! Opt-in Switchyard-owned Atom HTTPS handler for `/$switchyard/namespace-policy`
//! and owner-gated operational entity/subscription definition `GET` (`enrich=False`).
//!
//! Installed explicitly on an isolated [`crate::atom::https::HttpsListener`]
//! configured with [`crate::atom::https::Configuration::managed_policy`].
//! Preserves all existing Atom routes when not installed and never falls back
//! to legacy local policy or unmanaged entity reads.

pub mod xml;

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
                    let bytes = xml::encode_policy_view(&view).map_err(policy_refusal)?;
                    if bytes.len() > MAX_REPLY_BYTES {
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
                    let bytes = xml::encode_receipt(receipt).map_err(policy_refusal)?;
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
        PolicyBackendError::Conflict(PolicyConflictKind::BindingNotFound) => Refusal::NotFound,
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
    }
}
