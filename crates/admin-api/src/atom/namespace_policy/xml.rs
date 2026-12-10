//! Bounded Switchyard-owned Atom XML encoding and decoding for
//! `/$switchyard/namespace-policy?api-version=switchyard-policy-v1`.
//!
//! Enforces the 64 KiB request and reply budgets, forbids DTDs/comments/PIs,
//! rejects unknown or duplicate fields (including any identity-override field),
//! and uses the exact same canonical bounds as the native gRPC adapter.

use std::io;

use auth::policy_admin::{
    BindingEpoch, BindingId, MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING, MAX_IDENTIFIER_BYTES,
    MAX_ISSUER_BYTES, MAX_PROFILE_ID_BYTES, MAX_REPLY_BYTES, MAX_REQUEST_BYTES, MAX_SCOPE_BYTES,
    MAX_STEWARDS, MAX_SUBJECT_BYTES, OperationalRole, PolicyMutationReceipt, PolicyRevision,
    RedactedBindingView, RedactedGrantView, RedactedPolicyView, StewardCommand, VerifyProfile,
};
use domain::NamespaceName;
use quick_xml::{
    Writer,
    events::{BytesEnd, BytesStart, BytesText, Event},
};
use roxmltree::{Document, Node, ParsingOptions};

use crate::{
    atom::xml::{ATOM, Bounded, blank, boolean, number, valid_xml_text, writer_bounded},
    policy_admin::{
        PolicyBackendError, PolicyConflictKind, check_bound_namespace, parse_canonical_grants,
        parse_principal,
    },
};

/// Switchyard-owned XML namespace for namespace policy payloads (distinct from
/// Azure Service Bus `connect`).
pub const POLICY_XML_NS: &str = "urn:switchyard:admin:policy:v1";

/// Bounded Atom XML reply budget for `GET /$switchyard/namespace-policy`.
///
/// A valid committed [`RedactedPolicyView`] is capped at 64 KiB in canonical
/// postcard encoding (`MAX_REPLY_BYTES`), while Atom XML framing adds up to
/// ~46 KiB of fixed tags and hex digests at 64 bindings × 8 grants (~105 KiB
/// worst case). Keeping this at 128 KiB guarantees every valid committed
/// policy remains readable over Atom while staying within half of the default
/// 256 KiB Atom HTTPS reply ceiling and keeping incoming request decoding
/// capped at `MAX_REQUEST_BYTES` (64 KiB).
pub const MAX_ATOM_POLICY_REPLY_BYTES: usize = 128 * 1024;

const MAX_REQUEST_XML_NODES: u32 = 256;
const MAX_REPLY_XML_NODES: u32 = 4096;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ParsedMutation {
    pub namespace: NamespaceName,
    pub command: StewardCommand,
    pub is_enroll: bool,
}

/// Decodes a bounded Atom XML mutation request (`EnrollBinding`,
/// `ReplaceGrants`, `RevokeBinding`, or `RegrantBinding`).
pub(super) fn decode_mutation_request(
    bytes: &[u8],
    bound_namespace: &NamespaceName,
    verify_profile: &VerifyProfile,
) -> Result<ParsedMutation, PolicyBackendError> {
    if bytes.len() > MAX_REQUEST_BYTES {
        return Err(PolicyBackendError::TooLarge);
    }
    let doc = parse_xml(bytes, MAX_REQUEST_XML_NODES)?;
    let root = unwrap_atom_payload(&doc)?;
    match root.tag_name().name() {
        "EnrollBinding" => decode_enroll(root, bound_namespace, verify_profile),
        "ReplaceGrants" => decode_replace_grants(root, bound_namespace, verify_profile),
        "RevokeBinding" => decode_revoke(root, bound_namespace),
        "RegrantBinding" => decode_regrant(root, bound_namespace, verify_profile),
        _ => Err(PolicyBackendError::Invalid),
    }
}

/// Encodes a redacted policy read view into bounded Atom XML
/// (`<= MAX_ATOM_POLICY_REPLY_BYTES`, canonical view `<= MAX_REPLY_BYTES`).
pub fn encode_policy_view(view: &RedactedPolicyView) -> Result<Vec<u8>, PolicyBackendError> {
    if view
        .encoded_len()
        .map_err(PolicyBackendError::from_policy_admin_error)?
        > MAX_REPLY_BYTES
    {
        return Err(PolicyBackendError::TooLarge);
    }
    let mut w = writer_bounded(MAX_ATOM_POLICY_REPLY_BYTES);
    let result: io::Result<()> = (|| {
        open_atom_payload(&mut w, "NamespacePolicy")?;
        text_element(&mut w, "Cluster", &view.cluster, MAX_IDENTIFIER_BYTES)?;
        text_element(&mut w, "Group", &view.group, MAX_IDENTIFIER_BYTES)?;
        text_element(&mut w, "Namespace", &view.namespace, MAX_IDENTIFIER_BYTES)?;
        text_element(
            &mut w,
            "NamespaceRoot",
            &view.namespace_root,
            MAX_SCOPE_BYTES,
        )?;
        text_element(
            &mut w,
            "VerifyProfileId",
            &view.verify_profile_id,
            MAX_PROFILE_ID_BYTES,
        )?;
        text_element(&mut w, "Revision", &view.revision.to_string(), 32)?;

        w.write_event(Event::Start(BytesStart::new("StewardIds")))?;
        for id in &view.steward_ids {
            text_element(&mut w, "BindingId", &id.to_string(), 32)?;
        }
        w.write_event(Event::End(BytesEnd::new("StewardIds")))?;

        w.write_event(Event::Start(BytesStart::new("Bindings")))?;
        for binding in &view.bindings {
            w.write_event(Event::Start(BytesStart::new("Binding")))?;
            text_element(&mut w, "BindingId", &binding.binding_id.to_string(), 32)?;
            let digest = encode_hex(&binding.principal_digest);
            text_element(&mut w, "PrincipalDigest", &digest, 64)?;
            text_element(
                &mut w,
                "IsSteward",
                if binding.is_steward { "true" } else { "false" },
                8,
            )?;
            text_element(&mut w, "Epoch", &binding.epoch.to_string(), 32)?;
            text_element(
                &mut w,
                "Active",
                if binding.active { "true" } else { "false" },
                8,
            )?;
            w.write_event(Event::Start(BytesStart::new("Grants")))?;
            for grant in &binding.grants {
                write_grant(&mut w, &grant.scope, grant.role)?;
            }
            w.write_event(Event::End(BytesEnd::new("Grants")))?;
            w.write_event(Event::End(BytesEnd::new("Binding")))?;
        }
        w.write_event(Event::End(BytesEnd::new("Bindings")))?;
        close_atom_payload(&mut w, "NamespacePolicy")?;
        Ok(())
    })();
    result.map_err(|_| PolicyBackendError::TooLarge)?;
    Ok(w.into_inner().into_bytes())
}

/// Decodes an Atom XML `NamespacePolicy` response back into [`RedactedPolicyView`].
pub fn decode_policy_view(bytes: &[u8]) -> Result<RedactedPolicyView, PolicyBackendError> {
    if bytes.len() > MAX_ATOM_POLICY_REPLY_BYTES {
        return Err(PolicyBackendError::TooLarge);
    }
    let doc = parse_xml(bytes, MAX_REPLY_XML_NODES)?;
    let root = unwrap_atom_payload(&doc)?;
    if root.tag_name().name() != "NamespacePolicy" {
        return Err(PolicyBackendError::Invalid);
    }

    let mut cluster = None;
    let mut group = None;
    let mut namespace = None;
    let mut namespace_root = None;
    let mut verify_profile_id = None;
    let mut revision = None;
    let mut steward_ids = None;
    let mut bindings = None;

    for child in policy_children(root)? {
        match child.tag_name().name() {
            "Cluster" => set_once(&mut cluster, text_only(child)?)?,
            "Group" => set_once(&mut group, text_only(child)?)?,
            "Namespace" => set_once(&mut namespace, text_only(child)?)?,
            "NamespaceRoot" => set_once(&mut namespace_root, text_only(child)?)?,
            "VerifyProfileId" => set_once(&mut verify_profile_id, text_only(child)?)?,
            "Revision" => set_once(&mut revision, parse_u64(text_only(child)?)?)?,
            "StewardIds" => {
                let mut ids = Vec::new();
                for id_node in policy_children(child)? {
                    if id_node.tag_name().name() != "BindingId" || ids.len() >= MAX_STEWARDS {
                        return Err(PolicyBackendError::Invalid);
                    }
                    ids.push(parse_u64(text_only(id_node)?)?);
                }
                set_once(&mut steward_ids, ids)?;
            }
            "Bindings" => {
                let mut parsed = Vec::new();
                for binding_node in policy_children(child)? {
                    if binding_node.tag_name().name() != "Binding"
                        || parsed.len() >= MAX_BINDING_SLOTS
                    {
                        return Err(PolicyBackendError::Invalid);
                    }
                    parsed.push(decode_redacted_binding(binding_node)?);
                }
                set_once(&mut bindings, parsed)?;
            }
            _ => return Err(PolicyBackendError::Invalid),
        }
    }

    let view = RedactedPolicyView {
        cluster: cluster.ok_or(PolicyBackendError::Invalid)?.to_owned(),
        group: group.ok_or(PolicyBackendError::Invalid)?.to_owned(),
        namespace: namespace.ok_or(PolicyBackendError::Invalid)?.to_owned(),
        namespace_root: namespace_root
            .ok_or(PolicyBackendError::Invalid)?
            .to_owned(),
        verify_profile_id: verify_profile_id
            .ok_or(PolicyBackendError::Invalid)?
            .to_owned(),
        revision: revision.ok_or(PolicyBackendError::Invalid)?,
        steward_ids: steward_ids.ok_or(PolicyBackendError::Invalid)?,
        bindings: bindings.ok_or(PolicyBackendError::Invalid)?,
    };
    if view
        .encoded_len()
        .map_err(PolicyBackendError::from_policy_admin_error)?
        > MAX_REPLY_BYTES
    {
        return Err(PolicyBackendError::TooLarge);
    }
    Ok(view)
}

/// Encodes a [`PolicyMutationReceipt`] into bounded Atom XML (`<= 64 KiB`).
pub fn encode_receipt(receipt: PolicyMutationReceipt) -> Result<Vec<u8>, PolicyBackendError> {
    let mut w = writer_bounded(MAX_REPLY_BYTES);
    let result: io::Result<()> = (|| {
        open_atom_payload(&mut w, "PolicyMutationReceipt")?;
        text_element(&mut w, "Revision", &receipt.revision.get().to_string(), 32)?;
        if let Some(binding_id) = receipt.binding_id {
            text_element(&mut w, "BindingId", &binding_id.get().to_string(), 32)?;
        }
        if let Some(binding_epoch) = receipt.binding_epoch {
            text_element(&mut w, "BindingEpoch", &binding_epoch.get().to_string(), 32)?;
        }
        close_atom_payload(&mut w, "PolicyMutationReceipt")?;
        Ok(())
    })();
    result.map_err(|_| PolicyBackendError::TooLarge)?;
    Ok(w.into_inner().into_bytes())
}

/// Decodes an Atom XML `PolicyMutationReceipt` response.
pub fn decode_receipt(bytes: &[u8]) -> Result<PolicyMutationReceipt, PolicyBackendError> {
    if bytes.len() > MAX_REPLY_BYTES {
        return Err(PolicyBackendError::TooLarge);
    }
    let doc = parse_xml(bytes, MAX_REQUEST_XML_NODES)?;
    let root = unwrap_atom_payload(&doc)?;
    if root.tag_name().name() != "PolicyMutationReceipt" {
        return Err(PolicyBackendError::Invalid);
    }
    let mut revision = None;
    let mut binding_id = None;
    let mut binding_epoch = None;
    for child in policy_children(root)? {
        match child.tag_name().name() {
            "Revision" => set_once(&mut revision, parse_u64(text_only(child)?)?)?,
            "BindingId" => set_once(&mut binding_id, parse_u64(text_only(child)?)?)?,
            "BindingEpoch" => set_once(&mut binding_epoch, parse_u64(text_only(child)?)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }
    let revision = PolicyRevision::new(revision.ok_or(PolicyBackendError::Invalid)?)
        .map_err(PolicyBackendError::from_policy_admin_error)?;
    let binding_id = binding_id
        .map(BindingId::new)
        .transpose()
        .map_err(PolicyBackendError::from_policy_admin_error)?;
    let binding_epoch = binding_epoch
        .map(BindingEpoch::new)
        .transpose()
        .map_err(PolicyBackendError::from_policy_admin_error)?;
    Ok(PolicyMutationReceipt {
        revision,
        binding_id,
        binding_epoch,
    })
}

/// Encodes an Atom XML `EnrollBinding` request payload (`<= 64 KiB`).
pub fn encode_enroll_request(
    namespace: &str,
    expected_revision: u64,
    issuer: &str,
    subject: &str,
    grants: &[(&str, OperationalRole)],
) -> Result<Vec<u8>, PolicyBackendError> {
    let mut w = writer_bounded(MAX_REQUEST_BYTES);
    let result: io::Result<()> = (|| {
        open_atom_payload(&mut w, "EnrollBinding")?;
        text_element(&mut w, "Namespace", namespace, MAX_IDENTIFIER_BYTES)?;
        text_element(
            &mut w,
            "ExpectedRevision",
            &expected_revision.to_string(),
            32,
        )?;
        w.write_event(Event::Start(BytesStart::new("Principal")))?;
        text_element(&mut w, "Issuer", issuer, MAX_ISSUER_BYTES)?;
        text_element(&mut w, "Subject", subject, MAX_SUBJECT_BYTES)?;
        w.write_event(Event::End(BytesEnd::new("Principal")))?;
        write_grants(&mut w, grants)?;
        close_atom_payload(&mut w, "EnrollBinding")?;
        Ok(())
    })();
    result.map_err(|_| PolicyBackendError::TooLarge)?;
    Ok(w.into_inner().into_bytes())
}

/// Encodes an Atom XML `ReplaceGrants` request payload (`<= 64 KiB`).
pub fn encode_replace_grants_request(
    namespace: &str,
    expected_revision: u64,
    binding_id: u64,
    grants: &[(&str, OperationalRole)],
) -> Result<Vec<u8>, PolicyBackendError> {
    encode_binding_grants_request(
        "ReplaceGrants",
        namespace,
        expected_revision,
        binding_id,
        grants,
    )
}

/// Encodes an Atom XML `RevokeBinding` request payload (`<= 64 KiB`).
pub fn encode_revoke_request(
    namespace: &str,
    expected_revision: u64,
    binding_id: u64,
) -> Result<Vec<u8>, PolicyBackendError> {
    let mut w = writer_bounded(MAX_REQUEST_BYTES);
    let result: io::Result<()> = (|| {
        open_atom_payload(&mut w, "RevokeBinding")?;
        text_element(&mut w, "Namespace", namespace, MAX_IDENTIFIER_BYTES)?;
        text_element(
            &mut w,
            "ExpectedRevision",
            &expected_revision.to_string(),
            32,
        )?;
        text_element(&mut w, "BindingId", &binding_id.to_string(), 32)?;
        close_atom_payload(&mut w, "RevokeBinding")?;
        Ok(())
    })();
    result.map_err(|_| PolicyBackendError::TooLarge)?;
    Ok(w.into_inner().into_bytes())
}

/// Encodes an Atom XML `RegrantBinding` request payload (`<= 64 KiB`).
pub fn encode_regrant_request(
    namespace: &str,
    expected_revision: u64,
    binding_id: u64,
    grants: &[(&str, OperationalRole)],
) -> Result<Vec<u8>, PolicyBackendError> {
    encode_binding_grants_request(
        "RegrantBinding",
        namespace,
        expected_revision,
        binding_id,
        grants,
    )
}

fn encode_binding_grants_request(
    operation: &'static str,
    namespace: &str,
    expected_revision: u64,
    binding_id: u64,
    grants: &[(&str, OperationalRole)],
) -> Result<Vec<u8>, PolicyBackendError> {
    let mut w = writer_bounded(MAX_REQUEST_BYTES);
    let result: io::Result<()> = (|| {
        open_atom_payload(&mut w, operation)?;
        text_element(&mut w, "Namespace", namespace, MAX_IDENTIFIER_BYTES)?;
        text_element(
            &mut w,
            "ExpectedRevision",
            &expected_revision.to_string(),
            32,
        )?;
        text_element(&mut w, "BindingId", &binding_id.to_string(), 32)?;
        write_grants(&mut w, grants)?;
        close_atom_payload(&mut w, operation)?;
        Ok(())
    })();
    result.map_err(|_| PolicyBackendError::TooLarge)?;
    Ok(w.into_inner().into_bytes())
}

fn decode_enroll(
    root: Node<'_, '_>,
    bound_namespace: &NamespaceName,
    verify_profile: &VerifyProfile,
) -> Result<ParsedMutation, PolicyBackendError> {
    let mut namespace = None;
    let mut expected_revision = None;
    let mut principal = None;
    let mut grants = None;

    for child in policy_children(root)? {
        match child.tag_name().name() {
            "Namespace" => set_once(&mut namespace, text_only(child)?)?,
            "ExpectedRevision" => set_once(&mut expected_revision, parse_u64(text_only(child)?)?)?,
            "Principal" => set_once(&mut principal, decode_principal_node(child)?)?,
            "Grants" => set_once(&mut grants, decode_grants_node(child)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }

    let namespace = check_bound_namespace(
        bound_namespace,
        namespace.ok_or(PolicyBackendError::Invalid)?,
    )?;
    let expected_revision =
        PolicyRevision::new(expected_revision.ok_or(PolicyBackendError::Invalid)?)
            .map_err(PolicyBackendError::from_policy_admin_error)?;
    let (issuer, subject) = principal.ok_or(PolicyBackendError::Invalid)?;
    let principal = parse_principal(verify_profile, issuer.to_owned(), subject.to_owned())?;
    let grants = parse_canonical_grants(
        verify_profile.namespace_root(),
        grants.ok_or(PolicyBackendError::Invalid)?,
    )?;

    Ok(ParsedMutation {
        namespace,
        command: StewardCommand::EnrollBinding {
            expected_revision,
            principal,
            grants,
        },
        is_enroll: true,
    })
}

fn decode_replace_grants(
    root: Node<'_, '_>,
    bound_namespace: &NamespaceName,
    verify_profile: &VerifyProfile,
) -> Result<ParsedMutation, PolicyBackendError> {
    let (namespace, expected_revision, binding_id, grants) =
        decode_binding_grants(root, bound_namespace, verify_profile)?;
    Ok(ParsedMutation {
        namespace,
        command: StewardCommand::ReplaceGrants {
            expected_revision,
            binding_id,
            grants,
        },
        is_enroll: false,
    })
}

fn decode_regrant(
    root: Node<'_, '_>,
    bound_namespace: &NamespaceName,
    verify_profile: &VerifyProfile,
) -> Result<ParsedMutation, PolicyBackendError> {
    let (namespace, expected_revision, binding_id, grants) =
        decode_binding_grants(root, bound_namespace, verify_profile)?;
    Ok(ParsedMutation {
        namespace,
        command: StewardCommand::RegrantBinding {
            expected_revision,
            binding_id,
            grants,
        },
        is_enroll: false,
    })
}

fn decode_binding_grants(
    root: Node<'_, '_>,
    bound_namespace: &NamespaceName,
    verify_profile: &VerifyProfile,
) -> Result<
    (
        NamespaceName,
        PolicyRevision,
        BindingId,
        Vec<auth::policy_admin::CanonicalGrant>,
    ),
    PolicyBackendError,
> {
    let mut namespace = None;
    let mut expected_revision = None;
    let mut binding_id = None;
    let mut grants = None;

    for child in policy_children(root)? {
        match child.tag_name().name() {
            "Namespace" => set_once(&mut namespace, text_only(child)?)?,
            "ExpectedRevision" => set_once(&mut expected_revision, parse_u64(text_only(child)?)?)?,
            "BindingId" => set_once(&mut binding_id, parse_u64(text_only(child)?)?)?,
            "Grants" => set_once(&mut grants, decode_grants_node(child)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }

    let namespace = check_bound_namespace(
        bound_namespace,
        namespace.ok_or(PolicyBackendError::Invalid)?,
    )?;
    let expected_revision =
        PolicyRevision::new(expected_revision.ok_or(PolicyBackendError::Invalid)?)
            .map_err(PolicyBackendError::from_policy_admin_error)?;
    let binding_id = BindingId::new(binding_id.ok_or(PolicyBackendError::Invalid)?)
        .map_err(PolicyBackendError::from_policy_admin_error)?;
    let grants = parse_canonical_grants(
        verify_profile.namespace_root(),
        grants.ok_or(PolicyBackendError::Invalid)?,
    )?;
    Ok((namespace, expected_revision, binding_id, grants))
}

fn decode_revoke(
    root: Node<'_, '_>,
    bound_namespace: &NamespaceName,
) -> Result<ParsedMutation, PolicyBackendError> {
    let mut namespace = None;
    let mut expected_revision = None;
    let mut binding_id = None;

    for child in policy_children(root)? {
        match child.tag_name().name() {
            "Namespace" => set_once(&mut namespace, text_only(child)?)?,
            "ExpectedRevision" => set_once(&mut expected_revision, parse_u64(text_only(child)?)?)?,
            "BindingId" => set_once(&mut binding_id, parse_u64(text_only(child)?)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }

    let namespace = check_bound_namespace(
        bound_namespace,
        namespace.ok_or(PolicyBackendError::Invalid)?,
    )?;
    let expected_revision =
        PolicyRevision::new(expected_revision.ok_or(PolicyBackendError::Invalid)?)
            .map_err(PolicyBackendError::from_policy_admin_error)?;
    let binding_id = BindingId::new(binding_id.ok_or(PolicyBackendError::Invalid)?)
        .map_err(PolicyBackendError::from_policy_admin_error)?;

    Ok(ParsedMutation {
        namespace,
        command: StewardCommand::RevokeBinding {
            expected_revision,
            binding_id,
        },
        is_enroll: false,
    })
}

fn decode_principal_node<'a>(node: Node<'a, '_>) -> Result<(&'a str, &'a str), PolicyBackendError> {
    let mut issuer = None;
    let mut subject = None;
    for child in policy_children(node)? {
        match child.tag_name().name() {
            "Issuer" => set_once(&mut issuer, text_only(child)?)?,
            "Subject" => set_once(&mut subject, text_only(child)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }
    Ok((
        issuer.ok_or(PolicyBackendError::Invalid)?,
        subject.ok_or(PolicyBackendError::Invalid)?,
    ))
}

fn decode_grants_node(
    node: Node<'_, '_>,
) -> Result<Vec<(String, OperationalRole)>, PolicyBackendError> {
    let mut grants = Vec::new();
    for child in policy_children(node)? {
        if child.tag_name().name() != "Grant" {
            return Err(PolicyBackendError::Invalid);
        }
        if grants.len() >= MAX_GRANTS_PER_BINDING {
            return Err(PolicyBackendError::Conflict(
                PolicyConflictKind::GrantLimitExceeded,
            ));
        }
        grants.push(decode_grant_node(child)?);
    }
    Ok(grants)
}

fn decode_grant_node(node: Node<'_, '_>) -> Result<(String, OperationalRole), PolicyBackendError> {
    let mut scope = None;
    let mut role = None;
    for child in policy_children(node)? {
        match child.tag_name().name() {
            "Scope" => set_once(&mut scope, text_only(child)?)?,
            "Role" => set_once(&mut role, parse_role(text_only(child)?)?)?,
            _ => return Err(PolicyBackendError::Invalid),
        }
    }
    Ok((
        scope.ok_or(PolicyBackendError::Invalid)?.to_owned(),
        role.ok_or(PolicyBackendError::Invalid)?,
    ))
}

fn decode_redacted_binding(node: Node<'_, '_>) -> Result<RedactedBindingView, PolicyBackendError> {
    let mut binding_id = None;
    let mut principal_digest = None;
    let mut is_steward = None;
    let mut epoch = None;
    let mut active = None;
    let mut grants = None;

    for child in policy_children(node)? {
        match child.tag_name().name() {
            "BindingId" => set_once(&mut binding_id, parse_u64(text_only(child)?)?)?,
            "PrincipalDigest" => set_once(&mut principal_digest, decode_hex(text_only(child)?)?)?,
            "IsSteward" => set_once(
                &mut is_steward,
                boolean(text_only(child)?).map_err(|_| PolicyBackendError::Invalid)?,
            )?,
            "Epoch" => set_once(&mut epoch, parse_u64(text_only(child)?)?)?,
            "Active" => set_once(
                &mut active,
                boolean(text_only(child)?).map_err(|_| PolicyBackendError::Invalid)?,
            )?,
            "Grants" => {
                let parsed = decode_grants_node(child)?
                    .into_iter()
                    .map(|(scope, role)| RedactedGrantView { scope, role })
                    .collect();
                set_once(&mut grants, parsed)?;
            }
            _ => return Err(PolicyBackendError::Invalid),
        }
    }

    Ok(RedactedBindingView {
        binding_id: binding_id.ok_or(PolicyBackendError::Invalid)?,
        principal_digest: principal_digest.ok_or(PolicyBackendError::Invalid)?,
        is_steward: is_steward.ok_or(PolicyBackendError::Invalid)?,
        epoch: epoch.ok_or(PolicyBackendError::Invalid)?,
        active: active.ok_or(PolicyBackendError::Invalid)?,
        grants: grants.ok_or(PolicyBackendError::Invalid)?,
    })
}

fn parse_xml(bytes: &[u8], nodes_limit: u32) -> Result<Document<'_>, PolicyBackendError> {
    let xml = std::str::from_utf8(bytes).map_err(|_| PolicyBackendError::Invalid)?;
    if xml.trim_start_matches('\u{feff}').starts_with("<?xml") {
        return Err(PolicyBackendError::Invalid);
    }
    let doc = Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: false,
            nodes_limit,
            ..Default::default()
        },
    )
    .map_err(|_| PolicyBackendError::Invalid)?;
    if doc
        .descendants()
        .any(|node| node.is_comment() || node.is_pi())
    {
        return Err(PolicyBackendError::Invalid);
    }
    Ok(doc)
}

fn unwrap_atom_payload<'a, 'input>(
    doc: &'a Document<'input>,
) -> Result<Node<'a, 'input>, PolicyBackendError> {
    let entry = doc.root_element();
    if !entry.has_tag_name((ATOM, "entry")) || entry.attributes().len() != 0 {
        return Err(PolicyBackendError::Invalid);
    }
    let content = only_non_blank_child(entry)?;
    if !content.has_tag_name((ATOM, "content"))
        || content.attributes().len() != 1
        || content.attribute("type") != Some("application/xml")
    {
        return Err(PolicyBackendError::Invalid);
    }
    let payload = only_non_blank_child(content)?;
    if !payload.is_element()
        || payload.tag_name().namespace() != Some(POLICY_XML_NS)
        || payload.attributes().len() != 0
    {
        return Err(PolicyBackendError::Invalid);
    }
    Ok(payload)
}

fn only_non_blank_child<'a, 'input>(
    node: Node<'a, 'input>,
) -> Result<Node<'a, 'input>, PolicyBackendError> {
    let mut children = node.children().filter(|child| !blank(*child));
    let child = children.next().ok_or(PolicyBackendError::Invalid)?;
    if children.next().is_some() {
        return Err(PolicyBackendError::Invalid);
    }
    Ok(child)
}

fn policy_children<'a, 'input>(
    node: Node<'a, 'input>,
) -> Result<Vec<Node<'a, 'input>>, PolicyBackendError> {
    let mut children = Vec::new();
    for child in node.children().filter(|child| !blank(*child)) {
        if !child.is_element()
            || child.tag_name().namespace() != Some(POLICY_XML_NS)
            || child.attributes().len() != 0
        {
            return Err(PolicyBackendError::Invalid);
        }
        children.push(child);
    }
    Ok(children)
}

fn text_only<'a>(node: Node<'a, '_>) -> Result<&'a str, PolicyBackendError> {
    let mut children = node.children();
    if children.next().is_some_and(|child| !child.is_text()) || children.next().is_some() {
        return Err(PolicyBackendError::Invalid);
    }
    Ok(node.text().unwrap_or(""))
}

fn set_once<T>(slot: &mut Option<T>, value: T) -> Result<(), PolicyBackendError> {
    if slot.is_some() {
        return Err(PolicyBackendError::Invalid);
    }
    *slot = Some(value);
    Ok(())
}

fn parse_u64(value: &str) -> Result<u64, PolicyBackendError> {
    number::<u64>(value).map_err(|_| PolicyBackendError::Invalid)
}

fn parse_role(value: &str) -> Result<OperationalRole, PolicyBackendError> {
    match value {
        "send" => Ok(OperationalRole::Send),
        "listen" => Ok(OperationalRole::Listen),
        "entity_manage" => Ok(OperationalRole::EntityManage),
        _ => Err(PolicyBackendError::Invalid),
    }
}

fn role_str(role: OperationalRole) -> &'static str {
    match role {
        OperationalRole::Send => "send",
        OperationalRole::Listen => "listen",
        OperationalRole::EntityManage => "entity_manage",
    }
}

fn open_atom_payload(w: &mut Writer<Bounded>, root_name: &'static str) -> io::Result<()> {
    let mut entry = BytesStart::new("entry");
    entry.push_attribute(("xmlns", ATOM));
    w.write_event(Event::Start(entry))?;
    let mut content = BytesStart::new("content");
    content.push_attribute(("type", "application/xml"));
    w.write_event(Event::Start(content))?;
    let mut payload = BytesStart::new(root_name);
    payload.push_attribute(("xmlns", POLICY_XML_NS));
    w.write_event(Event::Start(payload))?;
    Ok(())
}

fn close_atom_payload(w: &mut Writer<Bounded>, root_name: &'static str) -> io::Result<()> {
    for name in [root_name, "content", "entry"] {
        w.write_event(Event::End(BytesEnd::new(name)))?;
    }
    Ok(())
}

fn write_grants(w: &mut Writer<Bounded>, grants: &[(&str, OperationalRole)]) -> io::Result<()> {
    w.write_event(Event::Start(BytesStart::new("Grants")))?;
    for &(scope, role) in grants {
        write_grant(w, scope, role)?;
    }
    w.write_event(Event::End(BytesEnd::new("Grants")))?;
    Ok(())
}

fn write_grant(w: &mut Writer<Bounded>, scope: &str, role: OperationalRole) -> io::Result<()> {
    w.write_event(Event::Start(BytesStart::new("Grant")))?;
    text_element(w, "Scope", scope, MAX_SCOPE_BYTES)?;
    text_element(w, "Role", role_str(role), 32)?;
    w.write_event(Event::End(BytesEnd::new("Grant")))?;
    Ok(())
}

fn text_element(
    w: &mut Writer<Bounded>,
    name: &'static str,
    value: &str,
    max_bytes: usize,
) -> io::Result<()> {
    if value.len() > max_bytes || !valid_xml_text(value) {
        return Err(io::Error::other("invalid XML element value"));
    }
    w.create_element(name)
        .write_text_content(BytesText::new(value))?;
    Ok(())
}

fn encode_hex(bytes: &[u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex(value: &str) -> Result<[u8; 32], PolicyBackendError> {
    if value.len() != 64 {
        return Err(PolicyBackendError::Invalid);
    }
    let bytes = value.as_bytes();
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8, PolicyBackendError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(PolicyBackendError::Invalid),
    }
}
