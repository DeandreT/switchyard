//! Explicit big-endian key encoding for the broker state machine.
//!
//! Keys are built so that lexicographic byte order is the order the state
//! machine needs to walk them:
//!
//! - the ready index sorts by sequence number, which is queue FIFO order;
//! - the lock index sorts by lock deadline, so the expiry sweep stops at the
//!   first entry that has not elapsed;
//! - the expiry index sorts by message deadline for the same reason;
//! - the scheduled index sorts by requested enqueue time, then placeholder
//!   sequence number, so activation is deterministic and bounded;
//! - the deferred index sorts by sequence number for explicit retrieval and
//!   browsing without making those messages ordinarily ready;
//! - the session ready index sorts by session first and sequence second, so one
//!   session's messages are contiguous and in order within the group, and a
//!   receiver looking for a session to accept walks the groups in turn;
//! - the session lock index sorts by lock deadline, like the message one.
//! - the duplicate-history expiry index sorts by retention deadline, then
//!   exact message identifier, so cleanup is deterministic and bounded.
//!
//! Every entity-scoped key is `tag || namespace || 0x00 || path || 0x00 || ..`,
//! and a session-scoped key appends `session || 0x00` to that. The terminators
//! are safe because [`crate::NamespaceName`], [`crate::EntityPath`], and
//! [`crate::SessionId`] reject control characters, so no name can contain a zero
//! byte and forge another scope's prefix.

use crate::{
    EntityPath, NamespaceName, RuleName, SequenceNumber, SessionId, SubscriptionName, Timestamp,
};

const TAG_CLOCK: u8 = 0x00;
const TAG_QUEUE_CONFIG: u8 = 0x01;
const TAG_QUEUE_COUNTERS: u8 = 0x02;
pub(crate) const TAG_MESSAGE: u8 = 0x03;
const TAG_READY: u8 = 0x04;
const TAG_LOCK: u8 = 0x05;
const TAG_EXPIRY: u8 = 0x06;
const TAG_DEFERRED: u8 = 0x07;
const TAG_SESSION: u8 = 0x08;
const TAG_SESSION_READY: u8 = 0x09;
const TAG_SESSION_LOCK: u8 = 0x0A;
const TAG_SCHEDULED: u8 = 0x0B;
const TAG_DUPLICATE_ID: u8 = 0x0C;
const TAG_DUPLICATE_EXPIRY: u8 = 0x0D;
const TAG_TOPIC_CONFIG: u8 = 0x0E;
const TAG_TOPIC_SUBSCRIPTION: u8 = 0x0F;
const TAG_SUBSCRIPTION_RULE: u8 = 0x10;
const TAG_ENTITY_METADATA: u8 = 0x11;
pub(crate) const TAG_ENTITY_RETIREMENT: u8 = 0x14;
/// Reserved namespace RBAC policy metadata record (#534).
pub const TAG_NAMESPACE_POLICY: u8 = 0x17;
/// Persisted per-source-incarnation forwarding outbox ledger (#514).
pub const TAG_FORWARDING_OUTBOX_LEDGER: u8 = 0x18;
/// Persisted pending forwarding source outbox obligation record (#514).
pub const TAG_FORWARDING_OUTBOX_RECORD: u8 = 0x19;
/// Destination-owner forwarding admission policy and charged total (#515).
pub const TAG_FORWARDING_DESTINATION_LEDGER: u8 = 0x1a;
/// Destination-owned committed receipt, keyed by source operation identity (#515).
pub const TAG_FORWARDING_DESTINATION_RECEIPT: u8 = 0x1b;
/// One fixed-group namespace escrow ledger, including any local lease.
pub const TAG_NAMESPACE_LEASE: u8 = 0x1c;

pub const FORWARDING_DESTINATION_TAGS: [u8; 2] = [
    TAG_FORWARDING_DESTINATION_LEDGER,
    TAG_FORWARDING_DESTINATION_RECEIPT,
];

const SEPARATOR: u8 = 0x00;

pub(crate) fn entity_scope(tag: u8, namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    let namespace = namespace.as_str().as_bytes();
    let entity = entity.as_str().as_bytes();
    let mut key = Vec::with_capacity(namespace.len() + entity.len() + 3);
    key.push(tag);
    key.extend_from_slice(namespace);
    key.push(SEPARATOR);
    key.extend_from_slice(entity);
    key.push(SEPARATOR);
    key
}

fn session_scope(
    tag: u8,
    namespace: &NamespaceName,
    entity: &EntityPath,
    session_id: &SessionId,
) -> Vec<u8> {
    let mut key = entity_scope(tag, namespace, entity);
    key.extend_from_slice(session_id.as_str().as_bytes());
    key.push(SEPARATOR);
    key
}

fn with_u64(mut key: Vec<u8>, value: u64) -> Vec<u8> {
    key.extend_from_slice(&value.to_be_bytes());
    key
}

/// The single record holding the highest timestamp the machine has applied.
pub fn clock() -> Vec<u8> {
    vec![TAG_CLOCK]
}

/// Canonical committed namespace policy record (`0x17 || namespace || 0x00`).
pub fn namespace_policy(namespace: &NamespaceName) -> Vec<u8> {
    let bytes = namespace.as_str().as_bytes();
    let mut key = Vec::with_capacity(bytes.len() + 2);
    key.push(TAG_NAMESPACE_POLICY);
    key.extend_from_slice(bytes);
    key.push(SEPARATOR);
    key
}

/// Parses a canonical namespace-policy key back into its validated namespace.
pub fn namespace_policy_parts(key: &[u8]) -> Option<NamespaceName> {
    if key.len() < 3 || key[0] != TAG_NAMESPACE_POLICY || key[key.len() - 1] != SEPARATOR {
        return None;
    }
    let raw = std::str::from_utf8(&key[1..key.len() - 1]).ok()?;
    let namespace = NamespaceName::new(raw).ok()?;
    (namespace_policy(&namespace) == key).then_some(namespace)
}

/// Canonical persisted forwarding source outbox ledger key:
/// `0x18 || namespace || 0x00 || source_owner || 0x00 || source_generation:u64be`.
pub fn forwarding_outbox_ledger(
    namespace: &NamespaceName,
    source_owner: &EntityPath,
    source_generation: u64,
) -> Vec<u8> {
    with_u64(
        entity_scope(TAG_FORWARDING_OUTBOX_LEDGER, namespace, source_owner),
        source_generation,
    )
}

/// Prefix matching every pending forwarding outbox record for one source owner
/// incarnation:
/// `0x19 || namespace || 0x00 || source_owner || 0x00 || source_generation:u64be`.
pub fn forwarding_outbox_record_prefix(
    namespace: &NamespaceName,
    source_owner: &EntityPath,
    source_generation: u64,
) -> Vec<u8> {
    with_u64(
        entity_scope(TAG_FORWARDING_OUTBOX_RECORD, namespace, source_owner),
        source_generation,
    )
}

/// Canonical persisted pending forwarding source outbox obligation record key:
/// `0x19 || namespace || 0x00 || source_owner || 0x00 || source_generation:u64be || obligation_sequence:u64be`.
pub fn forwarding_outbox_record(
    namespace: &NamespaceName,
    source_owner: &EntityPath,
    source_generation: u64,
    obligation_sequence: SequenceNumber,
) -> Vec<u8> {
    with_u64(
        forwarding_outbox_record_prefix(namespace, source_owner, source_generation),
        obligation_sequence.as_u64(),
    )
}

/// Parses a canonical forwarding outbox ledger key (`0x18`), rejecting zero
/// generations, shadow `/$deadletterqueue` paths, and `/$management` paths.
pub fn forwarding_outbox_ledger_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath, u64)> {
    if key.len() < 12 || key[0] != TAG_FORWARDING_OUTBOX_LEDGER {
        return None;
    }
    let split = key.len() - 8;
    let generation = u64::from_be_bytes(key[split..].try_into().ok()?);
    if generation == 0 {
        return None;
    }
    let (namespace, owner) = parse_primary_owner_scope(&key[1..split])?;
    (forwarding_outbox_ledger(&namespace, &owner, generation) == key)
        .then_some((namespace, owner, generation))
}

/// Parses a canonical forwarding outbox obligation record key (`0x19`),
/// rejecting zero generations, zero sequences, shadow paths, and management paths.
pub fn forwarding_outbox_record_parts(
    key: &[u8],
) -> Option<(NamespaceName, EntityPath, u64, SequenceNumber)> {
    if key.len() < 20 || key[0] != TAG_FORWARDING_OUTBOX_RECORD {
        return None;
    }
    let seq_split = key.len() - 8;
    let gen_split = seq_split - 8;
    let generation = u64::from_be_bytes(key[gen_split..seq_split].try_into().ok()?);
    let sequence = u64::from_be_bytes(key[seq_split..].try_into().ok()?);
    if generation == 0 || sequence == 0 {
        return None;
    }
    let (namespace, owner) = parse_primary_owner_scope(&key[1..gen_split])?;
    let sequence = SequenceNumber::new(sequence);
    (forwarding_outbox_record(&namespace, &owner, generation, sequence) == key)
        .then_some((namespace, owner, generation, sequence))
}

fn parse_primary_owner_scope(body: &[u8]) -> Option<(NamespaceName, EntityPath)> {
    if *body.last()? != SEPARATOR {
        return None;
    }
    let without_trailing = &body[..body.len() - 1];
    let sep = without_trailing.iter().position(|&b| b == SEPARATOR)?;
    let ns_raw = std::str::from_utf8(&without_trailing[..sep]).ok()?;
    let owner_raw = std::str::from_utf8(&without_trailing[sep + 1..]).ok()?;
    let namespace = NamespaceName::new(ns_raw).ok()?;
    let owner = EntityPath::from_internal(owner_raw).ok()?;
    if owner.is_dead_letter_queue() || owner.is_management() {
        return None;
    }
    Some((namespace, owner))
}

pub fn queue_config(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_QUEUE_CONFIG, namespace, entity)
}

/// Private owner metadata. Dead-letter queues use their parent's owner key.
pub fn entity_metadata(namespace: &NamespaceName, owner: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_ENTITY_METADATA, namespace, owner)
}

pub(crate) fn entity_retirement(namespace: &NamespaceName, owner: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_ENTITY_RETIREMENT, namespace, owner)
}

/// Only the retirement records of exact subscription paths under this topic.
pub(crate) fn child_retirement_prefix(namespace: &NamespaceName, topic: &EntityPath) -> Vec<u8> {
    child_path_prefix(TAG_ENTITY_RETIREMENT, namespace, topic)
}

/// Probe whether a retired topic still has descendant data when no job can
/// account for it. These broader prefixes are never used for deletion.
pub(crate) fn retired_topic_child_data<'a>(
    namespace: &'a NamespaceName,
    topic: &'a EntityPath,
) -> impl Iterator<Item = Vec<u8>> + 'a {
    (TAG_MESSAGE..=TAG_DUPLICATE_EXPIRY)
        .chain([TAG_SUBSCRIPTION_RULE, TAG_ENTITY_RETIREMENT])
        .map(|tag| child_path_prefix(tag, namespace, topic))
}

fn child_path_prefix(tag: u8, namespace: &NamespaceName, topic: &EntityPath) -> Vec<u8> {
    let mut prefix = entity_scope(tag, namespace, topic);
    prefix.pop();
    prefix.extend_from_slice(crate::identifier::SUBSCRIPTION_PATH_SEGMENT.as_bytes());
    prefix
}

pub(crate) fn retirement_key_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath)> {
    let (namespace, owner, suffix) = catalog_scope_parts(key)?;
    (suffix.is_empty() && entity_retirement(&namespace, &owner) == key)
        .then_some((namespace, owner))
}

/// Mutable runtime, excluding profiles, owner heads and allocation frontiers.
pub(crate) fn retirement_runtime<'a>(
    namespace: &'a NamespaceName,
    entity: &'a EntityPath,
) -> impl Iterator<Item = Vec<u8>> + 'a {
    (TAG_MESSAGE..=TAG_DUPLICATE_EXPIRY).map(move |tag| entity_scope(tag, namespace, entity))
}

/// Runtime evidence of a sequence or token allocation. Session records can
/// exist without a message; shadow copies can exist without a local lock.
pub(crate) fn missing_retirement_frontier(
    prefix: &[u8],
    source_present: bool,
    local_present: bool,
) -> bool {
    match prefix[0] {
        TAG_SESSION | TAG_SESSION_LOCK => !local_present,
        TAG_LOCK => !source_present || !local_present,
        _ => !source_present,
    }
}

/// Every queue configuration in the store, across every namespace. Walking it is
/// how the timer worker learns what there is to sweep.
pub fn queue_config_prefix() -> Vec<u8> {
    vec![TAG_QUEUE_CONFIG]
}

/// Queue configurations in exactly one canonical namespace, including internal queues.
pub fn namespace_queue_config_prefix(namespace: &NamespaceName) -> Vec<u8> {
    namespace_catalog_prefix(TAG_QUEUE_CONFIG, namespace)
}

pub fn topic_config(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_TOPIC_CONFIG, namespace, entity)
}

/// Every topic configuration in the store, across every namespace. Walking it
/// lets the timer worker discover topic-owned scheduled placeholders.
pub fn topic_config_prefix() -> Vec<u8> {
    vec![TAG_TOPIC_CONFIG]
}

/// Topic configurations in exactly one canonical namespace.
pub fn namespace_topic_config_prefix(namespace: &NamespaceName) -> Vec<u8> {
    namespace_catalog_prefix(TAG_TOPIC_CONFIG, namespace)
}

/// Explicit subscription memberships in exactly one canonical namespace.
pub fn namespace_subscription_prefix(namespace: &NamespaceName) -> Vec<u8> {
    namespace_catalog_prefix(TAG_TOPIC_SUBSCRIPTION, namespace)
}

fn namespace_catalog_prefix(tag: u8, namespace: &NamespaceName) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(namespace.as_str().len() + 2);
    prefix.push(tag);
    prefix.extend_from_slice(namespace.as_str().as_bytes());
    prefix.push(SEPARATOR);
    prefix
}

pub fn topic_subscription_prefix(namespace: &NamespaceName, topic: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_TOPIC_SUBSCRIPTION, namespace, topic)
}

/// One subscription below a topic, ordered by its validated name.
pub fn topic_subscription(
    namespace: &NamespaceName,
    topic: &EntityPath,
    subscription: &SubscriptionName,
) -> Vec<u8> {
    let mut key = topic_subscription_prefix(namespace, topic);
    key.extend_from_slice(subscription.as_str().as_bytes());
    key
}

pub(crate) fn subscription_name_parts<'a>(prefix: &[u8], key: &'a [u8]) -> Option<&'a str> {
    let suffix = key.strip_prefix(prefix)?;
    std::str::from_utf8(suffix)
        .ok()
        .filter(|name| !name.is_empty())
}

/// Every rule below one subscription, ordered by canonical rule name.
pub fn subscription_rule_prefix(namespace: &NamespaceName, subscription: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_SUBSCRIPTION_RULE, namespace, subscription)
}

pub fn subscription_rule(
    namespace: &NamespaceName,
    subscription: &EntityPath,
    rule: &RuleName,
) -> Vec<u8> {
    let mut key = subscription_rule_prefix(namespace, subscription);
    key.extend_from_slice(rule.as_str().as_bytes());
    key
}

/// Reads the namespace and entity path back out of an entity-scoped key.
pub fn entity_scope_parts(key: &[u8]) -> Option<(&str, &str)> {
    let rest = key.get(1..)?;
    let namespace_end = rest.iter().position(|byte| *byte == SEPARATOR)?;
    let namespace = std::str::from_utf8(rest.get(..namespace_end)?).ok()?;

    let tail = rest.get(namespace_end + 1..)?;
    let entity_end = tail.iter().position(|byte| *byte == SEPARATOR)?;
    let entity = std::str::from_utf8(tail.get(..entity_end)?).ok()?;
    Some((namespace, entity))
}

pub fn queue_counters(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_QUEUE_COUNTERS, namespace, entity)
}

pub fn message(
    namespace: &NamespaceName,
    entity: &EntityPath,
    sequence: SequenceNumber,
) -> Vec<u8> {
    with_u64(message_prefix(namespace, entity), sequence.as_u64())
}

/// Every primary message record in an entity, ordered by sequence number.
pub fn message_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_MESSAGE, namespace, entity)
}

pub fn ready_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_READY, namespace, entity)
}

pub fn ready(namespace: &NamespaceName, entity: &EntityPath, sequence: SequenceNumber) -> Vec<u8> {
    with_u64(ready_prefix(namespace, entity), sequence.as_u64())
}

pub fn lock_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_LOCK, namespace, entity)
}

pub fn lock(
    namespace: &NamespaceName,
    entity: &EntityPath,
    locked_until: Timestamp,
    sequence: SequenceNumber,
) -> Vec<u8> {
    let key = with_u64(lock_prefix(namespace, entity), locked_until.as_millis());
    with_u64(key, sequence.as_u64())
}

pub fn expiry_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_EXPIRY, namespace, entity)
}

pub fn expiry(
    namespace: &NamespaceName,
    entity: &EntityPath,
    expires_at: Timestamp,
    sequence: SequenceNumber,
) -> Vec<u8> {
    let key = with_u64(expiry_prefix(namespace, entity), expires_at.as_millis());
    with_u64(key, sequence.as_u64())
}

pub fn scheduled_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_SCHEDULED, namespace, entity)
}

/// A scheduled placeholder ordered by requested enqueue time and then its
/// temporary sequence number.
pub fn scheduled(
    namespace: &NamespaceName,
    entity: &EntityPath,
    enqueue_at: Timestamp,
    sequence: SequenceNumber,
) -> Vec<u8> {
    let key = with_u64(scheduled_prefix(namespace, entity), enqueue_at.as_millis());
    with_u64(key, sequence.as_u64())
}

/// Exact nonpartitioned message-identifier lookup for duplicate detection.
///
/// The identifier is the final key component, so it needs no separator or
/// escaping even when it contains arbitrary Unicode.
pub fn duplicate_id(namespace: &NamespaceName, entity: &EntityPath, message_id: &str) -> Vec<u8> {
    let mut key = entity_scope(TAG_DUPLICATE_ID, namespace, entity);
    key.extend_from_slice(message_id.as_bytes());
    key
}

pub fn duplicate_expiry_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_DUPLICATE_EXPIRY, namespace, entity)
}

/// One duplicate-history generation ordered by deadline before identifier.
pub fn duplicate_expiry(
    namespace: &NamespaceName,
    entity: &EntityPath,
    expires_at: Timestamp,
    message_id: &str,
) -> Vec<u8> {
    let mut key = with_u64(
        duplicate_expiry_prefix(namespace, entity),
        expires_at.as_millis(),
    );
    key.extend_from_slice(message_id.as_bytes());
    key
}

/// Reads the deadline and exact identifier from a duplicate expiry key.
pub fn duplicate_expiry_parts<'a>(prefix: &[u8], key: &'a [u8]) -> Option<(Timestamp, &'a str)> {
    let rest = key.get(prefix.len()..)?;
    let deadline: [u8; 8] = rest.get(..8)?.try_into().ok()?;
    let message_id = std::str::from_utf8(rest.get(8..)?).ok()?;
    Some((
        Timestamp::from_millis(u64::from_be_bytes(deadline)),
        message_id,
    ))
}

pub fn deferred_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_DEFERRED, namespace, entity)
}

pub fn deferred(
    namespace: &NamespaceName,
    entity: &EntityPath,
    sequence: SequenceNumber,
) -> Vec<u8> {
    with_u64(deferred_prefix(namespace, entity), sequence.as_u64())
}

/// The record holding one session's lock and state.
pub fn session(namespace: &NamespaceName, entity: &EntityPath, session_id: &SessionId) -> Vec<u8> {
    session_scope(TAG_SESSION, namespace, entity, session_id)
}

/// Ready messages of one session, ordered by sequence — the FIFO order a
/// session guarantees.
pub fn session_ready_prefix(
    namespace: &NamespaceName,
    entity: &EntityPath,
    session_id: &SessionId,
) -> Vec<u8> {
    session_scope(TAG_SESSION_READY, namespace, entity, session_id)
}

pub fn session_ready(
    namespace: &NamespaceName,
    entity: &EntityPath,
    session_id: &SessionId,
    sequence: SequenceNumber,
) -> Vec<u8> {
    with_u64(
        session_ready_prefix(namespace, entity, session_id),
        sequence.as_u64(),
    )
}

/// Every ready message in the entity, grouped by session and ordered by session
/// identifier. Walking it is how a receiver finds a session to accept.
pub fn entity_session_ready_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_SESSION_READY, namespace, entity)
}

/// The key sorting immediately after every ready entry of `session_id`, which is
/// where a walk resumes once it has rejected that session.
///
/// Session identifiers cannot contain a control character, so replacing the
/// terminator with `0x01` sorts past every key in the session and before the
/// first key of any later one.
pub fn after_session_ready(
    namespace: &NamespaceName,
    entity: &EntityPath,
    session_id: &SessionId,
) -> Vec<u8> {
    let mut key = entity_scope(TAG_SESSION_READY, namespace, entity);
    key.extend_from_slice(session_id.as_str().as_bytes());
    key.push(SEPARATOR + 1);
    key
}

/// Session locks ordered by deadline, so a sweep stops at the first lock that is
/// still held.
pub fn session_lock_prefix(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_SESSION_LOCK, namespace, entity)
}

pub fn session_lock(
    namespace: &NamespaceName,
    entity: &EntityPath,
    locked_until: Timestamp,
    session_id: &SessionId,
) -> Vec<u8> {
    let mut key = with_u64(
        session_lock_prefix(namespace, entity),
        locked_until.as_millis(),
    );
    key.extend_from_slice(session_id.as_str().as_bytes());
    key
}

/// Reads the session identifier from a key built on `prefix`, which must be the
/// entity-scoped prefix that key was built from.
pub fn session_id_after<'a>(prefix: &[u8], key: &'a [u8]) -> Option<&'a str> {
    let rest = key.get(prefix.len()..)?;
    let end = rest.iter().position(|byte| *byte == SEPARATOR)?;
    std::str::from_utf8(rest.get(..end)?).ok()
}

/// Reads the deadline and session identifier from a session lock index key.
pub fn session_lock_parts<'a>(prefix: &[u8], key: &'a [u8]) -> Option<(Timestamp, &'a str)> {
    let rest = key.get(prefix.len()..)?;
    let bytes: [u8; 8] = rest.get(..8)?.try_into().ok()?;
    let session_id = std::str::from_utf8(rest.get(8..)?).ok()?;
    Some((
        Timestamp::from_millis(u64::from_be_bytes(bytes)),
        session_id,
    ))
}

/// Reads the sequence number from a ready or dead-letter index key.
pub fn trailing_sequence(key: &[u8]) -> Option<SequenceNumber> {
    let bytes: [u8; 8] = key.get(key.len().checked_sub(8)?..)?.try_into().ok()?;
    Some(SequenceNumber::new(u64::from_be_bytes(bytes)))
}

/// Reads the deadline and sequence number from a lock or expiry index key.
pub fn trailing_deadline(key: &[u8]) -> Option<(Timestamp, SequenceNumber)> {
    let sequence = trailing_sequence(key)?;
    let start = key.len().checked_sub(16)?;
    let bytes: [u8; 8] = key.get(start..start + 8)?.try_into().ok()?;
    Some((Timestamp::from_millis(u64::from_be_bytes(bytes)), sequence))
}

fn catalog_scope_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath, &[u8])> {
    let rest = key.get(1..)?;
    let namespace_end = rest.iter().position(|byte| *byte == SEPARATOR)?;
    let namespace = NamespaceName::new(std::str::from_utf8(&rest[..namespace_end]).ok()?).ok()?;
    let tail = rest.get(namespace_end + 1..)?;
    let entity_end = tail.iter().position(|byte| *byte == SEPARATOR)?;
    let entity = EntityPath::from_internal(std::str::from_utf8(&tail[..entity_end]).ok()?).ok()?;
    Some((namespace, entity, tail.get(entity_end + 1..)?))
}

/// Strict whole-key parsing for the scalar catalog records only.
pub(crate) fn catalog_entity_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath)> {
    let tag = *key.first()?;
    if !matches!(
        tag,
        TAG_QUEUE_CONFIG | TAG_QUEUE_COUNTERS | TAG_TOPIC_CONFIG | TAG_ENTITY_METADATA
    ) {
        return None;
    }
    let (namespace, entity, suffix) = catalog_scope_parts(key)?;
    (suffix.is_empty() && entity_scope(tag, &namespace, &entity) == key)
        .then_some((namespace, entity))
}

pub(crate) fn catalog_subscription_parts(
    key: &[u8],
) -> Option<(NamespaceName, EntityPath, SubscriptionName)> {
    if key.first() != Some(&TAG_TOPIC_SUBSCRIPTION) {
        return None;
    }
    let (namespace, topic, suffix) = catalog_scope_parts(key)?;
    let name = SubscriptionName::new(std::str::from_utf8(suffix).ok()?).ok()?;
    (topic_subscription(&namespace, &topic, &name) == key).then_some((namespace, topic, name))
}

pub(crate) fn catalog_rule_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath, RuleName)> {
    if key.first() != Some(&TAG_SUBSCRIPTION_RULE) {
        return None;
    }
    let (namespace, subscription, suffix) = catalog_scope_parts(key)?;
    let name = RuleName::new(std::str::from_utf8(suffix).ok()?).ok()?;
    (subscription_rule(&namespace, &subscription, &name) == key).then_some((
        namespace,
        subscription,
        name,
    ))
}

/// Whole-key state forms; numeric components accept every encoded u64.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StateKey {
    Message(NamespaceName, EntityPath, SequenceNumber),
    Ready(NamespaceName, EntityPath, SequenceNumber),
    Lock(NamespaceName, EntityPath, Timestamp, SequenceNumber),
    Expiry(NamespaceName, EntityPath, Timestamp, SequenceNumber),
    Deferred(NamespaceName, EntityPath, SequenceNumber),
    Session(NamespaceName, EntityPath, SessionId),
    SessionReady(NamespaceName, EntityPath, SessionId, SequenceNumber),
    SessionLock(NamespaceName, EntityPath, Timestamp, SessionId),
    Scheduled(NamespaceName, EntityPath, Timestamp, SequenceNumber),
    DuplicateId(NamespaceName, EntityPath, String),
    DuplicateExpiry(NamespaceName, EntityPath, Timestamp, String),
}

impl StateKey {
    pub(crate) fn scope(&self) -> (&NamespaceName, &EntityPath) {
        match self {
            Self::Message(n, e, _)
            | Self::Ready(n, e, _)
            | Self::Lock(n, e, _, _)
            | Self::Expiry(n, e, _, _)
            | Self::Deferred(n, e, _)
            | Self::Session(n, e, _)
            | Self::SessionReady(n, e, _, _)
            | Self::SessionLock(n, e, _, _)
            | Self::Scheduled(n, e, _, _)
            | Self::DuplicateId(n, e, _)
            | Self::DuplicateExpiry(n, e, _, _) => (n, e),
        }
    }
}

/// Unlike operational suffix readers, this checks the tag, complete suffix and
/// exact regenerated key, including canonical namespace/entity spelling.
pub(crate) fn state_parts(key: &[u8]) -> Option<StateKey> {
    let tag = *key.first()?;
    let (n, e, suffix) = catalog_scope_parts(key)?;
    let number = |bytes: &[u8]| -> Option<u64> { Some(u64::from_be_bytes(bytes.try_into().ok()?)) };
    let sequence = || Some(SequenceNumber::new(number(suffix)?));
    let deadline_sequence = || -> Option<(Timestamp, SequenceNumber)> {
        (suffix.len() == 16).then_some(())?;
        Some((
            Timestamp::from_millis(number(&suffix[..8])?),
            SequenceNumber::new(number(&suffix[8..])?),
        ))
    };
    let (parsed, canonical) = match tag {
        TAG_MESSAGE => {
            let s = sequence()?;
            (
                StateKey::Message(n.clone(), e.clone(), s),
                message(&n, &e, s),
            )
        }
        TAG_READY => {
            let s = sequence()?;
            (StateKey::Ready(n.clone(), e.clone(), s), ready(&n, &e, s))
        }
        TAG_LOCK => {
            let (t, s) = deadline_sequence()?;
            (
                StateKey::Lock(n.clone(), e.clone(), t, s),
                lock(&n, &e, t, s),
            )
        }
        TAG_EXPIRY => {
            let (t, s) = deadline_sequence()?;
            (
                StateKey::Expiry(n.clone(), e.clone(), t, s),
                expiry(&n, &e, t, s),
            )
        }
        TAG_DEFERRED => {
            let s = sequence()?;
            (
                StateKey::Deferred(n.clone(), e.clone(), s),
                deferred(&n, &e, s),
            )
        }
        TAG_SESSION => {
            let id = SessionId::new(std::str::from_utf8(suffix.strip_suffix(&[0])?).ok()?).ok()?;
            (
                StateKey::Session(n.clone(), e.clone(), id.clone()),
                session(&n, &e, &id),
            )
        }
        TAG_SESSION_READY => {
            let end = suffix.iter().position(|byte| *byte == 0)?;
            let id = SessionId::new(std::str::from_utf8(&suffix[..end]).ok()?).ok()?;
            let s = SequenceNumber::new(number(suffix.get(end + 1..)?)?);
            (
                StateKey::SessionReady(n.clone(), e.clone(), id.clone(), s),
                session_ready(&n, &e, &id, s),
            )
        }
        TAG_SESSION_LOCK => {
            let t = Timestamp::from_millis(number(suffix.get(..8)?)?);
            let id = SessionId::new(std::str::from_utf8(suffix.get(8..)?).ok()?).ok()?;
            (
                StateKey::SessionLock(n.clone(), e.clone(), t, id.clone()),
                session_lock(&n, &e, t, &id),
            )
        }
        TAG_SCHEDULED => {
            let (t, s) = deadline_sequence()?;
            (
                StateKey::Scheduled(n.clone(), e.clone(), t, s),
                scheduled(&n, &e, t, s),
            )
        }
        TAG_DUPLICATE_ID => {
            let id = std::str::from_utf8(suffix).ok()?.to_owned();
            (
                StateKey::DuplicateId(n.clone(), e.clone(), id.clone()),
                duplicate_id(&n, &e, &id),
            )
        }
        TAG_DUPLICATE_EXPIRY => {
            let t = Timestamp::from_millis(number(suffix.get(..8)?)?);
            let id = std::str::from_utf8(suffix.get(8..)?).ok()?.to_owned();
            (
                StateKey::DuplicateExpiry(n.clone(), e.clone(), t, id.clone()),
                duplicate_expiry(&n, &e, t, &id),
            )
        }
        _ => return None,
    };
    (canonical == key).then_some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_metadata_has_a_distinct_canonical_scope_without_retagging_deferred() {
        let namespace = NamespaceName::new("Tenant").expect("namespace");
        let owner = EntityPath::new("Orders").expect("owner");
        let key = entity_metadata(&namespace, &owner);
        assert_eq!(key, b"\x11tenant\0orders\0");
        assert_eq!(deferred_prefix(&namespace, &owner)[0], 0x07);
        assert_eq!(entity_scope_parts(&key), Some(("tenant", "orders")));
        assert_ne!(
            key,
            entity_metadata(&namespace, &owner.dead_letter_queue().expect("shadow"))
        );
    }

    fn namespace() -> NamespaceName {
        NamespaceName::new("tenant").expect("valid namespace")
    }

    fn entity() -> EntityPath {
        EntityPath::new("orders").expect("valid entity path")
    }

    #[test]
    fn ready_keys_sort_in_queue_order() {
        let mut keys = [
            ready(&namespace(), &entity(), SequenceNumber::new(2)),
            ready(&namespace(), &entity(), SequenceNumber::new(10)),
            ready(&namespace(), &entity(), SequenceNumber::new(1)),
        ];
        keys.sort();
        assert_eq!(
            keys.iter()
                .filter_map(|key| trailing_sequence(key))
                .collect::<Vec<_>>(),
            vec![
                SequenceNumber::new(1),
                SequenceNumber::new(2),
                SequenceNumber::new(10)
            ]
        );
    }

    #[test]
    fn lock_keys_sort_by_deadline_before_sequence() {
        let early = lock(
            &namespace(),
            &entity(),
            Timestamp::from_millis(100),
            SequenceNumber::new(9),
        );
        let late = lock(
            &namespace(),
            &entity(),
            Timestamp::from_millis(200),
            SequenceNumber::new(1),
        );
        assert!(early < late);
        assert_eq!(
            trailing_deadline(&early),
            Some((Timestamp::from_millis(100), SequenceNumber::new(9)))
        );
    }

    #[test]
    fn scheduled_keys_sort_by_enqueue_time_before_placeholder_sequence() {
        let mut keys = [
            scheduled(
                &namespace(),
                &entity(),
                Timestamp::from_millis(200),
                SequenceNumber::new(1),
            ),
            scheduled(
                &namespace(),
                &entity(),
                Timestamp::from_millis(100),
                SequenceNumber::new(9),
            ),
            scheduled(
                &namespace(),
                &entity(),
                Timestamp::from_millis(100),
                SequenceNumber::new(2),
            ),
        ];
        keys.sort();

        assert_eq!(
            keys.iter()
                .filter_map(|key| trailing_deadline(key))
                .collect::<Vec<_>>(),
            vec![
                (Timestamp::from_millis(100), SequenceNumber::new(2)),
                (Timestamp::from_millis(100), SequenceNumber::new(9)),
                (Timestamp::from_millis(200), SequenceNumber::new(1)),
            ]
        );
    }

    #[test]
    fn duplicate_expiry_keys_sort_by_deadline_and_preserve_exact_ids() {
        let prefix = duplicate_expiry_prefix(&namespace(), &entity());
        let mut keys = [
            duplicate_expiry(
                &namespace(),
                &entity(),
                Timestamp::from_millis(200),
                "same\0bytes",
            ),
            duplicate_expiry(&namespace(), &entity(), Timestamp::from_millis(100), "zeta"),
            duplicate_expiry(
                &namespace(),
                &entity(),
                Timestamp::from_millis(100),
                "alpha",
            ),
        ];
        keys.sort();

        assert_eq!(
            keys.iter()
                .filter_map(|key| duplicate_expiry_parts(&prefix, key))
                .collect::<Vec<_>>(),
            vec![
                (Timestamp::from_millis(100), "alpha"),
                (Timestamp::from_millis(100), "zeta"),
                (Timestamp::from_millis(200), "same\0bytes"),
            ]
        );
        assert_ne!(
            duplicate_id(&namespace(), &entity(), "42"),
            duplicate_id(&namespace(), &entity(), "042")
        );
    }

    #[test]
    fn entity_prefixes_do_not_collide_across_similar_names() {
        let short = EntityPath::new("orders").expect("valid entity path");
        let long = EntityPath::new("orders-archive").expect("valid entity path");
        let short_prefix = ready_prefix(&namespace(), &short);
        let long_prefix = ready_prefix(&namespace(), &long);
        assert!(!long_prefix.starts_with(&short_prefix));
    }

    #[test]
    fn identity_case_variants_produce_the_same_storage_keys() {
        let lowercase_namespace = NamespaceName::new("tenant").expect("valid namespace");
        let mixed_namespace = NamespaceName::new("TeNaNt").expect("valid namespace");
        let lowercase_entity = EntityPath::new("orders").expect("valid entity");
        let mixed_entity = EntityPath::new("OrDeRs").expect("valid entity");
        assert_eq!(
            queue_config(&lowercase_namespace, &lowercase_entity),
            queue_config(&mixed_namespace, &mixed_entity)
        );

        let lowercase_subscription =
            SubscriptionName::new("accounting").expect("valid subscription");
        let mixed_subscription = SubscriptionName::new("Accounting").expect("valid subscription");
        assert_eq!(
            topic_subscription(
                &lowercase_namespace,
                &lowercase_entity,
                &lowercase_subscription,
            ),
            topic_subscription(&mixed_namespace, &mixed_entity, &mixed_subscription)
        );
    }

    #[test]
    fn topic_subscription_keys_are_scoped_and_name_ordered() {
        let alpha = SubscriptionName::new("alpha").expect("valid subscription");
        let zeta = SubscriptionName::new("zeta").expect("valid subscription");
        let prefix = topic_subscription_prefix(&namespace(), &entity());
        let alpha_key = topic_subscription(&namespace(), &entity(), &alpha);
        let zeta_key = topic_subscription(&namespace(), &entity(), &zeta);
        assert!(alpha_key.starts_with(&prefix));
        assert!(zeta_key.starts_with(&prefix));
        assert!(alpha_key < zeta_key);

        let other = EntityPath::new("orders-archive").expect("valid topic");
        assert!(
            !topic_subscription(&namespace(), &other, &alpha)
                .starts_with(&topic_subscription_prefix(&namespace(), &entity()))
        );
    }

    #[test]
    fn subscription_membership_suffixes_stay_in_the_exact_parent_scope() {
        let prefix = topic_subscription_prefix(&namespace(), &entity());
        let name = SubscriptionName::new("alpha").expect("valid name");
        let key = topic_subscription(&namespace(), &entity(), &name);
        assert_eq!(subscription_name_parts(&prefix, &key), Some("alpha"));
        assert_eq!(subscription_name_parts(&prefix, &prefix), None);
        let other = EntityPath::new("orders-neighbor").expect("valid path");
        let foreign = topic_subscription(&namespace(), &other, &name);
        assert_eq!(subscription_name_parts(&prefix, &foreign), None);
        let mut invalid = prefix.clone();
        invalid.push(0xff);
        assert_eq!(subscription_name_parts(&prefix, &invalid), None);
    }

    #[test]
    fn subscription_rule_keys_are_scoped_case_insensitive_and_name_ordered() {
        let subscription = entity()
            .subscription(&SubscriptionName::new("accounting").expect("valid subscription"))
            .expect("valid subscription path");
        let alpha = RuleName::new("Alpha").expect("valid rule");
        let zeta = RuleName::new("zeta").expect("valid rule");
        let prefix = subscription_rule_prefix(&namespace(), &subscription);
        let alpha_key = subscription_rule(&namespace(), &subscription, &alpha);
        let zeta_key = subscription_rule(&namespace(), &subscription, &zeta);
        assert!(alpha_key.starts_with(&prefix));
        assert!(zeta_key.starts_with(&prefix));
        assert!(alpha_key < zeta_key);
        assert_eq!(
            alpha_key,
            subscription_rule(
                &namespace(),
                &subscription,
                &RuleName::new("ALPHA").expect("same canonical rule")
            )
        );
    }

    fn session_id(value: &str) -> SessionId {
        SessionId::new(value).expect("valid session id")
    }

    #[test]
    fn session_ready_keys_sort_by_session_then_sequence() {
        let mut keys = [
            session_ready(
                &namespace(),
                &entity(),
                &session_id("b"),
                SequenceNumber::new(1),
            ),
            session_ready(
                &namespace(),
                &entity(),
                &session_id("a"),
                SequenceNumber::new(10),
            ),
            session_ready(
                &namespace(),
                &entity(),
                &session_id("a"),
                SequenceNumber::new(2),
            ),
        ];
        keys.sort();

        let prefix = entity_session_ready_prefix(&namespace(), &entity());
        assert_eq!(
            keys.iter()
                .filter_map(|key| Some((
                    session_id_after(&prefix, key)?,
                    trailing_sequence(key)?.as_u64()
                )))
                .collect::<Vec<_>>(),
            vec![("a", 2), ("a", 10), ("b", 1)]
        );
    }

    #[test]
    fn a_walk_resumes_past_every_entry_of_a_session() {
        let prefix = entity_session_ready_prefix(&namespace(), &entity());
        let resume = after_session_ready(&namespace(), &entity(), &session_id("a"));

        // Past every key of session "a", including its highest sequence...
        assert!(
            session_ready(
                &namespace(),
                &entity(),
                &session_id("a"),
                SequenceNumber::new(u64::MAX)
            ) < resume
        );
        // ...and before the first key of any session that sorts after it, even
        // one that has "a" as a prefix.
        for later in ["ab", "b"] {
            assert!(
                resume
                    < session_ready(
                        &namespace(),
                        &entity(),
                        &session_id(later),
                        SequenceNumber::new(0)
                    )
            );
        }
        assert!(resume.starts_with(&prefix));
    }

    #[test]
    fn session_lock_keys_sort_by_deadline_and_carry_their_session() {
        let prefix = session_lock_prefix(&namespace(), &entity());
        let early = session_lock(
            &namespace(),
            &entity(),
            Timestamp::from_millis(100),
            &session_id("late-session"),
        );
        let late = session_lock(
            &namespace(),
            &entity(),
            Timestamp::from_millis(200),
            &session_id("early-session"),
        );

        assert!(early < late);
        assert_eq!(
            session_lock_parts(&prefix, &early),
            Some((Timestamp::from_millis(100), "late-session"))
        );
    }

    #[test]
    fn sessions_do_not_collide_across_similar_names() {
        let short = session_ready_prefix(&namespace(), &entity(), &session_id("cart"));
        let long = session_ready_prefix(&namespace(), &entity(), &session_id("cart-2"));
        assert!(!long.starts_with(&short));
    }

    #[test]
    fn an_entity_scope_reads_back_out_of_its_key() {
        let key = queue_config(&namespace(), &entity());
        assert!(key.starts_with(&queue_config_prefix()));
        assert_eq!(entity_scope_parts(&key), Some(("tenant", "orders")));

        // Index keys carry a payload after the scope, which must not confuse it.
        let ready = ready(&namespace(), &entity(), SequenceNumber::new(7));
        assert_eq!(entity_scope_parts(&ready), Some(("tenant", "orders")));
        assert_eq!(entity_scope_parts(&clock()), None);
    }

    #[test]
    fn scopes_are_separated_across_namespaces() {
        let left = NamespaceName::new("tenant-a").expect("valid namespace");
        let right = NamespaceName::new("tenant-ab").expect("valid namespace");
        assert!(!ready_prefix(&right, &entity()).starts_with(&ready_prefix(&left, &entity())));
    }
}
