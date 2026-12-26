use crate::{EntityPath, NamespaceName};
pub const CLOCK: &[u8] = &[0x00];
pub const INDEX_EPOCH: &[u8] = b"\xf3switchyard/index-epoch\0";

/// The single record holding the highest timestamp the machine has applied.
pub fn clock() -> Vec<u8> {
    CLOCK.to_vec()
}

pub const TAG_QUEUE_CONFIG: u8 = 0x01;
pub const TAG_QUEUE_COUNTERS: u8 = 0x02;
pub const TAG_TOPIC_CONFIG: u8 = 0x0E;
pub const TAG_ENTITY_METADATA: u8 = 0x11;
pub const SEPARATOR: u8 = 0x00;

pub fn entity_scope(tag: u8, namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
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
pub fn queue_config(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_QUEUE_CONFIG, namespace, entity)
}
/// Private owner metadata. Dead-letter queues use their parent's owner key.
pub fn entity_metadata(namespace: &NamespaceName, owner: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_ENTITY_METADATA, namespace, owner)
}
pub fn queue_counters(namespace: &NamespaceName, entity: &EntityPath) -> Vec<u8> {
    entity_scope(TAG_QUEUE_COUNTERS, namespace, entity)
}
pub fn catalog_scope_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath, &[u8])> {
    let rest = key.get(1..)?;
    let namespace_end = rest.iter().position(|byte| *byte == SEPARATOR)?;
    let namespace = NamespaceName::new(std::str::from_utf8(&rest[..namespace_end]).ok()?).ok()?;
    let tail = rest.get(namespace_end + 1..)?;
    let entity_end = tail.iter().position(|byte| *byte == SEPARATOR)?;
    let entity = EntityPath::from_internal(std::str::from_utf8(&tail[..entity_end]).ok()?).ok()?;
    Some((namespace, entity, tail.get(entity_end + 1..)?))
}
/// Strict whole-key parsing for the scalar catalog records only.
pub fn catalog_entity_parts(key: &[u8]) -> Option<(NamespaceName, EntityPath)> {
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
