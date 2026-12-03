//! A generation-scoped cleanup job over exact, already hidden keyspaces.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use storage::{StateStore, WriteBatch};

use crate::{
    BrokerError, Command, CommandOutcome, EntityBinding, EntityPath,
    MAX_SUBSCRIPTION_NAME_CHARACTERS, MAX_TOPIC_SUBSCRIPTIONS, NamespaceName, QueueCounters,
    SubscriptionName, codec, identifier::SUBSCRIPTION_PATH_SEGMENT, keys,
};

use super::{
    AdminCatalogError, StateMachine,
    incarnations::{Kind, Record, owner_kind_matches, queue_owner},
};

/// Maximum opaque runtime and rule keys deleted by one continuation.
pub const MAX_RETIREMENT_KEYS: u32 = 64;
const MAX_OWNERS_PER_PAGE: usize = 8;
// Larger than the longest canonical runtime key: namespace, internal path,
// deadline and a 128-scalar UTF-8 duplicate identifier.
const MAX_CLEANUP_KEY_BYTES: usize = 1024;
// V1 byte, root generation, cursor and child count; then a one-byte ASCII
// name length and up to ten generation bytes per child.
const MAX_JOB_BYTES: usize =
    24 + (1 + MAX_SUBSCRIPTION_NAME_CHARACTERS + 10) * MAX_TOPIC_SUBSCRIPTIONS;

pub(crate) fn is_retirement_path(path: &EntityPath) -> bool {
    queue_owner(path).is_ok_and(|(_, _, shadow)| !shadow)
}

/// An exclusive bookmark in the persisted retirement job index.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RetirementCursor(Vec<u8>);

impl RetirementCursor {
    pub fn owner(&self) -> Result<EntityPath, BrokerError> {
        keys::retirement_key_parts(&self.0)
            .map(|(_, owner)| owner)
            .ok_or(BrokerError::EntityMetadataCorrupt)
    }
}

/// Tag 14, V1. Only a topic job owns children, in membership key order.
#[derive(Deserialize, Serialize)]
struct Job {
    generation: u64,
    next_owner: u32,
    children: Vec<Child>,
}

#[derive(Deserialize, Serialize)]
struct Child {
    name: SubscriptionName,
    generation: u64,
}

impl<S: StateStore> StateMachine<S> {
    /// Reads at most one pending job key in this namespace. The cursor can
    /// advance past a corrupt job without losing the durable row or blocking
    /// the other owners; each continuation still validates its job and head.
    pub fn next_retirement(
        &self,
        namespace: &NamespaceName,
        after: Option<&RetirementCursor>,
    ) -> Result<Option<RetirementCursor>, BrokerError> {
        let mut prefix = vec![keys::TAG_ENTITY_RETIREMENT];
        prefix.extend_from_slice(namespace.as_str().as_bytes());
        prefix.push(0);
        let start = if let Some(after) = after {
            if !after.0.starts_with(&prefix) {
                return Err(BrokerError::InvalidEntityBinding);
            }
            let mut start = after.0.clone();
            start.push(0);
            start
        } else {
            prefix.clone()
        };
        Ok(self
            .store
            .scan_from(&prefix, &start, 1)?
            .into_iter()
            .next()
            .map(|(key, _)| RetirementCursor(key)))
    }

    /// Proves cleanup for the exact hidden incarnation without observing Clock.
    /// A live/recreated owner is stale; an absent job alone is not completion.
    pub fn retirement_complete(&self, binding: &EntityBinding) -> Result<bool, BrokerError> {
        let namespace = binding.namespace();
        let owner = binding.owner();
        let generation = binding.generation();
        if binding.target() != owner {
            return Err(BrokerError::InvalidEntityBinding);
        }
        let Some(head) = self.owner_head(namespace, owner)? else {
            return Err(BrokerError::StaleEntityBinding);
        };
        if !head.retired || head.generation != generation {
            return Err(BrokerError::StaleEntityBinding);
        }
        if head.kind != binding.kind().into() {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        self.hidden_head(namespace, owner, generation)?;
        if self.retirement_job(namespace, owner)?.is_some()
            || self.parent_owns_retirement(namespace, owner, head)?
        {
            return Ok(false);
        }
        self.require_retirement_empty(namespace, owner, head.kind)?;
        Ok(true)
    }

    /// Recovers the generation of an exact in-progress job, without Clock.
    /// The state machine's usual external writer exclusion applies.
    pub fn retirement_generation(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<Option<u64>, BrokerError> {
        Ok(self
            .retirement_job(namespace, owner)?
            .map(|(job, _)| job.generation))
    }

    /// Proves the remaining owners of an isolated topic's retirement jobs.
    /// An owner before the durable cursor may have counters and a tombstone,
    /// but cannot still have records that this job would otherwise clean.
    pub(crate) fn pending_topic_retirements(
        &self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        jobs: &BTreeSet<EntityPath>,
    ) -> Result<BTreeSet<EntityPath>, BrokerError> {
        let mut pending = BTreeSet::new();
        if let Some((job, Kind::Topic)) = self.retirement_job(namespace, topic)? {
            if jobs.len() != 1 || !jobs.contains(topic) {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
            if job.next_owner == 0 {
                pending.insert(topic.clone());
            }
            for (index, child) in job.children.iter().enumerate() {
                let path = topic.subscription(&child.name)?;
                if self.hidden_head(namespace, &path, child.generation)?.kind != Kind::Subscription
                {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
                if index + 1 >= job.next_owner as usize {
                    pending.insert(path);
                }
            }
        } else {
            let head = self
                .owner_head(namespace, topic)?
                .ok_or(BrokerError::EntityMetadataCorrupt)?;
            if head.retired && !jobs.is_empty() {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
            for path in jobs {
                if !matches!(
                    self.retirement_job(namespace, path)?,
                    Some((_, Kind::Subscription))
                ) {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
                pending.insert(path.clone());
            }
        }
        Ok(pending)
    }

    pub(super) fn begin_retirement(
        &self,
        command: &Command,
        binding: &EntityBinding,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let namespace = &command.namespace;
        let owner = &command.entity;
        let kind = binding.kind().into();
        let generation = binding.generation();
        let mut children = Vec::new();
        let source = self.counter_exists(namespace, owner)?;
        match kind {
            Kind::Queue => {
                self.admin_queue(namespace, owner)
                    .map_err(catalog_error)?
                    .ok_or(BrokerError::EntityMetadataCorrupt)?;
            }
            Kind::Subscription => {
                let (topic, name) = parent_and_name(owner)?;
                self.admin_subscription(namespace, &topic, &name)
                    .map_err(catalog_error)?
                    .ok_or(BrokerError::EntityMetadataCorrupt)?;
                batch.push_delete(keys::topic_subscription(namespace, &topic, &name));
            }
            Kind::Topic => {
                self.admin_topic(namespace, owner)
                    .map_err(catalog_error)?
                    .ok_or(BrokerError::EntityMetadataCorrupt)?;
                if let Some(key) = self
                    .store
                    .scan_keys(&keys::child_retirement_prefix(namespace, owner), 1)?
                    .into_iter()
                    .next()
                {
                    let (child_namespace, entity) = keys::retirement_key_parts(&key)
                        .ok_or(BrokerError::EntityMetadataCorrupt)?;
                    if &child_namespace != namespace
                        || !owner_kind_matches(&entity, Kind::Subscription)
                    {
                        return Err(BrokerError::EntityMetadataCorrupt);
                    }
                    return Ok(CommandOutcome::EntityRetirementWaitingForSubscription { entity });
                }
                let members = self.store.scan_keys(
                    &keys::topic_subscription_prefix(namespace, owner),
                    MAX_TOPIC_SUBSCRIPTIONS + 1,
                )?;
                if members.len() > MAX_TOPIC_SUBSCRIPTIONS {
                    return Err(BrokerError::TopicTopologyCorrupt);
                }
                for key in members {
                    let (member_namespace, topic, name) = keys::catalog_subscription_parts(&key)
                        .ok_or(BrokerError::TopicTopologyCorrupt)?;
                    if &member_namespace != namespace || &topic != owner {
                        return Err(BrokerError::TopicTopologyCorrupt);
                    }
                    self.admin_subscription(namespace, owner, &name)
                        .map_err(catalog_error)?
                        .ok_or(BrokerError::TopicTopologyCorrupt)?;
                    let child = owner.subscription(&name)?;
                    let head = self
                        .owner_head(namespace, &child)?
                        .ok_or(BrokerError::EntityMetadataCorrupt)?;
                    self.hide_owner(
                        namespace,
                        &child,
                        Kind::Subscription,
                        head.generation,
                        source,
                        batch,
                    )?;
                    batch.push_delete(key);
                    children.push(Child {
                        name,
                        generation: head.generation,
                    });
                }
            }
        }
        let source = if kind == Kind::Subscription {
            let (topic, _) = parent_and_name(owner)?;
            self.counter_exists(namespace, &topic)?
        } else {
            source
        };
        self.hide_owner(namespace, owner, kind, generation, source, batch)?;
        let raw = codec::encode(&Job {
            generation,
            next_owner: 0,
            children,
        })?;
        if raw.len() > MAX_JOB_BYTES {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        batch.push_put(keys::entity_retirement(namespace, owner), raw);
        Ok(CommandOutcome::EntityRetirementStarted { generation })
    }

    fn hide_owner(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        kind: Kind,
        generation: u64,
        source_counter: bool,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        if self
            .store
            .get(&keys::entity_retirement(namespace, owner))?
            .is_some()
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        self.check_frontiers(namespace, owner, source_counter)?;
        if kind == Kind::Topic {
            batch.push_delete(keys::topic_config(namespace, owner));
        } else {
            let shadow = owner.dead_letter_queue()?;
            self.check_frontiers(namespace, &shadow, source_counter)?;
            batch.push_delete(keys::queue_config(namespace, owner));
            batch.push_delete(keys::queue_config(namespace, &shadow));
        }
        batch.push_put(
            keys::entity_metadata(namespace, owner),
            codec::encode(&Record {
                generation,
                kind,
                retired: true,
            })?,
        );
        Ok(())
    }

    pub(super) fn continue_retirement(
        &self,
        command: &Command,
        generation: u64,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let namespace = &command.namespace;
        let owner = &command.entity;
        let Some((mut job, kind)) = self.retirement_job(namespace, owner)? else {
            self.prove_no_lost_job(namespace, owner, generation)?;
            return Err(BrokerError::StaleEntityBinding);
        };
        if generation != job.generation {
            return Err(BrokerError::StaleEntityBinding);
        }
        let mut deleted = 0;
        let previous = job.next_owner;
        let owner_count = job.children.len() + 1;
        for index in (previous as usize..owner_count).take(MAX_OWNERS_PER_PAGE) {
            let exhausted = if index == 0 {
                self.purge_owner(namespace, owner, kind, batch, &mut deleted)?
            } else {
                let child = &job.children[index - 1];
                let path = owner.subscription(&child.name)?;
                let head = self.hidden_head(namespace, &path, child.generation)?;
                if head.kind != Kind::Subscription
                    || self
                        .store
                        .get(&keys::entity_retirement(namespace, &path))?
                        .is_some()
                {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
                self.purge_owner(namespace, &path, Kind::Subscription, batch, &mut deleted)?
            };
            if !exhausted {
                break;
            }
            job.next_owner += 1;
        }
        let complete = job.next_owner as usize == owner_count;
        if complete {
            batch.push_delete(keys::entity_retirement(namespace, owner));
        } else if job.next_owner != previous {
            batch.push_put(
                keys::entity_retirement(namespace, owner),
                codec::encode(&job)?,
            );
        }
        Ok(CommandOutcome::EntityRetirementProgress { deleted, complete })
    }

    fn prove_no_lost_job(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        generation: u64,
    ) -> Result<(), BrokerError> {
        let Some(head) = self.owner_head(namespace, owner)? else {
            return Ok(());
        };
        if !head.retired || head.generation != generation {
            return Ok(());
        }
        if self.parent_owns_retirement(namespace, owner, head)? {
            return Ok(());
        }
        self.require_retirement_empty(namespace, owner, head.kind)
    }

    fn parent_owns_retirement(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        head: Record,
    ) -> Result<bool, BrokerError> {
        if head.kind != Kind::Subscription {
            return Ok(false);
        }
        let (topic, name) = parent_and_name(owner)?;
        let Some((job, Kind::Topic)) = self.retirement_job(namespace, &topic)? else {
            return Ok(false);
        };
        Ok(job
            .children
            .binary_search_by(|child| child.name.cmp(&name))
            .is_ok_and(|index| job.children[index].generation == head.generation))
    }

    fn retirement_job(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<Option<(Job, Kind)>, BrokerError> {
        let Some(raw) = self.store.get(&keys::entity_retirement(namespace, owner))? else {
            return Ok(None);
        };
        if raw.len() > MAX_JOB_BYTES {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        let job: Job = codec::decode(&raw).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        let head = self.hidden_head(namespace, owner, job.generation)?;
        if job.children.len() > MAX_TOPIC_SUBSCRIPTIONS
            || job.next_owner as usize > job.children.len()
            || (head.kind != Kind::Topic && !job.children.is_empty())
            || job.children.iter().any(|child| child.generation == 0)
            || job
                .children
                .windows(2)
                .any(|pair| pair[0].name >= pair[1].name)
            || codec::encode(&job)? != raw
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        Ok(Some((job, head.kind)))
    }

    fn hidden_head(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        generation: u64,
    ) -> Result<Record, BrokerError> {
        let head = self
            .owner_head(namespace, owner)?
            .ok_or(BrokerError::EntityMetadataCorrupt)?;
        if !head.retired || head.generation != generation || !owner_kind_matches(owner, head.kind) {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        self.admin_absent(namespace, owner).map_err(catalog_error)?;
        if head.kind == Kind::Subscription {
            let (topic, name) = parent_and_name(owner)?;
            if self
                .store
                .get(&keys::topic_subscription(namespace, &topic, &name))?
                .is_some()
            {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
        }
        Ok(head)
    }

    fn purge_owner(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        kind: Kind,
        batch: &mut WriteBatch,
        deleted: &mut u32,
    ) -> Result<bool, BrokerError> {
        let mut staged_indexes = BTreeSet::new();
        for prefix in cleanup_prefixes(namespace, owner, kind)? {
            let budget = (MAX_RETIREMENT_KEYS - *deleted) as usize;
            // Indexes already staged with their primaries still appear in
            // the store's pre-commit scan. They do not consume the budget twice.
            for key in self
                .store
                .scan_keys(&prefix, budget + staged_indexes.len())?
            {
                if key.len() > MAX_CLEANUP_KEY_BYTES {
                    return Err(BrokerError::MalformedIndexKey);
                }
                if staged_indexes.remove(&key) {
                    continue;
                }
                if let Some(accounting) = &self.topic_accounting {
                    let indexes =
                        accounting
                            .retirement_indexes(&self.store, &key)
                            .map_err(|error| match error {
                                crate::topic_accounting::TopicLedgerError::Storage(error) => error,
                                error => storage::StorageError::CorruptMetadata {
                                    detail: error.to_string(),
                                },
                            })?;
                    let remaining = (MAX_RETIREMENT_KEYS - *deleted) as usize;
                    if 1 + indexes.len() > remaining {
                        return Ok(false);
                    }
                    for index in indexes {
                        batch.push_delete(index.clone());
                        staged_indexes.insert(index);
                        *deleted += 1;
                    }
                }
                batch.push_delete(key);
                *deleted += 1;
                if *deleted == MAX_RETIREMENT_KEYS {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    pub(super) fn require_retirement_empty(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        previous_kind: Kind,
    ) -> Result<(), BrokerError> {
        self.admin_absent(namespace, owner).map_err(catalog_error)?;
        for prefix in cleanup_prefixes(namespace, owner, previous_kind)? {
            if !self.store.scan_keys(&prefix, 1)?.is_empty() {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
        }
        if previous_kind == Kind::Topic {
            for prefix in keys::retired_topic_child_data(namespace, owner) {
                if !self.store.scan_keys(&prefix, 1)?.is_empty() {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
            }
        }
        self.counter_exists(namespace, owner)?;
        self.counter_exists(namespace, &owner.dead_letter_queue()?)?;
        Ok(())
    }

    fn check_frontiers(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        source: bool,
    ) -> Result<(), BrokerError> {
        let local = self.counter_exists(namespace, entity)?;
        for prefix in keys::retirement_runtime(namespace, entity) {
            if keys::missing_retirement_frontier(&prefix, source, local)
                && !self.store.scan_keys(&prefix, 1)?.is_empty()
            {
                return Err(BrokerError::EntityMetadataCorrupt);
            }
        }
        Ok(())
    }

    fn counter_exists(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> Result<bool, BrokerError> {
        let Some(raw) = self.store.get(&keys::queue_counters(namespace, entity))? else {
            return Ok(false);
        };
        let counters: QueueCounters =
            codec::decode(&raw).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        if counters.next_sequence == 0
            || counters.next_lock_token == 0
            || codec::encode(&counters)? != raw
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        Ok(true)
    }
}

fn cleanup_prefixes(
    namespace: &NamespaceName,
    owner: &EntityPath,
    kind: Kind,
) -> Result<Vec<Vec<u8>>, BrokerError> {
    let mut prefixes: Vec<_> = keys::retirement_runtime(namespace, owner).collect();
    if kind != Kind::Topic {
        prefixes.extend(keys::retirement_runtime(
            namespace,
            &owner.dead_letter_queue()?,
        ));
    }
    if kind == Kind::Subscription {
        prefixes.push(keys::subscription_rule_prefix(namespace, owner));
    }
    Ok(prefixes)
}

fn parent_and_name(path: &EntityPath) -> Result<(EntityPath, SubscriptionName), BrokerError> {
    let (parent, name) = path
        .as_str()
        .split_once(SUBSCRIPTION_PATH_SEGMENT)
        .ok_or(BrokerError::EntityMetadataCorrupt)?;
    Ok((EntityPath::new(parent)?, SubscriptionName::new(name)?))
}

fn catalog_error(error: AdminCatalogError) -> BrokerError {
    match error {
        AdminCatalogError::Storage(error) => error.into(),
        _ => BrokerError::EntityMetadataCorrupt,
    }
}
