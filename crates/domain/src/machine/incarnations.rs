//! Creation-time owner identity and retained endpoint authority.

use serde::{Deserialize, Serialize};
use storage::{StateStore, WriteBatch};

use crate::{
    BoundCommand, BrokerError, Command, CommandOutcome, DEAD_LETTER_QUEUE_SUFFIX, EntityBinding,
    EntityBindingKind, EntityPath, NamespaceName, SubscriptionName, codec,
    identifier::SUBSCRIPTION_PATH_SEGMENT, keys,
};

use super::{PreparationFailure, StateMachine};

const MAX_HEAD_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Kind {
    Queue,
    Topic,
    Subscription,
}

impl From<Kind> for EntityBindingKind {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Queue => Self::Queue,
            Kind::Topic => Self::Topic,
            Kind::Subscription => Self::Subscription,
        }
    }
}

impl From<EntityBindingKind> for Kind {
    fn from(kind: EntityBindingKind) -> Self {
        match kind {
            EntityBindingKind::Queue => Self::Queue,
            EntityBindingKind::Topic => Self::Topic,
            EntityBindingKind::Subscription => Self::Subscription,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Record {
    pub(super) generation: u64,
    pub(super) kind: Kind,
    pub(super) retired: bool,
}

fn decode_head(raw: &[u8]) -> Result<Record, BrokerError> {
    if raw.len() > MAX_HEAD_BYTES {
        return Err(BrokerError::EntityMetadataCorrupt);
    }
    let record: Record = codec::decode(raw).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
    if record.generation == 0
        || codec::encode(&record).map_err(|_| BrokerError::EntityMetadataCorrupt)? != raw
    {
        return Err(BrokerError::EntityMetadataCorrupt);
    }
    Ok(record)
}

fn decode_live(raw: &[u8], expected: Kind) -> Result<Record, BrokerError> {
    let record = decode_head(raw)?;
    if record.kind != expected || record.retired {
        return Err(BrokerError::EntityMetadataCorrupt);
    }
    Ok(record)
}

pub(crate) fn decode_catalog_head(
    raw: &[u8],
) -> Result<(EntityBindingKind, u64, bool), BrokerError> {
    let record = decode_head(raw)?;
    Ok((record.kind.into(), record.generation, record.retired))
}

pub(crate) fn decode_catalog_owner(
    raw: &[u8],
    expected: EntityBindingKind,
) -> Result<u64, BrokerError> {
    decode_live(raw, expected.into()).map(|record| record.generation)
}

pub(super) fn primary_path(value: &str) -> Option<EntityPath> {
    let path = EntityPath::new(value).ok()?;
    (!path.is_dead_letter_queue() && !path.is_subscription() && !path.is_management())
        .then_some(path)
}

pub(super) fn queue_owner(entity: &EntityPath) -> Result<(EntityPath, Kind, bool), BrokerError> {
    let (value, is_shadow) = entity
        .as_str()
        .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
        .map_or((entity.as_str(), false), |owner| (owner, true));
    let (owner, kind) = if let Some((topic, name)) = value.split_once(SUBSCRIPTION_PATH_SEGMENT) {
        let topic = primary_path(topic).ok_or(BrokerError::EntityMetadataCorrupt)?;
        let name = SubscriptionName::new(name).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        let owner = topic
            .subscription(&name)
            .map_err(|_| BrokerError::EntityMetadataCorrupt)?;
        if owner.as_str() != value {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        (owner, Kind::Subscription)
    } else {
        (
            primary_path(value).ok_or(BrokerError::EntityMetadataCorrupt)?,
            Kind::Queue,
        )
    };
    Ok((owner, kind, is_shadow))
}

pub(super) fn owner_kind_matches(path: &EntityPath, kind: Kind) -> bool {
    queue_owner(path).is_ok_and(|(owner, queue_kind, shadow)| {
        !shadow
            && owner == *path
            && (kind == queue_kind || (kind == Kind::Topic && queue_kind == Kind::Queue))
    })
}

impl<S: StateStore> StateMachine<S> {
    pub(super) fn stage_new_owner(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        kind: Kind,
        batch: &mut WriteBatch,
    ) -> Result<(), BrokerError> {
        let key = keys::entity_metadata(namespace, owner);
        self.require_no_shadow_head(namespace, owner)?;
        if self
            .store()
            .get(&keys::entity_retirement(namespace, owner))?
            .is_some()
        {
            return Err(BrokerError::EntityAlreadyExists);
        }
        let generation = match self.owner_head(namespace, owner)? {
            None => 1,
            Some(record) if record.retired => {
                if !owner_kind_matches(owner, record.kind) {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
                self.require_retirement_empty(namespace, owner, record.kind)?;
                // An exhausted generation permanently reserves this name.
                record
                    .generation
                    .checked_add(1)
                    .ok_or(BrokerError::EntityAlreadyExists)?
            }
            Some(_) => return Err(BrokerError::EntityMetadataCorrupt),
        };
        batch.push_put(
            key,
            codec::encode(&Record {
                generation,
                kind,
                retired: false,
            })?,
        );
        Ok(())
    }

    pub(super) fn require_live_owner(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        kind: Kind,
    ) -> Result<(), BrokerError> {
        self.live_owner_generation(namespace, owner, kind)
            .map(|_| ())
    }

    fn live_owner_generation(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        kind: Kind,
    ) -> Result<u64, BrokerError> {
        let raw = self
            .store()
            .get(&keys::entity_metadata(namespace, owner))?
            .ok_or(BrokerError::EntityMetadataCorrupt)?;
        let record = decode_live(&raw, kind)?;
        self.require_no_shadow_head(namespace, owner)?;
        Ok(record.generation)
    }

    pub(super) fn owner_head(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<Option<Record>, BrokerError> {
        self.store()
            .get(&keys::entity_metadata(namespace, owner))?
            .as_deref()
            .map(decode_head)
            .transpose()
    }

    fn require_no_shadow_head(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<(), BrokerError> {
        if self
            .store()
            .get(&keys::entity_metadata(
                namespace,
                &owner.dead_letter_queue()?,
            ))?
            .is_some()
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        Ok(())
    }

    pub(super) fn fence_retired_target(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<(), BrokerError> {
        if let Ok((owner, _, _)) = queue_owner(target)
            && let Some(record) = self.owner_head(namespace, &owner)?
            && record.retired
        {
            return Err(match record.kind {
                Kind::Queue => BrokerError::QueueNotFound,
                Kind::Topic => BrokerError::TopicNotFound,
                Kind::Subscription => BrokerError::SubscriptionNotFound,
            });
        }
        Ok(())
    }

    pub(super) fn require_queue_owner(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> Result<(), BrokerError> {
        let (owner, kind, is_shadow) = queue_owner(entity)?;
        let shadow = owner.dead_letter_queue()?;
        if (is_shadow && self.raw_queue_config(namespace, &owner)?.is_none())
            || self
                .store()
                .get(&keys::topic_config(namespace, &owner))?
                .is_some()
            || self
                .store()
                .get(&keys::topic_config(namespace, &shadow))?
                .is_some()
        {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        self.require_live_owner(namespace, &owner, kind)
    }

    /// Captures a live target without observing or advancing the applied clock.
    /// Profile health follows the existing catalog getters, not a global scan.
    pub fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, BrokerError> {
        let (owner, kind) = if primary_path(target.as_str()).is_some()
            && self.topic_config(namespace, target)?.is_some()
        {
            (target.clone(), Kind::Topic)
        } else {
            let (owner, kind, _) = queue_owner(target)?;
            if self.queue_config(namespace, target)?.is_none() {
                return Err(BrokerError::EntityNotFound);
            }
            (owner, kind)
        };
        let generation = self.live_owner_generation(namespace, &owner, kind)?;
        Ok(EntityBinding::new(
            namespace.clone(),
            target.clone(),
            owner,
            kind.into(),
            generation,
        ))
    }

    /// Rechecks retained authority before an ordinary command can read Clock.
    pub fn validate_binding(&self, binding: &EntityBinding) -> Result<(), BrokerError> {
        self.validate_binding_for(binding, BrokerError::StaleEntityBinding)
    }

    fn validate_binding_for(
        &self,
        binding: &EntityBinding,
        missing_profile: BrokerError,
    ) -> Result<(), BrokerError> {
        let namespace = binding.namespace();
        let owner = binding.owner();
        let record = self
            .owner_head(namespace, owner)?
            .ok_or(BrokerError::EntityMetadataCorrupt)?;
        self.require_no_shadow_head(namespace, owner)?;
        if record.retired {
            for key in [
                keys::queue_config(namespace, owner),
                keys::topic_config(namespace, owner),
            ] {
                if self.store().get(&key)?.is_some() {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
            }
            return Err(BrokerError::StaleEntityBinding);
        }
        if record.generation != binding.generation() {
            return Err(BrokerError::StaleEntityBinding);
        }
        if record.kind != binding.kind().into() {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        let present = match binding.kind() {
            EntityBindingKind::Topic => self
                .topic_config(binding.namespace(), binding.target())?
                .is_some(),
            EntityBindingKind::Queue | EntityBindingKind::Subscription => self
                .queue_config(binding.namespace(), binding.target())?
                .is_some(),
        };
        if !present {
            return Err(missing_profile);
        }
        Ok(())
    }

    /// Applies only to the exact namespace and physical target originally bound.
    pub fn apply_bound(&self, envelope: &BoundCommand) -> Result<CommandOutcome, BrokerError> {
        let (outcome, batch) = self
            .prepare_bound(envelope.command(), envelope.binding())
            .map_err(PreparationFailure::into_broker)?;
        if !batch.is_empty() {
            self.store().apply(batch)?;
        }
        Ok(outcome)
    }

    pub(crate) fn prepare_bound(
        &self,
        command: &Command,
        binding: &EntityBinding,
    ) -> Result<(CommandOutcome, WriteBatch), PreparationFailure> {
        if &command.namespace != binding.namespace() || &command.entity != binding.target() {
            return Err(BrokerError::InvalidEntityBinding.into());
        }
        match command.kind {
            crate::CommandKind::BeginEntityRetirement if binding.target() != binding.owner() => {
                return Err(BrokerError::InvalidEntityBinding.into());
            }
            crate::CommandKind::ContinueEntityRetirement { .. } => {
                return Err(BrokerError::InvalidEntityBinding.into());
            }
            crate::CommandKind::ReceiveUnderSessionLock { .. }
                if binding.target() != binding.owner()
                    || binding.kind() == EntityBindingKind::Topic =>
            {
                return Err(BrokerError::InvalidEntityBinding.into());
            }
            _ => {}
        }
        crate::capacity_fence::check_bound_profile(
            self.store(),
            &command.namespace,
            &command.entity,
        )?;
        if matches!(command.kind, crate::CommandKind::BeginEntityRetirement) {
            // A matching live head with no exact profile is a broken catalog,
            // not an expected stale start that indexed apply can checkpoint.
            self.validate_binding_for(binding, BrokerError::EntityMetadataCorrupt)?;
        } else {
            self.validate_binding(binding)?;
        }
        crate::capacity_fence::check_command(self.store(), &command.namespace, &command.entity)?;
        self.prepare_command(command, Some(binding))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_head_requires_canonical_nonzero_generation_and_matching_kind() {
        for generation in [1, u64::MAX] {
            for kind in [Kind::Queue, Kind::Topic, Kind::Subscription] {
                let record = Record {
                    generation,
                    kind,
                    retired: false,
                };
                let raw = codec::encode(&record).expect("head");
                assert!(raw.len() <= MAX_HEAD_BYTES);
                assert_eq!(decode_live(&raw, kind), Ok(record));
                for wrong in [Kind::Queue, Kind::Topic, Kind::Subscription] {
                    if wrong != kind {
                        assert_eq!(
                            decode_live(&raw, wrong),
                            Err(BrokerError::EntityMetadataCorrupt)
                        );
                    }
                }
                let mut trailing = raw;
                trailing.push(0);
                assert_eq!(
                    decode_live(&trailing, kind),
                    Err(BrokerError::EntityMetadataCorrupt)
                );
            }
        }
        for record in [
            Record {
                generation: 0,
                kind: Kind::Queue,
                retired: false,
            },
            Record {
                generation: 1,
                kind: Kind::Queue,
                retired: true,
            },
        ] {
            assert_eq!(
                decode_live(&codec::encode(&record).expect("head"), Kind::Queue),
                Err(BrokerError::EntityMetadataCorrupt)
            );
        }
        for raw in [
            vec![],
            vec![1, 1, 3, 0],
            vec![1, 0x81, 0, 0, 0],
            vec![0; MAX_HEAD_BYTES + 1],
        ] {
            assert_eq!(
                decode_live(&raw, Kind::Queue),
                Err(BrokerError::EntityMetadataCorrupt)
            );
        }
    }

    #[test]
    fn queue_owner_rejects_nested_reserved_paths_but_preserves_maximum_components() {
        for value in [
            "q/$deadletterqueue/$deadletterqueue",
            "t/subscriptions",
            "t/subscriptions/s/subscriptions/x",
            "t/$management/subscriptions/s",
            "t/subscriptions/",
            "t/subscriptions/s/$management",
        ] {
            let entity = EntityPath::from_internal(value).expect("typed short path");
            assert_eq!(
                queue_owner(&entity),
                Err(BrokerError::EntityMetadataCorrupt)
            );
        }
        let topic = EntityPath::new("t".repeat(crate::MAX_ENTITY_PATH_BYTES)).expect("topic");
        let child = topic
            .subscription(
                &SubscriptionName::new("s".repeat(crate::MAX_SUBSCRIPTION_NAME_CHARACTERS))
                    .expect("name"),
            )
            .expect("child");
        for (owner, kind) in [(topic, Kind::Queue), (child, Kind::Subscription)] {
            assert_eq!(queue_owner(&owner), Ok((owner.clone(), kind, false)));
            assert_eq!(
                queue_owner(&owner.dead_letter_queue().expect("shadow")),
                Ok((owner, kind, true))
            );
        }
    }
}
