//! Check the ordinary prepared batch against the same immutable store that
//! produced it. No batch, write handle or second source of queue facts escapes.

use storage::{StateStore, WriteBatch};

use super::{Change, Effect, head, supported};
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposal, EntityBindingKind,
    IndexedApplyError, IndexedApplyOutcome, StateMachine, codec, indexed, keys,
    machine::decode_catalog_owner,
};

impl<S: StateStore> StateMachine<S> {
    #[cfg(feature = "namespace-queue-commands-fixture")]
    pub(super) fn evaluate_standalone_queue(
        &self,
        command: &Command,
    ) -> Result<(CommandOutcome, Option<Effect>), BrokerError> {
        let (outcome, batch) = self
            .prepare(command)
            .map_err(|failure| failure.into_broker())?;
        let effect = self.checked_queue_effect(command, &outcome, batch)?;
        Ok((outcome, effect))
    }

    pub(super) fn evaluate_indexed_queue(
        &self,
        proposal: &DurableProposal,
    ) -> Result<(IndexedApplyOutcome, Option<Effect>), IndexedApplyError> {
        let command = proposal.command();
        let (outcome, batch) =
            indexed::decide(&command.kind, indexed::prepare_durable(self, proposal))?;
        // Only ordinary preparation can produce a deterministic refusal.
        let effect = match &outcome {
            IndexedApplyOutcome::Applied(result) => self
                .checked_queue_effect(command, result, batch)
                .map_err(IndexedApplyError::Domain)?,
            IndexedApplyOutcome::Refused(_) => None,
            IndexedApplyOutcome::AlreadyApplied => unreachable!("retry precedes preparation"),
        };
        if let Some(Effect {
            change: Change::Create { parent, .. } | Change::Update { parent, .. },
            ..
        }) = &effect
            && (!supported(parent) || parent.validate().is_err())
        {
            return Err(IndexedApplyError::Corrupt {
                detail: "unsupported resulting queue profile",
            });
        }
        Ok((outcome, effect))
    }

    fn checked_queue_effect(
        &self,
        command: &Command,
        outcome: &CommandOutcome,
        batch: WriteBatch,
    ) -> Result<Option<Effect>, BrokerError> {
        let ns = &command.namespace;
        let owner = &command.entity;
        let parent_key = keys::queue_config(ns, owner);
        let head_key = keys::entity_metadata(ns, owner);
        let mut expected = WriteBatch::default();
        let (generation, parent, prior_shadow) = match (&command.kind, outcome) {
            (CommandKind::CreateQueue { config }, CommandOutcome::QueueCreated) => {
                if self.store().get(&parent_key)?.is_some() {
                    return Err(BrokerError::EntityMetadataCorrupt);
                }
                expected.push_put(head_key, head(1)?);
                (1, *config, None)
            }
            (CommandKind::UpdateQueue { update }, CommandOutcome::QueueUpdated) => {
                let raw = self
                    .store()
                    .get(&parent_key)?
                    .ok_or(BrokerError::EntityMetadataCorrupt)?;
                let prior =
                    codec::queue::decode(&raw).map_err(|_| BrokerError::EntityMetadataCorrupt)?;
                // Use the same patch rules to distinguish a true no-op from
                // a missing put or a well-formed but unrelated replacement.
                let parent = update
                    .apply(prior)
                    .map_err(|_| BrokerError::EntityMetadataCorrupt)?;
                if parent == prior {
                    return if batch.is_empty() {
                        Ok(None)
                    } else {
                        Err(BrokerError::EntityMetadataCorrupt)
                    };
                }
                let raw = self
                    .store()
                    .get(&head_key)?
                    .ok_or(BrokerError::EntityMetadataCorrupt)?;
                let generation = decode_catalog_owner(&raw, EntityBindingKind::Queue)?;
                (generation, parent, Some(prior.dead_letter_shadow()))
            }
            _ => return Err(BrokerError::EntityMetadataCorrupt),
        };
        expected.push_put(parent_key, codec::queue::encode(&parent)?);
        let shadow = parent.dead_letter_shadow();
        let changed_shadow = (prior_shadow != Some(shadow)).then_some(shadow);
        if let Some(changed) = changed_shadow {
            expected.push_put(
                keys::queue_config(ns, &owner.dead_letter_queue()?),
                codec::queue::encode(&changed)?,
            );
        }
        expected.push_put(keys::clock(), codec::encode(&command.issued_at)?);
        if batch != expected {
            return Err(BrokerError::EntityMetadataCorrupt);
        }
        let change = match prior_shadow {
            None => Change::Create { parent, shadow },
            Some(_) => Change::Update {
                parent,
                changed_shadow,
            },
        };
        Ok(Some(Effect {
            owner: owner.clone(),
            generation,
            change,
            clock: command.issued_at,
        }))
    }
}

#[cfg(test)]
mod tests;
