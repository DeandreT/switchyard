//! Nonpublishing preparation for one retained original. The complete-image
//! owner alone can prove genesis before supplying absent ownership.

use super::*;
use crate::{EntityPath, QueueConfig};

mod evaluation;
mod projection;
pub(crate) use projection::Selected;
#[cfg(feature = "namespace-queue-commands-fixture")]
pub(crate) use projection::prepare_standalone;

fn supported(config: &QueueConfig) -> bool {
    !config.requires_session && !config.requires_duplicate_detection && !config.capacity.is_finite()
}

fn head(generation: u64) -> Result<storage::Value, BrokerError> {
    Ok(codec::encode(&domain_scalars::head::Record {
        generation,
        kind: domain_scalars::head::Kind::Queue,
        retired: false,
    })?)
}

/// Classify only the retained original. Never consult a live generation or
/// pre-judge an update patch, even one that ordinary apply will refuse.
pub fn classify(
    namespace: &NamespaceName,
    proposal: &DurableProposal,
) -> Result<(), IndexedApplyError> {
    let cmd = proposal.command();
    if &cmd.namespace != namespace || !domain_scalars::identifier::primary(&cmd.entity) {
        return Err(corrupt("foreign or reserved queue target"));
    }
    match (&cmd.kind, proposal.authority()) {
        (CommandKind::CreateQueue { config }, DurableProposalAuthority::Unbound)
            if supported(config) =>
        {
            Ok(())
        }
        (CommandKind::UpdateQueue { .. }, DurableProposalAuthority::Unbound) => Ok(()),
        (CommandKind::UpdateQueue { .. }, DurableProposalAuthority::Bound(binding))
            if binding.kind() == crate::EntityBindingKind::Queue
                && binding.owner() == &cmd.entity
                && binding.target() == &cmd.entity
                && binding.namespace() == namespace
                && binding.generation() != 0 =>
        {
            Ok(())
        }
        _ => Err(corrupt("unsupported protected queue original")),
    }
}

pub struct Predecessor<'a> {
    pub owner: &'a [u8],
    pub checkpoint: &'a [u8],
}

#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Create {
        parent: QueueConfig,
        shadow: QueueConfig,
    },
    Update {
        parent: QueueConfig,
        changed_shadow: Option<QueueConfig>,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Effect {
    pub owner: EntityPath,
    pub generation: u64,
    pub change: Change,
    pub clock: Timestamp,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Decision {
    pub outcome: IndexedApplyOutcome,
    pub first_owner: Option<Vec<u8>>,
    pub checkpoint: Vec<u8>,
    pub effect: Option<Effect>,
}

impl Predecessor<'_> {
    fn decode(self) -> Result<Checkpoint, IndexedApplyError> {
        if decode_owner(self.owner)? != VERSION {
            return Err(corrupt(
                "protected queues require ordinary indexed ownership",
            ));
        }
        decode_checkpoint(self.checkpoint)
    }
}

pub(crate) struct Checked<'a> {
    proposal: &'a DurableProposal,
    previous: Option<Checkpoint>,
    next: Checkpoint,
}

impl<'a> Checked<'a> {
    /// An exact latest retry needs no projection. Decode ownership before
    /// reporting a namespace access failure, as in ordinary preparation.
    pub(crate) fn new(
        predecessor: Option<Predecessor<'_>>,
        namespace: Result<&NamespaceName, IndexedApplyError>,
        index: u64,
        proposal: &'a DurableProposal,
    ) -> Result<Option<Self>, IndexedApplyError> {
        let previous = predecessor.map(Predecessor::decode).transpose()?;
        classify(namespace?, proposal)?;
        let proposal_hash = proposal_digest(proposal)?;
        if check_next_index(previous, index, proposal_hash)?.is_some() {
            return Ok(None);
        }
        Ok(Some(Self {
            proposal,
            previous,
            next: Checkpoint {
                index,
                proposal_hash,
            },
        }))
    }

    pub(crate) fn owner(&self) -> &EntityPath {
        &self.proposal.command().entity
    }

    // Only gate the read. Ordinary bound preparation decides the outcome.
    pub(crate) fn needs_clock(&self, current: Option<Selected>) -> bool {
        match self.proposal.authority() {
            DurableProposalAuthority::Unbound => true,
            DurableProposalAuthority::Bound(binding) => {
                current.is_some_and(|q| q.generation == binding.generation())
            }
        }
    }

    pub(crate) fn finish(
        self,
        current: Option<Selected>,
        clock: Option<Timestamp>,
    ) -> Result<Decision, IndexedApplyError> {
        let command = self.proposal.command();
        let view = projection::Projection::new(command, &command.entity, current, clock)
            .map_err(IndexedApplyError::Domain)?;
        let (outcome, effect) = StateMachine::new(view).evaluate_indexed_queue(self.proposal)?;
        let stage = StagedCheckpoint::new(self.next, self.previous, VERSION);
        Ok(Decision {
            outcome,
            first_owner: stage.owner.map(|(_, bytes)| bytes),
            checkpoint: stage.checkpoint.1,
            effect,
        })
    }
}

#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
mod tests;
