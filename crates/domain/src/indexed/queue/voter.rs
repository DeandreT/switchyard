//! Nonpublishing parity only. Neither a catalog nor a supplied predecessor
//! proves genesis. A complete reader must authenticate F1 and controls in
//! the same image and prove genesis before accepting absent ownership.

pub use super::classify;
use super::{Source, VERSION, corrupt, decide_queue, decode_checkpoint, decode_owner};
use crate::{
    DurableProposal, EntityPath, IndexedApplyError, IndexedApplyOutcome, QueueConfig, Timestamp,
};
use storage::encryption::catalog::voter::Catalog;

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

/// `Ok(None)` is an exact retry and stages nothing. The two named values
/// carry only V1 framing; there is no key selection or store access.
pub fn prepare(
    catalog: &Catalog,
    predecessor: Option<Predecessor<'_>>,
    index: u64,
    proposal: &DurableProposal,
) -> Result<Option<Decision>, IndexedApplyError> {
    let previous = if let Some(pair) = predecessor {
        if decode_owner(pair.owner)? != VERSION {
            return Err(corrupt(
                "protected queues require ordinary indexed ownership",
            ));
        }
        Some(decode_checkpoint(pair.checkpoint)?)
    } else {
        None
    };
    let Some(stage) = decide_queue(Source::Voter(catalog), previous, index, proposal)? else {
        return Ok(None);
    };
    let effect = if let Some(e) = stage.effect {
        let change = match proposal.command().kind {
            crate::CommandKind::CreateQueue { .. } => Change::Create {
                parent: e.parent,
                shadow: e.shadow.ok_or_else(|| corrupt("missing created shadow"))?,
            },
            crate::CommandKind::UpdateQueue { .. } => Change::Update {
                parent: e.parent,
                changed_shadow: e.shadow,
            },
            _ => return Err(corrupt("unexpected queue effect")),
        };
        Some(Effect {
            owner: e.owner,
            generation: e.generation,
            change,
            clock: e.clock,
        })
    } else {
        None
    };
    Ok(Some(Decision {
        outcome: stage.outcome,
        first_owner: stage.checkpoint.owner.map(|(_, bytes)| bytes),
        checkpoint: stage.checkpoint.checkpoint.1,
        effect,
    }))
}
