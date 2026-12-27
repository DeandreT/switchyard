//! Nonpublishing preparation over a closed namespace catalog. The complete-image
//! owner must supply the entire ordered F1 family from that same image, and is
//! solely responsible for proving genesis before supplying an empty family.

use super::*;
use crate::index_encoding::namespace::{
    NamespaceCatalog,
    commands::{QueueEffect, prepare_indexed},
};

struct Prepared {
    outcome: IndexedApplyOutcome,
    effect: Option<QueueEffect>,
    checkpoint: StagedCheckpoint,
}

/// None is an exact latest retry. No domain projection exists on that path.
fn prepare(
    catalog: &NamespaceCatalog,
    ownership: &[(storage::Key, storage::Value)],
    index: u64,
    proposal: &DurableProposal,
) -> Result<Option<Prepared>, IndexedApplyError> {
    let previous = if ownership.is_empty() {
        None
    } else {
        let (version, bytes) = ownership_pair(ownership)?;
        if version != VERSION {
            return Err(corrupt(
                "protected queues require ordinary indexed ownership",
            ));
        }
        Some(decode_checkpoint(bytes)?)
    };
    let proposal_hash = proposal_digest(proposal)?;
    if check_next_index(previous, index, proposal_hash)?.is_some() {
        return Ok(None);
    }

    let (outcome, effect) = prepare_indexed(catalog, proposal)?;
    Ok(Some(Prepared {
        outcome,
        effect,
        checkpoint: StagedCheckpoint::new(
            Checkpoint {
                index,
                proposal_hash,
            },
            previous,
            VERSION,
        ),
    }))
}

#[cfg(test)]
mod tests;
