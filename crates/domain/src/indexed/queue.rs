//! Nonpublishing preparation over a closed namespace catalog. The complete-image
//! owner must supply the entire ordered F1 family from that same image, and is
//! solely responsible for proving genesis before supplying an empty family.

use super::*;
#[cfg(feature = "namespace-queue-commands-fixture")]
use crate::index_encoding::namespace::NamespaceCatalog;
use crate::index_encoding::namespace::commands::{QueueEffect, Source, prepare_indexed, supported};

#[cfg(feature = "namespace-voter-decisions-fixture")]
pub mod voter;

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

struct Prepared {
    outcome: IndexedApplyOutcome,
    effect: Option<QueueEffect>,
    checkpoint: StagedCheckpoint,
}

#[cfg(feature = "namespace-queue-commands-fixture")]
#[cfg_attr(not(test), allow(dead_code))]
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
    decide_queue(Source::Standalone(catalog), previous, index, proposal)
}

/// None is an exact latest retry. No domain projection exists on that path.
fn decide_queue(
    catalog: Source<'_>,
    previous: Option<Checkpoint>,
    index: u64,
    proposal: &DurableProposal,
) -> Result<Option<Prepared>, IndexedApplyError> {
    let namespace = match &catalog {
        #[cfg(feature = "namespace-queue-commands-fixture")]
        Source::Standalone(c) => c
            .writable_namespace()
            .map_err(|_| IndexedApplyError::Unusable)?,
        #[cfg(feature = "namespace-voter-decisions-fixture")]
        Source::Voter(c) => c.namespace(),
    };
    classify(namespace, proposal)?;
    let proposal_hash = proposal_digest(proposal)?;
    if check_next_index(previous, index, proposal_hash)?.is_some() {
        return Ok(None);
    }

    let (outcome, effect) = prepare_indexed(&catalog, proposal)?;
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

#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
mod tests;
