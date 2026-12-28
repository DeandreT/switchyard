//! Nonpublishing parity only. Neither a catalog nor a supplied predecessor
//! proves genesis. A complete reader must authenticate F1 and controls in
//! the same image and prove genesis before accepting absent ownership.

use super::selection::Source;
pub use crate::indexed::queue::{Change, Decision, Effect, Predecessor, classify};
use crate::{DurableProposal, IndexedApplyError};
use storage::encryption::catalog::voter::Catalog;

/// `Ok(None)` is an exact retry and stages nothing. The two named values
/// carry only V1 framing; there is no key selection or store access.
pub fn prepare(
    catalog: &Catalog,
    predecessor: Option<Predecessor<'_>>,
    index: u64,
    proposal: &DurableProposal,
) -> Result<Option<Decision>, IndexedApplyError> {
    Source::Voter(catalog).prepare(predecessor, index, proposal)
}
