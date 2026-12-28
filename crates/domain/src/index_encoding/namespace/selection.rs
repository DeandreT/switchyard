//! Select only the checked primary from one verified image. Both optional
//! counters and their frontiers remain untouched in the reader.

#[cfg(any(test, feature = "namespace-voter-decisions-fixture"))]
use crate::{
    DurableProposal, IndexedApplyError,
    indexed::queue::{Checked, Decision, Predecessor},
};
use crate::{EntityPath, Timestamp, indexed::queue::Selected};

pub(super) enum Source<'a> {
    #[cfg(feature = "namespace-queue-commands-fixture")]
    Standalone(&'a super::NamespaceCatalog),
    #[cfg(feature = "namespace-voter-decisions-fixture")]
    Voter(&'a storage::encryption::catalog::voter::Catalog),
}

impl Source<'_> {
    #[cfg(any(test, feature = "namespace-voter-decisions-fixture"))]
    pub(super) fn prepare(
        &self,
        predecessor: Option<Predecessor<'_>>,
        index: u64,
        proposal: &DurableProposal,
    ) -> Result<Option<Decision>, IndexedApplyError> {
        let namespace = match self {
            #[cfg(feature = "namespace-queue-commands-fixture")]
            Self::Standalone(c) => c
                .writable_namespace()
                .map_err(|_| IndexedApplyError::Unusable),
            #[cfg(feature = "namespace-voter-decisions-fixture")]
            Self::Voter(c) => Ok(c.namespace()),
        };
        let Some(checked) = Checked::new(predecessor, namespace, index, proposal)? else {
            return Ok(None);
        };
        let current = self.select(checked.owner());
        let clock = checked.needs_clock(current).then(|| self.clock());
        checked.finish(current, clock).map(Some)
    }

    pub(super) fn select(&self, owner: &EntityPath) -> Option<Selected> {
        #[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
        READS.with(|counts| counts.set((counts.get().0 + 1, counts.get().1)));
        match self {
            #[cfg(feature = "namespace-queue-commands-fixture")]
            Self::Standalone(c) => c.queue(owner).map(|q| Selected {
                generation: q.generation,
                config: q.config,
            }),
            #[cfg(feature = "namespace-voter-decisions-fixture")]
            Self::Voter(c) => c.queues().get(owner).map(|q| Selected {
                generation: q.generation,
                config: q.config,
            }),
        }
    }

    pub(super) fn clock(&self) -> Timestamp {
        #[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
        READS.with(|counts| counts.set((counts.get().0, counts.get().1 + 1)));
        match self {
            #[cfg(feature = "namespace-queue-commands-fixture")]
            Self::Standalone(c) => c.clock(),
            #[cfg(feature = "namespace-voter-decisions-fixture")]
            Self::Voter(c) => c.clock(),
        }
    }
}

#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
thread_local! {
    static READS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
pub(crate) fn measured_prepare(
    catalog: &super::NamespaceCatalog,
    predecessor: Option<Predecessor<'_>>,
    index: u64,
    proposal: &DurableProposal,
) -> (Result<Option<Decision>, IndexedApplyError>, (usize, usize)) {
    READS.set((0, 0));
    let result = Source::Standalone(catalog).prepare(predecessor, index, proposal);
    (result, READS.get())
}
