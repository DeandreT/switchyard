//! Opt-in replay of original proposals through a captured committed frontier.
//!
//! Callers must exclusively serialize ALL journal, indexed ownership and domain
//! writes, including raw/cloned stores and unindexed state machines. One shared
//! store identity and `&mut self` do not provide CAS or concurrent-writer safety.
//! No journal mutation, frontier refresh, runtime activation or outcome recovery
//! is exposed here. Proposal bytes establish persistence shape, not authenticated
//! authority. A structurally valid uncommitted tail remains opaque and unapplied.

use std::sync::Arc;

use domain::{
    DurableProposal, DurableProposalError, ForwardingDeliveryProposal, ForwardingOutboxProposal,
    IndexedApplyError, IndexedApplyOutcome, IndexedWriter, ReplicatedProposal,
    TransactionPlacement, TransactionProposal,
};
use storage::{Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};
use thiserror::Error;

use crate::journal::{
    JOURNAL_VALIDATION_PAGE_ENTRIES, Journal, JournalError, MAX_JOURNAL_READ_ENTRIES,
};

/// Progress only; no previous command outcome or acknowledgement is retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplayProgress {
    pub applied_index: u64,
    pub committed_index: u64,
    pub processed: usize,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ReplayError {
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Indexed(#[from] IndexedApplyError),
    #[error("committed proposal at index {index} is invalid: {source}")]
    Proposal {
        index: u64,
        #[source]
        source: DurableProposalError,
    },
    #[error("applied index {applied} exceeds committed index {committed}")]
    AppliedAhead { applied: u64, committed: u64 },
    #[error("replay batch limit {requested} is outside 1..={maximum}")]
    InvalidBatchLimit { requested: usize, maximum: usize },
    #[error("the replay owner must be reopened after a fatal replay failure")]
    Unusable,
    #[error("replay ownership is corrupt: {detail}")]
    Corrupt { detail: &'static str },
}

/// A non-Clone replay owner over one original store moved into an internal Arc.
///
/// The committed and appended frontiers are captured at open. To observe later
/// journal commitment, drop this owner and reopen under the same external write
/// exclusivity. A fatal batch error or explicitly caught unwind retires every
/// retained API until reopen. No panic is caught or replaced here.
#[derive(Debug)]
pub struct CommittedReplay<S> {
    journal: Journal<SharedStore<S>>,
    writer: ReplayWriter<SharedStore<S>>,
    mode: ReplayMode,
    applied: u64,
    committed: u64,
    last_appended: u64,
    usable: bool,
}

impl<S: StateStore> CommittedReplay<S> {
    /// Validates the complete journal and every committed proposal without writes.
    ///
    /// Journal validation includes its structural tail; only committed payloads
    /// are proposal-decoded. All committed schemas, including already applied
    /// history, are checked before the read-free latest checkpoint identity probe.
    /// Pages are bounded to 32 entries, but total open work is linear in journal
    /// length. StateStore materializes raw values before validation, and proposal
    /// DTO/container overhead is extra; this is not a hostile-allocation bound.
    pub fn open(store: S) -> Result<Self, ReplayError> {
        Self::open_core(store, ReplayMode::Ordinary)
    }

    fn open_core(store: S, mode: ReplayMode) -> Result<Self, ReplayError> {
        let shared = SharedStore(Arc::new(store));
        let journal = Journal::open(shared.clone())?;
        let writer = match &mode {
            ReplayMode::Ordinary => ReplayWriter::Ordinary(IndexedWriter::open(shared)?),
            #[cfg(feature = "capacity-conservation-test-support")]
            ReplayMode::Conservation(genesis) => {
                if journal.snapshot_anchor()?.is_some() {
                    return Err(corrupt(
                        "capacity test replay does not support anchored journals",
                    ));
                }
                ReplayWriter::Conservation(
                    domain::capacity_conservation::CapacityIndexedHarness::open(
                        shared,
                        genesis.clone(),
                    )?,
                )
            }
        };
        let applied = writer.applied_index()?;
        let committed = journal.committed_index()?;
        let last_appended = journal.last_appended_index()?;
        if applied > committed {
            return Err(ReplayError::AppliedAhead { applied, committed });
        }
        if let Some(anchor) = journal.snapshot_anchor()?
            && applied < anchor.applied_index()
        {
            return Err(corrupt(
                "applied checkpoint regresses behind the snapshot anchor",
            ));
        }
        let latest = validate_committed(&journal, applied, committed, &mode)?;
        if applied != 0 {
            let proposal =
                latest.ok_or_else(|| corrupt("the latest applied proposal is missing"))?;
            writer.verify_latest_applied(&proposal)?;
        }
        Ok(Self {
            journal,
            writer,
            mode,
            applied,
            committed,
            last_appended,
            usable: true,
        })
    }

    pub fn applied_index(&self) -> Result<u64, ReplayError> {
        self.require_usable()?;
        Ok(self.applied)
    }

    pub fn committed_index(&self) -> Result<u64, ReplayError> {
        self.require_usable()?;
        Ok(self.committed)
    }

    pub fn last_appended_index(&self) -> Result<u64, ReplayError> {
        self.require_usable()?;
        Ok(self.last_appended)
    }

    /// Read-only indexed proposal identity from the current applied checkpoint.
    /// This is not the journal envelope checksum or a snapshot frame digest.
    pub fn latest_applied_digest(&self) -> Result<Option<[u8; 32]>, ReplayError> {
        self.require_usable()?;
        Ok(self.writer.latest_applied_digest()?)
    }

    pub(crate) fn validate_forwarding_placement(
        &self,
        placement: &TransactionPlacement,
    ) -> Result<(), ReplayError> {
        self.require_usable()?;
        match &self.writer {
            ReplayWriter::Ordinary(writer) => Ok(writer.validate_forwarding_placement(placement)?),
            #[cfg(feature = "capacity-conservation-test-support")]
            ReplayWriter::Conservation(_) => {
                Err(corrupt("forwarding outbox requires ordinary replay"))
            }
        }
    }

    /// Applies up to 64 next originals with their recorded time and authority.
    ///
    /// Invalid limits leave a usable owner unchanged; caught-up replay performs
    /// no store IO. Otherwise this owner retires before the first external read
    /// or apply and restores usability only after the whole batch succeeds.
    /// A successful prefix may persist before a later fatal failure. Reopen
    /// resolves the actual indexed checkpoint without recovering old outcomes.
    pub fn replay_batch(&mut self, limit: usize) -> Result<ReplayProgress, ReplayError> {
        self.require_usable()?;
        if limit == 0 || limit > MAX_JOURNAL_READ_ENTRIES {
            return Err(ReplayError::InvalidBatchLimit {
                requested: limit,
                maximum: MAX_JOURNAL_READ_ENTRIES,
            });
        }
        if self.applied == self.committed {
            return Ok(self.progress(0));
        }

        self.usable = false;
        let next = self
            .applied
            .checked_add(1)
            .ok_or_else(|| corrupt("the next applied index overflows"))?;
        let entries = self.journal.read_committed(next, limit)?;
        if entries.is_empty() {
            return Err(corrupt("the next committed page is empty"));
        }
        let mut processed = 0;
        for entry in entries {
            let proposal = decode_proposal(entry.index(), entry.payload(), &self.mode)?;
            match self.writer.apply(entry.index(), &proposal)? {
                IndexedApplyOutcome::Applied(_) | IndexedApplyOutcome::Refused(_) => {}
                IndexedApplyOutcome::AlreadyApplied => {
                    return Err(corrupt("a next replay index was already applied"));
                }
            }
            self.applied = entry.index();
            processed += 1;
        }
        self.usable = true;
        Ok(self.progress(processed))
    }

    fn require_usable(&self) -> Result<(), ReplayError> {
        if self.usable {
            Ok(())
        } else {
            Err(ReplayError::Unusable)
        }
    }

    fn progress(&self, processed: usize) -> ReplayProgress {
        ReplayProgress {
            applied_index: self.applied,
            committed_index: self.committed,
            processed,
        }
    }
}

fn validate_committed<S: StateStore>(
    journal: &Journal<S>,
    applied: u64,
    committed: u64,
    mode: &ReplayMode,
) -> Result<Option<ReplayOriginal>, ReplayError> {
    let mut validated = journal.removed_through()?;
    let mut latest = None;
    if let Some(anchor) = journal.snapshot_anchor()? {
        // Always decode the retained original, even after P advances beyond A.
        let original = anchor.original_proposal()?;
        if applied == anchor.applied_index() {
            latest = Some(ReplayOriginal::Ordinary(original));
        }
    }
    while validated < committed {
        let next = validated
            .checked_add(1)
            .ok_or_else(|| corrupt("the validation cursor overflows"))?;
        let entries = journal.read_committed(next, JOURNAL_VALIDATION_PAGE_ENTRIES)?;
        if entries.is_empty() {
            return Err(corrupt("a committed validation page is empty"));
        }
        for entry in entries {
            let proposal = decode_proposal(entry.index(), entry.payload(), mode)?;
            if entry.index() == applied {
                latest = Some(proposal);
            }
            validated = entry.index();
        }
    }
    Ok(latest)
}

fn decode_proposal(
    index: u64,
    bytes: &[u8],
    mode: &ReplayMode,
) -> Result<ReplayOriginal, ReplayError> {
    match mode {
        ReplayMode::Ordinary => ReplicatedProposal::decode(bytes).and_then(|proposal| {
            Ok(match proposal {
                ReplicatedProposal::Lease(proposal) => ReplayOriginal::Lease(proposal),
                ReplicatedProposal::Command(command) => ReplayOriginal::Ordinary(command),
                ReplicatedProposal::Transaction(transaction) => {
                    ReplayOriginal::Transaction(transaction)
                }
                ReplicatedProposal::ForwardingOutbox(proposal) => {
                    ReplayOriginal::ForwardingOutbox(proposal)
                }
                ReplicatedProposal::ForwardingDelivery(proposal) => {
                    if proposal.position().is_none() {
                        return Err(DurableProposalError::InvalidAuthority);
                    }
                    ReplayOriginal::ForwardingDelivery(proposal)
                }
            })
        }),
        #[cfg(feature = "capacity-conservation-test-support")]
        ReplayMode::Conservation(_) => domain::capacity_conservation::TestOriginal::decode(bytes)
            .map(ReplayOriginal::Conservation),
    }
    .map_err(|source| ReplayError::Proposal { index, source })
}

#[derive(Debug)]
enum ReplayMode {
    Ordinary,
    #[cfg(feature = "capacity-conservation-test-support")]
    Conservation(domain::capacity_conservation::TestGenesis),
}

#[allow(clippy::large_enum_variant)]
enum ReplayOriginal {
    Ordinary(DurableProposal),
    Transaction(TransactionProposal),
    ForwardingOutbox(ForwardingOutboxProposal),
    ForwardingDelivery(ForwardingDeliveryProposal),
    Lease(domain::LeaseProposal),
    #[cfg(feature = "capacity-conservation-test-support")]
    Conservation(domain::capacity_conservation::TestOriginal),
}

#[derive(Debug)]
enum ReplayWriter<S> {
    Ordinary(IndexedWriter<S>),
    #[cfg(feature = "capacity-conservation-test-support")]
    Conservation(domain::capacity_conservation::CapacityIndexedHarness<S>),
}

impl<S: StateStore> ReplayWriter<S> {
    fn applied_index(&self) -> Result<u64, IndexedApplyError> {
        match self {
            Self::Ordinary(writer) => writer.applied_index(),
            #[cfg(feature = "capacity-conservation-test-support")]
            Self::Conservation(writer) => writer.applied_index(),
        }
    }
    fn latest_applied_digest(&self) -> Result<Option<[u8; 32]>, IndexedApplyError> {
        match self {
            Self::Ordinary(writer) => writer.latest_applied_digest(),
            #[cfg(feature = "capacity-conservation-test-support")]
            Self::Conservation(writer) => writer.latest_applied_digest(),
        }
    }
    fn verify_latest_applied(&self, original: &ReplayOriginal) -> Result<(), IndexedApplyError> {
        match (self, original) {
            (Self::Ordinary(writer), ReplayOriginal::Ordinary(proposal)) => {
                writer.verify_latest_applied(proposal)
            }
            (Self::Ordinary(writer), ReplayOriginal::Transaction(proposal)) => {
                writer.verify_latest_transaction(proposal)
            }
            (Self::Ordinary(writer), ReplayOriginal::ForwardingOutbox(proposal)) => {
                writer.verify_latest_forwarding_outbox(proposal)
            }
            (Self::Ordinary(writer), ReplayOriginal::ForwardingDelivery(proposal)) => {
                writer.verify_latest_forwarding_delivery(proposal)
            }
            (Self::Ordinary(writer), ReplayOriginal::Lease(proposal)) => {
                writer.verify_latest_lease(proposal)
            }
            #[cfg(feature = "capacity-conservation-test-support")]
            (Self::Conservation(writer), ReplayOriginal::Conservation(proposal)) => {
                writer.verify_latest_applied(proposal)
            }
            #[cfg(feature = "capacity-conservation-test-support")]
            _ => Err(IndexedApplyError::Domain(
                domain::BrokerError::CapacityStateUnsupported,
            )),
        }
    }
    fn apply(
        &mut self,
        index: u64,
        original: &ReplayOriginal,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        match (self, original) {
            (Self::Ordinary(writer), ReplayOriginal::Ordinary(proposal)) => {
                writer.apply(index, proposal)
            }
            (Self::Ordinary(writer), ReplayOriginal::Transaction(proposal)) => {
                writer.apply_transaction(index, proposal, None)
            }
            (Self::Ordinary(writer), ReplayOriginal::ForwardingOutbox(proposal)) => {
                writer.apply_forwarding_outbox(index, proposal, None)
            }
            (Self::Ordinary(writer), ReplayOriginal::ForwardingDelivery(proposal)) => {
                writer.apply_forwarding_delivery(index, proposal, None)
            }
            (Self::Ordinary(writer), ReplayOriginal::Lease(proposal)) => {
                writer.apply_lease(index, proposal)
            }
            #[cfg(feature = "capacity-conservation-test-support")]
            (Self::Conservation(writer), ReplayOriginal::Conservation(proposal)) => {
                writer.apply(index, proposal)
            }
            #[cfg(feature = "capacity-conservation-test-support")]
            _ => Err(IndexedApplyError::Domain(
                domain::BrokerError::CapacityStateUnsupported,
            )),
        }
    }
}

/// Test-only unanchored replay over the same total-validation/advance core.
/// Normal CommittedReplay::open always selects the ordinary refusal policy.
#[cfg(feature = "capacity-conservation-test-support")]
#[derive(Debug)]
pub struct CapacityReplayHarness<S>(CommittedReplay<S>);

#[cfg(feature = "capacity-conservation-test-support")]
impl<S: StateStore> CapacityReplayHarness<S> {
    pub fn open(
        store: S,
        genesis: domain::capacity_conservation::TestGenesis,
    ) -> Result<Self, ReplayError> {
        Ok(Self(CommittedReplay::open_core(
            store,
            ReplayMode::Conservation(genesis),
        )?))
    }
    pub fn applied_index(&self) -> Result<u64, ReplayError> {
        self.0.applied_index()
    }
    pub fn committed_index(&self) -> Result<u64, ReplayError> {
        self.0.committed_index()
    }
    pub fn latest_applied_digest(&self) -> Result<Option<[u8; 32]>, ReplayError> {
        self.0.latest_applied_digest()
    }
    pub fn replay_batch(&mut self, limit: usize) -> Result<ReplayProgress, ReplayError> {
        self.0.replay_batch(limit)
    }
}

fn corrupt(detail: &'static str) -> ReplayError {
    ReplayError::Corrupt { detail }
}

#[derive(Debug)]
struct SharedStore<S>(Arc<S>);

impl<S> Clone for SharedStore<S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S: StateStore> StateStore for SharedStore<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.0.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        self.0.apply(batch)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.0.snapshot()
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.0.scan_from(prefix, start, limit)
    }

    fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Result<Vec<(Key, Value)>, StorageError> {
        self.0.scan_prefix(prefix, limit)
    }
}
