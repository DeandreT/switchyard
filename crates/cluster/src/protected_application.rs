//! Exclusive non-serving application fixture. It persists a trusted local
//! commitment, never runs Raft or admits peer traffic, and has no server bridge.

mod rotation;
pub use rotation::RotatingProtectedApplication;

use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use domain::{
    CommandKind, DurableProposal, DurableProposalAuthority, DurableProposalError,
    EntityBindingKind, EntityPath, IndexedApplyOutcome, SequenceNumber, SessionId, Timestamp,
    index_encoding::{
        FixtureError, IndexSecret, LocalApplicationIndex, LocalLogView, LogFamily,
        ProtectedIndexFixture,
    },
};
use raft::eraftpb::{Entry, HardState};
use sha2::{Digest, Sha256};
use storage::{
    ConsensusBackend, Key, StateStore, StorageError, Value, WriteBatch,
    encryption::{FixtureStore, WrappingKey},
};
use thiserror::Error;

use crate::{
    Journal, JournalError,
    consensus::{ConsensusError, ConsensusIdentity, ConsensusStore, RetainedLogLimits},
    journal,
};

const TERM: u64 = 1;
// Includes F2 and F0 copies, one maximum decoded body/ID/session record,
// and 32 fully framed 4 KiB keys plus bounded metadata/profile values.
const PROJECTION_ROWS: usize = 32;
const PROJECTION_FIXED_BYTES: usize = 256 * 1024;

#[derive(Debug, Error)]
pub enum ApplicationError {
    #[error(transparent)]
    Fixture(#[from] FixtureError),
    #[error(transparent)]
    Consensus(#[from] ConsensusError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Original(#[from] DurableProposalError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("protected local application is inconsistent: {0}")]
    Corrupt(&'static str),
    #[error("the previous local original is still pending")]
    Pending,
    #[error("protected application writer is retired; reopen before continuing")]
    Retired,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Progress {
    pub consensus_committed: u64,
    pub journal_appended: u64,
    pub journal_committed: u64,
    pub applied: u64,
    pub latest_applied_digest: Option<[u8; 32]>,
}

struct ConsensusView(LocalLogView);

impl ConsensusBackend for ConsensusView {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.0.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.0.scan_from(prefix, start, limit)
    }

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        self.0.apply(batch)
    }
}

/// One retained queue generation and one scoped physical owner. F2 and F0
/// phases can leave a recoverable pending original; domain effects, Clock and
/// F1 commit in the single existing indexed write. No raw handle escapes.
pub struct ProtectedApplication {
    consensus: ConsensusStore<ConsensusView>,
    journal: Journal<LocalLogView>,
    index: ProtectedIndexFixture,
    usable: bool,
    #[cfg(test)]
    apply_fault: u8,
}

impl ProtectedApplication {
    pub fn create(
        path: &Path,
        identity: ConsensusIdentity,
        local: u64,
        entity: EntityPath,
        key: &WrappingKey,
        index_key: Arc<IndexSecret>,
    ) -> Result<Self, ApplicationError> {
        let store_id = scope_id(&identity, local)?;
        let authority =
            LocalApplicationIndex::new(identity.namespace().clone(), entity, index_key)?;
        let storage = FixtureStore::create_fjall(
            path,
            authority.scope(store_id).map_err(FixtureError::from)?,
            key,
        )
        .map_err(FixtureError::from)?;
        Self::bootstrap(authority, Arc::new(Mutex::new(storage)), identity, local)
    }

    fn bootstrap(
        authority: LocalApplicationIndex,
        storage: Arc<Mutex<FixtureStore>>,
        identity: ConsensusIdentity,
        local: u64,
    ) -> Result<Self, ApplicationError> {
        let index = authority.attach(storage, true)?;
        let consensus = ConsensusStore::bootstrap(
            ConsensusView(index.local_log_view(LogFamily::Consensus, true)),
            identity,
            local,
            RetainedLogLimits::default(),
        )?;
        Self::assemble(index, consensus)
    }

    pub fn reopen(
        path: &Path,
        identity: ConsensusIdentity,
        local: u64,
        entity: EntityPath,
        key: &WrappingKey,
        index_key: Arc<IndexSecret>,
    ) -> Result<Self, ApplicationError> {
        let store_id = scope_id(&identity, local)?;
        let authority =
            LocalApplicationIndex::new(identity.namespace().clone(), entity, index_key)?;
        let storage = FixtureStore::recover_fjall(
            path,
            authority.scope(store_id).map_err(FixtureError::from)?,
            Some(key),
            |address| authority.address(address),
        )
        .map_err(FixtureError::from)?;
        let storage = Arc::new(Mutex::new(storage));
        let owner = Self::recover(authority, storage.clone(), identity, local)?;
        storage
            .lock()
            .map_err(|_| StorageError::LockPoisoned)?
            .start_epoch(key)
            .map_err(FixtureError::from)?;
        Ok(owner)
    }

    fn recover(
        authority: LocalApplicationIndex,
        storage: Arc<Mutex<FixtureStore>>,
        identity: ConsensusIdentity,
        local: u64,
    ) -> Result<Self, ApplicationError> {
        let index = authority.attach(storage, false)?;
        let consensus = ConsensusStore::open(
            ConsensusView(index.local_log_view(LogFamily::Consensus, true)),
            identity,
            local,
            RetainedLogLimits::default(),
        )?;
        let owner = Self::assemble(index, consensus)?;
        owner.validate_reopen()?;
        Ok(owner)
    }

    fn assemble(
        index: ProtectedIndexFixture,
        consensus: ConsensusStore<ConsensusView>,
    ) -> Result<Self, ApplicationError> {
        let journal = Journal::open(index.local_log_view(LogFamily::Journal, true))?;
        if journal.snapshot_anchor()?.is_some() {
            return Err(ApplicationError::Corrupt("anchored journal"));
        }
        Ok(Self {
            consensus,
            journal,
            index,
            usable: true,
            #[cfg(test)]
            apply_fault: 0,
        })
    }

    fn validate_reopen(&self) -> Result<(), ApplicationError> {
        let progress = self.progress()?;
        let last = self.consensus.last_index()?;
        let hs = self.consensus.hard_state()?;
        if last != progress.consensus_committed
            || (last != 0 && (hs.term != TERM || hs.vote != 0))
            || progress.applied > progress.journal_committed
            || progress.journal_committed > progress.journal_appended
            || progress.journal_appended > last
            || last.saturating_sub(progress.applied) > 1
        {
            return Err(ApplicationError::Corrupt("invalid retained frontiers"));
        }
        let view = self.index.local_log_view(LogFamily::Journal, false);
        let mut max_applied_time = Timestamp::UNIX_EPOCH;
        for ordinal in 1..=last {
            let entry = self.entry(ordinal)?;
            let proposal = self.original(&entry.data)?;
            if entry.term != TERM {
                return Err(ApplicationError::Corrupt("unsupported original term"));
            }
            if ordinal <= progress.journal_appended
                && self.f0(&view, ordinal)?.as_slice() != entry.data.as_ref()
            {
                return Err(ApplicationError::Corrupt(
                    "F0 differs from exact F2 original",
                ));
            }
            if ordinal <= progress.applied {
                max_applied_time = max_applied_time.max(proposal.command().issued_at);
            }
            if ordinal == progress.applied {
                self.index.verify_local_original(&proposal)?;
            }
        }
        if self
            .index
            .verify_local_state()?
            .is_some_and(|clock| clock > max_applied_time)
        {
            return Err(ApplicationError::Corrupt(
                "Clock exceeds the applied prefix",
            ));
        }
        Ok(())
    }

    fn original(&self, bytes: &[u8]) -> Result<DurableProposal, ApplicationError> {
        let original = supported_original(bytes)?;
        self.index.check_original(&original)?;
        if let DurableProposalAuthority::Bound(binding) = original.authority() {
            self.index.verify_local_binding(binding)?;
        }
        Ok(original)
    }

    fn require_usable(&self) -> Result<(), ApplicationError> {
        if self.usable {
            Ok(())
        } else {
            Err(ApplicationError::Retired)
        }
    }

    pub fn progress(&self) -> Result<Progress, ApplicationError> {
        self.require_usable()?;
        Ok(Progress {
            consensus_committed: self.consensus.hard_state()?.commit,
            journal_appended: self.journal.last_appended_index()?,
            journal_committed: self.journal.committed_index()?,
            applied: self.index.applied_index()?,
            latest_applied_digest: self.index.local_checkpoint()?,
        })
    }

    /// Persist one exact original and independent context as trusted local
    /// fixture commitment. This is not a Raft receipt or an application result.
    pub fn persist_local_original(
        &mut self,
        bytes: &[u8],
        context: &[u8],
    ) -> Result<u64, ApplicationError> {
        self.require_usable()?;
        self.original(bytes)?;
        if context.len() > crate::consensus::MAX_CONSENSUS_CONTEXT_BYTES {
            return Err(ConsensusError::Limit("entry context").into());
        }
        if self.consensus.last_index()? != self.index.applied_index()? {
            return Err(ApplicationError::Pending);
        }
        self.index.require_local_headroom(
            PROJECTION_ROWS,
            PROJECTION_FIXED_BYTES + 3 * bytes.len() + context.len(),
        )?;
        let ordinal = self
            .index
            .applied_index()?
            .checked_add(1)
            .ok_or(ApplicationError::Corrupt("ordinal exhausted"))?;
        let mut entry = Entry::default();
        entry.set_index(ordinal);
        entry.set_term(TERM);
        entry.set_data(bytes.to_vec().into());
        entry.set_context(context.to_vec().into());
        let mut hard = HardState::default();
        hard.set_term(TERM);
        hard.set_commit(ordinal);
        self.usable = false;
        self.consensus.persist(&[entry], Some(&hard))?;
        self.usable = true;
        Ok(ordinal)
    }

    /// Project at most one retained original. A failure after projection
    /// begins retires this handle; reopen resolves the durable prefix.
    pub fn apply_next(&mut self) -> Result<Option<IndexedApplyOutcome>, ApplicationError> {
        let progress = self.progress()?;
        if progress.applied == progress.consensus_committed {
            return Ok(None);
        }
        self.usable = false;
        let ordinal = progress.applied + 1;
        let entry = self.entry(ordinal)?;
        let original = self.original(&entry.data)?;
        if progress.journal_appended < ordinal {
            self.journal.append(ordinal, &entry.data)?;
        } else {
            let view = self.index.local_log_view(LogFamily::Journal, false);
            if self.f0(&view, ordinal)?.as_slice() != entry.data.as_ref() {
                return Err(ApplicationError::Corrupt(
                    "F0 differs from exact F2 original",
                ));
            }
        }
        if progress.journal_committed < ordinal {
            self.journal.commit(ordinal)?;
        }
        #[cfg(test)]
        if self.apply_fault == 1 {
            return Err(ApplicationError::Retired);
        }
        let result = self.index.apply(ordinal, &original)?;
        if result == IndexedApplyOutcome::AlreadyApplied {
            return Err(ApplicationError::Corrupt(
                "next original was already applied",
            ));
        }
        #[cfg(test)]
        if self.apply_fault == 2 {
            return Err(ApplicationError::Retired);
        }
        self.usable = true;
        Ok(Some(result))
    }

    fn entry(&self, ordinal: u64) -> Result<Entry, ApplicationError> {
        self.consensus
            .read_entries(ordinal, 1)?
            .pop()
            .ok_or(ApplicationError::Corrupt("missing F2 original"))
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(crate) fn peer_claim(&self) -> Result<([u8; 32], u64, u32, [u8; 32]), ApplicationError> {
        self.require_usable()?;
        let group = self.consensus.identity().fingerprint();
        let (profile, epoch) = self.index.local_peer_profile(&group)?;
        Ok((group, self.consensus.local_id(), profile, epoch))
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(crate) fn retained_peer_original(&self, ordinal: u64) -> Result<Entry, ApplicationError> {
        self.require_usable()?;
        self.entry(ordinal)
    }

    fn f0(&self, view: &LocalLogView, ordinal: u64) -> Result<Value, ApplicationError> {
        let key = journal::entry_key(ordinal);
        let bytes = view
            .get(&key)?
            .ok_or(ApplicationError::Corrupt("missing F0 original"))?;
        Ok(journal::decode_entry(&key, &bytes)?.payload().to_vec())
    }

    pub fn ready_sequences(
        &self,
        session: &SessionId,
    ) -> Result<Vec<SequenceNumber>, ApplicationError> {
        self.require_usable()?;
        Ok(self.index.local_ready_sequences(session)?)
    }
}

fn supported_original(bytes: &[u8]) -> Result<DurableProposal, ApplicationError> {
    let original = canonical_queue_original(bytes)?;
    if !supports_queue_create_or_send(&original.command().kind) {
        return Err(FixtureError::Unsupported.into());
    }
    Ok(original)
}

pub(crate) fn supports_queue_create_or_send(kind: &CommandKind) -> bool {
    match kind {
        CommandKind::CreateQueue { config } => !config.capacity.is_finite(),
        CommandKind::Send {
            envelope,
            scheduled_enqueue_at,
            ..
        } => envelope.is_none() && scheduled_enqueue_at.is_none(),
        _ => false,
    }
}

pub(crate) fn canonical_queue_original(bytes: &[u8]) -> Result<DurableProposal, ApplicationError> {
    let original = DurableProposal::decode(bytes)?;
    if let DurableProposalAuthority::Bound(binding) = original.authority()
        && (binding.kind() != EntityBindingKind::Queue
            || binding.owner() != &original.command().entity
            || binding.generation() != 1)
    {
        return Err(FixtureError::Unsupported.into());
    }
    if original.encode()?.as_slice() != bytes {
        return Err(ApplicationError::Corrupt("noncanonical original"));
    }
    Ok(original)
}

fn scope_id(identity: &ConsensusIdentity, local: u64) -> Result<[u8; 32], ApplicationError> {
    if !identity.contains(local) {
        return Err(ConsensusError::Identity("local ID is not a configured voter").into());
    }
    let mut hash = Sha256::new();
    hash.update(b"switchyard local protected application v1\0");
    hash.update(identity.fingerprint());
    hash.update(local.to_be_bytes());
    Ok(hash.finalize().into())
}

#[cfg(test)]
mod tests;
