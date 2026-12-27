//! Opt-in consensus persistence and a separate persisted RawNode driver. No
//! application projection or production activation. The storage API alone
//! accepts trusted local metadata; only the driver runs elections/replication.

use storage::consensus_codec::{self as codec, ENTRY, HARD_STATE, PREFIX, ROOT, entry_key, key};
pub mod driver;
mod forwarding;
mod forwarding_worker;
pub use forwarding_worker::{
    ForwardingAttempt, ForwardingAttemptOutcome, ForwardingDeliveryWorker,
};
mod identity;
mod placement;
mod store;

pub use forwarding::{
    ForwardingClusterError, ForwardingClusterPlacement, QuorumForwardingDestination,
    QuorumForwardingPlan, QuorumForwardingSource, QuorumObservation,
    verify_atomic_transaction_scope,
};
pub use identity::{ConsensusIdentity, Voter};
pub use placement::{
    FixedPlacement, PlacementBoundIntent, PlacementResolutionError, QuorumBoundAuthority,
    QuorumInheritedSubscription,
};
pub use raft;
pub use store::{ConsensusStore, EntryKind, RetainedLogLimits, entry_kind};

use storage::StorageError;
use thiserror::Error;

pub use codec::{CONSENSUS_FORMAT_VERSION, MAX_CONSENSUS_CONTEXT_BYTES, MAX_CONSENSUS_ENTRY_BYTES};
pub const MAX_CONSENSUS_PAGE_ENTRIES: usize = 64;
pub const MAX_CONSENSUS_PROPOSAL_BYTES: usize = domain::MAX_DURABLE_PROPOSAL_BYTES;
// Proposal data must fit the existing journal unchanged. Context is separate
// Raft metadata; reserve a bounded context budget without reducing data capacity.
const _: () = assert!(MAX_CONSENSUS_PROPOSAL_BYTES == codec::MAX_DATA_BYTES);
const _: () = assert!(MAX_CONSENSUS_PROPOSAL_BYTES <= crate::MAX_JOURNAL_PAYLOAD_BYTES);

#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("consensus owner is retired; reopen before further use")]
    Retired,
    #[error("invalid consensus identity: {0}")]
    Identity(&'static str),
    #[error("persisted consensus identity differs from the requested replica/configuration")]
    ForeignIdentity,
    #[error("consensus bootstrap requires an empty backend; local history is not quorum history")]
    NotFresh,
    #[error("consensus metadata is missing")]
    MissingMetadata,
    #[error("unsupported consensus persistence version {0}")]
    Version(u32),
    #[error("corrupt consensus storage: {0}")]
    Corrupt(&'static str),
    #[error("invalid consensus update: {0}")]
    InvalidUpdate(&'static str),
    #[error("consensus bound exceeded: {0}")]
    Limit(&'static str),
    #[error("configuration entries are unsupported by fixed-voter bootstrap")]
    MembershipChange,
    #[error("consensus proposal is invalid: {0}")]
    Proposal(#[from] domain::DurableProposalError),
    #[error("consensus protobuf is invalid: {0}")]
    Protobuf(#[from] protobuf::ProtobufError),
}

impl From<codec::Error> for ConsensusError {
    fn from(error: codec::Error) -> Self {
        match error {
            codec::Error::Version(version) => Self::Version(version),
            codec::Error::Corrupt(detail) => Self::Corrupt(detail),
            // The owner historically rejects a reserved position before
            // checking the individual data/context limits on decoded entries.
            codec::Error::EntryLimit { index, term } if store::reserved_position(index, term) => {
                Self::InvalidUpdate("entry index/term or unknown fields")
            }
            codec::Error::EntryLimit { .. } => Self::Limit("entry payload/context"),
            codec::Error::Protobuf(error) => Self::Protobuf(error),
        }
    }
}
