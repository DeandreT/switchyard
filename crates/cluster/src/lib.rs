#![forbid(unsafe_code)]
// Protected consensus tests spawn complete peers on a Tokio task set.
#![cfg_attr(test, recursion_limit = "256")]

pub mod consensus;
#[cfg(test)]
mod encryption_fixture;
mod journal;
#[cfg(any(test, feature = "protected-application-fixture"))]
pub mod protected_application;
#[cfg(any(test, feature = "protected-peer-fixture"))]
pub mod protected_peer;
mod replay;
mod snapshot;
mod store_upgrade;
pub mod transport;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use consensus::{
    ForwardingClusterError, ForwardingClusterPlacement, QuorumForwardingDestination,
    QuorumForwardingPlan, QuorumForwardingSource, QuorumObservation,
    verify_atomic_transaction_scope,
};
pub use journal::{
    JOURNAL_ANCHORED_CONTAINER_VERSION, JOURNAL_FORMAT_VERSION, JOURNAL_VALIDATION_PAGE_ENTRIES,
    Journal, JournalEntry, JournalError, MAX_JOURNAL_PAYLOAD_BYTES, MAX_JOURNAL_READ_ENTRIES,
};
#[cfg(feature = "capacity-conservation-test-support")]
pub use replay::CapacityReplayHarness;
pub use replay::{CommittedReplay, ReplayError, ReplayProgress};
pub use snapshot::{
    PreparedSnapshotAnchor, PreparedSnapshotCompaction, SNAPSHOT_ANCHOR_HASH_SCOPE,
    SNAPSHOT_ANCHOR_VERSION, SNAPSHOT_FORMAT_VERSION, SNAPSHOT_FRAME_DIGEST_BYTES,
    SNAPSHOT_FRAME_HASH_SCOPE, SNAPSHOT_LAYOUT_V2, SNAPSHOT_LAYOUT_VERSION, SNAPSHOT_MAGIC,
    SnapshotAnchor, SnapshotAnchorError, SnapshotAnchorLimits, SnapshotAnchorOwner,
    SnapshotAnchorReceipt, SnapshotCapture, SnapshotCaptureError, SnapshotCompactionError,
    SnapshotCompactionLimits, SnapshotCompactionOwner, SnapshotCompactionReceipt, SnapshotFormat,
    SnapshotFormatError, SnapshotInstallError, SnapshotInstallLimits, SnapshotInstallOwner,
    SnapshotInstallPolicy, SnapshotInstallReceipt, SnapshotLimit, SnapshotLimits, SnapshotManifest,
    SnapshotRecoveryClass, SnapshotRecoverySelection, SnapshotView, select_recovery,
};
pub use store_upgrade::{StoreUpgradeError, StoreUpgradeOutcome, upgrade_store};

pub const PRODUCTION_MINIMUM_VOTERS: u16 = 3;
pub const PRODUCTION_REPLICATION_FACTOR: u16 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentMode {
    Development,
    Production,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub mode: DeploymentMode,
    pub voters: u16,
}

impl ClusterConfig {
    pub fn validate(self) -> Result<Self, ClusterConfigError> {
        match self.mode {
            DeploymentMode::Development if self.voters == 1 => Ok(self),
            DeploymentMode::Development => Err(ClusterConfigError::DevelopmentRequiresOneVoter),
            DeploymentMode::Production
                if self.voters >= PRODUCTION_MINIMUM_VOTERS && self.voters % 2 == 1 =>
            {
                Ok(self)
            }
            DeploymentMode::Production => Err(ClusterConfigError::ProductionRequiresOddQuorum),
        }
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum ClusterConfigError {
    #[error("development mode requires exactly one voter")]
    DevelopmentRequiresOneVoter,
    #[error("production mode requires an odd voter count of at least three")]
    ProductionRequiresOddQuorum,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_rejects_two_voters() {
        let config = ClusterConfig {
            mode: DeploymentMode::Production,
            voters: 2,
        };
        assert_eq!(
            config.validate(),
            Err(ClusterConfigError::ProductionRequiresOddQuorum)
        );
    }

    #[test]
    fn production_accepts_three_voters() {
        let config = ClusterConfig {
            mode: DeploymentMode::Production,
            voters: 3,
        };
        assert_eq!(config.validate(), Ok(config));
    }
}
