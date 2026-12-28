//! Public storage contract, ordinary backends and opt-in namespace fixtures.
//!
//! Consensus owners cannot be cloned or used as ordinary stores.
//!
//! ```compile_fail,E0599
//! let store = storage::ConsensusMemoryStore::default();
//! let alias = store.clone();
//! ```
//! ```compile_fail,E0277
//! fn ordinary<S: storage::StateStore>(_: S) {}
//! ordinary(storage::ConsensusMemoryStore::default());
//! ```
//! ```compile_fail,E0599
//! let store = storage::ConsensusFjallStore::open("consensus").unwrap();
//! let alias = store.clone();
//! ```
//!
//! Upgrade and installation owners retain exclusive custody. A prepared
//! installation keeps the target borrowed through application.
//!
//! ```compile_fail,E0599
//! let owner = storage::StoreFormatUpgradeOwner::open_existing("store").unwrap();
//! let duplicate = owner.clone();
//! ```
//! ```compile_fail,E0599
//! use storage::{MemoryStore, OfflineImageOwner};
//! let owner = OfflineImageOwner::new(MemoryStore::default());
//! let duplicate = owner.clone();
//! ```
//! ```compile_fail,E0505
//! use storage::{ImageInstallLimits, MemoryStore, OfflineImageOwner, StateStore};
//! let incoming = MemoryStore::default().snapshot().unwrap();
//! let mut owner = OfflineImageOwner::new(MemoryStore::default());
//! let limits = ImageInstallLimits { max_records: 0, max_key_bytes: 0,
//!     max_value_bytes: 0, max_mutations: 0, max_mutation_bytes: 0 };
//! let prepared = owner.inspect(&incoming, limits).unwrap().prepare().unwrap();
//! drop(owner);
//! prepared.apply().unwrap();
//! ```
//!
//! Topic inspection grants no write access, and writers have no recovery adapter.
//!
//! ```compile_fail,E0599
//! let mut store = storage::TopicChargeFjallStore::open("topic-data").unwrap();
//! store.apply_accounting_batch(storage::WriteBatch::default()).unwrap();
//! ```
//! ```compile_fail,E0599
//! let _ = storage::TopicChargeFjallWriter::recover("topic-data", |_| {
//!     Ok::<_, storage::StorageError>(())
//! });
//! ```

#![forbid(unsafe_code)]

#[cfg(feature = "namespace-envelope-fixture")]
pub mod encryption;

#[cfg(feature = "namespace-envelope-fixture")]
use storage_core::format_support as durable;

#[cfg(feature = "consensus-codec")]
pub use storage_core::consensus_codec;
#[cfg(feature = "journal-codec")]
pub use storage_core::journal_codec;
pub use storage_core::{
    ACTIVE_STORE_FORMAT, CONSENSUS_STORE_FORMAT, ConsensusBackend, ConsensusFjallStore,
    ConsensusMemoryStore, FjallSnapshotMetadata, FjallStore, ImageInstallBackend,
    ImageInstallError, ImageInstallInspection, ImageInstallLimit, ImageInstallLimits,
    ImageInstallReceipt, Key, MemoryStore, Mutation, OfflineImageOwner, PreparedImageInstall,
    PreparedStoreFormatUpgrade, STORE_FORMAT_V1, STORE_FORMAT_V2, STORE_FORMAT_V3,
    SnapshotProvenance, SnapshotWithProvenance, StateStore, StorageError, StoreFormatCommitError,
    StoreFormatInspection, StoreFormatUpgradeError, StoreFormatUpgradeOwner, StoreSnapshot,
    TOPIC_CHARGE_STORE_FORMAT, TopicChargeFjallStore, TopicChargeFjallWriter, Value, WriteBatch,
    capture_logical_snapshot,
};
