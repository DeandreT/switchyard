//! The broker process: the runtime that drives the deterministic state machine.
//!
//! The `domain` crate decides what a command means and `storage` decides where
//! the result lives. Neither reads a clock, opens a directory, or runs a thread.
//! This crate does all three: it picks a backend, stamps commands with real
//! time, and runs the worker that proposes expiry.

#![forbid(unsafe_code)]

mod admin;
mod admin_listener;
mod broker;
#[cfg(feature = "capacity-conservation-test-support")]
pub use broker::capacity_test_adapter::CapacityTestProposer;
mod clock;
pub mod observability;
pub mod policy_admin;
mod proposer;
mod shutdown;
#[cfg(test)]
mod test_deadline;
mod timer;

use std::path::PathBuf;

use cluster::{ClusterConfig, DeploymentMode};
use domain::StateMachine;
use storage::{FjallStore, MemoryStore, STORE_FORMAT_V2, StorageError};
use thiserror::Error;

pub use protocol_amqp::RequestControl;

pub use crate::{
    admin::{AdminError, AdminService},
    admin_listener::{
        AdminListenerService, AdminRetirement, AdminTlsConfig, classify as classify_admin_error,
        namespace_policy::{
            ManagedAdminListenerService, ManagedAdminRetirement, ManagedAdminTlsConfig,
        },
    },
    broker::{
        Broker, BrokerHandle, DEFAULT_REPLICATED_REQUEST_TIMEOUT, FairBroker, FairConfigError,
        PlacementGroupTransactionBroker, RetirementError, RetirementReceipt, RetirementStart,
        RetirementStatus, SubmitError, with_request_control,
    },
    clock::{Clock, ManualClock, SystemClock},
    policy_admin::{ClusterPolicyBackend, ScopedPolicyAtomHandler, managed_atom_handler},
    proposer::{DEFAULT_MAX_CLOCK_REGRESSION_MILLIS, LocalProposer, ProposeError},
    shutdown::{
        DEFAULT_SHUTDOWN_TIMEOUT, SHUTDOWN_EXPIRED_EXIT_CODE, ShutdownBudget, ShutdownExpired,
        ShutdownStage, ShutdownTrigger, TimerThread, serve_all_transports, serve_transports,
        shut_down, shut_down_all_transports, shut_down_with_admin, stop_timer_and_broker,
    },
    timer::{
        DEFAULT_SWEEP_INTERVAL, MAX_QUEUES_PER_SWEEP, MAX_ROUNDS_PER_INDEX, Shutdown, SweepReport,
        TimerWorker,
    },
};

/// Which backend a node runs its state on.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StorageChoice {
    /// Loses everything when the process exits. Refused in production.
    Memory,
    Durable {
        directory: PathBuf,
    },
}

/// A node's state machine, over whichever backend was configured.
///
/// The two backends are separate types rather than one boxed trait object,
/// because `StateStore` is what every generic in the runtime is written against
/// and erasing it here would erase it everywhere above.
pub enum NodeState {
    Memory(StateMachine<MemoryStore>),
    Durable(StateMachine<FjallStore>),
}

/// Validates a configuration and opens the state it names.
///
/// Production refuses memory storage and unavailable quorum replication before
/// opening a durable directory. Cluster validation keeps precedence.
pub fn open(cluster: ClusterConfig, storage: StorageChoice) -> Result<NodeState, StartupError> {
    cluster.validate()?;
    match (cluster.mode, storage) {
        (DeploymentMode::Production, StorageChoice::Memory) => {
            Err(StartupError::MemoryStorageInProduction)
        }
        (DeploymentMode::Production, StorageChoice::Durable { .. }) => {
            Err(StartupError::ReplicationUnavailableInProduction)
        }
        (_, StorageChoice::Memory) => {
            Ok(NodeState::Memory(StateMachine::new(MemoryStore::default())))
        }
        (_, StorageChoice::Durable { directory }) => match FjallStore::open(&directory) {
            Ok(store) => Ok(NodeState::Durable(StateMachine::new(store))),
            // Ordinary opening never upgrades; name the explicit offline path.
            Err(StorageError::UnsupportedStoreFormat {
                found: STORE_FORMAT_V2,
                ..
            }) => Err(StartupError::StoreUpgradeRequired { directory }),
            Err(error) => Err(error.into()),
        },
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum StartupError {
    #[error("production mode cannot run on in-memory storage")]
    MemoryStorageInProduction,
    #[error("production mode requires quorum replication, which is not implemented")]
    ReplicationUnavailableInProduction,
    #[error("production replication configuration is invalid: {0}")]
    ProductionReplicationConfiguration(&'static str),
    #[error(
        "production replication unavailable: protected storage owner and authenticated peer transport are not integrated"
    )]
    ProductionReplicationUnavailable,
    #[error("the durable backend needs a data directory")]
    MissingDataDirectory,
    #[error("could not listen on {address}: {detail}")]
    Listen { address: String, detail: String },
    #[error("production mode requires a TLS certificate and private key")]
    TlsRequiredInProduction,
    #[error("AMQP over WebSockets requires a TLS certificate and private key")]
    WebSocketsRequireTls,
    #[error("TLS configuration requires both --tls-certificate and --tls-private-key")]
    IncompleteTlsConfiguration,
    #[error("could not read TLS credentials from {path}: {detail}")]
    ReadTlsCredentials { path: PathBuf, detail: String },
    #[error(transparent)]
    TlsConfiguration(#[from] protocol_amqp::TlsConfigurationError),
    #[error("production mode requires a shared-access policy")]
    AuthenticationRequiredInProduction,
    #[error(
        "shared-access authentication requires both --shared-access-key-name and --shared-access-key-file"
    )]
    IncompleteSharedAccessPolicy,
    #[error("shared-access authentication cannot be enabled on a plaintext listener")]
    AuthenticationRequiresTls,
    #[error("could not read the shared-access key from {path}: {detail}")]
    ReadSharedAccessKey { path: PathBuf, detail: String },
    #[error(transparent)]
    AuthPolicy(#[from] auth::PolicyError),
    #[error(transparent)]
    AuthScope(#[from] auth::ResourceScopeError),
    #[error("the runtime could not be started: {0}")]
    Runtime(String),
    #[error("local replication configuration is invalid: {0}")]
    LocalReplicationConfiguration(String),
    #[error("native administration configuration is invalid: {0}")]
    AdminConfiguration(String),
    #[error("Atom HTTPS configuration is invalid: {0}")]
    AtomConfiguration(&'static str),
    #[error("offline AMQP JWT configuration is invalid: {0}")]
    JwtConfiguration(&'static str),
    #[error(transparent)]
    Protocol(#[from] protocol_amqp::ProtocolError),
    #[error(transparent)]
    Cluster(#[from] cluster::ClusterConfigError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(
        "store directory {} holds format 2; stop every writer, then run `switchyardctl store upgrade --data-dir {}`",
        directory.display(),
        directory.display()
    )]
    StoreUpgradeRequired { directory: PathBuf },
}

#[cfg(test)]
mod tests {
    use storage::{StateStore, WriteBatch};
    use tempfile::TempDir;

    use super::*;

    fn development() -> ClusterConfig {
        ClusterConfig {
            mode: DeploymentMode::Development,
            voters: 1,
        }
    }

    #[test]
    fn production_cannot_run_on_memory_storage() {
        let production = ClusterConfig {
            mode: DeploymentMode::Production,
            voters: 3,
        };
        assert_eq!(
            open(production, StorageChoice::Memory).err(),
            Some(StartupError::MemoryStorageInProduction)
        );
    }

    #[test]
    fn an_invalid_cluster_is_refused_before_any_directory_is_touched() {
        let directory = TempDir::new().expect("a temporary directory");
        let two_voters = ClusterConfig {
            mode: DeploymentMode::Production,
            voters: 2,
        };
        assert_eq!(
            open(
                two_voters,
                StorageChoice::Durable {
                    directory: directory.path().to_path_buf()
                }
            )
            .err(),
            Some(StartupError::Cluster(
                cluster::ClusterConfigError::ProductionRequiresOddQuorum
            ))
        );
        assert_eq!(
            std::fs::read_dir(directory.path())
                .expect("the directory is readable")
                .count(),
            0,
            "a rejected configuration should not have created a store"
        );
    }

    #[test]
    fn development_opens_a_durable_store_when_asked() -> Result<(), StartupError> {
        let directory = TempDir::new().expect("a temporary directory");
        let state = open(
            development(),
            StorageChoice::Durable {
                directory: directory.path().to_path_buf(),
            },
        )?;
        assert!(matches!(state, NodeState::Durable(_)));
        Ok(())
    }

    #[test]
    fn development_defaults_to_memory() -> Result<(), StartupError> {
        assert!(matches!(
            open(development(), StorageChoice::Memory)?,
            NodeState::Memory(_)
        ));
        Ok(())
    }

    #[test]
    fn production_durable_is_refused_before_creating_a_directory() {
        let parent = TempDir::new().expect("a temporary parent");
        for voters in [3, 5] {
            let directory = parent.path().join(format!("not-created-{voters}"));
            assert_eq!(
                open(
                    ClusterConfig {
                        mode: DeploymentMode::Production,
                        voters,
                    },
                    StorageChoice::Durable {
                        directory: directory.clone(),
                    },
                )
                .err(),
                Some(StartupError::ReplicationUnavailableInProduction),
            );
            assert!(!directory.exists(), "production created a data directory");
        }
        assert_eq!(
            std::fs::read_dir(parent.path())
                .expect("the parent is readable")
                .count(),
            0,
        );
    }

    #[test]
    fn production_replication_refusal_preserves_a_file_target() {
        let parent = TempDir::new().expect("a temporary parent");
        let directory = parent.path().join("existing-file");
        let original = b"not a database directory";
        std::fs::write(&directory, original).expect("an existing file target");
        for voters in [3, 5] {
            assert_eq!(
                open(
                    ClusterConfig {
                        mode: DeploymentMode::Production,
                        voters,
                    },
                    StorageChoice::Durable {
                        directory: directory.clone(),
                    },
                )
                .err(),
                Some(StartupError::ReplicationUnavailableInProduction),
                "replication policy must precede backend open errors",
            );
            assert!(directory.is_file());
            let retained = std::fs::read(&directory).expect("the retained file");
            assert_eq!(retained.as_slice(), original.as_slice());
        }
    }

    #[test]
    fn invalid_production_cluster_precedes_both_backend_refusals() {
        let parent = TempDir::new().expect("a temporary parent");
        let directory = parent.path().join("not-created");
        for storage in [
            StorageChoice::Memory,
            StorageChoice::Durable {
                directory: directory.clone(),
            },
        ] {
            assert_eq!(
                open(
                    ClusterConfig {
                        mode: DeploymentMode::Production,
                        voters: 2,
                    },
                    storage,
                )
                .err(),
                Some(StartupError::Cluster(
                    cluster::ClusterConfigError::ProductionRequiresOddQuorum,
                )),
            );
            assert!(!directory.exists());
        }
    }

    #[test]
    fn production_replication_refusal_preserves_a_populated_store() -> Result<(), StartupError> {
        let parent = TempDir::new().expect("a temporary parent");
        let directory = parent.path().join("populated");
        let key = b"startup-control-record".to_vec();
        let value = b"retained-content".to_vec();
        let before = {
            let state = open(
                development(),
                StorageChoice::Durable {
                    directory: directory.clone(),
                },
            )?;
            let NodeState::Durable(machine) = state else {
                panic!("development must open the durable backend");
            };
            machine
                .store()
                .apply(WriteBatch::default().put(key.clone(), value.clone()))?;
            let snapshot = machine.store().snapshot()?;
            assert_eq!(snapshot.entries(), &[(key, value)]);
            snapshot
        };
        for voters in [3, 5] {
            assert_eq!(
                open(
                    ClusterConfig {
                        mode: DeploymentMode::Production,
                        voters,
                    },
                    StorageChoice::Durable {
                        directory: directory.clone(),
                    },
                )
                .err(),
                Some(StartupError::ReplicationUnavailableInProduction),
            );
        }
        let state = open(development(), StorageChoice::Durable { directory })?;
        let NodeState::Durable(machine) = state else {
            panic!("development must reopen the durable backend");
        };
        assert_eq!(machine.store().snapshot()?, before);
        Ok(())
    }
}
