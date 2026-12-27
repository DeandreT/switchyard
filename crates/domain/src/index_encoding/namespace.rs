//! Non-serving, typed namespace fixtures.
#[cfg(any(
    feature = "namespace-queue-commands-fixture",
    feature = "namespace-voter-decisions-fixture"
))]
pub(crate) mod commands;
#[cfg(feature = "namespace-voter-decisions-fixture")]
pub use crate::indexed::queue::voter;
#[cfg(feature = "namespace-queue-commands-fixture")]
pub use commands::{QueueCommandError, create_queue, update_queue};
#[cfg(feature = "namespace-bootstrap-fixture")]
pub use storage::encryption::catalog::{GroupIndexSecret, NamespaceCatalog};
pub use storage::encryption::catalog::{Queue, QueueCatalog};

#[cfg(test)]
mod tests;
