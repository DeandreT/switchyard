//! Non-serving, typed namespace fixtures.
#[cfg(feature = "namespace-queue-commands-fixture")]
pub(crate) mod commands;
#[cfg(feature = "namespace-queue-commands-fixture")]
pub use commands::{QueueCommandError, create_queue, update_queue};
#[cfg(feature = "namespace-bootstrap-fixture")]
pub use storage::encryption::catalog::{GroupIndexSecret, NamespaceCatalog};
pub use storage::encryption::catalog::{Queue, QueueCatalog};

#[cfg(test)]
mod tests;
