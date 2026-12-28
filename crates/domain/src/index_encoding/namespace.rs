//! Non-serving, typed namespace fixtures.
#[cfg(feature = "namespace-queue-commands-fixture")]
mod commands;
#[cfg(any(
    feature = "namespace-queue-commands-fixture",
    feature = "namespace-voter-decisions-fixture"
))]
mod selection;
#[cfg(feature = "namespace-voter-decisions-fixture")]
pub mod voter;
#[cfg(feature = "namespace-queue-commands-fixture")]
pub use commands::{QueueCommandError, create_queue, update_queue};
#[cfg(all(test, feature = "namespace-queue-commands-fixture"))]
pub(crate) use selection::measured_prepare;
#[cfg(feature = "namespace-bootstrap-fixture")]
pub use storage::encryption::catalog::{GroupIndexSecret, NamespaceCatalog};
pub use storage::encryption::catalog::{Queue, QueueCatalog};

#[cfg(test)]
mod tests;
