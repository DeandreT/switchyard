//! Non-serving, typed namespace fixtures. Neither admits commands.
#[cfg(feature = "namespace-bootstrap-fixture")]
pub use storage::encryption::catalog::{GroupIndexSecret, NamespaceCatalog};
pub use storage::encryption::catalog::{Queue, QueueCatalog};

#[cfg(test)]
mod tests;
