//! Canonical catalog values and addresses shared by the domain and storage.

pub mod codec;
pub mod head;
pub mod identifier;
pub mod keys;
pub mod queue;
mod time;

pub use identifier::{EntityPath, NamespaceName};
pub use queue::{QueueCapacity, QueueConfig, QueueCounters};
pub use time::Timestamp;
