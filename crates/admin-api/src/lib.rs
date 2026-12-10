#![forbid(unsafe_code)]

#[cfg(test)]
extern crate self as admin_api;

pub mod atom;
pub mod native_rules;
pub mod policy_admin;
pub mod rpc;
mod service;
pub mod transport;
#[cfg(feature = "workload-tls")]
pub mod workload;

/// Generated v1 protobuf clients, servers and messages, separate from the typed API.
pub mod wire {
    pub use crate::native_rules::RuleCreateCorrelation;
    tonic::include_proto!("switchyard.admin.v1");
}

use domain::{EntityPath, NamespaceName, PlacementGroupId};
use serde::{Deserialize, Serialize};

pub use service::{
    CreateEntityRequest, EntityAddress, EntityBackend, EntityGeneration, EntityLifecycleRequest,
    EntityOptions, EntityPage, EntityProfile, EntityRetirementOutcome, EntityService, EntityTarget,
    EntityUpdateOptions, GetEntityRequest, LIFECYCLE_EPOCH_BYTES, ListEntitiesRequest,
    ServiceError, UnsupportedFeature,
};

pub const PROTOBUF_PACKAGE: &str = "switchyard.admin.v1";
pub const ADMIN_TLS_PORT: u16 = 9443;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Queue,
    Topic,
    Subscription,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EntityDefinition {
    pub namespace: NamespaceName,
    pub path: EntityPath,
    pub profile: EntityProfile,
    /// Unavailable on the local broker, not an inferred placement.
    pub placement_group_id: Option<PlacementGroupId>,
    /// Entity capacity, not the profile's per-message limit. Unavailable locally.
    pub max_size_bytes: Option<u64>,
    /// Runtime usage is unavailable locally, including for an empty entity.
    pub used_logical_bytes: Option<u64>,
}
