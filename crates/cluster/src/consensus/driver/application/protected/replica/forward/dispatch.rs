//! One protected queue, with a trusted clock per voter in input order.
//! Run each service and Raft owner concurrently. Raft ticks automatically
//! at the normal driver cadence. Finish each service before retiring its peer.

use super::*;
use crate::consensus::driver::primary::{PrimaryError, PrimaryRouter};

pub async fn bootstrap(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; 3],
    clocks: [PrimaryClock; 3],
) -> Result<[Owner; 3], DriverError> {
    start(
        placement,
        entity,
        addresses,
        inputs,
        Intent::Bootstrap,
        Some(clocks),
    )
    .await
}

/// A restarted pair can rejoin its third voter but cannot serve requests yet.
pub async fn restart<const N: usize>(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; N],
    clocks: [PrimaryClock; N],
) -> Result<[Owner; N], DriverError> {
    start(
        placement,
        entity,
        addresses,
        inputs,
        Intent::Restart,
        Some(clocks),
    )
    .await
}

pub async fn rejoin(
    active: [&Control; 2],
    input: Input<'_>,
    clock: PrimaryClock,
) -> Result<Owner, DriverError> {
    rejoin_inner(active, input, Some(clock)).await
}

/// The first control is the sole ingress. Other controls prove membership
/// at construction; the router never retains their submission handles.
pub fn router(voters: [&Control; 3]) -> Result<PrimaryRouter, PrimaryError> {
    let ingress = voters[0];
    let cohort = &ingress.endpoint.cohort;
    let enabled = cohort
        .dispatch
        .as_ref()
        .ok_or(PrimaryError::PlacementMismatch)?;
    let mut ids = voters.map(Control::id);
    ids.sort_unstable();
    let identity = ingress.replica.group.placement.identity();
    if ids != identity.voters().each_ref().map(|v| v.id)
        || voters
            .iter()
            .any(|v| !Arc::ptr_eq(cohort, &v.endpoint.cohort))
    {
        return Err(PrimaryError::PlacementMismatch);
    }
    for voter in voters {
        voter.live().map_err(|_| PrimaryError::Unavailable)?;
    }
    enabled.get_or_init(|| ());
    Ok(PrimaryRouter::protected_forward(ingress.clone()))
}

#[cfg(test)]
#[derive(Default)]
pub(in crate::consensus::driver) struct Proof {
    pub handoffs: std::sync::atomic::AtomicUsize,
    pub submissions: std::sync::atomic::AtomicUsize,
    pub cancelled: std::sync::atomic::AtomicUsize,
    pub refused: std::sync::atomic::AtomicUsize,
    pub lose_reply: std::sync::atomic::AtomicBool,
    pub stall_reply: std::sync::atomic::AtomicBool,
    pub stalled: tokio::sync::Notify,
}

#[cfg(test)]
pub(in crate::consensus::driver) enum Frame {
    Observe,
    Read(crate::consensus::driver::primary::ReadQuery),
    Mutation(Vec<u8>),
}
