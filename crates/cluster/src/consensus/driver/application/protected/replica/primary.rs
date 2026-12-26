//! Opt-in, in-process primary admission for one protected queue. The caller
//! retains the same directory fencing and shutdown duties as `super`.
use super::{
    AdmissionError, ApplicationStatus, DriverError, DriverStatus, EntityPath, ProtectedRaftPeer,
    Receipt, Replica, VoterInput, VoterPlacement,
};
use crate::consensus::driver::primary::{PrimaryClock, PrimaryError, PrimaryRouter};
use std::sync::Arc;

/// Lifecycle control only. There is no raw submission or ordinary reopen path.
///
/// ```compile_fail
/// use cluster::consensus::driver::application::protected::replica::primary::Control;
/// fn submit(c: Control) { let _ = c.submit(vec![1], vec![], 1); }
/// ```
#[derive(Clone)]
pub struct Control(Replica);

impl Control {
    pub fn id(&self) -> u64 {
        self.0.id()
    }
    pub fn campaign(&self) -> Result<Receipt<()>, AdmissionError> {
        self.0.campaign()
    }
    pub fn tick(&self) -> Result<Receipt<()>, AdmissionError> {
        self.0.tick()
    }
    pub fn status(&self) -> ApplicationStatus {
        self.0.status()
    }
    pub fn driver_status(&self) -> DriverStatus {
        self.0.driver_status()
    }
    pub fn retire(&self) {
        self.0.retire();
    }
}

pub type Owner = (ProtectedRaftPeer, Control);

fn attach((mut peer, replica): super::Owner, clock: PrimaryClock) -> Owner {
    peer.0.set_primary_clock(clock);
    (peer, Control(replica))
}

/// Bootstrap all three empty roots. Clocks follow caller input order.
pub async fn bootstrap(
    placement: VoterPlacement,
    entity: EntityPath,
    voters: [VoterInput<'_>; 3],
    clocks: [PrimaryClock; 3],
) -> Result<[Owner; 3], DriverError> {
    let owners = super::bootstrap(placement, entity, voters).await?;
    Ok(attach_all(owners, clocks))
}

/// Restart two or three initialized roots under the same attestations as
/// [`super::restart`]. A retained pair must rejoin its third before routing.
pub async fn restart<const N: usize>(
    placement: VoterPlacement,
    entity: EntityPath,
    voters: [VoterInput<'_>; N],
    clocks: [PrimaryClock; N],
) -> Result<[Owner; N], DriverError> {
    let owners = super::restart(placement, entity, voters).await?;
    Ok(attach_all(owners, clocks))
}

fn attach_all<const N: usize>(owners: [super::Owner; N], clocks: [PrimaryClock; N]) -> [Owner; N] {
    let mut clocks = clocks.into_iter();
    owners.map(|owner| attach(owner, clocks.next().expect("one clock per voter")))
}

pub async fn rejoin(
    active: [&Control; 2],
    voter: VoterInput<'_>,
    clock: PrimaryClock,
) -> Result<Owner, DriverError> {
    let owner = super::rejoin(active.map(|control| &control.0), voter).await?;
    Ok(attach(owner, clock))
}

/// The first voter is the ingress. Identical placement metadata cannot join
/// controls from separate admissions, even across restarts of the same roots.
pub fn router(voters: [&Control; 3]) -> Result<PrimaryRouter, PrimaryError> {
    let replicas = voters.map(|control| &control.0);
    let group = &replicas[0].group;
    if replicas.iter().any(|r| !Arc::ptr_eq(group, &r.group)) {
        return Err(PrimaryError::PlacementMismatch);
    }
    super::live(replicas).map_err(|_| PrimaryError::Unavailable)?;
    PrimaryRouter::protected(
        group.placement.identity().clone(),
        replicas.map(|r| r.handle.clone()),
        replicas[0].id(),
        group.entity.clone(),
    )
}
