use std::net::SocketAddr;

use auth::{policy_admin::transport::PreparedForwardClientTls, workload::PreparedWorkloadTls};
use storage::ConsensusBackend;

use super::{ForwardError, ForwardOwner, ForwardPlacement, PrimaryReplica, PrimaryRouter, RaftTls};
use crate::consensus::driver::{
    DriverError, DriverOptions,
    application::ApplicationLimits,
    primary::{PrimaryClock, PrimaryOwner},
};

#[derive(Debug, thiserror::Error)]
pub enum OrdinaryVoterError {
    #[error(transparent)]
    Driver(#[from] DriverError),
    #[error(transparent)]
    Forward(#[from] ForwardError),
}

/// One ordinary voter. Raft supplies the only trusted placement; forwarding
/// addresses follow its sorted voter order. Preparation performs no network I/O.
pub struct PreparedOrdinaryVoter {
    local: u64,
    raft: RaftTls,
    forward: ForwardPlacement,
    options: DriverOptions,
    limits: ApplicationLimits,
}

impl PreparedOrdinaryVoter {
    pub async fn prepare(
        local: u64,
        raft: RaftTls,
        addresses: [SocketAddr; 3],
        server: PreparedWorkloadTls,
        client: PreparedForwardClientTls,
        options: DriverOptions,
        limits: ApplicationLimits,
    ) -> Result<Self, OrdinaryVoterError> {
        let placement = raft.placement();
        let codec = options.validate(placement.identity(), local)?;
        limits.validate(&options).map_err(DriverError::from)?;
        let forward = ForwardPlacement::new_tls(placement.clone(), addresses, server, client)?;
        raft.validate(&codec).await.map_err(DriverError::from)?;
        forward.validate_local(local).await?;
        Ok(Self {
            local,
            raft,
            forward,
            options,
            limits,
        })
    }

    /// Reserve both live sockets before invoking the factory. The caller owns
    /// both service loops and must finish forwarding before retiring the replica.
    pub async fn bind<B: ConsensusBackend>(
        self,
        clock: PrimaryClock,
        fresh: bool,
        factory: impl FnOnce() -> Result<B, storage::StorageError>,
    ) -> Result<(PrimaryOwner, PrimaryReplica, ForwardOwner, PrimaryRouter), OrdinaryVoterError>
    {
        // Each owner rechecks its live credentials if preparation was held.
        let listener = self.forward.bind(self.local).await?;
        let (owner, replica) = PrimaryOwner::bind_tls(
            self.raft.placement().identity().clone(),
            self.local,
            self.options,
            self.limits,
            clock,
            fresh,
            self.raft,
            factory,
        )
        .await?;
        #[cfg(feature = "consensus-driver-testkit")]
        let (forward, router) =
            listener.attach_partition(replica.clone(), owner.network_control())?;
        #[cfg(not(feature = "consensus-driver-testkit"))]
        let (forward, router) = listener.attach(replica.clone())?;
        Ok((owner, replica, forward, router))
    }
}
