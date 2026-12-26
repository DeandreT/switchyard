use std::sync::Arc;

use auth::{
    policy_admin::transport::{AdmittedForwardClientStream, PreparedForwardClientTls},
    workload::{AdmittedWorkloadStream, PreparedWorkloadTls, WorkloadError},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, duplex},
    time::Instant,
};

use super::{FrameCodec, TransportError, frame::allocation_charge};
use crate::consensus::ConsensusIdentity;

pub const RAFT_ALPN: &[u8] = b"switchyard-raft/1";
pub const PROTECTED_FORWARD_ALPN: &[u8] = b"switchyard-protected-forward/1";
// Logical reservation for TLS buffers and handshake state, in addition to
// frame accounting. Connection limits also apply before authentication.
pub(super) const IO_BYTES: usize = 256 * 1024;

#[derive(Clone, Eq, PartialEq)]
pub struct VoterTrust {
    pub id: u64,
    pub server_dns: String,
    pub principal: String,
}

/// Placement is pinned to the whole persisted identity, including endpoints.
#[derive(Clone, Eq, PartialEq)]
pub struct VoterPlacement {
    identity: ConsensusIdentity,
    voters: [VoterTrust; 3],
}

impl VoterPlacement {
    pub fn new(
        identity: ConsensusIdentity,
        mut voters: [VoterTrust; 3],
    ) -> Result<Self, TransportError> {
        for (i, voter) in voters.iter().enumerate() {
            if !identity.voters().iter().any(|v| v.id == voter.id)
                || voters[..i].iter().any(|v| {
                    v.id == voter.id
                        || v.principal == voter.principal
                        || v.server_dns.eq_ignore_ascii_case(&voter.server_dns)
                })
            {
                return Err(TransportError::Identity);
            }
        }
        voters.sort_by_key(|v| v.id);
        Ok(Self { identity, voters })
    }

    pub fn voter(&self, id: u64) -> Result<&VoterTrust, TransportError> {
        self.voters
            .iter()
            .find(|v| v.id == id)
            .ok_or(TransportError::Identity)
    }

    pub fn identity(&self) -> &ConsensusIdentity {
        &self.identity
    }
}

#[derive(Clone)]
pub struct RaftTls(Arc<Endpoint>);

/// Local credentials only. No listener, membership claim or storage authority.
pub struct PreparedVoterTls {
    _raft: RaftTls,
    _forward: RaftTls,
}

impl PreparedVoterTls {
    pub async fn prepare(
        placement: &VoterPlacement,
        local: u64,
        raft: (PreparedWorkloadTls, PreparedForwardClientTls),
        forward: (PreparedWorkloadTls, PreparedForwardClientTls),
    ) -> Result<Self, TransportError> {
        let codec = FrameCodec::new(
            placement.identity().clone(),
            local,
            super::TransportLimits::default(),
        )?;
        Ok(Self {
            _raft: Self::raft(placement, &codec, raft).await?,
            _forward: Self::forward(placement, &codec, forward).await?,
        })
    }

    pub(crate) async fn raft(
        placement: &VoterPlacement,
        codec: &FrameCodec,
        (server, client): (PreparedWorkloadTls, PreparedForwardClientTls),
    ) -> Result<RaftTls, TransportError> {
        let tls = RaftTls::new(placement.clone(), server, client)?;
        tls.validate(codec).await?;
        Ok(tls)
    }

    pub(crate) async fn forward(
        placement: &VoterPlacement,
        codec: &FrameCodec,
        (server, client): (PreparedWorkloadTls, PreparedForwardClientTls),
    ) -> Result<RaftTls, TransportError> {
        let tls = RaftTls::new(placement.clone(), server, client)?;
        tls.validate_local(
            codec.local_id(),
            PROTECTED_FORWARD_ALPN,
            Instant::now() + codec.limits().io_timeout,
        )
        .await?;
        Ok(tls)
    }
}

struct Endpoint {
    placement: VoterPlacement,
    server: PreparedWorkloadTls,
    client: PreparedForwardClientTls,
}

fn rejected(error: WorkloadError) -> TransportError {
    match error {
        WorkloadError::DeadlineExpired => TransportError::Deadline,
        _ => TransportError::Tls,
    }
}

impl RaftTls {
    pub(crate) fn placement(&self) -> &VoterPlacement {
        &self.0.placement
    }

    /// Both local leaves must identify the same voter. Configure all three
    /// principals (including self) in the mandatory workload policy.
    pub fn new(
        placement: VoterPlacement,
        server: PreparedWorkloadTls,
        client: PreparedForwardClientTls,
    ) -> Result<Self, TransportError> {
        if !server.requires_client_certificate()
            || placement.voters.iter().any(|v| {
                !client.valid_destination(&v.server_dns, &v.principal)
                    || !server.has_principal_binding(&v.principal)
            })
        {
            return Err(TransportError::Tls);
        }
        Ok(Self(Arc::new(Endpoint {
            placement,
            server,
            client,
        })))
    }

    pub(crate) async fn validate(&self, codec: &FrameCodec) -> Result<(), TransportError> {
        if self.0.placement.identity() != codec.identity() {
            return Err(TransportError::Identity);
        }
        let limits = codec.limits();
        let charge = allocation_charge(limits.max_frame_bytes, limits.max_entries)? + IO_BYTES;
        if limits.per_peer_bytes < charge || limits.max_bytes - limits.per_peer_bytes < charge {
            return Err(TransportError::Limit("Raft TLS buffers"));
        }
        // Exercise both configured keys and chains before binding or opening
        // storage, including on reopen. No peer network or task is needed.
        self.validate_local(
            codec.local_id(),
            RAFT_ALPN,
            Instant::now() + limits.io_timeout,
        )
        .await
    }

    pub(crate) async fn validate_local(
        &self,
        local: u64,
        alpn: &[u8],
        deadline: Instant,
    ) -> Result<(), TransportError> {
        let (a, b) = duplex(64 * 1024);
        let ((_, source), _) = tokio::try_join!(
            self.accept_protocol(a, alpn, deadline),
            self.connect_protocol(b, local, alpn, deadline)
        )?;
        if source != local {
            return Err(TransportError::Tls);
        }
        Ok(())
    }

    pub(super) async fn accept<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
        deadline: Instant,
    ) -> Result<(AdmittedWorkloadStream<I>, u64), TransportError> {
        self.accept_protocol(io, RAFT_ALPN, deadline).await
    }

    pub(crate) async fn accept_protocol<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
        alpn: &[u8],
        deadline: Instant,
    ) -> Result<(AdmittedWorkloadStream<I>, u64), TransportError> {
        let stream = self
            .0
            .server
            .accept_before(io, deadline)
            .await
            .map_err(rejected)?;
        if stream.alpn_protocol() != Some(alpn) {
            return Err(TransportError::Tls);
        }
        let peer = stream.peer().ok_or(TransportError::Tls)?;
        peer.ensure_live().map_err(rejected)?;
        let voter = self
            .0
            .placement
            .voters
            .iter()
            .find(|v| v.principal == peer.principal())
            .ok_or(TransportError::Tls)?;
        Ok((stream, voter.id))
    }

    pub(super) async fn connect<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
        destination: u64,
        deadline: Instant,
    ) -> Result<AdmittedForwardClientStream<I>, TransportError> {
        self.connect_protocol(io, destination, RAFT_ALPN, deadline)
            .await
    }

    pub(crate) async fn connect_protocol<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
        destination: u64,
        alpn: &[u8],
        deadline: Instant,
    ) -> Result<AdmittedForwardClientStream<I>, TransportError> {
        let voter = self.0.placement.voter(destination)?;
        let stream = self
            .0
            .client
            .connect_before(io, &voter.server_dns, &voter.principal, deadline)
            .await
            .map_err(rejected)?;
        if stream.alpn_protocol() != Some(alpn) {
            return Err(TransportError::Tls);
        }
        stream.ensure_live().map_err(rejected)?;
        Ok(stream)
    }
}
