//! One mutually authenticated compatibility exchange per TLS stream. The
//! preface carries no original. Startup probes cannot be upgraded into frames.

use std::sync::Arc;

use auth::workload::AdmittedWorkloadStream;
use domain::EntityPath;
use raft::eraftpb::{Message, MessageType};
use storage::encryption::ROTATING_APPLICATION_PROFILE;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, timeout_at},
};

use super::{
    FrameCodec, RaftTls, TransportError,
    protected::{AdmittedEndpoint, AdmittedListener, CLAIM_BYTES},
};
use crate::{
    consensus::{ConsensusIdentity, driver::application::protected::check_entries},
    protected_peer::Claim,
};

const PROBE: &[u8; 4] = b"SWPQ";
const FRAME: &[u8; 4] = b"SWPF";
const SIZE: usize = 4 + CLAIM_BYTES;

pub(super) struct Endpoint {
    tls: RaftTls,
    claim: Claim,
    identity: ConsensusIdentity,
    entity: EntityPath,
}

impl Endpoint {
    // Encode the expected peer using the exact same opened compatibility
    // fields. Only the configured voter ID is allowed to differ.
    fn preface(&self, kind: &[u8; 4], voter: u64) -> Vec<u8> {
        let mut wire = Vec::with_capacity(SIZE);
        wire.extend_from_slice(kind);
        Claim {
            voter,
            ..self.claim
        }
        .append(&mut wire);
        wire
    }

    pub(super) async fn send(
        &self,
        stream: TcpStream,
        peer: u64,
        deadline: Instant,
        frame: Option<&[u8]>,
    ) -> Result<(), TransportError> {
        let mut tls = self.tls.connect(stream, peer, deadline).await?;
        let kind = if frame.is_some() { FRAME } else { PROBE };
        tls.write_all(&self.preface(kind, self.claim.voter)).await?;
        tls.flush().await?;
        let mut reply = [0; SIZE];
        tls.read_exact(&mut reply).await?;
        if self.claim.voter == peer || self.preface(kind, peer) != reply {
            return Err(TransportError::ProtectedPeer);
        }
        tls.ensure_live().map_err(|_| TransportError::Tls)?;
        if let Some(bytes) = frame {
            if Instant::now() >= deadline {
                return Err(TransportError::Deadline);
            }
            tls.write_all(bytes).await?;
            tls.flush().await?;
            tls.ensure_live().map_err(|_| TransportError::Tls)?;
        }
        if Instant::now() >= deadline {
            return Err(TransportError::Deadline);
        }
        Ok(())
    }

    pub(super) async fn accept(
        &self,
        stream: TcpStream,
        deadline: Instant,
        preparing_for: Option<u64>,
    ) -> Result<(AdmittedWorkloadStream<TcpStream>, u64, bool), TransportError> {
        let (mut tls, source) = self.tls.accept(stream, deadline).await?;
        if source == self.claim.voter || preparing_for.is_some_and(|id| source != id) {
            return Err(TransportError::Identity);
        }
        let mut request = [0; SIZE];
        tls.read_exact(&mut request).await?;
        let probe = request.starts_with(PROBE);
        let kind = if probe { PROBE } else { FRAME };
        if (!probe && preparing_for.is_some()) || self.preface(kind, source) != request {
            return Err(TransportError::ProtectedPeer);
        }
        tls.peer()
            .ok_or(TransportError::Tls)?
            .ensure_live()
            .map_err(|_| TransportError::Tls)?;
        tls.write_all(&self.preface(kind, self.claim.voter)).await?;
        tls.flush().await?;
        tls.peer()
            .ok_or(TransportError::Tls)?
            .ensure_live()
            .map_err(|_| TransportError::Tls)?;
        Ok((tls, source, probe))
    }

    pub(super) fn check_message(&self, message: &Message) -> Result<(), TransportError> {
        if message.get_msg_type() == MessageType::MsgPropose {
            return Err(TransportError::Unsupported);
        }
        if message.get_msg_type() == MessageType::MsgAppend {
            check_entries(self.identity.namespace(), &self.entity, &message.entries)
                .map_err(|_| TransportError::Unsupported)?;
        }
        Ok(())
    }
}

pub(crate) struct Listener {
    listener: TcpListener,
    endpoint: Endpoint,
}

pub(crate) async fn validate(tls: &RaftTls, codec: &FrameCodec) -> Result<(), TransportError> {
    tls.validate(codec).await
}

impl Listener {
    pub(crate) fn new(
        listener: TcpListener,
        tls: RaftTls,
        identity: &ConsensusIdentity,
        entity: &EntityPath,
        claim: Claim,
    ) -> Result<Self, TransportError> {
        let addr = listener.local_addr()?;
        if !addr.ip().is_loopback()
            || !identity
                .voters()
                .iter()
                .any(|v| v.id == claim.voter && v.endpoint == addr)
            || claim.group != identity.fingerprint()
            || claim.profile != ROTATING_APPLICATION_PROFILE
        {
            return Err(TransportError::Identity);
        }
        Ok(Self {
            listener,
            endpoint: Endpoint {
                tls,
                claim,
                identity: identity.clone(),
                entity: entity.clone(),
            },
        })
    }

    async fn probe(&self, peer: u64, deadline: Instant) -> Result<(), TransportError> {
        let voter = self
            .endpoint
            .identity
            .voters()
            .iter()
            .find(|v| v.id == peer)
            .ok_or(TransportError::Identity)?;
        let stream = TcpStream::connect(voter.endpoint).await?;
        self.endpoint.send(stream, peer, deadline, None).await
    }

    fn admit(self) -> AdmittedListener {
        AdmittedListener {
            listener: self.listener,
            endpoint: AdmittedEndpoint::Tls(Arc::new(self.endpoint)),
        }
    }

    pub(crate) async fn rejoin(
        self,
        active: [u64; 2],
        deadline: Instant,
    ) -> Result<AdmittedListener, TransportError> {
        timeout_at(deadline, async {
            for peer in active {
                self.probe(peer, deadline).await?;
            }
            Ok(self.admit())
        })
        .await
        .map_err(|_| TransportError::Deadline)?
    }
}

/// At most one directed exchange in flight, including its matching accept.
/// No background work or replacement listener survives cancellation.
pub(crate) async fn admit(
    listeners: Vec<Listener>,
    deadline: Instant,
) -> Result<Vec<AdmittedListener>, TransportError> {
    timeout_at(deadline, async {
        for (i, from) in listeners.iter().enumerate() {
            for (j, to) in listeners.iter().enumerate() {
                if i == j {
                    continue;
                }
                let receive = async {
                    let (stream, _) = to.listener.accept().await?;
                    to.endpoint
                        .accept(stream, deadline, Some(from.endpoint.claim.voter))
                        .await?;
                    Ok(())
                };
                tokio::try_join!(from.probe(to.endpoint.claim.voter, deadline), receive)?;
            }
        }
        Ok(listeners.into_iter().map(Listener::admit).collect())
    })
    .await
    .map_err(|_| TransportError::Deadline)?
}
