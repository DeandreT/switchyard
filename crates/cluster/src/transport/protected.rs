//! Fixture-only authenticated one-frame connections. Authentication does not
//! encrypt the loopback wire and does not acknowledge remote persistence.

use std::{array, sync::Arc, time::Duration};

use ring::{digest, hmac, rand::SecureRandom};
use storage::encryption::{APPLICATION_PROFILE, ROTATING_APPLICATION_PROFILE};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, timeout_at},
};

use super::TransportError;
use crate::{
    consensus::ConsensusIdentity,
    protected_peer::{Claim, LinkKey, require_independent_keys},
};

const MAGIC: &[u8; 4] = b"SWPA";
pub(super) const CLAIM_BYTES: usize = 76;
pub(super) const TAG_BYTES: usize = 32;
const HELLO_BYTES: usize = 4 + CLAIM_BYTES + 32;
// Fixed scratch/transcript reservation beyond the normal frame charge.
pub(super) const IO_BYTES: usize = 1024;

/// Both dimensions are in configured voter order: row is local, column remote.
pub type GroupKeys = [[Option<Arc<LinkKey>>; 3]; 3];

#[derive(Clone, Copy)]
pub(crate) enum StoreProfile {
    Fixed,
    Rotating,
}

impl StoreProfile {
    fn marker(self) -> u32 {
        match self {
            Self::Fixed => APPLICATION_PROFILE,
            Self::Rotating => ROTATING_APPLICATION_PROFILE,
        }
    }
}

pub(super) struct Endpoint {
    claim: Claim,
    profile: StoreProfile,
    voter_ids: [u64; 3],
    keys: [Option<Arc<LinkKey>>; 3],
}

/// A listener can enter the retained driver only after the complete startup
/// exchange. Its own claim and credentials are reused on every new connection.
pub(crate) struct AdmittedListener {
    pub(super) listener: TcpListener,
    pub(super) endpoint: AdmittedEndpoint,
}

pub(super) enum AdmittedEndpoint {
    Fixture(Arc<Endpoint>),
    Tls(Arc<super::protected_tls::Endpoint>),
}

pub(crate) async fn admit_group(
    identity: &ConsensusIdentity,
    listeners: [TcpListener; 3],
    claims: [Claim; 3],
    keys: GroupKeys,
    timeout: Duration,
    profile: StoreProfile,
) -> Result<[AdmittedListener; 3], TransportError> {
    let deadline = Instant::now() + timeout;
    let group = identity.fingerprint();
    let voters = identity.voters();
    let voter_ids = array::from_fn(|i| voters[i].id);
    require_independent_keys(array::from_fn(|i| {
        array::from_fn(|j| keys[i][j].as_deref())
    }))
    .map_err(|_| TransportError::ProtectedPeer)?;
    for i in 0..3 {
        if claims[i].group != group
            || claims[i].voter != voter_ids[i]
            || !voters[i].endpoint.ip().is_loopback()
            || listeners[i].local_addr()? != voters[i].endpoint
        {
            return Err(TransportError::Identity);
        }
        if claims[i].profile != profile.marker() {
            return Err(TransportError::ProtectedPeer);
        }
    }
    let mut endpoints = claims.into_iter().zip(keys).map(|(claim, keys)| Endpoint {
        claim,
        profile,
        voter_ids,
        keys,
    });
    let endpoints: [Endpoint; 3] = array::from_fn(|_| endpoints.next().expect("three voters"));
    // The actual listeners do all six directed proofs before any RawNode or
    // application proposal handle exists. These connections carry no frame.
    for from in 0..3 {
        for to in 0..3 {
            if from == to {
                continue;
            }
            timeout_at(deadline, async {
                let send = async {
                    let mut stream = TcpStream::connect(voters[to].endpoint).await?;
                    endpoints[from].connect(&mut stream, voter_ids[to]).await?;
                    Ok::<_, TransportError>(())
                };
                let receive = async {
                    let (mut stream, _) = listeners[to].accept().await?;
                    let auth = endpoints[to].accept(&mut stream).await?;
                    if auth.source != voter_ids[from] {
                        return Err(TransportError::ProtectedPeer);
                    }
                    Ok(())
                };
                tokio::try_join!(send, receive)
            })
            .await
            .map_err(|_| TransportError::Deadline)??;
        }
    }
    let mut admitted = listeners
        .into_iter()
        .zip(endpoints)
        .map(|(listener, endpoint)| AdmittedListener {
            listener,
            endpoint: AdmittedEndpoint::Fixture(Arc::new(endpoint)),
        });
    Ok(array::from_fn(|_| admitted.next().expect("three voters")))
}

struct Hello {
    wire: Vec<u8>,
    claim: Claim,
}

impl Hello {
    fn fresh(claim: Claim) -> Result<Self, TransportError> {
        let mut challenge = [0; 32];
        ring::rand::SystemRandom::new()
            .fill(&mut challenge)
            .map_err(|_| TransportError::ProtectedPeer)?;
        let mut wire = Vec::with_capacity(HELLO_BYTES);
        wire.extend_from_slice(MAGIC);
        claim.append(&mut wire);
        wire.extend_from_slice(&challenge);
        Ok(Self { wire, claim })
    }

    async fn read(stream: &mut TcpStream) -> Result<Self, TransportError> {
        let mut wire = vec![0; HELLO_BYTES];
        stream.read_exact(&mut wire[..4]).await?;
        if &wire[..4] != MAGIC {
            return Err(TransportError::ProtectedPeer);
        }
        stream.read_exact(&mut wire[4..]).await?;
        let claim = Claim {
            group: wire[4..36].try_into().expect("fixed hello"),
            voter: u64::from_be_bytes(wire[36..44].try_into().expect("fixed hello")),
            profile: u32::from_be_bytes(wire[44..48].try_into().expect("fixed hello")),
            epoch: wire[48..80].try_into().expect("fixed hello"),
        };
        Ok(Self { wire, claim })
    }
}

impl Endpoint {
    fn compatible(&self, remote: Claim) -> bool {
        match self.profile {
            StoreProfile::Fixed => self.claim.compatible(remote),
            StoreProfile::Rotating => {
                remote.profile == ROTATING_APPLICATION_PROFILE
                    && self.claim.group == remote.group
                    && self.claim.voter != remote.voter
                    && self.claim.epoch == remote.epoch
            }
        }
    }

    fn key(&self, peer: u64) -> Result<Arc<LinkKey>, TransportError> {
        self.voter_ids
            .iter()
            .position(|&id| id == peer && id != self.claim.voter)
            .and_then(|slot| self.keys[slot].clone())
            .ok_or(TransportError::ProtectedPeer)
    }

    pub(super) async fn connect(
        &self,
        stream: &mut TcpStream,
        peer: u64,
    ) -> Result<Authenticated, TransportError> {
        let key = self.key(peer)?;
        let source = Hello::fresh(self.claim)?;
        stream.write_all(&source.wire).await?;
        let destination = Hello::read(stream).await?;
        if destination.claim.voter != peer || !self.compatible(destination.claim) {
            return Err(TransportError::ProtectedPeer);
        }
        let auth = Authenticated::new(key, &source, &destination);
        auth.verify_hello(stream, b"destination").await?;
        stream.write_all(auth.hello_tag(b"source").as_ref()).await?;
        Ok(auth)
    }

    pub(super) async fn accept(
        &self,
        stream: &mut TcpStream,
    ) -> Result<Authenticated, TransportError> {
        let source = Hello::read(stream).await?;
        if !self.compatible(source.claim) {
            return Err(TransportError::ProtectedPeer);
        }
        let key = self.key(source.claim.voter)?;
        let destination = Hello::fresh(self.claim)?;
        let auth = Authenticated::new(key, &source, &destination);
        stream.write_all(&destination.wire).await?;
        stream
            .write_all(auth.hello_tag(b"destination").as_ref())
            .await?;
        auth.verify_hello(stream, b"source").await?;
        Ok(auth)
    }
}

pub(super) struct Authenticated {
    key: Arc<LinkKey>,
    transcript: Vec<u8>,
    pub source: u64,
}

impl Authenticated {
    fn new(key: Arc<LinkKey>, source: &Hello, destination: &Hello) -> Self {
        let mut transcript = b"switchyard/fixture/protected-raft/v1\0".to_vec();
        transcript.extend_from_slice(&source.wire);
        transcript.extend_from_slice(&destination.wire);
        Self {
            key,
            transcript,
            source: source.claim.voter,
        }
    }

    fn hello_input(&self, role: &[u8]) -> Vec<u8> {
        let mut input = self.transcript.clone();
        input.extend_from_slice(b"hello\0");
        input.extend_from_slice(role);
        input
    }

    fn hello_tag(&self, role: &[u8]) -> hmac::Tag {
        hmac::sign(&self.key.0, &self.hello_input(role))
    }

    async fn verify_hello(
        &self,
        stream: &mut TcpStream,
        role: &[u8],
    ) -> Result<(), TransportError> {
        let mut tag = [0; TAG_BYTES];
        stream.read_exact(&mut tag).await?;
        hmac::verify(&self.key.0, &self.hello_input(role), &tag)
            .map_err(|_| TransportError::ProtectedPeer)
    }

    fn frame_input(&self, parts: &[&[u8]]) -> Vec<u8> {
        // Bind the exact wire bytes without making another full frame copy.
        let mut frame = digest::Context::new(&digest::SHA256);
        for part in parts {
            frame.update(part);
        }
        let mut input = self.transcript.clone();
        input.extend_from_slice(b"frame-sha256\0");
        input.extend_from_slice(frame.finish().as_ref());
        input
    }

    pub fn frame_tag(&self, frame: &[u8]) -> hmac::Tag {
        hmac::sign(&self.key.0, &self.frame_input(&[frame]))
    }

    pub fn verify_frame(
        &self,
        header: &[u8],
        body: &[u8],
        tag: &[u8],
    ) -> Result<(), TransportError> {
        hmac::verify(&self.key.0, &self.frame_input(&[header, body]), tag)
            .map_err(|_| TransportError::ProtectedPeer)
    }
}

#[cfg(test)]
pub(crate) async fn write_test_hello(
    stream: &mut TcpStream,
    claim: Claim,
) -> Result<(), TransportError> {
    stream.write_all(&Hello::fresh(claim)?.wire).await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn send_with_mismatched_frame_tag(
    identity: &ConsensusIdentity,
    source: Claim,
    keys: [Option<Arc<LinkKey>>; 3],
    peer: u64,
    stream: &mut TcpStream,
    frames: (&[u8], &[u8]),
) -> Result<(), TransportError> {
    let endpoint = Endpoint {
        claim: source,
        profile: StoreProfile::Fixed,
        voter_ids: array::from_fn(|i| identity.voters()[i].id),
        keys,
    };
    let auth = endpoint.connect(stream, peer).await?;
    let tag = auth.frame_tag(frames.0);
    stream.write_all(frames.1).await?;
    stream.write_all(tag.as_ref()).await?;
    Ok(())
}
