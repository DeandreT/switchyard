//! Fixed-size compatibility records inside one authenticated connection.
//! A probe never returns a stream. Live callers receive the very same stream
//! only after validating the destination's independently computed READY.

use std::sync::Arc;

use auth::{
    policy_admin::transport::AdmittedForwardClientStream, workload::AdmittedWorkloadStream,
};
use sha2::{Digest, Sha256};
use storage::encryption::ROTATING_APPLICATION_PROFILE;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::Instant,
};

use super::{ALPN, Cohort, RaftTls, Replica, TransportError};
use crate::protected_peer::Claim;

const PROBE: &[u8; 4] = b"SPFQ";
const LIVE: &[u8; 4] = b"SPFL";
const ACK: &[u8; 4] = b"SPFA";
const READY: &[u8; 4] = b"SPFR";

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Probe,
    Live,
}

pub(super) enum Receiver<'a> {
    Preparing(u64),
    Live(&'a super::Control),
}

pub(super) struct Endpoint {
    tls: RaftTls,
    claim: Claim,
    pub(super) cohort: Arc<Cohort>,
}

pub(super) fn live(replica: &Replica) -> Result<(), TransportError> {
    let driver = replica.driver_status();
    let app = replica.status();
    if driver.retired
        || driver.finished
        || driver.storage_uncertain
        || driver.failure.is_some()
        || app.retired
        || app.uncertain
    {
        return Err(TransportError::Retired);
    }
    Ok(())
}

fn remaining(deadline: Instant) -> Result<(), TransportError> {
    if Instant::now() >= deadline {
        return Err(TransportError::Deadline);
    }
    Ok(())
}

impl Endpoint {
    pub(super) fn new(
        tls: RaftTls,
        claim: Claim,
        cohort: Arc<Cohort>,
    ) -> Result<Self, TransportError> {
        if claim.profile != ROTATING_APPLICATION_PROFILE
            || claim.group != tls.placement().identity().fingerprint()
        {
            return Err(TransportError::ProtectedPeer);
        }
        tls.placement().voter(claim.voter)?;
        Ok(Self { tls, claim, cohort })
    }

    pub(super) fn id(&self) -> u64 {
        self.claim.voter
    }

    #[cfg(test)]
    pub(super) fn records(&self, peer: u64) -> [[u8; 36]; 4] {
        [LIVE, READY, PROBE, ACK].map(|tag| self.record(tag, self.id(), peer))
    }

    #[cfg(test)]
    pub(super) fn mismatches(&self, peer: u64) -> [[[u8; 36]; 2]; 4] {
        // Keep the live certificates, voter IDs and incarnation unchanged.
        let mut other = Self {
            tls: self.tls.clone(),
            claim: self.claim,
            cohort: self.cohort.clone(),
        };
        let pair = |endpoint: &Self| [LIVE, READY].map(|tag| endpoint.record(tag, self.id(), peer));
        other.claim.epoch[0] ^= 1;
        let epoch = pair(&other);
        other.claim = self.claim;
        other.claim.profile ^= 1;
        let profile = pair(&other);
        other.claim = self.claim;
        other.claim.group[0] ^= 1;
        let group = pair(&other);
        other.claim = self.claim;
        Arc::make_mut(&mut other.cohort).placement[0] ^= 1;
        [epoch, profile, group, pair(&other)]
    }

    // The opened reader-v2 epoch already commits the index epoch for this
    // namespace/entity/group and the verified active wrapping version. Only
    // the voter changes when deriving the expected compatible peer record.
    fn record(&self, tag: &[u8; 4], sender: u64, recipient: u64) -> [u8; 36] {
        let mut claim = Vec::new();
        Claim {
            voter: sender,
            ..self.claim
        }
        .append(&mut claim);
        let mut digest = Sha256::new();
        digest.update(ALPN);
        digest.update(tag);
        digest.update(self.cohort.incarnation);
        digest.update(self.cohort.placement);
        digest.update(recipient.to_be_bytes());
        digest.update(claim);
        let mut record = [0; 36];
        record[..4].copy_from_slice(tag);
        record[4..].copy_from_slice(&digest.finalize());
        record
    }

    pub(super) async fn connect(
        &self,
        peer: u64,
        kind: Kind,
        deadline: Instant,
    ) -> Result<Option<AdmittedForwardClientStream<TcpStream>>, TransportError> {
        remaining(deadline)?;
        if peer == self.id() {
            return Err(TransportError::Identity);
        }
        let address = self.cohort.address(self.tls.placement(), peer)?;
        let tcp = TcpStream::connect(address).await?;
        let mut io = self.tls.connect_protocol(tcp, peer, ALPN, deadline).await?;
        let (request, response) = match kind {
            Kind::Probe => (PROBE, ACK),
            Kind::Live => (LIVE, READY),
        };
        remaining(deadline)?;
        io.write_all(&self.record(request, self.id(), peer)).await?;
        io.flush().await?;
        let mut reply = [0; 36];
        io.read_exact(&mut reply).await?;
        if reply != self.record(response, peer, self.id()) {
            return Err(TransportError::ProtectedPeer);
        }
        io.ensure_live().map_err(|_| TransportError::Tls)?;
        remaining(deadline)?;
        Ok(matches!(kind, Kind::Live).then_some(io))
    }

    pub(super) async fn accept(
        &self,
        tcp: TcpStream,
        receiver: Receiver<'_>,
        deadline: Instant,
    ) -> Result<Option<(AdmittedWorkloadStream<TcpStream>, Instant)>, TransportError> {
        remaining(deadline)?;
        let (mut io, source) = self.tls.accept_protocol(tcp, ALPN, deadline).await?;
        if source == self.id() {
            return Err(TransportError::Identity);
        }
        let mut request = [0; 36];
        io.read_exact(&mut request).await?;
        let probe = request.starts_with(PROBE);
        match receiver {
            Receiver::Preparing(expected) if !probe || source != expected => {
                return Err(TransportError::ProtectedPeer);
            }
            Receiver::Preparing(_) => (),
            Receiver::Live(control) => control.live()?,
        }
        let (tag, reply) = if probe { (PROBE, ACK) } else { (LIVE, READY) };
        if request != self.record(tag, source, self.id()) {
            return Err(TransportError::ProtectedPeer);
        }
        #[cfg(test)]
        if matches!(receiver, Receiver::Preparing(_))
            && let Ok((held, seen, resume)) = super::REVERSE_ACK.try_with(Clone::clone)
            && source == held
        {
            seen.notify_one();
            resume.notified().await;
        }
        let check = |stream: &AdmittedWorkloadStream<TcpStream>| {
            stream
                .peer()
                .ok_or(TransportError::Tls)?
                .ensure_live()
                .map_err(|_| TransportError::Tls)?;
            remaining(deadline)
        };
        check(&io)?;
        // Anchor the caller's remaining budget before READY, so network
        // latency can only shorten its original deadline.
        let sent = Instant::now();
        io.write_all(&self.record(reply, self.id(), source)).await?;
        io.flush().await?;
        check(&io)?;
        Ok((!probe).then_some((io, sent)))
    }
}
