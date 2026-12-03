//! In-process protected peer admission witness. Pairwise keys model a trusted
//! fixture's authenticated connections; no socket, Raft driver, or server can
//! negotiate this protection through the ordinary transport.

use ring::{hmac, rand::SecureRandom};
use storage::encryption::APPLICATION_PROFILE;
use thiserror::Error;

use crate::{
    consensus::ConsensusIdentity,
    protected_application::{ApplicationError, ProtectedApplication},
};

const VOTERS: usize = 3;
const VERSION: u8 = 1;

/// Ephemeral authentication material supplied separately to both ends of one
/// isolated pair. It is independent of wrapping and index secrets.
pub struct LinkKey(pub(crate) hmac::Key);

impl LinkKey {
    pub fn generate() -> Result<Self, PeerError> {
        hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map(Self)
            .map_err(|_| PeerError::Entropy)
    }
}

/// Row = local voter, column = remote voter, both in configured voter order.
pub type LinkKeys<'a> = [[Option<&'a LinkKey>; VOTERS]; VOTERS];
const PAIRS: [(usize, usize); 3] = [(0, 1), (0, 2), (1, 2)];

pub(crate) fn require_independent_keys(keys: LinkKeys<'_>) -> Result<(), PeerError> {
    // Private generated key handles can be shared within one pair only.
    for (i, &(left, right)) in PAIRS.iter().enumerate() {
        let endpoints = [keys[left][right], keys[right][left]];
        for &(other_left, other_right) in &PAIRS[..i] {
            let other = [keys[other_left][other_right], keys[other_right][other_left]];
            if endpoints.into_iter().flatten().any(|key| {
                other
                    .into_iter()
                    .flatten()
                    .any(|other| std::ptr::eq(key, other))
            }) {
                return Err(PeerError::Authentication);
            }
        }
    }
    Ok(())
}

#[derive(Debug, Error)]
pub enum PeerError {
    #[error(transparent)]
    Application(#[from] ApplicationError),
    #[error("protected peer fixture does not have the exact compatible voter set")]
    Incompatible,
    #[error("protected peer fixture authentication or challenge did not verify")]
    Authentication,
    #[error("original is outside the permitted local peer sequence")]
    Sequence,
    #[error("could not generate a fresh fixture challenge")]
    Entropy,
}

#[derive(Clone, Copy)]
pub(crate) struct Claim {
    pub group: [u8; 32],
    pub voter: u64,
    pub profile: u32,
    pub epoch: [u8; 32],
}

impl Claim {
    fn read(owner: &ProtectedApplication) -> Result<Self, PeerError> {
        let (group, voter, profile, epoch) = owner.peer_claim()?;
        Ok(Self {
            group,
            voter,
            profile,
            epoch,
        })
    }

    pub(crate) fn append(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.group);
        bytes.extend_from_slice(&self.voter.to_be_bytes());
        bytes.extend_from_slice(&self.profile.to_be_bytes());
        bytes.extend_from_slice(&self.epoch);
    }

    pub(crate) fn compatible(self, other: Self) -> bool {
        self.voter != other.voter
            && self.group == other.group
            && self.profile == APPLICATION_PROFILE
            && other.profile == APPLICATION_PROFILE
            && self.epoch == other.epoch
    }
}

type Challenge = [u8; 32];
type Challenges = [Challenge; VOTERS];

fn transcript(from: Claim, to: Claim, source: Challenge, destination: Challenge) -> Vec<u8> {
    let mut bytes = b"switchyard/fixture/protected-peer/hello\0".to_vec();
    bytes.push(VERSION);
    from.append(&mut bytes);
    to.append(&mut bytes);
    bytes.extend_from_slice(&source);
    bytes.extend_from_slice(&destination);
    bytes
}

fn valid_hello(
    from: Claim,
    to: Claim,
    source: Challenge,
    destination: Challenge,
    tag: &hmac::Tag,
    receiver: &LinkKey,
) -> Result<(), PeerError> {
    let bytes = transcript(from, to, source, destination);
    hmac::verify(&receiver.0, &bytes, tag.as_ref()).map_err(|_| PeerError::Authentication)?;
    if !from.compatible(to) {
        return Err(PeerError::Incompatible);
    }
    Ok(())
}

/// One complete authenticated compatibility round, holding exclusive borrows
/// of all three validated local owners. A partial round never returns a
/// capability. Dropping it invalidates its authenticated frame context.
pub struct ProtectedPeers<'a, 'keys> {
    owners: [&'a mut ProtectedApplication; VOTERS],
    keys: LinkKeys<'keys>,
    claims: [Claim; VOTERS],
    challenges: Challenges,
}

struct OriginalFrame {
    ordinal: u64,
    bytes: Vec<u8>,
    context: Vec<u8>,
    tag: hmac::Tag,
}

fn frame_input(
    from: Claim,
    to: Claim,
    source: Challenge,
    destination: Challenge,
    ordinal: u64,
    bytes: &[u8],
    context: &[u8],
) -> Vec<u8> {
    let mut input = transcript(from, to, source, destination);
    input.extend_from_slice(b"\0original\0");
    input.extend_from_slice(&ordinal.to_be_bytes());
    for field in [bytes, context] {
        input.extend_from_slice(&(field.len() as u32).to_be_bytes());
        input.extend_from_slice(field);
    }
    input
}

impl<'a, 'keys> ProtectedPeers<'a, 'keys> {
    pub fn admit(
        identity: &ConsensusIdentity,
        owners: [&'a mut ProtectedApplication; VOTERS],
        keys: LinkKeys<'keys>,
    ) -> Result<Self, PeerError> {
        let claims = [
            Claim::read(owners[0])?,
            Claim::read(owners[1])?,
            Claim::read(owners[2])?,
        ];
        let mut challenges = [[0; 32]; VOTERS];
        let rng = ring::rand::SystemRandom::new();
        for challenge in &mut challenges {
            rng.fill(challenge).map_err(|_| PeerError::Entropy)?;
        }
        let group = identity.fingerprint();
        for (i, claim) in claims.iter().enumerate() {
            if claim.group != group || claim.voter != identity.voters()[i].id {
                return Err(PeerError::Incompatible);
            }
        }
        require_independent_keys(keys)?;
        // Each end proves knowledge of its injected pairwise connection key
        // over both independently obtained challenges and both exact claims.
        for source in 0..VOTERS {
            for destination in 0..VOTERS {
                if source == destination {
                    continue;
                }
                let sender = keys[source][destination].ok_or(PeerError::Authentication)?;
                let receiver = keys[destination][source].ok_or(PeerError::Authentication)?;
                let from = claims[source];
                let to = claims[destination];
                let first = challenges[source];
                let second = challenges[destination];
                let tag = hmac::sign(&sender.0, &transcript(from, to, first, second));
                valid_hello(from, to, first, second, &tag, receiver)?;
            }
        }
        Ok(Self {
            owners,
            keys,
            claims,
            challenges,
        })
    }

    fn endpoint_pair(&self, from: u64, to: u64) -> Result<(usize, usize), PeerError> {
        if from == to {
            return Err(PeerError::Sequence);
        }
        let locate = |id| {
            self.claims
                .iter()
                .position(|claim| claim.voter == id)
                .ok_or(PeerError::Incompatible)
        };
        Ok((locate(from)?, locate(to)?))
    }

    fn input(
        &self,
        source: usize,
        destination: usize,
        ordinal: u64,
        bytes: &[u8],
        context: &[u8],
    ) -> Vec<u8> {
        frame_input(
            self.claims[source],
            self.claims[destination],
            self.challenges[source],
            self.challenges[destination],
            ordinal,
            bytes,
            context,
        )
    }

    fn frame(
        &self,
        source: usize,
        destination: usize,
        ordinal: u64,
    ) -> Result<OriginalFrame, PeerError> {
        let entry = self.owners[source].retained_peer_original(ordinal)?;
        let bytes = entry.data.to_vec();
        let context = entry.context.to_vec();
        let link = self.keys[source][destination].ok_or(PeerError::Authentication)?;
        let tag = hmac::sign(
            &link.0,
            &self.input(source, destination, ordinal, &bytes, &context),
        );
        Ok(OriginalFrame {
            ordinal,
            bytes,
            context,
            tag,
        })
    }

    fn receive(
        &mut self,
        source: usize,
        destination: usize,
        frame: &OriginalFrame,
    ) -> Result<u64, PeerError> {
        let link = self.keys[destination][source].ok_or(PeerError::Authentication)?;
        let input = self.input(
            source,
            destination,
            frame.ordinal,
            &frame.bytes,
            &frame.context,
        );
        hmac::verify(&link.0, &input, frame.tag.as_ref()).map_err(|_| PeerError::Authentication)?;
        let receiver = &mut self.owners[destination];
        let progress = receiver.progress()?;
        if progress.consensus_committed != progress.applied
            || progress.applied.checked_add(1) != Some(frame.ordinal)
        {
            return Err(PeerError::Sequence);
        }
        Ok(receiver.persist_local_original(&frame.bytes, &frame.context)?)
    }

    /// Persist the exact retained source original and its independent context
    /// on the selected compatible voter. This is a local fixture exchange;
    /// it does not elect a leader, acknowledge a quorum, or apply the original.
    pub fn exchange(&mut self, from: u64, to: u64, ordinal: u64) -> Result<u64, PeerError> {
        let (source, destination) = self.endpoint_pair(from, to)?;
        let frame = self.frame(source, destination, ordinal)?;
        self.receive(source, destination, &frame)
    }
}

#[cfg(test)]
mod tests;
