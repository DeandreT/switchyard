//! F1 replay addresses and byte framing only. Callers own pair completeness,
//! version eligibility, proposal identity and checkpoint advancement.

use sha2::{Digest, Sha256};

pub const FAMILY: &[u8] = &[0xF1];
const PREFIX: &[u8] = b"\xF1switchyard/replay\0";
const OWNER_TAG: u8 = 0;
const CHECKPOINT_TAG: u8 = 1;
pub const VERSION: u32 = 1;
pub const ANCHORED_OWNER_VERSION: u32 = 2;
pub const LEASED_OWNER_VERSION: u32 = 3;
const OWNER_MAGIC: &[u8; 4] = b"SWIA";
pub const OWNER_BYTES: usize = 40;
pub const CHECKPOINT_BYTES: usize = 72;
const OWNER_HASH_SCOPE: &[u8] = b"switchyard indexed owner v1\0";
const CHECKPOINT_HASH_SCOPE: &[u8] = b"switchyard indexed checkpoint v1\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameError {
    Corrupt(&'static str),
    UnsupportedVersion(u32),
}

#[derive(Clone, Copy, Debug)]
pub struct Checkpoint {
    pub index: u64,
    pub proposal_hash: [u8; 32],
}

pub fn owner_key() -> Vec<u8> {
    key(OWNER_TAG)
}

pub fn checkpoint_key() -> Vec<u8> {
    key(CHECKPOINT_TAG)
}

fn key(tag: u8) -> Vec<u8> {
    let mut key = PREFIX.to_vec();
    key.push(tag);
    key
}

fn checksum(scope: &[u8], bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(bytes);
    hash.finalize().into()
}

pub fn encode_owner_version(version: u32) -> Vec<u8> {
    let mut bytes = OWNER_MAGIC.to_vec();
    bytes.extend_from_slice(&version.to_be_bytes());
    bytes.extend_from_slice(&checksum(OWNER_HASH_SCOPE, &bytes));
    bytes
}

pub fn decode_owner(bytes: &[u8]) -> Result<u32, FrameError> {
    if bytes.len() != OWNER_BYTES || &bytes[..4] != OWNER_MAGIC {
        return Err(FrameError::Corrupt("owner framing is malformed"));
    }
    if bytes[8..] != checksum(OWNER_HASH_SCOPE, &bytes[..8]) {
        return Err(FrameError::Corrupt("owner checksum does not match"));
    }
    let version = u32::from_be_bytes(bytes[4..8].try_into().expect("four version bytes"));
    if !matches!(
        version,
        VERSION | ANCHORED_OWNER_VERSION | LEASED_OWNER_VERSION
    ) {
        return Err(FrameError::UnsupportedVersion(version));
    }
    Ok(version)
}

pub fn encode_checkpoint(checkpoint: Checkpoint) -> Vec<u8> {
    let mut bytes = checkpoint.index.to_be_bytes().to_vec();
    bytes.extend_from_slice(&checkpoint.proposal_hash);
    bytes.extend_from_slice(&checksum(CHECKPOINT_HASH_SCOPE, &bytes));
    bytes
}

pub fn decode_checkpoint(bytes: &[u8]) -> Result<Checkpoint, FrameError> {
    if bytes.len() != CHECKPOINT_BYTES {
        return Err(FrameError::Corrupt("checkpoint framing is malformed"));
    }
    if bytes[40..] != checksum(CHECKPOINT_HASH_SCOPE, &bytes[..40]) {
        return Err(FrameError::Corrupt("checkpoint checksum does not match"));
    }
    let index = u64::from_be_bytes(bytes[..8].try_into().expect("eight index bytes"));
    if index == 0 {
        return Err(FrameError::Corrupt("persisted checkpoint index is zero"));
    }
    Ok(Checkpoint {
        index,
        proposal_hash: bytes[8..40].try_into().expect("32 digest bytes"),
    })
}
