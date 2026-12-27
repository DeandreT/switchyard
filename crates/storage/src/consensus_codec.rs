//! F2 persistence bytes only. The owner supplies validated, ordered voters,
//! compares replica roots and checks log, membership and proposal semantics.

use protobuf::Message;
use raft_proto::eraftpb::{Entry, HardState};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

pub const CONSENSUS_FORMAT_VERSION: u32 = 1;
pub const MAX_DATA_BYTES: usize = 1024 * 1024;
pub const MAX_CONSENSUS_CONTEXT_BYTES: usize = 1024 * 1024;
pub const MAX_CONSENSUS_ENTRY_BYTES: usize = MAX_DATA_BYTES + MAX_CONSENSUS_CONTEXT_BYTES + 64;
pub(crate) const MAX_ROOT_BYTES: usize = 2048;
pub(crate) const MAX_HARD_STATE_BYTES: usize = 64;
pub const PREFIX: &[u8] = b"\xF2switchyard/consensus\0";
pub const ROOT: u8 = 0;
pub const HARD_STATE: u8 = 1;
pub const ENTRY: u8 = 2;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unsupported version {0}")]
    Version(u32),
    #[error("{0}")]
    Corrupt(&'static str),
    #[error("entry payload/context")]
    EntryLimit { index: u64, term: u64 },
    #[error(transparent)]
    Protobuf(#[from] protobuf::ProtobufError),
}

pub fn key(tag: u8) -> Vec<u8> {
    let mut key = PREFIX.to_vec();
    key.push(tag);
    key
}

pub fn entry_key(index: u64) -> Vec<u8> {
    let mut key = key(ENTRY);
    key.extend_from_slice(&index.to_be_bytes());
    key
}

/// Takes the fixed three voters in the owner's validated ID order.
pub fn group_bytes(
    cluster: &str,
    group: &str,
    namespace: &str,
    voters: [(u64, SocketAddr); 3],
) -> Vec<u8> {
    fn string(bytes: &mut Vec<u8>, value: &str) {
        bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
        bytes.extend_from_slice(value.as_bytes());
    }
    let mut bytes = Vec::new();
    for value in [cluster, group, namespace] {
        string(&mut bytes, value);
    }
    for (id, endpoint) in voters {
        bytes.extend_from_slice(&id.to_be_bytes());
        string(&mut bytes, &endpoint.to_string());
    }
    bytes
}

pub fn fingerprint(group: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"switchyard fixed consensus identity v1\0");
    hash.update(group);
    hash.finalize().into()
}

pub fn replica_bytes(mut group: Vec<u8>, local_id: u64) -> Vec<u8> {
    let common = fingerprint(&group);
    group.extend_from_slice(&local_id.to_be_bytes());
    group.extend_from_slice(&common);
    group
}

const HEADER: usize = 8;
const DIGEST: usize = 32;
pub const FRAME_OVERHEAD: usize = HEADER + DIGEST;

fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = CONSENSUS_FORMAT_VERSION.to_be_bytes().to_vec();
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(payload);
    let digest = digest(tag, &bytes);
    bytes.extend_from_slice(&digest);
    bytes
}

fn digest(tag: u8, bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"switchyard consensus record v1\0");
    hash.update([tag]);
    hash.update(bytes);
    hash.finalize().into()
}

fn unframe(tag: u8, bytes: &[u8], maximum: usize) -> Result<&[u8], Error> {
    if bytes.len() < HEADER + DIGEST || bytes.len() > maximum + HEADER + DIGEST {
        return Err(Error::Corrupt("record size outside bound"));
    }
    let version = u32::from_be_bytes(bytes[..4].try_into().expect("checked header"));
    if version != CONSENSUS_FORMAT_VERSION {
        return Err(Error::Version(version));
    }
    let length = u32::from_be_bytes(bytes[4..8].try_into().expect("checked header")) as usize;
    if length != bytes.len() - HEADER - DIGEST {
        return Err(Error::Corrupt("record framing length"));
    }
    let end = bytes.len() - DIGEST;
    if bytes[end..] != digest(tag, &bytes[..end]) {
        return Err(Error::Corrupt("record digest"));
    }
    Ok(&bytes[HEADER..end])
}

pub fn encode_root(replica: &[u8]) -> Result<Vec<u8>, Error> {
    if replica.len() > MAX_ROOT_BYTES {
        return Err(Error::Corrupt("record size outside bound"));
    }
    Ok(frame(ROOT, replica))
}

pub fn decode_root(bytes: &[u8]) -> Result<&[u8], Error> {
    unframe(ROOT, bytes, MAX_ROOT_BYTES)
}

pub fn check_entry_size(entry: &Entry) -> Result<(), Error> {
    if entry.data.len() > MAX_DATA_BYTES
        || entry.context.len() > MAX_CONSENSUS_CONTEXT_BYTES
        || entry.compute_size() as usize > MAX_CONSENSUS_ENTRY_BYTES
    {
        return Err(Error::EntryLimit {
            index: entry.index,
            term: entry.term,
        });
    }
    Ok(())
}

pub fn encode_entry(entry: &Entry) -> Result<Vec<u8>, Error> {
    if entry.unknown_fields.iter().next().is_some() {
        return Err(Error::Corrupt("noncanonical entry/key"));
    }
    check_entry_size(entry)?;
    Ok(frame(ENTRY, &entry.write_to_bytes()?))
}

pub fn decode_entry(key: &[u8], bytes: &[u8]) -> Result<Entry, Error> {
    let payload = unframe(ENTRY, bytes, MAX_CONSENSUS_ENTRY_BYTES)?;
    let entry = Entry::parse_from_bytes(payload)?;
    if key != entry_key(entry.index)
        || entry.write_to_bytes()? != payload
        || entry.unknown_fields.iter().next().is_some()
    {
        return Err(Error::Corrupt("noncanonical entry/key"));
    }
    check_entry_size(&entry)?;
    Ok(entry)
}

pub fn encode_hard_state(hs: &HardState) -> Result<Vec<u8>, Error> {
    // Three known uint64 fields fit in 33 bytes even at their maximum.
    if hs.unknown_fields.iter().next().is_some() {
        return Err(Error::Corrupt("noncanonical hard state"));
    }
    Ok(frame(HARD_STATE, &hs.write_to_bytes()?))
}

pub fn decode_hard_state(bytes: &[u8]) -> Result<HardState, Error> {
    let payload = unframe(HARD_STATE, bytes, MAX_HARD_STATE_BYTES)?;
    let hs = HardState::parse_from_bytes(payload)?;
    if hs.write_to_bytes()? != payload || hs.unknown_fields.iter().next().is_some() {
        return Err(Error::Corrupt("noncanonical hard state"));
    }
    Ok(hs)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The locked generated code writes context (6) before sync_log (5).
    const RECORD: &[u8] = b"\0\0\0\x01\0\0\0\x0c\x10\x03\x18\x01\x22\x01a\x32\x01b\x28\x01\
        \x0c\xd6\x6f\x1c\xe2\xd9\x32\x14\xcd\x33\x6a\x7d\x45\x68\x47\x60\
        \x04\xa9\x11\x27\x28\x50\x55\xad\xb9\xdc\x7a\x73\x79\xe6\xf1\xe2";

    #[test]
    fn original_fields_and_exact_key() {
        let key = b"\xf2switchyard/consensus\0\x02\0\0\0\0\0\0\0\x01";
        let entry = decode_entry(key, RECORD).unwrap();
        assert_eq!((entry.term, entry.index, entry.sync_log), (3, 1, true));
        assert_eq!(entry.data.as_ref(), b"a");
        assert_eq!(entry.context.as_ref(), b"b");
        assert_eq!(encode_entry(&entry).unwrap(), RECORD);
        let mut extended = key.to_vec();
        extended.push(0);
        for bad in [extended, entry_key(2), b"\xf2other".to_vec()] {
            assert!(matches!(
                decode_entry(&bad, RECORD),
                Err(Error::Corrupt("noncanonical entry/key"))
            ));
        }
    }

    #[test]
    fn framing_is_tag_bound_and_bounded() {
        let root = encode_root(&[0; 2048]).unwrap();
        assert_eq!(decode_root(&root).unwrap().len(), 2048);
        assert!(encode_root(&[0; 2049]).is_err());
        assert!(decode_root(&frame(ROOT, &[0; 2049])).is_err());
        assert!(matches!(
            decode_hard_state(&frame(HARD_STATE, &[0; 65])),
            Err(Error::Corrupt("record size outside bound"))
        ));
        assert!(matches!(
            decode_root(RECORD),
            Err(Error::Corrupt("record digest"))
        ));
        let key = entry_key(1);
        assert!(decode_entry(&key, &[0; 39]).is_err());
        assert!(matches!(
            decode_entry(&key, &vec![0; 2 * 1024 * 1024 + 64 + 41]),
            Err(Error::Corrupt("record size outside bound"))
        ));
        let mut bad = RECORD.to_vec();
        bad[8] ^= 1;
        assert!(matches!(
            decode_entry(&key, &bad),
            Err(Error::Corrupt("record digest"))
        ));
        bad[7] ^= 1;
        assert!(matches!(
            decode_entry(&key, &bad),
            Err(Error::Corrupt("record framing length"))
        ));
        bad[3] = 2;
        assert!(matches!(decode_entry(&key, &bad), Err(Error::Version(2))));
    }

    #[test]
    fn canonical_protobuf_only_even_with_valid_frame() {
        let key = entry_key(1);
        assert!(matches!(
            decode_entry(&key, &frame(ENTRY, &[24])),
            Err(Error::Protobuf(_))
        ));
        assert!(matches!(
            decode_hard_state(&frame(HARD_STATE, &[8])),
            Err(Error::Protobuf(_))
        ));
        // Redundant defaults, duplicate fields, overlong varints and unknown fields.
        for payload in [
            &[16, 0, 24, 1][..],
            &[24, 1, 24, 1],
            &[24, 129, 0],
            &[24, 1, 56, 1],
        ] {
            assert!(matches!(
                decode_entry(&key, &frame(ENTRY, payload)),
                Err(Error::Corrupt("noncanonical entry/key"))
            ));
        }
        for payload in [&[8, 0][..], &[8, 1, 8, 1], &[8, 129, 0], &[32, 1]] {
            assert!(matches!(
                decode_hard_state(&frame(HARD_STATE, payload)),
                Err(Error::Corrupt("noncanonical hard state"))
            ));
        }
    }

    #[test]
    fn individual_limits_apply_inside_the_total_frame_budget() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(MAX_CONSENSUS_ENTRY_BYTES, 2 * MIB + 64);
        let key = entry_key(1);
        for (data, context) in [(MIB + 1, 0), (0, MIB + 1)] {
            let entry = Entry {
                index: 1,
                term: 3,
                data: vec![1; data].into(),
                context: vec![2; context].into(),
                ..Default::default()
            };
            assert!(matches!(
                encode_entry(&entry),
                Err(Error::EntryLimit { .. })
            ));
            let raw = frame(ENTRY, &entry.write_to_bytes().unwrap());
            assert!(matches!(
                decode_entry(&key, &raw),
                Err(Error::EntryLimit { .. })
            ));
        }
    }
}
