//! F0 journal records. The owner decides which root versions and anchors
//! belong together; frontier and entry records always use v1.

use sha2::{Digest, Sha256};

pub const JOURNAL_FORMAT_VERSION: u32 = 1;
pub const MAX_JOURNAL_PAYLOAD_BYTES: usize = 1024 * 1024;
pub const PREFIX: &[u8] = b"\xF0switchyard/journal\0";
pub const ROOT_TAG: u8 = 0;
pub const FRONTIER_TAG: u8 = 1;
pub const ENTRY_TAG: u8 = 2;
pub const ANCHOR_TAG: u8 = 3;
pub(crate) const ENTRY_HEADER_BYTES: usize = 48;
pub(crate) const FRONTIER_BYTES: usize = 44;
const ENTRY_HASH_SCOPE: &[u8] = b"switchyard journal entry v1\0";
const FRONTIER_HASH_SCOPE: &[u8] = b"switchyard journal frontier v1\0";

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum Error {
    #[error("unsupported record version {0}")]
    Version(u32),
    #[error("{0}")]
    Corrupt(&'static str),
    #[error("oversized journal payload ({0} bytes)")]
    PayloadTooLarge(usize),
}

use Error::Corrupt;

pub fn metadata_key(tag: u8) -> Vec<u8> {
    let mut key = PREFIX.to_vec();
    key.push(tag);
    key
}

pub fn entry_key(index: u64) -> Vec<u8> {
    let mut key = metadata_key(ENTRY_TAG);
    key.extend_from_slice(&index.to_be_bytes());
    key
}

pub fn root(version: u32) -> (Vec<u8>, [u8; 4]) {
    (metadata_key(ROOT_TAG), version.to_be_bytes())
}

pub fn root_version(bytes: &[u8]) -> Result<u32, Error> {
    let bytes = bytes
        .try_into()
        .map_err(|_| Corrupt("version has the wrong length"))?;
    Ok(u32::from_be_bytes(bytes))
}

fn require_version(bytes: &[u8]) -> Result<(), Error> {
    match root_version(bytes)? {
        JOURNAL_FORMAT_VERSION => Ok(()),
        found => Err(Error::Version(found)),
    }
}

fn hash(scope: &[u8], header: &[u8], payload: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(header);
    hash.update(payload);
    hash.finalize().into()
}

pub fn encode_entry(index: u64, payload: &[u8]) -> Result<Vec<u8>, Error> {
    if index == 0 {
        return Err(Corrupt("entry index zero is reserved"));
    }
    if payload.len() > MAX_JOURNAL_PAYLOAD_BYTES {
        return Err(Error::PayloadTooLarge(payload.len()));
    }
    let mut value = Vec::with_capacity(ENTRY_HEADER_BYTES + payload.len());
    value.extend_from_slice(&JOURNAL_FORMAT_VERSION.to_be_bytes());
    value.extend_from_slice(&index.to_be_bytes());
    value.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    let checksum = hash(ENTRY_HASH_SCOPE, &value, payload);
    value.extend_from_slice(&checksum);
    value.extend_from_slice(payload);
    Ok(value)
}

pub fn decode_entry<'a>(key: &[u8], value: &'a [u8]) -> Result<(u64, &'a [u8]), Error> {
    let prefix = metadata_key(ENTRY_TAG);
    let suffix = key
        .strip_prefix(prefix.as_slice())
        .ok_or(Corrupt("entry has a foreign key"))?;
    let suffix: [u8; 8] = suffix
        .try_into()
        .map_err(|_| Corrupt("entry index key has the wrong length"))?;
    let index = u64::from_be_bytes(suffix);
    if index == 0 {
        return Err(Corrupt("entry index zero is reserved"));
    }
    if !(ENTRY_HEADER_BYTES..=ENTRY_HEADER_BYTES + MAX_JOURNAL_PAYLOAD_BYTES).contains(&value.len())
    {
        return Err(Corrupt("entry encoded size is outside its bound"));
    }
    require_version(&value[..4])?;
    let encoded_index = u64::from_be_bytes(value[4..12].try_into().expect("fixed header index"));
    if encoded_index != index {
        return Err(Corrupt("entry key and envelope indices differ"));
    }
    let length =
        u32::from_be_bytes(value[12..16].try_into().expect("fixed header length")) as usize;
    if length > MAX_JOURNAL_PAYLOAD_BYTES
        || ENTRY_HEADER_BYTES.checked_add(length) != Some(value.len())
    {
        return Err(Corrupt("entry payload length is not canonical"));
    }
    let payload = &value[ENTRY_HEADER_BYTES..];
    if value[16..ENTRY_HEADER_BYTES] != hash(ENTRY_HASH_SCOPE, &value[..16], payload) {
        return Err(Corrupt("entry checksum differs"));
    }
    Ok((index, payload))
}

pub fn encode_frontier(index: u64) -> Vec<u8> {
    let mut value = Vec::with_capacity(FRONTIER_BYTES);
    value.extend_from_slice(&JOURNAL_FORMAT_VERSION.to_be_bytes());
    value.extend_from_slice(&index.to_be_bytes());
    let checksum = hash(FRONTIER_HASH_SCOPE, &value, &[]);
    value.extend_from_slice(&checksum);
    value
}

pub fn decode_frontier(value: &[u8]) -> Result<u64, Error> {
    if value.len() != FRONTIER_BYTES {
        return Err(Corrupt("frontier has the wrong length"));
    }
    require_version(&value[..4])?;
    if value[12..] != hash(FRONTIER_HASH_SCOPE, &value[..12], &[]) {
        return Err(Corrupt("frontier checksum differs"));
    }
    Ok(u64::from_be_bytes(
        value[4..12].try_into().expect("fixed frontier index"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FRONTIER: &[u8] = b"\0\0\0\x01\0\0\0\0\0\0\0\x01\
        \xd1\x15\xff\x9f\x37\xf1\x8e\x13\xae\xc0\x48\x29\xb1\x50\x0d\x0a\
        \x7f\x76\x00\xb6\xce\x55\xae\xe9\xb5\xab\x05\x3e\x77\x2f\xe3\xa6";
    const ENTRY: &[u8] = b"\0\0\0\x01\0\0\0\0\0\0\0\x01\0\0\0\x03\
        \xf8\x2d\xe7\x66\x09\x52\x0f\x7d\x7b\x1f\xe5\xce\x56\xe1\x1f\xdd\
        \x68\x7b\xd0\x2f\x21\x06\x10\xd2\xad\xde\xb0\x02\x36\x38\x6a\x04abc";

    #[test]
    fn fixed_v1_records() {
        assert_eq!(
            root(1),
            (b"\xf0switchyard/journal\0\0".to_vec(), [0, 0, 0, 1])
        );
        assert_eq!(metadata_key(FRONTIER_TAG), b"\xf0switchyard/journal\0\x01");
        assert_eq!(metadata_key(ANCHOR_TAG), b"\xf0switchyard/journal\0\x03");
        let key = b"\xf0switchyard/journal\0\x02\0\0\0\0\0\0\0\x01";
        assert_eq!(entry_key(1), key);
        assert_eq!(encode_frontier(1), FRONTIER);
        assert_eq!(decode_frontier(FRONTIER), Ok(1));
        assert_eq!(encode_entry(1, b"abc").unwrap(), ENTRY);
        assert_eq!(decode_entry(key, ENTRY), Ok((1, b"abc".as_slice())));
    }

    #[test]
    fn exact_keys_versions_lengths_and_checksums() {
        assert!(root_version(&[0; 5]).is_err());
        assert!(decode_frontier(&FRONTIER[1..]).is_err());
        let mut bad = FRONTIER.to_vec();
        bad[12] ^= 1;
        assert_eq!(
            decode_frontier(&bad),
            Err(Corrupt("frontier checksum differs"))
        );
        bad[3] = 2;
        assert_eq!(decode_frontier(&bad), Err(Error::Version(2)));
        let mut extended = entry_key(1);
        extended.push(0);
        for key in [extended, entry_key(0), entry_key(2), b"\xf0other".to_vec()] {
            assert!(decode_entry(&key, ENTRY).is_err());
        }
        let key = entry_key(1);
        for offset in [3, 15, 16, 48] {
            let mut bad = ENTRY.to_vec();
            bad[offset] ^= 1;
            assert!(decode_entry(&key, &bad).is_err());
        }
        assert!(encode_entry(0, &[]).is_err());
        let payload = vec![42; 1024 * 1024];
        let mut full = encode_entry(1, &payload).unwrap();
        assert_eq!(full.len(), payload.len() + 48);
        assert_eq!(decode_entry(&key, &full), Ok((1, payload.as_slice())));
        full.push(0);
        assert!(decode_entry(&key, &full).is_err());
        assert!(matches!(
            encode_entry(1, &full[48..]),
            Err(Error::PayloadTooLarge(_))
        ));
    }
}
