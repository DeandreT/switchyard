use super::{CLOCK, Error, INDEX_EPOCH, MAX_SCALAR, Record};
use crate::{
    consensus_codec as raft,
    durable::{ENTRY_HEADER_BYTES, FRONTIER_BYTES, MAX_HARD_STATE_BYTES, MAX_ROOT_BYTES},
    journal_codec as journal,
};
use domain_scalars::{
    head::MAX_HEAD_BYTES,
    indexed,
    keys::{TAG_ENTITY_METADATA, TAG_QUEUE_CONFIG, TAG_QUEUE_COUNTERS, catalog_entity_parts},
};
use raft_proto::eraftpb::{Entry, HardState};
use std::ops::RangeInclusive;

/// Only canonical, address-checked records. No generic decrypted row access.
pub enum Log {
    JournalRoot(u32),
    Frontier(u64),
    Original(u64, Vec<u8>),
    Owner(u32),
    Checkpoint(indexed::Checkpoint),
    Replica(Vec<u8>),
    HardState(HardState),
    Entry(Entry),
}

pub(super) fn record(key: &[u8]) -> Result<Record<'static>, Error> {
    match key.first().copied() {
        Some(0xf0) => Ok(Record::Journal),
        Some(0xf1) => Ok(Record::Checkpoint),
        Some(0xf2) => Ok(Record::Consensus),
        _ => Err(Error::Address),
    }
}

pub(super) fn sizes(key: &[u8], stopped: bool) -> Result<RangeInclusive<usize>, Error> {
    let exact = |n| n..=n;
    // Both inspection modes use these payload bounds after subtracting
    // envelope overhead. Authentication still checks canonical contents.
    if key == CLOCK {
        return Ok(2..=11); // V1 byte and a postcard u64
    }
    if key == INDEX_EPOCH {
        return Ok(exact(size_of::<u64>() + 32)); // version and HMAC-SHA256
    }
    if key.first() == Some(&TAG_ENTITY_METADATA) {
        catalog_entity_parts(key).ok_or(Error::Address)?;
        return Ok(4..=MAX_HEAD_BYTES); // V1, generation, kind, retired
    }
    if !stopped {
        return Ok(0..=MAX_SCALAR);
    }
    if let Some(tag) = key.strip_prefix(journal::PREFIX) {
        return match tag {
            [journal::ROOT_TAG] => Ok(exact(4)),
            [journal::FRONTIER_TAG] => Ok(exact(FRONTIER_BYTES)),
            [journal::ENTRY_TAG, index @ ..] if index.len() == 8 && index != [0; 8] => {
                Ok(ENTRY_HEADER_BYTES..=ENTRY_HEADER_BYTES + journal::MAX_JOURNAL_PAYLOAD_BYTES)
            }
            _ => Err(Error::Address),
        };
    }
    if let Some(tag) = key.strip_prefix(raft::PREFIX) {
        let max = match tag {
            [raft::ROOT] => MAX_ROOT_BYTES,
            [raft::HARD_STATE] => MAX_HARD_STATE_BYTES,
            [raft::ENTRY, index @ ..] if index.len() == 8 && index != [0; 8] => {
                raft::MAX_CONSENSUS_ENTRY_BYTES
            }
            _ => return Err(Error::Address),
        };
        return Ok(raft::FRAME_OVERHEAD..=raft::FRAME_OVERHEAD + max);
    }
    if key == indexed::owner_key() {
        Ok(exact(indexed::OWNER_BYTES))
    } else if key == indexed::checkpoint_key() {
        Ok(exact(indexed::CHECKPOINT_BYTES))
    } else if matches!(
        key.first().copied(),
        Some(TAG_QUEUE_CONFIG | TAG_QUEUE_COUNTERS)
    ) && catalog_entity_parts(key).is_some()
    {
        Ok(0..=MAX_SCALAR)
    } else {
        Err(Error::Address)
    }
}

pub(super) fn decode(key: &[u8], raw: &[u8]) -> Result<Log, Error> {
    if let Some(tag) = key.strip_prefix(journal::PREFIX) {
        return match tag {
            [journal::ROOT_TAG] => journal::root_version(raw).map(Log::JournalRoot),
            [journal::FRONTIER_TAG] => journal::decode_frontier(raw).map(Log::Frontier),
            _ => journal::decode_entry(key, raw).map(|(i, p)| Log::Original(i, p.to_vec())),
        }
        .map_err(|_| Error::Corrupt);
    }
    if let Some(tag) = key.strip_prefix(raft::PREFIX) {
        return match tag {
            [raft::ROOT] => raft::decode_root(raw).map(|root| Log::Replica(root.to_vec())),
            [raft::HARD_STATE] => raft::decode_hard_state(raw).map(Log::HardState),
            _ => raft::decode_entry(key, raw).map(Log::Entry),
        }
        .map_err(|_| Error::Corrupt);
    }
    if key == indexed::owner_key() {
        indexed::decode_owner(raw)
            .map(Log::Owner)
            .map_err(|_| Error::Corrupt)
    } else if key == indexed::checkpoint_key() {
        indexed::decode_checkpoint(raw)
            .map(Log::Checkpoint)
            .map_err(|_| Error::Corrupt)
    } else {
        Err(Error::Address)
    }
}
