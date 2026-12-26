use crate::codec::{self, CodecError};
use serde::{Deserialize, Serialize};
pub const MAX_HEAD_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Kind {
    Queue,
    Topic,
    Subscription,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Record {
    pub generation: u64,
    pub kind: Kind,
    pub retired: bool,
}

pub fn decode_head(raw: &[u8]) -> Result<Record, CodecError> {
    if raw.len() > MAX_HEAD_BYTES {
        return Err(CodecError::Decode);
    }
    let record: Record = codec::decode(raw)?;
    if record.generation == 0 || codec::encode(&record)? != raw {
        return Err(CodecError::Decode);
    }
    Ok(record)
}

pub fn decode_live(raw: &[u8], expected: Kind) -> Result<Record, CodecError> {
    let record = decode_head(raw)?;
    if record.kind != expected || record.retired {
        return Err(CodecError::Decode);
    }
    Ok(record)
}
