//! V18 is the immutable original for an indexed source outbox transition.

use serde::{Deserialize, Serialize};

use crate::{
    ForwardingOutboxOperation, NamespaceName, Timestamp, TransactionPlacement,
    machine::forwarding::outbox::OperationWire,
};

use super::{DurableProposalError as Error, HEADER_BYTES, MAGIC, encode_version_bounded};

pub const FORWARDING_OUTBOX_PROPOSAL_VERSION: u32 = 18;
const MAX_PROPOSAL_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingOutboxProposal {
    operation: ForwardingOutboxOperation,
    issued_at: Timestamp,
}

#[derive(Deserialize, Serialize)]
struct Wire {
    namespace: String,
    issued_at: Timestamp,
    operation: OperationWire,
}

impl ForwardingOutboxProposal {
    pub fn new(operation: ForwardingOutboxOperation, issued_at: Timestamp) -> Self {
        Self {
            operation,
            issued_at,
        }
    }

    pub fn operation(&self) -> &ForwardingOutboxOperation {
        &self.operation
    }
    pub fn placement(&self) -> &TransactionPlacement {
        self.operation.placement()
    }
    pub fn namespace(&self) -> &NamespaceName {
        self.placement().namespace()
    }
    pub fn issued_at(&self) -> Timestamp {
        self.issued_at
    }

    pub fn stamp_once(mut self, issued_at: Timestamp) -> Result<Self, Error> {
        if self.issued_at != Timestamp::UNIX_EPOCH {
            return Err(Error::InvalidAuthority);
        }
        self.issued_at = issued_at;
        Ok(self)
    }

    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        encode_version_bounded(
            &Wire {
                namespace: self.namespace().as_str().to_owned(),
                issued_at: self.issued_at,
                operation: self.operation.wire(),
            },
            FORWARDING_OUTBOX_PROPOSAL_VERSION,
            MAX_PROPOSAL_BYTES,
        )
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_PROPOSAL_BYTES {
            return Err(Error::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || bytes.get(..4) != Some(MAGIC) {
            return Err(Error::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if version != FORWARDING_OUTBOX_PROPOSAL_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let length = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if length != bytes.len() - HEADER_BYTES {
            return Err(Error::Malformed);
        }
        let wire: Wire =
            postcard::from_bytes(&bytes[HEADER_BYTES..]).map_err(|_| Error::Malformed)?;
        let namespace = NamespaceName::new(wire.namespace).map_err(|_| Error::InvalidIdentifier)?;
        let operation = ForwardingOutboxOperation::from_wire(&namespace, wire.operation)?;
        let proposal = Self::new(operation, wire.issued_at);
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}
