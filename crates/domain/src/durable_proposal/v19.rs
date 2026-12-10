//! V19 owns destination admission and its exact replication position. The
//! position is stamped by the primary and checked against the Raft envelope.

use serde::{Deserialize, Serialize};

use crate::{
    ForwardingDestinationOperation, NamespaceName, Timestamp, TransactionPlacement,
    machine::forwarding::delivery::OperationWire,
};

use super::{
    DurableProposalError as Error, HEADER_BYTES, MAGIC, MAX_DURABLE_PROPOSAL_BYTES,
    encode_version_bounded,
};

pub const FORWARDING_DELIVERY_PROPOSAL_VERSION: u32 = 19;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingDeliveryProposal {
    operation: ForwardingDestinationOperation,
    issued_at: Timestamp,
    position: Option<(u64, u64)>,
}

#[derive(Deserialize, Serialize)]
struct Wire {
    namespace: String,
    issued_at: Timestamp,
    position: Option<(u64, u64)>,
    operation: OperationWire,
}

impl ForwardingDeliveryProposal {
    pub fn unstamped(operation: ForwardingDestinationOperation) -> Self {
        Self {
            operation,
            issued_at: Timestamp::UNIX_EPOCH,
            position: None,
        }
    }

    pub fn stamp_once(
        mut self,
        issued_at: Timestamp,
        term: u64,
        index: u64,
    ) -> Result<Self, Error> {
        if self.position.is_some() || !valid_position(term, index) {
            return Err(Error::InvalidAuthority);
        }
        self.issued_at = issued_at;
        self.position = Some((term, index));
        Ok(self)
    }

    pub fn operation(&self) -> &ForwardingDestinationOperation {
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
    pub fn position(&self) -> Option<(u64, u64)> {
        self.position
    }

    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        // Reserve the full position stamp before primary admission. An
        // unstamped intent can never become oversized merely by stamping it.
        let max_bytes = if self.position.is_none() {
            MAX_DURABLE_PROPOSAL_BYTES - 32
        } else {
            MAX_DURABLE_PROPOSAL_BYTES
        };
        encode_version_bounded(
            &Wire {
                namespace: self.namespace().as_str().to_owned(),
                issued_at: self.issued_at,
                position: self.position,
                operation: self.operation.wire()?,
            },
            FORWARDING_DELIVERY_PROPOSAL_VERSION,
            max_bytes,
        )
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_DURABLE_PROPOSAL_BYTES {
            return Err(Error::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || bytes.get(..4) != Some(MAGIC) {
            return Err(Error::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if version != FORWARDING_DELIVERY_PROPOSAL_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let length = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if length != bytes.len() - HEADER_BYTES {
            return Err(Error::Malformed);
        }
        let wire: Wire =
            postcard::from_bytes(&bytes[HEADER_BYTES..]).map_err(|_| Error::Malformed)?;
        if wire
            .position
            .map_or(wire.issued_at != Timestamp::UNIX_EPOCH, |(term, index)| {
                !valid_position(term, index)
            })
        {
            return Err(Error::InvalidAuthority);
        }
        let namespace = NamespaceName::new(wire.namespace).map_err(|_| Error::InvalidIdentifier)?;
        let proposal = Self {
            operation: ForwardingDestinationOperation::from_wire(&namespace, wire.operation)?,
            issued_at: wire.issued_at,
            position: wire.position,
        };
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}

fn valid_position(term: u64, index: u64) -> bool {
    (1..u64::MAX).contains(&term) && (1..u64::MAX).contains(&index)
}
