//! A frozen persistence envelope, not a client authentication or grant format.
//!
//! V1 through V10, V13 through V15 and V21 carry intent the state machine may refuse.
//! Decoding does not consult the catalog, acquire authority, apply a command, or
//! parse message content.
//! The byte ceiling bounds encoded input/output and copied variable data, not
//! total heap usage: owned DTO/container and domain-object overhead is extra.

use thiserror::Error;

use crate::{
    BoundCommand, Command, CommandKind, EntityBinding, NamespaceName, Timestamp,
    TransactionPlacement,
};

mod v1;
mod v10;
mod v12;
mod v13;
mod v14;
mod v15;
mod v16;
mod v17;
mod v18;
mod v19;
mod v20;
mod v21;
pub use v20::LeaseProposal;
mod v2;
mod v3;
mod v4;
mod v5;
mod v6;
mod v7;
mod v8;
mod v9;

pub const MAX_DURABLE_PROPOSAL_BYTES: usize = 1024 * 1024;
const HEADER_BYTES: usize = 12;
const MAGIC: &[u8; 4] = b"SWDP";

pub use v12::IndexedRetirementProposal;
pub use v16::{
    MAX_ACTOR_EVIDENCE_BYTES, MAX_NAMESPACE_POLICY_PAYLOAD_BYTES, ManagedProposal,
    ManagedProposalKind, is_maintenance_command,
};
pub use v17::{MAX_TRANSACTION_PROPOSAL_BYTES, TRANSACTION_PROPOSAL_VERSION, TransactionProposal};
pub use v18::{FORWARDING_OUTBOX_PROPOSAL_VERSION, ForwardingOutboxProposal};
pub use v19::{FORWARDING_DELIVERY_PROPOSAL_VERSION, ForwardingDeliveryProposal};

/// Replicated consensus/journal original accepting either an ordinary
/// single-command [`DurableProposal`] (V1..=10, V13..=15) or an immutable
/// placement-group [`TransactionProposal`] (V17), source [`ForwardingOutboxProposal`] (V18),
/// or destination [`ForwardingDeliveryProposal`] (V19).
///
/// Standalone V11/V12 and V16 (`ManagedProposal`) remain fenced here and use
/// their dedicated codecs. Older readers and narrow owners that decode only
/// [`DurableProposal`] continue to fence V17–V19.
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(clippy::large_enum_variant)]
pub enum ReplicatedProposal {
    Command(DurableProposal),
    Transaction(TransactionProposal),
    ForwardingOutbox(ForwardingOutboxProposal),
    ForwardingDelivery(ForwardingDeliveryProposal),
    Lease(LeaseProposal),
}

impl ReplicatedProposal {
    pub fn decode(bytes: &[u8]) -> Result<Self, DurableProposalError> {
        if bytes.len() >= HEADER_BYTES && &bytes[..4] == MAGIC {
            let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
            if version == 20 {
                return LeaseProposal::decode(bytes).map(Self::Lease);
            }
            if version == TRANSACTION_PROPOSAL_VERSION {
                return TransactionProposal::decode(bytes).map(Self::Transaction);
            }
            if version == FORWARDING_OUTBOX_PROPOSAL_VERSION {
                return ForwardingOutboxProposal::decode(bytes).map(Self::ForwardingOutbox);
            }
            if version == FORWARDING_DELIVERY_PROPOSAL_VERSION {
                return ForwardingDeliveryProposal::decode(bytes).map(Self::ForwardingDelivery);
            }
        }
        DurableProposal::decode(bytes).map(Self::Command)
    }

    pub fn encode(&self) -> Result<Vec<u8>, DurableProposalError> {
        match self {
            Self::Command(proposal) => proposal.encode(),
            Self::Transaction(proposal) => proposal.encode(),
            Self::ForwardingOutbox(proposal) => proposal.encode(),
            Self::ForwardingDelivery(proposal) => proposal.encode(),
            Self::Lease(proposal) => proposal.encode(),
        }
    }

    pub fn namespace(&self) -> &NamespaceName {
        match self {
            Self::Command(proposal) => &proposal.command().namespace,
            Self::Transaction(proposal) => proposal.namespace(),
            Self::ForwardingOutbox(proposal) => proposal.namespace(),
            Self::ForwardingDelivery(proposal) => proposal.namespace(),
            Self::Lease(proposal) => proposal.namespace(),
        }
    }

    pub fn issued_at(&self) -> Timestamp {
        match self {
            Self::Command(proposal) => proposal.command().issued_at,
            Self::Transaction(proposal) => proposal.issued_at(),
            Self::ForwardingOutbox(proposal) => proposal.issued_at(),
            Self::ForwardingDelivery(proposal) => proposal.issued_at(),
            Self::Lease(proposal) => proposal.issued_at(),
        }
    }

    /// Verifies namespace agreement for ordinary commands and exact namespace +
    /// 32-byte placement fingerprint agreement for V17–V19 originals.
    pub fn check_placement(
        &self,
        expected: &TransactionPlacement,
    ) -> Result<(), DurableProposalError> {
        match self {
            Self::Command(proposal) => {
                if &proposal.command().namespace != expected.namespace() {
                    return Err(DurableProposalError::InvalidAuthority);
                }
                Ok(())
            }
            Self::Transaction(proposal) if proposal.placement() == expected => Ok(()),
            Self::ForwardingOutbox(proposal) if proposal.placement() == expected => Ok(()),
            Self::ForwardingDelivery(proposal) if proposal.placement() == expected => Ok(()),
            Self::Lease(proposal) if proposal.placement() == expected => Ok(()),
            _ => Err(DurableProposalError::InvalidAuthority),
        }
    }
}

/// One original instruction and its explicitly retained authority mode.
///
/// This type deliberately has no public serde implementation or raw authority
/// constructor. A successful decode establishes persistence-data shape only;
/// forged but structurally valid bytes are not proof of authenticated authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableProposal {
    command: Command,
    binding: Option<EntityBinding>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurableProposalAuthority<'a> {
    Unbound,
    Bound(&'a EntityBinding),
}

impl DurableProposal {
    pub fn unbound(command: Command) -> Self {
        Self {
            command,
            binding: None,
        }
    }

    pub fn bound(command: BoundCommand) -> Result<Self, DurableProposalError> {
        let (binding, command) = command.into_parts();
        if matches!(command.kind, CommandKind::CreateRuleWithAction { .. }) {
            v10::validate(&Self {
                command: command.clone(),
                binding: Some(binding.clone()),
            })?;
        } else if matches!(
            command.kind,
            CommandKind::SessionDelivery(_) | CommandKind::ReceiveUnderSessionLock { .. }
        ) {
            v13::validate(&binding, &command)?;
        } else if v14::carries(&command.kind) {
            v14::validate(&binding, &command)?;
        } else if uses_v2(&command.kind) {
            v2::validate_binding(&binding, &command)?;
        } else {
            v1::validate_binding(&binding, &command)?;
        }
        Ok(Self {
            command,
            binding: Some(binding),
        })
    }

    pub fn command(&self) -> &Command {
        &self.command
    }

    pub fn authority(&self) -> DurableProposalAuthority<'_> {
        match self.binding.as_ref() {
            None => DurableProposalAuthority::Unbound,
            Some(binding) => DurableProposalAuthority::Bound(binding),
        }
    }

    /// Existing intent stays byte-for-byte V1/V2. Only nonlegacy topic creation
    /// uses V3, and only content sends and property-patch dispositions use V4.
    /// Only queue/subscription creation that disables expiry dead-lettering and
    /// updates naming that setting use V5, and only SQL rule creation uses V6.
    /// Only finite queue creation and queue updates naming capacity use V7.
    /// Only subscription creation that discards filter-error copies and
    /// subscription updates naming that setting use V8.
    /// Azure-text-ID sends use V9, or V21 for queue group-id semantics.
    /// Settlement and renewal carrying session authority require V13.
    /// Receiving a delivery that shares the session deadline requires V15.
    /// No proposal format uses the ordinary Command serde shape.
    pub fn encode(&self) -> Result<Vec<u8>, DurableProposalError> {
        if matches!(
            self.command.kind,
            CommandKind::ReceiveUnderSessionLock { .. }
        ) {
            v15::encode(self)
        } else if v14::carries(&self.command.kind) {
            v14::encode(self)
        } else if let CommandKind::SessionDelivery(delivery) = &self.command.kind {
            v13::encode(self, delivery)
        } else if matches!(self.command.kind, CommandKind::CreateRuleWithAction { .. }) {
            encode_version(&v10::Proposal::capture(self)?, 10)
        } else if let CommandKind::SendContent {
            content: crate::MessageContent::AmqpQueueGroupId(bytes),
        } = &self.command.kind
        {
            v21::encode(self, bytes)
        } else if v9::carries(&self.command.kind) {
            encode_version(&v9::Proposal::capture(self)?, 9)
        } else if v8::carries(&self.command.kind) {
            encode_version(&v8::Proposal::capture(self)?, 8)
        } else if v7::carries(&self.command.kind) {
            encode_version(&v7::Proposal::capture(self)?, 7)
        } else if uses_v6(&self.command.kind) {
            encode_version(&v6::Proposal::capture(self)?, 6)
        } else if v5::carries(&self.command.kind) {
            encode_version(&v5::Proposal::capture(self)?, 5)
        } else if uses_v4(&self.command.kind) {
            encode_version(&v4::Proposal::capture(self)?, 4)
        } else if uses_v3(&self.command.kind) {
            encode_version(&v3::Proposal::capture(self)?, 3)
        } else if uses_v2(&self.command.kind) {
            encode_version(&v2::Proposal::capture(self)?, 2)
        } else {
            encode_v1(&v1::Proposal::capture(self)?)
        }
    }

    /// Requires exact framing and canonical postcard bytes, including lengths,
    /// tags, property ordering and every authority/resource identity.
    pub fn decode(bytes: &[u8]) -> Result<Self, DurableProposalError> {
        if bytes.len() > MAX_DURABLE_PROPOSAL_BYTES {
            return Err(DurableProposalError::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || &bytes[..4] != MAGIC {
            return Err(DurableProposalError::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if !matches!(version, 1..=10 | 13..=15 | 21) {
            return Err(DurableProposalError::UnsupportedVersion(version));
        }
        let length = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if length != bytes.len() - HEADER_BYTES {
            return Err(DurableProposalError::Malformed);
        }
        if version == 21 {
            v21::decode(bytes)
        } else if version == 15 {
            v15::decode(bytes)
        } else if version == 14 {
            v14::decode(bytes)
        } else if version == 13 {
            v13::decode(bytes)
        } else if version == 1 {
            decode_version::<v1::Proposal>(bytes, version)?.restore()
        } else if version == 2 {
            decode_version::<v2::Proposal>(bytes, version)?.restore()
        } else if version == 3 {
            decode_version::<v3::Proposal>(bytes, version)?.restore()
        } else if version == 4 {
            decode_version::<v4::Proposal>(bytes, version)?.restore()
        } else if version == 5 {
            decode_version::<v5::Proposal>(bytes, version)?.restore()
        } else if version == 6 {
            decode_version::<v6::Proposal>(bytes, version)?.restore()
        } else if version == 7 {
            decode_version::<v7::Proposal>(bytes, version)?.restore()
        } else if version == 8 {
            decode_version::<v8::Proposal>(bytes, version)?.restore()
        } else if version == 10 {
            decode_version::<v10::Proposal>(bytes, version)?.restore()
        } else {
            decode_version::<v9::Proposal>(bytes, version)?.restore()
        }
    }
}

fn uses_v2(kind: &CommandKind) -> bool {
    matches!(
        kind,
        CommandKind::UpdateTopic { .. } | CommandKind::UpdateSubscription { .. }
    )
}

fn uses_v3(kind: &CommandKind) -> bool {
    matches!(kind, CommandKind::CreateTopic { config } if !config.is_legacy_representable())
}

fn uses_v4(kind: &CommandKind) -> bool {
    matches!(
        kind,
        CommandKind::SendContent { .. }
            | CommandKind::SendContentBatch { .. }
            | CommandKind::AbandonWithPatch { .. }
            | CommandKind::DeferWithPatch { .. }
            | CommandKind::DeadLetterWithPatch { .. }
    )
}

// Disjoint from V5, which carries only queue/subscription creation and updates.
fn uses_v6(kind: &CommandKind) -> bool {
    matches!(kind, CommandKind::CreateRule { filter, .. } if !filter.is_legacy_representable())
}

fn encode_v1(value: &v1::Proposal) -> Result<Vec<u8>, DurableProposalError> {
    encode_version(value, 1)
}

fn encode_version<T: serde::Serialize>(
    value: &T,
    version: u32,
) -> Result<Vec<u8>, DurableProposalError> {
    encode_version_bounded(value, version, MAX_DURABLE_PROPOSAL_BYTES)
}

fn encode_version_bounded<T: serde::Serialize>(
    value: &T,
    version: u32,
    max_bytes: usize,
) -> Result<Vec<u8>, DurableProposalError> {
    let mut output = vec![0; max_bytes];
    let length = postcard::to_slice(value, &mut output[HEADER_BYTES..])
        .map_err(|_| DurableProposalError::TooLarge)?
        .len();
    output[..4].copy_from_slice(MAGIC);
    output[4..8].copy_from_slice(&version.to_be_bytes());
    output[8..12].copy_from_slice(&(length as u32).to_be_bytes());
    output.truncate(HEADER_BYTES + length);
    Ok(output)
}

fn decode_version<'a, T: serde::Deserialize<'a> + serde::Serialize>(
    bytes: &'a [u8],
    version: u32,
) -> Result<T, DurableProposalError> {
    let (value, unused) = postcard::take_from_bytes::<T>(&bytes[HEADER_BYTES..])
        .map_err(|_| DurableProposalError::Malformed)?;
    if !unused.is_empty() {
        return Err(DurableProposalError::Malformed);
    }
    if encode_version(&value, version)? != bytes {
        return Err(DurableProposalError::NonCanonical);
    }
    Ok(value)
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum DurableProposalError {
    #[error("durable proposal exceeds the one-MiB envelope limit")]
    TooLarge,
    #[error("durable proposal framing or versioned data is malformed")]
    Malformed,
    #[error("durable proposal version {0} is unsupported")]
    UnsupportedVersion(u32),
    #[error("command cannot be represented by durable proposal version {0}")]
    UnsupportedCommandVersion(u32),
    #[error("durable proposal data is not canonical")]
    NonCanonical,
    #[error("durable proposal contains an invalid identifier")]
    InvalidIdentifier,
    #[error("durable proposal authority shape or command scope is invalid")]
    InvalidAuthority,
    #[error("durable proposal integer does not fit this platform")]
    IntegerOutOfRange,
}
