//! The original bound V1 or V4 delivery operation plus its session hold.
//! Nested versions are checked before decoding; another V13 cannot be nested.

use serde::{Deserialize, Serialize};

use super::{DurableProposal, DurableProposalError as Error};
use crate::{
    Command, CommandKind, EntityBinding, EntityBindingKind, LockToken, SessionDelivery,
    SessionHold, SessionId,
};

const VERSION: u32 = 13;

#[derive(Serialize, Deserialize)]
struct Proposal<'a> {
    session_id: &'a str,
    token: u64,
    operation: &'a [u8],
}

pub(super) fn validate(binding: &EntityBinding, command: &Command) -> Result<(), Error> {
    super::v1::validate_binding(binding, command)?;
    if binding.kind() == EntityBindingKind::Topic || binding.owner() != binding.target() {
        return Err(Error::InvalidAuthority);
    }
    Ok(())
}

pub(super) fn encode(
    proposal: &DurableProposal,
    delivery: &SessionDelivery,
) -> Result<Vec<u8>, Error> {
    validate(
        proposal.binding.as_ref().ok_or(Error::InvalidAuthority)?,
        &proposal.command,
    )?;
    let operation = delivery.operation();
    let operation = if super::uses_v4(operation) {
        super::encode_version(&super::v4::Proposal::capture_kind(proposal, operation)?, 4)?
    } else {
        super::encode_v1(&super::v1::Proposal::capture_kind(proposal, operation)?)?
    };
    super::encode_version(
        &Proposal {
            session_id: delivery.hold().session_id.as_str(),
            token: delivery.hold().token.as_u64(),
            operation: &operation,
        },
        VERSION,
    )
}

pub(super) fn decode(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let value: Proposal<'_> = super::decode_version(bytes, VERSION)?;
    if !matches!(value.operation.get(4..8), Some([0, 0, 0, 1 | 4])) {
        return Err(Error::UnsupportedCommandVersion(VERSION));
    }
    let mut proposal = DurableProposal::decode(value.operation)?;
    validate(
        proposal.binding.as_ref().ok_or(Error::InvalidAuthority)?,
        &proposal.command,
    )?;
    let hold = SessionHold::new(
        SessionId::new(value.session_id).map_err(|_| Error::InvalidIdentifier)?,
        LockToken::new(value.token),
    );
    let delivery = SessionDelivery::new(hold, proposal.command.kind)
        .ok_or(Error::UnsupportedCommandVersion(VERSION))?;
    proposal.command.kind = CommandKind::SessionDelivery(delivery);
    Ok(proposal)
}
