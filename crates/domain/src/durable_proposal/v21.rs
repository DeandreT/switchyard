//! Single queue transfer with Azure text IDs and group-id metadata semantics.
//! Historical V4/V9 refusals must remain refusals during committed replay.

use super::{
    DurableProposal, DurableProposalError as Error, MAX_DURABLE_PROPOSAL_BYTES, decode_version,
    encode_version, v4,
};
use crate::{CommandKind, EntityBindingKind, MessageContent};

fn validate(proposal: &DurableProposal) -> Result<(), Error> {
    if proposal
        .binding
        .as_ref()
        .is_some_and(|binding| binding.kind() != EntityBindingKind::Queue)
    {
        return Err(Error::InvalidAuthority);
    }
    Ok(())
}

pub(super) fn encode(proposal: &DurableProposal, bytes: &[u8]) -> Result<Vec<u8>, Error> {
    validate(proposal)?;
    if bytes.len() > MAX_DURABLE_PROPOSAL_BYTES {
        return Err(Error::TooLarge);
    }
    let kind = CommandKind::SendContent {
        content: MessageContent::Amqp(bytes.to_vec()),
    };
    let inner = encode_version(&v4::Proposal::capture_kind(proposal, &kind)?, 4)?;
    encode_version(&inner.as_slice(), 21)
}

pub(super) fn decode(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let inner = decode_version::<&[u8]>(bytes, 21)?;
    // Check the exact inner version before invoking the shared decoder.
    if inner.get(..8) != Some(b"SWDP\0\0\0\x04") {
        return Err(Error::Malformed);
    }
    let mut proposal = DurableProposal::decode(inner)?;
    validate(&proposal)?;
    let CommandKind::SendContent {
        content: MessageContent::Amqp(original),
    } = proposal.command.kind
    else {
        return Err(Error::Malformed);
    };
    proposal.command.kind = CommandKind::SendContent {
        content: MessageContent::AmqpQueueGroupId(original),
    };
    Ok(proposal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, EntityPath, NamespaceName, Timestamp};

    #[test]
    fn only_a_single_amqp_original_can_be_wrapped() {
        let proposal = |kind| {
            DurableProposal::unbound(Command::new(
                NamespaceName::new("n").unwrap(),
                EntityPath::new("q").unwrap(),
                Timestamp::from_millis(7),
                kind,
            ))
        };
        let send = |content| proposal(CommandKind::SendContent { content });
        let original = send(MessageContent::AmqpQueueGroupId(vec![0xff]));
        let golden =
            b"SWDP\0\0\0\x15\0\0\0\x17\x16SWDP\0\0\0\x04\0\0\0\x0a\0\x01n\x01q\x07\0\0\x01\xff";
        assert_eq!(original.encode().unwrap(), golden);
        assert_eq!(DurableProposal::decode(golden).unwrap(), original);
        for invalid in [
            original,
            send(MessageContent::AmqpTextIds(vec![0xff])),
            send(MessageContent::Raw(Default::default())),
            proposal(CommandKind::SendContentBatch {
                messages: vec![MessageContent::Amqp(vec![])],
            }),
        ] {
            let wrapped = encode_version(&invalid.encode().unwrap().as_slice(), 21).unwrap();
            assert!(DurableProposal::decode(&wrapped).is_err());
        }
    }
}
