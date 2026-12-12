//! Session-aware topic publishing and creation of a session subscription.
//! The exact nested proposal remains authoritative for existing fields.

use serde::{Deserialize, Serialize};

use super::{DurableProposal, DurableProposalError as Error, MAX_DURABLE_PROPOSAL_BYTES};
use crate::{Command, CommandKind, EntityBinding, EntityBindingKind, MessageContent};

const VERSION: u32 = 14;

#[derive(Serialize, Deserialize)]
enum Proposal<'a> {
    CreateSessionSubscription(&'a [u8]),
    PublishSessionContent(&'a [u8]),
}

pub(super) fn carries(kind: &CommandKind) -> bool {
    matches!(kind, CommandKind::PublishSessionContent { .. })
        || matches!(kind, CommandKind::CreateSubscription { config, .. } if config.requires_session)
}

pub(super) fn validate(binding: &EntityBinding, command: &Command) -> Result<(), Error> {
    super::v1::validate_binding(binding, command)?;
    if binding.kind() != EntityBindingKind::Topic {
        return Err(Error::InvalidAuthority);
    }
    Ok(())
}

pub(super) fn encode(proposal: &DurableProposal) -> Result<Vec<u8>, Error> {
    let (kind, create) = match &proposal.command.kind {
        CommandKind::CreateSubscription { name, config } if config.requires_session => (
            CommandKind::CreateSubscription {
                name: name.clone(),
                config: crate::SubscriptionConfig {
                    requires_session: false,
                    ..*config
                },
            },
            true,
        ),
        CommandKind::PublishSessionContent { messages } => {
            // The legacy encoders enforce the complete bound. Check size
            // before cloning this potentially large batch to give them ownership.
            let mut bytes = messages.len();
            for message in messages {
                let size = match message {
                    MessageContent::Amqp(bytes) | MessageContent::AmqpTextIds(bytes) => bytes.len(),
                    MessageContent::AmqpQueueGroupId(_) => {
                        return Err(Error::UnsupportedCommandVersion(VERSION));
                    }
                    MessageContent::Raw(raw) => raw.body.len().saturating_add(raw.message_id.len()),
                };
                bytes = bytes.saturating_add(size);
                if bytes > MAX_DURABLE_PROPOSAL_BYTES {
                    return Err(Error::TooLarge);
                }
            }
            (
                CommandKind::SendContentBatch {
                    messages: messages.clone(),
                },
                false,
            )
        }
        _ => return Err(Error::UnsupportedCommandVersion(VERSION)),
    };
    if let Some(binding) = &proposal.binding {
        validate(binding, &proposal.command)?;
    }
    let nested = DurableProposal {
        command: Command::new(
            proposal.command.namespace.clone(),
            proposal.command.entity.clone(),
            proposal.command.issued_at,
            kind,
        ),
        binding: proposal.binding.clone(),
    }
    .encode()?;
    let wrapper = if create {
        Proposal::CreateSessionSubscription(&nested)
    } else {
        Proposal::PublishSessionContent(&nested)
    };
    super::encode_version(&wrapper, VERSION)
}

pub(super) fn decode(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let framed: Proposal<'_> = super::decode_version(bytes, VERSION)?;
    let (nested, create) = match framed {
        Proposal::CreateSessionSubscription(nested)
            if matches!(nested.get(4..8), Some([0, 0, 0, 1 | 5 | 8])) =>
        {
            (nested, true)
        }
        Proposal::PublishSessionContent(nested)
            if matches!(nested.get(4..8), Some([0, 0, 0, 4 | 9])) =>
        {
            (nested, false)
        }
        _ => return Err(Error::UnsupportedCommandVersion(VERSION)),
    };
    let mut proposal = DurableProposal::decode(nested)?;
    if let Some(binding) = &proposal.binding {
        validate(binding, &proposal.command)?;
    }
    proposal.command.kind = match (create, proposal.command.kind) {
        (true, CommandKind::CreateSubscription { name, mut config }) => {
            config.requires_session = true;
            CommandKind::CreateSubscription { name, config }
        }
        (false, CommandKind::SendContentBatch { messages }) => {
            CommandKind::PublishSessionContent { messages }
        }
        _ => return Err(Error::UnsupportedCommandVersion(VERSION)),
    };
    // Nested bytes must match the one version selected for this intent,
    // not merely decode under an overlapping legacy format.
    if proposal.encode()? != bytes {
        return Err(Error::NonCanonical);
    }
    Ok(proposal)
}
