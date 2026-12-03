//! Bound PeekLock intent whose deliveries use the session deadline. V1
//! receives keep their independent deadlines on replay.

use super::{DurableProposal, DurableProposalError as Error};
use crate::{CommandKind, ReceiveMode};

const VERSION: u32 = 15;

pub(super) fn encode(proposal: &DurableProposal) -> Result<Vec<u8>, Error> {
    let CommandKind::ReceiveUnderSessionLock {
        session,
        deferred_sequences,
    } = &proposal.command.kind
    else {
        return Err(Error::UnsupportedCommandVersion(VERSION));
    };
    super::v13::validate(
        proposal.binding.as_ref().ok_or(Error::InvalidAuthority)?,
        &proposal.command,
    )?;
    // Every sequence takes at least one encoded byte. Refuse a provably
    // oversized intent before copying its vector for the nested capture.
    if deferred_sequences
        .as_ref()
        .is_some_and(|sequences| sequences.len() > super::MAX_DURABLE_PROPOSAL_BYTES)
    {
        return Err(Error::TooLarge);
    }
    let original = match deferred_sequences {
        Some(sequences) => CommandKind::ReceiveDeferred {
            sequences: sequences.clone(),
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: Some(session.clone()),
        },
        None => CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: Some(session.clone()),
        },
    };
    let bytes = super::encode_v1(&super::v1::Proposal::capture_kind(proposal, &original)?)?;
    super::encode_version(&bytes.as_slice(), VERSION)
}

pub(super) fn decode(bytes: &[u8]) -> Result<DurableProposal, Error> {
    let nested: &[u8] = super::decode_version(bytes, VERSION)?;
    if !matches!(nested.get(4..8), Some([0, 0, 0, 1])) {
        return Err(Error::UnsupportedCommandVersion(VERSION));
    }
    let mut proposal = DurableProposal::decode(nested)?;
    super::v13::validate(
        proposal.binding.as_ref().ok_or(Error::InvalidAuthority)?,
        &proposal.command,
    )?;
    let (session, deferred_sequences) = match proposal.command.kind {
        CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: Some(session),
        } => (session, None),
        CommandKind::ReceiveDeferred {
            sequences,
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: Some(session),
        } => (session, Some(sequences)),
        _ => return Err(Error::UnsupportedCommandVersion(VERSION)),
    };
    proposal.command.kind = CommandKind::ReceiveUnderSessionLock {
        session,
        deferred_sequences,
    };
    Ok(proposal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BoundCommand, Command, EntityPath, LockToken, NamespaceName, QueueConfig, SessionHold,
        SessionId, StateMachine, Timestamp,
    };
    use storage::MemoryStore;

    #[test]
    fn only_bound_session_peek_lock_intent_can_be_wrapped() {
        let ns = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let command = |kind| Command::new(ns.clone(), entity.clone(), Timestamp::UNIX_EPOCH, kind);
        let machine = StateMachine::new(MemoryStore::default());
        machine
            .apply(&command(CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    ..QueueConfig::default()
                },
            }))
            .unwrap();
        let binding = machine.bind_entity(&ns, &entity).unwrap();
        let bound = |kind| {
            DurableProposal::bound(BoundCommand::new(binding.clone(), command(kind))).unwrap()
        };
        let session = SessionHold::new(SessionId::new("cart").unwrap(), LockToken::new(1));
        let receive = |mode, session, lock_duration_millis| CommandKind::Receive {
            mode,
            session,
            lock_duration_millis,
        };
        let valid = bound(receive(ReceiveMode::PeekLock, Some(session.clone()), None));
        let encode_nested = |nested: DurableProposal| {
            super::super::encode_version(&nested.encode().unwrap().as_slice(), VERSION).unwrap()
        };
        let encoded = encode_nested(valid);
        assert!(matches!(
            DurableProposal::decode(&encoded).unwrap().command().kind,
            CommandKind::ReceiveUnderSessionLock {
                deferred_sequences: None,
                ..
            }
        ));
        for nested in [
            bound(receive(
                ReceiveMode::ReceiveAndDelete,
                Some(session.clone()),
                None,
            )),
            bound(receive(ReceiveMode::PeekLock, None, None)),
            bound(receive(
                ReceiveMode::PeekLock,
                Some(session.clone()),
                Some(1),
            )),
        ] {
            assert_eq!(
                DurableProposal::decode(&encode_nested(nested)),
                Err(Error::UnsupportedCommandVersion(VERSION))
            );
        }
        let unbound =
            DurableProposal::unbound(command(receive(ReceiveMode::PeekLock, Some(session), None)));
        assert_eq!(
            DurableProposal::decode(&encode_nested(unbound)),
            Err(Error::InvalidAuthority)
        );
        for version in [11_u32, 12, 0x5359_4505, 0x5359_4507] {
            let mut other = encoded.clone();
            other[4..8].copy_from_slice(&version.to_be_bytes());
            assert_eq!(
                DurableProposal::decode(&other),
                Err(Error::UnsupportedVersion(version))
            );
        }
    }
}
