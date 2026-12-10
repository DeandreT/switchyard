//! Standalone managed-policy proposal envelope (V16).
//!
//! Ordinary `DurableProposal::decode` intentionally refuses version 16 so
//! unmanaged replay paths cannot bypass managed policy checks. Version 17 is
//! left unused.
//!
//! Persistence bytes carry only opaque verified actor evidence and policy
//! mutation payloads (no raw bearer tokens, keys, or certificate bytes). A
//! successful decode establishes canonical persistence shape only, never client
//! authentication.

use serde::{Deserialize, Serialize};

use super::{
    DurableProposal, DurableProposalAuthority, DurableProposalError as Error, HEADER_BYTES, MAGIC,
    MAX_DURABLE_PROPOSAL_BYTES, encode_version_bounded,
};
use crate::{BoundCommand, CommandKind, NamespaceName, Timestamp};

const VERSION: u32 = 16;
pub const MAX_NAMESPACE_POLICY_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_ACTOR_EVIDENCE_BYTES: usize = 4 * 1024;

/// Canonical V16 proposal for opt-in managed namespace policy mode.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedProposal {
    kind: ManagedProposalKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedProposalKind {
    /// Bootstrap or steward policy mutation evaluated deterministically at apply.
    PolicyMutation {
        namespace: NamespaceName,
        issued_at: Timestamp,
        payload: Vec<u8>,
    },
    /// Operational broker command gated by sealed actor evidence at owner
    /// admission and deterministic indexed apply.
    AuthorizedCommand {
        actor_evidence: Vec<u8>,
        inner: DurableProposal,
    },
    /// Explicit owner-internal maintenance command (timers/expiry only).
    MaintenanceCommand { inner: DurableProposal },
}

// V16 postcard payload. Variant and field order are frozen format data.
#[derive(Deserialize, Serialize)]
enum Wire<'a> {
    PolicyMutation {
        namespace: &'a str,
        issued_at: u64,
        payload: &'a [u8],
    },
    AuthorizedCommand {
        actor_evidence: &'a [u8],
        inner: &'a [u8],
    },
    MaintenanceCommand {
        inner: &'a [u8],
    },
}

pub fn is_maintenance_command(kind: &CommandKind) -> bool {
    matches!(
        kind,
        CommandKind::ExpireLocks
            | CommandKind::ExpireMessages
            | CommandKind::ExpireSessionLocks
            | CommandKind::ActivateScheduled
            | CommandKind::ExpireDuplicateHistory
    )
}

fn is_retirement_command(kind: &CommandKind) -> bool {
    matches!(
        kind,
        CommandKind::BeginEntityRetirement | CommandKind::ContinueEntityRetirement { .. }
    )
}

impl ManagedProposal {
    pub fn policy_mutation(
        namespace: NamespaceName,
        issued_at: Timestamp,
        payload: Vec<u8>,
    ) -> Result<Self, Error> {
        if payload.is_empty() {
            return Err(Error::Malformed);
        }
        if payload.len() > MAX_NAMESPACE_POLICY_PAYLOAD_BYTES {
            return Err(Error::TooLarge);
        }
        Ok(Self {
            kind: ManagedProposalKind::PolicyMutation {
                namespace,
                issued_at,
                payload,
            },
        })
    }

    pub fn authorized_command(
        actor_evidence: Vec<u8>,
        inner: DurableProposal,
    ) -> Result<Self, Error> {
        if actor_evidence.is_empty() {
            return Err(Error::InvalidAuthority);
        }
        if actor_evidence.len() > MAX_ACTOR_EVIDENCE_BYTES {
            return Err(Error::TooLarge);
        }
        if is_maintenance_command(&inner.command().kind)
            || is_retirement_command(&inner.command().kind)
        {
            return Err(Error::InvalidAuthority);
        }
        Ok(Self {
            kind: ManagedProposalKind::AuthorizedCommand {
                actor_evidence,
                inner,
            },
        })
    }

    pub fn maintenance_command(inner: DurableProposal) -> Result<Self, Error> {
        if !matches!(inner.authority(), DurableProposalAuthority::Unbound)
            || !is_maintenance_command(&inner.command().kind)
        {
            return Err(Error::InvalidAuthority);
        }
        Ok(Self {
            kind: ManagedProposalKind::MaintenanceCommand { inner },
        })
    }

    pub fn kind(&self) -> &ManagedProposalKind {
        &self.kind
    }

    pub fn namespace(&self) -> &NamespaceName {
        match &self.kind {
            ManagedProposalKind::PolicyMutation { namespace, .. } => namespace,
            ManagedProposalKind::AuthorizedCommand { inner, .. }
            | ManagedProposalKind::MaintenanceCommand { inner } => &inner.command().namespace,
        }
    }

    pub fn issued_at(&self) -> Timestamp {
        match &self.kind {
            ManagedProposalKind::PolicyMutation { issued_at, .. } => *issued_at,
            ManagedProposalKind::AuthorizedCommand { inner, .. }
            | ManagedProposalKind::MaintenanceCommand { inner } => inner.command().issued_at,
        }
    }

    /// Stamps `issued_at` once at authoritative primary admission, preserving
    /// exact command intent, entity binding, and actor evidence.
    pub fn with_issued_at(&self, issued_at: Timestamp) -> Result<Self, Error> {
        match &self.kind {
            ManagedProposalKind::PolicyMutation {
                namespace, payload, ..
            } => Self::policy_mutation(namespace.clone(), issued_at, payload.clone()),
            ManagedProposalKind::AuthorizedCommand {
                actor_evidence,
                inner,
            } => {
                let stamped = stamp_inner(inner, issued_at)?;
                Self::authorized_command(actor_evidence.clone(), stamped)
            }
            ManagedProposalKind::MaintenanceCommand { inner } => {
                let stamped = stamp_inner(inner, issued_at)?;
                Self::maintenance_command(stamped)
            }
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        match &self.kind {
            ManagedProposalKind::PolicyMutation {
                namespace,
                issued_at,
                payload,
            } => {
                if payload.is_empty() {
                    return Err(Error::Malformed);
                }
                if payload.len() > MAX_NAMESPACE_POLICY_PAYLOAD_BYTES {
                    return Err(Error::TooLarge);
                }
                encode_version_bounded(
                    &Wire::PolicyMutation {
                        namespace: namespace.as_str(),
                        issued_at: issued_at.as_millis(),
                        payload: payload.as_slice(),
                    },
                    VERSION,
                    MAX_DURABLE_PROPOSAL_BYTES,
                )
            }
            ManagedProposalKind::AuthorizedCommand {
                actor_evidence,
                inner,
            } => {
                if actor_evidence.is_empty() {
                    return Err(Error::InvalidAuthority);
                }
                if actor_evidence.len() > MAX_ACTOR_EVIDENCE_BYTES {
                    return Err(Error::TooLarge);
                }
                let inner_bytes = inner.encode()?;
                encode_version_bounded(
                    &Wire::AuthorizedCommand {
                        actor_evidence: actor_evidence.as_slice(),
                        inner: inner_bytes.as_slice(),
                    },
                    VERSION,
                    MAX_DURABLE_PROPOSAL_BYTES,
                )
            }
            ManagedProposalKind::MaintenanceCommand { inner } => {
                let inner_bytes = inner.encode()?;
                encode_version_bounded(
                    &Wire::MaintenanceCommand {
                        inner: inner_bytes.as_slice(),
                    },
                    VERSION,
                    MAX_DURABLE_PROPOSAL_BYTES,
                )
            }
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_DURABLE_PROPOSAL_BYTES {
            return Err(Error::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || bytes.get(..4) != Some(MAGIC) {
            return Err(Error::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if version != VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let length = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if length != bytes.len() - HEADER_BYTES {
            return Err(Error::Malformed);
        }
        let (wire, unused) = postcard::take_from_bytes::<Wire<'_>>(&bytes[HEADER_BYTES..])
            .map_err(|_| Error::Malformed)?;
        if !unused.is_empty() {
            return Err(Error::Malformed);
        }
        let proposal = match wire {
            Wire::PolicyMutation {
                namespace,
                issued_at,
                payload,
            } => {
                let namespace =
                    NamespaceName::new(namespace).map_err(|_| Error::InvalidIdentifier)?;
                Self::policy_mutation(
                    namespace,
                    Timestamp::from_millis(issued_at),
                    payload.to_vec(),
                )?
            }
            Wire::AuthorizedCommand {
                actor_evidence,
                inner,
            } => {
                let inner = DurableProposal::decode(inner)?;
                Self::authorized_command(actor_evidence.to_vec(), inner)?
            }
            Wire::MaintenanceCommand { inner } => {
                let inner = DurableProposal::decode(inner)?;
                Self::maintenance_command(inner)?
            }
        };
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}

fn stamp_inner(inner: &DurableProposal, issued_at: Timestamp) -> Result<DurableProposal, Error> {
    let mut command = inner.command().clone();
    command.issued_at = issued_at;
    match inner.authority() {
        DurableProposalAuthority::Unbound => Ok(DurableProposal::unbound(command)),
        DurableProposalAuthority::Bound(binding) => {
            DurableProposal::bound(BoundCommand::new(binding.clone(), command))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, EntityPath, QueueConfig};

    #[test]
    fn v16_round_trips_and_ordinary_decoder_refuses_v16_and_v17() {
        let ns = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let policy = ManagedProposal::policy_mutation(
            ns.clone(),
            Timestamp::from_millis(1_000),
            vec![1, 2, 3, 4],
        )
        .unwrap();
        let encoded = policy.encode().unwrap();
        assert_eq!(&encoded[4..8], &16u32.to_be_bytes());
        assert_eq!(ManagedProposal::decode(&encoded).unwrap(), policy);
        assert_eq!(
            DurableProposal::decode(&encoded),
            Err(Error::UnsupportedVersion(16))
        );

        let mut v17 = encoded.clone();
        v17[4..8].copy_from_slice(&17u32.to_be_bytes());
        assert_eq!(
            ManagedProposal::decode(&v17),
            Err(Error::UnsupportedVersion(17))
        );
        assert_eq!(
            DurableProposal::decode(&v17),
            Err(Error::UnsupportedVersion(17))
        );

        let inner = DurableProposal::unbound(Command::new(
            ns.clone(),
            entity.clone(),
            Timestamp::UNIX_EPOCH,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ));
        let auth_cmd = ManagedProposal::authorized_command(vec![9, 8, 7], inner.clone()).unwrap();
        let stamped = auth_cmd.with_issued_at(Timestamp::from_millis(42)).unwrap();
        assert_eq!(stamped.issued_at(), Timestamp::from_millis(42));
        let auth_bytes = stamped.encode().unwrap();
        assert_eq!(ManagedProposal::decode(&auth_bytes).unwrap(), stamped);

        // Maintenance cannot be wrapped as an authorized user command.
        let maint_inner = DurableProposal::unbound(Command::new(
            ns,
            entity,
            Timestamp::from_millis(5),
            CommandKind::ExpireLocks,
        ));
        assert_eq!(
            ManagedProposal::authorized_command(vec![1], maint_inner.clone()),
            Err(Error::InvalidAuthority)
        );
        // Non-maintenance cannot be wrapped as MaintenanceCommand.
        assert_eq!(
            ManagedProposal::maintenance_command(inner),
            Err(Error::InvalidAuthority)
        );
        let maint = ManagedProposal::maintenance_command(maint_inner).unwrap();
        let maint_bytes = maint.encode().unwrap();
        assert_eq!(ManagedProposal::decode(&maint_bytes).unwrap(), maint);
    }
}
