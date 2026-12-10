//! Canonical bounded V17 proposal for immutable placement-group transactions.
//!
//! V17 is reserved exclusively for #537 (V16 is reserved for #534). This codec
//! carries no nested general [`super::DurableProposal`] envelope and performs
//! no catalog lookups, authority re-resolution, or AMQP body parsing.
//!
//! Prior single-command decoders (`DurableProposal::decode`) refuse V17, and
//! this dedicated V17 decoder refuses every other version including V11, V12,
//! and V16.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::{DurableProposalError as Error, HEADER_BYTES, MAGIC, encode_version_bounded};
use crate::{
    EntityBinding, EntityBindingKind, EntityPath, IndexedTransactionOperation, LockToken,
    MAX_GROUP_TRANSACTION_AMQP_BYTES, MAX_GROUP_TRANSACTION_OPERATIONS,
    MAX_GROUP_TRANSACTION_TARGETS, NamespaceName, PlacementGroupTransaction, SequenceNumber,
    Timestamp, TransactionPlacement, TransactionTargetRole,
};

/// Proposal version reserved exclusively for #537 placement-group transactions.
pub const TRANSACTION_PROPOSAL_VERSION: u32 = 17;
/// Full encoded V17 proposal ceiling (including 12-byte header, tags, bindings,
/// placement fingerprint, and metadata), strictly below the 1 MiB envelope cap.
pub const MAX_TRANSACTION_PROPOSAL_BYTES: usize = 512 * 1024;

const _: () = assert!(MAX_TRANSACTION_PROPOSAL_BYTES < super::MAX_DURABLE_PROPOSAL_BYTES);

/// One immutable placement-group transaction original with a single stamped
/// primary timestamp.
///
/// Decoding verifies canonical persistence shape and structural invariants only;
/// live incarnations, profiles, locks, budgets, and AMQP message content are
/// validated deterministically at indexed apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionProposal {
    transaction: PlacementGroupTransaction,
    issued_at: Timestamp,
}

// V17 postcard payload. Field and variant order are frozen format data.
#[derive(Deserialize, Serialize)]
struct Wire<'a> {
    namespace: &'a str,
    placement_fingerprint: [u8; 32],
    issued_at: u64,
    targets: Vec<TargetWire<'a>>,
    operations: Vec<OperationWire<'a>>,
}

#[derive(Deserialize, Serialize)]
struct TargetWire<'a> {
    path: &'a str,
    kind: TargetKindWire,
    generation: u64,
}

#[derive(Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
enum TargetKindWire {
    Queue,
    Topic,
    Subscription,
}

#[derive(Deserialize, Serialize)]
enum OperationWire<'a> {
    SendAmqp {
        target: u8,
        bytes: &'a [u8],
    },
    Complete {
        target: u8,
        sequence: u64,
        lock_token: u64,
    },
}

impl TransactionProposal {
    /// Wraps a validated [`PlacementGroupTransaction`] with one timestamp.
    pub fn new(
        transaction: PlacementGroupTransaction,
        issued_at: Timestamp,
    ) -> Result<Self, Error> {
        let proposal = Self {
            transaction,
            issued_at,
        };
        let _ = proposal.encode()?;
        Ok(proposal)
    }

    pub(crate) fn from_checked_parts(
        transaction: PlacementGroupTransaction,
        issued_at: Timestamp,
    ) -> Self {
        Self {
            transaction,
            issued_at,
        }
    }

    pub fn transaction(&self) -> &PlacementGroupTransaction {
        &self.transaction
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.transaction.placement()
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.transaction.placement().namespace()
    }

    pub fn issued_at(&self) -> Timestamp {
        self.issued_at
    }

    /// Stamps an unstamped forwarding intent once at primary admission.
    /// Rejects already-stamped proposals to prevent host restamping.
    pub fn stamp_once(&self, issued_at: Timestamp) -> Result<Self, Error> {
        if self.issued_at != Timestamp::UNIX_EPOCH {
            return Err(Error::InvalidAuthority);
        }
        Self::new(self.transaction.clone(), issued_at)
    }

    /// Encodes the canonical V17 original within [`MAX_TRANSACTION_PROPOSAL_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let targets = self
            .transaction
            .targets()
            .iter()
            .map(|binding| {
                if binding.namespace() != self.namespace()
                    || binding.target() != binding.owner()
                    || binding.generation() == 0
                {
                    return Err(Error::InvalidAuthority);
                }
                let kind = match binding.kind() {
                    EntityBindingKind::Queue => TargetKindWire::Queue,
                    EntityBindingKind::Topic => TargetKindWire::Topic,
                    EntityBindingKind::Subscription => TargetKindWire::Subscription,
                };
                Ok(TargetWire {
                    path: binding.target().as_str(),
                    kind,
                    generation: binding.generation(),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;

        let operations = self
            .transaction
            .operations()
            .iter()
            .map(|op| match op {
                IndexedTransactionOperation::SendAmqp { target, bytes } => {
                    let target = u8::try_from(*target).map_err(|_| Error::IntegerOutOfRange)?;
                    Ok(OperationWire::SendAmqp {
                        target,
                        bytes: bytes.as_slice(),
                    })
                }
                IndexedTransactionOperation::Complete {
                    target,
                    sequence,
                    lock_token,
                } => {
                    let target = u8::try_from(*target).map_err(|_| Error::IntegerOutOfRange)?;
                    Ok(OperationWire::Complete {
                        target,
                        sequence: sequence.as_u64(),
                        lock_token: lock_token.as_u64(),
                    })
                }
            })
            .collect::<Result<Vec<_>, Error>>()?;

        encode_version_bounded(
            &Wire {
                namespace: self.namespace().as_str(),
                placement_fingerprint: *self.placement().fingerprint(),
                issued_at: self.issued_at.as_millis(),
                targets,
                operations,
            },
            TRANSACTION_PROPOSAL_VERSION,
            MAX_TRANSACTION_PROPOSAL_BYTES,
        )
    }

    /// Decodes only a canonical V17 original, enforcing framing, version, size,
    /// canonical target ordering, role/kind compatibility, and exact re-encode
    /// identity without touching domain state or parsing AMQP bodies.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_TRANSACTION_PROPOSAL_BYTES {
            return Err(Error::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || bytes.get(..4) != Some(MAGIC) {
            return Err(Error::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if version != TRANSACTION_PROPOSAL_VERSION {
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

        if wire.targets.is_empty() || wire.targets.len() > MAX_GROUP_TRANSACTION_TARGETS {
            return Err(Error::InvalidAuthority);
        }
        if wire.operations.is_empty() || wire.operations.len() > MAX_GROUP_TRANSACTION_OPERATIONS {
            return Err(Error::InvalidAuthority);
        }

        let namespace = NamespaceName::new(wire.namespace).map_err(|_| Error::InvalidIdentifier)?;
        let placement = TransactionPlacement::new(namespace.clone(), wire.placement_fingerprint);

        let mut targets = Vec::with_capacity(wire.targets.len());
        let mut seen_paths = BTreeSet::new();
        for target in wire.targets {
            if target.generation == 0 {
                return Err(Error::InvalidAuthority);
            }
            let path =
                EntityPath::from_internal(target.path).map_err(|_| Error::InvalidIdentifier)?;
            if path.is_dead_letter_queue() || path.is_management() {
                return Err(Error::InvalidAuthority);
            }
            let (kind, role_check) = match target.kind {
                TargetKindWire::Queue => {
                    (EntityBindingKind::Queue, TransactionTargetRole::QueueSend)
                }
                TargetKindWire::Topic => (
                    EntityBindingKind::Topic,
                    TransactionTargetRole::TopicPublish,
                ),
                TargetKindWire::Subscription => (
                    EntityBindingKind::Subscription,
                    TransactionTargetRole::SubscriptionSettle,
                ),
            };
            role_check
                .validate_target_path(&path)
                .map_err(|_| Error::InvalidAuthority)?;
            if !seen_paths.insert(path.clone()) {
                return Err(Error::InvalidAuthority);
            }
            targets.push(EntityBinding::new(
                namespace.clone(),
                path.clone(),
                path,
                kind,
                target.generation,
            ));
        }

        let mut operations = Vec::with_capacity(wire.operations.len());
        let mut amqp_bytes = 0usize;
        let mut next_new_target = 0usize;
        for op in wire.operations {
            match op {
                OperationWire::SendAmqp { target, bytes } => {
                    let target = usize::from(target);
                    let binding = targets.get(target).ok_or(Error::InvalidAuthority)?;
                    if !matches!(
                        binding.kind(),
                        EntityBindingKind::Queue | EntityBindingKind::Topic
                    ) {
                        return Err(Error::InvalidAuthority);
                    }
                    if target > next_new_target {
                        return Err(Error::NonCanonical);
                    }
                    if target == next_new_target {
                        next_new_target += 1;
                    }
                    amqp_bytes = amqp_bytes
                        .checked_add(bytes.len())
                        .filter(|total| *total <= MAX_GROUP_TRANSACTION_AMQP_BYTES)
                        .ok_or(Error::TooLarge)?;
                    operations.push(IndexedTransactionOperation::SendAmqp {
                        target,
                        bytes: bytes.to_vec(),
                    });
                }
                OperationWire::Complete {
                    target,
                    sequence,
                    lock_token,
                } => {
                    let target = usize::from(target);
                    let binding = targets.get(target).ok_or(Error::InvalidAuthority)?;
                    if !matches!(
                        binding.kind(),
                        EntityBindingKind::Queue | EntityBindingKind::Subscription
                    ) {
                        return Err(Error::InvalidAuthority);
                    }
                    if target > next_new_target {
                        return Err(Error::NonCanonical);
                    }
                    if target == next_new_target {
                        next_new_target += 1;
                    }
                    operations.push(IndexedTransactionOperation::Complete {
                        target,
                        sequence: SequenceNumber::new(sequence),
                        lock_token: LockToken::new(lock_token),
                    });
                }
            }
        }
        if next_new_target != targets.len() {
            return Err(Error::InvalidAuthority);
        }

        let transaction = PlacementGroupTransaction::from_canonical_parts(
            placement, targets, operations, amqp_bytes,
        );
        let proposal = Self {
            transaction,
            issued_at: Timestamp::from_millis(wire.issued_at),
        };
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}
