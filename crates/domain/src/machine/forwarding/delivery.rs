//! Destination-owned policy, quota and idempotent effects for the source outbox.

mod rows;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use storage::{StateStore, WriteBatch};

use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DestinationCommitProof,
    DurableProposalError, EntityBindingKind, ForwardingDeliveryProposal, ForwardingDestinationRole,
    ForwardingOutboxEntry, ForwardingOutboxPayload, ForwardingQuotaAccount, ForwardingQuotaError,
    ForwardingSide, MessageContent, MessageRecord, NamespaceName, PlacementBoundAuthority,
    SequenceNumber, StateMachine, Timestamp, TransactionPlacement, codec,
    machine::{GroupTransactionFailure, send::SendInput},
};

use super::outbox::{ForwardingOutboxFailure, wire::Authority};
use ForwardingOutboxFailure::{Fault, Refused};
pub use rows::ForwardingDestinationQuota;
pub(crate) use rows::validate_destination_state;
use rows::{Ledger, Receipt, ledger_key, receipt_key};

const MAX_AUTHORIZED_SOURCE_PLACEMENTS: usize = 16;

/// A trusted destination policy update or one immutable source obligation.
/// Only the typed private primary submits these originals to consensus.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingDestinationOperation {
    destination: PlacementBoundAuthority,
    kind: Kind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Kind {
    Configure(Policy),
    Deliver(Box<ForwardingOutboxEntry>),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Policy {
    sources: Vec<[u8; 32]>,
    limit_bytes: u64,
}

impl Policy {
    fn is_canonical(&self) -> bool {
        self.sources.len() <= MAX_AUTHORIZED_SOURCE_PLACEMENTS
            && self.sources.windows(2).all(|pair| pair[0] < pair[1])
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) enum OperationWire {
    Configure {
        destination: Authority,
        sources: Vec<[u8; 32]>,
        limit_bytes: u64,
    },
    Deliver {
        sequence: SequenceNumber,
        pending: Vec<u8>,
    },
}

impl ForwardingDestinationOperation {
    /// An empty allowlist revokes new deliveries and a zero limit reserves no
    /// budget. Prior receipts remain answerable under the original identity.
    pub fn configure(
        destination: PlacementBoundAuthority,
        sources: &[TransactionPlacement],
        limit_bytes: u64,
    ) -> Result<Self, DurableProposalError> {
        if destination.is_shadow()
            || destination.generation() == 0
            || destination.kind() == EntityBindingKind::Subscription
            || sources.len() > MAX_AUTHORIZED_SOURCE_PLACEMENTS
            || sources
                .iter()
                .any(|source| source.namespace() != destination.namespace())
        {
            return Err(DurableProposalError::InvalidAuthority);
        }
        let mut sources: Vec<_> = sources.iter().map(|source| *source.fingerprint()).collect();
        sources.sort_unstable();
        sources.dedup();
        Ok(Self {
            destination,
            kind: Kind::Configure(Policy {
                sources,
                limit_bytes,
            }),
        })
    }

    pub fn deliver(entry: ForwardingOutboxEntry) -> Self {
        Self {
            destination: entry.plan().destination().authority().clone(),
            kind: Kind::Deliver(Box::new(entry)),
        }
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.destination.placement()
    }

    pub(crate) fn wire(&self) -> Result<OperationWire, DurableProposalError> {
        Ok(match &self.kind {
            Kind::Configure(policy) => OperationWire::Configure {
                destination: Authority::capture(&self.destination),
                sources: policy.sources.clone(),
                limit_bytes: policy.limit_bytes,
            },
            Kind::Deliver(entry) => OperationWire::Deliver {
                sequence: entry.operation_id().obligation_sequence(),
                pending: entry.delivery_bytes()?,
            },
        })
    }

    pub(crate) fn from_wire(
        namespace: &NamespaceName,
        wire: OperationWire,
    ) -> Result<Self, DurableProposalError> {
        Ok(match wire {
            OperationWire::Configure {
                destination,
                sources,
                limit_bytes,
            } => {
                let destination = destination.resolve(namespace)?;
                let policy = Policy {
                    sources,
                    limit_bytes,
                };
                if destination.kind() == EntityBindingKind::Subscription || !policy.is_canonical() {
                    return Err(DurableProposalError::InvalidAuthority);
                }
                Self {
                    destination,
                    kind: Kind::Configure(policy),
                }
            }
            OperationWire::Deliver { sequence, pending } => Self::deliver(
                ForwardingOutboxEntry::from_delivery_bytes(namespace, sequence, &pending)?,
            ),
        })
    }
}

impl<S: StateStore> StateMachine<S> {
    pub(crate) fn prepare_forwarding_delivery(
        &self,
        proposal: &ForwardingDeliveryProposal,
        expected: Option<&TransactionPlacement>,
    ) -> Result<(CommandOutcome, WriteBatch), ForwardingOutboxFailure> {
        let operation = proposal.operation();
        if expected.is_some_and(|placement| placement != operation.placement()) {
            return Err(Fault(BrokerError::InvalidEntityBinding));
        }
        let Some((term, index)) = proposal.position() else {
            return Err(Fault(BrokerError::ForwardingDestinationCorrupt));
        };
        let issued_at = proposal.issued_at();
        let destination = &operation.destination;
        match &operation.kind {
            Kind::Configure(policy) => {
                self.prepare_forwarding_policy(destination, policy, issued_at)
            }
            Kind::Deliver(entry) => {
                self.prepare_destination_commit(destination, entry, issued_at, term, index)
            }
        }
    }

    fn prepare_forwarding_policy(
        &self,
        destination: &PlacementBoundAuthority,
        policy: &Policy,
        issued_at: Timestamp,
    ) -> Result<(CommandOutcome, WriteBatch), ForwardingOutboxFailure> {
        let role = ForwardingDestinationRole::from_binding_kind(destination.kind())
            .map_err(|error| Refused(error.into_broker_error()))?;
        self.resolve_forwarding_destination(destination.placement(), destination, role)
            .map_err(|error| {
                if error.is_infrastructure_fault() {
                    Fault(error.into_broker_error())
                } else {
                    Refused(error.into_broker_error())
                }
            })?;
        let mut ledger = self
            .destination_ledger(destination)?
            .unwrap_or_else(|| Ledger::empty(destination, policy.clone()));
        if ledger.committed_bytes > policy.limit_bytes {
            return Err(quota_refusal(ledger.committed_bytes, policy.limit_bytes));
        }
        self.check_issued_at(issued_at)?;
        ledger.policy = policy.clone();
        let mut batch = WriteBatch::default();
        batch.push_put(
            ledger_key(destination),
            codec::encode(&ledger).map_err(BrokerError::from)?,
        );
        Self::stage_applied_time(issued_at, &mut batch)?;
        Ok((CommandOutcome::ForwardingDestinationConfigured, batch))
    }

    fn prepare_destination_commit(
        &self,
        destination: &PlacementBoundAuthority,
        entry: &ForwardingOutboxEntry,
        issued_at: Timestamp,
        term: u64,
        index: u64,
    ) -> Result<(CommandOutcome, WriteBatch), ForwardingOutboxFailure> {
        let operation = entry.operation_id();
        let key = receipt_key(operation);
        let pending = entry
            .delivery_bytes()
            .map_err(|_| Fault(BrokerError::ForwardingOutboxCorrupt))?;
        let digest = Sha256::digest(&pending).into();
        // Duplicates are historical evidence, even if the destination later
        // changes its admission policy or the entity incarnation is retired.
        if let Some(receipt) = self.destination_receipt(operation)? {
            if !receipt.matches(destination, &digest) {
                return Err(Refused(BrokerError::ForwardingDeliveryConflict));
            }
            return Ok((receipt.outcome(true), WriteBatch::default()));
        }
        let minimum = entry.minimum_destination_term();
        if term < minimum {
            return Err(Refused(BrokerError::ForwardingDestinationTerm {
                term,
                minimum,
            }));
        }
        let not_authorized = || Refused(BrokerError::ForwardingDestinationNotAuthorized);
        let mut ledger = self
            .destination_ledger(destination)?
            .ok_or_else(not_authorized)?;
        if ledger
            .policy
            .sources
            .binary_search(operation.source_authority().placement().fingerprint())
            .is_err()
        {
            return Err(not_authorized());
        }
        self.check_issued_at(issued_at)?;

        let payload = DestinationPayload::decode(entry.payload())?;
        let input = payload.input(issued_at);
        let message_bytes = input.envelope.map_or(input.body.len(), |envelope| {
            crate::content::effective_copy_len(
                envelope.as_bytes(),
                envelope.overlay(),
                envelope.removals(),
            )
        });
        let charged_bytes = message_bytes.max(1) as u64;
        let next_total = ForwardingQuotaAccount::admission_total(
            ForwardingSide::Destination,
            usize::MAX,
            ledger.committed_bytes,
            Some(ledger.policy.limit_bytes),
            message_bytes,
            charged_bytes,
        )
        .map_err(|error| match error {
            ForwardingQuotaError::QuotaExceeded {
                committed,
                additional,
                limit,
                ..
            } => quota_refusal(committed + additional, limit),
            ForwardingQuotaError::ArithmeticOverflow => {
                quota_refusal(u64::MAX, ledger.policy.limit_bytes)
            }
            _ => Fault(BrokerError::ForwardingDestinationCorrupt),
        })?;
        let command = Command::new(
            destination.namespace().clone(),
            destination.owner().clone(),
            issued_at,
            CommandKind::ExpireLocks,
        );
        let (effect, mut batch) = self
            .prepare_forwarded_effect(destination, &command, input, message_bytes)
            .map_err(|error| match error {
                GroupTransactionFailure::Deterministic(error) => Refused(error),
                GroupTransactionFailure::Fault(error) => Fault(error),
            })?;
        let receipt = Receipt::new(
            operation,
            destination,
            digest,
            DestinationCommitProof {
                term,
                commit_index: index,
                effect,
            },
            charged_bytes,
            issued_at,
        );
        ledger.committed_bytes = next_total;
        ledger.committed_operations += 1; // each operation charges at least one byte
        batch.push_put(key, codec::encode(&receipt).map_err(BrokerError::from)?);
        batch.push_put(
            ledger_key(destination),
            codec::encode(&ledger).map_err(BrokerError::from)?,
        );
        Self::stage_applied_time(issued_at, &mut batch)?;
        Ok((receipt.outcome(false), batch))
    }
}

fn quota_refusal(committed: u64, limit: u64) -> ForwardingOutboxFailure {
    Refused(BrokerError::ForwardingDestinationQuotaExceeded { committed, limit })
}

enum DestinationPayload {
    Amqp(crate::MessageInput),
    Stored(MessageRecord),
}

impl DestinationPayload {
    fn decode(payload: &ForwardingOutboxPayload) -> Result<Self, ForwardingOutboxFailure> {
        match payload {
            ForwardingOutboxPayload::Amqp(bytes) => {
                let input = MessageContent::AmqpTextIds(bytes.clone())
                    .derive()
                    .map_err(BrokerError::from)?;
                Ok(Self::Amqp(input))
            }
            ForwardingOutboxPayload::StoredMessage(bytes) => Ok(Self::Stored(
                MessageRecord::decode(bytes).map_err(BrokerError::from)?,
            )),
        }
    }

    fn input(&self, issued_at: Timestamp) -> SendInput<'_> {
        match self {
            Self::Amqp(input) => SendInput {
                format: crate::MessageRecordFormat::V3,
                ..SendInput::from(input)
            },
            Self::Stored(message) => SendInput {
                message_id: &message.message_id,
                body: &message.body,
                time_to_live_millis: message
                    .expires_at
                    .map(|expiry| expiry.as_millis().saturating_sub(issued_at.as_millis())),
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: message.envelope.as_ref(),
                format: message.format,
            },
        }
    }
}
