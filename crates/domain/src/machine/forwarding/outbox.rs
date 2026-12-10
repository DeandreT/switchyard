//! Indexed source custody. Only acknowledgement of the stored operation and
//! route can release its pending row and source quota charge.

mod rows;
mod wire;

use serde::{Deserialize, Serialize};
use storage::{StateStore, WriteBatch};

use super::{
    DestinationDeliveryOutcome, ForwardingAtomicityRequirement, ForwardingCompletionError,
    ForwardingPlacementError, ForwardingPlan, ForwardingQuotaAccount, ForwardingQuotaError,
    ForwardingSourceRole, SourceCompletionDecision, check_forwarding_hop_count,
};
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposalError,
    ForwardingCompletionRejectionKind as Rejection, LockToken, MAX_MESSAGE_ID_CHARACTERS,
    MessageContent, NamespaceName, PlacementBoundAuthority, SequenceNumber, StateMachine,
    Timestamp, TransactionError, TransactionPlacement, codec, keys,
    validate_transaction_amqp_bytes,
};

pub(crate) use rows::validate_forwarding_outbox;
pub use rows::{ForwardingOutboxEntry, ForwardingOutboxLedger, ForwardingOutboxPayload};
use rows::{Ledger, Record};
use wire::{Authority, Outcome, Route};

pub const MAX_FORWARDING_OUTBOX_PAYLOAD_BYTES: usize = 256 * 1024;
const MAX_DEAD_LETTER_TEXT_BYTES: usize = 1024;

/// Source transition whose message is transferred into outbox custody.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum ForwardingSourceMutation {
    SendAmqp {
        bytes: Vec<u8>,
    },
    CompleteLocked {
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
    DeadLetterLocked {
        sequence: SequenceNumber,
        lock_token: LockToken,
        reason: String,
        description: String,
    },
}

/// Trusted source intent; neither AMQP nor the private loopback protocol
/// accepts this type from callers. The V18 codec is for replication and replay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingOutboxOperation {
    source: PlacementBoundAuthority,
    kind: OperationKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
enum OperationKind {
    Commit {
        route: Box<Route>,
        mutation: ForwardingSourceMutation,
        incoming_hops: u8,
        limit_bytes: Option<u64>,
    },
    Complete {
        sequence: SequenceNumber,
        outcome: Outcome,
    },
}

#[derive(Deserialize, Serialize)]
pub(crate) struct OperationWire {
    source: Authority,
    kind: OperationKind,
}

impl ForwardingOutboxOperation {
    pub fn commit_source(
        plan: &ForwardingPlan,
        mutation: ForwardingSourceMutation,
        incoming_hops: u8,
        limit_bytes: Option<u64>,
        minimum_destination_term: u64,
    ) -> Self {
        Self {
            source: plan.source().authority().clone(),
            kind: OperationKind::Commit {
                route: Box::new(Route::capture(plan, minimum_destination_term)),
                mutation,
                incoming_hops,
                limit_bytes,
            },
        }
    }

    /// `outcome` comes from the trusted destination delivery boundary. Shape
    /// verification does not establish live destination commit authority.
    pub fn complete_obligation(
        source: PlacementBoundAuthority,
        sequence: SequenceNumber,
        outcome: &DestinationDeliveryOutcome,
    ) -> Result<Self, DurableProposalError> {
        if let DestinationDeliveryOutcome::Acknowledged(ack) = outcome
            && ack.operation_id().source_authority().namespace() != source.namespace()
        {
            return Err(DurableProposalError::InvalidAuthority);
        }
        let kind = OperationKind::Complete {
            sequence,
            outcome: Outcome::capture(outcome),
        };
        Self::from_wire(
            source.namespace(),
            OperationWire {
                source: Authority::capture(&source),
                kind,
            },
        )
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.source.placement()
    }

    pub(crate) fn wire(&self) -> OperationWire {
        OperationWire {
            source: Authority::capture(&self.source),
            kind: self.kind.clone(),
        }
    }

    pub(crate) fn from_wire(
        namespace: &NamespaceName,
        wire: OperationWire,
    ) -> Result<Self, DurableProposalError> {
        let source = wire.source.resolve(namespace)?;
        match &wire.kind {
            OperationKind::Commit { route, .. } => {
                route.plan(source.clone())?;
            }
            OperationKind::Complete { sequence, outcome } => {
                if sequence.as_u64() == 0 {
                    return Err(DurableProposalError::InvalidAuthority);
                }
                outcome.resolve(namespace)?;
            }
        }
        Ok(Self {
            source,
            kind: wire.kind,
        })
    }
}

pub(crate) enum ForwardingOutboxFailure {
    Refused(BrokerError),
    Fault(BrokerError),
}
use ForwardingOutboxFailure::{Fault, Refused};

// Explicitly isolate persisted-state and backend faults from committed refusals.
impl From<BrokerError> for ForwardingOutboxFailure {
    fn from(error: BrokerError) -> Self {
        match error {
            BrokerError::Storage(_)
            | BrokerError::Codec(_)
            | BrokerError::Identifier(_)
            | BrokerError::ForwardingOutboxCorrupt
            | BrokerError::EntityMetadataCorrupt
            | BrokerError::MalformedIndexKey
            | BrokerError::DanglingIndexEntry { .. } => Fault(error),
            other => Refused(other),
        }
    }
}

impl<S: StateStore> StateMachine<S> {
    pub(crate) fn prepare_forwarding_outbox(
        &self,
        operation: &ForwardingOutboxOperation,
        issued_at: Timestamp,
        expected: Option<&TransactionPlacement>,
    ) -> Result<(CommandOutcome, WriteBatch), ForwardingOutboxFailure> {
        if expected.is_some_and(|placement| placement != operation.placement()) {
            return Err(Fault(BrokerError::InvalidEntityBinding));
        }
        let source = &operation.source;
        let mut batch = WriteBatch::default();
        let outcome = match &operation.kind {
            OperationKind::Commit {
                route,
                mutation,
                incoming_hops,
                limit_bytes,
            } => self.stage_forwarding_source(
                source,
                route,
                mutation,
                *incoming_hops,
                *limit_bytes,
                issued_at,
                &mut batch,
            )?,
            OperationKind::Complete { sequence, outcome } => {
                self.stage_forwarding_completion(source, *sequence, outcome, issued_at, &mut batch)?
            }
        };
        Self::stage_applied_time(issued_at, &mut batch)?;
        Ok((outcome, batch))
    }

    #[expect(clippy::too_many_arguments)]
    fn stage_forwarding_source(
        &self,
        source: &PlacementBoundAuthority,
        route: &Route,
        mutation: &ForwardingSourceMutation,
        incoming_hops: u8,
        limit_bytes: Option<u64>,
        issued_at: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, ForwardingOutboxFailure> {
        let intent = route.plan(source.clone()).map_err(|_| corrupt())?;
        let live_source = self
            .resolve_forwarding_source(source.placement(), source, intent.source().role())
            .map_err(placement_error)?;
        if live_source.parent_topic() != intent.source().parent_topic() {
            return Err(Refused(BrokerError::StaleEntityBinding));
        }
        let destination = intent.destination();
        let live_destination = if destination.placement() == source.placement() {
            self.resolve_forwarding_destination(
                source.placement(),
                destination.authority(),
                destination.role(),
            )
            .map_err(placement_error)?
        } else {
            destination.clone()
        };
        let plan = ForwardingPlan::from_resolved(
            live_source,
            live_destination,
            ForwardingAtomicityRequirement::DurableOutboxAtLeastOnce,
        )
        .map_err(placement_error)?;
        let hop_count = check_forwarding_hop_count(incoming_hops).map_err(placement_error)?;
        let ledger_key = rows::ledger_key(source);
        let persisted = self.read_outbox_ledger(source)?;
        let persisted_limit = persisted.as_ref().and_then(|ledger| ledger.limit_bytes);
        if limit_bytes == Some(0)
            || (persisted.is_some() && limit_bytes.is_some() && persisted_limit != limit_bytes)
        {
            return Err(Refused(BrokerError::ForwardingOutboxLimitConflict {
                persisted: persisted_limit,
                requested: limit_bytes,
            }));
        }
        let mut ledger = persisted.unwrap_or_else(|| Ledger::empty(source, limit_bytes));
        self.check_issued_at(issued_at)?;

        let (source_sequence, payload, dead_letter) = match mutation {
            ForwardingSourceMutation::SendAmqp { bytes } => {
                let (sequence, admitted) =
                    self.stage_forwarding_send(&plan, bytes, issued_at, batch)?;
                if !admitted {
                    return Ok(CommandOutcome::ForwardingSourceDuplicateSuppressed {
                        source_sequence: sequence,
                    });
                }
                (sequence, ForwardingOutboxPayload::Amqp(bytes.clone()), None)
            }
            ForwardingSourceMutation::CompleteLocked {
                sequence,
                lock_token,
            } => {
                if !matches!(
                    plan.source().role(),
                    ForwardingSourceRole::Queue | ForwardingSourceRole::Subscription
                ) {
                    return Err(Refused(BrokerError::InvalidEntityBinding));
                }
                let payload =
                    self.stage_forwarding_lock(source, *sequence, *lock_token, issued_at, batch)?;
                (*sequence, payload, None)
            }
            ForwardingSourceMutation::DeadLetterLocked {
                sequence,
                lock_token,
                reason,
                description,
            } => {
                if !matches!(
                    plan.source().role(),
                    ForwardingSourceRole::QueueDeadLetter
                        | ForwardingSourceRole::SubscriptionDeadLetter
                ) {
                    return Err(Refused(BrokerError::InvalidEntityBinding));
                }
                require_size(
                    reason.len().max(description.len()),
                    MAX_DEAD_LETTER_TEXT_BYTES,
                )?;
                let payload =
                    self.stage_forwarding_lock(source, *sequence, *lock_token, issued_at, batch)?;
                (
                    *sequence,
                    payload,
                    Some((reason.clone(), description.clone())),
                )
            }
        };

        let obligation_sequence = ledger.next_sequence;
        let key = rows::record_key(source, obligation_sequence);
        if self.store().get(&key).map_err(BrokerError::from)?.is_some() {
            return Err(corrupt());
        }
        let next = obligation_sequence
            .as_u64()
            .checked_add(1)
            .ok_or(Refused(BrokerError::SequenceNumberExhausted))?;
        let (message_bytes, charged_bytes) = payload.sizes()?;
        ledger.committed_bytes = ForwardingQuotaAccount::source_admission_total(
            plan.quota().source(),
            ledger.committed_bytes,
            ledger.limit_bytes,
            message_bytes,
            charged_bytes,
        )
        .map_err(quota_error)?;
        ledger.active_obligations += 1; // strictly below the high-water mark
        ledger.next_sequence = SequenceNumber::new(next);
        let record = Record {
            route: Route::capture(&plan, route.minimum_destination_term),
            source: Authority::capture(source),
            source_sequence,
            hop_count,
            charged_bytes,
            committed_at: issued_at,
            payload,
            dead_letter,
        };
        batch.push_put(key, codec::encode(&record).map_err(BrokerError::from)?);
        batch.push_put(
            ledger_key,
            codec::encode(&ledger).map_err(BrokerError::from)?,
        );
        Ok(CommandOutcome::ForwardingSourceCommitted {
            source_sequence,
            obligation_sequence,
            charged_bytes,
            committed_bytes: ledger.committed_bytes,
            active_obligations: ledger.active_obligations,
            hop_count,
        })
    }

    fn stage_forwarding_completion(
        &self,
        source: &PlacementBoundAuthority,
        sequence: SequenceNumber,
        outcome: &Outcome,
        issued_at: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, ForwardingOutboxFailure> {
        // Historic obligations belong to the original incarnation and can
        // complete even after the source name has been retired or recreated.
        let not_pending = || Refused(BrokerError::ForwardingObligationNotPending { sequence });
        let entry = self
            .forwarding_outbox_entry(source, sequence)?
            .ok_or_else(not_pending)?;
        let mut ledger = self.read_outbox_ledger(source)?.ok_or_else(corrupt)?;
        if sequence >= ledger.next_sequence {
            return Err(corrupt());
        }
        let outcome = outcome.resolve(source.namespace()).map_err(|_| corrupt())?;
        if let DestinationDeliveryOutcome::Acknowledged(ack) = &outcome
            && ack.destination_term() < entry.minimum_destination_term()
        {
            return Err(completion_refusal(Rejection::StaleDestinationTerm));
        }
        let plan = entry.plan();
        let operation_id = entry.operation_id();
        let decision = plan
            .evaluate_source_completion(operation_id, &outcome)
            .map_err(|error| completion_refusal(completion_rejection(error)))?;
        let verified = match decision {
            SourceCompletionDecision::Complete(verified) => verified,
            SourceCompletionDecision::RetainPendingForRetry => {
                return Err(completion_refusal(match outcome {
                    DestinationDeliveryOutcome::Ambiguous => Rejection::AmbiguousOutcome,
                    DestinationDeliveryOutcome::RetryableRefusal(_) => Rejection::RetryableRefusal,
                    _ => Rejection::MissingAcknowledgement,
                }));
            }
            SourceCompletionDecision::RetainForTerminalDisposition(_) => {
                return Err(completion_refusal(
                    Rejection::TerminalRefusalRequiresDisposition,
                ));
            }
        };
        self.check_issued_at(issued_at)?;
        let released_bytes = entry.charged_bytes();
        ledger.committed_bytes = ledger
            .committed_bytes
            .checked_sub(released_bytes)
            .ok_or_else(corrupt)?;
        ledger.active_obligations = ledger
            .active_obligations
            .checked_sub(1)
            .ok_or_else(corrupt)?;
        ledger.check(source)?;
        batch.push_delete(rows::record_key(source, sequence));
        batch.push_put(
            rows::ledger_key(source),
            codec::encode(&ledger).map_err(BrokerError::from)?,
        );
        Ok(CommandOutcome::ForwardingObligationCompleted {
            obligation_sequence: sequence,
            released_bytes,
            remaining_committed_bytes: ledger.committed_bytes,
            remaining_obligations: ledger.active_obligations,
            destination_status: verified.status(),
        })
    }

    fn stage_forwarding_send(
        &self,
        plan: &ForwardingPlan,
        bytes: &[u8],
        issued_at: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<(SequenceNumber, bool), ForwardingOutboxFailure> {
        let source = plan.source();
        require_size(
            bytes.len(),
            source
                .max_message_bytes()
                .min(MAX_FORWARDING_OUTBOX_PAYLOAD_BYTES),
        )?;
        validate_transaction_amqp_bytes(bytes).map_err(|error| match error {
            TransactionError::Operation { source, .. } => Refused(source),
            _ => Refused(BrokerError::TransactionUnsupportedAmqp { index: 0 }),
        })?;
        let content = MessageContent::AmqpTextIds(bytes.to_vec());
        let derived = content.derive().map_err(BrokerError::from)?;
        let characters = derived.message_id.chars().count();
        if characters > MAX_MESSAGE_ID_CHARACTERS {
            return Err(Refused(BrokerError::MessageIdTooLong {
                characters,
                maximum: MAX_MESSAGE_ID_CHARACTERS,
            }));
        }
        let command = source_command(source.authority(), issued_at, CommandKind::ExpireLocks);
        let stored = match source.role() {
            ForwardingSourceRole::Queue => {
                let config = self.load_config(&command)?;
                self.stage_duplicate_history(
                    &command,
                    &config,
                    [derived.message_id.as_str()],
                    batch,
                )?
            }
            ForwardingSourceRole::TopicTransfer => {
                let config = self
                    .topic_config(&command.namespace, &command.entity)?
                    .ok_or(Refused(BrokerError::TopicNotFound))?;
                self.stage_topic_duplicate_history(
                    &command,
                    &config,
                    [derived.message_id.as_str()],
                    batch,
                )?
            }
            _ => return Err(Refused(BrokerError::InvalidEntityBinding)),
        };
        let mut counters = self.load_counters(&command)?;
        let sequence = SequenceNumber::new(counters.next_sequence);
        counters.next_sequence = counters
            .next_sequence
            .checked_add(1)
            .ok_or(Refused(BrokerError::SequenceNumberExhausted))?;
        batch.push_put(
            keys::queue_counters(&command.namespace, &command.entity),
            codec::encode(&counters).map_err(BrokerError::from)?,
        );
        Ok((sequence, stored[0]))
    }

    fn stage_forwarding_lock(
        &self,
        source: &PlacementBoundAuthority,
        sequence: SequenceNumber,
        lock_token: LockToken,
        issued_at: Timestamp,
        batch: &mut WriteBatch,
    ) -> Result<ForwardingOutboxPayload, ForwardingOutboxFailure> {
        let command = source_command(
            source,
            issued_at,
            CommandKind::Complete {
                sequence,
                lock_token,
            },
        );
        let held = self.held_lock(&command, sequence, lock_token)?;
        let payload = ForwardingOutboxPayload::StoredMessage(
            codec::message::encode(&held.record).map_err(BrokerError::from)?,
        );
        if held.record.sequence != sequence || held.record.session_id.is_some() {
            return Err(corrupt());
        }
        self.stage_completed_delivery(&command, sequence, &held, batch)?;
        Ok(payload)
    }
}

fn source_command(
    source: &PlacementBoundAuthority,
    issued_at: Timestamp,
    kind: CommandKind,
) -> Command {
    Command::new(
        source.namespace().clone(),
        source.owner().clone(),
        issued_at,
        kind,
    )
}

fn corrupt() -> ForwardingOutboxFailure {
    Fault(BrokerError::ForwardingOutboxCorrupt)
}

fn require_size(body_bytes: usize, maximum_bytes: usize) -> Result<(), BrokerError> {
    if body_bytes > maximum_bytes {
        return Err(BrokerError::MessageTooLarge {
            body_bytes,
            maximum_bytes,
        });
    }
    Ok(())
}

fn placement_error(error: ForwardingPlacementError) -> ForwardingOutboxFailure {
    match error {
        ForwardingPlacementError::HopLimitExceeded { hops, maximum } => {
            Refused(BrokerError::ForwardingHopLimitExceeded { hops, maximum })
        }
        fault if fault.is_infrastructure_fault() => Fault(fault.into_broker_error()),
        refusal => Refused(refusal.into_broker_error()),
    }
}

fn quota_error(error: ForwardingQuotaError) -> ForwardingOutboxFailure {
    match error {
        ForwardingQuotaError::QuotaExceeded {
            committed,
            additional,
            limit,
            ..
        } => Refused(BrokerError::ForwardingOutboxQuotaExceeded {
            committed: committed + additional,
            limit,
        }),
        ForwardingQuotaError::MessageTooLarge {
            message_bytes,
            max_message_bytes,
            ..
        } => Refused(BrokerError::MessageTooLarge {
            body_bytes: message_bytes,
            maximum_bytes: max_message_bytes,
        }),
        _ => corrupt(),
    }
}

fn completion_refusal(kind: Rejection) -> ForwardingOutboxFailure {
    Refused(BrokerError::ForwardingCompletionRejected { kind })
}

fn completion_rejection(error: ForwardingCompletionError) -> Rejection {
    use ForwardingCompletionError as E;
    match error {
        E::InvalidOperationId
        | E::SourcePlacementMismatch
        | E::SourceAuthorityMismatch
        | E::OperationIdMismatch => Rejection::OperationIdMismatch,
        E::InvalidDestinationAuthority
        | E::DestinationPlacementMismatch
        | E::DestinationAuthorityMismatch => Rejection::DestinationAuthorityMismatch,
        E::MissingCommitEvidence => Rejection::InvalidCommitProof,
        E::DestinationEffectKindMismatch => Rejection::EffectKindMismatch,
        E::InvalidFirstCommitQuotaCharge | E::InconsistentDuplicateQuotaCharge => {
            Rejection::InconsistentQuotaCharge
        }
    }
}
