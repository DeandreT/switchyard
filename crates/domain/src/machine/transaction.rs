//! Standalone single-queue transactions (#35) and immutable placement-group
//! transactions (#537 / V17).

pub(super) mod budget;
mod group;
mod placement;
mod staged;

pub use budget::{
    GroupTransactionLimits, GroupTransactionUsage, MAX_GROUP_TRANSACTION_AMQP_BYTES,
    MAX_GROUP_TRANSACTION_FANOUT_COPIES, MAX_GROUP_TRANSACTION_FILTER_WORK,
    MAX_GROUP_TRANSACTION_KEY_VISITS, MAX_GROUP_TRANSACTION_MUTATION_BYTES,
    MAX_GROUP_TRANSACTION_MUTATIONS, MAX_GROUP_TRANSACTION_OPERATIONS,
    MAX_GROUP_TRANSACTION_READ_BYTES, MAX_GROUP_TRANSACTION_REPLY_BYTES,
    MAX_GROUP_TRANSACTION_RULE_BYTES, MAX_GROUP_TRANSACTION_RULE_ROWS,
    MAX_GROUP_TRANSACTION_TARGETS, MAX_GROUP_TRANSACTION_TOPIC_MEMBERS, TransactionBudgetKind,
};
pub(crate) use group::GroupTransactionFailure;
pub use group::{
    GroupTransactionBuildError, GroupTransactionError, IndexedTransactionOperation,
    PlacementGroupTransaction, PlacementTransactionOperation,
};
pub use placement::{
    InheritedShadowPlacement, InheritedSubscriptionTarget, PlacementBoundAuthority,
    ResolvedQueueTarget, ResolvedSubscriptionTarget, ResolvedTopicTarget,
    ResolvedTransactionTarget, TransactionPlacement, TransactionPlacementError,
    TransactionTargetRole, parse_canonical_subscription_path,
};

use message_content::{AnnotationKey, Field, decode_content};
use storage::StateStore;
use thiserror::Error;

use crate::{
    BrokerError, CONTENT_LIMITS, Command, CommandKind, CommandOutcome, EntityBinding,
    EntityBindingKind, LockToken, MessageContent, MessageContentError, QueueCapacity,
    SequenceNumber, Timestamp, capacity_fence,
};

use self::staged::Staged;
use super::{PreparationFailure, StateMachine};

pub const MAX_TRANSACTION_OPERATIONS: usize = 32;
/// Sum of raw sends' UTF-8 identifier and body bytes, plus all original encoded
/// AMQP send bytes. Ordinary queue limits on each send still apply.
pub const MAX_TRANSACTION_SEND_BYTES: usize = 256 * 1024;

#[derive(Debug, Eq, PartialEq)]
pub enum TransactionOperation {
    Send {
        message_id: String,
        body: Vec<u8>,
        time_to_live_millis: Option<u64>,
    },
    /// One original AMQP message, using ordinary Azure-text ID projection.
    /// No batch wrapper or separate projected fields are accepted here.
    SendAmqp { bytes: Vec<u8> },
    Complete {
        /// The binding retained when this delivery was locked.
        binding: EntityBinding,
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
}

impl TransactionOperation {
    /// The variable send bytes charged against this transaction's budget.
    pub fn send_bytes(&self) -> usize {
        match self {
            Self::Send {
                message_id, body, ..
            } => message_id.len().saturating_add(body.len()),
            Self::SendAmqp { bytes } => bytes.len(),
            Self::Complete { .. } => 0,
        }
    }

    fn into_command(self, index: usize) -> Result<CommandKind, TransactionError> {
        Ok(match self {
            Self::Send {
                message_id,
                body,
                time_to_live_millis,
            } => CommandKind::Send {
                message_id,
                body,
                time_to_live_millis,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
            Self::SendAmqp { bytes } => {
                require_immediate_amqp(&bytes, index)?;
                CommandKind::SendContent {
                    content: MessageContent::AmqpTextIds(bytes),
                }
            }
            Self::Complete {
                sequence,
                lock_token,
                ..
            } => CommandKind::Complete {
                sequence,
                lock_token,
            },
        })
    }
}

/// Pure check of one immediate format-zero AMQP message for transaction staging.
/// Rejects malformed AMQP content, session-bearing `group-id`, scheduling,
/// partitioning, and transfer-destination/via overrides without modifying bytes.
pub fn validate_transaction_amqp_bytes(bytes: &[u8]) -> Result<(), TransactionError> {
    require_immediate_amqp(bytes, 0)
}

pub(super) fn require_immediate_amqp(bytes: &[u8], index: usize) -> Result<(), TransactionError> {
    // Scope inspection does not reconstruct or change the original. The normal
    // bound SendContent planner still parses it for canonical storage and the
    // ordinary message limit. This extra bounded pass cannot mint authority.
    let content =
        decode_content(bytes, CONTENT_LIMITS).map_err(|error| TransactionError::Operation {
            index,
            source: BrokerError::MessageContent(MessageContentError::Amqp(error)),
        })?;
    let has_session = content
        .properties
        .as_ref()
        .is_some_and(|properties| matches!(&properties.group_id, Field::Value(_)));
    let has_routing = content
        .message_annotations
        .iter()
        .flatten()
        .any(|(key, _)| {
            matches!(key, AnnotationKey::Symbol(symbol) if matches!(
                symbol.text.as_str(),
                "x-opt-scheduled-enqueue-time"
                    | "x-opt-via-partition-key"
                    | "x-opt-partition-key"
                    | "x-opt-partition-id"
                    | "x-opt-transaction-partition-key"
                    | "x-opt-transfer-destination"
                    | "com.microsoft:transfer-destination"
                    | "com.microsoft:transfer-destination-address"
            ))
        });
    if has_session || has_routing {
        return Err(TransactionError::UnsupportedAmqp { index });
    }
    Ok(())
}

/// A single retained binding names the entire batch. Completion must present a
/// delivery binding equal to it; operations cannot select another target or time.
#[derive(Debug)]
pub struct QueueTransaction {
    binding: EntityBinding,
    operations: Vec<TransactionOperation>,
}

impl QueueTransaction {
    /// The retained primary, for a serialized local owner to validate before
    /// choosing its timestamp or waking receivers after a committed plan.
    pub fn binding(&self) -> &EntityBinding {
        &self.binding
    }

    pub fn new(
        binding: EntityBinding,
        operations: Vec<TransactionOperation>,
    ) -> Result<Self, TransactionError> {
        if binding.kind() != EntityBindingKind::Queue || binding.target() != binding.owner() {
            return Err(TransactionError::UnsupportedQueue);
        }
        if !(1..=MAX_TRANSACTION_OPERATIONS).contains(&operations.len()) {
            return Err(TransactionError::OperationCount);
        }
        let mut send_bytes = 0usize;
        for (index, operation) in operations.iter().enumerate() {
            if let TransactionOperation::Complete {
                binding: delivery, ..
            } = operation
                && delivery != &binding
            {
                return Err(TransactionError::Operation {
                    index,
                    source: BrokerError::InvalidEntityBinding,
                });
            }
            send_bytes = send_bytes
                .checked_add(operation.send_bytes())
                .filter(|&total| total <= MAX_TRANSACTION_SEND_BYTES)
                .ok_or(TransactionError::SendBytes)?;
        }
        Ok(Self {
            binding,
            operations,
        })
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum TransactionError {
    #[error("transaction requires one ordinary non-session, non-finite primary queue")]
    UnsupportedQueue,
    #[error("transaction must contain between 1 and {MAX_TRANSACTION_OPERATIONS} operations")]
    OperationCount,
    #[error("transaction send data exceeds {MAX_TRANSACTION_SEND_BYTES} bytes")]
    SendBytes,
    #[error(
        "transaction operation {index} requires immediate non-session AMQP content without forwarding"
    )]
    UnsupportedAmqp { index: usize },
    #[error("transaction owner refused: {0}")]
    Owner(#[from] BrokerError),
    #[error("transaction operation {index} refused: {source}")]
    Operation {
        /// Zero-based offset in the original operation order.
        index: usize,
        #[source]
        source: BrokerError,
    },
    #[error("transaction commit failed; the complete batch may have persisted: {0}")]
    Commit(#[source] storage::StorageError),
}

impl<S: StateStore> StateMachine<S> {
    /// Read-only admission of an exact, retained transaction primary.
    pub fn validate_queue_transaction_binding(
        &self,
        binding: &EntityBinding,
    ) -> Result<(), TransactionError> {
        if binding.kind() != EntityBindingKind::Queue || binding.target() != binding.owner() {
            return Err(TransactionError::UnsupportedQueue);
        }
        let namespace = binding.namespace();
        let entity = binding.target();
        // Preserve ordinary bound admission ordering, including isolated data.
        capacity_fence::check_bound_profile(self.store(), namespace, entity)?;
        self.validate_binding(binding)?;
        capacity_fence::check_command(self.store(), namespace, entity)?;
        let config = self
            .queue_config(namespace, entity)?
            .ok_or(BrokerError::QueueNotFound)?;
        if config.requires_session || config.capacity != QueueCapacity::NonFinite {
            return Err(TransactionError::UnsupportedQueue);
        }
        Ok(())
    }

    /// Plans in submitted order and commits once. Only the final successful
    /// store write publishes outcomes. All operations use the same caller-
    /// supplied timestamp; this function does not sample a host clock.
    ///
    /// The standalone caller must hold exclusive write ownership of the whole
    /// store through this call (including aliases, indexed writers and the
    /// global Clock). `&mut self` alone cannot serialize other store handles.
    /// Supply bindings captured for this store on the ordinary unindexed
    /// path. Never retry a `Commit` error as a definite refusal: reopen and
    /// reconcile first.
    pub fn apply_queue_transaction(
        &mut self,
        transaction: QueueTransaction,
        issued_at: Timestamp,
    ) -> Result<Vec<CommandOutcome>, TransactionError> {
        let QueueTransaction {
            binding,
            operations,
        } = transaction;
        let namespace = binding.namespace();
        let entity = binding.target();
        self.validate_queue_transaction_binding(&binding)?;

        let machine = StateMachine::new(Staged::new(self.store().clone()));
        let mut outcomes = Vec::with_capacity(operations.len());
        for (index, operation) in operations.into_iter().enumerate() {
            let command = Command::new(
                namespace.clone(),
                entity.clone(),
                issued_at,
                operation.into_command(index)?,
            );
            let (outcome, batch) =
                machine
                    .prepare_bound(&command, &binding)
                    .map_err(|failure| TransactionError::Operation {
                        index,
                        source: PreparationFailure::into_broker(failure),
                    })?;
            machine.store().stage(batch).map_err(BrokerError::from)?;
            outcomes.push(outcome);
        }

        let batch = machine.store().take_batch().map_err(BrokerError::from)?;
        if !batch.is_empty() {
            self.store()
                .apply(batch)
                .map_err(TransactionError::Commit)?;
        }
        Ok(outcomes)
    }
}
