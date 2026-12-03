//! Standalone planning on one retained ordinary queue. Transaction intent
//! has no CommandKind, durable proposal, or indexed replay representation.

mod staged;

use storage::StateStore;
use thiserror::Error;

use crate::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, EntityBinding,
    EntityBindingKind, LockToken, QueueCapacity, SequenceNumber, Timestamp, capacity_fence,
};

use self::staged::Staged;
use super::{PreparationFailure, StateMachine};

pub const MAX_TRANSACTION_OPERATIONS: usize = 32;
/// Sum of immediate-send message identifier UTF-8 bytes and raw body bytes.
/// Ordinary queue limits on each send still apply.
pub const MAX_TRANSACTION_SEND_BYTES: usize = 256 * 1024;

#[derive(Debug, Eq, PartialEq)]
pub enum TransactionOperation {
    Send {
        message_id: String,
        body: Vec<u8>,
        time_to_live_millis: Option<u64>,
    },
    Complete {
        /// The binding retained when this delivery was locked.
        binding: EntityBinding,
        sequence: SequenceNumber,
        lock_token: LockToken,
    },
}

impl TransactionOperation {
    fn into_command(self) -> CommandKind {
        match self {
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
            Self::Complete {
                sequence,
                lock_token,
                ..
            } => CommandKind::Complete {
                sequence,
                lock_token,
            },
        }
    }
}

/// A single retained binding names the entire batch. Completion must present a
/// delivery binding equal to it; operations cannot select another target or time.
#[derive(Debug)]
pub struct QueueTransaction {
    binding: EntityBinding,
    operations: Vec<TransactionOperation>,
}

impl QueueTransaction {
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
            match operation {
                TransactionOperation::Send {
                    message_id, body, ..
                } => {
                    send_bytes = send_bytes
                        .checked_add(message_id.len())
                        .and_then(|total| total.checked_add(body.len()))
                        .filter(|&total| total <= MAX_TRANSACTION_SEND_BYTES)
                        .ok_or(TransactionError::SendBytes)?;
                }
                TransactionOperation::Complete {
                    binding: delivery, ..
                } if delivery != &binding => {
                    return Err(TransactionError::Operation {
                        index,
                        source: BrokerError::InvalidEntityBinding,
                    });
                }
                TransactionOperation::Complete { .. } => {}
            }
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

        // Preserve ordinary bound admission ordering. The full check refuses
        // fenced V4, usage rows and any orphan isolated data before planning.
        capacity_fence::check_bound_profile(self.store(), namespace, entity)?;
        self.validate_binding(&binding)?;
        capacity_fence::check_command(self.store(), namespace, entity)?;
        let config = self
            .queue_config(namespace, entity)?
            .ok_or(BrokerError::QueueNotFound)?;
        if config.requires_session || config.capacity != QueueCapacity::NonFinite {
            return Err(TransactionError::UnsupportedQueue);
        }

        let machine = StateMachine::new(Staged::new(self.store().clone()));
        let mut outcomes = Vec::with_capacity(operations.len());
        for (index, operation) in operations.into_iter().enumerate() {
            let command = Command::new(
                namespace.clone(),
                entity.clone(),
                issued_at,
                operation.into_command(),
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
