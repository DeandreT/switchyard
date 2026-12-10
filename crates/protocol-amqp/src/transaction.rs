//! Connection-owned state for the standalone single-queue (#35) and immutable
//! placement-group (#537) transaction profiles.
//!
//! This module has no native link or broker capability; its caller owns the
//! admitted discharge until the serialized broker or replicated primary's
//! original result returns.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use amqp::{Binary, transaction::TransactionId};
use domain::{
    EntityBinding, EntityBindingKind, EntityPath, GroupTransactionBuildError,
    MAX_GROUP_TRANSACTION_AMQP_BYTES, MAX_GROUP_TRANSACTION_OPERATIONS,
    MAX_GROUP_TRANSACTION_TARGETS, MAX_TRANSACTION_OPERATIONS, MAX_TRANSACTION_SEND_BYTES,
    NamespaceName, PlacementGroupTransaction, PlacementTransactionOperation, QueueTransaction,
    TransactionOperation, TransactionPlacement, TransactionTargetRole,
};
use tokio::time::Instant;

use crate::BrokerRejection;

const MAX_ACTIVE: usize = 8;
const MAX_TERMINAL: usize = 32;
pub(crate) const LEASE: Duration = Duration::from_secs(60);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("unknown transaction on this connection")]
    Unknown,
    #[error("transaction lease expired")]
    Expired,
    #[error("transaction is already discharging")]
    Busy,
    #[error("transaction has already been discharged")]
    Reused,
    #[error("connection transaction capacity exceeded")]
    Capacity,
    #[error("transaction target is outside this transaction's immutable scope")]
    Scope,
    #[error("transaction was marked for rollback")]
    Rollback,
    #[error("unsupported transactional transfer or disposition")]
    InvalidOperation,
    #[error("authorization does not cover the operation on this transaction")]
    Unauthorized,
    #[error(transparent)]
    Broker(#[from] BrokerRejection),
}

type Result<T> = std::result::Result<T, Refusal>;
type Id = [u8; 8];

fn id_key(id: &TransactionId) -> Result<Id> {
    id.as_bytes().try_into().map_err(|_| Refusal::Unknown)
}

#[derive(Debug)]
enum Profile {
    LocalQueue(NamespaceName),
    PlacementGroup(TransactionPlacement),
}

#[derive(Debug)]
struct StagedLocal {
    binding: EntityBinding,
    operations: Vec<TransactionOperation>,
    bytes: usize,
}

#[derive(Debug)]
struct StagedGroup {
    targets: BTreeMap<EntityPath, EntityBinding>,
    operations: Vec<PlacementTransactionOperation>,
    bytes: usize,
}

#[derive(Debug)]
enum Staged {
    Local(StagedLocal),
    Group(StagedGroup),
}

#[derive(Debug)]
enum Entry {
    Open {
        deadline: Instant,
        staged: Option<Staged>,
    },
    Rollback {
        deadline: Instant,
    },
    Committing,
}

#[derive(Debug)]
struct Terminal {
    id: Id,
    controller: u64,
    abort: bool,
    result: Result<()>,
}

#[derive(Debug, Default)]
struct State {
    closed: bool,
    active: BTreeMap<Id, (u64, Entry)>,
    terminal: VecDeque<Terminal>,
}

impl State {
    fn completed(&mut self, id: Id, controller: u64, abort: bool, result: Result<()>) {
        if self.terminal.len() == MAX_TERMINAL {
            self.terminal.pop_front();
        }
        self.terminal.push_back(Terminal {
            id,
            controller,
            abort,
            result,
        });
    }

    fn expire(&mut self, now: Instant) {
        let mut expired = Vec::new();
        self.active.retain(|id, (controller, entry)| {
            let passed = match entry {
                Entry::Open { deadline, .. } | Entry::Rollback { deadline } => *deadline <= now,
                Entry::Committing => false,
            };
            if passed {
                expired.push((*id, *controller));
            }
            !passed
        });
        for (id, controller) in expired {
            self.completed(id, controller, false, Err(Refusal::Expired));
        }
    }
}

#[derive(Debug)]
pub(crate) struct Registry {
    profile: Profile,
    state: Mutex<State>,
}

pub(crate) struct Controller<'a> {
    registry: &'a Registry,
    id: u64,
}

impl Controller<'_> {
    pub(crate) fn declare(&self, now: Instant) -> Result<TransactionId> {
        self.registry.declare(self.id, now)
    }

    pub(crate) fn discharge(
        &self,
        id: &TransactionId,
        abort: bool,
        now: Instant,
    ) -> Result<Discharge<'_>> {
        self.registry.discharge(self.id, id, abort, now)
    }
}

impl Drop for Controller<'_> {
    fn drop(&mut self) {
        let mut state = self.registry.state.lock().expect("transaction registry");
        state.active.retain(|_, (controller, entry)| {
            *controller != self.id || matches!(entry, Entry::Committing)
        });
        state
            .terminal
            .retain(|terminal| terminal.controller != self.id);
    }
}

fn allocate_id() -> Result<u64> {
    NEXT_ID
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| Refusal::Capacity)
}

pub(crate) enum DischargePlan {
    LocalQueue {
        transaction: QueueTransaction,
        needs_send: bool,
        needs_listen: bool,
    },
    PlacementGroup {
        transaction: PlacementGroupTransaction,
        permissions: Vec<(EntityPath, bool, bool)>,
    },
}

pub(crate) enum Discharge<'a> {
    Done,
    Apply {
        plan: DischargePlan,
        original: Completion<'a>,
        deadline: Instant,
    },
}

/// Caches the one original outcome, including ambiguous cancellation. An
/// identical later discharge borrows the terminal result and never reapplies.
pub(crate) struct Completion<'a> {
    registry: &'a Registry,
    id: Id,
}

impl Completion<'_> {
    pub(crate) fn finish(self, result: Result<()>) -> Result<()> {
        self.publish(result.clone());
        result
    }

    fn publish(&self, result: Result<()>) {
        let mut state = self.registry.state.lock().expect("transaction registry");
        if let Some((controller, Entry::Committing)) = state.active.remove(&self.id)
            && !state.closed
        {
            state.completed(self.id, controller, false, result);
        }
    }
}

impl Drop for Completion<'_> {
    fn drop(&mut self) {
        self.publish(Err(BrokerRejection::MutationOutcomeUnknown.into()));
    }
}

impl Registry {
    /// Creates a connection registry for the #35 standalone single-queue profile.
    pub(crate) fn new(namespace: NamespaceName) -> Self {
        Self {
            profile: Profile::LocalQueue(namespace),
            state: Mutex::default(),
        }
    }

    /// Creates a connection registry for the #537 immutable placement-group profile.
    pub(crate) fn new_placement_group(placement: TransactionPlacement) -> Self {
        Self {
            profile: Profile::PlacementGroup(placement),
            state: Mutex::default(),
        }
    }

    pub(crate) fn placement(&self) -> Option<&TransactionPlacement> {
        match &self.profile {
            Profile::LocalQueue(_) => None,
            Profile::PlacementGroup(placement) => Some(placement),
        }
    }

    pub(crate) fn controller(&self) -> Result<Controller<'_>> {
        Ok(Controller {
            registry: self,
            id: allocate_id()?,
        })
    }

    fn declare(&self, controller: u64, now: Instant) -> Result<TransactionId> {
        let mut state = self.state.lock().expect("transaction registry");
        state.expire(now);
        if state.closed {
            return Err(Refusal::Unknown);
        }
        if state.active.len() == MAX_ACTIVE {
            return Err(Refusal::Capacity);
        }
        let id = allocate_id()?.to_be_bytes();
        state.active.insert(
            id,
            (
                controller,
                Entry::Open {
                    deadline: now + LEASE,
                    staged: None,
                },
            ),
        );
        TransactionId::new(Binary::from(id.to_vec())).map_err(|_| Refusal::Capacity)
    }

    /// Marks a recognized live open transaction rollback-only after an
    /// unsupported transaction-marked operation (such as marked management
    /// scheduling or disposition).
    ///
    /// Missing, invalid, expired, or terminal transaction IDs return a protocol
    /// refusal without poisoning any other active transaction. An already-
    /// committing transaction is never modified.
    pub(crate) fn mark_rollback_only(&self, id: &TransactionId, now: Instant) -> Result<()> {
        let id = id_key(id)?;
        let mut state = self.state.lock().expect("transaction registry");
        state.expire(now);
        if state.closed {
            return Err(Refusal::Unknown);
        }
        if let Some((_, entry)) = state.active.get_mut(&id) {
            return match entry {
                Entry::Open { deadline, .. } => {
                    let deadline = *deadline;
                    *entry = Entry::Rollback { deadline };
                    Ok(())
                }
                Entry::Rollback { .. } => Ok(()),
                Entry::Committing => Err(Refusal::Busy),
            };
        }
        if state
            .terminal
            .iter()
            .any(|terminal| terminal.id == id && matches!(terminal.result, Err(Refusal::Expired)))
        {
            return Err(Refusal::Expired);
        }
        Err(Refusal::Unknown)
    }

    pub(crate) fn stage(
        &self,
        id: &TransactionId,
        binding: EntityBinding,
        operation: Result<TransactionOperation>,
        now: Instant,
    ) -> Result<()> {
        let id = id_key(id)?;
        let mut state = self.state.lock().expect("transaction registry");
        state.expire(now);
        if state.closed {
            return Err(Refusal::Unknown);
        }
        let (_, entry) = state.active.get_mut(&id).ok_or(Refusal::Unknown)?;
        let Entry::Open { deadline, staged } = entry else {
            return Err(match entry {
                Entry::Rollback { .. } => Refusal::Rollback,
                Entry::Committing => Refusal::Busy,
                Entry::Open { .. } => unreachable!(),
            });
        };
        let deadline = *deadline;
        let result = operation.and_then(|operation| self.stage_one(staged, binding, operation));
        if result.is_err() {
            *entry = Entry::Rollback { deadline };
        }
        result
    }

    fn stage_one(
        &self,
        staged: &mut Option<Staged>,
        binding: EntityBinding,
        operation: TransactionOperation,
    ) -> Result<()> {
        match &self.profile {
            Profile::LocalQueue(namespace) => {
                Self::stage_local(namespace, staged, binding, operation)
            }
            Profile::PlacementGroup(placement) => {
                Self::stage_group(placement, staged, binding, operation)
            }
        }
    }

    fn stage_local(
        namespace: &NamespaceName,
        staged: &mut Option<Staged>,
        binding: EntityBinding,
        operation: TransactionOperation,
    ) -> Result<()> {
        if binding.namespace() != namespace
            || binding.kind() != EntityBindingKind::Queue
            || binding.target() != binding.owner()
            || matches!(&operation, TransactionOperation::Complete { binding: delivery, .. } if delivery != &binding)
        {
            return Err(Refusal::Scope);
        }
        let Staged::Local(staged) = staged.get_or_insert_with(|| {
            Staged::Local(StagedLocal {
                binding: binding.clone(),
                operations: Vec::new(),
                bytes: 0,
            })
        }) else {
            return Err(Refusal::Scope);
        };
        if staged.binding != binding {
            return Err(Refusal::Scope);
        }
        let bytes = staged
            .bytes
            .checked_add(operation.send_bytes())
            .filter(|bytes| *bytes <= MAX_TRANSACTION_SEND_BYTES)
            .ok_or(Refusal::Capacity)?;
        if staged.operations.len() == MAX_TRANSACTION_OPERATIONS {
            return Err(Refusal::Capacity);
        }
        staged.bytes = bytes;
        staged.operations.push(operation);
        Ok(())
    }

    fn stage_group(
        placement: &TransactionPlacement,
        staged: &mut Option<Staged>,
        binding: EntityBinding,
        operation: TransactionOperation,
    ) -> Result<()> {
        if binding.namespace() != placement.namespace()
            || binding.target() != binding.owner()
            || binding.target().is_dead_letter_queue()
            || binding.generation() == 0
        {
            return Err(Refusal::Scope);
        }
        let authority = placement
            .bind_authority(binding.clone())
            .map_err(|_| Refusal::Scope)?;
        let (role, group_op) = match operation {
            TransactionOperation::Send { .. } => return Err(Refusal::InvalidOperation),
            TransactionOperation::SendAmqp { bytes } => {
                let role = match binding.kind() {
                    EntityBindingKind::Queue => TransactionTargetRole::QueueSend,
                    EntityBindingKind::Topic => TransactionTargetRole::TopicPublish,
                    EntityBindingKind::Subscription => return Err(Refusal::Scope),
                };
                (
                    role,
                    PlacementTransactionOperation::SendAmqp { authority, bytes },
                )
            }
            TransactionOperation::Complete {
                binding: delivery,
                sequence,
                lock_token,
            } => {
                if delivery != binding {
                    return Err(Refusal::Scope);
                }
                let role = match binding.kind() {
                    EntityBindingKind::Queue => TransactionTargetRole::QueueSettle,
                    EntityBindingKind::Subscription => TransactionTargetRole::SubscriptionSettle,
                    EntityBindingKind::Topic => return Err(Refusal::Scope),
                };
                (
                    role,
                    PlacementTransactionOperation::Complete {
                        authority,
                        sequence,
                        lock_token,
                    },
                )
            }
        };
        role.validate_target_path(binding.target())
            .map_err(|_| Refusal::Scope)?;

        let Staged::Group(staged) = staged.get_or_insert_with(|| {
            Staged::Group(StagedGroup {
                targets: BTreeMap::new(),
                operations: Vec::new(),
                bytes: 0,
            })
        }) else {
            return Err(Refusal::Scope);
        };

        let is_new_target = match staged.targets.get(binding.target()) {
            Some(existing) if existing == &binding => false,
            Some(_) => return Err(Refusal::Scope),
            None => {
                if staged.targets.len() == MAX_GROUP_TRANSACTION_TARGETS {
                    return Err(Refusal::Capacity);
                }
                true
            }
        };
        if staged.operations.len() == MAX_GROUP_TRANSACTION_OPERATIONS {
            return Err(Refusal::Capacity);
        }
        let bytes = staged
            .bytes
            .checked_add(group_op.amqp_bytes())
            .filter(|bytes| *bytes <= MAX_GROUP_TRANSACTION_AMQP_BYTES)
            .ok_or(Refusal::Capacity)?;

        // Verify the full encoded V17 proposal fits 512 KiB (worst-case
        // stamped timestamp) before accepting this staged operation.
        let mut candidate_ops = staged.operations.clone();
        candidate_ops.push(group_op.clone());
        PlacementGroupTransaction::new(placement.clone(), candidate_ops).map_err(|error| {
            match error {
                GroupTransactionBuildError::OperationCount
                | GroupTransactionBuildError::TargetCount
                | GroupTransactionBuildError::AmqpBytes
                | GroupTransactionBuildError::EncodedTooLarge => Refusal::Capacity,
                GroupTransactionBuildError::IneligibleTargetRole { .. } => {
                    Refusal::InvalidOperation
                }
                GroupTransactionBuildError::ConflictingTargetAuthority
                | GroupTransactionBuildError::Placement { .. } => Refusal::Scope,
            }
        })?;

        if is_new_target {
            staged.targets.insert(binding.target().clone(), binding);
        }
        staged.bytes = bytes;
        staged.operations.push(group_op);
        Ok(())
    }

    fn discharge(
        &self,
        controller: u64,
        id: &TransactionId,
        abort: bool,
        now: Instant,
    ) -> Result<Discharge<'_>> {
        let id = id_key(id)?;
        let mut state = self.state.lock().expect("transaction registry");
        state.expire(now);
        if state.closed {
            return Err(Refusal::Unknown);
        }
        if let Some(terminal) = state
            .terminal
            .iter()
            .find(|terminal| terminal.id == id && terminal.controller == controller)
        {
            if matches!(terminal.result, Err(Refusal::Expired)) {
                return Err(Refusal::Expired);
            }
            if terminal.abort != abort {
                return Err(Refusal::Reused);
            }
            return terminal.result.clone().map(|()| Discharge::Done);
        }
        let Some((_, entry)) = state
            .active
            .get(&id)
            .filter(|(owner, _)| *owner == controller)
        else {
            return Err(Refusal::Unknown);
        };
        if matches!(entry, Entry::Committing) {
            return Err(Refusal::Busy);
        }
        let (_, entry) = state.active.remove(&id).ok_or(Refusal::Unknown)?;
        if abort || matches!(entry, Entry::Open { staged: None, .. }) {
            state.completed(id, controller, abort, Ok(()));
            return Ok(Discharge::Done);
        }
        let Entry::Open {
            staged: Some(staged),
            deadline,
        } = entry
        else {
            state.completed(id, controller, false, Err(Refusal::Rollback));
            return Err(Refusal::Rollback);
        };

        let plan = match (&self.profile, staged) {
            (Profile::LocalQueue(_), Staged::Local(staged)) => {
                let needs_send = staged.operations.iter().any(|operation| {
                    matches!(
                        operation,
                        TransactionOperation::SendAmqp { .. } | TransactionOperation::Send { .. }
                    )
                });
                let needs_listen = staged
                    .operations
                    .iter()
                    .any(|operation| matches!(operation, TransactionOperation::Complete { .. }));
                match QueueTransaction::new(staged.binding, staged.operations) {
                    Ok(transaction) => DischargePlan::LocalQueue {
                        transaction,
                        needs_send,
                        needs_listen,
                    },
                    Err(error) => {
                        let refusal =
                            Refusal::Broker(BrokerRejection::InvalidRequest(error.to_string()));
                        state.completed(id, controller, false, Err(refusal.clone()));
                        return Err(refusal);
                    }
                }
            }
            (Profile::PlacementGroup(placement), Staged::Group(staged)) => {
                match PlacementGroupTransaction::new(placement.clone(), staged.operations) {
                    Ok(transaction) => {
                        let permissions = transaction.explicit_permissions();
                        DischargePlan::PlacementGroup {
                            transaction,
                            permissions,
                        }
                    }
                    Err(error) => {
                        let refusal =
                            Refusal::Broker(BrokerRejection::InvalidRequest(error.to_string()));
                        state.completed(id, controller, false, Err(refusal.clone()));
                        return Err(refusal);
                    }
                }
            }
            _ => {
                state.completed(id, controller, false, Err(Refusal::Scope));
                return Err(Refusal::Scope);
            }
        };

        state.active.insert(id, (controller, Entry::Committing));
        Ok(Discharge::Apply {
            plan,
            original: Completion { registry: self, id },
            deadline,
        })
    }

    pub(crate) async fn expire_while_open(&self) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            self.expire(Instant::now());
        }
    }

    fn expire(&self, now: Instant) {
        self.state.lock().expect("transaction registry").expire(now);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state.lock().expect("transaction registry").closed
    }

    /// Close discards unadmitted work. The enclosing connection family still
    /// joins every admitted discharge's original before releasing the owner.
    pub(crate) fn close(&self) {
        let mut state = self.state.lock().expect("transaction registry");
        state.closed = true;
        state
            .active
            .retain(|_, (_, entry)| matches!(entry, Entry::Committing));
        state.terminal.clear();
    }
}

#[cfg(test)]
mod tests;
