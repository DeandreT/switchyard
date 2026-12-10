//! Transport-free retirement at the local serialized broker owner.

use std::time::{Duration, Instant};

use domain::{BrokerError, EntityBindingKind, RetirementCursor};

use super::*;

const ACTIVE_INTERVAL: Duration = Duration::from_millis(50);
const IDLE_INTERVAL: Duration = Duration::from_millis(250);
const FORWARD_JOBS_PER_REVISIT: usize = 8;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetirementStart {
    /// The live definition was atomically hidden. Cleanup is owner-managed.
    Hidden(RetirementReceipt),
    /// The topic is still live; a separate child job must finish first.
    WaitingForSubscription { entity: EntityPath },
}

/// Evidence of a committed hide and the exact incarnation for status reads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetirementReceipt(EntityBinding);

impl RetirementReceipt {
    pub fn binding(&self) -> &EntityBinding {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetirementStatus {
    Cleaning,
    Complete,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum RetirementError {
    #[error("the broker mode does not own administrative retirement")]
    Unsupported,
    #[error("the requested namespace differs from the retirement owner's namespace")]
    ForeignNamespace,
    #[error("the requested entity kind differs from the retained owner kind")]
    KindMismatch,
    #[error("retirement requires a binding to an entity, not its dead-letter queue")]
    NotOwner,
    #[error("the broker stopped before returning a retirement result")]
    BrokerStopped,
    #[error(transparent)]
    Propose(#[from] ProposeError),
}

impl BrokerHandle {
    pub(crate) async fn native_update(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, AdminError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::NativeEntityUpdate {
            namespace,
            path,
            command: Box::new(command),
            reply,
        })
        .await
        .map_err(ServiceError::Backend)?;
        result
            .recv_async()
            .await
            .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?
    }

    pub(crate) fn native_lifecycle_namespace(&self) -> Option<&NamespaceName> {
        self.retirement_namespace
            .as_ref()
            .filter(|_| self.allows_native_admin_create())
    }

    pub(crate) fn require_admin_retirement_scope(
        &self,
        namespace: &NamespaceName,
    ) -> Result<(), RetirementError> {
        match self.native_lifecycle_namespace() {
            None => Err(RetirementError::Unsupported),
            Some(scope) if scope != namespace => Err(RetirementError::ForeignNamespace),
            Some(_) => Ok(()),
        }
    }

    /// Hides an exact, previously bound owner. The broker rechecks the binding
    /// under the serialized owner; it never reattaches a stale request by name.
    /// Losing the response does not cancel an enqueued request or the cleanup
    /// of a committed hide.
    pub async fn admin_retire(
        &self,
        expected_kind: EntityBindingKind,
        binding: EntityBinding,
    ) -> Result<RetirementStart, RetirementError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::AdminRetire {
            expected_kind,
            binding,
            reply,
        })
        .await
        .map_err(retirement_enqueue_error)?;
        result
            .recv_async()
            .await
            .map_err(|_| RetirementError::BrokerStopped)?
    }

    /// Reports cleanup only for the exact generation that supplied the receipt.
    /// A receipt for a recreated name is stale even after successful cleanup.
    pub async fn admin_retirement_status(
        &self,
        receipt: RetirementReceipt,
    ) -> Result<RetirementStatus, RetirementError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::AdminRetirementStatus { receipt, reply })
            .await
            .map_err(retirement_enqueue_error)?;
        result
            .recv_async()
            .await
            .map_err(|_| RetirementError::BrokerStopped)?
    }
}

fn retirement_enqueue_error(error: SubmitError) -> RetirementError {
    match error {
        SubmitError::BrokerStopped => RetirementError::BrokerStopped,
        SubmitError::Propose(error) => RetirementError::Propose(error),
    }
}

pub(super) fn update(
    owner: &mut impl OwnerAdapter,
    namespace: &NamespaceName,
    path: EntityPath,
    command: CommandKind,
    control: &RequestControl,
) -> Result<CommandOutcome, AdminError> {
    let updating_queue = matches!(command, CommandKind::UpdateQueue { .. });
    let result = owner.propose_with_context(namespace, &path, command, control);
    if updating_queue
        && matches!(
            result,
            Err(ProposeError::Broker(BrokerError::EntityMetadataCorrupt))
        )
    {
        // Check healthy absence in the same turn: a hidden queue retains its
        // owner head, and a replacement must not alter the error classification.
        let target = EntityTarget::Entity(path);
        if matches!(
            owner.admin_get_with_context(namespace, target.clone(), control),
            Ok(None)
        ) {
            return Err(ServiceError::NotFound { target });
        }
    }
    result.map_err(|error| crate::admin::lifecycle_error(error.into()))
}

pub(super) struct Cleanup {
    namespace: NamespaceName,
    scan: CleanupScan,
    due: Instant,
}

#[derive(Default)]
pub(super) struct CleanupScan {
    forward: CleanupPosition,
    revisit: Option<Revisit>,
    forward_jobs: usize,
}

struct Revisit {
    end: RetirementCursor,
    position: CleanupPosition,
    next_turn: bool,
}

#[derive(Default)]
enum CleanupPosition {
    #[default]
    Start,
    Resume(RetirementCursor),
    After(RetirementCursor),
}

impl Cleanup {
    pub(super) fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }

    pub(super) fn new(namespace: NamespaceName) -> Self {
        Self {
            namespace,
            scan: CleanupScan::default(),
            due: Instant::now() + ACTIVE_INTERVAL,
        }
    }

    pub(super) fn receive<T>(
        &self,
        incoming: &flume::Receiver<T>,
    ) -> Result<Option<T>, flume::RecvError> {
        match incoming.recv_deadline(self.due) {
            Ok(request) => Ok(Some(request)),
            Err(flume::RecvTimeoutError::Timeout) => Ok(None),
            Err(flume::RecvTimeoutError::Disconnected) => Err(flume::RecvError::Disconnected),
        }
    }

    pub(super) fn authorize(
        cleanup: Option<&Self>,
        expected_kind: EntityBindingKind,
        binding: &EntityBinding,
    ) -> Result<(), RetirementError> {
        let scope = &cleanup.ok_or(RetirementError::Unsupported)?.namespace;
        if binding.namespace() != scope {
            return Err(RetirementError::ForeignNamespace);
        }
        if binding.kind() != expected_kind {
            return Err(RetirementError::KindMismatch);
        }
        if binding.target() != binding.owner() {
            return Err(RetirementError::NotOwner);
        }
        Ok(())
    }

    pub(super) fn run_due(&mut self, proposer: &mut impl OwnerAdapter) {
        if Instant::now() < self.due {
            return;
        }
        // One page per owner turn, even when requests are continuously queued.
        // Shutdown does not drain this backlog: the persisted jobs are custody.
        let interval = match proposer.cleanup_retirement_page(&self.namespace, &mut self.scan) {
            Ok(true) => ACTIVE_INTERVAL,
            Ok(false) => IDLE_INTERVAL,
            Err(error) => {
                tracing::warn!(%error, "admin retirement cleanup page failed");
                IDLE_INTERVAL
            }
        };
        self.due = Instant::now() + interval;
    }
}

pub(super) fn begin<S: StateStore, C: Clock>(
    proposer: &LocalProposer<S, C>,
    binding: EntityBinding,
) -> Result<RetirementStart, RetirementError> {
    let outcome = proposer.propose_bound(&binding, CommandKind::BeginEntityRetirement)?;
    start_result(binding, outcome)
}

pub(super) fn start_result(
    binding: EntityBinding,
    outcome: CommandOutcome,
) -> Result<RetirementStart, RetirementError> {
    match outcome {
        CommandOutcome::EntityRetirementStarted { .. } => {
            Ok(RetirementStart::Hidden(RetirementReceipt(binding)))
        }
        CommandOutcome::EntityRetirementWaitingForSubscription { entity } => {
            Ok(RetirementStart::WaitingForSubscription { entity })
        }
        outcome => Err(unexpected(&outcome)),
    }
}

pub(super) fn status<S: StateStore, C: Clock>(
    proposer: &LocalProposer<S, C>,
    receipt: RetirementReceipt,
) -> Result<RetirementStatus, RetirementError> {
    Ok(
        if proposer
            .machine()
            .retirement_complete(receipt.binding())
            .map_err(ProposeError::from)?
        {
            RetirementStatus::Complete
        } else {
            RetirementStatus::Cleaning
        },
    )
}

pub(super) trait RetirementOwner {
    fn next_retirement(
        &self,
        namespace: &NamespaceName,
        after: Option<&RetirementCursor>,
    ) -> Result<Option<RetirementCursor>, ProposeError>;
    fn continue_retirement(
        &mut self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<CommandOutcome, ProposeError>;
}

impl<S: StateStore, C: Clock> RetirementOwner for &LocalProposer<S, C> {
    fn next_retirement(
        &self,
        namespace: &NamespaceName,
        after: Option<&RetirementCursor>,
    ) -> Result<Option<RetirementCursor>, ProposeError> {
        Ok(self.machine().next_retirement(namespace, after)?)
    }

    fn continue_retirement(
        &mut self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<CommandOutcome, ProposeError> {
        let generation = self
            .machine()
            .retirement_generation(namespace, owner)?
            .ok_or(BrokerError::EntityMetadataCorrupt)?;
        self.propose(
            namespace,
            owner,
            CommandKind::ContinueEntityRetirement { generation },
        )
    }
}

pub(super) fn page(
    mut proposer: impl RetirementOwner,
    namespace: &NamespaceName,
    scan: &mut CleanupScan,
) -> Result<bool, RetirementError> {
    if scan.revisit.is_none()
        && scan.forward_jobs == FORWARD_JOBS_PER_REVISIT
        && let CleanupPosition::After(end) = &scan.forward
    {
        scan.revisit = Some(Revisit {
            end: end.clone(),
            position: CleanupPosition::Start,
            next_turn: true,
        });
        scan.forward_jobs = 0;
    }
    // A fixed key bounds the revisit range, but new jobs within it can still
    // extend the work. Reserve every other turn for the forward cursor.
    let revisiting = scan.revisit.is_some();
    let (position, end) = match scan.revisit.as_mut() {
        Some(revisit) if revisit.next_turn => {
            revisit.next_turn = false;
            (&mut revisit.position, Some(&revisit.end))
        }
        Some(revisit) => {
            revisit.next_turn = true;
            (&mut scan.forward, None)
        }
        None => (&mut scan.forward, None),
    };
    let cursor = match std::mem::take(position) {
        CleanupPosition::Resume(cursor) => cursor,
        previous => {
            let after = match &previous {
                CleanupPosition::After(cursor) => Some(cursor),
                _ => None,
            };
            let next = match proposer.next_retirement(namespace, after) {
                Ok(next) => next,
                Err(error) => {
                    *position = previous;
                    return Err(error.into());
                }
            };
            if let Some(end) = end
                && next.as_ref().is_none_or(|cursor| cursor > end)
            {
                scan.revisit = None;
                return Ok(true);
            }
            let Some(cursor) = next else {
                if revisiting {
                    // Keep the forward cursor at the end until the prefix
                    // revisit has finished; don't scan the same keys twice.
                    *position = previous;
                    return Ok(true);
                }
                scan.forward_jobs = 0;
                return Ok(after.is_some());
            };
            if !revisiting {
                scan.forward_jobs += 1;
            }
            cursor
        }
    };
    let progress = (|| {
        let owner = cursor.owner().map_err(ProposeError::from)?;
        match proposer.continue_retirement(namespace, &owner)? {
            CommandOutcome::EntityRetirementProgress { complete, .. } => Ok(complete),
            outcome => Err(unexpected(&outcome)),
        }
    })();
    // Each cursor resumes its selected job on its next turn until complete.
    // A failing job still advances that cursor.
    *position = match progress {
        Ok(false) => CleanupPosition::Resume(cursor),
        _ => CleanupPosition::After(cursor),
    };
    progress.map(|_| true)
}

fn unexpected(outcome: &CommandOutcome) -> RetirementError {
    ProposeError::UnexpectedOutcome {
        outcome: format!("{outcome:?}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
