use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use auth::policy_admin::SealedActor;
use domain::{
    BoundCommand, Command, CommandKind, DurableProposal, EntityBinding, EntityPath,
    ForwardingDeliveryProposal, ForwardingDestinationOperation, ForwardingOutboxOperation,
    ForwardingOutboxProposal, NamespaceName, PlacementGroupTransaction, Timestamp,
    TransactionProposal,
};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{PrimaryError, ReadQuery, ReadResult};
use crate::consensus::driver::{
    AdmissionError,
    application::{ApplicationHandle, ApplicationReceipt, Credit, ManagedReceipt},
};

#[cfg(test)]
mod reply_credit;

pub(super) enum Intent {
    Named(EntityPath, CommandKind),
    Bound(EntityBinding, CommandKind),
    Transaction(PlacementGroupTransaction),
    ForwardingOutbox(Box<ForwardingOutboxOperation>),
    ForwardingDelivery(Box<ForwardingDestinationOperation>),
    Lease(Box<domain::LeaseProposal>),
}

impl Intent {
    pub(super) fn kind(&self) -> Option<&CommandKind> {
        match self {
            Self::Named(_, kind) | Self::Bound(_, kind) => Some(kind),
            Self::Transaction(_)
            | Self::ForwardingOutbox(_)
            | Self::ForwardingDelivery(_)
            | Self::Lease(_) => None,
        }
    }

    /// A bounded representation for local forwarding only. The placeholder
    /// is not sampled from a clock and never reaches the Raft proposal path.
    pub(super) fn encode(self, namespace: &NamespaceName) -> Result<Arc<[u8]>, PrimaryError> {
        match self {
            Self::Lease(p) => Ok(p.encode()?.into()),
            Self::Named(entity, kind) => {
                let proposal = DurableProposal::unbound(Command::new(
                    namespace.clone(),
                    entity,
                    Timestamp::UNIX_EPOCH,
                    kind,
                ));
                Ok(proposal.encode()?.into())
            }
            Self::Bound(binding, kind) => {
                let command = Command::new(
                    binding.namespace().clone(),
                    binding.target().clone(),
                    Timestamp::UNIX_EPOCH,
                    kind,
                );
                let proposal = DurableProposal::bound(BoundCommand::new(binding, command))?;
                Ok(proposal.encode()?.into())
            }
            Self::Transaction(transaction) => {
                let proposal = TransactionProposal::new(transaction, Timestamp::UNIX_EPOCH)?;
                Ok(proposal.encode()?.into())
            }
            Self::ForwardingOutbox(operation) => Ok(ForwardingOutboxProposal::new(
                *operation,
                Timestamp::UNIX_EPOCH,
            )
            .encode()?
            .into()),
            Self::ForwardingDelivery(operation) => {
                Ok(ForwardingDeliveryProposal::unstamped(*operation)
                    .encode()?
                    .into())
            }
        }
    }
}

#[derive(Clone)]
pub(super) enum Work {
    Observe,
    Read(ReadQuery),
    Mutate(Arc<[u8]>),
}

#[derive(Clone)]
pub(super) enum RequestWork {
    Observe,
    Read(ReadQuery),
    Mutate(Arc<[u8]>),
    ManagedMutate(Arc<[u8]>),
}

impl From<Work> for RequestWork {
    fn from(work: Work) -> Self {
        match work {
            Work::Observe => Self::Observe,
            Work::Read(query) => Self::Read(query),
            Work::Mutate(bytes) => Self::Mutate(bytes),
        }
    }
}

pub(super) enum Answer {
    Observation(super::Barrier),
    Read(ReadResult),
    Admitted(ApplicationReceipt),
    ManagedAdmitted(ManagedReceipt),
}

pub(super) enum AttemptError {
    Reroute,
    Terminal(PrimaryError),
}

// Sending can wake a borrower synchronously. Keep terminal replies charged
// until consumed or discarded; admitted work is charged through Original.
pub(super) enum Reply {
    Observation(super::Barrier, Credit),
    Read(Result<ReadResult, AttemptError>, Credit),
    Rejected(AttemptError, Credit),
    Admitted(ApplicationReceipt),
    ManagedAdmitted(ManagedReceipt),
}

impl Reply {
    fn consume(self) -> Result<Answer, AttemptError> {
        let (result, credit) = match self {
            Self::Observation(sample, credit) => (Ok(Answer::Observation(sample)), credit),
            Self::Read(result, credit) => (result.map(Answer::Read), credit),
            Self::Rejected(reason, credit) => (Err(reason), credit),
            Self::Admitted(receipt) => return Ok(Answer::Admitted(receipt)),
            Self::ManagedAdmitted(receipt) => return Ok(Answer::ManagedAdmitted(receipt)),
        };
        drop(credit);
        result
    }
}

const WAITING: u8 = 0;
const CANCELED: u8 = 1;
const BEGUN: u8 = 2;

/// The timeout/cancellation borrower and the sole core owner race for this
/// gate. Once the owner wins, transport/receipt loss cannot imply rejection.
struct CancelOnDrop(Arc<AtomicU8>);

impl CancelOnDrop {
    fn cancel(&self) -> PrimaryError {
        match self
            .0
            .compare_exchange(WAITING, CANCELED, Ordering::AcqRel, Ordering::Acquire)
        {
            Err(BEGUN) => PrimaryError::Unknown,
            _ => PrimaryError::Unavailable,
        }
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.cancel();
    }
}

pub(in crate::consensus::driver) struct Request {
    pub(super) term: u64,
    pub(super) work: RequestWork,
    pub(super) actor: Option<Box<SealedActor>>,
    pub(super) maintenance: bool,
    pub(super) credit: Credit,
    pub(super) deadline: Instant,
    admission: Arc<AtomicU8>,
    pub(super) reply: oneshot::Sender<Reply>,
    pub(super) receipt_trace: tracing::Span,
}

impl Request {
    pub(in crate::consensus::driver) fn charge(&self) -> usize {
        256 + match &self.work {
            RequestWork::Observe => 0,
            RequestWork::Read(query) => query.variable_bytes(),
            RequestWork::Mutate(bytes) | RequestWork::ManagedMutate(bytes) => bytes.len(),
        }
    }

    pub(super) fn live(&self) -> bool {
        Instant::now() < self.deadline && self.admission.load(Ordering::Acquire) == WAITING
    }

    pub(super) fn begin_mutation(&self) -> bool {
        Instant::now() < self.deadline
            && self
                .admission
                .compare_exchange(WAITING, BEGUN, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    pub(super) fn reject(self, reason: AttemptError) {
        if !self.receipt_trace.is_disabled() {
            self.receipt_trace.in_scope(|| {
                let outcome = match &reason {
                    AttemptError::Reroute => "redirect",
                    AttemptError::Terminal(PrimaryError::Unavailable) => "unavailable",
                    AttemptError::Terminal(PrimaryError::Unknown) => "unknown",
                    AttemptError::Terminal(_) => "refused",
                };
                tracing::debug!(target: "switchyard_receipt", outcome, "owner rejected admission");
            });
        }
        let _ = self.reply.send(Reply::Rejected(reason, self.credit));
    }
}

pub(super) async fn attempt(
    handle: &ApplicationHandle,
    work: Work,
    term: u64,
    deadline: Instant,
) -> Result<Answer, AttemptError> {
    attempt_core(handle, work.into(), None, false, term, deadline).await
}

pub(super) async fn attempt_managed(
    handle: &ApplicationHandle,
    work: RequestWork,
    actor: Option<SealedActor>,
    maintenance: bool,
    term: u64,
    deadline: Instant,
) -> Result<Answer, AttemptError> {
    attempt_core(handle, work, actor, maintenance, term, deadline).await
}

async fn attempt_core(
    handle: &ApplicationHandle,
    work: RequestWork,
    actor: Option<SealedActor>,
    maintenance: bool,
    term: u64,
    deadline: Instant,
) -> Result<Answer, AttemptError> {
    let trace = crate::consensus::driver::receipt_span();
    let credit = if matches!(work, RequestWork::Observe) {
        handle.reserve_observation()
    } else {
        handle.reserve_original()
    }
        .map_err(|_| {
            if !trace.is_disabled() && !matches!(work, RequestWork::Observe) {
                tracing::debug!(target: "switchyard_receipt", requested_term = term, "owner ingress could not reserve an original slot");
            }
            AttemptError::Terminal(PrimaryError::Unavailable)
        })?;
    let admission = Arc::new(AtomicU8::new(WAITING));
    let cancel = CancelOnDrop(admission.clone());
    let (reply, receiver) = oneshot::channel();
    handle
        .enqueue_primary(Request {
            term,
            work,
            actor: actor.map(Box::new),
            maintenance,
            credit,
            deadline,
            admission,
            reply,
            receipt_trace: trace.clone(),
        })
        .map_err(|error| {
            if !trace.is_disabled() {
                tracing::debug!(target: "switchyard_receipt", requested_term = term, %error, "owner ingress rejected enqueue");
            }
            match error {
                AdmissionError::Retired => AttemptError::Reroute,
                _ => AttemptError::Terminal(PrimaryError::Unavailable),
            }
        })?;
    match timeout_at(deadline, receiver).await {
        Ok(Ok(reply)) => reply.consume(),
        other => {
            let error = cancel.cancel();
            if !trace.is_disabled() {
                tracing::debug!(target: "switchyard_receipt", deadline_expired = other.is_err(),
                    unknown = error == PrimaryError::Unknown, "admission wait ended without reply");
            }
            Err(AttemptError::Terminal(error))
        }
    }
}
