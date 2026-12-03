use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use domain::{
    BoundCommand, Command, CommandKind, DurableProposal, EntityBinding, EntityPath, NamespaceName,
    Timestamp,
};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{PrimaryError, ReadQuery, ReadResult};
use crate::consensus::driver::{
    AdmissionError,
    application::{ApplicationHandle, ApplicationReceipt, Credit},
};

pub(super) enum Intent {
    Named(EntityPath, CommandKind),
    Bound(EntityBinding, CommandKind),
}

impl Intent {
    pub(super) fn kind(&self) -> &CommandKind {
        match self {
            Self::Named(_, kind) | Self::Bound(_, kind) => kind,
        }
    }

    /// A bounded representation for local forwarding only. The placeholder
    /// is not sampled from a clock and never reaches the Raft proposal path.
    pub(super) fn encode(self, namespace: &NamespaceName) -> Result<Arc<[u8]>, PrimaryError> {
        let proposal = match self {
            Self::Named(entity, kind) => DurableProposal::unbound(Command::new(
                namespace.clone(),
                entity,
                Timestamp::UNIX_EPOCH,
                kind,
            )),
            Self::Bound(binding, kind) => {
                let command = Command::new(
                    binding.namespace().clone(),
                    binding.target().clone(),
                    Timestamp::UNIX_EPOCH,
                    kind,
                );
                DurableProposal::bound(BoundCommand::new(binding, command))?
            }
        };
        Ok(proposal.encode()?.into())
    }
}

#[derive(Clone)]
pub(super) enum Work {
    Read(ReadQuery),
    Mutate(Arc<[u8]>),
}

pub(super) enum Answer {
    Read(ReadResult),
    Admitted(ApplicationReceipt),
}

pub(super) enum AttemptError {
    Reroute,
    Terminal(PrimaryError),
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
    pub(super) work: Work,
    pub(super) credit: Credit,
    pub(super) deadline: Instant,
    admission: Arc<AtomicU8>,
    pub(super) reply: oneshot::Sender<Result<Answer, AttemptError>>,
    pub(super) receipt_trace: tracing::Span,
}

impl Request {
    pub(in crate::consensus::driver) fn charge(&self) -> usize {
        256 + match &self.work {
            Work::Read(query) => query.variable_bytes(),
            Work::Mutate(bytes) => bytes.len(),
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
        let _ = self.reply.send(Err(reason));
    }
}

pub(super) async fn attempt(
    handle: &ApplicationHandle,
    work: Work,
    term: u64,
    deadline: Instant,
) -> Result<Answer, AttemptError> {
    let trace = crate::consensus::driver::receipt_span();
    let credit = handle
        .reserve_original()
        .map_err(|_| {
            if !trace.is_disabled() {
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
        Ok(Ok(result)) => result,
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
