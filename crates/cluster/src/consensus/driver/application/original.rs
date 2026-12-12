use super::{
    ApplicationError, ApplicationResult, ApplicationStatus,
    managed_policy::{PolicyMutationOutcome, PolicyMutationResult},
};
use auth::policy_admin::{PolicyAdminError, PolicyMutationReceipt};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::oneshot;

pub(super) struct Pool {
    state: Mutex<(usize, usize)>,
    max_count: usize,
    max_bytes: usize,
}
impl Pool {
    pub fn new(max_count: usize, max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((0, 0)),
            max_count,
            max_bytes,
        })
    }
    pub fn usage(&self) -> (usize, usize) {
        *self.state.lock().expect("application budget")
    }
    pub fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Credit, ApplicationError> {
        let mut s = self.state.lock().expect("application budget");
        let total = s.1.checked_add(bytes).ok_or(ApplicationError::Busy)?;
        if s.0 == self.max_count || total > self.max_bytes {
            return Err(ApplicationError::Busy);
        }
        s.0 += 1;
        s.1 = total;
        Ok(Credit {
            pool: self.clone(),
            bytes,
        })
    }
}
pub(in crate::consensus::driver) struct Credit {
    pool: Arc<Pool>,
    bytes: usize,
}
impl Drop for Credit {
    fn drop(&mut self) {
        let mut s = self.pool.state.lock().expect("application budget");
        s.0 -= 1;
        s.1 -= self.bytes;
    }
}
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub(in crate::consensus::driver) enum ManagedCompletion {
    Command(ApplicationResult),
    PolicyMutation(PolicyMutationResult),
    AuthorizedPolicyRefused {
        term: u64,
        raft_index: u64,
        application_ordinal: u64,
        error: PolicyAdminError,
    },
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub(super) enum ManagedAppliedOutcome {
    Command(domain::IndexedApplyOutcome),
    PolicyApplied(PolicyMutationReceipt),
    PolicyMutationRefused(PolicyAdminError),
    AuthorizedCommandRefused(PolicyAdminError),
}

enum ReplyChannel {
    Ordinary(oneshot::Sender<Result<ApplicationResult, ApplicationError>>),
    Managed(oneshot::Sender<Result<ManagedCompletion, ApplicationError>>),
}

pub(in crate::consensus::driver) struct Original {
    pub data: Vec<u8>,
    pub context: Vec<u8>,
    pub term: u64,
    pub index: AtomicU64,
    reply: Mutex<Option<ReplyChannel>>,
    receipt_trace: tracing::Span,
    _credit: Credit,
}
impl Original {
    pub(in crate::consensus::driver) fn new(
        data: Vec<u8>,
        context: Vec<u8>,
        term: u64,
        credit: Credit,
    ) -> (Arc<Self>, ApplicationReceipt) {
        let (tx, rx) = oneshot::channel();
        let original = Arc::new(Self {
            data,
            context,
            term,
            index: AtomicU64::new(0),
            reply: Mutex::new(Some(ReplyChannel::Ordinary(tx))),
            receipt_trace: crate::consensus::driver::receipt_span(),
            _credit: credit,
        });
        (
            original.clone(),
            ApplicationReceipt {
                receiver: Some(rx),
                original: Some(original),
            },
        )
    }

    pub(in crate::consensus::driver) fn new_managed(
        data: Vec<u8>,
        context: Vec<u8>,
        term: u64,
        credit: Credit,
    ) -> (Arc<Self>, ManagedReceipt) {
        let (tx, rx) = oneshot::channel();
        let original = Arc::new(Self {
            data,
            context,
            term,
            index: AtomicU64::new(0),
            reply: Mutex::new(Some(ReplyChannel::Managed(tx))),
            receipt_trace: crate::consensus::driver::receipt_span(),
            _credit: credit,
        });
        (
            original.clone(),
            ManagedReceipt {
                receiver: Some(rx),
                original: Some(original),
            },
        )
    }

    pub fn finish(&self, result: Result<ApplicationResult, ApplicationError>) {
        self.publish(result, "driver refusal");
    }

    fn publish_managed(
        &self,
        result: Result<ManagedCompletion, ApplicationError>,
        frontier: &'static str,
    ) {
        let Some(channel) = self
            .reply
            .lock()
            .expect("original application reply")
            .take()
        else {
            return;
        };
        match channel {
            ReplyChannel::Managed(reply) => {
                let _ = reply.send(result);
            }
            ReplyChannel::Ordinary(reply) => {
                let ordinary = match result {
                    Ok(ManagedCompletion::Command(value)) => Ok(value),
                    Ok(_) => Err(ApplicationError::Unknown),
                    Err(error) => Err(error),
                };
                let _ = Self::send_result(reply, ordinary);
            }
        }
        let _ = frontier;
    }

    fn publish(&self, result: Result<ApplicationResult, ApplicationError>, frontier: &'static str) {
        if let Some(channel) = self
            .reply
            .lock()
            .expect("original application reply")
            .take()
        {
            match channel {
                ReplyChannel::Managed(reply) => {
                    let mapped = result.map(ManagedCompletion::Command);
                    let _ = reply.send(mapped);
                }
                ReplyChannel::Ordinary(reply) => {
                    if self.receipt_trace.is_disabled() {
                        Self::send_result(reply, result);
                        return;
                    }
                    let ordinal = result.as_ref().ok().map(|value| value.application_ordinal);
                    let outcome = match &result {
                        Ok(value) => match &value.outcome {
                            domain::IndexedApplyOutcome::Applied(
                                domain::CommandOutcome::Received(Some(_)),
                            ) => "delivery granted",
                            domain::IndexedApplyOutcome::Applied(
                                domain::CommandOutcome::Received(None),
                            ) => "empty",
                            domain::IndexedApplyOutcome::Applied(
                                domain::CommandOutcome::QueueCreated,
                            ) => "queue created",
                            domain::IndexedApplyOutcome::Applied(_) => "applied",
                            domain::IndexedApplyOutcome::Refused(_) => "indexed refusal",
                            domain::IndexedApplyOutcome::AlreadyApplied => "already applied",
                        },
                        Err(_) => "no receipt",
                    };
                    let delivered = Self::send_result(reply, result);
                    self.receipt_trace.in_scope(|| {
                        tracing::debug!(target: "switchyard_receipt", term = self.term,
                            index = self.index.load(Ordering::Acquire), ?ordinal, outcome, frontier, delivered,
                            "original completion");
                    });
                }
            }
        }
    }

    fn send_result(
        reply: oneshot::Sender<Result<ApplicationResult, ApplicationError>>,
        result: Result<ApplicationResult, ApplicationError>,
    ) -> bool {
        #[cfg(feature = "consensus-publication-observation")]
        if let Ok(value) = &result
            && matches!(
                &value.outcome,
                domain::IndexedApplyOutcome::Applied(domain::CommandOutcome::QueueCreated)
            )
            && super::super::publication_observation::record()
        {
            let (term, index, ordinal) = (value.term, value.raft_index, value.application_ordinal);
            tracing::debug!(target: "switchyard_publication", event = "publish_result", term, index, ordinal);
            let delivered = reply.send(result).is_ok();
            if super::super::publication_observation::record() {
                tracing::debug!(target: "switchyard_publication", event = "result_sent", term, index, ordinal, delivered);
            }
            return delivered;
        }
        reply.send(result).is_ok()
    }
}

/// Live original completion only. Dropping/canceling a borrower cannot cancel
/// admitted work. Credit survives active work AND an unobserved completion.
pub struct ApplicationReceipt {
    receiver: Option<oneshot::Receiver<Result<ApplicationResult, ApplicationError>>>,
    original: Option<Arc<Original>>,
}
impl ApplicationReceipt {
    pub async fn wait(&mut self) -> Result<ApplicationResult, ApplicationError> {
        let value = self
            .receiver
            .as_mut()
            .ok_or(ApplicationError::Receipt)?
            .await;
        self.receiver = None;
        self.original = None;
        value.map_err(|_| ApplicationError::Unknown)?
    }
}

pub(in crate::consensus::driver) struct ManagedReceipt {
    receiver: Option<oneshot::Receiver<Result<ManagedCompletion, ApplicationError>>>,
    original: Option<Arc<Original>>,
}
impl ManagedReceipt {
    pub async fn wait(&mut self) -> Result<ManagedCompletion, ApplicationError> {
        let value = self
            .receiver
            .as_mut()
            .ok_or(ApplicationError::Receipt)?
            .await;
        self.receiver = None;
        self.original = None;
        value.map_err(|_| ApplicationError::Unknown)?
    }
}
pub(super) struct Shared {
    pub pool: Arc<Pool>,
    pub observation: Arc<Pool>,
    pub status: Mutex<ApplicationStatus>,
    publication: Mutex<Publication>,
}
#[derive(Default)]
struct Publication {
    retired: bool,
    pending: Vec<Arc<Original>>,
}
impl Shared {
    pub fn new(pool: Arc<Pool>) -> Arc<Self> {
        Self::with_observation(pool, 0)
    }
    pub fn with_observation(pool: Arc<Pool>, slots: usize) -> Arc<Self> {
        Arc::new(Self {
            pool,
            // One fixed-size, payload-free barrier; never borrow an original.
            observation: Pool::new(slots, 256),
            status: Mutex::new(ApplicationStatus::default()),
            publication: Mutex::new(Publication::default()),
        })
    }
    pub fn track(&self, original: Arc<Original>, index: u64) {
        original.index.store(index, Ordering::Release);
        let mut publication = self.publication.lock().expect("application originals");
        if publication.retired {
            original.publish(Err(ApplicationError::Unknown), "already retired");
        }
        publication.pending.push(original);
    }
    pub fn fence(&self, term: u64, leader: bool) {
        let publication = self.publication.lock().expect("application originals");
        for o in &publication.pending {
            if !leader || o.term != term {
                o.publish(Err(ApplicationError::Unknown), "leadership fence");
            }
        }
    }
    pub fn retire(&self) {
        // The same short lock encloses the actual reply transfer in complete.
        // Retirement never waits on/interferes with a begun physical write.
        let mut publication = self.publication.lock().expect("application originals");
        publication.retired = true;
        for o in &publication.pending {
            o.publish(Err(ApplicationError::Unknown), "owner retired");
        }
    }
    pub fn close(&self) {
        self.retire();
        // Called only after the serialized original call returned. Remaining
        // phases are not begun and are recovered from the physical image.
        self.publication
            .lock()
            .expect("application originals")
            .pending
            .clear();
    }
    pub fn advance(&self, raft: u64) {
        self.publication
            .lock()
            .expect("application originals")
            .pending
            .retain(|o| {
                if o.index.load(Ordering::Acquire) <= raft {
                    o.publish(
                        Err(ApplicationError::Unknown),
                        "applied prefix without indexed completion",
                    );
                    false
                } else {
                    true
                }
            });
    }
    pub fn complete(
        &self,
        entry: &raft::eraftpb::Entry,
        ordinal: u64,
        term: u64,
        leader: bool,
        outcome: domain::IndexedApplyOutcome,
    ) {
        let publication = self.publication.lock().expect("application originals");
        if let Some(o) = publication
            .pending
            .iter()
            .find(|o| o.index.load(Ordering::Acquire) == entry.index && o.term == entry.term)
        {
            if publication.retired
                || !leader
                || o.term != term
                || o.term != entry.term
                || o.data.as_slice() != entry.data.as_ref()
                || o.context.as_slice() != entry.context.as_ref()
            {
                let frontier = if publication.retired || !leader || o.term != term {
                    "indexed completion fenced"
                } else {
                    "indexed completion did not match original"
                };
                o.publish(Err(ApplicationError::Unknown), frontier);
            } else {
                o.publish(
                    Ok(ApplicationResult {
                        term,
                        raft_index: entry.index,
                        application_ordinal: ordinal,
                        outcome,
                    }),
                    "indexed completion",
                );
            }
        }
    }

    pub fn complete_managed(
        &self,
        entry: &raft::eraftpb::Entry,
        ordinal: u64,
        term: u64,
        leader: bool,
        outcome: ManagedAppliedOutcome,
    ) {
        let publication = self.publication.lock().expect("application originals");
        if let Some(o) = publication
            .pending
            .iter()
            .find(|o| o.index.load(Ordering::Acquire) == entry.index && o.term == entry.term)
        {
            if publication.retired
                || !leader
                || o.term != term
                || o.term != entry.term
                || o.data.as_slice() != entry.data.as_ref()
                || o.context.as_slice() != entry.context.as_ref()
            {
                let frontier = if publication.retired || !leader || o.term != term {
                    "indexed completion fenced"
                } else {
                    "indexed completion did not match original"
                };
                o.publish_managed(Err(ApplicationError::Unknown), frontier);
            } else {
                let completion = match outcome {
                    ManagedAppliedOutcome::Command(outcome) => {
                        ManagedCompletion::Command(ApplicationResult {
                            term,
                            raft_index: entry.index,
                            application_ordinal: ordinal,
                            outcome,
                        })
                    }
                    ManagedAppliedOutcome::PolicyApplied(receipt) => {
                        ManagedCompletion::PolicyMutation(PolicyMutationResult {
                            term,
                            raft_index: entry.index,
                            application_ordinal: ordinal,
                            outcome: PolicyMutationOutcome::Applied(receipt),
                        })
                    }
                    ManagedAppliedOutcome::PolicyMutationRefused(error) => {
                        ManagedCompletion::PolicyMutation(PolicyMutationResult {
                            term,
                            raft_index: entry.index,
                            application_ordinal: ordinal,
                            outcome: PolicyMutationOutcome::Refused(error),
                        })
                    }
                    ManagedAppliedOutcome::AuthorizedCommandRefused(error) => {
                        ManagedCompletion::AuthorizedPolicyRefused {
                            term,
                            raft_index: entry.index,
                            application_ordinal: ordinal,
                            error,
                        }
                    }
                };
                o.publish_managed(Ok(completion), "managed indexed completion");
            }
        }
    }
}

#[cfg(test)]
mod tests;
