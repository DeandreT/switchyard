use auth::policy_admin::PolicyAdminError;
use domain::{
    BoundCommand, DurableProposal, DurableProposalAuthority, ManagedCommandGate,
    ManagedPolicyWrite, ManagedProposal, ManagedProposalKind, ReplicatedProposal, Timestamp,
    TransactionPlacement,
};
use raft::{ReadState, StateRole};
use storage::ConsensusBackend;
use tokio::time::Instant;

use super::{
    PrimaryClock, PrimaryError, ReadResult,
    request::{Answer, AttemptError, Request, RequestWork},
};
use crate::consensus::driver::{
    DriverError,
    application::{
        Original,
        managed_policy::{evaluate_command_authorization, evaluate_policy_mutation},
    },
    engine::Engine,
};

#[cfg(test)]
impl super::PrimaryReplica {
    pub(in crate::consensus::driver) fn for_protected_test(
        handle: super::ApplicationHandle,
    ) -> Self {
        Self(handle, None)
    }
}

struct Waiting {
    context: Vec<u8>,
    index: Option<u64>,
    request: Request,
}

#[derive(Default)]
pub(in crate::consensus::driver) struct Pending {
    pub clock: Option<PrimaryClock>,
    sequence: u64,
    waiting: Vec<Waiting>,
    last_stamp: Option<(u64, Timestamp)>,
}

impl Pending {
    pub fn fence(&mut self, current_term: u64, leader: bool) {
        for waiting in self.waiting.extract_if(.., |waiting| {
            !leader || waiting.request.term != current_term
        }) {
            waiting.request.reject(AttemptError::Reroute);
        }
        self.waiting.retain(|waiting| waiting.request.live());
    }

    pub fn observe(
        &mut self,
        states: Vec<ReadState>,
        durable_commit: u64,
    ) -> Result<(), DriverError> {
        if self.clock.is_none() && !states.is_empty() {
            return Err(DriverError::Bound(
                "read states unsupported in this driver mode",
            ));
        }
        for state in states {
            if let Some(waiting) = self
                .waiting
                .iter_mut()
                .find(|w| w.context.as_slice() == state.request_ctx)
            {
                if state.index == 0 || state.index > durable_commit {
                    return Err(DriverError::Bound("ReadIndex outside durable commit"));
                }
                waiting.index = Some(state.index);
                #[cfg(feature = "consensus-publication-observation")]
                if super::super::publication_observation::is_create_trace(
                    &waiting.request.receipt_trace,
                ) {
                    waiting.request.receipt_trace.in_scope(|| {
                        tracing::debug!(target: "switchyard_receipt", read_index = state.index,
                            durable_commit, "owner confirmed ReadIndex");
                    });
                }
            }
            // A timed-out/canceled request can still complete in the core.
            // Its unique context is never used for a later request.
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        self.waiting.clear();
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.waiting.iter().map(|w| w.request.deadline).min()
    }

    pub fn ready(&self, applied: u64, committed: u64) -> bool {
        self.waiting
            .iter()
            .any(|w| !w.request.live() || Self::can_serve(w, applied, committed))
    }

    fn can_serve(waiting: &Waiting, applied: u64, committed: u64) -> bool {
        // An observation reports a gap; it cannot return domain data or
        // release a read or mutation waiting on the same applied prefix.
        if matches!(waiting.request.work, RequestWork::Observe) {
            return waiting.index.is_some();
        }
        waiting.index.is_some_and(|index| index <= applied)
            && (matches!(waiting.request.work, RequestWork::Read(_)) || applied >= committed)
    }
}

impl<B: ConsensusBackend> Engine<B> {
    fn admission_floor(&self, term: u64) -> Timestamp {
        let applied = self.application.max_applied_time();
        match self.primary.last_stamp {
            Some((stamp_term, stamp)) if stamp_term == term => applied.max(stamp),
            _ => applied,
        }
    }

    fn trace_primary_refusal(
        &self,
        request: &Request,
        reason: &'static str,
        current_term_committed: Option<bool>,
    ) {
        if request.receipt_trace.is_disabled() {
            return;
        }
        let raft = &self.core.raft;
        request.receipt_trace.in_scope(|| {
            tracing::debug!(
                target: "switchyard_receipt", reason, voter = raft.id,
                term = raft.term, requested_term = request.term, role = ?raft.state,
                ?current_term_committed,
                pending_reads = raft.pending_read_count(), read_limit = self.primary_read_limit(),
                committed = raft.raft_log.committed, applied = raft.raft_log.applied,
                "primary admission boundary"
            );
        });
    }

    pub fn queue_primary(&mut self, request: Request) -> Result<(), DriverError> {
        if !request.receipt_trace.is_disabled() {
            request.receipt_trace.in_scope(|| {
                tracing::debug!(target: "switchyard_receipt", voter = self.core.raft.id,
                    role = ?self.core.raft.state, term = self.core.raft.term,
                    requested_term = request.term, "owner dequeued request");
            });
        }
        if !request.live() {
            self.trace_primary_refusal(&request, "expired or canceled before ReadIndex", None);
            return Ok(());
        }
        let term = self.core.raft.term;
        if self.core.raft.state != StateRole::Leader || request.term != term {
            self.trace_primary_refusal(&request, "term or role changed before ReadIndex", None);
            request.reject(AttemptError::Reroute);
            return Ok(());
        }
        if self.primary.clock.is_none() {
            return Err(DriverError::Bound(
                "primary request without a primary owner",
            ));
        }
        // raft-rs ignores reads before the leader's first current-term commit.
        // Also bound the core queue even when a borrower drops its request.
        let current_term_committed = self.core.raft.commit_to_current_term();
        // A timed-out borrower can leave its context in Raft. Never pile
        // periodic observations behind it or an outstanding caller barrier.
        let observing = matches!(request.work, RequestWork::Observe);
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if observing && self.application.protected_entity().is_some() {
            request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
            return Ok(());
        }
        if !current_term_committed
            || (observing && self.core.raft.pending_read_count() != 0)
            || self.core.raft.pending_read_count() >= self.primary_read_limit()
        {
            let reason = if current_term_committed {
                "ReadIndex queue full"
            } else {
                "no current-term commit"
            };
            self.trace_primary_refusal(&request, reason, Some(current_term_committed));
            request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
            return Ok(());
        }
        self.primary.sequence = self
            .primary
            .sequence
            .checked_add(1)
            .ok_or(DriverError::Bound("ReadIndex context exhausted"))?;
        let mut context = Vec::with_capacity(17);
        context.extend_from_slice(&term.to_be_bytes());
        context.extend_from_slice(&self.primary.sequence.to_be_bytes());
        // Preserve the 16-byte caller context and its fault-fixture identity.
        if observing {
            context.push(1);
        }
        #[cfg(feature = "consensus-publication-observation")]
        if super::super::publication_observation::is_create_trace(&request.receipt_trace) {
            request.receipt_trace.in_scope(|| {
                tracing::debug!(target: "switchyard_receipt", voter = self.core.raft.id, term,
                    committed = self.core.raft.raft_log.committed, applied = self.core.raft.raft_log.applied,
                    "owner queued ReadIndex");
            });
        }
        self.primary.waiting.push(Waiting {
            context: context.clone(),
            index: None,
            request,
        });
        self.core.read_index(context);
        self.persist_ready()
    }

    pub fn primary_turn(&mut self) {
        let _ = self.guarded(|e| {
            let applied = e.core.raft.raft_log.applied;
            let committed = e.core.store().hard_state()?.commit;
            let pending = &mut e.primary.waiting;
            pending.retain(|w| w.request.live());
            let Some(slot) = pending
                .iter()
                .position(|w| Pending::can_serve(w, applied, committed))
            else {
                return Ok(());
            };
            let Waiting { index, request, .. } = pending.remove(slot);
            let read_index = index.ok_or(DriverError::Bound("missing ReadIndex"))?;
            let term = e.core.raft.term;
            if e.core.raft.state != StateRole::Leader || request.term != term {
                e.trace_primary_refusal(&request, "term or role changed after ReadIndex", None);
                request.reject(AttemptError::Reroute);
                return Ok(());
            }
            let managed = e.application.managed_profile().is_some();
            match request.work {
                RequestWork::Observe => {
                    if managed {
                        request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
                    } else {
                        let floor = e.admission_floor(term);
                        let clock = e
                            .primary
                            .clock
                            .as_ref()
                            .ok_or(DriverError::Bound("missing primary clock"))?
                            .check(floor)
                            .ok()
                            .map(|now| now.max(floor));
                        let frontiers = if applied == committed && clock.is_some() {
                            let until = request.deadline.min(Instant::now() + e.frontier_budget());
                            e.application
                                .timer_frontiers(e.core.store().identity().namespace(), until)
                        } else {
                            [super::TimerFrontier::Unknown; 7]
                        };
                        let _ = request.reply.send(Ok(Answer::Observation(super::Barrier {
                            owner: e.core.raft.id,
                            term,
                            read_index,
                            applied,
                            committed,
                            clock,
                            frontiers,
                        })));
                    }
                    Ok(())
                }
                RequestWork::Read(query) => {
                    let namespace = e.core.store().identity().namespace().clone();
                    let result = if managed {
                        let mut floor = e.application.max_applied_time();
                        if let Some((stamp_term, stamp)) = e.primary.last_stamp
                            && stamp_term == term
                        {
                            floor = floor.max(stamp);
                        }
                        let clock = e
                            .primary
                            .clock
                            .as_ref()
                            .ok_or(DriverError::Bound("missing primary clock"))?;
                        match clock.stamp(floor) {
                            Ok(owner_time) => e
                                .application
                                .read_managed(
                                    &namespace,
                                    query,
                                    request.actor.as_deref(),
                                    request.maintenance,
                                    owner_time.as_millis(),
                                )?
                                .map(|value| {
                                    Answer::Read(ReadResult {
                                        term,
                                        read_index,
                                        applied_index: applied,
                                        value,
                                    })
                                })
                                .map_err(AttemptError::Terminal),
                            Err(error) => Err(AttemptError::Terminal(error)),
                        }
                    } else {
                        e.application
                            .read(&namespace, query)?
                            .map(|value| {
                                Answer::Read(ReadResult {
                                    term,
                                    read_index,
                                    applied_index: applied,
                                    value,
                                })
                            })
                            .map_err(AttemptError::Terminal)
                    };
                    let _ = request.reply.send(result);
                    Ok(())
                }
                RequestWork::Mutate(ref bytes) => {
                    if managed {
                        request.reject(AttemptError::Terminal(PrimaryError::Policy(
                            PolicyAdminError::Unauthenticated,
                        )));
                        return Ok(());
                    }
                    let bytes = bytes.clone();
                    e.admit_primary(&bytes, request)
                }
                RequestWork::ManagedMutate(ref bytes) => {
                    if !managed {
                        request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
                        return Ok(());
                    }
                    let bytes = bytes.clone();
                    e.admit_managed_primary(&bytes, request)
                }
            }
        });
    }

    fn admit_primary(&mut self, bytes: &[u8], request: Request) -> Result<(), DriverError> {
        let term = self.core.raft.term;
        let before = self.core.raft.raft_log.last_index();
        let floor = self.admission_floor(term);
        let expected_placement = TransactionPlacement::new(
            self.core.store().identity().namespace().clone(),
            self.core.store().identity().fingerprint(),
        );
        let clock = self
            .primary
            .clock
            .as_ref()
            .ok_or(DriverError::Bound("missing primary clock"))?;
        let encoded =
            clock
                .stamp(floor)
                .and_then(|issued_at| match ReplicatedProposal::decode(bytes)? {
                    ReplicatedProposal::Command(intent) => {
                        let mut command = intent.command().clone();
                        command.issued_at = issued_at;
                        let proposal = match intent.authority() {
                            DurableProposalAuthority::Unbound => DurableProposal::unbound(command),
                            DurableProposalAuthority::Bound(binding) => {
                                DurableProposal::bound(BoundCommand::new(binding.clone(), command))?
                            }
                        };
                        Ok((issued_at, proposal.encode()?))
                    }
                    ReplicatedProposal::Transaction(intent) => {
                        if intent.placement().namespace() != expected_placement.namespace() {
                            return Err(PrimaryError::WrongNamespace);
                        }
                        if intent.placement() != &expected_placement {
                            return Err(PrimaryError::PlacementMismatch);
                        }
                        let stamped = intent.stamp_once(issued_at)?;
                        Ok((issued_at, stamped.encode()?))
                    }
                    ReplicatedProposal::ForwardingOutbox(intent) => {
                        if intent.placement() != &expected_placement {
                            return Err(PrimaryError::PlacementMismatch);
                        }
                        Ok((issued_at, intent.stamp_once(issued_at)?.encode()?))
                    }
                    ReplicatedProposal::Lease(intent) => {
                        if intent.placement() != &expected_placement {
                            return Err(PrimaryError::PlacementMismatch);
                        }
                        Ok((issued_at, intent.stamp(issued_at).encode()?))
                    }
                    ReplicatedProposal::ForwardingDelivery(intent) => {
                        if intent.placement() != &expected_placement {
                            return Err(PrimaryError::PlacementMismatch);
                        }
                        let index = before
                            .checked_add(1)
                            .ok_or(domain::DurableProposalError::InvalidAuthority)?;
                        Ok((
                            issued_at,
                            intent.stamp_once(issued_at, term, index)?.encode()?,
                        ))
                    }
                });
        let (issued_at, encoded) = match encoded {
            Ok(pair) => pair,
            Err(error) => {
                request.reject(AttemptError::Terminal(error));
                return Ok(());
            }
        };
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if !self
            .application
            .admits_original(self.core.store().identity().namespace(), &encoded)?
        {
            request.reject(AttemptError::Terminal(PrimaryError::InvalidCommand(
                domain::DurableProposalError::InvalidAuthority,
            )));
            return Ok(());
        }
        // Only this winner can append. After this point an interrupted
        // durability/completion path is ambiguous to its original borrower.
        if !request.begin_mutation() {
            self.trace_primary_refusal(&request, "expired or canceled before append", None);
            return Ok(());
        }
        if !request.receipt_trace.is_disabled() {
            request.receipt_trace.in_scope(|| {
                tracing::debug!(target: "switchyard_receipt", term, previous_index = before,
                    "owner won admission gate");
            });
        }
        #[cfg(feature = "consensus-driver-testkit")]
        super::loopback::trace(
            self.core.raft.id,
            "mutation admission gate won after Raft index",
            before,
        );
        match self.core.propose(Vec::new(), encoded.clone()) {
            Ok(()) => {}
            Err(raft::Error::ProposalDropped) => {
                self.trace_primary_refusal(&request, "Raft dropped proposal before append", None);
                request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        let index = self.core.raft.raft_log.last_index();
        if index != before + 1 {
            return Err(DriverError::Bound("primary proposal index"));
        }
        self.primary.last_stamp = Some((term, issued_at));
        let receipt_trace = request.receipt_trace;
        let (original, receipt) =
            receipt_trace.in_scope(|| Original::new(encoded, Vec::new(), term, request.credit));
        self.application.track(original, index)?;
        self.persist_ready()?;
        #[cfg(feature = "consensus-driver-testkit")]
        super::loopback::trace(self.core.raft.id, "mutation Raft entry persisted", index);
        let delivered = request.reply.send(Ok(Answer::Admitted(receipt))).is_ok();
        if !receipt_trace.is_disabled() {
            receipt_trace.in_scope(|| {
                tracing::debug!(target: "switchyard_receipt", term, index, delivered,
                    "owner persisted proposal and offered receipt");
            });
        }
        Ok(())
    }

    fn admit_managed_primary(&mut self, bytes: &[u8], request: Request) -> Result<(), DriverError> {
        let term = self.core.raft.term;
        let namespace = self.core.store().identity().namespace().clone();
        let profile = self
            .application
            .managed_profile()
            .ok_or(DriverError::Bound("missing managed policy profile"))?
            .clone();
        let mut floor = self.application.max_applied_time();
        if let Some((stamp_term, stamp)) = self.primary.last_stamp
            && stamp_term == term
        {
            floor = floor.max(stamp);
        }
        let clock = self
            .primary
            .clock
            .as_ref()
            .ok_or(DriverError::Bound("missing primary clock"))?;
        let issued_at = match clock.stamp(floor) {
            Ok(stamp) => stamp,
            Err(error) => {
                request.reject(AttemptError::Terminal(error));
                return Ok(());
            }
        };
        let intent = match ManagedProposal::decode(bytes) {
            Ok(proposal) => proposal,
            Err(error) => {
                request.reject(AttemptError::Terminal(error.into()));
                return Ok(());
            }
        };
        if intent.namespace() != &namespace {
            request.reject(AttemptError::Terminal(PrimaryError::WrongNamespace));
            return Ok(());
        }
        if intent.issued_at() != Timestamp::UNIX_EPOCH {
            request.reject(AttemptError::Terminal(
                domain::DurableProposalError::InvalidAuthority.into(),
            ));
            return Ok(());
        }
        let stamped = match intent.with_issued_at(issued_at) {
            Ok(proposal) => proposal,
            Err(error) => {
                request.reject(AttemptError::Terminal(error.into()));
                return Ok(());
            }
        };
        let current_bytes = self.application.namespace_policy_bytes(&namespace)?;
        let gate_result = match stamped.kind() {
            ManagedProposalKind::PolicyMutation { payload, .. } => {
                match auth::policy_admin::PolicyMutation::decode(payload) {
                    Ok(auth::policy_admin::PolicyMutation::Bootstrap { .. }) => {
                        if request.actor.is_some() {
                            Err(PrimaryError::Policy(PolicyAdminError::InvalidInput))
                        } else {
                            match evaluate_policy_mutation(
                                &profile,
                                issued_at,
                                current_bytes.as_deref(),
                                payload,
                            ) {
                                ManagedPolicyWrite::Applied { .. } => Ok(()),
                                ManagedPolicyWrite::Refused(error) => {
                                    Err(PrimaryError::Policy(error))
                                }
                            }
                        }
                    }
                    Ok(auth::policy_admin::PolicyMutation::Steward { actor, .. }) => {
                        if request.actor.as_deref() != Some(&actor) {
                            Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated))
                        } else {
                            match evaluate_policy_mutation(
                                &profile,
                                issued_at,
                                current_bytes.as_deref(),
                                payload,
                            ) {
                                ManagedPolicyWrite::Applied { .. } => Ok(()),
                                ManagedPolicyWrite::Refused(error) => {
                                    Err(PrimaryError::Policy(error))
                                }
                            }
                        }
                    }
                    Err(error) => Err(PrimaryError::Policy(error)),
                }
            }
            ManagedProposalKind::AuthorizedCommand {
                actor_evidence,
                inner,
            } => {
                let Some(req_actor) = request.actor.as_deref() else {
                    request.reject(AttemptError::Terminal(PrimaryError::Policy(
                        PolicyAdminError::Unauthenticated,
                    )));
                    return Ok(());
                };
                match req_actor.encode_evidence() {
                    Ok(expected) if expected == *actor_evidence => {}
                    _ => {
                        request.reject(AttemptError::Terminal(PrimaryError::Policy(
                            PolicyAdminError::Unauthenticated,
                        )));
                        return Ok(());
                    }
                }
                match evaluate_command_authorization(
                    &profile,
                    inner.command(),
                    current_bytes.as_deref(),
                    actor_evidence,
                ) {
                    ManagedCommandGate::Allowed => Ok(()),
                    ManagedCommandGate::Refused(error) => Err(PrimaryError::Policy(error)),
                }
            }
            ManagedProposalKind::MaintenanceCommand { .. } => {
                if request.maintenance && request.actor.is_none() {
                    Ok(())
                } else {
                    Err(PrimaryError::Policy(PolicyAdminError::Denied))
                }
            }
        };
        if let Err(error) = gate_result {
            request.reject(AttemptError::Terminal(error));
            return Ok(());
        }
        let encoded = match stamped.encode() {
            Ok(bytes) => bytes,
            Err(error) => {
                request.reject(AttemptError::Terminal(error.into()));
                return Ok(());
            }
        };
        if !request.begin_mutation() {
            self.trace_primary_refusal(&request, "expired or canceled before append", None);
            return Ok(());
        }
        let before = self.core.raft.raft_log.last_index();
        match self.core.propose(Vec::new(), encoded.clone()) {
            Ok(()) => {}
            Err(raft::Error::ProposalDropped) => {
                self.trace_primary_refusal(&request, "Raft dropped proposal before append", None);
                request.reject(AttemptError::Terminal(PrimaryError::Unavailable));
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        let index = self.core.raft.raft_log.last_index();
        if index != before + 1 {
            return Err(DriverError::Bound("primary proposal index"));
        }
        self.primary.last_stamp = Some((term, issued_at));
        let receipt_trace = request.receipt_trace;
        let (original, receipt) = receipt_trace
            .in_scope(|| Original::new_managed(encoded, Vec::new(), term, request.credit));
        self.application.track(original, index)?;
        self.persist_ready()?;
        let _ = request.reply.send(Ok(Answer::ManagedAdmitted(receipt)));
        Ok(())
    }
}
