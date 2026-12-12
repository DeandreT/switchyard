use std::{
    any::Any,
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
};

use protobuf::Message as _;
use protobuf::ProtobufEnum;
use raft::{LightReady, RawNode, Ready, StateRole, eraftpb::Message};
use storage::ConsensusBackend;

use super::{
    AdmissionError, DriverError, DriverOptions, DriverStatus, Failure, ProposalAdmission,
    input::{Event, Operation},
    primary::Pending,
};
use crate::{consensus::ConsensusStore, transport::FrameCodec};

pub(super) struct Engine<B: ConsensusBackend> {
    pub application: super::application::Policy,
    pub primary: Pending,
    pub core: RawNode<ConsensusStore<B>>,
    pub ready: Option<Ready>,
    pub light: Option<LightReady>,
    pub outbox: VecDeque<Message>,
    pub outbox_bytes: usize,
    pub status: DriverStatus,
    pub error: Option<DriverError>,
    pub panic: Option<Box<dyn Any + Send>>,
    options: DriverOptions,
    codec: FrameCodec,
}
impl<B: ConsensusBackend> Engine<B> {
    // Diagnostic scans yield the remaining indexes as unknown rather than
    // spending a caller budget or an election tick on a large catalog.
    pub(super) fn frontier_budget(&self) -> std::time::Duration {
        let cap = std::time::Duration::from_millis(10);
        self.options
            .tick_interval
            .map_or(cap, |tick| cap.min(tick / 10))
    }

    #[cfg(test)]
    pub fn new(
        store: ConsensusStore<B>,
        options: DriverOptions,
        codec: FrameCodec,
    ) -> Result<Self, DriverError> {
        Self::new_with_policy(
            store,
            options,
            codec,
            super::application::Policy::NoApplication,
        )
    }
    pub fn new_with_policy(
        store: ConsensusStore<B>,
        options: DriverOptions,
        codec: FrameCodec,
        application: super::application::Policy,
    ) -> Result<Self, DriverError> {
        let mut config = options.core_config(store.local_id());
        config.applied = application.actual();
        let core = RawNode::new(
            &config,
            store,
            &slog::Logger::root(slog::Discard, slog::o!()),
        )?;
        let mut engine = Self {
            application,
            primary: Pending::default(),
            core,
            ready: None,
            light: None,
            outbox: VecDeque::new(),
            outbox_bytes: 0,
            status: DriverStatus::default(),
            error: None,
            panic: None,
            options,
            codec,
        };
        engine.observe()?;
        Ok(engine)
    }
    fn observe(&mut self) -> Result<(), DriverError> {
        let hs = self.core.store().hard_state()?;
        #[cfg(feature = "consensus-publication-observation")]
        if hs.commit > self.status.observed_commit && super::publication_observation::record() {
            tracing::debug!(target: "switchyard_publication", event = "durable_commit",
                voter = self.core.raft.id, term = self.core.raft.term, index = hs.commit,
                leader = self.core.raft.leader_id);
        }
        self.status.observed_vote = hs.vote;
        self.status.observed_commit = hs.commit;
        self.status.observed_last = self.core.store().last_index()?;
        if self.status.term != self.core.raft.term
            || self.status.role != super::Role::from(self.core.raft.state)
            || self.status.leader_id != self.core.raft.leader_id
        {
            self.status.route_generation = self.status.route_generation.saturating_add(1);
        }
        self.status.term = self.core.raft.term;
        self.status.role = self.core.raft.state.into();
        self.status.leader_id = self.core.raft.leader_id;
        self.status.accepting_proposals =
            self.core.raft.state == StateRole::Leader && !self.status.retired;
        // Only the sealed application policy can establish actual apply. The
        // ordinary NoApplication driver always leaves this at zero.
        self.status.applied = self.core.raft.raft_log.applied;
        Ok(())
    }
    pub fn guarded<T>(
        &mut self,
        work: impl FnOnce(&mut Self) -> Result<T, DriverError>,
    ) -> Result<T, AdmissionError> {
        if self.status.retired {
            return Err(AdmissionError::Retired);
        }
        match catch_unwind(AssertUnwindSafe(|| work(self))) {
            Ok(Ok(value)) => Ok(value),
            result => {
                let error = match result {
                    Ok(Err(e)) => e,
                    Err(payload) => {
                        self.panic = Some(payload);
                        DriverError::Panic
                    }
                    _ => unreachable!(),
                };
                self.status.failure = Some(match &error {
                    DriverError::Application(_) => Failure::Application,
                    DriverError::Persistence(_) | DriverError::Backend(_) => Failure::Persistence,
                    DriverError::Panic => Failure::Panic,
                    DriverError::Bound(_) => Failure::Bounds,
                    _ => Failure::Core,
                });
                self.status.storage_uncertain = self.core.store().is_retired();
                self.status.retired = true;
                self.status.accepting_proposals = false;
                self.application.retire();
                self.status.storage_uncertain |= self.application.uncertain();
                self.error = Some(error);
                Err(AdmissionError::Failed)
            }
        }
    }
    pub fn process(&mut self, event: Event) {
        // No yield from first core mutation through both persistence stages.
        // The original caller's cancellation cannot interrupt an atomic apply.
        let _credit = event._credit;
        match event.op {
            Operation::Primary(request) => {
                let _ = self.guarded(|e| e.queue_primary(request));
            }
            Operation::Application(original) => {
                let result = self.guarded(|e| {
                    if e.core.raft.state != StateRole::Leader || e.core.raft.term != original.term {
                        original.finish(Err(super::application::ApplicationError::NotLeader));
                        return Ok(());
                    }
                    if e.application.actual() < e.core.store().hard_state()?.commit {
                        original.finish(Err(super::application::ApplicationError::Busy));
                        return Ok(());
                    }
                    if e.application.requires_primary_clock() {
                        original.finish(Err(super::application::ApplicationError::InvalidProposal));
                        return Ok(());
                    }
                    if e.application.managed_profile().is_some() {
                        if domain::ManagedProposal::decode(&original.data).is_err() {
                            original
                                .finish(Err(super::application::ApplicationError::InvalidProposal));
                            return Ok(());
                        }
                    } else {
                        let expected = domain::TransactionPlacement::new(
                            e.core.store().identity().namespace().clone(),
                            e.core.store().identity().fingerprint(),
                        );
                        if domain::ReplicatedProposal::decode(&original.data)
                            .and_then(|proposal| proposal.check_placement(&expected))
                            .is_err()
                        {
                            original
                                .finish(Err(super::application::ApplicationError::InvalidProposal));
                            return Ok(());
                        }
                    }
                    #[cfg(any(test, feature = "protected-peer-fixture"))]
                    if !e
                        .application
                        .admits_original(e.core.store().identity().namespace(), &original.data)?
                    {
                        original.finish(Err(super::application::ApplicationError::InvalidProposal));
                        return Ok(());
                    }
                    let before = e.core.raft.raft_log.last_index();
                    match e
                        .core
                        .propose(original.context.clone(), original.data.clone())
                    {
                        Ok(()) => {}
                        Err(raft::Error::ProposalDropped) => {
                            original.finish(Err(super::application::ApplicationError::Busy));
                            return Ok(());
                        }
                        Err(error) => return Err(error.into()),
                    }
                    let index = e.core.raft.raft_log.last_index();
                    if index != before + 1 {
                        return Err(DriverError::Bound("application proposal index"));
                    }
                    e.application.track(original.clone(), index)?;
                    e.persist_ready()
                });
                if result.is_err() {
                    original.finish(Err(super::application::ApplicationError::Unknown));
                }
            }
            Operation::Propose {
                data,
                context,
                term,
                reply,
            } => {
                let result = self
                    .guarded(|engine| {
                        if engine.core.raft.state != StateRole::Leader
                            || engine.core.raft.term != term
                        {
                            return Ok(Err(AdmissionError::NotLeader));
                        }
                        if engine.application.requires_primary_clock() {
                            return Ok(Err(AdmissionError::InvalidProposal));
                        }
                        let before = engine.core.raft.raft_log.last_index();
                        match engine.core.propose(context, data) {
                            Ok(()) => {}
                            Err(raft::Error::ProposalDropped) => {
                                return Ok(Err(AdmissionError::Declined));
                            }
                            Err(e) => return Err(e.into()),
                        }
                        let index = engine.core.raft.raft_log.last_index();
                        if index != before + 1 {
                            return Ok(Err(AdmissionError::Declined));
                        }
                        engine.persist_ready()?;
                        Ok(Ok(ProposalAdmission {
                            term,
                            raft_index: index,
                        }))
                    })
                    .and_then(|v| v);
                let _ = reply.send(result);
            }
            Operation::Peer(message, reply) => {
                let result = self.guarded(|engine| {
                    engine.status.peer_events = engine.status.peer_events.saturating_add(1);
                    engine.status.last_peer_from = message.from;
                    engine.status.last_peer_term = message.term;
                    engine.status.last_peer_index = message.index;
                    engine.status.last_peer_kind = message.msg_type.value();
                    #[cfg(feature = "consensus-publication-observation")]
                    let response = (message.get_msg_type() == raft::eraftpb::MessageType::MsgAppendResponse
                        && !message.reject
                        && engine.core.raft.state == StateRole::Leader
                        && message.term == engine.core.raft.term)
                        .then(|| (message.from, message.term, message.index,
                            engine.core.raft.raft_log.committed));
                    engine.core.step(message)?;
                    #[cfg(feature = "consensus-publication-observation")]
                    if let Some((peer, term, index, before)) = response {
                        let raft = &engine.core.raft;
                        let committed = raft.raft_log.committed;
                        if before < index && index == committed
                            && raft.state == StateRole::Leader && raft.term == term
                            && raft.prs().get(peer).is_some_and(|progress| progress.matched == index)
                            && super::publication_observation::record()
                        {
                            tracing::debug!(target: "switchyard_publication", event = "response_committed",
                                voter = raft.id, peer, term, index, previous_commit = before);
                        }
                    }
                    // All later local admissions see the actual core's new role
                    // and term; no cached leader capability survives this step.
                    engine.persist_ready()
                });
                let _ = reply.send(result);
            }
            Operation::Campaign(reply) => {
                let result = self.guarded(|e| {
                    e.core.campaign()?;
                    e.persist_ready()
                });
                let _ = reply.send(result);
            }
            Operation::Tick(reply) => {
                let result = self.tick();
                let _ = reply.send(result);
            }
        }
    }
    pub fn tick(&mut self) -> Result<(), AdmissionError> {
        self.guarded(|e| {
            e.status.ticks = e.status.ticks.saturating_add(1);
            e.core.tick();
            e.persist_ready()
        })
    }
    pub fn unreachable(&mut self, peer: u64) {
        let _ = self.guarded(|e| {
            e.core.report_unreachable(peer);
            e.persist_ready()
        });
    }
    pub fn persist_ready(&mut self) -> Result<(), DriverError> {
        if self.ready.is_some() || self.light.is_some() {
            return Err(DriverError::Bound("previous Ready retained"));
        }
        while self.core.has_ready() {
            self.ready = Some(self.core.ready());
            let ready = self.ready.as_ref().expect("original Ready");
            if !ready.snapshot().is_empty() {
                return Err(DriverError::Bound("snapshot unsupported"));
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            self.application
                .check_entries(self.core.store().identity().namespace(), ready.entries())?;
            // Even leader messages permitted before fsync are held here. The
            // store performs its real atomic SyncAll, irrespective of must_sync.
            self.core.mut_store().persist(ready.entries(), ready.hs())?;
            #[cfg(feature = "consensus-publication-observation")]
            if tracing::enabled!(target: "switchyard_publication", tracing::Level::DEBUG) {
                let ready = self.ready.as_ref().expect("persisted Ready");
                for entry in ready.entries().iter().filter(|entry| {
                    entry.index > self.status.observed_last && !entry.data.is_empty()
                }) {
                    if super::publication_observation::record() {
                        tracing::debug!(target: "switchyard_publication", event = "persisted_append",
                            voter = self.core.raft.id, term = entry.term, index = entry.index);
                    }
                }
            }
            self.status.ready_persisted = self.status.ready_persisted.saturating_add(1);
            let ready = self.ready.as_mut().expect("persisted Ready");
            let read_states = ready.take_read_states();
            let mut messages = ready.take_messages();
            messages.extend(ready.take_persisted_messages());
            self.stage(messages)?;
            // NEVER convenience advance(), async advance or fictional apply.
            self.light = Some(
                self.core
                    .advance_append(self.ready.take().expect("persisted original")),
            );
            self.status.advanced = self.status.advanced.saturating_add(1);
            if let Some(commit) = self.light.as_ref().expect("LightReady").commit_index() {
                let mut hs = self.core.store().hard_state()?.clone();
                hs.commit = commit;
                self.core.mut_store().persist(&[], Some(&hs))?;
                self.status.light_commits_persisted =
                    self.status.light_commits_persisted.saturating_add(1);
            }
            let messages = self
                .light
                .as_mut()
                .expect("persisted LightReady")
                .take_messages();
            self.stage(messages)?;
            self.light = None;
            #[cfg(feature = "consensus-driver-testkit")]
            // Process fixtures count caller barriers, not periodic observations.
            let confirmed = read_states
                .iter()
                .filter(|s| s.request_ctx.len() == 16)
                .count() as u64;
            self.primary
                .observe(read_states, self.core.store().hard_state()?.commit)?;
            #[cfg(feature = "consensus-driver-testkit")]
            {
                self.status.read_indexes_confirmed =
                    self.status.read_indexes_confirmed.saturating_add(confirmed);
            }
            self.observe()?;
        }
        self.application.fence(
            self.core.raft.term,
            self.core.raft.state == StateRole::Leader,
        );
        self.primary.fence(
            self.core.raft.term,
            self.core.raft.state == StateRole::Leader,
        );
        self.observe()
    }
    pub fn primary_read_limit(&self) -> usize {
        self.options.max_events
    }
    pub fn primary_work(&self) -> bool {
        self.primary
            .ready(self.core.raft.raft_log.applied, self.status.observed_commit)
    }
    pub fn application_work(&self) -> bool {
        !self.status.retired && self.application.work(self.status.observed_commit)
    }
    pub fn application_turn(&mut self) {
        let _ = self.guarded(|e| {
            if e.ready.is_some() || e.light.is_some() || e.core.has_ready() {
                return Err(DriverError::Bound("application before complete Ready pass"));
            }
            if let Some(proof) = e.application.turn(
                e.core.store(),
                e.core.raft.term,
                e.core.raft.state == StateRole::Leader,
            )? {
                if proof.raft > e.core.store().hard_state()?.commit
                    || proof.raft < e.core.raft.raft_log.applied
                {
                    return Err(DriverError::Bound(
                        "actual-applied proof outside durable prefix",
                    ));
                }
                e.core.advance_apply_to(proof.raft);
                e.application.publish(
                    proof,
                    e.core.raft.term,
                    e.core.raft.state == StateRole::Leader,
                );
            }
            e.observe()
        });
    }
    fn stage(&mut self, messages: Vec<Message>) -> Result<(), DriverError> {
        for message in messages {
            // Public codec performs the frozen transport's full validation.
            // Its one bounded temporary frame is dropped before retaining the
            // message; no extra store/frame hook or custom codec is required.
            self.codec.encode(&message)?;
            let size = message.compute_size() as usize + 128;
            if self.outbox.len() >= self.options.max_outbound
                || self.outbox_bytes + size > self.options.max_outbound_bytes
            {
                return Err(DriverError::Bound("Ready outbox"));
            }
            #[cfg(feature = "consensus-publication-observation")]
            if message.get_msg_type() == raft::eraftpb::MessageType::MsgAppendResponse
                && !message.reject
                && super::publication_observation::record()
            {
                tracing::debug!(target: "switchyard_publication", event = "response_staged",
                    voter = message.from, peer = message.to, term = message.term, index = message.index);
            }
            #[cfg(all(
                feature = "consensus-driver-testkit",
                target_os = "linux",
                debug_assertions
            ))]
            if tracing::enabled!(target: "switchyard_native_persistence", tracing::Level::DEBUG)
                && message.get_msg_type() == raft::eraftpb::MessageType::MsgAppend
            {
                for entry in message.get_entries() {
                    tracing::debug!(target: "switchyard_native_persistence", event = "append_staged",
                        voter = message.from, peer = message.to, term = entry.term, index = entry.index);
                }
            }
            self.outbox_bytes += size;
            self.outbox.push_back(message);
        }
        Ok(())
    }
    #[cfg(feature = "consensus-driver-testkit")]
    pub fn stage_for_test(&mut self, message: Message) -> Result<(), DriverError> {
        self.stage(vec![message])
    }
    pub fn pop(&mut self) -> Option<Message> {
        let message = self.outbox.pop_front()?;
        self.outbox_bytes -= message.compute_size() as usize + 128;
        Some(message)
    }
}
