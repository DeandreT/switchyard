use super::{
    ApplicationError,
    composition::{F2View, Hub, View, Writer},
    managed_policy::{ManagedPolicyProfile, authorize_read},
    original::{ManagedAppliedOutcome, Shared},
};
use crate::{
    Journal,
    consensus::{ConsensusStore, EntryKind, entry_kind},
};
use auth::policy_admin::SealedActor;
use domain::{
    BrokerError, IndexedApplyOutcome, ManagedApplyOutcome, ManagedProposal, ManagedProposalKind,
    NamespaceName, ReplicatedProposal, StateMachine, Timestamp, TransactionPlacement,
};
use raft::eraftpb::Entry;
use std::sync::Arc;
use storage::StateStore;

use crate::consensus::driver::primary::{PrimaryError, ReadQuery, ReadValue};

mod timer_frontiers;

enum Stage {
    Append(Entry, u64),
    Frontier(Entry, u64),
    Apply(Entry, u64),
}
/// Sealed policy: only real successful stages produce an actual-applied prefix.
pub(in crate::consensus::driver) enum Policy {
    NoApplication,
    Committed(Box<Projection>),
}

enum AppliedCompletion {
    Ordinary(Entry, u64, IndexedApplyOutcome),
    Managed(Entry, u64, ManagedAppliedOutcome),
}

pub(in crate::consensus::driver) struct AppliedPrefix {
    pub raft: u64,
    completion: Option<AppliedCompletion>,
}
#[cfg(test)]
impl AppliedPrefix {
    pub(super) fn test_outcome(self) -> Option<IndexedApplyOutcome> {
        match self.completion {
            Some(AppliedCompletion::Ordinary(_, _, outcome)) => Some(outcome),
            Some(AppliedCompletion::Managed(_, _, ManagedAppliedOutcome::Command(outcome))) => {
                Some(outcome)
            }
            _ => None,
        }
    }
}
pub(in crate::consensus::driver) struct Projection {
    pub(super) hub: Hub,
    pub(super) shared: Arc<Shared>,
    pub(super) journal: Journal<View>,
    pub(super) writer: Writer,
    stage: Option<Stage>,
    pub(super) a: u64,
    pub(super) r: u64,
    placement: TransactionPlacement,
    max_applied_time: Timestamp,
    managed: Option<ManagedPolicyProfile>,
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(super) protected_entity: Option<domain::EntityPath>,
}
impl Projection {
    pub(super) fn new(
        validated: super::validation::Validated,
        shared: Arc<Shared>,
    ) -> Result<(ConsensusStore<F2View>, Self), ApplicationError> {
        Self::new_core(validated, shared, None)
    }

    pub(super) fn new_managed(
        validated: super::validation::Validated,
        shared: Arc<Shared>,
        profile: ManagedPolicyProfile,
    ) -> Result<(ConsensusStore<F2View>, Self), ApplicationError> {
        Self::new_core(validated, shared, Some(profile))
    }

    fn new_core(
        validated: super::validation::Validated,
        shared: Arc<Shared>,
        managed: Option<ManagedPolicyProfile>,
    ) -> Result<(ConsensusStore<F2View>, Self), ApplicationError> {
        let (store, hub, r, max_applied_time) = validated.consume();
        let placement = TransactionPlacement::new(
            store.identity().namespace().clone(),
            store.identity().fingerprint(),
        );
        let journal = Journal::open(hub.journal())?;
        let (writer, a) = hub.writer()?;
        let projection = Self {
            hub,
            shared,
            journal,
            writer,
            stage: None,
            a,
            r,
            placement,
            max_applied_time,
            managed,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            protected_entity: None,
        };
        projection.publish(store.hard_state()?.commit)?;
        Ok((store, projection))
    }
    pub fn actual(&self) -> u64 {
        self.r
    }
    pub fn turn<B: storage::ConsensusBackend>(
        &mut self,
        store: &ConsensusStore<B>,
        term: u64,
        leader: bool,
    ) -> Result<Option<AppliedPrefix>, ApplicationError> {
        self.shared.fence(term, leader);
        let commit = store.hard_state()?.commit;
        match self.stage.as_ref() {
            None if self.r < commit => {
                let entry = store
                    .read_entries(self.r + 1, 1)?
                    .pop()
                    .ok_or(ApplicationError::Corrupt("missing committed original"))?;
                match entry_kind(&entry) {
                    EntryKind::Blank => {
                        self.r = entry.index;
                        self.publish(commit)?;
                        return Ok(Some(AppliedPrefix {
                            raft: self.r,
                            completion: None,
                        }));
                    }
                    EntryKind::Proposal => self.stage = Some(Stage::Append(entry, self.a + 1)),
                    EntryKind::Configuration => {
                        return Err(ApplicationError::Corrupt(
                            "configuration cannot become application",
                        ));
                    }
                }
            }
            None => {}
            Some(Stage::Append(entry, n)) => {
                if self.journal.last_appended_index()? >= *n {
                    let key = crate::journal::entry_key(*n);
                    let raw = self
                        .hub
                        .readonly()
                        .get(&key)?
                        .ok_or(ApplicationError::Corrupt("missing projected entry"))?;
                    if crate::journal::decode_entry(&key, &raw)?.payload() != entry.data.as_ref() {
                        return Err(ApplicationError::Corrupt("conflicting exact projection"));
                    }
                } else {
                    self.journal.append(*n, &entry.data)?;
                }
                self.stage = Some(Stage::Frontier(entry.clone(), *n));
            }
            Some(Stage::Frontier(entry, n)) => {
                if self.journal.committed_index()? < *n {
                    self.journal.commit(*n)?;
                }
                self.stage = Some(Stage::Apply(entry.clone(), *n));
            }
            Some(Stage::Apply(entry, n)) => {
                if let Some(profile) = self.managed.clone() {
                    let proposal = ManagedProposal::decode(&entry.data)?;
                    let is_policy_mutation =
                        matches!(proposal.kind(), ManagedProposalKind::PolicyMutation { .. });
                    let applied = self.writer.apply_managed(*n, &proposal, &profile)?;
                    let managed_outcome = match applied {
                        ManagedApplyOutcome::AlreadyApplied => {
                            return Err(ApplicationError::Corrupt(
                                "next original was already applied",
                            ));
                        }
                        ManagedApplyOutcome::Command(outcome) => {
                            ManagedAppliedOutcome::Command(*outcome)
                        }
                        ManagedApplyOutcome::PolicyApplied((receipt, record)) => {
                            profile.observe_committed(record);
                            ManagedAppliedOutcome::PolicyApplied(receipt)
                        }
                        ManagedApplyOutcome::PolicyRefused(error) => {
                            if is_policy_mutation {
                                ManagedAppliedOutcome::PolicyMutationRefused(error)
                            } else {
                                ManagedAppliedOutcome::AuthorizedCommandRefused(error)
                            }
                        }
                    };
                    self.a = *n;
                    self.r = entry.index;
                    self.max_applied_time = self.max_applied_time.max(proposal.issued_at());
                    let proof = AppliedPrefix {
                        raft: self.r,
                        completion: Some(AppliedCompletion::Managed(
                            entry.clone(),
                            *n,
                            managed_outcome,
                        )),
                    };
                    self.stage = None;
                    self.publish(commit)?;
                    return Ok(Some(proof));
                }
                let proposal = ReplicatedProposal::decode(&entry.data)?;
                let (outcome, issued_at) = match &proposal {
                    ReplicatedProposal::Lease(p) => {
                        (self.writer.apply_lease(*n, p)?, p.issued_at())
                    }
                    ReplicatedProposal::Command(command) => {
                        (self.writer.apply(*n, command)?, command.command().issued_at)
                    }
                    ReplicatedProposal::Transaction(transaction) => (
                        self.writer
                            .apply_transaction(*n, transaction, &self.placement)?,
                        transaction.issued_at(),
                    ),
                    ReplicatedProposal::ForwardingOutbox(outbox) => (
                        self.writer
                            .apply_forwarding_outbox(*n, outbox, &self.placement)?,
                        outbox.issued_at(),
                    ),
                    ReplicatedProposal::ForwardingDelivery(delivery) => (
                        self.writer
                            .apply_forwarding_delivery(*n, delivery, &self.placement)?,
                        delivery.issued_at(),
                    ),
                };
                if matches!(outcome, IndexedApplyOutcome::AlreadyApplied) {
                    return Err(ApplicationError::Corrupt(
                        "next original was already applied",
                    ));
                }
                #[cfg(feature = "consensus-publication-observation")]
                if term == entry.term && super::super::publication_observation::record() {
                    tracing::debug!(target: "switchyard_publication", event = "indexed_apply",
                        voter = store.local_id(), term = entry.term, index = entry.index, ordinal = *n,
                        queue_created = matches!(&outcome, IndexedApplyOutcome::Applied(domain::CommandOutcome::QueueCreated)));
                }
                self.a = *n;
                self.r = entry.index;
                self.max_applied_time = self.max_applied_time.max(issued_at);
                // Same serialized owner, no core mutation/yield between the
                // actual atomic result and its term-fenced publication.
                let proof = AppliedPrefix {
                    raft: self.r,
                    completion: Some(AppliedCompletion::Ordinary(entry.clone(), *n, outcome)),
                };
                self.stage = None;
                self.publish(commit)?;
                return Ok(Some(proof));
            }
        }
        self.publish(commit)?;
        Ok(None)
    }
    pub fn work(&self, commit: u64) -> bool {
        self.stage.is_some() || self.r < commit
    }
    fn publish(&self, commit: u64) -> Result<(), ApplicationError> {
        let mut s = self.shared.status.lock().expect("application status");
        s.applied_ordinal = self.a;
        s.applied_raft = self.r;
        s.committed_raft = commit;
        s.projected = self.journal.last_appended_index()?;
        s.projected_commit = self.journal.committed_index()?;
        Ok(())
    }
    pub(super) fn recover(
        &mut self,
        store: &ConsensusStore<F2View>,
    ) -> Result<(), ApplicationError> {
        while self.work(store.hard_state()?.commit) {
            self.turn(store, 0, false)?;
        }
        Ok(())
    }
    pub fn retire(&self) {
        self.hub.poison();
        self.shared.retire();
        let mut s = self.shared.status.lock().expect("application status");
        s.retired = true;
        s.uncertain = self.hub.uncertain();
    }
}
impl Policy {
    /// Raw application submissions carry caller-supplied time. Only primary
    /// admission can stamp an original for a leased namespace.
    pub fn requires_primary_clock(&self) -> bool {
        let Self::Committed(p) = self else {
            return false;
        };
        match &p.writer {
            Writer::Ordinary(writer) => writer.requires_primary_clock(),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Writer::Protected(_) => false,
        }
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub fn admits_original(
        &self,
        namespace: &NamespaceName,
        data: &[u8],
    ) -> Result<bool, ApplicationError> {
        use domain::{DurableProposalAuthority, index_encoding::OrdinaryQueueOriginal};

        let Self::Committed(p) = self else {
            return Ok(true);
        };
        let Some(entity) = &p.protected_entity else {
            return Ok(true);
        };
        let Ok(proposal) = super::protected::checked_original(namespace, entity, data) else {
            return Ok(false);
        };
        let DurableProposalAuthority::Bound(expected) = proposal.authority() else {
            return Ok(true);
        };
        let machine = StateMachine::new(p.hub.readonly());
        if let Some(ordinary) = OrdinaryQueueOriginal::classify(&proposal) {
            return Ok(ordinary.admits(&machine)?);
        }
        match machine.bind_entity(namespace, entity) {
            Ok(actual) => Ok(&actual == expected),
            Err(BrokerError::Storage(error)) => Err(error.into()),
            Err(_) => Ok(false),
        }
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub fn check_entries(
        &self,
        namespace: &NamespaceName,
        entries: &[Entry],
    ) -> Result<(), ApplicationError> {
        if let Self::Committed(p) = self
            && let Some(entity) = &p.protected_entity
        {
            super::protected::check_entries(namespace, entity, entries)?;
        }
        Ok(())
    }

    pub fn max_applied_time(&self) -> Timestamp {
        match self {
            Self::Committed(p) => p.max_applied_time,
            Self::NoApplication => Timestamp::UNIX_EPOCH,
        }
    }

    pub fn managed_profile(&self) -> Option<&ManagedPolicyProfile> {
        match self {
            Self::Committed(p) => p.managed.as_ref(),
            Self::NoApplication => None,
        }
    }

    pub fn namespace_policy_bytes(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Option<Vec<u8>>, ApplicationError> {
        let Self::Committed(p) = self else {
            return Err(ApplicationError::Corrupt(
                "policy read without application owner",
            ));
        };
        let machine = StateMachine::new(p.hub.readonly());
        match machine.namespace_policy_bytes(namespace) {
            Ok(bytes) => Ok(bytes),
            Err(BrokerError::Storage(error)) => Err(error.into()),
            Err(_) => Err(ApplicationError::Corrupt("namespace policy read failed")),
        }
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub fn protected_entity(&self) -> Option<&domain::EntityPath> {
        match self {
            Self::Committed(p) => p.protected_entity.as_ref(),
            Self::NoApplication => None,
        }
    }

    pub fn read(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
    ) -> Result<Result<ReadValue, PrimaryError>, ApplicationError> {
        let Self::Committed(p) = self else {
            return Err(ApplicationError::Corrupt("read without application owner"));
        };
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if let Some(queue) = &p.protected_entity
            && let Err(error) = query.check_protected(queue)
        {
            return Ok(Err(error));
        }
        let machine = StateMachine::new(p.hub.readonly());
        match query.execute(&machine, namespace, &p.placement) {
            Err(
                PrimaryError::Read(BrokerError::Storage(error))
                | PrimaryError::Catalog(domain::AdminCatalogError::Storage(error)),
            ) => Err(error.into()),
            result => Ok(result),
        }
    }

    pub fn read_managed(
        &self,
        namespace: &NamespaceName,
        query: ReadQuery,
        actor: Option<&SealedActor>,
        maintenance: bool,
        owner_time_millis: u64,
    ) -> Result<Result<ReadValue, PrimaryError>, ApplicationError> {
        let Self::Committed(p) = self else {
            return Err(ApplicationError::Corrupt("read without application owner"));
        };
        let Some(profile) = p.managed.as_ref() else {
            return Ok(Err(PrimaryError::Unavailable));
        };
        let machine = StateMachine::new(p.hub.readonly());
        let current_bytes = match machine.namespace_policy_bytes(namespace) {
            Ok(bytes) => bytes,
            Err(BrokerError::Storage(error)) => return Err(error.into()),
            Err(_) => return Err(ApplicationError::Corrupt("namespace policy read failed")),
        };
        match authorize_read(
            profile,
            &query,
            actor,
            maintenance,
            current_bytes.as_deref(),
            owner_time_millis,
        ) {
            Err(error) => return Ok(Err(PrimaryError::Policy(error))),
            Ok(Some(redacted)) => return Ok(Ok(ReadValue::NamespacePolicy(redacted))),
            Ok(None) => {}
        }
        match query.execute(&machine, namespace, &p.placement) {
            Err(
                PrimaryError::Read(BrokerError::Storage(error))
                | PrimaryError::Catalog(domain::AdminCatalogError::Storage(error)),
            ) => Err(error.into()),
            result => Ok(result),
        }
    }

    pub fn publish(&self, proof: AppliedPrefix, term: u64, leader: bool) {
        if let Self::Committed(p) = self {
            match proof.completion {
                Some(AppliedCompletion::Ordinary(entry, n, outcome)) => {
                    p.shared.complete(&entry, n, term, leader, outcome);
                }
                Some(AppliedCompletion::Managed(entry, n, outcome)) => {
                    p.shared.complete_managed(&entry, n, term, leader, outcome);
                }
                None => {}
            }
            p.shared.advance(proof.raft);
        }
    }
    pub fn track(
        &self,
        o: Arc<super::original::Original>,
        index: u64,
    ) -> Result<(), ApplicationError> {
        match self {
            Self::Committed(p) => {
                p.shared.track(o, index);
                Ok(())
            }
            Self::NoApplication => Err(ApplicationError::Corrupt(
                "application submission to F2-only driver",
            )),
        }
    }
    pub fn work(&self, commit: u64) -> bool {
        match self {
            Self::Committed(p) => p.work(commit),
            Self::NoApplication => false,
        }
    }
    pub fn turn<B: storage::ConsensusBackend>(
        &mut self,
        store: &ConsensusStore<B>,
        term: u64,
        leader: bool,
    ) -> Result<Option<AppliedPrefix>, ApplicationError> {
        match self {
            Self::Committed(p) => p.turn(store, term, leader),
            Self::NoApplication => Ok(None),
        }
    }
    pub fn stop(&self) {
        if let Self::Committed(p) = self {
            p.shared.close();
            p.shared.status.lock().expect("application status").retired = true;
        }
    }
    pub fn fence(&self, term: u64, leader: bool) {
        if let Self::Committed(p) = self {
            p.shared.fence(term, leader);
        }
    }
    pub fn retire(&self) {
        if let Self::Committed(p) = self {
            p.retire();
        }
    }
    pub fn uncertain(&self) -> bool {
        match self {
            Self::Committed(p) => p.hub.uncertain(),
            Self::NoApplication => false,
        }
    }
    pub fn actual(&self) -> u64 {
        match self {
            Self::Committed(p) => p.actual(),
            Self::NoApplication => 0,
        }
    }
}
