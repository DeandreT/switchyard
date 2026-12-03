//! Explicit standalone owner for a single finite topic. The ordinary local
//! and replicated owners never receive this ledger or its backend.

use domain::{
    BoundCommand, BrokerError, Command, RetirementCursor,
    topic_accounting::{TopicLedger, TopicLedgerError},
};

use crate::proposer::{DEFAULT_MAX_CLOCK_REGRESSION_MILLIS, stamp};

use super::{
    admin_retirement::{self, CleanupScan, RetirementOwner},
    owner_adapter::require_ordinary_command,
    *,
};

struct FiniteTopic<C> {
    ledger: TopicLedger,
    clock: C,
}

impl Broker {
    /// Selects the finite topic as this local broker's sole writer. The caller
    /// opens a fresh or validated resumed ledger; ordinary stores, consensus,
    /// queue transactions, and public definition writes are not selected here.
    pub fn spawn_finite_topic<C: Clock>(
        ledger: TopicLedger,
        clock: C,
    ) -> Result<Self, ProposeError> {
        if ledger.max_size_bytes().is_none() {
            return Err(BrokerError::CapacityStateUnsupported.into());
        }
        let cleanup = Cleanup::new(ledger.namespace().clone());
        Ok(Self::spawn_core(
            FiniteTopic { ledger, clock },
            Some(cleanup),
        ))
    }
}

impl<C: Clock> FiniteTopic<C> {
    fn require_scope(&self, namespace: &NamespaceName) -> Result<(), ProposeError> {
        if namespace != self.ledger.namespace() {
            return Err(BrokerError::EntityNotFound.into());
        }
        Ok(())
    }

    fn stamp(&self) -> Result<Timestamp, ProposeError> {
        let now = self.clock.now();
        stamp(
            now,
            self.ledger.last_applied_time().map_err(propose_error)?,
            DEFAULT_MAX_CLOCK_REGRESSION_MILLIS,
        )
    }

    fn bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        self.require_scope(binding.namespace())?;
        self.ledger
            .validate_binding(binding)
            .map_err(propose_error)?;
        let command = Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            self.stamp()?,
            kind,
        );
        self.ledger
            .apply_bound(&BoundCommand::new(binding.clone(), command))
            .map_err(propose_error)
    }

    fn apply(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        self.require_scope(namespace)?;
        let command = Command::new(namespace.clone(), target.clone(), self.stamp()?, kind);
        self.ledger.apply(&command).map_err(propose_error)
    }
}

impl<C: Clock> OwnerAdapter for FiniteTopic<C> {
    fn allows_native_admin_create(&self) -> bool {
        false
    }

    // Public definition APIs cannot represent the selected mode truthfully yet.
    fn admin_get(
        &self,
        _: &NamespaceName,
        _: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }

    fn admin_list(
        &self,
        _: &NamespaceName,
        _: AdminCatalogKind,
        _: Option<&AdminCatalogCursor>,
        _: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }

    fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, ProposeError> {
        self.require_scope(namespace)?;
        self.ledger.bind(target).map_err(propose_error)
    }

    fn propose(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        require_ordinary_command(&kind)?;
        self.apply(namespace, target, kind)
    }

    fn propose_bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        require_ordinary_command(&kind)?;
        self.bound(binding, kind)
    }

    fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.ledger
            .queues_after(after, limit)
            .map_err(propose_error)
    }

    fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.ledger
            .topics_after(after, limit)
            .map_err(propose_error)
    }

    fn last_applied_time(&self) -> Result<Timestamp, ProposeError> {
        self.ledger.last_applied_time().map_err(propose_error)
    }

    fn admin_retire(&mut self, binding: EntityBinding) -> Result<RetirementStart, RetirementError> {
        let outcome = self.bound(&binding, CommandKind::BeginEntityRetirement)?;
        admin_retirement::start_result(binding, outcome)
    }

    fn admin_retirement_status(
        &self,
        receipt: RetirementReceipt,
    ) -> Result<RetirementStatus, RetirementError> {
        if self
            .ledger
            .retirement_complete(receipt.binding())
            .map_err(propose_error)?
        {
            Ok(RetirementStatus::Complete)
        } else {
            Ok(RetirementStatus::Cleaning)
        }
    }

    fn cleanup_retirement_page(
        &mut self,
        namespace: &NamespaceName,
        scan: &mut CleanupScan,
    ) -> Result<bool, RetirementError> {
        admin_retirement::page(self, namespace, scan)
    }
}

impl<C: Clock> RetirementOwner for &mut FiniteTopic<C> {
    fn next_retirement(
        &self,
        namespace: &NamespaceName,
        after: Option<&RetirementCursor>,
    ) -> Result<Option<RetirementCursor>, ProposeError> {
        self.require_scope(namespace)?;
        self.ledger.next_retirement(after).map_err(propose_error)
    }

    fn continue_retirement(
        &mut self,
        namespace: &NamespaceName,
        owner: &EntityPath,
    ) -> Result<CommandOutcome, ProposeError> {
        self.require_scope(namespace)?;
        let generation = self
            .ledger
            .retirement_generation(owner)
            .map_err(propose_error)?
            .ok_or(BrokerError::EntityMetadataCorrupt)?;
        self.apply(
            namespace,
            owner,
            CommandKind::ContinueEntityRetirement { generation },
        )
    }
}

fn propose_error(error: TopicLedgerError) -> ProposeError {
    match error {
        TopicLedgerError::Broker(error) => error.into(),
        TopicLedgerError::QuotaExceeded {
            limit_bytes,
            required_bytes,
        } => BrokerError::RetainedCapacityExceeded {
            committed: required_bytes,
            limit: limit_bytes,
        }
        .into(),
        TopicLedgerError::Commit(error) => {
            tracing::warn!(%error, "finite topic writer stopped after a failed commit");
            ProposeError::LocalTopicOutcomeUnknown
        }
        TopicLedgerError::UnsupportedCommand => BrokerError::EntityNotFound.into(),
        TopicLedgerError::Storage(error) => BrokerError::Storage(error).into(),
        _ => BrokerError::CapacityStateCorrupt.into(),
    }
}
