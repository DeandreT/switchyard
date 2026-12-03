//! Explicit standalone owner for a single finite topic. The ordinary local
//! and replicated owners never receive this ledger or its backend.

use admin_api::atom::topic::FiniteTopicBackend;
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
    /// and queue transactions are not selected here.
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

    fn write_finite_topic(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        request: FiniteTopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        self.require_scope(namespace).map_err(admin_error)?;
        let actual_limit = self.ledger.max_size_bytes().map(|limit| limit.get());
        if path != self.ledger.topic_path() {
            return Err(ServiceError::NotFound {
                target: EntityTarget::Entity(path.clone()),
            });
        }
        if Some(request.max_size_bytes) != actual_limit {
            return Err(ServiceError::Unsupported(UnsupportedFeature::Capacity));
        }
        let (config, command, expected) = match request.write {
            TopicWrite::Create(config) => (
                config,
                CommandKind::CreateTopic { config },
                CommandOutcome::TopicCreated,
            ),
            TopicWrite::Update {
                update,
                requires_duplicate_detection,
                duplicate_detection_history_millis,
            } => {
                let Some(AdminCatalogEntry::FiniteTopic { topic, .. }) =
                    self.ledger.admin_topic().map_err(ledger_admin_error)?
                else {
                    return Err(ServiceError::NotFound {
                        target: EntityTarget::Entity(path.clone()),
                    });
                };
                if topic.config.requires_duplicate_detection != requires_duplicate_detection
                    || duplicate_detection_history_millis.is_some_and(|window| {
                        window != topic.config.duplicate_detection_history_millis
                    })
                {
                    return Err(ServiceError::Unsupported(
                        UnsupportedFeature::DefinitionProfile,
                    ));
                }
                let config = update
                    .apply(topic.config)
                    .map_err(|error| admin_error(BrokerError::from(error).into()))?;
                (
                    config,
                    CommandKind::UpdateTopic { update },
                    CommandOutcome::TopicUpdated,
                )
            }
        };
        if !FiniteTopicWrite::supports_reply(config, request.max_size_bytes) {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        let actual = self.apply(namespace, path, command).map_err(admin_error)?;
        if actual != expected {
            return Err(ServiceError::UnexpectedOutcome {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        Ok(config)
    }

    fn admin_get(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        self.require_scope(namespace).map_err(admin_error)?;
        match target {
            EntityTarget::Entity(path) if &path == self.ledger.topic_path() => {
                self.ledger.admin_topic().map_err(ledger_admin_error)
            }
            EntityTarget::Entity(_) => Ok(None),
            EntityTarget::Subscription { .. } => Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            )),
        }
    }

    fn admin_list(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        self.require_scope(namespace).map_err(admin_error)?;
        if kind != AdminCatalogKind::Topics {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        self.ledger
            .admin_catalog_page(kind, after, limit)
            .map_err(ledger_admin_error)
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

impl FiniteTopicBackend for BrokerHandle {
    async fn write_finite_topic(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: FiniteTopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::FiniteTopicWrite {
            namespace,
            path,
            write,
            reply,
        })
        .await
        .map_err(|_| ServiceError::Backend(SubmitError::BrokerStopped))?;
        result
            .recv_async()
            .await
            .map_err(|_| admin_error(ProposeError::LocalTopicOutcomeUnknown))?
    }
}

fn admin_error(error: ProposeError) -> AdminError {
    ServiceError::Backend(error.into())
}

fn ledger_admin_error(error: TopicLedgerError) -> AdminError {
    match error {
        TopicLedgerError::Catalog(error) => ServiceError::Catalog(error),
        error => admin_error(propose_error(error)),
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
