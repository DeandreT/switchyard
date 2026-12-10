//! Private drivers for the one Broker owner loop. No public trait injection.

use admin_api::atom::rules::rule_entry;
use domain::{BrokerError, DEFAULT_RULE_NAME, RuleFilter};

use super::admin_retirement::CleanupScan;
use super::*;

pub(super) trait OwnerAdapter: Send + 'static {
    fn native_subscription_rules(
        &mut self,
        _: native_rules::Scope,
        _: native_rules::Operation,
    ) -> Result<native_rules::Reply, native_rules::Error> {
        Err(native_rules::Error::Unsupported)
    }
    fn native_subscription_rules_with_context(
        &mut self,
        scope: native_rules::Scope,
        operation: native_rules::Operation,
        _control: &RequestControl,
    ) -> Result<native_rules::Reply, native_rules::Error> {
        self.native_subscription_rules(scope, operation)
    }

    fn write_finite_topic(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: FiniteTopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        Err(ServiceError::Unsupported(UnsupportedFeature::Capacity))
    }
    fn write_finite_topic_with_context(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        write: FiniteTopicWrite,
        _control: &RequestControl,
    ) -> Result<TopicConfig, AdminError> {
        self.write_finite_topic(namespace, path, write)
    }

    fn allows_native_admin_create(&self) -> bool {
        true
    }

    fn atom_queue_write(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: QueueWrite,
    ) -> Result<QueueConfig, AdminError> {
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }
    fn atom_queue_write_with_context(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        write: QueueWrite,
        _control: &RequestControl,
    ) -> Result<QueueConfig, AdminError> {
        self.atom_queue_write(namespace, path, write)
    }

    fn atom_topic_write(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: TopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }
    fn atom_topic_write_with_context(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        write: TopicWrite,
        _control: &RequestControl,
    ) -> Result<TopicConfig, AdminError> {
        self.atom_topic_write(namespace, path, write)
    }

    fn atom_subscription_write(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: SubscriptionName,
        _: SubscriptionWrite,
    ) -> Result<SubscriptionConfig, AdminError> {
        Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))
    }
    fn atom_subscription_write_with_context(
        &mut self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
        _control: &RequestControl,
    ) -> Result<SubscriptionConfig, AdminError> {
        self.atom_subscription_write(namespace, topic, name, write)
    }

    fn atom_rule_read(
        &self,
        _: &NamespaceName,
        _: &EntityPath,
        _: &SubscriptionName,
        _: RuleQuery,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        Err(Refusal::Unsupported)
    }
    fn atom_rule_read_with_context(
        &self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        subscription: &SubscriptionName,
        query: RuleQuery,
        _control: &RequestControl,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        self.atom_rule_read(namespace, topic, subscription, query)
    }

    fn atom_rule_write(
        &mut self,
        _: &NamespaceName,
        _: &EntityPath,
        _: &SubscriptionName,
        _: RuleMutation,
    ) -> Result<Vec<u8>, Refusal> {
        Err(Refusal::Unsupported)
    }
    fn atom_rule_write_with_context(
        &mut self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        subscription: &SubscriptionName,
        mutation: RuleMutation,
        _control: &RequestControl,
    ) -> Result<Vec<u8>, Refusal> {
        self.atom_rule_write(namespace, topic, subscription, mutation)
    }

    fn supports_queue_transactions(&self) -> bool {
        false
    }
    fn validate_queue_transaction_binding(
        &self,
        _binding: &EntityBinding,
    ) -> Result<(), protocol_amqp::BrokerRejection> {
        Err(protocol_amqp::BrokerRejection::InvalidRequest(
            "queue transactions are unsupported".into(),
        ))
    }
    fn propose_queue_transaction(
        &mut self,
        _transaction: QueueTransaction,
    ) -> Result<Vec<CommandOutcome>, protocol_amqp::BrokerRejection> {
        Err(protocol_amqp::BrokerRejection::InvalidRequest(
            "queue transactions are unsupported".into(),
        ))
    }

    fn default_request_timeout(&self) -> Option<Duration> {
        None
    }

    fn admin_get(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError>;
    fn admin_get_with_context(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
        _control: &RequestControl,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        self.admin_get(namespace, target)
    }
    fn admin_list(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError>;
    fn admin_list_with_context(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
        _control: &RequestControl,
    ) -> Result<AdminCatalogPage, AdminError> {
        self.admin_list(namespace, kind, after, limit)
    }
    fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, ProposeError>;
    fn bind_entity_with_context(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        _control: &RequestControl,
    ) -> Result<EntityBinding, ProposeError> {
        self.bind_entity(namespace, target)
    }
    fn ready_sequences(
        &self,
        _namespace: &NamespaceName,
        _target: &EntityPath,
        _limit: usize,
    ) -> Result<Vec<SequenceNumber>, ProposeError> {
        Err(PrimaryError::InvalidRead.into())
    }
    fn ready_sequences_with_context(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        limit: usize,
        _control: &RequestControl,
    ) -> Result<Vec<SequenceNumber>, ProposeError> {
        self.ready_sequences(namespace, target, limit)
    }
    fn propose(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError>;
    fn propose_with_context(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
        _control: &RequestControl,
    ) -> Result<CommandOutcome, ProposeError> {
        self.propose(namespace, target, kind)
    }
    fn propose_bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError>;
    fn propose_bound_with_context(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
        _control: &RequestControl,
    ) -> Result<CommandOutcome, ProposeError> {
        self.propose_bound(binding, kind)
    }
    fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError>;
    fn queues_after_with_context(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        _control: &RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.queues_after(after, limit)
    }
    fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError>;
    fn topics_after_with_context(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
        _control: &RequestControl,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.topics_after(after, limit)
    }
    fn last_applied_time(&self) -> Result<Timestamp, ProposeError>;
    fn last_applied_time_with_context(
        &self,
        _control: &RequestControl,
    ) -> Result<Timestamp, ProposeError> {
        self.last_applied_time()
    }
    fn admin_retire(
        &mut self,
        _binding: EntityBinding,
    ) -> Result<RetirementStart, RetirementError> {
        Err(RetirementError::Unsupported)
    }
    fn admin_retire_with_context(
        &mut self,
        binding: EntityBinding,
        _control: &RequestControl,
    ) -> Result<RetirementStart, RetirementError> {
        self.admin_retire(binding)
    }
    fn admin_retirement_status(
        &self,
        _receipt: RetirementReceipt,
    ) -> Result<RetirementStatus, RetirementError> {
        Err(RetirementError::Unsupported)
    }
    fn admin_retirement_status_with_context(
        &self,
        receipt: RetirementReceipt,
        _control: &RequestControl,
    ) -> Result<RetirementStatus, RetirementError> {
        self.admin_retirement_status(receipt)
    }
    fn cleanup_retirement_page(
        &mut self,
        _namespace: &NamespaceName,
        _scan: &mut CleanupScan,
    ) -> Result<bool, RetirementError> {
        Err(RetirementError::Unsupported)
    }
}

pub(super) struct LocalAdapter<S, C>(pub(super) LocalProposer<S, C>);

impl<S: StateStore, C: Clock> OwnerAdapter for LocalAdapter<S, C> {
    fn native_subscription_rules(
        &mut self,
        scope: native_rules::Scope,
        operation: native_rules::Operation,
    ) -> Result<native_rules::Reply, native_rules::Error> {
        super::subscription_rules::execute(&self.0, scope, operation)
    }

    fn atom_queue_write(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        write: QueueWrite,
    ) -> Result<QueueConfig, AdminError> {
        let (config, kind, expected) = match write {
            QueueWrite::Create(config) => (
                config,
                CommandKind::CreateQueue { config },
                CommandOutcome::QueueCreated,
            ),
            QueueWrite::Update(update) => {
                let existing = self
                    .0
                    .machine()
                    .admin_queue(namespace, path)
                    .map_err(ServiceError::Catalog)?
                    .ok_or_else(|| ServiceError::NotFound {
                        target: EntityTarget::Entity(path.clone()),
                    })?;
                let config = update.apply(existing.config).map_err(|error| {
                    ServiceError::Backend(
                        ProposeError::from(domain::BrokerError::from(error)).into(),
                    )
                })?;
                (
                    config,
                    CommandKind::UpdateQueue { update },
                    CommandOutcome::QueueUpdated,
                )
            }
        };
        if !QueueWrite::supports_reply(config) {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        let actual = self
            .0
            .propose(namespace, path, kind)
            .map_err(|error| crate::admin::lifecycle_error(error.into()))?;
        if actual != expected {
            return Err(ServiceError::UnexpectedOutcome {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        Ok(config)
    }

    fn atom_topic_write(
        &mut self,
        namespace: &NamespaceName,
        path: &EntityPath,
        write: TopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        let (config, kind, expected) = match write {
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
                let current = self
                    .0
                    .machine()
                    .admin_topic(namespace, path)
                    .map_err(ServiceError::Catalog)?
                    .ok_or_else(|| ServiceError::NotFound {
                        target: EntityTarget::Entity(path.clone()),
                    })?
                    .config;
                if current.requires_duplicate_detection != requires_duplicate_detection {
                    return Err(ServiceError::Unsupported(
                        UnsupportedFeature::DuplicateDetection,
                    ));
                }
                if duplicate_detection_history_millis
                    .is_some_and(|millis| millis != current.duplicate_detection_history_millis)
                {
                    return Err(ServiceError::Unsupported(
                        UnsupportedFeature::DuplicateHistory,
                    ));
                }
                let config = update.apply(current).map_err(|error| {
                    ServiceError::Backend(ProposeError::from(BrokerError::from(error)).into())
                })?;
                (
                    config,
                    CommandKind::UpdateTopic { update },
                    CommandOutcome::TopicUpdated,
                )
            }
        };
        if !TopicWrite::supports_reply(config) {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        let actual = self
            .0
            .propose(namespace, path, kind)
            .map_err(|error| crate::admin::lifecycle_error(error.into()))?;
        if actual != expected {
            return Err(ServiceError::UnexpectedOutcome {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        Ok(config)
    }

    fn atom_subscription_write(
        &mut self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
    ) -> Result<SubscriptionConfig, AdminError> {
        let (config, kind, expected, initial_sql) = match write {
            SubscriptionWrite::Create {
                config,
                initial_sql,
            } => {
                let entity = topic
                    .subscription(&name)
                    .map_err(ServiceError::Identifier)?;
                (
                    config,
                    CommandKind::CreateSubscription { name, config },
                    CommandOutcome::SubscriptionCreated { entity },
                    initial_sql,
                )
            }
            SubscriptionWrite::Update {
                update,
                requires_session,
            } => {
                let existing = self
                    .0
                    .machine()
                    .admin_subscription(namespace, topic, &name)
                    .map_err(ServiceError::Catalog)?
                    .ok_or_else(|| {
                        let missing = BrokerError::SubscriptionNotFound;
                        ServiceError::Backend(ProposeError::from(missing).into())
                    })?;
                if requires_session != existing.config.requires_session {
                    return Err(ServiceError::Unsupported(UnsupportedFeature::Sessions));
                }
                let config = update.apply(existing.config).map_err(|error| {
                    ServiceError::Backend(ProposeError::from(BrokerError::from(error)).into())
                })?;
                (
                    config,
                    CommandKind::UpdateSubscription { name, update },
                    CommandOutcome::SubscriptionUpdated,
                    None,
                )
            }
        };
        if !SubscriptionWrite::supports_reply(config) {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        let actual = match (kind, initial_sql) {
            (CommandKind::CreateSubscription { name, .. }, Some(filter)) => self
                .0
                .create_subscription_with_sql(namespace, topic, &name, config, filter),
            (kind, _) => self.0.propose(namespace, topic, kind),
        }
        .map_err(|error| crate::admin::lifecycle_error(error.into()))?;
        if actual != expected {
            return Err(ServiceError::UnexpectedOutcome {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        Ok(config)
    }

    fn supports_queue_transactions(&self) -> bool {
        true
    }
    fn validate_queue_transaction_binding(
        &self,
        binding: &EntityBinding,
    ) -> Result<(), protocol_amqp::BrokerRejection> {
        self.0.validate_queue_transaction_binding(binding)
    }
    fn propose_queue_transaction(
        &mut self,
        transaction: QueueTransaction,
    ) -> Result<Vec<CommandOutcome>, protocol_amqp::BrokerRejection> {
        self.0.propose_queue_transaction(transaction)
    }

    fn atom_rule_read(
        &self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        subscription: &SubscriptionName,
        query: RuleQuery,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        let machine = self.0.machine();
        let member = machine
            .admin_subscription(namespace, topic, subscription)
            .map_err(|_| Refusal::Internal)?
            .ok_or(Refusal::NotFound)?;
        let mut rules = machine
            .admin_rule_catalog(namespace, &member.path)
            .map_err(|_| Refusal::Internal)?
            .into_iter();
        match query {
            RuleQuery::Get(name) => Ok(rules.find(|rule| rule.name == name).into_iter().collect()),
            RuleQuery::List { skip, limit } if (1..=domain::MAX_RULE_PAGE).contains(&limit) => {
                Ok(rules.skip(skip as usize).take(limit as usize).collect())
            }
            RuleQuery::List { .. } => Err(Refusal::Invalid),
        }
    }

    fn atom_rule_write(
        &mut self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        subscription: &SubscriptionName,
        mutation: RuleMutation,
    ) -> Result<Vec<u8>, Refusal> {
        let machine = self.0.machine();
        let member = machine
            .admin_subscription(namespace, topic, subscription)
            .map_err(|_| Refusal::Internal)?
            .ok_or(Refusal::NotFound)?;
        let binding = self
            .0
            .bind_entity(namespace, &member.path)
            .map_err(rule_write_refusal)?;
        match mutation {
            RuleMutation::Create {
                definition,
                reply_bytes,
            } => {
                let kind = match &definition.action {
                    Some(action) => CommandKind::CreateRuleWithAction {
                        name: definition.name.clone(),
                        filter: definition.filter.clone(),
                        action: action.clone(),
                    },
                    None => CommandKind::CreateRule {
                        name: definition.name.clone(),
                        filter: definition.filter.clone(),
                    },
                };
                let command = self
                    .0
                    .prepare_bound(&binding, kind)
                    .map_err(rule_write_refusal)?;
                // The exact timestamp is chosen before encoding, and there is
                // no writer interleaving between this preflight and commit.
                let reply = definition.reply(command.command().issued_at, reply_bytes)?;
                let outcome = machine
                    .apply_bound(&command)
                    .map_err(|error| rule_write_refusal(error.into()))?;
                if outcome != CommandOutcome::RuleCreated {
                    return Err(Refusal::Internal);
                }
                Ok(reply)
            }
            RuleMutation::UpdateDefaultSql {
                filter,
                reply_bytes,
            } => {
                let mut rule = machine
                    .admin_rule_catalog(namespace, &member.path)
                    .map_err(|_| Refusal::Internal)?
                    .into_iter()
                    .find(|rule| rule.name.as_str() == DEFAULT_RULE_NAME)
                    .ok_or(Refusal::NotFound)?;
                if rule.action.is_some() || !matches!(rule.filter, RuleFilter::Sql(_)) {
                    return Err(Refusal::Unsupported);
                }
                let issued_at = self
                    .0
                    .stamp_bound_sql(&binding, &filter)
                    .map_err(rule_write_refusal)?;
                rule.filter = RuleFilter::Sql(filter);
                let reply = rule_entry(&rule, reply_bytes)?;
                machine
                    .replace_local_default_sql_rule(&binding, &rule, issued_at)
                    .map_err(|error| rule_write_refusal(error.into()))?;
                Ok(reply)
            }
            RuleMutation::Delete(name) => {
                let outcome = self
                    .0
                    .propose_bound(&binding, CommandKind::DeleteRule { name })
                    .map_err(rule_write_refusal)?;
                if outcome != CommandOutcome::RuleDeleted {
                    return Err(Refusal::Internal);
                }
                Ok(Vec::new())
            }
        }
    }

    fn admin_get(
        &self,
        namespace: &NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        let machine = self.0.machine();
        (|| match target {
            EntityTarget::Entity(path) => {
                if let Some(queue) = machine.admin_queue(namespace, &path)? {
                    Ok(Some(AdminCatalogEntry::Queue(queue)))
                } else {
                    machine
                        .admin_topic(namespace, &path)
                        .map(|topic| topic.map(AdminCatalogEntry::Topic))
                }
            }
            EntityTarget::Subscription { topic, name, .. } => machine
                .admin_subscription(namespace, &topic, &name)
                .map(|subscription| subscription.map(AdminCatalogEntry::Subscription)),
        })()
        .map_err(ServiceError::Catalog)
    }
    fn admin_list(
        &self,
        namespace: &NamespaceName,
        kind: AdminCatalogKind,
        after: Option<&AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        self.0
            .machine()
            .admin_catalog_page(namespace, kind, after, limit)
            .map_err(ServiceError::Catalog)
    }
    fn bind_entity(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
    ) -> Result<EntityBinding, ProposeError> {
        self.0.bind_entity(namespace, target)
    }
    fn ready_sequences(
        &self,
        namespace: &NamespaceName,
        target: &EntityPath,
        limit: usize,
    ) -> Result<Vec<SequenceNumber>, ProposeError> {
        if !(1..=MAX_READY_SEQUENCES).contains(&limit) {
            return Err(PrimaryError::InvalidRead.into());
        }
        self.0
            .machine()
            .ready_sequences(namespace, target, limit)
            .map_err(Into::into)
    }
    fn propose(
        &mut self,
        namespace: &NamespaceName,
        target: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        require_ordinary_command(&kind)?;
        self.0.propose(namespace, target, kind)
    }
    fn propose_bound(
        &mut self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        require_ordinary_command(&kind)?;
        self.0.propose_bound(binding, kind)
    }
    fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.0
            .machine()
            .queues_after(after, limit)
            .map_err(Into::into)
    }
    fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, ProposeError> {
        self.0
            .machine()
            .topics_after(after, limit)
            .map_err(Into::into)
    }
    fn last_applied_time(&self) -> Result<Timestamp, ProposeError> {
        self.0.machine().last_applied_time().map_err(Into::into)
    }

    fn admin_retire(&mut self, binding: EntityBinding) -> Result<RetirementStart, RetirementError> {
        admin_retirement::begin(&self.0, binding)
    }

    fn admin_retirement_status(
        &self,
        receipt: RetirementReceipt,
    ) -> Result<RetirementStatus, RetirementError> {
        admin_retirement::status(&self.0, receipt)
    }

    fn cleanup_retirement_page(
        &mut self,
        namespace: &NamespaceName,
        scan: &mut CleanupScan,
    ) -> Result<bool, RetirementError> {
        admin_retirement::page(&self.0, namespace, scan)
    }
}

fn rule_write_refusal(error: ProposeError) -> Refusal {
    match error {
        ProposeError::Broker(BrokerError::RuleAlreadyExists { .. }) => Refusal::AlreadyExists,
        ProposeError::Broker(
            BrokerError::RuleNotFound { .. }
            | BrokerError::SubscriptionNotFound
            | BrokerError::StaleEntityBinding
            | BrokerError::EntityNotFound,
        ) => Refusal::NotFound,
        ProposeError::Broker(
            BrokerError::RuleConfig(_)
            | BrokerError::RuleLimitExceeded { .. }
            | BrokerError::SqlRuleLimitExceeded { .. },
        ) => Refusal::Invalid,
        ProposeError::Broker(BrokerError::CapacityStateUnsupported) => Refusal::Unsupported,
        ProposeError::Primary(PrimaryError::Unavailable) => Refusal::Retiring,
        ProposeError::Primary(PrimaryError::WrongNamespace) => Refusal::Forbidden,
        ProposeError::Primary(
            PrimaryError::InvalidCommand(_)
            | PrimaryError::InvalidRead
            | PrimaryError::UnstagedReceiveDelete,
        ) => Refusal::Invalid,
        ProposeError::Primary(PrimaryError::Read(error)) => rule_write_refusal(error.into()),
        _ => Refusal::Internal,
    }
}

pub(super) fn require_ordinary_command(kind: &CommandKind) -> Result<(), ProposeError> {
    match kind {
        CommandKind::BeginEntityRetirement | CommandKind::ContinueEntityRetirement { .. } => {
            Err(BrokerError::InvalidEntityBinding.into())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rule_write_refusal_keeps_primary_boundaries_distinct() {
        assert_eq!(
            rule_write_refusal(PrimaryError::Unavailable.into()),
            Refusal::Retiring
        );
        assert_eq!(
            rule_write_refusal(PrimaryError::Unknown.into()),
            Refusal::Internal
        );
        assert_eq!(
            rule_write_refusal(PrimaryError::WrongNamespace.into()),
            Refusal::Forbidden
        );
        assert_eq!(
            rule_write_refusal(PrimaryError::Read(BrokerError::StaleEntityBinding).into()),
            Refusal::NotFound
        );
        assert_eq!(
            rule_write_refusal(PrimaryError::Read(BrokerError::CapacityStateUnsupported).into()),
            Refusal::Unsupported
        );
    }
}
