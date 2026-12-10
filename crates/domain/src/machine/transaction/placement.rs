//! Immutable same-group transaction placement and retained entity authority.
//!
//! Placement is derived exclusively from a verified fixed consensus identity
//! (canonical namespace + 32-byte canonical fingerprint) and never carried as a
//! caller-supplied wire field or per-entity persisted row. This module owns
//! read-only authority scope checks and live catalog/topology validation before
//! a transaction reads `Clock` or stages writes; it adds no wire or durable
//! record formats.

use storage::StateStore;
use thiserror::Error;

use crate::{
    BrokerError, EntityBinding, EntityBindingKind, EntityPath, MAX_TOPIC_SQL_RULES, NamespaceName,
    QueueCapacity, QueueConfig, RuleFilter, SubscriptionConfig, SubscriptionName, TopicConfig,
    capacity_fence, codec, identifier::SUBSCRIPTION_PATH_SEGMENT, keys,
};

use super::super::{
    StateMachine,
    incarnations::{Kind, primary_path},
    topic_routing::ProgramCache,
};

/// Immutable same-group placement scope derived from a verified fixed
/// `ConsensusIdentity` (canonical namespace + canonical 32-byte fingerprint).
///
/// The fingerprint binds authority to the verified identity/configuration
/// (cluster, group, namespace, sorted three voters), not to peer authentication
/// or physical store continuity by itself. Fresh allocation must allocate a new
/// group identity rather than rebootstrapping an old group ID after discarding
/// its stores; only reopen of validated original replica custody preserves
/// identity.
///
/// Deliberately has no `Serialize` or `Deserialize` implementation: placement
/// is never accepted from caller metadata or persisted per entity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionPlacement {
    namespace: NamespaceName,
    fingerprint: [u8; 32],
}

impl TransactionPlacement {
    /// Creates an immutable placement token from a verified canonical namespace
    /// and its fixed consensus identity fingerprint.
    pub fn new(namespace: NamespaceName, fingerprint: [u8; 32]) -> Self {
        Self {
            namespace,
            fingerprint,
        }
    }

    pub fn namespace(&self) -> &NamespaceName {
        &self.namespace
    }

    pub fn fingerprint(&self) -> &[u8; 32] {
        &self.fingerprint
    }

    /// Verifies that `namespace` matches this placement's canonical namespace.
    pub fn check_namespace(
        &self,
        namespace: &NamespaceName,
    ) -> Result<(), TransactionPlacementError> {
        if namespace != &self.namespace {
            return Err(TransactionPlacementError::WrongNamespace);
        }
        Ok(())
    }

    /// Verifies that `other` identifies the exact same namespace and immutable
    /// placement group (distinguishing foreign namespaces from distinct groups
    /// that share a namespace name or equal local generations).
    pub fn check_same(&self, other: &Self) -> Result<(), TransactionPlacementError> {
        self.check_namespace(&other.namespace)?;
        if self.fingerprint != other.fingerprint {
            return Err(TransactionPlacementError::PlacementMismatch);
        }
        Ok(())
    }

    /// Pairs this immutable placement with an existing retained [`EntityBinding`]
    /// in the same canonical namespace.
    pub fn bind_authority(
        &self,
        binding: EntityBinding,
    ) -> Result<PlacementBoundAuthority, TransactionPlacementError> {
        PlacementBoundAuthority::new(self.clone(), binding)
    }
}

/// Typed placement-bound authority pairing an immutable [`TransactionPlacement`]
/// with the original retained [`EntityBinding`] (canonical target path, owning
/// path, kind, and live generation).
///
/// Capture is not a write lease: apply always rechecks the binding against the
/// live owner head, kind, exact profile, and (for topics and subscriptions)
/// inherited parent/member topology before reading `Clock` or staging writes.
/// Forwarding carries the original [`EntityBinding`] unchanged.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementBoundAuthority {
    placement: TransactionPlacement,
    binding: EntityBinding,
}

impl PlacementBoundAuthority {
    /// Pairs `placement` with `binding`, refusing foreign namespaces immediately.
    pub fn new(
        placement: TransactionPlacement,
        binding: EntityBinding,
    ) -> Result<Self, TransactionPlacementError> {
        placement.check_namespace(binding.namespace())?;
        Ok(Self { placement, binding })
    }

    pub fn placement(&self) -> &TransactionPlacement {
        &self.placement
    }

    pub fn binding(&self) -> &EntityBinding {
        &self.binding
    }

    /// Unwraps the unchanged retained [`EntityBinding`] for forwarding.
    pub fn into_binding(self) -> EntityBinding {
        self.binding
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.binding.namespace()
    }

    pub fn target(&self) -> &EntityPath {
        self.binding.target()
    }

    pub fn owner(&self) -> &EntityPath {
        self.binding.owner()
    }

    pub fn kind(&self) -> EntityBindingKind {
        self.binding.kind()
    }

    pub fn generation(&self) -> u64 {
        self.binding.generation()
    }

    /// Whether this binding targets a dead-letter shadow rather than a primary
    /// queue, topic, or subscription owner.
    pub fn is_shadow(&self) -> bool {
        self.binding.target() != self.binding.owner()
            || self.binding.target().is_dead_letter_queue()
            || self.binding.owner().is_dead_letter_queue()
    }

    /// Verifies that this authority belongs to `expected`.
    pub fn require_placement(
        &self,
        expected: &TransactionPlacement,
    ) -> Result<(), TransactionPlacementError> {
        expected.check_same(&self.placement)
    }

    /// Verifies that this authority targets the exact canonical path `expected`.
    pub fn require_target(&self, expected: &EntityPath) -> Result<(), TransactionPlacementError> {
        if self.binding.target() != expected {
            return Err(TransactionPlacementError::TargetPathMismatch);
        }
        Ok(())
    }

    /// Verifies both immutable placement and exact target path before any store I/O.
    pub fn require_scope(
        &self,
        expected_placement: &TransactionPlacement,
        expected_target: &EntityPath,
    ) -> Result<(), TransactionPlacementError> {
        self.require_placement(expected_placement)?;
        self.require_target(expected_target)
    }

    /// Verifies that `other` shares this exact placement scope.
    pub fn require_same_scope(&self, other: &Self) -> Result<(), TransactionPlacementError> {
        self.placement.check_same(&other.placement)
    }

    /// Verifies that a retained delivery binding matches this authority's exact
    /// namespace, path, owner, kind, and generation (never upgrading across
    /// recreation even if sequence/lock-token numbers repeat).
    pub fn require_matching_binding(
        &self,
        delivery: &EntityBinding,
    ) -> Result<(), TransactionPlacementError> {
        self.placement.check_namespace(delivery.namespace())?;
        if delivery.target() != self.binding.target() || delivery.owner() != self.binding.owner() {
            return Err(TransactionPlacementError::TargetPathMismatch);
        }
        if delivery.kind() != self.binding.kind() {
            return Err(TransactionPlacementError::WrongEntityKind {
                expected: self.binding.kind(),
                found: delivery.kind(),
            });
        }
        if delivery.generation() != self.binding.generation() {
            return Err(TransactionPlacementError::StaleAuthority);
        }
        Ok(())
    }
}

/// Explicit operation role validated for a placement-bound transaction target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum TransactionTargetRole {
    /// Immediate format-zero send to an ordinary non-session, non-finite queue.
    QueueSend,
    /// Immediate format-zero publication to an ordinary non-finite topic.
    TopicPublish,
    /// Transactional completion of a peek-locked ordinary queue delivery.
    QueueSettle,
    /// Transactional completion of a peek-locked ordinary subscription delivery.
    SubscriptionSettle,
}

impl TransactionTargetRole {
    /// The exact [`EntityBindingKind`] required for this operation role.
    pub const fn expected_kind(self) -> EntityBindingKind {
        match self {
            Self::QueueSend | Self::QueueSettle => EntityBindingKind::Queue,
            Self::TopicPublish => EntityBindingKind::Topic,
            Self::SubscriptionSettle => EntityBindingKind::Subscription,
        }
    }

    /// Pure canonical target-path check run before any store or quorum read.
    ///
    /// Rejects dead-letter shadow aliases and non-canonical path shapes without
    /// treating a path spelling alone as proof of live ownership.
    pub fn validate_target_path(
        self,
        target: &EntityPath,
    ) -> Result<(), TransactionPlacementError> {
        if target.is_dead_letter_queue() {
            return Err(TransactionPlacementError::ShadowAlias);
        }
        match self {
            Self::QueueSend | Self::QueueSettle | Self::TopicPublish => {
                if primary_path(target.as_str()).is_none() {
                    return Err(TransactionPlacementError::InvalidTargetPath);
                }
            }
            Self::SubscriptionSettle => {
                if canonical_subscription_parts(target).is_none() {
                    return Err(TransactionPlacementError::InvalidTargetPath);
                }
            }
        }
        Ok(())
    }
}

/// Validated dead-letter shadow inheriting placement exclusively from a
/// validated live queue or subscription owner (never from a shadow path alone).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InheritedShadowPlacement {
    owner: PlacementBoundAuthority,
    shadow_path: EntityPath,
    shadow_config: QueueConfig,
}

impl InheritedShadowPlacement {
    pub fn placement(&self) -> &TransactionPlacement {
        self.owner.placement()
    }

    pub fn owner(&self) -> &PlacementBoundAuthority {
        &self.owner
    }

    pub fn shadow_path(&self) -> &EntityPath {
        &self.shadow_path
    }

    pub fn shadow_config(&self) -> QueueConfig {
        self.shadow_config
    }
}

/// Validated ordinary non-session, non-finite queue target and its inherited
/// dead-letter shadow within one immutable placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedQueueTarget {
    authority: PlacementBoundAuthority,
    config: QueueConfig,
    dead_letter_shadow: InheritedShadowPlacement,
}

impl ResolvedQueueTarget {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn config(&self) -> QueueConfig {
        self.config
    }

    pub fn dead_letter_shadow(&self) -> &InheritedShadowPlacement {
        &self.dead_letter_shadow
    }
}

/// Validated subscription member and its dead-letter shadow inheriting their
/// placement from a validated live parent topic at the current indexed state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InheritedSubscriptionTarget {
    authority: PlacementBoundAuthority,
    parent: PlacementBoundAuthority,
    backing: QueueConfig,
    dead_letter_shadow: InheritedShadowPlacement,
    dead_lettering_on_filter_evaluation_exceptions: bool,
    rule_count: usize,
    sql_rule_count: usize,
}

impl InheritedSubscriptionTarget {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn parent(&self) -> &PlacementBoundAuthority {
        &self.parent
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn backing(&self) -> QueueConfig {
        self.backing
    }

    pub fn dead_letter_shadow(&self) -> &InheritedShadowPlacement {
        &self.dead_letter_shadow
    }

    pub fn dead_lettering_on_filter_evaluation_exceptions(&self) -> bool {
        self.dead_lettering_on_filter_evaluation_exceptions
    }

    pub fn rule_count(&self) -> usize {
        self.rule_count
    }

    pub fn sql_rule_count(&self) -> usize {
        self.sql_rule_count
    }
}

/// Validated ordinary non-finite topic target and its complete live
/// subscription graph in canonical membership order at the current indexed
/// application position.
///
/// Every candidate subscription, its canonical membership row, its live child
/// owner, its backing/shadow profiles, and its rules are validated even for
/// nonmatching destinations; inconsistent or corrupt metadata fails rather than
/// silently pruning destinations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedTopicTarget {
    authority: PlacementBoundAuthority,
    config: TopicConfig,
    subscriptions: Vec<InheritedSubscriptionTarget>,
}

impl ResolvedTopicTarget {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn config(&self) -> TopicConfig {
        self.config
    }

    pub fn subscriptions(&self) -> &[InheritedSubscriptionTarget] {
        &self.subscriptions
    }
}

/// Validated explicit subscription target for transactional settlement, proving
/// both the retained child binding and its live parent topic, canonical
/// membership row, exact backing/shadow profiles, and inherited placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedSubscriptionTarget {
    authority: PlacementBoundAuthority,
    parent: PlacementBoundAuthority,
    topic_config: TopicConfig,
    backing: QueueConfig,
    dead_letter_shadow: InheritedShadowPlacement,
    dead_lettering_on_filter_evaluation_exceptions: bool,
}

impl ResolvedSubscriptionTarget {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn parent(&self) -> &PlacementBoundAuthority {
        &self.parent
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn topic_config(&self) -> TopicConfig {
        self.topic_config
    }

    pub fn backing(&self) -> QueueConfig {
        self.backing
    }

    pub fn dead_letter_shadow(&self) -> &InheritedShadowPlacement {
        &self.dead_letter_shadow
    }

    pub fn dead_lettering_on_filter_evaluation_exceptions(&self) -> bool {
        self.dead_lettering_on_filter_evaluation_exceptions
    }
}

/// Validated explicit transaction target within one immutable placement group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResolvedTransactionTarget {
    Queue(ResolvedQueueTarget),
    Topic(ResolvedTopicTarget),
    Subscription(ResolvedSubscriptionTarget),
}

impl ResolvedTransactionTarget {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        match self {
            Self::Queue(target) => target.authority(),
            Self::Topic(target) => target.authority(),
            Self::Subscription(target) => target.authority(),
        }
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority().placement()
    }
}

/// Refusals and infrastructure faults produced while resolving immutable
/// transaction placement and retained entity authority.
///
/// Verified metadata corruption and storage I/O failures are isolated in
/// [`Self::Fault`] so callers keep them strictly separate from clean stale or
/// out-of-scope refusals.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum TransactionPlacementError {
    #[error("transaction authority belongs to another namespace")]
    WrongNamespace,
    #[error("transaction authority belongs to a different immutable placement group")]
    PlacementMismatch,
    #[error("dead-letter shadow aliases cannot be used as explicit transaction targets")]
    ShadowAlias,
    #[error("transaction target path is not a valid canonical owner path")]
    InvalidTargetPath,
    #[error("transaction authority target path does not match the requested target")]
    TargetPathMismatch,
    #[error("transaction target has kind {found:?}, expected {expected:?}")]
    WrongEntityKind {
        expected: EntityBindingKind,
        found: EntityBindingKind,
    },
    #[error("retained transaction authority is stale for the live entity incarnation")]
    StaleAuthority,
    #[error("entity profile is outside the supported ordinary transaction scope")]
    UnsupportedProfile,
    #[error("transaction placement infrastructure fault: {0}")]
    Fault(#[source] BrokerError),
}

impl TransactionPlacementError {
    /// Returns `true` when this error represents verified catalog/metadata
    /// corruption or a storage I/O failure rather than a clean stale or
    /// out-of-scope refusal.
    pub const fn is_infrastructure_fault(&self) -> bool {
        matches!(self, Self::Fault(_))
    }

    /// Returns `true` for deterministic scope, staleness, or profile refusals
    /// that do not indicate metadata corruption or storage faults.
    pub const fn is_clean_refusal(&self) -> bool {
        !self.is_infrastructure_fault()
    }

    /// Maps a clean refusal or infrastructure fault onto its canonical
    /// [`BrokerError`] representation without conflating corruption with
    /// ordinary staleness or profile refusal.
    pub fn into_broker_error(self) -> BrokerError {
        match self {
            Self::WrongNamespace
            | Self::PlacementMismatch
            | Self::InvalidTargetPath
            | Self::TargetPathMismatch
            | Self::WrongEntityKind { .. } => BrokerError::InvalidEntityBinding,
            Self::ShadowAlias => BrokerError::DeadLetterQueueIsReserved,
            Self::StaleAuthority => BrokerError::StaleEntityBinding,
            Self::UnsupportedProfile => BrokerError::TransactionUnsupportedProfile,
            Self::Fault(error) => error,
        }
    }
}

/// Parses a canonical `<topic>/subscriptions/<name>` path without accepting
/// dead-letter suffixes, nested subscription segments, or management paths.
pub fn parse_canonical_subscription_path(
    path: &EntityPath,
) -> Option<(EntityPath, SubscriptionName)> {
    canonical_subscription_parts(path)
}

fn canonical_subscription_parts(path: &EntityPath) -> Option<(EntityPath, SubscriptionName)> {
    let (topic, name) = path.as_str().split_once(SUBSCRIPTION_PATH_SEGMENT)?;
    let topic = primary_path(topic)?;
    let name = SubscriptionName::new(name).ok()?;
    (topic.subscription(&name).ok()?.as_str() == path.as_str()).then_some((topic, name))
}

pub(super) fn map_capacity_fence(error: BrokerError) -> TransactionPlacementError {
    match error {
        BrokerError::CapacityStateUnsupported => TransactionPlacementError::UnsupportedProfile,
        other => TransactionPlacementError::Fault(other),
    }
}

impl<S: StateStore> StateMachine<S> {
    /// Read-only validation of one explicit placement-bound target for `role`.
    ///
    /// Never reads `Clock` and never mutates storage. Refuses cross-namespace,
    /// cross-group, shadow-alias, wrong-kind/path, stale, unsupported-profile,
    /// and corrupt/inconsistent topology states before mutation planning.
    pub fn resolve_transaction_target(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
        role: TransactionTargetRole,
    ) -> Result<ResolvedTransactionTarget, TransactionPlacementError> {
        match role {
            TransactionTargetRole::QueueSend | TransactionTargetRole::QueueSettle => self
                .resolve_transaction_queue(placement, authority)
                .map(ResolvedTransactionTarget::Queue),
            TransactionTargetRole::TopicPublish => self
                .resolve_transaction_topic(placement, authority)
                .map(ResolvedTransactionTarget::Topic),
            TransactionTargetRole::SubscriptionSettle => self
                .resolve_transaction_subscription(placement, authority)
                .map(ResolvedTransactionTarget::Subscription),
        }
    }

    /// Read-only validation of multiple explicit targets within one immutable
    /// placement group.
    ///
    /// Checks every authority's placement scope before any store I/O, then
    /// validates each target in submitted order without reading `Clock` or
    /// writing to storage.
    pub fn resolve_transaction_targets(
        &self,
        placement: &TransactionPlacement,
        targets: &[(&PlacementBoundAuthority, TransactionTargetRole)],
    ) -> Result<Vec<ResolvedTransactionTarget>, TransactionPlacementError> {
        for (authority, _) in targets {
            authority.require_placement(placement)?;
        }
        let mut resolved = Vec::with_capacity(targets.len());
        for (authority, role) in targets {
            resolved.push(self.resolve_transaction_target(placement, authority, *role)?);
        }
        Ok(resolved)
    }

    /// Read-only validation of an explicit ordinary queue target and its
    /// inherited dead-letter shadow without reading `Clock` or writing.
    pub fn resolve_transaction_queue(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
    ) -> Result<ResolvedQueueTarget, TransactionPlacementError> {
        authority.require_placement(placement)?;
        self.check_explicit_authority_shape(authority, TransactionTargetRole::QueueSend)?;

        let namespace = authority.namespace();
        let owner = authority.owner();
        capacity_fence::check_bound_profile(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;
        self.verify_live_authority_head(authority, Kind::Queue)?;
        capacity_fence::check_command(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;

        let shadow_path = owner
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
        if self
            .store()
            .get(&keys::topic_config(namespace, owner))
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?
            .is_some()
            || self
                .store()
                .get(&keys::topic_config(namespace, &shadow_path))
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                .is_some()
            || !self
                .store()
                .scan_keys(&keys::topic_subscription_prefix(namespace, owner), 1)
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                .is_empty()
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ));
        }

        let config = self
            .raw_queue_config(namespace, owner)
            .map_err(TransactionPlacementError::Fault)?
            .ok_or(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ))?
            .validate()
            .map_err(|_| TransactionPlacementError::Fault(BrokerError::EntityMetadataCorrupt))?;
        let expected_shadow = config.dead_letter_shadow();
        let actual_shadow = self
            .raw_queue_config(namespace, &shadow_path)
            .map_err(TransactionPlacementError::Fault)?;
        if actual_shadow != Some(expected_shadow) {
            return Err(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ));
        }
        if config.requires_session || config.capacity != QueueCapacity::NonFinite {
            return Err(TransactionPlacementError::UnsupportedProfile);
        }

        Ok(ResolvedQueueTarget {
            authority: authority.clone(),
            config,
            dead_letter_shadow: InheritedShadowPlacement {
                owner: authority.clone(),
                shadow_path,
                shadow_config: expected_shadow,
            },
        })
    }

    /// Read-only validation of an explicit ordinary topic target and its
    /// complete live subscription graph (canonical membership rows, live parent
    /// and child owners, exact backing and dead-letter shadow profiles, and all
    /// compiled rules) at the current state/indexed position.
    ///
    /// Never reads `Clock` and never writes. Corrupt or inconsistent metadata on
    /// any candidate subscription—including nonmatching ones—fails as
    /// [`TransactionPlacementError::Fault`] rather than pruning destinations or
    /// being masked by an earlier unsupported profile.
    pub fn resolve_transaction_topic(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
    ) -> Result<ResolvedTopicTarget, TransactionPlacementError> {
        authority.require_placement(placement)?;
        self.check_explicit_authority_shape(authority, TransactionTargetRole::TopicPublish)?;

        let namespace = authority.namespace();
        let owner = authority.owner();
        capacity_fence::check_bound_profile(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;
        self.verify_live_authority_head(authority, Kind::Topic)?;
        capacity_fence::check_command(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;

        let (config, _) = self
            .topic_profile(namespace, owner)
            .map_err(TransactionPlacementError::Fault)?
            .ok_or(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ))?;
        let forbidden_shadow = owner
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
        if self
            .store()
            .get(&keys::queue_config(namespace, &forbidden_shadow))
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?
            .is_some()
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ));
        }

        let topology = self
            .subscription_topology(namespace, owner)
            .map_err(TransactionPlacementError::Fault)?;
        let mut cache = ProgramCache::default();
        let mut total_sql_rules = 0usize;
        let mut has_unsupported_member = false;
        let mut subscriptions = Vec::with_capacity(topology.len());

        for profile in topology {
            capacity_fence::check_command(self.store(), namespace, &profile.entity)
                .map_err(map_capacity_fence)?;
            let child_binding = self
                .bind_entity(namespace, &profile.entity)
                .map_err(TransactionPlacementError::Fault)?;
            if child_binding.kind() != EntityBindingKind::Subscription
                || child_binding.target() != &profile.entity
                || child_binding.owner() != &profile.entity
            {
                return Err(TransactionPlacementError::Fault(
                    BrokerError::TopicTopologyCorrupt,
                ));
            }
            let child_authority = placement.bind_authority(child_binding)?;

            let checked = self
                .checked_rules(namespace, &profile.entity, &mut cache)
                .map_err(TransactionPlacementError::Fault)?;
            let rule_count = checked.len();
            let sql_rule_count = checked
                .iter()
                .filter(|(definition, _, _)| {
                    definition.action.is_some() || matches!(definition.filter, RuleFilter::Sql(_))
                })
                .count();
            total_sql_rules = total_sql_rules.saturating_add(sql_rule_count);
            if total_sql_rules > MAX_TOPIC_SQL_RULES {
                return Err(TransactionPlacementError::Fault(
                    BrokerError::EntityMetadataCorrupt,
                ));
            }

            if profile.backing.requires_session
                || profile.backing.capacity != QueueCapacity::NonFinite
            {
                has_unsupported_member = true;
            }

            let shadow_path = profile
                .entity
                .dead_letter_queue()
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
            subscriptions.push(InheritedSubscriptionTarget {
                dead_letter_shadow: InheritedShadowPlacement {
                    owner: child_authority.clone(),
                    shadow_path,
                    shadow_config: profile.shadow,
                },
                authority: child_authority,
                parent: authority.clone(),
                backing: profile.backing,
                dead_lettering_on_filter_evaluation_exceptions: profile
                    .dead_lettering_on_filter_evaluation_exceptions,
                rule_count,
                sql_rule_count,
            });
        }

        if has_unsupported_member {
            return Err(TransactionPlacementError::UnsupportedProfile);
        }

        Ok(ResolvedTopicTarget {
            authority: authority.clone(),
            config,
            subscriptions,
        })
    }

    /// Read-only validation of an explicit subscription authority for
    /// transactional settlement.
    ///
    /// Proves that the retained subscription binding is live, its parent topic
    /// is live in the same placement, the canonical topic-subscription
    /// membership row exists, and both the backing queue and dead-letter shadow
    /// profiles match the live parent topic—without reading `Clock` or writing.
    pub fn resolve_transaction_subscription(
        &self,
        placement: &TransactionPlacement,
        authority: &PlacementBoundAuthority,
    ) -> Result<ResolvedSubscriptionTarget, TransactionPlacementError> {
        authority.require_placement(placement)?;
        self.check_explicit_authority_shape(authority, TransactionTargetRole::SubscriptionSettle)?;

        let namespace = authority.namespace();
        let owner = authority.owner();
        let (parent_topic, sub_name) = canonical_subscription_parts(owner)
            .ok_or(TransactionPlacementError::InvalidTargetPath)?;

        capacity_fence::check_bound_profile(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;
        self.verify_live_authority_head(authority, Kind::Subscription)?;
        capacity_fence::check_command(self.store(), namespace, owner)
            .map_err(map_capacity_fence)?;

        // A live subscription cannot authorize itself by path spelling alone:
        // its parent topic must be live and list this exact canonical member.
        let (topic_config, _) = self
            .topic_profile(namespace, &parent_topic)
            .map_err(TransactionPlacementError::Fault)?
            .ok_or(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ))?;
        let forbidden_parent_shadow = parent_topic
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
        if self
            .store()
            .get(&keys::queue_config(namespace, &forbidden_parent_shadow))
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?
            .is_some()
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ));
        }

        let parent_binding = self
            .bind_entity(namespace, &parent_topic)
            .map_err(TransactionPlacementError::Fault)?;
        if parent_binding.kind() != EntityBindingKind::Topic
            || parent_binding.target() != &parent_topic
            || parent_binding.owner() != &parent_topic
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ));
        }
        let parent_authority = placement.bind_authority(parent_binding)?;

        let raw_member = self
            .store()
            .get(&keys::topic_subscription(
                namespace,
                &parent_topic,
                &sub_name,
            ))
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?
            .ok_or(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ))?;
        let dead_lettering_on_filter_evaluation_exceptions =
            codec::membership::decode(owner, &raw_member)
                .map_err(|_| TransactionPlacementError::Fault(BrokerError::TopicTopologyCorrupt))?;

        let backing = self
            .raw_queue_config(namespace, owner)
            .map_err(TransactionPlacementError::Fault)?
            .ok_or_else(|| {
                TransactionPlacementError::Fault(BrokerError::DanglingSubscription {
                    entity: owner.clone(),
                })
            })?;
        let expected = SubscriptionConfig::from_profile(backing, true)
            .validate()
            .map_err(|_| TransactionPlacementError::Fault(BrokerError::TopicTopologyCorrupt))?
            .queue_config(topic_config);
        let shadow_path = owner
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
        let expected_shadow = expected.dead_letter_shadow();
        if backing != expected
            || self
                .raw_queue_config(namespace, &shadow_path)
                .map_err(TransactionPlacementError::Fault)?
                != Some(expected_shadow)
            || self
                .store()
                .get(&keys::topic_config(namespace, owner))
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                .is_some()
            || self
                .store()
                .get(&keys::topic_config(namespace, &shadow_path))
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                .is_some()
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::TopicTopologyCorrupt,
            ));
        }

        if backing.requires_session || backing.capacity != QueueCapacity::NonFinite {
            return Err(TransactionPlacementError::UnsupportedProfile);
        }

        Ok(ResolvedSubscriptionTarget {
            dead_letter_shadow: InheritedShadowPlacement {
                owner: authority.clone(),
                shadow_path,
                shadow_config: expected_shadow,
            },
            authority: authority.clone(),
            parent: parent_authority,
            topic_config,
            backing,
            dead_lettering_on_filter_evaluation_exceptions,
        })
    }

    pub(super) fn check_explicit_authority_shape(
        &self,
        authority: &PlacementBoundAuthority,
        role: TransactionTargetRole,
    ) -> Result<(), TransactionPlacementError> {
        if authority.is_shadow() {
            return Err(TransactionPlacementError::ShadowAlias);
        }
        let expected = role.expected_kind();
        if authority.kind() != expected {
            return Err(TransactionPlacementError::WrongEntityKind {
                expected,
                found: authority.kind(),
            });
        }
        role.validate_target_path(authority.target())
    }

    pub(super) fn verify_live_authority_head(
        &self,
        authority: &PlacementBoundAuthority,
        expected_kind: Kind,
    ) -> Result<(), TransactionPlacementError> {
        let namespace = authority.namespace();
        let owner = authority.owner();
        let record = self
            .owner_head(namespace, owner)
            .map_err(TransactionPlacementError::Fault)?
            .ok_or(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ))?;
        let shadow_path = owner
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;
        if self
            .store()
            .get(&keys::entity_metadata(namespace, &shadow_path))
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?
            .is_some()
        {
            return Err(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ));
        }

        if record.retired {
            if record.generation == authority.generation() && record.kind != expected_kind {
                return Err(TransactionPlacementError::Fault(
                    BrokerError::EntityMetadataCorrupt,
                ));
            }
            self.require_retired_head_clean(namespace, owner, record.kind, &shadow_path)?;
            return Err(TransactionPlacementError::StaleAuthority);
        }
        if record.generation != authority.generation() {
            return Err(TransactionPlacementError::StaleAuthority);
        }
        if record.kind != expected_kind {
            return Err(TransactionPlacementError::Fault(
                BrokerError::EntityMetadataCorrupt,
            ));
        }
        Ok(())
    }

    fn require_retired_head_clean(
        &self,
        namespace: &NamespaceName,
        owner: &EntityPath,
        retired_kind: Kind,
        shadow_path: &EntityPath,
    ) -> Result<(), TransactionPlacementError> {
        for key in [
            keys::queue_config(namespace, owner),
            keys::topic_config(namespace, owner),
        ] {
            if self
                .store()
                .get(&key)
                .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                .is_some()
            {
                return Err(TransactionPlacementError::Fault(
                    BrokerError::EntityMetadataCorrupt,
                ));
            }
        }
        match retired_kind {
            Kind::Queue => {
                if self
                    .store()
                    .get(&keys::queue_config(namespace, shadow_path))
                    .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                    .is_some()
                {
                    return Err(TransactionPlacementError::Fault(
                        BrokerError::EntityMetadataCorrupt,
                    ));
                }
            }
            Kind::Topic => {
                if !self
                    .store()
                    .scan_keys(&keys::topic_subscription_prefix(namespace, owner), 1)
                    .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                    .is_empty()
                {
                    return Err(TransactionPlacementError::Fault(
                        BrokerError::EntityMetadataCorrupt,
                    ));
                }
            }
            Kind::Subscription => {
                if self
                    .store()
                    .get(&keys::queue_config(namespace, shadow_path))
                    .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                    .is_some()
                {
                    return Err(TransactionPlacementError::Fault(
                        BrokerError::EntityMetadataCorrupt,
                    ));
                }
                if let Some((parent_topic, sub_name)) = canonical_subscription_parts(owner)
                    && self
                        .store()
                        .get(&keys::topic_subscription(
                            namespace,
                            &parent_topic,
                            &sub_name,
                        ))
                        .map_err(|error| TransactionPlacementError::Fault(error.into()))?
                        .is_some()
                {
                    return Err(TransactionPlacementError::Fault(
                        BrokerError::EntityMetadataCorrupt,
                    ));
                }
            }
        }
        Ok(())
    }
}
