//! Quorum-checked forwarding placement binding and authority validation on top
//! of immutable [`ConsensusIdentity`] / [`FixedPlacement`] (#40 / #513).
//!
//! This module binds forwarding source and destination endpoints exclusively
//! from verified fixed consensus identities and reuses the #362/#536 fixed
//! routing foundation (`PrimaryRouter`, `FixedPlacement`, typed quorum reads)
//! to capture and re-validate retained entity authority.
//!
//! Important boundary invariants:
//! - Reusing #362/#536 fixed routing for quorum capture/validation does **not**
//!   authorize forwarding execution, durable outbox writes (#514), or delivery
//!   workers (#515).
//! - Neither a quorum capture nor a [`QuorumForwardingPlan`] is a write lease
//!   or a destination quota reservation; each side validates and commits under
//!   its own current-term quorum authority.
//! - Source and destination in [`ForwardingTopology::CrossPlacement`] operate
//!   on independent Raft consensus groups and independent terms within the same
//!   canonical namespace; cross-placement atomic transaction planning is
//!   strictly refused before any Raft proposal or clock sample.

use domain::{
    AdminCatalogEntry, BrokerError, DestinationAcknowledgement, EntityBinding, EntityBindingKind,
    EntityPath, ForwardingAtomicityRequirement, ForwardingCompletionError,
    ForwardingDeliveryGuarantee, ForwardingDestinationRole, ForwardingOperationId,
    ForwardingPlacementError, ForwardingPlan, ForwardingQuotaOwnership, ForwardingSide,
    ForwardingSourceRole, ForwardingTopology, NamespaceName, PlacementBoundAuthority,
    QueueCapacity, ResolvedForwardingDestination, ResolvedForwardingSource, TransactionPlacement,
    TransactionTargetRole, VerifiedSourceCompletion, parse_canonical_subscription_path,
    reject_forwarding_in_atomic_transaction_amqp, require_same_placement_atomic_scope,
};
use thiserror::Error;
use tokio::time::Instant;

use super::{
    ConsensusIdentity,
    driver::{
        application::ApplicationResult,
        primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadResult, ReadValue},
    },
    placement::{FixedPlacement, PlacementResolutionError},
};

/// Errors produced while binding forwarding endpoints to [`ConsensusIdentity`]
/// / [`FixedPlacement`], capturing or re-validating quorum-checked authority,
/// or refusing unsupported cross-placement atomic planning.
#[derive(Debug, Error)]
pub enum ForwardingClusterError {
    #[error("forwarding source and destination must share one canonical namespace")]
    WrongNamespace,
    #[error(
        "forwarding source and destination share cluster and group identity with conflicting voters"
    )]
    ConflictingGroupVoters,
    #[error("forwarding {side:?} placement resolution failed: {source}")]
    Resolution {
        side: ForwardingSide,
        #[source]
        source: PlacementResolutionError,
    },
    #[error(transparent)]
    Placement(ForwardingPlacementError),
    #[error(transparent)]
    Completion(#[from] ForwardingCompletionError),
}

impl From<ForwardingPlacementError> for ForwardingClusterError {
    fn from(error: ForwardingPlacementError) -> Self {
        match error {
            ForwardingPlacementError::WrongNamespace => Self::WrongNamespace,
            other => Self::Placement(other),
        }
    }
}

impl ForwardingClusterError {
    /// Returns `true` for verified catalog/metadata corruption or storage I/O
    /// faults, separate from clean scope, staleness, availability, or
    /// cross-placement atomicity refusals.
    pub fn is_infrastructure_fault(&self) -> bool {
        match self {
            Self::Resolution { source, .. } => source.is_infrastructure_fault(),
            Self::Placement(error) => error.is_infrastructure_fault(),
            Self::WrongNamespace | Self::ConflictingGroupVoters | Self::Completion(_) => false,
        }
    }

    /// Returns `true` when the request definitely did not enter primary
    /// mutation admission. Planning and quorum validation in this module are
    /// strictly read-only.
    pub fn is_definite_non_admission(&self) -> bool {
        match self {
            Self::Resolution { source, .. } => source.is_definite_non_admission(),
            _ => true,
        }
    }

    /// Returns `true` specifically when the request was refused because it
    /// demanded cross-placement atomic transaction planning.
    pub const fn is_cross_placement_atomicity_refusal(&self) -> bool {
        matches!(
            self,
            Self::Placement(ForwardingPlacementError::CrossPlacementAtomicityUnsupported)
        )
    }
}

/// Quorum read coordinates observed when capturing or re-validating a
/// forwarding endpoint on its immutable placement group.
///
/// Observation is NOT a write lease, does NOT authorize forwarding execution,
/// and does NOT renew authority across a leader or term change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QuorumObservation {
    observed_term: u64,
    read_index: u64,
    applied_index: u64,
}

impl QuorumObservation {
    pub const fn observed_term(self) -> u64 {
        self.observed_term
    }

    pub const fn read_index(self) -> u64 {
        self.read_index
    }

    pub const fn applied_index(self) -> u64 {
        self.applied_index
    }

    /// Proves that this quorum observation belongs to `current_term`, refusing
    /// stale-term observations after a leader change.
    pub fn verify_current_term(
        self,
        side: ForwardingSide,
        current_term: u64,
    ) -> Result<(), ForwardingClusterError> {
        ensure_same_observation_term(side, self.observed_term, current_term)
    }

    /// Verifies that an applied mutation result on the same placement group did
    /// not come from an older term than this quorum observation.
    pub fn verify_applied_result(
        self,
        side: ForwardingSide,
        result: &ApplicationResult,
    ) -> Result<(), ForwardingClusterError> {
        if result.term == 0 || result.term < self.observed_term {
            return Err(ForwardingClusterError::Resolution {
                side,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term: self.observed_term,
                    current_term: result.term,
                },
            });
        }
        Ok(())
    }
}

/// Forwarding source authority captured and validated via current-term quorum
/// reads on its immutable source [`FixedPlacement`].
///
/// Capturing this value is NOT a write lease, does NOT reserve destination
/// quota, and does NOT authorize forwarding execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuorumForwardingSource {
    resolved: ResolvedForwardingSource,
    observation: QuorumObservation,
    parent_observation: Option<QuorumObservation>,
    dead_letter_shadow: Option<EntityPath>,
}

impl QuorumForwardingSource {
    pub fn resolved(&self) -> &ResolvedForwardingSource {
        &self.resolved
    }

    pub const fn role(&self) -> ForwardingSourceRole {
        self.resolved.role()
    }

    pub fn authority(&self) -> &PlacementBoundAuthority {
        self.resolved.authority()
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.resolved.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.resolved.binding()
    }

    pub fn parent_topic(&self) -> Option<&PlacementBoundAuthority> {
        self.resolved.parent_topic()
    }

    pub fn dead_letter_shadow(&self) -> Option<&EntityPath> {
        self.dead_letter_shadow.as_ref()
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.resolved.max_message_bytes()
    }

    pub const fn observation(&self) -> QuorumObservation {
        self.observation
    }

    pub const fn parent_observation(&self) -> Option<QuorumObservation> {
        self.parent_observation
    }

    pub const fn observed_term(&self) -> u64 {
        self.observation.observed_term()
    }

    /// Proves that this source capture (and inherited parent capture, if any)
    /// belongs to `current_term`.
    pub fn verify_current_term(&self, current_term: u64) -> Result<(), ForwardingClusterError> {
        if let Some(parent_obs) = self.parent_observation {
            parent_obs.verify_current_term(ForwardingSide::Source, current_term)?;
        }
        self.observation
            .verify_current_term(ForwardingSide::Source, current_term)
    }
}

/// Forwarding destination authority captured and validated via current-term
/// quorum reads on its immutable destination [`FixedPlacement`].
///
/// Capturing this value is NOT a write lease, does NOT reserve destination
/// quota, and does NOT authorize forwarding execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuorumForwardingDestination {
    resolved: ResolvedForwardingDestination,
    observation: QuorumObservation,
}

impl QuorumForwardingDestination {
    pub fn resolved(&self) -> &ResolvedForwardingDestination {
        &self.resolved
    }

    pub const fn role(&self) -> ForwardingDestinationRole {
        self.resolved.role()
    }

    pub fn authority(&self) -> &PlacementBoundAuthority {
        self.resolved.authority()
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.resolved.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.resolved.binding()
    }

    pub const fn max_message_bytes(&self) -> usize {
        self.resolved.max_message_bytes()
    }

    pub const fn observation(&self) -> QuorumObservation {
        self.observation
    }

    pub const fn observed_term(&self) -> u64 {
        self.observation.observed_term()
    }

    /// Proves that this destination capture belongs to `current_term`.
    pub fn verify_current_term(&self, current_term: u64) -> Result<(), ForwardingClusterError> {
        self.observation
            .verify_current_term(ForwardingSide::Destination, current_term)
    }
}

/// Verified immutable source and destination fixed-group placements derived
/// exclusively from persisted/configured [`ConsensusIdentity`] values.
///
/// Supports both [`ForwardingTopology::SamePlacement`] and
/// [`ForwardingTopology::CrossPlacement`] within one canonical namespace while
/// refusing cross-namespace routing, conflicting voter sets for the same
/// `(cluster, group)`, and any cross-placement atomic transaction planning.
///
/// Reusing #362/#536 fixed routing here performs read-only quorum capture and
/// validation only; it never authorizes forwarding execution, durable outbox
/// persistence (#514), delivery workers (#515), or entity moves.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingClusterPlacement {
    source: FixedPlacement,
    destination: FixedPlacement,
    topology: ForwardingTopology,
}

impl ForwardingClusterPlacement {
    /// Binds verified source and destination immutable placements within one
    /// canonical namespace.
    pub fn new(
        source: FixedPlacement,
        destination: FixedPlacement,
    ) -> Result<Self, ForwardingClusterError> {
        if source.namespace() != destination.namespace() {
            return Err(ForwardingClusterError::WrongNamespace);
        }
        let topology = if source.identity() == destination.identity() {
            ForwardingTopology::SamePlacement
        } else if source.identity().cluster() == destination.identity().cluster()
            && source.identity().group() == destination.identity().group()
        {
            return Err(ForwardingClusterError::ConflictingGroupVoters);
        } else {
            ForwardingTopology::CrossPlacement
        };
        Ok(Self {
            source,
            destination,
            topology,
        })
    }

    /// Binds a same-placement forwarding scope where source and destination
    /// inhabit the same immutable [`FixedPlacement`].
    pub fn same_placement(placement: FixedPlacement) -> Self {
        Self {
            source: placement.clone(),
            destination: placement,
            topology: ForwardingTopology::SamePlacement,
        }
    }

    /// Derives immutable forwarding placements directly from verified source
    /// and destination [`ConsensusIdentity`] values.
    pub fn from_identities(
        source: ConsensusIdentity,
        destination: ConsensusIdentity,
    ) -> Result<Self, ForwardingClusterError> {
        Self::new(
            FixedPlacement::from_identity(source),
            FixedPlacement::from_identity(destination),
        )
    }

    /// Resolves canonical forwarding placements at authenticated ingress from
    /// the broker's configured namespace and persisted fixed identities.
    pub fn resolve_ingress(
        configured_namespace: &NamespaceName,
        persisted_source: Option<&ConsensusIdentity>,
        persisted_destination: Option<&ConsensusIdentity>,
    ) -> Result<Self, ForwardingClusterError> {
        let source = FixedPlacement::resolve_ingress(configured_namespace, persisted_source)
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
        let destination =
            FixedPlacement::resolve_ingress(configured_namespace, persisted_destination)
                .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))?;
        Self::new(source, destination)
    }

    pub fn source(&self) -> &FixedPlacement {
        &self.source
    }

    pub fn destination(&self) -> &FixedPlacement {
        &self.destination
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.source.namespace()
    }

    pub const fn topology(&self) -> ForwardingTopology {
        self.topology
    }

    /// Verifies that `source_router` serves the exact immutable source
    /// placement identity.
    pub fn verify_source_router(
        &self,
        source_router: &PrimaryRouter,
    ) -> Result<(), ForwardingClusterError> {
        self.source
            .verify_router(source_router)
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))
    }

    /// Verifies that `destination_router` serves the exact immutable
    /// destination placement identity.
    pub fn verify_destination_router(
        &self,
        destination_router: &PrimaryRouter,
    ) -> Result<(), ForwardingClusterError> {
        self.destination
            .verify_router(destination_router)
            .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))
    }

    /// Verifies both source and destination routers against their exact
    /// immutable consensus identities before any quorum read.
    pub fn verify_routers(
        &self,
        source_router: &PrimaryRouter,
        destination_router: &PrimaryRouter,
    ) -> Result<(), ForwardingClusterError> {
        self.verify_source_router(source_router)?;
        self.verify_destination_router(destination_router)
    }

    /// Captures and validates forwarding source authority via current-term
    /// quorum reads on `source_router` without mutating state or reading
    /// `Clock`.
    pub async fn capture_source(
        &self,
        source_router: &PrimaryRouter,
        namespace: &NamespaceName,
        target: &EntityPath,
        role: ForwardingSourceRole,
        deadline: Instant,
    ) -> Result<QuorumForwardingSource, ForwardingClusterError> {
        self.verify_source_router(source_router)?;
        self.source
            .verify_namespace(namespace)
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
        role.validate_target_path(target)?;
        check_deadline(ForwardingSide::Source, deadline)?;

        match role {
            ForwardingSourceRole::Queue | ForwardingSourceRole::QueueDeadLetter => {
                let (authority, max_message_bytes, observation) = capture_ordinary_queue(
                    &self.source,
                    source_router,
                    namespace,
                    target,
                    ForwardingSide::Source,
                    deadline,
                )
                .await?;
                let dead_letter_shadow = target.dead_letter_queue().map_err(|error| {
                    ForwardingPlacementError::Fault {
                        side: ForwardingSide::Source,
                        source: error.into(),
                    }
                })?;
                let resolved = ResolvedForwardingSource::from_verified_profile(
                    role,
                    authority,
                    None,
                    max_message_bytes,
                )?;
                Ok(QuorumForwardingSource {
                    resolved,
                    observation,
                    parent_observation: None,
                    dead_letter_shadow: Some(dead_letter_shadow),
                })
            }
            ForwardingSourceRole::TopicTransfer => {
                let (authority, max_message_bytes, observation) = capture_ordinary_topic(
                    &self.source,
                    source_router,
                    namespace,
                    target,
                    ForwardingSide::Source,
                    deadline,
                )
                .await?;
                let resolved = ResolvedForwardingSource::from_verified_profile(
                    role,
                    authority,
                    None,
                    max_message_bytes,
                )?;
                Ok(QuorumForwardingSource {
                    resolved,
                    observation,
                    parent_observation: None,
                    dead_letter_shadow: None,
                })
            }
            ForwardingSourceRole::Subscription | ForwardingSourceRole::SubscriptionDeadLetter => {
                let Some((topic, name)) = parse_canonical_subscription_path(target) else {
                    return Err(ForwardingPlacementError::InvalidTargetPath {
                        side: ForwardingSide::Source,
                    }
                    .into());
                };
                let inherited = self
                    .source
                    .capture_inherited_subscription(
                        source_router,
                        namespace,
                        &topic,
                        &name,
                        deadline,
                    )
                    .await
                    .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
                let admin = read_quorum(
                    source_router,
                    namespace,
                    ReadQuery::AdminEntity(topic.clone()),
                    ForwardingSide::Source,
                    deadline,
                )
                .await?;
                let admin_obs = validate_read_result_fresh(ForwardingSide::Source, &admin)?;
                ensure_same_observation_term(
                    ForwardingSide::Source,
                    inherited.subscription().observed_term(),
                    admin_obs.observed_term(),
                )?;
                let max_message_bytes =
                    extract_ordinary_topic_limit(admin.value, &topic, ForwardingSide::Source)?;
                let observation = validate_target_via_quorum(
                    &self.source,
                    source_router,
                    inherited.subscription().authority(),
                    TransactionTargetRole::SubscriptionSettle,
                    ForwardingSide::Source,
                    deadline,
                )
                .await?;
                ensure_same_observation_term(
                    ForwardingSide::Source,
                    inherited.subscription().observed_term(),
                    observation.observed_term(),
                )?;
                let parent_obs = QuorumObservation {
                    observed_term: inherited.parent().observed_term(),
                    read_index: inherited.parent().read_index(),
                    applied_index: inherited.parent().applied_index(),
                };
                let resolved = ResolvedForwardingSource::from_verified_profile(
                    role,
                    inherited.subscription().authority().clone(),
                    Some(inherited.parent().authority().clone()),
                    max_message_bytes,
                )?;
                Ok(QuorumForwardingSource {
                    resolved,
                    observation,
                    parent_observation: Some(parent_obs),
                    dead_letter_shadow: Some(inherited.dead_letter_shadow().clone()),
                })
            }
        }
    }

    /// Captures and validates forwarding destination authority via current-term
    /// quorum reads on `destination_router` without mutating state or reading
    /// `Clock`.
    pub async fn capture_destination(
        &self,
        destination_router: &PrimaryRouter,
        namespace: &NamespaceName,
        target: &EntityPath,
        role: ForwardingDestinationRole,
        deadline: Instant,
    ) -> Result<QuorumForwardingDestination, ForwardingClusterError> {
        self.verify_destination_router(destination_router)?;
        self.destination
            .verify_namespace(namespace)
            .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))?;
        role.validate_target_path(target)?;
        check_deadline(ForwardingSide::Destination, deadline)?;

        let (authority, max_message_bytes, observation) = match role {
            ForwardingDestinationRole::Queue => {
                capture_ordinary_queue(
                    &self.destination,
                    destination_router,
                    namespace,
                    target,
                    ForwardingSide::Destination,
                    deadline,
                )
                .await?
            }
            ForwardingDestinationRole::Topic => {
                capture_ordinary_topic(
                    &self.destination,
                    destination_router,
                    namespace,
                    target,
                    ForwardingSide::Destination,
                    deadline,
                )
                .await?
            }
        };
        let resolved = ResolvedForwardingDestination::from_verified_profile(
            role,
            authority,
            max_message_bytes,
            None,
        )?;
        Ok(QuorumForwardingDestination {
            resolved,
            observation,
        })
    }

    /// Re-validates a previously retained source [`PlacementBoundAuthority`]
    /// against the live source primary's quorum-fenced indexed state without
    /// modifying storage or reading `Clock`.
    ///
    /// Deterministically refuses mismatched routers, foreign/wrong placements,
    /// shadow aliases, wrong kinds, stale/retired generations, and unsupported
    /// profiles.
    pub async fn validate_source_authority(
        &self,
        source_router: &PrimaryRouter,
        authority: &PlacementBoundAuthority,
        role: ForwardingSourceRole,
        deadline: Instant,
    ) -> Result<QuorumObservation, ForwardingClusterError> {
        self.verify_source_router(source_router)?;
        self.source
            .verify_authority(authority)
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
        if authority.is_shadow() {
            return Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Source,
            }
            .into());
        }
        if authority.generation() == 0 {
            return Err(ForwardingPlacementError::StaleAuthority {
                side: ForwardingSide::Source,
            }
            .into());
        }
        let expected = role.expected_kind();
        if authority.kind() != expected {
            return Err(ForwardingPlacementError::WrongEntityKind {
                side: ForwardingSide::Source,
                expected,
                found: authority.kind(),
            }
            .into());
        }
        role.validate_target_path(authority.target())?;
        validate_target_via_quorum(
            &self.source,
            source_router,
            authority,
            role.transaction_target_role(),
            ForwardingSide::Source,
            deadline,
        )
        .await
    }

    /// Re-validates a previously retained destination
    /// [`PlacementBoundAuthority`] against the live destination primary's
    /// quorum-fenced indexed state without modifying storage or reading
    /// `Clock`.
    pub async fn validate_destination_authority(
        &self,
        destination_router: &PrimaryRouter,
        authority: &PlacementBoundAuthority,
        role: ForwardingDestinationRole,
        deadline: Instant,
    ) -> Result<QuorumObservation, ForwardingClusterError> {
        self.verify_destination_router(destination_router)?;
        self.destination
            .verify_authority(authority)
            .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))?;
        if authority.is_shadow() {
            return Err(ForwardingPlacementError::ShadowAlias {
                side: ForwardingSide::Destination,
            }
            .into());
        }
        if authority.generation() == 0 {
            return Err(ForwardingPlacementError::StaleAuthority {
                side: ForwardingSide::Destination,
            }
            .into());
        }
        if authority.kind() == EntityBindingKind::Subscription {
            return Err(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            }
            .into());
        }
        let expected = role.expected_kind();
        if authority.kind() != expected {
            return Err(ForwardingPlacementError::WrongEntityKind {
                side: ForwardingSide::Destination,
                expected,
                found: authority.kind(),
            }
            .into());
        }
        role.validate_target_path(authority.target())?;
        validate_target_via_quorum(
            &self.destination,
            destination_router,
            authority,
            role.transaction_target_role(),
            ForwardingSide::Destination,
            deadline,
        )
        .await
    }

    /// Produces a read-only [`QuorumForwardingPlan`] from verified source and
    /// destination quorum captures.
    ///
    /// Strictly refuses `ForwardingAtomicityRequirement::AtomicCommit`
    /// (`CrossPlacementAtomicityUnsupported` for cross-placement routes and
    /// `ForwardingAtomicityUnsupported` for same-placement forwarding),
    /// mismatched placements, self-forwarding loops, and expired deadlines.
    ///
    /// Producing a plan NEVER authorizes forwarding execution or mutates
    /// either consensus group.
    pub fn plan(
        &self,
        source: &QuorumForwardingSource,
        destination: &QuorumForwardingDestination,
        atomicity: ForwardingAtomicityRequirement,
        deadline: Instant,
    ) -> Result<QuorumForwardingPlan, ForwardingClusterError> {
        self.source
            .verify_authority(source.authority())
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
        self.destination
            .verify_authority(destination.authority())
            .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))?;
        let plan = ForwardingPlan::from_resolved(
            source.resolved().clone(),
            destination.resolved().clone(),
            atomicity,
        )?;
        check_deadline(ForwardingSide::Source, deadline)?;
        debug_assert_eq!(plan.topology(), self.topology);
        Ok(QuorumForwardingPlan {
            plan,
            source_observation: source.observation(),
            destination_observation: destination.observation(),
            deadline,
        })
    }

    /// Explicitly refuses any attempt to plan this forwarding route as an
    /// atomic transaction across `source_router` and `destination_router`.
    pub fn reject_atomic_transaction_planning(
        &self,
        source_router: &PrimaryRouter,
        destination_router: &PrimaryRouter,
    ) -> Result<(), ForwardingClusterError> {
        self.verify_routers(source_router, destination_router)?;
        Err(match self.topology {
            ForwardingTopology::CrossPlacement => {
                ForwardingPlacementError::CrossPlacementAtomicityUnsupported.into()
            }
            ForwardingTopology::SamePlacement => {
                ForwardingPlacementError::ForwardingAtomicityUnsupported.into()
            }
        })
    }
}

/// Quorum-validated forwarding placement and quota-ownership plan (#513).
///
/// Carries the immutable domain [`ForwardingPlan`], each side's independent
/// [`QuorumObservation`], and the caller's original admission deadline (which
/// may only be tightened, never extended).
///
/// This type intentionally exposes NO mutation or execution method on
/// [`PrimaryRouter`]: #362/#536 fixed routing does not itself authorize
/// forwarding execution, durable outbox writes (#514), or delivery workers
/// (#515).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuorumForwardingPlan {
    plan: ForwardingPlan,
    source_observation: QuorumObservation,
    destination_observation: QuorumObservation,
    deadline: Instant,
}

impl QuorumForwardingPlan {
    pub fn plan(&self) -> &ForwardingPlan {
        &self.plan
    }

    pub const fn topology(&self) -> ForwardingTopology {
        self.plan.topology()
    }

    pub const fn guarantee(&self) -> ForwardingDeliveryGuarantee {
        self.plan.guarantee()
    }

    pub fn quota(&self) -> &ForwardingQuotaOwnership {
        self.plan.quota()
    }

    pub const fn source_observation(&self) -> QuorumObservation {
        self.source_observation
    }

    pub const fn destination_observation(&self) -> QuorumObservation {
        self.destination_observation
    }

    pub const fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Forwarding planning may only shorten the original deadline, never extend
    /// it.
    #[must_use]
    pub fn shorten_deadline(mut self, bound: Instant) -> Self {
        self.deadline = self.deadline.min(bound);
        self
    }

    pub fn is_expired(&self, now: Instant) -> bool {
        now >= self.deadline
    }

    /// Forwarding plans can never be executed as atomic transactions.
    pub const fn can_plan_as_atomic_transaction(&self) -> bool {
        false
    }

    /// Proves that the source quorum observation belongs to the source group's
    /// `current_term`.
    pub fn verify_source_current_term(
        &self,
        current_term: u64,
    ) -> Result<(), ForwardingClusterError> {
        self.source_observation
            .verify_current_term(ForwardingSide::Source, current_term)
    }

    /// Proves that the destination quorum observation belongs to the
    /// destination group's `current_term`.
    pub fn verify_destination_current_term(
        &self,
        current_term: u64,
    ) -> Result<(), ForwardingClusterError> {
        self.destination_observation
            .verify_current_term(ForwardingSide::Destination, current_term)
    }

    /// Verifies that `source_router` and `destination_router` match this plan's
    /// exact immutable source and destination placements.
    pub fn verify_routers(
        &self,
        source_router: &PrimaryRouter,
        destination_router: &PrimaryRouter,
    ) -> Result<(), ForwardingClusterError> {
        let source_fixed = FixedPlacement::from_router(source_router);
        let destination_fixed = FixedPlacement::from_router(destination_router);
        source_fixed
            .verify_authority(self.plan.source().authority())
            .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
        destination_fixed
            .verify_authority(self.plan.destination().authority())
            .map_err(|error| map_resolution_error(ForwardingSide::Destination, error))?;
        Ok(())
    }

    /// Verifies that `ack` both satisfies the domain completion contract and
    /// carries a destination Raft term at least as recent as this plan's
    /// destination quorum observation.
    pub fn verify_destination_acknowledgement_against_observation(
        &self,
        expected_operation: &ForwardingOperationId,
        ack: &DestinationAcknowledgement,
    ) -> Result<VerifiedSourceCompletion, ForwardingClusterError> {
        let observed_term = self.destination_observation.observed_term();
        if ack.destination_term() == 0 || ack.destination_term() < observed_term {
            return Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Destination,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term,
                    current_term: ack.destination_term(),
                },
            });
        }
        Ok(self
            .plan
            .verify_destination_acknowledgement(expected_operation, ack)?)
    }
}

/// Strictly verifies that a candidate atomic transaction's retained authorities
/// all belong to `placement` and `router`, refusing any cross-placement
/// authority with
/// [`ForwardingPlacementError::CrossPlacementAtomicityUnsupported`] and any
/// forwarding-marked AMQP payload with
/// [`ForwardingPlacementError::ForwardingAtomicityUnsupported`] before any
/// Raft proposal or `Clock` read.
pub fn verify_atomic_transaction_scope(
    placement: &FixedPlacement,
    router: &PrimaryRouter,
    authorities: &[&PlacementBoundAuthority],
    amqp_payloads: &[&[u8]],
) -> Result<(), ForwardingClusterError> {
    placement
        .verify_router(router)
        .map_err(|error| map_resolution_error(ForwardingSide::Source, error))?;
    require_same_placement_atomic_scope(placement.transaction_placement(), authorities)?;
    for payload in amqp_payloads {
        reject_forwarding_in_atomic_transaction_amqp(payload)?;
    }
    Ok(())
}

async fn capture_ordinary_queue(
    fixed: &FixedPlacement,
    router: &PrimaryRouter,
    namespace: &NamespaceName,
    target: &EntityPath,
    side: ForwardingSide,
    deadline: Instant,
) -> Result<(PlacementBoundAuthority, usize, QuorumObservation), ForwardingClusterError> {
    let captured = fixed
        .capture_authority(
            router,
            namespace,
            target,
            TransactionTargetRole::QueueSend,
            deadline,
        )
        .await
        .map_err(|error| map_resolution_error(side, error))?;
    let admin = read_quorum(
        router,
        namespace,
        ReadQuery::AdminEntity(target.clone()),
        side,
        deadline,
    )
    .await?;
    let admin_obs = validate_read_result_fresh(side, &admin)?;
    ensure_same_observation_term(side, captured.observed_term(), admin_obs.observed_term())?;
    let max_message_bytes = extract_ordinary_queue_limit(admin.value, target, side)?;
    let validated_obs = validate_target_via_quorum(
        fixed,
        router,
        captured.authority(),
        TransactionTargetRole::QueueSend,
        side,
        deadline,
    )
    .await?;
    ensure_same_observation_term(
        side,
        captured.observed_term(),
        validated_obs.observed_term(),
    )?;
    Ok((captured.into_authority(), max_message_bytes, validated_obs))
}

async fn capture_ordinary_topic(
    fixed: &FixedPlacement,
    router: &PrimaryRouter,
    namespace: &NamespaceName,
    target: &EntityPath,
    side: ForwardingSide,
    deadline: Instant,
) -> Result<(PlacementBoundAuthority, usize, QuorumObservation), ForwardingClusterError> {
    let captured = fixed
        .capture_authority(
            router,
            namespace,
            target,
            TransactionTargetRole::TopicPublish,
            deadline,
        )
        .await
        .map_err(|error| map_resolution_error(side, error))?;
    let admin = read_quorum(
        router,
        namespace,
        ReadQuery::AdminEntity(target.clone()),
        side,
        deadline,
    )
    .await?;
    let admin_obs = validate_read_result_fresh(side, &admin)?;
    ensure_same_observation_term(side, captured.observed_term(), admin_obs.observed_term())?;
    let max_message_bytes = extract_ordinary_topic_limit(admin.value, target, side)?;
    let validated_obs = validate_target_via_quorum(
        fixed,
        router,
        captured.authority(),
        TransactionTargetRole::TopicPublish,
        side,
        deadline,
    )
    .await?;
    ensure_same_observation_term(
        side,
        captured.observed_term(),
        validated_obs.observed_term(),
    )?;
    Ok((captured.into_authority(), max_message_bytes, validated_obs))
}

async fn read_quorum(
    router: &PrimaryRouter,
    namespace: &NamespaceName,
    query: ReadQuery,
    side: ForwardingSide,
    deadline: Instant,
) -> Result<ReadResult, ForwardingClusterError> {
    router
        .read(namespace, query, deadline)
        .await
        .map_err(|error| map_resolution_error(side, PlacementResolutionError::Primary(error)))
}

async fn validate_target_via_quorum(
    fixed: &FixedPlacement,
    router: &PrimaryRouter,
    authority: &PlacementBoundAuthority,
    role: TransactionTargetRole,
    side: ForwardingSide,
    deadline: Instant,
) -> Result<QuorumObservation, ForwardingClusterError> {
    check_deadline(side, deadline)?;
    let query = ReadQuery::validate_transaction_target(authority.binding().clone(), role)
        .map_err(|error| map_resolution_error(side, PlacementResolutionError::Primary(error)))?;
    let result = read_quorum(router, fixed.namespace(), query, side, deadline).await?;
    let observation = validate_read_result_fresh(side, &result)?;
    match result.value {
        ReadValue::TransactionTargetValid => Ok(observation),
        _ => Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::Primary(PrimaryError::InvalidRead),
        }),
    }
}

fn extract_ordinary_queue_limit(
    value: ReadValue,
    target: &EntityPath,
    side: ForwardingSide,
) -> Result<usize, ForwardingClusterError> {
    let ReadValue::AdminEntry(entry) = value else {
        return Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::Primary(PrimaryError::InvalidRead),
        });
    };
    match entry {
        Some(AdminCatalogEntry::Queue(queue)) => {
            if &queue.path != target {
                return Err(ForwardingPlacementError::Fault {
                    side,
                    source: BrokerError::EntityMetadataCorrupt,
                }
                .into());
            }
            if queue.config.requires_session || queue.config.capacity != QueueCapacity::NonFinite {
                return Err(ForwardingPlacementError::UnsupportedProfile { side }.into());
            }
            Ok(queue.config.max_message_bytes)
        }
        Some(AdminCatalogEntry::Topic(_) | AdminCatalogEntry::FiniteTopic { .. }) => {
            Err(ForwardingPlacementError::WrongEntityKind {
                side,
                expected: EntityBindingKind::Queue,
                found: EntityBindingKind::Topic,
            }
            .into())
        }
        Some(AdminCatalogEntry::Subscription(_)) => {
            if side == ForwardingSide::Destination {
                Err(ForwardingPlacementError::IneligibleDestinationKind {
                    found: EntityBindingKind::Subscription,
                }
                .into())
            } else {
                Err(ForwardingPlacementError::WrongEntityKind {
                    side,
                    expected: EntityBindingKind::Queue,
                    found: EntityBindingKind::Subscription,
                }
                .into())
            }
        }
        None => Err(ForwardingPlacementError::StaleAuthority { side }.into()),
    }
}

fn extract_ordinary_topic_limit(
    value: ReadValue,
    target: &EntityPath,
    side: ForwardingSide,
) -> Result<usize, ForwardingClusterError> {
    let ReadValue::AdminEntry(entry) = value else {
        return Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::Primary(PrimaryError::InvalidRead),
        });
    };
    match entry {
        Some(AdminCatalogEntry::Topic(topic)) => {
            if &topic.path != target {
                return Err(ForwardingPlacementError::Fault {
                    side,
                    source: BrokerError::TopicTopologyCorrupt,
                }
                .into());
            }
            Ok(topic.config.max_message_bytes)
        }
        Some(AdminCatalogEntry::FiniteTopic { .. }) => {
            Err(ForwardingPlacementError::UnsupportedProfile { side }.into())
        }
        Some(AdminCatalogEntry::Queue(_)) => Err(ForwardingPlacementError::WrongEntityKind {
            side,
            expected: EntityBindingKind::Topic,
            found: EntityBindingKind::Queue,
        }
        .into()),
        Some(AdminCatalogEntry::Subscription(_)) => {
            if side == ForwardingSide::Destination {
                Err(ForwardingPlacementError::IneligibleDestinationKind {
                    found: EntityBindingKind::Subscription,
                }
                .into())
            } else {
                Err(ForwardingPlacementError::WrongEntityKind {
                    side,
                    expected: EntityBindingKind::Topic,
                    found: EntityBindingKind::Subscription,
                }
                .into())
            }
        }
        None => Err(ForwardingPlacementError::StaleAuthority { side }.into()),
    }
}

fn check_deadline(side: ForwardingSide, deadline: Instant) -> Result<(), ForwardingClusterError> {
    if Instant::now() >= deadline {
        return Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::Primary(PrimaryError::Unavailable),
        });
    }
    Ok(())
}

fn validate_read_result_fresh(
    side: ForwardingSide,
    result: &ReadResult,
) -> Result<QuorumObservation, ForwardingClusterError> {
    if result.term == 0 || result.read_index == 0 || result.applied_index < result.read_index {
        return Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::Primary(PrimaryError::Unavailable),
        });
    }
    Ok(QuorumObservation {
        observed_term: result.term,
        read_index: result.read_index,
        applied_index: result.applied_index,
    })
}

fn ensure_same_observation_term(
    side: ForwardingSide,
    observed_term: u64,
    current_term: u64,
) -> Result<(), ForwardingClusterError> {
    if observed_term == 0 || current_term != observed_term {
        return Err(ForwardingClusterError::Resolution {
            side,
            source: PlacementResolutionError::StaleQuorumTerm {
                observed_term,
                current_term,
            },
        });
    }
    Ok(())
}

fn map_resolution_error(
    side: ForwardingSide,
    error: PlacementResolutionError,
) -> ForwardingClusterError {
    match error {
        PlacementResolutionError::WrongNamespace => ForwardingClusterError::WrongNamespace,
        PlacementResolutionError::PlacementMismatch => {
            ForwardingClusterError::Placement(ForwardingPlacementError::PlacementMismatch { side })
        }
        PlacementResolutionError::Authority(tx_error) => {
            ForwardingClusterError::Placement(ForwardingPlacementError::from_side(side, tx_error))
        }
        PlacementResolutionError::Primary(PrimaryError::Read(BrokerError::StaleEntityBinding)) => {
            ForwardingClusterError::Placement(ForwardingPlacementError::StaleAuthority { side })
        }
        PlacementResolutionError::Primary(PrimaryError::Read(
            BrokerError::DeadLetterQueueIsReserved,
        )) => ForwardingClusterError::Placement(ForwardingPlacementError::ShadowAlias { side }),
        PlacementResolutionError::Primary(PrimaryError::Read(
            BrokerError::TransactionUnsupportedProfile,
        )) => {
            ForwardingClusterError::Placement(ForwardingPlacementError::UnsupportedProfile { side })
        }
        PlacementResolutionError::Primary(PrimaryError::Read(
            BrokerError::SubscriptionSendNotAllowed,
        )) => {
            ForwardingClusterError::Placement(ForwardingPlacementError::IneligibleDestinationKind {
                found: EntityBindingKind::Subscription,
            })
        }
        other => ForwardingClusterError::Resolution {
            side,
            source: other,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;
    use crate::consensus::Voter;

    fn voters(base_port: u16) -> [Voter; 3] {
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: SocketAddr::from(([127, 0, 0, 1], base_port + i as u16)),
        })
    }

    fn identity(cluster: &str, group: &str, ns: &str, base_port: u16) -> ConsensusIdentity {
        ConsensusIdentity::new(
            cluster.into(),
            group.into(),
            NamespaceName::new(ns).expect("ns"),
            voters(base_port),
        )
        .expect("identity")
    }

    #[test]
    fn cluster_placement_classifies_same_cross_foreign_and_conflicting_voters() {
        let src_id = identity("cluster-a", "group-1", "tenant", 19_100);
        let dst_same = src_id.clone();
        let dst_cross = identity("cluster-a", "group-2", "tenant", 19_200);
        let dst_foreign_ns = identity("cluster-a", "group-2", "other", 19_300);
        let dst_conflicting_voters = identity("cluster-a", "group-1", "tenant", 19_400);

        let same = ForwardingClusterPlacement::from_identities(src_id.clone(), dst_same)
            .expect("same placement");
        assert_eq!(same.topology(), ForwardingTopology::SamePlacement);

        let cross = ForwardingClusterPlacement::from_identities(src_id.clone(), dst_cross)
            .expect("cross placement");
        assert_eq!(cross.topology(), ForwardingTopology::CrossPlacement);

        assert!(matches!(
            ForwardingClusterPlacement::from_identities(src_id.clone(), dst_foreign_ns),
            Err(ForwardingClusterError::WrongNamespace)
        ));
        assert!(matches!(
            ForwardingClusterPlacement::from_identities(src_id, dst_conflicting_voters),
            Err(ForwardingClusterError::ConflictingGroupVoters)
        ));
    }

    #[test]
    fn quorum_observation_fences_stale_and_zero_terms() {
        let obs = QuorumObservation {
            observed_term: 4,
            read_index: 10,
            applied_index: 10,
        };
        assert!(obs.verify_current_term(ForwardingSide::Source, 4).is_ok());
        assert!(matches!(
            obs.verify_current_term(ForwardingSide::Source, 5),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Source,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term: 4,
                    current_term: 5,
                },
            })
        ));
        assert!(matches!(
            obs.verify_current_term(ForwardingSide::Destination, 0),
            Err(ForwardingClusterError::Resolution {
                side: ForwardingSide::Destination,
                source: PlacementResolutionError::StaleQuorumTerm {
                    observed_term: 4,
                    current_term: 0,
                },
            })
        ));
    }
}
