//! Fixed-group transaction placement resolution and quorum authority capture.
//!
//! Resolves the canonical namespace from the broker's verified immutable
//! [`ConsensusIdentity`] (cluster, group, namespace, sorted three voters) and
//! pairs its canonical fingerprint with retained [`EntityBinding`]s captured
//! through [`PrimaryRouter`] quorum reads.
//!
//! This module does not change wire/durable formats, default routing, or
//! production startup, and never treats a placement fingerprint or quorum
//! capture as peer authentication, store continuity proof, or a write lease.

use domain::{
    AdminCatalogEntry, AdminCatalogError, BrokerError, CommandKind, EntityBinding, EntityPath,
    NamespaceName, PlacementBoundAuthority, PlacementGroupTransaction, SubscriptionConfig,
    SubscriptionName, TransactionPlacement, TransactionPlacementError, TransactionTargetRole,
};
use thiserror::Error;
use tokio::time::Instant;

use super::{
    ConsensusIdentity,
    driver::{
        application::ApplicationResult,
        primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadValue},
    },
};

/// Errors produced while resolving fixed-group placement, capturing quorum
/// authority, or checking forwarding scope/deadlines.
#[derive(Debug, Error)]
pub enum PlacementResolutionError {
    #[error("immutable consensus placement identity is missing")]
    MissingPlacement,
    #[error("namespace does not belong to this immutable placement group")]
    WrongNamespace,
    #[error("cluster or group differs from the immutable placement identity")]
    GroupMismatch,
    #[error("voter identity differs from the immutable placement identity")]
    VoterMismatch,
    #[error("placement fingerprint differs from the immutable placement identity")]
    PlacementMismatch,
    #[error(
        "quorum authority observed in term {observed_term} does not match current term {current_term}"
    )]
    StaleQuorumTerm {
        observed_term: u64,
        current_term: u64,
    },
    #[error("placement-bound forwarding intent requires at least one explicit authority")]
    EmptyIntent,
    #[error(transparent)]
    Authority(TransactionPlacementError),
    #[error(transparent)]
    Primary(#[from] PrimaryError),
}

impl From<TransactionPlacementError> for PlacementResolutionError {
    fn from(error: TransactionPlacementError) -> Self {
        match error {
            TransactionPlacementError::WrongNamespace => Self::WrongNamespace,
            TransactionPlacementError::PlacementMismatch => Self::PlacementMismatch,
            other => Self::Authority(other),
        }
    }
}

impl PlacementResolutionError {
    /// Returns `true` for verified catalog/metadata corruption or storage I/O
    /// faults, separate from clean stale, cross-scope, or availability refusals.
    pub fn is_infrastructure_fault(&self) -> bool {
        match self {
            Self::Authority(error) => error.is_infrastructure_fault(),
            Self::Primary(PrimaryError::Read(error)) => is_broker_infrastructure_fault(error),
            Self::Primary(PrimaryError::Catalog(
                AdminCatalogError::CorruptCatalog | AdminCatalogError::Storage(_),
            )) => true,
            _ => false,
        }
    }

    /// Returns `true` when the request definitely did not enter primary mutation
    /// admission. Returns `false` for [`PrimaryError::Unknown`], where a
    /// mutation may already have committed or applied and must not be
    /// automatically resubmitted or treated as rolled back.
    pub fn is_definite_non_admission(&self) -> bool {
        !matches!(self, Self::Primary(PrimaryError::Unknown))
    }
}

fn is_broker_infrastructure_fault(error: &BrokerError) -> bool {
    matches!(
        error,
        BrokerError::Storage(_)
            | BrokerError::Codec(_)
            | BrokerError::Identifier(_)
            | BrokerError::EntityMetadataCorrupt
            | BrokerError::TopicTopologyCorrupt
            | BrokerError::DanglingSubscription { .. }
            | BrokerError::DanglingIndexEntry { .. }
            | BrokerError::MalformedIndexKey
            | BrokerError::CapacityStateCorrupt
            | BrokerError::CapacityArithmeticCorrupt
            | BrokerError::CapacityUsageMissing
            | BrokerError::CapacityWriterUnusable
            | BrokerError::CapacityMessageUnsupported { .. }
    )
}

/// Verified immutable fixed-group placement derived from [`ConsensusIdentity`].
///
/// The canonical fingerprint ties placement to the verified cluster, group,
/// namespace, and sorted three voters; it is not proof of peer authentication
/// or physical store continuity. Fresh allocation must use a new group ID rather
/// than rebootstrapping an old group ID after discarding stores, and only reopen
/// of validated original replica custody preserves identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FixedPlacement {
    identity: ConsensusIdentity,
    placement: TransactionPlacement,
}

impl FixedPlacement {
    /// Derives immutable transaction placement from a verified [`ConsensusIdentity`].
    pub fn from_identity(identity: ConsensusIdentity) -> Self {
        let placement =
            TransactionPlacement::new(identity.namespace().clone(), identity.fingerprint());
        Self {
            identity,
            placement,
        }
    }

    /// Derives immutable transaction placement from an existing [`PrimaryRouter`].
    pub fn from_router(router: &PrimaryRouter) -> Self {
        Self::from_identity(router.placement().clone())
    }

    /// Resolves canonical namespace placement at authenticated ingress from the
    /// broker's configured namespace and persisted fixed [`ConsensusIdentity`].
    ///
    /// Missing placement metadata or a foreign namespace refuses before any
    /// quorum read or mutation; no caller-supplied group or fallback exists.
    pub fn resolve_ingress(
        configured_namespace: &NamespaceName,
        persisted: Option<&ConsensusIdentity>,
    ) -> Result<Self, PlacementResolutionError> {
        let identity = persisted.ok_or(PlacementResolutionError::MissingPlacement)?;
        if identity.namespace() != configured_namespace {
            return Err(PlacementResolutionError::WrongNamespace);
        }
        Ok(Self::from_identity(identity.clone()))
    }

    pub fn identity(&self) -> &ConsensusIdentity {
        &self.identity
    }

    pub fn transaction_placement(&self) -> &TransactionPlacement {
        &self.placement
    }

    pub fn namespace(&self) -> &NamespaceName {
        self.identity.namespace()
    }

    pub fn fingerprint(&self) -> &[u8; 32] {
        self.placement.fingerprint()
    }

    /// Verifies exact immutable identity agreement (namespace, cluster/group,
    /// sorted voter IDs and endpoints, and canonical fingerprint).
    pub fn verify_identity(
        &self,
        other: &ConsensusIdentity,
    ) -> Result<(), PlacementResolutionError> {
        if self.identity.namespace() != other.namespace() {
            return Err(PlacementResolutionError::WrongNamespace);
        }
        if self.identity.cluster() != other.cluster() || self.identity.group() != other.group() {
            return Err(PlacementResolutionError::GroupMismatch);
        }
        if self.identity.voters() != other.voters() {
            return Err(PlacementResolutionError::VoterMismatch);
        }
        if self.placement.fingerprint() != &other.fingerprint() {
            return Err(PlacementResolutionError::PlacementMismatch);
        }
        Ok(())
    }

    /// Verifies that `router` serves this exact immutable placement.
    pub fn verify_router(&self, router: &PrimaryRouter) -> Result<(), PlacementResolutionError> {
        self.verify_identity(router.placement())
    }

    /// Verifies that `namespace` matches this fixed group's canonical namespace.
    pub fn verify_namespace(
        &self,
        namespace: &NamespaceName,
    ) -> Result<(), PlacementResolutionError> {
        self.placement.check_namespace(namespace)?;
        Ok(())
    }

    /// Verifies that `authority` belongs to this exact immutable placement group.
    pub fn verify_authority(
        &self,
        authority: &PlacementBoundAuthority,
    ) -> Result<(), PlacementResolutionError> {
        authority.require_placement(&self.placement)?;
        Ok(())
    }

    /// Captures placement-bound authority for `target` via one typed quorum read
    /// (`ReadQuery::BindEntity`) routed through `router` under the caller's
    /// original `deadline`.
    ///
    /// Rejects mismatched router placement, foreign namespace, shadow aliases,
    /// non-canonical target shapes, and kind mismatches before mutation. Capture
    /// is not a write lease and confers no authority across a leader change.
    pub async fn capture_authority(
        &self,
        router: &PrimaryRouter,
        namespace: &NamespaceName,
        target: &EntityPath,
        role: TransactionTargetRole,
        deadline: Instant,
    ) -> Result<QuorumBoundAuthority, PlacementResolutionError> {
        self.verify_router(router)?;
        self.verify_namespace(namespace)?;
        role.validate_target_path(target)?;

        let result = router
            .read(namespace, ReadQuery::BindEntity(target.clone()), deadline)
            .await?;
        if result.term == 0 || result.read_index == 0 || result.applied_index < result.read_index {
            return Err(PlacementResolutionError::Primary(PrimaryError::Unavailable));
        }
        let ReadValue::Binding(binding) = result.value else {
            return Err(PlacementResolutionError::Primary(PrimaryError::InvalidRead));
        };
        let authority = self.placement.bind_authority(binding)?;
        authority.require_target(target)?;
        if authority.is_shadow() {
            return Err(TransactionPlacementError::ShadowAlias.into());
        }
        let expected = role.expected_kind();
        if authority.kind() != expected {
            return Err(TransactionPlacementError::WrongEntityKind {
                expected,
                found: authority.kind(),
            }
            .into());
        }
        Ok(QuorumBoundAuthority {
            authority,
            observed_term: result.term,
            read_index: result.read_index,
            applied_index: result.applied_index,
        })
    }

    /// Captures and verifies inherited topic-to-subscription placement through
    /// typed quorum reads (`AdminSubscription` + parent and child `BindEntity`)
    /// under the caller's original `deadline`.
    ///
    /// Proves that the subscription exists as a canonical member of the live
    /// parent topic, carries an ordinary non-session backing/shadow profile, and
    /// inherits this exact immutable placement. Does not freeze topic membership
    /// for later transactional publication.
    pub async fn capture_inherited_subscription(
        &self,
        router: &PrimaryRouter,
        namespace: &NamespaceName,
        topic: &EntityPath,
        name: &SubscriptionName,
        deadline: Instant,
    ) -> Result<QuorumInheritedSubscription, PlacementResolutionError> {
        self.verify_router(router)?;
        self.verify_namespace(namespace)?;
        TransactionTargetRole::TopicPublish.validate_target_path(topic)?;
        let child = topic
            .subscription(name)
            .map_err(|_| TransactionPlacementError::InvalidTargetPath)?;
        TransactionTargetRole::SubscriptionSettle.validate_target_path(&child)?;

        let admin = router
            .read(
                namespace,
                ReadQuery::AdminSubscription {
                    topic: topic.clone(),
                    name: name.clone(),
                },
                deadline,
            )
            .await?;
        if admin.term == 0 || admin.read_index == 0 || admin.applied_index < admin.read_index {
            return Err(PlacementResolutionError::Primary(PrimaryError::Unavailable));
        }
        let ReadValue::AdminEntry(entry) = admin.value else {
            return Err(PlacementResolutionError::Primary(PrimaryError::InvalidRead));
        };
        let Some(AdminCatalogEntry::Subscription(sub)) = entry else {
            return Err(PlacementResolutionError::Primary(PrimaryError::Read(
                BrokerError::SubscriptionNotFound,
            )));
        };
        if &sub.topic != topic || &sub.name != name || sub.path != child {
            return Err(TransactionPlacementError::Fault(BrokerError::TopicTopologyCorrupt).into());
        }
        if sub.config.requires_session {
            return Err(TransactionPlacementError::UnsupportedProfile.into());
        }

        let parent = self
            .capture_authority(
                router,
                namespace,
                topic,
                TransactionTargetRole::TopicPublish,
                deadline,
            )
            .await?;
        ensure_same_quorum_term(admin.term, parent.observed_term())?;
        let subscription = self
            .capture_authority(
                router,
                namespace,
                &child,
                TransactionTargetRole::SubscriptionSettle,
                deadline,
            )
            .await?;
        ensure_same_quorum_term(parent.observed_term(), subscription.observed_term())?;
        let dead_letter_shadow = child
            .dead_letter_queue()
            .map_err(|error| TransactionPlacementError::Fault(error.into()))?;

        Ok(QuorumInheritedSubscription {
            parent,
            subscription,
            config: sub.config,
            dead_letter_shadow,
        })
    }

    /// Forwards one retained-authority mutation through `router` carrying the
    /// exact unchanged [`EntityBinding`] and the caller's original admission
    /// `deadline`.
    ///
    /// Refuses cross-group routers, foreign/mismatched authority, shadow
    /// aliases, and already-expired deadlines as definite non-admission before
    /// routing. The live primary still proves current-term quorum authority and
    /// revalidates the binding at indexed apply.
    pub async fn propose_with_authority(
        &self,
        router: &PrimaryRouter,
        authority: &PlacementBoundAuthority,
        kind: CommandKind,
        deadline: Instant,
    ) -> Result<ApplicationResult, PlacementResolutionError> {
        self.verify_router(router)?;
        self.verify_authority(authority)?;
        if authority.is_shadow() {
            return Err(TransactionPlacementError::ShadowAlias.into());
        }
        if Instant::now() >= deadline {
            return Err(PlacementResolutionError::Primary(PrimaryError::Unavailable));
        }
        Ok(router
            .propose_bound(authority.binding().clone(), kind, deadline)
            .await?)
    }

    /// Validates one explicit retained transaction target against the live
    /// primary's quorum-fenced, caught-up indexed state without touching `Clock`
    /// or mutating storage.
    pub async fn validate_transaction_target(
        &self,
        router: &PrimaryRouter,
        authority: &PlacementBoundAuthority,
        role: TransactionTargetRole,
        deadline: Instant,
    ) -> Result<(), PlacementResolutionError> {
        self.verify_router(router)?;
        self.verify_authority(authority)?;
        if authority.is_shadow() {
            return Err(TransactionPlacementError::ShadowAlias.into());
        }
        if authority.kind() != role.expected_kind() {
            return Err(TransactionPlacementError::WrongEntityKind {
                expected: role.expected_kind(),
                found: authority.kind(),
            }
            .into());
        }
        role.validate_target_path(authority.target())?;
        if Instant::now() >= deadline {
            return Err(PlacementResolutionError::Primary(PrimaryError::Unavailable));
        }
        let query = ReadQuery::validate_transaction_target(authority.binding().clone(), role)?;
        match router.read(self.namespace(), query, deadline).await?.value {
            ReadValue::TransactionTargetValid => Ok(()),
            _ => Err(PlacementResolutionError::Primary(PrimaryError::InvalidRead)),
        }
    }

    /// Submits one immutable placement-group transaction (V17) through `router`
    /// carrying the caller's original monotonic admission `deadline`.
    ///
    /// Refuses cross-group routers, mismatched placement scope, and already-
    /// expired deadlines as definite non-admission before routing.
    pub async fn propose_transaction(
        &self,
        router: &PrimaryRouter,
        transaction: PlacementGroupTransaction,
        deadline: Instant,
    ) -> Result<ApplicationResult, PlacementResolutionError> {
        self.verify_router(router)?;
        self.placement.check_same(transaction.placement())?;
        if Instant::now() >= deadline {
            return Err(PlacementResolutionError::Primary(PrimaryError::Unavailable));
        }
        Ok(router.propose_transaction(transaction, deadline).await?)
    }
}

/// Placement-bound authority captured via a typed quorum read
/// (`ReadQuery::BindEntity`).
///
/// Capturing this value is NOT a write lease and does NOT renew commit authority
/// across a leader/term change. Callers carrying the retained
/// [`PlacementBoundAuthority`] across a leader change still depend on the new
/// leader proving its own current-term quorum authority before commit/apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuorumBoundAuthority {
    authority: PlacementBoundAuthority,
    observed_term: u64,
    read_index: u64,
    applied_index: u64,
}

impl QuorumBoundAuthority {
    pub fn authority(&self) -> &PlacementBoundAuthority {
        &self.authority
    }

    pub fn into_authority(self) -> PlacementBoundAuthority {
        self.authority
    }

    pub fn placement(&self) -> &TransactionPlacement {
        self.authority.placement()
    }

    pub fn binding(&self) -> &EntityBinding {
        self.authority.binding()
    }

    pub fn observed_term(&self) -> u64 {
        self.observed_term
    }

    pub fn read_index(&self) -> u64 {
        self.read_index
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    /// Proves that this quorum capture was observed in `current_term`, refusing
    /// stale-term observations after a leader change.
    pub fn verify_current_term(&self, current_term: u64) -> Result<(), PlacementResolutionError> {
        if current_term == 0 || self.observed_term != current_term {
            return Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term: self.observed_term,
                current_term,
            });
        }
        Ok(())
    }

    /// Verifies that an applied mutation result did not come from an older term
    /// than this quorum capture.
    pub fn verify_applied_result(
        &self,
        result: &ApplicationResult,
    ) -> Result<(), PlacementResolutionError> {
        if result.term == 0 || result.term < self.observed_term {
            return Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term: self.observed_term,
                current_term: result.term,
            });
        }
        Ok(())
    }
}

/// Verified parent-topic and child-subscription quorum captures sharing one
/// immutable fixed-group placement, together with the child's dead-letter
/// shadow path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuorumInheritedSubscription {
    parent: QuorumBoundAuthority,
    subscription: QuorumBoundAuthority,
    config: SubscriptionConfig,
    dead_letter_shadow: EntityPath,
}

impl QuorumInheritedSubscription {
    pub fn placement(&self) -> &TransactionPlacement {
        self.parent.placement()
    }

    pub fn parent(&self) -> &QuorumBoundAuthority {
        &self.parent
    }

    pub fn subscription(&self) -> &QuorumBoundAuthority {
        &self.subscription
    }

    pub fn config(&self) -> SubscriptionConfig {
        self.config
    }

    pub fn dead_letter_shadow(&self) -> &EntityPath {
        &self.dead_letter_shadow
    }

    /// Proves that both parent and child quorum captures belong to `current_term`.
    pub fn verify_current_term(&self, current_term: u64) -> Result<(), PlacementResolutionError> {
        self.parent.verify_current_term(current_term)?;
        self.subscription.verify_current_term(current_term)
    }
}

/// Narrow placement-bound forwarding contract carrying one immutable
/// [`TransactionPlacement`], one or more unchanged explicit
/// [`PlacementBoundAuthority`] entries in that same placement, and the caller's
/// original admission deadline.
///
/// Forwarding may shorten the admission deadline via [`Self::shorten_deadline`]
/// and may never extend it or mutate any retained [`EntityBinding`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementBoundIntent {
    placement: TransactionPlacement,
    authorities: Vec<PlacementBoundAuthority>,
    deadline: Instant,
}

impl PlacementBoundIntent {
    /// Constructs a same-placement forwarding intent, refusing empty authority
    /// sets, cross-namespace/cross-group authorities, and direct shadow aliases.
    pub fn new(
        placement: TransactionPlacement,
        authorities: Vec<PlacementBoundAuthority>,
        deadline: Instant,
    ) -> Result<Self, PlacementResolutionError> {
        if authorities.is_empty() {
            return Err(PlacementResolutionError::EmptyIntent);
        }
        for authority in &authorities {
            authority.require_placement(&placement)?;
            if authority.is_shadow() {
                return Err(TransactionPlacementError::ShadowAlias.into());
            }
        }
        Ok(Self {
            placement,
            authorities,
            deadline,
        })
    }

    pub fn placement(&self) -> &TransactionPlacement {
        &self.placement
    }

    pub fn authorities(&self) -> &[PlacementBoundAuthority] {
        &self.authorities
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Forwarding may only tighten the original admission deadline, never extend it.
    #[must_use]
    pub fn shorten_deadline(mut self, bound: Instant) -> Self {
        self.deadline = self.deadline.min(bound);
        self
    }

    pub fn is_expired(&self, now: Instant) -> bool {
        now >= self.deadline
    }

    /// Verifies that `router` serves this intent's exact immutable placement.
    pub fn verify_router(&self, router: &PrimaryRouter) -> Result<(), PlacementResolutionError> {
        let router_placement = FixedPlacement::from_router(router);
        router_placement
            .transaction_placement()
            .check_same(&self.placement)?;
        Ok(())
    }
}

fn ensure_same_quorum_term(
    observed_term: u64,
    current_term: u64,
) -> Result<(), PlacementResolutionError> {
    if observed_term == 0 || current_term != observed_term {
        return Err(PlacementResolutionError::StaleQuorumTerm {
            observed_term,
            current_term,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_term_quorum_observations_fail_fast() {
        assert!(ensure_same_quorum_term(3, 3).is_ok());
        assert!(matches!(
            ensure_same_quorum_term(3, 4),
            Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term: 3,
                current_term: 4,
            })
        ));
        assert!(matches!(
            ensure_same_quorum_term(4, 3),
            Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term: 4,
                current_term: 3,
            })
        ));
        assert!(matches!(
            ensure_same_quorum_term(0, 0),
            Err(PlacementResolutionError::StaleQuorumTerm {
                observed_term: 0,
                current_term: 0,
            })
        ));
    }
}
