use domain::{
    CommandOutcome, IndexedApplyOutcome, LeaseProposal,
    admission::{Lease, LeaseAction, Member, NamespaceBudget, NamespaceRate},
};

use super::{
    ApplicationResult, Instant, Intent, PrimaryError, PrimaryRouter, TransactionPlacement,
};

/// Trusted provisioning over the complete fixed set of namespace placements.
/// Reconnect with the same manifest after restart. The handle is only a route:
/// no balance or successful grant is cached here.
pub struct NamespaceLeases {
    root: PrimaryRouter,
    members: Vec<Member>,
    rated: Option<Vec<PrimaryRouter>>,
}

impl NamespaceLeases {
    /// Each member must start with the same immutable manifest as its first
    /// application original. A partial bootstrap can only be retried exactly.
    pub async fn provision(
        routers: &[PrimaryRouter],
        slots: u64,
        deadline: Instant,
    ) -> Result<Self, PrimaryError> {
        Self::provision_inner(routers, slots, None, deadline).await
    }

    /// Bind the fixed-window policy to the same immutable genesis on every
    /// member. Reconnecting verifies the policy; it cannot refill the window.
    pub async fn provision_rated(
        routers: &[PrimaryRouter],
        slots: u64,
        rate: NamespaceRate,
        deadline: Instant,
    ) -> Result<Self, PrimaryError> {
        Self::provision_inner(routers, slots, Some(rate), deadline).await
    }

    /// Composition check only. Every admitted mutation still needs the
    /// committed borrower lease and rate decision at indexed apply.
    pub fn rated_routes(&self) -> Option<&[PrimaryRouter]> {
        self.rated.as_deref()
    }

    async fn provision_inner(
        routers: &[PrimaryRouter],
        slots: u64,
        rate: Option<NamespaceRate>,
        deadline: Instant,
    ) -> Result<Self, PrimaryError> {
        let mut ordered: Vec<_> = routers.iter().collect();
        ordered.sort_by_key(|r| r.placement().fingerprint());
        let root = ordered.first().ok_or(PrimaryError::PlacementMismatch)?;
        let members: Vec<_> = ordered
            .iter()
            .map(|r| r.placement().fingerprint())
            .collect();
        let budget = NamespaceBudget {
            members: members.clone(),
            slots,
        };
        if !budget.valid()
            || rate.is_some_and(|r| !r.valid(members.len()))
            || ordered.iter().any(|r| r.namespace() != root.namespace())
        {
            return Err(PrimaryError::PlacementMismatch);
        }
        let routes = Self {
            root: (*root).clone(),
            members,
            rated: rate.map(|_| routers.to_vec()),
        };
        let action = match rate {
            Some(policy) => LeaseAction::ProvisionRated(budget, policy),
            None => LeaseAction::Provision(budget),
        };
        for (index, router) in ordered.into_iter().enumerate() {
            let result = routes
                .commit(router, action.clone(), deadline)
                .await
                .map_err(|e| if index == 0 { e } else { PrimaryError::Unknown })?;
            Self::receipt(&result)?;
        }
        Ok(routes)
    }

    async fn commit(
        &self,
        router: &PrimaryRouter,
        action: LeaseAction,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let member = router.placement().fingerprint();
        if !self.members.contains(&member) {
            return Err(PrimaryError::PlacementMismatch);
        }
        let placement = TransactionPlacement::new(router.namespace().clone(), member);
        router.check_private_forwarding_placement(&placement)?;
        let proposal = LeaseProposal::new(placement, self.members[0], action);
        router
            .mutate(Intent::Lease(Box::new(proposal)), deadline)
            .await
    }

    fn receipt(result: &ApplicationResult) -> Result<u64, PrimaryError> {
        match &result.outcome {
            IndexedApplyOutcome::Applied(CommandOutcome::NamespaceLeaseCommitted { live }) => {
                Ok(*live)
            }
            IndexedApplyOutcome::Refused(e) => Err(PrimaryError::Read(e.clone())),
            _ => Err(PrimaryError::Unknown),
        }
    }

    /// A failed second leg retains the full reservation. Retry the identical
    /// epoch or reclaim it after expiry, never synthesize a replacement.
    pub async fn acquire(
        &self,
        borrower: &PrimaryRouter,
        lease: Lease,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let member = borrower.placement().fingerprint();
        let reserved = self
            .commit(&self.root, LeaseAction::Reserve(member, lease), deadline)
            .await?;
        if matches!(reserved.outcome, IndexedApplyOutcome::Refused(_)) {
            return Ok(reserved);
        }
        Self::receipt(&reserved)?;
        self.commit(borrower, LeaseAction::Install(lease), deadline)
            .await
            .map_err(|_| PrimaryError::Unknown)
    }

    /// The borrower's *committed* close supplies the remaining live count.
    /// Repeating after more settlements can return further unused slots.
    pub async fn reclaim(
        &self,
        borrower: &PrimaryRouter,
        lease: Lease,
        deadline: Instant,
    ) -> Result<ApplicationResult, PrimaryError> {
        let member = borrower.placement().fingerprint();
        let checked = self
            .commit(&self.root, LeaseAction::Verify(member, lease), deadline)
            .await?;
        if matches!(checked.outcome, IndexedApplyOutcome::Refused(_)) {
            return Ok(checked);
        }
        Self::receipt(&checked)?;
        let closed = self
            .commit(borrower, LeaseAction::Close(lease), deadline)
            .await?;
        if matches!(closed.outcome, IndexedApplyOutcome::Refused(_)) {
            return Ok(closed);
        }
        let live = Self::receipt(&closed)?;
        self.commit(
            &self.root,
            LeaseAction::Return(member, lease, live),
            deadline,
        )
        .await
        .map_err(|_| PrimaryError::Unknown)
    }
}
