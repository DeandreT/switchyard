use std::sync::Arc;

use auth::policy_admin::NamespacePolicyRecord;
use domain::{
    IndexedWriter, ManagedProposal, ReplicatedProposal, TransactionPlacement,
    keys::{
        TAG_FORWARDING_DESTINATION_LEDGER, TAG_FORWARDING_DESTINATION_RECEIPT,
        TAG_FORWARDING_OUTBOX_LEDGER, TAG_FORWARDING_OUTBOX_RECORD, TAG_NAMESPACE_POLICY,
    },
    legacy_content::validate_legacy_content,
    snapshot_validation::{validate_complete_state, validate_complete_state_with_namespace_policy},
};
use storage::StateStore;

use super::{
    ApplicationError,
    composition::{F2View, Hub},
    managed_policy::ManagedPolicyProfile,
};
use crate::{
    CommittedReplay, Journal,
    consensus::{ConsensusIdentity, ConsensusStore, EntryKind, RetainedLogLimits, entry_kind},
};

/// Entire physical image is inspected before its F2-filtered view is entrusted
/// to the unchanged ordinary ConsensusStore opener. This token never escapes.
pub(super) struct Validated {
    store: ConsensusStore<F2View>,
    hub: Hub,
    actual: u64,
    max_applied_time: domain::Timestamp,
}
impl Validated {
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub fn store(&self) -> &ConsensusStore<F2View> {
        &self.store
    }

    pub fn consume(self) -> (ConsensusStore<F2View>, Hub, u64, domain::Timestamp) {
        (self.store, self.hub, self.actual, self.max_applied_time)
    }
}

pub(super) fn open(
    hub: &Hub,
    identity: ConsensusIdentity,
    local: u64,
    retained: RetainedLogLimits,
    fresh: bool,
) -> Result<Validated, ApplicationError> {
    open_core(hub, identity, local, retained, fresh, None)
}

pub(super) fn open_managed(
    hub: &Hub,
    identity: ConsensusIdentity,
    local: u64,
    retained: RetainedLogLimits,
    fresh: bool,
    profile: &ManagedPolicyProfile,
) -> Result<Validated, ApplicationError> {
    open_core(hub, identity, local, retained, fresh, Some(profile))
}

fn open_core(
    hub: &Hub,
    identity: ConsensusIdentity,
    local: u64,
    retained: RetainedLogLimits,
    fresh: bool,
    managed: Option<&ManagedPolicyProfile>,
) -> Result<Validated, ApplicationError> {
    let rows = hub.image()?;
    if fresh {
        if !rows.is_empty() {
            return Err(ApplicationError::Corrupt(
                "fresh mode requires physically empty backend",
            ));
        }
        let store = if managed.is_some() {
            ConsensusStore::bootstrap_managed(hub.f2(), identity, local, retained)?
        } else {
            ConsensusStore::bootstrap(hub.f2(), identity, local, retained)?
        };
        return Ok(Validated {
            store,
            hub: hub.clone(),
            actual: 0,
            max_applied_time: domain::Timestamp::UNIX_EPOCH,
        });
    }
    for (k, _) in &rows {
        match k[0] {
            0..=0x11 | 0xf1 | 0xf2 => {}
            TAG_NAMESPACE_POLICY if managed.is_some() => {}
            TAG_FORWARDING_OUTBOX_LEDGER
            | TAG_FORWARDING_OUTBOX_RECORD
            | TAG_FORWARDING_DESTINATION_LEDGER
            | TAG_FORWARDING_DESTINATION_RECEIPT
            | domain::keys::TAG_NAMESPACE_LEASE
                if managed.is_none() => {}
            0xf0 => crate::journal::validate_snapshot_namespace(k)?,
            _ => {
                return Err(ApplicationError::Corrupt(
                    "unowned physical row or closed capacity fence",
                ));
            }
        }
    }
    let legacy_domain_rows: Vec<_> = rows.iter().filter(|(k, _)| k[0] <= 0x11).cloned().collect();
    let domain_rows: Vec<_> = rows
        .iter()
        .filter(|(k, _)| k[0] <= 0x11 || (managed.is_some() && k[0] == TAG_NAMESPACE_POLICY))
        .cloned()
        .collect();

    let mut observed_policy: Option<Arc<NamespacePolicyRecord>> = None;
    let domain = if let Some(profile) = managed {
        let expected_namespace = identity.namespace().clone();
        let expected_authority = profile.authority().clone();
        validate_complete_state_with_namespace_policy(&domain_rows, |ns, raw| {
            if ns != &expected_namespace {
                return Err("foreign namespace policy row");
            }
            let record = NamespacePolicyRecord::decode(raw)
                .map_err(|_| "namespace policy record is invalid or noncanonical")?;
            if record.authority() != &expected_authority {
                return Err("namespace policy authority does not match placement");
            }
            observed_policy = Some(Arc::new(record));
            Ok(())
        })
        .map_err(|e| ApplicationError::Validation(e.to_string()))?
    } else {
        validate_complete_state(&domain_rows)
            .map_err(|e| ApplicationError::Validation(e.to_string()))?
    };

    validate_legacy_content(&legacy_domain_rows)
        .map_err(|e| ApplicationError::Validation(e.to_string()))?;
    for (k, _) in &legacy_domain_rows {
        if k[0] != 0 {
            let (ns, _) = domain::keys::entity_scope_parts(k)
                .ok_or(ApplicationError::Corrupt("invalid domain scope"))?;
            if ns != identity.namespace().as_str() {
                return Err(ApplicationError::Corrupt("foreign domain namespace"));
            }
        }
    }
    let readonly = hub.readonly();
    let expected_placement =
        TransactionPlacement::new(identity.namespace().clone(), identity.fingerprint());
    domain::capacity_fence::check_recovery(&readonly)
        .map_err(|e| ApplicationError::Validation(e.to_string()))?;
    // Read-only open routines validate every exact F0/F1 record; no replay is
    // performed and no writable domain capability is supplied to these owners.
    let journal = Journal::open(readonly.clone())?;
    let version = IndexedWriter::persisted_owner_version(&readonly)?;
    if journal.snapshot_anchor()?.is_some()
        || version.is_some_and(|v| v != 1 && (managed.is_some() || v != 3))
    {
        return Err(ApplicationError::Corrupt(
            "anchored application ownership is unsupported",
        ));
    }

    let (a, j, l) = if managed.is_some() {
        let writer = IndexedWriter::open(readonly.clone())?;
        let applied = writer.applied_index()?;
        let committed = journal.committed_index()?;
        let last_appended = journal.last_appended_index()?;
        if applied > committed || committed > last_appended {
            return Err(ApplicationError::Corrupt(
                "managed journal/checkpoint frontiers out of order",
            ));
        }
        let mut latest_applied = None;
        for ordinal in 1..=committed {
            let key = crate::journal::entry_key(ordinal);
            let bytes = readonly
                .get(&key)?
                .ok_or(ApplicationError::Corrupt("missing managed F0 original"))?;
            let decoded = crate::journal::decode_entry(&key, &bytes)?;
            let proposal = ManagedProposal::decode(decoded.payload())?;
            if proposal.namespace() != identity.namespace() {
                return Err(ApplicationError::Corrupt("foreign managed F0 namespace"));
            }
            if ordinal == applied {
                latest_applied = Some(proposal);
            }
        }
        if applied > 0 {
            let latest = latest_applied.ok_or(ApplicationError::Corrupt(
                "missing latest applied managed proposal",
            ))?;
            writer.verify_latest_managed(&latest)?;
        }
        (applied, committed, last_appended)
    } else {
        let replay = CommittedReplay::open(readonly.clone())?;
        replay.validate_forwarding_placement(&expected_placement)?;
        (
            replay.applied_index()?,
            replay.committed_index()?,
            replay.last_appended_index()?,
        )
    };

    if a == 0 && !domain_rows.is_empty() {
        return Err(ApplicationError::Corrupt(
            "unindexed populated domain state",
        ));
    }
    // F1 with no Clock/domain rows IS valid: a first refusal or no-effect apply
    // atomically publishes its checkpoint, without inventing a Clock write.
    let store = if managed.is_some() {
        ConsensusStore::open_managed(hub.f2(), identity, local, retained)?
    } else {
        ConsensusStore::open(hub.f2(), identity, local, retained)?
    };
    let mut ordinal = 0;
    let mut actual = 0;
    let mut max_applied_time = domain::Timestamp::UNIX_EPOCH;
    let mut blocked = false;
    let mut provisioned = false;
    for r in 1..=store.hard_state()?.commit {
        let entry = store
            .read_entries(r, 1)?
            .pop()
            .ok_or(ApplicationError::Corrupt("missing committed F2"))?;
        if entry_kind(&entry) == EntryKind::Proposal {
            ordinal += 1;
            let issued_at = if managed.is_some() {
                let proposal = ManagedProposal::decode(&entry.data)?;
                proposal.issued_at()
            } else {
                let proposal = ReplicatedProposal::decode(&entry.data)?;
                if ordinal == 1
                    && a >= 1
                    && let ReplicatedProposal::Lease(p) = &proposal
                {
                    provisioned = p.action().genesis().is_some();
                    if provisioned {
                        domain::admission::validate_genesis(&readonly, p.action())?;
                    }
                }
                proposal
                    .check_placement(&expected_placement)
                    .map_err(|_| ApplicationError::Corrupt("foreign transaction placement"))?;
                proposal.issued_at()
            };
            if ordinal <= l {
                let key = crate::journal::entry_key(ordinal);
                let bytes = readonly
                    .get(&key)?
                    .ok_or(ApplicationError::Corrupt("missing F0 original"))?;
                if crate::journal::decode_entry(&key, &bytes)?.payload() != entry.data.as_ref() {
                    return Err(ApplicationError::Corrupt(
                        "F0 conflicts with exact committed F2 original",
                    ));
                }
            }
            if ordinal > a {
                blocked = true;
            } else {
                max_applied_time = max_applied_time.max(issued_at);
            }
        }
        if !blocked {
            actual = r;
        }
    }
    if provisioned != (version == Some(3))
        || provisioned
            != rows
                .iter()
                .any(|(k, _)| k[0] == domain::keys::TAG_NAMESPACE_LEASE)
    {
        return Err(ApplicationError::Corrupt(
            "namespace lease genesis/owner mismatch",
        ));
    }
    if provisioned {
        domain::admission::validate(&readonly, Some(*expected_placement.fingerprint()))?;
    }
    if a > j || j > l || l > ordinal {
        return Err(ApplicationError::Corrupt(
            "application frontier exceeds committed authority",
        ));
    }
    if domain
        .catalog()
        .clock()
        .is_some_and(|clock| clock > max_applied_time)
    {
        return Err(ApplicationError::Corrupt(
            "Clock ahead of all applied original times",
        ));
    }
    if let (Some(profile), Some(record)) = (managed, observed_policy) {
        profile.observe_committed(record);
    }
    Ok(Validated {
        store,
        hub: hub.clone(),
        actual,
        max_applied_time,
    })
}
