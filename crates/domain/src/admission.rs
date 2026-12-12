//! Namespace escrow in retained message slots. The first fixed placement owns
//! the budget. A reservation there precedes installation at the borrower;
//! closing at the borrower precedes any decrease at the budget owner.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use storage::{Mutation, StateStore, WriteBatch};

use crate::{BrokerError, IndexedApplyError, Timestamp, keys};

pub type Member = [u8; 32];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceBudget {
    pub members: Vec<Member>,
    pub slots: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub epoch: u64,
    /// Absolute ceiling, including work carried from a previous lease.
    pub slots: u64,
    pub expires: Timestamp,
}

/// One unit per committed original creating one or more retained rows.
/// Windows are aligned to the primary's Unix millisecond timestamps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceRate {
    pub originals: u64,
    pub window_millis: u64,
}

impl NamespaceRate {
    pub fn valid(self, members: usize) -> bool {
        self.window_millis != 0 && members != 0 && self.originals >= members as u64
    }

    // No cross-group clock or release protocol: each owner can spend only
    // its immutable slice. Remainder slots go to the lowest fingerprints.
    fn share(self, members: &[Member], member: Member) -> Result<u64, IndexedApplyError> {
        let index = members.binary_search(&member).map_err(|_| corrupt())? as u64;
        let count = members.len() as u64;
        Ok(self.originals / count + u64::from(index < self.originals % count))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RateWindow {
    policy: NamespaceRate,
    number: u64,
    spent: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeaseAction {
    Provision(NamespaceBudget),
    Reserve(Member, Lease),
    Verify(Member, Lease),
    Install(Lease),
    Close(Lease),
    Return(Member, Lease, u64),
    // Append only: existing V20 escrow action discriminants are frozen.
    ProvisionRated(NamespaceBudget, NamespaceRate),
}

impl LeaseAction {
    pub fn genesis(&self) -> Option<(&NamespaceBudget, Option<NamespaceRate>)> {
        match self {
            Self::Provision(budget) => Some((budget, None)),
            Self::ProvisionRated(budget, rate) => Some((budget, Some(*rate))),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Reservation {
    lease: Lease,
    // A closed reservation still covers the borrower's live work.
    closed_at_usage: Option<u64>,
}

impl Reservation {
    fn held(self) -> u64 {
        self.closed_at_usage.unwrap_or(self.lease.slots)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Ledger {
    budget: NamespaceBudget,
    member: Member,
    reservations: BTreeMap<Member, Reservation>,
    local: Reservation,
    live: u64,
    #[serde(skip)]
    rate: Option<RateWindow>,
}

const KEY: &[u8] = &[keys::TAG_NAMESPACE_LEASE];
const INVALID: BrokerError = BrokerError::NamespaceLeaseConflict;

impl NamespaceBudget {
    pub fn valid(&self) -> bool {
        self.slots > 0
            && (1..=64).contains(&self.members.len())
            && self.members.windows(2).all(|p| p[0] < p[1])
    }
}

impl Ledger {
    fn transition(&mut self, action: &LeaseAction, now: Timestamp) -> Result<(), BrokerError> {
        match *action {
            LeaseAction::Provision(_) | LeaseAction::ProvisionRated(_, _)
                if action.genesis() == Some((&self.budget, self.rate.map(|r| r.policy))) => {}
            LeaseAction::Verify(member, lease)
                if self
                    .reservations
                    .get(&member)
                    .is_some_and(|r| r.lease == lease) => {}
            LeaseAction::Reserve(member, lease) => {
                if self.member != self.budget.members[0] || !self.budget.members.contains(&member) {
                    return Err(INVALID);
                }
                let old = self.reservations.get(&member).copied().unwrap_or_default();
                if old.lease == lease && old.closed_at_usage.is_none() && lease.epoch != 0 {
                    return Ok(());
                }
                if old.lease.epoch.checked_add(1) != Some(lease.epoch)
                    || (old.lease.epoch != 0 && old.closed_at_usage.is_none())
                    || lease.slots == 0
                    || lease.slots < old.held()
                    || lease.expires <= now
                {
                    return Err(INVALID);
                }
                let held: u64 = self.reservations.values().map(|r| r.held()).sum();
                let available = self.budget.slots - held + old.held();
                if lease.slots > available {
                    return Err(BrokerError::RetainedCapacityExceeded {
                        committed: lease.slots,
                        limit: available,
                    });
                }
                self.reservations.insert(
                    member,
                    Reservation {
                        lease,
                        closed_at_usage: None,
                    },
                );
            }
            LeaseAction::Install(lease) | LeaseAction::Close(lease) => {
                let closing = matches!(action, LeaseAction::Close(_));
                if closing != (now >= lease.expires) || lease.epoch == 0 || lease.slots < self.live
                {
                    return Err(INVALID);
                }
                // Close may reach the borrower before a delayed install. In
                // that case the tombstone itself consumes the epoch.
                if self.local.lease != lease {
                    if self.local.lease.epoch.checked_add(1) != Some(lease.epoch)
                        || (self.local.lease.epoch != 0 && self.local.closed_at_usage.is_none())
                    {
                        return Err(INVALID);
                    }
                    self.local = Reservation {
                        lease,
                        closed_at_usage: None,
                    };
                }
                if closing {
                    self.local.closed_at_usage = Some(self.live);
                } else if self.local.closed_at_usage.is_some() {
                    return Err(INVALID);
                }
            }
            LeaseAction::Return(member, lease, live) => {
                let reservation = self.reservations.get_mut(&member).ok_or(INVALID)?;
                if reservation.lease != lease || live > lease.slots {
                    return Err(INVALID);
                }
                reservation.closed_at_usage = Some(reservation.held().min(live));
            }
            _ => return Err(INVALID),
        }
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>, IndexedApplyError> {
        // A legacy ledger begins with a nonempty member vector. Zero
        // distinguishes the rated form without changing any legacy bytes.
        let mut bytes = match self.rate {
            None => postcard::to_allocvec(self),
            Some(rate) => postcard::to_allocvec(&(0_u8, rate, self)),
        }
        .map_err(|_| corrupt())?;
        bytes.extend_from_slice(&Sha256::digest(&bytes));
        Ok(bytes)
    }

    fn write(&self, batch: &mut WriteBatch) -> Result<(), IndexedApplyError> {
        batch.push_put(KEY, self.encode()?);
        Ok(())
    }
}

fn corrupt() -> IndexedApplyError {
    IndexedApplyError::Domain(BrokerError::CapacityStateCorrupt)
}

fn load(store: &impl StateStore) -> Result<Option<Ledger>, IndexedApplyError> {
    let Some(bytes) = store.get(KEY)? else {
        return Ok(None);
    };
    let (raw, hash) = bytes
        .split_at_checked(bytes.len().checked_sub(32).ok_or_else(corrupt)?)
        .ok_or_else(corrupt)?;
    if &Sha256::digest(raw)[..] != hash {
        return Err(corrupt());
    }
    let state: Ledger = if let Some(encoded) = raw.strip_prefix(&[0]) {
        let (rate, mut ledger): (RateWindow, Ledger) =
            postcard::from_bytes(encoded).map_err(|_| corrupt())?;
        if !rate.policy.valid(ledger.budget.members.len())
            || rate.spent > rate.policy.share(&ledger.budget.members, ledger.member)?
        {
            return Err(corrupt());
        }
        ledger.rate = Some(rate);
        ledger
    } else {
        postcard::from_bytes(raw).map_err(|_| corrupt())?
    };
    if state.encode()? != bytes {
        return Err(corrupt());
    }
    Ok(Some(state))
}

const CHARGED: [u8; 2] = [keys::TAG_MESSAGE, keys::TAG_FORWARDING_OUTBOX_RECORD];

pub(crate) fn control(
    store: &impl StateStore,
    proposal: &crate::LeaseProposal,
    genesis: bool,
) -> Result<Result<(u64, WriteBatch), BrokerError>, IndexedApplyError> {
    let member = *proposal.placement().fingerprint();
    let mut state = match load(store)? {
        Some(s) if s.member == member && s.budget.members[0] == proposal.root() => s,
        None if genesis => {
            let Some((budget, rate)) = proposal.action().genesis() else {
                return Ok(Err(INVALID));
            };
            if !budget.valid()
                || !budget.members.contains(&member)
                || rate.is_some_and(|r| !r.valid(budget.members.len()))
                || budget.members[0] != proposal.root()
            {
                return Ok(Err(INVALID));
            }
            Ledger {
                budget: budget.clone(),
                member,
                reservations: BTreeMap::new(),
                local: Reservation::default(),
                live: 0,
                rate: rate.map(|policy| RateWindow {
                    policy,
                    number: 0,
                    spent: 0,
                }),
            }
        }
        _ => return Ok(Err(INVALID)),
    };
    if let Err(e) = state.transition(proposal.action(), proposal.issued_at()) {
        return Ok(Err(e));
    }
    let mut batch = WriteBatch::default();
    state.write(&mut batch)?;
    Ok(Ok((state.live, batch)))
}

/// Compute the net change from final key presence, not attempted sends.
/// A same-size transaction replacing a live message still needs authority.
pub(crate) fn charge(
    store: &impl StateStore,
    batch: &mut WriteBatch,
    now: Timestamp,
) -> Result<Option<BrokerError>, IndexedApplyError> {
    let mut state = load(store)?.ok_or_else(corrupt)?;
    let mut changes = BTreeMap::new();
    for mutation in batch.mutations() {
        let (key, present) = match mutation {
            Mutation::Put { key, .. } => (key, true),
            Mutation::Delete { key } => (key, false),
        };
        if key.first().is_some_and(|tag| CHARGED.contains(tag)) {
            changes.insert(key, present);
        }
    }
    let mut added = 0;
    let mut removed = 0;
    for (key, present) in changes {
        match (store.get(key)?.is_some(), present) {
            (false, true) => added += 1,
            (true, false) => removed += 1,
            _ => {}
        }
    }
    if added == 0 && removed == 0 {
        return Ok(None);
    }
    let live = state
        .live
        .checked_sub(removed)
        .and_then(|n| n.checked_add(added))
        .ok_or_else(corrupt)?;
    let lease = state.local.lease;
    if added > 0
        && (state.local.closed_at_usage.is_some() || now >= lease.expires || live > lease.slots)
    {
        return Ok(Some(BrokerError::RetainedCapacityExceeded {
            committed: live,
            limit: if now >= lease.expires || state.local.closed_at_usage.is_some() {
                0
            } else {
                lease.slots
            },
        }));
    }
    if added > 0
        && let Some(rate) = &mut state.rate
    {
        let number = now.as_millis() / rate.policy.window_millis;
        let limit = rate.policy.share(&state.budget.members, state.member)?;
        if number > rate.number {
            rate.number = number;
            rate.spent = 0;
        }
        if number < rate.number || rate.spent >= limit {
            return Ok(Some(BrokerError::NamespaceRateExceeded {
                limit,
                window_millis: rate.policy.window_millis,
            }));
        }
        rate.spent += 1;
    }
    state.live = live;
    state.write(batch)?;
    Ok(None)
}

/// A valid but unrelated ledger must not silently remove a genesis rate.
pub fn validate_genesis(
    store: &impl StateStore,
    action: &LeaseAction,
) -> Result<(), IndexedApplyError> {
    let state = load(store)?.ok_or_else(corrupt)?;
    if action.genesis() != Some((&state.budget, state.rate.map(|r| r.policy))) {
        return Err(corrupt());
    }
    Ok(())
}

pub fn validate(store: &impl StateStore, member: Option<Member>) -> Result<(), IndexedApplyError> {
    let rows = store.scan_keys(KEY, 2)?;
    let state = load(store)?.ok_or_else(corrupt)?;
    if rows.len() != 1
        || member.is_some_and(|m| state.member != m)
        || !state.budget.valid()
        || !state.budget.members.contains(&state.member)
        || state.live > state.local.held()
        || state.local.lease.slots > state.budget.slots
        || (!state.reservations.is_empty() && state.budget.members[0] != state.member)
        || state
            .reservations
            .values()
            .map(|r| u128::from(r.held()))
            .sum::<u128>()
            > u128::from(state.budget.slots)
    {
        return Err(corrupt());
    }
    let mut live = 0;
    for tag in CHARGED {
        let mut cursor = vec![tag];
        loop {
            let page = store.scan_from(&[tag], &cursor, 128)?;
            let Some((last, _)) = page.last() else { break };
            live += page.len() as u64;
            cursor = last.clone();
            cursor.push(0);
        }
    }
    if live != state.live {
        return Err(corrupt());
    }
    Ok(())
}
