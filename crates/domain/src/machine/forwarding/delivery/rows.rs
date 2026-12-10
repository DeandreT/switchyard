use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use storage::StateStore;

use crate::{
    BrokerError, CommandOutcome, DestinationCommitEffect, DestinationCommitProof,
    DestinationDeliveryStatus, DestinationQuotaCharge, EntityBindingKind, ForwardingOperationId,
    NamespaceName, PlacementBoundAuthority, SequenceNumber, StateMachine, Timestamp,
    TransactionPlacement, codec, keys,
};

use super::{Authority, Policy};

const MAX_ROW_BYTES: usize = 2048;
const RECOVERY_PAGE: usize = 16;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingDestinationQuota {
    pub limit_bytes: u64,
    pub committed_bytes: u64,
    pub committed_operations: u64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Ledger {
    destination: Authority,
    pub policy: Policy,
    pub committed_bytes: u64,
    pub committed_operations: u64,
}

impl Ledger {
    pub fn empty(destination: &PlacementBoundAuthority, policy: Policy) -> Self {
        Self {
            destination: Authority::capture(destination),
            policy,
            committed_bytes: 0,
            committed_operations: 0,
        }
    }

    fn check(&self, destination: &PlacementBoundAuthority) -> Result<(), BrokerError> {
        if self.destination != Authority::capture(destination)
            || destination.kind() == EntityBindingKind::Subscription
            || !self.policy.is_canonical()
            || self.committed_bytes > self.policy.limit_bytes
            || self.committed_operations > self.committed_bytes
            || (self.committed_operations == 0) != (self.committed_bytes == 0)
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Receipt {
    source: Authority,
    sequence: SequenceNumber,
    destination: Authority,
    pending_digest: [u8; 32],
    term: u64,
    index: u64,
    effect: Effect,
    charge_bytes: u64,
    committed_at: Timestamp,
}

#[derive(Deserialize, Serialize)]
enum Effect {
    Queue(SequenceNumber),
    Topic(SequenceNumber, u64),
}

impl Receipt {
    pub fn new(
        operation: &ForwardingOperationId,
        destination: &PlacementBoundAuthority,
        pending_digest: [u8; 32],
        proof: DestinationCommitProof,
        charge_bytes: u64,
        committed_at: Timestamp,
    ) -> Self {
        Self {
            source: Authority::capture(operation.source_authority()),
            sequence: operation.obligation_sequence(),
            destination: Authority::capture(destination),
            pending_digest,
            term: proof.term,
            index: proof.commit_index,
            effect: match proof.effect {
                DestinationCommitEffect::QueueEnqueued { sequence } => Effect::Queue(sequence),
                DestinationCommitEffect::TopicPublished {
                    sequence,
                    copied_subscriptions,
                } => Effect::Topic(sequence, copied_subscriptions as u64),
            },
            charge_bytes,
            committed_at,
        }
    }

    fn destination(
        &self,
        namespace: &NamespaceName,
    ) -> Result<PlacementBoundAuthority, BrokerError> {
        let destination = self.destination.resolve(namespace).map_err(|_| corrupt())?;
        let valid_effect = match self.effect {
            Effect::Queue(sequence) => {
                destination.kind() == EntityBindingKind::Queue && sequence.as_u64() > 0
            }
            Effect::Topic(sequence, copies) => {
                destination.kind() == EntityBindingKind::Topic
                    && sequence.as_u64() > 0
                    && copies <= crate::MAX_GROUP_TRANSACTION_FANOUT_COPIES as u64
            }
        };
        if !valid_effect
            || !(1..u64::MAX).contains(&self.term)
            || !(1..u64::MAX).contains(&self.index)
            || self.charge_bytes == 0
        {
            return Err(corrupt());
        }
        Ok(destination)
    }

    fn operation(&self, namespace: &NamespaceName) -> Result<ForwardingOperationId, BrokerError> {
        let source = self.source.resolve(namespace).map_err(|_| corrupt())?;
        ForwardingOperationId::new(source, self.sequence).map_err(|_| corrupt())
    }

    pub fn matches(&self, destination: &PlacementBoundAuthority, digest: &[u8; 32]) -> bool {
        self.destination == Authority::capture(destination) && &self.pending_digest == digest
    }

    pub fn outcome(&self, duplicate: bool) -> CommandOutcome {
        let effect = match self.effect {
            Effect::Queue(sequence) => DestinationCommitEffect::QueueEnqueued { sequence },
            Effect::Topic(sequence, copies) => DestinationCommitEffect::TopicPublished {
                sequence,
                copied_subscriptions: copies as usize,
            },
        };
        let (status, quota_charge) = if duplicate {
            (
                DestinationDeliveryStatus::DuplicateAlreadyCommitted,
                DestinationQuotaCharge::ZeroDuplicate,
            )
        } else {
            (
                DestinationDeliveryStatus::FirstCommit,
                DestinationQuotaCharge::ChargedOnce {
                    bytes: self.charge_bytes,
                },
            )
        };
        CommandOutcome::ForwardingDestinationCommitted {
            proof: DestinationCommitProof {
                term: self.term,
                commit_index: self.index,
                effect,
            },
            status,
            quota_charge,
        }
    }
}

pub(super) fn ledger_key(destination: &PlacementBoundAuthority) -> Vec<u8> {
    let mut key = keys::entity_scope(
        keys::TAG_FORWARDING_DESTINATION_LEDGER,
        destination.namespace(),
        destination.owner(),
    );
    key.extend_from_slice(&destination.generation().to_be_bytes());
    key
}

pub(super) fn receipt_key(operation: &ForwardingOperationId) -> Vec<u8> {
    let source = operation.source_authority();
    let mut key = keys::entity_scope(
        keys::TAG_FORWARDING_DESTINATION_RECEIPT,
        source.namespace(),
        source.owner(),
    );
    key.extend_from_slice(source.placement().fingerprint());
    key.extend_from_slice(&source.generation().to_be_bytes());
    key.extend_from_slice(&operation.obligation_sequence().as_u64().to_be_bytes());
    key
}

impl<S: StateStore> StateMachine<S> {
    pub(super) fn destination_ledger(
        &self,
        destination: &PlacementBoundAuthority,
    ) -> Result<Option<Ledger>, BrokerError> {
        self.store()
            .get(&ledger_key(destination))?
            .map(|value| {
                let ledger: Ledger = decode_canonical(&value)?;
                ledger.check(destination)?;
                Ok(ledger)
            })
            .transpose()
    }

    pub fn forwarding_destination_quota(
        &self,
        destination: &PlacementBoundAuthority,
    ) -> Result<Option<ForwardingDestinationQuota>, BrokerError> {
        Ok(self
            .destination_ledger(destination)?
            .map(|ledger| ForwardingDestinationQuota {
                limit_bytes: ledger.policy.limit_bytes,
                committed_bytes: ledger.committed_bytes,
                committed_operations: ledger.committed_operations,
            }))
    }

    pub(super) fn destination_receipt(
        &self,
        operation: &ForwardingOperationId,
    ) -> Result<Option<Receipt>, BrokerError> {
        self.store()
            .get(&receipt_key(operation))?
            .map(|value| {
                let receipt: Receipt = decode_canonical(&value)?;
                let namespace = operation.source_authority().namespace();
                receipt.destination(namespace)?;
                if &receipt.operation(namespace)? != operation {
                    return Err(corrupt());
                }
                Ok(receipt)
            })
            .transpose()
    }
}

pub(crate) fn validate_destination_state<S: StateStore>(
    machine: &StateMachine<S>,
    expected: Option<&TransactionPlacement>,
) -> Result<(), BrokerError> {
    let store = machine.store();
    let [ledger_tag, receipt_tag] = keys::FORWARDING_DESTINATION_TAGS;
    if store.scan_prefix(&[ledger_tag], 1)?.is_empty() {
        return if store.scan_prefix(&[receipt_tag], 1)?.is_empty() {
            Ok(())
        } else {
            Err(corrupt())
        };
    }
    let mut ledgers = BTreeMap::new();
    scan(store, ledger_tag, |key, raw| {
        let namespace = key_namespace(key)?;
        let ledger: Ledger = decode_canonical(raw)?;
        let destination = ledger
            .destination
            .resolve(&namespace)
            .map_err(|_| corrupt())?;
        ledger.check(&destination)?;
        let head = machine
            .owner_head(&namespace, destination.owner())?
            .ok_or_else(corrupt)?;
        if ledger_key(&destination) != key
            || expected.is_some_and(|p| p != destination.placement())
            || destination.generation() > head.generation
            || (destination.generation() == head.generation
                && destination.kind() != head.kind.into())
        {
            return Err(corrupt());
        }
        ledgers.insert(key.to_vec(), ledger);
        Ok(())
    })?;
    let clock = machine.last_applied_time()?;
    scan(store, receipt_tag, |key, raw| {
        let namespace = key_namespace(key)?;
        let receipt: Receipt = decode_canonical(raw)?;
        let destination = receipt.destination(&namespace)?;
        if receipt_key(&receipt.operation(&namespace)?) != key || receipt.committed_at > clock {
            return Err(corrupt());
        }
        let ledger = ledgers
            .get_mut(&ledger_key(&destination))
            .ok_or_else(corrupt)?;
        if ledger.destination != receipt.destination {
            return Err(corrupt());
        }
        ledger.committed_bytes = ledger
            .committed_bytes
            .checked_sub(receipt.charge_bytes)
            .ok_or_else(corrupt)?;
        ledger.committed_operations = ledger
            .committed_operations
            .checked_sub(1)
            .ok_or_else(corrupt)?;
        Ok(())
    })?;
    if ledgers
        .values()
        .any(|ledger| (ledger.committed_bytes, ledger.committed_operations) != (0, 0))
    {
        return Err(corrupt());
    }
    Ok(())
}

fn key_namespace(key: &[u8]) -> Result<NamespaceName, BrokerError> {
    let (namespace, _) = keys::entity_scope_parts(key).ok_or_else(corrupt)?;
    NamespaceName::new(namespace).map_err(|_| corrupt())
}

fn decode_canonical<T: DeserializeOwned + Serialize>(value: &[u8]) -> Result<T, BrokerError> {
    if value.len() > MAX_ROW_BYTES {
        return Err(corrupt());
    }
    let decoded = codec::decode(value).map_err(|_| corrupt())?;
    if codec::encode(&decoded).map_err(|_| corrupt())? != value {
        return Err(corrupt());
    }
    Ok(decoded)
}

fn scan<S: StateStore>(
    store: &S,
    tag: u8,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), BrokerError>,
) -> Result<(), BrokerError> {
    let mut cursor = vec![tag];
    loop {
        let page = store.scan_from(&[tag], &cursor, RECOVERY_PAGE)?;
        let Some((last, _)) = page.last() else {
            return Ok(());
        };
        for (key, value) in &page {
            visit(key, value)?;
        }
        cursor.clone_from(last);
        cursor.push(0);
    }
}

fn corrupt() -> BrokerError {
    BrokerError::ForwardingDestinationCorrupt
}
