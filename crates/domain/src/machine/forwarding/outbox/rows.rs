use serde::{Deserialize, Serialize, de::DeserializeOwned};
use storage::StateStore;

use crate::{
    BrokerError, DurableProposalError, ForwardingOperationId, ForwardingPlan, MessageRecord,
    MessageState, NamespaceName, PlacementBoundAuthority, SequenceNumber, StateMachine, Timestamp,
    TransactionPlacement, codec, keys, validate_transaction_amqp_bytes,
};

use super::{MAX_FORWARDING_OUTBOX_PAYLOAD_BYTES, require_size, wire};

const MAX_LEDGER_BYTES: usize = 1024;
// The complete row fits even the fixed primary's smallest supported value
// limit. Reserve room for route metadata beside the payload.
const MAX_RECORD_BYTES: usize = 2 * 1024 * 1024;
const MAX_STORED_MESSAGE_BYTES: usize = MAX_RECORD_BYTES - 8 * 1024;
const VALIDATION_PAGE: usize = 8;
pub const MAX_FORWARDING_OUTBOX_PAGE: usize = 16;

/// Durable payload for delivery. A settled message retains its versioned
/// message record, including opaque content, copy-local property overlays and
/// removals. The original delivery lock remains source metadata only.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum ForwardingOutboxPayload {
    Amqp(Vec<u8>),
    StoredMessage(Vec<u8>),
}

impl ForwardingOutboxPayload {
    pub(super) fn sizes(&self) -> Result<(usize, u64), BrokerError> {
        match self {
            Self::Amqp(bytes) => {
                require_size(bytes.len(), MAX_FORWARDING_OUTBOX_PAYLOAD_BYTES)?;
                // Empty AMQP messages are valid, but each obligation must
                // consume a nonzero unit of the owner's quota.
                Ok((bytes.len(), bytes.len().max(1) as u64))
            }
            Self::StoredMessage(bytes) => {
                require_size(bytes.len(), MAX_STORED_MESSAGE_BYTES)?;
                let record = MessageRecord::decode(bytes)?;
                let message_bytes = record
                    .envelope
                    .as_ref()
                    .map_or(record.body.len(), |e| e.as_bytes().len());
                Ok((message_bytes, bytes.len() as u64))
            }
        }
    }
}

/// Source owner's exact persisted outbox commitments for one incarnation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingOutboxLedger {
    pub next_obligation_sequence: SequenceNumber,
    pub committed_bytes: u64,
    pub active_obligations: u64,
    pub limit_bytes: Option<u64>,
}

/// One pending operation and the exact route, payload and charge committed
/// with its source transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForwardingOutboxEntry {
    operation_id: ForwardingOperationId,
    plan: ForwardingPlan,
    record: Record,
}

impl ForwardingOutboxEntry {
    pub fn operation_id(&self) -> &ForwardingOperationId {
        &self.operation_id
    }
    pub fn plan(&self) -> &ForwardingPlan {
        &self.plan
    }
    pub fn charged_bytes(&self) -> u64 {
        self.record.charged_bytes
    }
    pub fn source_sequence(&self) -> SequenceNumber {
        self.record.source_sequence
    }
    pub fn hop_count(&self) -> u8 {
        self.record.hop_count
    }
    pub fn committed_at(&self) -> Timestamp {
        self.record.committed_at
    }
    pub fn minimum_destination_term(&self) -> u64 {
        self.record.route.minimum_destination_term
    }
    pub fn payload(&self) -> &ForwardingOutboxPayload {
        &self.record.payload
    }

    pub(in crate::machine::forwarding) fn delivery_bytes(
        &self,
    ) -> Result<Vec<u8>, DurableProposalError> {
        codec::encode(&self.record).map_err(|_| DurableProposalError::Malformed)
    }

    pub(in crate::machine::forwarding) fn from_delivery_bytes(
        namespace: &NamespaceName,
        sequence: SequenceNumber,
        raw: &[u8],
    ) -> Result<Self, DurableProposalError> {
        let record =
            decode_canonical(raw, MAX_RECORD_BYTES).map_err(|_| DurableProposalError::Malformed)?;
        validate_record(namespace, sequence, record)
            .map_err(|_| DurableProposalError::InvalidAuthority)
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Ledger {
    source: wire::Authority,
    pub next_sequence: SequenceNumber,
    pub committed_bytes: u64,
    pub active_obligations: u64,
    pub limit_bytes: Option<u64>,
}

impl Ledger {
    pub fn empty(source: &PlacementBoundAuthority, limit_bytes: Option<u64>) -> Self {
        Self {
            source: wire::Authority::capture(source),
            next_sequence: SequenceNumber::new(1),
            committed_bytes: 0,
            active_obligations: 0,
            limit_bytes,
        }
    }

    pub fn check(&self, source: &PlacementBoundAuthority) -> Result<(), BrokerError> {
        if self.source != wire::Authority::capture(source)
            || self.next_sequence.as_u64() < 2
            || self.active_obligations >= self.next_sequence.as_u64()
            || self.active_obligations > self.committed_bytes
            || (self.active_obligations == 0) != (self.committed_bytes == 0)
            || self.limit_bytes == Some(0)
            || self
                .limit_bytes
                .is_some_and(|limit| self.committed_bytes > limit)
        {
            return Err(BrokerError::ForwardingOutboxCorrupt);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(super) struct Record {
    pub source: wire::Authority,
    pub route: wire::Route,
    pub source_sequence: SequenceNumber,
    pub hop_count: u8,
    pub charged_bytes: u64,
    pub committed_at: Timestamp,
    pub payload: ForwardingOutboxPayload,
}

fn decode_canonical<T: DeserializeOwned + Serialize>(
    bytes: &[u8],
    max: usize,
) -> Result<T, BrokerError> {
    let bad = || BrokerError::ForwardingOutboxCorrupt;
    if bytes.len() > max {
        return Err(bad());
    }
    let record = codec::decode(bytes).map_err(|_| bad())?;
    if codec::encode(&record).map_err(|_| bad())? != bytes {
        return Err(bad());
    }
    Ok(record)
}

fn decode_entry(
    namespace: &NamespaceName,
    owner: &crate::EntityPath,
    generation: u64,
    sequence: SequenceNumber,
    raw: &[u8],
) -> Result<ForwardingOutboxEntry, BrokerError> {
    let bad = || BrokerError::ForwardingOutboxCorrupt;
    let record: Record = decode_canonical(raw, MAX_RECORD_BYTES)?;
    let entry = validate_record(namespace, sequence, record)?;
    let source = entry.operation_id().source_authority();
    if source.owner() != owner || source.generation() != generation {
        return Err(bad());
    }
    Ok(entry)
}

fn validate_record(
    namespace: &NamespaceName,
    sequence: SequenceNumber,
    record: Record,
) -> Result<ForwardingOutboxEntry, BrokerError> {
    let bad = || BrokerError::ForwardingOutboxCorrupt;
    let source = record.source.resolve(namespace).map_err(|_| bad())?;
    if record.source_sequence.as_u64() == 0
        || !(1..=crate::MAX_FORWARDING_HOPS).contains(&record.hop_count)
    {
        return Err(bad());
    }
    let plan = record.route.plan(source.clone()).map_err(|_| bad())?;
    let (message_bytes, charge) = record.payload.sizes().map_err(|_| bad())?;
    if charge == 0
        || charge != record.charged_bytes
        || message_bytes > plan.source().max_message_bytes()
    {
        return Err(bad());
    }
    let role = plan.source().role();
    use crate::ForwardingSourceRole as Role;
    match (&record.payload, role) {
        (ForwardingOutboxPayload::Amqp(bytes), Role::Queue | Role::TopicTransfer) => {
            validate_transaction_amqp_bytes(bytes).map_err(|_| bad())?;
        }
        (
            ForwardingOutboxPayload::StoredMessage(bytes),
            Role::Queue | Role::Subscription | Role::QueueDeadLetter | Role::SubscriptionDeadLetter,
        ) => {
            let message = MessageRecord::decode(bytes).map_err(|_| bad())?;
            let shadow = matches!(role, Role::QueueDeadLetter | Role::SubscriptionDeadLetter);
            if message.sequence != record.source_sequence
                || message.session_id.is_some()
                || message.dead_letter.is_some() != shadow
                || !matches!(message.state, MessageState::Locked { locked_until, .. } if locked_until > record.committed_at)
                || codec::message::encode(&message).map_err(|_| bad())? != *bytes
            {
                return Err(bad());
            }
        }
        _ => return Err(bad()),
    }
    let operation_id = ForwardingOperationId::new(source, sequence).map_err(|_| bad())?;
    Ok(ForwardingOutboxEntry {
        operation_id,
        plan,
        record,
    })
}

pub(super) fn ledger_key(source: &PlacementBoundAuthority) -> Vec<u8> {
    keys::forwarding_outbox_ledger(source.namespace(), source.owner(), source.generation())
}

pub(super) fn record_key(source: &PlacementBoundAuthority, sequence: SequenceNumber) -> Vec<u8> {
    keys::forwarding_outbox_record(
        source.namespace(),
        source.owner(),
        source.generation(),
        sequence,
    )
}

impl<S: StateStore> StateMachine<S> {
    pub(super) fn read_outbox_ledger(
        &self,
        source: &PlacementBoundAuthority,
    ) -> Result<Option<Ledger>, BrokerError> {
        self.store()
            .get(&ledger_key(source))?
            .map(|raw| {
                let ledger: Ledger = decode_canonical(&raw, MAX_LEDGER_BYTES)?;
                ledger.check(source)?;
                Ok(ledger)
            })
            .transpose()
    }

    pub fn forwarding_outbox_ledger(
        &self,
        source: &PlacementBoundAuthority,
    ) -> Result<Option<ForwardingOutboxLedger>, BrokerError> {
        Ok(self
            .read_outbox_ledger(source)?
            .map(|ledger| ForwardingOutboxLedger {
                next_obligation_sequence: ledger.next_sequence,
                committed_bytes: ledger.committed_bytes,
                active_obligations: ledger.active_obligations,
                limit_bytes: ledger.limit_bytes,
            }))
    }

    pub fn forwarding_outbox_entry(
        &self,
        source: &PlacementBoundAuthority,
        sequence: SequenceNumber,
    ) -> Result<Option<ForwardingOutboxEntry>, BrokerError> {
        self.store()
            .get(&record_key(source, sequence))?
            .map(|raw| {
                let entry = decode_entry(
                    source.namespace(),
                    source.owner(),
                    source.generation(),
                    sequence,
                    &raw,
                )?;
                if entry.operation_id().source_authority() != source {
                    return Err(BrokerError::ForwardingOutboxCorrupt);
                }
                Ok(entry)
            })
            .transpose()
    }

    /// Bounded page of committed pending obligations, in sequence order.
    pub fn pending_forwarding_outbox(
        &self,
        source: &PlacementBoundAuthority,
        after: Option<SequenceNumber>,
        limit: usize,
    ) -> Result<Vec<ForwardingOutboxEntry>, BrokerError> {
        if !(1..=MAX_FORWARDING_OUTBOX_PAGE).contains(&limit) || source.is_shadow() {
            return Err(BrokerError::InvalidEntityBinding);
        }
        let prefix = keys::forwarding_outbox_record_prefix(
            source.namespace(),
            source.owner(),
            source.generation(),
        );
        let mut cursor =
            after.map_or_else(|| prefix.clone(), |sequence| record_key(source, sequence));
        if after.is_some() {
            cursor.push(0);
        }
        self.store()
            .scan_from(&prefix, &cursor, limit)?
            .into_iter()
            .map(|(key, raw)| {
                let (namespace, owner, generation, sequence) =
                    keys::forwarding_outbox_record_parts(&key)
                        .ok_or(BrokerError::ForwardingOutboxCorrupt)?;
                let entry = decode_entry(&namespace, &owner, generation, sequence, &raw)?;
                if entry.operation_id().source_authority() != source {
                    return Err(BrokerError::ForwardingOutboxCorrupt);
                }
                Ok(entry)
            })
            .collect()
    }
}

/// Check aggregate conservation at the recovery boundary, so admission and
/// completion touch a constant number of rows even with a large backlog.
pub(crate) fn validate_forwarding_outbox<S: StateStore>(
    machine: &StateMachine<S>,
    expected: Option<&TransactionPlacement>,
) -> Result<(), BrokerError> {
    use std::collections::BTreeMap;
    let store = machine.store();
    let bad = || BrokerError::ForwardingOutboxCorrupt;
    // Legacy stores need only the two reserved-prefix probes. Do not consult
    // their Clock or entity authority as part of outbox recovery.
    if store
        .scan_prefix(&[keys::TAG_FORWARDING_OUTBOX_LEDGER], 1)?
        .is_empty()
    {
        return if store
            .scan_prefix(&[keys::TAG_FORWARDING_OUTBOX_RECORD], 1)?
            .is_empty()
        {
            Ok(())
        } else {
            Err(bad())
        };
    }
    let mut ledgers = BTreeMap::new();
    scan(store, keys::TAG_FORWARDING_OUTBOX_LEDGER, |key, raw| {
        let (namespace, owner, generation) =
            keys::forwarding_outbox_ledger_parts(key).ok_or_else(bad)?;
        let ledger: Ledger = decode_canonical(raw, MAX_LEDGER_BYTES)?;
        let source = ledger.source.resolve(&namespace).map_err(|_| bad())?;
        let head = machine.owner_head(&namespace, &owner)?.ok_or_else(bad)?;
        if source.owner() != &owner
            || source.generation() != generation
            || generation > head.generation
            || (generation == head.generation && head.kind != source.kind().into())
            || expected.is_some_and(|placement| placement != source.placement())
        {
            return Err(bad());
        }
        ledger.check(&source)?;
        ledgers.insert((namespace, owner, generation), ledger);
        Ok(())
    })?;
    let clock = machine.last_applied_time()?;
    scan(store, keys::TAG_FORWARDING_OUTBOX_RECORD, |key, raw| {
        let (namespace, owner, generation, sequence) =
            keys::forwarding_outbox_record_parts(key).ok_or_else(bad)?;
        let entry = decode_entry(&namespace, &owner, generation, sequence, raw)?;
        let ledger = ledgers
            .get_mut(&(namespace, owner, generation))
            .ok_or_else(bad)?;
        if ledger.source != entry.record.source
            || sequence >= ledger.next_sequence
            || entry.committed_at() > clock
        {
            return Err(bad());
        }
        ledger.active_obligations = ledger.active_obligations.checked_sub(1).ok_or_else(bad)?;
        ledger.committed_bytes = ledger
            .committed_bytes
            .checked_sub(entry.charged_bytes())
            .ok_or_else(bad)?;
        Ok(())
    })?;
    if ledgers
        .values()
        .any(|ledger| ledger.active_obligations != 0 || ledger.committed_bytes != 0)
    {
        return Err(bad());
    }
    Ok(())
}

fn scan<S: StateStore>(
    store: &S,
    tag: u8,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), BrokerError>,
) -> Result<(), BrokerError> {
    let mut cursor = vec![tag];
    loop {
        let page = store.scan_from(&[tag], &cursor, VALIDATION_PAGE)?;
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
