use std::num::NonZeroU64;

use domain::{
    EntityPath, IndexedApplyError, IndexedWriter, NamespaceName, SequenceNumber, SessionId,
    SubscriptionName, Timestamp, keys,
    snapshot_validation::{SnapshotCatalogError, validate_catalog},
    topic_accounting::{
        ChargeId, ChargeLocation, TopicAccountingError as Error, TopicCharge, TopicOwner,
        TopicUsage,
    },
};
use storage::{MemoryStore, StateStore, WriteBatch};

fn nonzero(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

fn owner(generation: u64) -> TopicOwner {
    TopicOwner::new(
        NamespaceName::new("tenant").unwrap(),
        EntityPath::new("orders").unwrap(),
        nonzero(generation),
    )
    .unwrap()
}

fn charge_id(location: ChargeLocation) -> ChargeId {
    ChargeId::new(location, SequenceNumber::new(42)).unwrap()
}

#[test]
fn exact_keys_distinguish_same_sequence_at_each_physical_endpoint() {
    let owner = owner(2);
    let child = SubscriptionName::new("west").unwrap();
    let cases: [(_, &[u8], _); 3] = [
        (ChargeLocation::Scheduled, b"\x16tenant\0orders\0\x00", None),
        (
            ChargeLocation::Subscription(child.clone()),
            b"\x16tenant\0orders\0\x01west\0",
            Some(nonzero(3)),
        ),
        (
            ChargeLocation::DeadLetter(child),
            b"\x16tenant\0orders\0\x02west\0",
            Some(nonzero(3)),
        ),
    ];
    for (location, prefix, generation) in cases {
        let id = charge_id(location);
        let key = owner.charge_key(&id);
        assert_eq!(key, [prefix, &42u64.to_be_bytes()].concat());
        assert_eq!(owner.parse_charge_key(&key), Ok(id.clone()));

        let charge = TopicCharge::new(nonzero(456), generation);
        let bytes = charge.encode(&owner, &id).unwrap();
        assert_eq!(&bytes[..6], b"SYTC\0\x01");
        assert_eq!(bytes.len(), 62);
        assert_eq!(
            TopicCharge::decode(&owner, &id, generation, &bytes),
            Ok(charge)
        );
    }
    assert_eq!(owner.usage_key(), b"\x15tenant\0orders\0");
    let usage = TopicUsage::new(1_368, 3).unwrap();
    let bytes = usage.encode(&owner);
    assert_eq!(&bytes[..6], b"SYTU\0\x01");
    assert_eq!(bytes.len(), 62);
    assert_eq!(TopicUsage::decode(&owner, &bytes), Ok(usage));
}

#[test]
fn stale_owner_bad_location_and_tampered_rows_are_distinct_refusals() {
    let original = owner(2);
    let successor = owner(3);
    let usage = TopicUsage::new(200, 1).unwrap().encode(&original);
    assert_eq!(
        TopicUsage::decode(&successor, &usage),
        Err(Error::WrongGeneration)
    );
    let mut bad_version = usage.clone();
    bad_version[5] = 2;
    assert_eq!(
        TopicUsage::decode(&original, &bad_version),
        Err(Error::UnsupportedVersion)
    );
    let mut bad_digest = usage;
    bad_digest[10] ^= 0xff;
    assert_eq!(
        TopicUsage::decode(&original, &bad_digest),
        Err(Error::CorruptRecord)
    );

    let scheduled = charge_id(ChargeLocation::Scheduled);
    let child = SubscriptionName::new("west").unwrap();
    let copy = charge_id(ChargeLocation::Subscription(child.clone()));
    let shadow = charge_id(ChargeLocation::DeadLetter(child));
    let bytes = TopicCharge::new(nonzero(200), Some(nonzero(5)))
        .encode(&original, &copy)
        .unwrap();
    assert_eq!(
        TopicCharge::decode(&successor, &copy, Some(nonzero(5)), &bytes),
        Err(Error::WrongGeneration)
    );
    assert_eq!(
        TopicCharge::decode(&original, &shadow, Some(nonzero(5)), &bytes),
        Err(Error::CorruptRecord)
    );
    for id in [&copy, &shadow] {
        let bytes = TopicCharge::new(nonzero(200), Some(nonzero(5)))
            .encode(&original, id)
            .unwrap();
        assert_eq!(
            TopicCharge::decode(&original, id, Some(nonzero(6)), &bytes),
            Err(Error::WrongGeneration)
        );
    }
    assert_eq!(
        TopicCharge::new(nonzero(200), None).encode(&original, &copy),
        Err(Error::CorruptRecord)
    );
    assert_eq!(
        TopicCharge::new(nonzero(200), Some(nonzero(5))).encode(&original, &scheduled),
        Err(Error::CorruptRecord)
    );
    let mut malformed = original.charge_key(&copy);
    malformed[original.charge_prefix().len() + 1] = b'W';
    assert_eq!(
        original.parse_charge_key(&malformed),
        Err(Error::InvalidIdentity)
    );
    let mut extra = original.charge_key(&shadow);
    extra.push(0);
    assert_eq!(
        original.parse_charge_key(&extra),
        Err(Error::InvalidIdentity)
    );
}

#[test]
fn checked_replacement_cannot_fabricate_totals() {
    let usage = TopicUsage::new(200, 1).unwrap();
    let bigger = TopicUsage::new(205, 1).unwrap();
    assert_eq!(usage.checked_replace(usage, bigger), Ok(bigger));
    assert_eq!(usage.checked_replace(bigger, usage), Err(Error::Arithmetic));
    assert_eq!(
        usage.checked_replace(
            TopicUsage::new(150, 1).unwrap(),
            TopicUsage::new(175, 1).unwrap()
        ),
        Err(Error::CorruptRecord)
    );
    assert_eq!(
        TopicUsage::new(u64::MAX, 1)
            .unwrap()
            .checked_replace(TopicUsage::default(), usage),
        Err(Error::Arithmetic)
    );
    assert_eq!(
        usage.checked_replace(usage, TopicUsage::default()),
        Ok(TopicUsage::default())
    );
    assert_eq!(TopicUsage::new(1, 0), Err(Error::CorruptRecord));
    assert_eq!(TopicUsage::new(1, 2), Err(Error::CorruptRecord));
}

#[test]
fn generic_indexed_and_snapshot_openers_refuse_topic_records_without_writing() {
    let owner = owner(1);
    let charge_id = charge_id(ChargeLocation::Scheduled);
    let pairs = [
        (owner.usage_key(), TopicUsage::default().encode(&owner)),
        (
            owner.charge_key(&charge_id),
            TopicCharge::new(nonzero(200), None)
                .encode(&owner, &charge_id)
                .unwrap(),
        ),
    ];
    for (key, value) in pairs {
        let store = MemoryStore::default();
        let tag = key[0];
        store.apply(WriteBatch::default().put(key, value)).unwrap();
        let before = store.snapshot().unwrap();
        assert!(matches!(
            IndexedWriter::open(store.clone()),
            Err(IndexedApplyError::UnsupportedTopicAccounting)
        ));
        assert_eq!(
            validate_catalog(before.entries()),
            Err(SnapshotCatalogError::UnsupportedTag { row: 0, tag })
        );
        assert_eq!(store.snapshot().unwrap(), before);
    }
}

#[test]
fn encoded_physical_rows_charge_the_exact_copy_and_ignore_session_state() {
    let owner = owner(1);
    let namespace = NamespaceName::new("tenant").unwrap();
    let topic = EntityPath::new("orders").unwrap();
    let child = SubscriptionName::new("west").unwrap();
    let backing = topic.subscription(&child).unwrap();
    let shadow = backing.dead_letter_queue().unwrap();
    let seq = SequenceNumber::new(42);
    let session = SessionId::new("group-a").unwrap();

    let ready = keys::session_ready(&namespace, &backing, &session, seq);
    let row = owner.physical_charge_row(&ready, &[]).unwrap().unwrap();
    assert_eq!(
        row.id,
        charge_id(ChargeLocation::Subscription(child.clone()))
    );
    assert_eq!(row.bytes, ready.len() as u64);

    let dlq_message = keys::message(&namespace, &shadow, seq);
    let value = vec![0; 71];
    let row = owner
        .physical_charge_row(&dlq_message, &value)
        .unwrap()
        .unwrap();
    assert_eq!(row.id, charge_id(ChargeLocation::DeadLetter(child)));
    assert_eq!(row.bytes, (dlq_message.len() + value.len()) as u64);

    let scheduled = keys::scheduled(&namespace, &topic, Timestamp::from_millis(2), seq);
    let row = owner.physical_charge_row(&scheduled, &[]).unwrap().unwrap();
    assert_eq!(row.id, charge_id(ChargeLocation::Scheduled));
    assert_eq!(row.bytes, scheduled.len() as u64);
    assert_eq!(
        owner.physical_charge_row(&ready, b"not empty"),
        Err(Error::CorruptRecord)
    );
    assert_eq!(
        owner.physical_charge_row(&keys::session(&namespace, &backing, &session), &value),
        Ok(None)
    );
    let neighbor = EntityPath::new("orders-other/subscriptions/west").unwrap();
    assert_eq!(
        owner.physical_charge_row(&keys::message(&namespace, &neighbor, seq), &value),
        Ok(None)
    );
}
