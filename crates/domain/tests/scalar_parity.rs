use domain::{CodecError, EntityPath, NamespaceName, QueueConfig, QueueCounters, codec, keys};
use domain_scalars::{head, identifier::primary};

#[test]
fn domain_names_refer_to_the_same_scalar_types_and_bytes() {
    let ns: domain_scalars::NamespaceName = NamespaceName::new("Group").unwrap();
    let owner: domain_scalars::EntityPath = EntityPath::new("Q").unwrap();
    let shadow = owner.dead_letter_queue().unwrap();
    assert!(primary(&owner));
    assert!(!primary(&shadow));
    assert_eq!(keys::entity_metadata(&ns, &owner), b"\x11group\0q\0");
    assert_eq!(keys::queue_config(&ns, &owner), b"\x01group\0q\0");
    assert_eq!(
        keys::queue_counters(&ns, &shadow),
        b"\x02group\0q/$deadletterqueue\0"
    );
    assert!(domain_scalars::keys::catalog_entity_parts(b"\x01group\0Q\0").is_none());
    assert!(domain_scalars::keys::catalog_entity_parts(b"\x01group\0q\0x").is_none());

    let mut config: domain_scalars::QueueConfig = QueueConfig {
        lock_duration_millis: 1,
        max_delivery_count: 2,
        max_message_bytes: 3,
        duplicate_detection_history_millis: 20_000,
        ..QueueConfig::default()
    };
    let v1 = [1, 1, 2, 0, 3, 0, 0, 160, 156, 1];
    assert_eq!(codec::queue::encode(&config).unwrap(), v1);
    config.dead_lettering_on_message_expiration = false;
    let v2 = [2, 1, 2, 0, 3, 0, 0, 160, 156, 1, 0];
    assert_eq!(codec::queue::decode(&v2).unwrap(), config);
    let error: CodecError = domain_scalars::codec::queue::decode(&v2[..10]).unwrap_err();
    assert_eq!(error, CodecError::Decode);
    let counters: domain_scalars::QueueCounters = QueueCounters::default();
    assert_eq!(codec::encode(&counters).unwrap(), [1, 1, 1]);
}

#[test]
fn live_owner_requires_the_exact_retained_generation_encoding() {
    let raw = [1, 129, 1, 0, 0];
    let record = head::decode_live(&raw, head::Kind::Queue).unwrap();
    assert_eq!(record.generation, 129);
    assert_eq!(codec::encode(&record).unwrap(), raw);
    for bad in [
        &[1, 0, 0, 0][..],
        &[1, 1, 1, 0],
        &[1, 1, 0, 1],
        &[1, 129, 0, 0, 0],
    ] {
        assert!(head::decode_live(bad, head::Kind::Queue).is_err());
    }
}
