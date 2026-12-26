use super::*;
use crate::index_encoding::ProtectedIndexFixture;
use crate::{Command, CommandKind, DurableProposal, QueueConfig};
use storage::{MemoryStore, encryption::WrappingKey};

fn authority() -> Authority {
    Authority::new(
        NamespaceName::new("fixture").unwrap(),
        EntityPath::new("orders").unwrap(),
        Arc::new(IndexSecret::from_key_material(1, &[7; 32]).unwrap()),
    )
    .unwrap()
}

#[test]
fn physical_pages_resume_inclusively_then_advance_without_gaps() {
    let authority = authority();
    let prefix = authority.family_prefix(12);
    // Synthetic physical keys only: no envelope fixture row limit changes.
    let store = MemoryStore::default();
    let mut batch = WriteBatch::default();
    let mut expected = Vec::new();
    for i in 0..4200 {
        let key = keys::duplicate_id(
            &authority.namespace,
            &authority.entity,
            &format!("id-{i:04}"),
        );
        let physical = authority.physical_key(&key).unwrap();
        batch.push_put(physical.clone(), Vec::new());
        expected.push(physical);
    }
    assert!(!expected.is_sorted());
    expected.sort_unstable();
    batch.push_put(vec![13], Vec::new());
    store.apply(batch).unwrap();

    for size in [1, 64] {
        let mut cursor = PhysicalCursor {
            prefix: &prefix,
            start: expected[3].clone(),
        };
        let mut remaining = &expected[3..];
        loop {
            let rows = cursor
                .page(size, |root, from, count| {
                    assert_eq!(count, size);
                    Ok(store.scan_from(root, from, count)?)
                })
                .unwrap();
            let count = size.min(remaining.len());
            assert_eq!(rows.len(), count);
            assert!(rows.iter().map(|row| &row.0).eq(&remaining[..count]));
            remaining = &remaining[count..];
            if count == 0 {
                break;
            }
        }
    }
}

#[test]
fn logical_reads_order_equal_deadlines_and_check_late_companions() {
    let authority = authority();
    let ns = &authority.namespace;
    let entity = &authority.entity;
    let mut fixture = ProtectedIndexFixture::memory(
        ns.clone(),
        entity.clone(),
        [9; 32],
        &WrappingKey::generate(1).unwrap(),
        authority.secret.clone(),
    )
    .unwrap();
    let create = DurableProposal::unbound(Command::new(
        ns.clone(),
        entity.clone(),
        Timestamp::from_millis(1),
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_duplicate_detection: true,
                duplicate_detection_history_millis: 20_000,
                ..QueueConfig::default()
            },
        },
    ));
    fixture.apply(1, &create).unwrap();
    let prefix = keys::duplicate_expiry_prefix(ns, entity);
    let deadline = Timestamp::from_millis(20_002);
    let mut expected: Vec<(Key, Value)> = Vec::new();
    let mut batch = WriteBatch::default();
    for i in 0..80 {
        let id = format!("id-{i:02}");
        let marker = keys::duplicate_expiry(ns, entity, deadline, &id);
        batch.push_put(
            keys::duplicate_id(ns, entity, &id),
            codec::encode(&deadline).unwrap(),
        );
        batch.push_put(marker.clone(), Vec::new());
        expected.push((marker, Vec::new()));
    }
    fixture.view.apply(batch).unwrap();
    fixture.view.validate_recovery().unwrap();
    let physical = fixture.view.scan_prefix(&prefix, 80).unwrap();
    assert_ne!(physical, expected);
    let read = fixture.local_application_read();
    assert_eq!(read.scan_from(&prefix, b"", 1).unwrap(), expected[..1]);
    assert_eq!(
        read.scan_from(&prefix, &expected[7].0, 64).unwrap(),
        expected[7..71]
    );
    assert_eq!(read.scan_prefix(&prefix, 100).unwrap(), expected);
    let all = read.scan_prefix(b"", 200).unwrap();
    assert!(all.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert!(all.iter().all(|(key, _)| key != CHECK));

    // Removing a lookup leaves an authenticated orphan on the second page.
    let (_, id) = keys::duplicate_expiry_parts(&prefix, &physical[79].0).unwrap();
    fixture
        .view
        .apply(WriteBatch::default().delete(keys::duplicate_id(ns, entity, id)))
        .unwrap();
    assert!(read.scan_prefix(&prefix, 1).is_err());
    assert!(fixture.view.validate_recovery().is_err());
}
