use super::*;
use crate::{
    RuleName, SequenceNumber, codec,
    index_encoding::{IndexSecret, ProtectedIndexFixture},
};
use std::sync::Arc;
use storage::{
    StateStore, WriteBatch,
    encryption::{Scope, WrappingKey},
};

fn ns() -> NamespaceName {
    NamespaceName::new("example").unwrap()
}

fn path(name: &str) -> EntityPath {
    EntityPath::new(name).unwrap()
}

fn head(generation: u64, kind: u32, retired: bool) -> Vec<u8> {
    codec::encode(&(generation, kind, retired)).unwrap()
}

fn memory() -> FixtureStore {
    FixtureStore::memory(
        Scope::new(ns().as_str().into(), [7; 32])
            .unwrap()
            .with_protected_indexes(),
        &WrappingKey::generate(1).unwrap(),
    )
    .unwrap()
}

fn fixture() -> ProtectedIndexFixture {
    ProtectedIndexFixture::memory(
        ns(),
        path("one"),
        [7; 32],
        &WrappingKey::generate(1).unwrap(),
        Arc::new(IndexSecret::generate(1).unwrap()),
    )
    .unwrap()
}

#[test]
fn staged_create_and_authenticated_inspection_accept_runtime_before_head() {
    let fixture = fixture();
    let view = &fixture.view;
    let owner = path("one");
    let metadata = keys::entity_metadata(&ns(), &owner);
    let config = keys::queue_config(&ns(), &owner);
    let shadow = keys::queue_config(&ns(), &owner.dead_letter_queue().unwrap());
    let batch = WriteBatch::default()
        .put(config.clone(), vec![1])
        .put(shadow.clone(), vec![2]);
    let create = || batch.clone().put(metadata.clone(), head(1, 0, false));
    assert!(view.apply(batch.clone()).is_err());
    assert!(view.apply(create().delete(metadata.clone())).is_err());
    assert!(
        view.apply(create().put(metadata.clone(), head(1, 0, false)))
            .is_err()
    );
    assert!(
        view.apply(create().put(keys::queue_config(&ns(), &path("two")), vec![]))
            .is_err()
    );
    assert_eq!(view.get(&config).unwrap(), None);
    assert_eq!(view.get(&metadata).unwrap(), None);
    view.apply(create()).unwrap();
    let mut visited = Vec::new();
    view.with_store(|store| {
        view.authority
            .inspect_index_image(store, |key, _| visited.push(key))
    })
    .unwrap();
    assert_eq!(
        visited,
        [config.clone(), shadow, metadata.clone(), CHECK.to_vec()]
    );
    assert!(view.apply(create()).is_err());
    assert!(view.apply(WriteBatch::default().delete(metadata)).is_err());
    let message = keys::message(&ns(), &owner, SequenceNumber::new(1));
    view.apply(WriteBatch::default().put(message.clone(), vec![3]))
        .unwrap();
    view.apply(WriteBatch::default().delete(message.clone()))
        .unwrap();
    assert_eq!(view.get(&message).unwrap(), None);
}

#[test]
fn invalid_authenticated_heads_stop_visitors_and_writes() {
    for value in [
        None,
        Some(vec![255]),
        Some(head(0, 0, false)),
        Some(head(2, 0, false)),
        Some(head(1, 1, false)),
        Some(head(1, 0, true)),
    ] {
        let fixture = fixture();
        let view = &fixture.view;
        let owner = path("one");
        let config = keys::queue_config(&ns(), &owner);
        let mut batch = WriteBatch::default().put(config.clone(), vec![1]);
        if let Some(value) = value {
            batch.push_put(keys::entity_metadata(&ns(), &owner), value);
        }
        view.with_store(|store| {
            store.apply(batch, |key| view.authority.address(key))?;
            view.authority
                .inspect_index_image(store, |_, _| panic!("published invalid owner"))
        })
        .unwrap_err();
        assert!(
            view.apply(WriteBatch::default().delete(config.clone()))
                .is_err()
        );
        assert_eq!(view.get(&config).unwrap(), Some(vec![1]));
    }
}

#[test]
fn private_resolver_distinguishes_owners_and_recreated_generations() {
    let mut store = memory();
    let ns = ns();
    let one = path("one");
    let two = path("two");
    let shadow = one.dead_letter_queue().unwrap();
    let first = ExpectedOwner::fixture(&ns, &one, &shadow, false);
    let second = ExpectedOwner {
        owner: &two,
        shadow: None,
        generation: 4,
        ..first
    };
    for expected in [first, second] {
        let key = keys::entity_metadata(&ns, expected.owner);
        let batch = WriteBatch::default().put(key, head(expected.generation, 0, false));
        store.apply(batch, |key| expected.physical(key)).unwrap();
    }
    let key = keys::message(&ns, &two, SequenceNumber::new(5));
    assert!(first.catalog(&store, &[]).unwrap().check(&key).is_err());
    second.catalog(&store, &[]).unwrap().check(&key).unwrap();
    let stale = ExpectedOwner {
        generation: 3,
        ..second
    };
    assert!(stale.catalog(&store, &[]).is_err());
    store
        .apply(WriteBatch::default().put(key.clone(), vec![9]), |key| {
            second.physical(key)
        })
        .unwrap();
    assert!(store.read(stale.physical(&key).unwrap(), &key).is_err());
    assert_eq!(
        store.read(second.physical(&key).unwrap(), &key).unwrap(),
        Some(vec![9])
    );
}

#[test]
fn private_topic_and_subscription_rows_require_their_own_authenticated_heads() {
    let ns = ns();
    let topic = path("news");
    let name = SubscriptionName::new("daily").unwrap();
    let child = topic.subscription(&name).unwrap();
    let dlq = child.dead_letter_queue().unwrap();
    let parent = ExpectedOwner {
        namespace: &ns,
        owner: &topic,
        shadow: None,
        kind: Kind::Topic,
        generation: 3,
        composed: false,
    };
    let subscription = ExpectedOwner {
        owner: &child,
        shadow: Some(&dlq),
        kind: Kind::Subscription,
        generation: 2,
        ..parent
    };
    let mut store = memory();
    for (owner, kind) in [(parent, 1), (subscription, 2)] {
        let key = keys::entity_metadata(&ns, owner.owner);
        let batch = WriteBatch::default().put(key, head(owner.generation, kind, false));
        store.apply(batch, |key| owner.physical(key)).unwrap();
    }
    let catalog = parent.catalog(&store, &[]).unwrap();
    catalog.check(&keys::topic_config(&ns, &topic)).unwrap();
    catalog
        .check(&keys::topic_subscription(&ns, &topic, &name))
        .unwrap();
    assert!(catalog.check(&keys::queue_config(&ns, &topic)).is_err());
    let rule = keys::subscription_rule(&ns, &child, &RuleName::new("rule").unwrap());
    assert!(catalog.check(&rule).is_err());
    let catalog = subscription.catalog(&store, &[]).unwrap();
    catalog.check(&rule).unwrap();
    let key = keys::message(&ns, &dlq, SequenceNumber::new(7));
    catalog.check(&key).unwrap();
    let Record::Entity(entity) = subscription.physical(&key).unwrap() else {
        panic!()
    };
    assert_eq!(entity.target, dlq.as_str());
    assert_eq!(entity.owner, child.as_str());
    assert!(matches!(entity.kind, EntityKind::Subscription));
    assert_eq!(entity.generation, 2);
    assert!(
        subscription
            .physical(&keys::entity_metadata(&ns, &dlq))
            .is_err()
    );
}

#[test]
fn fixed_profile_rejects_foreign_noncanonical_and_unknown_locations() {
    let fixture = fixture();
    let authority = &fixture.view.authority;
    let ns = ns();
    let owner = path("one");
    let dlq = owner.dead_letter_queue().unwrap();
    let other = NamespaceName::new("other").unwrap();
    let mut truncated = keys::ready(&ns, &owner, SequenceNumber::new(1));
    truncated.pop();
    for key in [
        keys::queue_config(&other, &owner),
        keys::entity_metadata(&ns, &path("two")),
        keys::entity_metadata(&ns, &dlq),
        keys::topic_config(&ns, &owner),
        keys::namespace_policy(&ns),
        keys::entity_scope(0x7f, &ns, &owner),
        keys::duplicate_id(&ns, &dlq, &"x".repeat(32)),
        keys::duplicate_id(&ns, &owner, "plaintext"),
        [keys::queue_config(&ns, &owner), vec![0]].concat(),
        truncated,
        [F0, &[0]].concat(),
        [F1, &[2]].concat(),
        [F2, &[1]].concat(),
    ] {
        assert!(authority.address(&key).is_err());
    }
    assert!(matches!(
        authority.address(&[F1, &[1]].concat()),
        Ok(Record::Checkpoint)
    ));
    let composed = ExpectedOwner::fixture(&ns, &owner, &dlq, true);
    assert!(matches!(
        composed.physical(&[F0, &[0]].concat()),
        Ok(Record::Journal)
    ));
    assert!(matches!(
        composed.physical(&[F2, &[2; 9]].concat()),
        Ok(Record::Consensus)
    ));
    assert!(composed.physical(&[F2, &[2; 8]].concat()).is_err());
}
