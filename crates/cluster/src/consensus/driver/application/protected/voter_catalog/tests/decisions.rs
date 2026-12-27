use super::*;
use domain::{
    BoundCommand, BrokerError, Command, CommandKind, DurableProposal, EntityBinding,
    IndexedApplyError, IndexedApplyOutcome, IndexedWriter, QueueCapacity, QueueConfig,
    QueueConfigUpdate, StateMachine, codec,
    index_encoding::namespace::voter::{Change, Decision, Predecessor, prepare},
};
use domain_scalars::head::{Kind, Record};
use sha2::{Digest, Sha256};
use storage::{MemoryStore, StateStore, WriteBatch};

const OWNER: &[u8] = b"\xf1switchyard/replay\0\0";
const CHECKPOINT: &[u8] = b"\xf1switchyard/replay\0\x01";

fn original(name: &str, at: u64, kind: CommandKind) -> DurableProposal {
    DurableProposal::unbound(Command::new(
        NamespaceName::new("warehouse").unwrap(),
        EntityPath::new(name).unwrap(),
        Timestamp::from_millis(at),
        kind,
    ))
}

fn update(name: &str, at: u64, patch: QueueConfigUpdate) -> DurableProposal {
    original(name, at, CommandKind::UpdateQueue { update: patch })
}

fn bound(proposal: &DurableProposal, binding: EntityBinding) -> DurableProposal {
    DurableProposal::bound(BoundCommand::new(binding, proposal.command().clone())).unwrap()
}

fn facts(catalog: &Catalog) -> Rows {
    let ns = catalog.namespace();
    let mut rows = Rows::from([(keys::clock(), codec::encode(&catalog.clock()).unwrap())]);
    for (owner, pair) in catalog.queues() {
        let head = Record {
            generation: pair.generation,
            kind: Kind::Queue,
            retired: false,
        };
        rows.insert(
            keys::entity_metadata(ns, owner),
            codec::encode(&head).unwrap(),
        );
        let shadow = owner.dead_letter_queue().unwrap();
        for (target, config, counters) in [
            (owner, pair.config, pair.counters),
            (
                &shadow,
                pair.config.dead_letter_shadow(),
                pair.shadow_counters,
            ),
        ] {
            rows.insert(
                keys::queue_config(ns, target),
                codec::queue::encode(&config).unwrap(),
            );
            if let Some(value) = counters {
                rows.insert(
                    keys::queue_counters(ns, target),
                    codec::encode(&value).unwrap(),
                );
            }
        }
    }
    rows
}

fn ordinary(catalog: &Catalog) -> MemoryStore {
    // Both images have Clock 321. Supply a separate ordinary F1 predecessor
    // for parity only; neither image can establish indexed genesis.
    let store = MemoryStore::default();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    writer
        .apply(1, &update("absent", 321, Default::default()))
        .unwrap();
    drop(writer);
    let mut batch = WriteBatch::default();
    for (key, value) in facts(catalog) {
        batch.push_put(key, value);
    }
    store.apply(batch).unwrap();
    store
}

fn binding(store: &MemoryStore, name: &str) -> EntityBinding {
    StateMachine::new(store.clone())
        .bind_entity(
            &NamespaceName::new("warehouse").unwrap(),
            &EntityPath::new(name).unwrap(),
        )
        .unwrap()
}

fn predecessor(rows: &Rows) -> Predecessor<'_> {
    Predecessor {
        owner: &rows[OWNER],
        checkpoint: &rows[CHECKPOINT],
    }
}

fn compare(catalog: &Catalog, proposal: &DurableProposal) -> Decision {
    let store = ordinary(catalog);
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    let rows = || {
        store
            .snapshot()
            .unwrap()
            .into_entries()
            .into_iter()
            .collect::<Rows>()
    };
    let before = rows();
    let cached = facts(catalog);
    let stage = || prepare(catalog, Some(predecessor(&before)), 2, proposal);
    let decision = stage().unwrap().unwrap();
    assert_eq!(stage().unwrap().unwrap(), decision);
    assert_eq!(facts(catalog), cached);
    assert_eq!(rows(), before);
    assert_eq!(writer.applied_index(), Ok(1));
    assert_eq!(decision.first_owner, None);
    assert_eq!(writer.apply(2, proposal).unwrap(), decision.outcome);
    let after = rows();
    let digest: [u8; 32] = Sha256::new()
        .chain_update(b"switchyard indexed proposal v1\0")
        .chain_update(proposal.encode().unwrap())
        .finalize()
        .into();
    assert_eq!(writer.latest_applied_digest(), Ok(Some(digest)));
    let mut checkpoint = 2_u64.to_be_bytes().to_vec();
    checkpoint.extend_from_slice(&digest);
    let checksum = Sha256::new()
        .chain_update(b"switchyard indexed checkpoint v1\0")
        .chain_update(&checkpoint)
        .finalize();
    checkpoint.extend_from_slice(&checksum);
    assert_eq!(decision.checkpoint, checkpoint);
    assert_eq!(after[CHECKPOINT], decision.checkpoint);
    let mut expected = before.clone();
    expected.insert(CHECKPOINT.to_vec(), decision.checkpoint.clone());
    if let Some(effect) = &decision.effect {
        let ns = catalog.namespace();
        let owner = &effect.owner;
        assert_eq!(owner, &proposal.command().entity);
        assert_eq!(effect.clock, proposal.command().issued_at);
        let (parent, shadow) = match &effect.change {
            Change::Create { parent, shadow } => {
                assert_eq!(effect.generation, 1);
                assert!(!catalog.queues().contains_key(owner));
                let head = Record {
                    kind: Kind::Queue,
                    generation: 1,
                    retired: false,
                };
                expected.insert(
                    keys::entity_metadata(ns, owner),
                    codec::encode(&head).unwrap(),
                );
                (parent, Some(shadow))
            }
            Change::Update {
                parent,
                changed_shadow,
            } => {
                assert_eq!(effect.generation, catalog.queues()[owner].generation);
                (parent, changed_shadow.as_ref())
            }
        };
        expected.insert(
            keys::queue_config(ns, owner),
            codec::queue::encode(parent).unwrap(),
        );
        if let Some(shadow) = shadow {
            assert_eq!(*shadow, parent.dead_letter_shadow());
            expected.insert(
                keys::queue_config(ns, &owner.dead_letter_queue().unwrap()),
                codec::queue::encode(shadow).unwrap(),
            );
        }
        expected.insert(keys::clock(), codec::encode(&effect.clock).unwrap());
    }
    assert_eq!(after, expected);
    assert_eq!(
        prepare(catalog, Some(predecessor(&after)), 2, proposal),
        Ok(None)
    );
    assert_eq!(
        writer.apply(2, proposal),
        Ok(IndexedApplyOutcome::AlreadyApplied)
    );
    let conflict = update("different", 500, Default::default());
    for (index, other) in [(2, &conflict), (4, proposal)] {
        let err = writer.apply(index, other).unwrap_err();
        assert_eq!(
            prepare(catalog, Some(predecessor(&after)), index, other),
            Err(err)
        );
    }
    assert_eq!(rows(), after);
    assert_eq!(facts(catalog), cached);
    decision
}

#[test]
#[ignore = "requires the existing emit_voter_catalog_ciphertext handoff"]
fn verified_catalog_decisions_match_ordinary_indexed_apply() {
    let [full, empty] = fixtures();
    let catalog = check(&full, &Expected::new(1)).unwrap();
    let vacant = check(&empty, &Expected::new(2)).unwrap();
    let ordinary_full = ordinary(&catalog);
    let live = binding(&ordinary_full, "returns");
    assert_eq!(live.generation(), 17);
    let first = MemoryStore::default();
    let create = original(
        "returns",
        400,
        CommandKind::CreateQueue {
            config: QueueConfig {
                dead_lettering_on_message_expiration: false,
                ..Default::default()
            },
        },
    );
    StateMachine::new(first.clone())
        .apply(create.command())
        .unwrap();
    let old = binding(&first, "returns");
    assert_eq!(old.generation(), 1);
    assert!(matches!(
        compare(&vacant, &create).effect.unwrap().change,
        Change::Create { .. }
    ));
    assert!(compare(&catalog, &create).effect.is_none());

    let paired = QueueConfigUpdate {
        lock_duration_millis: Some(4500),
        ..Default::default()
    };
    let matching = bound(&update("returns", 400, paired), live.clone());
    let matched = compare(&catalog, &matching);
    let effect = matched.effect.unwrap();
    assert_eq!(effect.generation, 17);
    assert!(matches!(
        effect.change,
        Change::Update {
            changed_shadow: Some(_),
            ..
        }
    ));
    let parent = update(
        "returns",
        400,
        QueueConfigUpdate {
            max_delivery_count: Some(17),
            ..Default::default()
        },
    );
    assert!(matches!(
        compare(&catalog, &parent).effect.unwrap().change,
        Change::Update {
            changed_shadow: None,
            ..
        }
    ));
    let early = update("returns", 1, paired);
    let stale = bound(&early, old);
    let decision = compare(&catalog, &stale);
    assert_eq!(
        decision.outcome,
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
    );
    assert!(decision.effect.is_none());
    let rebound = bound(&early, live);
    assert!(matches!(
        compare(&catalog, &rebound).outcome,
        IndexedApplyOutcome::Refused(BrokerError::ClockRegression { .. })
    ));
    let owner = ordinary_full.get(OWNER).unwrap().unwrap();
    assert_eq!(
        prepare(
            &catalog,
            Some(Predecessor {
                owner: &owner,
                checkpoint: &decision.checkpoint
            }),
            2,
            &rebound
        ),
        Err(IndexedApplyError::ConflictingProposal { index: 2 })
    );

    for patch in [
        QueueConfigUpdate {
            max_delivery_count: Some(0),
            ..Default::default()
        },
        QueueConfigUpdate {
            requires_session: Some(true),
            ..Default::default()
        },
        QueueConfigUpdate {
            capacity: Some(QueueCapacity::Finite {
                max_size_bytes: 1 << 20,
            }),
            ..Default::default()
        },
    ] {
        let refusal = compare(&catalog, &update("returns", 400, patch));
        assert!(matches!(refusal.outcome, IndexedApplyOutcome::Refused(_)));
        assert!(refusal.effect.is_none());
    }
    let noop = compare(&catalog, &update("orders", 400, Default::default()));
    assert!(matches!(noop.outcome, IndexedApplyOutcome::Applied(_)));
    assert!(noop.effect.is_none());
    assert_eq!(
        compare(&vacant, &parent).outcome,
        IndexedApplyOutcome::Refused(BrokerError::QueueNotFound)
    );
    let store = ordinary(&vacant);
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    let before: Rows = store
        .snapshot()
        .unwrap()
        .into_entries()
        .into_iter()
        .collect();
    let error = writer.apply(2, &matching).unwrap_err();
    assert_eq!(
        error,
        IndexedApplyError::Domain(BrokerError::EntityMetadataCorrupt)
    );
    assert_eq!(
        prepare(&vacant, Some(predecessor(&before)), 2, &matching),
        Err(error)
    );
    assert_eq!(writer.applied_index(), Ok(1));
    // A retry with the same digest cannot consult this missing head.
    assert_eq!(
        prepare(
            &vacant,
            Some(Predecessor {
                owner: &owner,
                checkpoint: &matched.checkpoint
            }),
            2,
            &matching
        ),
        Ok(None)
    );
    assert_eq!(
        store
            .snapshot()
            .unwrap()
            .into_entries()
            .into_iter()
            .collect::<Rows>(),
        before
    );
    let mut foreign = parent.command().clone();
    foreign.namespace = NamespaceName::new("foreign").unwrap();
    assert!(matches!(
        prepare(
            &catalog,
            Some(predecessor(&before)),
            2,
            &DurableProposal::unbound(foreign)
        ),
        Err(IndexedApplyError::Corrupt { .. })
    ));
    let malformed = Predecessor {
        owner: &owner,
        checkpoint: &decision.checkpoint[..71],
    };
    assert!(prepare(&catalog, Some(malformed), 3, &matching).is_err());
    let bad_owner = Predecessor {
        owner: &owner[..39],
        checkpoint: &decision.checkpoint,
    };
    assert!(prepare(&catalog, Some(bad_owner), 3, &matching).is_err());
}
