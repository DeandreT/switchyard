use super::*;
use crate::{
    BoundCommand, EntityBinding, EntityBindingKind, QueueCapacity, QueueConfigUpdate,
    index_encoding::namespace::{
        GroupIndexSecret, NamespaceCatalog, Queue, QueueCommandError, create_queue,
        measured_prepare, update_queue,
    },
};
use domain_scalars::head::{Kind, Record};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use storage::{
    Key, MemoryStore, StoreSnapshot, Value,
    encryption::{FixtureKeyOperations, WrappingKey},
};

fn ns() -> NamespaceName {
    NamespaceName::new("warehouse").unwrap()
}

fn owner() -> EntityPath {
    EntityPath::new("orders").unwrap()
}

fn catalog(dir: &tempfile::TempDir) -> NamespaceCatalog {
    let keys = BTreeMap::from([(1, WrappingKey::test_key(1, &[7; 32]).unwrap())]);
    NamespaceCatalog::create(
        dir.path(),
        ns(),
        [9; 32],
        &FixtureKeyOperations(&keys),
        1,
        &GroupIndexSecret::from_key_material(11, &[42; 32]).unwrap(),
    )
    .unwrap()
}

fn proposal(at: u64, kind: CommandKind) -> DurableProposal {
    DurableProposal::unbound(Command::new(
        ns(),
        owner(),
        Timestamp::from_millis(at),
        kind,
    ))
}

fn bound(at: u64, binding: EntityBinding) -> DurableProposal {
    let command = Command::new(
        ns(),
        binding.target().clone(),
        Timestamp::from_millis(at),
        CommandKind::UpdateQueue {
            update: QueueConfigUpdate {
                lock_duration_millis: Some(4500),
                ..Default::default()
            },
        },
    );
    DurableProposal::bound(BoundCommand::new(binding, command)).unwrap()
}

fn prepare(
    catalog: &NamespaceCatalog,
    ownership: &[(Key, Value)],
    index: u64,
    proposal: &DurableProposal,
    reads: (usize, usize),
) -> Result<Option<Decision>, IndexedApplyError> {
    let predecessor = if ownership.is_empty() {
        None
    } else {
        let (_, checkpoint) = ownership_pair(ownership)?;
        Some(Predecessor {
            owner: &ownership[0].1,
            checkpoint,
        })
    };
    let (result, actual) = measured_prepare(catalog, predecessor, index, proposal);
    assert_eq!(actual, reads, "primary and Clock reads at {index}");
    result
}

// Capture the actual atomic write, including redundant puts that comparing
// final images would miss.
#[derive(Clone, Default)]
struct Recording {
    store: MemoryStore,
    write: Arc<Mutex<Option<WriteBatch>>>,
}

impl StateStore for Recording {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.store.get(key)
    }
    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.store.scan_from(prefix, start, limit)
    }
    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.store.snapshot()
    }
    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        assert!(self.write.lock().unwrap().replace(batch.clone()).is_none());
        self.store.apply(batch)
    }
}

fn compare(
    catalog: &NamespaceCatalog,
    writer: &mut IndexedWriter<Recording>,
    proposal: &DurableProposal,
    clock_reads: usize,
) -> Decision {
    let store = writer.machine.store().clone();
    let rows = store.scan_prefix(&[0xf1], 3).unwrap();
    let index = writer.applied_index().unwrap() + 1;
    let before = (catalog.queue(&owner()).copied(), catalog.clock());
    let prepared = prepare(catalog, &rows, index, proposal, (1, clock_reads))
        .unwrap()
        .unwrap();
    assert_eq!(before, (catalog.queue(&owner()).copied(), catalog.clock()));
    // Freeze the original scopes and framing independently of both write paths.
    let digest = checksum(
        b"switchyard indexed proposal v1\0",
        &proposal.encode().unwrap(),
    );
    let mut checkpoint = index.to_be_bytes().to_vec();
    checkpoint.extend_from_slice(&digest);
    checkpoint.extend_from_slice(&checksum(
        b"switchyard indexed checkpoint v1\0",
        &checkpoint,
    ));
    assert_eq!(prepared.checkpoint, checkpoint);
    let mut owner_bytes = b"SWIA\0\0\0\x01".to_vec();
    owner_bytes.extend_from_slice(&checksum(b"switchyard indexed owner v1\0", &owner_bytes));
    assert_eq!(prepared.first_owner, (index == 1).then_some(owner_bytes));
    let mut expected = WriteBatch::default();
    if let Some(effect) = &prepared.effect {
        assert_eq!(effect.owner, owner());
        assert_eq!(effect.clock, proposal.command().issued_at);
        assert_eq!(effect.generation, before.0.map_or(1, |q| q.generation));
        if before.0.is_none() {
            expected.push_put(
                keys::entity_metadata(&ns(), &owner()),
                codec::encode(&Record {
                    generation: effect.generation,
                    kind: Kind::Queue,
                    retired: false,
                })
                .unwrap(),
            );
        }
        let (parent, shadow) = match &effect.change {
            Change::Create { parent, shadow } => {
                assert!(before.0.is_none());
                (parent, Some(*shadow))
            }
            Change::Update {
                parent,
                changed_shadow,
            } => {
                assert!(before.0.is_some());
                (parent, *changed_shadow)
            }
        };
        expected.push_put(
            keys::queue_config(&ns(), &owner()),
            codec::queue::encode(parent).unwrap(),
        );
        if let Some(shadow) = shadow {
            assert_eq!(shadow, parent.dead_letter_shadow());
            expected.push_put(
                keys::queue_config(&ns(), &owner().dead_letter_queue().unwrap()),
                codec::queue::encode(&shadow).unwrap(),
            );
        }
        expected.push_put(keys::clock(), codec::encode(&effect.clock).unwrap());
    }
    if let Some(value) = prepared.first_owner.clone() {
        expected.push_put(b"\xF1switchyard/replay\0\0".to_vec(), value);
    }
    expected.push_put(
        b"\xF1switchyard/replay\0\x01".to_vec(),
        prepared.checkpoint.clone(),
    );
    assert_eq!(writer.apply(index, proposal).unwrap(), prepared.outcome);
    assert_eq!(store.write.lock().unwrap().take(), Some(expected));
    assert_eq!(writer.applied_index(), Ok(index));
    assert_eq!(writer.latest_applied_digest(), Ok(Some(digest)));
    let latest = store.scan_prefix(&[0xf1], 3).unwrap();
    assert!(
        prepare(catalog, &latest, index, proposal, (0, 0))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        writer.apply(index, proposal),
        Ok(IndexedApplyOutcome::AlreadyApplied)
    );
    assert!(store.write.lock().unwrap().is_none());
    prepared
}

#[test]
fn checkpoint_only_refusals_and_noops_interleave_with_exact_queue_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut catalog = catalog(&dir);
    let mut writer = IndexedWriter::open(Recording::default()).unwrap();
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    let patch = |update| CommandKind::UpdateQueue { update };
    let parent = QueueConfigUpdate {
        max_delivery_count: Some(17),
        ..Default::default()
    };
    let pair = QueueConfigUpdate {
        lock_duration_millis: Some(4500),
        ..Default::default()
    };
    for (at, kind, changed) in [
        (20, patch(parent), false),
        (1, create.clone(), true),
        (20, create, false),
        (2, patch(parent), true),
        (3, patch(pair), true),
        (20, patch(pair), false),
        (20, patch(Default::default()), false),
        (
            20,
            patch(QueueConfigUpdate {
                max_delivery_count: Some(0),
                ..Default::default()
            }),
            false,
        ),
        (
            20,
            patch(QueueConfigUpdate {
                requires_session: Some(true),
                ..Default::default()
            }),
            false,
        ),
        (
            20,
            patch(QueueConfigUpdate {
                capacity: Some(QueueCapacity::Finite {
                    max_size_bytes: 1 << 20,
                }),
                ..Default::default()
            }),
            false,
        ),
        (2, patch(parent), false),
    ] {
        let original = proposal(at, kind.clone());
        let staged = compare(&catalog, &mut writer, &original, 1);
        assert_eq!(staged.effect.is_some(), changed);
        if changed {
            let time = original.command().issued_at;
            match kind {
                CommandKind::CreateQueue { config } => {
                    create_queue(&mut catalog, owner(), time, config)
                }
                CommandKind::UpdateQueue { update } => {
                    update_queue(&mut catalog, owner(), time, update)
                }
                _ => unreachable!(),
            }
            .unwrap();
        }
        assert_eq!(writer.machine.last_applied_time().unwrap(), catalog.clock());
    }
}

#[test]
fn clock_regression_precedes_duplicate_create_in_both_policies() {
    let dir = tempfile::tempdir().unwrap();
    let mut catalog = catalog(&dir);
    let mut writer = IndexedWriter::open(Recording::default()).unwrap();
    let config = QueueConfig::default();
    let create = |at| proposal(at, CommandKind::CreateQueue { config });
    let time = Timestamp::from_millis(10);
    compare(&catalog, &mut writer, &create(10), 1);
    create_queue(&mut catalog, owner(), time, config).unwrap();
    let prior = catalog.queue(&owner()).copied();
    for (at, error) in [
        (
            1,
            BrokerError::ClockRegression {
                last_applied: time,
                proposed: Timestamp::from_millis(1),
            },
        ),
        (11, BrokerError::QueueAlreadyExists),
    ] {
        let stage = compare(&catalog, &mut writer, &create(at), 1);
        assert_eq!(stage.outcome, IndexedApplyOutcome::Refused(error.clone()));
        assert!(stage.effect.is_none());
        let result = create_queue(&mut catalog, owner(), Timestamp::from_millis(at), config);
        assert!(matches!(result, Err(QueueCommandError::Domain(e)) if e == error));
        assert_eq!(catalog.queue(&owner()).copied(), prior);
        assert_eq!(catalog.clock(), time);
    }
}

#[test]
fn later_generation_and_stale_original_keep_distinct_authority_before_clock() {
    let dir = tempfile::tempdir().unwrap();
    let mut catalog = catalog(&dir);
    let store = Recording::default();
    let mut writer = IndexedWriter::open(store.clone()).unwrap();
    let config = QueueConfig::default();
    writer
        .apply(1, &proposal(10, CommandKind::CreateQueue { config }))
        .unwrap();
    assert!(store.write.lock().unwrap().take().is_some());
    let stale = writer.machine.bind_entity(&ns(), &owner()).unwrap();
    drop(writer);
    // Seed equivalent later-generation images before reopening the ordinary owner.
    store
        .store
        .apply(
            WriteBatch::default().put(
                keys::entity_metadata(&ns(), &owner()),
                codec::encode(&Record {
                    generation: 9,
                    kind: Kind::Queue,
                    retired: false,
                })
                .unwrap(),
            ),
        )
        .unwrap();
    let mut writer = IndexedWriter::open(store).unwrap();
    catalog
        .insert(
            owner(),
            Queue {
                generation: 9,
                config,
                counters: Default::default(),
                shadow_counters: Default::default(),
            },
            Timestamp::from_millis(10),
        )
        .unwrap();
    let live = writer.machine.bind_entity(&ns(), &owner()).unwrap();
    let old = bound(1, stale);
    let rebound = bound(1, live.clone());
    let refusal = compare(&catalog, &mut writer, &old, 0);
    assert_eq!(
        refusal.outcome,
        IndexedApplyOutcome::Refused(BrokerError::StaleEntityBinding)
    );
    assert!(refusal.effect.is_none());
    let rows = writer.machine.store().scan_prefix(&[0xf1], 3).unwrap();
    assert!(matches!(
        prepare(&catalog, &rows, 2, &rebound, (0, 0)),
        Err(IndexedApplyError::ConflictingProposal { index: 2 })
    ));
    assert_eq!(
        writer.apply(2, &rebound),
        Err(IndexedApplyError::ConflictingProposal { index: 2 })
    );
    let effect = compare(&catalog, &mut writer, &bound(11, live), 1)
        .effect
        .unwrap();
    assert_eq!(effect.generation, 9);
    assert!(
        matches!(effect.change, Change::Update { parent, changed_shadow: Some(_) } if parent.lock_duration_millis == 4500)
    );
}

#[test]
fn malformed_frames_and_wrong_originals_precede_selection() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir);
    let update = proposal(
        1,
        CommandKind::UpdateQueue {
            update: Default::default(),
        },
    );
    let mut foreign = update.command().clone();
    foreign.namespace = NamespaceName::new("foreign").unwrap();
    let mut reserved = update.command().clone();
    reserved.entity = owner().dead_letter_queue().unwrap();
    for command in [foreign, reserved] {
        let original = DurableProposal::unbound(command);
        assert_eq!(
            prepare(&catalog, &[], 0, &original, (0, 0)),
            Err(corrupt("foreign or reserved queue target"))
        );
    }
    let owner = encode_owner_version(VERSION);
    let checkpoint = encode_checkpoint(Checkpoint {
        index: 1,
        proposal_hash: proposal_digest(&update).unwrap(),
    });
    let unknown = encode_owner_version(99);
    for (owner, checkpoint, error) in [
        (
            &owner[..39],
            &checkpoint[..71],
            corrupt("owner framing is malformed"),
        ),
        (
            &unknown[..],
            &checkpoint[..71],
            IndexedApplyError::UnsupportedVersion {
                found: 99,
                expected: VERSION,
            },
        ),
        (
            &owner[..],
            &checkpoint[..71],
            corrupt("checkpoint framing is malformed"),
        ),
    ] {
        let pair = Predecessor { owner, checkpoint };
        assert_eq!(
            measured_prepare(&catalog, Some(pair), 1, &update),
            (Err(error), (0, 0))
        );
    }
    for (prior, requested, error) in [
        (
            4,
            3,
            IndexedApplyError::UnexpectedIndex {
                requested: 3,
                expected: 5,
            },
        ),
        (
            4,
            6,
            IndexedApplyError::UnexpectedIndex {
                requested: 6,
                expected: 5,
            },
        ),
        (u64::MAX, 1, IndexedApplyError::IndexExhausted),
    ] {
        let checkpoint = encode_checkpoint(Checkpoint {
            index: prior,
            proposal_hash: proposal_digest(&update).unwrap(),
        });
        let pair = Predecessor {
            owner: &owner,
            checkpoint: &checkpoint,
        };
        assert_eq!(
            measured_prepare(&catalog, Some(pair), requested, &update),
            (Err(error), (0, 0))
        );
    }
}

#[test]
fn invalid_ownership_gaps_and_hard_domain_failures_return_no_stage() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir);
    let mut writer = IndexedWriter::open(Recording::default()).unwrap();
    let missing = bound(
        1,
        EntityBinding::new(ns(), owner(), owner(), EntityBindingKind::Queue, 8),
    );
    for (index, reads) in [(0, (0, 0)), (2, (0, 0)), (1, (1, 0))] {
        let error = writer.apply(index, &missing).unwrap_err();
        assert_eq!(prepare(&catalog, &[], index, &missing, reads), Err(error));
    }
    assert_eq!(writer.applied_index(), Ok(0));
    assert!(writer.machine.store().write.lock().unwrap().is_none());
    let path = EntityPath::new("topic/subscriptions/sub").unwrap();
    let unexpected = bound(
        1,
        EntityBinding::new(ns(), path.clone(), path, EntityBindingKind::Subscription, 1),
    );
    assert_eq!(
        prepare(&catalog, &[], 1, &unexpected, (0, 0)),
        Err(corrupt("foreign or reserved queue target"))
    );
    // The missing bound head above would fail preparation. An exact retry
    // must stop at F1, but cannot admit an unsupported original.
    let checkpoint = Checkpoint {
        index: 1,
        proposal_hash: proposal_digest(&missing).unwrap(),
    };
    let latest = [
        (owner_key(), encode_owner_version(VERSION)),
        (checkpoint_key(), encode_checkpoint(checkpoint)),
    ];
    assert_eq!(prepare(&catalog, &latest, 1, &missing, (0, 0)), Ok(None));
    let invalid_latest = [
        (owner_key(), encode_owner_version(VERSION)),
        (
            checkpoint_key(),
            encode_checkpoint(Checkpoint {
                index: 1,
                proposal_hash: proposal_digest(&unexpected).unwrap(),
            }),
        ),
    ];
    assert_eq!(
        prepare(&catalog, &invalid_latest, 1, &unexpected, (0, 0)),
        Err(corrupt("foreign or reserved queue target"))
    );
    let original = proposal(
        1,
        CommandKind::CreateQueue {
            config: Default::default(),
        },
    );
    compare(&catalog, &mut writer, &original, 1);
    let rows = writer.machine.store().scan_prefix(&[0xf1], 3).unwrap();
    let mut foreign = rows.clone();
    foreign[0].0 = b"\xF1other".to_vec();
    let mut extra = rows.clone();
    extra.push((b"\xF1switchyard/replay\0\x02".to_vec(), vec![]));
    let mut zero = rows.clone();
    let mut bytes = vec![0; 40];
    bytes.extend_from_slice(&checksum(b"switchyard indexed checkpoint v1\0", &bytes));
    zero[1].1 = bytes;
    for mut malformed in [
        foreign,
        extra,
        zero,
        rows[..1].to_vec(),
        rows[1..].to_vec(),
        vec![rows[1].clone(), rows[0].clone()],
        rows.clone(),
    ] {
        if malformed == rows {
            malformed[1].1[0] ^= 1;
        }
        assert!(matches!(
            prepare(&catalog, &malformed, 1, &original, (0, 0)),
            Err(IndexedApplyError::Corrupt { .. })
        ));
    }
    for version in [ANCHORED_OWNER_VERSION, LEASED_OWNER_VERSION] {
        let mut unsupported = rows.clone();
        unsupported[0].1 = encode_owner_version(version);
        assert_eq!(
            prepare(&catalog, &unsupported, 1, &original, (0, 0)),
            Err(corrupt(
                "protected queues require ordinary indexed ownership"
            ))
        );
    }
    for config in [
        QueueConfig {
            requires_session: true,
            ..Default::default()
        },
        QueueConfig {
            requires_duplicate_detection: true,
            ..Default::default()
        },
        QueueConfig {
            capacity: QueueCapacity::Finite {
                max_size_bytes: 1 << 20,
            },
            ..Default::default()
        },
    ] {
        let unsupported = proposal(1, CommandKind::CreateQueue { config });
        assert_eq!(
            prepare(&catalog, &[], 1, &unsupported, (0, 0)),
            Err(corrupt("unsupported protected queue original"))
        );
    }
    assert!(catalog.queue(&owner()).is_none());
    assert_eq!(catalog.clock(), Timestamp::UNIX_EPOCH);
}
