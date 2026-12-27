use super::*;
use crate::consensus::{self, Voter};
use domain::{
    BoundCommand, Command, CommandKind, EntityPath, IndexedApplyOutcome, QueueConfigUpdate,
    StateMachine, codec, keys,
};
use domain_scalars::head::Record;
use raft::eraftpb::{Entry, HardState};
use std::num::NonZeroU64;
use storage::{ConsensusMemoryStore, MemoryStore};

use super::super::composition::Hub;

// Synthetic controls are confined to the isolated logical fixture.
#[derive(Clone, PartialEq, Eq)]
struct IndexIdentity {
    version: NonZeroU64,
    id: [u8; 32],
}

#[derive(Clone, PartialEq, Eq)]
struct Confirmation {
    namespace: NamespaceName,
    group: [u8; 32],
    index: IndexIdentity,
}

fn identity() -> ConsensusIdentity {
    ConsensusIdentity::new(
        "cluster".into(),
        "queues".into(),
        NamespaceName::new("tenant").unwrap(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: ([127, 0, 0, 1], 3100 + i as u16).into(),
        }),
    )
    .unwrap()
}

fn index() -> IndexIdentity {
    IndexIdentity {
        version: NonZeroU64::new(7).unwrap(),
        id: [42; 32],
    }
}

fn command(name: &str, time: u64, kind: CommandKind) -> Command {
    Command::new(
        identity().namespace().clone(),
        EntityPath::new(name).unwrap(),
        Timestamp::from_millis(time),
        kind,
    )
}

fn create(name: &str, time: u64) -> DurableProposal {
    DurableProposal::unbound(command(
        name,
        time,
        CommandKind::CreateQueue {
            config: Default::default(),
        },
    ))
}

fn update(name: &str, time: u64) -> DurableProposal {
    DurableProposal::unbound(command(
        name,
        time,
        CommandKind::UpdateQueue {
            update: QueueConfigUpdate {
                max_delivery_count: Some(17),
                ..Default::default()
            },
        },
    ))
}

fn entry(position: u64, proposal: Option<&DurableProposal>) -> Entry {
    Entry {
        term: 2,
        index: position,
        data: proposal
            .map(|p| p.encode().unwrap())
            .unwrap_or_default()
            .into(),
        context: vec![0xab, 0xcd].into(),
        ..Default::default()
    }
}

#[derive(Clone)]
struct Image {
    rows: Vec<Row>,
    fact: Option<Confirmation>,
    local: u64,
    limits: ApplicationLimits,
    retained: RetainedLogLimits,
}

impl Image {
    fn check(&self) -> Result<(), Error> {
        let before = self.rows.clone();
        let fact = self.fact.clone();
        let identity = identity();
        let confirmation = self
            .fact
            .as_ref()
            .ok_or(Error::Corrupt("missing index confirmation"))?;
        if &confirmation.namespace != identity.namespace()
            || confirmation.group != identity.fingerprint()
            || confirmation.index != index()
        {
            return Err(Error::Corrupt("foreign group or index confirmation"));
        }
        let result = validate_rows(
            &self.rows,
            &identity,
            self.local,
            self.limits,
            self.retained,
        );
        assert_eq!(self.rows, before);
        assert!(self.fact == fact);
        result
    }

    fn refuse(&self) -> Error {
        self.check().unwrap_err()
    }

    fn replace(&mut self, key: &[u8], value: Value) {
        self.rows.iter_mut().find(|(k, _)| k == key).unwrap().1 = value;
    }

    fn add(&mut self, key: Key, value: Value) {
        let i = self.rows.partition_point(|(k, _)| k < &key);
        self.rows.insert(i, (key, value));
    }

    fn remove(&mut self, key: &[u8]) {
        let i = self.rows.iter().position(|(k, _)| k == key).unwrap();
        self.rows.remove(i);
    }
}

// Persist each authority independently so even inconsistent frontiers have
// real, internally valid framing, checksums and checkpoint digests.
fn image(
    log: &[Option<DurableProposal>],
    raft_commit: u64,
    appended: usize,
    committed: u64,
    applied: usize,
) -> Image {
    let identity = identity();
    let limits = ApplicationLimits::default();
    let retained = RetainedLogLimits::default();
    let hub = Hub::new(Box::new(ConsensusMemoryStore::default()), limits);
    let mut store = ConsensusStore::bootstrap(hub.f2(), identity.clone(), 2, retained).unwrap();
    let entries: Vec<_> = log
        .iter()
        .enumerate()
        .map(|(i, p)| entry(i as u64 + 1, p.as_ref()))
        .collect();
    store
        .persist(
            &entries,
            Some(&HardState {
                term: 2,
                vote: 1,
                commit: raft_commit,
                ..Default::default()
            }),
        )
        .unwrap();
    let state = MemoryStore::default();
    let mut journal = Journal::open(state.clone()).unwrap();
    let mut writer = IndexedWriter::open(state.clone()).unwrap();
    let originals: Vec<_> = log.iter().flatten().collect();
    for (i, p) in originals[..appended].iter().enumerate() {
        journal.append(i as u64 + 1, &p.encode().unwrap()).unwrap();
    }
    journal.commit(committed).unwrap();
    for (i, p) in originals[..applied].iter().enumerate() {
        writer.apply(i as u64 + 1, p).unwrap();
    }
    let mut rows = state.snapshot().unwrap().into_entries();
    if state.get(CLOCK).unwrap().is_none() {
        rows.insert(
            0,
            (
                keys::clock(),
                codec::encode(&Timestamp::UNIX_EPOCH).unwrap(),
            ),
        );
    }
    rows.extend(hub.image().unwrap());
    Image {
        rows,
        fact: Some(Confirmation {
            namespace: identity.namespace().clone(),
            group: identity.fingerprint(),
            index: index(),
        }),
        local: 2,
        limits,
        retained,
    }
}

fn populated() -> Image {
    image(
        &[
            None,
            Some(create("a", 10)),
            None,
            Some(create("b", 20)),
            Some(update("a", 30)),
            None,
            Some(update("b", 40)),
        ],
        6,
        3,
        2,
        2,
    )
}

#[test]
fn blanks_context_and_pending_windows_do_not_advance_application_ordinals() {
    image(&[], 0, 0, 0, 0).check().unwrap();
    image(&[None, None], 1, 0, 0, 0).check().unwrap();
    let log = [
        None,
        Some(create("a", 10)),
        None,
        Some(update("a", 20)),
        None,
    ];
    for (commit, appended, committed, applied) in [
        (0, 0, 0, 0),
        (3, 0, 0, 0),
        (3, 1, 0, 0),
        (3, 1, 1, 0),
        (4, 1, 1, 1),
        (5, 2, 1, 1),
        (5, 2, 2, 1),
        (5, 2, 2, 2),
    ] {
        image(&log, commit, appended, committed, applied)
            .check()
            .unwrap();
    }
    populated().check().unwrap();
    let other = command(
        "other",
        12,
        CommandKind::CreateQueue {
            config: domain::QueueConfig {
                dead_lettering_on_message_expiration: false,
                ..Default::default()
            },
        },
    );
    image(&[Some(DurableProposal::unbound(other))], 1, 1, 1, 1)
        .check()
        .unwrap();
    // A later refusal does not lower the previous Clock.
    image(&[Some(create("a", 20)), Some(update("a", 10))], 2, 2, 2, 2)
        .check()
        .unwrap();
}

#[test]
fn controls_are_required_at_bootstrap_after_refusal_and_after_effects() {
    let refused = image(&[Some(update("missing", 10))], 1, 1, 1, 1);
    assert_eq!(
        refused.rows[0].1,
        codec::encode(&Timestamp::UNIX_EPOCH).unwrap()
    );
    assert_eq!(refused.rows[1].0[0], 0xf0);
    for valid in [image(&[], 0, 0, 0, 0), refused, populated()] {
        valid.check().unwrap();
        let mut bad = valid.clone();
        bad.remove(CLOCK);
        bad.refuse();
        let mut bad = valid.clone();
        bad.rows[0].1.push(0);
        bad.refuse();
        let mut bad = valid.clone();
        bad.fact = None;
        bad.refuse();
        for change in 0..4 {
            let mut bad = valid.clone();
            let fact = bad.fact.as_mut().unwrap();
            match change {
                0 => fact.namespace = NamespaceName::new("foreign").unwrap(),
                1 => fact.group[0] ^= 1,
                2 => fact.index.version = NonZeroU64::new(8).unwrap(),
                _ => fact.index.id[0] ^= 1,
            }
            bad.refuse();
        }
        let mut bad = valid.clone();
        bad.local = 1;
        assert!(matches!(
            bad.refuse(),
            Error::Consensus(consensus::ConsensusError::ForeignIdentity)
        ));
    }
    let mut pending = image(&[Some(create("q", 5))], 1, 1, 1, 0);
    pending.replace(CLOCK, codec::encode(&Timestamp::from_millis(1)).unwrap());
    pending.refuse();
    let mut ahead = populated();
    ahead.replace(CLOCK, codec::encode(&Timestamp::from_millis(21)).unwrap());
    ahead.refuse();
    let mut unindexed = populated();
    unindexed.rows.retain(|(key, _)| key[0] != 0xf1);
    unindexed.replace(CLOCK, codec::encode(&Timestamp::UNIX_EPOCH).unwrap());
    unindexed.refuse();

    let ordinary = MemoryStore::default();
    ordinary
        .apply(WriteBatch::default().put(CLOCK, codec::encode(&Timestamp::UNIX_EPOCH).unwrap()))
        .unwrap();
    assert!(matches!(
        IndexedWriter::open(ordinary),
        Err(domain::IndexedApplyError::PopulatedStore)
    ));
}

#[test]
fn every_row_is_owned_and_bounded_before_family_scans() {
    let valid = populated();
    for key in [
        vec![],
        vec![0, 1],
        vec![1],
        vec![2],
        vec![3],
        vec![0x11],
        vec![0x13],
        vec![0xf0],
        vec![0xf1],
        vec![0xf2],
        vec![0xf3],
        vec![0xff],
    ] {
        let mut bad = valid.clone();
        bad.add(key, vec![1]);
        bad.refuse();
    }
    for (k, v) in &valid.rows {
        let mut duplicate = valid.clone();
        duplicate.add(k.clone(), v.clone());
        duplicate.refuse();
    }
    let mut unordered = valid.clone();
    unordered.rows.swap(1, 2);
    unordered.refuse();
    for change in 0..5 {
        let mut bad = valid.clone();
        match change {
            0 => bad.limits.max_rows = bad.rows.len() - 1,
            1 => {
                bad.limits.max_image_bytes = bad
                    .rows
                    .iter()
                    .map(|(k, v)| k.len() + v.len())
                    .sum::<usize>()
                    - 1
            }
            2 => bad.limits.max_key_bytes = 1,
            3 => bad.limits.max_value_bytes = 1,
            _ => bad.retained.max_entries = 6,
        }
        bad.refuse();
    }
    for tag in [0xf0, 0xf1] {
        let view = Family::new(&valid.rows, tag);
        assert!(view.apply(WriteBatch::default()).is_err());
        assert!(view.get(CLOCK).unwrap().is_none());
        assert!(
            view.scan_from(b"", b"", 100)
                .unwrap()
                .iter()
                .all(|(k, _)| k[0] == tag)
        );
    }
    let mut raft = Raft(Family::new(&valid.rows, 0xf2));
    assert!(raft.apply(WriteBatch::default()).is_err());
    assert!(raft.get(&journal::entry_key(1)).unwrap().is_none());
}

#[test]
fn holes_partial_owners_and_bad_hard_state_are_refused() {
    let valid = populated();
    for (key, _) in &valid.rows {
        if key[0] >= 0xf0 {
            let mut damaged = valid.clone();
            let (_, value) = damaged.rows.iter_mut().find(|(k, _)| k == key).unwrap();
            *value.last_mut().unwrap() ^= 1;
            damaged.refuse();
        }
        if key == &journal::entry_key(3) || key == &consensus::entry_key(7) {
            continue; // removing an entire pending tail is a different valid window
        }
        let mut bad = valid.clone();
        bad.remove(key);
        bad.refuse();
    }
    let mut bad = valid.clone();
    bad.rows
        .retain(|(k, _)| k != &journal::entry_key(2) && k != &journal::entry_key(3));
    assert!(matches!(bad.refuse(), Error::Journal(_)));
    let mut bad = valid.clone();
    for (vote, commit) in [(9, 6), (1, 8)] {
        let hs = HardState {
            term: 2,
            vote,
            commit,
            ..Default::default()
        };
        bad.replace(
            &consensus::key(consensus::HARD_STATE),
            consensus::codec::encode_hard_state(&hs).unwrap(),
        );
        assert!(matches!(bad.refuse(), Error::Consensus(_)));
    }
    let original = create("a", 10);
    let state = MemoryStore::default();
    let mut writer = IndexedWriter::open(state.clone()).unwrap();
    writer.apply(1, &original).unwrap();
    state
        .apply(writer.prepare_snapshot_anchor_owner(&original).unwrap())
        .unwrap();
    let (key, value) = state.scan_prefix(&[0xf1], 1).unwrap().pop().unwrap();
    bad = valid;
    bad.replace(&key, value);
    assert!(matches!(
        bad.refuse(),
        Error::Corrupt("unsupported indexed owner")
    ));
}

#[test]
fn committed_proposals_bound_journal_and_checkpoint_even_with_blanks() {
    let log = [None, Some(create("a", 10)), None, Some(update("a", 20))];
    for bad in [image(&log, 3, 2, 1, 1), image(&log, 4, 2, 1, 2)] {
        assert!(matches!(bad.refuse(), Error::Corrupt(_)));
    }
    let valid = populated();
    let alternate = image(
        &[
            Some(create("a", 11)),
            Some(create("b", 21)),
            Some(update("a", 31)),
        ],
        3,
        3,
        2,
        2,
    );
    for i in 1..=3 {
        let key = journal::entry_key(i);
        let mut bad = valid.clone();
        bad.replace(
            &key,
            Family::new(&alternate.rows, 0xf0)
                .get(&key)
                .unwrap()
                .unwrap(),
        );
        assert!(matches!(
            bad.refuse(),
            Error::Corrupt("F0 differs from committed F2 original")
        ));
    }
    let (k, v) = Family::new(&alternate.rows, 0xf1)
        .scan_prefix(&[0xf1], 2)
        .unwrap()
        .pop()
        .unwrap();
    let mut bad = valid;
    bad.replace(&k, v);
    assert!(matches!(
        bad.refuse(),
        Error::Indexed(domain::IndexedApplyError::ConflictingProposal { index: 2 })
    ));
}

#[test]
fn retained_generation_survives_later_heads_and_stale_refusal() {
    let state = MemoryStore::default();
    let mut writer = IndexedWriter::open(state.clone()).unwrap();
    let machine = StateMachine::new(state.clone());
    let first = create("a", 10);
    writer.apply(1, &first).unwrap();
    let ns = &first.command().namespace;
    let owner = &first.command().entity;
    let old = machine.bind_entity(ns, owner).unwrap();
    let head = Record {
        kind: Kind::Queue,
        generation: 7,
        retired: false,
    };
    state
        .apply(WriteBatch::default().put(
            keys::entity_metadata(ns, owner),
            codec::encode(&head).unwrap(),
        ))
        .unwrap();
    let current = machine.bind_entity(ns, owner).unwrap();
    assert_eq!((old.generation(), current.generation()), (1, 7));
    let bound = |binding, t| {
        DurableProposal::bound(BoundCommand::new(binding, update("a", t).command().clone()))
            .unwrap()
    };
    let later = bound(current.clone(), 20);
    let stale = bound(old, 30);
    let log = [
        Some(first.clone()),
        Some(later.clone()),
        Some(stale.clone()),
    ];
    assert!(matches!(
        writer.apply(2, &later).unwrap(),
        IndexedApplyOutcome::Applied(_)
    ));
    for applied in [2, 3] {
        if applied == 3 {
            assert!(matches!(
                writer.apply(3, &stale).unwrap(),
                IndexedApplyOutcome::Refused(domain::BrokerError::StaleEntityBinding)
            ));
        }
        let mut valid = image(&log, 3, 3, 3, 0);
        valid.rows.retain(|(key, _)| key[0] >= 0xf0);
        for (k, v) in state.snapshot().unwrap().into_entries() {
            valid.add(k, v);
        }
        valid.check().unwrap();
        // Even a valid binding for today's head changes the retained original.
        let mut bad = valid;
        bad.replace(
            &consensus::entry_key(3),
            consensus::codec::encode_entry(&entry(3, Some(&bound(current.clone(), 30)))).unwrap(),
        );
        bad.refuse();
    }
}

#[test]
fn queue_authority_excludes_bound_creation_topics_and_shadow_targets() {
    let machine = StateMachine::new(MemoryStore::default());
    let first = create("a", 1);
    machine.apply(first.command()).unwrap();
    let topic = command(
        "topic",
        2,
        CommandKind::CreateTopic {
            config: Default::default(),
        },
    );
    machine.apply(&topic).unwrap();
    for proposal in [
        create("a", 3),
        update("topic", 3),
        update("a/$deadletterqueue", 3),
    ] {
        let cmd = proposal.command();
        let binding = machine.bind_entity(&cmd.namespace, &cmd.entity).unwrap();
        let original = DurableProposal::bound(BoundCommand::new(binding, cmd.clone())).unwrap();
        assert!(matches!(
            image(&[None, Some(original)], 1, 0, 0, 0).refuse(),
            Error::InvalidProposal
        ));
    }
    image(&[Some(create("a/$deadletterqueue", 1))], 0, 0, 0, 0).refuse();
}

#[test]
fn queue_rows_require_local_complete_live_owners() {
    let valid = populated();
    let ns = identity().namespace().clone();
    let owner = EntityPath::new("a").unwrap();
    let key = keys::entity_metadata(&ns, &owner);
    for (generation, kind, retired) in [
        (0, Kind::Queue, false),
        (1, Kind::Topic, false),
        (1, Kind::Queue, true),
    ] {
        let mut bad = valid.clone();
        bad.replace(
            &key,
            codec::encode(&Record {
                generation,
                kind,
                retired,
            })
            .unwrap(),
        );
        bad.refuse();
    }
    let mut bad = valid;
    let foreign = NamespaceName::new("foreign").unwrap();
    let shadow = owner.dead_letter_queue().unwrap();
    for (from, to) in [
        (key, keys::entity_metadata(&foreign, &owner)),
        (
            keys::queue_config(&ns, &owner),
            keys::queue_config(&foreign, &owner),
        ),
        (
            keys::queue_config(&ns, &shadow),
            keys::queue_config(&foreign, &shadow),
        ),
    ] {
        let value = bad.rows.iter().find(|(k, _)| *k == from).unwrap().1.clone();
        bad.remove(&from);
        bad.add(to, value);
    }
    assert!(matches!(
        bad.refuse(),
        Error::Corrupt("foreign queue namespace")
    ));
}

#[test]
fn late_pending_profile_checks_leave_patch_policy_to_apply() {
    use domain::{QueueCapacity, QueueConfig};
    let finite = QueueCapacity::Finite {
        max_size_bytes: 1 << 20,
    };
    let mut log = vec![None; consensus::MAX_CONSENSUS_PAGE_ENTRIES + 3];
    log[0] = Some(create("q", 10));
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
            capacity: finite,
            ..Default::default()
        },
    ] {
        *log.last_mut().unwrap() = Some(DurableProposal::unbound(command(
            "other",
            11,
            CommandKind::CreateQueue { config },
        )));
        assert!(matches!(
            image(&log, 1, 1, 1, 1).refuse(),
            Error::InvalidProposal
        ));
    }
    for update in [
        QueueConfigUpdate {
            max_delivery_count: Some(0),
            ..Default::default()
        },
        QueueConfigUpdate {
            requires_session: Some(true),
            ..Default::default()
        },
        QueueConfigUpdate {
            capacity: Some(finite),
            ..Default::default()
        },
    ] {
        *log.last_mut().unwrap() = Some(DurableProposal::unbound(command(
            "q",
            11,
            CommandKind::UpdateQueue { update },
        )));
        image(&log, 1, 1, 1, 1).check().unwrap();
    }
}

#[test]
fn uncommitted_suffix_is_checked_through_the_last_page() {
    let mut log = vec![None; consensus::MAX_CONSENSUS_PAGE_ENTRIES + 3];
    log[1] = Some(create("q", 10));
    let last = log.len() as u64;
    let valid = image(&log, 2, 1, 1, 1);
    valid.check().unwrap();
    let mut hole = valid.clone();
    hole.remove(&consensus::entry_key(last - 1));
    hole.refuse();
    let unsupported = DurableProposal::unbound(command("q", 11, CommandKind::ExpireSessionLocks));
    *log.last_mut().unwrap() = Some(unsupported);
    assert!(matches!(
        image(&log, 2, 1, 1, 1).refuse(),
        Error::InvalidProposal
    ));
    assert!(matches!(
        image(&log, last, 1, 1, 1).refuse(),
        Error::InvalidProposal
    ));

    let mut foreign = create("q", 12).command().clone();
    foreign.namespace = NamespaceName::new("foreign").unwrap();
    let foreign = DurableProposal::unbound(foreign);
    let mut malformed = entry(last, Some(&create("q", 12)));
    let mut bytes = malformed.data.to_vec();
    bytes.push(0);
    malformed.data = bytes.into();
    for original in [
        entry(last, Some(&foreign)),
        malformed,
        Entry {
            entry_type: raft::eraftpb::EntryType::EntryConfChangeV2,
            ..entry(last, None)
        },
    ] {
        let mut bad = valid.clone();
        bad.replace(
            &consensus::entry_key(last),
            consensus::codec::encode_entry(&original).unwrap(),
        );
        assert!(matches!(bad.refuse(), Error::Consensus(_)));
    }
}
