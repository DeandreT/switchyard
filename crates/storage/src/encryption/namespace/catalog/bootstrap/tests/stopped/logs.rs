use super::*;
use crate::{consensus_codec as raft, journal_codec as journal};
use domain_scalars::indexed;
use raft_proto::eraftpb::{Entry, HardState};
use sha2::{Digest, Sha256};
use std::io::Write;

// Frozen SWDP v1 bodies: unbound, warehouse, one-character target, time,
// CreateQueue(default) or UpdateQueue(max_delivery_count = 0). The cluster
// consumer constructs these independently through domain and all three writers.
const A: &[u8] = b"SWDP\0\0\0\x01\0\0\0\x1c\0\x09warehouse\x01a\x0a\0\xe0\xd4\x03\x0a\0\x80\x80\x10\0\0\xc0\xcf\x24";
const B: &[u8] = b"SWDP\0\0\0\x01\0\0\0\x1c\0\x09warehouse\x01b\x14\0\xe0\xd4\x03\x0a\0\x80\x80\x10\0\0\xc0\xcf\x24";
const REFUSAL: &[u8] = b"SWDP\0\0\0\x01\0\0\0\x17\0\x09warehouse\x01a\x1e\x1b\0\x01\0\0\0\0\0\0";
const SESSION: &[u8] = b"SWDP\0\0\0\x01\0\0\0\x1c\0\x09warehouse\x01c\x28\0\xe0\xd4\x03\x0a\0\x80\x80\x10\x01\0\xc0\xcf\x24";

fn root(local: u64) -> Vec<u8> {
    let group = raft::group_bytes(
        "fixture",
        "catalog",
        "warehouse",
        [1, 2, 3].map(|id| (id, ([127, 0, 0, 1], 9000 + id as u16).into())),
    );
    assert_eq!(raft::fingerprint(&group), GROUP_ID);
    raft::encode_root(&raft::replica_bytes(group, local)).unwrap()
}

#[test]
fn genesis_exact_controls_and_framed_defaults() {
    use crate::encryption::{namespace::catalog::voter::Placement, open_value};

    let mut placement = Placement {
        cluster: "fixture",
        group: "catalog",
        namespace: &ns(),
        voters: [1, 2, 3].map(|id| (id, ([127, 0, 0, 1], 9000 + id as u16).into())),
    };
    let [provider, ..] = providers();
    let operations = FixtureKeyOperations(&provider);
    let secret = index();
    let confirmation = secret.confirmation(&group(&ns(), GROUP_ID).unwrap().0);
    for (local, id) in [(1, FIRST), (2, SECOND)] {
        let sealed = placement.genesis(local, &operations, 2, &secret).unwrap();
        let [(marker, profile), (key, inventory)] = sealed.meta();
        assert_eq!(marker.as_slice(), FORMAT_VERSION_KEY);
        assert_eq!(profile.as_slice(), VOTER_PROFILE.to_be_bytes());
        assert_eq!(key.as_slice(), CONTROL);
        assert_eq!(inventory.len(), 120);
        let mut physical = Scope::new(ns().as_str().into(), id).unwrap();
        physical.profile = VOTER_PROFILE;
        let (inventory, _) =
            Inventory::recover(&physical, &operations, inventory, Intent::Resume(2)).unwrap();
        let expected = [
            (
                CLOCK.to_vec(),
                Record::Clock,
                codec::encode(&Timestamp::UNIX_EPOCH).unwrap(),
            ),
            (raft::key(raft::ROOT), Record::Consensus, root(local)),
            (
                raft::key(raft::HARD_STATE),
                Record::Consensus,
                raft::encode_hard_state(&HardState::default()).unwrap(),
            ),
            (INDEX_EPOCH.to_vec(), Record::Owner, confirmation.clone()),
        ];
        for ((key, frame), (address, record, bytes)) in sealed.records().iter().zip(expected) {
            assert_eq!(key, &address);
            let value = open_value(&physical, record, key, frame.clone(), |id| {
                inventory.keys.get(&id)
            })
            .unwrap();
            assert_eq!(value, bytes);
        }
    }
    provider.requests.borrow_mut().clear();
    assert!(placement.genesis(4, &operations, 2, &secret).is_err());
    placement.voters.swap(0, 1);
    assert!(placement.genesis(1, &operations, 2, &secret).is_err());
    placement.voters[0] = placement.voters[1];
    assert!(placement.genesis(1, &operations, 2, &secret).is_err());
    assert!(provider.requests.borrow().is_empty());
}

fn checkpoint(index: u64, original: &[u8]) -> Vec<u8> {
    let proposal_hash = Sha256::new()
        .chain_update(b"switchyard indexed proposal v1\0")
        .chain_update(original)
        .finalize()
        .into();
    indexed::encode_checkpoint(indexed::Checkpoint {
        index,
        proposal_hash,
    })
}

fn entry(index: u64, data: &[u8]) -> Vec<u8> {
    raft::encode_entry(&Entry {
        index,
        term: 2,
        data: data.to_vec().into(),
        context: vec![0xab, 0xcd].into(),
        ..Default::default()
    })
    .unwrap()
}

#[derive(Clone, Copy)]
enum Case {
    First,
    Second,
    Refusal,
    Pending,
}

fn fixed(case: Case) -> Seed {
    let (id, local) = if matches!(case, Case::Second) {
        (SECOND, 2)
    } else {
        (FIRST, 1)
    };
    let mut seed = Seed::at(
        id,
        Timestamp::from_millis(if matches!(case, Case::Pending) { 20 } else { 0 }),
    );
    seed.put(raft::key(raft::ROOT), Record::Consensus, &root(local));
    let (commit, last, originals, applied): (_, _, &[&[u8]], _) = match case {
        Case::First | Case::Second => (0, 0, &[], 0),
        Case::Refusal => (1, 1, &[REFUSAL], 1),
        Case::Pending => {
            seed.pair("a", 1, false);
            seed.pair("b", 1, true);
            (5, 67, &[A, B, REFUSAL], 2)
        }
    };
    let hs = if commit == 0 {
        HardState::default()
    } else {
        HardState {
            term: 2,
            vote: 1,
            commit,
            ..Default::default()
        }
    };
    seed.put(
        raft::key(raft::HARD_STATE),
        Record::Consensus,
        &raft::encode_hard_state(&hs).unwrap(),
    );
    if last == 0 {
        return seed;
    }
    for i in 1..=last {
        let data = match (case, i) {
            (Case::Refusal, _) | (_, 4 | 5 | 67) => REFUSAL,
            (_, 2) => A,
            (_, 3) => B,
            _ => &[],
        };
        seed.put(raft::entry_key(i), Record::Consensus, &entry(i, data));
    }
    let (key, version) = journal::root(journal::JOURNAL_FORMAT_VERSION);
    seed.put(key, Record::Journal, &version);
    seed.put(
        journal::metadata_key(journal::FRONTIER_TAG),
        Record::Journal,
        &journal::encode_frontier(applied),
    );
    for (offset, original) in originals.iter().enumerate() {
        let i = offset as u64 + 1;
        seed.put(
            journal::entry_key(i),
            Record::Journal,
            &journal::encode_entry(i, original).unwrap(),
        );
    }
    seed.put(
        indexed::owner_key(),
        Record::Checkpoint,
        &indexed::encode_owner_version(indexed::VERSION),
    );
    seed.put(
        indexed::checkpoint_key(),
        Record::Checkpoint,
        &checkpoint(applied, originals[applied as usize - 1]),
    );
    seed
}

#[test]
#[ignore = "paired with cluster's accept_sealed_stopped_voters"]
fn emit_stopped_voter_ciphertext() {
    let dir = std::path::PathBuf::from(std::env::var_os("SWITCHYARD_CATALOG_HANDOFF").unwrap());
    assert!(dir.is_absolute() && dir.symlink_metadata().unwrap().is_dir());
    let mut bytes = Vec::new();
    let mut push = |frame: &[u8]| {
        assert!((1..=512).contains(&frame.len()));
        bytes.extend_from_slice(&(frame.len() as u16).to_be_bytes());
        bytes.extend_from_slice(frame);
    };
    for case in [Case::First, Case::Second, Case::Refusal, Case::Pending] {
        let mut seed = fixed(case);
        for frame in std::iter::once(&seed.inventory).chain(seed.rows.values()) {
            push(frame);
        }
        if matches!(case, Case::Pending) {
            // Same scope and epoch; each replacement authenticates at the
            // intended address so the refusal must come from semantics.
            for (key, record, raw) in [
                (
                    journal::entry_key(3),
                    Record::Journal,
                    journal::encode_entry(3, A).unwrap(),
                ),
                (
                    indexed::checkpoint_key(),
                    Record::Checkpoint,
                    checkpoint(2, A),
                ),
                (raft::key(raft::ROOT), Record::Consensus, root(2)),
                (raft::entry_key(67), Record::Consensus, entry(67, SESSION)),
            ] {
                seed.put(key.clone(), record, &raw);
                push(&seed.rows[&key]);
            }
        }
    }
    assert!(bytes.len() <= 32 * 1024);
    std::fs::File::create_new(dir.join("stopped-voter.ciphertext"))
        .unwrap()
        .write_all(&bytes)
        .unwrap();
}

#[test]
fn stopped_controls_and_exact_log_addresses_precede_acceptance() {
    for case in 0..7 {
        let mut seed = fixed(Case::Pending);
        match case {
            0 | 1 => {
                seed.rows
                    .get_mut(&keys::entity_metadata(
                        &ns(),
                        &EntityPath::new("a").unwrap(),
                    ))
                    .unwrap()[0] = 0xff;
                if case == 0 {
                    seed.put(INDEX_EPOCH.to_vec(), Record::Owner, &[0; 40]);
                } else {
                    seed.put(CLOCK.to_vec(), Record::Clock, &[1, 128, 0]);
                }
            }
            2 => seed.put(raft::entry_key(2), Record::Consensus, &entry(3, A)),
            3 => seed.put(
                journal::entry_key(2),
                Record::Journal,
                &journal::encode_entry(1, A).unwrap(),
            ),
            4 => seed.put(indexed::checkpoint_key(), Record::Checkpoint, &[0; 72]),
            5 => seed.put(
                raft::key(raft::HARD_STATE),
                Record::Journal,
                &raft::encode_hard_state(&HardState::default()).unwrap(),
            ),
            _ => seed.put(
                raft::key(raft::ROOT),
                Record::Consensus,
                &raft::encode_hard_state(&HardState::default()).unwrap(),
            ),
        }
        let mut image = Image::stopped([
            (FORMAT_VERSION_KEY, &VOTER_PROFILE.to_be_bytes()),
            (CONTROL, &seed.inventory),
        ])
        .unwrap();
        for (key, frame) in seed.rows {
            image = image.record(&key, &frame).unwrap();
        }
        assert!(matches!(
            image.authenticate(
                &ns(),
                GROUP_ID,
                FIRST,
                &FixtureKeyOperations(&keys()),
                2,
                &index()
            ),
            Err(Error::Corrupt)
        ));
    }
}
