use super::*;
mod logs;
use crate::encryption::namespace::{
    CONTROL, Inventory,
    catalog::{binding, voter::Image},
};
use domain_scalars::{
    QueueConfig, QueueCounters,
    head::{Kind, Record as Head},
    keys,
};

// ConsensusIdentity("fixture", "catalog", "warehouse", 1..=3 at
// 127.0.0.1:9001..=9003) and the existing scope_id for voters 1 and 2.
const GROUP_ID: [u8; 32] = [
    47, 65, 39, 72, 188, 79, 192, 11, 135, 204, 0, 7, 61, 44, 251, 16, 114, 123, 172, 40, 229, 41,
    24, 247, 92, 211, 67, 105, 37, 151, 49, 95,
];
const FIRST: [u8; 32] = [
    189, 14, 189, 148, 213, 152, 7, 145, 40, 61, 177, 66, 30, 170, 187, 165, 108, 236, 122, 103,
    64, 140, 240, 48, 237, 159, 101, 218, 198, 103, 86, 168,
];
const SECOND: [u8; 32] = [
    47, 67, 2, 250, 53, 92, 169, 21, 251, 126, 7, 122, 231, 152, 97, 60, 137, 2, 145, 77, 162, 192,
    228, 135, 45, 238, 83, 15, 77, 130, 137, 251,
];

struct Seed {
    inventory: Vec<u8>,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    scope: Scope,
    writer: Epoch,
}

impl Seed {
    fn new(id: [u8; 32], populated: bool) -> Self {
        let mut seed = Self::at(id, Timestamp::from_millis(321));
        if populated {
            seed.pair("orders", 1, false);
            seed.pair("returns", 17, true);
        }
        seed
    }

    fn at(id: [u8; 32], clock: Timestamp) -> Self {
        let mut scope = Scope::new(ns().as_str().into(), id).unwrap();
        scope.profile = VOTER_PROFILE;
        let operations = FixtureKeyOperations(&keys());
        let first = Inventory::default().plan(&scope, &operations, 1).unwrap();
        let (mut inventory, _) =
            Inventory::recover(&scope, &operations, &first.control, ROTATE).unwrap();
        let mut plan = inventory.plan(&scope, &operations, 2).unwrap();
        let controls = Controls::seal(
            &mut plan.writer,
            &scope,
            &group(&ns(), GROUP_ID).unwrap().0,
            clock,
            &index(),
        )
        .unwrap();
        Self {
            inventory: plan.control,
            rows: BTreeMap::from([
                (CLOCK.to_vec(), controls.clock),
                (INDEX_EPOCH.to_vec(), controls.index),
            ]),
            scope,
            writer: plan.writer,
        }
    }

    fn put(&mut self, key: Vec<u8>, record: Record<'_>, raw: &[u8]) {
        self.rows.insert(
            key.clone(),
            self.writer.seal(&self.scope, record, &key, raw).unwrap(),
        );
    }

    fn pair(&mut self, name: &str, generation: u64, explicit_shadow: bool) {
        let owner = EntityPath::new(name).unwrap();
        let head = Head {
            generation,
            kind: Kind::Queue,
            retired: false,
        };
        self.put(
            keys::entity_metadata(&ns(), &owner),
            Record::Owner,
            &codec::encode(&head).unwrap(),
        );
        let config = QueueConfig::default();
        for (target, config) in [
            (owner.clone(), config),
            (
                owner.dead_letter_queue().unwrap(),
                config.dead_letter_shadow(),
            ),
        ] {
            let key = keys::queue_config(&ns(), &target);
            let context = binding(&key, owner.clone(), target.clone(), generation);
            self.put(
                key,
                context.record(),
                &codec::queue::encode_endpoint(&target, &config).unwrap(),
            );
            if (target != owner) == explicit_shadow {
                self.put(
                    keys::queue_counters(&ns(), &target),
                    context.record(),
                    &codec::encode(&QueueCounters::default()).unwrap(),
                );
            }
        }
    }

    fn image(&self) -> Result<Image, Error> {
        let image = Image::new([
            (FORMAT_VERSION_KEY, &VOTER_PROFILE.to_be_bytes()),
            (CONTROL, &self.inventory),
        ])?;
        self.rows
            .iter()
            .try_fold(image, |image, (key, value)| image.record(key, value))
    }
}

#[test]
fn complete_image_checks_every_retained_version_without_planning() {
    for id in [FIRST, SECOND] {
        let seed = Seed::new(id, true);
        let [provider, ..] = providers();
        let catalog = seed
            .image()
            .unwrap()
            .verify(
                &ns(),
                GROUP_ID,
                id,
                &FixtureKeyOperations(&provider),
                2,
                &index(),
            )
            .unwrap();
        assert_eq!(*provider.requests.borrow(), [2, 1, 2]);
        assert_eq!(catalog.queues().len(), 2);
        let pair = &catalog.queues()[&EntityPath::new("returns").unwrap()];
        assert_eq!(pair.generation, 17);
        assert_eq!(pair.counters, None);
        assert_eq!(pair.shadow_counters, Some(QueueCounters::default()));
        for (group, physical) in [([9; 32], id), (GROUP_ID, [9; 32])] {
            assert!(
                seed.image()
                    .unwrap()
                    .verify(
                        &ns(),
                        group,
                        physical,
                        &FixtureKeyOperations(&keys()),
                        2,
                        &index()
                    )
                    .is_err()
            );
        }
    }
}

#[test]
fn both_controls_precede_the_first_head_open() {
    let head = keys::entity_metadata(&ns(), &EntityPath::new("orders").unwrap());
    for case in 0..5 {
        let mut seed = Seed::new(FIRST, true);
        // A distinguishable envelope-version error proves whether the head
        // was opened. Its key sorts before the index confirmation.
        seed.rows.get_mut(&head).unwrap()[0] = 0xff;
        match case {
            0 => {
                seed.rows.remove(CLOCK);
            }
            1 => {
                seed.rows.remove(INDEX_EPOCH);
            }
            2 => seed.put(CLOCK.to_vec(), Record::Clock, &[1, 128, 0]),
            3 => seed.put(INDEX_EPOCH.to_vec(), Record::Owner, &[0; 40]),
            _ => {}
        }
        let result = seed.image().unwrap().verify(
            &ns(),
            GROUP_ID,
            FIRST,
            &FixtureKeyOperations(&keys()),
            2,
            &index(),
        );
        if case == 4 {
            assert!(matches!(result, Err(Error::EnvelopeVersion)));
        } else {
            assert!(matches!(result, Err(Error::Corrupt)));
        }
    }
}

#[test]
fn authenticated_stale_or_noncanonical_members_refuse() {
    let owner = EntityPath::new("returns").unwrap();
    let shadow = owner.dead_letter_queue().unwrap();
    for case in 0..6 {
        let mut seed = Seed::new(FIRST, true);
        let key = keys::queue_config(&ns(), &shadow);
        let context = binding(&key, owner.clone(), shadow.clone(), 17);
        match case {
            0 => seed.put(CLOCK.to_vec(), Record::Clock, &[1, 128, 0]),
            1 => seed.put(
                keys::entity_metadata(&ns(), &owner),
                Record::Owner,
                &[1, 16, 0, 0],
            ),
            2 => seed.put(
                keys::entity_metadata(&ns(), &owner),
                Record::Owner,
                &[1, 17, 0, 1],
            ),
            3 => seed.put(
                key,
                context.record(),
                &codec::queue::encode(&QueueConfig::default()).unwrap(),
            ),
            4 => seed.put(
                keys::queue_counters(&ns(), &shadow),
                context.record(),
                &[1, 129, 0, 1],
            ),
            _ => seed.put(
                keys::entity_metadata(&ns(), &shadow),
                Record::Owner,
                &[1, 17, 0, 0],
            ),
        }
        assert!(
            seed.image()
                .unwrap()
                .verify(
                    &ns(),
                    GROUP_ID,
                    FIRST,
                    &FixtureKeyOperations(&keys()),
                    2,
                    &index()
                )
                .is_err()
        );
    }
}

#[test]
fn image_rejects_duplicate_descending_and_oversized_rows_before_copying() {
    let seed = Seed::new(FIRST, false);
    let frame = &seed.rows[CLOCK];
    for key in [CLOCK, INDEX_EPOCH, &[], &[1; 4097]] {
        assert!(seed.image().unwrap().record(key, frame).is_err());
    }
    assert!(seed.image().unwrap().record(&[255], &[1; 256]).is_err());
    for size in [4, 4096] {
        let mut image = seed.image().unwrap();
        let mut key = vec![255; size];
        let mut count = 0;
        loop {
            key[1..4].copy_from_slice(&u32::to_be_bytes(count)[1..]);
            match image.record(&key, frame) {
                Ok(next) => image = next,
                Err(Error::Limit) => break,
                _ => panic!("unexpected ordering failure"),
            }
            count += 1;
            assert!(count <= 2048 * 5);
        }
        if size == 4 {
            assert_eq!(count, 2048 * 5);
        } else {
            assert!(count < 2048);
        }
    }
}

// Explicit two-test handoff in a fresh private qualification directory.
// Only fixed test ciphertext, in key order; never paths, keys or plaintext.
#[test]
#[ignore = "paired with cluster's inspect_seeded_voter_catalogs"]
fn emit_voter_catalog_ciphertext() {
    use std::io::Write;
    let dir = std::path::PathBuf::from(std::env::var_os("SWITCHYARD_CATALOG_HANDOFF").unwrap());
    assert!(dir.is_absolute() && dir.symlink_metadata().unwrap().is_dir());
    let mut bytes = Vec::new();
    for seed in [Seed::new(FIRST, true), Seed::new(SECOND, false)] {
        for value in std::iter::once(&seed.inventory).chain(seed.rows.values()) {
            bytes.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
            bytes.extend_from_slice(value);
        }
    }
    assert!(bytes.len() <= 4096);
    let mut file = std::fs::File::create_new(dir.join("voter-catalog.ciphertext")).unwrap();
    file.write_all(&bytes).unwrap();
}
