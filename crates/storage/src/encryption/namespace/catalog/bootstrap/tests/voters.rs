//! Supplied in-memory controls only. No directory, opener or publication.
use super::*;
use crate::encryption::{
    RotationContext, RotationTag,
    codec::{MAX_VALUE, OVERHEAD, open_value},
    namespace::{self, ENTRY, EPOCHS, Inventory},
};

use super::VOTER_PROFILE as PROPOSED;
// Fixed outputs of cluster consensus/driver/application/protected.rs
// scope_id(&GROUP, local) for local = 1, 2, 3, respectively.
const VOTERS: [[u8; 32]; 3] = [
    [
        161, 116, 28, 53, 33, 17, 117, 0, 80, 164, 66, 119, 68, 193, 66, 240, 175, 245, 68, 252,
        103, 139, 138, 28, 192, 123, 70, 253, 244, 137, 109, 186,
    ],
    [
        243, 250, 248, 202, 92, 145, 25, 76, 100, 66, 88, 53, 187, 69, 62, 66, 90, 117, 22, 173,
        50, 237, 55, 163, 28, 28, 188, 144, 71, 205, 12, 3,
    ],
    [
        110, 91, 163, 227, 227, 37, 150, 213, 1, 96, 46, 30, 96, 92, 43, 119, 208, 29, 252, 253,
        236, 245, 28, 92, 49, 140, 232, 90, 114, 145, 127, 238,
    ],
];

struct Expected {
    common: Scope,
    physical: Scope,
}

impl Expected {
    fn new(namespace: NamespaceName, group_id: [u8; 32], voter: [u8; 32]) -> Result<Self, Error> {
        let common = group(&namespace, group_id)?.0;
        let mut physical = Scope::new(namespace.as_str().into(), voter)?;
        physical.profile = PROPOSED;
        Ok(Self { common, physical })
    }
}

fn expected(voter: [u8; 32]) -> Expected {
    Expected::new(ns(), GROUP, voter).unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Image {
    profile: u32,
    inventory: Vec<u8>,
    controls: Controls,
}

fn clock() -> Timestamp {
    Timestamp::from_millis(321)
}

fn initial(owner: &Expected) -> Image {
    let mut plan = Inventory::default()
        .plan(&owner.physical, &FixtureKeyOperations(&keys()), 1)
        .unwrap();
    Image {
        profile: owner.physical.profile,
        inventory: plan.control,
        controls: Controls::seal(
            &mut plan.writer,
            &owner.physical,
            &owner.common,
            clock(),
            &index(),
        )
        .unwrap(),
    }
}

impl Image {
    fn successor(
        &self,
        owner: &Expected,
        operations: &dyn RotationOperations,
        intent: Intent,
        index: &GroupIndexSecret,
    ) -> Result<(Timestamp, Vec<u8>), Error> {
        if self.profile != PROPOSED || owner.physical.profile != PROPOSED {
            return Err(Error::EnvelopeVersion);
        }
        let scope = &owner.physical;
        let (mut inventory, version) =
            Inventory::recover(scope, operations, &self.inventory, intent)?;
        for frame in [&self.controls.clock, &self.controls.index] {
            if !(OVERHEAD..=OVERHEAD + MAX_VALUE).contains(&frame.len()) {
                return Err(Error::Corrupt);
            }
        }
        let load = |id| inventory.keys.get(&id);
        let time = canonical_clock(&open_value(
            scope,
            Record::Clock,
            CLOCK,
            self.controls.clock.clone(),
            load,
        )?)?;
        let confirmation = open_value(
            scope,
            Record::Owner,
            INDEX_EPOCH,
            self.controls.index.clone(),
            load,
        )?;
        index.verify(&owner.common, &confirmation)?;
        let plan = inventory.plan(scope, operations, version)?;
        Ok((time, plan.control))
    }
}

fn refused(image: &Image, owner: &Expected, secret: &GroupIndexSecret) {
    let before = image.clone();
    let [provider, ..] = providers();
    assert!(
        image
            .successor(owner, &FixtureKeyOperations(&provider), ROTATE, secret)
            .is_err()
    );
    assert!(!provider.requests.borrow().contains(&2));
    assert_eq!(image, &before);
}

#[test]
fn expected_identity_and_common_index_are_independent_of_supplied_controls() {
    let owner = expected(VOTERS[0]);
    let image = initial(&owner);
    assert!(Expected::new(ns(), [0; 32], VOTERS[0]).is_err());
    assert!(Expected::new(ns(), GROUP, [0; 32]).is_err());
    for wrong in [
        Expected::new(NamespaceName::new("other").unwrap(), GROUP, VOTERS[0]).unwrap(),
        Expected::new(ns(), [8; 32], VOTERS[0]).unwrap(),
        expected(VOTERS[1]),
    ] {
        refused(&image, &wrong, &index());
    }
    for (version, material) in [(11, 41), (12, 42)] {
        refused(
            &image,
            &owner,
            &GroupIndexSecret::from_key_material(version, &[material; 32]).unwrap(),
        );
    }
    let other = initial(&expected(VOTERS[1]));
    for part in 0..3 {
        let mut mixed = image.clone();
        match part {
            0 => mixed.inventory.clone_from(&other.inventory),
            1 => mixed.controls.clock.clone_from(&other.controls.clock),
            _ => mixed.controls.index.clone_from(&other.controls.index),
        }
        refused(&mixed, &owner, &index());
    }
}

#[test]
fn old_or_foreign_context_refuses_even_with_correct_key_references() {
    let owner = expected(VOTERS[0]);
    let ops = FixtureKeyOperations(&keys());
    for profile in [namespace::PROFILE, PROFILE, u32::MAX] {
        let mut mislabeled = initial(&owner);
        mislabeled.profile = profile;
        refused(&mislabeled, &owner, &index());
        let mut old = expected(VOTERS[0]);
        old.physical.profile = profile;
        let mut image = initial(&old);
        refused(&image, &owner, &index());
        image.profile = PROPOSED;
        refused(&image, &owner, &index());
    }
    let mut old = expected(VOTERS[0]);
    old.physical.profile = PROFILE;
    for foreign in [old, expected(VOTERS[1])] {
        // A current signature cannot confer the expected wrapping context.
        let mut image = initial(&foreign);
        image.profile = PROPOSED;
        let (entries, tag) = image.inventory.split_at_mut(ENTRY);
        tag.copy_from_slice(
            &ops.sign_rotation(&RotationContext::new(&owner.physical, 1), entries)
                .unwrap(),
        );
        refused(&image, &owner, &index());

        // Isolate each envelope binding with the same writer and inventory.
        let mut plan = Inventory::default().plan(&owner.physical, &ops, 1).unwrap();
        let controls = Controls::seal(
            &mut plan.writer,
            &owner.physical,
            &owner.common,
            clock(),
            &index(),
        )
        .unwrap();
        let wrong = Controls::seal(
            &mut plan.writer,
            &foreign.physical,
            &owner.common,
            clock(),
            &index(),
        )
        .unwrap();
        let mut image = Image {
            profile: PROPOSED,
            inventory: plan.control,
            controls,
        };
        let saved = std::mem::replace(&mut image.controls.clock, wrong.clock);
        refused(&image, &owner, &index());
        image.controls.clock = saved;
        image.controls.index = wrong.index;
        refused(&image, &owner, &index());
    }
}

#[test]
fn inventory_bounds_authentication_and_mandatory_controls_precede_planning() {
    let owner = expected(VOTERS[0]);
    let mut image = initial(&owner);
    let tag = size_of::<RotationTag>();
    for len in [0, tag, ENTRY + tag - 1, (EPOCHS + 1) * ENTRY + tag] {
        let mut invalid = image.clone();
        invalid.inventory.resize(len, 0);
        if len > ENTRY + tag {
            // Leave the final reference decodable so only the bound can
            // refuse this before the first provider lookup.
            invalid.inventory.copy_within(0..ENTRY, len - tag - ENTRY);
        }
        let [provider, ..] = providers();
        let before = invalid.clone();
        assert!(matches!(
            invalid.successor(&owner, &FixtureKeyOperations(&provider), ROTATE, &index()),
            Err(Error::Corrupt)
        ));
        assert!(provider.requests.borrow().is_empty());
        assert_eq!(invalid, before);
    }
    image.inventory[ENTRY] ^= 1;
    refused(&image, &owner, &index());
    let mut plan = Inventory::default()
        .plan(&owner.physical, &FixtureKeyOperations(&keys()), 1)
        .unwrap();
    image.inventory = plan.control;
    image.controls = Controls::seal(
        &mut plan.writer,
        &owner.physical,
        &owner.common,
        clock(),
        &index(),
    )
    .unwrap();
    for is_clock in [true, false] {
        for mutation in 0..5 {
            let mut invalid = image.clone();
            let frame = if is_clock {
                &mut invalid.controls.clock
            } else {
                &mut invalid.controls.index
            };
            match mutation {
                0 => frame.clear(),
                1 => frame[0] = 0xff,
                2 => frame[OVERHEAD] ^= 1,
                3 => frame.resize(MAX_VALUE + OVERHEAD + 1, 0),
                _ => {
                    *frame = if is_clock {
                        plan.writer
                            .seal(&owner.physical, Record::Clock, CLOCK, &[1, 128, 0])
                    } else {
                        let mut extra = index().confirmation(&owner.common);
                        extra.push(0);
                        plan.writer
                            .seal(&owner.physical, Record::Owner, INDEX_EPOCH, &extra)
                    }
                    .unwrap();
                }
            }
            refused(&invalid, &owner, &index());
        }
    }
}

#[test]
fn late_wrap_or_sign_refusal_preserves_supplied_image() {
    let owner = expected(VOTERS[2]);
    let image = initial(&owner);
    let before = image.clone();
    for refusal in [3, 4] {
        let [mut provider, ..] = providers();
        provider.refuse = Some(refusal);
        assert!(matches!(
            image.successor(&owner, &FixtureKeyOperations(&provider), ROTATE, &index()),
            Err(Error::KeyUnavailable)
        ));
        assert_eq!(*provider.requests.borrow(), [1, 1, 2, 2][..refusal]);
        assert_eq!(image, before);
    }
}

#[test]
fn interrupted_rotation_retains_only_first_inventory_and_resumes_actual_versions() {
    let owners = VOTERS.map(expected);
    let before = owners.each_ref().map(initial);
    let mut mixed = before.clone();
    let ops = FixtureKeyOperations(&keys());
    let secret = index();
    let common = secret.confirmation(&group(&ns(), GROUP).unwrap().0);
    for (i, owner) in owners.iter().enumerate() {
        assert_eq!(secret.confirmation(&owner.common), common);
        assert_ne!(secret.confirmation(&owner.physical), common);
        let (time, planned) = before[i].successor(owner, &ops, ROTATE, &secret).unwrap();
        assert_eq!(time, clock());
        assert_eq!(planned.len(), before[i].inventory.len() + ENTRY);
        assert!(planned.starts_with(&before[i].inventory[..ENTRY]));
        if i == 0 {
            mixed[i].inventory = planned;
        }
    }
    assert_eq!(mixed[0].controls, before[0].controls);
    assert_eq!(mixed[1..], before[1..]);
    let retained = mixed.clone();
    let mut missing = keys();
    missing.remove(&1);
    assert!(matches!(
        mixed[0].successor(
            &owners[0],
            &FixtureKeyOperations(&missing),
            Intent::Resume(2),
            &secret
        ),
        Err(Error::KeyUnavailable)
    ));
    for (i, active) in [2, 1, 1].into_iter().enumerate() {
        for stale in [
            Intent::Resume(3 - active),
            Intent::Rotate {
                active,
                next: active,
            },
            Intent::Rotate {
                active,
                next: active - 1,
            },
        ] {
            assert!(matches!(
                mixed[i].successor(&owners[i], &ops, stale, &secret),
                Err(Error::KeyUnavailable)
            ));
        }
        let (time, next) = mixed[i]
            .successor(&owners[i], &ops, Intent::Resume(active), &secret)
            .unwrap();
        assert_eq!(time, clock());
        assert_eq!(next.len(), mixed[i].inventory.len() + ENTRY);
        Inventory::recover(&owners[i].physical, &ops, &next, Intent::Resume(active)).unwrap();
    }
    assert_eq!(mixed, retained);
}
