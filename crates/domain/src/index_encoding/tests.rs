use super::*;
use crate::{Command, CommandOutcome, QueueConfig, ReceiveMode, SessionId, Timestamp, keys};
use storage::{StateStore, WriteBatch};

fn ns() -> NamespaceName {
    NamespaceName::new("fixture").unwrap()
}

fn queue() -> EntityPath {
    EntityPath::new("orders").unwrap()
}

struct Test {
    dir: tempfile::TempDir,
    wrapping: WrappingKey,
    index: Arc<IndexSecret>,
    durable: bool,
}

impl Test {
    fn new(durable: bool) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            wrapping: WrappingKey::generate(1).unwrap(),
            index: Arc::new(IndexSecret::generate(1).unwrap()),
            durable,
        }
    }

    fn create(&self) -> ProtectedIndexFixture {
        if self.durable {
            ProtectedIndexFixture::create_fjall(
                self.dir.path(),
                ns(),
                queue(),
                [9; 32],
                &self.wrapping,
                self.index.clone(),
            )
            .unwrap()
        } else {
            ProtectedIndexFixture::memory(
                ns(),
                queue(),
                [9; 32],
                &self.wrapping,
                self.index.clone(),
            )
            .unwrap()
        }
    }

    fn reopen(&self, fixture: ProtectedIndexFixture) -> ProtectedIndexFixture {
        if !self.durable {
            return fixture;
        }
        drop(fixture);
        for invalid in [None, Some(Arc::new(IndexSecret::generate(1).unwrap()))] {
            assert!(
                ProtectedIndexFixture::recover_fjall(
                    self.dir.path(),
                    ns(),
                    queue(),
                    [9; 32],
                    &self.wrapping,
                    invalid
                )
                .is_err()
            );
        }
        ProtectedIndexFixture::recover_fjall(
            self.dir.path(),
            ns(),
            queue(),
            [9; 32],
            &self.wrapping,
            Some(self.index.clone()),
        )
        .unwrap()
    }

    fn send(&self, id: &str, session: Option<&SessionId>) -> CommandKind {
        CommandKind::Send {
            message_id: id.into(),
            body: b"fixture body".to_vec(),
            time_to_live_millis: None,
            session_id: session.cloned(),
            scheduled_enqueue_at: None,
            envelope: None,
        }
    }
}

fn original(at: u64, kind: CommandKind) -> DurableProposal {
    DurableProposal::unbound(Command::new(
        ns(),
        queue(),
        Timestamp::from_millis(at),
        kind,
    ))
}

fn applied(fixture: &mut ProtectedIndexFixture, at: u64, kind: CommandKind) -> CommandOutcome {
    let next = fixture.applied_index().unwrap() + 1;
    let bytes = original(at, kind).encode().unwrap();
    let decoded = DurableProposal::decode(&bytes).unwrap();
    let IndexedApplyOutcome::Applied(outcome) = fixture.apply(next, &decoded).unwrap() else {
        panic!("fixture command did not apply");
    };
    assert_eq!(
        fixture.apply(next, &decoded).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    outcome
}

fn physical_keys(fixture: &ProtectedIndexFixture) -> Vec<Vec<u8>> {
    fixture
        .view
        .with_store(|store| store.scan_keys(b"", 4096))
        .unwrap()
}

#[test]
fn memory_and_fjall_duplicate_exact_replacement_and_stale_expiry() {
    for durable in [false, true] {
        let test = Test::new(durable);
        let mut fixture = test.create();
        applied(
            &mut fixture,
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_duplicate_detection: true,
                    duplicate_detection_history_millis: 20_000,
                    ..QueueConfig::default()
                },
            },
        );
        let id = "sensitively-named-dedup";
        assert!(matches!(
            applied(&mut fixture, 2, test.send(id, None)),
            CommandOutcome::Sent { .. }
        ));
        assert!(matches!(
            applied(&mut fixture, 3, test.send(id, None)),
            CommandOutcome::DuplicateSuppressed { .. }
        ));
        let old = keys::duplicate_expiry(&ns(), &queue(), Timestamp::from_millis(20_002), id);
        assert!(matches!(
            applied(&mut fixture, 20_002, test.send(id, None)),
            CommandOutcome::Sent { .. }
        ));
        assert_eq!(fixture.view.get(&old).unwrap(), None);
        let latest = keys::duplicate_expiry(&ns(), &queue(), Timestamp::from_millis(40_002), id);
        // Simulate a retained old expiry marker, without removing the latest lookup.
        fixture
            .view
            .apply(WriteBatch::default().put(old.clone(), Vec::new()))
            .unwrap();
        let mut fixture = test.reopen(fixture);
        assert_eq!(
            applied(&mut fixture, 20_003, CommandKind::ExpireDuplicateHistory),
            CommandOutcome::DuplicateHistoryExpired { removed: 1 }
        );
        assert_eq!(fixture.view.get(&old).unwrap(), None);
        assert_eq!(fixture.view.get(&latest).unwrap(), Some(Vec::new()));
        assert!(matches!(
            applied(&mut fixture, 20_004, test.send(id, None)),
            CommandOutcome::DuplicateSuppressed { .. }
        ));
        assert!(
            physical_keys(&fixture)
                .iter()
                .all(|key| !key.windows(id.len()).any(|part| part == id.as_bytes()))
        );
    }
}

fn accept(id: Option<SessionId>) -> CommandKind {
    CommandKind::AcceptSession {
        session_id: id,
        lock_duration_millis: Some(60_000),
    }
}

#[test]
fn memory_and_fjall_token_order_fifo_and_bounded_held_groups() {
    for durable in [false, true] {
        let test = Test::new(durable);
        let mut fixture = test.create();
        applied(
            &mut fixture,
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    ..QueueConfig::default()
                },
            },
        );
        let mut ids = (0..33)
            .map(|i| SessionId::new(format!("sensitive-session-{i:02}")).unwrap())
            .collect::<Vec<_>>();
        ids.sort_by_key(|id| {
            test.index
                .mac(2, &ns(), &queue(), id.as_str().as_bytes())
                .as_ref()
                .to_vec()
        });
        for (i, id) in ids.iter().enumerate() {
            applied(&mut fixture, 2 + i as u64, test.send("first", Some(id)));
        }
        applied(&mut fixture, 40, test.send("second", Some(&ids[0])));
        for (i, id) in ids[..32].iter().enumerate() {
            let CommandOutcome::SessionAccepted(Some(accepted)) =
                applied(&mut fixture, 50 + i as u64, accept(Some(id.clone())))
            else {
                panic!("named lookup failed")
            };
            assert_eq!(accepted.session_id, *id);
        }
        let mut fixture = test.reopen(fixture);
        assert_eq!(
            applied(&mut fixture, 100, accept(None)),
            CommandOutcome::SessionAccepted(None)
        );
        assert_eq!(
            applied(&mut fixture, 70_000, CommandKind::ExpireSessionLocks),
            CommandOutcome::SessionLocksExpired { released: 32 }
        );
        let CommandOutcome::SessionAccepted(Some(first)) =
            applied(&mut fixture, 70_001, accept(None))
        else {
            panic!("token walk did not find its first group");
        };
        assert_eq!(first.session_id, ids[0]);
        let CommandOutcome::SessionAccepted(Some(second)) =
            applied(&mut fixture, 70_002, accept(None))
        else {
            panic!("token walk did not resume past a held group's backlog");
        };
        assert_eq!(second.session_id, ids[1]);
        for expected in ["first", "second"] {
            let CommandOutcome::Received(Some(delivery)) = applied(
                &mut fixture,
                70_003,
                CommandKind::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: Some(first.hold()),
                },
            ) else {
                panic!("held session did not deliver FIFO");
            };
            assert_eq!(delivery.message_id, expected);
        }
        for key in physical_keys(&fixture) {
            assert!(!key.windows(17).any(|part| part == b"sensitive-session"));
        }
    }
}

#[test]
fn authenticated_alias_and_orphan_candidate_fail_without_clock_or_checkpoint() {
    for durable in [false, true] {
        let test = Test::new(durable);
        let mut fixture = test.create();
        applied(
            &mut fixture,
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    ..QueueConfig::default()
                },
            },
        );
        let id = SessionId::new("expected-session").unwrap();
        applied(&mut fixture, 2, test.send("original", Some(&id)));
        let ready = keys::session_ready(&ns(), &queue(), &id, crate::SequenceNumber::new(1));
        let prefix = keys::entity_session_ready_prefix(&ns(), &queue());
        let before = fixture.view.get(&keys::clock()).unwrap();
        let physical = fixture
            .view
            .with_store(|s| Ok(s.scan_keys(&prefix, 1)?.remove(0)))
            .unwrap();
        let message_key = keys::message(&ns(), &queue(), crate::SequenceNumber::new(1));
        let mut primary =
            crate::MessageRecord::decode(&fixture.view.get(&message_key).unwrap().unwrap())
                .unwrap();
        primary.session_id = Some(SessionId::new("other-session").unwrap());
        for (candidate, primary) in [
            (
                super::codec::Parts {
                    order: b"",
                    id: b"other-session",
                    tail: b"",
                }
                .seal_input(b""),
                Some(crate::codec::message::encode(&primary).unwrap()),
            ),
            (
                super::codec::Parts {
                    order: b"",
                    id: id.as_str().as_bytes(),
                    tail: b"",
                }
                .seal_input(b""),
                None,
            ),
        ] {
            fixture
                .view
                .with_store(|store| {
                    let batch = WriteBatch::default().put(physical.clone(), candidate);
                    let batch = match primary {
                        Some(value) => batch.put(message_key.clone(), value),
                        None => batch.delete(message_key.clone()),
                    };
                    store.apply(batch, |key| fixture.view.authority.address(key))
                })
                .unwrap();
            assert!(fixture.view.get(&ready).is_err());
            assert!(fixture.apply(3, &original(3, accept(None))).is_err());
            assert_eq!(fixture.applied_index().unwrap(), 2);
            assert_eq!(fixture.view.get(&keys::clock()).unwrap(), before);
            assert_eq!(
                fixture
                    .view
                    .with_store(|s| s.scan_keys(&prefix, 2))
                    .unwrap(),
                vec![physical.clone()]
            );
        }
    }
}

#[test]
fn checkpoint_only_bootstrap_reopens_and_can_create() {
    let test = Test::new(true);
    let mut fixture = test.create();
    let noop = original(1, CommandKind::ExpireSessionLocks);
    assert!(matches!(
        fixture.apply(1, &noop).unwrap(),
        IndexedApplyOutcome::Applied(CommandOutcome::SessionLocksExpired { released: 0 })
    ));
    assert!(!fixture.view.has_domain_rows().unwrap());
    let mut fixture = test.reopen(fixture);
    assert_eq!(
        fixture.apply(1, &noop).unwrap(),
        IndexedApplyOutcome::AlreadyApplied
    );
    assert_eq!(
        applied(
            &mut fixture,
            2,
            CommandKind::CreateQueue {
                config: QueueConfig::default()
            }
        ),
        CommandOutcome::QueueCreated
    );
    assert!(fixture.view.has_domain_rows().unwrap());
}

#[test]
fn same_originals_and_index_secret_replay_in_the_same_token_order() {
    let memory = Test::new(false);
    let mut fjall = Test::new(true);
    fjall.index = memory.index.clone();
    let mut first = memory.create();
    let mut second = fjall.create();
    let a = SessionId::new("replay-a").unwrap();
    let b = SessionId::new("replay-b").unwrap();
    let commands = [
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
        memory.send("a", Some(&a)),
        memory.send("b", Some(&b)),
        accept(None),
        accept(None),
    ];
    for (i, kind) in commands.into_iter().enumerate() {
        let index = (i + 1) as u64;
        let original = DurableProposal::decode(&original(index, kind).encode().unwrap()).unwrap();
        assert_eq!(
            first.apply(index, &original).unwrap(),
            second.apply(index, &original).unwrap()
        );
    }
    let second = fjall.reopen(second);
    assert_eq!(
        first.writer.latest_applied_digest().unwrap(),
        second.writer.latest_applied_digest().unwrap()
    );
    assert_eq!(physical_keys(&first), physical_keys(&second));
}

#[test]
fn mixed_version_restore_keeps_index_epoch_fifo_and_applied_identity() {
    use std::collections::BTreeMap;

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("restored");
    let keys = BTreeMap::from([
        (1, WrappingKey::generate(1).unwrap()),
        (2, WrappingKey::generate(2).unwrap()),
    ]);
    let test = Test::new(false);
    let authority = || Authority::new(ns(), queue(), test.index.clone()).unwrap();
    let store_id = [9; 32];
    let mut fixture = ProtectedIndexFixture::bootstrap(
        authority(),
        FixtureStore::create_rotating_fjall(
            &source,
            authority().scope(store_id).unwrap(),
            &keys,
            1,
        )
        .unwrap(),
    )
    .unwrap();
    applied(
        &mut fixture,
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    );
    let id = SessionId::new("retained-index-session").unwrap();
    applied(&mut fixture, 2, test.send("first", Some(&id)));
    applied(&mut fixture, 3, test.send("second", Some(&id)));
    let physical = physical_keys(&fixture);
    let digest = fixture.writer.latest_applied_digest().unwrap();
    let ready = keys::entity_session_ready_prefix(&ns(), &queue());
    let image = fixture
        .view
        .with_store(|store| {
            store.rotate_to(&keys, 2)?;
            let rows = store.scan_keys(&ready, 4)?;
            assert_eq!(rows.len(), 2);
            let before = store.ciphertext(&rows[0])?.unwrap();
            assert!(
                store
                    .rewrite_page(&ready, |key| fixture.view.authority.address(key))?
                    .rewritten
                    >= 2
            );
            for key in rows {
                assert_eq!(&store.ciphertext(&key)?.unwrap()[1..9], &2u64.to_be_bytes());
            }
            assert_eq!(&before[1..9], &1u64.to_be_bytes());
            assert_eq!(
                &store.ciphertext(&keys::clock())?.unwrap()[1..9],
                &1u64.to_be_bytes()
            );
            store.capture_protected_image(&keys)
        })
        .unwrap();
    let foreign =
        Authority::new(ns(), queue(), Arc::new(IndexSecret::generate(1).unwrap())).unwrap();
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(
            &target,
            foreign.scope(store_id).unwrap(),
            &keys,
            &image,
            |key| foreign.address(key),
            |store| foreign.verify_before_restore(store),
        ),
        Err(Error::Corrupt)
    ));
    assert!(!target.exists());

    let expected = authority();
    let primary = keys::message(&ns(), &queue(), crate::SequenceNumber::new(1));
    let clear = fixture.view.get(&primary).unwrap().unwrap();
    let orphan = fixture
        .view
        .with_store(|store| {
            store.apply(WriteBatch::default().delete(primary.clone()), |key| {
                fixture.view.authority.address(key)
            })?;
            store.capture_protected_image(&keys)
        })
        .unwrap();
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(
            &target,
            expected.scope(store_id).unwrap(),
            &keys,
            &orphan,
            |key| expected.address(key),
            |store| expected.verify_before_restore(store),
        ),
        Err(Error::Corrupt)
    ));
    assert!(!target.exists());
    let checkpoint = fixture
        .view
        .with_store(|store| {
            store.apply(
                WriteBatch::default()
                    .put(primary, clear)
                    .delete(b"\xf1switchyard/replay\0\x01".to_vec()),
                |key| fixture.view.authority.address(key),
            )?;
            store.capture_protected_image(&keys)
        })
        .unwrap();
    assert!(matches!(
        FixtureStore::restore_rotating_fjall(
            &target,
            expected.scope(store_id).unwrap(),
            &keys,
            &checkpoint,
            |key| expected.address(key),
            |store| expected.verify_before_restore(store),
        ),
        Err(Error::Corrupt)
    ));
    assert!(!target.exists());
    let store = FixtureStore::restore_rotating_fjall(
        &target,
        expected.scope(store_id).unwrap(),
        &keys,
        &image,
        |key| expected.address(key),
        |store| expected.verify_before_restore(store),
    )
    .unwrap();
    let mut restored = ProtectedIndexFixture::recover_view(expected, store).unwrap();
    assert_eq!(physical_keys(&restored), physical);
    assert_eq!(restored.writer.latest_applied_digest().unwrap(), digest);
    restored
        .view
        .with_store(|store| store.activate_rotation(&keys))
        .unwrap();
    let CommandOutcome::SessionAccepted(Some(held)) = applied(&mut restored, 4, accept(Some(id)))
    else {
        panic!("named session was not restored");
    };
    for expected in ["first", "second"] {
        let CommandOutcome::Received(Some(delivery)) = applied(
            &mut restored,
            5,
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: Some(held.hold()),
            },
        ) else {
            panic!("restored FIFO did not produce a delivery");
        };
        assert_eq!(delivery.message_id, expected);
    }
}
