use super::*;
use domain::{Command, CommandOutcome, NamespaceName, QueueConfig};
use std::collections::{BTreeMap, BTreeSet};

const ROTATING_PROFILE: u32 = 0x5359_4507;

#[derive(Debug, Eq, PartialEq)]
struct Image {
    metadata: Vec<(Key, Value)>,
    records: Vec<(Key, Value)>,
}

fn image(path: &Path) -> Image {
    // Read original ciphertext and metadata only after the owner drops.
    let db = fjall::Database::builder(path).open().unwrap();
    let rows = |name| {
        db.keyspace(name, fjall::KeyspaceCreateOptions::default)
            .unwrap()
            .iter()
            .map(|guard| {
                let (key, value) = guard.into_inner().unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    };
    Image {
        metadata: rows("meta"),
        records: rows("records"),
    }
}

impl Image {
    fn record_versions(&self) -> BTreeSet<u64> {
        self.records
            .iter()
            .map(|(_, value)| u64::from_be_bytes(value[1..9].try_into().unwrap()))
            .collect()
    }
}

#[test]
fn interrupted_rewrite_recovers_exact_retained_frontiers_and_refuses_missing_versions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotating");
    let namespace = NamespaceName::new("tenant").unwrap();
    let entity = EntityPath::new("orders").unwrap();
    let identity = ConsensusIdentity::new(
        "fixture".into(),
        "rotating".into(),
        namespace.clone(),
        std::array::from_fn(|i| crate::consensus::Voter {
            id: i as u64 + 1,
            endpoint: ([127, 0, 0, 1], 15031 + i as u16).into(),
        }),
    )
    .unwrap();
    let index = Arc::new(IndexSecret::generate(1).unwrap());
    let keys = BTreeMap::from([
        (1, WrappingKey::generate(1).unwrap()),
        (2, WrappingKey::generate(2).unwrap()),
    ]);
    let reopen = |provider: &BTreeMap<u64, WrappingKey>| {
        RotatingProtectedApplication::reopen(
            &path,
            identity.clone(),
            1,
            entity.clone(),
            provider,
            index.clone(),
        )
    };
    let make_original = |time, kind| {
        DurableProposal::unbound(Command::new(
            namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(time),
            kind,
        ))
        .encode()
        .unwrap()
    };
    let create = make_original(
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                requires_duplicate_detection: true,
                ..QueueConfig::default()
            },
        },
    );
    let session = SessionId::new("rotating-session").unwrap();
    let send = |time, id: &str| {
        make_original(
            time,
            CommandKind::Send {
                message_id: id.into(),
                body: format!("payload-{id}").into_bytes(),
                time_to_live_millis: None,
                session_id: Some(session.clone()),
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
    };
    let originals = [create, send(2, "first"), send(3, "second")];
    let contexts = [
        b"queue-context".as_slice(),
        b"\xfffirst-context",
        b"\0second-context",
    ];
    let mut fixture = RotatingProtectedApplication::create(
        &path,
        identity.clone(),
        1,
        entity.clone(),
        &keys,
        1,
        index.clone(),
    )
    .unwrap();
    for (original, context) in originals[..2].iter().zip(&contexts[..2]) {
        fixture.persist_local_original(original, context).unwrap();
        assert!(matches!(
            fixture.apply_next().unwrap(),
            Some(IndexedApplyOutcome::Applied(_))
        ));
    }
    fixture
        .persist_local_original(&originals[2], contexts[2])
        .unwrap();
    let pending = fixture.progress().unwrap();
    assert_eq!(
        (
            pending.consensus_committed,
            pending.journal_committed,
            pending.applied
        ),
        (3, 2, 2)
    );
    fixture.rotate_to(&keys, 2).unwrap();
    let page = fixture.rewrite_page(b"").unwrap();
    assert!(page.rewritten > 0 && page.next.is_some());
    assert_eq!(fixture.progress().unwrap(), pending);
    drop(fixture);

    let interrupted = image(&path);
    assert_eq!(interrupted.record_versions(), BTreeSet::from([1, 2]));
    assert!(interrupted.metadata.contains(&(
        b"format_version".to_vec(),
        ROTATING_PROFILE.to_be_bytes().to_vec()
    )));
    assert!(matches!(
        ProtectedApplication::reopen(
            &path,
            identity.clone(),
            1,
            entity.clone(),
            &keys[&1],
            index.clone(),
        ),
        Err(ApplicationError::Fixture(FixtureError::Envelope(
            storage::encryption::Error::Storage(StorageError::UnsupportedStoreFormat {
                found: ROTATING_PROFILE,
                expected: storage::encryption::APPLICATION_PROFILE,
            })
        )))
    ));
    assert_eq!(image(&path), interrupted);
    for present in [1, 2] {
        let available = OneVersion {
            present,
            keys: &keys,
        };
        assert!(matches!(
            RotatingProtectedApplication::reopen(
                &path,
                identity.clone(),
                1,
                entity.clone(),
                &available,
                index.clone(),
            ),
            Err(ApplicationError::Fixture(FixtureError::Envelope(
                storage::encryption::Error::KeyUnavailable
            )))
        ));
        assert_eq!(image(&path), interrupted);
    }

    let mut fixture = reopen(&keys).unwrap();
    assert_eq!(fixture.progress().unwrap(), pending);
    assert_retained(&fixture.owner, &originals, &contexts, 2);
    assert_eq!(
        fixture.owner.ready_sequences(&session).unwrap(),
        [SequenceNumber::new(1)]
    );
    let mut cursor = Vec::new();
    while let Some(next) = fixture.rewrite_page(&cursor).unwrap().next {
        cursor = next;
    }
    assert_eq!(fixture.progress().unwrap(), pending);
    assert_retained(&fixture.owner, &originals, &contexts, 2);
    assert!(matches!(
        fixture.apply_next().unwrap(),
        Some(IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. }))
    ));
    let applied = fixture.progress().unwrap();
    assert_eq!((applied.journal_committed, applied.applied), (3, 3));
    drop(fixture);
    assert_eq!(image(&path).record_versions(), BTreeSet::from([2]));

    let fixture = reopen(&keys).unwrap();
    assert_eq!(fixture.progress().unwrap(), applied);
    assert_retained(&fixture.owner, &originals, &contexts, 3);
    assert_eq!(
        fixture.owner.ready_sequences(&session).unwrap(),
        [SequenceNumber::new(1), SequenceNumber::new(2)]
    );
}

struct OneVersion<'a> {
    present: u64,
    keys: &'a BTreeMap<u64, WrappingKey>,
}

impl FixtureKeyProvider for OneVersion<'_> {
    fn key(&self, version: u64) -> Option<&WrappingKey> {
        (version == self.present).then(|| &self.keys[&version])
    }
}

fn assert_retained(
    owner: &ProtectedApplication,
    originals: &[Vec<u8>; 3],
    contexts: &[&[u8]; 3],
    applied: usize,
) {
    let journal = owner.index.local_log_view(LogFamily::Journal, false);
    for (i, (original, context)) in originals.iter().zip(contexts).enumerate() {
        let ordinal = i as u64 + 1;
        let entry = owner.entry(ordinal).unwrap();
        assert_eq!(entry.data.as_ref(), original.as_slice());
        assert_eq!(entry.context.as_ref(), *context);
        if i < applied {
            assert_eq!(owner.f0(&journal, ordinal).unwrap().as_slice(), original);
        }
    }
    owner
        .index
        .verify_local_original(&DurableProposal::decode(&originals[applied - 1]).unwrap())
        .unwrap();
}
