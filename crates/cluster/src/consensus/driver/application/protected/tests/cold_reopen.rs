use super::*;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value as Json, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt,
    process::Stdio,
    time::{SystemTime, UNIX_EPOCH},
};
use storage::encryption::{
    Error as EnvelopeError, FixtureKeyOperations, ROTATING_APPLICATION_PROFILE,
};
use tokio::{
    process::Command as ProcessCommand,
    time::{Instant, timeout_at},
};
use zeroize::Zeroizing;

const INDEX_VERSION: u64 = 7;
const MATERIAL_BYTES: usize = 7 * 32; // Index, three wrapping keys, three pair keys.
const CHILD_LIMIT: Duration = Duration::from_secs(240);
const CHILD_STAGE: &str = "SWITCHYARD_COLD_REOPEN_CHILD";

fn event(kind: &str, stage: &str, details: Json) {
    let utc_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    println!(
        "cold-reopen {}",
        json!({"event": kind, "stage": stage, "pid": std::process::id(),
               "utc_unix_ns": utc_ns.as_nanos().to_string(), "details": details})
    );
}

async fn run_child(root: &Path, stage: &str, ports: &[u8; 6], material: &[u8]) -> u32 {
    let (_, module) = module_path!().split_once("::").unwrap();
    let deadline = Instant::now() + CHILD_LIMIT;
    let mut child = ProcessCommand::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::{stage}"),
            "--nocapture",
        ])
        .env(CHILD_STAGE, stage)
        .current_dir(root)
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    event("spawned", stage, json!({"child_pid": pid}));
    let mut input = child.stdin.take().unwrap();
    let supplied = timeout_at(deadline, async {
        input.write_all(ports).await?;
        input.write_all(material).await
    })
    .await;
    drop(input);
    let status = timeout_at(deadline, child.wait()).await;
    let timed_out = status.is_err();
    let status = match status {
        Ok(status) => status.unwrap(),
        Err(_) => {
            child.start_kill().unwrap();
            timeout(Duration::from_secs(3), child.wait())
                .await
                .unwrap()
                .unwrap()
        }
    };
    event(
        "reaped",
        stage,
        json!({"child_pid": pid, "native_wait": status.into_raw(), "timed_out": timed_out}),
    );
    assert!(
        !timed_out && status.success(),
        "{stage} did not exit normally"
    );
    supplied.unwrap().unwrap();
    pid
}

#[tokio::test]
async fn rotating_group_cold_reopen_with_caller_held_index_material() {
    cold_reopen(false).await;
}

#[tokio::test]
async fn cold_reopen_after_interrupted_rewrite_and_local_retirement() {
    cold_reopen(true).await;
}

async fn cold_reopen(retire: bool) {
    let mut builder = tempfile::Builder::new();
    builder.prefix("switchyard-protected-cold-reopen-");
    let temporary;
    let root = if let Some(evidence) = std::env::var_os("SWITCHYARD_COLD_REOPEN_EVIDENCE_DIR") {
        builder.tempdir_in(evidence).unwrap().keep()
    } else {
        temporary = builder.tempdir().unwrap();
        temporary.path().to_owned()
    };
    event("fixture", "parent", json!({"path": root}));
    let sockets: [_; 3] = array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let mut ports = [0; 6];
    for (dst, socket) in ports.as_chunks_mut::<2>().0.iter_mut().zip(&sockets) {
        *dst = socket.local_addr().unwrap().port().to_be_bytes();
    }
    let mut material = Zeroizing::new([0; MATERIAL_BYTES]);
    SystemRandom::new().fill(&mut *material).unwrap();
    drop(sockets);
    let writer = run_child(&root, "cold_writer", &ports, &material[..]).await;
    let reader = if retire {
        let mut both = Zeroizing::new([0; MATERIAL_BYTES + 3 * 32]);
        both[..MATERIAL_BYTES].copy_from_slice(&material[..]);
        SystemRandom::new()
            .fill(&mut both[MATERIAL_BYTES..])
            .unwrap();
        run_child(&root, "interrupt_cutover", &ports, &both[..]).await;
        run_child(&root, "resume_cutover", &ports, &both[..]).await;
        // Replace all three old keys before constructing the reader's pipe.
        material[32..4 * 32].copy_from_slice(&both[MATERIAL_BYTES..]);
        drop(both);
        run_child(&root, "retired_reader", &ports, &material[..]).await
    } else {
        run_child(&root, "cold_reader", &ports, &material[..]).await
    };
    assert_ne!(writer, reader);
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn cold_writer() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("cold_writer") {
        open_in_child("cold_writer").await;
    }
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn cold_reader() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("cold_reader") {
        open_in_child("cold_reader").await;
    }
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn interrupt_cutover() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("interrupt_cutover") {
        open_in_child("interrupt_cutover").await;
    }
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn resume_cutover() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("resume_cutover") {
        open_in_child("resume_cutover").await;
    }
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn retired_reader() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("retired_reader") {
        open_in_child("retired_reader").await;
    }
}

async fn open_in_child(stage: &str) {
    let fresh = stage == "cold_writer";
    let active = if stage == "retired_reader" { 2 } else { 1 };
    event("child-start", stage, json!({}));
    let mut ports = [0; 6];
    let mut material = Zeroizing::new([0; MATERIAL_BYTES]);
    // Read directly from the anonymous pipe into zeroizing scratch.
    let mut pipe = File::open("/dev/stdin").unwrap();
    pipe.read_exact(&mut ports).unwrap();
    pipe.read_exact(&mut *material).unwrap();
    let key = |i: usize| <&[u8; 32]>::try_from(&material[i * 32..][..32]).unwrap();
    let index = Arc::new(IndexSecret::from_key_material(INDEX_VERSION, key(0)).unwrap());
    let versions: [_; 3] = array::from_fn(|i| {
        BTreeMap::from([(active, WrappingKey::test_key(active, key(i + 1)).unwrap())])
    });
    let [ab, ac, bc] = array::from_fn(|i| {
        Arc::new(LinkKey(ring::hmac::Key::new(
            ring::hmac::HMAC_SHA256,
            key(i + 4),
        )))
    });
    let links = [
        [None, Some(ab.clone()), Some(ac.clone())],
        [Some(ab), None, Some(bc.clone())],
        [Some(ac), Some(bc), None],
    ];
    let wrong_version = (!fresh)
        .then(|| Arc::new(IndexSecret::from_key_material(INDEX_VERSION + 1, key(0)).unwrap()));
    drop(material);

    let identity = ConsensusIdentity::new(
        "protected-cold-reopen".into(),
        "caller-held-index".into(),
        NamespaceName::new("tenant").unwrap(),
        array::from_fn(|i| Voter {
            id: 10 + i as u64,
            endpoint: (
                Ipv4Addr::LOCALHOST,
                u16::from_be_bytes([ports[2 * i], ports[2 * i + 1]]),
            )
                .into(),
        }),
    )
    .unwrap();
    let entity = EntityPath::new("orders").unwrap();
    let paths: [PathBuf; 3] = array::from_fn(|i| PathBuf::from(format!("voter-{i}")));
    if matches!(stage, "interrupt_cutover" | "resume_cutover") {
        let mut new_keys = Zeroizing::new([[0; 32]; 3]);
        for bytes in new_keys.iter_mut() {
            pipe.read_exact(bytes).unwrap();
        }
        cutover(
            &identity, &entity, &paths, &index, versions, &new_keys, stage,
        );
        return;
    }
    drop(pipe);
    let before = if fresh {
        assert!(paths.iter().all(|path| !path.exists()));
        None
    } else {
        assert!(paths.iter().all(|path| path.is_dir()));
        Some(paths.each_ref().map(|path| image(path)))
    };
    let operations = versions.each_ref().map(FixtureKeyOperations);
    let empty = BTreeMap::<u64, WrappingKey>::new();
    let unavailable = FixtureKeyOperations(&empty);
    let reopen = |candidate: Arc<IndexSecret>, missing: bool| {
        reopen_rotating_group_with_provider(
            identity.clone(),
            entity.clone(),
            array::from_fn(|i| RotatingProviderVoterStore {
                path: &paths[i],
                active,
                operations: if missing && i == 2 {
                    &unavailable
                } else {
                    &operations[i]
                },
                index: if i == 1 {
                    candidate.clone()
                } else {
                    index.clone()
                },
            }),
            links.clone(),
        )
    };
    let owners = if let Some(before) = &before {
        let wrong_key = Arc::new(IndexSecret::generate(INDEX_VERSION).unwrap());
        for (label, candidate) in [
            ("wrong-key", wrong_key),
            ("wrong-version", wrong_version.unwrap()),
        ] {
            assert!(matches!(
                reopen(candidate, false).await,
                Err(DriverError::Application(ApplicationError::Protected(
                    FixtureError::Envelope(EnvelopeError::Corrupt)
                )))
            ));
            assert!(*before == paths.each_ref().map(|path| image(path)));
            event(
                "refused",
                stage,
                json!({"case": label, "images_unchanged": true}),
            );
        }
        assert!(matches!(
            reopen(index.clone(), true).await,
            Err(DriverError::Application(ApplicationError::Protected(
                FixtureError::Envelope(EnvelopeError::KeyUnavailable)
            )))
        ));
        assert!(*before == paths.each_ref().map(|path| image(path)));
        reopen(index.clone(), false).await.unwrap()
    } else {
        bind_rotating_group(
            identity.clone(),
            entity.clone(),
            array::from_fn(|i| RotatingVoterStore {
                path: &paths[i],
                active,
                keys: &versions[i],
                index: index.clone(),
            }),
            links.clone(),
            true,
        )
        .await
        .unwrap()
    };
    let session = SessionId::new(SESSION).unwrap();
    let proposal = |time, kind| {
        DurableProposal::unbound(Command::new(
            identity.namespace().clone(),
            entity.clone(),
            Timestamp::from_millis(time),
            kind,
        ))
        .encode()
        .unwrap()
    };
    let create = proposal(
        1,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                ..QueueConfig::default()
            },
        },
    );
    let send = proposal(
        2,
        CommandKind::Send {
            message_id: MESSAGE_ID.into(),
            body: BODY.to_vec(),
            time_to_live_millis: None,
            session_id: Some(session.clone()),
            scheduled_enqueue_at: None,
            envelope: None,
        },
    );
    let context = b"cold session send";
    let peers = if fresh {
        let (tasks, handles) = launch(owners);
        elect(&handles[0]).await;
        assert_eq!(
            replicate(&handles, &create, b"").await.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
        assert_eq!(
            replicate(&handles, &send, context).await.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent {
                sequence: SequenceNumber::new(1)
            })
        );
        finish(tasks, &handles).await
    } else {
        owners.map(|(peer, handle)| {
            assert_eq!(handle.status().projected, 2);
            assert_eq!(handle.status().applied_ordinal, 2);
            peer
        })
    };
    let prefix = keys::session_ready_prefix(identity.namespace(), &entity, &session);
    let ready = keys::session_ready(
        identity.namespace(),
        &entity,
        &session,
        SequenceNumber::new(1),
    );
    let group = identity.fingerprint();
    for (i, ((peer, voter), path)) in peers
        .into_iter()
        .zip(identity.voters())
        .zip(paths)
        .enumerate()
    {
        assert_eq!(peer.0.local, voter.id);
        assert_eq!(peer.0.identity.fingerprint(), group);
        let view = peer.0.hub.readonly();
        let f2 = ConsensusStore::open(
            peer.0.hub.f2(),
            identity.clone(),
            voter.id,
            options().retained,
        )
        .unwrap();
        let commit = f2.hard_state().unwrap().commit;
        assert_eq!(f2.application_ordinal(commit).unwrap(), Some(2));
        let entries = f2.read_entries(commit - 1, 2).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].data.as_ref(), create.as_slice());
        assert_eq!(entries[1].data.as_ref(), send.as_slice());
        assert_eq!(entries[1].context.as_ref(), context);
        drop(f2);
        let writer = IndexedWriter::open(view.clone()).unwrap();
        assert_eq!(writer.applied_index().unwrap(), 2);
        writer
            .verify_latest_applied(&DurableProposal::decode(&send).unwrap())
            .unwrap();
        drop(writer);
        let journal = Journal::open(view.clone()).unwrap();
        assert_eq!(journal.last_appended_index().unwrap(), 2);
        assert_eq!(journal.committed_index().unwrap(), 2);
        assert_eq!(
            journal.read_committed(1, 1).unwrap()[0].payload(),
            create.as_slice()
        );
        let sent = journal.read_committed(2, 1).unwrap();
        let [sent] = sent.as_slice() else {
            panic!("expected the one committed send");
        };
        assert_eq!(sent.index(), 2);
        assert_eq!(sent.payload(), send.as_slice());
        let original_sha256: [u8; 32] = Sha256::digest(sent.payload()).into();
        drop(journal);
        assert_eq!(
            view.scan_prefix(&prefix, 2).unwrap(),
            vec![(ready.clone(), vec![])]
        );
        drop((view, peer));
        let after = image(&path);
        assert!(after.metadata.contains(&(
            b"format_version".to_vec(),
            ROTATING_APPLICATION_PROFILE.to_be_bytes().to_vec(),
        )));
        if let Some(before) = &before {
            // Epoch activation adds inventory metadata. The index and applied
            // records must already have been present before the cold reopen.
            assert!(before[i].records == after.records);
            let mut expected = b"switchyard/fixture/key/".to_vec();
            expected.extend_from_slice(&active.to_be_bytes());
            let added: Vec<_> = after
                .metadata
                .iter()
                .filter(|row| !before[i].metadata.iter().any(|old| old.0 == row.0))
                .collect();
            assert_eq!(added.len(), 1);
            assert!(added[0].0.starts_with(&expected));
            assert!(
                before[i]
                    .metadata
                    .iter()
                    .all(|row| after.metadata.contains(row))
            );
        }
        event(
            "retained-index",
            stage,
            json!({
                "index_version": INDEX_VERSION, "profile": ROTATING_APPLICATION_PROFILE,
                "voter": voter.id, "group": group, "store_id": scope_id(&group, voter.id),
                "applied_ordinal": 2, "session_ready_sequence": 1, "original_sha256": original_sha256,
            }),
        );
    }
    if before.is_some() {
        event("reopen-no-replay", stage, json!({"records_unchanged": 3}));
    }
    event(
        "child-complete",
        stage,
        json!({"submitted": if fresh { 2 } else { 0 }}),
    );
}

fn cutover(
    identity: &ConsensusIdentity,
    entity: &EntityPath,
    paths: &[PathBuf; 3],
    index: &Arc<IndexSecret>,
    mut versions: [BTreeMap<u64, WrappingKey>; 3],
    new_keys: &[[u8; 32]; 3],
    stage: &str,
) {
    for (keys, bytes) in versions.iter_mut().zip(new_keys) {
        keys.insert(2, WrappingKey::test_key(2, bytes).unwrap());
    }
    let both = versions.each_ref().map(FixtureKeyOperations);
    let current = new_keys
        .each_ref()
        .map(|bytes| BTreeMap::from([(2, WrappingKey::test_key(2, bytes).unwrap())]));
    let new_only = current.each_ref().map(FixtureKeyOperations);
    let maintain = |selected: usize, active: [u64; 3], retired: usize| {
        StoppedRotatingVoter::reopen_with_provider(
            identity,
            entity,
            identity.voters()[selected].id,
            array::from_fn(|i| RotatingProviderVoterStore {
                path: &paths[i],
                active: active[i],
                operations: if i < retired { &new_only[i] } else { &both[i] },
                index: index.clone(),
            }),
        )
    };
    if stage == "interrupt_cutover" {
        let mut active = [1; 3];
        for i in 0..3 {
            let mut voter = maintain(i, active, 0).unwrap();
            voter.rotate_to(2).unwrap();
            active[i] = 2;
            let page = voter.rewrite_page(b"").unwrap();
            assert!(page.rewritten > 0 && page.next.is_some());
            assert!(matches!(
                voter.retire_fixture_version(1),
                Err(ApplicationError::Protected(FixtureError::Envelope(
                    EnvelopeError::VersionInUse
                )))
            ));
        }
        return; // Exit this process without retaining any cursors.
    }

    let images = || paths.each_ref().map(|path| image(path));
    for i in 0..3 {
        let mut voter = maintain(i, [2; 3], i).unwrap();
        let first = voter.rewrite_page(b"").unwrap();
        assert_eq!(first.rewritten, 0);
        let mut cursor = first.next.unwrap();
        let mut rewritten = 0;
        loop {
            let page = voter.rewrite_page(&cursor).unwrap();
            rewritten += page.rewritten;
            let Some(next) = page.next else { break };
            assert!(next > cursor);
            cursor = next;
        }
        assert!(rewritten > 0);
        drop(voter);

        // Voter i still needs its old inventory even to maintain another voter.
        let before = images();
        assert!(
            before[i]
                .records
                .iter()
                .all(|(_, frame)| frame[1..9] == 2u64.to_be_bytes())
        );
        assert!(matches!(
            maintain((i + 1) % 3, [2; 3], i + 1),
            Err(ApplicationError::Protected(FixtureError::Envelope(
                EnvelopeError::KeyUnavailable
            )))
        ));
        assert!(images() == before);
        let mut voter = maintain(i, [2; 3], i).unwrap();
        assert!(matches!(
            voter.retire_fixture_version(2),
            Err(ApplicationError::Protected(FixtureError::Envelope(
                EnvelopeError::VersionInUse
            )))
        ));
        voter.retire_fixture_version(1).unwrap();
        drop(voter);
        for (j, after) in images().iter().enumerate() {
            assert!(before[j].records == after.records);
            if i != j {
                assert!(before[j] == *after);
            }
        }
    }
}
