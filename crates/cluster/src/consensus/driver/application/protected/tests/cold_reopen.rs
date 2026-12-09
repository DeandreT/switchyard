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
const WRAPPING_VERSION: u64 = 1;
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
    let reader = run_child(&root, "cold_reader", &ports, &material[..]).await;
    assert_ne!(writer, reader);
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn cold_writer() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("cold_writer") {
        open_in_child(true).await;
    }
}

#[tokio::test]
#[ignore = "executed only by the cold-reopen parent with a private fixture pipe"]
async fn cold_reader() {
    if std::env::var(CHILD_STAGE).as_deref() == Ok("cold_reader") {
        open_in_child(false).await;
    }
}

async fn open_in_child(fresh: bool) {
    let stage = if fresh { "cold_writer" } else { "cold_reader" };
    event("child-start", stage, json!({}));
    let mut ports = [0; 6];
    let mut material = Zeroizing::new([0; MATERIAL_BYTES]);
    // Read directly from the anonymous pipe into zeroizing scratch.
    let mut pipe = File::open("/dev/stdin").unwrap();
    pipe.read_exact(&mut ports).unwrap();
    pipe.read_exact(&mut *material).unwrap();
    drop(pipe);
    let key = |i: usize| <&[u8; 32]>::try_from(&material[i * 32..][..32]).unwrap();
    let index = Arc::new(IndexSecret::from_key_material(INDEX_VERSION, key(0)).unwrap());
    let versions: [_; 3] = array::from_fn(|i| {
        BTreeMap::from([(
            WRAPPING_VERSION,
            WrappingKey::test_key(WRAPPING_VERSION, key(i + 1)).unwrap(),
        )])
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
    let before = if fresh {
        assert!(paths.iter().all(|path| !path.exists()));
        None
    } else {
        assert!(paths.iter().all(|path| path.is_dir()));
        Some(paths.each_ref().map(|path| image(path)))
    };
    let operations = versions.each_ref().map(FixtureKeyOperations);
    let reopen = |candidate: Arc<IndexSecret>| {
        reopen_rotating_group_with_provider(
            identity.clone(),
            entity.clone(),
            array::from_fn(|i| RotatingProviderVoterStore {
                path: &paths[i],
                active: WRAPPING_VERSION,
                operations: &operations[i],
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
                reopen(candidate).await,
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
        reopen(index.clone()).await.unwrap()
    } else {
        bind_rotating_group(
            identity.clone(),
            entity.clone(),
            array::from_fn(|i| RotatingVoterStore {
                path: &paths[i],
                active: WRAPPING_VERSION,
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
    let peers = if fresh {
        let (tasks, handles) = launch(owners);
        elect(&handles[0]).await;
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
        assert_eq!(
            replicate(&handles, &create, b"").await.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
        assert_eq!(
            replicate(&handles, &send, b"").await.outcome,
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
        assert_eq!(
            IndexedWriter::open(view.clone())
                .unwrap()
                .applied_index()
                .unwrap(),
            2
        );
        let journal = Journal::open(view.clone()).unwrap();
        assert_eq!(journal.last_appended_index().unwrap(), 2);
        let sent = journal.read_committed(2, 1).unwrap();
        let [sent] = sent.as_slice() else {
            panic!("expected the one committed send");
        };
        assert_eq!(sent.index(), 2);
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
