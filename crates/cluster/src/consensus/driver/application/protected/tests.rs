use super::*;
use crate::{
    Journal,
    consensus::{
        ConsensusStore, Voter,
        driver::{Role, application::ApplicationResult},
    },
    protected_peer::LinkKey,
    transport::{FRAME_HEADER_BYTES, FrameCodec},
};
use domain::{
    BoundCommand, Command, CommandKind, CommandOutcome, EntityBinding, IndexedApplyOutcome,
    IndexedWriter, QueueConfig, SequenceNumber, SessionId, Timestamp, keys,
};
use raft::eraftpb::{Message, MessageType};
use std::{path::PathBuf, time::Duration};
use storage::{ConsensusBackend, ConsensusFjallStore, Key, StateStore, Value, WriteBatch};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinSet,
    time::timeout,
};

#[cfg(unix)]
mod cold_reopen;
mod content;
mod endpoints;
mod primary;
mod provider;
mod scheduling;
mod session;
mod settlement;

mod rotating;

const WAIT: Duration = Duration::from_secs(30);
const MESSAGE_ID: &str = "protected-message-id";
const SESSION: &str = "protected-session-id";
const BODY: &[u8] = b"fixture protected message body";

#[derive(Debug, Eq, PartialEq)]
struct Image {
    metadata: Vec<(Key, Value)>,
    records: Vec<(Key, Value)>,
}

fn image(path: &Path) -> Image {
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

struct Fixture {
    _root: tempfile::TempDir,
    _leases: [endpoints::Lease; 3],
    paths: [PathBuf; 3],
    identity: ConsensusIdentity,
    entity: EntityPath,
    index: Arc<IndexSecret>,
    wrapping: [WrappingKey; 3],
    keys: GroupKeys,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let leases = endpoints::reserve();
        let addresses = leases.each_ref().map(endpoints::address);
        let identity = ConsensusIdentity::new(
            "protected-test".into(),
            format!("group-{}", addresses[0].port()),
            NamespaceName::new("tenant").unwrap(),
            array::from_fn(|i| Voter {
                id: 10 + i as u64,
                endpoint: addresses[i],
            }),
        )
        .unwrap();
        let [ab, ac, bc] = array::from_fn(|_| Arc::new(LinkKey::generate().unwrap()));
        Self {
            paths: array::from_fn(|i| root.path().join(format!("voter-{i}"))),
            _root: root,
            _leases: leases,
            identity,
            entity: EntityPath::new("orders").unwrap(),
            wrapping: array::from_fn(|_| WrappingKey::generate(1).unwrap()),
            index: Arc::new(IndexSecret::generate(1).unwrap()),
            keys: [
                [None, Some(ab.clone()), Some(ac.clone())],
                [Some(ab), None, Some(bc.clone())],
                [Some(ac), Some(bc), None],
            ],
        }
    }

    fn store(&self, i: usize, index: Arc<IndexSecret>) -> VoterStore<'_> {
        VoterStore {
            path: &self.paths[i],
            wrapping: &self.wrapping[i],
            index,
        }
    }

    async fn group(
        &self,
        fresh: bool,
        indexes: [Arc<IndexSecret>; 3],
        keys: GroupKeys,
    ) -> Result<[(ProtectedRaftPeer, ApplicationHandle); 3], DriverError> {
        let mut stores = indexes
            .into_iter()
            .enumerate()
            .map(|(i, key)| self.store(i, key));
        bind_group(
            self.identity.clone(),
            self.entity.clone(),
            array::from_fn(|_| stores.next().unwrap()),
            keys,
            fresh,
        )
        .await
    }

    async fn open(&self, fresh: bool) -> [(ProtectedRaftPeer, ApplicationHandle); 3] {
        self.group(
            fresh,
            array::from_fn(|_| self.index.clone()),
            self.keys.clone(),
        )
        .await
        .unwrap()
    }

    fn seed(&self, i: usize, index: Arc<IndexSecret>) -> Claim {
        Prepared::open(
            &self.identity,
            &self.entity,
            self.identity.voters()[i].id,
            self.store(i, index).into(),
            &options(),
            ApplicationLimits::default(),
            true,
        )
        .unwrap()
        .claim
    }

    fn sealed_rows(&self, i: usize, index: Arc<IndexSecret>) -> Vec<(Key, Value)> {
        let authority = LocalApplicationIndex::new(
            self.identity.namespace().clone(),
            self.entity.clone(),
            index,
        )
        .unwrap();
        let scope = authority
            .scope(scope_id(
                &self.identity.fingerprint(),
                self.identity.voters()[i].id,
            ))
            .unwrap();
        let store =
            FixtureStore::recover_fjall(&self.paths[i], scope, Some(&self.wrapping[i]), |key| {
                authority.address(key)
            })
            .unwrap();
        let index = authority
            .attach(Arc::new(Mutex::new(store)), false)
            .unwrap();
        let view = index.local_application_read();
        if let Some((key, value)) = view.scan_prefix(&[0xf1], 1).unwrap().pop() {
            assert!(
                view.apply(WriteBatch::default().delete(key.clone()))
                    .is_err()
            );
            assert_eq!(view.get(&key).unwrap(), Some(value));
        }
        index.local_physical_rows().unwrap()
    }

    fn command(&self, time: u64, kind: CommandKind) -> Command {
        Command::new(
            self.identity.namespace().clone(),
            self.entity.clone(),
            Timestamp::from_millis(time),
            kind,
        )
    }

    fn proposal(&self, time: u64, kind: CommandKind) -> Vec<u8> {
        DurableProposal::unbound(self.command(time, kind))
            .encode()
            .unwrap()
    }

    fn create(&self) -> Vec<u8> {
        self.proposal(
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    requires_duplicate_detection: true,
                    ..QueueConfig::default()
                },
            },
        )
    }
}

fn launch<const N: usize>(
    peers: [(ProtectedRaftPeer, ApplicationHandle); N],
) -> (JoinSet<(usize, ProtectedRaftPeer)>, [ApplicationHandle; N]) {
    let mut tasks = JoinSet::new();
    let mut peers = peers.into_iter().enumerate();
    let handles = array::from_fn(|_| {
        let (i, (mut peer, handle)) = peers.next().unwrap();
        tasks.spawn(async move {
            peer.run().await;
            (i, peer)
        });
        handle
    });
    (tasks, handles)
}

fn bound(fixture: &Fixture, binding: &EntityBinding, time: u64, kind: CommandKind) -> Vec<u8> {
    DurableProposal::bound(BoundCommand::new(
        binding.clone(),
        fixture.command(time, kind),
    ))
    .unwrap()
    .encode()
    .unwrap()
}

async fn elect(leader: &ApplicationHandle) {
    let before = leader.driver_status().observed_last;
    timeout(WAIT, leader.campaign().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    eventually(|| {
        leader.driver_status().role == Role::Leader && leader.status().applied_raft > before
    })
    .await;
}

async fn refuse_before_persist(leader: &ApplicationHandle, proposal: Vec<u8>) {
    let before = leader.driver_status();
    let application = leader.status();
    let mut receipt = leader.submit(proposal, Vec::new(), before.term).unwrap();
    assert!(matches!(
        timeout(WAIT, receipt.wait()).await.unwrap(),
        Err(ApplicationError::InvalidProposal)
    ));
    // A subsequent driver event fences publication of the rejected proposal's
    // storage status; reading immediately after the receipt could see old data.
    timeout(WAIT, leader.tick().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(leader.driver_status().observed_last, before.observed_last);
    let after = leader.status();
    assert_eq!(after.projected, application.projected);
    assert_eq!(after.projected_commit, application.projected_commit);
    assert_eq!(after.applied_ordinal, application.applied_ordinal);
}

async fn finish<const N: usize>(
    mut tasks: JoinSet<(usize, ProtectedRaftPeer)>,
    handles: &[ApplicationHandle; N],
) -> [ProtectedRaftPeer; N] {
    for handle in handles {
        handle.retire();
    }
    let mut peers: [Option<_>; N] = array::from_fn(|_| None);
    while let Some(result) = timeout(WAIT, tasks.join_next()).await.unwrap() {
        let (i, peer) = result.unwrap();
        assert!(peer.error().is_none(), "voter {i}: {:?}", peer.error());
        peers[i] = Some(peer);
    }
    peers.map(Option::unwrap)
}

async fn eventually(mut check: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("expected frontier did not arrive");
}

async fn expect_peer_closed(stream: &mut TcpStream) {
    let mut byte = [0; 1];
    match timeout(WAIT, stream.read(&mut byte)).await.unwrap() {
        Ok(0) => {}
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected the peer to close its socket, got {other:?}"),
    }
}

async fn replicate(
    handles: &[ApplicationHandle],
    original: &[u8],
    context: &[u8],
) -> ApplicationResult {
    let leader = &handles[0];
    let mut receipt = leader
        .submit(
            original.to_vec(),
            context.to_vec(),
            leader.driver_status().term,
        )
        .unwrap();
    let result = timeout(WAIT, receipt.wait()).await.unwrap().unwrap();
    // A follower may have the entry but still need the leader's commit.
    timeout(WAIT, async {
        while handles
            .iter()
            .any(|handle| handle.status().applied_raft < result.raft_index)
        {
            leader.tick().unwrap().wait().await.unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    result
}

fn assert_original<B: ConsensusBackend>(
    peer: &ProtectedRaftPeer,
    store: &ConsensusStore<B>,
    result: &ApplicationResult,
    original: &[u8],
    context: &[u8],
) {
    let entry = store
        .read_entries(result.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(entry.data.as_ref(), original);
    assert_eq!(entry.context.as_ref(), context);
    let key = crate::journal::entry_key(result.application_ordinal);
    let row = peer.0.hub.readonly().get(&key).unwrap().unwrap();
    assert_eq!(
        crate::journal::decode_entry(&key, &row).unwrap().payload(),
        original
    );
}

#[tokio::test]
async fn protected_raft_replicates_exact_originals_and_reopens_all_voters() {
    let fixture = Fixture::new();
    let peers = fixture
        .group(
            true,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
        .await
        .unwrap();
    let (tasks, handles) = launch(peers);
    timeout(WAIT, handles[0].campaign().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    eventually(|| {
        handles[0].driver_status().role == Role::Leader && handles[0].status().applied_raft == 1
    })
    .await;

    let session = SessionId::new(SESSION).unwrap();
    let create = fixture.create();
    let send = fixture.proposal(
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
    let create_context = b"create\0independent";
    let send_context = b"\xffsend\0independent";
    let created = replicate(&handles, &create, create_context).await;
    let sent = replicate(&handles, &send, send_context).await;
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    assert!(matches!(
        sent.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })
    ));
    drop(finish(tasks, &handles).await);

    let restored = fixture
        .group(
            false,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
        .await
        .unwrap();
    for (mut peer, handle) in restored {
        let hub = &peer.0.hub;
        let store = ConsensusStore::open(
            hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        let journal = Journal::open(hub.readonly()).unwrap();
        for (result, original, context) in [
            (&created, &create, create_context.as_slice()),
            (&sent, &send, send_context.as_slice()),
        ] {
            let entry = store
                .read_entries(result.raft_index, 1)
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(entry.data.as_ref(), original);
            assert_eq!(entry.context.as_ref(), context);
            let key = crate::journal::entry_key(result.application_ordinal);
            let row = hub.readonly().get(&key).unwrap().unwrap();
            assert_eq!(
                crate::journal::decode_entry(&key, &row).unwrap().payload(),
                original
            );
        }
        assert_eq!(store.hard_state().unwrap().commit, sent.raft_index);
        assert_eq!(journal.committed_index().unwrap(), sent.application_ordinal);
        assert_eq!(handle.status().applied_ordinal, sent.application_ordinal);
        IndexedWriter::open(hub.readonly())
            .unwrap()
            .verify_latest_applied(&DurableProposal::decode(&send).unwrap())
            .unwrap();
        let logical = keys::session_ready(
            fixture.identity.namespace(),
            &fixture.entity,
            &session,
            SequenceNumber::new(1),
        );
        assert_eq!(
            hub.readonly().get(&logical).unwrap().as_deref(),
            Some(&[][..])
        );
        peer.finish().await;
    }
    for i in 0..3 {
        let rows = fixture.sealed_rows(i, fixture.index.clone());
        for tag in [0xf0, 0xf1, 0xf2] {
            assert!(rows.iter().any(|(key, _)| key[0] == tag));
        }
        for (key, value) in rows {
            for secret in [
                SESSION.as_bytes(),
                MESSAGE_ID.as_bytes(),
                BODY,
                send_context,
            ] {
                assert!(!key.windows(secret.len()).any(|part| part == secret));
                assert!(!value.windows(secret.len()).any(|part| part == secret));
            }
        }
    }
}

#[tokio::test]
async fn protected_raft_rejects_a_persisted_incompatible_index_epoch_before_writes() {
    let fixture = Fixture::new();
    let mut indexes = array::from_fn(|_| fixture.index.clone());
    indexes[2] = Arc::new(IndexSecret::generate(1).unwrap());
    for (i, index) in indexes.iter().enumerate() {
        fixture.seed(i, index.clone());
    }
    let before = fixture.paths.each_ref().map(|path| image(path));
    let endpoints = fixture
        .identity
        .voters()
        .each_ref()
        .map(|voter| voter.endpoint);
    // Release any unexpectedly admitted owners before inspecting their stores.
    let outcome = fixture
        .group(false, indexes, fixture.keys.clone())
        .await
        .map(drop);
    eprintln!("protected epoch admission at {endpoints:?} returned {outcome:?}");
    let after = fixture.paths.each_ref().map(|path| image(path));
    let unchanged: [_; 3] = array::from_fn(|i| {
        (
            before[i].records == after[i].records,
            before[i].metadata == after[i].metadata,
        )
    });
    assert_eq!(
        unchanged,
        [(true, true); 3],
        "per-voter unchanged (ciphertext, writer metadata) at {endpoints:?}, outcome {outcome:?}",
    );
    assert!(
        matches!(
            outcome,
            Err(DriverError::Transport(TransportError::ProtectedPeer))
        ),
        "expected ProtectedPeer refusal at {endpoints:?}, got {outcome:?}; \
         per-voter unchanged (ciphertext, writer metadata): {unchanged:?}",
    );
}

#[tokio::test]
async fn protected_raft_refuses_an_incomplete_authenticated_voter_set() {
    let fixture = Fixture::new();
    for i in 0..3 {
        fixture.seed(i, fixture.index.clone());
    }
    let before: [_; 3] = array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()));
    let mut keys = fixture.keys.clone();
    keys[2][1] = None;
    assert!(matches!(
        fixture
            .group(false, array::from_fn(|_| fixture.index.clone()), keys)
            .await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
    assert_eq!(
        before,
        array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()))
    );
}

#[tokio::test]
async fn protected_raft_refuses_a_voter_without_the_protected_profile() {
    let fixture = Fixture::new();
    fixture.seed(0, fixture.index.clone());
    fixture.seed(1, fixture.index.clone());
    let identity = &fixture.identity;
    let local = identity.voters()[2].id;
    let limits = options().retained;
    drop(
        ConsensusStore::bootstrap(
            ConsensusFjallStore::open(&fixture.paths[2]).unwrap(),
            identity.clone(),
            local,
            limits,
        )
        .unwrap(),
    );
    let before: [_; 2] = array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()));
    let outcome = fixture
        .group(
            false,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
        .await
        .map(drop);
    assert!(
        matches!(
            outcome,
            Err(DriverError::Application(ApplicationError::Protected(_)))
        ),
        "expected protected profile refusal at {:?}, got {outcome:?}",
        identity.voters().each_ref().map(|voter| voter.endpoint),
    );
    assert_eq!(
        before,
        array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()))
    );
    let ordinary = ConsensusStore::open(
        ConsensusFjallStore::open(&fixture.paths[2]).unwrap(),
        identity.clone(),
        local,
        limits,
    )
    .unwrap();
    assert_eq!(ordinary.last_index().unwrap(), 0);
    assert_eq!(ordinary.hard_state().unwrap().term, 0);
}

#[tokio::test]
async fn protected_raft_refuses_an_ordinary_frame_at_its_live_listener() {
    let fixture = Fixture::new();
    let claims: [_; 3] = array::from_fn(|i| fixture.seed(i, fixture.index.clone()));
    let peers = fixture
        .group(
            false,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
        .await
        .unwrap();
    let (tasks, handles) = launch(peers);
    let [source, destination, _] = fixture.identity.voters();
    let entry = Entry {
        index: 1,
        term: 1,
        data: fixture.create().into(),
        context: b"authenticated context".to_vec().into(),
        ..Entry::default()
    };
    let mut append = Message {
        from: source.id,
        to: destination.id,
        term: 1,
        commit: 1,
        ..Message::default()
    };
    append.set_msg_type(MessageType::MsgAppend);
    append.mut_entries().push(entry);
    let codec = FrameCodec::new(fixture.identity.clone(), source.id, options().transport).unwrap();
    let wire = codec.encode(&append).unwrap();
    let mut stream = TcpStream::connect(destination.endpoint).await.unwrap();
    stream.write_all(&wire).await.unwrap();
    // Wait for the receiver to close the whole refused socket before retiring.
    expect_peer_closed(&mut stream).await;
    append.mut_entries()[0].context = b"authenticated contexT".to_vec().into();
    let changed = codec.encode(&append).unwrap();
    assert_eq!(wire[..FRAME_HEADER_BYTES], changed[..FRAME_HEADER_BYTES]);
    let mut stream = TcpStream::connect(destination.endpoint).await.unwrap();
    timeout(
        WAIT,
        crate::transport::protected::send_with_mismatched_frame_tag(
            &fixture.identity,
            claims[0],
            fixture.keys[0].clone(),
            destination.id,
            &mut stream,
            (&wire, &changed),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    expect_peer_closed(&mut stream).await;
    let peers = finish(tasks, &handles).await;
    let refused = peers[1].0.transport_status().report;
    assert_eq!(refused.refused, 2);
    assert_eq!(refused.dispatched, 0);
    assert_eq!(handles[1].driver_status().observed_last, 0);
    drop(peers);
    let restored = fixture
        .group(
            false,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
        .await
        .unwrap();
    for (mut peer, handle) in restored {
        assert_eq!(handle.driver_status().observed_last, 0);
        assert_eq!(handle.status().applied_ordinal, 0);
        peer.finish().await;
    }
}
