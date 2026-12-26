use super::*;
use crate::transport::{RAFT_ALPN, VoterPlacement, VoterTrust};
use auth::{
    ResourceScope,
    policy_admin::transport::PreparedForwardClientTls,
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    SanType,
};
use replica::{VoterInput, bootstrap, rejoin, restart};
use serde_json::json;
use tokio::time::Instant;

mod forwarding;
mod route;

const DOMAIN: &str = "replica.internal";
const SCOPE: &str = "amqps://tenant.servicebus.windows.net";

struct Keys {
    sockets: Option<[std::net::TcpListener; 3]>,
    placement: VoterPlacement,
    server: [PreparedWorkloadTls; 3],
    client: [PreparedForwardClientTls; 3],
}

impl Keys {
    fn new(f: &Fixture, sockets: [std::net::TcpListener; 3]) -> Self {
        Self::with_protocol(f, sockets, RAFT_ALPN, []).0
    }

    fn with_protocol<const N: usize>(
        f: &Fixture,
        sockets: [std::net::TcpListener; 3],
        protocol: &[u8],
        alternatives: [&[u8]; N],
    ) -> (Self, [PreparedForwardClientTls; N]) {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().unwrap();
        let ca = params.self_signed(&key).unwrap();
        let trust = f.identity.voters().each_ref().map(|v| VoterTrust {
            id: v.id,
            principal: format!("spiffe://{DOMAIN}/tenant/voter/{}", v.id),
            server_dns: format!("voter-{}.{DOMAIN}", v.id),
        });
        let config = json!({
            "version":1, "trust_domain":DOMAIN, "roots_pem":[ca.pem()], "client_auth":"required",
            "bindings":trust.each_ref().map(|v| json!({
                "principal":v.principal,"scope":SCOPE,"permissions":["send"]
            }))
        });
        let leaf = |v: &VoterTrust, server: bool| {
            let mut params = CertificateParams::default();
            params
                .subject_alt_names
                .push(SanType::URI(v.principal.clone().try_into().unwrap()));
            params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
            params.extended_key_usages = vec![if server {
                params
                    .subject_alt_names
                    .push(SanType::DnsName(v.server_dns.clone().try_into().unwrap()));
                ExtendedKeyUsagePurpose::ServerAuth
            } else {
                ExtendedKeyUsagePurpose::ClientAuth
            }];
            let leaf_key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&leaf_key, &ca, &key).unwrap();
            (cert.pem(), leaf_key.serialize_pem())
        };
        let server = trust.each_ref().map(|v| {
            let policy = WorkloadPolicy::from_json(
                &config.to_string(),
                ResourceScope::parse(SCOPE).unwrap(),
            )
            .unwrap();
            let (cert, key) = leaf(v, true);
            PreparedWorkloadTls::new(
                policy,
                cert.as_bytes(),
                key.as_bytes(),
                vec![protocol.to_vec()],
                WAIT,
            )
            .unwrap()
        });
        let leaves = trust.each_ref().map(|v| leaf(v, false));
        let prepare = |(cert, key): &(String, String), alpn: &[u8]| {
            PreparedForwardClientTls::new(
                DOMAIN,
                &[ca.pem().as_bytes()],
                cert.as_bytes(),
                key.as_bytes(),
                vec![alpn.to_vec()],
                WAIT,
            )
            .unwrap()
        };
        let client = leaves.each_ref().map(|leaf| prepare(leaf, protocol));
        let alternatives = alternatives.map(|alpn| prepare(&leaves[0], alpn));
        (
            Self {
                sockets: Some(sockets),
                placement: VoterPlacement::new(f.identity.clone(), trust).unwrap(),
                server,
                client,
            },
            alternatives,
        )
    }

    fn input<'a>(
        &'a self,
        f: &'a Fixture,
        i: usize,
        ops: &'a (dyn RotationOperations + Sync),
    ) -> VoterInput<'a> {
        VoterInput {
            reserved: self.sockets.as_ref().map(|s| &s[i]),
            pause_after_raft: None,
            id: f.identity.voters()[i].id,
            store: RotatingProviderVoterStore {
                path: &f.paths[i],
                active: 2,
                operations: ops,
                index: f.index.clone(),
            },
            server: self.server[i].clone(),
            client: self.client[i].clone(),
        }
    }
}

fn setup() -> (Fixture, Keys, [BTreeMap<u64, WrappingKey>; 3]) {
    let mut f = Fixture::new();
    // Fixture retains the endpoint leases; Keys keeps the actual voter
    // sockets bound through every stop/reopen and the final owner drain.
    let sockets = f.identity.voters().each_ref().map(|voter| {
        let socket = std::net::TcpListener::bind(voter.endpoint).unwrap();
        socket.set_nonblocking(true).unwrap();
        socket
    });
    let mut index = zeroize::Zeroizing::new([0; 32]);
    use ring::rand::SecureRandom;
    ring::rand::SystemRandom::new()
        .fill(&mut index[..])
        .unwrap();
    f.index = Arc::new(IndexSecret::from_key_material(7, &index).unwrap());
    for path in &mut f.paths {
        std::fs::create_dir(&*path).unwrap();
        *path = path.canonicalize().unwrap();
    }
    let tls = Keys::new(&f, sockets);
    (
        f,
        tls,
        array::from_fn(|_| BTreeMap::from([(2, WrappingKey::generate(2).unwrap())])),
    )
}

fn run<const N: usize>(
    peers: [replica::Owner; N],
) -> (JoinSet<(usize, ProtectedRaftPeer)>, [replica::Replica; N]) {
    let mut tasks = JoinSet::new();
    let handles = peers.map(|(mut owner, handle)| {
        let i = tasks.len();
        tasks.spawn(async move {
            let report = owner.run().await;
            assert_eq!((report.panics, report.cancelled), (0, 0));
            (i, owner)
        });
        handle
    });
    (tasks, handles)
}

#[tokio::test]
async fn majority_restart_rejoins_a_retained_voter_and_preserves_exact_history() {
    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    let owners = bootstrap(
        tls.placement.clone(),
        f.entity.clone(),
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    let (tasks, handles) = launch(owners.map(|(peer, replica)| (peer, replica.handle)));
    elect(&handles[0]).await;
    let create = f.create();
    let created = replicate(&handles, &create, b"bootstrap").await;
    refuse_before_persist(&handles[0], f.proposal(2, CommandKind::ActivateScheduled)).await;
    drop(finish(tasks, &handles).await);

    // This authenticated entry can be overwritten, but must never be replayed.
    append_suffix(
        &f,
        input(1),
        &send(&f, 2, "uncommitted", &SessionId::new(SESSION).unwrap()),
    );
    let stopped = image(&f.paths[1]);
    let pair = restart(tls.placement.clone(), f.entity.clone(), [0, 2].map(input))
        .await
        .unwrap();
    let (tasks, replicas) = run(pair);
    let pair = replicas.each_ref().map(|r| r.handle.clone());
    elect(&pair[0]).await;
    let original = send(&f, 3, "majority", &SessionId::new(SESSION).unwrap());
    let applied = replicate(&pair, &original, b"majority").await;
    assert_eq!(applied.application_ordinal, created.application_ordinal + 1);
    assert_eq!(image(&f.paths[1]), stopped);
    let active = replicas.each_ref();
    assert!(rejoin([active[0], active[0]], input(1)).await.is_err());
    let mut wrong = input(1);
    wrong.store.index = Arc::new(IndexSecret::generate(7).unwrap());
    assert!(rejoin(active, wrong).await.is_err());
    assert_eq!(image(&f.paths[1]), stopped);
    let returning = rejoin(active, input(1)).await.unwrap();
    let (third_tasks, [third]) = run([returning]);
    // One tick per normal driver interval. Driving ten ticks in 50 ms can
    // expire check_quorum while the mutual TLS round trips are still in flight.
    let cadence = DriverOptions::default().tick_interval.unwrap();
    timeout(WAIT, async {
        while third.status().applied_raft < applied.raft_index {
            assert_eq!(replicas[0].driver_status().role, Role::Leader);
            replicas[0].tick().unwrap().wait().await.unwrap();
            tokio::time::sleep(cadence).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "rejoin stalled: leader {:?}, returning {:?}",
            replicas[0].driver_status(),
            third.driver_status()
        )
    });
    drop(finish(third_tasks, &[third.handle]).await);
    drop(finish(tasks, &pair).await);

    let reopened = restart(
        tls.placement.clone(),
        f.entity.clone(),
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    for (mut owner, replica) in reopened {
        let store = open_f2(&f, &owner);
        assert_original(&owner, &store, &created, &create, b"bootstrap");
        assert_original(&owner, &store, &applied, &original, b"majority");
        assert_checkpoint(&owner, &original);
        let rows: Vec<_> = owner
            .0
            .hub
            .image()
            .unwrap()
            .into_iter()
            .filter(|(key, _)| key[0] <= 0x11)
            .collect();
        let domain = domain::snapshot_validation::validate_complete_state(&rows).unwrap();
        assert_eq!(domain.catalog().clock(), Some(Timestamp::from_millis(3)));
        assert_eq!(
            replica.status().applied_ordinal,
            applied.application_ordinal
        );
        assert_eq!(replica.status().projected, applied.application_ordinal);
        owner.finish().await;
        assert!(replica.submit(create.clone(), vec![], 1).is_err());
    }
}

fn append_suffix(f: &Fixture, input: VoterInput<'_>, data: &[u8]) {
    let p = Prepared::open(
        &f.identity,
        &f.entity,
        input.id,
        input.store.into(),
        &options(),
        ApplicationLimits::default(),
        false,
    )
    .unwrap();
    let StoreWrapping::Rotating(wrapping) = &p.wrapping else {
        unreachable!()
    };
    p.physical
        .lock()
        .unwrap()
        .prepare_rotation_activation(wrapping.operations())
        .unwrap()
        .publish()
        .unwrap();
    let (mut store, _, _, _) = p.validated.consume();
    let mut hard = store.hard_state().unwrap().clone();
    hard.term = hard.term.max(1);
    let entry = Entry {
        index: store.last_index().unwrap() + 1,
        term: hard.term,
        data: data.to_vec().into(),
        ..Default::default()
    };
    store.persist(&[entry], Some(&hard)).unwrap();
}

#[tokio::test]
async fn invalid_suffix_and_late_wrapping_refusal_precede_publication_and_replay() {
    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    let create = |voters| bootstrap(tls.placement.clone(), f.entity.clone(), voters);
    let mut alias = [0, 1, 2].map(input);
    alias[2].store.path = &f.paths[0];
    assert!(create(alias).await.is_err());
    let mut wrong = [0, 1, 2].map(input);
    wrong[1].client = tls.client[2].clone();
    assert!(create(wrong).await.is_err());
    assert!(
        f.paths
            .iter()
            .all(|path| path.read_dir().unwrap().next().is_none())
    );
    drop(create([0, 1, 2].map(input)).await.unwrap());
    assert!(create([0, 1, 2].map(input)).await.is_err());
    let images = || f.paths.each_ref().map(|path| image(path));
    let before = images();
    assert!(
        restart(tls.placement.clone(), f.entity.clone(), [input(0)])
            .await
            .is_err()
    );
    let reopen = |inputs| restart(tls.placement.clone(), f.entity.clone(), inputs);
    assert!(reopen([0, 0].map(input)).await.is_err());
    let foreign = Keys::new(
        &f,
        tls.sockets
            .as_ref()
            .unwrap()
            .each_ref()
            .map(|s| s.try_clone().unwrap()),
    );
    assert!(
        reopen([input(0), foreign.input(&f, 1, &ops[1])])
            .await
            .is_err()
    );
    let mut swapped = [0, 1].map(input);
    swapped[1].store.operations = &ops[0];
    assert!(reopen(swapped).await.is_err());
    let empty = BTreeMap::<u64, WrappingKey>::new();
    let unavailable = FixtureKeyOperations(&empty);
    assert!(
        reopen([input(0), tls.input(&f, 1, &unavailable)])
            .await
            .is_err()
    );
    let mut bad = [0, 1].map(input);
    bad[1].store.active = 1;
    assert!(
        restart(tls.placement.clone(), f.entity.clone(), bad)
            .await
            .is_err()
    );
    let events = Mutex::new(Vec::new());
    let refusal = RestartOperations {
        keys: FixtureKeyOperations(&keys[1]),
        voter: 1,
        store_id: scope_id(&f.identity.fingerprint(), f.identity.voters()[1].id),
        events: &events,
        refuse_wrap: true,
    };
    let mut attempt = ReopenEvidence::default();
    let refused = replica::interrupted(
        tls.placement.clone(),
        f.entity.clone(),
        [input(0), tls.input(&f, 1, &refusal)],
        &mut attempt,
    )
    .await;
    assert!(matches!(
        refused,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::KeyUnavailable)
        )))
    ));
    assert!(events.lock().unwrap().contains(&Operation::Wrap(1)));
    assert_eq!((attempt.published, attempt.recovery_calls), (0, 0));
    assert_eq!(images(), before);
    attempt.interrupt_after_first = true;
    assert!(
        replica::interrupted(
            tls.placement.clone(),
            f.entity.clone(),
            [0, 1].map(input),
            &mut attempt
        )
        .await
        .is_err()
    );
    assert_eq!((attempt.published, attempt.recovery_calls), (1, 0));
    let after = images();
    assert_ne!(before[0], after[0]);
    assert_eq!(before[1..], after[1..]);
    drop(
        restart(tls.placement.clone(), f.entity.clone(), [0, 1].map(input))
            .await
            .unwrap(),
    );
    let foreign = Command::new(
        f.identity.namespace().clone(),
        EntityPath::new("elsewhere").unwrap(),
        Timestamp::from_millis(2),
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    );
    append_suffix(
        &f,
        input(2),
        &DurableProposal::unbound(foreign).encode().unwrap(),
    );
    let before = images();
    assert!(matches!(
        restart(
            tls.placement.clone(),
            f.entity.clone(),
            [0, 1, 2].map(input)
        )
        .await,
        Err(DriverError::Application(ApplicationError::InvalidProposal))
    ));
    assert_eq!(before, images());
}

#[tokio::test]
async fn incompatible_opened_index_epochs_refuse_fresh_and_retained_admission() {
    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let other = Arc::new(IndexSecret::generate(7).unwrap());
    let inputs = || {
        let mut voters = [0, 1, 2].map(|i| tls.input(&f, i, &ops[i]));
        voters[2].store.index = other.clone();
        voters
    };
    assert!(
        bootstrap(tls.placement.clone(), f.entity.clone(), inputs())
            .await
            .is_err()
    );
    // Deliberately exercise the negative recovery path with these individually
    // initialized images. Neither the fresh nor the retained set is released.
    let images = || f.paths.each_ref().map(|p| image(p));
    let before = images();
    assert!(
        restart(tls.placement.clone(), f.entity.clone(), inputs())
            .await
            .is_err()
    );
    assert_eq!(before, images());
}

#[tokio::test]
async fn ordinary_tls_frame_is_refused_while_the_protected_pair_commits() {
    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    drop(
        bootstrap(
            tls.placement.clone(),
            f.entity.clone(),
            [0, 1, 2].map(input),
        )
        .await
        .unwrap(),
    );
    let (tasks, pair) = run(
        restart(tls.placement.clone(), f.entity.clone(), [0, 1].map(input))
            .await
            .unwrap(),
    );
    elect(&pair[0].handle).await;
    // A valid workload identity alone cannot dispatch an ordinary TLS frame.
    let first = &f.identity.voters()[0];
    let remote = tls.placement.voter(first.id).unwrap();
    let socket = TcpStream::connect(first.endpoint).await.unwrap();
    let mut io = tls.client[2]
        .connect_before(
            socket,
            &remote.server_dns,
            &remote.principal,
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
    let mut heartbeat = Message::default();
    heartbeat.set_msg_type(MessageType::MsgHeartbeat);
    heartbeat.set_from(f.identity.voters()[2].id);
    heartbeat.set_to(first.id);
    heartbeat.set_term(100);
    heartbeat.set_context(vec![1; 64].into());
    let frame = FrameCodec::new(f.identity.clone(), heartbeat.from, options().transport)
        .unwrap()
        .encode(&heartbeat)
        .unwrap();
    io.write_all(&frame).await.unwrap();
    io.flush().await.unwrap();
    assert!(matches!(
        timeout(WAIT, io.read(&mut [0])).await.unwrap(),
        Ok(0) | Err(_)
    ));
    assert_eq!(pair[0].driver_status().role, Role::Leader);
    timeout(WAIT, async {
        let mut receipt = pair[0]
            .submit(
                f.create(),
                b"private context".to_vec(),
                pair[0].driver_status().term,
            )
            .unwrap();
        let result = receipt.wait().await.unwrap();
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
        );
    })
    .await
    .unwrap();
    drop(finish(tasks, &pair.map(|r| r.handle)).await);
}

#[tokio::test]
async fn incompatible_reconnect_gets_no_raft_header_or_original() {
    use crate::transport::{PeerTransport, RaftTls, Usage, protected_tls};

    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    let owners = bootstrap(
        tls.placement.clone(),
        f.entity.clone(),
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    for (mut owner, _) in owners {
        owner.finish().await;
    }
    // No Raft driver runs on this set of sockets. Only the explicitly queued
    // append below can reach slot 2; admission probes use slots 0 and 1.
    let opened = [0, 1, 2].map(|i| {
        Prepared::open(
            &f.identity,
            &f.entity,
            input(i).id,
            input(i).store.into(),
            &options(),
            ApplicationLimits::default(),
            false,
        )
        .unwrap()
    });
    let listeners = [0, 1].map(|i| {
        let voter = input(i);
        let endpoint = RaftTls::new(tls.placement.clone(), voter.server, voter.client).unwrap();
        protected_tls::Listener::new(
            TcpListener::from_std(tls.sockets.as_ref().unwrap()[i].try_clone().unwrap()).unwrap(),
            endpoint,
            &f.identity,
            &f.entity,
            opened[i].claim,
        )
        .unwrap()
    });
    let mut admitted = protected_tls::admit(Vec::from(listeners), Instant::now() + WAIT)
        .await
        .unwrap();
    let source = opened[0].claim;
    let target = opened[2].claim;
    let codec = FrameCodec::new(f.identity.clone(), source.voter, options().transport).unwrap();
    let mut append = Message::default();
    append.set_msg_type(MessageType::MsgAppend);
    append.set_from(source.voter);
    append.set_to(target.voter);
    append.set_term(1);
    append.mut_entries().push(Entry {
        index: 1,
        term: 1,
        data: f.create().into(),
        context: b"private entry context".to_vec().into(),
        ..Default::default()
    });
    let expected = codec.encode(&append).unwrap();
    let (mut transport, sender) =
        PeerTransport::attach_protected(codec, admitted.remove(0), |_: Message| async {
            Err(TransportError::Unsupported)
        });
    let listener =
        TcpListener::from_std(tls.sockets.as_ref().unwrap()[2].try_clone().unwrap()).unwrap();
    enum Reply {
        Compatible,
        Incompatible,
        Retire,
    }
    let observe = async {
        for reply in [Reply::Compatible, Reply::Incompatible, Reply::Retire] {
            let mut receipt = sender.try_send(append.clone()).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut io = tls.server[2]
                .accept_before(socket, Instant::now() + WAIT)
                .await
                .unwrap();
            let mut hello = b"SWPF".to_vec();
            source.append(&mut hello);
            let mut request = vec![0; hello.len()];
            io.read_exact(&mut request).await.unwrap();
            assert_eq!(request, hello);
            assert_eq!(sender.status().peers[2].operations, 1);
            if matches!(reply, Reply::Retire) {
                sender.retire();
            } else {
                let mut response = b"SWPF".to_vec();
                let mut claim = target;
                if matches!(reply, Reply::Incompatible) {
                    claim.epoch[0] ^= 1;
                }
                claim.append(&mut response);
                io.write_all(&response).await.unwrap();
                io.flush().await.unwrap();
            }
            match reply {
                Reply::Compatible => {
                    let mut frame = vec![0; expected.len()];
                    io.read_exact(&mut frame).await.unwrap();
                    assert_eq!(frame, expected);
                    receipt.wait().await.unwrap();
                }
                Reply::Incompatible => assert!(matches!(
                    receipt.wait().await,
                    Err(TransportError::ProtectedPeer)
                )),
                Reply::Retire => {
                    assert!(matches!(receipt.wait().await, Err(TransportError::Retired)))
                }
            }
            // A dropped rustls stream can end without a close_notify. No
            // application byte may follow the preface on either refusal.
            match io.read(&mut [0]).await {
                Ok(0) => (),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => (),
                result => panic!("unexpected bytes or error after protected send: {result:?}"),
            }
            assert_eq!(sender.status().global, Usage::default());
        }
    };
    let (report, ()) = timeout(WAIT, async { tokio::join!(transport.serve(), observe) })
        .await
        .unwrap();
    assert_eq!((report.joined, report.written), (3, 1));
}

#[tokio::test]
async fn mixed_inventory_requires_history_before_replaying_committed_original() {
    let (f, tls, mut keys) = setup();
    for registry in &mut keys {
        registry.insert(1, WrappingKey::generate(1).unwrap());
    }
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let initial = [0, 1, 2].map(|i| {
        let mut voter = tls.input(&f, i, &ops[i]);
        voter.store.active = 1;
        voter
    });
    let owners = bootstrap(tls.placement.clone(), f.entity.clone(), initial)
        .await
        .unwrap();
    let (tasks, handles) = launch(owners.map(|(peer, replica)| (peer, replica.handle)));
    elect(&handles[0]).await;
    let created = replicate(&handles, &f.create(), b"create").await;
    handles[1].retire();
    eventually(|| handles[1].driver_status().finished).await;
    let original = send(&f, 2, "pending", &SessionId::new(SESSION).unwrap());
    let applied = replicate(
        &[handles[0].clone(), handles[2].clone()],
        &original,
        b"pending",
    )
    .await;
    let finished = finish(tasks, &handles).await;
    let entry = open_f2(&f, &finished[0])
        .read_entries(applied.raft_index, 1)
        .unwrap()
        .pop()
        .unwrap();
    drop(finished);
    let [_, voter, _] = stores(&f, &keys, [1; 3]);
    install_pending(&f, voter, entry, &created);
    let mut active = [1; 3];
    for i in 0..3 {
        let mut stopped = StoppedRotatingVoter::reopen_with_provider(
            &f.identity,
            &f.entity,
            f.identity.voters()[i].id,
            array::from_fn(|j| {
                let mut store = tls.input(&f, j, &ops[j]).store;
                store.active = active[j];
                store
            }),
        )
        .unwrap();
        stopped.rotate_to(2).unwrap();
        active[i] = 2;
    }
    let before = f.paths.each_ref().map(|path| image(path));
    let previous = keys[1].remove(&1).unwrap();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let pair = [0, 1].map(|i| tls.input(&f, i, &ops[i]));
    assert!(matches!(
        restart(tls.placement.clone(), f.entity.clone(), pair).await,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::KeyUnavailable)
        )))
    ));
    assert_eq!(before, f.paths.each_ref().map(|path| image(path)));
    keys[1].insert(1, previous);
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let pair = [0, 1].map(|i| tls.input(&f, i, &ops[i]));
    let owners = restart(tls.placement.clone(), f.entity.clone(), pair)
        .await
        .unwrap();
    for (mut owner, _) in owners {
        assert_original(
            &owner,
            &open_f2(&f, &owner),
            &applied,
            &original,
            b"pending",
        );
        assert_checkpoint(&owner, &original);
        owner.finish().await;
    }
    assert_eq!(before[2], image(&f.paths[2]));
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    let images = || f.paths.each_ref().map(|p| image(p));
    let open = |inputs| restart(tls.placement.clone(), f.entity.clone(), inputs);

    let (key, mut value) = before[2].records[0].clone();
    *value.last_mut().unwrap() ^= 1;
    {
        let db = fjall::Database::builder(&f.paths[2]).open().unwrap();
        let records = db
            .keyspace("records", fjall::KeyspaceCreateOptions::default)
            .unwrap();
        records.insert(key, value).unwrap();
        db.persist(fjall::PersistMode::SyncAll).unwrap();
    }
    let damaged = images();
    assert!(open([0, 2].map(input)).await.is_err());
    assert_eq!(damaged, images());
}
