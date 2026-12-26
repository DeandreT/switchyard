use std::net::SocketAddr;

use cluster::consensus::driver::primary::{
    ForwardError, ForwardOwner, ForwardPlacement, MANAGED_FORWARD_ALPN, ORDINARY_FORWARD_ALPN,
    PrimaryError, PrimaryReplica,
};
use domain::{CommandOutcome, IndexedApplyOutcome, ReceiveMode};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

use super::*;

#[path = "../../src/consensus/driver/application/protected/tests/endpoints.rs"]
mod leases;

#[tokio::test]
async fn joint_voter_rejects_before_either_bind_or_store_factory() {
    use OrdinaryVoterError::{Driver, Forward};
    use cluster::consensus::driver::{
        DriverError,
        primary::{OrdinaryVoterError, PreparedOrdinaryVoter},
    };

    // Occupied sockets turn an early bind into an observable I/O error.
    let raft = leases::reserve();
    let forward = leases::reserve();
    let addresses = forward.each_ref().map(leases::address);
    let _raft_guard = std::net::TcpListener::bind(leases::address(&raft[0])).unwrap();
    let forward_guard = std::net::TcpListener::bind(addresses[0]).unwrap();
    let identity = ConsensusIdentity::new(
        "joint".into(),
        "fixed".into(),
        NamespaceName::new("tenant").unwrap(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: leases::address(&raft[i]),
        }),
    )
    .unwrap();
    let ca = Authority::new();
    let attempt = async |raft_id, forward_id, protocol: &[u8], endpoints, options, limits| {
        PreparedOrdinaryVoter::prepare(
            1,
            ca.tls(&identity, raft_id),
            endpoints,
            ca.server(
                forward_id,
                voter(forward_id).server_dns,
                vec![protocol.to_vec()],
            ),
            ca.client(&ca, forward_id, false, vec![protocol.to_vec()]),
            options,
            limits,
        )
        .await?
        .bind::<ConsensusFjallStore>(clock(), true, || panic!("store factory ran"))
        .await
    };
    let options = DriverOptions::default();
    let limits = ApplicationLimits::default();
    let alpn = ORDINARY_FORWARD_ALPN;
    assert!(matches!(
        attempt(2, 1, alpn, addresses, options.clone(), limits).await,
        Err(Driver(DriverError::Transport(TransportError::Tls)))
    ));
    for (id, protocol) in [(2, alpn), (1, RAFT_ALPN)] {
        assert!(matches!(
            attempt(1, id, protocol, addresses, options.clone(), limits).await,
            Err(Forward(ForwardError::Tls))
        ));
    }
    let mut overlap = addresses;
    overlap[2] = identity.voters()[1].endpoint;
    assert!(matches!(
        attempt(1, 1, alpn, overlap, options.clone(), limits).await,
        Err(Forward(ForwardError::Placement))
    ));
    let invalid = DriverOptions {
        max_events: 0,
        ..options.clone()
    };
    assert!(matches!(
        attempt(1, 1, alpn, addresses, invalid, limits).await,
        Err(Driver(DriverError::Options))
    ));
    let mut invalid = options.clone();
    invalid.transport.per_peer_bytes = 0;
    assert!(matches!(
        attempt(1, 1, alpn, addresses, invalid, limits).await,
        Err(Driver(DriverError::Transport(TransportError::Limit(_))))
    ));
    let invalid = ApplicationLimits {
        max_originals: 0,
        ..limits
    };
    assert!(matches!(
        attempt(1, 1, alpn, addresses, options.clone(), invalid).await,
        Err(Driver(DriverError::Application(_)))
    ));
    assert!(matches!(
        attempt(1, 1, alpn, addresses, options.clone(), limits).await,
        Err(Forward(ForwardError::Io(e))) if e.kind() == std::io::ErrorKind::AddrInUse
    ));
    drop(forward_guard);
    assert!(matches!(
        attempt(1, 1, alpn, addresses, options, limits).await,
        Err(Driver(DriverError::Transport(TransportError::Io(e)))) if e.kind() == std::io::ErrorKind::AddrInUse
    ));
    // A failed second bind releases the first reservation.
    std::net::TcpListener::bind(addresses[0]).unwrap();
}

fn endpoints() -> [SocketAddr; 3] {
    let sockets: [_; 3] =
        std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    sockets.map(|s| s.local_addr().unwrap())
}

fn forwarding(
    ca: &Authority,
    identity: &ConsensusIdentity,
    addresses: [SocketAddr; 3],
    id: u64,
) -> ForwardPlacement {
    ForwardPlacement::new_tls(
        VoterPlacement::new(identity.clone(), [1, 2, 3].map(voter)).unwrap(),
        addresses,
        ca.server(
            id,
            voter(id).server_dns,
            vec![ORDINARY_FORWARD_ALPN.to_vec()],
        ),
        ca.client(ca, id, false, vec![ORDINARY_FORWARD_ALPN.to_vec()]),
    )
    .unwrap()
}

#[tokio::test]
async fn validate_local_forwarding_leaves_protocol_and_endpoints_before_bind() {
    let ca = Authority::new();
    let identity = identity();
    let addresses = endpoints();
    let make = |addresses, source, alpn: &[u8]| {
        ForwardPlacement::new_tls(
            VoterPlacement::new(identity.clone(), [1, 2, 3].map(voter)).unwrap(),
            addresses,
            ca.server(1, voter(1).server_dns, vec![alpn.to_vec()]),
            ca.client(&ca, source, false, vec![alpn.to_vec()]),
        )
    };
    let [a, b, c] = addresses;
    for invalid in [
        [a, a, c],
        [identity.voters()[2].endpoint, b, c],
        ["0.0.0.0:45000".parse().unwrap(), b, c],
        ["[::1]:0".parse().unwrap(), b, c],
    ] {
        assert!(matches!(
            make(invalid, 1, ORDINARY_FORWARD_ALPN),
            Err(ForwardError::Placement)
        ));
    }
    for (source, protocol) in [
        (2, ORDINARY_FORWARD_ALPN),
        (1, RAFT_ALPN),
        (1, MANAGED_FORWARD_ALPN),
    ] {
        assert!(matches!(
            make(addresses, source, protocol).unwrap().bind(1).await,
            Err(ForwardError::Tls)
        ));
    }
}

// Build the actual profile commitment independently. A wrong source test
// must get every other byte right, including the forwarding endpoints.
fn hello(
    identity: &ConsensusIdentity,
    addresses: [SocketAddr; 3],
    source: u64,
    target: u64,
) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"SWVOTER1");
    hash.update(identity.fingerprint());
    for (v, addr) in identity.voters().iter().zip(addresses) {
        let trust = voter(v.id);
        for field in [addr.to_string(), trust.server_dns, trust.principal] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
    }
    let mut bytes = b"SWVOTER1".to_vec();
    bytes.extend_from_slice(&hash.finalize());
    bytes.extend_from_slice(&source.to_be_bytes());
    bytes.extend_from_slice(&target.to_be_bytes());
    bytes
}

async fn refused_before_ready(
    ca: &Authority,
    identity: &ConsensusIdentity,
    addresses: [SocketAddr; 3],
) {
    let endpoint = addresses[0];
    let valid = hello(identity, addresses, 2, 1);
    let mut plain = TcpStream::connect(endpoint).await.unwrap();
    plain.write_all(&valid).await.unwrap();
    assert_ne!(plain.read_u8().await.ok(), Some(1));
    let server = voter(1);
    for (id, alpn) in [
        (4, ORDINARY_FORWARD_ALPN),
        (2, RAFT_ALPN),
        (2, MANAGED_FORWARD_ALPN),
    ] {
        let client = ca.client(ca, id, false, vec![alpn.to_vec()]);
        if let Ok(mut stream) = client
            .connect_before(
                TcpStream::connect(endpoint).await.unwrap(),
                &server.server_dns,
                &server.principal,
                deadline(),
            )
            .await
        {
            let _ = stream.write_all(&valid).await;
            let _ = stream.flush().await;
            assert_ne!(stream.read_u8().await.ok(), Some(1));
        }
    }
    let mut other = valid.clone();
    other[..8].copy_from_slice(b"SWLOCAL1");
    let mut mismatched = valid.clone();
    mismatched[8] ^= 1;
    for (frame, expected) in [
        (hello(identity, addresses, 3, 1), 2),
        (hello(identity, addresses, 2, 3), 2),
        (other, 2),
        (mismatched, 2),
        (valid, 1),
    ] {
        let mut stream = ca
            .client(ca, 2, false, vec![ORDINARY_FORWARD_ALPN.to_vec()])
            .connect_before(
                TcpStream::connect(endpoint).await.unwrap(),
                &server.server_dns,
                &server.principal,
                deadline(),
            )
            .await
            .unwrap();
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), expected);
    }
}

async fn unavailable(ca: &Authority, address: SocketAddr, router: &PrimaryRouter) {
    let request = |until| {
        router.propose(
            router.namespace(),
            EntityPath::new("refused").unwrap(),
            CommandKind::CreateQueue {
                config: Default::default(),
            },
            until,
        )
    };
    assert!(matches!(
        request(deadline()).await,
        Err(PrimaryError::Unavailable)
    ));
    let listener = TcpListener::bind(address).await.unwrap();
    let wrong = ca.server(2, voter(1).server_dns, vec![ORDINARY_FORWARD_ALPN.to_vec()]);
    let peer = async {
        let (socket, _) = listener.accept().await.unwrap();
        if let Ok(mut stream) = wrong.accept_before(socket, deadline()).await {
            assert!(stream.read_u8().await.is_err(), "hello sent to wrong voter");
        }
    };
    let (result, ()) = tokio::join!(request(deadline()), peer);
    assert!(matches!(result, Err(PrimaryError::Unavailable)));
    // A stalled server cannot renew the caller's deadline at TLS admission.
    let until = Instant::now() + Duration::from_millis(250);
    let result = timeout(Duration::from_secs(2), request(until))
        .await
        .unwrap();
    assert!(matches!(result, Err(PrimaryError::Unavailable)));
    assert!(Instant::now() >= until);
    assert_eq!(router.ingress().unwrap().free_slots, 4);
}

async fn settled(replicas: &[PrimaryReplica], ordinal: u64) {
    while replicas.iter().any(|replica| {
        let status = replica.status();
        status.originals != 0 || status.applied_ordinal < ordinal
    }) {
        sleep(Duration::from_millis(5)).await;
    }
    for replica in replicas {
        assert_eq!(replica.status().applied_ordinal, ordinal);
    }
}

async fn run_forward(mut owner: ForwardOwner, stop: oneshot::Receiver<()>) {
    tokio::select! {
        _ = stop => (),
        result = owner.serve() => panic!("forwarding stopped early: {result:?}"),
    }
    let report = owner.finish().await;
    assert_eq!(report.panicked, 0);
    assert_eq!(owner.finish().await, report);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_follower_mutations_quorum_reads_and_joined_leader_change() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::new();
    let identity = identity();
    let mut bound = Vec::new();
    for id in 1..=3 {
        bound.push(
            PrimaryOwner::bind_tls(
                identity.clone(),
                id,
                DriverOptions {
                    election_ticks: 300,
                    ..Default::default()
                },
                ApplicationLimits::default(),
                clock(),
                true,
                ca.tls(&identity, id),
                || ConsensusFjallStore::open(dir.path().join(format!("ordinary-{id}"))),
            )
            .await
            .unwrap(),
        );
    }
    let addresses = endpoints();
    let ns = identity.namespace();
    let queue = EntityPath::new("ordinary").unwrap();
    let mut previous = None;
    let mut ordinal = 0;
    let mut previous_term = 0;
    for leader in [0, 1] {
        let replicas: Vec<_> = bound.iter().map(|(_, replica)| replica.clone()).collect();
        let tasks: Vec<_> = bound
            .drain(..)
            .map(|(mut owner, _)| {
                tokio::spawn(async move {
                    let report = owner.run().await;
                    assert_eq!((report.panics, report.cancelled), (0, 0));
                    assert!(owner.error().is_none(), "{:?}", owner.error());
                    owner.into_closed().ok().unwrap()
                })
            })
            .collect();
        let mut forwarding_tasks = Vec::new();
        let result = std::panic::AssertUnwindSafe(timeout(WAIT, async {
            let id = leader as u64 + 1;
            let before = replicas[leader].driver_status().observed_last;
            replicas[leader].campaign().unwrap().wait().await.unwrap();
            loop {
                let status = replicas[leader].driver_status();
                if status.role == Role::Leader
                    && status.applied > before
                    && status.applied == status.observed_last
                    && replicas.iter().all(|r| r.driver_status().leader_id == id)
                {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
            assert!(matches!(
                ForwardOwner::bind(
                    ForwardPlacement::new(identity.clone(), addresses).unwrap(),
                    replicas[2].clone()
                )
                .await,
                Err(ForwardError::Placement)
            ));
            let mut trust = [1, 2, 3].map(voter);
            trust[0].server_dns = "changed.raft.internal".into();
            let mismatch = ForwardPlacement::new_tls(
                VoterPlacement::new(identity.clone(), trust).unwrap(),
                addresses,
                ca.server(3, voter(3).server_dns, vec![ORDINARY_FORWARD_ALPN.to_vec()]),
                ca.client(&ca, 3, false, vec![ORDINARY_FORWARD_ALPN.to_vec()]),
            )
            .unwrap();
            assert!(matches!(
                ForwardOwner::bind(mismatch, replicas[2].clone()).await,
                Err(ForwardError::Placement)
            ));
            let bind = |i: usize| {
                ForwardOwner::bind(
                    forwarding(&ca, &identity, addresses, i as u64 + 1),
                    replicas[i].clone(),
                )
            };
            let (ingress, router) = bind(2).await.unwrap();
            if let Some(old) = previous.take() {
                assert!(!router.owns_ingress(&old));
            }
            previous = router.ingress_token();
            assert!(router.owns_ingress(previous.as_ref().unwrap()));
            assert_eq!(router.ingress().unwrap().role, Role::Follower);
            if leader == 0 {
                unavailable(&ca, addresses[0], &router).await;
            }
            let (destination, _) = bind(leader).await.unwrap();
            #[cfg(feature = "consensus-driver-testkit")]
            let lose_reply = destination.mutation_reply_loss();
            #[cfg(feature = "consensus-driver-testkit")]
            let count = ingress.mutation_forward_count();
            for owner in [ingress, destination, bind(1 - leader).await.unwrap().0] {
                let (tx, rx) = oneshot::channel();
                forwarding_tasks.push((tx, tokio::spawn(run_forward(owner, rx))));
            }
            if leader == 0 {
                let last = replicas[0].driver_status().observed_last;
                refused_before_ready(&ca, &identity, addresses).await;
                assert_eq!(replicas[0].driver_status().observed_last, last);
                #[cfg(feature = "consensus-driver-testkit")]
                assert_eq!(count(), 0);
                settled(&replicas, 0).await;
            }
            let barrier = router.observe_barrier(deadline()).await.unwrap();
            assert_eq!(barrier.owner, id);
            assert!(barrier.term > previous_term);
            previous_term = barrier.term;
            settled(&replicas, ordinal).await;
            if leader == 0 {
                let created = router
                    .propose(
                        ns,
                        queue.clone(),
                        CommandKind::CreateQueue {
                            config: Default::default(),
                        },
                        deadline(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    created.outcome,
                    IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
                );
                ordinal = created.application_ordinal;
                settled(&replicas, ordinal).await;
            }
            let read = router
                .read(ns, ReadQuery::BindEntity(queue.clone()), deadline())
                .await
                .unwrap();
            assert!(read.applied_index >= read.read_index && read.read_index >= barrier.read_index);
            let ReadValue::Binding(binding) = read.value else {
                panic!("missing queue")
            };
            assert!(matches!(
                router
                    .propose_bound(
                        binding.clone(),
                        CommandKind::Receive {
                            mode: ReceiveMode::ReceiveAndDelete,
                            lock_duration_millis: None,
                            session: None,
                        },
                        deadline()
                    )
                    .await,
                Err(PrimaryError::UnstagedReceiveDelete)
            ));
            assert!(matches!(
                router
                    .read(ns, ReadQuery::NamespacePolicy, deadline())
                    .await,
                Err(PrimaryError::InvalidRead)
            ));
            settled(&replicas, ordinal).await;
            #[cfg(feature = "consensus-driver-testkit")]
            let before = count();
            #[cfg(feature = "consensus-driver-testkit")]
            if leader == 0 {
                lose_reply();
            }
            let sent = router
                .propose_bound(
                    binding,
                    CommandKind::Send {
                        message_id: format!("work-{id}"),
                        body: vec![1],
                        time_to_live_millis: None,
                        session_id: None,
                        scheduled_enqueue_at: None,
                        envelope: None,
                    },
                    deadline(),
                )
                .await;
            ordinal += 1;
            if cfg!(feature = "consensus-driver-testkit") && leader == 0 {
                assert!(matches!(sent, Err(PrimaryError::Unknown)));
            } else {
                assert_eq!(sent.unwrap().application_ordinal, ordinal);
            }
            #[cfg(feature = "consensus-driver-testkit")]
            assert_eq!(count() - before, 1);
            settled(&replicas, ordinal).await;
            let read = router
                .read(
                    ns,
                    ReadQuery::ReadySequences {
                        entity: queue.clone(),
                        limit: 4,
                    },
                    deadline(),
                )
                .await
                .unwrap();
            let ReadValue::ReadySequences(sequences) = read.value else {
                panic!("missing sequences")
            };
            assert_eq!(sequences.len(), leader + 1);
            assert_eq!(sequences[0].as_u64(), 1);
            // Keep an authenticated exchange waiting for its budget through drain.
            let peer = voter(id);
            let mut stalled = ca
                .client(&ca, 3, false, vec![ORDINARY_FORWARD_ALPN.to_vec()])
                .connect_before(
                    TcpStream::connect(addresses[leader]).await.unwrap(),
                    &peer.server_dns,
                    &peer.principal,
                    deadline(),
                )
                .await
                .unwrap();
            stalled
                .write_all(&hello(&identity, addresses, 3, id))
                .await
                .unwrap();
            stalled.flush().await.unwrap();
            assert_eq!(stalled.read_u8().await.unwrap(), 1);
            (router, stalled)
        }))
        .catch_unwind()
        .await;
        for (stop, task) in forwarding_tasks {
            let _ = stop.send(());
            timeout(Duration::from_secs(3), task)
                .await
                .unwrap()
                .unwrap();
        }
        for replica in replicas {
            replica.retire();
        }
        let mut closed = Vec::new();
        for task in tasks {
            closed.push(timeout(WAIT, task).await.unwrap().unwrap());
        }
        let (router, mut stalled) = match result {
            Ok(timed) => timed.unwrap(),
            Err(payload) => std::panic::resume_unwind(payload),
        };
        assert!(timeout(WAIT, stalled.read_u8()).await.unwrap().is_err());
        assert!(router.ingress().unwrap().retired);
        assert!(matches!(
            router.observe_barrier(deadline()).await,
            Err(PrimaryError::Unavailable)
        ));
        drop(router);
        if leader == 0 {
            for owner in closed {
                bound.push(owner.reopen().await.unwrap());
            }
        }
    }
}
