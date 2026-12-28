use super::*;
use crate::consensus::driver::primary::{MANAGED_FORWARD_ALPN, ORDINARY_FORWARD_ALPN};
use replica::forward::{self, Control, Input};
use std::net::SocketAddr;

mod dispatch;
mod probes;

struct Links {
    _leases: [endpoints::Lease; 3],
    addresses: [SocketAddr; 3],
    keys: Keys,
    other_protocols: [PreparedForwardClientTls; 2],
}

impl Links {
    fn new(f: &Fixture, raft: &Keys) -> Self {
        let leases = endpoints::reserve();
        let addresses = leases.each_ref().map(endpoints::address);
        let sockets = raft
            .sockets
            .as_ref()
            .unwrap()
            .each_ref()
            .map(|s| s.try_clone().unwrap());
        let (keys, other_protocols) = Keys::with_protocol(
            f,
            sockets,
            forward::ALPN,
            [ORDINARY_FORWARD_ALPN, MANAGED_FORWARD_ALPN],
        );
        Self {
            _leases: leases,
            addresses,
            keys,
            other_protocols,
        }
    }

    fn input<'a>(&self, voter: VoterInput<'a>, i: usize) -> Input<'a> {
        Input {
            voter,
            server: self.keys.server[i].clone(),
            client: self.keys.client[i].clone(),
        }
    }

    fn released(&self) {
        // Match Tokio's reuse policy for closed connections in TIME_WAIT.
        let _listeners = self.addresses.map(Self::rebind);
    }

    fn rebind(address: SocketAddr) -> TcpListener {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        #[cfg(unix)]
        socket.set_reuseaddr(true).unwrap();
        socket.bind(address).unwrap();
        socket.listen(1).unwrap()
    }
}

async fn drain<const N: usize>(owners: [forward::Owner; N]) {
    for (mut peer, mut service, control) in owners {
        let report = service.finish().await;
        assert_eq!(report.panicked, 0);
        assert_eq!(report, service.finish().await);
        assert!(matches!(
            control.check_peer(10, Instant::now() + WAIT).await,
            Err(TransportError::Retired)
        ));
        control.retire();
        let report = peer.finish().await;
        assert_eq!((report.panics, report.cancelled), (0, 0));
        assert!(peer.error().is_none());
    }
}

#[tokio::test]
async fn local_pairs_must_negotiate_their_own_protocol() {
    use crate::transport::PreparedVoterTls;
    let (f, raft, _) = setup();
    let links = Links::new(&f, &raft);
    let pair = |keys: &Keys| (keys.server[1].clone(), keys.client[1].clone());
    let local = f.identity.voters()[1].id;
    PreparedVoterTls::prepare(&raft.placement, local, pair(&raft), pair(&links.keys))
        .await
        .unwrap();
    // Each pair is internally consistent, even when assigned to the wrong protocol.
    for wrong in [&raft, &links.keys] {
        assert!(matches!(
            PreparedVoterTls::prepare(&raft.placement, local, pair(wrong), pair(wrong)).await,
            Err(TransportError::Tls)
        ));
    }
}

#[tokio::test]
async fn real_listener_pairs_release_on_failure_cancellation_and_retirement() {
    let (f, mut raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let mut links = Links::new(&f, &raft);
    // Keep only the fixture's port leases. Startup must bind both TCP sockets.
    raft.sockets = None;
    links.keys.sockets = None;
    let addresses = f.identity.voters().each_ref().map(|v| v.endpoint);
    let inputs = || [2, 0, 1].map(|i| links.input(raft.input(&f, i, &ops[i]), i));
    let bootstrap = |inputs| {
        forward::bootstrap(
            raft.placement.clone(),
            f.entity.clone(),
            links.addresses,
            inputs,
        )
    };
    let released = || {
        let _raft = addresses.map(Links::rebind);
        links.released();
        for path in &f.paths {
            assert!(path.read_dir().unwrap().next().is_none());
        }
    };
    let held = |addr| {
        assert_eq!(
            std::net::TcpListener::bind(addr).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        )
    };
    let busy = Links::rebind(addresses[2]);
    let mut wrong = inputs();
    wrong[2].voter.id = 99;
    assert!(matches!(
        bootstrap(wrong).await,
        Err(DriverError::Transport(TransportError::Identity))
    ));
    let mut wrong = inputs();
    wrong[2].voter.client = raft.client[0].clone();
    assert!(matches!(
        bootstrap(wrong).await,
        Err(DriverError::Transport(TransportError::Tls))
    ));
    let mut wrong = inputs();
    wrong[2].server = raft.server[1].clone();
    wrong[2].client = raft.client[1].clone();
    assert!(matches!(
        bootstrap(wrong).await,
        Err(DriverError::Transport(TransportError::Tls))
    ));
    drop(busy);
    released();

    // Even the first root's metadata must wait for the final reservation.
    let missing = f.paths[2].join("missing");
    for addr in [links.addresses[2], addresses[1], links.addresses[1]] {
        let busy = Links::rebind(addr);
        let mut voters = inputs();
        voters[0].voter.store.path = &missing;
        assert!(matches!(bootstrap(voters).await,
            Err(DriverError::Transport(TransportError::Io(e))) if e.kind() == std::io::ErrorKind::AddrInUse));
        drop(busy);
        released();
    }
    let (pause, paused) = tokio::sync::oneshot::channel();
    let mut voters = inputs();
    voters[2].voter.pause_after_raft = Some(pause);
    let mut startup = Box::pin(bootstrap(voters));
    tokio::select! {
        _ = &mut startup => panic!("startup passed the reservation barrier"),
        result = paused => result.unwrap(),
    }
    for addr in addresses {
        held(addr);
    }
    held(links.addresses[2]);
    held(links.addresses[0]);
    drop(Links::rebind(links.addresses[1]));
    drop(startup);
    released();

    let owners = bootstrap(inputs()).await.unwrap();
    assert_eq!(owners.each_ref().map(|o| o.2.id()), [12, 10, 11]);
    for addr in addresses.into_iter().chain(links.addresses) {
        held(addr);
    }
    drain(owners).await;
    let before = f.paths.each_ref().map(|p| image(p));
    let busy = Links::rebind(links.addresses[1]);
    assert!(matches!(
        forward::restart(raft.placement.clone(), f.entity.clone(), links.addresses, inputs()).await,
        Err(DriverError::Transport(TransportError::Io(e))) if e.kind() == std::io::ErrorKind::AddrInUse
    ));
    drop(busy);
    assert_eq!(before, f.paths.each_ref().map(|p| image(p)));
    let _raft = addresses.map(Links::rebind);
    links.released();
}

#[tokio::test]
async fn validation_precedes_bind_and_all_listeners_precede_store_open() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let inputs = || [2, 0, 1].map(|i| links.input(raft.input(&f, i, &ops[i]), i));
    let bootstrap = |addresses, voters| {
        forward::bootstrap(raft.placement.clone(), f.entity.clone(), addresses, voters)
    };
    let [a, b, c] = links.addresses;
    for invalid in [
        [a, a, c],
        [a, b, f.identity.voters()[0].endpoint],
        [a, "192.0.2.1:3333".parse().unwrap(), c],
    ] {
        assert!(matches!(
            bootstrap(invalid, inputs()).await,
            Err(DriverError::Transport(TransportError::Identity))
        ));
    }
    // A bind attempted before checking the last key would report AddrInUse.
    let busy = std::net::TcpListener::bind(c).unwrap();
    let mut wrong = inputs();
    wrong[2].client = links.keys.client[0].clone();
    assert!(matches!(
        bootstrap(links.addresses, wrong).await,
        Err(DriverError::Transport(TransportError::Tls))
    ));
    let mut wrong = inputs();
    wrong[2].server = raft.server[1].clone();
    wrong[2].client = raft.client[1].clone();
    assert!(matches!(
        bootstrap(links.addresses, wrong).await,
        Err(DriverError::Transport(TransportError::Tls))
    ));
    drop(busy);
    let busy = std::net::TcpListener::bind(b).unwrap();
    assert!(matches!(bootstrap(links.addresses, inputs()).await,
        Err(DriverError::Transport(TransportError::Io(e))) if e.kind() == std::io::ErrorKind::AddrInUse));
    drop(busy);
    for path in &f.paths {
        assert!(path.read_dir().unwrap().next().is_none());
    }
    links.released();
    let owners = bootstrap(links.addresses, inputs()).await.unwrap();
    assert_eq!(owners.each_ref().map(|o| o.2.id()), [12, 10, 11]);
    drain(owners).await;
    links.released();

    // The last forwarding pair validates locally but has a different issuer.
    // Cross-voter admission must fail before rotating any retained writer.
    let before = f.paths.each_ref().map(|p| image(p));
    let foreign = Links::new(&f, &raft);
    let mut bad = inputs();
    bad[2] = foreign.input(raft.input(&f, 1, &ops[1]), 1);
    assert!(
        forward::restart(
            raft.placement.clone(),
            f.entity.clone(),
            links.addresses,
            bad
        )
        .await
        .is_err()
    );
    assert_eq!(before, f.paths.each_ref().map(|p| image(p)));
    links.released();
}

async fn no_bytes(io: &mut (impl tokio::io::AsyncRead + Unpin)) {
    match io.read(&mut [0]).await {
        Ok(0) => (),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ) => {}
        other => panic!("unexpected bytes after refusal: {other:?}"),
    }
}

// Only the raw plaintext probe can receive a TLS record. rustls may flush
// one fatal decode_error before closing. Never accept a prefix or trailing data.
async fn plaintext_rejected(io: &mut TcpStream) {
    let mut alert = [0; 7];
    match io.read(&mut alert[..1]).await {
        Ok(0) => return,
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return,
        Ok(1) => (),
        other => panic!("unexpected plaintext refusal: {other:?}"),
    }
    io.read_exact(&mut alert[1..]).await.unwrap();
    assert_eq!(alert, [21, 3, 3, 0, 2, 2, 50]);
    no_bytes(io).await;
}

async fn inbound(links: &Links, source: usize, record: [u8; 36], reply: Option<[u8; 36]>) {
    let server = links.keys.placement.voter(11).unwrap();
    let mut io = links.keys.client[source]
        .connect_before(
            TcpStream::connect(links.addresses[1]).await.unwrap(),
            &server.server_dns,
            &server.principal,
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
    io.write_all(&record).await.unwrap();
    io.flush().await.unwrap();
    if let Some(expected) = reply {
        let mut actual = [0; 36];
        io.read_exact(&mut actual).await.unwrap();
        assert_eq!(actual, expected);
    }
    no_bytes(&mut io).await;
}

async fn outbound(
    links: &Links,
    listener: &TcpListener,
    source: &Control,
    response: [u8; 36],
    compatible: bool,
) {
    let observe = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut io = links.keys.server[1]
            .accept_before(tcp, Instant::now() + WAIT)
            .await
            .unwrap();
        let mut hello = [0; 36];
        io.read_exact(&mut hello).await.unwrap();
        assert_eq!(hello, source.records(11)[0]);
        io.write_all(&response).await.unwrap();
        io.flush().await.unwrap();
        if compatible {
            let mut marker = [0; 9];
            io.read_exact(&mut marker).await.unwrap();
            assert_eq!(&marker, b"test-only");
        }
        no_bytes(&mut io).await;
    };
    let (result, ()) = tokio::join!(source.send_marker(11, Instant::now() + WAIT), observe);
    if compatible {
        result.unwrap();
    } else {
        assert!(matches!(result, Err(TransportError::ProtectedPeer)));
    }
    assert_eq!(source.free(), 4);
}

#[tokio::test]
async fn every_live_stream_requires_both_opened_claims_and_the_current_cohort() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let inputs = || [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i));
    let first = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        inputs(),
    )
    .await
    .unwrap();
    let old = first[0].2.clone();
    let old_hello = old.records(11)[0];
    let old_ready = first[1].2.records(10)[1];
    drain(first).await;
    links.released();
    let [a, mut b, c] = forward::restart(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        inputs(),
    )
    .await
    .unwrap();
    let source = &a.2;
    let target = &b.2;
    let [hello, _, probe, _] = source.records(11);
    let [_, ready, _, ack] = target.records(10);
    assert_ne!(hello, old_hello);
    assert_ne!(ready, old_ready);
    assert!(matches!(
        old.check_peer(11, Instant::now() + WAIT).await,
        Err(TransportError::Retired)
    ));
    let before = target.driver_status().observed_last;
    timeout(WAIT, async {
        tokio::select! {
            result = b.1.serve() => panic!("unexpected stop: {result:?}"),
            () = async {
                source.check_peer(11,Instant::now()+WAIT).await.unwrap();
                inbound(&links,0,hello,Some(ready)).await;
                inbound(&links,0,probe,Some(ack)).await;
                inbound(&links,0,old_hello,None).await;
                inbound(&links,2,hello,None).await;
                inbound(&links,0,source.records(12)[0],None).await;
                for [incompatible, _] in source.mismatches(11) {
                    inbound(&links,0,incompatible,None).await;
                }
                let mut plain = TcpStream::connect(links.addresses[1]).await.unwrap();
                plain.write_all(&hello).await.unwrap();
                plaintext_rejected(&mut plain).await;
            } => (),
        }
        let report = b.1.finish().await;
        assert_eq!((report.joined, report.refused, report.panicked), (11, 8, 0));
        assert_eq!(target.driver_status().observed_last, before);
        assert_eq!(target.status().applied_ordinal, 0);
        // A compatible endpoint can disappear and be replaced at the same
        // address. The original trust and matching server leaf still apply.
        let listener = TcpListener::bind(links.addresses[1]).await.unwrap();
        outbound(&links, &listener, source, ready, true).await;
        for refused in [old_ready, ack, hello, target.records(12)[1]] {
            outbound(&links, &listener, source, refused, false).await;
        }
        for [_, refused] in target.mismatches(10) {
            outbound(&links, &listener, source, refused, false).await;
        }
        outbound(&links, &listener, source, ready, true).await;
    })
    .await
    .unwrap();
    drain([a, b, c]).await;
    links.released();
}

#[tokio::test]
async fn protected_listener_rejects_ordinary_and_managed_alpn_with_the_same_leaf() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let [a, mut b, c] = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(|i| links.input(raft.input(&f, i, &ops[i]), i)),
    )
    .await
    .unwrap();
    let before = b.2.driver_status().observed_last;
    let server = links.keys.placement.voter(11).unwrap();
    timeout(WAIT, async {
        tokio::select! {
            result = b.1.serve() => panic!("unexpected stop: {result:?}"),
            () = async {
                a.2.check_peer(11, Instant::now() + WAIT).await.unwrap();
                for client in &links.other_protocols {
                    let tcp = TcpStream::connect(links.addresses[1]).await.unwrap();
                    assert!(matches!(
                        client.connect_before(tcp, &server.server_dns, &server.principal, Instant::now() + WAIT).await,
                        Err(auth::workload::WorkloadError::HandshakeFailed)
                    ));
                }
                a.2.check_peer(11, Instant::now() + WAIT).await.unwrap();
            } => (),
        }
        let report = b.1.finish().await;
        assert_eq!((report.joined, report.refused, report.panicked), (4, 2, 0));
    }).await.unwrap();
    assert_eq!(b.2.driver_status().observed_last, before);
    assert_eq!(b.2.status().applied_ordinal, 0);
    drain([a, b, c]).await;
    links.released();
}

#[tokio::test]
async fn cancelling_retained_startup_before_second_ack_releases_the_unactivated_voter() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let first = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    drain(first).await;
    let [mut a, mut b] = forward::restart(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1].map(input),
    )
    .await
    .unwrap();
    let before = image(&f.paths[2]);
    let (seen, cancel) = tokio::sync::oneshot::channel();
    let deadline = Instant::now() + DriverOptions::default().transport.io_timeout;
    tokio::time::timeout_at(deadline, async {
        // The first peer serves a real probe and completes its reverse check.
        // Drop only the pending rejoin, then observe EOF at the second peer.
        let attempt = async {
            tokio::select! {
                _ = a.0.run() => panic!("first Raft voter stopped"),
                _ = b.0.run() => panic!("second Raft voter stopped"),
                _ = a.1.serve() => panic!("first listener stopped"),
                _ = forward::rejoin([&a.2, &b.2], input(2)) => panic!("rejoin ended before cancellation"),
                result = cancel => result.unwrap(),
            }
        };
        tokio::join!(attempt, b.1.hold_probe(&links.keys.server[1], seen, deadline));
        let report = a.1.finish().await;
        assert_eq!((report.joined, report.refused, report.panicked), (1, 0, 0));
        assert_eq!((a.2.free(), b.2.free()), (4, 4));
        drop(Links::rebind(links.addresses[2]));
        drain([a, b]).await;
    }).await.unwrap();
    assert_eq!(image(&f.paths[2]), before);
    links.released();
}

#[tokio::test]
async fn retained_rejoin_inherits_only_the_admitted_pair_and_probes_both_directions() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let first = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    let old = first[0].2.clone();
    drain(first).await;
    let [mut a, mut b] = forward::restart(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1].map(input),
    )
    .await
    .unwrap();
    assert!(matches!(
        forward::rejoin([&old, &b.2], input(2)).await,
        Err(DriverError::Transport(TransportError::ProtectedPeer))
    ));
    let mut returning = timeout(WAIT, async {
        tokio::select! {
            _ = a.0.run() => panic!("first Raft voter stopped"),
            _ = b.0.run() => panic!("second Raft voter stopped"),
            _ = a.1.serve() => panic!("first listener stopped"),
            _ = b.1.serve() => panic!("second listener stopped"),
            result = forward::rejoin([&a.2,&b.2], input(2)) => result.unwrap(),
        }
    })
    .await
    .unwrap();
    let deadline = Instant::now() + WAIT;
    timeout(WAIT, async {
        tokio::select! {
            _ = returning.1.serve() => panic!("returning service stopped"),
            _ = a.1.serve() => panic!("active service stopped"),
            () = async {
                a.2.check_peer(12,deadline).await.unwrap();
                returning.2.check_peer(10,deadline).await.unwrap();
            } => (),
        }
    })
    .await
    .unwrap();
    drain([a, b, returning]).await;
    links.released();
}

#[tokio::test]
async fn refusal_deadline_and_cancellation_release_credits_and_join_stalled_tasks() {
    let (f, raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let links = Links::new(&f, &raft);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let [mut a, mut b, c] = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(input),
    )
    .await
    .unwrap();
    let source = &a.2;
    assert!(matches!(
        source.check_peer(10, Instant::now() + WAIT).await,
        Err(TransportError::Identity)
    ));
    assert!(matches!(
        source.check_peer(42, Instant::now() + WAIT).await,
        Err(TransportError::Identity)
    ));
    assert!(matches!(
        source.check_peer(11, Instant::now()).await,
        Err(TransportError::Deadline)
    ));
    b.1.finish().await;
    assert!(matches!(
        source.check_peer(11, Instant::now() + WAIT).await,
        Err(TransportError::Io(_))
    ));
    assert_eq!(source.free(), 4);
    let listener = TcpListener::bind(links.addresses[1]).await.unwrap();
    timeout(WAIT, async {
        let short = Instant::now() + Duration::from_millis(200);
        let (result, accepted) = tokio::join!(source.check_peer(11, short), listener.accept());
        assert!(matches!(result, Err(TransportError::Deadline)));
        drop(accepted.unwrap());
        assert_eq!(source.free(), 4);
        let mut pending = JoinSet::new();
        for _ in 0..4 {
            let control = source.clone();
            pending.spawn(async move { control.check_peer(11, Instant::now() + WAIT).await });
        }
        let mut sockets = Vec::new();
        for _ in 0..4 {
            sockets.push(listener.accept().await.unwrap().0);
        }
        assert_eq!(source.free(), 0);
        assert!(matches!(
            source.check_peer(11, Instant::now() + WAIT).await,
            Err(TransportError::Busy(_))
        ));
        // A live TLS connection waiting for its first record must also be
        // cancelled by finish, even after the serve future has been dropped.
        let server = links.keys.placement.voter(10).unwrap();
        let mut idle = tokio::select! {
            _ = a.1.serve() => panic!("unexpected stop"),
            stream = async {
                links.keys.client[1].connect_before(
                    TcpStream::connect(links.addresses[0]).await.unwrap(),
                    &server.server_dns,&server.principal,Instant::now()+WAIT,
                ).await.unwrap()
            } => stream,
        };
        let report = timeout(Duration::from_secs(2), a.1.finish()).await.unwrap();
        assert_eq!((report.joined, report.refused, report.panicked), (1, 1, 0));
        no_bytes(&mut idle).await;
        while let Some(result) = pending.join_next().await {
            assert!(matches!(result.unwrap(), Err(TransportError::Retired)));
        }
        assert_eq!(source.free(), 4);
        drop(sockets);
    })
    .await
    .unwrap();
    drop(listener);
    drain([a, b, c]).await;
    links.released();
}
