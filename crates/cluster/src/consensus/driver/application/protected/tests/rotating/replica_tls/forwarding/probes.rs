use super::*;
use crate::transport::protected_tls::{PROBES, Probe};

// Caller order [12, 10, 11], independent of placement order.
const ORDER: [(u64, u64); 6] = [(12, 10), (12, 11), (10, 12), (10, 11), (11, 12), (11, 10)];

async fn pause_last(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<Probe>,
    target: &[u8],
) -> (Probe, Option<[u8; 36]>) {
    let mut deadline = None;
    let mut other = None;
    for protocol in [RAFT_ALPN, forward::ALPN] {
        for (from, to) in ORDER {
            let probe = events.recv().await.unwrap();
            assert_eq!((probe.protocol, probe.from, probe.to), (protocol, from, to));
            assert_eq!(*deadline.get_or_insert(probe.deadline), probe.deadline);
            if (from, to) == (12, 10) {
                other = probe.forwarding_record;
            }
            if protocol == target && (from, to) == (11, 10) {
                return (probe, other);
            }
            probe.resume.send(()).unwrap();
        }
    }
    unreachable!()
}

#[derive(Clone, Copy)]
enum Fault {
    Missing,
    Wrong,
    Interrupted,
    Cancel,
}

#[tokio::test]
async fn coordinated_probes_release_both_listener_sets_before_replay() {
    let (f, mut raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let mut links = Links::new(&f, &raft);
    raft.sockets = None;
    links.keys.sockets = None;
    let addresses = f.identity.voters().each_ref().map(|v| v.endpoint);
    let inputs = || [2, 0, 1].map(|i| links.input(raft.input(&f, i, &ops[i]), i));
    let images = || f.paths.each_ref().map(|path| image(path));
    let owners = forward::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        inputs(),
    )
    .await
    .unwrap();
    drain(owners).await;
    let before = images();
    for (protocol, tls, address) in [
        (RAFT_ALPN, &raft, addresses[0]),
        (forward::ALPN, &links.keys, links.addresses[0]),
    ] {
        for fault in [
            Fault::Wrong,
            Fault::Interrupted,
            Fault::Cancel,
            Fault::Missing,
        ] {
            let mut evidence = ReopenEvidence::default();
            timeout(WAIT, async {
                let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
                let mut startup = Box::pin(PROBES.scope(
                    tx,
                    forward::observed_restart(
                        raft.placement.clone(),
                        f.entity.clone(),
                        links.addresses,
                        inputs(),
                        &mut evidence,
                    ),
                ));
                let (held, other) = tokio::select! {
                    _ = &mut startup => panic!("admission ended before the last directed exchange"),
                    last = pause_last(&mut events, protocol) => last,
                };
                if matches!(fault, Fault::Missing) {
                    assert!(matches!(
                        startup.await,
                        Err(DriverError::Transport(TransportError::Deadline))
                    ));
                } else {
                    let server = tls.placement.voter(10).unwrap();
                    let source = if matches!(fault, Fault::Wrong) { 2 } else { 1 };
                    let connect = async {
                        tls.client[source]
                            .connect_before(
                                TcpStream::connect(address).await.unwrap(),
                                &server.server_dns,
                                &server.principal,
                                held.deadline,
                            )
                            .await
                            .unwrap()
                    };
                    let mut io = tokio::select! {
                        _ = &mut startup => panic!("startup ended before the client handshake"),
                        io = connect => io,
                    };
                    match fault {
                        Fault::Cancel => {
                            drop(startup);
                            no_bytes(&mut io).await;
                        }
                        Fault::Interrupted => {
                            io.write_all(b"S").await.unwrap();
                            io.shutdown().await.unwrap();
                            assert!(matches!(
                                startup.await,
                                Err(DriverError::Transport(TransportError::Io(_)))
                            ));
                            no_bytes(&mut io).await;
                        }
                        Fault::Wrong => {
                            // Raft rejects the TLS identity immediately; forwarding
                            // reads the fixed-size probe before checking its source.
                            if protocol == forward::ALPN {
                                // Valid for 12 -> 10 in this very admission.
                                io.write_all(&other.unwrap()).await.unwrap();
                                io.flush().await.unwrap();
                                assert!(matches!(
                                    startup.await,
                                    Err(DriverError::Transport(TransportError::ProtectedPeer))
                                ));
                            } else {
                                assert!(matches!(
                                    startup.await,
                                    Err(DriverError::Transport(TransportError::Identity))
                                ));
                            }
                            no_bytes(&mut io).await;
                        }
                        Fault::Missing => unreachable!(),
                    }
                }
                assert!(held.resume.is_closed());
                assert!(events.recv().await.is_none());
            })
            .await
            .unwrap();
            assert_eq!((evidence.published, evidence.recovery_calls), (0, 0));
            let _raft = addresses.map(Links::rebind);
            links.released();
            assert_eq!(images(), before);
        }
    }

    // Resume the delayed final dial on each transport in the same restart.
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    let restart = PROBES.scope(
        tx,
        forward::restart(
            raft.placement.clone(),
            f.entity.clone(),
            links.addresses,
            inputs(),
        ),
    );
    let release = async {
        let (last, _) = pause_last(&mut events, forward::ALPN).await;
        last.resume.send(()).unwrap();
    };
    let (owners, ()) = timeout(WAIT, async { tokio::join!(restart, release) })
        .await
        .unwrap();
    let owners = owners.unwrap();
    assert_eq!(owners.each_ref().map(|o| o.2.id()), [12, 10, 11]);
    drain(owners).await;
    let _raft = addresses.map(Links::rebind);
    links.released();
}
