use super::*;
use std::{cell::RefCell, rc::Rc};
use tokio::sync::Notify;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    RaftProbe,
    ReverseProbe,
    Cancel,
    StagedService,
    StagedRaft,
    Publishing,
}

#[tokio::test]
async fn second_service_withdraws_during_first_raft_exchange() {
    timeout(WAIT, exercise(Case::RaftProbe)).await.unwrap();
}

#[tokio::test]
async fn withdrawal_releases_the_other_reverse_exchange() {
    timeout(WAIT, exercise(Case::ReverseProbe)).await.unwrap();
}

#[tokio::test]
async fn caller_cancellation_releases_reverse_exchange() {
    timeout(WAIT, exercise(Case::Cancel)).await.unwrap();
}

#[tokio::test]
async fn staged_writer_requires_live_service() {
    timeout(WAIT, exercise(Case::StagedService)).await.unwrap();
}

#[tokio::test]
async fn staged_writer_requires_live_raft_owner() {
    timeout(WAIT, exercise(Case::StagedRaft)).await.unwrap();
}

#[tokio::test]
async fn withdrawal_after_admission_does_not_interrupt_publication() {
    timeout(WAIT, exercise(Case::Publishing)).await.unwrap();
}

fn clock() -> PrimaryClock {
    PrimaryClock::new(|| Timestamp::UNIX_EPOCH, 0)
}

async fn refused(attempt: impl Future<Output = Result<forward::Owner, DriverError>>) {
    assert!(matches!(
        timeout(Duration::from_secs(1), attempt).await,
        Ok(Err(DriverError::Transport(TransportError::Retired)))
    ));
}

// The caller then restarts this same pair and verifies routed reads against
// the retained history, including the returning voter's missing settlement.
pub(super) async fn before_routed_rejoin(
    [mut a, mut b]: [forward::Owner; 2],
    input: Input<'_>,
    clock: PrimaryClock,
    server: &PreparedWorkloadTls,
) {
    let path = input.voter.store.path;
    let before = image(path);
    let (seen, held) = oneshot::channel();
    let stop = async {
        let mut attempt = Box::pin(REJOIN_STAGE.scope(
            Box::new(|stage| panic!("rejoin reached {stage:?} before second ACK")),
            route::rejoin([&a.2, &b.2], input, clock),
        ));
        tokio::select! {
            _ = a.0.run() => panic!("first Raft peer stopped"),
            _ = b.0.run() => panic!("second Raft peer stopped"),
            _ = a.1.serve() => panic!("first service stopped"),
            _ = &mut attempt => panic!("admitted before second ACK"),
            result = held => result.unwrap(),
        }
        assert_eq!(a.1.finish().await.joined, 1);
        refused(attempt).await;
    };
    tokio::join!(stop, b.1.hold_probe(server, seen, deadline()));
    for control in [&a.2, &b.2] {
        assert_eq!((control.free(), control.borrowers()), (4, 0));
    }
    assert_eq!(image(path), before);
    drain([a, b]).await;
}

async fn exercise(case: Case) {
    let (f, mut raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let mut links = Links::new(&f, &raft);
    let addresses = f.identity.voters().each_ref().map(|v| v.endpoint);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let initial = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(input),
        array::from_fn(|_| clock()),
    )
    .await
    .unwrap();
    drain(initial).await;
    let plain = case == Case::RaftProbe;
    let pair = [0, 1].map(input);
    let placement = raft.placement.clone();
    let [mut a, mut b] = if plain {
        forward::restart(placement, f.entity.clone(), links.addresses, pair).await
    } else {
        route::restart(
            placement,
            f.entity.clone(),
            links.addresses,
            pair,
            [clock(), clock()],
        )
        .await
    }
    .unwrap();
    // Keep only a clone of the first sponsor's actual Raft listener for
    // the held exchange. The returning voter must bind both sockets itself.
    let [first, _, _] = raft.sockets.take().unwrap();
    links.keys.sockets = None;
    let first = plain.then_some(first);
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let before = image(&f.paths[2]);
    let stages = Rc::new(RefCell::new(Vec::new()));
    let service = Rc::new(RefCell::new(None::<forward::Service>));
    let observe = {
        let stages = stages.clone();
        let service = service.clone();
        let second = b.2.clone();
        move |stage| {
            stages.borrow_mut().push(stage);
            match (case, stage) {
                (Case::StagedService, ReopenStage::StagingWriters)
                | (Case::Publishing, ReopenStage::Publishing) => {
                    service.borrow_mut().as_mut().unwrap().withdraw();
                }
                (Case::StagedRaft, ReopenStage::StagingWriters) => second.retire(),
                _ => (),
            }
        }
    };
    let active = [&a.2, &b.2];
    let rejoin = async {
        if plain {
            forward::rejoin(active, input(2)).await
        } else {
            route::rejoin(active, input(2), clock()).await
        }
    };
    let attempt = REJOIN_STAGE.scope(Box::new(observe), rejoin);
    match case {
        Case::RaftProbe => {
            let listener = TcpListener::from_std(first.unwrap()).unwrap();
            let mut attempt = Box::pin(attempt);
            let hold = async {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut io = raft.server[0].accept_before(tcp, deadline()).await.unwrap();
                assert_eq!(io.alpn_protocol(), Some(RAFT_ALPN));
                let mut claim = [0; 80];
                io.read_exact(&mut claim).await.unwrap();
                assert_eq!(&claim[..4], b"SWPQ");
                io
            };
            let mut io = tokio::select! {
                _ = &mut attempt => panic!("admitted before first Raft ACK"),
                io = hold => io,
            };
            b.1.finish().await;
            refused(attempt).await;
            no_bytes(&mut io).await;
        }
        _ => {
            let reverse = matches!(case, Case::ReverseProbe | Case::Cancel);
            let peer = if reverse { &b.2 } else { &a.2 };
            let seen = Arc::new(Notify::new());
            let resume = Arc::new(Notify::new());
            let mut attempt = Box::pin(
                forward::REVERSE_ACK.scope((peer.id(), seen.clone(), resume.clone()), attempt),
            );
            tokio::select! {
                _ = a.0.run() => panic!("first Raft peer stopped"),
                _ = b.0.run() => panic!("second Raft peer stopped"),
                _ = a.1.serve() => panic!("first service stopped"),
                _ = b.1.serve() => panic!("second service stopped"),
                _ = &mut attempt => panic!("admitted before reverse ACK"),
                () = seen.notified() => (),
            }
            assert_eq!((peer.free(), peer.borrowers()), (3, 1));
            if case == Case::Cancel {
                drop(attempt);
            } else if reverse {
                a.1.finish().await;
                refused(attempt).await;
            } else {
                // The first service has finished its only inbound exchange.
                // Transfer it to the synchronous hook before resuming the ACK.
                assert_eq!(a.1.join_pending().await.joined, 1);
                service.replace(Some(a.1));
                resume.notify_one();
                let result = tokio::select! {
                    _ = b.1.serve() => panic!("second service stopped"),
                    result = attempt => result,
                };
                a.1 = service.take().unwrap();
                if case == Case::Publishing {
                    drain([result.unwrap()]).await;
                } else {
                    assert!(matches!(
                        result,
                        Err(DriverError::Transport(TransportError::Retired))
                    ));
                }
            }
        }
    }
    let expected: &[ReopenStage] = match case {
        Case::Publishing => &[
            ReopenStage::StagingWriters,
            ReopenStage::Publishing,
            ReopenStage::Recovering,
        ],
        Case::StagedService | Case::StagedRaft => &[ReopenStage::StagingWriters],
        _ => &[],
    };
    assert_eq!(stages.borrow().as_slice(), expected);
    for control in [&a.2, &b.2] {
        assert_eq!((control.free(), control.borrowers()), (4, 0));
    }
    drop(Links::rebind(addresses[2]));
    drop(Links::rebind(links.addresses[2]));
    if case != Case::Publishing {
        assert_eq!(image(&f.paths[2]), before);
    }
    drain([a, b]).await;
    links.released();
    drop(addresses.map(Links::rebind));
}
