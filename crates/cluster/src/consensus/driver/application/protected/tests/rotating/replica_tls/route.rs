use super::*;
use crate::consensus::driver::primary::{
    MAX_READY_SEQUENCES, PrimaryClock, PrimaryError, PrimaryRouter, ReadQuery, ReadValue,
};
use domain::{BrokerError, DurableProposalError, LockToken, MessageContent, ReceiveMode};
use replica::primary::{self as route, Control};

fn clock(time: u64) -> PrimaryClock {
    PrimaryClock::new(move || Timestamp::from_millis(time), 0)
}

type Tasks = JoinSet<ProtectedRaftPeer>;

fn launch_one(tasks: &mut Tasks, (mut peer, control): route::Owner) -> Control {
    tasks.spawn(async move {
        let report = peer.run().await;
        assert_eq!((report.panics, report.cancelled), (0, 0));
        assert!(peer.error().is_none(), "{:?}", peer.error());
        peer
    });
    control
}

async fn stop(tasks: &mut Tasks, control: &Control) -> ProtectedRaftPeer {
    control.retire();
    let peer = tasks.join_next().await.unwrap().unwrap();
    assert_eq!(peer.0.local, control.id());
    peer
}

async fn catch_up(leader: &Control, voters: &[&Control], index: u64) {
    let cadence = DriverOptions::default().tick_interval.unwrap();
    while voters.iter().any(|v| v.status().applied_raft < index) {
        assert_eq!(leader.driver_status().role, Role::Leader);
        leader.tick().unwrap().wait().await.unwrap();
        tokio::time::sleep(cadence).await;
    }
}

fn ready(f: &Fixture) -> ReadQuery {
    ReadQuery::ReadySequences {
        entity: f.entity.clone(),
        limit: 2,
    }
}

async fn assert_ready(
    router: &PrimaryRouter,
    f: &Fixture,
    expected: &[SequenceNumber],
    index: u64,
) {
    let read = router
        .read(router.namespace(), ready(f), Instant::now() + WAIT)
        .await
        .unwrap();
    assert!(read.applied_index >= read.read_index && read.read_index >= index);
    assert_eq!(read.value, ReadValue::ReadySequences(expected.to_vec()));
}

async fn refusals(router: &PrimaryRouter, leader: &Control, f: &Fixture, binding: &EntityBinding) {
    let ns = router.namespace();
    let before = leader.driver_status();
    let app = leader.status();
    let other = EntityPath::new("foreign").unwrap();
    for query in [
        ReadQuery::BindEntity(other.clone()),
        ReadQuery::ReadySequences {
            entity: f.entity.dead_letter_queue().unwrap(),
            limit: 1,
        },
        ReadQuery::ReadySequences {
            entity: f.entity.clone(),
            limit: MAX_READY_SEQUENCES + 1,
        },
        ReadQuery::AdminEntity(f.entity.clone()),
        ReadQuery::LastAppliedTime,
    ] {
        assert_eq!(
            router
                .read(ns, query, Instant::now() + WAIT)
                .await
                .unwrap_err(),
            PrimaryError::InvalidRead
        );
    }
    router
        .assert_observe_rejected_at_ingress(Instant::now() + WAIT)
        .await;
    assert_eq!(
        router
            .read_maintenance(ns, ready(f), Instant::now() + WAIT)
            .await
            .unwrap_err(),
        PrimaryError::Unavailable
    );
    let invalid = PrimaryError::InvalidCommand(DurableProposalError::InvalidAuthority);
    assert_eq!(
        router
            .propose(
                ns,
                other,
                CommandKind::CreateQueue {
                    config: QueueConfig::default()
                },
                Instant::now() + WAIT
            )
            .await
            .unwrap_err(),
        invalid
    );
    assert_eq!(
        router
            .propose_bound(
                binding.clone(),
                CommandKind::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    session: None,
                    lock_duration_millis: None,
                },
                Instant::now() + WAIT
            )
            .await
            .unwrap_err(),
        invalid
    );
    leader.tick().unwrap().wait().await.unwrap();
    let after = leader.driver_status();
    assert_eq!(after.observed_last, before.observed_last);
    assert_eq!(after.observed_commit, before.observed_commit);
    assert!(!after.retired && after.failure.is_none());
    let after = leader.status();
    assert_eq!(after.applied_ordinal, app.applied_ordinal);
    assert_eq!(after.projected, app.projected);
    assert_eq!(after.projected_commit, app.projected_commit);
    assert!(!after.retired && !after.uncertain);
}

#[tokio::test]
async fn protected_route_survives_live_failover_and_requires_a_complete_restart_cohort() {
    let mut cohort = Vec::new();
    timeout(WAIT, exercise(&mut cohort))
        .await
        .unwrap_or_else(|_| {
            for voter in cohort {
                eprintln!(
                    "voter {}: {:?} {:?}",
                    voter.id(),
                    voter.driver_status(),
                    voter.status()
                );
            }
            panic!("protected route timed out");
        });
}

async fn exercise(cohort: &mut Vec<Control>) {
    let (f, tls, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let input = |i: usize| tls.input(&f, i, &ops[i]);
    let owners = route::bootstrap(
        tls.placement.clone(),
        f.entity.clone(),
        [0, 1, 2].map(input),
        [clock(100), clock(101), clock(101)],
    )
    .await
    .unwrap();
    let mut tasks = Tasks::new();
    let voters = owners.map(|owner| launch_one(&mut tasks, owner));
    cohort.extend_from_slice(&voters);
    let [first, a, b] = voters.each_ref();
    first.campaign().unwrap().wait().await.unwrap();
    eventually(|| first.driver_status().role == Role::Leader && first.status().applied_raft > 0)
        .await;
    let router = route::router([a, b, first]).unwrap();
    let ns = f.identity.namespace();
    let created = router
        .propose(
            ns,
            f.entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    let bind = || ReadQuery::BindEntity(f.entity.clone());
    let ReadValue::Binding(binding) = router
        .read(ns, bind(), Instant::now() + WAIT)
        .await
        .unwrap()
        .value
    else {
        panic!("expected a live queue binding");
    };
    refusals(&router, first, &f, &binding).await;
    let send = |content| CommandKind::SendContent { content };
    let v9 = send(MessageContent::AmqpTextIds(content::transfer(false, None)));
    let v21 = send(MessageContent::AmqpQueueGroupId(content::transfer(
        true, None,
    )));
    let submit = |kind| router.propose_bound(binding.clone(), kind, Instant::now() + WAIT);
    let one = submit(v9.clone()).await.unwrap();
    // Identical grouped content is an indexed session refusal under V9.
    // It must neither allocate a sequence nor become a V21 transfer.
    let grouped = send(MessageContent::AmqpTextIds(content::transfer(true, None)));
    let refused = submit(grouped.clone()).await.unwrap();
    assert_eq!(
        refused.outcome,
        IndexedApplyOutcome::Refused(BrokerError::SessionNotSupported)
    );
    assert_eq!(refused.raft_index, one.raft_index + 1);
    assert_eq!(refused.application_ordinal, one.application_ordinal + 1);
    assert_ready(&router, &f, &[SequenceNumber::new(1)], refused.raft_index).await;
    let two = submit(v21.clone()).await.unwrap();
    assert_eq!(two.raft_index, refused.raft_index + 1);
    assert_eq!(two.application_ordinal, refused.application_ordinal + 1);
    let [s1, s2] = [1, 2].map(SequenceNumber::new);
    for (result, sequence) in [(&one, s1), (&two, s2)] {
        assert_eq!(
            result.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence })
        );
    }
    assert_ready(&router, &f, &[s1, s2], two.raft_index).await;
    let locked = submit(CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: Some(60_000),
        session: None,
    })
    .await
    .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = locked.outcome
    else {
        panic!("expected a delivery");
    };
    assert_eq!(delivery.sequence, s1);
    let token = delivery.lock.unwrap().token;
    let complete = CommandKind::Complete {
        sequence: s1,
        lock_token: token,
    };
    let stale = CommandKind::Complete {
        sequence: s1,
        lock_token: LockToken::new(token.as_u64() + 1),
    };
    let mismatched = submit(stale.clone()).await.unwrap();
    assert_eq!(
        mismatched.outcome,
        IndexedApplyOutcome::Refused(BrokerError::LockTokenMismatch { sequence: s1 })
    );
    assert_eq!(mismatched.raft_index, locked.raft_index + 1);
    assert_eq!(
        mismatched.application_ordinal,
        locked.application_ordinal + 1
    );
    catch_up(first, &[a, b], mismatched.raft_index).await;
    drop(stop(&mut tasks, first).await);

    // Expire the old leader lease and let the surviving voters elect normally.
    let cadence = DriverOptions::default().tick_interval.unwrap();
    let (leader, follower) = loop {
        for voter in [a, b] {
            voter.tick().unwrap().wait().await.unwrap();
        }
        tokio::time::sleep(cadence).await;
        if let Some(pair) = [(a, b), (b, a)].into_iter().find(|(v, _)| {
            v.driver_status().role == Role::Leader
                && v.status().applied_raft > mismatched.raft_index
        }) {
            break pair;
        }
    };
    assert_ready(&router, &f, &[s2], mismatched.raft_index).await;
    let settled = submit(complete.clone()).await.unwrap();
    assert!(settled.term > locked.term);
    assert_eq!(
        settled.application_ordinal,
        mismatched.application_ordinal + 1
    );
    assert_eq!(
        settled.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    catch_up(leader, &[follower], settled.raft_index).await;
    drop(stop(&mut tasks, follower).await);
    let short = || Instant::now() + Duration::from_millis(150);
    assert_eq!(
        router.read(ns, ready(&f), short()).await.unwrap_err(),
        PrimaryError::Unavailable
    );
    assert_eq!(
        router
            .propose_bound(binding.clone(), v9.clone(), short())
            .await
            .unwrap_err(),
        PrimaryError::Unavailable
    );
    leader.tick().unwrap().wait().await.unwrap();
    assert_eq!(leader.driver_status().observed_last, settled.raft_index);
    drop(stop(&mut tasks, leader).await);

    let pair = route::restart(
        tls.placement.clone(),
        f.entity.clone(),
        [1, 2].map(input),
        [clock(102), clock(102)],
    )
    .await
    .unwrap();
    let [x, y] = pair.map(|owner| launch_one(&mut tasks, owner));
    *cohort = vec![x.clone(), y.clone()];
    assert!(matches!(
        route::router([&x, &y, first]),
        Err(PrimaryError::PlacementMismatch)
    ));
    assert!(matches!(
        route::router([&x, &y, &y]),
        Err(PrimaryError::PlacementMismatch)
    ));
    let returning = route::rejoin([&x, &y], input(0), clock(102)).await.unwrap();
    let z = launch_one(&mut tasks, returning);
    cohort.push(z.clone());
    let reopened = route::router([&z, &x, &y]).unwrap();
    x.campaign().unwrap().wait().await.unwrap();
    eventually(|| {
        x.driver_status().role == Role::Leader && x.status().applied_raft > settled.raft_index
    })
    .await;
    assert_ready(&reopened, &f, &[s2], settled.raft_index).await;
    assert_eq!(
        reopened
            .read(ns, bind(), Instant::now() + WAIT)
            .await
            .unwrap()
            .value,
        ReadValue::Binding(binding.clone())
    );
    catch_up(&x, &[&y, &z], settled.raft_index).await;
    for control in [&x, &y, &z] {
        let peer = stop(&mut tasks, control).await;
        let store = open_f2(&f, &peer);
        assert_eq!(
            control.status().applied_ordinal,
            settled.application_ordinal
        );
        for (result, time, kind) in [
            (&one, 100, &v9),
            (&refused, 100, &grouped),
            (&two, 100, &v21),
            (&mismatched, 100, &stale),
            (&settled, 101, &complete),
        ] {
            assert_original(
                &peer,
                &store,
                result,
                &bound(&f, &binding, time, kind.clone()),
                b"",
            );
        }
        assert_checkpoint(&peer, &bound(&f, &binding, 101, complete.clone()));
    }
}
