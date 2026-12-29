use super::*;
use paired::Running;
use tokio::sync::Notify;

#[tokio::test]
async fn surviving_router_commits_during_protected_rejoin_and_reads_after_failover() {
    timeout(WAIT, rolling_rejoin()).await.unwrap();
}

// Wait for the new leader's committed no-op and matching leader observations.
async fn leader_after(controls: &[&Control], index: u64) -> usize {
    loop {
        if let Some(i) = controls.iter().position(|c| {
            c.driver_status().role == Role::Leader
                && c.status().applied_raft > index
                && controls
                    .iter()
                    .all(|p| p.driver_status().leader_id == c.id())
        }) {
            return i;
        }
        tokio::task::yield_now().await;
    }
}

async fn rolling_rejoin() {
    let (f, mut raft, keys) = setup();
    let ops = keys.each_ref().map(FixtureKeyOperations);
    let mut links = Links::new(&f, &raft);
    // Retain the port leases but make each owner bind its own listeners.
    raft.sockets = None;
    links.keys.sockets = None;
    let input = |i: usize| links.input(raft.input(&f, i, &ops[i]), i);
    let clock = || PrimaryClock::new(|| Timestamp::from_millis(100), 0);
    let owners = route::bootstrap(
        raft.placement.clone(),
        f.entity.clone(),
        links.addresses,
        [0, 1, 2].map(input),
        array::from_fn(|_| clock()),
    )
    .await
    .unwrap();
    let mut nodes = owners.map(Running::launch);
    let first = leader_after(&nodes.each_ref().map(|n| &n.control), 0).await;
    nodes.swap(first, 2);
    let [source, third, leader] = nodes;
    let a = &source.control;
    let b = third.control.clone();
    let old = leader.control.clone();
    let slot = f
        .identity
        .voters()
        .iter()
        .position(|v| v.id == b.id())
        .unwrap();
    let router = route::router([a, &b, &old]).unwrap();
    let ns = f.identity.namespace();
    let created = router
        .propose(
            ns,
            f.entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
            deadline(),
        )
        .await
        .unwrap();
    let ReadValue::Binding(binding) = router
        .read(ns, ReadQuery::BindEntity(f.entity.clone()), deadline())
        .await
        .unwrap()
        .value
    else {
        panic!("missing queue binding")
    };
    while b.status().applied_raft < created.raft_index {
        tokio::task::yield_now().await;
    }
    drop(third.finish().await);
    assert_eq!((b.borrowers(), b.free()), (0, 4));

    let seen = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let mut attempt = Box::pin(forward::REVERSE_ACK.scope(
        (a.id(), seen.clone(), resume.clone()),
        route::rejoin([&old, a], input(slot), clock()),
    ));
    let original = bound(&f, &binding, 100, text(false, None));
    let send = async {
        seen.notified().await;
        assert_eq!((a.borrowers(), a.free()), (1, 3));
        let forwarded = handoffs(a);
        let submitted = old.proof.submissions.load(Ordering::Acquire);
        let sent = router
            .propose_bound(binding, text(false, None), deadline())
            .await
            .unwrap();
        assert_eq!((a.borrowers(), a.free()), (1, 3));
        assert_eq!(handoffs(a), forwarded + 1);
        assert_eq!(old.proof.submissions.load(Ordering::Acquire), submitted + 1);
        assert_eq!(sent.raft_index, created.raft_index + 1);
        assert_eq!(sent.application_ordinal, created.application_ordinal + 1);
        assert_eq!(sent.term, created.term);
        assert_eq!(
            sent.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent {
                sequence: SequenceNumber::new(1)
            })
        );
        sent
    };
    let sent = tokio::select! {
        _ = &mut attempt => panic!("rejoin ended before reverse ACK"),
        sent = send => sent,
    };
    resume.notify_one();
    let owner = attempt.await.unwrap();
    assert_eq!((a.borrowers(), a.free()), (0, 4));
    let view = owner.0.0.hub.readonly();
    let returned = Running::launch(owner);
    let back = &returned.control;
    assert_eq!(back.id(), b.id());
    while back.status().applied_raft < sent.raft_index {
        tokio::task::yield_now().await;
    }
    assert_eq!(back.status().applied_ordinal, sent.application_ordinal);
    let key = crate::journal::entry_key(sent.application_ordinal);
    let row = view.get(&key).unwrap().unwrap();
    assert_eq!(
        crate::journal::decode_entry(&key, &row).unwrap().payload(),
        original.as_slice()
    );
    let machine = domain::StateMachine::new(view);
    assert_eq!(
        machine.ready_sequences(ns, &f.entity, 4).unwrap(),
        [SequenceNumber::new(1)]
    );
    drop(machine);
    assert!(matches!(
        b.check_peer(a.id(), deadline()).await,
        Err(TransportError::Retired)
    ));
    assert!(route::router([a, &b, &old]).is_err());

    assert_eq!(old.driver_status().role, Role::Leader);
    assert_eq!(old.driver_status().observed_last, sent.raft_index);
    drop(leader.finish().await);
    assert!(matches!(
        old.check_peer(a.id(), deadline()).await,
        Err(TransportError::Retired)
    ));
    let pair = [a, back];
    let next = pair[leader_after(&pair, sent.raft_index).await];
    // Either election outcome needs the returned voter. Exclude any read
    // satisfied at the old term's last index, even with the right message.
    let submitted = next.proof.submissions.load(Ordering::Acquire);
    verify(&router, &f, &[1], next.status().applied_raft).await;
    assert_eq!(
        next.proof.submissions.load(Ordering::Acquire),
        submitted + 1
    );
    for voter in pair {
        assert_eq!(voter.status().applied_ordinal, sent.application_ordinal);
    }
    let controls = [a.clone(), back.clone(), b, old];
    drop(returned.finish().await);
    drop(source.finish().await);
    for control in controls {
        assert_eq!((control.borrowers(), control.free()), (0, 4));
    }
    links.released();
    let _listeners = f
        .identity
        .voters()
        .each_ref()
        .map(|v| Links::rebind(v.endpoint));
}
