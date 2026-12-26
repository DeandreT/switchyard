use super::*;
use crate::consensus::driver::primary::{
    PrimaryClock, PrimaryError, PrimaryReplica, PrimaryRouter, ReadQuery,
};
use domain::{DurableProposalError, ReceiveMode, StateMachine};
use storage::MemoryStore;
use tokio::time::Instant;

const STAMP: u64 = 1234;

async fn catch_up(handles: &[ApplicationHandle; 3], index: u64) {
    timeout(WAIT, async {
        while handles
            .iter()
            .any(|h| h.status().applied_raft < index || h.driver_status().observed_commit < index)
        {
            handles[0].tick().unwrap().wait().await.unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

async fn refuse(
    router: &PrimaryRouter,
    handles: &[ApplicationHandle; 3],
    binding: &EntityBinding,
    kind: CommandKind,
) {
    let before = handles.each_ref().map(|h| (h.driver_status(), h.status()));
    assert_eq!(
        router
            .propose_bound(binding.clone(), kind, Instant::now() + WAIT)
            .await
            .unwrap_err(),
        PrimaryError::InvalidCommand(DurableProposalError::InvalidAuthority)
    );
    // Fence status publication after the owner replies to the router.
    for (handle, (driver, app)) in handles.iter().zip(before) {
        timeout(WAIT, handle.tick().unwrap().wait())
            .await
            .unwrap()
            .unwrap();
        let after = handle.driver_status();
        assert!(!after.retired && after.failure.is_none());
        assert_eq!(after.observed_last, driver.observed_last);
        assert_eq!(after.observed_commit, driver.observed_commit);
        let after = handle.status();
        assert!(!after.retired && !after.uncertain);
        assert_eq!(after.projected, app.projected);
        assert_eq!(after.projected_commit, app.projected_commit);
        assert_eq!(after.applied_ordinal, app.applied_ordinal);
    }
}

#[tokio::test]
async fn protected_primary_refuses_before_append_and_reopens_exact_settlement() {
    let fixture = Fixture::new();
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let create = CommandKind::CreateQueue {
        config: QueueConfig::default(),
    };
    // Canonical generation one, before the real voters have a live queue.
    let authority = StateMachine::new(MemoryStore::default());
    authority
        .apply(&fixture.command(STAMP, create.clone()))
        .unwrap();
    let binding = authority.bind_entity(namespace, entity).unwrap();
    let receive = CommandKind::Receive {
        mode: ReceiveMode::PeekLock,
        lock_duration_millis: Some(60_000),
        session: None,
    };

    let mut peers = fixture.open(true).await;
    for (peer, _) in &mut peers {
        peer.0
            .set_primary_clock(PrimaryClock::new(|| Timestamp::from_millis(STAMP), 0));
    }
    let (tasks, handles) = launch(peers);
    let router = PrimaryRouter::new(
        fixture.identity.clone(),
        handles.clone().map(PrimaryReplica::for_protected_test),
        fixture.identity.voters()[0].id,
    )
    .unwrap();
    elect(&handles[0]).await;
    catch_up(&handles, handles[0].status().applied_raft).await;
    // This test-only router has no ingress scope. The protected application
    // must still reject reads outside the profile before accessing the view.
    assert_eq!(
        router
            .read(namespace, ReadQuery::LastAppliedTime, Instant::now() + WAIT)
            .await
            .unwrap_err(),
        PrimaryError::InvalidRead
    );
    refuse(&router, &handles, &binding, receive.clone()).await;

    let created = router
        .propose(
            namespace,
            entity.clone(),
            create.clone(),
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
    assert_eq!(
        created.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    );
    let send = CommandKind::Send {
        message_id: MESSAGE_ID.into(),
        body: BODY.to_vec(),
        time_to_live_millis: None,
        session_id: None,
        scheduled_enqueue_at: None,
        envelope: None,
    };
    let sent = router
        .propose(
            namespace,
            entity.clone(),
            send.clone(),
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) = sent.outcome else {
        panic!("expected a committed send");
    };
    let received = router
        .propose_bound(binding.clone(), receive.clone(), Instant::now() + WAIT)
        .await
        .unwrap();
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = &received.outcome
    else {
        panic!("expected a locked delivery");
    };
    assert_eq!(delivery.sequence, sequence);
    assert_eq!(delivery.body, BODY);
    let lock = delivery.lock.unwrap();
    catch_up(&handles, received.raft_index).await;
    refuse(
        &router,
        &handles,
        &binding,
        CommandKind::RenewLock {
            sequence,
            lock_token: lock.token,
            lock_duration_millis: Some(60_000),
        },
    )
    .await;
    let complete = CommandKind::Complete {
        sequence,
        lock_token: lock.token,
    };
    let completed = router
        .propose_bound(binding.clone(), complete.clone(), Instant::now() + WAIT)
        .await
        .unwrap();
    assert_eq!(
        completed.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    assert_eq!(completed.raft_index, received.raft_index + 1);
    assert_eq!(completed.application_ordinal, 4);
    catch_up(&handles, completed.raft_index).await;
    drop(router);
    drop(finish(tasks, &handles).await);

    let originals = [
        (&created, fixture.proposal(STAMP, create)),
        (&sent, fixture.proposal(STAMP, send)),
        (&received, bound(&fixture, &binding, STAMP, receive)),
        (&completed, bound(&fixture, &binding, STAMP, complete)),
    ];
    let latest = DurableProposal::decode(&originals.last().unwrap().1).unwrap();
    for (mut peer, handle) in fixture.open(false).await {
        let hub = &peer.0.hub;
        let store = ConsensusStore::open(
            hub.f2(),
            fixture.identity.clone(),
            peer.0.local,
            options().retained,
        )
        .unwrap();
        for (result, original) in &originals {
            assert_original(&peer, &store, result, original, b"");
        }
        assert_eq!(store.last_index().unwrap(), completed.raft_index);
        assert_eq!(store.hard_state().unwrap().commit, completed.raft_index);
        assert_eq!(
            handle.status().applied_ordinal,
            completed.application_ordinal
        );
        let view = hub.readonly();
        IndexedWriter::open(view.clone())
            .unwrap()
            .verify_latest_applied(&latest)
            .unwrap();
        assert_eq!(
            view.get(&keys::lock(namespace, entity, lock.locked_until, sequence))
                .unwrap(),
            None
        );
        assert_eq!(
            StateMachine::new(view)
                .message(namespace, entity, sequence)
                .unwrap(),
            None
        );
        peer.finish().await;
    }
}
