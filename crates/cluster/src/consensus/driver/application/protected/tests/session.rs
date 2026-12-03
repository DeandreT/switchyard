use super::*;
use domain::{BoundCommand, BrokerError, EntityBinding, StateMachine};
use storage::MemoryStore;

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

#[tokio::test]
async fn named_session_hold_survives_protected_reopen_and_requires_original_token() {
    let fixture = Fixture::new();
    let namespace = fixture.identity.namespace();
    let entity = &fixture.entity;
    let open = |fresh| {
        fixture.group(
            fresh,
            array::from_fn(|_| fixture.index.clone()),
            fixture.keys.clone(),
        )
    };
    let session = SessionId::new(SESSION).unwrap();
    let accept = |session_id| CommandKind::AcceptSession {
        session_id,
        lock_duration_millis: Some(60_000),
    };
    let create = fixture.create();
    let command = DurableProposal::decode(&create).unwrap();
    // Capture the same generation on a separate logical fixture, so we can
    // present it to the leader both before and after it actually exists there.
    let authority = StateMachine::new(MemoryStore::default());
    authority.apply(command.command()).unwrap();
    let binding = authority.bind_entity(namespace, entity).unwrap();
    let acquire = bound(&fixture, &binding, 2, accept(Some(session.clone())));

    let (tasks, handles) = launch(open(true).await.unwrap());
    let leader = &handles[0];
    elect(leader).await;
    refuse_before_persist(leader, acquire.clone()).await;
    replicate(&handles, &create, b"").await;

    let unbound = fixture.proposal(2, accept(Some(session.clone())));
    refuse_before_persist(leader, unbound).await;
    refuse_before_persist(leader, bound(&fixture, &binding, 2, accept(None))).await;

    authority
        .apply_bound(&BoundCommand::new(
            binding.clone(),
            fixture.command(2, CommandKind::BeginEntityRetirement),
        ))
        .unwrap();
    let continued = authority
        .apply(&fixture.command(
            3,
            CommandKind::ContinueEntityRetirement {
                generation: binding.generation(),
            },
        ))
        .unwrap();
    assert!(matches!(
        continued,
        CommandOutcome::EntityRetirementProgress { complete: true, .. }
    ));
    authority
        .apply(&fixture.command(4, command.command().kind.clone()))
        .unwrap();
    let other_generation = authority.bind_entity(namespace, entity).unwrap();
    assert_eq!(other_generation.generation(), 2);
    refuse_before_persist(
        leader,
        bound(
            &fixture,
            &other_generation,
            2,
            accept(Some(session.clone())),
        ),
    )
    .await;

    let result = replicate(&handles, &acquire, b"named hold").await;
    assert_eq!(result.application_ordinal, 2);
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(accepted))) =
        result.outcome
    else {
        panic!("named session must be acquired");
    };
    assert_eq!(accepted.session_id, session);
    let lock_key = keys::session_lock(namespace, entity, accepted.lock.locked_until, &session);
    drop(finish(tasks, &handles).await);

    for i in 0..3 {
        let rows = fixture.sealed_rows(i, fixture.index.clone());
        for tag in [keys::session(namespace, entity, &session)[0], lock_key[0]] {
            let (key, _) = rows.iter().find(|(key, _)| key[0] == tag).unwrap();
            assert!(
                !key.windows(SESSION.len())
                    .any(|part| part == SESSION.as_bytes())
            );
        }
    }
    let reopened = open(false).await.unwrap();
    for (peer, _) in &reopened {
        let view = peer.0.hub.readonly();
        assert_eq!(view.get(&lock_key).unwrap().as_deref(), Some(&[][..]));
        let record = StateMachine::new(view)
            .session(namespace, entity, &session)
            .unwrap()
            .unwrap();
        assert_eq!(record.lock, Some(accepted.lock));
    }

    let (tasks, handles) = launch(reopened);
    elect(&handles[0]).await;
    let release = |time, hold| {
        bound(
            &fixture,
            &binding,
            time,
            CommandKind::ReleaseSession { session: hold },
        )
    };
    let released = replicate(&handles, &release(3, accepted.hold()), b"").await;
    assert_eq!(
        released.outcome,
        IndexedApplyOutcome::Applied(CommandOutcome::SessionReleased)
    );
    let reacquired = replicate(
        &handles,
        &bound(&fixture, &binding, 4, accept(Some(session.clone()))),
        b"",
    )
    .await;
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(current))) =
        reacquired.outcome
    else {
        panic!("the released session must be available again");
    };
    assert_ne!(current.lock.token, accepted.lock.token);
    let stale = replicate(&handles, &release(5, accepted.hold()), b"").await;
    assert_eq!(
        stale.outcome,
        IndexedApplyOutcome::Refused(BrokerError::SessionLockNotHeld {
            session_id: session.clone()
        })
    );
    drop(finish(tasks, &handles).await);

    for (mut peer, handle) in open(false).await.unwrap() {
        let view = peer.0.hub.readonly();
        assert_eq!(handle.status().applied_ordinal, stale.application_ordinal);
        assert_eq!(view.get(&lock_key).unwrap(), None);
        let record = StateMachine::new(view)
            .session(namespace, entity, &session)
            .unwrap()
            .unwrap();
        assert_eq!(record.lock, Some(current.lock));
        peer.finish().await;
    }
}

async fn refuse_before_persist(leader: &ApplicationHandle, proposal: Vec<u8>) {
    let before = leader.driver_status();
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
}
