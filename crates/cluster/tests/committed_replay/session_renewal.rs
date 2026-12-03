use domain::{LockToken, MessageState, SequenceNumber, SessionDelivery, SessionHold, SessionId};

use super::*;

#[test]
fn session_owned_locks_replay_and_reopen_alongside_legacy_deliveries() -> TestResult {
    let mut fixture = Fixture::new(true)?;
    let entity = queue();
    let ordinary = EntityPath::new("ordinary")?;
    let session_id = SessionId::new("cart")?;
    let sequence = SequenceNumber::new;
    let time = Timestamp::from_millis;
    let original_hold = SessionHold::new(session_id.clone(), LockToken::new(1));
    let forged = SessionHold::new(session_id.clone(), LockToken::new(u64::MAX));
    let make = |at, kind| proposal(&entity, at, kind);
    let create_session_queue = make(
        1_000,
        CommandKind::CreateQueue {
            config: QueueConfig {
                requires_session: true,
                lock_duration_millis: 60_000,
                ..QueueConfig::default()
            },
        },
    );
    // Derive the real binding without applying anything to the replay target.
    let bindings = Fixture::new(false)?;
    bindings.seed(std::slice::from_ref(&create_session_queue));
    let bound_intent = |at, kind| bound(&bindings, make(at, kind));
    let accept = || CommandKind::AcceptSession {
        session_id: Some(session_id.clone()),
        lock_duration_millis: None,
    };
    let session_receive = |session| CommandKind::ReceiveUnderSessionLock {
        session,
        deferred_sequences: None,
    };
    let mut marker = bound_intent(1_000, CommandKind::ExpireSessionLocks).encode()?;
    let identity = b"\x01\x06tenant\x06orders\x06orders\x00\x01";
    let binding_end = 12 + identity.len();
    assert_eq!(&marker[12..binding_end], identity);
    marker[binding_end - 1] = 2;
    let marker = DurableProposal::decode(&marker)?;
    let domain::DurableProposalAuthority::Bound(stale_binding) = marker.authority() else {
        panic!("a canonical but stale bound original");
    };
    let stale_receive = DurableProposal::bound(BoundCommand::new(
        stale_binding.clone(),
        make(1_000, session_receive(original_hold.clone()))
            .command()
            .clone(),
    ))?;
    let complete = |number, token| CommandKind::Complete {
        sequence: sequence(number),
        lock_token: LockToken::new(token),
    };
    let guarded = |hold: &SessionHold, operation| {
        CommandKind::SessionDelivery(SessionDelivery::new(hold.clone(), operation).unwrap())
    };
    let mut originals = vec![
        create_session_queue,
        proposal(
            &ordinary,
            1_000,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        ),
        make(1_000, accept()),
    ];
    for id in ["legacy", "complete", "expire"] {
        originals.push(make(
            1_000,
            CommandKind::Send {
                message_id: id.into(),
                body: vec![1],
                time_to_live_millis: None,
                session_id: Some(session_id.clone()),
                scheduled_enqueue_at: None,
                envelope: None,
            },
        ));
    }
    originals.extend([
        bound_intent(
            1_000,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: Some(60_000),
                session: Some(original_hold.clone()),
            },
        ),
        bound_intent(1_000, session_receive(forged.clone())),
        stale_receive,
        bound_intent(1_000, session_receive(original_hold.clone())),
        bound_intent(1_000, session_receive(original_hold.clone())),
        bound_intent(
            1_000,
            guarded(
                &original_hold,
                CommandKind::Defer {
                    sequence: sequence(3),
                    lock_token: LockToken::new(4),
                    replacement_envelope: None,
                },
            ),
        ),
        bound_intent(
            1_000,
            CommandKind::ReceiveUnderSessionLock {
                session: original_hold.clone(),
                deferred_sequences: Some(vec![sequence(3)]),
            },
        ),
        proposal(&ordinary, 1_000, send(1_000).command().kind.clone()),
        proposal(
            &ordinary,
            1_000,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
        ),
        make(
            31_000,
            CommandKind::RenewSessionLock {
                session: original_hold.clone(),
                lock_duration_millis: None,
            },
        ),
    ]);
    let renewed = originals.len() as u64;
    originals.extend([
        bound_intent(66_000, guarded(&original_hold, complete(1, 2))),
        make(66_000, CommandKind::ExpireLocks),
        proposal(&ordinary, 66_000, CommandKind::ExpireLocks),
    ]);
    let swept = originals.len() as u64;
    originals.extend([
        bound_intent(66_000, complete(2, 3)),
        bound_intent(66_000, guarded(&forged, complete(2, 3))),
        bound_intent(66_000, guarded(&original_hold, complete(2, 3))),
    ]);
    let completed = originals.len() as u64;
    originals.extend([
        bound_intent(91_000, guarded(&original_hold, complete(3, 5))),
        make(91_000, CommandKind::ExpireLocks),
        make(91_000, CommandKind::ExpireSessionLocks),
        make(91_000, accept()),
    ]);
    let replacement = SessionHold::new(session_id.clone(), LockToken::new(6));
    originals.extend([
        bound_intent(91_000, session_receive(original_hold.clone())),
        bound_intent(91_000, session_receive(replacement.clone())),
        make(
            92_000,
            CommandKind::ReleaseSession {
                session: replacement.clone(),
            },
        ),
        make(92_000, accept()),
    ]);
    let released = originals.len() as u64;
    let latest = SessionHold::new(session_id, LockToken::new(8));
    originals.extend([
        bound_intent(92_000, guarded(&replacement, complete(1, 7))),
        bound_intent(92_000, guarded(&latest, complete(1, 7))),
        bound_intent(
            92_000,
            guarded(
                &replacement,
                CommandKind::Abandon {
                    sequence: sequence(1),
                    lock_token: LockToken::new(7),
                    replacement_envelope: None,
                },
            ),
        ),
        make(151_000, CommandKind::ExpireLocks),
    ]);
    let expired = originals.len() as u64;
    originals.extend([
        bound_intent(151_000, session_receive(latest.clone())),
        bound_intent(
            151_000,
            CommandKind::ReceiveUnderSessionLock {
                session: latest,
                deferred_sequences: Some(vec![sequence(3)]),
            },
        ),
    ]);
    let total = originals.len() as u64;
    let payloads = originals
        .iter()
        .map(DurableProposal::encode)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(payloads[6][7], 1);
    assert_eq!(payloads[9][7], 15);
    assert_eq!(payloads[renewed as usize][7], 13);
    for (bytes, command) in payloads.iter().zip(&originals) {
        assert_eq!(&DurableProposal::decode(bytes)?, command);
        assert_eq!(DurableProposal::decode(bytes)?.encode()?, *bytes);
    }
    fixture.log(&payloads, total);
    let frozen = fixture.snapshot();
    let mut replay = fixture.open()?;
    let message = |fixture: &Fixture, target, number| {
        StateMachine::new(fixture.store().clone()).message(&ns(), target, sequence(number))
    };
    assert_eq!(
        replay.replay_batch(renewed as usize)?,
        progress(renewed, total, renewed as usize)
    );
    assert_eq!(
        message(&fixture, &entity, 1)?.unwrap().state,
        MessageState::Locked {
            token: LockToken::new(2),
            locked_until: time(61_000),
            origin: domain::DeliveryOrigin::Ready,
        }
    );
    assert!(matches!(
        message(&fixture, &entity, 2)?.unwrap().state,
        MessageState::SessionLocked { check_at, .. } if check_at == time(61_000)
    ));
    drop(replay);
    fixture.reopen()?;
    let mut replay = fixture.open()?;
    assert_eq!(replay.replay_batch(3)?, progress(swept, total, 3));
    assert_eq!(
        message(&fixture, &entity, 1)?.unwrap().state,
        MessageState::Ready
    );
    assert_eq!(
        message(&fixture, &ordinary, 1)?.unwrap().state,
        MessageState::Ready
    );
    for (number, token, origin) in [
        (2, 3, domain::DeliveryOrigin::Ready),
        (3, 5, domain::DeliveryOrigin::Deferred),
    ] {
        assert_eq!(
            message(&fixture, &entity, number)?.unwrap().state,
            MessageState::SessionLocked {
                token: LockToken::new(token),
                check_at: time(91_000),
                origin,
                session_token: original_hold.token,
            }
        );
    }
    domain::snapshot_validation::validate_complete_state(&fixture.snapshot())?;
    drop(replay);
    fixture.reopen()?;
    let mut replay = fixture.open()?;
    let still_held = message(&fixture, &entity, 2)?;
    assert_eq!(replay.replay_batch(2)?, progress(swept + 2, total, 2));
    assert_eq!(message(&fixture, &entity, 2)?, still_held);
    assert_eq!(replay.replay_batch(1)?, progress(completed, total, 1));
    assert_eq!(message(&fixture, &entity, 2)?, None);

    assert_eq!(replay.replay_batch(1)?, progress(completed + 1, total, 1));
    assert!(matches!(
        message(&fixture, &entity, 3)?.unwrap().state,
        MessageState::SessionLocked { .. }
    ));
    assert_eq!(
        replay
            .replay_batch((released - completed - 1) as usize)?
            .applied_index,
        released
    );
    assert_eq!(
        message(&fixture, &entity, 3)?.unwrap().state,
        MessageState::Deferred
    );
    let retired_delivery = message(&fixture, &entity, 1)?;
    assert!(
        matches!(retired_delivery.as_ref().unwrap().state, MessageState::SessionLocked { token, session_token, .. }
        if token == LockToken::new(7) && session_token == replacement.token)
    );
    assert_eq!(replay.replay_batch(3)?, progress(expired - 1, total, 3));
    assert_eq!(message(&fixture, &entity, 1)?, retired_delivery);
    assert_eq!(replay.replay_batch(1)?, progress(expired, total, 1));
    assert_eq!(
        message(&fixture, &entity, 1)?.unwrap().state,
        MessageState::Ready
    );
    drop(replay);
    // Reach the exhaustion boundary without replaying 2^64 allocations.
    // Only this test's closed replay owner is absent during the raw seed.
    let counters_key = keys::queue_counters(&ns(), &entity);
    let mut counters: domain::QueueCounters =
        codec::decode(&fixture.store().get(&counters_key)?.unwrap())?;
    counters.next_lock_token = u64::MAX;
    fixture.raw(WriteBatch::default().put(counters_key, codec::encode(&counters)?));
    let before_exhaustion = fixture.snapshot();
    fixture.reopen()?;
    let mut replay = fixture.open()?;
    assert_eq!(replay.replay_batch(2)?, progress(total, total, 2));
    let without_checkpoint = |rows: &[(Key, Value)]| {
        rows.iter()
            .filter(|(key, _)| !key.starts_with(F1))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        without_checkpoint(&before_exhaustion),
        without_checkpoint(&fixture.snapshot())
    );
    frozen_f0(&fixture, &frozen);
    let complete_image = fixture.snapshot();
    drop(replay);
    fixture.reopen()?;
    assert_eq!(fixture.snapshot(), complete_image);
    caught_up(&mut fixture.open()?, &fixture, total, total);
    Ok(())
}
