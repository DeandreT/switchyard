use std::error::Error;

use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, DurableProposal,
    DurableProposalError, EntityPath, IndexedApplyError, IndexedApplyOutcome, IndexedWriter,
    LockToken, NamespaceName, OverlayProperty, QueueConfig, ReceiveMode, SessionDelivery,
    SessionHold, SessionId, StateMachine, Timestamp,
};
use storage::StateStore;
use testkit::{DurableProvider, MemoryProvider, StoreProvider};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

fn guarded(hold: &SessionHold, operation: CommandKind) -> CommandKind {
    CommandKind::SessionDelivery(SessionDelivery::new(hold.clone(), operation).unwrap())
}

fn check_session_delivery<P: StoreProvider>(provider: P) -> Result {
    let raw = provider.open()?;
    let machine = StateMachine::new(raw.clone());
    let mut writer = IndexedWriter::open(raw.clone())?;
    let namespace = NamespaceName::new("tenant")?;
    let entity = EntityPath::new("orders")?;
    let id = SessionId::new("Cart")?;
    let command = |at, kind| {
        Command::new(
            namespace.clone(),
            entity.clone(),
            Timestamp::from_millis(at),
            kind,
        )
    };
    let mut next = 0;
    let mut apply = |writer: &mut IndexedWriter<P::Store>, proposal: &DurableProposal| {
        next += 1;
        writer.apply(next, proposal)
    };
    let ordinary = |at, kind| DurableProposal::unbound(command(at, kind));
    assert!(matches!(
        apply(
            &mut writer,
            &ordinary(
                1,
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        requires_session: true,
                        ..QueueConfig::default()
                    },
                }
            )
        )?,
        IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)
    ));
    let binding = machine.bind_entity(&namespace, &entity)?;
    let bound =
        |at, kind| DurableProposal::bound(BoundCommand::new(binding.clone(), command(at, kind)));
    let accept = |session_id| CommandKind::AcceptSession {
        session_id: Some(session_id),
        lock_duration_millis: Some(100),
    };
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(grant))) =
        apply(&mut writer, &ordinary(10, accept(id.clone())))?
    else {
        panic!("original grant");
    };
    let hold = grant.hold();
    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(foreign))) =
        apply(&mut writer, &ordinary(11, accept(SessionId::new("Other")?)))?
    else {
        panic!("foreign grant");
    };
    apply(
        &mut writer,
        &ordinary(
            12,
            CommandKind::Send {
                message_id: "payload".into(),
                body: b"payload".to_vec(),
                time_to_live_millis: None,
                session_id: Some(id.clone()),
                scheduled_enqueue_at: None,
                envelope: None,
            },
        ),
    )?;
    let IndexedApplyOutcome::Applied(CommandOutcome::Received(Some(delivery))) = apply(
        &mut writer,
        &ordinary(
            13,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: Some(1_000),
                session: Some(hold.clone()),
            },
        ),
    )?
    else {
        panic!("session delivery");
    };
    let sequence = delivery.sequence;
    let lock_token = delivery.lock.unwrap().token;
    let complete = CommandKind::Complete {
        sequence,
        lock_token,
    };
    let renew = CommandKind::RenewLock {
        sequence,
        lock_token,
        lock_duration_millis: Some(1_000),
    };
    let domain_image = |raw: &P::Store| -> Result<Vec<_>> {
        Ok(raw
            .snapshot()?
            .entries()
            .iter()
            .filter(|(key, _)| key.first() != Some(&0xF1))
            .cloned()
            .collect())
    };

    let before = domain_image(&raw)?;
    assert_eq!(
        apply(
            &mut writer,
            &bound(14, guarded(&foreign.hold(), complete.clone()))?
        )?,
        IndexedApplyOutcome::Refused(BrokerError::SessionLockNotHeld {
            session_id: foreign.session_id
        })
    );
    assert_eq!(domain_image(&raw)?, before);

    let patch = CommandKind::AbandonWithPatch {
        sequence,
        lock_token,
        patch: vec![OverlayProperty {
            name: "attempted".into(),
            value: vec![0x41], // AMQP true
        }],
    };
    let v4 = bound(15, patch.clone())?.encode()?;
    assert_eq!(&v4[..8], b"SWDP\0\0\0\x04");
    let guarded_patch = bound(15, guarded(&hold, patch.clone()))?;
    let patch_bytes = guarded_patch.encode()?;
    assert!(patch_bytes.ends_with(&v4));
    assert_eq!(DurableProposal::decode(&patch_bytes)?, guarded_patch);
    let mut trailing = patch_bytes;
    trailing.push(0);
    assert_eq!(
        DurableProposal::decode(&trailing),
        Err(DurableProposalError::Malformed)
    );

    // Renew only the session. The original hold has the same token and works
    // after the original deadline, using the current persisted grant deadline.
    assert!(matches!(
        apply(
            &mut writer,
            &ordinary(
                90,
                CommandKind::RenewSessionLock {
                    session: hold.clone(),
                    lock_duration_millis: Some(100),
                }
            )
        )?,
        IndexedApplyOutcome::Applied(CommandOutcome::SessionLockRenewed { .. })
    ));
    let proposal = bound(110, guarded(&hold, renew.clone()))?;
    let bytes = proposal.encode()?;
    assert_eq!(&bytes[..8], b"SWDP\0\0\0\x0d");
    let restored = DurableProposal::decode(&bytes)?;
    assert_eq!(restored, proposal);
    assert_eq!(restored.encode()?, bytes);
    assert_eq!(
        apply(&mut writer, &restored)?,
        IndexedApplyOutcome::Applied(CommandOutcome::LockRenewed {
            locked_until: Timestamp::from_millis(1_110),
            lock_duration_millis: 1_000,
        })
    );

    // A stale grant takes precedence over a bad message token, and deterministic
    // refusal checkpoints the exact original intent without domain effects.
    let before = domain_image(&raw)?;
    let expired = bound(
        190,
        guarded(
            &hold,
            CommandKind::Complete {
                sequence,
                lock_token: LockToken::new(u64::MAX),
            },
        ),
    )?;
    assert_eq!(
        apply(&mut writer, &expired)?,
        IndexedApplyOutcome::Refused(BrokerError::SessionLockExpired {
            session_id: id.clone(),
            locked_until: Timestamp::from_millis(190),
        })
    );
    assert_eq!(domain_image(&raw)?, before);
    let expired_index = writer.applied_index()?;
    drop(writer);
    drop(machine);
    drop(raw);
    let raw = provider.open()?;
    let mut writer = IndexedWriter::open(raw.clone())?;
    assert_eq!(domain_image(&raw)?, before);
    assert_eq!(
        writer.apply(expired_index, &expired)?,
        IndexedApplyOutcome::AlreadyApplied
    );
    assert_eq!(
        writer.apply(
            expired_index,
            &bound(190, guarded(&foreign.hold(), complete.clone()))?
        ),
        Err(IndexedApplyError::ConflictingProposal {
            index: expired_index
        })
    );

    let IndexedApplyOutcome::Applied(CommandOutcome::SessionAccepted(Some(replacement))) =
        apply(&mut writer, &ordinary(191, accept(id.clone())))?
    else {
        panic!("replacement grant");
    };
    assert_ne!(replacement.hold(), hold);
    let before = domain_image(&raw)?;
    for operation in [
        renew,
        complete.clone(),
        patch,
        CommandKind::Defer {
            sequence,
            lock_token,
            replacement_envelope: None,
        },
        CommandKind::DeadLetter {
            sequence,
            lock_token,
            reason: "reason".into(),
            description: String::new(),
            replacement_envelope: None,
        },
    ] {
        assert_eq!(
            apply(&mut writer, &bound(192, guarded(&hold, operation))?)?,
            IndexedApplyOutcome::Refused(BrokerError::SessionLockNotHeld {
                session_id: id.clone()
            })
        );
        assert_eq!(domain_image(&raw)?, before);
    }
    // Older trusted commands use their original bytes and lock-only contract.
    let legacy = bound(193, complete)?;
    assert_eq!(&legacy.encode()?[..8], b"SWDP\0\0\0\x01");
    assert_eq!(
        apply(&mut writer, &legacy)?,
        IndexedApplyOutcome::Applied(CommandOutcome::Completed)
    );
    for version in [11, 12] {
        let mut bytes = bytes.clone();
        bytes[4..8].copy_from_slice(&u32::to_be_bytes(version));
        assert_eq!(
            DurableProposal::decode(&bytes),
            Err(DurableProposalError::UnsupportedVersion(version))
        );
    }
    Ok(())
}

#[test]
fn memory_session_delivery_keeps_original_grant_and_durable_identity() -> Result {
    check_session_delivery(MemoryProvider::new())
}

#[test]
fn fjall_session_delivery_keeps_original_grant_and_durable_identity() -> Result {
    check_session_delivery(DurableProvider::temporary()?)
}
