//! The timer worker against a real state machine, on both backends.
//!
//! The state machine has no clock, so nothing expires until the worker proposes
//! it. These cases drive a hand-set clock through the same code the process
//! runs, which is the only way to tell that expiry actually happens rather than
//! merely being expressible.

use std::error::Error;

use domain::{
    CommandKind, CommandOutcome, Delivery, EntityPath, NamespaceName, QueueConfig, ReceiveMode,
    SequenceNumber, SessionId, StateMachine, TIMER_SCAN_LIMIT, Timestamp,
};
use server::{
    Broker, BrokerHandle, LocalProposer, ManualClock, SubmitError, SweepReport, TimerWorker,
};
use testkit::StoreProvider;

const LOCK_MILLIS: u64 = 30_000;
const DUPLICATE_HISTORY_MILLIS: u64 = 20_000;

struct Runtime<P: StoreProvider> {
    _provider: P,
    /// Held only to keep the owner thread alive; dropping it stops the broker.
    _broker: Broker,
    handle: BrokerHandle,
    clock: ManualClock,
    namespace: NamespaceName,
    entity: EntityPath,
}

impl<P: StoreProvider> Runtime<P> {
    fn new(provider: P, config: QueueConfig) -> Result<Self, Box<dyn Error>> {
        let clock = ManualClock::at(1_000);
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(provider.open()?),
            clock.clone(),
        ));
        let runtime = Self {
            handle: broker.handle(),
            _broker: broker,
            _provider: provider,
            clock,
            namespace: NamespaceName::new("tenant")?,
            entity: EntityPath::new("orders")?,
        };
        runtime.propose(CommandKind::CreateQueue { config })?;
        Ok(runtime)
    }

    fn propose(&self, kind: CommandKind) -> Result<CommandOutcome, SubmitError> {
        self.handle
            .submit_blocking(self.namespace.clone(), self.entity.clone(), kind)
    }

    fn send(&self, message_id: &str, time_to_live_millis: Option<u64>) -> Result<(), SubmitError> {
        self.propose(CommandKind::Send {
            message_id: message_id.to_owned(),
            body: message_id.as_bytes().to_vec(),
            time_to_live_millis,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        })?;
        Ok(())
    }

    fn receive(&self) -> Result<Option<Delivery>, SubmitError> {
        match self.propose(CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        })? {
            CommandOutcome::Received(delivery) => Ok(delivery),
            other => panic!("expected a receive outcome, got {other:?}"),
        }
    }

    fn sweep(&self) -> Result<SweepReport, SubmitError> {
        TimerWorker::new(&self.handle).sweep_once()
    }
}

fn queue_config() -> QueueConfig {
    QueueConfig {
        lock_duration_millis: LOCK_MILLIS,
        ..QueueConfig::default()
    }
}

#[test]
fn rescheduling_live_session_locks_does_not_hide_the_next_timer_page() -> Result<(), Box<dyn Error>>
{
    let runtime = Runtime::new(
        testkit::MemoryProvider::new(),
        QueueConfig {
            requires_session: true,
            ..queue_config()
        },
    )?;
    let session_id = SessionId::new("orders")?;
    let CommandOutcome::SessionAccepted(Some(grant)) =
        runtime.propose(CommandKind::AcceptSession {
            session_id: Some(session_id.clone()),
            lock_duration_millis: None,
        })?
    else {
        panic!("the named session is granted");
    };
    let session = grant.hold();
    let binding = runtime
        .handle
        .bind_entity_blocking(runtime.namespace.clone(), runtime.entity.clone())?;
    for i in 0..=TIMER_SCAN_LIMIT {
        runtime.propose(CommandKind::Send {
            message_id: format!("locked-{i}"),
            body: Vec::new(),
            time_to_live_millis: None,
            session_id: Some(session_id.clone()),
            scheduled_enqueue_at: None,
            envelope: None,
        })?;
        assert!(matches!(
            runtime.handle.submit_bound_blocking(
                binding.clone(),
                CommandKind::ReceiveUnderSessionLock {
                    session: session.clone(),
                    deferred_sequences: None,
                },
            )?,
            CommandOutcome::Received(Some(_))
        ));
    }
    runtime.clock.set(16_000);
    runtime.propose(CommandKind::RenewSessionLock {
        session,
        lock_duration_millis: None,
    })?;
    runtime.clock.set(31_000);
    let sweep = runtime.sweep()?;
    assert_eq!(sweep.lock_checks_rescheduled as usize, TIMER_SCAN_LIMIT + 1);
    assert_eq!(sweep.locks_returned_to_ready, 0);
    assert_eq!(sweep.sessions_released, 0);
    assert_eq!(sweep.commands_failed, 0);
    assert!(!sweep.work_remaining);
    assert!(runtime.sweep()?.is_idle());

    runtime.clock.set(46_000);
    let sweep = runtime.sweep()?;
    assert_eq!(sweep.locks_returned_to_ready as usize, TIMER_SCAN_LIMIT + 1);
    assert_eq!(sweep.sessions_released, 1);
    assert_eq!(sweep.commands_failed, 0);
    Ok(())
}

// ---- the suite -------------------------------------------------------------

fn a_sweep_returns_a_message_whose_lock_elapsed<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(provider, queue_config())?;
    runtime.send("first", None)?;
    let delivery = runtime.receive()?.expect("the queue holds one message");
    let locked_until = delivery
        .lock
        .expect("a peek-lock delivery is locked")
        .locked_until
        .as_millis();

    // Nothing is due yet, and without the worker nothing would ever be.
    assert!(runtime.sweep()?.is_idle());
    assert_eq!(runtime.receive()?, None);

    runtime.clock.set(locked_until);
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2, // the queue and its dead-letter shadow
            locks_returned_to_ready: 1,
            ..SweepReport::default()
        }
    );

    let redelivered = runtime.receive()?.expect("the message came back");
    assert_eq!(redelivered.sequence, delivery.sequence);
    assert_eq!(redelivered.delivery_count, 2);
    Ok(())
}

fn a_sweep_dead_letters_a_message_past_its_time_to_live<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(provider, queue_config())?;
    runtime.send("perishable", Some(100))?;

    runtime.clock.advance(99);
    assert!(runtime.sweep()?.is_idle());

    runtime.clock.advance(1);
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2, // the queue and its dead-letter shadow
            messages_dead_lettered: 1,
            ..SweepReport::default()
        }
    );
    assert_eq!(runtime.receive()?, None);
    Ok(())
}

fn a_sweep_releases_a_session_whose_lock_elapsed<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let session_id = SessionId::new("cart-1")?;
    let runtime = Runtime::new(
        provider,
        QueueConfig {
            requires_session: true,
            ..queue_config()
        },
    )?;
    runtime.propose(CommandKind::Send {
        message_id: String::from("first"),
        body: Vec::new(),
        time_to_live_millis: None,
        session_id: Some(session_id.clone()),
        scheduled_enqueue_at: None,
        envelope: None,
    })?;

    let CommandOutcome::SessionAccepted(Some(accepted)) =
        runtime.propose(CommandKind::AcceptSession {
            session_id: Some(session_id.clone()),
            lock_duration_millis: None,
        })?
    else {
        panic!("expected the session to be accepted");
    };

    assert!(runtime.sweep()?.is_idle());
    runtime.clock.set(accepted.lock.locked_until.as_millis());
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2, // the queue and its dead-letter shadow
            sessions_released: 1,
            ..SweepReport::default()
        }
    );

    // Released means another receiver can have it.
    let CommandOutcome::SessionAccepted(Some(next)) =
        runtime.propose(CommandKind::AcceptSession {
            session_id: Some(session_id),
            lock_duration_millis: None,
        })?
    else {
        panic!("expected the freed session to be accepted");
    };
    assert_ne!(next.lock.token, accepted.lock.token);
    Ok(())
}

fn one_sweep_drains_a_backlog_larger_than_a_single_command<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(provider, queue_config())?;
    let backlog = TIMER_SCAN_LIMIT + 1;
    for index in 0..backlog {
        runtime.send(&format!("message-{index}"), None)?;
    }
    for _ in 0..backlog {
        runtime.receive()?.expect("a message is ready to lock");
    }

    // One command sweeps at most TIMER_SCAN_LIMIT entries, so a sweep that
    // stopped there would leave one lock held. The worker proposes again.
    runtime.clock.advance(LOCK_MILLIS);
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2, // the queue and its dead-letter shadow
            locks_returned_to_ready: backlog as u32,
            ..SweepReport::default()
        }
    );
    assert!(runtime.receive()?.is_some());
    Ok(())
}

fn one_sweep_drains_duplicate_history_larger_than_a_single_command<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(
        provider,
        QueueConfig {
            requires_duplicate_detection: true,
            duplicate_detection_history_millis: DUPLICATE_HISTORY_MILLIS,
            ..queue_config()
        },
    )?;
    let backlog = TIMER_SCAN_LIMIT + 1;
    for index in 0..backlog {
        runtime.send(&format!("duplicate-history-{index}"), None)?;
    }

    // A state-machine command removes at most TIMER_SCAN_LIMIT generations.
    // The worker must re-propose so one sweep drains the complete backlog and
    // reports every removed generation.
    runtime.clock.advance(DUPLICATE_HISTORY_MILLIS);
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2, // the queue and its dead-letter shadow
            duplicate_history_removed: backlog as u32,
            ..SweepReport::default()
        }
    );

    assert!(matches!(
        runtime.propose(CommandKind::Send {
            message_id: String::from("duplicate-history-0"),
            body: Vec::new(),
            time_to_live_millis: None,
            session_id: None,
            scheduled_enqueue_at: None,
            envelope: None,
        })?,
        CommandOutcome::Sent { .. }
    ));
    Ok(())
}

fn a_sweep_never_moves_the_applied_clock_backward<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(provider, queue_config())?;
    runtime.send("first", None)?;
    let applied = runtime.handle.last_applied_blocking()?;

    // A host clock that steps back a little must not stall the timer: the
    // state machine refuses a command that precedes what it applied.
    runtime.clock.set(applied.as_millis() - 1);
    assert!(runtime.sweep().is_ok());
    assert_eq!(runtime.handle.last_applied_blocking()?, applied);
    Ok(())
}

fn a_sweep_activates_a_due_scheduled_message<P: StoreProvider>(
    provider: P,
) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new(provider, queue_config())?;
    let CommandOutcome::Sent { sequence } = runtime.propose(CommandKind::Send {
        message_id: String::from("scheduled"),
        body: b"scheduled".to_vec(),
        time_to_live_millis: Some(100),
        session_id: None,
        scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
        envelope: None,
    })?
    else {
        panic!("expected the scheduled placeholder sequence");
    };
    assert_eq!(sequence, SequenceNumber::new(1));
    assert_eq!(runtime.receive()?, None);

    runtime.clock.set(1_999);
    assert!(runtime.sweep()?.is_idle());
    runtime.clock.set(2_000);
    assert_eq!(
        runtime.sweep()?,
        SweepReport {
            queues_swept: 2,
            scheduled_activated: 1,
            ..SweepReport::default()
        }
    );

    let delivery = runtime
        .receive()?
        .expect("the timer made the message ready");
    assert_eq!(delivery.sequence, SequenceNumber::new(2));
    assert_eq!(delivery.message_id, "scheduled");
    assert_eq!(delivery.enqueued_at, Timestamp::from_millis(2_000));
    assert_eq!(
        delivery.scheduled_enqueue_at,
        Some(Timestamp::from_millis(2_000))
    );
    assert_eq!(delivery.expires_at, Some(Timestamp::from_millis(2_100)));
    Ok(())
}

// ---- instantiation ---------------------------------------------------------

macro_rules! for_each_backend {
    ($($case:ident,)+) => {
        mod memory {
            $(
                #[test]
                fn $case() -> Result<(), Box<dyn std::error::Error>> {
                    super::$case(::testkit::MemoryProvider::new())
                }
            )+
        }

        mod durable {
            $(
                #[test]
                fn $case() -> Result<(), Box<dyn std::error::Error>> {
                    super::$case(::testkit::DurableProvider::temporary()?)
                }
            )+
        }
    };
}

for_each_backend! {
    a_sweep_returns_a_message_whose_lock_elapsed,
    a_sweep_dead_letters_a_message_past_its_time_to_live,
    a_sweep_releases_a_session_whose_lock_elapsed,
    one_sweep_drains_a_backlog_larger_than_a_single_command,
    one_sweep_drains_duplicate_history_larger_than_a_single_command,
    a_sweep_never_moves_the_applied_clock_backward,
    a_sweep_activates_a_due_scheduled_message,
}
