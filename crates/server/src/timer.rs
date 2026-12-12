//! The worker that proposes scheduled activation and expiry commands.
//!
//! The state machine has no clock of its own, so nothing expires until something
//! asks it to. This is that something: on every tick it walks the queues and
//! topics, activates scheduled messages, sweeps their duplicate history, and
//! proposes queue lifecycle expiry commands. Without it, scheduled messages remain hidden, locks are
//! held forever, messages outlive their time to live, and duplicate history
//! grows forever.
//!
//! The sweep itself is deterministic given the clock, so a test drives it
//! directly and only the surrounding loop deals in real time.

use std::{
    sync::{Condvar, Mutex},
    time::Duration,
};

use cluster::consensus::driver::primary::PrimaryError;
use domain::{CommandKind, CommandOutcome, EntityPath, NamespaceName, TIMER_SCAN_LIMIT};
use tracing::{debug, warn};

use crate::observability::{
    TimerFamily as Family, TimerProblem,
    timers::{Cycle, Page},
};
use crate::{BrokerHandle, ProposeError, RequestControl, SubmitError};

/// Queues one sweep will visit. A store with more than this is swept in the
/// order its keys sort, and the worker's cursor resumes with the next page on
/// the following tick.
pub const MAX_QUEUES_PER_SWEEP: usize = 1_024;

/// Topics one sweep will visit. Topics have their own cursor so a large queue
/// catalog cannot delay scheduled publications and vice versa.
pub const MAX_TOPICS_PER_SWEEP: usize = 1_024;

/// Times one sweep will re-propose against a single index before moving on.
///
/// A sweep command processes at most [`TIMER_SCAN_LIMIT`] entries, so a backlog
/// needs several. Bounding the rounds keeps one entity's backlog from starving
/// every other entity on the tick.
pub const MAX_ROUNDS_PER_INDEX: usize = 8;

pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
struct CatalogSweepState {
    coverage: Cycle,
    after: Option<(NamespaceName, EntityPath)>,
    /// Once an entity saturates, keep sweeping without delay until one complete
    /// follow-up catalog cycle finishes without another saturation. This also
    /// covers a busy entity on a later page after the cursor wraps to page one.
    retry_until_clean_cycle: bool,
    saturated_this_cycle: bool,
}

impl CatalogSweepState {
    fn finish_page(
        &mut self,
        next: Option<(NamespaceName, EntityPath)>,
        page_saturated: bool,
    ) -> bool {
        if page_saturated {
            self.retry_until_clean_cycle = true;
            self.saturated_this_cycle = true;
        }
        self.after = next;
        if self.after.is_none() {
            if self.saturated_this_cycle {
                self.saturated_this_cycle = false;
            } else {
                self.retry_until_clean_cycle = false;
            }
        }
        self.retry_until_clean_cycle
    }
}

/// What one sweep did.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SweepReport {
    pub queues_swept: usize,
    pub topics_swept: usize,
    pub scheduled_activated: u32,
    /// Topic activations refused by capacity, rate or inbox limits. Retry on
    /// the next normal sweep rather than treating the same due row as work.
    pub topic_activations_deferred_for_capacity: u32,
    pub duplicate_history_removed: u32,
    pub locks_returned_to_ready: u32,
    /// Due lock checks moved to the current deadline of their session grant.
    pub lock_checks_rescheduled: u32,
    pub messages_dead_lettered: u32,
    /// Expired messages deleted under a disabled expiry policy.
    pub messages_deleted: u32,
    /// Due expiry entries of locked, deferred or scheduled messages removed
    /// while the message itself was kept.
    pub expiry_entries_retired: u32,
    pub sessions_released: u32,
    /// At least one bounded index round filled every attempt. The run loop
    /// immediately follows up instead of adding timer-interval latency.
    pub work_remaining: bool,
    /// Maintenance failures do not prevent unrelated entities or catalog
    /// families from being swept; they remain visible here and in warning logs.
    pub commands_failed: u32,
}

impl SweepReport {
    /// True when the sweep changed nothing, which is the steady state.
    pub fn is_idle(&self) -> bool {
        self.scheduled_activated == 0
            && self.topic_activations_deferred_for_capacity == 0
            && self.duplicate_history_removed == 0
            && self.locks_returned_to_ready == 0
            && self.lock_checks_rescheduled == 0
            && self.messages_dead_lettered == 0
            && self.messages_deleted == 0
            && self.expiry_entries_retired == 0
            && self.sessions_released == 0
            && !self.work_remaining
            && self.commands_failed == 0
    }
}

// Isolate only the OR-ed saturation bit. Counters, bounded rounds and the
// catalog's immediate-follow-up decision still belong to the original sweep.
fn track(
    page: &mut Page<'_>,
    family: Family,
    report: &mut SweepReport,
    run: impl FnOnce(&mut SweepReport) -> Result<(), SubmitError>,
) -> Result<(), SubmitError> {
    let previous = std::mem::take(&mut report.work_remaining);
    let before = *report;
    let result = run(report);
    if *report != before {
        page.progress(family);
    }
    if let Err(error) = &result {
        page.fail(family, error);
    } else if report.work_remaining {
        page.block(family, TimerProblem::Saturated);
    }
    report.work_remaining |= previous;
    result
}

pub struct TimerWorker<'a> {
    broker: &'a BrokerHandle,
    queue_catalog: Mutex<CatalogSweepState>,
    topic_catalog: Mutex<CatalogSweepState>,
    max_queues_per_sweep: usize,
    max_topics_per_sweep: usize,
    max_rounds_per_index: usize,
}

impl<'a> TimerWorker<'a> {
    pub fn new(broker: &'a BrokerHandle) -> Self {
        Self::with_bounds(
            broker,
            MAX_QUEUES_PER_SWEEP,
            MAX_TOPICS_PER_SWEEP,
            MAX_ROUNDS_PER_INDEX,
        )
    }

    /// Constructs a timer worker with explicit page and per-index round bounds,
    /// each clamped to `1..=MAX_*`.
    pub fn with_bounds(
        broker: &'a BrokerHandle,
        max_queues_per_sweep: usize,
        max_topics_per_sweep: usize,
        max_rounds_per_index: usize,
    ) -> Self {
        Self {
            broker,
            queue_catalog: Mutex::new(CatalogSweepState::default()),
            topic_catalog: Mutex::new(CatalogSweepState::default()),
            max_queues_per_sweep: max_queues_per_sweep.clamp(1, MAX_QUEUES_PER_SWEEP),
            max_topics_per_sweep: max_topics_per_sweep.clamp(1, MAX_TOPICS_PER_SWEEP),
            max_rounds_per_index: max_rounds_per_index.clamp(1, MAX_ROUNDS_PER_INDEX),
        }
    }

    /// Proposes one bounded page of topic activation followed by queue
    /// maintenance.
    ///
    /// Topic work runs first, so a busy or malformed queue cannot delay due
    /// publications. An entity-scoped failure is recorded and the sweep moves
    /// on; catalog failures are recorded after both families have had a chance
    /// to run, while a stopped broker is returned to the caller. Every command
    /// remains independently atomic.
    pub fn sweep_once(&self) -> Result<SweepReport, SubmitError> {
        self.sweep_until(&Shutdown::default())
    }

    fn sweep_until(&self, shutdown: &Shutdown) -> Result<SweepReport, SubmitError> {
        let mut report = SweepReport::default();
        let topic_result = self.sweep_topics(shutdown, &mut report);
        let queue_result = self.sweep_queues(shutdown, &mut report);
        let mut stopped = None;
        for (family, result) in [("topic", topic_result), ("queue", queue_result)] {
            if let Err(error) = result {
                if error == SubmitError::BrokerStopped {
                    if stopped.is_none() {
                        stopped = Some(error);
                    }
                } else {
                    report.commands_failed = report.commands_failed.saturating_add(1);
                    warn!(family, %error, "entity catalog scan failed; continuing timer");
                }
            }
        }
        match stopped {
            Some(error) => Err(error),
            None => Ok(report),
        }
    }

    fn submit_command(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        kind: CommandKind,
        shutdown: &Shutdown,
    ) -> Result<Option<CommandOutcome>, SubmitError> {
        let Some(guard) = shutdown.begin_control() else {
            return Ok(None);
        };
        let control = guard.control();
        match self.broker.submit_blocking_with_control(
            namespace.clone(),
            entity.clone(),
            kind,
            control.clone(),
        ) {
            Ok(outcome) => Ok(Some(outcome)),
            Err(SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)))
                if control.is_cancelled() =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    fn sweep_topics(
        &self,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        // Hold each cursor for its complete family sweep so concurrent callers
        // cannot fetch the same page and skip the page that follows it.
        let mut catalog = self
            .topic_catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let first = catalog.after.is_none();
        let mut page = Page::begin(
            self.broker.timer_view.as_deref(),
            &mut catalog.coverage,
            first,
            true,
        );
        let Some(guard) = shutdown.begin_control() else {
            return Ok(());
        };
        let control = guard.control();
        let mut topics = match self.broker.topics_after_blocking_with_control(
            catalog.after.as_ref(),
            self.max_topics_per_sweep + 1,
            control.clone(),
        ) {
            Ok(topics) => topics,
            Err(SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)))
                if control.is_cancelled() =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        drop(guard);
        let next_topic_cursor = if topics.len() > self.max_topics_per_sweep {
            topics.truncate(self.max_topics_per_sweep);
            topics.last().cloned()
        } else {
            None
        };
        let previous_work_remaining = std::mem::take(&mut report.work_remaining);
        let mut last_swept = None;
        let mut stopped_early = false;
        for (namespace, entity) in topics {
            if shutdown.is_signalled() {
                stopped_early = true;
                break;
            }
            report.topics_swept += 1;
            match track(&mut page, Family::TopicActivation, report, |r| {
                self.activate_scheduled_topic(&namespace, &entity, shutdown, r)
            }) {
                Ok(()) => {}
                Err(SubmitError::Propose(ProposeError::Broker(
                    domain::BrokerError::RetainedCapacityExceeded { .. }
                    | domain::BrokerError::NamespaceRateExceeded { .. }
                    | domain::BrokerError::NamespaceBacklogFull { .. },
                ))) => {
                    report.topic_activations_deferred_for_capacity = report
                        .topic_activations_deferred_for_capacity
                        .saturating_add(1);
                }
                Err(error) => {
                    record_entity_failure(report, &error)?;
                    warn!(%namespace, %entity, %error, "topic activation failed; continuing sweep");
                }
            }
            // Independent commands: corrupt due work must not pin history forever.
            if let Err(error) = track(&mut page, Family::TopicHistory, report, |r| {
                self.expire_duplicate_history(&namespace, &entity, shutdown, r)
            }) {
                record_entity_failure(report, &error)?;
                warn!(%namespace, %entity, %error, "topic history expiry failed; continuing sweep");
            }
            if shutdown.is_signalled() {
                stopped_early = true;
                break;
            }
            last_swept = Some((namespace, entity));
        }
        let page_saturated = report.work_remaining;
        let next_cursor = if stopped_early {
            last_swept.or_else(|| catalog.after.clone())
        } else {
            next_topic_cursor
        };
        if !stopped_early && !shutdown.is_signalled() {
            page.finish(&mut catalog.coverage, next_cursor.is_none());
        }
        report.work_remaining =
            previous_work_remaining || catalog.finish_page(next_cursor, page_saturated);
        Ok(())
    }

    fn sweep_queues(
        &self,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        let mut catalog = self
            .queue_catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let first = catalog.after.is_none();
        let mut page = Page::begin(
            self.broker.timer_view.as_deref(),
            &mut catalog.coverage,
            first,
            false,
        );
        let Some(guard) = shutdown.begin_control() else {
            return Ok(());
        };
        let control = guard.control();
        let mut queues = match self.broker.queues_after_blocking_with_control(
            catalog.after.as_ref(),
            self.max_queues_per_sweep + 1,
            control.clone(),
        ) {
            Ok(queues) => queues,
            Err(SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)))
                if control.is_cancelled() =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        drop(guard);
        let next_cursor = if queues.len() > self.max_queues_per_sweep {
            queues.truncate(self.max_queues_per_sweep);
            queues.last().cloned()
        } else {
            // This page reached the end. The next tick wraps to the first queue,
            // including any queue inserted before the old cursor meanwhile.
            None
        };
        let previous_work_remaining = std::mem::take(&mut report.work_remaining);
        let mut last_swept = None;
        let mut stopped_early = false;

        for (namespace, entity) in queues {
            if shutdown.is_signalled() {
                stopped_early = true;
                break;
            }
            report.queues_swept += 1;
            let result = self.sweep_queue(&namespace, &entity, shutdown, report, &mut page);
            if let Err(error) = result {
                record_entity_failure(report, &error)?;
                warn!(%namespace, %entity, %error, "queue maintenance failed; continuing sweep");
            }
            if shutdown.is_signalled() {
                stopped_early = true;
                break;
            }
            last_swept = Some((namespace, entity));
        }
        let page_saturated = report.work_remaining;
        let next_cursor = if stopped_early {
            last_swept.or_else(|| catalog.after.clone())
        } else {
            next_cursor
        };
        if !stopped_early && !shutdown.is_signalled() {
            page.finish(&mut catalog.coverage, next_cursor.is_none());
        }
        report.work_remaining =
            previous_work_remaining || catalog.finish_page(next_cursor, page_saturated);
        Ok(())
    }

    fn sweep_queue(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
        page: &mut Page<'_>,
    ) -> Result<(), SubmitError> {
        // Sends to a dead-letter queue are refused and dead-letter moves enter
        // ready. Do not spend an original on its permanently empty schedule.
        if !entity.is_dead_letter_queue()
            && let Err(error) = track(page, Family::QueueActivation, report, |r| {
                self.activate_scheduled(namespace, entity, shutdown, r)
            })
        {
            record_entity_failure(report, &error)?;
            warn!(%namespace, %entity, %error, "queue activation failed; continuing sweep");
        }
        if let Err(error) = track(page, Family::QueueHistory, report, |r| {
            self.expire_duplicate_history(namespace, entity, shutdown, r)
        }) {
            record_entity_failure(report, &error)?;
            warn!(%namespace, %entity, %error, "queue history expiry failed; continuing sweep");
        }
        if let Err(error) = track(page, Family::Locks, report, |r| {
            self.expire_locks(namespace, entity, shutdown, r)
        }) {
            record_entity_failure(report, &error)?;
            warn!(%namespace, %entity, %error, "queue lock expiry failed; continuing sweep");
        }
        if let Err(error) = track(page, Family::Messages, report, |r| {
            self.expire_messages(namespace, entity, shutdown, r)
        }) {
            record_entity_failure(report, &error)?;
            warn!(%namespace, %entity, %error, "queue message expiry failed; continuing sweep");
        }
        if let Err(error) = track(page, Family::Sessions, report, |r| {
            self.expire_session_locks(namespace, entity, shutdown, r)
        }) {
            record_entity_failure(report, &error)?;
            warn!(%namespace, %entity, %error, "queue session lock expiry failed; continuing sweep");
        }
        Ok(())
    }

    fn activate_scheduled(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) =
                self.submit_command(namespace, entity, CommandKind::ActivateScheduled, shutdown)?
            else {
                return Ok(());
            };
            let CommandOutcome::ScheduledActivated { activated, .. } = outcome else {
                return Err(unexpected(outcome));
            };
            report.scheduled_activated += activated;

            if (activated as usize) < TIMER_SCAN_LIMIT {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    fn activate_scheduled_topic(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        // Topic command size is fanout-aware. Retry a bounded number of full
        // commands, then ask the run loop for an immediate follow-up sweep.
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) =
                self.submit_command(namespace, entity, CommandKind::ActivateScheduled, shutdown)?
            else {
                return Ok(());
            };
            let CommandOutcome::ScheduledActivated { activated, .. } = outcome else {
                return Err(unexpected(outcome));
            };
            report.scheduled_activated += activated;
            if activated == 0 {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    fn expire_duplicate_history(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) = self.submit_command(
                namespace,
                entity,
                CommandKind::ExpireDuplicateHistory,
                shutdown,
            )?
            else {
                return Ok(());
            };
            let CommandOutcome::DuplicateHistoryExpired { removed } = outcome else {
                return Err(unexpected(outcome));
            };
            report.duplicate_history_removed += removed;

            if (removed as usize) < TIMER_SCAN_LIMIT {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    fn expire_locks(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) =
                self.submit_command(namespace, entity, CommandKind::ExpireLocks, shutdown)?
            else {
                return Ok(());
            };
            let (returned_to_ready, dead_lettered, deleted, rescheduled) = match outcome {
                CommandOutcome::LocksExpired {
                    returned_to_ready,
                    dead_lettered,
                    deleted,
                } => (returned_to_ready, dead_lettered, deleted, 0),
                CommandOutcome::LocksExpiredWithReschedules {
                    returned_to_ready,
                    dead_lettered,
                    deleted,
                    rescheduled,
                } => (returned_to_ready, dead_lettered, deleted, rescheduled),
                other => return Err(unexpected(other)),
            };
            report.locks_returned_to_ready += returned_to_ready;
            report.lock_checks_rescheduled += rescheduled;
            report.messages_dead_lettered += dead_lettered;
            report.messages_deleted += deleted;

            // Every handled lock counts toward a full page, however it ended.
            if ((returned_to_ready + dead_lettered + deleted + rescheduled) as usize)
                < TIMER_SCAN_LIMIT
            {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    fn expire_messages(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) =
                self.submit_command(namespace, entity, CommandKind::ExpireMessages, shutdown)?
            else {
                return Ok(());
            };
            let CommandOutcome::MessagesExpired {
                dead_lettered,
                deleted,
                index_entries_retired,
            } = outcome
            else {
                return Err(unexpected(outcome));
            };
            report.messages_dead_lettered += dead_lettered;
            report.messages_deleted += deleted;
            report.expiry_entries_retired += index_entries_retired;

            // Every handled due entry counts toward a full page, including
            // deletions and retired entries that wrote no dead-letter copy.
            if ((dead_lettered + deleted + index_entries_retired) as usize) < TIMER_SCAN_LIMIT {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    fn expire_session_locks(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        shutdown: &Shutdown,
        report: &mut SweepReport,
    ) -> Result<(), SubmitError> {
        for round in 0..self.max_rounds_per_index {
            let Some(outcome) =
                self.submit_command(namespace, entity, CommandKind::ExpireSessionLocks, shutdown)?
            else {
                return Ok(());
            };
            let CommandOutcome::SessionLocksExpired { released } = outcome else {
                return Err(unexpected(outcome));
            };
            report.sessions_released += released;

            if (released as usize) < TIMER_SCAN_LIMIT {
                return Ok(());
            }
            if round + 1 == self.max_rounds_per_index {
                report.work_remaining = true;
            }
        }
        Ok(())
    }

    /// Sweeps every `interval` until `shutdown` is signalled.
    ///
    /// A failed sweep is logged rather than fatal: a host clock that stepped
    /// backward recovers on its own once it catches up, and a storage error is
    /// the store's problem to report.
    pub fn run(&self, interval: Duration, shutdown: &Shutdown) {
        let mut delay = interval;
        while !shutdown.wait_for(delay) {
            delay = interval;
            match self.sweep_until(shutdown) {
                Ok(report) if report.is_idle() => {
                    debug!(
                        queues = report.queues_swept,
                        topics = report.topics_swept,
                        "sweep found nothing to expire"
                    );
                }
                Ok(report) => {
                    debug!(
                        queues = report.queues_swept,
                        topics = report.topics_swept,
                        scheduled_activated = report.scheduled_activated,
                        topic_activations_deferred_for_capacity =
                            report.topic_activations_deferred_for_capacity,
                        duplicate_history_removed = report.duplicate_history_removed,
                        locks_returned_to_ready = report.locks_returned_to_ready,
                        lock_checks_rescheduled = report.lock_checks_rescheduled,
                        messages_dead_lettered = report.messages_dead_lettered,
                        messages_deleted = report.messages_deleted,
                        expiry_entries_retired = report.expiry_entries_retired,
                        sessions_released = report.sessions_released,
                        commands_failed = report.commands_failed,
                        work_remaining = report.work_remaining,
                        "sweep applied timer work"
                    );
                    delay = next_sweep_delay(interval, &report);
                }
                Err(error) => warn!(%error, "sweep failed, retrying on the next tick"),
            }
        }
    }
}

fn next_sweep_delay(interval: Duration, report: &SweepReport) -> Duration {
    if report.work_remaining {
        Duration::ZERO
    } else {
        interval
    }
}

fn unexpected(outcome: CommandOutcome) -> SubmitError {
    SubmitError::Propose(ProposeError::UnexpectedOutcome {
        outcome: format!("{outcome:?}"),
    })
}

fn record_entity_failure(report: &mut SweepReport, error: &SubmitError) -> Result<(), SubmitError> {
    if error == &SubmitError::BrokerStopped {
        return Err(error.clone());
    }
    report.commands_failed = report.commands_failed.saturating_add(1);
    Ok(())
}

#[derive(Debug, Default)]
struct ShutdownState {
    signalled: bool,
    next_id: u64,
    active: Vec<(u64, RequestControl)>,
}

struct ShutdownControl<'a> {
    shutdown: &'a Shutdown,
    id: u64,
    control: RequestControl,
}

impl ShutdownControl<'_> {
    fn control(&self) -> RequestControl {
        self.control.clone()
    }
}

impl Drop for ShutdownControl<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.shutdown.state.lock() {
            state.active.retain(|(id, _)| *id != self.id);
        }
    }
}

/// A latch the timer loop waits on, so shutdown does not wait out a full tick.
#[derive(Debug, Default)]
pub struct Shutdown {
    state: Mutex<ShutdownState>,
    changed: Condvar,
}

impl Shutdown {
    pub fn signal(&self) {
        let active = if let Ok(mut state) = self.state.lock() {
            state.signalled = true;
            self.changed.notify_all();
            std::mem::take(&mut state.active)
        } else {
            Vec::new()
        };
        for (_, control) in active {
            control.cancel_before_admission();
        }
    }

    /// Observes the fence between synchronous broker calls. A call that
    /// already passed this check retains its original receipt through shutdown.
    pub fn is_signalled(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.signalled)
            .unwrap_or(true)
    }

    /// Captures a pre-admission [`RequestControl`] for one timer broker call
    /// unless shutdown has already been signalled.
    fn begin_control(&self) -> Option<ShutdownControl<'_>> {
        let mut state = self.state.lock().ok()?;
        if state.signalled {
            return None;
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        let control = RequestControl::new();
        state.active.push((id, control.clone()));
        Some(ShutdownControl {
            shutdown: self,
            id,
            control,
        })
    }

    /// Waits up to `timeout`, returning true if shutdown was signalled.
    ///
    /// The condition is checked before waiting and again on every wake, so a
    /// signal that arrives before the wait starts is not lost and a spurious
    /// wake does not cut the interval short.
    ///
    /// A poisoned lock reports shutdown: the thread that held it panicked, and
    /// continuing to sweep past that is worse than stopping.
    fn wait_for(&self, timeout: Duration) -> bool {
        let Ok(state) = self.state.lock() else {
            return true;
        };
        match self
            .changed
            .wait_timeout_while(state, timeout, |state| !state.signalled)
        {
            Ok((state, _)) => state.signalled,
            Err(_) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::Instant,
    };

    use domain::{
        QueueConfig, ReceiveMode, StateMachine, SubscriptionConfig, SubscriptionName, Timestamp,
        TopicConfig,
    };
    use storage::{Key, MemoryStore, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

    use super::*;
    use crate::{Broker, Clock, LocalProposer, ManualClock};

    /// Long enough that waiting it out is unmistakable in the elapsed time, so
    /// these cannot pass by timing out and reading a flag that turned true in
    /// the meantime.
    const NEVER: Duration = Duration::from_secs(30);
    const PROMPTLY: Duration = Duration::from_secs(5);

    /// Fails the second top-level entity-catalog scan. A topic-first timer sees
    /// its topic catalog and activates due work before this simulates the queue
    /// catalog becoming unavailable.
    #[derive(Clone, Debug, Default)]
    struct FailSecondCatalogStore {
        inner: MemoryStore,
        catalog_scans: Arc<AtomicUsize>,
    }

    impl StateStore for FailSecondCatalogStore {
        fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
            self.inner.get(key)
        }

        fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
            self.inner.apply(batch)
        }

        fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
            self.inner.snapshot()
        }

        fn scan_from(
            &self,
            prefix: &[u8],
            start: &[u8],
            limit: usize,
        ) -> Result<Vec<(Key, Value)>, StorageError> {
            if prefix.len() == 1 && self.catalog_scans.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err(StorageError::Backend {
                    operation: "scan the queue catalog",
                    detail: String::from("injected timer isolation failure"),
                });
            }
            self.inner.scan_from(prefix, start, limit)
        }
    }

    #[test]
    fn shutdown_wakes_a_waiting_sweep() {
        let shutdown = Arc::new(Shutdown::default());
        assert!(!shutdown.is_signalled());

        let waiter = Arc::clone(&shutdown);
        let started = Instant::now();
        let handle = thread::spawn(move || waiter.wait_for(NEVER));

        shutdown.signal();
        assert!(handle.join().expect("the waiter thread finishes"));
        assert!(shutdown.is_signalled());
        assert!(
            started.elapsed() < PROMPTLY,
            "the wait ran for {:?}, so the signal did not wake it",
            started.elapsed()
        );
    }

    #[test]
    fn a_signal_that_arrives_before_the_wait_is_not_lost() {
        // The waiter may not reach the condition variable until after shutdown
        // was requested. Waiting on the notification alone would miss it and
        // sleep out the whole interval.
        let shutdown = Shutdown::default();
        shutdown.signal();

        let started = Instant::now();
        assert!(shutdown.wait_for(NEVER));
        assert!(
            started.elapsed() < PROMPTLY,
            "the wait ran for {:?} despite shutdown already being signalled",
            started.elapsed()
        );
    }

    #[test]
    fn shutdown_finishes_the_current_timer_original_without_submitting_another()
    -> Result<(), SubmitError> {
        struct ClockAtStop {
            samples: Arc<AtomicUsize>,
            shutdown: Arc<Shutdown>,
        }

        impl Clock for ClockAtStop {
            fn now(&self) -> Timestamp {
                let sample = self.samples.fetch_add(1, Ordering::SeqCst);
                if sample == 2 {
                    // Runs after the timer's first command reached the
                    // existing broker owner, before that original applies.
                    self.shutdown.signal();
                    return Timestamp::from_millis(2_000);
                }
                Timestamp::from_millis(1_000)
            }
        }

        let shutdown = Arc::new(Shutdown::default());
        let samples = Arc::new(AtomicUsize::new(0));
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ClockAtStop {
                samples: samples.clone(),
                shutdown: shutdown.clone(),
            },
        ));
        let handle = broker.handle();
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        handle.submit_blocking(
            namespace.clone(),
            entity.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
        handle.submit_blocking(
            namespace,
            entity,
            CommandKind::Send {
                message_id: "scheduled-before-stop".into(),
                body: Vec::new(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                envelope: None,
            },
        )?;
        let report = TimerWorker::new(&handle).sweep_until(&shutdown)?;
        assert!(shutdown.is_signalled());
        assert_eq!(
            report.scheduled_activated, 1,
            "the started original must apply"
        );
        assert_eq!(report.commands_failed, 0);
        assert_eq!(samples.load(Ordering::SeqCst), 3, "no later timer original");
        Ok(())
    }

    #[test]
    fn a_sweep_of_an_empty_store_visits_nothing() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        let report = TimerWorker::new(&broker.handle()).sweep_once()?;

        assert_eq!(report, SweepReport::default());
        assert!(report.is_idle());
        Ok(())
    }

    #[test]
    fn duplicate_history_cleanup_makes_a_sweep_non_idle() {
        let report = SweepReport {
            duplicate_history_removed: 1,
            ..SweepReport::default()
        };

        assert!(!report.is_idle());
    }

    #[test]
    fn bounded_backlog_requests_an_immediate_follow_up() {
        let interval = Duration::from_secs(1);
        let report = SweepReport {
            work_remaining: true,
            ..SweepReport::default()
        };

        assert!(!report.is_idle());
        assert_eq!(next_sweep_delay(interval, &report), Duration::ZERO);
        assert_eq!(
            next_sweep_delay(interval, &SweepReport::default()),
            interval
        );
    }

    #[test]
    fn a_broker_stop_is_never_downgraded_to_an_entity_failure() {
        let mut report = SweepReport::default();

        assert_eq!(
            record_entity_failure(&mut report, &SubmitError::BrokerStopped),
            Err(SubmitError::BrokerStopped)
        );
        assert_eq!(report.commands_failed, 0);
    }

    #[test]
    fn a_queue_catalog_failure_does_not_block_due_topic_activation() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(FailSecondCatalogStore::default()),
            ManualClock::at(1_000),
        ));
        let namespace = NamespaceName::new("tenant").expect("a valid namespace");
        let topic = EntityPath::new("events").expect("a valid topic");
        broker.handle().submit_blocking(
            namespace.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )?;
        let subscription = match broker.handle().submit_blocking(
            namespace.clone(),
            topic.clone(),
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("all").expect("a valid subscription"),
                config: SubscriptionConfig::default(),
            },
        )? {
            CommandOutcome::SubscriptionCreated { entity } => entity,
            other => return Err(unexpected(other)),
        };
        broker.handle().submit_blocking(
            namespace.clone(),
            topic,
            CommandKind::Send {
                message_id: String::from("survives-queue-catalog-failure"),
                body: Vec::new(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: Some(Timestamp::from_millis(1_000)),
                envelope: None,
            },
        )?;

        let report = TimerWorker::new(&broker.handle()).sweep_once()?;
        assert_eq!(report.commands_failed, 1);
        assert_eq!(report.scheduled_activated, 1);
        let outcome = broker.handle().submit_blocking(
            namespace,
            subscription,
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )?;
        let CommandOutcome::Received(Some(delivery)) = outcome else {
            return Err(unexpected(outcome));
        };
        assert_eq!(delivery.message_id, "survives-queue-catalog-failure");
        Ok(())
    }

    #[test]
    fn a_sweep_visits_every_queue_in_every_namespace() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        for (namespace, entity) in [
            ("tenant-a", "orders"),
            ("tenant-a", "invoices"),
            ("tenant-b", "orders"),
        ] {
            broker.handle().submit_blocking(
                NamespaceName::new(namespace).expect("a valid namespace"),
                EntityPath::new(entity).expect("a valid entity path"),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )?;
        }

        // Each queue casts a dead-letter shadow, and the sweep visits both.
        assert_eq!(
            TimerWorker::new(&broker.handle())
                .sweep_once()?
                .queues_swept,
            6
        );
        Ok(())
    }

    #[test]
    fn dead_letter_sweep_skips_activation_and_still_expires_locks() -> Result<(), SubmitError> {
        struct CountingClock {
            clock: ManualClock,
            samples: Arc<AtomicUsize>,
        }

        impl Clock for CountingClock {
            fn now(&self) -> Timestamp {
                self.samples.fetch_add(1, Ordering::Relaxed);
                self.clock.now()
            }
        }

        let clock = ManualClock::at(1_000);
        let samples = Arc::new(AtomicUsize::new(0));
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            CountingClock {
                clock: clock.clone(),
                samples: samples.clone(),
            },
        ));
        let handle = broker.handle();
        let namespace = NamespaceName::new("tenant").unwrap();
        let queue = EntityPath::new("orders").unwrap();
        let dead_letter = queue.dead_letter_queue().unwrap();
        handle.submit_blocking(
            namespace.clone(),
            queue.clone(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
        send_expiring(&broker, &namespace, &queue, 1, 0)?;
        let worker = TimerWorker::new(&handle);
        assert_eq!(worker.sweep_once()?.messages_dead_lettered, 1);
        let outcome = handle.submit_blocking(
            namespace.clone(),
            dead_letter.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: Some(1_000),
                session: None,
            },
        )?;
        assert!(matches!(outcome, CommandOutcome::Received(Some(_))));

        clock.advance(1_000);
        let before = samples.load(Ordering::Relaxed);
        let mut report = SweepReport::default();
        let mut page = Page::begin(None, &mut Cycle::default(), true, false);
        worker.sweep_queue(
            &namespace,
            &dead_letter,
            &Shutdown::default(),
            &mut report,
            &mut page,
        )?;
        assert_eq!(report.locks_returned_to_ready, 1);
        assert_eq!(
            samples.load(Ordering::Relaxed) - before,
            4,
            "only history and expiry commands may acquire an original in the shadow"
        );
        Ok(())
    }

    #[test]
    fn a_sweep_discovers_topics_and_activates_due_publications() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(1_000),
        ));
        let namespace = NamespaceName::new("tenant").expect("a valid namespace");
        let topic = EntityPath::new("events").expect("a valid topic");
        assert_eq!(
            broker.handle().submit_blocking(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )?,
            CommandOutcome::TopicCreated
        );
        let subscription = match broker.handle().submit_blocking(
            namespace.clone(),
            topic.clone(),
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("all").expect("a valid subscription"),
                config: SubscriptionConfig::default(),
            },
        )? {
            CommandOutcome::SubscriptionCreated { entity } => entity,
            other => return Err(unexpected(other)),
        };
        assert!(matches!(
            broker.handle().submit_blocking(
                namespace.clone(),
                topic,
                CommandKind::Send {
                    message_id: String::from("scheduled-topic-message"),
                    body: b"scheduled".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(1_000)),
                    envelope: None,
                },
            )?,
            CommandOutcome::Published {
                subscriptions,
                ..
            } if subscriptions.is_empty()
        ));

        let report = TimerWorker::new(&broker.handle()).sweep_once()?;
        assert_eq!(report.topics_swept, 1);
        assert_eq!(report.scheduled_activated, 1);

        let outcome = broker.handle().submit_blocking(
            namespace,
            subscription,
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )?;
        let CommandOutcome::Received(Some(delivery)) = outcome else {
            return Err(unexpected(outcome));
        };
        assert_eq!(delivery.message_id, "scheduled-topic-message");
        Ok(())
    }

    #[test]
    fn a_sweep_rotates_to_queues_beyond_the_first_page() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(10_000),
        ));
        let namespace = NamespaceName::new("tenant").expect("a valid namespace");

        // CreateQueue also creates its dead-letter shadow. These 513 user queues
        // therefore produce 1,026 independently swept queue records: the final
        // pair sits strictly beyond MAX_QUEUES_PER_SWEEP.
        let mut target = None;
        for index in 0..=(MAX_QUEUES_PER_SWEEP / 2) {
            let entity = EntityPath::new(format!("queue-{index:04}"))
                .expect("a generated entity path is valid");
            broker.handle().submit_blocking(
                namespace.clone(),
                entity.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )?;
            target = Some(entity);
        }
        let target = target.expect("at least one queue was created");

        assert!(matches!(
            broker.handle().submit_blocking(
                namespace.clone(),
                target.clone(),
                CommandKind::Send {
                    message_id: String::from("scheduled-on-later-page"),
                    body: b"scheduled".to_vec(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(10_000)),
                    envelope: None,
                },
            )?,
            CommandOutcome::Sent { .. }
        ));
        assert!(matches!(
            broker.handle().submit_blocking(
                namespace.clone(),
                target.clone(),
                CommandKind::Send {
                    message_id: String::from("expired-on-later-page"),
                    body: b"expired".to_vec(),
                    time_to_live_millis: Some(0),
                    session_id: None,
                    scheduled_enqueue_at: None,
                    envelope: None,
                },
            )?,
            CommandOutcome::Sent { .. }
        ));

        let timer_handle = broker.handle();
        let worker = TimerWorker::new(&timer_handle);
        let first = worker.sweep_once()?;
        assert_eq!(first.queues_swept, MAX_QUEUES_PER_SWEEP);
        assert!(first.is_idle(), "the first page must not touch the target");

        let second = worker.sweep_once()?;
        assert_eq!(
            second,
            SweepReport {
                queues_swept: 2,
                scheduled_activated: 1,
                messages_dead_lettered: 1,
                ..SweepReport::default()
            },
            "the next tick must resume after the first page"
        );

        let outcome = broker.handle().submit_blocking(
            namespace.clone(),
            target.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )?;
        let CommandOutcome::Received(Some(activated)) = outcome else {
            panic!("expected the scheduled message to activate, got {outcome:?}");
        };
        assert_eq!(activated.message_id, "scheduled-on-later-page");

        let outcome = broker.handle().submit_blocking(
            namespace,
            target
                .dead_letter_queue()
                .expect("the target has a valid dead-letter shadow"),
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )?;
        let CommandOutcome::Received(Some(expired)) = outcome else {
            panic!("expected expiry on the later page, got {outcome:?}");
        };
        assert_eq!(expired.message_id, "expired-on-later-page");
        Ok(())
    }

    #[test]
    fn a_saturated_topic_retries_across_catalog_pagination() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(10_000),
        ));
        let namespace = NamespaceName::new("tenant").expect("a valid namespace");
        let mut backlogged = None;
        for index in 0..=MAX_TOPICS_PER_SWEEP {
            let topic = EntityPath::new(format!("topic-{index:04}"))
                .expect("a generated topic path is valid");
            broker.handle().submit_blocking(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )?;
            if index == MAX_TOPICS_PER_SWEEP {
                backlogged = Some(topic.clone());
            }
        }
        let backlogged = backlogged.expect("the final-page topic was created");

        // Eight full activation commands leave one due publication behind on
        // the final page. The retry signal must survive the wrap and idle first
        // page so the cursor reaches this page again without a timer interval.
        for index in 0..=(TIMER_SCAN_LIMIT * MAX_ROUNDS_PER_INDEX) {
            assert!(matches!(
                broker.handle().submit_blocking(
                    namespace.clone(),
                    backlogged.clone(),
                    CommandKind::Send {
                        message_id: format!("backlog-{index}"),
                        body: Vec::new(),
                        time_to_live_millis: None,
                        session_id: None,
                        scheduled_enqueue_at: Some(Timestamp::from_millis(10_000)),
                        envelope: None,
                    },
                )?,
                CommandOutcome::Published { .. }
            ));
        }

        let timer_handle = broker.handle();
        let worker = TimerWorker::new(&timer_handle);
        let first = worker.sweep_once()?;
        assert_eq!(first.topics_swept, MAX_TOPICS_PER_SWEEP);
        assert_eq!(first.scheduled_activated, 0);
        assert!(!first.work_remaining);

        let second = worker.sweep_once()?;
        assert_eq!(second.topics_swept, 1);
        assert_eq!(
            second.scheduled_activated as usize,
            TIMER_SCAN_LIMIT * MAX_ROUNDS_PER_INDEX
        );
        assert!(second.work_remaining);

        let third = worker.sweep_once()?;
        assert_eq!(third.topics_swept, MAX_TOPICS_PER_SWEEP);
        assert_eq!(third.scheduled_activated, 0);
        assert!(
            third.work_remaining,
            "the saturated final page must request an immediate traversal back to itself"
        );

        let fourth = worker.sweep_once()?;
        assert_eq!(fourth.topics_swept, 1);
        assert_eq!(fourth.scheduled_activated, 1);
        assert!(!fourth.work_remaining, "the backlog is now fully drained");
        Ok(())
    }

    fn deleting_queue(broker: &Broker) -> (NamespaceName, EntityPath) {
        let namespace = NamespaceName::new("tenant").expect("a valid namespace");
        let queue = EntityPath::new("deleting").expect("a valid queue path");
        broker
            .handle()
            .submit_blocking(
                namespace.clone(),
                queue.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig {
                        dead_lettering_on_message_expiration: false,
                        ..QueueConfig::default()
                    },
                },
            )
            .expect("the queue is created");
        (namespace, queue)
    }

    fn send_expiring(
        broker: &Broker,
        namespace: &NamespaceName,
        queue: &EntityPath,
        count: usize,
        time_to_live_millis: u64,
    ) -> Result<(), SubmitError> {
        for index in 0..count {
            assert!(matches!(
                broker.handle().submit_blocking(
                    namespace.clone(),
                    queue.clone(),
                    CommandKind::Send {
                        message_id: format!("expiring-{index}"),
                        body: Vec::new(),
                        time_to_live_millis: Some(time_to_live_millis),
                        session_id: None,
                        scheduled_enqueue_at: None,
                        envelope: None,
                    },
                )?,
                CommandOutcome::Sent { .. }
            ));
        }
        Ok(())
    }

    #[test]
    fn deleted_expiries_saturate_rounds_and_request_a_follow_up() -> Result<(), SubmitError> {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            ManualClock::at(10_000),
        ));
        let (namespace, queue) = deleting_queue(&broker);
        let full = TIMER_SCAN_LIMIT * MAX_ROUNDS_PER_INDEX;
        send_expiring(&broker, &namespace, &queue, full + 1, 0)?;

        let worker_handle = broker.handle();
        let worker = TimerWorker::new(&worker_handle);
        let first = worker.sweep_once()?;
        assert_eq!(first.messages_deleted as usize, full);
        assert_eq!(first.messages_dead_lettered, 0);
        assert!(
            first.work_remaining,
            "every round was a full page of deletions"
        );
        assert!(!first.is_idle());

        let second = worker.sweep_once()?;
        assert_eq!(second.messages_deleted, 1);
        assert!(!second.work_remaining, "the backlog is now fully drained");
        assert!(!second.is_idle());
        assert!(worker.sweep_once()?.is_idle());

        let outcome = broker.handle().submit_blocking(
            namespace,
            queue
                .dead_letter_queue()
                .expect("the queue has a valid dead-letter shadow"),
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        )?;
        assert_eq!(outcome, CommandOutcome::Received(None));
        Ok(())
    }

    #[test]
    fn deleted_lock_expiries_saturate_rounds_and_request_a_follow_up() -> Result<(), SubmitError> {
        let clock = ManualClock::at(10_000);
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            clock.clone(),
        ));
        let (namespace, queue) = deleting_queue(&broker);
        let full = TIMER_SCAN_LIMIT * MAX_ROUNDS_PER_INDEX;
        send_expiring(&broker, &namespace, &queue, full + 1, 1_000)?;
        for _ in 0..=full {
            assert!(matches!(
                broker.handle().submit_blocking(
                    namespace.clone(),
                    queue.clone(),
                    CommandKind::Receive {
                        mode: ReceiveMode::PeekLock,
                        lock_duration_millis: Some(1),
                        session: None,
                    },
                )?,
                CommandOutcome::Received(Some(_))
            ));
        }
        clock.set(20_000);

        let worker_handle = broker.handle();
        let worker = TimerWorker::new(&worker_handle);
        let first = worker.sweep_once()?;
        assert_eq!(first.messages_deleted as usize, full);
        assert_eq!(first.locks_returned_to_ready, 0);
        assert_eq!(first.messages_dead_lettered, 0);
        assert!(first.work_remaining);

        let second = worker.sweep_once()?;
        assert_eq!(second.messages_deleted, 1);
        assert!(!second.work_remaining);
        assert!(worker.sweep_once()?.is_idle());
        Ok(())
    }

    #[test]
    fn queue_sweep_isolates_step_failure_and_completes_remaining_steps() -> Result<(), SubmitError>
    {
        use std::sync::atomic::AtomicBool;

        #[derive(Clone, Debug, Default)]
        struct FailNextApplyStore {
            inner: MemoryStore,
            fail_next_apply: Arc<AtomicBool>,
        }

        impl StateStore for FailNextApplyStore {
            fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
                self.inner.get(key)
            }

            fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
                if self.fail_next_apply.swap(false, Ordering::SeqCst) {
                    return Err(StorageError::Backend {
                        operation: "apply queue maintenance step",
                        detail: String::from("injected queue step failure"),
                    });
                }
                self.inner.apply(batch)
            }

            fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
                self.inner.snapshot()
            }

            fn scan_from(
                &self,
                prefix: &[u8],
                start: &[u8],
                limit: usize,
            ) -> Result<Vec<(Key, Value)>, StorageError> {
                self.inner.scan_from(prefix, start, limit)
            }
        }

        let store = FailNextApplyStore::default();
        let clock = ManualClock::at(1_000);
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store.clone()),
            clock.clone(),
        ));
        let (namespace, queue) = deleting_queue(&broker);
        broker.handle().submit_blocking(
            namespace.clone(),
            queue.clone(),
            CommandKind::Send {
                message_id: String::from("due-scheduled"),
                body: Vec::new(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                envelope: None,
            },
        )?;
        send_expiring(&broker, &namespace, &queue, 1, 500)?;
        clock.set(2_000);

        store.fail_next_apply.store(true, Ordering::SeqCst);
        let handle = broker.handle();
        let worker = TimerWorker::new(&handle);
        let first = worker.sweep_once()?;
        assert_eq!(first.queues_swept, 2);
        assert_eq!(first.commands_failed, 1);
        assert_eq!(
            first.scheduled_activated, 0,
            "the first step hit the injected write failure"
        );
        assert_eq!(
            first.messages_deleted, 1,
            "later maintenance steps on the same queue must still run"
        );

        let second = worker.sweep_once()?;
        assert_eq!(second.commands_failed, 0);
        assert_eq!(second.scheduled_activated, 1);
        assert_eq!(second.messages_deleted, 0);
        Ok(())
    }

    #[test]
    fn pre_admission_shutdown_cancels_queued_timer_work_without_recording_failure()
    -> Result<(), SubmitError> {
        use std::sync::mpsc;

        struct PausedFirstClock {
            entered: mpsc::Sender<()>,
            resume: Mutex<mpsc::Receiver<()>>,
            samples: Arc<AtomicUsize>,
        }

        impl Clock for PausedFirstClock {
            fn now(&self) -> Timestamp {
                let sample = self.samples.fetch_add(1, Ordering::SeqCst);
                if sample == 0 {
                    self.entered
                        .send(())
                        .expect("test waits for blocking setup command");
                    self.resume
                        .lock()
                        .unwrap()
                        .recv_timeout(PROMPTLY)
                        .expect("test releases broker owner");
                }
                Timestamp::from_millis(1_000)
            }
        }

        let (entered, waiting) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let samples = Arc::new(AtomicUsize::new(0));
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            PausedFirstClock {
                entered,
                resume: Mutex::new(paused),
                samples: Arc::clone(&samples),
            },
        ));
        let blocker_handle = broker.handle();
        let blocker = thread::spawn(move || {
            blocker_handle.submit_blocking(
                NamespaceName::new("tenant").unwrap(),
                EntityPath::new("blocker").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
        });
        waiting
            .recv_timeout(PROMPTLY)
            .expect("broker owner entered blocking command");

        let shutdown = Arc::new(Shutdown::default());
        let timer_handle = broker.handle();
        let timer_shutdown = Arc::clone(&shutdown);
        let timer_thread =
            thread::spawn(move || TimerWorker::new(&timer_handle).sweep_until(&timer_shutdown));

        let deadline = Instant::now() + PROMPTLY;
        while shutdown.state.lock().unwrap().active.is_empty() {
            assert!(
                Instant::now() < deadline,
                "timer sweep never registered its queued RequestControl"
            );
            thread::sleep(Duration::from_millis(5));
        }

        shutdown.signal();
        resume.send(()).expect("release broker owner");

        assert_eq!(
            blocker.join().expect("blocker thread finished")?,
            CommandOutcome::QueueCreated
        );
        let report = timer_thread.join().expect("timer thread finished")?;
        assert_eq!(report, SweepReport::default());
        assert_eq!(report.commands_failed, 0);
        assert_eq!(
            samples.load(Ordering::SeqCst),
            1,
            "cancelled queued timer work must never stamp or execute"
        );
        Ok(())
    }

    #[test]
    fn with_bounds_clamps_limits_and_paginates_queues_and_topics() -> Result<(), SubmitError> {
        let clock = ManualClock::at(1_000);
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            clock.clone(),
        ));
        let handle = broker.handle();
        let clamped = TimerWorker::with_bounds(&handle, 0, usize::MAX, 0);
        assert_eq!(clamped.max_queues_per_sweep, 1);
        assert_eq!(clamped.max_topics_per_sweep, MAX_TOPICS_PER_SWEEP);
        assert_eq!(clamped.max_rounds_per_index, 1);

        let namespace = NamespaceName::new("tenant").unwrap();
        for index in 0..3 {
            let queue = EntityPath::new(format!("q-{index}")).unwrap();
            handle.submit_blocking(
                namespace.clone(),
                queue.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )?;
            handle.submit_blocking(
                namespace.clone(),
                queue,
                CommandKind::Send {
                    message_id: format!("q-sched-{index}"),
                    body: Vec::new(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                    envelope: None,
                },
            )?;

            let topic = EntityPath::new(format!("t-{index}")).unwrap();
            handle.submit_blocking(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                },
            )?;
            handle.submit_blocking(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateSubscription {
                    name: SubscriptionName::new("sub").unwrap(),
                    config: SubscriptionConfig::default(),
                },
            )?;
            handle.submit_blocking(
                namespace.clone(),
                topic,
                CommandKind::Send {
                    message_id: format!("t-sched-{index}"),
                    body: Vec::new(),
                    time_to_live_millis: None,
                    session_id: None,
                    scheduled_enqueue_at: Some(Timestamp::from_millis(2_000)),
                    envelope: None,
                },
            )?;
        }
        clock.set(2_000);

        let worker = TimerWorker::with_bounds(&handle, 2, 2, 2);
        let first = worker.sweep_once()?;
        assert_eq!(first.topics_swept, 2);
        assert_eq!(first.queues_swept, 2);
        let second = worker.sweep_once()?;
        assert_eq!(second.topics_swept, 1);
        assert_eq!(second.queues_swept, 2);
        let third = worker.sweep_once()?;
        assert_eq!(third.topics_swept, 2);
        assert_eq!(third.queues_swept, 2);
        assert_eq!(
            first.scheduled_activated + second.scheduled_activated + third.scheduled_activated,
            6,
            "bounded pagination must activate every due queue and topic"
        );
        assert_eq!(
            first.commands_failed + second.commands_failed + third.commands_failed,
            0
        );
        Ok(())
    }
}
