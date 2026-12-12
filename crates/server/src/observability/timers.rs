//! Catalog traversal and owner index evidence are independent. A complete
//! clean traversal can clear a fault only after a subsequent owner observation
//! finds no due row. This says nothing about the outcome of an earlier original.
use std::{sync::Mutex, time::Duration};

use cluster::consensus::driver::primary::{Barrier, Ingress, PrimaryError, TimerFrontier};
use tokio::time::Instant;

use super::{Check, Policy, State, TimerFamily as Family, View, matches_route};
use crate::{ProposeError, SubmitError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerProblem {
    Saturated,
    Refused,
    Ambiguous,
    Capacity,
    Overdue,
}

#[derive(Debug, Clone, Copy)]
pub struct TimerObservation {
    pub family: Family,
    pub check: Check,
    pub coverage_age: Option<Duration>,
    pub progress_age: Option<Duration>,
    pub frontier_known: bool,
    pub oldest_due_age: Option<Duration>,
    pub problem: Option<TimerProblem>,
}

#[derive(Clone, Copy, Default)]
struct Track {
    covered_from: Option<Instant>,
    progress: Option<Instant>,
    problem: Option<(TimerProblem, Instant)>,
    confirm_after: Option<Instant>,
}

impl Track {
    fn block(&mut self, problem: TimerProblem, at: Instant) {
        self.covered_from = None;
        self.confirm_after = None;
        // Never replace an uncertain or refused original with mere pressure.
        if self.problem.is_none_or(|(old, _)| {
            old != problem
                && (old == TimerProblem::Saturated
                    || (old == TimerProblem::Overdue && problem != TimerProblem::Saturated)
                    || problem == TimerProblem::Ambiguous)
        }) {
            self.problem = Some((problem, at));
        }
    }

    fn complete(&mut self, start: Instant, end: Instant) {
        if self.covered_from.is_none() {
            self.confirm_after.get_or_insert(end);
        }
        self.covered_from = Some(start);
        self.progress = Some(end);
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Evidence {
    epoch: u64,
    tracks: [Track; 7],
}

fn frontier(barrier: Option<Barrier>, family: Family) -> (bool, Option<Duration>) {
    let Some(b) = barrier.filter(|b| b.applied == b.committed) else {
        return (false, None);
    };
    match (b.clock, b.frontiers[family as usize]) {
        (None, _) | (_, TimerFrontier::Unknown) => (false, None),
        (_, TimerFrontier::Empty) => (true, None),
        (Some(now), TimerFrontier::First(first)) => (
            true,
            now.as_millis()
                .checked_sub(first.as_millis())
                .map(Duration::from_millis),
        ),
    }
}

impl State {
    fn timer_scope(&self, route: Ingress, now: Instant, policy: Policy) -> bool {
        self.sample.is_some_and(|s| {
            s.current(route)
                && s.route.clock_refusals == route.clock_refusals
                && now.duration_since(s.started) < policy.freshness
                && s.barrier.is_some_and(|b| b.clock.is_some())
        })
    }

    pub(super) fn refresh_timers(
        &mut self,
        route: Ingress,
        barrier: Option<Barrier>,
        started: Instant,
        policy: Policy,
    ) {
        // A probe can land between commit and apply of a worker's own
        // command. That gap cannot confirm any frontier, but it is not a
        // change of authority. Only matched, caught-up images pass frontier().
        let current = barrier.filter(|b| matches_route(route, *b) && b.clock.is_some());
        if !self.timer_scope(route, Instant::now(), policy) || current.is_none() {
            self.timers.epoch += 1;
            // Discard all positive evidence, including in-flight traversal.
            // A route failure often accompanies a lost mutation reply. A
            // replacement barrier alone must not erase that outstanding veto.
            for track in &mut self.timers.tracks {
                *track = Track {
                    problem: track.problem,
                    ..Track::default()
                };
            }
        }
        for family in Family::ALL {
            let track = &mut self.timers.tracks[family as usize];
            let (known, due) = frontier(current, family);
            if due.is_some_and(|age| age >= policy.due) {
                track.block(TimerProblem::Overdue, started);
            } else if known
                && due.is_none()
                && track.confirm_after.is_some_and(|end| end <= started)
                && track
                    .covered_from
                    .is_some_and(|at| started.duration_since(at) < policy.coverage)
            {
                track.problem = None;
                track.confirm_after = None;
            }
        }
    }
}

impl Evidence {
    pub(super) fn observe(
        self,
        barrier: Option<Barrier>,
        policy: Policy,
        now: Instant,
    ) -> [TimerObservation; 7] {
        Family::ALL.map(|family| {
            let (frontier_known, oldest_due_age) = frontier(barrier, family);
            let track = if barrier.is_some() {
                self.tracks[family as usize]
            } else {
                Track::default()
            };
            let coverage_age = track.covered_from.map(|at| now.duration_since(at));
            let progress_age = track.progress.map(|at| now.duration_since(at));
            let problem = track.problem.map(|(kind, _)| kind);
            let check = if oldest_due_age.is_some_and(|age| age >= policy.due)
                || track.problem.is_some_and(|(kind, at)| {
                    kind != TimerProblem::Saturated
                        || now.duration_since(at) >= policy.timer_progress
                }) {
                Check::Unready
            } else if problem.is_some()
                || track.confirm_after.is_some()
                || !frontier_known
                || oldest_due_age.is_some()
                || coverage_age.is_none_or(|age| age >= policy.coverage)
                || progress_age.is_none_or(|age| age >= policy.timer_progress)
            {
                Check::Unknown
            } else {
                Check::Ready
            };
            TimerObservation {
                family,
                check,
                coverage_age,
                progress_age,
                frontier_known,
                oldest_due_age,
                problem,
            }
        })
    }
}

/// Held under the existing catalog cursor lock. A skipped prefix (including
/// after a loss in the same term) cannot become a complete cycle on wrap.
#[derive(Default, Debug)]
pub(crate) struct Cycle {
    start: Option<(u64, Instant)>,
    blocked: [bool; 7],
}

pub(crate) struct Page<'a> {
    sink: Option<(&'a Mutex<State>, Policy)>,
    cycle: Cycle,
    families: &'static [Family],
    finished: bool,
}

impl<'a> Page<'a> {
    pub(crate) fn begin(
        view: Option<&'a View>,
        cycle: &mut Cycle,
        first: bool,
        topics: bool,
    ) -> Self {
        let families = if topics {
            &Family::ALL[..2]
        } else {
            &Family::ALL[2..]
        };
        let mut cycle = std::mem::take(cycle);
        if first {
            cycle = Cycle::default();
            if let Some(v) = view
                && let Some(route) = v.router.ingress()
            {
                let state = v.state.lock().expect("readiness state");
                let now = Instant::now();
                if state.timer_scope(route, now, v.policy) {
                    cycle.start = Some((state.timers.epoch, now));
                }
            }
        }
        Self {
            sink: view.map(|v| (v.state.as_ref(), v.policy)),
            cycle,
            families,
            finished: false,
        }
    }

    pub(crate) fn fail(&mut self, family: Family, error: &SubmitError) {
        let problem = match error {
            SubmitError::Propose(ProposeError::Primary(PrimaryError::Unknown))
            | SubmitError::Propose(
                ProposeError::LocalTopicOutcomeUnknown | ProposeError::UnexpectedOutcome { .. },
            )
            | SubmitError::BrokerStopped => TimerProblem::Ambiguous,
            SubmitError::Propose(ProposeError::Broker(
                domain::BrokerError::RetainedCapacityExceeded { .. },
            )) if family == Family::TopicActivation => TimerProblem::Capacity,
            _ => TimerProblem::Refused,
        };
        self.block(family, problem);
    }

    pub(crate) fn progress(&self, family: Family) {
        if let Some((sink, _)) = self.sink {
            let mut state = sink.lock().expect("readiness state");
            if self
                .cycle
                .start
                .is_some_and(|(epoch, _)| epoch == state.timers.epoch)
            {
                state.timers.tracks[family as usize].progress = Some(Instant::now());
            }
        }
    }

    pub(crate) fn block(&mut self, family: Family, problem: TimerProblem) {
        self.cycle.blocked[family as usize] = true;
        if let Some((sink, _)) = self.sink {
            let mut state = sink.lock().expect("readiness state");
            state.timers.tracks[family as usize].block(problem, Instant::now());
        }
    }

    pub(crate) fn finish(mut self, cycle: &mut Cycle, last: bool) {
        self.finished = true;
        if let Some((sink, policy)) = self.sink {
            let mut state = sink.lock().expect("readiness state");
            let now = Instant::now();
            let start = self.cycle.start.filter(|(epoch, at)| {
                *epoch == state.timers.epoch && now.duration_since(*at) < policy.coverage
            });
            for &family in self.families {
                let track = &mut state.timers.tracks[family as usize];
                if last
                    && !self.cycle.blocked[family as usize]
                    && let Some((_, at)) = start
                {
                    track.complete(at, now);
                } else {
                    track.covered_from = None;
                }
            }
        }
        if !last {
            *cycle = std::mem::take(&mut self.cycle);
        }
    }
}

impl Drop for Page<'_> {
    fn drop(&mut self) {
        // Catalog error, interrupted command, or shutdown before the last row.
        if !self.finished
            && let Some((sink, _)) = self.sink
        {
            let mut state = sink.lock().expect("readiness state");
            for &family in self.families {
                state.timers.tracks[family as usize].covered_from = None;
            }
        }
    }
}

#[cfg(test)]
mod tests;
