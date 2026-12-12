//! Fixed-group development profile only. Diagnostics never admit requests.

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use cluster::consensus::driver::{
    Role,
    primary::{Barrier, Ingress, PrimaryRouter},
};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout_at};

use crate::{DEFAULT_REPLICATED_REQUEST_TIMEOUT, ShutdownTrigger};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Check {
    Unknown,
    Unready,
    Ready,
    NotRequired,
}

fn required(checks: &[Check]) -> Check {
    if checks.contains(&Check::Unready) {
        Check::Unready
    } else if checks.contains(&Check::Unknown) {
        Check::Unknown
    } else {
        Check::Ready
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Snapshot {
    pub live: bool,
    pub age: Option<Duration>,
    pub barrier: Option<Barrier>,
    pub authority: Check,
    pub applied: Check,
    pub caught_up: Check,
    pub pressure: Check,
    pub pre_admission_full: Option<u64>,
    pub storage: Check,
    pub keys: Check,
    pub trust: Check,
    pub clock: Check,
    pub timers: Check,
    pub reads: Check,
    pub writes: Check,
    pub maintenance: Check,
    pub ready: Check,
}

#[derive(Clone, Copy)]
struct Policy {
    probe: Duration,
    freshness: Duration,
    progress: Duration,
    lag: u64,
    saturation: Duration,
    coverage: Duration,
    timer_progress: Duration,
    due: Duration,
}

impl Policy {
    fn local(sweep: Duration) -> Self {
        // One election window per attempt, at most one in flight. Expire
        // within the normal request budget. One pending entry is tolerable
        // only for reads already through their own barrier, never writes.
        let window = DEFAULT_REPLICATED_REQUEST_TIMEOUT;
        let coverage = sweep.checked_add(window).unwrap_or_default();
        Self {
            probe: window / 3,
            freshness: window,
            progress: window,
            lag: 1,
            saturation: window / 3,
            coverage,
            timer_progress: coverage,
            due: sweep.checked_mul(2).unwrap_or_default(),
        }
    }

    fn valid(self) -> bool {
        self.lag > 0
            && self.probe < self.freshness
            && [
                self.probe,
                self.freshness,
                self.progress,
                self.saturation,
                self.coverage,
                self.timer_progress,
                self.due,
            ]
            .iter()
            .all(|limit| !limit.is_zero())
    }
}

#[derive(Clone, Copy)]
struct Sample {
    started: Instant,
    route: Ingress,
    barrier: Option<Barrier>,
    pending_since: Option<Instant>,
}

fn matches_route(route: Ingress, barrier: Barrier) -> bool {
    !route.retired
        && route.term == barrier.term
        && route.leader == barrier.owner
        && route.role
            == if route.local == barrier.owner {
                Role::Leader
            } else {
                Role::Follower
            }
        && barrier.term != 0
        && barrier.read_index != 0
        && barrier.read_index <= barrier.committed
        && barrier.applied <= barrier.committed
}

impl Sample {
    fn current(self, route: Ingress) -> bool {
        self.route.generation == route.generation
            && self.route.losses == route.losses
            && self
                .barrier
                .is_some_and(|b| matches_route(self.route, b) && matches_route(route, b))
    }
}

#[derive(Default, Clone, Copy)]
struct State {
    heartbeat: Option<Instant>,
    full_since: Option<Instant>,
    sample: Option<Sample>,
}

/// Clones retain the same immutable placement, ingress and shutdown fence.
#[derive(Clone)]
pub struct View {
    router: PrimaryRouter,
    shutdown: ShutdownTrigger,
    policy: Policy,
    state: Arc<Mutex<State>>,
}

impl View {
    /// No I/O, provider calls, queue admission or refresh. Even a stopped
    /// sampler cannot freeze a positive decision. Only cached facts can veto.
    pub fn snapshot(&self) -> Snapshot {
        let state = *self.state.lock().expect("readiness state");
        let ingress = self.router.ingress();
        evaluate(
            state,
            ingress,
            self.shutdown.started().is_some(),
            self.policy,
            Instant::now(),
        )
    }
}

fn evaluate(
    state: State,
    ingress: Option<Ingress>,
    draining: bool,
    policy: Policy,
    now: Instant,
) -> Snapshot {
    let live = state
        .heartbeat
        .is_some_and(|at| now.duration_since(at) < Duration::from_secs(1));
    let age = state.sample.map(|s| now.duration_since(s.started));
    let pressure = match (state.full_since, ingress) {
        (_, None) => Check::Unknown,
        (_, Some(i)) if i.retired => Check::Unready,
        (Some(at), Some(i)) if i.free_slots == 0 && now.duration_since(at) >= policy.saturation => {
            Check::Unready
        }
        (_, Some(i)) if i.free_slots == 0 => Check::Unknown,
        _ => Check::Ready,
    };
    let mut barrier = None;
    let mut applied = Check::Unknown;
    let mut caught_up = Check::Unknown;
    let authority = if draining || ingress.is_some_and(|i| i.retired) {
        Check::Unready
    } else if !policy.valid() || age.is_none_or(|age| age >= policy.freshness) {
        Check::Unknown
    } else if let (Some(sample), Some(route)) = (state.sample, ingress) {
        if let Some(b) = sample.barrier
            && sample.current(route)
        {
            barrier = Some(b);
            let gap = b.committed - b.applied;
            let stalled = sample
                .pending_since
                .is_some_and(|at| now.duration_since(at) >= policy.progress);
            applied = if b.applied >= b.read_index && gap <= policy.lag && !stalled {
                Check::Ready
            } else {
                Check::Unready
            };
            caught_up = if gap == 0 {
                Check::Ready
            } else {
                Check::Unready
            };
            Check::Ready
        } else if sample.barrier.is_none() || route.losses != sample.route.losses {
            Check::Unready
        } else {
            Check::Unknown
        }
    } else {
        Check::Unknown
    };

    // Ordinary Fjall has no protected wrapping provider. Listener trust
    // and storage, active-owner time and complete timer coverage require
    // their own evidence. Never turn absence into a positive verdict.
    let keys = Check::NotRequired;
    let [storage, trust, clock, timers] = [Check::Unknown; 4];
    let reads = required(&[authority, applied, pressure, storage, keys, trust]);
    let writes = required(&[reads, caught_up, clock]);
    let maintenance = required(&[writes, timers]);
    Snapshot {
        live,
        age,
        barrier,
        authority,
        applied,
        caught_up,
        pressure,
        storage,
        keys,
        trust,
        pre_admission_full: ingress.map(|i| i.pre_admission_full),
        clock,
        timers,
        reads,
        writes,
        maintenance,
        ready: required(&[reads, writes, maintenance]),
    }
}

/// Polled by the serving supervisor, not spawned or driven by readers.
pub struct Observer(View);

impl Observer {
    pub fn local(router: PrimaryRouter, shutdown: ShutdownTrigger, sweep: Duration) -> Self {
        Self(View {
            router,
            shutdown,
            policy: Policy::local(sweep),
            state: Arc::default(),
        })
    }

    pub fn view(&self) -> View {
        self.0.clone()
    }

    fn heartbeat(&self) {
        let full = self
            .0
            .router
            .ingress()
            .is_some_and(|i| !i.retired && i.free_slots == 0);
        let now = Instant::now();
        let mut state = self.0.state.lock().expect("readiness state");
        state.heartbeat = Some(now);
        if full {
            state.full_since.get_or_insert(now);
        } else {
            state.full_since = None;
        }
    }

    async fn refresh(&self) {
        let view = &self.0;
        let Some(route) = view.router.ingress() else {
            return;
        };
        if route.retired
            || route.free_slots == 0
            || view.shutdown.started().is_some()
            || !view.policy.valid()
        {
            return;
        }
        let started = Instant::now();
        let deadline = started + view.policy.probe;
        let barrier = timeout_at(deadline, view.router.observe_barrier(deadline))
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|_| Instant::now() < deadline);
        let mut state = view.state.lock().expect("readiness state");
        let pending_since = barrier.filter(|b| b.committed > b.applied).map(|b| {
            state
                .sample
                .filter(|old| {
                    old.current(route)
                        && old.barrier.is_some_and(|p| p.applied == b.applied)
                        && started.duration_since(old.started) < view.policy.freshness
                })
                .and_then(|old| old.pending_since)
                .unwrap_or(started)
        });
        state.sample = Some(Sample {
            started,
            route,
            barrier,
            pending_since,
        });
    }

    pub async fn run(self) -> Infallible {
        let mut beat = interval(Duration::from_millis(100));
        beat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut probes = interval(self.0.policy.probe / 2);
        probes.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let refresh = async {
            let mut last = None;
            loop {
                probes.tick().await;
                self.refresh().await;
                let snapshot = self.0.snapshot();
                let checks = (
                    snapshot.authority,
                    snapshot.applied,
                    snapshot.caught_up,
                    snapshot.pressure,
                );
                if last != Some(checks) {
                    tracing::debug!(
                        authority = ?snapshot.authority, applied = ?snapshot.applied,
                        caught_up = ?snapshot.caught_up, pressure = ?snapshot.pressure,
                        aggregate = ?snapshot.ready, "replicated readiness changed"
                    );
                    last = Some(checks);
                }
            }
        };
        tokio::pin!(refresh);
        loop {
            tokio::select! {
                _ = beat.tick() => self.heartbeat(),
                _ = &mut refresh => unreachable!(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_or_incoherent_barriers_do_not_revalidate_a_route() {
        let now = Instant::now();
        let policy = Policy::local(Duration::from_secs(1));
        let route = Ingress {
            generation: 1,
            local: 2,
            term: 3,
            leader: 1,
            role: Role::Follower,
            retired: false,
            losses: 0,
            pre_admission_full: 0,
            free_slots: 4,
        };
        let b = Barrier {
            owner: 1,
            term: 3,
            read_index: 9,
            applied: 9,
            committed: 10,
        };
        let state = State {
            heartbeat: Some(now),
            full_since: None,
            sample: Some(Sample {
                started: now,
                route,
                barrier: Some(b),
                pending_since: Some(now),
            }),
        };
        let read = evaluate(state, Some(route), false, policy, now);
        assert_eq!(read.applied, Check::Ready);
        assert_eq!(read.caught_up, Check::Unready);
        assert_eq!(read.writes, Check::Unready);
        let lost = Ingress { losses: 1, ..route };
        // The old reply may finish after a route failure, even with identical
        // owner and term. Only another barrier taken after that loss can pass.
        assert_eq!(
            evaluate(state, Some(lost), false, policy, now).authority,
            Check::Unready
        );
        for changed in [
            Ingress {
                generation: 3,
                ..route
            },
            Ingress { leader: 3, ..route },
            Ingress { term: 4, ..route },
            Ingress {
                role: Role::Candidate,
                ..route
            },
        ] {
            assert_eq!(
                evaluate(state, Some(changed), false, policy, now).authority,
                Check::Unknown
            );
        }
        let late = now + policy.progress;
        let mut stalled = state;
        stalled.sample.as_mut().unwrap().started = late;
        assert_eq!(
            evaluate(stalled, Some(route), false, policy, late).applied,
            Check::Unready
        );
        assert_eq!(
            evaluate(state, Some(route), false, policy, late).authority,
            Check::Unknown
        );
        assert_eq!(
            evaluate(
                state,
                Some(route),
                false,
                Policy::local(Duration::ZERO),
                now
            )
            .authority,
            Check::Unknown
        );
    }
}
