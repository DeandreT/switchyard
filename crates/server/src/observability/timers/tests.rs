use cluster::consensus::driver::Role;
use domain::Timestamp;

use super::*;
use crate::observability::{Sample, evaluate};

struct Fixture {
    route: Ingress,
    barrier: Barrier,
    state: Mutex<State>,
    policy: Policy,
}

impl Fixture {
    fn new() -> Self {
        let mut fixture = Self {
            route: Ingress {
                storage_uncertain: false,
                local: 2,
                leader: 1,
                role: Role::Follower,
                term: 3,
                generation: 1,
                losses: 0,
                clock_refusals: 0,
                retired: false,
                free_slots: 4,
                pre_admission_full: 0,
            },
            barrier: Barrier {
                owner: 1,
                term: 3,
                committed: 10,
                applied: 10,
                read_index: 10,
                clock: Some(Timestamp::from_millis(4_000)),
                frontiers: [TimerFrontier::Empty; 7],
            },
            state: Mutex::default(),
            policy: Policy::local(Duration::from_secs(1)),
        };
        fixture.refresh();
        fixture
    }

    fn refresh(&mut self) {
        let started = Instant::now();
        let mut state = self.state.lock().unwrap();
        state.refresh_timers(self.route, Some(self.barrier), started, self.policy);
        state.sample = Some(Sample {
            started,
            route: self.route,
            barrier: Some(self.barrier),
            pending_since: None,
        });
    }

    fn page(&self, family: Family, cycle: &mut Cycle, first: bool) -> Page<'_> {
        let mut page = Page::begin(
            None,
            cycle,
            first,
            matches!(family, Family::TopicActivation | Family::TopicHistory),
        );
        page.sink = Some((&self.state, self.policy));
        if first {
            page.cycle.start = Some((self.state.lock().unwrap().timers.epoch, Instant::now()));
        }
        page
    }

    fn observation(&self, family: Family) -> TimerObservation {
        evaluate(
            *self.state.lock().unwrap(),
            Some(self.route),
            false,
            self.policy,
            Instant::now(),
        )
        .families[family as usize]
    }
}

#[test]
fn operator_requires_every_serving_input_independently_of_heartbeat() {
    use crate::observability::operator::render;
    use hyper::StatusCode;

    let mut f = Fixture::new();
    for family in Family::ALL {
        let mut cycle = Cycle::default();
        f.page(family, &mut cycle, true).finish(&mut cycle, true);
    }
    f.refresh();
    let mut complete = *f.state.lock().unwrap();
    let now = Instant::now();
    complete.trust = Some(Check::Ready);
    complete.heartbeat = Some(now);
    let check = |state, route, pass| {
        let s = evaluate(state, Some(route), false, f.policy, now);
        assert_eq!(render("/live", s).0, StatusCode::OK);
        assert_eq!(
            render("/ready", s).0,
            if pass {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        );
        assert_eq!(
            render("/metrics", s)
                .1
                .contains("check=\"aggregate\",state=\"Ready\""),
            pass
        );
    };
    check(complete, f.route, true);
    check(
        State {
            sample: None,
            ..complete
        },
        f.route,
        false,
    );
    check(
        State {
            trust: None,
            ..complete
        },
        f.route,
        false,
    );
    check(
        complete,
        Ingress {
            storage_uncertain: true,
            ..f.route
        },
        false,
    );
    check(
        complete,
        Ingress {
            free_slots: 0,
            ..f.route
        },
        false,
    );
    check(
        complete,
        Ingress {
            generation: 2,
            ..f.route
        },
        false,
    );
    check(
        complete,
        Ingress {
            clock_refusals: 1,
            ..f.route
        },
        false,
    );
    let missing = |barrier| {
        let mut state = complete;
        state.sample.as_mut().unwrap().barrier = Some(barrier);
        check(state, f.route, false);
    };
    missing(Barrier {
        applied: 9,
        ..f.barrier
    });
    missing(Barrier {
        committed: 11,
        ..f.barrier
    });
    missing(Barrier {
        clock: None,
        ..f.barrier
    });
    for family in Family::ALL {
        let mut barrier = f.barrier;
        barrier.frontiers[family as usize] = TimerFrontier::Unknown;
        missing(barrier);
        let mut state = complete;
        state.timers.tracks[family as usize].covered_from = None;
        check(state, f.route, false);
        let mut state = complete;
        state.timers.tracks[family as usize].progress = None;
        check(state, f.route, false);
    }
}

#[test]
fn real_clock_refusal_fences_a_concurrent_positive_reply_without_losing_read_authority() {
    let mut f = Fixture::new();
    let mut cycle = Cycle::default();
    let family = Family::Messages;
    f.page(family, &mut cycle, true).finish(&mut cycle, true);
    f.refresh();
    assert_eq!(f.observation(family).check, Check::Ready);
    f.route.clock_refusals += 1;
    let s = evaluate(
        *f.state.lock().unwrap(),
        Some(f.route),
        false,
        f.policy,
        Instant::now(),
    );
    assert_eq!(
        (s.authority, s.applied, s.caught_up),
        (Check::Ready, Check::Ready, Check::Ready)
    );
    assert_eq!(
        (s.clock, s.writes, s.maintenance),
        (Check::Unready, Check::Unready, Check::Unready)
    );
    assert_eq!(s.families[family as usize].check, Check::Unknown);
    f.refresh();
    assert_eq!(f.observation(family).check, Check::Unknown);
}

#[test]
fn every_family_needs_a_full_current_cycle_and_a_fresh_known_frontier() {
    for family in Family::ALL {
        let mut f = Fixture::new();
        let mut cycle = Cycle::default();
        f.page(family, &mut cycle, true).finish(&mut cycle, false);
        assert_eq!(f.observation(family).check, Check::Unknown);
        f.route.generation += 1;
        f.refresh();
        f.page(family, &mut cycle, false).finish(&mut cycle, true);
        f.refresh();
        assert_eq!(f.observation(family).check, Check::Unknown);

        f.page(family, &mut cycle, true).finish(&mut cycle, false);
        cycle.start.as_mut().unwrap().1 -= f.policy.coverage;
        f.page(family, &mut cycle, false).finish(&mut cycle, true);
        f.refresh();
        assert_eq!(f.observation(family).check, Check::Unknown);
        f.page(family, &mut cycle, true).finish(&mut cycle, false);
        drop(f.page(family, &mut cycle, false));
        f.page(family, &mut cycle, false).finish(&mut cycle, true);
        f.refresh();
        assert_eq!(f.observation(family).check, Check::Unknown);

        f.page(family, &mut cycle, true).finish(&mut cycle, false);
        f.page(family, &mut cycle, false).finish(&mut cycle, true);
        f.refresh();
        let idle = f.observation(family);
        assert_eq!(idle.check, Check::Ready);
        assert!(idle.frontier_known && idle.oldest_due_age.is_none());
        let evidence = f.state.lock().unwrap().timers;
        let late = Instant::now() + f.policy.coverage;
        assert_eq!(
            evidence.observe(Some(f.barrier), f.policy, late)[family as usize].check,
            Check::Unknown
        );
        f.barrier.frontiers[family as usize] = TimerFrontier::Unknown;
        f.refresh();
        let missing = f.observation(family);
        assert!(!missing.frontier_known && missing.oldest_due_age.is_none());
        assert_eq!(missing.check, Check::Unknown);
        f.barrier.frontiers[family as usize] = TimerFrontier::First(Timestamp::from_millis(2_000));
        f.refresh();
        let blocked = f.observation(family);
        assert_eq!(blocked.check, Check::Unready);
        assert_eq!(blocked.oldest_due_age, Some(f.policy.due));
        f.barrier.frontiers[family as usize] = TimerFrontier::Empty;
        f.refresh();
        assert_eq!(f.observation(family).check, Check::Unready);
        f.page(family, &mut cycle, true).finish(&mut cycle, true);
        f.refresh();
        assert_eq!(f.observation(family).check, Check::Ready);
    }
}

#[test]
fn later_progress_and_wrap_do_not_clear_a_blocked_index() {
    for family in Family::ALL {
        for problem in [
            TimerProblem::Refused,
            TimerProblem::Ambiguous,
            TimerProblem::Saturated,
            TimerProblem::Capacity,
        ] {
            if problem == TimerProblem::Capacity && family != Family::TopicActivation {
                continue;
            }
            let mut f = Fixture::new();
            let mut cycle = Cycle::default();
            let mut first = f.page(family, &mut cycle, true);
            first.progress(family);
            match problem {
                TimerProblem::Saturated => first.block(family, problem),
                TimerProblem::Refused => first.fail(
                    family,
                    &SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable)),
                ),
                TimerProblem::Ambiguous => first.fail(
                    family,
                    &SubmitError::Propose(ProposeError::Primary(PrimaryError::Unknown)),
                ),
                TimerProblem::Capacity => first.fail(
                    family,
                    &SubmitError::Propose(ProposeError::Broker(
                        domain::BrokerError::RetainedCapacityExceeded {
                            committed: 50,
                            limit: 50,
                        },
                    )),
                ),
                TimerProblem::Overdue => unreachable!(),
            }
            first.finish(&mut cycle, false);
            let next = f.page(family, &mut cycle, false);
            next.progress(family);
            next.finish(&mut cycle, true);
            f.refresh();
            let observed = f.observation(family);
            assert_eq!(observed.problem, Some(problem));
            assert!(observed.progress_age.is_some() && observed.coverage_age.is_none());
            assert_ne!(observed.check, Check::Ready);
            let late = Instant::now() + f.policy.timer_progress;
            let evidence = f.state.lock().unwrap().timers;
            assert_eq!(
                evidence.observe(Some(f.barrier), f.policy, late)[family as usize].check,
                Check::Unready
            );
            f.page(family, &mut cycle, true).finish(&mut cycle, false);
            f.page(family, &mut cycle, false).finish(&mut cycle, true);
            f.barrier.frontiers[family as usize] =
                TimerFrontier::First(Timestamp::from_millis(3_999));
            f.refresh();
            assert_eq!(f.observation(family).problem, Some(problem));
            f.barrier.frontiers[family as usize] = TimerFrontier::Empty;
            f.refresh();
            assert_eq!(f.observation(family).check, Check::Ready);
        }
    }
}
