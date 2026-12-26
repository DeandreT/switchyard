use super::*;
use crate::consensus::driver::{application::ApplicationError, primary::ReadValue};
use std::{
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

type Attempt = Pin<Box<dyn Future<Output = Result<Answer, AttemptError>> + Send>>;
type Reservation = Result<Credit, ApplicationError>;
type Outcome = (Poll<Result<Answer, AttemptError>>, Reservation);

#[derive(Clone, Copy)]
enum Case {
    Read,
    Observe,
    Reroute,
    Refuse,
}

impl Case {
    fn start(self, handle: &ApplicationHandle, term: u64) -> Attempt {
        let handle = handle.clone();
        Box::pin(async move {
            let deadline = Instant::now() + Duration::from_secs(60);
            let (work, term) = match self {
                Self::Read => (Work::Read(ReadQuery::LastAppliedTime), term),
                Self::Observe => (Work::Observe, term),
                Self::Reroute => (Work::Observe, term + 1),
                Self::Refuse => (Work::Mutate(Arc::from([])), term),
            };
            attempt(&handle, work, term, deadline).await
        })
    }

    fn reserve(self, handle: &ApplicationHandle) -> Reservation {
        match self {
            Self::Observe | Self::Reroute => handle.reserve_observation(),
            Self::Read | Self::Refuse => handle.reserve_original(),
        }
    }

    fn check_charged(self, handle: &ApplicationHandle) {
        assert!(matches!(self.reserve(handle), Err(ApplicationError::Busy)));
        let independent = match self {
            Self::Observe | Self::Reroute => handle.reserve_original(),
            Self::Read | Self::Refuse => handle.reserve_observation(),
        };
        drop(independent.unwrap());
    }
}

struct Inline {
    attempt: Mutex<Option<Attempt>>,
    handle: ApplicationHandle,
    case: Case,
    outcome: Mutex<Option<Outcome>>,
}

impl Wake for Inline {
    fn wake(self: Arc<Self>) {
        if let Some(mut attempt) = self.attempt.lock().unwrap().take() {
            // Tokio calls this inside send. Keep the future alive through the
            // next reservation and assert outside the guarded owner turn.
            let result = attempt
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            let next = self.case.reserve(&self.handle);
            *self.outcome.lock().unwrap() = Some((result, next));
        }
    }
}

fn consume_inline(case: Case) {
    let (handle, term, mut serve) = ApplicationHandle::primary_fixture();
    let mut attempt = case.start(&handle, term);
    let inline = Arc::new(Inline {
        attempt: Mutex::new(None),
        handle: handle.clone(),
        case,
        outcome: Mutex::new(None),
    });
    let waker = Waker::from(inline.clone());
    assert!(
        attempt
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    case.check_charged(&handle);
    *inline.attempt.lock().unwrap() = Some(attempt);
    serve();
    let (result, next) = inline
        .outcome
        .lock()
        .unwrap()
        .take()
        .expect("synchronous wake");
    match (case, result) {
        (Case::Read, Poll::Ready(Ok(Answer::Read(read)))) => {
            assert_eq!(
                (read.term, read.read_index, read.applied_index),
                (term, 1, 1)
            );
            assert_eq!(
                read.value,
                ReadValue::LastAppliedTime(Timestamp::UNIX_EPOCH)
            );
        }
        (Case::Observe, Poll::Ready(Ok(Answer::Observation(sample)))) => {
            assert_eq!(
                (sample.term, sample.read_index, sample.applied),
                (term, 1, 1)
            );
        }
        (Case::Reroute, Poll::Ready(Err(AttemptError::Reroute)))
        | (
            Case::Refuse,
            Poll::Ready(Err(AttemptError::Terminal(PrimaryError::InvalidCommand(_)))),
        ) => {}
        _ => panic!("unexpected primary reply during send"),
    }
    let next = next.expect("same slot available inside wake");
    case.check_charged(&handle);
    drop(next);
    drop(case.reserve(&handle).unwrap());
}

#[tokio::test]
async fn read_consumed_inside_send() {
    consume_inline(Case::Read);
}

#[tokio::test]
async fn observation_consumed_inside_send() {
    consume_inline(Case::Observe);
}

#[tokio::test]
async fn reroute_consumed_inside_send() {
    consume_inline(Case::Reroute);
}

#[tokio::test]
async fn refusal_consumed_inside_send() {
    consume_inline(Case::Refuse);
}

#[tokio::test]
async fn unread_replies_and_cancelled_work_retain_their_own_slot() {
    let (handle, term, mut serve) = ApplicationHandle::primary_fixture();
    for case in [Case::Read, Case::Observe, Case::Reroute, Case::Refuse] {
        let mut cx = Context::from_waker(Waker::noop());
        let mut unread = case.start(&handle, term);
        assert!(unread.as_mut().poll(&mut cx).is_pending());
        serve();
        case.check_charged(&handle);
        drop(unread);
        let mut cancelled = case.start(&handle, term);
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        case.check_charged(&handle);
        serve();
        let next = case.reserve(&handle).unwrap();
        case.check_charged(&handle);
        drop(next);
    }
}
