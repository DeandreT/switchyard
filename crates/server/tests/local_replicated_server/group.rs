//! Only ordinary three-voter exercises in this libtest process queue here.

use std::{
    io::{self, Write},
    time::Duration,
};

use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::timeout,
};

use super::Result;

static GROUP: Semaphore = Semaphore::const_new(1);
// Allow four predecessors, including publication's separate observation and drain phases.
const QUEUE_WAIT: Duration = Duration::from_secs(600);

#[derive(Debug)]
pub(super) enum Group {
    Follower,
    Restart,
    WrongVoter,
    Renewal,
    Publication,
}

pub(super) struct Guard<'a, W: Write> {
    _permit: SemaphorePermit<'a>,
    group: Group,
    receipts: W,
}

impl<W: Write> Drop for Guard<'_, W> {
    fn drop(&mut self) {
        // Fields drop after this receipt, so the next owner cannot log first.
        let _ = writeln!(
            self.receipts,
            "native group={:?} permit=released",
            self.group
        );
    }
}

impl Group {
    // Bind first in the test so fixture teardown and Process::drop run before release.
    pub(super) async fn acquire(self) -> Result<Guard<'static, io::Stderr>> {
        self.wait(&GROUP, io::stderr()).await
    }

    async fn wait<W: Write>(self, queue: &Semaphore, mut receipts: W) -> Result<Guard<'_, W>> {
        let permit = timeout(QUEUE_WAIT, queue.acquire())
            .await
            .map_err(|_| "three-voter fixture queue timed out before setup")??;
        let _ = writeln!(receipts, "native group={self:?} permit=acquired");
        Ok(Guard {
            _permit: permit,
            group: self,
            receipts,
        })
    }
}

#[tokio::test(start_paused = true)]
async fn contenders_wait_in_arrival_order() -> Result {
    let group = Semaphore::new(1);
    let held = Group::Follower.wait(&group, io::sink()).await?;
    let first = Group::Restart.wait(&group, io::sink());
    let second = Group::WrongVoter.wait(&group, io::sink());
    tokio::pin!(first, second);
    tokio::select! {
        biased;
        _ = &mut first => panic!("first bypassed holder"),
        _ = &mut second => panic!("second bypassed holder"),
        () = std::future::ready(()) => {}
    }
    drop(held);
    let next = tokio::select! {
        biased;
        _ = &mut second => panic!("second bypassed first"),
        permit = &mut first => permit?,
    };
    drop(next);
    drop(second.await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn queue_timeout_precedes_setup() -> Result {
    let group = Semaphore::new(1);
    let _held = Group::Publication.wait(&group, io::sink()).await?;
    let mut receipts = Vec::new();
    let began = tokio::time::Instant::now();
    let result: Result = async {
        let _permit = Group::Renewal.wait(&group, &mut receipts).await?;
        panic!("setup reached while occupied")
    }
    .await;
    // Tokio rounds timer deadlines to millisecond ticks.
    assert!((QUEUE_WAIT..=QUEUE_WAIT + Duration::from_millis(1)).contains(&began.elapsed()));
    assert!(receipts.is_empty());
    assert_eq!(
        result.unwrap_err().to_string(),
        "three-voter fixture queue timed out before setup"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn error_releases_after_cleanup() {
    struct Cleanup<'a>(&'a Semaphore);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            assert_eq!(self.0.available_permits(), 0);
        }
    }
    let group = Semaphore::new(1);
    let mut receipts = Vec::new();
    let result: Result = async {
        let _permit = Group::WrongVoter.wait(&group, &mut receipts).await?;
        let _cleanup = Cleanup(&group);
        Err("fixture failed".into())
    }
    .await;
    assert_eq!(result.unwrap_err().to_string(), "fixture failed");
    assert_eq!(
        receipts,
        b"native group=WrongVoter permit=acquired\nnative group=WrongVoter permit=released\n"
    );
    assert!(group.try_acquire().is_ok());
}
