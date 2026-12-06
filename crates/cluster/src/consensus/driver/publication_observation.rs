//! Fixture-only trace credits. Exhaustion drops observations, never work.

use std::sync::atomic::{AtomicUsize, Ordering};

const MAX_EVENTS: usize = 128;
static EVENTS: AtomicUsize = AtomicUsize::new(0);

pub(super) fn record() -> bool {
    if !tracing::enabled!(target: "switchyard_publication", tracing::Level::DEBUG) {
        return false;
    }
    match EVENTS.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
        (count <= MAX_EVENTS).then_some(count + 1)
    }) {
        Ok(MAX_EVENTS) => {
            tracing::debug!(target: "switchyard_publication", event = "observation_limit");
            false
        }
        Ok(_) => true,
        Err(_) => false,
    }
}
