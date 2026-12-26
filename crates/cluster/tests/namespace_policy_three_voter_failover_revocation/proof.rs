use std::sync::{Arc, Mutex};

use cluster::consensus::driver::DriverStatus;
use serde_json::{Value, json};
use tracing::{Event, Metadata, Subscriber, field};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

use super::{Control, Process, Result};

#[derive(Clone, Default)]
pub(super) struct Capture(Arc<Mutex<Option<Vec<Value>>>>);

impl Capture {
    pub(super) fn install() -> Self {
        // Each voter runs alone in a fresh process. Include spawned exchanges
        // and driver threads, even if they don't inherit a task dispatcher.
        let capture = Self::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(capture.clone()),
        )
        .expect("install voter observations");
        capture
    }

    pub(super) fn begin(&self) {
        *self.0.lock().unwrap() = Some(Vec::new());
    }

    pub(super) fn events(&self) -> Option<Vec<Value>> {
        self.0.lock().unwrap().take()
    }
}

impl<S: Subscriber> Layer<S> for Capture {
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        metadata.target() == "switchyard_policy_forward"
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut window = self.0.lock().unwrap();
        let Some(events) = window.as_mut() else {
            return;
        };
        // More than either expected sequence already fails exact equality.
        if events.len() < 12 {
            let mut fields = Fields(json!({}));
            event.record(&mut fields);
            events.push(fields.0);
        }
    }
}

struct Fields(Value);

impl field::Visit for Fields {
    fn record_str(&mut self, field: &field::Field, value: &str) {
        if field.name() == "stage" {
            self.0["stage"] = json!(value);
        }
    }

    fn record_u64(&mut self, field: &field::Field, value: u64) {
        if matches!(field.name(), "peer" | "term") {
            self.0[field.name()] = json!(value);
        }
    }

    fn record_bool(&mut self, field: &field::Field, value: bool) {
        if field.name() == "consumed" {
            self.0["consumed"] = json!(value);
        }
    }

    fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {}
}

pub(super) fn route(id: u64, status: DriverStatus) -> Value {
    json!({
        "id": id, "role": format!("{:?}", status.role), "term": status.term,
        "leader": status.leader_id, "generation": status.route_generation,
    })
}

pub(super) async fn regrant(
    owner: &mut Process,
    caller: &mut Process,
    term: u64,
    revision: u64,
    alice_id: u64,
) -> Result<Value> {
    let armed = owner.call(&Control::LoseNextReply).await?;
    if armed["armed"] != true {
        return Err("missing owner fault acknowledgement".into());
    }
    let attempt = caller
        .call(&Control::RegrantWithLostReply { revision, alice_id })
        .await;
    // Collect both ends before asserting anything about the returned error.
    // A consumed reply is recorded synchronously before the socket closes.
    let status = owner.call(&Control::Status).await;
    let unavailable = json!("control failed");
    let attempt = attempt.as_ref().unwrap_or(&unavailable);
    let status = status.as_ref().unwrap_or(&unavailable);
    let leader = owner.id;
    let follower = caller.id;
    let stable = |before: &Value, after: &Value, id: u64, role: &str| {
        before == after
            && before["id"] == id
            && before["role"] == role
            && before["term"] == term
            && before["leader"] == leader
    };
    let expected = ["route", "ready", "write_start", "write_complete", "closed"]
        .map(|stage| json!({"stage": stage, "peer": leader}));
    let evidence = || format!("term={term} armed={armed} caller={attempt} owner={status}");
    if !stable(&armed["route"], &status["route"], leader, "Leader")
        || !stable(&attempt["before"], &attempt["after"], follower, "Follower")
        || attempt["outcome"] != "Unknown"
        || attempt["delta"] != 1
        || attempt["events"] != json!(expected)
        || status["events"]
            != json!([
                {"stage": "received_request", "peer": follower},
                {"stage": "applied", "peer": follower, "term": term, "consumed": true}
            ])
    {
        return Err(format!(
            "expected Unknown after one forward and applied reply loss: {}",
            evidence()
        )
        .into());
    }
    caller
        .call(&Control::VerifyRegrant { revision, alice_id })
        .await
        .map_err(|_| format!("regrant verification failed: {}", evidence()).into())
}
