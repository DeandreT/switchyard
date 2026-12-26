use std::sync::{Arc, Mutex};

use cluster::consensus::driver::DriverStatus;
use serde_json::{Value, json};
use tracing::{Event, Metadata, Subscriber, field};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

use super::{Control, PrimaryError, Process, Result};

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

pub(super) fn snapshot(id: u64, status: DriverStatus) -> Value {
    let (last, commit, applied) = (status.observed_last, status.observed_commit, status.applied);
    let mut view = route(id, status);
    view["last"] = json!(last);
    view["commit"] = json!(commit);
    view["applied"] = json!(applied);
    view
}

// The driver observes the leader after persisting Ready, including Raft's
// election blank. No application writes run in either election window, so
// draining that leader's entire tail beyond the known prefix covers its blank
// even after intervening elections. This sequences the fixture only: every
// operation still needs the real router and fresh quorum.
pub(super) fn elected(
    id: u64,
    leader: &Value,
    follower: &Value,
    previous_term: u64,
    prefix: u64,
) -> Option<u64> {
    let term = leader["term"].as_u64()?;
    let last = leader["last"].as_u64()?;
    (term > previous_term
        && leader["id"] == id
        && leader["role"] == "Leader"
        && leader["leader"] == id
        && follower["role"] == "Follower"
        && follower["leader"] == id
        && follower["term"] == term
        && last > prefix
        && leader["commit"] == last
        && leader["applied"] == last)
        .then_some(term)
}

#[derive(serde::Serialize)]
pub(super) enum Operation {
    Bootstrap,
    EnrollAdmin,
    EnrollFirstOperational,
    EnrollSecondOperational,
    CreateQueue,
    FirstRetainedSend,
    Revoke,
}

pub(super) fn refusal(
    operation: Operation,
    error: &PrimaryError,
    before: Value,
    after: Value,
    delta: u64,
    events: Option<Vec<Value>>,
) -> Value {
    let status = match error {
        PrimaryError::PlacementMismatch => "PlacementMismatch",
        PrimaryError::WrongNamespace => "WrongNamespace",
        PrimaryError::Unavailable => "Unavailable",
        PrimaryError::Unknown => "Unknown",
        PrimaryError::ClockRegression { .. } => "ClockRegression",
        PrimaryError::InvalidCommand(_) => "InvalidCommand",
        PrimaryError::UnstagedReceiveDelete => "UnstagedReceiveDelete",
        PrimaryError::InvalidRead => "InvalidRead",
        PrimaryError::Read(_) => "Read",
        PrimaryError::Catalog(_) => "Catalog",
        PrimaryError::Policy(_) => "Policy",
    };
    json!({"operation": operation, "status": status, "before": before, "after": after,
           "forward_delta": delta, "events": events})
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

#[test]
fn election_requires_applied_term_opening_entry() {
    let mut leader = snapshot(
        3,
        DriverStatus {
            role: super::Role::Leader,
            leader_id: 3,
            term: 5,
            observed_last: 8,
            observed_commit: 8,
            applied: 8,
            ..Default::default()
        },
    );
    let follower = snapshot(
        2,
        DriverStatus {
            role: super::Role::Follower,
            leader_id: 3,
            term: 5,
            ..Default::default()
        },
    );
    let ready = |l: &Value, f: &Value| elected(3, l, f, 4, 8);
    assert_eq!(ready(&leader, &follower), None);
    leader["last"] = json!(9);
    assert_eq!(ready(&leader, &follower), None);
    leader["commit"] = json!(9);
    assert_eq!(ready(&leader, &follower), None);
    leader["applied"] = json!(9);
    assert_eq!(ready(&leader, &follower), Some(5));
    assert_eq!(elected(3, &leader, &follower, 5, 8), None);
    leader["last"] = json!(10);
    assert_eq!(ready(&leader, &follower), None);
    leader["last"] = json!(9);
    for (key, value) in [
        ("term", json!(4)),
        ("leader", json!(1)),
        ("role", json!("Candidate")),
    ] {
        let mut stale = follower.clone();
        stale[key] = value.clone();
        assert_eq!(ready(&leader, &stale), None);
        let mut stale = leader.clone();
        stale[key] = value;
        assert_eq!(ready(&stale, &follower), None);
    }
    let mut initial = leader;
    let mut peer = follower;
    initial["term"] = json!(0);
    peer["term"] = json!(0);
    assert_eq!(elected(3, &initial, &peer, 0, 0), None);
}

#[test]
fn refusal_identifies_only_the_failed_mutation() {
    use Operation::*;
    let before = snapshot(2, DriverStatus::default());
    let after = snapshot(
        2,
        DriverStatus {
            term: 3,
            ..Default::default()
        },
    );
    let events = vec![json!({"stage":"route","peer":1})];
    for (op, label) in [
        (Bootstrap, "Bootstrap"),
        (EnrollAdmin, "EnrollAdmin"),
        (EnrollFirstOperational, "EnrollFirstOperational"),
        (EnrollSecondOperational, "EnrollSecondOperational"),
        (CreateQueue, "CreateQueue"),
        (FirstRetainedSend, "FirstRetainedSend"),
        (Revoke, "Revoke"),
    ] {
        let report = refusal(
            op,
            &PrimaryError::Unavailable,
            before.clone(),
            after.clone(),
            1,
            Some(events.clone()),
        );
        assert_eq!(
            report,
            json!({
                "operation": label, "status": "Unavailable", "before": before,
                "after": after, "forward_delta": 1, "events": events,
            })
        );
    }
    let error = PrimaryError::Policy(super::PolicyAdminError::Unauthenticated);
    let report = refusal(Revoke, &error, before, after, 0, None);
    assert_eq!(report["status"], "Policy");
    assert!(!report.to_string().contains("Unauthenticated"));
}
