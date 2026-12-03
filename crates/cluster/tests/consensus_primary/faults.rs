use cluster::consensus::driver::testing::Rule;
use raft::eraftpb::MessageType;
use std::sync::{Condvar, Mutex};
use storage::{ConsensusBackend, Key, Mutation, StorageError, Value};
use tokio::sync::Notify;

use super::*;

#[derive(Default)]
pub(super) struct PersistGate {
    entry: AtomicU64,
    entered: Notify,
    released: Mutex<bool>,
    release: Condvar,
}

struct Release<'a>(&'a PersistGate);

impl Drop for Release<'_> {
    fn drop(&mut self) {
        *self.0.released.lock().unwrap() = true;
        self.0.release.notify_one();
    }
}

pub(super) struct GatedStore {
    store: ConsensusFjallStore,
    gate: Option<Arc<PersistGate>>,
}

impl GatedStore {
    pub(super) fn new(store: ConsensusFjallStore, gate: Option<Arc<PersistGate>>) -> Self {
        Self { store, gate }
    }
}

impl ConsensusBackend for GatedStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.store.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.store.scan_from(prefix, start, limit)
    }

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        if let Some(gate) = &self.gate {
            let entry = gate.entry.load(Ordering::SeqCst);
            // Select the exact F2 entry, not a hard-state or projection write.
            if entry != 0 && batch.mutations().iter().any(|mutation| {
                matches!(mutation, Mutation::Put { key, .. }
                    if key.strip_prefix(b"\xf2switchyard/consensus\0\x02") == Some(entry.to_be_bytes().as_slice()))
            }) {
                gate.entered.notify_one();
                let (released, _) = gate.release.wait_timeout_while(
                    gate.released.lock().unwrap(), WAIT, |released| !*released
                ).unwrap();
                assert!(*released, "fixture failed to release the begun persistence call");
            }
        }
        self.store.apply(batch)
    }
}

fn reply(kind: MessageType, min_index: u64) -> Rule {
    Rule {
        peer: 1,
        kind,
        min_index,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_originals_clamp_one_primary_clock_and_read_waits_for_real_apply() {
    let mut graph = Graph::new(false).await;
    let result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(3);
        graph.elect(0).await;
        let baseline = graph.write(&router, create()).await.raft_index;
        for follower in &graph.controls[1..] {
            follower.hold(Some(reply(MessageType::MsgAppendResponse, baseline + 1)));
        }
        graph.clocks[0].set(2000);
        let ns = namespace();
        let (first, second) = tokio::join!(
            router.propose(&ns, queue(), send("first"), deadline()),
            async {
                wait_for("first persisted but uncommitted original", || {
                    graph.replicas[0].driver_status().observed_last == baseline + 1
                }).await;
                assert_eq!(graph.replicas[0].driver_status().observed_commit, baseline);
                assert_eq!(graph.clocks[0].samples(), 2);
                graph.clocks[0].set(1800);
                let second = router.propose(&ns, queue(), send("second"), deadline());
                tokio::pin!(second);
                tokio::select! {
                    outcome = &mut second => panic!("completed second before release: {outcome:?}"),
                    _ = wait_for("second persisted but uncommitted original", || {
                        graph.replicas[0].driver_status().observed_last == baseline + 2
                    }) => {}
                }
                assert_eq!(graph.replicas[0].driver_status().observed_commit, baseline);
                assert_eq!(graph.clocks[0].samples(), 3);
                graph.clocks[0].set(1000);
                assert!(matches!(
                    router.propose(&ns, queue(), send("regression"), deadline()).await,
                    Err(PrimaryError::ClockRegression { floor, now, allowed_millis: 500 })
                        if floor == Timestamp::from_millis(2000) && now == Timestamp::from_millis(1000)
                ));
                assert_eq!(graph.replicas[0].driver_status().observed_last, baseline + 2);
                graph.controls[0].pause_application(true);
                for follower in &graph.controls[1..] {
                    follower.release();
                }
                wait_for("durable quorum ahead of the paused application", || {
                    graph.replicas[0].driver_status().observed_commit == baseline + 2
                }).await;
                assert_eq!(graph.replicas[0].driver_status().applied, baseline);
                let confirmed = graph.replicas[0].driver_status().read_indexes_confirmed;
                let read = router.read(&ns, ready(), deadline());
                tokio::pin!(read);
                tokio::select! {
                    outcome = &mut read => panic!("read bypassed the applied-index wait: {outcome:?}"),
                    _ = wait_for("fresh ReadIndex consumed by the primary", || {
                        graph.replicas[0].driver_status().read_indexes_confirmed > confirmed
                    }) => {}
                }
                assert!(timeout(Duration::from_millis(100), &mut read).await.is_err());
                graph.controls[0].pause_application(false);
                let read = read.await.unwrap();
                assert_eq!(read.read_index, baseline + 2);
                assert_ready(read, &[1, 2]);
                second.await
            }
        );
        assert!(matches!(first.unwrap().outcome, IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })));
        assert!(matches!(second.unwrap().outcome, IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })));
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [4, 0, 0]);

        graph.clocks[0].set(2000);
        let peek = graph.write(&router, CommandKind::Peek {
            from_sequence: SequenceNumber::new(0), max_messages: 2, session: None,
        }).await;
        let IndexedApplyOutcome::Applied(CommandOutcome::Peeked(messages)) = peek.outcome else {
            panic!("expected both stored messages");
        };
        assert_eq!(messages.iter().map(|m| m.enqueued_at).collect::<Vec<_>>(), [Timestamp::from_millis(2000); 2]);
    }).catch_unwind().await;
    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutation_waits_past_its_read_index_and_timeout_before_admission_receipt_is_unknown() {
    let mut graph = Graph::new(false).await;
    let result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(3);
        graph.elect(0).await;
        graph.controls[0].block([3, 0, 0]);
        graph.controls[2].block([1, 0, 0]);
        let baseline = graph.write(&router, create()).await.raft_index;
        graph.controls[1].hold(Some(reply(MessageType::MsgAppendResponse, baseline + 1)));
        let ns = namespace();
        let (first, ()) = tokio::join!(
            router.propose(&ns, queue(), send("first"), deadline()),
            async {
                wait_for("first mutation's persisted follower acknowledgment is held", || {
                    graph.controls[1].held() > 0
                }).await;
                graph.controls[0].pause_application(true);
                let barrier = Rule { peer: 2, kind: MessageType::MsgHeartbeat, min_index: 0 };
                graph.controls[0].capture(Some(barrier));
                graph.controls[0].hold(Some(barrier));
                let second = router.propose(
                    &ns, queue(), send("lost-before-receipt"), Instant::now() + Duration::from_secs(5),
                );
                tokio::pin!(second);
                tokio::select! {
                    result = &mut second => panic!("mutation bypassed its fresh quorum: {result:?}"),
                    _ = wait_for("mutation's old-index ReadIndex heartbeat is held", || {
                        graph.controls[0].held() > 0
                    }) => {}
                }
                let heartbeat = graph.controls[0].captured().unwrap();
                assert!(!heartbeat.context.is_empty());
                assert_eq!(heartbeat.commit, baseline);

                graph.controls[1].release();
                wait_for("first mutation committed ahead of apply", || {
                    graph.replicas[0].driver_status().observed_commit == baseline + 1
                }).await;
                let status = graph.replicas[0].driver_status();
                assert_eq!(status.applied, baseline);
                graph.controls[0].release();
                tokio::select! {
                    result = &mut second => panic!("mutation completed before catching up: {result:?}"),
                    _ = wait_for("primary consumed proof for the old index", || {
                        graph.replicas[0].driver_status().read_indexes_confirmed > status.read_indexes_confirmed
                    }) => {}
                }
                assert!(timeout(Duration::from_millis(100), &mut second).await.is_err());
                assert_eq!(graph.clocks[0].samples(), 2);
                assert_eq!(graph.replicas[0].driver_status().observed_last, baseline + 1);

                let gate = &graph.persist_gate;
                let release = Release(gate);
                gate.entry.store(baseline + 2, Ordering::SeqCst);
                graph.controls[0].pause_application(false);
                tokio::select! {
                    result = &mut second => panic!("mutation never reached core admission: {result:?}"),
                    _ = gate.entered.notified() => {}
                }
                assert_eq!(graph.clocks[0].samples(), 3);
                assert_eq!(graph.replicas[0].driver_status().observed_last, baseline + 1);
                assert!(matches!(second.await, Err(PrimaryError::Unknown)));
                drop(release);
            }
        );
        assert!(matches!(first.unwrap().outcome, IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. })));
        wait_for("callerless original persisted and applied exactly once", || {
            graph.replicas[0].driver_status().applied >= baseline + 2
        }).await;
        assert_ready(router.read(&ns, ready(), deadline()).await.unwrap(), &[1, 2]);
        assert_eq!(graph.replicas[0].driver_status().observed_last, baseline + 2);
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [3, 0, 0]);
    }).catch_unwind().await;
    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_quorum_and_current_term_reject_minority_but_admitted_timeout_is_unknown() {
    let mut graph = Graph::new(false).await;
    let result = std::panic::AssertUnwindSafe(async {
        let router = graph.router(1);
        for follower in &graph.controls[1..] {
            follower.hold(Some(reply(MessageType::MsgAppendResponse, 1)));
        }
        graph.replicas[0].campaign().unwrap().wait().await.unwrap();
        wait_for("elected before current-term blank commit", || {
            let status = graph.replicas[0].driver_status();
            status.role == Role::Leader && status.observed_last == 1
        }).await;
        assert_eq!(graph.replicas[0].driver_status().observed_commit, 0);
        assert!(matches!(
            router.read(&namespace(), ready(), deadline()).await,
            Err(PrimaryError::Unavailable)
        ));
        for follower in &graph.controls[1..] {
            follower.release();
        }
        wait_for("current-term blank applied", || graph.replicas[0].driver_status().applied == 1).await;

        let created = graph.write(&router, create()).await;
        for follower in &graph.controls[1..] {
            follower.capture(Some(reply(MessageType::MsgHeartbeatResponse, 0)));
        }
        assert_ready(router.read(&namespace(), ready(), deadline()).await.unwrap(), &[]);
        let slot = graph.controls.iter().position(|control| control.captured().is_some()).unwrap();
        let old_ack = graph.controls[slot].captured().unwrap();
        assert_eq!(old_ack.term, created.term);
        assert!(!old_ack.context.is_empty());

        graph.controls[0].block([2, 3, 0]);
        let ns = namespace();
        let start = Instant::now() + Duration::from_millis(350);
        let (read, ()) = tokio::join!(router.read(&ns, ready(), start), async {
            wait_for("new read entered the isolated owner", || graph.replicas[0].status().originals == 1).await;
            let before = graph.replicas[0].driver_status().peer_events;
            assert!(graph.controls[slot].replay(old_ack));
            wait_for("old heartbeat response reached the actual core", || graph.replicas[0].driver_status().peer_events > before).await;
        });
        assert!(matches!(read, Err(PrimaryError::Unavailable)));
        let result = router.propose(
            &ns, queue(), send("minority"),
            Instant::now() + Duration::from_millis(350),
        ).await;
        assert!(matches!(result, Err(PrimaryError::Unavailable)));
        let status = graph.replicas[0].driver_status();
        assert_eq!((status.role, status.term, status.observed_last), (Role::Leader, created.term, created.raft_index));
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [1, 0, 0]);

        // Only voter 2 can acknowledge this write, establishing its durable
        // tail before it becomes the majority's election candidate.
        graph.controls[0].block([3, 0, 0]);
        graph.controls[2].block([1, 0, 0]);
        graph.clocks[0].set(4000);
        graph.controls[0].pause_application(true);
        let result = router.propose(
            &ns, queue(), send("committed-without-reply"),
            Instant::now() + Duration::from_secs(2),
        ).await;
        assert!(matches!(result, Err(PrimaryError::Unknown)));
        let status = graph.replicas[0].driver_status();
        assert_eq!(status.observed_commit, created.raft_index + 1);
        assert_eq!(status.applied, created.raft_index);
        assert_eq!(graph.replicas[1].driver_status().observed_last, status.observed_commit);
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [2, 0, 0]);
        graph.controls[0].pause_application(false);
        assert_ready(router.read(&ns, ready(), deadline()).await.unwrap(), &[1]);

        // Retain the original ingress's stale leader view while the real
        // majority elects voter 2. Expire peer leases with explicit local ticks.
        graph.controls[0].block([2, 3, 0]);
        graph.controls[1].block([1, 3, 0]);
        graph.controls[2].block([1, 2, 0]);
        for replica in &graph.replicas[1..] {
            for _ in 0..10 {
                replica.tick().unwrap().wait().await.unwrap();
            }
            wait_for("drained isolated vote traffic", || replica.driver_status().pending_outbound == 0).await;
        }
        for follower in &graph.controls[1..] {
            follower.block([1, 0, 0]);
        }
        graph.elect(1).await;
        assert_eq!(graph.replicas[0].driver_status().role, Role::Leader);
        let read = router.read(&ns, ready(), deadline()).await.unwrap();
        assert!(read.term > created.term);
        assert_ready(read, &[1]);
        graph.clocks[1].set(3800);
        assert!(matches!(
            graph.write(&router, send("after-failover")).await.outcome,
            IndexedApplyOutcome::Applied(CommandOutcome::Sent { sequence }) if sequence == SequenceNumber::new(2)
        ));
        assert_eq!(graph.clocks.each_ref().map(Clock::samples), [2, 1, 0]);
        assert_ready(router.read(&ns, ready(), deadline()).await.unwrap(), &[1, 2]);
    }).catch_unwind().await;
    graph.finish().await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
