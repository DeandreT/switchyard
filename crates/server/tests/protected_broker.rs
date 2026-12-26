//! The protected router can select the leader in process even with follower
//! ingress. Wire forwarding and lost replies remain outside this fixture.

#![recursion_limit = "256"]

#[path = "../../cluster/tests/raft_tls/authority.rs"]
#[expect(dead_code, reason = "the shared CA also builds ordinary Raft profiles")]
mod authority;
#[path = "../../cluster/src/consensus/driver/application/protected/tests/endpoints.rs"]
mod endpoints;
#[path = "../src/test_deadline.rs"]
mod test_deadline;

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use amqp::{Body, Message, Properties, encode_message};
use cluster::{
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverOptions, Role,
            application::protected::{
                RotatingProviderVoterStore,
                replica::{
                    VoterInput,
                    primary::{self, Control},
                },
            },
            primary::{MAX_READY_SEQUENCES, PrimaryClock, PrimaryError},
        },
    },
    transport::{RAFT_ALPN, VoterPlacement},
};
use domain::{
    BrokerError, CommandKind, CommandOutcome, DurableProposalError, EntityBinding,
    EntityBindingKind, EntityPath, LockToken, MessageContent, NamespaceName, QueueConfig,
    ReceiveMode, SequenceNumber, Timestamp, index_encoding::IndexSecret,
};
use server::{Broker, BrokerHandle, ProposeError, RequestControl, SubmitError};
use storage::encryption::{FixtureKeyOperations, WrappingKey};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::{Instant, sleep, timeout},
};
use tracing::Instrument;

fn transfer(id: &str, group: Option<&str>) -> Vec<u8> {
    encode_message(
        &Message::builder()
            .properties(Properties {
                message_id: Some(id.to_owned().into()),
                group_id: group.map(str::to_owned),
                ..Default::default()
            })
            .body(Body::Data(vec![id.as_bytes().to_vec().into()]))
            .build(),
    )
    .unwrap()
}

fn send(content: MessageContent) -> CommandKind {
    CommandKind::SendContent { content }
}

// One tick source after election. A frontier joins the next tick that starts
// after its request, even if an earlier tick is still in flight.
struct LeaderHeartbeats {
    fence: mpsc::Sender<oneshot::Sender<()>>,
    stop: oneshot::Sender<()>,
    worker: JoinSet<()>,
}

impl LeaderHeartbeats {
    fn start(leader: &Control) -> Self {
        let leader = leader.clone();
        let term = leader.driver_status().term;
        let (fence, mut fences) = mpsc::channel::<oneshot::Sender<()>>(1);
        let (stop, mut stopped) = oneshot::channel();
        let mut worker = JoinSet::new();
        worker.spawn(async move {
            let period = DriverOptions::default().tick_interval.unwrap();
            let check = || {
                let s = leader.driver_status();
                assert_eq!(
                    (s.role, s.leader_id, s.term),
                    (Role::Leader, leader.id(), term)
                );
            };
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return,
                    _ = sleep(period) => {}
                }
                let pending = fences.try_recv().ok();
                check();
                let mut tick = leader.tick().expect("admit leader tick");
                timeout(test_deadline::WAIT, tick.wait())
                    .await
                    .expect("leader tick deadline")
                    .expect("complete leader tick");
                check();
                if let Some(done) = pending {
                    done.send(()).expect("frontier dropped");
                }
            }
        });
        Self {
            fence,
            stop,
            worker,
        }
    }

    async fn next_tick(&self) {
        let (done, receipt) = oneshot::channel();
        self.fence.try_send(done).expect("one frontier at a time");
        receipt.await.expect("leader heartbeat stopped");
    }

    async fn finish(mut self) {
        let stopped = self.stop.send(());
        timeout(test_deadline::WAIT, self.worker.join_next())
            .await
            .expect("heartbeat shutdown deadline")
            .unwrap()
            .expect("leader heartbeats");
        stopped.expect("heartbeat worker stopped early");
    }
}

struct Group {
    heartbeats: LeaderHeartbeats,
    voters: [Control; 3],
    tasks: JoinSet<()>,
    leader: usize,
    stamps: [Arc<AtomicU64>; 3],
    broker: Broker,
}

impl Group {
    async fn start(
        owners: [primary::Owner; 3],
        leader: usize,
        stamps: [Arc<AtomicU64>; 3],
    ) -> Self {
        let mut tasks = JoinSet::new();
        let voters = owners.map(|(mut peer, control)| {
            tasks.spawn(async move {
                let report = peer.run().await;
                assert_eq!(
                    (report.panics, report.cancelled, report.listener_errors),
                    (0, 0, 0)
                );
                peer.finish().await;
                assert!(peer.error().is_none(), "{:?}", peer.error());
            });
            control
        });
        let elected = &voters[leader];
        let before = elected.driver_status().observed_last;
        elected.campaign().unwrap().wait().await.unwrap();
        // Protected owners have no automatic Raft timer. Pace heartbeats
        // independently of the broker's request budget and logical clocks.
        while elected.driver_status().role != Role::Leader
            || elected.status().applied_raft <= before
            || voters
                .iter()
                .any(|v| v.driver_status().leader_id != elected.id())
        {
            Self::heartbeat(elected).await;
        }
        assert_eq!(voters[2].driver_status().role, Role::Follower);
        let router = primary::router([&voters[2], &voters[0], &voters[1]]).unwrap();
        let broker = Broker::spawn_replicated(router, Handle::current());
        Self {
            heartbeats: LeaderHeartbeats::start(elected),
            voters,
            tasks,
            leader,
            stamps,
            broker,
        }
    }

    async fn heartbeat(leader: &Control) {
        leader.tick().unwrap().wait().await.unwrap();
        sleep(DriverOptions::default().tick_interval.unwrap()).await;
    }

    async fn frontier(&self) -> (u64, u64) {
        let leader = &self.voters[self.leader];
        self.heartbeats.next_tick().await;
        let driver = leader.driver_status();
        assert_eq!(driver.role, Role::Leader);
        assert_eq!(driver.observed_last, driver.observed_commit);
        let app = leader.status();
        assert_eq!(app.applied_raft, driver.observed_last);
        (app.applied_raft, app.applied_ordinal)
    }

    async fn indexed_refusal(
        &self,
        phase: &'static str,
        binding: &EntityBinding,
        kind: CommandKind,
        error: BrokerError,
    ) {
        let (index, ordinal) = self.frontier().await;
        let (command, sequence) = match &kind {
            CommandKind::Complete { sequence, .. } => ("Complete", Some(*sequence)),
            CommandKind::SendContent { .. } => ("SendContent", None),
            _ => panic!("unexpected refusal command"),
        };
        let handle = self.broker.handle();
        let started = Instant::now();
        let actual = handle.submit_bound(binding.clone(), kind).await;
        if !matches!(&actual, Err(SubmitError::Propose(ProposeError::Broker(e))) if e == &error) {
            let elapsed = started.elapsed();
            // Never format a command, lock token or successful delivery.
            let result = match &actual {
                Ok(CommandOutcome::Completed) => "Completed".to_owned(),
                Ok(CommandOutcome::Sent { sequence }) => format!("Sent({sequence:?})"),
                Ok(_) => "other success".to_owned(),
                Err(SubmitError::BrokerStopped) => "BrokerStopped".to_owned(),
                Err(SubmitError::Propose(ProposeError::Primary(e))) => match e {
                    PrimaryError::Unavailable
                    | PrimaryError::Unknown
                    | PrimaryError::ClockRegression { .. } => format!("Primary({e:?})"),
                    PrimaryError::InvalidCommand(_) => "Primary(InvalidCommand)".to_owned(),
                    _ => "other primary error".to_owned(),
                },
                Err(SubmitError::Propose(ProposeError::Broker(e))) => match e {
                    BrokerError::LockTokenMismatch { .. }
                    | BrokerError::MessageNotFound { .. }
                    | BrokerError::MessageNotLocked { .. }
                    | BrokerError::LockExpired { .. }
                    | BrokerError::SessionNotSupported => format!("Broker({e:?})"),
                    _ => "other broker error".to_owned(),
                },
                Err(SubmitError::Propose(_)) => "other proposal error".to_owned(),
            };
            let voters = self
                .voters
                .each_ref()
                .map(|v| (v.id(), v.status(), v.driver_status()));
            let stamps = self.stamps.each_ref().map(|s| s.load(Ordering::Relaxed));
            panic!(
                "{phase} {command} sequence={sequence:?} expected Broker({error:?}), got {result}; \
                 elapsed={elapsed:?} frontier=({index}, {ordinal}) voters={voters:?} stamps={stamps:?}"
            );
        }
        assert_eq!(self.frontier().await, (index + 1, ordinal + 1));
    }

    async fn finish(mut self, initial: u64, mutations: u64) -> u64 {
        let (index, ordinal) = self.frontier().await;
        assert_eq!(ordinal, initial + mutations);
        for (slot, stamps) in self.stamps.iter().enumerate() {
            assert_eq!(
                stamps.load(Ordering::SeqCst),
                if slot == self.leader { mutations } else { 0 }
            );
        }
        while self.voters.iter().any(|v| v.status().applied_raft < index) {
            self.heartbeats.next_tick().await;
        }
        let broker = self.broker;
        spawn_blocking(move || drop(broker)).await.unwrap();
        self.heartbeats.finish().await;
        for voter in &self.voters {
            assert_eq!(voter.status().applied_ordinal, ordinal);
            voter.retire();
        }
        while let Some(result) = self.tasks.join_next().await {
            result.unwrap();
        }
        assert!(self.voters.iter().all(|v| v.driver_status().finished));
        ordinal
    }
}

async fn rejected_before_append(group: &Group, binding: &EntityBinding) {
    let handle = group.broker.handle();
    let ns = binding.namespace().clone();
    let before = group.frontier().await;
    let invalid = Err(SubmitError::Propose(ProposeError::Primary(
        PrimaryError::InvalidRead,
    )));
    assert_eq!(
        handle
            .ready_sequences(
                ns.clone(),
                binding.target().clone(),
                MAX_READY_SEQUENCES + 1
            )
            .await,
        invalid
    );
    assert_eq!(
        handle
            .ready_sequences(ns, EntityPath::new("other").unwrap(), 1)
            .await,
        invalid
    );
    let timer = handle.clone();
    spawn_blocking(move || {
        assert!(matches!(
            timer.queues_after_blocking(None, 1),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::InvalidRead
            )))
        ));
        assert!(matches!(
            timer.last_applied_blocking(),
            Err(SubmitError::Propose(ProposeError::Primary(
                PrimaryError::InvalidRead
            )))
        ));
    })
    .await
    .unwrap();
    assert_eq!(
        handle
            .submit_bound(
                binding.clone(),
                CommandKind::Receive {
                    mode: ReceiveMode::ReceiveAndDelete,
                    lock_duration_millis: None,
                    session: None,
                }
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::InvalidCommand(DurableProposalError::InvalidAuthority)
        )))
    );
    assert_eq!(
        handle
            .submit_bound_with_control(
                binding.clone(),
                send(MessageContent::AmqpTextIds(transfer("expired", None))),
                RequestControl::with_deadline(Instant::now()),
            )
            .await,
        Err(SubmitError::Propose(ProposeError::Primary(
            PrimaryError::Unavailable
        )))
    );
    assert_eq!(group.frontier().await, before);
}

async fn peek(
    group: &Group,
    phase: &'static str,
    handle: &BrokerHandle,
    binding: &EntityBinding,
    sequence: SequenceNumber,
    bytes: &[u8],
) -> LockToken {
    // Passive samples only: frontier() would tick the owner before admission.
    let snapshot = || {
        group
            .voters
            .each_ref()
            .map(|voter| (voter.id(), voter.status(), voter.driver_status()))
    };
    let stamps = || {
        group
            .stamps
            .each_ref()
            .map(|count| count.load(Ordering::Relaxed))
    };
    let before = snapshot();
    let stamps_before = stamps();
    let CommandOutcome::Received(Some(delivery)) = handle
        .submit_bound(
            binding.clone(),
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: Some(60_000),
                session: None,
            },
        )
        .instrument(tracing::debug_span!(
            target: "switchyard_receipt", "protected_peek_lock", phase, ?sequence
        ))
        .await
        .unwrap_or_else(|error| {
            let after = snapshot();
            let stamps_after = stamps();
            panic!(
                "{phase} PeekLock expected {sequence:?}: {error:?}; \
                 before={before:?} stamps={stamps_before:?}; \
                 error={after:?} stamps={stamps_after:?}"
            )
        })
    else {
        panic!("{phase} PeekLock expected a locked delivery for {sequence:?}");
    };
    assert_eq!(delivery.sequence, sequence);
    assert_eq!(delivery.enqueued_at, Timestamp::from_millis(100));
    assert_eq!(delivery.session_id, None);
    assert_eq!(delivery.envelope.unwrap().as_bytes(), bytes);
    delivery.lock.unwrap().token
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_broker_preserves_settlement_and_grouped_content_across_restart() {
    timeout(test_deadline::WAIT, exercise())
        .await
        .expect("protected broker deadline");
}

async fn exercise() {
    let leases = endpoints::reserve();
    let ids = [1, 2, 3];
    let ns = NamespaceName::new("tenant").unwrap();
    let queue = EntityPath::new("orders").unwrap();
    let identity = ConsensusIdentity::new(
        "protected-broker".into(),
        "retained".into(),
        ns.clone(),
        std::array::from_fn(|i| Voter {
            id: ids[i],
            endpoint: endpoints::address(&leases[i]),
        }),
    )
    .unwrap();
    let placement = VoterPlacement::new(identity, ids.map(authority::voter)).unwrap();
    let ca = authority::Authority::new();
    let roots = ids.map(|_| tempfile::tempdir().unwrap());
    let paths = roots
        .each_ref()
        .map(|root| root.path().canonicalize().unwrap());
    let keys = ids.map(|_| BTreeMap::from([(2, WrappingKey::generate(2).unwrap())]));
    let operations = keys.each_ref().map(FixtureKeyOperations);
    let index = Arc::new(IndexSecret::generate(7).unwrap());
    let input = |i: usize| VoterInput {
        id: ids[i],
        store: RotatingProviderVoterStore {
            path: &paths[i],
            active: 2,
            operations: &operations[i],
            index: index.clone(),
        },
        server: ca.server(
            ids[i],
            authority::voter(ids[i]).server_dns,
            vec![RAFT_ALPN.to_vec()],
        ),
        client: ca.client(&ca, ids[i], false, vec![RAFT_ALPN.to_vec()]),
    };
    let clocks = |stamps: &[Arc<AtomicU64>; 3]| {
        std::array::from_fn(|i| {
            PrimaryClock::new(move || Timestamp::from_millis(100 + i as u64), 0)
                .with_stamp_counter(stamps[i].clone())
        })
    };
    let stamps = Default::default();
    let owners = primary::bootstrap(
        placement.clone(),
        queue.clone(),
        [0, 1, 2].map(input),
        clocks(&stamps),
    )
    .await
    .unwrap();
    let group = Group::start(owners, 0, stamps).await;
    let handle = group.broker.handle();
    assert_eq!(
        handle
            .submit(
                ns.clone(),
                queue.clone(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                }
            )
            .await
            .unwrap(),
        CommandOutcome::QueueCreated
    );
    let binding = handle.bind_entity(ns.clone(), queue.clone()).await.unwrap();
    assert_eq!(binding.kind(), EntityBindingKind::Queue);
    assert_eq!(binding.generation(), 1);
    assert_eq!(binding.target(), &queue);
    rejected_before_append(&group, &binding).await;
    let plain = transfer("settled", None);
    let grouped = transfer("retained", Some("north"));
    let [one, two] = [1, 2].map(SequenceNumber::new);
    let submit = |content| handle.submit_bound(binding.clone(), send(content));
    assert_eq!(
        submit(MessageContent::AmqpTextIds(plain.clone()))
            .await
            .unwrap(),
        CommandOutcome::Sent { sequence: one }
    );
    group
        .indexed_refusal(
            "before restart",
            &binding,
            send(MessageContent::AmqpTextIds(grouped.clone())),
            BrokerError::SessionNotSupported,
        )
        .await;
    assert_eq!(
        submit(MessageContent::AmqpQueueGroupId(grouped.clone()))
            .await
            .unwrap(),
        CommandOutcome::Sent { sequence: two }
    );
    assert_eq!(
        handle
            .ready_sequences(ns.clone(), queue.clone(), 2)
            .await
            .unwrap(),
        [one, two]
    );
    let token = peek(&group, "before restart", &handle, &binding, one, &plain).await;
    let complete = |lock_token| CommandKind::Complete {
        sequence: one,
        lock_token,
    };
    group
        .indexed_refusal(
            "before restart",
            &binding,
            complete(LockToken::new(token.as_u64() + 1)),
            BrokerError::LockTokenMismatch { sequence: one },
        )
        .await;
    assert_eq!(
        handle
            .submit_bound(binding.clone(), complete(token))
            .await
            .unwrap(),
        CommandOutcome::Completed
    );
    drop(handle);
    let retained_ordinal = group.finish(0, 7).await;

    let stamps = Default::default();
    let owners = primary::restart(
        placement,
        queue.clone(),
        [0, 1, 2].map(input),
        clocks(&stamps),
    )
    .await
    .unwrap();
    let reopened = Group::start(owners, 1, stamps).await;
    assert_eq!(reopened.frontier().await.1, retained_ordinal);
    let handle = reopened.broker.handle();
    let live = handle.bind_entity(ns.clone(), queue.clone()).await.unwrap();
    assert_eq!(live, binding);
    assert_eq!(
        handle
            .ready_sequences(ns.clone(), queue.clone(), 2)
            .await
            .unwrap(),
        [two]
    );
    // A missing ready entry alone could also mean the old lock survived.
    reopened
        .indexed_refusal(
            "after restart",
            &live,
            complete(token),
            BrokerError::MessageNotFound { sequence: one },
        )
        .await;
    let lock_token = peek(&reopened, "after restart", &handle, &live, two, &grouped).await;
    assert_eq!(
        handle
            .submit_bound(
                live,
                CommandKind::Complete {
                    sequence: two,
                    lock_token
                }
            )
            .await
            .unwrap(),
        CommandOutcome::Completed
    );
    assert!(
        handle
            .ready_sequences(ns, queue, 2)
            .await
            .unwrap()
            .is_empty()
    );
    drop(handle);
    reopened.finish(retained_ordinal, 3).await;
}
