use super::super::{
    ApplicationHandle,
    request::{Answer, Intent, Work, attempt},
};
use crate::consensus::driver::{Role, tests::settle};
use domain::{CommandKind, EntityPath, QueueConfig};
use raft::eraftpb::MessageType;
use std::{
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;

#[tokio::test]
async fn leader_heartbeat_confirms_outstanding_mutation_after_older_quorum() {
    let (handle, mut nodes, mut input) = ApplicationHandle::primary_nodes(2);
    let term = nodes[0].status.term;
    let deadline = Instant::now() + Duration::from_secs(20);
    let submit = |name: &str| {
        let intent = Intent::Named(
            EntityPath::new(name).unwrap(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        );
        let work = Work::Mutate(intent.encode(handle.identity().namespace()).unwrap());
        Box::pin(attempt(&handle, work, term, deadline))
    };
    let mut cx = Context::from_waker(Waker::noop());
    let mut a = submit("older");
    let mut b = submit("newer");
    for request in [&mut a, &mut b] {
        assert!(request.as_mut().poll(&mut cx).is_pending());
        nodes[0].process(input.try_recv().unwrap());
    }

    let leader = &mut nodes[0];
    let [older, newer] = leader.primary.waiting.as_slice() else {
        panic!("both requests must be outstanding before delivery");
    };
    let (a_ctx, b_ctx) = (older.context.clone(), newer.context.clone());
    assert_ne!(a_ctx, b_ctx);
    assert_eq!((older.index, newer.index), (None, None));
    assert_eq!(leader.core.raft.pending_read_count(), 2);
    // Lose both initial B heartbeats. Deliver only A and its real responses.
    assert_eq!(leader.outbox.len(), 4);
    let mut deliver = Vec::new();
    let mut lost = 0;
    while let Some(message) = leader.pop() {
        assert_eq!(message.get_msg_type(), MessageType::MsgHeartbeat);
        if &message.context[..] == b_ctx.as_slice() {
            lost += 1;
        } else {
            assert_eq!(&message.context[..], a_ctx.as_slice());
            deliver.push(message);
        }
    }
    assert_eq!(lost, 2);
    for message in deliver {
        let follower = &mut nodes[(message.to - 1) as usize];
        follower.core.step(message).unwrap();
        follower.persist_ready().unwrap();
    }
    settle(&mut nodes);
    let leader = &mut nodes[0];
    assert_eq!(leader.primary.waiting[0].index, Some(1));
    assert_eq!(leader.primary.waiting[1].index, None);
    leader.primary_turn();
    assert!(matches!(
        a.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Answer::Admitted(_)))
    ));
    assert_eq!(leader.status.observed_last, 2);
    assert_eq!(
        (leader.status.applied, leader.status.observed_commit),
        (1, 1)
    );
    assert_eq!(leader.core.raft.pending_read_count(), 1);
    assert_eq!(leader.primary.waiting[0].context, b_ctx);
    assert!(leader.primary.waiting[0].request.live());
    assert!(!leader.primary_work());
    assert!(b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        (leader.status.role, leader.status.term),
        (Role::Leader, term)
    );

    // Commit A without applying it. The old read index alone will no longer
    // suffice for B, even once the next heartbeat restores its quorum.
    settle(&mut nodes);
    let leader = &mut nodes[0];
    assert_eq!(
        (leader.status.applied, leader.status.observed_commit),
        (1, 2)
    );
    assert_eq!(leader.primary.waiting[0].index, None);
    leader.tick().unwrap();
    assert_eq!(leader.outbox.len(), 2);
    for message in &leader.outbox {
        assert_eq!(message.get_msg_type(), MessageType::MsgHeartbeat);
        assert_eq!(&message.context[..], b_ctx.as_slice());
    }
    settle(&mut nodes);
    let leader = &mut nodes[0];
    assert_eq!(leader.core.raft.pending_read_count(), 0);
    assert_eq!(leader.primary.waiting[0].context, b_ctx);
    assert_eq!(leader.primary.waiting[0].index, Some(1));
    assert!(!leader.primary_work());
    assert!(b.as_mut().poll(&mut cx).is_pending());
    assert_eq!(leader.status.observed_last, 2);
    // Stage, append to the journal, advance its frontier, then apply.
    for _ in 0..4 {
        assert!(leader.application_work());
        assert!(!leader.primary_work());
        leader.application_turn();
    }
    assert_eq!(leader.status.applied, 2);
    assert!(leader.primary_work());
    leader.primary_turn();
    assert!(matches!(
        b.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Answer::Admitted(_)))
    ));
    assert_eq!(leader.status.observed_last, 3);
    assert_eq!(
        (leader.status.role, leader.status.term),
        (Role::Leader, term)
    );
    assert!(leader.primary.waiting.is_empty());
}

#[tokio::test(start_paused = true)]
async fn single_credit_mutation_needs_a_heartbeat_after_both_read_index_replies_are_lost() {
    use super::super::{PrimaryClock, PrimaryError, request::AttemptError};
    use domain::Timestamp;
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    for recover in [false, true] {
        let (handle, mut nodes, mut input) = ApplicationHandle::primary_nodes(1);
        let term = nodes[0].status.term;
        let stamps = Arc::new(AtomicU64::new(0));
        nodes[0].primary.clock =
            Some(PrimaryClock::new(|| Timestamp::UNIX_EPOCH, 0).with_stamp_counter(stamps.clone()));
        let intent = Intent::Named(
            EntityPath::new("orders").unwrap(),
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        );
        let work = Work::Mutate(intent.encode(handle.identity().namespace()).unwrap());
        let budget = Duration::from_secs(3);
        let mut request = std::pin::pin!(attempt(&handle, work, term, Instant::now() + budget));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(request.as_mut().poll(&mut cx).is_pending());
        nodes[0].process(input.try_recv().unwrap());
        let [pending] = nodes[0].primary.waiting.as_slice() else {
            panic!("expected one pending intent");
        };
        let context = pending.context.clone();
        assert!(!context.is_empty());

        // Both followers actually receive the barrier. Lose only their replies.
        let mut responders = Vec::new();
        while let Some(message) = nodes[0].pop() {
            assert_eq!(message.get_msg_type(), MessageType::MsgHeartbeat);
            assert_eq!(&message.context[..], context.as_slice());
            let peer = message.to;
            let follower = &mut nodes[(peer - 1) as usize];
            follower.core.step(message).unwrap();
            follower.persist_ready().unwrap();
            let ack = follower.pop().unwrap();
            assert_eq!(ack.get_msg_type(), MessageType::MsgHeartbeatResponse);
            assert_eq!((ack.from, ack.to, ack.term), (peer, 1, term));
            assert_eq!(&ack.context[..], context.as_slice());
            assert!(follower.outbox.is_empty());
            responders.push(peer);
        }
        responders.sort_unstable();
        assert_eq!(responders, [2, 3]);
        let leader = &mut nodes[0];
        assert_eq!(handle.status().originals, 1);
        assert_eq!(leader.core.raft.pending_read_count(), 1);
        assert_eq!(leader.primary.waiting[0].index, None);
        assert!(leader.primary.waiting[0].request.live());
        assert!(!leader.primary_work());
        assert!(request.as_mut().poll(&mut cx).is_pending());
        assert_eq!(stamps.load(Ordering::SeqCst), 0);
        assert_eq!(
            (
                leader.status.applied,
                leader.status.observed_commit,
                leader.status.observed_last
            ),
            (1, 1, 1)
        );
        #[cfg(feature = "consensus-driver-testkit")]
        assert_eq!(leader.status.read_indexes_confirmed, 0);

        if recover {
            leader.tick().unwrap();
            assert_eq!(leader.outbox.len(), 2);
            for message in &leader.outbox {
                assert_eq!(message.get_msg_type(), MessageType::MsgHeartbeat);
                assert_eq!(&message.context[..], context.as_slice());
            }
            settle(&mut nodes);
            let leader = &mut nodes[0];
            assert_eq!(leader.core.raft.pending_read_count(), 0);
            assert_eq!(leader.primary.waiting[0].context, context);
            assert_eq!(leader.primary.waiting[0].index, Some(1));
            assert!(leader.primary.waiting[0].request.live());
            assert!(leader.primary_work());
            leader.primary_turn();
            assert!(matches!(
                request.as_mut().poll(&mut cx),
                Poll::Ready(Ok(Answer::Admitted(_)))
            ));
        } else {
            tokio::time::advance(budget).await;
            assert!(leader.primary_work());
            assert_eq!(leader.primary.waiting[0].index, None);
            assert!(!leader.primary.waiting[0].request.live());
            leader.primary_turn();
            assert!(matches!(
                request.as_mut().poll(&mut cx),
                Poll::Ready(Err(AttemptError::Terminal(PrimaryError::Unavailable)))
            ));
            assert_eq!(handle.status().originals, 0);
            assert_eq!(leader.core.raft.pending_read_count(), 1);
        }
        let leader = &nodes[0];
        let admitted = u64::from(recover);
        assert_eq!(
            (leader.status.role, leader.status.term),
            (Role::Leader, term)
        );
        assert_eq!(leader.status.ticks, admitted);
        assert_eq!(leader.primary.sequence, 1);
        assert!(leader.primary.waiting.is_empty());
        assert!(input.is_empty());
        assert_eq!(stamps.load(Ordering::SeqCst), admitted);
        assert_eq!(leader.status.observed_last, 1 + admitted);
        #[cfg(feature = "consensus-driver-testkit")]
        assert_eq!(leader.status.read_indexes_confirmed, admitted);
    }
}
