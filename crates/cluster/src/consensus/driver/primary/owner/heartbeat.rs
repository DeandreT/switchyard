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
