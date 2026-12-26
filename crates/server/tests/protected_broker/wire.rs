use super::*;
use tokio::sync::oneshot;

struct Service {
    stop: oneshot::Sender<()>,
    task: JoinSet<forward::Report>,
}

impl Service {
    fn launch(mut service: forward::Service) -> Self {
        let (stop, stopped) = oneshot::channel();
        let mut task = JoinSet::new();
        task.spawn(async move {
            tokio::select! {
                result = service.serve() => panic!("unexpected forwarding stop: {result:?}"),
                _ = stopped => service.finish().await,
            }
        });
        Self { stop, task }
    }

    async fn stop(mut self, requests: usize) {
        self.stop.send(()).unwrap();
        // Bootstrap/restart probes precede serve(). Never call check_peer
        // during this run: a successful check also contributes one join.
        assert_eq!(
            self.task.join_next().await.unwrap().unwrap(),
            forward::Report {
                joined: requests,
                ..Default::default()
            }
        );
    }
}

pub(super) struct Wire {
    pub(super) voters: [forward::Control; 3],
    services: [Option<Service>; 3],
    leader: usize,
    term: u64,
    generations: [u64; 3],
}

async fn pace() {
    sleep(DriverOptions::default().tick_interval.unwrap()).await;
}

impl Wire {
    pub(super) async fn start(owners: [forward::Owner; 3], stamps: [Arc<AtomicU64>; 3]) -> Group {
        let before = owners
            .iter()
            .map(|o| o.2.driver_status().observed_last)
            .max()
            .unwrap();
        let mut tasks = JoinSet::new();
        let voters = owners.each_ref().map(|o| o.2.clone());
        let services = owners.map(|(peer, service, _)| {
            Group::run(&mut tasks, peer);
            Some(Service::launch(service))
        });
        let wire = loop {
            let status = voters.each_ref().map(forward::Control::driver_status);
            if let Some(leader) = status.iter().position(|s| s.role == Role::Leader)
                && status
                    .iter()
                    .all(|s| s.leader_id == voters[leader].id() && s.term == status[leader].term)
                && voters.iter().all(|v| v.status().applied_raft > before)
            {
                break Self {
                    voters,
                    services,
                    leader,
                    term: status[leader].term,
                    generations: status.map(|s| s.route_generation),
                };
            }
            pace().await;
        };
        wire.stable();
        let leader = wire.leader;
        let mut controls = wire.voters.each_ref();
        controls.rotate_left((leader + 1) % 3);
        // dispatch retains only the first control. The last proves membership.
        assert_eq!(controls[0].driver_status().role, Role::Follower);
        let router = dispatch::router(controls).unwrap();
        Group {
            route: Route::Wire(Box::new(wire)),
            tasks,
            leader,
            stamps,
            broker: Broker::spawn_replicated(router, Handle::current()),
        }
    }

    pub(super) fn stable(&self) {
        for (i, voter) in self.voters.iter().enumerate() {
            let s = voter.driver_status();
            assert_eq!(
                s.role,
                if i == self.leader {
                    Role::Leader
                } else {
                    Role::Follower
                }
            );
            assert_eq!(s.leader_id, self.voters[self.leader].id());
            assert_eq!(s.term, self.term);
            // Also catches a transient election between samples.
            assert_eq!(s.route_generation, self.generations[i]);
            assert!(!s.retired && !s.finished && s.failure.is_none());
        }
    }

    pub(super) async fn heartbeat_round(&self) {
        let before = self
            .voters
            .each_ref()
            .map(|v| v.driver_status().peer_events);
        while self
            .voters
            .iter()
            .zip(before)
            .any(|(v, n)| v.driver_status().peer_events <= n)
        {
            self.stable();
            pace().await;
        }
        self.stable();
    }

    pub(super) async fn finish(&mut self, index: u64, ordinal: u64, requests: usize) {
        while self.voters.iter().any(|v| v.status().applied_raft < index) {
            self.stable();
            pace().await;
        }
        for (i, service) in self.services.iter_mut().enumerate() {
            if let Some(service) = service.take() {
                service
                    .stop(if i == self.leader { requests } else { 0 })
                    .await;
            }
        }
        self.stable();
        for voter in &self.voters {
            let app = voter.status();
            assert_eq!((app.applied_raft, app.applied_ordinal), (index, ordinal));
            assert_eq!(voter.driver_status().observed_last, index);
            voter.retire();
        }
    }
}

impl Group {
    pub(super) async fn disconnect(&mut self, binding: &EntityBinding) {
        let before = self.frontier().await;
        let Route::Wire(wire) = &mut self.route else {
            unreachable!()
        };
        // Only create and bind reached the leader. Keep all three Raft loops
        // exchanging heartbeats on their independent sockets across the cut.
        wire.services[self.leader].take().unwrap().stop(2).await;
        wire.heartbeat_round().await;
        let handle = self.broker.handle();
        let unavailable = SubmitError::Propose(ProposeError::Primary(PrimaryError::Unavailable));
        assert_eq!(
            handle
                .ready_sequences(binding.namespace().clone(), binding.target().clone(), 1)
                .await
                .unwrap_err(),
            unavailable
        );
        assert_eq!(
            handle
                .submit_bound(
                    binding.clone(),
                    send(MessageContent::AmqpTextIds(transfer("blocked", None)))
                )
                .await
                .unwrap_err(),
            unavailable
        );
        assert_eq!(self.frontier().await, before);
    }
}
