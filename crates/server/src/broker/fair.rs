//! Weighted, work-conserving selection of existing broker requests. This
//! owner chooses the next caller, never the outcome or a lease timestamp.
use std::sync::atomic::{AtomicBool, Ordering};

use cluster::consensus::driver::primary::NamespaceLeases;
use domain::{BrokerError, admission::Member};

use super::*;

pub(super) struct Lane<P> {
    pub(super) proposer: P,
    pub(super) incoming: flume::Receiver<QueuedRequest>,
    pub(super) watching: Arc<Watchers>,
}

impl<P: OwnerAdapter> Lane<P> {
    pub(super) fn new(
        proposer: P,
        depth: usize,
        fair_wake: Option<flume::Sender<()>>,
    ) -> (BrokerHandle, Self) {
        let (requests, incoming) = flume::bounded(depth);
        let watching = Arc::new(Watchers::default());
        let handle = BrokerHandle {
            timer_ingress: None,
            timer_view: None,
            requests: Arc::new(RequestSlot(RwLock::new(Some(requests)))),
            fair_wake,
            watchers: watching.clone(),
            retirement_namespace: None,
            supports_queue_transactions: proposer.supports_queue_transactions(),
            allows_native_admin_create: proposer.allows_native_admin_create(),
            default_request_timeout: proposer.default_request_timeout(),
        };
        (
            handle,
            Self {
                proposer,
                incoming,
                watching,
            },
        )
    }
}

pub(super) fn enqueue(
    requests: &flume::Sender<QueuedRequest>,
    queued: QueuedRequest,
    wake: &flume::Sender<()>,
) -> Result<(), SubmitError> {
    requests.try_send(queued).map_err(|error| match error {
        flume::TrySendError::Full(_) => {
            SubmitError::Propose(ProposeError::Broker(BrokerError::NamespaceBacklogFull {
                limit: requests.capacity().expect("bounded lane") as u32,
            }))
        }
        flume::TrySendError::Disconnected(_) => SubmitError::BrokerStopped,
    })?;
    // A single pending notification covers all queues. Always publish the
    // request first so a wake cannot precede the work it advertises.
    let _ = wake.try_send(());
    Ok(())
}

struct Group {
    members: Vec<usize>,
    cursor: usize,
    weight: u8,
}

pub(super) struct Schedule {
    groups: Vec<Group>,
    cursor: usize,
    used: u8,
    wake: flume::Receiver<()>,
    stopping: Arc<AtomicBool>,
}

impl Schedule {
    pub(super) fn next<P>(&mut self, lanes: &[Lane<P>]) -> Option<(usize, QueuedRequest)> {
        loop {
            let draining = self.stopping.load(Ordering::Acquire);
            for _ in 0..self.groups.len() {
                let group = &mut self.groups[self.cursor];
                for _ in 0..group.members.len() {
                    let index = group.members[group.cursor];
                    group.cursor = (group.cursor + 1) % group.members.len();
                    if let Ok(request) = lanes[index].incoming.try_recv() {
                        self.used += 1;
                        if self.used == group.weight {
                            self.advance();
                        }
                        return Some((index, request));
                    }
                }
                // Idle namespaces accumulate no burst credits.
                self.advance();
            }
            if draining {
                return None;
            }
            self.wake.recv().ok()?;
        }
    }

    fn advance(&mut self) {
        self.cursor = (self.cursor + 1) % self.groups.len();
        self.used = 0;
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum FairConfigError {
    #[error("expected 1..=64 routes, depth 1..=1024 and namespace weights 1..=16")]
    Bounds,
    #[error("expected distinct namespaces and placements from rated manifests")]
    Placement,
}

/// A shared broker owner for explicitly provisioned fixed placements.
/// Each placement gets its own bounded inbox and ordinary `BrokerHandle`.
/// Weights buy request turns per namespace, not per connection or replica.
pub struct FairBroker {
    handles: HashMap<Member, BrokerHandle>,
    stopping: Arc<AtomicBool>,
    wake: flume::Sender<()>,
    owner: Option<JoinHandle<()>>,
}

impl FairBroker {
    pub fn spawn(
        routes: Vec<(&NamespaceLeases, u8)>,
        depth: usize,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, FairConfigError> {
        if !(1..=64).contains(&routes.len()) || !(1..=COMMAND_QUEUE_DEPTH).contains(&depth) {
            return Err(FairConfigError::Bounds);
        }
        let (wake, incoming) = flume::bounded(1);
        let stopping = Arc::new(AtomicBool::new(false));
        let mut handles = HashMap::new();
        let mut lanes = Vec::new();
        let mut groups = Vec::<Group>::new();
        let mut namespaces = std::collections::HashSet::new();
        for (leases, weight) in routes {
            if !(1..=16).contains(&weight) {
                return Err(FairConfigError::Bounds);
            }
            let members = leases.rated_routes().ok_or(FairConfigError::Placement)?;
            if lanes.len() + members.len() > 64 {
                return Err(FairConfigError::Bounds);
            }
            if !namespaces.insert(members[0].namespace().clone()) {
                return Err(FairConfigError::Placement);
            }
            let mut group = Group {
                members: Vec::new(),
                cursor: 0,
                weight,
            };
            for router in members {
                let key = router.placement().fingerprint();
                if handles.contains_key(&key) {
                    return Err(FairConfigError::Placement);
                }
                group.members.push(lanes.len());
                let (handle, lane) = Lane::new(
                    ReplicatedAdapter::new(router.clone(), runtime.clone()),
                    depth,
                    Some(wake.clone()),
                );
                handles.insert(key, handle);
                lanes.push(lane);
            }
            groups.push(group);
        }
        let schedule = Schedule {
            groups,
            cursor: 0,
            used: 0,
            wake: incoming,
            stopping: stopping.clone(),
        };
        let owner = Broker::start_owner(lanes, None, Some(schedule));
        Ok(Self {
            handles,
            stopping,
            wake,
            owner: Some(owner),
        })
    }

    pub fn handle(&self, router: &PrimaryRouter) -> Option<BrokerHandle> {
        self.handles.get(&router.placement().fingerprint()).cloned()
    }
    fn stop(&self) {
        for handle in self.handles.values() {
            drop(handle.requests.take());
        }
        self.stopping.store(true, Ordering::Release);
        let _ = self.wake.try_send(());
    }

    /// Close all inboxes, drain accepted requests and join the owner while
    /// leaving the runtime available to complete primary requests and timers.
    pub async fn shutdown(mut self) -> Result<(), tokio::task::JoinError> {
        self.stop();
        let owner = self.owner.take().expect("owned until shutdown");
        tokio::task::spawn_blocking(move || {
            if let Err(panic) = owner.join() {
                std::panic::resume_unwind(panic);
            }
        })
        .await
    }
}

impl Drop for FairBroker {
    fn drop(&mut self) {
        // Never join synchronously: the dropping thread may be the only
        // executor driving the current proposal. The owner exits after drain.
        if self.owner.is_some() {
            self.stop();
        }
    }
}
