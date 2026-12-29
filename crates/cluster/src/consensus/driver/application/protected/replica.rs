//! Non-serving, caller-coordinated retained voters. The caller must fence
//! duplicate instances and preserve initialized membership across restarts.
use std::{net::SocketAddr, path::PathBuf};

use auth::{policy_admin::transport::PreparedForwardClientTls, workload::PreparedWorkloadTls};
use tokio::time::Instant;

pub mod forward;
pub mod primary;

use super::*;
use crate::{
    consensus::driver::{
        AdmissionError, DriverStatus, Receipt,
        application::{ApplicationReceipt, ApplicationStatus},
    },
    transport::{PreparedVoterTls, RaftTls, VoterPlacement, protected_tls},
};

/// One pinned identity, private directory and independently supplied operations.
/// Provision the directory before bootstrap. Never move or swap live roots.
pub struct VoterInput<'a> {
    pub id: u64,
    pub store: RotatingProviderVoterStore<'a>,
    pub server: PreparedWorkloadTls,
    pub client: PreparedForwardClientTls,
    #[cfg(test)]
    pub(super) reserved: Option<&'a std::net::TcpListener>,
    #[cfg(test)]
    pub(super) pause_after_raft: Option<tokio::sync::oneshot::Sender<()>>,
}

struct Group {
    placement: VoterPlacement,
    entity: EntityPath,
}

/// Bounded application admission only. The caller retains the corresponding
/// `ProtectedRaftPeer` and drains it before reopening the directory.
///
/// ```compile_fail
/// use cluster::consensus::driver::application::protected::replica::Replica;
/// fn escape(replica: Replica) { let _ = replica.into_closed(); }
/// ```
#[derive(Clone)]
pub struct Replica {
    group: Arc<Group>,
    root: PathBuf,
    pub(super) handle: ApplicationHandle,
}

impl Replica {
    pub fn id(&self) -> u64 {
        self.handle.local()
    }

    /// Queue admission only. The leader checks protected authority before
    /// proposal. Wait on the receipt; never retry an unknown outcome blindly.
    pub fn submit(
        &self,
        data: Vec<u8>,
        context: Vec<u8>,
        term: u64,
    ) -> Result<ApplicationReceipt, ApplicationError> {
        self.handle.submit(data, context, term)
    }

    pub fn campaign(&self) -> Result<Receipt<()>, AdmissionError> {
        self.handle.campaign()
    }
    pub fn tick(&self) -> Result<Receipt<()>, AdmissionError> {
        self.handle.tick()
    }
    pub fn status(&self) -> ApplicationStatus {
        self.handle.status()
    }
    pub fn driver_status(&self) -> DriverStatus {
        self.handle.driver_status()
    }
    pub fn retire(&self) {
        self.handle.retire();
    }
}

pub type Owner = (ProtectedRaftPeer, Replica);

/// All three empty directories, in caller order. Creation can leave partial
/// initialization on disk. Only a successful return completes bootstrap.
pub async fn bootstrap(
    placement: VoterPlacement,
    entity: EntityPath,
    voters: [VoterInput<'_>; 3],
) -> Result<[Owner; 3], DriverError> {
    start(
        Arc::new(Group { placement, entity }),
        voters,
        Intent::Bootstrap,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// The caller attests that this group completed bootstrap, that maintenance
/// completed across the group and that these are its initialized stores.
/// Select exactly two or three. Failure never shrinks the selected set.
pub async fn restart<const N: usize>(
    placement: VoterPlacement,
    entity: EntityPath,
    voters: [VoterInput<'_>; N],
) -> Result<[Owner; N], DriverError> {
    start(
        Arc::new(Group { placement, entity }),
        voters,
        Intent::Restart,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// Rejoin one retained voter while both previously admitted peers run. Only
/// the returning owner publishes a writer; Raft resolves divergent suffixes.
pub async fn rejoin(active: [&Replica; 2], voter: VoterInput<'_>) -> Result<Owner, DriverError> {
    let [owner] = start(
        active[0].group.clone(),
        [voter],
        Intent::Rejoin(active),
        &mut ReopenEvidence::default(),
    )
    .await?;
    Ok(owner)
}

#[derive(Clone, Copy)]
enum Intent<'a> {
    Bootstrap,
    Restart,
    Rejoin([&'a Replica; 2]),
}

fn live<const N: usize>(pair: [&Replica; N]) -> Result<(), DriverError> {
    for replica in pair {
        let status = replica.driver_status();
        if status.retired || status.finished || status.storage_uncertain || status.failure.is_some()
        {
            return Err(TransportError::Retired.into());
        }
    }
    Ok(())
}

fn overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

#[cfg(test)]
pub(super) async fn interrupted(
    placement: VoterPlacement,
    entity: EntityPath,
    voters: [VoterInput<'_>; 2],
    attempt: &mut ReopenEvidence,
) -> Result<[Owner; 2], DriverError> {
    start(
        Arc::new(Group { placement, entity }),
        voters,
        Intent::Restart,
        attempt,
    )
    .await
}

async fn start<const N: usize>(
    group: Arc<Group>,
    voters: [VoterInput<'_>; N],
    intent: Intent<'_>,
    attempt: &mut ReopenEvidence,
) -> Result<[Owner; N], DriverError> {
    let selected = voters.map(|voter| Selected {
        voter,
        forwarding: None,
    });
    Ok(start_selected(group, selected, intent, attempt, None)
        .await?
        .0)
}

struct Selected<'a> {
    voter: VoterInput<'a>,
    forwarding: Option<(PreparedWorkloadTls, PreparedForwardClientTls)>,
}

struct LocalVoter<'a> {
    id: u64,
    store: RotatingProviderVoterStore<'a>,
    raft: (SocketAddr, RaftTls),
    forwarding: Option<(SocketAddr, RaftTls)>,
    #[cfg(test)]
    reserved: Option<&'a std::net::TcpListener>,
    #[cfg(test)]
    pause_after_raft: Option<tokio::sync::oneshot::Sender<()>>,
}

struct Reserved<'a> {
    id: u64,
    store: RotatingProviderVoterStore<'a>,
    raft: (TcpListener, RaftTls),
    forwarding: Option<(TcpListener, RaftTls)>,
}

impl<'a> LocalVoter<'a> {
    async fn prepare(
        placement: &VoterPlacement,
        selected: Selected<'a>,
        plan: Option<&forward::Plan<'_>>,
        options: &DriverOptions,
        limits: ApplicationLimits,
    ) -> Result<Self, DriverError> {
        limits.validate(options)?;
        let identity = placement.identity();
        let voter = selected.voter;
        let id = voter.id;
        let address = identity
            .voters()
            .iter()
            .find(|v| v.id == id)
            .map(|v| v.endpoint)
            .filter(|addr| addr.ip().is_loopback())
            .ok_or(TransportError::Identity)?;
        #[cfg(test)]
        if let Some(socket) = voter.reserved
            && socket.local_addr().map_err(TransportError::Io)? != address
        {
            return Err(TransportError::Identity.into());
        }
        let codec = options.validate(identity, id)?;
        let raft = PreparedVoterTls::raft(placement, &codec, (voter.server, voter.client)).await?;
        let forwarding = match (plan, selected.forwarding) {
            (None, None) => None,
            (Some(plan), Some((server, client))) => {
                let endpoint = plan.address(placement, id)?;
                if endpoint == address || !endpoint.ip().is_loopback() {
                    return Err(TransportError::Identity.into());
                }
                let tls = PreparedVoterTls::forward(placement, &codec, (server, client)).await?;
                Some((endpoint, tls))
            }
            _ => return Err(DriverError::Options),
        };
        Ok(Self {
            id,
            store: voter.store,
            raft: (address, raft),
            forwarding,
            #[cfg(test)]
            reserved: voter.reserved,
            #[cfg(test)]
            pause_after_raft: voter.pause_after_raft,
        })
    }

    async fn reserve(self) -> Result<Reserved<'a>, TransportError> {
        let (address, tls) = self.raft;
        #[cfg(not(test))]
        let listener = TcpListener::bind(address).await?;
        #[cfg(test)]
        let listener = match self.reserved {
            Some(reserved) => {
                // Discard connections queued while this fixture voter was offline.
                while reserved.accept().is_ok() {}
                TcpListener::from_std(reserved.try_clone()?)?
            }
            None => TcpListener::bind(address).await?,
        };
        #[cfg(test)]
        if let Some(pause) = self.pause_after_raft {
            pause.send(()).unwrap();
            std::future::pending::<()>().await;
        }
        let forwarding = match self.forwarding {
            Some((addr, tls)) => Some((TcpListener::bind(addr).await?, tls)),
            None => None,
        };
        Ok(Reserved {
            id: self.id,
            store: self.store,
            raft: (listener, tls),
            forwarding,
        })
    }
}

async fn start_selected<const N: usize>(
    group: Arc<Group>,
    voters: [Selected<'_>; N],
    intent: Intent<'_>,
    attempt: &mut ReopenEvidence,
    forwarding: Option<forward::Plan<'_>>,
) -> Result<([Owner; N], Vec<forward::Bound>), DriverError> {
    let identity = group.placement.identity();
    let mut options = options();
    if forwarding.as_ref().is_some_and(forward::Plan::dispatch) {
        options.tick_interval = DriverOptions::default().tick_interval;
    }
    let limits = ApplicationLimits::default();
    if identity
        .voters()
        .iter()
        .any(|v| !v.endpoint.ip().is_loopback())
    {
        return Err(TransportError::Identity.into());
    }
    match intent {
        Intent::Bootstrap if N == 3 => (),
        Intent::Restart if matches!(N, 2 | 3) => (),
        Intent::Rejoin([a, b])
            if N == 1
                && Arc::ptr_eq(&a.group, &b.group)
                && a.id() != b.id()
                && a.id() != voters[0].voter.id
                && b.id() != voters[0].voter.id =>
        {
            live([a, b])?
        }
        _ => return Err(DriverError::Options),
    }
    let fresh = matches!(intent, Intent::Bootstrap);
    let mut roots: Vec<PathBuf> = Vec::with_capacity(N);
    for (i, selected) in voters.iter().enumerate() {
        let voter = &selected.voter;
        let path = voter.store.path;
        if !identity.contains(voter.id)
            || voters[..i].iter().any(|other| voter.id == other.voter.id)
            || roots.iter().any(|other| overlap(path, other))
            || matches!(intent, Intent::Rejoin(pair) if pair.iter().any(|p| overlap(path, &p.root)))
        {
            return Err(TransportError::Identity.into());
        }
        if voter.store.active == 0 || voter.store.active != voters[0].voter.store.active {
            return Err(TransportError::ProtectedPeer.into());
        }
        roots.push(path.to_owned());
    }
    let sponsors = forwarding.as_ref().and_then(|plan| plan.active);
    let admission = admit_selected(&group, voters, intent, forwarding, &options, limits, &roots);
    // Only unpublished admission is cancellable. A service may close while
    // the returning listener is still negotiating with the other voter.
    let (prepared, admitted, bound) = if let Some([a, b]) = sponsors {
        let mut first = a.stopping();
        let mut second = b.stopping();
        tokio::select! {
            biased;
            _ = first.changed() => return Err(TransportError::Retired.into()),
            _ = second.changed() => return Err(TransportError::Retired.into()),
            result = admission => result?,
        }
    } else {
        admission.await?
    };
    if !fresh {
        activate_rotating_group(&prepared, attempt, sponsors)?;
    }
    let owners = recover_owners::<N>(
        identity,
        &group.entity,
        prepared,
        admitted,
        fresh,
        attempt,
        options,
    )
    .await?;
    let mut roots = roots.into_iter();
    let owners = owners.map(|(peer, handle)| {
        (
            peer,
            Replica {
                group: group.clone(),
                root: roots.next().expect("one checked root per owner"),
                handle,
            },
        )
    });
    Ok((owners, bound))
}

async fn admit_selected<'a, const N: usize>(
    group: &Group,
    voters: [Selected<'a>; N],
    intent: Intent<'_>,
    forwarding: Option<forward::Plan<'_>>,
    options: &DriverOptions,
    limits: ApplicationLimits,
    roots: &[PathBuf],
) -> Result<
    (
        Vec<Prepared<'a>>,
        [crate::transport::protected::AdmittedListener; N],
        Vec<forward::Bound>,
    ),
    DriverError,
> {
    let identity = group.placement.identity();
    let fresh = matches!(intent, Intent::Bootstrap);
    let mut checked = Vec::with_capacity(N);
    for voter in voters {
        checked.push(
            LocalVoter::prepare(
                &group.placement,
                voter,
                forwarding.as_ref(),
                options,
                limits,
            )
            .await?,
        );
    }
    // Keep every earlier pair owned by this future until the entire set binds.
    let mut reserved = Vec::with_capacity(N);
    for local in checked {
        reserved.push(local.reserve().await?);
    }
    for root in roots {
        if root.canonicalize().map_err(TransportError::Io)? != *root || !root.is_dir() {
            return Err(TransportError::Identity.into());
        }
        if fresh
            && root
                .read_dir()
                .map_err(TransportError::Io)?
                .next()
                .is_some()
        {
            return Err(DriverError::Options);
        }
    }
    let mut prepared = Vec::with_capacity(N);
    let mut listeners = Vec::with_capacity(N);
    let mut sockets = Vec::with_capacity(N);
    for voter in reserved {
        let (socket, tls) = voter.raft;
        if let Some(pair) = voter.forwarding {
            sockets.push(pair);
        }
        let opened = Prepared::open(
            identity,
            &group.entity,
            voter.id,
            voter.store.into(),
            options,
            limits,
            fresh,
        )?;
        if !fresh {
            opened
                .physical
                .lock()
                .map_err(|_| storage::StorageError::LockPoisoned)?
                .check_rotation_activation()
                .map_err(FixtureError::from)
                .map_err(ApplicationError::from)?;
        }
        listeners.push(protected_tls::Listener::new(
            socket,
            tls,
            identity,
            &group.entity,
            opened.claim,
        )?);
        prepared.push(opened);
    }
    let deadline = Instant::now() + options.transport.io_timeout;
    let admitted = if let Intent::Rejoin(pair) = intent {
        let listener = listeners.pop().ok_or(DriverError::Options)?;
        let admitted = listener.rejoin(pair.map(Replica::id), deadline).await?;
        live(pair)?;
        vec![admitted]
    } else {
        protected_tls::admit(listeners, deadline).await?
    };
    let admitted = admitted.try_into().map_err(|_| DriverError::Options)?;
    let bound = match forwarding {
        Some(plan) => plan.admit(sockets, &prepared, deadline).await?,
        None => Vec::new(),
    };
    if let Intent::Rejoin(pair) = intent {
        live(pair)?;
    }
    Ok((prepared, admitted, bound))
}
