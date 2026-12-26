//! Non-serving, caller-coordinated retained voters. The caller must fence
//! duplicate instances and preserve initialized membership across restarts.
use std::path::PathBuf;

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
    transport::{RaftTls, VoterPlacement, protected_tls},
};

/// One pinned identity, private directory and independently supplied operations.
/// Provision the directory before bootstrap. Never move or swap live roots.
pub struct VoterInput<'a> {
    pub id: u64,
    pub store: RotatingProviderVoterStore<'a>,
    pub server: PreparedWorkloadTls,
    pub client: PreparedForwardClientTls,
    #[cfg(test)]
    pub(super) reserved: &'a std::net::TcpListener,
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
    Ok(start_selected(group, voters, intent, attempt, None)
        .await?
        .0)
}

async fn start_selected<const N: usize>(
    group: Arc<Group>,
    voters: [VoterInput<'_>; N],
    intent: Intent<'_>,
    attempt: &mut ReopenEvidence,
    forwarding: Option<forward::Plan<'_, N>>,
) -> Result<([Owner; N], Vec<forward::Bound>), DriverError> {
    let identity = group.placement.identity();
    let mut options = options();
    if forwarding.as_ref().is_some_and(forward::Plan::dispatch) {
        options.tick_interval = DriverOptions::default().tick_interval;
    }
    let limits = ApplicationLimits::default();
    limits.validate(&options)?;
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
                && a.id() != voters[0].id
                && b.id() != voters[0].id =>
        {
            live([a, b])?
        }
        _ => return Err(DriverError::Options),
    }
    let fresh = matches!(intent, Intent::Bootstrap);
    let mut roots: Vec<PathBuf> = Vec::with_capacity(N);
    for (i, voter) in voters.iter().enumerate() {
        let path = voter.store.path;
        let root = path.canonicalize().map_err(TransportError::Io)?;
        if !identity.contains(voter.id)
            || voters[..i].iter().any(|other| voter.id == other.id)
            || !root.is_dir()
            || root != path
            || roots.iter().any(|other| overlap(&root, other))
            || matches!(intent, Intent::Rejoin(pair) if pair.iter().any(|p| overlap(&root, &p.root)))
        {
            return Err(TransportError::Identity.into());
        }
        if voter.store.active == 0 || voter.store.active != voters[0].store.active {
            return Err(TransportError::ProtectedPeer.into());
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
        roots.push(root);
    }
    // One placement for every endpoint, including absent voter slots. Check
    // every local key/chain before opening any listener or storage.
    let mut checked = Vec::with_capacity(N);
    for voter in voters {
        let tls = RaftTls::new(
            group.placement.clone(),
            voter.server.clone(),
            voter.client.clone(),
        )?;
        let codec = options.validate(identity, voter.id)?;
        protected_tls::validate(&tls, &codec).await?;
        checked.push((voter, tls));
    }
    let forwarding = match forwarding {
        Some(plan) => Some(
            plan.prepare(&group.placement, &checked, options.transport.io_timeout)
                .await?,
        ),
        None => None,
    };
    let mut sockets = Vec::with_capacity(N);
    for (voter, _) in &checked {
        let local = identity
            .voters()
            .iter()
            .find(|v| v.id == voter.id)
            .ok_or(TransportError::Identity)?;
        #[cfg(not(test))]
        let socket = TcpListener::bind(local.endpoint)
            .await
            .map_err(TransportError::Io)?;
        #[cfg(test)]
        let socket = {
            let reserved = voter.reserved;
            if reserved.local_addr().map_err(TransportError::Io)? != local.endpoint {
                return Err(TransportError::Identity.into());
            }
            // The test keeps the original socket through owner shutdown. Clear
            // connections queued while that voter was offline before reuse.
            while reserved.accept().is_ok() {}
            TcpListener::from_std(reserved.try_clone().map_err(TransportError::Io)?)
                .map_err(TransportError::Io)?
        };
        sockets.push(socket);
    }
    let mut prepared = Vec::with_capacity(N);
    let mut listeners = Vec::with_capacity(N);
    for ((voter, tls), socket) in checked.into_iter().zip(sockets) {
        let opened = Prepared::open(
            identity,
            &group.entity,
            voter.id,
            voter.store.into(),
            &options,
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
        Some(plan) => plan.admit(&prepared, deadline).await?,
        None => Vec::new(),
    };
    if let Intent::Rejoin(pair) = intent {
        live(pair)?;
    }
    if !fresh {
        activate_rotating_group(&prepared, attempt)?;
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
