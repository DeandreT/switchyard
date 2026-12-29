//! Coordinated protected forwarding admission. Only [`dispatch`] enables
//! requests. Run both owners and finish forwarding before Raft retirement.

pub mod dispatch;
pub mod paired;
mod stream;

use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use auth::{
    policy_admin::transport::{AdmittedForwardClientStream, PreparedForwardClientTls},
    workload::PreparedWorkloadTls,
};
use ring::rand::{SecureRandom, SystemRandom};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, SemaphorePermit, watch},
    task::JoinSet,
    time::{Instant, timeout_at},
};

use super::{
    ApplicationStatus, DriverError, DriverStatus, EntityPath, Group, Intent, Prepared,
    ProtectedRaftPeer, RaftTls, ReopenEvidence, Replica, TransportError, VoterInput,
    VoterPlacement, start_selected,
};
use crate::consensus::driver::{
    application::ApplicationHandle,
    primary::{ForwardPlacement, PrimaryClock},
};
use stream::{Endpoint, Kind};

pub use crate::transport::PROTECTED_FORWARD_ALPN as ALPN;
const SLOTS: usize = 4;
#[cfg(test)]
tokio::task_local! {
    pub(in crate::consensus::driver::application::protected) static REVERSE_ACK:
        (u64, Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}
pub(in crate::consensus::driver) const BUDGET: Duration = Duration::from_secs(5);

/// Forwarding leaves are separate from the Raft pair in `voter`.
pub struct Input<'a> {
    pub voter: VoterInput<'a>,
    pub server: PreparedWorkloadTls,
    pub client: PreparedForwardClientTls,
}

#[cfg_attr(test, derive(Clone))]
struct Cohort {
    // Only a complete, live triple may enable request admission.
    dispatch: Option<OnceLock<()>>,
    addresses: [SocketAddr; 3],
    placement: [u8; 32],
    // Separates coordinated admissions, even for the same reopened roots.
    // Authentication always comes from the live TLS session.
    incarnation: [u8; 32],
}

pub(super) struct Plan<'a> {
    cohort: Arc<Cohort>,
    pub(super) active: Option<[&'a Control; 2]>,
}

pub(super) struct Bound {
    listener: TcpListener,
    endpoint: Arc<Endpoint>,
}

impl Plan<'_> {
    pub(super) fn dispatch(&self) -> bool {
        self.cohort.dispatch.is_some()
    }

    pub(super) fn address(
        &self,
        placement: &VoterPlacement,
        id: u64,
    ) -> Result<SocketAddr, TransportError> {
        self.cohort.address(placement, id)
    }
}

impl Cohort {
    fn new(placement: &VoterPlacement, addresses: [SocketAddr; 3]) -> Result<Self, TransportError> {
        if addresses.iter().any(|address| !address.ip().is_loopback()) {
            return Err(TransportError::Identity);
        }
        let placement = ForwardPlacement::tls_fingerprint(placement, addresses, ALPN)
            .map_err(|_| TransportError::Identity)?;
        let mut incarnation = [0; 32];
        SystemRandom::new()
            .fill(&mut incarnation)
            .map_err(|_| TransportError::ProtectedPeer)?;
        Ok(Self {
            dispatch: None,
            addresses,
            placement,
            incarnation,
        })
    }

    fn address(
        &self,
        placement: &VoterPlacement,
        voter: u64,
    ) -> Result<SocketAddr, TransportError> {
        placement
            .identity()
            .voters()
            .iter()
            .position(|v| v.id == voter)
            .map(|slot| self.addresses[slot])
            .ok_or(TransportError::Identity)
    }
}

impl Plan<'_> {
    pub(super) async fn admit(
        self,
        sockets: Vec<(TcpListener, RaftTls)>,
        prepared: &[Prepared<'_>],
        deadline: Instant,
    ) -> Result<Vec<Bound>, TransportError> {
        let mut bound = Vec::with_capacity(prepared.len());
        for ((listener, tls), opened) in sockets.into_iter().zip(prepared) {
            let endpoint = Arc::new(Endpoint::new(tls, opened.claim, self.cohort.clone())?);
            bound.push(Bound { listener, endpoint });
        }
        // No task survives a failed probe. Check both directions, including
        // the returning voter's server leaf and the active voters' clients.
        timeout_at(deadline, async {
            if let Some(active) = self.active {
                let [returning] = bound.as_slice() else {
                    return Err(TransportError::Identity);
                };
                for peer in active {
                    peer.live()?;
                    returning.dial_probe(peer.id(), deadline).await?;
                    let ((_, permit), ()) = tokio::try_join!(
                        peer.exchange(returning.id(), Kind::Probe, deadline),
                        returning.accept_probe(peer.id(), deadline),
                    )?;
                    drop(permit);
                }
                for peer in active {
                    peer.live()?;
                }
            } else {
                for from in &bound {
                    for to in &bound {
                        if from.id() != to.id() {
                            tokio::try_join!(
                                from.dial_probe(to.id(), deadline),
                                to.accept_probe(from.id(), deadline),
                            )?;
                        }
                    }
                }
            }
            Ok(bound)
        })
        .await
        .map_err(|_| TransportError::Deadline)?
    }
}

impl Bound {
    fn id(&self) -> u64 {
        self.endpoint.id()
    }

    async fn dial_probe(&self, peer: u64, deadline: Instant) -> Result<(), TransportError> {
        #[cfg(test)]
        crate::transport::protected_tls::before_dial(
            ALPN,
            self.id(),
            peer,
            deadline,
            Some(self.endpoint.records(peer)[2]),
        )
        .await;
        self.endpoint.connect(peer, Kind::Probe, deadline).await?;
        Ok(())
    }

    async fn accept_probe(&self, source: u64, deadline: Instant) -> Result<(), TransportError> {
        let (tcp, _) = self.listener.accept().await?;
        self.endpoint
            .accept(tcp, stream::Receiver::Preparing(source), deadline)
            .await?;
        Ok(())
    }
}

/// No raw submission, TLS stream or ordinary reopen authority.
#[derive(Clone)]
pub struct Control {
    replica: Replica,
    endpoint: Arc<Endpoint>,
    slots: Arc<Semaphore>,
    // Only live requests hold receivers. Idle clones must never block drain.
    borrowers: watch::Sender<()>,
    stopped: watch::Receiver<()>,
    #[cfg(test)]
    pub(in crate::consensus::driver) proof: Arc<dispatch::Proof>,
}

impl Control {
    pub fn id(&self) -> u64 {
        self.replica.id()
    }
    pub fn status(&self) -> ApplicationStatus {
        self.replica.status()
    }
    pub fn driver_status(&self) -> DriverStatus {
        self.replica.driver_status()
    }
    pub fn retire(&self) {
        self.replica.retire();
    }

    pub(in crate::consensus::driver) fn live(&self) -> Result<(), TransportError> {
        if self.slots.is_closed() {
            return Err(TransportError::Retired);
        }
        stream::live(&self.replica)
    }

    pub(in crate::consensus::driver) fn local(&self) -> (&ApplicationHandle, &EntityPath) {
        (&self.replica.handle, &self.replica.group.entity)
    }

    pub(in crate::consensus::driver) fn stopping(&self) -> watch::Receiver<()> {
        self.stopped.clone()
    }

    pub(in crate::consensus::driver) fn borrow_live(
        &self,
    ) -> Result<watch::Receiver<()>, TransportError> {
        // Serialize registration with close's send_replace. Once it returns
        // even a clone racing the fence cannot register behind the drain.
        let _gate = self.stopped.borrow();
        self.live()?;
        Ok(self.borrowers.subscribe())
    }

    pub(in crate::consensus::driver) async fn connect_live(
        &self,
        peer: u64,
        deadline: Instant,
    ) -> Result<(AdmittedForwardClientStream<TcpStream>, Exchange<'_>), TransportError> {
        let (io, slot) = self.exchange(peer, Kind::Live, deadline).await?;
        Ok((io.ok_or(TransportError::ProtectedPeer)?, slot))
    }

    /// Authenticate a fresh live exchange and close it without sending work.
    /// This result is never a reusable admission for another connection.
    pub async fn check_peer(&self, peer: u64, deadline: Instant) -> Result<(), TransportError> {
        self.exchange(peer, Kind::Live, deadline).await.map(drop)
    }

    async fn exchange(
        &self,
        peer: u64,
        kind: Kind,
        deadline: Instant,
    ) -> Result<(Option<AdmittedForwardClientStream<TcpStream>>, Exchange<'_>), TransportError>
    {
        let borrower = self.borrow_live()?;
        let slot = self
            .slots
            .try_acquire()
            .map_err(|_| TransportError::Busy("protected forwarding"))?;
        let mut stopped = self.stopped.clone();
        let deadline = deadline.min(Instant::now() + BUDGET);
        tokio::select! {
            biased;
            _ = stopped.changed() => Err(TransportError::Retired),
            result = timeout_at(deadline, self.endpoint.connect(peer, kind, deadline)) => {
                let admitted = result.map_err(|_| TransportError::Deadline)??;
                self.live()?;
                Ok((admitted, (slot, borrower)))
            }
        }
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn records(
        &self,
        peer: u64,
    ) -> [[u8; 36]; 4] {
        self.endpoint.records(peer)
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn mismatches(
        &self,
        peer: u64,
    ) -> [[[u8; 36]; 2]; 4] {
        self.endpoint.mismatches(peer)
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) async fn send_marker(
        &self,
        peer: u64,
        deadline: Instant,
    ) -> Result<(), TransportError> {
        use tokio::io::AsyncWriteExt;
        let (admitted, _slot) = self.exchange(peer, Kind::Live, deadline).await?;
        let mut io = admitted.ok_or(TransportError::ProtectedPeer)?;
        io.write_all(b"test-only").await?;
        io.flush().await?;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn free(&self) -> usize {
        self.slots.available_permits()
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn borrowers(&self) -> usize {
        self.borrowers.receiver_count()
    }
}

// Return the slot before notifying a paired owner of the last borrower.
type Exchange<'a> = (SemaphorePermit<'a>, watch::Receiver<()>);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Report {
    pub joined: usize,
    pub refused: usize,
    pub panicked: usize,
}

#[must_use = "retain and finish the protected forwarding owner"]
pub struct Service {
    listener: Option<TcpListener>,
    control: Control,
    stop: watch::Sender<()>,
    tasks: JoinSet<Result<(), TransportError>>,
    report: Report,
}

impl Service {
    // Hold the second rejoin probe before ACK. The fixture can observe the
    // cancellation boundary, but cannot acquire the listener or stream.
    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) async fn hold_probe(
        &self,
        server: &PreparedWorkloadTls,
        seen: tokio::sync::oneshot::Sender<()>,
        deadline: Instant,
    ) {
        use tokio::io::AsyncReadExt;
        let (tcp, _) = self.listener.as_ref().unwrap().accept().await.unwrap();
        let mut io = server.accept_before(tcp, deadline).await.unwrap();
        assert_eq!(io.alpn_protocol(), Some(ALPN));
        let mut probe = [0; 36];
        io.read_exact(&mut probe).await.unwrap();
        assert_eq!(&probe[..4], b"SPFQ");
        seen.send(()).unwrap();
        match io.read(&mut [0]).await {
            Ok(0) => (),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                ) => {}
            other => panic!("unexpected data before probe ACK: {other:?}"),
        }
    }

    fn joined(&mut self, result: Result<Result<(), TransportError>, tokio::task::JoinError>) {
        self.report.joined += 1;
        match result {
            Ok(Ok(())) => (),
            Ok(Err(_)) => self.report.refused += 1,
            Err(_) => self.report.panicked += 1,
        }
    }

    pub async fn serve(&mut self) -> Result<(), TransportError> {
        while let Some(listener) = &self.listener {
            tokio::select! {
                Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => self.joined(result),
                accepted = listener.accept(), if self.tasks.len() < SLOTS => {
                    let (tcp, _) = accepted?;
                    let control = self.control.clone();
                    let mut stopped = self.stop.subscribe();
                    let deadline = Instant::now() + BUDGET;
                    self.tasks.spawn(async move {
                        tokio::select! {
                            biased;
                            _ = stopped.changed() => Err(TransportError::Retired),
                            result = timeout_at(deadline, async {
                                if let Some((io, sent)) = control.endpoint.accept(
                                    tcp, stream::Receiver::Live(&control), deadline,
                                ).await?
                                    && control.endpoint.cohort.dispatch.as_ref().and_then(OnceLock::get).is_some()
                                {
                                    control.incoming(io, sent, deadline).await?;
                                }
                                Ok(())
                            }) => result.map_err(|_| TransportError::Deadline)?,
                        }
                    });
                }
            }
        }
        Ok(())
    }

    fn close(&mut self) {
        self.control.slots.close();
        self.listener.take();
        self.stop.send_replace(());
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn withdraw(&mut self) {
        self.close();
    }

    pub async fn finish(&mut self) -> Report {
        self.close();
        self.join_pending().await
    }

    pub(in crate::consensus::driver::application::protected) async fn join_pending(
        &mut self,
    ) -> Report {
        while let Some(result) = self.tasks.join_next().await {
            self.joined(result);
        }
        self.report
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.control.slots.close();
    }
}

pub type Owner = (ProtectedRaftPeer, Service, Control);

/// As in `super::bootstrap`, all three empty roots must be selected.
/// Addresses follow sorted voter IDs; owners follow input order.
pub async fn bootstrap(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; 3],
) -> Result<[Owner; 3], DriverError> {
    start(
        placement,
        entity,
        addresses,
        inputs,
        Intent::Bootstrap,
        None,
    )
    .await
}

/// Same retained membership and maintenance attestations as `super::restart`.
pub async fn restart<const N: usize>(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; N],
) -> Result<[Owner; N], DriverError> {
    start(placement, entity, addresses, inputs, Intent::Restart, None).await
}

async fn start<const N: usize>(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; N],
    intent: Intent<'_>,
    clocks: Option<[PrimaryClock; N]>,
) -> Result<[Owner; N], DriverError> {
    let mut cohort = Cohort::new(&placement, addresses)?;
    cohort.dispatch = clocks.as_ref().map(|_| OnceLock::new());
    attach(
        Arc::new(Group { placement, entity }),
        Arc::new(cohort),
        inputs,
        intent,
        None,
        clocks,
        &mut ReopenEvidence::default(),
    )
    .await
}

/// Both admitted services and their corresponding Raft peers must be running.
pub async fn rejoin(active: [&Control; 2], input: Input<'_>) -> Result<Owner, DriverError> {
    rejoin_inner(active, input, None).await
}

async fn rejoin_inner(
    active: [&Control; 2],
    input: Input<'_>,
    clock: Option<PrimaryClock>,
) -> Result<Owner, DriverError> {
    if !Arc::ptr_eq(&active[0].endpoint.cohort, &active[1].endpoint.cohort)
        || active[0].endpoint.cohort.dispatch.is_some() != clock.is_some()
    {
        return Err(TransportError::ProtectedPeer.into());
    }
    for peer in active {
        peer.live()?;
    }
    let [owner] = attach(
        active[0].replica.group.clone(),
        active[0].endpoint.cohort.clone(),
        [input],
        Intent::Rejoin(active.map(|c| &c.replica)),
        Some(active),
        clock.map(|clock| [clock]),
        &mut ReopenEvidence::default(),
    )
    .await?;
    Ok(owner)
}

#[cfg(test)]
pub(in crate::consensus::driver::application::protected) async fn observed_restart(
    placement: VoterPlacement,
    entity: EntityPath,
    addresses: [SocketAddr; 3],
    inputs: [Input<'_>; 3],
    attempt: &mut ReopenEvidence,
) -> Result<[Owner; 3], DriverError> {
    let cohort = Arc::new(Cohort::new(&placement, addresses)?);
    attach(
        Arc::new(Group { placement, entity }),
        cohort,
        inputs,
        Intent::Restart,
        None,
        None,
        attempt,
    )
    .await
}

async fn attach<const N: usize>(
    group: Arc<Group>,
    cohort: Arc<Cohort>,
    inputs: [Input<'_>; N],
    intent: Intent<'_>,
    active: Option<[&Control; 2]>,
    clocks: Option<[PrimaryClock; N]>,
    attempt: &mut ReopenEvidence,
) -> Result<[Owner; N], DriverError> {
    let plan = Plan { cohort, active };
    let (owners, bound) = start_selected(
        group,
        inputs.map(|i| super::Selected {
            voter: i.voter,
            forwarding: Some((i.server, i.client)),
        }),
        intent,
        attempt,
        Some(plan),
    )
    .await?;
    let mut bound = bound.into_iter();
    let mut clocks = clocks.into_iter().flatten();
    Ok(owners.map(|(mut peer, replica)| {
        if let Some(clock) = clocks.next() {
            peer.0.set_primary_clock(clock);
        }
        let Bound { listener, endpoint } = bound.next().expect("one listener per admitted voter");
        let (stop, stopped) = watch::channel(());
        let control = Control {
            replica,
            endpoint,
            slots: Arc::new(Semaphore::new(SLOTS)),
            borrowers: watch::channel(()).0,
            stopped,
            #[cfg(test)]
            proof: Arc::default(),
        };
        let service = Service {
            listener: Some(listener),
            control: control.clone(),
            stop,
            tasks: JoinSet::new(),
            report: Report::default(),
        };
        (peer, service, control)
    }))
}
