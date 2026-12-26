//! Coordinated protected forwarding admission. Only [`dispatch`] enables
//! requests. Run both owners and finish forwarding before Raft retirement.

pub mod dispatch;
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

pub const ALPN: &[u8] = b"switchyard-protected-forward/1";
const SLOTS: usize = 4;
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

pub(super) struct Plan<'a, const N: usize> {
    cohort: Arc<Cohort>,
    credentials: [(PreparedWorkloadTls, PreparedForwardClientTls); N],
    active: Option<[&'a Control; 2]>,
}

pub(super) struct Reserved<'a> {
    cohort: Arc<Cohort>,
    sockets: Vec<(TcpListener, RaftTls)>,
    active: Option<[&'a Control; 2]>,
}

pub(super) struct Bound {
    listener: TcpListener,
    endpoint: Arc<Endpoint>,
}

impl<'a, const N: usize> Plan<'a, N> {
    pub(super) fn dispatch(&self) -> bool {
        self.cohort.dispatch.is_some()
    }

    pub(super) async fn prepare(
        self,
        placement: &VoterPlacement,
        checked: &[(VoterInput<'_>, RaftTls)],
        timeout: Duration,
    ) -> Result<Reserved<'a>, TransportError> {
        let mut validated = Vec::with_capacity(N);
        for ((voter, _), (server, client)) in checked.iter().zip(self.credentials) {
            let tls = RaftTls::new(placement.clone(), server, client)?;
            tls.validate_local(voter.id, ALPN, Instant::now() + timeout)
                .await?;
            let address = self.cohort.address(placement, voter.id)?;
            validated.push((address, tls));
        }
        let mut sockets = Vec::with_capacity(N);
        for (address, tls) in validated {
            sockets.push((TcpListener::bind(address).await?, tls));
        }
        Ok(Reserved {
            cohort: self.cohort,
            sockets,
            active: self.active,
        })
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

impl Reserved<'_> {
    pub(super) async fn admit(
        self,
        prepared: &[Prepared<'_>],
        deadline: Instant,
    ) -> Result<Vec<Bound>, TransportError> {
        let mut bound = Vec::with_capacity(prepared.len());
        for ((listener, tls), opened) in self.sockets.into_iter().zip(prepared) {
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
                    returning
                        .endpoint
                        .connect(peer.id(), Kind::Probe, deadline)
                        .await?;
                    let ((_, permit), ()) = tokio::try_join!(
                        peer.exchange(returning.endpoint.id(), Kind::Probe, deadline),
                        returning.probe_from(peer.id(), deadline),
                    )?;
                    drop(permit);
                }
                for peer in active {
                    peer.live()?;
                }
            } else {
                for from in &bound {
                    for to in &bound {
                        if from.endpoint.id() != to.endpoint.id() {
                            tokio::try_join!(
                                from.endpoint
                                    .connect(to.endpoint.id(), Kind::Probe, deadline),
                                to.probe_from(from.endpoint.id(), deadline),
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
    async fn probe_from(&self, source: u64, deadline: Instant) -> Result<(), TransportError> {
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

    pub(in crate::consensus::driver) async fn connect_live(
        &self,
        peer: u64,
        deadline: Instant,
    ) -> Result<(AdmittedForwardClientStream<TcpStream>, SemaphorePermit<'_>), TransportError> {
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
    ) -> Result<
        (
            Option<AdmittedForwardClientStream<TcpStream>>,
            SemaphorePermit<'_>,
        ),
        TransportError,
    > {
        self.live()?;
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
                Ok((admitted, slot))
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
}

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
                                    tcp, stream::Receiver::Live(&control.replica), deadline,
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

    pub async fn finish(&mut self) -> Report {
        self.listener.take();
        self.control.slots.close();
        self.stop.send_replace(());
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
    )
    .await?;
    Ok(owner)
}

async fn attach<const N: usize>(
    group: Arc<Group>,
    cohort: Arc<Cohort>,
    inputs: [Input<'_>; N],
    intent: Intent<'_>,
    active: Option<[&Control; 2]>,
    clocks: Option<[PrimaryClock; N]>,
) -> Result<[Owner; N], DriverError> {
    let credentials = inputs
        .each_ref()
        .map(|i| (i.server.clone(), i.client.clone()));
    let plan = Plan {
        cohort,
        credentials,
        active,
    };
    let (owners, bound) = start_selected(
        group,
        inputs.map(|i| i.voter),
        intent,
        &mut ReopenEvidence::default(),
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
