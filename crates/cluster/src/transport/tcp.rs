use std::{collections::HashMap, future::Future, sync::Arc};

use raft::eraftpb::Message;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, watch},
    task::{Id, JoinSet},
    time::{Instant, timeout_at},
};

use crate::consensus::ConsensusIdentity;

pub use super::budget::TransportReport;
use super::{
    FRAME_HEADER_BYTES, FrameCodec, RaftTls, TransportError, TransportLimits,
    budget::{LeaseRef, Shared, TransportStatus},
    frame::allocation_charge,
};

#[derive(Clone)]
enum Protection {
    Ordinary,
    Tls(RaftTls),
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    ProtectedTls(Arc<super::protected_tls::Endpoint>),
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    Fixture(Arc<super::protected::Endpoint>),
}

impl Protection {
    fn charge(&self) -> usize {
        match self {
            Self::Ordinary => 0,
            Self::Tls(_) => super::tls::IO_BYTES,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::ProtectedTls(_) => super::tls::IO_BYTES + super::protected::IO_BYTES,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Fixture(_) => super::protected::IO_BYTES,
        }
    }
}

/// Trusted dispatch future. It owns one validated core message. It must retain
/// and await its original work, not spawn detached persistence or retain
/// unaccounted clones after returning. Transport never cancels begun dispatch on
/// peer disconnect, IO deadline, retirement or canceled serve/finish borrowers.
pub trait PeerHandler: Send + Sync + 'static {
    fn dispatch(&self, message: Message)
    -> impl Future<Output = Result<(), TransportError>> + Send;
}

impl<F, R> PeerHandler for F
where
    F: Fn(Message) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), TransportError>> + Send,
{
    fn dispatch(
        &self,
        message: Message,
    ) -> impl Future<Output = Result<(), TransportError>> + Send {
        self(message)
    }
}

struct Outbound {
    frame: Vec<u8>,
    peer: u64,
    deadline: Instant,
    lease: LeaseRef,
    reply: oneshot::Sender<Result<(), TransportError>>,
}
struct Original {
    lease: LeaseRef,
    reply: Option<oneshot::Sender<Result<(), TransportError>>>,
}

/// Local write-and-join completion ONLY, not a peer response or durable ack.
pub struct SendReceipt {
    reply: oneshot::Receiver<Result<(), TransportError>>,
    consumed: bool,
}
impl SendReceipt {
    /// Canceling this borrower preserves the accepted original and its credits.
    pub async fn wait(&mut self) -> Result<(), TransportError> {
        if self.consumed {
            return Err(TransportError::Malformed("receipt consumed"));
        }
        let result = (&mut self.reply).await;
        self.consumed = true;
        result.map_err(|_| TransportError::OwnerLost)?
    }
}

#[derive(Clone)]
pub struct PeerSender {
    codec: FrameCodec,
    shared: Arc<Shared>,
    queue: mpsc::Sender<Outbound>,
    extra_charge: usize,
}
impl PeerSender {
    /// Nonwaiting admission: caller keeps retry policy. No hidden retry,
    /// connection cache, background reader or unbounded pending sender queue.
    pub fn try_send(&self, message: Message) -> Result<SendReceipt, TransportError> {
        let deadline = Instant::now() + self.shared.limits.io_timeout;
        let body_bytes = self.codec.outbound_size(&message)?;
        let charge = allocation_charge(
            FRAME_HEADER_BYTES + body_bytes,
            self.shared.limits.max_entries,
        )? + self.extra_charge;
        let lease = self.shared.reserve(Some(message.to), charge)?;
        let frame = self.codec.encode(&message)?;
        let (reply, receiver) = oneshot::channel();
        self.shared
            .if_live(|| {
                self.queue.try_send(Outbound {
                    frame,
                    peer: message.to,
                    deadline,
                    lease,
                    reply,
                })
            })?
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => TransportError::Busy("outbound queue"),
                mpsc::error::TrySendError::Closed(_) => TransportError::Retired,
            })?;
        Ok(SendReceipt {
            reply: receiver,
            consumed: false,
        })
    }
    pub fn retire(&self) {
        self.shared.retire();
    }
    pub fn status(&self) -> TransportStatus {
        self.shared.status()
    }
    pub fn subscribe(&self) -> watch::Receiver<TransportStatus> {
        self.shared.subscribe()
    }
}

/// Borrowed serve/finish preserve one owner across cancellation. Tasks and their
/// leases remain registered until actual join, including panics. Keep this owner
/// alive until finish returns: dropping/aborting the owner is NOT graceful drain.
/// There is deliberately no detached supervisor or Drop-time success claim.
///
/// ```compile_fail
/// use cluster::transport::{PeerHandler, PeerTransport};
/// fn duplicate<H: PeerHandler>(owner: PeerTransport<H>) {
///     let alias = owner.clone();
/// }
/// ```
#[must_use = "retain the transport and finish its original tasks"]
pub struct PeerTransport<H> {
    codec: FrameCodec,
    protection: Protection,
    shared: Arc<Shared>,
    listener: Option<TcpListener>,
    queue: mpsc::Receiver<Outbound>,
    queue_closed: bool,
    handler: Arc<H>,
    tasks: JoinSet<Result<(), TransportError>>,
    originals: HashMap<Id, Original>,
}

impl<H: PeerHandler> PeerTransport<H> {
    pub(crate) fn raft_tls(&self) -> Option<RaftTls> {
        match &self.protection {
            Protection::Tls(tls) => Some(tls.clone()),
            Protection::Ordinary => None,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Protection::Fixture(_) | Protection::ProtectedTls(_) => None,
        }
    }

    pub async fn bind(
        identity: ConsensusIdentity,
        local: u64,
        limits: TransportLimits,
        handler: H,
    ) -> Result<(Self, PeerSender), TransportError> {
        let codec = FrameCodec::new(identity, local, limits)?;
        Self::listen(codec, handler, Protection::Ordinary).await
    }

    pub async fn bind_tls(
        identity: ConsensusIdentity,
        local: u64,
        limits: TransportLimits,
        tls: RaftTls,
        handler: H,
    ) -> Result<(Self, PeerSender), TransportError> {
        let codec = FrameCodec::new(identity, local, limits)?;
        tls.validate(&codec).await?;
        Self::listen(codec, handler, Protection::Tls(tls)).await
    }

    async fn listen(
        codec: FrameCodec,
        handler: H,
        protection: Protection,
    ) -> Result<(Self, PeerSender), TransportError> {
        let address = codec
            .identity()
            .voters()
            .iter()
            .find(|v| v.id == codec.local_id())
            .ok_or(TransportError::Identity)?
            .endpoint;
        let listener = TcpListener::bind(address).await?;
        Ok(Self::from_listener(codec, listener, handler, protection))
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub(crate) fn attach_protected(
        codec: FrameCodec,
        admitted: super::protected::AdmittedListener,
        handler: H,
    ) -> (Self, PeerSender) {
        use super::protected::AdmittedEndpoint;
        let protection = match admitted.endpoint {
            AdmittedEndpoint::Fixture(endpoint) => Protection::Fixture(endpoint),
            AdmittedEndpoint::Tls(endpoint) => Protection::ProtectedTls(endpoint),
        };
        Self::from_listener(codec, admitted.listener, handler, protection)
    }

    fn from_listener(
        codec: FrameCodec,
        listener: TcpListener,
        handler: H,
        protection: Protection,
    ) -> (Self, PeerSender) {
        let shared = Shared::new(codec.identity().clone(), codec.limits().clone());
        let (sender, queue) = mpsc::channel(codec.limits().max_operations);
        let handle = PeerSender {
            codec: codec.clone(),
            shared: shared.clone(),
            queue: sender,
            extra_charge: protection.charge(),
        };
        (
            Self {
                codec,
                protection,
                shared,
                listener: Some(listener),
                queue,
                queue_closed: false,
                handler: Arc::new(handler),
                tasks: JoinSet::new(),
                originals: HashMap::new(),
            },
            handle,
        )
    }

    pub fn status(&self) -> TransportStatus {
        self.shared.status()
    }
    pub fn retire(&self) {
        self.shared.retire();
    }
    pub async fn finish(&mut self) -> TransportReport {
        self.retire();
        self.serve().await
    }

    pub async fn serve(&mut self) -> TransportReport {
        let mut stop = self.shared.stop_receiver();
        let mut updates = self.shared.subscribe();
        loop {
            if self.shared.status().retired {
                self.listener.take();
                self.queue.close();
                while let Ok(job) = self.queue.try_recv() {
                    let _ = job.reply.send(Err(TransportError::Retired));
                    self.shared.retired_queued();
                }
                if self.tasks.is_empty() {
                    return self.shared.status().report;
                }
                self.reap().await;
                continue;
            }
            updates.borrow_and_update();
            let can_accept = self
                .shared
                .can_accept(FRAME_HEADER_BYTES + self.protection.charge());
            // Default fair selection prevents a hot outbound producer/reaper
            // from permanently outranking inbound accept. Every branch handles
            // at most one original before reconsidering retirement and quotas.
            tokio::select! {
                result = self.tasks.join_next_with_id(), if !self.tasks.is_empty() => {
                    if let Some(result) = result { self.joined(result); }
                }
                _ = stopped(&mut stop) => {},
                job = self.queue.recv(), if !self.queue_closed => {
                    if let Some(job) = job { self.send(job); } else { self.queue_closed = true; }
                }
                accepted = self.listener.as_ref().expect("live listener").accept(), if can_accept => {
                    match accepted {
                        Ok((stream, _)) => self.receive(stream),
                        Err(_) => { self.shared.listener_error(); self.retire(); }
                    }
                }
                _ = updates.changed() => {},
            }
        }
    }

    fn receive(&mut self, stream: TcpStream) {
        let deadline = Instant::now() + self.shared.limits.io_timeout;
        let Ok(lease) = self
            .shared
            .reserve(None, FRAME_HEADER_BYTES + self.protection.charge())
        else {
            return;
        };
        let retained = lease.clone();
        let codec = self.codec.clone();
        let handler = self.handler.clone();
        let stop = self.shared.stop_receiver();
        let protection = self.protection.clone();
        let id = self
            .tasks
            .spawn(async move {
                receive(stream, codec, handler, lease, stop, deadline, protection).await
            })
            .id();
        self.originals.insert(
            id,
            Original {
                lease: retained,
                reply: None,
            },
        );
    }

    fn send(&mut self, job: Outbound) {
        let address = self
            .codec
            .identity()
            .voters()
            .iter()
            .find(|v| v.id == job.peer)
            .expect("validated peer")
            .endpoint;
        let retained = job.lease.clone();
        let shared = self.shared.clone();
        let stop = self.shared.stop_receiver();
        let protection = self.protection.clone();
        let id = self
            .tasks
            .spawn(async move {
                let _lease = job.lease;
                send(
                    address,
                    job.frame,
                    shared,
                    stop,
                    job.deadline,
                    (protection, job.peer),
                )
                .await
            })
            .id();
        self.originals.insert(
            id,
            Original {
                lease: retained,
                reply: Some(job.reply),
            },
        );
    }

    async fn reap(&mut self) {
        if let Some(result) = self.tasks.join_next_with_id().await {
            self.joined(result);
        }
    }
    fn joined(&mut self, result: Result<(Id, Result<(), TransportError>), tokio::task::JoinError>) {
        let (id, result) = match result {
            Ok((id, result)) => (id, result),
            Err(error) => (
                error.id(),
                Err(if error.is_panic() {
                    TransportError::TaskPanic
                } else {
                    TransportError::TaskCancelled
                }),
            ),
        };
        let Original { lease, reply } = self.originals.remove(&id).expect("retained original task");
        let dispatched = lease.lock().expect("lease lock").dispatching;
        self.shared.joined(dispatched, reply.is_some(), &result);
        // The final lease is dropped only here, AFTER original join, even if
        // its task panicked or its caller stopped observing the result.
        drop(lease);
        // Observing completion must also permit immediate quota reuse.
        if let Some(reply) = reply {
            let _ = reply.send(result);
        }
    }
}

impl<H> Drop for PeerTransport<H> {
    fn drop(&mut self) {
        self.shared.retire();
    }
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|v| *v).await;
}

async fn io_until<T>(
    stop: &mut watch::Receiver<bool>,
    deadline: Instant,
    io: impl Future<Output = std::io::Result<T>>,
) -> Result<T, TransportError> {
    until(stop, deadline, async {
        io.await.map_err(TransportError::Io)
    })
    .await
}

async fn until<T>(
    stop: &mut watch::Receiver<bool>,
    deadline: Instant,
    io: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    if *stop.borrow() {
        return Err(TransportError::Retired);
    }
    if Instant::now() >= deadline {
        return Err(TransportError::Deadline);
    }
    tokio::select! {
        biased;
        _ = stopped(stop) => Err(TransportError::Retired),
        result = timeout_at(deadline, io) => result.map_err(|_| TransportError::Deadline)?,
    }
}

async fn receive<H: PeerHandler>(
    stream: TcpStream,
    codec: FrameCodec,
    handler: Arc<H>,
    lease: LeaseRef,
    mut stop: watch::Receiver<bool>,
    deadline: Instant,
    protection: Protection,
) -> Result<(), TransportError> {
    // Drop the entire socket before dispatch, including the TLS session.
    let message = {
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        let mut auth = None;
        let mut tls;
        let mut stream = stream;
        let mut verified = None;
        let reader: &mut (dyn AsyncRead + Unpin + Send) = match &protection {
            Protection::Ordinary => &mut stream,
            Protection::Tls(endpoint) => {
                let (admitted, source) =
                    until(&mut stop, deadline, endpoint.accept(stream, deadline)).await?;
                verified = Some((source, admitted.peer().ok_or(TransportError::Tls)?.clone()));
                tls = admitted;
                &mut tls
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Protection::ProtectedTls(endpoint) => {
                let (admitted, source, probe) =
                    until(&mut stop, deadline, endpoint.accept(stream, deadline, None)).await?;
                if probe {
                    return Ok(());
                }
                verified = Some((source, admitted.peer().ok_or(TransportError::Tls)?.clone()));
                tls = admitted;
                &mut tls
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Protection::Fixture(endpoint) => {
                auth = Some(until(&mut stop, deadline, endpoint.accept(&mut stream)).await?);
                &mut stream
            }
        };
        let mut header = [0; FRAME_HEADER_BYTES];
        io_until(&mut stop, deadline, reader.read_exact(&mut header)).await?;
        let parsed = codec.header(&header)?;
        if Instant::now() >= deadline {
            return Err(TransportError::Deadline);
        }
        if let Some((source, peer)) = &verified
            && (*source != parsed.source || peer.ensure_live().is_err())
        {
            return Err(TransportError::Tls);
        }
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if auth
            .as_ref()
            .is_some_and(|auth| auth.source != parsed.source)
        {
            return Err(TransportError::ProtectedPeer);
        }
        let charge = allocation_charge(
            FRAME_HEADER_BYTES + parsed.body_bytes,
            codec.limits().max_entries,
        )? + protection.charge();
        lease
            .lock()
            .expect("lease lock")
            .identify(parsed.source, charge)?;
        let mut body = vec![0; parsed.body_bytes];
        io_until(&mut stop, deadline, reader.read_exact(&mut body)).await?;
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if let Some(auth) = auth {
            let mut tag = [0; super::protected::TAG_BYTES];
            io_until(&mut stop, deadline, reader.read_exact(&mut tag)).await?;
            auth.verify_frame(&header, &body, &tag)?;
        }
        let message = codec.body(parsed, &body)?;
        drop(body);
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if let Protection::ProtectedTls(endpoint) = &protection {
            endpoint.check_message(&message)?;
        }
        if let Some((_, peer)) = verified {
            peer.ensure_live().map_err(|_| TransportError::Tls)?;
        }
        message
    };
    if Instant::now() >= deadline {
        return Err(TransportError::Deadline);
    }
    lease.lock().expect("lease lock").begin_dispatch()?;
    handler.dispatch(message).await
}

async fn send(
    address: std::net::SocketAddr,
    frame: Vec<u8>,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
    deadline: Instant,
    protection: (Protection, u64),
) -> Result<(), TransportError> {
    let stream = io_until(&mut stop, deadline, TcpStream::connect(address)).await?;
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    if let (Protection::ProtectedTls(endpoint), peer) = &protection {
        return until(
            &mut stop,
            deadline,
            endpoint.send(stream, *peer, deadline, Some(&frame)),
        )
        .await;
    }
    if let (Protection::Tls(tls), peer) = &protection {
        let mut stream = until(&mut stop, deadline, tls.connect(stream, *peer, deadline)).await?;
        io_until(&mut stop, deadline, stream.write_all(&frame)).await?;
        io_until(&mut stop, deadline, stream.flush()).await?;
        stream.ensure_live().map_err(|_| TransportError::Tls)?;
        return if Instant::now() >= deadline {
            Err(TransportError::Deadline)
        } else {
            Ok(())
        };
    }
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    let (mut stream, tag) = {
        let mut stream = stream;
        let tag = match protection.0 {
            Protection::Ordinary => None,
            Protection::Tls(_) | Protection::ProtectedTls(_) => return Err(TransportError::Tls),
            Protection::Fixture(endpoint) => {
                let auth = until(
                    &mut stop,
                    deadline,
                    endpoint.connect(&mut stream, protection.1),
                )
                .await?;
                Some(auth.frame_tag(&frame))
            }
        };
        (stream, tag)
    };
    io_until(&mut stop, deadline, stream.writable()).await?;
    let mut written = 0;
    let mut observed_block = false;
    while written < frame.len() {
        if *stop.borrow() {
            return Err(TransportError::Retired);
        }
        if Instant::now() >= deadline {
            return Err(TransportError::Deadline);
        }
        match stream.try_write(&frame[written..]) {
            Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into()),
            Ok(bytes) => written += bytes,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if written > 0 && !observed_block {
                    observed_block = true;
                    shared.blocked_write();
                }
                io_until(&mut stop, deadline, stream.writable()).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    if let Some(tag) = tag {
        io_until(&mut stop, deadline, stream.write_all(tag.as_ref())).await?;
    }
    // Local write completion is not peer dispatch/persistence confirmation.
    if Instant::now() >= deadline {
        return Err(TransportError::Deadline);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn shared_io_deadline_and_retirement_do_not_restart() {
        let (sender, mut receiver) = watch::channel(false);
        assert!(matches!(
            io_until(
                &mut receiver,
                Instant::now(),
                std::future::pending::<std::io::Result<()>>()
            )
            .await,
            Err(TransportError::Deadline)
        ));
        sender.send_replace(true);
        assert!(matches!(
            io_until(
                &mut receiver,
                Instant::now() + std::time::Duration::from_secs(10),
                std::future::pending::<std::io::Result<()>>()
            )
            .await,
            Err(TransportError::Retired)
        ));
    }
}
