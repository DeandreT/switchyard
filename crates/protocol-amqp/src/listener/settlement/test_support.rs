//! Shared real-wire and actual-owner fixtures for receiving-link custody tests.

#[path = "receiving_leaf_fault_tests.rs"]
mod leaf_fault_tests;

#[path = "receiving_custody_tests/cleanup_notice_tests.rs"]
mod cleanup_notice_tests;

#[path = "session_family_tests.rs"]
mod session_family_tests;

#[path = "connection_family_fixture.rs"]
mod connection_family_fixture;

#[path = "connection_family_tests.rs"]
mod connection_family_tests;

use std::{
    future::{Future, poll_fn},
    io,
    pin::Pin,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use amqp::{
    Accepted, Attach, Begin, Detach, Disposition, End, Flow, Frame, LinkEndpoint, Message, Open,
    PendingDelivery, Performative, ProtocolHeader, ReceiverSettleMode, Role, Sender,
    SenderSettleMode, ServerConnection, ServerSession, Source, read_frame, read_protocol_header,
    write_frame, write_protocol_header,
};
use domain::{
    CommandKind, CommandOutcome, Delivery, EntityPath, NamespaceName, QueueConfig, ReceiveMode,
    SequenceNumber, SessionId, StateMachine,
};
use storage::{
    FjallStore, Key, MemoryStore, Mutation, StateStore, StorageError, StoreSnapshot, Value,
    WriteBatch,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, DuplexStream, ReadBuf, duplex},
    sync::Notify,
    task::Id,
    time::{Instant, timeout, timeout_at},
};

use crate::listener::settlement::{SettlementContext, lock_delivery_tag};
use crate::management::ConnectionManagement;
use crate::{Broker, BrokerRejection};

pub(super) use crate::test_deadline::WAIT;

/// Observe completion without dropping the original command (and grant) from
/// the fixture's evidence.
pub(super) fn delivery_operation(kind: &CommandKind) -> &CommandKind {
    match kind {
        CommandKind::SessionDelivery(delivery) => delivery.operation(),
        kind => kind,
    }
}

pub(super) fn is_complete(kind: &CommandKind) -> bool {
    matches!(delivery_operation(kind), CommandKind::Complete { .. })
}
// Binding is an additional asynchronous owner round trip before acceptance.
// Drive the original until the named store frontier, not just its first Pending.
pub(super) async fn drive_to_gate<F: Future + ?Sized>(future: Pin<&mut F>, gate: &CommitGate) {
    tokio::select! {
        _ = future => panic!("original completed before its held apply"),
        () = gate.reached(false) => {},
    }
}
pub(super) const CHANNEL: u16 = 1;
pub(super) const HANDLE: u32 = 1;
pub(super) const LINK: &str = "owned-settlement";

// This only bounds cooperative async work. Blocking Actor operations and fixture
// destruction still require the qualification runner's external process deadline.
async fn native_wait_until<F: Future>(deadline: Instant, phase: &str, future: F) -> F::Output {
    timeout_at(deadline, future)
        .await
        .unwrap_or_else(|_| panic!("native fixture async deadline expired: {phase}"))
}

#[derive(Default)]
pub(super) struct CommitState {
    key: Vec<u8>,
    put: bool,
    before: bool,
    after: bool,
    allow_before: bool,
    allow_after: bool,
    pub(super) commits: usize,
}

#[derive(Default)]
pub(super) struct CommitGate {
    pub(super) state: Mutex<CommitState>,
    released: Condvar,
    changed: Notify,
}

impl CommitGate {
    pub(super) fn arm(&self, key: Vec<u8>) {
        *self.state.lock().unwrap() = CommitState {
            key,
            ..CommitState::default()
        };
    }

    pub(super) fn arm_put(&self, key: Vec<u8>) {
        *self.state.lock().unwrap() = CommitState {
            key,
            put: true,
            ..CommitState::default()
        };
    }

    fn matches(&self, batch: &WriteBatch) -> bool {
        let state = self.state.lock().unwrap();
        !state.key.is_empty()
            && batch.mutations().iter().any(|mutation| match mutation {
                Mutation::Delete { key } => !state.put && *key == state.key,
                Mutation::Put { key, .. } => state.put && *key == state.key,
            })
    }

    fn pause(&self, after: bool) {
        let mut state = self.state.lock().unwrap();
        if after {
            state.after = true;
            state.commits += 1;
        } else {
            state.before = true;
        }
        self.changed.notify_waiters();
        while !(if after {
            state.allow_after
        } else {
            state.allow_before
        }) {
            state = self.released.wait(state).unwrap();
        }
    }

    pub(super) async fn reached(&self, after: bool) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let reached = {
                    let state = self.state.lock().unwrap();
                    if after { state.after } else { state.before }
                };
                if reached {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("actual broker apply reached gate");
    }

    pub(super) fn release(&self, after: bool) {
        let mut state = self.state.lock().unwrap();
        if after {
            state.allow_after = true;
        } else {
            state.allow_before = true;
        }
        self.released.notify_all();
    }

    pub(super) fn release_all(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.allow_before = true;
        state.allow_after = true;
        self.released.notify_all();
    }
}

#[derive(Clone)]
enum Backend {
    Memory(MemoryStore),
    Durable(FjallStore),
}

#[derive(Clone)]
pub(super) struct GatedStore {
    inner: Backend,
    gate: Arc<CommitGate>,
    pub(super) clock_reads: Arc<AtomicUsize>,
    pub(super) applies: Arc<AtomicUsize>,
}

impl StateStore for GatedStore {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        if key == domain::keys::clock() {
            self.clock_reads.fetch_add(1, Ordering::SeqCst);
        }
        match &self.inner {
            Backend::Memory(store) => store.get(key),
            Backend::Durable(store) => store.get(key),
        }
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        self.applies.fetch_add(1, Ordering::SeqCst);
        let gated = self.gate.matches(&batch);
        if gated {
            self.gate.pause(false);
        }
        match &self.inner {
            Backend::Memory(store) => store.apply(batch)?,
            Backend::Durable(store) => store.apply(batch)?,
        }
        if gated {
            self.gate.pause(true);
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        match &self.inner {
            Backend::Memory(store) => store.snapshot(),
            Backend::Durable(store) => store.snapshot(),
        }
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        match &self.inner {
            Backend::Memory(store) => store.scan_from(prefix, start, limit),
            Backend::Durable(store) => store.scan_from(prefix, start, limit),
        }
    }
}

#[derive(Clone)]
pub(super) struct Submission {
    pub(super) worker: Id,
    pub(super) kind: CommandKind,
    pub(super) returned: bool,
}

#[derive(Clone)]
pub(super) struct ActualBroker {
    pub(super) handle: server::BrokerHandle,
    log: Arc<Mutex<Vec<Submission>>>,
    panic_complete: Arc<AtomicBool>,
}

impl ActualBroker {
    pub(super) fn fail_complete(&self) {
        self.panic_complete.store(true, Ordering::SeqCst);
    }
}

// A unit-test crate and server's normal protocol dependency have distinct
// Broker trait identities. Delegate inherent methods, not the foreign impl.
impl Broker for ActualBroker {
    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<domain::EntityBinding, BrokerRejection> {
        self.handle
            .bind_entity(namespace, entity)
            .await
            .map_err(|error| match error {
                server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                    BrokerRejection::Refused(error)
                }
                other => BrokerRejection::Unavailable(other.to_string()),
            })
    }

    async fn submit_bound(
        &self,
        binding: domain::EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let worker = tokio::task::id();
        self.log.lock().unwrap().push(Submission {
            worker,
            kind: kind.clone(),
            returned: false,
        });
        if is_complete(&kind) && self.panic_complete.load(Ordering::SeqCst) {
            panic!("older-settlement-failure");
        }
        let result = self.handle.submit_bound(binding, kind.clone()).await;
        self.log.lock().unwrap().push(Submission {
            worker,
            kind,
            returned: true,
        });
        result.map_err(|error| match error {
            server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                BrokerRejection::Refused(error)
            }
            other => BrokerRejection::Unavailable(other.to_string()),
        })
    }

    async fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let worker = tokio::task::id();
        self.log.lock().unwrap().push(Submission {
            worker,
            kind: kind.clone(),
            returned: false,
        });
        if is_complete(&kind) && self.panic_complete.load(Ordering::SeqCst) {
            panic!("older-settlement-failure");
        }
        let result = self.handle.submit(namespace, entity, kind.clone()).await;
        self.log.lock().unwrap().push(Submission {
            worker,
            kind,
            returned: true,
        });
        result.map_err(|error| match error {
            server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                BrokerRejection::Refused(error)
            }
            other => BrokerRejection::Unavailable(other.to_string()),
        })
    }

    fn deliverable(&self, _: &NamespaceName, _: &EntityPath) -> impl Future<Output = ()> + Send {
        // These fixtures preload all messages. No wakeup behavior is claimed.
        std::future::pending()
    }
}

// Preserve old name-entry controls while moving fault interception onto the
// actual retained-bound path. No production adapter uses this fixture bridge.
macro_rules! bound_fixture_entries {
    ($this:ident) => {
        async fn bind_entity(
            &$this,
            namespace: domain::NamespaceName,
            entity: domain::EntityPath,
        ) -> Result<domain::EntityBinding, crate::BrokerRejection> {
            $this.actual.bind_entity(namespace, entity).await
        }
        fn submit(
            &$this,
            namespace: domain::NamespaceName,
            entity: domain::EntityPath,
            kind: domain::CommandKind,
        ) -> impl std::future::Future<Output = Result<domain::CommandOutcome, crate::BrokerRejection>> + Send {
            $this.submit_bound(crate::broker::test_binding(namespace, entity), kind)
        }
    };
}
pub(crate) use bound_fixture_entries;

pub(super) struct Actor {
    session: bool,
    binding: Option<domain::EntityBinding>,
    pub(super) clock_calls: Arc<AtomicUsize>,
    owner: Option<server::Broker>,
    pub(super) broker: Option<ActualBroker>,
    store: Option<GatedStore>,
    memory: Option<MemoryStore>,
    directory: Option<tempfile::TempDir>,
    pub(super) gate: Arc<CommitGate>,
    pub(super) log: Arc<Mutex<Vec<Submission>>>,
    pub(super) namespace: NamespaceName,
    pub(super) entity: EntityPath,
    pub(super) clock: server::ManualClock,
}

#[derive(Clone)]
struct ObservedClock {
    clock: server::ManualClock,
    calls: Arc<AtomicUsize>,
}

impl server::Clock for ObservedClock {
    fn now(&self) -> domain::Timestamp {
        self.calls.fetch_add(1, Ordering::SeqCst);
        server::Clock::now(&self.clock)
    }
}

impl Actor {
    pub(super) fn authority(&self) -> crate::broker::ReceivingAuthority {
        if self.session {
            return crate::broker::ReceivingAuthority::Session(self.binding.clone().unwrap());
        }
        crate::broker::ReceivingAuthority::Ordinary(
            self.binding
                .clone()
                .expect("fixture captures once before gated operations"),
        )
    }
    pub(super) fn new(durable: bool, session: bool) -> Self {
        let gate = Arc::new(CommitGate::default());
        let directory = durable.then(|| tempfile::tempdir().unwrap());
        let memory = (!durable).then(MemoryStore::default);
        let inner = match &directory {
            Some(directory) => Backend::Durable(FjallStore::open(directory.path()).unwrap()),
            None => Backend::Memory(memory.as_ref().unwrap().clone()),
        };
        let store = GatedStore {
            inner,
            gate: Arc::clone(&gate),
            clock_reads: Arc::default(),
            applies: Arc::default(),
        };
        let clock = server::ManualClock::at(1_000);
        let clock_calls = Arc::new(AtomicUsize::new(0));
        let owner = server::Broker::spawn(server::LocalProposer::new(
            StateMachine::new(store.clone()),
            ObservedClock {
                clock: clock.clone(),
                calls: clock_calls.clone(),
            },
        ));
        let log = Arc::new(Mutex::new(Vec::new()));
        let broker = ActualBroker {
            handle: owner.handle(),
            log: Arc::clone(&log),
            panic_complete: Arc::new(AtomicBool::new(false)),
        };
        let mut actor = Self {
            session,
            binding: None,
            clock_calls,
            owner: Some(owner),
            broker: Some(broker),
            store: Some(store),
            memory,
            directory,
            gate,
            log,
            namespace: NamespaceName::new("tenant").unwrap(),
            entity: EntityPath::new("orders").unwrap(),
            clock,
        };
        assert_eq!(
            actor.intent(CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: session,
                    ..QueueConfig::default()
                },
            }),
            CommandOutcome::QueueCreated
        );
        actor.binding = Some(
            actor
                .broker
                .as_ref()
                .unwrap()
                .handle
                .bind_entity_blocking(actor.namespace.clone(), actor.entity.clone())
                .unwrap(),
        );
        actor
    }

    pub(super) fn intent(&self, kind: CommandKind) -> CommandOutcome {
        self.broker
            .as_ref()
            .unwrap()
            .handle
            .submit_blocking(self.namespace.clone(), self.entity.clone(), kind)
            .unwrap()
    }

    pub(super) fn send(&self, marker: &str, session: Option<SessionId>) -> SequenceNumber {
        let CommandOutcome::Sent { sequence } = self.intent(CommandKind::Send {
            message_id: marker.to_owned(),
            body: marker.as_bytes().to_vec(),
            time_to_live_millis: None,
            session_id: session,
            scheduled_enqueue_at: None,
            envelope: None,
        }) else {
            panic!("send committed");
        };
        sequence
    }

    pub(super) fn receive(&self) -> Delivery {
        let CommandOutcome::Received(Some(delivery)) = self.intent(CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        }) else {
            panic!("receive committed a lock");
        };
        delivery
    }

    pub(super) fn key(&self, sequence: SequenceNumber) -> Vec<u8> {
        domain::keys::message(&self.namespace, &self.entity, sequence)
    }

    pub(super) fn store(&self) -> &GatedStore {
        self.store.as_ref().unwrap()
    }

    pub(super) fn context(
        &self,
        management: Arc<ConnectionManagement>,
    ) -> SettlementContext<ActualBroker> {
        SettlementContext {
            authority: self.authority(),
            namespace: self.namespace.clone(),
            entity: self.entity.clone(),
            broker: self.broker.as_ref().unwrap().clone(),
            authorization: None,
            management,
        }
    }

    pub(super) fn complete_count(&self) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|submission| !submission.returned && is_complete(&submission.kind))
            .count()
    }

    pub(super) fn reopen(&mut self) {
        self.gate.release_all();
        drop(self.broker.take());
        drop(self.owner.take());
        drop(self.store.take());
        let inner = match &self.directory {
            Some(directory) => Backend::Durable(FjallStore::open(directory.path()).unwrap()),
            None => Backend::Memory(self.memory.as_ref().unwrap().clone()),
        };
        self.store = Some(GatedStore {
            inner,
            gate: Arc::clone(&self.gate),
            clock_reads: Arc::default(),
            applies: Arc::default(),
        });
    }
    pub(super) fn receive_count(&self) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| !entry.returned && matches!(entry.kind, CommandKind::Receive { .. }))
            .count()
    }

    pub(super) fn restart(&mut self) {
        self.reopen();
        let owner = server::Broker::spawn(server::LocalProposer::new(
            StateMachine::new(self.store().clone()),
            self.clock.clone(),
        ));
        self.broker = Some(ActualBroker {
            handle: owner.handle(),
            log: Arc::clone(&self.log),
            panic_complete: Arc::new(AtomicBool::new(false)),
        });
        self.owner = Some(owner);
    }
}

impl Drop for Actor {
    fn drop(&mut self) {
        // Release synchronous owner-thread barriers before its blocking join.
        self.gate.release_all();
        drop(self.broker.take());
        drop(self.owner.take());
    }
}

#[derive(Default)]
struct WriteState {
    blocked: bool,
    entered: bool,
    waker: Option<Waker>,
}

#[derive(Default)]
pub(super) struct WriteGate {
    state: Mutex<WriteState>,
    changed: Notify,
}

impl WriteGate {
    pub(super) fn block(&self) {
        self.state.lock().unwrap().blocked = true;
    }

    pub(super) fn release(&self) {
        let waker = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.blocked = false;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(super) fn release_on_drop(self: &Arc<Self>) -> WriteReleaseGuard {
        WriteReleaseGuard(Arc::clone(self))
    }

    pub(super) async fn reached(&self) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.state.lock().unwrap().entered {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("actual confirmation write reached gate");
    }
}

pub(super) struct WriteReleaseGuard(Arc<WriteGate>);

impl Drop for WriteReleaseGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct GatedIo {
    inner: DuplexStream,
    gate: Arc<WriteGate>,
}

impl AsyncRead for GatedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for GatedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.gate.state.lock().unwrap();
        if state.blocked {
            state.entered = true;
            state.waker = Some(cx.waker().clone());
            self.gate.changed.notify_waiters();
            return Poll::Pending;
        }
        drop(state);
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub(super) fn frame(performative: Performative) -> Frame {
    Frame::Amqp {
        channel: CHANNEL,
        performative: Some(performative),
        payload: Vec::new(),
    }
}

pub(super) async fn performative(peer: &mut DuplexStream) -> Performative {
    performative_until(peer, Instant::now() + WAIT, "wire response").await
}

async fn performative_until(
    peer: &mut DuplexStream,
    deadline: Instant,
    phase: &str,
) -> Performative {
    let Frame::Amqp {
        performative: Some(performative),
        ..
    } = native_wait_until(deadline, phase, read_frame(peer))
        .await
        .unwrap()
    else {
        panic!("actual AMQP frame");
    };
    performative
}

pub(super) struct Wire {
    connection: ServerConnection,
    _session: ServerSession,
    pub(super) sender: Option<Sender>,
    pub(super) peer: DuplexStream,
    pub(super) writes: Arc<WriteGate>,
    pub(super) mode: ReceiverSettleMode,
}

impl Wire {
    pub(super) async fn new(mode: ReceiverSettleMode) -> Self {
        Self::new_with_credit(mode, 64).await
    }

    pub(super) async fn new_with_credit(mode: ReceiverSettleMode, credit: u32) -> Self {
        // All setup steps, including attach, share one async budget.
        let deadline = Instant::now() + WAIT;
        let (inner, mut peer) = duplex(64 * 1024);
        let writes = Arc::new(WriteGate::default());
        let stream = GatedIo {
            inner,
            gate: Arc::clone(&writes),
        };
        let (connection, ()) = native_wait_until(deadline, "Wire setup: Open exchange", async {
            tokio::join!(
                ServerConnection::accept(stream, "settlement-server", None),
                async {
                    write_protocol_header(&mut peer, ProtocolHeader::AMQP)
                        .await
                        .unwrap();
                    assert_eq!(
                        read_protocol_header(&mut peer).await.unwrap(),
                        ProtocolHeader::AMQP
                    );
                    let mut open = frame(Performative::Open(Open::new("settlement-peer")));
                    let Frame::Amqp { channel, .. } = &mut open else {
                        unreachable!()
                    };
                    *channel = 0;
                    write_frame(&mut peer, &open).await.unwrap();
                    assert!(matches!(
                        performative_until(&mut peer, deadline, "Wire setup: Open response").await,
                        Performative::Open(_)
                    ));
                }
            )
        })
        .await;
        let mut connection = connection.unwrap();
        native_wait_until(
            deadline,
            "Wire setup: write Begin",
            write_frame(&mut peer, &frame(Performative::Begin(Begin::default()))),
        )
        .await
        .unwrap();
        let incoming = native_wait_until(
            deadline,
            "Wire setup: incoming session",
            connection.next_incoming_session(),
        )
        .await
        .unwrap();
        let mut session = native_wait_until(
            deadline,
            "Wire setup: accept session",
            connection.accept_session(incoming),
        )
        .await
        .unwrap();
        assert!(matches!(
            performative_until(&mut peer, deadline, "Wire setup: Begin response").await,
            Performative::Begin(_)
        ));
        let sender = Self::attach(&mut session, &mut peer, mode.clone(), credit, deadline).await;
        Self {
            connection,
            _session: session,
            sender: Some(sender),
            peer,
            writes,
            mode,
        }
    }

    async fn attach(
        session: &mut ServerSession,
        peer: &mut DuplexStream,
        mode: ReceiverSettleMode,
        credit: u32,
        deadline: Instant,
    ) -> Sender {
        native_wait_until(
            deadline,
            "Wire attach: write Attach",
            write_frame(
                peer,
                &frame(Performative::Attach(Box::new(Attach {
                    name: LINK.to_owned(),
                    handle: HANDLE,
                    role: Role::Receiver,
                    snd_settle_mode: SenderSettleMode::Unsettled,
                    rcv_settle_mode: mode.clone(),
                    source: Some(Source::new("orders")),
                    target: None,
                    unsettled: None,
                    incomplete_unsettled: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    offered_capabilities: None,
                    desired_capabilities: None,
                    properties: None,
                }))),
            ),
        )
        .await
        .unwrap();
        let incoming = native_wait_until(
            deadline,
            "Wire attach: incoming attach",
            session.next_incoming_attach(),
        )
        .await
        .unwrap();
        let LinkEndpoint::Sender(sender) = native_wait_until(
            deadline,
            "Wire attach: accept attach",
            session.accept_attach(incoming, 1024 * 1024),
        )
        .await
        .unwrap() else {
            panic!("actual native sender");
        };
        let Performative::Attach(response) =
            performative_until(peer, deadline, "Wire attach: Attach response").await
        else {
            panic!("Attach response");
        };
        assert_eq!(response.rcv_settle_mode, mode);
        native_wait_until(
            deadline,
            "Wire attach: write Flow",
            write_frame(
                peer,
                &frame(Performative::Flow(Flow {
                    handle: Some(HANDLE),
                    delivery_count: Some(0),
                    link_credit: Some(credit),
                    incoming_window: 2048,
                    outgoing_window: 2048,
                    ..Flow::default()
                })),
            ),
        )
        .await
        .unwrap();
        sender
    }

    pub(super) async fn reattach(&mut self, credit: u32) -> Sender {
        Self::attach(
            &mut self._session,
            &mut self.peer,
            self.mode.clone(),
            credit,
            Instant::now() + WAIT,
        )
        .await
    }

    pub(super) async fn session_barrier(&mut self, channel: u16) -> ServerSession {
        let deadline = Instant::now() + WAIT;
        let mut begin = frame(Performative::Begin(Begin::default()));
        let Frame::Amqp {
            channel: actual, ..
        } = &mut begin
        else {
            unreachable!()
        };
        *actual = channel;
        native_wait_until(
            deadline,
            "Wire barrier: write Begin",
            write_frame(&mut self.peer, &begin),
        )
        .await
        .unwrap();
        let incoming = native_wait_until(
            deadline,
            "Wire barrier: incoming session",
            self.connection.next_incoming_session(),
        )
        .await
        .unwrap();
        let session = native_wait_until(
            deadline,
            "Wire barrier: accept session",
            self.connection.accept_session(incoming),
        )
        .await
        .unwrap();
        let Frame::Amqp {
            channel: actual,
            performative: Some(Performative::Begin(_)),
            payload,
        } = native_wait_until(
            deadline,
            "Wire barrier: Begin response",
            read_frame(&mut self.peer),
        )
        .await
        .unwrap()
        else {
            panic!("original native command FIFO Begin barrier");
        };
        assert_eq!(actual, channel);
        assert!(payload.is_empty());
        session
    }

    pub(super) async fn detach(&mut self) {
        write_frame(
            &mut self.peer,
            &frame(Performative::Detach(Detach {
                handle: HANDLE,
                closed: true,
                error: None,
            })),
        )
        .await
        .unwrap();
        assert!(matches!(
            performative(&mut self.peer).await,
            Performative::Detach(_)
        ));
    }

    pub(super) async fn end(&mut self) {
        write_frame(
            &mut self.peer,
            &frame(Performative::End(End { error: None })),
        )
        .await
        .unwrap();
        assert!(matches!(
            performative(&mut self.peer).await,
            Performative::End(_)
        ));
    }

    pub(super) async fn start(&mut self, delivery: &Delivery) -> (PendingDelivery, u32) {
        let message: Message = crate::message::write_delivery_from(delivery, None).unwrap();
        let token = delivery.lock.unwrap().token;
        let pending = timeout(
            WAIT,
            self.sender
                .as_ref()
                .unwrap()
                .send_pending(message, lock_delivery_tag(token)),
        )
        .await
        .unwrap()
        .unwrap();
        let Frame::Amqp {
            performative: Some(Performative::Transfer(transfer)),
            payload,
            ..
        } = timeout(WAIT, read_frame(&mut self.peer))
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("actual Transfer");
        };
        assert!(!payload.is_empty());
        assert_eq!(
            transfer.delivery_tag.as_ref(),
            Some(&lock_delivery_tag(token))
        );
        (pending, transfer.delivery_id.unwrap())
    }

    pub(super) async fn accepted(&mut self, id: u32) {
        write_frame(
            &mut self.peer,
            &frame(Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: id,
                last: None,
                settled: self.mode == ReceiverSettleMode::First,
                state: Some(amqp::DeliveryState::Accepted(Accepted)),
                batchable: false,
            })),
        )
        .await
        .unwrap();
    }

    pub(super) async fn confirmed(&mut self, id: u32) {
        let Performative::Disposition(disposition) = performative(&mut self.peer).await else {
            panic!("durable settlement confirmation");
        };
        assert_eq!(disposition.role, Role::Sender);
        assert_eq!(disposition.first, id);
        assert!(disposition.settled);
        assert!(matches!(
            disposition.state,
            Some(amqp::DeliveryState::Accepted(_))
        ));
    }

    pub(super) async fn no_queued_frame(&mut self) {
        let reservation = timeout(WAIT, self.sender.as_ref().unwrap().on_credit())
            .await
            .expect("actual native command FIFO barrier")
            .unwrap();
        let mut byte = [0];
        let mut read = Box::pin(self.peer.read(&mut byte));
        pending_once(read.as_mut()).await;
        drop(read);
        timeout(WAIT, reservation.release())
            .await
            .expect("actual reservation release")
            .unwrap();
    }

    pub(super) async fn stop(&mut self) {
        self.connection.stop();
        timeout(WAIT, self.connection.shutdown())
            .await
            .expect("original native tasks joined")
            .unwrap();
    }
}

pub(super) async fn pending_once<F: Future + ?Sized>(mut future: Pin<&mut F>) {
    let polled =
        tokio::task::unconstrained(poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))).await;
    assert!(
        matches!(polled, Poll::Pending),
        "positive gate must still hold original work"
    );
}

#[derive(Clone, Copy)]
pub(super) enum EagerTarget {
    Grant,
    Receive,
}

#[derive(Clone, Debug)]
pub(super) enum EagerEvent {
    Invoked(CommandKind),
    Captured(CommandOutcome),
    FuturePolled,
    RawReturned(CommandOutcome),
    Completed(Box<CommandKind>, Result<CommandOutcome, BrokerRejection>),
}

#[derive(Default)]
struct EagerState {
    events: Vec<EagerEvent>,
    allow_invocation: bool,
    allow_result: bool,
}

#[derive(Default)]
struct EagerGates {
    state: Mutex<EagerState>,
    changed: Notify,
    invocation: Condvar,
}

impl EagerGates {
    async fn reached(&self, first_poll: bool) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let reached = self.state.lock().unwrap().events.iter().any(|event| {
                    if first_poll {
                        matches!(event, EagerEvent::FuturePolled)
                    } else {
                        matches!(event, EagerEvent::Captured(_))
                    }
                });
                if reached {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("positive eager acquisition frontier");
    }

    fn release_invocation(&self) {
        self.state.lock().unwrap().allow_invocation = true;
        self.invocation.notify_all();
    }

    fn release_result(&self) {
        self.state.lock().unwrap().allow_result = true;
        self.changed.notify_waiters();
    }

    async fn result_ready(&self) {
        {
            let mut state = self.state.lock().unwrap();
            state.events.push(EagerEvent::FuturePolled);
        }
        self.changed.notify_waiters();
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().unwrap().allow_result {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Clone)]
pub(super) struct EagerAcquisitionBroker {
    actor: Arc<Actor>,
    target: EagerTarget,
    gates: Arc<EagerGates>,
}

impl EagerAcquisitionBroker {
    pub(super) fn new(actor: Arc<Actor>, target: EagerTarget) -> Self {
        Self {
            actor,
            target,
            gates: Arc::new(EagerGates::default()),
        }
    }

    pub(super) fn guard(&self) -> EagerReleaseGuard {
        EagerReleaseGuard {
            actor: Arc::clone(&self.actor),
            gates: Arc::clone(&self.gates),
        }
    }

    pub(super) async fn captured(&self) -> CommandOutcome {
        self.gates.reached(false).await;
        self.events()
            .into_iter()
            .find_map(|event| match event {
                EagerEvent::Captured(outcome) => Some(outcome),
                _ => None,
            })
            .unwrap()
    }

    pub(super) async fn first_poll(&self) {
        self.gates.reached(true).await;
    }

    pub(super) fn release_invocation(&self) {
        self.gates.release_invocation();
    }

    pub(super) fn release_result(&self) {
        self.gates.release_result();
    }

    pub(super) fn events(&self) -> Vec<EagerEvent> {
        self.gates.state.lock().unwrap().events.clone()
    }
}

impl Broker for EagerAcquisitionBroker {
    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<domain::EntityBinding, BrokerRejection> {
        self.actor
            .broker
            .as_ref()
            .unwrap()
            .bind_entity(namespace, entity)
            .await
    }

    fn submit(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        kind: CommandKind,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send {
        self.submit_bound(crate::broker::test_binding(namespace, entity), kind)
    }

    fn submit_bound(
        &self,
        binding: domain::EntityBinding,
        kind: CommandKind,
    ) -> impl Future<Output = Result<CommandOutcome, BrokerRejection>> + Send {
        assert_eq!(binding.namespace(), &self.actor.namespace);
        assert_eq!(binding.target(), &self.actor.entity);
        self.gates
            .state
            .lock()
            .unwrap()
            .events
            .push(EagerEvent::Invoked(kind.clone()));
        let eager = matches!(
            (self.target, &kind),
            (EagerTarget::Grant, CommandKind::AcceptSession { .. })
                | (EagerTarget::Receive, CommandKind::Receive { .. })
        );
        // Apply on the real owner thread during method invocation,
        // before a future exists. It intentionally bypasses ActualBroker's log.
        let captured = eager.then(|| {
            let outcome = self
                .actor
                .broker
                .as_ref()
                .unwrap()
                .handle
                .submit_bound_blocking(binding.clone(), kind.clone())
                .unwrap();
            let mut state = self.gates.state.lock().unwrap();
            state.events.push(EagerEvent::Captured(outcome.clone()));
            self.gates.changed.notify_waiters();
            while !state.allow_invocation {
                state = self.gates.invocation.wait(state).unwrap();
            }
            outcome
        });
        let actual = self.actor.broker.as_ref().unwrap().clone();
        let gates = Arc::clone(&self.gates);
        async move {
            if let Some(outcome) = captured {
                gates.result_ready().await;
                gates
                    .state
                    .lock()
                    .unwrap()
                    .events
                    .push(EagerEvent::RawReturned(outcome.clone()));
                Ok(outcome)
            } else {
                let result = actual.submit_bound(binding, kind.clone()).await;
                gates
                    .state
                    .lock()
                    .unwrap()
                    .events
                    .push(EagerEvent::Completed(Box::new(kind), result.clone()));
                result
            }
        }
    }

    fn deliverable(&self, _: &NamespaceName, _: &EntityPath) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

pub(super) struct EagerReleaseGuard {
    actor: Arc<Actor>,
    gates: Arc<EagerGates>,
}

impl Drop for EagerReleaseGuard {
    fn drop(&mut self) {
        self.actor.gate.release_all();
        self.gates.release_invocation();
        self.gates.release_result();
    }
}

pub(super) fn assert_eager_release(
    events: &[EagerEvent],
    expected: &CommandOutcome,
    hold: &domain::SessionHold,
) -> CommandKind {
    let [
        EagerEvent::Invoked(kind),
        EagerEvent::Captured(captured),
        EagerEvent::FuturePolled,
        EagerEvent::RawReturned(returned),
        EagerEvent::Invoked(release),
        EagerEvent::Completed(completed, result),
    ] = events
    else {
        panic!("one eager result must return before exact cleanup: {events:?}");
    };
    assert_eq!(captured, expected);
    assert_eq!(returned, expected);
    let release_kind = CommandKind::ReleaseSession {
        session: hold.clone(),
    };
    assert_eq!(release, &release_kind);
    assert_eq!(completed.as_ref(), &release_kind);
    assert_eq!(result, &Ok(CommandOutcome::SessionReleased));
    kind.clone()
}

pub(super) fn acquisition_counters(actor: &Actor) -> domain::QueueCounters {
    actor
        .store()
        .get(&domain::keys::queue_counters(
            &actor.namespace,
            &actor.entity,
        ))
        .unwrap()
        .map(|bytes| domain::codec::decode(&bytes).unwrap())
        .unwrap_or_default()
}

mod native_fixture_controls {
    //! Establish each gate ordering by polling and triggering it explicitly,
    //! rather than relying on scheduler delays or sleeps.

    use super::*;
    use std::{sync::atomic::AtomicUsize, task::Wake};

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn blocked_writer() -> (GatedIo, DuplexStream, Arc<WriteGate>) {
        let (inner, peer) = duplex(16);
        let gate = Arc::new(WriteGate::default());
        gate.block();
        (
            GatedIo {
                inner,
                gate: Arc::clone(&gate),
            },
            peer,
            gate,
        )
    }

    #[tokio::test(flavor = "current_thread")]
    #[should_panic(expected = "native fixture async deadline expired: pending deadline control")]
    async fn expired_native_deadline_rejects_pending_work_with_its_phase() {
        native_wait_until(
            Instant::now() - Duration::from_secs(1),
            "pending deadline control",
            std::future::pending::<()>(),
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_deadline_preserves_ready_work() {
        assert_eq!(
            native_wait_until(Instant::now() + WAIT, "ready control", async { 17 }).await,
            17
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_gate_observes_notification_before_wait() {
        let (mut writer, _peer, gate) = blocked_writer();
        let _release = gate.release_on_drop();
        let waker = Waker::from(Arc::new(WakeCount::default()));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut writer).poll_write(&mut cx, b"x").is_pending());

        // notify_waiters retained no permit: the sticky entered state must be
        // sufficient when the observer starts only after the writer's poll.
        let mut reached = std::pin::pin!(gate.reached());
        assert!(reached.as_mut().poll(&mut cx).is_ready());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_gate_wakes_waiter_registered_before_notification() {
        let (mut writer, _peer, gate) = blocked_writer();
        let _release = gate.release_on_drop();
        let observer_wakes = Arc::new(WakeCount::default());
        let observer_waker = Waker::from(Arc::clone(&observer_wakes));
        let mut observer_cx = Context::from_waker(&observer_waker);
        let mut reached = std::pin::pin!(gate.reached());
        assert!(reached.as_mut().poll(&mut observer_cx).is_pending());
        assert_eq!(observer_wakes.0.load(Ordering::SeqCst), 0);

        let writer_waker = Waker::from(Arc::new(WakeCount::default()));
        let mut writer_cx = Context::from_waker(&writer_waker);
        assert!(
            Pin::new(&mut writer)
                .poll_write(&mut writer_cx, b"x")
                .is_pending()
        );
        assert_eq!(observer_wakes.0.load(Ordering::SeqCst), 1);
        assert!(reached.as_mut().poll(&mut observer_cx).is_ready());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_release_guard_wakes_the_original_writer_once() {
        let (mut writer, mut peer, gate) = blocked_writer();
        let release = gate.release_on_drop();
        let wakes = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut writer).poll_write(&mut cx, b"x").is_pending());
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0);

        drop(release);
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
        assert!(!gate.state.lock().unwrap().blocked);
        assert!(matches!(
            Pin::new(&mut writer).poll_write(&mut cx, b"x"),
            Poll::Ready(Ok(1))
        ));
        gate.release();
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1);

        let mut bytes = [0];
        let mut read = ReadBuf::new(&mut bytes);
        assert!(matches!(
            Pin::new(&mut peer).poll_read(&mut cx, &mut read),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(read.filled(), b"x");
    }
}
