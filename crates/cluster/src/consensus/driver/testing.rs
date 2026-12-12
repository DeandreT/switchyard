//! Explicit local test-only network faults, not voter trust or a new wire
//! protocol. Delivered/released packets still pass the original #359 TCP path.
//! Fixed maxima: eight held/released packets capped at 64 MiB, plus one captured
//! packet bounded by the configured production frame limit.
use domain::{CommandKind, DurableProposal};
use protobuf::Message as _;
use raft::eraftpb::{Entry, Message, MessageType};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};
use tokio::sync::{Notify, Semaphore};

use super::{
    DriverHandle,
    input::{Event, Operation},
};
use crate::{
    consensus::ConsensusStore,
    transport::{PeerHandler, TransportError},
};

#[cfg(all(target_os = "linux", debug_assertions))]
pub const NATIVE_PERSISTENCE_CREATE_QUEUE: &str = "persistence-boundary";

#[cfg(all(target_os = "linux", debug_assertions))]
pub struct NativeCreateAppend {
    pub term: u64,
    pub index: u64,
    pub digest: String,
}

/// Identify the actual original in a backend batch, not in an outbound message
/// or a fixture-provided proposal. Only the one named native queue can match.
#[cfg(all(target_os = "linux", debug_assertions))]
pub fn native_create_append(
    batch: &storage::WriteBatch,
) -> Result<Option<NativeCreateAppend>, crate::consensus::ConsensusError> {
    use crate::consensus::{ENTRY, codec::decode_entry, key as record_key};
    use domain::DurableProposalAuthority;

    let prefix = record_key(ENTRY);
    for mutation in batch.mutations() {
        let storage::Mutation::Put { key, value } = mutation else {
            continue;
        };
        if !key.starts_with(&prefix) {
            continue;
        }
        let entry = decode_entry(key, value)?;
        if entry.data.is_empty() {
            continue;
        }
        let original = DurableProposal::decode(&entry.data)?;
        let command = original.command();
        if matches!(original.authority(), DurableProposalAuthority::Unbound)
            && command.namespace.as_str() == "tenant"
            && command.entity.as_str() == NATIVE_PERSISTENCE_CREATE_QUEUE
            && matches!(&command.kind, CommandKind::CreateQueue { .. })
        {
            return Ok(Some(NativeCreateAppend {
                term: entry.term,
                index: entry.index,
                digest: format!("{:x}", Sha256::digest(&entry.data)),
            }));
        }
    }
    Ok(None)
}

/// A fixed-size observation AFTER the original peer event has stepped the core
/// and completed Ready persistence. These are the core's actual progress values,
/// not a reconstructed quorum or a writable progress/test admission interface.
#[derive(Clone, Copy, Debug)]
pub struct ProcessedAppend {
    pub from: u64,
    pub term: u64,
    pub index: u64,
    pub reject: bool,
    pub core_term: u64,
    pub matched: [u64; 3],
    pub voters: [u64; 3],
    pub commit: u64,
    pub rejected_before_success: bool,
}

struct DispatchState {
    // Single-use states: idle, armed, held, released, actually returned.
    phase: AtomicU8,
    release: Semaphore,
}
impl Default for DispatchState {
    fn default() -> Self {
        Self {
            phase: AtomicU8::new(0),
            release: Semaphore::new(0),
        }
    }
}

/// One selected genuine PeerHandler original pauses AFTER its admitted driver
/// work completes, before returning to the transport. Retirement does not release
/// it. There is one slot/permit, no timer, detached task or unrelated pending work.
#[derive(Clone, Default)]
pub struct DispatchGate {
    inner: Arc<DispatchState>,
}
impl DispatchGate {
    pub fn arm(&self) -> bool {
        self.inner
            .phase
            .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
    pub fn held(&self) -> bool {
        self.inner.phase.load(Ordering::SeqCst) == 2
    }
    pub fn returned(&self) -> bool {
        self.inner.phase.load(Ordering::SeqCst) == 4
    }
    pub fn release(&self) -> bool {
        if self
            .inner
            .phase
            .compare_exchange(2, 3, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        self.inner.release.add_permits(1);
        true
    }
    async fn pause_original(&self) {
        if self
            .inner
            .phase
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        self.inner
            .release
            .acquire()
            .await
            .expect("test dispatch gate")
            .forget();
        self.inner.phase.store(4, Ordering::SeqCst);
    }
}
pub(super) struct Handler {
    pub handle: DriverHandle,
    pub gate: DispatchGate,
}
impl PeerHandler for Handler {
    async fn dispatch(&self, message: Message) -> Result<(), TransportError> {
        let result = self.handle.dispatch(message).await;
        if result.is_ok() {
            self.gate.pause_original().await;
        }
        result
    }
}

pub(super) fn append_metadata(event: &Event) -> Option<(u64, u64, u64, bool)> {
    match &event.op {
        Operation::Peer(m, _) if m.get_msg_type() == MessageType::MsgAppendResponse => {
            Some((m.from, m.term, m.index, m.reject))
        }
        _ => None,
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Rule {
    pub peer: u64,
    pub kind: MessageType,
    pub min_index: u64,
}
impl Rule {
    fn matches(self, message: &Message) -> bool {
        self.peer == message.to
            && self.kind == message.get_msg_type()
            && message.index >= self.min_index
    }
}
#[derive(Default)]
struct State {
    application_paused: bool,
    blocked: [u64; 3],
    hold: Option<Rule>,
    capture: Option<Rule>,
    captured: Option<Message>,
    held: VecDeque<Message>,
    released: VecDeque<Message>,
    bytes: usize,
    observe: Option<(u64, u64)>,
    rejected_before_success: bool,
    processed: Option<ProcessedAppend>,
    process: ProcessFaults,
}

// Only the ordinary three-process fixture uses these fixed-size observations.
#[derive(Default)]
struct ProcessFaults {
    active: bool,
    #[cfg(all(target_os = "linux", debug_assertions))]
    native_create_reply_loss: Option<u64>,
    partition_on_create: Option<[u64; 3]>,
    tail: Option<(u64, u64)>,
    drop_campaign: bool,
    hold_read_after: Option<(u64, [u8; 16])>,
    block_read_responses: bool,
    saved_reply: Option<Message>,
    read: Option<ReadResponse>,
    watch: Option<[u8; 32]>,
    observed: u32,
    replaying: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadResponse {
    pub term: u64,
    pub context: [u8; 16],
}

impl ReadResponse {
    fn from(message: &Message) -> Option<Self> {
        let bytes: &[u8] = &message.context;
        let context = bytes.try_into().ok()?;
        Some(Self {
            term: message.term,
            context,
        })
    }
}

fn is_partition_original(entry: &Entry) -> bool {
    DurableProposal::decode(&entry.data).is_ok_and(|proposal| {
        proposal.command().entity.as_str() == "partition-loser"
            && matches!(proposal.command().kind, CommandKind::CreateQueue { .. })
    })
}
#[derive(Clone, Default)]
pub struct NetworkControl {
    state: Arc<Mutex<State>>,
    notify: Arc<Notify>,
}
pub(super) enum Disposition {
    Deliver(Message),
    Held,
    Lost,
}
impl NetworkControl {
    /// A bounded pre-phase frontier. Never interrupts a begun backend call.
    pub fn pause_application(&self, paused: bool) {
        self.state.lock().expect("test links").application_paused = paused;
        self.notify.notify_one();
    }
    pub(super) fn application_paused(&self) -> bool {
        self.state.lock().expect("test links").application_paused
    }
    pub fn observe_append(&self, from: u64, index: u64) {
        let mut state = self.state.lock().expect("test links");
        state.observe = Some((from, index));
        state.rejected_before_success = false;
        state.processed = None;
    }
    pub fn processed_append(&self) -> Option<ProcessedAppend> {
        self.state.lock().expect("test links").processed
    }
    pub(super) fn observe_processed<B: storage::ConsensusBackend>(
        &self,
        metadata: Option<(u64, u64, u64, bool)>,
        core: &raft::RawNode<ConsensusStore<B>>,
    ) {
        let Some((from, term, index, reject)) = metadata else {
            return;
        };
        let mut state = self.state.lock().expect("test links");
        if state.observe != Some((from, index))
            || term != core.raft.term
            || core.raft.state != raft::StateRole::Leader
        {
            return;
        }
        if reject {
            state.rejected_before_success = true;
            return;
        }
        if state.processed.is_some() {
            return;
        }
        let voters = core.store().identity().voters().each_ref().map(|v| v.id);
        state.processed = Some(ProcessedAppend {
            from,
            term,
            index,
            reject,
            core_term: core.raft.term,
            matched: voters.map(|id| core.raft.prs().get(id).expect("fixed core voter").matched),
            voters,
            commit: core
                .store()
                .hard_state()
                .expect("usable observed store")
                .commit,
            rejected_before_success: state.rejected_before_success,
        });
    }
    pub fn block(&self, peers: [u64; 3]) {
        self.state.lock().expect("test links").blocked = peers;
    }
    pub fn blocked(&self, peer: u64) -> bool {
        self.state
            .lock()
            .expect("test links")
            .blocked
            .contains(&peer)
    }
    pub fn enable_process_fixture(&self) {
        self.state.lock().expect("test links").process.active = true;
    }

    #[cfg(all(target_os = "linux", debug_assertions))]
    pub fn arm_native_create_reply_loss(&self, ingress: u64) -> bool {
        let mut state = self.state.lock().expect("test links");
        if !state.process.active || state.process.native_create_reply_loss.is_some() {
            return false;
        }
        state.process.native_create_reply_loss = Some(ingress);
        true
    }

    #[cfg(all(target_os = "linux", debug_assertions))]
    pub(super) fn take_native_create_reply_loss(&self, ingress: u64) -> bool {
        let mut state = self.state.lock().expect("test links");
        if state.process.native_create_reply_loss != Some(ingress) {
            return false;
        }
        state.process.native_create_reply_loss = None;
        true
    }
    /// Cut both directions at the first append of the fixture's actual native
    /// create. The driver stages these messages only after persisting Ready.
    pub fn partition_on_create(&self, peers: [u64; 3]) {
        let mut state = self.state.lock().expect("test links");
        state.process.partition_on_create = Some(peers);
        state.process.tail = None;
    }
    pub fn partition_tail(&self) -> Option<(u64, u64)> {
        self.state.lock().expect("test links").process.tail
    }
    pub fn drop_campaign(&self, drop: bool) {
        self.state.lock().expect("test links").process.drop_campaign = drop;
    }
    pub fn hold_read_reply(&self, to: u64, after: [u8; 16]) {
        let mut state = self.state.lock().expect("test links");
        state.process.hold_read_after = Some((to, after));
        state.process.saved_reply = None;
        state.process.replaying = false;
    }
    pub fn saved_read_reply(&self) -> Option<ReadResponse> {
        self.state
            .lock()
            .expect("test links")
            .process
            .saved_reply
            .as_ref()
            .and_then(ReadResponse::from)
    }
    pub fn saved_read_reply_digest(&self) -> Option<[u8; 32]> {
        self.state
            .lock()
            .expect("test links")
            .process
            .saved_reply
            .as_ref()
            .map(read_packet_digest)
    }
    pub fn last_read(&self) -> Option<ReadResponse> {
        self.state.lock().expect("test links").process.read
    }
    pub fn block_read_responses(&self, block: bool) {
        self.state
            .lock()
            .expect("test links")
            .process
            .block_read_responses = block;
    }
    pub fn replay_read_reply(&self) -> bool {
        let mut state = self.state.lock().expect("test links");
        let Some(packet) = state.process.saved_reply.clone() else {
            return false;
        };
        state.process.replaying = true;
        drop(state);
        self.replay(packet)
    }
    pub fn watch_read_reply(&self, digest: [u8; 32]) {
        let mut state = self.state.lock().expect("test links");
        state.process.watch = Some(digest);
        state.process.observed = 0;
    }
    pub fn observed_read_replies(&self) -> u32 {
        self.state.lock().expect("test links").process.observed
    }
    pub fn clear_process_fixture(&self) {
        let mut state = self.state.lock().expect("test links");
        state.blocked = [0; 3];
        state.process = ProcessFaults::default();
    }
    pub(super) fn watched_read_reply(&self, event: &Event) -> bool {
        let Operation::Peer(message, _) = &event.op else {
            return false;
        };
        if message.get_msg_type() != MessageType::MsgHeartbeatResponse {
            return false;
        }
        self.state
            .lock()
            .expect("test links")
            .process
            .watch
            .is_some_and(|watch| {
                ReadResponse::from(message).is_some() && read_packet_digest(message) == watch
            })
    }
    pub(super) fn blocked_incoming(&self, event: &Event) -> bool {
        let Operation::Peer(message, _) = &event.op else {
            return false;
        };
        let state = self.state.lock().expect("test links");
        state.process.active && state.blocked.contains(&message.from)
    }
    pub(super) fn note_watched_read_reply(&self) {
        let mut state = self.state.lock().expect("test links");
        state.process.observed = state.process.observed.saturating_add(1);
    }
    pub fn hold(&self, rule: Option<Rule>) {
        self.state.lock().expect("test links").hold = rule;
    }
    pub fn capture(&self, rule: Option<Rule>) {
        let mut s = self.state.lock().expect("test links");
        s.capture = rule;
        s.captured = None;
    }
    pub fn captured(&self) -> Option<Message> {
        self.state.lock().expect("test links").captured.clone()
    }
    pub fn held(&self) -> usize {
        self.state.lock().expect("test links").held.len()
    }
    pub fn release(&self) {
        let mut s = self.state.lock().expect("test links");
        s.hold = None;
        while let Some(m) = s.held.pop_front() {
            s.released.push_back(m);
        }
        drop(s);
        self.notify.notify_one();
    }
    pub fn replay(&self, message: Message) -> bool {
        let mut s = self.state.lock().expect("test links");
        let bytes = message.compute_size() as usize;
        if s.held.len() + s.released.len() >= 8 || s.bytes + bytes > 64 * 1024 * 1024 {
            return false;
        }
        s.bytes += bytes;
        s.released.push_back(message);
        drop(s);
        self.notify.notify_one();
        true
    }
    pub(super) fn intercept(&self, message: Message) -> Disposition {
        let mut s = self.state.lock().expect("test links");
        if s.captured.is_none() && s.capture.is_some_and(|r| r.matches(&message)) {
            s.captured = Some(message.clone());
        }
        if message.get_msg_type() == MessageType::MsgAppend
            && let Some(peers) = s.process.partition_on_create
            && let Some(entry) = message
                .entries
                .iter()
                .find(|entry| is_partition_original(entry))
        {
            s.blocked = peers;
            s.process.partition_on_create = None;
            s.process.tail = Some((entry.term, entry.index));
        }
        if s.blocked.contains(&message.to) || s.process.drop_packet(&message) {
            return Disposition::Lost;
        }
        if s.hold.is_some_and(|r| r.matches(&message)) {
            let bytes = message.compute_size() as usize;
            if s.held.len() + s.released.len() >= 8 || s.bytes + bytes > 64 * 1024 * 1024 {
                return Disposition::Lost;
            }
            s.bytes += bytes;
            s.held.push_back(message);
            Disposition::Held
        } else {
            Disposition::Deliver(message)
        }
    }
    pub(super) async fn changed(&self) {
        self.notify.notified().await;
    }
    pub(super) fn take_released(&self) -> VecDeque<Message> {
        let mut s = self.state.lock().expect("test links");
        let result = std::mem::take(&mut s.released);
        s.bytes -= result
            .iter()
            .map(|m| m.compute_size() as usize)
            .sum::<usize>();
        result
    }
    pub(super) fn clear(&self) {
        *self.state.lock().expect("test links") = State::default();
    }
}

fn read_packet_digest(message: &Message) -> [u8; 32] {
    Sha256::digest(message.write_to_bytes().expect("bounded Raft read reply")).into()
}

impl ProcessFaults {
    fn drop_packet(&mut self, message: &Message) -> bool {
        if !self.active {
            return false;
        }
        match message.get_msg_type() {
            MessageType::MsgRequestPreVote | MessageType::MsgRequestVote => self.drop_campaign,
            MessageType::MsgHeartbeat => {
                if let Some(read) = ReadResponse::from(message) {
                    self.read = Some(read);
                }
                false
            }
            MessageType::MsgHeartbeatResponse => {
                let Some(read) = ReadResponse::from(message) else {
                    // Hold observation acknowledgments too, but never capture
                    // them as a caller's 16-byte ReadIndex witness.
                    return self.block_read_responses && message.context.len() == 17;
                };
                if self
                    .hold_read_after
                    .is_some_and(|(to, after)| message.to == to && read.context > after)
                {
                    if self.saved_reply.is_none() {
                        self.saved_reply = Some(message.clone());
                    }
                    if self.saved_reply.as_ref() == Some(message) {
                        return !self.replaying;
                    }
                }
                self.block_read_responses
            }
            _ => false,
        }
    }
}
