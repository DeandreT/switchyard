//! Same-build loopback frames. Persistence still uses the existing codecs.

use std::io::{self, Write};
use std::sync::Arc;

use domain::{
    AdminCatalogEntry, AdminCatalogPage, BoundCommand, Command, CommandKind, DurableProposal,
    DurableProposalAuthority, EntityPath, IndexedApplyOutcome, NamespaceName, ReplicatedProposal,
    SequenceNumber, Timestamp, TransactionPlacement,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::super::{
    ApplicationResult, AttemptError, PrimaryError, QueueCreateTrace, ReadQuery, ReadResult,
    ReadValue, Reply, Work, queue_create_trace,
};

pub(super) const REQUEST_BYTES: usize = domain::MAX_DURABLE_PROPOSAL_BYTES + 128;
pub(super) const REPLY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(super) enum Request {
    Mutation(Vec<u8>),
    Read(ReadQuery),
    Observe,
}

pub(super) enum ReceiptTrace {
    None,
    Receive,
    QueueCreate(QueueCreateTrace),
}

impl Request {
    pub(super) fn from_work(work: &Work) -> Self {
        match work {
            Work::Observe => Self::Observe,
            Work::Mutate(bytes) => Self::Mutation(bytes.to_vec()),
            Work::Read(query) => Self::Read(query.clone()),
        }
    }

    pub(super) fn into_work(
        self,
        expected_placement: &TransactionPlacement,
    ) -> Result<(Work, ReceiptTrace), PrimaryError> {
        let namespace = expected_placement.namespace();
        match self {
            Self::Observe => Ok((Work::Observe, ReceiptTrace::None)),
            Self::Read(
                ReadQuery::NamespacePolicy
                | ReadQuery::NativeAdminEntity(_)
                | ReadQuery::NativeAdminSubscription { .. },
            ) => Err(PrimaryError::InvalidRead),
            Self::Read(query) => {
                query.validate()?;
                Ok((Work::Read(query), ReceiptTrace::None))
            }
            Self::Mutation(bytes) => match ReplicatedProposal::decode(&bytes)? {
                ReplicatedProposal::Command(proposal) => {
                    if &proposal.command().namespace != namespace {
                        return Err(PrimaryError::WrongNamespace);
                    }
                    super::check_command(&proposal.command().kind)?;
                    if proposal.command().issued_at != Timestamp::UNIX_EPOCH
                        || matches!(
                            proposal.command().kind,
                            CommandKind::BeginEntityRetirement
                                | CommandKind::ContinueEntityRetirement { .. }
                        )
                    {
                        return Err(domain::DurableProposalError::InvalidAuthority.into());
                    }
                    // Do not reconstruct authority or send different bytes to the
                    // actual primary. It stamps the admitted command as usual.
                    let receive = tracing::enabled!(target: "switchyard_receipt", tracing::Level::DEBUG)
                        && matches!(proposal.authority(), DurableProposalAuthority::Bound(_))
                        && matches!(
                            proposal.command().kind,
                            CommandKind::Receive {
                                mode: domain::ReceiveMode::PeekLock,
                                session: None,
                                ..
                            }
                        )
                        && std::env::var("SWITCHYARD_TRACE_RECEIVE_ENTITY")
                            .is_ok_and(|entity| entity == proposal.command().entity.as_str());
                    let command = proposal.command();
                    let trace = if receive {
                        ReceiptTrace::Receive
                    } else if let Some(trace) =
                        queue_create_trace(&command.namespace, &command.entity, &command.kind)
                    {
                        ReceiptTrace::QueueCreate(trace)
                    } else {
                        ReceiptTrace::None
                    };
                    Ok((Work::Mutate(Arc::from(bytes)), trace))
                }
                ReplicatedProposal::Transaction(transaction) => {
                    if transaction.placement().namespace() != namespace {
                        return Err(PrimaryError::WrongNamespace);
                    }
                    if transaction.placement() != expected_placement {
                        return Err(PrimaryError::PlacementMismatch);
                    }
                    if transaction.issued_at() != Timestamp::UNIX_EPOCH {
                        return Err(domain::DurableProposalError::InvalidAuthority.into());
                    }
                    Ok((Work::Mutate(Arc::from(bytes)), ReceiptTrace::None))
                }
                ReplicatedProposal::ForwardingOutbox(_)
                | ReplicatedProposal::Lease(_)
                | ReplicatedProposal::ForwardingDelivery(_) => Err(PrimaryError::Unavailable),
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum Response {
    Reroute,
    Error(PrimaryError),
    Mutation {
        term: u64,
        raft_index: u64,
        ordinal: u64,
        outcome: IndexedApplyOutcome,
    },
    Read {
        term: u64,
        read_index: u64,
        applied_index: u64,
        value: Value,
    },
    Observation(super::super::Barrier),
}

#[derive(Serialize, Deserialize)]
pub(super) enum Value {
    // Reuse the canonical authority envelope; do not expose a raw constructor.
    Binding(Vec<u8>),
    ReadySequences(Vec<SequenceNumber>),
    AdminEntry(Option<AdminCatalogEntry>),
    AdminPage(AdminCatalogPage),
    TimerEntities(Vec<EntityPath>),
    LastAppliedTime(Timestamp),
    TransactionTargetValid,
}

impl Response {
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::Reroute => "pre-admission redirect",
            Self::Error(PrimaryError::Unknown) => "unknown",
            Self::Error(PrimaryError::Unavailable) => "pre-admission unavailable",
            Self::Error(_) => "request refused",
            Self::Mutation {
                outcome: IndexedApplyOutcome::Refused(_),
                ..
            } => "indexed refusal",
            Self::Mutation { .. } => "mutation receipt",
            Self::Read { .. } => "consistent read",
            Self::Observation(_) => "authority observation",
        }
    }

    pub(super) fn from_result(result: Result<Reply, AttemptError>) -> Result<Self, PrimaryError> {
        Ok(match result {
            Ok(Reply::Observation(sample)) => Self::Observation(sample),
            Ok(Reply::Read(result)) => {
                let value = match result.value {
                    ReadValue::Binding(binding) => {
                        let marker = Command::new(
                            binding.namespace().clone(),
                            binding.target().clone(),
                            Timestamp::UNIX_EPOCH,
                            CommandKind::ExpireLocks,
                        );
                        Value::Binding(
                            DurableProposal::bound(BoundCommand::new(binding, marker))?.encode()?,
                        )
                    }
                    ReadValue::ReadySequences(values) => Value::ReadySequences(values),
                    ReadValue::AdminEntry(entry) => Value::AdminEntry(entry),
                    ReadValue::AdminPage(page) => Value::AdminPage(page),
                    ReadValue::TimerEntities(entities) => Value::TimerEntities(entities),
                    ReadValue::LastAppliedTime(time) => Value::LastAppliedTime(time),
                    ReadValue::NamespacePolicy(_)
                    | ReadValue::ForwardingPending(_)
                    | ReadValue::ForwardingSourceLedger(_)
                    | ReadValue::ForwardingDestinationQuota(_) => {
                        return Err(PrimaryError::InvalidRead);
                    }
                    ReadValue::TransactionTargetValid => Value::TransactionTargetValid,
                };
                Self::Read {
                    term: result.term,
                    read_index: result.read_index,
                    applied_index: result.applied_index,
                    value,
                }
            }
            Ok(Reply::Mutation(result)) => Self::Mutation {
                term: result.term,
                raft_index: result.raft_index,
                ordinal: result.application_ordinal,
                outcome: result.outcome,
            },
            Err(AttemptError::Reroute) => Self::Reroute,
            Err(AttemptError::Terminal(error)) => Self::Error(error),
        })
    }

    pub(super) fn into_result(
        self,
        request: &Work,
        namespace: &NamespaceName,
    ) -> Result<Reply, AttemptError> {
        let read_failure = || AttemptError::Terminal(PrimaryError::Unavailable);
        match (self, request) {
            (Self::Observation(sample), Work::Observe)
                if sample.term != 0
                    && sample.read_index != 0
                    && sample.read_index <= sample.committed
                    && sample.applied <= sample.committed =>
            {
                Ok(Reply::Observation(sample))
            }
            (Self::Reroute, _) => Err(AttemptError::Reroute),
            (Self::Error(error), _) => Err(AttemptError::Terminal(error)),
            (
                Self::Mutation {
                    term,
                    raft_index,
                    ordinal,
                    outcome,
                },
                Work::Mutate(_),
            ) if term != 0 && raft_index != 0 && ordinal != 0 && ordinal <= raft_index => {
                Ok(Reply::Mutation(ApplicationResult {
                    term,
                    raft_index,
                    application_ordinal: ordinal,
                    outcome,
                }))
            }
            (
                Self::Read {
                    term,
                    read_index,
                    applied_index,
                    value,
                },
                Work::Read(query),
            ) if term != 0 && read_index != 0 && applied_index >= read_index => {
                let value = match (value, query) {
                    (Value::Binding(bytes), ReadQuery::BindEntity(entity)) => {
                        let proposal =
                            DurableProposal::decode(&bytes).map_err(|_| read_failure())?;
                        let command = proposal.command();
                        let DurableProposalAuthority::Bound(binding) = proposal.authority() else {
                            return Err(read_failure());
                        };
                        if command.issued_at != Timestamp::UNIX_EPOCH
                            || !matches!(command.kind, CommandKind::ExpireLocks)
                            || binding.namespace() != namespace
                            || binding.target() != entity
                        {
                            return Err(read_failure());
                        }
                        ReadValue::Binding(binding.clone())
                    }
                    (Value::ReadySequences(values), ReadQuery::ReadySequences { limit, .. })
                        if values.len() <= *limit =>
                    {
                        ReadValue::ReadySequences(values)
                    }
                    (Value::AdminEntry(entry), ReadQuery::AdminEntity(path))
                        if match &entry {
                            None => true,
                            Some(AdminCatalogEntry::Queue(queue)) => &queue.path == path,
                            Some(AdminCatalogEntry::Topic(topic))
                            | Some(AdminCatalogEntry::FiniteTopic { topic, .. }) => {
                                &topic.path == path
                            }
                            Some(AdminCatalogEntry::Subscription(_)) => false,
                        } =>
                    {
                        ReadValue::AdminEntry(entry)
                    }
                    (Value::AdminEntry(entry), ReadQuery::AdminSubscription { topic, name })
                        if match &entry {
                            None => true,
                            Some(AdminCatalogEntry::Subscription(subscription)) => {
                                &subscription.topic == topic && &subscription.name == name
                            }
                            Some(_) => false,
                        } =>
                    {
                        ReadValue::AdminEntry(entry)
                    }
                    (Value::AdminPage(page), ReadQuery::AdminCatalog { limit, .. })
                        if page.entries.len() <= *limit =>
                    {
                        ReadValue::AdminPage(page)
                    }
                    (Value::TimerEntities(entities), ReadQuery::TimerEntities { limit, .. })
                        if entities.len() <= *limit =>
                    {
                        ReadValue::TimerEntities(entities)
                    }
                    (Value::LastAppliedTime(time), ReadQuery::LastAppliedTime) => {
                        ReadValue::LastAppliedTime(time)
                    }
                    (
                        Value::TransactionTargetValid,
                        ReadQuery::ValidateTransactionTarget { .. },
                    ) => ReadValue::TransactionTargetValid,
                    _ => return Err(read_failure()),
                };
                Ok(Reply::Read(ReadResult {
                    term,
                    read_index,
                    applied_index,
                    value,
                }))
            }
            (_, Work::Mutate(_)) => Err(AttemptError::Terminal(PrimaryError::Unknown)),
            (_, Work::Read(_) | Work::Observe) => Err(read_failure()),
        }
    }
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(io::Error::from(io::ErrorKind::InvalidData));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode(value: &impl Serialize, limit: usize) -> io::Result<Vec<u8>> {
    postcard::to_io(
        value,
        BoundedBuffer {
            bytes: Vec::new(),
            limit,
        },
    )
    .map(|buffer| buffer.bytes)
    .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
}

pub(super) async fn receive<T: DeserializeOwned>(
    stream: &mut TcpStream,
    limit: usize,
) -> io::Result<T> {
    let size = stream.read_u32().await? as usize;
    if size == 0 || size > limit {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await?;
    let (value, trailing) = postcard::take_from_bytes(&bytes)
        .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
    if !trailing.is_empty() {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    Ok(value)
}

pub(super) async fn send(stream: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_all(bytes).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarding_accepts_only_scoped_unstamped_canonical_proposals() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let placement = TransactionPlacement::new(namespace.clone(), [0x5a; 32]);
        let entity = EntityPath::new("orders").unwrap();
        let make = |namespace, time| {
            DurableProposal::unbound(Command::new(
                namespace,
                entity.clone(),
                time,
                CommandKind::ExpireLocks,
            ))
            .encode()
            .unwrap()
        };
        let valid = make(namespace.clone(), Timestamp::UNIX_EPOCH);
        let (Work::Mutate(bytes), _) = Request::Mutation(valid.clone())
            .into_work(&placement)
            .unwrap()
        else {
            panic!("expected original bytes");
        };
        assert_eq!(bytes.as_ref(), valid);
        let foreign = make(
            NamespaceName::new("foreign").unwrap(),
            Timestamp::UNIX_EPOCH,
        );
        assert!(matches!(
            Request::Mutation(foreign).into_work(&placement),
            Err(PrimaryError::WrongNamespace),
        ));
        let stamped = make(namespace.clone(), Timestamp::from_millis(1));
        assert!(matches!(
            Request::Mutation(stamped).into_work(&placement),
            Err(PrimaryError::InvalidCommand(
                domain::DurableProposalError::InvalidAuthority
            )),
        ));
        for version in [11_u32, 12, 16] {
            let mut unsupported = valid.clone();
            unsupported[4..8].copy_from_slice(&version.to_be_bytes());
            assert!(matches!(
                Request::Mutation(unsupported).into_work(&placement),
                Err(PrimaryError::InvalidCommand(domain::DurableProposalError::UnsupportedVersion(v)))
                    if v == version,
            ));
        }
    }

    #[test]
    fn received_frames_refuse_unstaged_destructive_commands_before_owner_dispatch() {
        use domain::ReceiveMode;

        let namespace = NamespaceName::new("tenant").unwrap();
        let placement = TransactionPlacement::new(namespace.clone(), [0x5a; 32]);
        let target = EntityPath::new("orders").unwrap();
        for kind in [
            CommandKind::Receive {
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
            CommandKind::ReceiveDeferred {
                sequences: vec![SequenceNumber::new(1)],
                mode: ReceiveMode::ReceiveAndDelete,
                lock_duration_millis: None,
                session: None,
            },
        ] {
            let bytes = DurableProposal::unbound(Command::new(
                namespace.clone(),
                target.clone(),
                Timestamp::UNIX_EPOCH,
                kind,
            ))
            .encode()
            .unwrap();
            assert!(matches!(
                Request::Mutation(bytes).into_work(&placement),
                Err(PrimaryError::UnstagedReceiveDelete),
            ));
        }
    }

    #[tokio::test]
    async fn oversized_frame_is_refused_before_reading_its_payload() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        client.write_u32((REQUEST_BYTES + 1) as u32).await.unwrap();
        let result = receive::<Request>(&mut stream, REQUEST_BYTES).await;
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidData));
    }

    #[test]
    fn malformed_or_mismatched_replies_keep_read_unavailable_and_mutation_unknown() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let orders = EntityPath::new("orders").unwrap();
        let other = EntityPath::new("other").unwrap();
        let read_work = Work::Read(ReadQuery::ReadySequences {
            entity: orders.clone(),
            limit: 1,
        });
        let mutate_bytes = DurableProposal::unbound(Command::new(
            namespace.clone(),
            orders.clone(),
            Timestamp::UNIX_EPOCH,
            CommandKind::ExpireLocks,
        ))
        .encode()
        .unwrap();
        let mutate_work = Work::Mutate(Arc::from(mutate_bytes));

        // Explicit pre-admission redirect preserves Reroute for both reads and mutations.
        assert!(matches!(
            Response::Reroute.into_result(&read_work, &namespace),
            Err(AttemptError::Reroute)
        ));
        assert!(matches!(
            Response::Reroute.into_result(&mutate_work, &namespace),
            Err(AttemptError::Reroute)
        ));

        // Read reply with applied_index < read_index or over-limit sequences fails as Unavailable.
        assert!(matches!(
            Response::Read {
                term: 1,
                read_index: 5,
                applied_index: 4,
                value: Value::ReadySequences(vec![]),
            }
            .into_result(&read_work, &namespace),
            Err(AttemptError::Terminal(PrimaryError::Unavailable))
        ));
        assert!(matches!(
            Response::Read {
                term: 1,
                read_index: 5,
                applied_index: 5,
                value: Value::ReadySequences(vec![SequenceNumber::new(1), SequenceNumber::new(2)]),
            }
            .into_result(&read_work, &namespace),
            Err(AttemptError::Terminal(PrimaryError::Unavailable))
        ));

        // AdminEntity query rejects mismatched path or subscription entry.
        let admin_entity_work = Work::Read(ReadQuery::AdminEntity(orders.clone()));
        assert!(matches!(
            Response::Read {
                term: 1,
                read_index: 2,
                applied_index: 2,
                value: Value::AdminEntry(Some(AdminCatalogEntry::Queue(domain::AdminQueue {
                    path: other,
                    config: domain::QueueConfig::default(),
                }))),
            }
            .into_result(&admin_entity_work, &namespace),
            Err(AttemptError::Terminal(PrimaryError::Unavailable))
        ));

        // Malformed mutation reply (ordinal > raft_index or wrong reply kind) fails as Unknown.
        assert!(matches!(
            Response::Mutation {
                term: 1,
                raft_index: 3,
                ordinal: 4,
                outcome: IndexedApplyOutcome::AlreadyApplied,
            }
            .into_result(&mutate_work, &namespace),
            Err(AttemptError::Terminal(PrimaryError::Unknown))
        ));
        assert!(matches!(
            Response::Read {
                term: 1,
                read_index: 1,
                applied_index: 1,
                value: Value::LastAppliedTime(Timestamp::UNIX_EPOCH),
            }
            .into_result(&mutate_work, &namespace),
            Err(AttemptError::Terminal(PrimaryError::Unknown))
        ));
    }
}
