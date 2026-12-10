//! Bounded `SWMFWD1` wire framing for authenticated managed forwarding.
//!
//! Independent of `SWLOCAL1` (`primary/loopback/wire.rs`). Carries only sealed
//! actor evidence and typed command/read payloads — never bearer tokens,
//! certificate bytes, or sender-supplied permission assertions.

use std::io::{self, Write};
use std::sync::Arc;

use auth::policy_admin::{
    MAX_REPLY_BYTES, MAX_REQUEST_BYTES, PolicyAdminError, PolicyMutation, RedactedPolicyView,
    SealedActor,
};
use domain::{
    AdminCatalogEntry, AdminCatalogPage, BoundCommand, Command, CommandKind, DurableProposal,
    DurableProposalAuthority, EntityPath, IndexedApplyOutcome, ManagedProposal,
    ManagedProposalKind, NamespaceName, ReceiveMode, SequenceNumber, Timestamp,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::super::{
    ApplicationResult, AttemptError, AuthorizedMutationOutcome, AuthorizedMutationResult,
    ManagedReply, PolicyMutationResult, PrimaryError, ReadQuery, ReadResult, ReadValue,
    request::RequestWork,
};

pub(super) const REQUEST_BYTES: usize = domain::MAX_DURABLE_PROPOSAL_BYTES + 8 * 1024;
pub(super) const POLICY_REQUEST_BYTES: usize = MAX_REQUEST_BYTES + 512;
pub(super) const REPLY_BYTES: usize = 16 * 1024 * 1024;
pub(super) const POLICY_REPLY_BYTES: usize = MAX_REPLY_BYTES + 512;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::consensus::driver::primary) enum WireRequest {
    PolicyMutation {
        proposal: Vec<u8>,
        actor: Option<Vec<u8>>,
    },
    AuthorizedMutation {
        proposal: Vec<u8>,
        actor: Vec<u8>,
    },
    MaintenanceMutation {
        proposal: Vec<u8>,
    },
    AuthorizedRead {
        query: ReadQuery,
        actor: Vec<u8>,
    },
    MaintenanceRead {
        query: ReadQuery,
    },
}

impl WireRequest {
    pub(super) fn is_mutation(&self) -> bool {
        matches!(
            self,
            Self::PolicyMutation { .. }
                | Self::AuthorizedMutation { .. }
                | Self::MaintenanceMutation { .. }
        )
    }

    pub(super) fn is_policy_operation(&self) -> bool {
        matches!(
            self,
            Self::PolicyMutation { .. }
                | Self::AuthorizedRead {
                    query: ReadQuery::NamespacePolicy,
                    ..
                }
        )
    }

    pub(in crate::consensus::driver::primary) fn into_owner_work(
        self,
        namespace: &NamespaceName,
    ) -> Result<(RequestWork, Option<SealedActor>, bool), PrimaryError> {
        match self {
            Self::PolicyMutation { proposal, actor } => {
                if proposal.len() > POLICY_REQUEST_BYTES {
                    return Err(PrimaryError::Policy(PolicyAdminError::TooLarge));
                }
                let decoded = ManagedProposal::decode(&proposal)?;
                if decoded.namespace() != namespace {
                    return Err(PrimaryError::WrongNamespace);
                }
                if decoded.issued_at() != Timestamp::UNIX_EPOCH {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                }
                let ManagedProposalKind::PolicyMutation { payload, .. } = decoded.kind() else {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                };
                let parsed = PolicyMutation::decode(payload).map_err(PrimaryError::Policy)?;
                let actor = match (&parsed, actor) {
                    (PolicyMutation::Bootstrap { .. }, None) => None,
                    (
                        PolicyMutation::Steward {
                            actor: expected, ..
                        },
                        Some(raw),
                    ) => {
                        let evidence =
                            SealedActor::decode_evidence(&raw).map_err(PrimaryError::Policy)?;
                        if &evidence != expected {
                            return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated));
                        }
                        Some(evidence)
                    }
                    _ => return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated)),
                };
                Ok((
                    RequestWork::ManagedMutate(Arc::from(proposal)),
                    actor,
                    false,
                ))
            }
            Self::AuthorizedMutation { proposal, actor } => {
                if actor.is_empty() {
                    return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated));
                }
                let sealed = SealedActor::decode_evidence(&actor).map_err(PrimaryError::Policy)?;
                let decoded = ManagedProposal::decode(&proposal)?;
                if decoded.namespace() != namespace {
                    return Err(PrimaryError::WrongNamespace);
                }
                if decoded.issued_at() != Timestamp::UNIX_EPOCH {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                }
                let ManagedProposalKind::AuthorizedCommand {
                    actor_evidence,
                    inner,
                } = decoded.kind()
                else {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                };
                if actor_evidence.as_slice() != actor.as_slice() {
                    return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated));
                }
                check_managed_command(&inner.command().kind)?;
                Ok((
                    RequestWork::ManagedMutate(Arc::from(proposal)),
                    Some(sealed),
                    false,
                ))
            }
            Self::MaintenanceMutation { proposal } => {
                let decoded = ManagedProposal::decode(&proposal)?;
                if decoded.namespace() != namespace {
                    return Err(PrimaryError::WrongNamespace);
                }
                if decoded.issued_at() != Timestamp::UNIX_EPOCH {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                }
                if !matches!(
                    decoded.kind(),
                    ManagedProposalKind::MaintenanceCommand { .. }
                ) {
                    return Err(domain::DurableProposalError::InvalidAuthority.into());
                }
                Ok((RequestWork::ManagedMutate(Arc::from(proposal)), None, true))
            }
            Self::AuthorizedRead { query, actor } => {
                if actor.is_empty() {
                    return Err(PrimaryError::Policy(PolicyAdminError::Unauthenticated));
                }
                let sealed = SealedActor::decode_evidence(&actor).map_err(PrimaryError::Policy)?;
                query.validate()?;
                Ok((RequestWork::Read(query), Some(sealed), false))
            }
            Self::MaintenanceRead { query } => {
                if !matches!(
                    query,
                    ReadQuery::TimerEntities { .. } | ReadQuery::LastAppliedTime
                ) {
                    return Err(PrimaryError::Policy(PolicyAdminError::Denied));
                }
                query.validate()?;
                Ok((RequestWork::Read(query), None, true))
            }
        }
    }
}

pub(super) fn check_managed_command(kind: &CommandKind) -> Result<(), PrimaryError> {
    match kind {
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        }
        | CommandKind::ReceiveDeferred {
            mode: ReceiveMode::ReceiveAndDelete,
            ..
        } => Err(PrimaryError::UnstagedReceiveDelete),
        _ => Ok(()),
    }
}

#[derive(Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub(super) enum WireResponse {
    Reroute,
    Error(PrimaryError),
    CommandMutation {
        term: u64,
        raft_index: u64,
        ordinal: u64,
        outcome: IndexedApplyOutcome,
    },
    PolicyMutation(PolicyMutationResult),
    AuthorizedPolicyRefused {
        term: u64,
        raft_index: u64,
        ordinal: u64,
        error: PolicyAdminError,
    },
    Read {
        term: u64,
        read_index: u64,
        applied_index: u64,
        value: WireReadValue,
    },
}

#[derive(Serialize, Deserialize)]
pub(super) enum WireReadValue {
    Binding(Vec<u8>),
    ReadySequences(Vec<SequenceNumber>),
    AdminEntry(Option<AdminCatalogEntry>),
    AdminPage(AdminCatalogPage),
    TimerEntities(Vec<EntityPath>),
    LastAppliedTime(Timestamp),
    NamespacePolicy(RedactedPolicyView),
}

impl WireResponse {
    pub(super) fn from_result(
        result: Result<ManagedReply, AttemptError>,
    ) -> Result<Self, PrimaryError> {
        Ok(match result {
            Ok(ManagedReply::Read(result)) => {
                let value = match result.value {
                    ReadValue::Binding(binding) => {
                        let marker = Command::new(
                            binding.namespace().clone(),
                            binding.target().clone(),
                            Timestamp::UNIX_EPOCH,
                            CommandKind::ExpireLocks,
                        );
                        WireReadValue::Binding(
                            DurableProposal::bound(BoundCommand::new(binding, marker))?.encode()?,
                        )
                    }
                    ReadValue::ReadySequences(values) => WireReadValue::ReadySequences(values),
                    ReadValue::AdminEntry(entry) => WireReadValue::AdminEntry(entry),
                    ReadValue::AdminPage(page) => WireReadValue::AdminPage(page),
                    ReadValue::TimerEntities(entities) => WireReadValue::TimerEntities(entities),
                    ReadValue::LastAppliedTime(time) => WireReadValue::LastAppliedTime(time),
                    ReadValue::NamespacePolicy(view) => WireReadValue::NamespacePolicy(view),
                    ReadValue::TransactionTargetValid
                    | ReadValue::ForwardingPending(_)
                    | ReadValue::ForwardingSourceLedger(_)
                    | ReadValue::ForwardingDestinationQuota(_) => {
                        return Err(PrimaryError::InvalidRead);
                    }
                };
                Self::Read {
                    term: result.term,
                    read_index: result.read_index,
                    applied_index: result.applied_index,
                    value,
                }
            }
            Ok(ManagedReply::Command(result)) => Self::CommandMutation {
                term: result.term,
                raft_index: result.raft_index,
                ordinal: result.application_ordinal,
                outcome: result.outcome,
            },
            Ok(ManagedReply::PolicyMutation(result)) => Self::PolicyMutation(result),
            Ok(ManagedReply::Authorized(result)) => match result.outcome {
                AuthorizedMutationOutcome::Applied(outcome) => Self::CommandMutation {
                    term: result.term,
                    raft_index: result.raft_index,
                    ordinal: result.application_ordinal,
                    outcome,
                },
                AuthorizedMutationOutcome::PolicyRefused(error) => Self::AuthorizedPolicyRefused {
                    term: result.term,
                    raft_index: result.raft_index,
                    ordinal: result.application_ordinal,
                    error,
                },
            },
            Err(AttemptError::Reroute) => Self::Reroute,
            Err(AttemptError::Terminal(error)) => Self::Error(error),
        })
    }

    pub(super) fn into_result(
        self,
        request: &WireRequest,
        namespace: &NamespaceName,
    ) -> Result<ManagedReply, AttemptError> {
        let read_failure = || AttemptError::Terminal(PrimaryError::Unavailable);
        match (self, request) {
            (Self::Reroute, _) => Err(AttemptError::Reroute),
            (Self::Error(error), _) => Err(AttemptError::Terminal(error)),
            (Self::PolicyMutation(result), WireRequest::PolicyMutation { .. })
                if result.term != 0
                    && result.raft_index != 0
                    && result.application_ordinal != 0
                    && result.application_ordinal <= result.raft_index =>
            {
                Ok(ManagedReply::PolicyMutation(result))
            }
            (
                Self::CommandMutation {
                    term,
                    raft_index,
                    ordinal,
                    outcome,
                },
                WireRequest::AuthorizedMutation { .. },
            ) if term != 0 && raft_index != 0 && ordinal != 0 && ordinal <= raft_index => {
                Ok(ManagedReply::Authorized(AuthorizedMutationResult {
                    term,
                    raft_index,
                    application_ordinal: ordinal,
                    outcome: AuthorizedMutationOutcome::Applied(outcome),
                }))
            }
            (
                Self::AuthorizedPolicyRefused {
                    term,
                    raft_index,
                    ordinal,
                    error,
                },
                WireRequest::AuthorizedMutation { .. },
            ) if term != 0 && raft_index != 0 && ordinal != 0 && ordinal <= raft_index => {
                Ok(ManagedReply::Authorized(AuthorizedMutationResult {
                    term,
                    raft_index,
                    application_ordinal: ordinal,
                    outcome: AuthorizedMutationOutcome::PolicyRefused(error),
                }))
            }
            (
                Self::CommandMutation {
                    term,
                    raft_index,
                    ordinal,
                    outcome,
                },
                WireRequest::MaintenanceMutation { .. },
            ) if term != 0 && raft_index != 0 && ordinal != 0 && ordinal <= raft_index => {
                Ok(ManagedReply::Command(ApplicationResult {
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
                WireRequest::AuthorizedRead { query, .. } | WireRequest::MaintenanceRead { query },
            ) if term != 0 && read_index != 0 && applied_index >= read_index => {
                let value = match (value, query) {
                    (WireReadValue::Binding(bytes), ReadQuery::BindEntity(entity)) => {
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
                    (
                        WireReadValue::ReadySequences(values),
                        ReadQuery::ReadySequences { limit, .. },
                    ) if values.len() <= *limit => ReadValue::ReadySequences(values),
                    (
                        WireReadValue::AdminEntry(entry),
                        ReadQuery::AdminEntity(_)
                        | ReadQuery::AdminSubscription { .. }
                        | ReadQuery::NativeAdminEntity(_)
                        | ReadQuery::NativeAdminSubscription { .. },
                    ) => ReadValue::AdminEntry(entry),
                    (WireReadValue::AdminPage(page), ReadQuery::AdminCatalog { limit, .. })
                        if page.entries.len() <= *limit =>
                    {
                        ReadValue::AdminPage(page)
                    }
                    (
                        WireReadValue::TimerEntities(entities),
                        ReadQuery::TimerEntities { limit, .. },
                    ) if entities.len() <= *limit => ReadValue::TimerEntities(entities),
                    (WireReadValue::LastAppliedTime(time), ReadQuery::LastAppliedTime) => {
                        ReadValue::LastAppliedTime(time)
                    }
                    (WireReadValue::NamespacePolicy(view), ReadQuery::NamespacePolicy)
                        if view.encoded_len().is_ok_and(|len| len <= MAX_REPLY_BYTES) =>
                    {
                        ReadValue::NamespacePolicy(view)
                    }
                    _ => return Err(read_failure()),
                };
                Ok(ManagedReply::Read(ReadResult {
                    term,
                    read_index,
                    applied_index,
                    value,
                }))
            }
            (_, req) if req.is_mutation() => Err(AttemptError::Terminal(PrimaryError::Unknown)),
            _ => Err(read_failure()),
        }
    }
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedBuffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.bytes.len().saturating_add(data.len()) > self.limit {
            return Err(io::Error::from(io::ErrorKind::InvalidData));
        }
        self.bytes.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode<T: Serialize>(value: &T, limit: usize) -> io::Result<Vec<u8>> {
    let buffer = postcard::to_io(
        value,
        BoundedBuffer {
            bytes: Vec::new(),
            limit,
        },
    )
    .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
    Ok(buffer.bytes)
}

pub(super) async fn receive<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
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

pub(super) async fn send(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}
