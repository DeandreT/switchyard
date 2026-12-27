//! Opt-in indexed effects over an externally exclusive domain store owner.
//!
//! Callers must serialize ALL domain and `0xF1` writes, including unindexed
//! state machines and cloned/raw stores. `&mut self` is not a database CAS.
//! The disjoint `0xF0` journal may share this database; no replay is activated.

use sha2::{Digest, Sha256};
use storage::{StateStore, StorageError, WriteBatch};
use thiserror::Error;

#[cfg(feature = "namespace-queue-commands-fixture")]
#[cfg_attr(not(test), allow(dead_code))] // Awaiting the complete-image owner.
mod queue;

use crate::machine::forwarding::{
    delivery::validate_destination_state,
    outbox::{ForwardingOutboxFailure, validate_forwarding_outbox},
};
use crate::machine::{GroupTransactionFailure, PreparationFailure};
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DurableProposal, DurableProposalAuthority,
    DurableProposalError, ForwardingDeliveryProposal, ForwardingOutboxProposal,
    GroupTransactionLimits, IndexedRetirementProposal, MAX_NAMESPACE_POLICY_PAYLOAD_BYTES,
    ManagedProposal, ManagedProposalKind, NamespaceName, StateMachine, Timestamp,
    TransactionPlacement, TransactionProposal, codec, keys,
};

const PREFIX: &[u8] = b"\xF1switchyard/replay\0";
const OWNER_TAG: u8 = 0;
const CHECKPOINT_TAG: u8 = 1;
const VERSION: u32 = 1;
const ANCHORED_OWNER_VERSION: u32 = 2;
const LEASED_OWNER_VERSION: u32 = 3;
const OWNER_MAGIC: &[u8; 4] = b"SWIA";
const OWNER_BYTES: usize = 40;
const CHECKPOINT_BYTES: usize = 72;
const OWNER_HASH_SCOPE: &[u8] = b"switchyard indexed owner v1\0";
const CHECKPOINT_HASH_SCOPE: &[u8] = b"switchyard indexed checkpoint v1\0";
const PROPOSAL_HASH_SCOPE: &[u8] = b"switchyard indexed proposal v1\0";

#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum IndexedApplyOutcome {
    Applied(CommandOutcome),
    Refused(BrokerError),
    /// Only the latest index and proposal identity are retained, not its result.
    #[cfg_attr(feature = "local-primary-replies", serde(skip))]
    AlreadyApplied,
}

/// Pure deterministic result of evaluating a V16 policy mutation at apply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedPolicyWrite<A, R> {
    Applied {
        next_policy_bytes: Vec<u8>,
        receipt: A,
    },
    Refused(R),
}

/// Pure deterministic authorization gate for a V16 operational command at apply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagedCommandGate<R> {
    Allowed,
    Refused(R),
}

/// Outcome of applying a standalone V16 managed proposal at an indexed checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedApplyOutcome<A, R> {
    Command(Box<IndexedApplyOutcome>),
    PolicyApplied(A),
    PolicyRefused(R),
    AlreadyApplied,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum IndexedApplyError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Proposal(#[from] DurableProposalError),
    #[error("domain preparation failed without recording a checkpoint: {0}")]
    Domain(BrokerError),
    #[error("the indexed writer must be reopened after an ambiguous failed write")]
    Unusable,
    #[error("indexed owner format {found} is unsupported; expected {expected}")]
    UnsupportedVersion { found: u32, expected: u32 },
    #[error("indexed ownership is corrupt: {detail}")]
    Corrupt { detail: &'static str },
    #[error("populated unindexed domain state cannot be adopted")]
    PopulatedStore,
    #[error("this indexed recovery path does not support topic accounting records")]
    UnsupportedTopicAccounting,
    #[error("an applied index must be nonzero")]
    ZeroIndex,
    #[error("applied index {requested} is not the next index {expected}")]
    UnexpectedIndex { requested: u64, expected: u64 },
    #[error("proposal at the latest applied index {index} does not match")]
    ConflictingProposal { index: u64 },
    #[error("applied index space is exhausted")]
    IndexExhausted,
}

/// One opt-in writer whose checkpoint is atomic with domain effects.
///
/// Deliberately not `Clone`. Other store handles and unindexed application can
/// bypass it, so external exclusive write ownership is a required precondition.
/// An attempted storage apply retires the writer until success and cache update.
/// A returned error or explicitly caught unwind requires reopening.
/// No panic is caught here.
/// This is not quorum, fsync-fault certification, a cached acknowledgement or replay.
#[derive(Debug)]
pub struct IndexedWriter<S> {
    machine: StateMachine<S>,
    checkpoint: Option<Checkpoint>,
    owner_version: u32,
    usable: bool,
}

#[derive(Clone, Copy, Debug)]
struct Checkpoint {
    index: u64,
    proposal_hash: [u8; 32],
}

struct StagedCheckpoint {
    next: Checkpoint,
    owner: Option<(storage::Key, storage::Value)>,
    checkpoint: (storage::Key, storage::Value),
}

impl Checkpoint {
    fn stage(self, previous: Option<Self>, owner_version: u32) -> StagedCheckpoint {
        StagedCheckpoint {
            next: self,
            owner: previous
                .is_none()
                .then(|| (key(OWNER_TAG), encode_owner_version(owner_version))),
            checkpoint: (key(CHECKPOINT_TAG), encode_checkpoint(self)),
        }
    }
}

fn ownership_pair(
    entries: &[(storage::Key, storage::Value)],
) -> Result<(u32, &[u8]), IndexedApplyError> {
    if entries.len() != 2 || entries[0].0 != key(OWNER_TAG) || entries[1].0 != key(CHECKPOINT_TAG) {
        return Err(corrupt("ownership keys are incomplete or noncanonical"));
    }
    Ok((decode_owner(&entries[0].1)?, &entries[1].1))
}

fn proposal_digest(proposal: &DurableProposal) -> Result<[u8; 32], IndexedApplyError> {
    Ok(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
}

pub(crate) fn prepare_durable<S: StateStore>(
    machine: &StateMachine<S>,
    proposal: &DurableProposal,
) -> Result<(CommandOutcome, WriteBatch), PreparationFailure> {
    match proposal.authority() {
        DurableProposalAuthority::Unbound => machine.prepare(proposal.command()),
        DurableProposalAuthority::Bound(binding) => {
            machine.prepare_bound(proposal.command(), binding)
        }
    }
}

impl<S: StateStore> IndexedWriter<S> {
    /// Checks reserved ownership without writing or adopting existing effects.
    /// Only two fixed-size records are valid anywhere beneath the `0xF1` tag.
    /// StateStore still materializes raw values before checking their lengths.
    pub fn open(store: S) -> Result<Self, IndexedApplyError> {
        Self::open_core(store, OpenPolicy::Ordinary)
    }

    pub fn validate_outbox_placement(
        &self,
        placement: &TransactionPlacement,
    ) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        validate_forwarding_outbox(&self.machine, Some(placement))
            .map_err(IndexedApplyError::Domain)
    }

    pub fn validate_forwarding_placement(
        &self,
        placement: &TransactionPlacement,
    ) -> Result<(), IndexedApplyError> {
        self.validate_outbox_placement(placement)?;
        validate_destination_state(&self.machine, Some(placement))
            .map_err(IndexedApplyError::Domain)
    }

    fn open_core(store: S, policy: OpenPolicy) -> Result<Self, IndexedApplyError> {
        let entries = store.scan_prefix(&[0xF1], 3)?;
        if entries.len() > 2 {
            return Err(corrupt("unexpected ownership rows"));
        }
        for tag in [
            crate::topic_accounting::USAGE_TAG,
            crate::topic_accounting::CHARGE_TAG,
        ] {
            if !store.scan_keys(&[tag], 1)?.is_empty() {
                return Err(IndexedApplyError::UnsupportedTopicAccounting);
            }
        }
        let mut owner_version = VERSION;
        let checkpoint = if entries.is_empty() {
            #[cfg(feature = "capacity-conservation-test-support")]
            if let OpenPolicy::Conservation(genesis) = &policy {
                genesis
                    .validate(&store, true)
                    .map_err(IndexedApplyError::Domain)?;
            } else {
                Self::require_empty(&store)?;
            }
            #[cfg(not(feature = "capacity-conservation-test-support"))]
            Self::require_empty(&store)?;
            None
        } else {
            let (version, raw_checkpoint) = ownership_pair(&entries)?;
            owner_version = version;
            if owner_version == LEASED_OWNER_VERSION {
                crate::admission::validate(&store, None)?;
            }
            let checkpoint = decode_checkpoint(raw_checkpoint)?;
            match &policy {
                OpenPolicy::Ordinary => crate::capacity_fence::check_recovery(&store)
                    .map_err(IndexedApplyError::Domain)?,
                #[cfg(feature = "capacity-conservation-test-support")]
                OpenPolicy::Conservation(genesis) => {
                    if owner_version != VERSION {
                        return Err(corrupt("capacity test replay does not support anchors"));
                    }
                    genesis
                        .validate(&store, false)
                        .map_err(IndexedApplyError::Domain)?;
                }
                #[cfg(feature = "capacity-conservation-test-support")]
                OpenPolicy::Admission(owner) => {
                    if owner_version != VERSION {
                        return Err(corrupt("capacity admission does not support anchors"));
                    }
                    crate::capacity_conservation::validate_admission(&store, owner)
                        .map_err(IndexedApplyError::Domain)?;
                }
            }
            Some(checkpoint)
        };
        let mut machine = StateMachine::new(store);
        machine.single_topic_activation = owner_version == LEASED_OWNER_VERSION;
        if matches!(policy, OpenPolicy::Ordinary) && checkpoint.is_some() {
            validate_forwarding_outbox(&machine, None).map_err(IndexedApplyError::Domain)?;
            validate_destination_state(&machine, None).map_err(IndexedApplyError::Domain)?;
        }
        Ok(Self {
            machine,
            checkpoint,
            owner_version,
            usable: true,
        })
    }

    fn require_empty(store: &S) -> Result<(), IndexedApplyError> {
        for tag in (0x00..=keys::TAG_ENTITY_RETIREMENT)
            .chain([
                keys::TAG_NAMESPACE_POLICY,
                keys::TAG_FORWARDING_OUTBOX_LEDGER,
                keys::TAG_FORWARDING_OUTBOX_RECORD,
            ])
            .chain(keys::FORWARDING_DESTINATION_TAGS)
        {
            if !store.scan_prefix(&[tag], 1)?.is_empty() {
                return Err(IndexedApplyError::PopulatedStore);
            }
        }
        Ok(())
    }

    pub fn applied_index(&self) -> Result<u64, IndexedApplyError> {
        self.require_usable()?;
        Ok(self.checkpoint.map_or(0, |checkpoint| checkpoint.index))
    }

    pub fn requires_primary_clock(&self) -> bool {
        self.owner_version == LEASED_OWNER_VERSION
    }

    /// The owner's canonical proposal digest, not a journal or snapshot checksum.
    /// Reading it neither accesses domain state nor records an application.
    pub fn latest_applied_digest(&self) -> Result<Option<[u8; 32]>, IndexedApplyError> {
        self.require_usable()?;
        Ok(self.checkpoint.map(|checkpoint| checkpoint.proposal_hash))
    }

    /// The domain-owned proposal identity, distinct from journal/frame hashes.
    pub fn proposal_digest(proposal: &DurableProposal) -> Result<[u8; 32], IndexedApplyError> {
        proposal_digest(proposal)
    }

    /// Standalone V12 proposal identity in the same indexed checkpoint space.
    pub fn retirement_digest(
        proposal: &IndexedRetirementProposal,
    ) -> Result<[u8; 32], IndexedApplyError> {
        Ok(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    /// Standalone V16 managed proposal identity in the same indexed checkpoint space.
    pub fn managed_digest(proposal: &ManagedProposal) -> Result<[u8; 32], IndexedApplyError> {
        Ok(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    /// V17 placement-group transaction identity in the same indexed checkpoint space.
    pub fn transaction_digest(
        proposal: &TransactionProposal,
    ) -> Result<[u8; 32], IndexedApplyError> {
        Ok(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    /// Inspect only the exact indexed owner record, without adopting domain state.
    /// Used to check the journal-container/owner fence pair on the same image.
    /// Full checkpoint/namespace validation remains the indexed opener's job.
    pub fn persisted_owner_version(store: &S) -> Result<Option<u32>, IndexedApplyError> {
        store
            .get(&key(OWNER_TAG))?
            .map(|bytes| decode_owner(&bytes))
            .transpose()
    }

    /// Read the exact V2 ownership/checkpoint pair for an anchored journal.
    /// No domain adoption, checkpoint advancement or outcome recovery occurs.
    pub fn snapshot_anchor_checkpoint(store: &S) -> Result<(u64, [u8; 32]), IndexedApplyError> {
        let rows = store.scan_prefix(&[0xF1], 3)?;
        if rows.len() != 2 || rows[0].0 != key(OWNER_TAG) || rows[1].0 != key(CHECKPOINT_TAG) {
            return Err(corrupt("ownership keys are incomplete or noncanonical"));
        }
        if decode_owner(&rows[0].1)? != ANCHORED_OWNER_VERSION {
            return Err(corrupt("snapshot anchor requires owner version two"));
        }
        let checkpoint = decode_checkpoint(&rows[1].1)?;
        Ok((checkpoint.index, checkpoint.proposal_hash))
    }

    /// Check attachment identity and return the canonical owner key and encoded
    /// value length without encoding a value or staging a batch. The layout
    /// stays domain-owned when the caller preflights its complete resulting image.
    pub fn snapshot_anchor_owner_shape(
        &self,
        original: &DurableProposal,
    ) -> Result<(Vec<u8>, usize), IndexedApplyError> {
        self.verify_latest_applied(original)?;
        if self.owner_version != VERSION {
            return Err(corrupt("snapshot owner is already anchored"));
        }
        Ok((key(OWNER_TAG), OWNER_BYTES))
    }

    /// Stage only the V2 owner fence for exact-image snapshot attachment.
    /// Does not write, advance a checkpoint, synthesize outcomes, or change its
    /// digest. The caller must atomically publish the matching journal anchor.
    pub fn prepare_snapshot_anchor_owner(
        &self,
        original: &DurableProposal,
    ) -> Result<WriteBatch, IndexedApplyError> {
        let (key, _) = self.snapshot_anchor_owner_shape(original)?;
        Ok(WriteBatch::default().put(key, encode_owner_version(ANCHORED_OWNER_VERSION)))
    }

    /// Checks the latest checkpoint identity without invoking the apply path.
    /// No domain, authority or Clock access occurs, even for a mismatch.
    pub fn verify_latest_applied(
        &self,
        proposal: &DurableProposal,
    ) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        self.verify_digest(Self::proposal_digest(proposal)?)
    }

    /// Checks a standalone V12 checkpoint without reading domain state.
    pub fn verify_latest_retirement(
        &self,
        proposal: &IndexedRetirementProposal,
    ) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        self.verify_digest(Self::retirement_digest(proposal)?)
    }

    /// Checks a standalone V16 managed checkpoint without reading domain state.
    pub fn verify_latest_managed(
        &self,
        proposal: &ManagedProposal,
    ) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        self.verify_digest(Self::managed_digest(proposal)?)
    }

    /// Checks a V17 placement-group transaction checkpoint without reading domain state.
    pub fn verify_latest_transaction(
        &self,
        proposal: &TransactionProposal,
    ) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        self.verify_digest(Self::transaction_digest(proposal)?)
    }

    pub fn verify_latest_forwarding_outbox(
        &self,
        proposal: &ForwardingOutboxProposal,
    ) -> Result<(), IndexedApplyError> {
        self.verify_digest(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    pub fn verify_latest_forwarding_delivery(
        &self,
        proposal: &ForwardingDeliveryProposal,
    ) -> Result<(), IndexedApplyError> {
        self.verify_digest(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    fn verify_digest(&self, digest: [u8; 32]) -> Result<(), IndexedApplyError> {
        self.require_usable()?;
        let latest = self
            .checkpoint
            .ok_or_else(|| corrupt("there is no latest applied checkpoint"))?;
        if digest != latest.proposal_hash {
            return Err(IndexedApplyError::ConflictingProposal {
                index: latest.index,
            });
        }
        Ok(())
    }

    /// Hashes the canonical persistence proposal, then prepares one next index.
    /// A latest duplicate never reads domain state, authority or Clock, and
    /// returns no previous outcome. Failed preparation drops all staged effects.
    pub fn apply(
        &mut self,
        index: u64,
        proposal: &DurableProposal,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        self.apply_core(
            index,
            Self::proposal_digest(proposal)?,
            proposal.command(),
            |machine| prepare_durable(machine, proposal),
        )
    }

    /// Applies standalone V12 through the same atomic indexed commit boundary.
    /// Ordinary admission and committed consensus replay cannot construct this
    /// intent from their proposal decoder.
    pub fn apply_retirement(
        &mut self,
        index: u64,
        proposal: &IndexedRetirementProposal,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        let command = proposal.command();
        self.apply_core(
            index,
            Self::retirement_digest(proposal)?,
            command,
            |machine| match proposal.binding() {
                Some(binding) => machine.prepare_bound(command, binding),
                None => machine.prepare(command),
            },
        )
    }

    /// Applies standalone V16 managed policy mutations and policy-gated broker
    /// commands through the same atomic `0xF1` checkpoint boundary.
    ///
    /// Deterministic policy denials and revision conflicts advance the applied
    /// checkpoint without modifying namespace policy or broker business state.
    pub fn apply_managed<A, R>(
        &mut self,
        index: u64,
        proposal: &ManagedProposal,
        apply_policy: impl FnOnce(
            &NamespaceName,
            Timestamp,
            Option<&[u8]>,
            &[u8],
        ) -> ManagedPolicyWrite<A, R>,
        authorize_command: impl FnOnce(&Command, Option<&[u8]>, &[u8]) -> ManagedCommandGate<R>,
    ) -> Result<ManagedApplyOutcome<A, R>, IndexedApplyError> {
        self.require_usable()?;
        if self.requires_primary_clock() {
            return Err(IndexedApplyError::Domain(
                BrokerError::CapacityStateUnsupported,
            ));
        }
        if index == 0 {
            return Err(IndexedApplyError::ZeroIndex);
        }
        let proposal_hash = Self::managed_digest(proposal)?;
        if let Some(latest) = self.checkpoint
            && index == latest.index
        {
            return if proposal_hash == latest.proposal_hash {
                Ok(ManagedApplyOutcome::AlreadyApplied)
            } else {
                Err(IndexedApplyError::ConflictingProposal { index })
            };
        }
        let expected = self
            .checkpoint
            .map_or(Some(1), |checkpoint| checkpoint.index.checked_add(1))
            .ok_or(IndexedApplyError::IndexExhausted)?;
        if index != expected {
            return Err(IndexedApplyError::UnexpectedIndex {
                requested: index,
                expected,
            });
        }

        let (result, batch) = match proposal.kind() {
            ManagedProposalKind::PolicyMutation {
                namespace,
                issued_at,
                payload,
            } => {
                let last_clock = self
                    .machine
                    .last_applied_time()
                    .map_err(IndexedApplyError::Domain)?;
                if *issued_at < last_clock {
                    (
                        ManagedApplyOutcome::Command(Box::new(IndexedApplyOutcome::Refused(
                            BrokerError::ClockRegression {
                                last_applied: last_clock,
                                proposed: *issued_at,
                            },
                        ))),
                        WriteBatch::default(),
                    )
                } else {
                    let current = self
                        .machine
                        .namespace_policy_bytes(namespace)
                        .map_err(IndexedApplyError::Domain)?;
                    match apply_policy(namespace, *issued_at, current.as_deref(), payload) {
                        ManagedPolicyWrite::Applied {
                            next_policy_bytes,
                            receipt,
                        } => {
                            if next_policy_bytes.is_empty()
                                || next_policy_bytes.len() > MAX_NAMESPACE_POLICY_PAYLOAD_BYTES
                            {
                                return Err(IndexedApplyError::Proposal(
                                    DurableProposalError::TooLarge,
                                ));
                            }
                            let mut batch = WriteBatch::default();
                            batch.push_put(keys::namespace_policy(namespace), next_policy_bytes);
                            batch.push_put(
                                keys::clock(),
                                codec::encode(issued_at)
                                    .map_err(|error| IndexedApplyError::Domain(error.into()))?,
                            );
                            (ManagedApplyOutcome::PolicyApplied(receipt), batch)
                        }
                        ManagedPolicyWrite::Refused(reason) => (
                            ManagedApplyOutcome::PolicyRefused(reason),
                            WriteBatch::default(),
                        ),
                    }
                }
            }
            ManagedProposalKind::AuthorizedCommand {
                actor_evidence,
                inner,
            } => {
                let command = inner.command();
                let current = self
                    .machine
                    .namespace_policy_bytes(&command.namespace)
                    .map_err(IndexedApplyError::Domain)?;
                match authorize_command(command, current.as_deref(), actor_evidence) {
                    ManagedCommandGate::Refused(reason) => (
                        ManagedApplyOutcome::PolicyRefused(reason),
                        WriteBatch::default(),
                    ),
                    ManagedCommandGate::Allowed => {
                        let prepared = match inner.authority() {
                            DurableProposalAuthority::Unbound => self.machine.prepare(command),
                            DurableProposalAuthority::Bound(binding) => {
                                self.machine.prepare_bound(command, binding)
                            }
                        };
                        match prepared {
                            Ok((outcome, batch)) => (
                                ManagedApplyOutcome::Command(Box::new(
                                    IndexedApplyOutcome::Applied(outcome),
                                )),
                                batch,
                            ),
                            Err(error) if deterministic_refusal(&command.kind, &error) => (
                                ManagedApplyOutcome::Command(Box::new(
                                    IndexedApplyOutcome::Refused(error.into_broker()),
                                )),
                                WriteBatch::default(),
                            ),
                            Err(error) => {
                                return Err(IndexedApplyError::Domain(error.into_broker()));
                            }
                        }
                    }
                }
            }
            ManagedProposalKind::MaintenanceCommand { inner } => {
                let command = inner.command();
                match self.machine.prepare(command) {
                    Ok((outcome, batch)) => (
                        ManagedApplyOutcome::Command(Box::new(IndexedApplyOutcome::Applied(
                            outcome,
                        ))),
                        batch,
                    ),
                    Err(error) if deterministic_refusal(&command.kind, &error) => (
                        ManagedApplyOutcome::Command(Box::new(IndexedApplyOutcome::Refused(
                            error.into_broker(),
                        ))),
                        WriteBatch::default(),
                    ),
                    Err(error) => return Err(IndexedApplyError::Domain(error.into_broker())),
                }
            }
        };

        let checkpoint = Checkpoint {
            index,
            proposal_hash,
        };
        self.publish(batch, checkpoint.stage(self.checkpoint, self.owner_version))?;
        Ok(result)
    }

    /// Applies one V17 placement-group transaction atomically with its `0xF1`
    /// checkpoint under the frozen V17 ceilings.
    ///
    /// Deterministic refusals advance only `0xF1` with zero domain writes or
    /// `Clock` changes; verified metadata corruption and storage faults return
    /// an error without advancing `0xF1`.
    pub fn apply_transaction(
        &mut self,
        index: u64,
        proposal: &TransactionProposal,
        expected_placement: Option<&TransactionPlacement>,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.apply_transaction_with_limits(
            index,
            proposal,
            expected_placement,
            GroupTransactionLimits::DEFAULT,
        )
    }

    /// Planning control variant allowing tightened (never raised) ceilings for
    /// deterministic budget-exhaustion tests over indexed storage.
    pub fn apply_transaction_with_limits(
        &mut self,
        index: u64,
        proposal: &TransactionProposal,
        expected_placement: Option<&TransactionPlacement>,
        limits: GroupTransactionLimits,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        let proposal_hash = Self::transaction_digest(proposal)?;
        if let Some(outcome) = self.check_next_index(index, proposal_hash)? {
            return Ok(outcome);
        }
        let prepared = self.machine.prepare_group_transaction_with_limits(
            proposal.transaction(),
            proposal.issued_at(),
            expected_placement,
            limits,
        );
        let (result, batch) = match prepared {
            Ok((outcome, batch)) => (IndexedApplyOutcome::Applied(outcome), batch),
            Err(GroupTransactionFailure::Deterministic(error)) => {
                (IndexedApplyOutcome::Refused(error), WriteBatch::default())
            }
            Err(GroupTransactionFailure::Fault(error)) => {
                return Err(IndexedApplyError::Domain(error));
            }
        };
        self.commit_indexed_batch(index, proposal_hash, batch, result, proposal.issued_at())
    }

    /// Commits one V18 source transition, outbox and quota rows, Clock, and
    /// checkpoint in the same atomic batch.
    pub fn apply_forwarding_outbox(
        &mut self,
        index: u64,
        proposal: &ForwardingOutboxProposal,
        expected_placement: Option<&TransactionPlacement>,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        self.apply_forwarding_core(
            index,
            &proposal.encode()?,
            proposal.issued_at(),
            |machine| {
                machine.prepare_forwarding_outbox(
                    proposal.operation(),
                    proposal.issued_at(),
                    expected_placement,
                )
            },
        )
    }

    /// Commits the destination effect, charge, receipt and checkpoint together.
    pub fn apply_forwarding_delivery(
        &mut self,
        index: u64,
        proposal: &ForwardingDeliveryProposal,
        expected_placement: Option<&TransactionPlacement>,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        self.apply_forwarding_core(
            index,
            &proposal.encode()?,
            proposal.issued_at(),
            |machine| machine.prepare_forwarding_delivery(proposal, expected_placement),
        )
    }

    fn apply_forwarding_core(
        &mut self,
        index: u64,
        original: &[u8],
        now: Timestamp,
        prepare: impl FnOnce(
            &StateMachine<S>,
        ) -> Result<(CommandOutcome, WriteBatch), ForwardingOutboxFailure>,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        let proposal_hash = checksum(PROPOSAL_HASH_SCOPE, original);
        if let Some(outcome) = self.check_next_index(index, proposal_hash)? {
            return Ok(outcome);
        }
        let (outcome, batch) = match prepare(&self.machine) {
            Ok((outcome, batch)) => (IndexedApplyOutcome::Applied(outcome), batch),
            Err(ForwardingOutboxFailure::Refused(error)) => {
                (IndexedApplyOutcome::Refused(error), WriteBatch::default())
            }
            Err(ForwardingOutboxFailure::Fault(error)) => {
                return Err(IndexedApplyError::Domain(error));
            }
        };
        self.commit_indexed_batch(index, proposal_hash, batch, outcome, now)
    }

    pub fn verify_latest_lease(
        &self,
        proposal: &crate::LeaseProposal,
    ) -> Result<(), IndexedApplyError> {
        self.verify_digest(checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?))
    }

    pub fn apply_lease(
        &mut self,
        index: u64,
        proposal: &crate::LeaseProposal,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        let hash = checksum(PROPOSAL_HASH_SCOPE, &proposal.encode()?);
        if let Some(outcome) = self.check_next_index(index, hash)? {
            return Ok(outcome);
        }
        let (outcome, batch) =
            match crate::admission::control(self.machine.store(), proposal, index == 1)? {
                Ok((live, batch)) => {
                    self.owner_version = LEASED_OWNER_VERSION;
                    self.machine.single_topic_activation = true;
                    (
                        IndexedApplyOutcome::Applied(CommandOutcome::NamespaceLeaseCommitted {
                            live,
                        }),
                        batch,
                    )
                }
                Err(e) => (IndexedApplyOutcome::Refused(e), WriteBatch::default()),
            };
        self.commit_indexed_batch(index, hash, batch, outcome, proposal.issued_at())
    }

    fn check_next_index(
        &self,
        index: u64,
        proposal_hash: [u8; 32],
    ) -> Result<Option<IndexedApplyOutcome>, IndexedApplyError> {
        check_next_index(self.checkpoint, index, proposal_hash)
    }
}

fn check_next_index(
    previous: Option<Checkpoint>,
    index: u64,
    proposal_hash: [u8; 32],
) -> Result<Option<IndexedApplyOutcome>, IndexedApplyError> {
    if index == 0 {
        return Err(IndexedApplyError::ZeroIndex);
    }
    if let Some(latest) = previous
        && index == latest.index
    {
        return if proposal_hash == latest.proposal_hash {
            Ok(Some(IndexedApplyOutcome::AlreadyApplied))
        } else {
            Err(IndexedApplyError::ConflictingProposal { index })
        };
    }
    let expected = previous
        .map_or(Some(1), |checkpoint| checkpoint.index.checked_add(1))
        .ok_or(IndexedApplyError::IndexExhausted)?;
    if index != expected {
        return Err(IndexedApplyError::UnexpectedIndex {
            requested: index,
            expected,
        });
    }
    Ok(None)
}

impl<S: StateStore> IndexedWriter<S> {
    fn commit_indexed_batch(
        &mut self,
        index: u64,
        proposal_hash: [u8; 32],
        mut batch: WriteBatch,
        mut result: IndexedApplyOutcome,
        now: Timestamp,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        if self.requires_primary_clock()
            && !batch.is_empty()
            && !matches!(
                result,
                IndexedApplyOutcome::Applied(CommandOutcome::NamespaceLeaseCommitted { .. })
            )
            && let Some(error) = crate::admission::charge(self.machine.store(), &mut batch, now)?
        {
            batch = WriteBatch::default();
            result = IndexedApplyOutcome::Refused(error);
        }
        let checkpoint = Checkpoint {
            index,
            proposal_hash,
        };
        self.publish(batch, checkpoint.stage(self.checkpoint, self.owner_version))?;
        Ok(result)
    }

    fn publish(
        &mut self,
        mut batch: WriteBatch,
        staged: StagedCheckpoint,
    ) -> Result<(), IndexedApplyError> {
        if let Some((key, value)) = staged.owner {
            batch.push_put(key, value);
        }
        batch.push_put(staged.checkpoint.0, staged.checkpoint.1);
        self.usable = false;
        if let Err(error) = self.machine.store().apply(batch) {
            return Err(IndexedApplyError::Storage(error));
        }
        self.checkpoint = Some(staged.next);
        self.usable = true;
        Ok(())
    }

    // Private shared commit/duplicate/refusal core, not a caller-injected writer.
    fn apply_core(
        &mut self,
        index: u64,
        proposal_hash: [u8; 32],
        command: &crate::Command,
        prepare: impl FnOnce(
            &StateMachine<S>,
        ) -> Result<(CommandOutcome, WriteBatch), PreparationFailure>,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        self.require_usable()?;
        if let Some(outcome) = self.check_next_index(index, proposal_hash)? {
            return Ok(outcome);
        }

        let (result, batch) = decide(&command.kind, prepare(&self.machine))?;
        self.commit_indexed_batch(index, proposal_hash, batch, result, command.issued_at)
    }

    fn require_usable(&self) -> Result<(), IndexedApplyError> {
        if self.usable {
            Ok(())
        } else {
            Err(IndexedApplyError::Unusable)
        }
    }
}

pub(crate) fn decide(
    kind: &CommandKind,
    prepared: Result<(CommandOutcome, WriteBatch), PreparationFailure>,
) -> Result<(IndexedApplyOutcome, WriteBatch), IndexedApplyError> {
    match prepared {
        Ok((outcome, batch)) => Ok((IndexedApplyOutcome::Applied(outcome), batch)),
        Err(error) if deterministic_refusal(kind, &error) => Ok((
            IndexedApplyOutcome::Refused(error.into_broker()),
            WriteBatch::default(),
        )),
        Err(error) => Err(IndexedApplyError::Domain(error.into_broker())),
    }
}

fn deterministic_refusal(kind: &CommandKind, failure: &PreparationFailure) -> bool {
    if matches!(
        kind,
        CommandKind::BeginEntityRetirement | CommandKind::ContinueEntityRetirement { .. }
    ) {
        return matches!(
            failure,
            PreparationFailure::Ordinary(BrokerError::StaleEntityBinding)
        );
    }
    match failure {
        #[cfg(feature = "capacity-conservation-test-support")]
        PreparationFailure::HealthyRetainedCapacity { .. } => true,
        PreparationFailure::HealthyRuleCapacity => matches!(
            kind,
            CommandKind::CreateRule { .. } | CommandKind::CreateRuleWithAction { .. }
        ),
        PreparationFailure::HealthySubscriptionCapacity => {
            matches!(kind, CommandKind::CreateSubscription { .. })
        }
        PreparationFailure::HealthySqlRuleCapacity => matches!(
            kind,
            CommandKind::CreateRuleWithAction { .. }
                | CommandKind::CreateRule {
                    filter: crate::RuleFilter::Sql(_),
                    ..
                }
        ),
        PreparationFailure::Ordinary(error) => ordinary_deterministic_refusal(kind, error),
    }
}

enum OpenPolicy {
    Ordinary,
    #[cfg(feature = "capacity-conservation-test-support")]
    Conservation(crate::capacity_conservation::TestGenesis),
    #[cfg(feature = "capacity-conservation-test-support")]
    Admission(crate::retained_accounting::CapacityOwner),
}

/// Explicit feature-only owner around the same indexed commit core. Only
/// conservation replay takes a sealed genesis instead of empty initial state.
#[cfg(feature = "capacity-conservation-test-support")]
#[derive(Debug)]
pub struct CapacityIndexedHarness<S> {
    inner: IndexedWriter<S>,
    owner: crate::retained_accounting::CapacityOwner,
    execution: crate::machine::capacity::Execution,
}

#[cfg(feature = "capacity-conservation-test-support")]
impl<S: StateStore> CapacityIndexedHarness<S> {
    pub fn open(
        store: S,
        genesis: crate::capacity_conservation::TestGenesis,
    ) -> Result<Self, IndexedApplyError> {
        let owner = genesis.owner().clone();
        let inner = IndexedWriter::open_core(store, OpenPolicy::Conservation(genesis))?;
        Ok(Self {
            inner,
            owner,
            execution: crate::machine::capacity::Execution::Conservation,
        })
    }
    /// Starts at index zero on an empty domain image, or validates the actual
    /// indexed image on reopen. No seed rows or checkpoints are fabricated.
    pub fn open_for_admission(
        store: S,
        owner: crate::retained_accounting::CapacityOwner,
    ) -> Result<Self, IndexedApplyError> {
        if !store.scan_prefix(&[0xF0], 1)?.is_empty() {
            return Err(IndexedApplyError::Domain(
                BrokerError::CapacityStateUnsupported,
            ));
        }
        let inner = IndexedWriter::open_core(store, OpenPolicy::Admission(owner.clone()))?;
        Ok(Self {
            inner,
            owner,
            execution: crate::machine::capacity::Execution::Admission,
        })
    }
    pub fn applied_index(&self) -> Result<u64, IndexedApplyError> {
        self.inner.applied_index()
    }
    pub fn latest_applied_digest(&self) -> Result<Option<[u8; 32]>, IndexedApplyError> {
        self.inner.latest_applied_digest()
    }
    pub fn verify_latest_applied(
        &self,
        original: &crate::capacity_conservation::TestOriginal,
    ) -> Result<(), IndexedApplyError> {
        self.inner
            .verify_digest(checksum(PROPOSAL_HASH_SCOPE, &original.encode()?))
    }
    pub fn apply(
        &mut self,
        index: u64,
        original: &crate::capacity_conservation::TestOriginal,
    ) -> Result<IndexedApplyOutcome, IndexedApplyError> {
        use crate::capacity_conservation::TestOriginal;
        let digest = checksum(PROPOSAL_HASH_SCOPE, &original.encode()?);
        let owner = &self.owner;
        self.inner.apply_core(
            index,
            digest,
            original.command(),
            |machine| match original {
                TestOriginal::Ordinary(proposal) => match proposal.authority() {
                    DurableProposalAuthority::Unbound => machine.prepare(proposal.command()),
                    DurableProposalAuthority::Bound(binding) => {
                        machine.prepare_bound(proposal.command(), binding)
                    }
                },
                TestOriginal::Owned(intent) => {
                    if intent.owner() != owner {
                        return Err(BrokerError::InvalidEntityBinding.into());
                    }
                    crate::machine::capacity::prepare(machine.store(), intent, self.execution)
                }
            },
        )
    }
}

fn ordinary_deterministic_refusal(kind: &CommandKind, error: &BrokerError) -> bool {
    use BrokerError as E;
    use CommandKind as C;
    // The grant changes authority, not the underlying operation's refusal
    // rules. The checkpoint still hashes the full original proposal.
    let kind = match kind {
        C::SessionDelivery(delivery) => delivery.operation(),
        kind => kind,
    };
    match error {
        E::StaleEntityBinding
        | E::ClockRegression { .. }
        | E::QueueNotFound
        | E::QueueAlreadyExists
        | E::TopicNotFound
        | E::TopicAlreadyExists
        | E::EntityAlreadyExists
        | E::EntityPathReserved
        | E::SubscriptionAlreadyExists
        | E::SubscriptionNotFound
        | E::RuleAlreadyExists { .. }
        | E::RuleNotFound { .. }
        | E::EmptyRulePage
        | E::RulePageTooLarge { .. }
        | E::SubscriptionSendNotAllowed
        | E::TopicReceiveNotSupported
        | E::TopicSessionNotSupported
        | E::MessageNotFound { .. }
        | E::LockTokenMismatch { .. }
        | E::LockExpired { .. }
        | E::MessageTooLarge { .. }
        | E::MessageIdTooLong { .. }
        | E::EmptyMessageBatch
        | E::MessageBatchSessionMismatch
        | E::EmptyPeek
        | E::EmptyDeferredReceive
        | E::DeferredReceiveBatchTooLarge { .. }
        | E::DuplicateDeferredSequence { .. }
        | E::MessageNotDeferred { .. }
        | E::EmptyScheduledCancellation
        | E::DuplicateScheduledSequence { .. }
        | E::DeferredMessageSessionMismatch { .. }
        | E::DeadLetterQueueIsReserved
        | E::SessionRequired
        | E::SessionNotSupported
        | E::SessionAlreadyLocked { .. }
        | E::SessionLockNotHeld { .. }
        | E::SessionLockExpired { .. }
        | E::MessageContent(_) => true,
        E::QueueConfig(_) => matches!(
            kind,
            C::CreateQueue { .. } | C::UpdateQueue { .. } | C::CreateSubscription { .. }
        ),
        E::TopicConfig(_) => matches!(kind, C::CreateTopic { .. } | C::UpdateTopic { .. }),
        E::SubscriptionConfig(_) => matches!(
            kind,
            C::CreateSubscription { .. } | C::UpdateSubscription { .. }
        ),
        E::RuleConfig(crate::RuleConfigError::SqlActionPlanLimit) => matches!(
            kind,
            C::Send { .. }
                | C::SendBatch { .. }
                | C::SendContent { .. }
                | C::SendContentBatch { .. }
                | C::PublishSessionContent { .. }
                | C::ActivateScheduled
        ),
        E::RuleConfig(_) => matches!(
            kind,
            C::CreateRule { .. }
                | C::CreateRuleWithAction { .. }
                | C::Send { .. }
                | C::SendBatch { .. }
                | C::SendContent { .. }
                | C::SendContentBatch { .. }
                | C::PublishSessionContent { .. }
        ),
        E::MessageNotLocked { .. } => matches!(
            kind,
            C::Complete { .. }
                | C::Abandon { .. }
                | C::Defer { .. }
                | C::DeadLetter { .. }
                | C::AbandonWithPatch { .. }
                | C::DeferWithPatch { .. }
                | C::DeadLetterWithPatch { .. }
                | C::RenewLock { .. }
        ),
        E::MessageNotScheduled { .. } => matches!(kind, C::CancelScheduled { .. }),
        E::SequenceNumberExhausted => matches!(
            kind,
            C::Send { .. }
                | C::SendBatch { .. }
                | C::SendContent { .. }
                | C::SendContentBatch { .. }
                | C::PublishSessionContent { .. }
                | C::ActivateScheduled
        ),
        E::LockTokenExhausted => matches!(
            kind,
            C::Receive { .. }
                | C::ReceiveDeferred { .. }
                | C::ReceiveUnderSessionLock { .. }
                | C::AcceptSession { .. }
        ),
        // Bare catalog cap errors have no proof of a validated full reader.
        // Unmatched errors, including future variants, never advance the index.
        _ => false,
    }
}

fn key(tag: u8) -> Vec<u8> {
    let mut key = PREFIX.to_vec();
    key.push(tag);
    key
}

fn checksum(scope: &[u8], bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(scope);
    hash.update(bytes);
    hash.finalize().into()
}

fn encode_owner_version(version: u32) -> Vec<u8> {
    let mut bytes = OWNER_MAGIC.to_vec();
    bytes.extend_from_slice(&version.to_be_bytes());
    bytes.extend_from_slice(&checksum(OWNER_HASH_SCOPE, &bytes));
    bytes
}

fn decode_owner(bytes: &[u8]) -> Result<u32, IndexedApplyError> {
    if bytes.len() != OWNER_BYTES || &bytes[..4] != OWNER_MAGIC {
        return Err(corrupt("owner framing is malformed"));
    }
    if bytes[8..] != checksum(OWNER_HASH_SCOPE, &bytes[..8]) {
        return Err(corrupt("owner checksum does not match"));
    }
    let version = u32::from_be_bytes(bytes[4..8].try_into().expect("four version bytes"));
    if !matches!(
        version,
        VERSION | ANCHORED_OWNER_VERSION | LEASED_OWNER_VERSION
    ) {
        return Err(IndexedApplyError::UnsupportedVersion {
            found: version,
            expected: VERSION,
        });
    }
    Ok(version)
}

fn encode_checkpoint(checkpoint: Checkpoint) -> Vec<u8> {
    let mut bytes = checkpoint.index.to_be_bytes().to_vec();
    bytes.extend_from_slice(&checkpoint.proposal_hash);
    bytes.extend_from_slice(&checksum(CHECKPOINT_HASH_SCOPE, &bytes));
    bytes
}

fn decode_checkpoint(bytes: &[u8]) -> Result<Checkpoint, IndexedApplyError> {
    if bytes.len() != CHECKPOINT_BYTES {
        return Err(corrupt("checkpoint framing is malformed"));
    }
    if bytes[40..] != checksum(CHECKPOINT_HASH_SCOPE, &bytes[..40]) {
        return Err(corrupt("checkpoint checksum does not match"));
    }
    let index = u64::from_be_bytes(bytes[..8].try_into().expect("eight index bytes"));
    if index == 0 {
        return Err(corrupt("persisted checkpoint index is zero"));
    }
    Ok(Checkpoint {
        index,
        proposal_hash: bytes[8..40].try_into().expect("32 digest bytes"),
    })
}

fn corrupt(detail: &'static str) -> IndexedApplyError {
    IndexedApplyError::Corrupt { detail }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct NoIo;

    impl StateStore for NoIo {
        fn get(&self, _: &[u8]) -> Result<Option<storage::Value>, StorageError> {
            panic!("checkpoint identity must not read the store")
        }
        fn apply(&self, _: WriteBatch) -> Result<(), StorageError> {
            panic!("checkpoint identity must not apply")
        }
        fn snapshot(&self) -> Result<storage::StoreSnapshot, StorageError> {
            panic!("checkpoint identity must not capture")
        }
        fn scan_from(
            &self,
            _: &[u8],
            _: &[u8],
            _: usize,
        ) -> Result<Vec<(storage::Key, storage::Value)>, StorageError> {
            panic!("checkpoint identity must not scan")
        }
    }

    #[test]
    fn checkpoint_identity_bridge_is_read_only_and_uses_the_owner_hash() {
        let proposal = DurableProposal::unbound(crate::Command::new(
            crate::NamespaceName::new("tenant").unwrap(),
            crate::EntityPath::new("orders").unwrap(),
            crate::Timestamp::from_millis(1),
            CommandKind::ExpireSessionLocks,
        ));
        let digest = checksum(PROPOSAL_HASH_SCOPE, &proposal.encode().unwrap());
        let mut writer = IndexedWriter {
            machine: StateMachine::new(NoIo),
            checkpoint: None,
            owner_version: VERSION,
            usable: true,
        };
        assert_eq!(writer.latest_applied_digest(), Ok(None));
        assert!(matches!(
            writer.verify_latest_applied(&proposal),
            Err(IndexedApplyError::Corrupt { .. })
        ));
        writer.checkpoint = Some(Checkpoint {
            index: 7,
            proposal_hash: digest,
        });
        assert_eq!(writer.latest_applied_digest(), Ok(Some(digest)));
        assert_eq!(writer.verify_latest_applied(&proposal), Ok(()));
        writer.checkpoint.as_mut().unwrap().proposal_hash[0] ^= 1;
        assert_eq!(
            writer.verify_latest_applied(&proposal),
            Err(IndexedApplyError::ConflictingProposal { index: 7 })
        );
        writer.usable = false;
        assert_eq!(
            writer.latest_applied_digest(),
            Err(IndexedApplyError::Unusable)
        );
        assert_eq!(
            writer.verify_latest_applied(&proposal),
            Err(IndexedApplyError::Unusable)
        );
    }

    #[test]
    fn token_exhaustion_is_checkpointed_only_for_hold_acquisition() {
        use crate::ReceiveMode;

        let error = BrokerError::LockTokenExhausted;
        for kind in [
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
            CommandKind::ReceiveDeferred {
                sequences: vec![crate::SequenceNumber::new(1)],
                mode: ReceiveMode::PeekLock,
                lock_duration_millis: None,
                session: None,
            },
            CommandKind::AcceptSession {
                session_id: None,
                lock_duration_millis: None,
            },
        ] {
            assert!(ordinary_deterministic_refusal(&kind, &error));
            assert!(!ordinary_deterministic_refusal(
                &kind,
                &BrokerError::SequenceNumberExhausted
            ));
        }
        for kind in [
            CommandKind::SendBatch { messages: vec![] },
            CommandKind::ActivateScheduled,
            CommandKind::ExpireLocks,
            CommandKind::ExpireSessionLocks,
            CommandKind::Complete {
                sequence: crate::SequenceNumber::new(1),
                lock_token: crate::LockToken::new(1),
            },
        ] {
            assert!(!ordinary_deterministic_refusal(&kind, &error));
        }
    }

    #[test]
    fn private_owner_and_checkpoint_v1_bytes_are_frozen() {
        let owner_golden = vec![
            0x53, 0x57, 0x49, 0x41, 0, 0, 0, 1, 0x14, 0xf8, 0xfc, 0x73, 0x11, 0xc2, 0xb3, 0x4b,
            0xaa, 0x94, 0xec, 0x5e, 0xa3, 0xe5, 0x63, 0x46, 0x8c, 0xa9, 0x1d, 0xc1, 0x1f, 0xd6,
            0xa9, 0x67, 0x15, 0x03, 0x0e, 0xe7, 0x86, 0x77, 0xc6, 0x57,
        ];
        assert_eq!(encode_owner_version(VERSION), owner_golden);
        decode_owner(&owner_golden).unwrap();
        let mut checkpoint_golden = vec![0, 0, 0, 0, 0, 0, 0, 1];
        checkpoint_golden.extend_from_slice(&[0x42; 32]);
        checkpoint_golden.extend_from_slice(&[
            0x9f, 0xd2, 0xbf, 0x09, 0x6d, 0xb7, 0xe3, 0x19, 0x68, 0x3b, 0x29, 0xb5, 0x1b, 0xfb,
            0x0d, 0x79, 0x4e, 0x6c, 0xfd, 0x85, 0xd0, 0x45, 0x00, 0xcc, 0x41, 0x2a, 0x72, 0x52,
            0x91, 0x75, 0xad, 0x57,
        ]);
        assert_eq!(
            encode_checkpoint(Checkpoint {
                index: 1,
                proposal_hash: [0x42; 32]
            }),
            checkpoint_golden
        );
        let decoded = decode_checkpoint(&checkpoint_golden).unwrap();
        assert_eq!(decoded.index, 1);
        assert_eq!(decoded.proposal_hash, [0x42; 32]);
        assert_eq!(key(OWNER_TAG), b"\xF1switchyard/replay\0\0");
        assert_eq!(key(CHECKPOINT_TAG), b"\xF1switchyard/replay\0\x01");
    }

    #[test]
    fn snapshot_owner_v2_is_narrow_staging_and_survives_later_apply() {
        let store = storage::MemoryStore::default();
        let proposal = DurableProposal::unbound(crate::Command::new(
            crate::NamespaceName::new("n").unwrap(),
            crate::EntityPath::new("q").unwrap(),
            crate::Timestamp::from_millis(7),
            CommandKind::ExpireSessionLocks,
        ));
        let mut writer = IndexedWriter::open(store.clone()).unwrap();
        assert!(writer.prepare_snapshot_anchor_owner(&proposal).is_err());
        assert!(writer.snapshot_anchor_owner_shape(&proposal).is_err());
        writer.apply(1, &proposal).unwrap();
        let before = store.snapshot().unwrap();
        let checkpoint = store.get(&key(CHECKPOINT_TAG)).unwrap().unwrap();
        let staged = writer.prepare_snapshot_anchor_owner(&proposal).unwrap();
        let (owner_key, owner_bytes) = writer.snapshot_anchor_owner_shape(&proposal).unwrap();
        assert_eq!(owner_key, key(OWNER_TAG));
        let storage::Mutation::Put {
            key: staged_key,
            value,
        } = &staged.mutations()[0]
        else {
            panic!("owner fence must be a put")
        };
        assert_eq!(staged_key, &owner_key);
        assert_eq!(value.len(), owner_bytes);
        assert_eq!(store.snapshot().unwrap(), before);
        assert_eq!(staged.mutations().len(), 1);
        let golden = vec![
            0x53, 0x57, 0x49, 0x41, 0, 0, 0, 2, 0x37, 0x19, 0x34, 0x05, 0x75, 0x7b, 0x06, 0x98,
            0x8c, 0xbb, 0xc5, 0xe3, 0x48, 0x74, 0x7b, 0x7b, 0xa8, 0x69, 0x71, 0x21, 0x41, 0x6b,
            0x37, 0xcb, 0x02, 0xfd, 0x8b, 0xaa, 0x25, 0x78, 0x89, 0xdc,
        ];
        assert_eq!(encode_owner_version(2), golden);
        assert_eq!(decode_owner(&golden), Ok(2));
        // The V1 decoder's checksum remains valid, but its version gate refuses.
        assert_eq!(golden[8..], checksum(OWNER_HASH_SCOPE, &golden[..8]));
        assert_ne!(
            u32::from_be_bytes(golden[4..8].try_into().unwrap()),
            VERSION
        );
        drop(writer);
        store.apply(staged).unwrap();
        assert_eq!(
            store.get(&key(CHECKPOINT_TAG)).unwrap().unwrap(),
            checkpoint
        );
        let mut writer = IndexedWriter::open(store.clone()).unwrap();
        writer.verify_latest_applied(&proposal).unwrap();
        assert!(writer.prepare_snapshot_anchor_owner(&proposal).is_err());
        assert!(writer.snapshot_anchor_owner_shape(&proposal).is_err());
        writer.apply(2, &proposal).unwrap();
        assert_eq!(store.get(&key(OWNER_TAG)).unwrap().unwrap(), golden);
        assert_eq!(writer.applied_index(), Ok(2));
        assert_eq!(IndexedWriter::persisted_owner_version(&store), Ok(Some(2)));
        assert!(matches!(
            decode_owner(&encode_owner_version(4)),
            Err(IndexedApplyError::UnsupportedVersion { found: 4, .. })
        ));
    }
}
