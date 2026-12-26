use std::sync::{Arc, Mutex};
use storage::encryption::{Error, FixtureStore, Record, Scope};
use storage::{Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};

use crate::{
    BrokerError, CommandKind, DurableProposal, DurableProposalAuthority, EntityBinding,
    EntityBindingKind, EntityPath, IndexedWriter, MessageContent, NamespaceName, ReceiveMode,
    StateMachine, keys,
};

use super::{
    Authority, FixtureError, IndexSecret, IndexStore, ProtectedIndexFixture,
    store::{F0, F1, F2},
};

/// An original in the composed fixture's ordinary delivery or scheduling
/// profile. Command shape alone does not prove live queue authority.
pub struct OrdinaryQueueOriginal<'a> {
    binding: &'a EntityBinding,
    scheduling: bool,
}

impl<'a> OrdinaryQueueOriginal<'a> {
    pub fn classify(original: &'a DurableProposal) -> Option<Self> {
        let DurableProposalAuthority::Bound(binding) = original.authority() else {
            return None;
        };
        if binding.kind() != EntityBindingKind::Queue
            || binding.owner() != binding.target()
            || binding.generation() != 1
        {
            return None;
        }
        let scheduling = match &original.command().kind {
            CommandKind::SendContent {
                content:
                    content @ (MessageContent::AmqpTextIds(_) | MessageContent::AmqpQueueGroupId(_)),
            } => {
                // Derivation failures are deterministic indexed refusals. Never
                // reinterpret a V9 group-id as a V21 ordinary transfer.
                if let Ok(input) = content.derive() {
                    let envelope = input.envelope?;
                    if input.scheduled_enqueue_at.is_some()
                        || (matches!(content, MessageContent::AmqpQueueGroupId(_))
                            && input.session_id.is_none())
                    {
                        return None;
                    }
                    // V3 frames FilterProperties as the same postcard fields
                    // and map pairs. Include names and expanded binary IDs,
                    // which the domain's property-value budget doesn't charge.
                    let projection =
                        postcard::experimental::serialized_size(envelope.filter_properties())
                            .ok()?;
                    if projection > 2 * envelope.len() + 128 * 1024 {
                        return None;
                    }
                }
                false
            }
            CommandKind::Send {
                scheduled_enqueue_at: Some(_),
                time_to_live_millis: None,
                session_id: None,
                envelope: None,
                ..
            }
            | CommandKind::CancelScheduled { .. }
            | CommandKind::ActivateScheduled => true,
            CommandKind::Receive {
                mode: ReceiveMode::PeekLock,
                session: None,
                ..
            }
            | CommandKind::Complete { .. } => false,
            _ => return None,
        };
        Some(Self {
            binding,
            scheduling,
        })
    }

    /// Recheck the exact live queue at proposal admission and apply. Message
    /// tokens and placeholder sequences are checked by the indexed writer.
    pub fn admits<S: StateStore>(&self, machine: &StateMachine<S>) -> Result<bool, StorageError> {
        let namespace = self.binding.namespace();
        let target = self.binding.target();
        match machine.bind_entity(namespace, target) {
            Ok(actual) if &actual == self.binding => {}
            Err(BrokerError::Storage(error)) => return Err(error),
            _ => return Ok(false),
        }
        let config = match machine.queue_config(namespace, target) {
            Ok(Some(config)) => config,
            Err(BrokerError::Storage(error)) => return Err(error),
            _ => return Ok(false),
        };
        Ok(!config.requires_session
            && !config.capacity.is_finite()
            && (!self.scheduling
                || (!config.requires_duplicate_detection
                    && config.default_time_to_live_millis.is_none())))
    }
}

#[derive(Clone, Copy)]
pub enum LogFamily {
    Journal,
    Consensus,
}

impl LogFamily {
    fn prefix(self) -> &'static [u8] {
        match self {
            Self::Journal => F0,
            Self::Consensus => F2,
        }
    }
}

/// A restricted local fixture capability. No domain writes, snapshot,
/// transport use, or access to the underlying protected store is exposed.
#[derive(Clone)]
pub struct LocalLogView {
    view: IndexStore,
    family: LogFamily,
    writable: bool,
}

impl LocalLogView {
    fn denied() -> StorageError {
        StorageError::Backend {
            operation: "protected log fixture",
            detail: "operation outside the local fixture capability".into(),
        }
    }
}

impl StateStore for LocalLogView {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        // The journal opens with one F1 owner probe even when unanchored.
        let owner_probe =
            matches!(self.family, LogFamily::Journal) && key.strip_prefix(F1) == Some(&[0]);
        if !owner_probe && !key.starts_with(self.family.prefix()) {
            return Err(Self::denied());
        }
        self.view.get(key)
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        if !self.writable
            || batch.mutations().iter().any(|mutation| match mutation {
                Mutation::Put { key, .. } | Mutation::Delete { key } => {
                    !key.starts_with(self.family.prefix())
                }
            })
        {
            return Err(Self::denied());
        }
        self.view.apply(batch)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let root = self.family.prefix();
        let prefix = if prefix.is_empty() { root } else { prefix };
        if !prefix.starts_with(root) {
            return Err(Self::denied());
        }
        self.view.scan_from(prefix, start, limit)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(Self::denied())
    }
}

/// Domain half of the composed fixture. It can attach to a caller-owned
/// envelope; it cannot reopen a directory or activate a writer epoch.
pub struct LocalApplicationIndex(Authority);

impl LocalApplicationIndex {
    pub fn new(
        namespace: NamespaceName,
        entity: EntityPath,
        index: Arc<IndexSecret>,
    ) -> Result<Self, FixtureError> {
        Ok(Self(
            Authority::new(namespace, entity, index)?.with_local_logs(),
        ))
    }

    pub fn scope(&self, store_id: [u8; 32]) -> Result<Scope, Error> {
        self.0.scope(store_id)
    }

    pub fn address(&self, key: &[u8]) -> Result<Record<'_>, Error> {
        self.0.address(key)
    }

    pub fn attach(
        self,
        storage: Arc<Mutex<FixtureStore>>,
        fresh: bool,
    ) -> Result<ProtectedIndexFixture, FixtureError> {
        let view = IndexStore::attach(self.0, storage);
        if fresh {
            ProtectedIndexFixture::bootstrap_view(view)
        } else {
            ProtectedIndexFixture::validate_view(view)
        }
    }
}

impl ProtectedIndexFixture {
    /// Read the logical application image without the private epoch confirmation.
    /// Log writes use the family-specific views; domain and checkpoint writes
    /// require indexed apply.
    ///
    /// ```compile_fail
    /// use domain::index_encoding::ProtectedIndexFixture;
    /// fn attach_plain(fixture: &ProtectedIndexFixture) {
    ///     fn requires_backend<B: storage::ConsensusBackend>(_: B) {}
    ///     requires_backend(fixture.local_application_read());
    /// }
    /// ```
    pub fn local_application_read(&self) -> impl StateStore + use<> {
        super::store::ApplicationRead(self.view.clone())
    }

    /// Compatibility tag derived from the exact verified index secret and
    /// epoch, scoped to this fixed group and queue. No index key bytes escape.
    pub fn local_peer_profile(&self, group: &[u8; 32]) -> Result<(u32, [u8; 32]), FixtureError> {
        Ok(self.view.with_store(|store| {
            Ok((
                store.fixture_profile()?,
                self.view.authority.peer_index_epoch(group),
            ))
        })?)
    }

    pub fn local_log_view(&self, family: LogFamily, writable: bool) -> LocalLogView {
        LocalLogView {
            view: self.view.clone(),
            family,
            writable,
        }
    }

    pub fn local_checkpoint(&self) -> Result<Option<[u8; 32]>, FixtureError> {
        if IndexedWriter::persisted_owner_version(&self.view)?.is_some_and(|version| version != 1) {
            return Err(Error::Corrupt.into());
        }
        Ok(self.writer.latest_applied_digest()?)
    }

    pub fn verify_local_binding(&self, expected: &EntityBinding) -> Result<(), FixtureError> {
        let authority = &self.view.authority;
        let actual = StateMachine::new(self.view.clone())
            .bind_entity(&authority.namespace, &authority.entity)
            .map_err(|error| match error {
                crate::BrokerError::Storage(source) => Error::from(source).into(),
                _ => FixtureError::Unsupported,
            })?;
        if &actual != expected {
            return Err(FixtureError::Unsupported);
        }
        Ok(())
    }

    pub fn verify_local_original(
        &self,
        original: &crate::DurableProposal,
    ) -> Result<(), FixtureError> {
        Ok(self.writer.verify_latest_applied(original)?)
    }

    pub fn verify_local_state(&self) -> Result<Option<crate::Timestamp>, FixtureError> {
        let clock = self.view.with_store(|store| {
            let mut rows = Vec::new();
            self.view
                .authority
                .inspect_index_image(store, |key, value| {
                    if key[0] <= 0x11 {
                        rows.push((key, value));
                    }
                })?;
            rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            crate::legacy_content::validate_legacy_content(&rows).map_err(|_| Error::Corrupt)?;
            Ok(crate::snapshot_validation::validate_complete_state(&rows)
                .map_err(|_| Error::Corrupt)?
                .catalog()
                .clock())
        })?;
        Ok(clock)
    }

    pub fn local_ready_sequences(
        &self,
        session: &crate::SessionId,
    ) -> Result<Vec<crate::SequenceNumber>, FixtureError> {
        let prefix = keys::session_ready_prefix(
            &self.view.authority.namespace,
            &self.view.authority.entity,
            session,
        );
        self.view
            .scan_prefix(&prefix, 4096)
            .map_err(Error::from)?
            .iter()
            .map(|(key, _)| keys::trailing_sequence(key).ok_or_else(|| Error::Corrupt.into()))
            .collect()
    }

    pub fn require_local_headroom(&self, rows: usize, bytes: usize) -> Result<(), FixtureError> {
        Ok(self
            .view
            .with_store(|store| store.require_headroom(rows, bytes))?)
    }

    /// Ciphertext-only evidence for an owned, isolated fixture.
    pub fn local_physical_rows(&self) -> Result<Vec<(Key, Value)>, FixtureError> {
        Ok(self.view.with_store(|store| {
            store
                .scan_keys(b"", 4096)?
                .into_iter()
                .map(|key| {
                    let value = store.ciphertext(&key)?.ok_or(Error::Corrupt)?;
                    Ok((key, value))
                })
                .collect()
        })?)
    }
}
