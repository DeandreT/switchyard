use super::{
    ApplicationError, ApplicationLimits,
    managed_policy::{
        ManagedPolicyProfile, evaluate_command_authorization, evaluate_policy_mutation,
    },
};
use auth::policy_admin::{NamespacePolicyRecord, PolicyAdminError, PolicyMutationReceipt};
#[cfg(any(test, feature = "protected-peer-fixture"))]
use domain::index_encoding::{LogFamily, ProtectedIndexFixture};
use domain::{
    DurableProposal, ForwardingDeliveryProposal, ForwardingOutboxProposal, IndexedApplyOutcome,
    IndexedWriter, ManagedApplyOutcome, ManagedProposal, TransactionPlacement, TransactionProposal,
    keys::{
        TAG_FORWARDING_DESTINATION_LEDGER, TAG_FORWARDING_DESTINATION_RECEIPT,
        TAG_FORWARDING_OUTBOX_LEDGER, TAG_FORWARDING_OUTBOX_RECORD, TAG_NAMESPACE_POLICY,
    },
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use storage::{
    ConsensusBackend, Key, Mutation, StateStore, StorageError, StoreSnapshot, Value, WriteBatch,
};

pub(super) fn error(detail: &str) -> StorageError {
    StorageError::Backend {
        operation: "private consensus application composition",
        detail: detail.into(),
    }
}
struct Physical {
    backend: Backend,
    usable: bool,
    bytes: usize,
    rows: usize,
    limits: ApplicationLimits,
    managed_policy: bool,
}
enum Backend {
    Ordinary(Box<dyn ConsensusBackend>),
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    Protected(Box<ProtectedIndexFixture>),
}

impl Backend {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        match self {
            Self::Ordinary(backend) => backend.get(key),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(index) => index.local_application_read().get(key),
        }
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        match self {
            Self::Ordinary(backend) => backend.scan_from(prefix, start, limit),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(index) => index
                .local_application_read()
                .scan_from(prefix, start, limit),
        }
    }
}

#[derive(Clone)]
pub(super) struct Hub(Arc<Mutex<Physical>>);
#[derive(Clone, Copy)]
enum Capability {
    ReadOnly(Option<tokio::time::Instant>),
    Consensus,
    Journal,
    Indexed,
}
#[derive(Clone)]
pub(super) struct View {
    hub: Hub,
    capability: Capability,
}
pub(super) struct F2View {
    hub: Hub,
}

#[allow(clippy::large_enum_variant)]
pub(super) enum Writer {
    Ordinary(IndexedWriter<View>),
    #[cfg(any(test, feature = "protected-peer-fixture"))]
    Protected(Hub),
}

impl Writer {
    pub fn apply(
        &mut self,
        index: u64,
        proposal: &DurableProposal,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        match self {
            Self::Ordinary(writer) => Ok(writer.apply(index, proposal)?),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(hub) => hub.apply_protected(index, proposal),
        }
    }

    pub fn apply_managed(
        &mut self,
        index: u64,
        proposal: &ManagedProposal,
        profile: &ManagedPolicyProfile,
    ) -> Result<
        ManagedApplyOutcome<(PolicyMutationReceipt, Arc<NamespacePolicyRecord>), PolicyAdminError>,
        ApplicationError,
    > {
        match self {
            Self::Ordinary(writer) => Ok(writer.apply_managed(
                index,
                proposal,
                |_ns, issued_at, current, payload| {
                    evaluate_policy_mutation(profile, issued_at, current, payload)
                },
                |command, current, actor_evidence| {
                    evaluate_command_authorization(profile, command, current, actor_evidence)
                },
            )?),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(_) => Err(ApplicationError::Corrupt(
                "managed policy application is unsupported on protected index fixtures",
            )),
        }
    }

    pub fn apply_transaction(
        &mut self,
        index: u64,
        proposal: &TransactionProposal,
        placement: &TransactionPlacement,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        match self {
            Self::Ordinary(writer) => {
                Ok(writer.apply_transaction(index, proposal, Some(placement))?)
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(_) => Err(ApplicationError::InvalidProposal),
        }
    }

    pub fn apply_forwarding_outbox(
        &mut self,
        index: u64,
        proposal: &ForwardingOutboxProposal,
        placement: &TransactionPlacement,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        match self {
            Self::Ordinary(writer) => {
                Ok(writer.apply_forwarding_outbox(index, proposal, Some(placement))?)
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(_) => Err(ApplicationError::InvalidProposal),
        }
    }

    pub fn apply_lease(
        &mut self,
        index: u64,
        proposal: &domain::LeaseProposal,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        match self {
            Self::Ordinary(writer) => Ok(writer.apply_lease(index, proposal)?),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(_) => Err(ApplicationError::InvalidProposal),
        }
    }

    pub fn apply_forwarding_delivery(
        &mut self,
        index: u64,
        proposal: &ForwardingDeliveryProposal,
        placement: &TransactionPlacement,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        match self {
            Self::Ordinary(writer) => {
                Ok(writer.apply_forwarding_delivery(index, proposal, Some(placement))?)
            }
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Self::Protected(_) => Err(ApplicationError::InvalidProposal),
        }
    }

    #[cfg(test)]
    pub fn ordinary(&self) -> &IndexedWriter<View> {
        let Self::Ordinary(writer) = self else {
            panic!("ordinary-only test writer");
        };
        writer
    }

    #[cfg(test)]
    pub fn applied_index(&self) -> Result<u64, domain::IndexedApplyError> {
        self.ordinary().applied_index()
    }

    #[cfg(test)]
    pub fn verify_latest_applied(
        &self,
        proposal: &DurableProposal,
    ) -> Result<(), domain::IndexedApplyError> {
        self.ordinary().verify_latest_applied(proposal)
    }
}

impl Hub {
    pub fn new(backend: Box<dyn ConsensusBackend>, limits: ApplicationLimits) -> Self {
        Self::with_backend(Backend::Ordinary(backend), limits, false)
    }

    pub fn new_managed(backend: Box<dyn ConsensusBackend>, limits: ApplicationLimits) -> Self {
        Self::with_backend(Backend::Ordinary(backend), limits, true)
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    pub fn protected(index: ProtectedIndexFixture, limits: ApplicationLimits) -> Self {
        Self::with_backend(Backend::Protected(Box::new(index)), limits, false)
    }

    fn with_backend(backend: Backend, limits: ApplicationLimits, managed_policy: bool) -> Self {
        Self(Arc::new(Mutex::new(Physical {
            backend,
            usable: true,
            bytes: 0,
            rows: 0,
            limits,
            managed_policy,
        })))
    }
    pub fn readonly(&self) -> View {
        View {
            hub: self.clone(),
            capability: Capability::ReadOnly(None),
        }
    }
    pub fn observation(&self, until: tokio::time::Instant) -> View {
        View {
            hub: self.clone(),
            capability: Capability::ReadOnly(Some(until)),
        }
    }
    pub fn f2(&self) -> F2View {
        F2View { hub: self.clone() }
    }
    pub fn journal(&self) -> View {
        View {
            hub: self.clone(),
            capability: Capability::Journal,
        }
    }
    pub fn indexed(&self) -> View {
        View {
            hub: self.clone(),
            capability: Capability::Indexed,
        }
    }

    pub fn writer(&self) -> Result<(Writer, u64), ApplicationError> {
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        {
            let p = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
            if let Backend::Protected(index) = &p.backend {
                return Ok((Writer::Protected(self.clone()), index.applied_index()?));
            }
        }
        let writer = IndexedWriter::open(self.indexed())?;
        let applied = writer.applied_index()?;
        Ok((Writer::Ordinary(writer), applied))
    }

    #[cfg(any(test, feature = "protected-peer-fixture"))]
    fn apply_protected(
        &self,
        ordinal: u64,
        proposal: &DurableProposal,
    ) -> Result<IndexedApplyOutcome, ApplicationError> {
        let mut physical = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
        let Physical {
            backend, usable, ..
        } = &mut *physical;
        if !*usable {
            return Err(error("composition retired").into());
        }
        let Backend::Protected(index) = backend else {
            return Err(error("missing protected indexed writer").into());
        };
        *usable = false;
        let outcome = index.apply(ordinal, proposal)?;
        *usable = true;
        Ok(outcome)
    }
    pub fn poison(&self) {
        if let Ok(mut p) = self.0.lock() {
            p.usable = false;
        }
    }
    pub fn uncertain(&self) -> bool {
        self.0.lock().map_or(true, |p| !p.usable)
    }
    pub fn into_backend(self) -> Result<Box<dyn ConsensusBackend>, StorageError> {
        let mutex = Arc::try_unwrap(self.0).map_err(|_| error("original views still owned"))?;
        // Only consuming closed-owner recovery may obtain a poisoned original.
        match mutex
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
            .backend
        {
            Backend::Ordinary(backend) => Ok(backend),
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Backend::Protected(_) => Err(error("protected owner requires group reopen")),
        }
    }
    pub fn image(&self) -> Result<Vec<(Key, Value)>, StorageError> {
        let records = self.scan(
            b"",
            b"",
            self.limits()?
                .max_rows
                .checked_add(1)
                .ok_or_else(|| error("row overflow"))?,
            false,
            None,
        )?;
        let mut p = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
        let mut total = 0usize;
        for (k, v) in &records {
            if k.is_empty()
                || k.len() > p.limits.max_key_bytes
                || v.len() > p.limits.max_value_bytes
            {
                return Err(error("physical record outside bound"));
            }
            total = total
                .checked_add(k.len() + v.len())
                .ok_or_else(|| error("image size overflow"))?;
            if total > p.limits.max_image_bytes {
                return Err(error("physical image byte bound"));
            }
        }
        if records.len() > p.limits.max_rows {
            return Err(error("physical image row bound"));
        }
        p.bytes = total;
        p.rows = records.len();
        Ok(records)
    }
    pub fn limits(&self) -> Result<ApplicationLimits, StorageError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| error("physical lock poisoned"))?
            .limits)
    }
    pub fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        let p = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
        if !p.usable {
            return Err(error("composition retired"));
        }
        p.backend.get(key)
    }
    fn scan(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
        f2: bool,
        until: Option<tokio::time::Instant>,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        let p = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
        if !p.usable {
            return Err(error("composition retired"));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        // Scan the whole tag so ConsensusStore can reject foreign and malformed F2 keys.
        let prefix = match (f2, prefix) {
            (true, []) => &[0xf2][..],
            (true, [0xf2, ..]) | (false, _) => prefix,
            (true, _) => return Ok(Vec::new()),
        };
        let mut result = Vec::new();
        let mut cursor = start.max(prefix).to_vec();
        let mut previous = None;
        let mut scanned = 0usize;
        let mut physical_bytes = 0usize;
        loop {
            // Native ConsensusBackend accepts <=64. A logical request of 256,
            // 2001, etc. is assembled without forwarding it or clipping it.
            let count = if let Some(deadline) = until {
                if tokio::time::Instant::now() >= deadline {
                    return Err(error("timer observation expired"));
                }
                (limit - result.len()).min(64)
            } else {
                64
            };
            let page = p.backend.scan_from(prefix, &cursor, count)?;
            if page.len() > count {
                return Err(error("oversized physical scan page"));
            }
            if page.is_empty() {
                break;
            }
            for (k, v) in page {
                scanned += 1;
                physical_bytes = physical_bytes
                    .checked_add(k.len() + v.len())
                    .ok_or_else(|| error("scan byte overflow"))?;
                if scanned > p.limits.max_rows.saturating_add(1)
                    || physical_bytes > p.limits.max_image_bytes
                    || k.len() > p.limits.max_key_bytes
                    || v.len() > p.limits.max_value_bytes
                {
                    return Err(error("physical scan capacity exceeded"));
                }
                if !k.starts_with(prefix)
                    || k < cursor
                    || previous.as_ref().is_some_and(|last| &k <= last)
                {
                    return Err(error("physical scan order/progress"));
                }
                cursor = k.clone();
                cursor.push(0);
                previous = Some(k.clone());
                result.push((k, v));
                if result.len() == limit {
                    return Ok(result);
                }
            }
        }
        Ok(result)
    }
    fn apply(&self, batch: WriteBatch, capability: Capability) -> Result<(), StorageError> {
        if matches!(capability, Capability::ReadOnly(_)) {
            return Err(error("startup view is read only"));
        }
        let mut p = self.0.lock().map_err(|_| error("physical lock poisoned"))?;
        if !p.usable {
            return Err(error("composition retired"));
        }
        #[cfg(any(test, feature = "protected-peer-fixture"))]
        if let Backend::Protected(index) = &p.backend {
            let family = match capability {
                Capability::Consensus => LogFamily::Consensus,
                Capability::Journal => LogFamily::Journal,
                _ => return Err(error("protected domain writes require indexed apply")),
            };
            let view = index.local_log_view(family, true);
            // The protected envelope accounts for complete sealed bytes and
            // rows itself, including changes made through the indexed writer.
            p.usable = false;
            view.apply(batch)?;
            p.usable = true;
            return Ok(());
        }
        let mut changed = BTreeMap::new();
        for m in batch.mutations() {
            let (k, value) = match m {
                Mutation::Put { key, value } => (key, Some(value)),
                Mutation::Delete { key } => (key, None),
            };
            let allowed = match capability {
                Capability::Consensus => k.first() == Some(&0xf2),
                Capability::Journal => k.first() == Some(&0xf0),
                Capability::Indexed => {
                    matches!(k.first(), Some(0x00..=0x11 | 0xf1))
                        || (p.managed_policy && k.first() == Some(&TAG_NAMESPACE_POLICY))
                        || (!p.managed_policy
                            && matches!(
                                k.first(),
                                Some(
                                    &TAG_FORWARDING_OUTBOX_LEDGER
                                        | &TAG_FORWARDING_OUTBOX_RECORD
                                        | &TAG_FORWARDING_DESTINATION_LEDGER
                                        | &TAG_FORWARDING_DESTINATION_RECEIPT
                                        | &domain::keys::TAG_NAMESPACE_LEASE
                                )
                            ))
                }
                Capability::ReadOnly(_) => false,
            };
            if !allowed
                || k.is_empty()
                || k.len() > p.limits.max_key_bytes
                || value.is_some_and(|v| v.len() > p.limits.max_value_bytes)
            {
                return Err(error("private write capability/record bound"));
            }
            changed.insert(k, value);
            if changed.len() > p.limits.max_rows {
                return Err(error("batch row bound"));
            }
        }
        let (mut bytes, mut rows) = (p.bytes, p.rows);
        for (k, value) in changed {
            if let Some(old) = p.backend.get(k)? {
                bytes = bytes
                    .checked_sub(k.len() + old.len())
                    .ok_or_else(|| error("physical accounting"))?;
                rows -= 1;
            }
            if let Some(v) = value {
                bytes = bytes
                    .checked_add(k.len() + v.len())
                    .ok_or_else(|| error("physical size overflow"))?;
                rows += 1;
            }
        }
        if bytes > p.limits.max_image_bytes || rows > p.limits.max_rows {
            return Err(error("committed physical image capacity exhausted"));
        }
        p.usable = false;
        match &mut p.backend {
            Backend::Ordinary(backend) => backend.apply(batch)?,
            #[cfg(any(test, feature = "protected-peer-fixture"))]
            Backend::Protected(_) => return Err(error("protected write dispatch")),
        }
        p.bytes = bytes;
        p.rows = rows;
        p.usable = true;
        Ok(())
    }
}
impl ConsensusBackend for F2View {
    fn get(&self, k: &[u8]) -> Result<Option<Value>, StorageError> {
        if k.first() != Some(&0xf2) {
            return Err(error("F2 read capability"));
        }
        self.hub.get(k)
    }
    fn scan_from(&self, p: &[u8], s: &[u8], n: usize) -> Result<Vec<(Key, Value)>, StorageError> {
        self.hub.scan(p, s, n, true, None)
    }
    fn apply(&mut self, b: WriteBatch) -> Result<(), StorageError> {
        self.hub.apply(b, Capability::Consensus)
    }
}
impl StateStore for View {
    fn get(&self, k: &[u8]) -> Result<Option<Value>, StorageError> {
        self.hub.get(k)
    }
    fn scan_from(&self, p: &[u8], s: &[u8], n: usize) -> Result<Vec<(Key, Value)>, StorageError> {
        let until = match self.capability {
            Capability::ReadOnly(deadline) => deadline,
            _ => None,
        };
        self.hub.scan(p, s, n, false, until)
    }
    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        Err(error("private views cannot snapshot or escape an image"))
    }
    fn apply(&self, b: WriteBatch) -> Result<(), StorageError> {
        self.hub.apply(b, self.capability)
    }
}
