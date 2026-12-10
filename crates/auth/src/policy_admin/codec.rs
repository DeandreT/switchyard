use crate::{PermissionSet, ResourceScope};

use super::{
    BindingEpoch, BindingId, BindingKind, BindingSlot, BindingState, CanonicalGrant,
    MAX_BINDING_SLOTS, MAX_GRANTS_PER_BINDING, MAX_RECORD_BYTES, MAX_REQUEST_BYTES,
    MAX_SCOPE_BYTES, MAX_SEALED_ACTOR_BYTES, MAX_STEWARDS, NamespacePolicyRecord, OperationalRole,
    POLICY_RECORD_VERSION, PolicyAdminError, PolicyAuthority, PolicyMutation, PolicyRevision,
    PrincipalTuple, SealedActor, StewardCommand, VerifyProfileId,
};

const RECORD_MAGIC: &[u8; 4] = b"SWNP";
const MUTATION_MAGIC: &[u8; 4] = b"SWPM";
const ACTOR_MAGIC: &[u8; 4] = b"SWSA";
const MUTATION_VERSION: u32 = 1;
const ACTOR_VERSION: u32 = 1;

const KIND_STEWARD: u8 = 1;
const KIND_OPERATIONAL: u8 = 2;
const STATE_ACTIVE: u8 = 1;
const STATE_REVOKED: u8 = 2;

const MUT_BOOTSTRAP: u8 = 1;
const MUT_ENROLL: u8 = 2;
const MUT_REPLACE_GRANTS: u8 = 3;
const MUT_REVOKE: u8 = 4;
const MUT_REGRANT: u8 = 5;

struct Writer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Writer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    fn push_raw(&mut self, slice: &[u8]) -> Result<(), PolicyAdminError> {
        let next = self
            .bytes
            .len()
            .checked_add(slice.len())
            .ok_or(PolicyAdminError::TooLarge)?;
        if next > self.limit {
            return Err(PolicyAdminError::TooLarge);
        }
        self.bytes.extend_from_slice(slice);
        Ok(())
    }

    fn push_u8(&mut self, value: u8) -> Result<(), PolicyAdminError> {
        self.push_raw(&[value])
    }

    fn push_u16(&mut self, value: u16) -> Result<(), PolicyAdminError> {
        self.push_raw(&value.to_be_bytes())
    }

    fn push_u32(&mut self, value: u32) -> Result<(), PolicyAdminError> {
        self.push_raw(&value.to_be_bytes())
    }

    fn push_u64(&mut self, value: u64) -> Result<(), PolicyAdminError> {
        self.push_raw(&value.to_be_bytes())
    }

    fn push_str(&mut self, value: &str) -> Result<(), PolicyAdminError> {
        let len = u32::try_from(value.len()).map_err(|_| PolicyAdminError::TooLarge)?;
        self.push_u32(len)?;
        self.push_raw(value.as_bytes())
    }

    fn push_scope(&mut self, scope: &ResourceScope) -> Result<(), PolicyAdminError> {
        if scope.canonical_uri().len() > MAX_SCOPE_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        self.push_str(scope.host())?;
        let segments = scope.path_segments();
        let count = u16::try_from(segments.len()).map_err(|_| PolicyAdminError::TooLarge)?;
        self.push_u16(count)?;
        for segment in segments {
            self.push_str(segment)?;
        }
        Ok(())
    }

    fn push_authority(&mut self, authority: &PolicyAuthority) -> Result<(), PolicyAdminError> {
        self.push_str(authority.cluster())?;
        self.push_str(authority.group())?;
        self.push_str(authority.namespace())?;
        self.push_scope(authority.namespace_root())?;
        self.push_str(authority.verify_profile_id().as_str())
    }

    fn push_principal(&mut self, principal: &PrincipalTuple) -> Result<(), PolicyAdminError> {
        self.push_str(principal.profile_id().as_str())?;
        self.push_str(principal.issuer())?;
        self.push_str(principal.subject())
    }

    fn push_grants(&mut self, grants: &[CanonicalGrant]) -> Result<(), PolicyAdminError> {
        if grants.len() > MAX_GRANTS_PER_BINDING {
            return Err(PolicyAdminError::GrantLimitExceeded);
        }
        self.push_u8(grants.len() as u8)?;
        for grant in grants {
            self.push_scope(grant.scope())?;
            self.push_u8(grant.role().to_tag())?;
        }
        Ok(())
    }

    fn push_actor(&mut self, actor: &SealedActor) -> Result<(), PolicyAdminError> {
        self.push_principal(&actor.principal)?;
        self.push_scope(&actor.envelope_scope)?;
        self.push_u8(actor.envelope_permissions.to_bits())?;
        self.push_u64(actor.valid_from_epoch_seconds)?;
        self.push_u64(actor.expires_at_epoch_seconds)?;
        match actor.pinned_binding {
            None => self.push_u8(0),
            Some((id, epoch)) => {
                self.push_u8(1)?;
                self.push_u64(id.get())?;
                self.push_u64(epoch.get())
            }
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], PolicyAdminError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(PolicyAdminError::Malformed)?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or(PolicyAdminError::Malformed)?;
        self.offset = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, PolicyAdminError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, PolicyAdminError> {
        let raw = self.read_exact(2)?;
        Ok(u16::from_be_bytes([raw[0], raw[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, PolicyAdminError> {
        let raw = self.read_exact(4)?;
        Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, PolicyAdminError> {
        let raw = self.read_exact(8)?;
        Ok(u64::from_be_bytes([
            raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
        ]))
    }

    fn read_str(&mut self, max_bytes: usize) -> Result<String, PolicyAdminError> {
        let len = self.read_u32()? as usize;
        if len > max_bytes {
            return Err(PolicyAdminError::TooLarge);
        }
        let raw = self.read_exact(len)?;
        std::str::from_utf8(raw)
            .map(ToOwned::to_owned)
            .map_err(|_| PolicyAdminError::Malformed)
    }

    fn read_scope(&mut self) -> Result<ResourceScope, PolicyAdminError> {
        let host = self.read_str(MAX_SCOPE_BYTES)?;
        if host.is_empty() || host.bytes().any(|b| b.is_ascii_uppercase()) {
            return Err(PolicyAdminError::InvalidInput);
        }
        let count = self.read_u16()? as usize;
        if count > 128 {
            return Err(PolicyAdminError::TooLarge);
        }
        let mut segments = Vec::with_capacity(count);
        for _ in 0..count {
            let segment = self.read_str(MAX_SCOPE_BYTES)?;
            if segment.is_empty()
                || segment.contains('/')
                || segment.bytes().any(|b| b.is_ascii_uppercase())
            {
                return Err(PolicyAdminError::InvalidInput);
            }
            segments.push(segment);
        }
        let scope = if segments.is_empty() {
            ResourceScope::namespace(&host).map_err(|_| PolicyAdminError::InvalidInput)?
        } else {
            ResourceScope::entity(&host, segments.join("/"))
                .map_err(|_| PolicyAdminError::InvalidInput)?
        };
        if scope.host() != host
            || scope.path_segments() != segments.as_slice()
            || scope.canonical_uri().len() > MAX_SCOPE_BYTES
        {
            return Err(PolicyAdminError::NonCanonical);
        }
        Ok(scope)
    }

    fn read_authority(&mut self) -> Result<PolicyAuthority, PolicyAdminError> {
        let cluster = self.read_str(super::MAX_IDENTIFIER_BYTES)?;
        let group = self.read_str(super::MAX_IDENTIFIER_BYTES)?;
        let namespace = self.read_str(super::MAX_IDENTIFIER_BYTES)?;
        let namespace_root = self.read_scope()?;
        let profile_id = VerifyProfileId::new(self.read_str(super::MAX_PROFILE_ID_BYTES)?)?;
        PolicyAuthority::new(cluster, group, namespace, namespace_root, profile_id)
    }

    fn read_principal(&mut self) -> Result<PrincipalTuple, PolicyAdminError> {
        let profile_id = VerifyProfileId::new(self.read_str(super::MAX_PROFILE_ID_BYTES)?)?;
        let issuer = self.read_str(super::MAX_ISSUER_BYTES)?;
        let subject = self.read_str(super::MAX_SUBJECT_BYTES)?;
        PrincipalTuple::new(profile_id, issuer, subject)
    }

    fn read_grants(&mut self) -> Result<Vec<CanonicalGrant>, PolicyAdminError> {
        let count = self.read_u8()? as usize;
        if count > MAX_GRANTS_PER_BINDING {
            return Err(PolicyAdminError::GrantLimitExceeded);
        }
        let mut grants = Vec::with_capacity(count);
        for _ in 0..count {
            let scope = self.read_scope()?;
            let role = OperationalRole::from_tag(self.read_u8()?)?;
            grants.push(CanonicalGrant::from_decoded(scope, role)?);
        }
        Ok(grants)
    }

    fn read_actor(&mut self) -> Result<SealedActor, PolicyAdminError> {
        let principal = self.read_principal()?;
        let envelope_scope = self.read_scope()?;
        let permissions =
            PermissionSet::from_bits(self.read_u8()?).ok_or(PolicyAdminError::Malformed)?;
        let valid_from_epoch_seconds = self.read_u64()?;
        let expires_at_epoch_seconds = self.read_u64()?;
        if valid_from_epoch_seconds >= expires_at_epoch_seconds {
            return Err(PolicyAdminError::InvalidInput);
        }
        let pinned_binding = match self.read_u8()? {
            0 => None,
            1 => Some((
                BindingId::new(self.read_u64()?)?,
                BindingEpoch::new(self.read_u64()?)?,
            )),
            _ => return Err(PolicyAdminError::Malformed),
        };
        Ok(SealedActor {
            principal,
            envelope_scope,
            envelope_permissions: permissions,
            valid_from_epoch_seconds,
            expires_at_epoch_seconds,
            pinned_binding,
        })
    }

    fn finish(self) -> Result<(), PolicyAdminError> {
        if self.offset != self.bytes.len() {
            return Err(PolicyAdminError::Malformed);
        }
        Ok(())
    }
}

impl NamespacePolicyRecord {
    pub fn encode(&self) -> Result<Vec<u8>, PolicyAdminError> {
        self.validate()?;
        let mut writer = Writer::new(MAX_RECORD_BYTES);
        writer.push_raw(RECORD_MAGIC)?;
        writer.push_u32(POLICY_RECORD_VERSION)?;
        writer.push_authority(&self.authority)?;
        writer.push_u64(self.revision.get())?;
        writer.push_u64(self.next_binding_id)?;
        writer.push_u8(self.steward_ids.len() as u8)?;
        for id in &self.steward_ids {
            writer.push_u64(id.get())?;
        }
        writer.push_u8(self.bindings.len() as u8)?;
        for slot in &self.bindings {
            writer.push_u64(slot.id.get())?;
            writer.push_principal(&slot.principal)?;
            writer.push_u8(match slot.kind {
                BindingKind::Steward => KIND_STEWARD,
                BindingKind::Operational => KIND_OPERATIONAL,
            })?;
            writer.push_u64(slot.epoch.get())?;
            writer.push_u8(match slot.state {
                BindingState::Active => STATE_ACTIVE,
                BindingState::Revoked => STATE_REVOKED,
            })?;
            writer.push_grants(&slot.grants)?;
        }
        Ok(writer.finish())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PolicyAdminError> {
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        let mut reader = Reader::new(bytes);
        if reader.read_exact(4)? != RECORD_MAGIC {
            return Err(PolicyAdminError::Malformed);
        }
        let version = reader.read_u32()?;
        if version != POLICY_RECORD_VERSION {
            return Err(PolicyAdminError::UnknownVersion);
        }
        let authority = reader.read_authority()?;
        let revision = PolicyRevision::new(reader.read_u64()?)?;
        let next_binding_id = reader.read_u64()?;
        let steward_count = reader.read_u8()? as usize;
        if steward_count > MAX_STEWARDS {
            return Err(PolicyAdminError::InvalidInput);
        }
        let mut steward_ids = Vec::with_capacity(steward_count);
        for _ in 0..steward_count {
            steward_ids.push(BindingId::new(reader.read_u64()?)?);
        }
        let slot_count = reader.read_u8()? as usize;
        if slot_count > MAX_BINDING_SLOTS {
            return Err(PolicyAdminError::SlotLimitExceeded);
        }
        let mut bindings = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            let id = BindingId::new(reader.read_u64()?)?;
            let principal = reader.read_principal()?;
            let kind = match reader.read_u8()? {
                KIND_STEWARD => BindingKind::Steward,
                KIND_OPERATIONAL => BindingKind::Operational,
                _ => return Err(PolicyAdminError::Malformed),
            };
            let epoch = BindingEpoch::new(reader.read_u64()?)?;
            let state = match reader.read_u8()? {
                STATE_ACTIVE => BindingState::Active,
                STATE_REVOKED => BindingState::Revoked,
                _ => return Err(PolicyAdminError::Malformed),
            };
            let grants = reader.read_grants()?;
            bindings.push(BindingSlot {
                id,
                principal,
                kind,
                epoch,
                state,
                grants,
            });
        }
        reader.finish()?;

        let record = Self {
            authority,
            revision,
            next_binding_id,
            steward_ids,
            bindings,
        };
        record.validate()?;
        if record.encode()? != bytes {
            return Err(PolicyAdminError::NonCanonical);
        }
        Ok(record)
    }
}

impl SealedActor {
    /// Persistence and authenticated-forwarding encoding only. Contains zero
    /// bearer token, signature, key, or certificate bytes.
    pub fn encode_evidence(&self) -> Result<Vec<u8>, PolicyAdminError> {
        let mut writer = Writer::new(MAX_SEALED_ACTOR_BYTES);
        writer.push_raw(ACTOR_MAGIC)?;
        writer.push_u32(ACTOR_VERSION)?;
        writer.push_actor(self)?;
        Ok(writer.finish())
    }

    /// Rehydrates sealed actor evidence inside trusted internal boundaries
    /// (authenticated mTLS forwarding and V16 committed log replay). Decoding
    /// bytes alone does NOT prove client authentication.
    pub fn decode_evidence(bytes: &[u8]) -> Result<Self, PolicyAdminError> {
        if bytes.len() > MAX_SEALED_ACTOR_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        let mut reader = Reader::new(bytes);
        if reader.read_exact(4)? != ACTOR_MAGIC {
            return Err(PolicyAdminError::Malformed);
        }
        let version = reader.read_u32()?;
        if version != ACTOR_VERSION {
            return Err(PolicyAdminError::UnknownVersion);
        }
        let actor = reader.read_actor()?;
        reader.finish()?;
        if actor.encode_evidence()? != bytes {
            return Err(PolicyAdminError::NonCanonical);
        }
        Ok(actor)
    }
}

impl PolicyMutation {
    pub fn encode(&self) -> Result<Vec<u8>, PolicyAdminError> {
        let mut writer = Writer::new(MAX_REQUEST_BYTES);
        writer.push_raw(MUTATION_MAGIC)?;
        writer.push_u32(MUTATION_VERSION)?;
        match self {
            Self::Bootstrap {
                authority,
                stewards,
            } => {
                if stewards.is_empty() || stewards.len() > MAX_STEWARDS {
                    return Err(PolicyAdminError::InvalidInput);
                }
                writer.push_u8(MUT_BOOTSTRAP)?;
                writer.push_authority(authority)?;
                writer.push_u8(stewards.len() as u8)?;
                for steward in stewards {
                    writer.push_principal(steward)?;
                }
            }
            Self::Steward { actor, command } => match command {
                StewardCommand::EnrollBinding {
                    expected_revision,
                    principal,
                    grants,
                } => {
                    if grants.is_empty() {
                        return Err(PolicyAdminError::InvalidInput);
                    }
                    writer.push_u8(MUT_ENROLL)?;
                    writer.push_actor(actor)?;
                    writer.push_u64(expected_revision.get())?;
                    writer.push_principal(principal)?;
                    writer.push_grants(grants)?;
                }
                StewardCommand::ReplaceGrants {
                    expected_revision,
                    binding_id,
                    grants,
                } => {
                    if grants.is_empty() {
                        return Err(PolicyAdminError::InvalidInput);
                    }
                    writer.push_u8(MUT_REPLACE_GRANTS)?;
                    writer.push_actor(actor)?;
                    writer.push_u64(expected_revision.get())?;
                    writer.push_u64(binding_id.get())?;
                    writer.push_grants(grants)?;
                }
                StewardCommand::RevokeBinding {
                    expected_revision,
                    binding_id,
                } => {
                    writer.push_u8(MUT_REVOKE)?;
                    writer.push_actor(actor)?;
                    writer.push_u64(expected_revision.get())?;
                    writer.push_u64(binding_id.get())?;
                }
                StewardCommand::RegrantBinding {
                    expected_revision,
                    binding_id,
                    grants,
                } => {
                    if grants.is_empty() {
                        return Err(PolicyAdminError::InvalidInput);
                    }
                    writer.push_u8(MUT_REGRANT)?;
                    writer.push_actor(actor)?;
                    writer.push_u64(expected_revision.get())?;
                    writer.push_u64(binding_id.get())?;
                    writer.push_grants(grants)?;
                }
            },
        }
        Ok(writer.finish())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PolicyAdminError> {
        if bytes.len() > MAX_REQUEST_BYTES {
            return Err(PolicyAdminError::TooLarge);
        }
        let mut reader = Reader::new(bytes);
        if reader.read_exact(4)? != MUTATION_MAGIC {
            return Err(PolicyAdminError::Malformed);
        }
        let version = reader.read_u32()?;
        if version != MUTATION_VERSION {
            return Err(PolicyAdminError::UnknownVersion);
        }
        let mutation = match reader.read_u8()? {
            MUT_BOOTSTRAP => {
                let authority = reader.read_authority()?;
                let count = reader.read_u8()? as usize;
                if count == 0 || count > MAX_STEWARDS {
                    return Err(PolicyAdminError::InvalidInput);
                }
                let mut stewards = Vec::with_capacity(count);
                for _ in 0..count {
                    stewards.push(reader.read_principal()?);
                }
                Self::Bootstrap {
                    authority,
                    stewards,
                }
            }
            MUT_ENROLL => {
                let actor = reader.read_actor()?;
                let expected_revision = PolicyRevision::new(reader.read_u64()?)?;
                let principal = reader.read_principal()?;
                let grants = reader.read_grants()?;
                if grants.is_empty() {
                    return Err(PolicyAdminError::InvalidInput);
                }
                Self::Steward {
                    actor,
                    command: StewardCommand::EnrollBinding {
                        expected_revision,
                        principal,
                        grants,
                    },
                }
            }
            MUT_REPLACE_GRANTS => {
                let actor = reader.read_actor()?;
                let expected_revision = PolicyRevision::new(reader.read_u64()?)?;
                let binding_id = BindingId::new(reader.read_u64()?)?;
                let grants = reader.read_grants()?;
                if grants.is_empty() {
                    return Err(PolicyAdminError::InvalidInput);
                }
                Self::Steward {
                    actor,
                    command: StewardCommand::ReplaceGrants {
                        expected_revision,
                        binding_id,
                        grants,
                    },
                }
            }
            MUT_REVOKE => {
                let actor = reader.read_actor()?;
                let expected_revision = PolicyRevision::new(reader.read_u64()?)?;
                let binding_id = BindingId::new(reader.read_u64()?)?;
                Self::Steward {
                    actor,
                    command: StewardCommand::RevokeBinding {
                        expected_revision,
                        binding_id,
                    },
                }
            }
            MUT_REGRANT => {
                let actor = reader.read_actor()?;
                let expected_revision = PolicyRevision::new(reader.read_u64()?)?;
                let binding_id = BindingId::new(reader.read_u64()?)?;
                let grants = reader.read_grants()?;
                if grants.is_empty() {
                    return Err(PolicyAdminError::InvalidInput);
                }
                Self::Steward {
                    actor,
                    command: StewardCommand::RegrantBinding {
                        expected_revision,
                        binding_id,
                        grants,
                    },
                }
            }
            _ => return Err(PolicyAdminError::Malformed),
        };
        reader.finish()?;
        if mutation.encode()? != bytes {
            return Err(PolicyAdminError::NonCanonical);
        }
        Ok(mutation)
    }
}
