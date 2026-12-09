use ring::{aead, digest, hkdf, hmac, rand::SecureRandom};
use zeroize::Zeroizing;

use super::{
    Entity, Error, Record, RotationContext, RotationOperations, RotationTag, Scope, WrappedDataKey,
    WrappingContext, WrappingFailure, WrappingOperations,
};

const VERSION: u8 = 1;
const HEADER: usize = 57;
const TAG: usize = 16;
pub(super) const OVERHEAD: usize = HEADER + TAG;
const RECORD_AAD: &[u8] = b"switchyard/fixture/record/v1\0";
const WRAP_AAD: &[u8] = b"switchyard/fixture/wrap/v1\0";
const ROTATION_CONTROL: &[u8] = b"switchyard/fixture/rotation-control/v1\0";
const MAX_INVOCATIONS: u64 = 1 << 20;
const MAX_EPOCH_BYTES: u64 = 1 << 30;
pub(super) const MAX_VALUE: usize = 4 * 1024 * 1024;
pub(super) const MAX_KEY: usize = 4096;
pub(super) const REF_BYTES: usize = 40;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct KeyRef {
    pub version: u64,
    pub id: [u8; 32],
}

impl KeyRef {
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let bytes: &[u8; REF_BYTES] = bytes.try_into().map_err(|_| Error::Corrupt)?;
        let version = u64::from_be_bytes(bytes[..8].try_into().expect("fixed version"));
        if version == 0 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            version,
            id: bytes[8..].try_into().expect("fixed key ID"),
        })
    }

    pub fn encode(self) -> [u8; REF_BYTES] {
        let mut bytes = [0; REF_BYTES];
        bytes[..8].copy_from_slice(&self.version.to_be_bytes());
        bytes[8..].copy_from_slice(&self.id);
        bytes
    }
}

pub(super) struct DataKey {
    aead: aead::LessSafeKey,
    // In-memory confirmation for rechecking a recovered key before activation.
    fingerprint: digest::Digest,
}

impl DataKey {
    fn new(bytes: &[u8]) -> Result<Self, Error> {
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, bytes).map_err(|_| Error::Corrupt)?;
        Ok(Self {
            aead: aead::LessSafeKey::new(key),
            fingerprint: digest::digest(&digest::SHA256, bytes),
        })
    }

    pub fn same_key(&self, other: &Self) -> bool {
        self.fingerprint.as_ref() == other.fingerprint.as_ref()
    }

    fn seal(&self, nonce: [u8; 12], aad: &[u8], value: &mut Vec<u8>) -> Result<(), Error> {
        self.aead
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(aad),
                value,
            )
            .map_err(|_| Error::Corrupt)
    }

    fn open(&self, nonce: [u8; 12], aad: &[u8], value: &mut [u8]) -> Result<usize, Error> {
        self.aead
            .open_in_place(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(aad),
                value,
            )
            .map(|plain| plain.len())
            .map_err(|_| Error::Corrupt)
    }
}

pub struct WrappingKey {
    version: u64,
    material: Zeroizing<[u8; 32]>,
}

impl WrappingKey {
    /// Reconstruct a disposable test key across exec. Not a custody adapter.
    #[cfg(any(test, feature = "namespace-envelope-fixture-test-support"))]
    #[doc(hidden)]
    pub fn test_key(version: u64, material: &[u8; 32]) -> Result<Self, Error> {
        if version == 0 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            version,
            material: Zeroizing::new(*material),
        })
    }

    /// Generates an ephemeral, process-held fixture key. There is no key
    /// import, provisioning or external provider in this profile.
    pub fn generate(version: u64) -> Result<Self, Error> {
        if version == 0 {
            return Err(Error::Corrupt);
        }
        let mut material = Zeroizing::new([0; 32]);
        ring::rand::SystemRandom::new()
            .fill(&mut *material)
            .map_err(|_| Error::Entropy)?;
        Ok(Self { version, material })
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    fn control_key(&self, context: &RotationContext<'_>) -> Result<hmac::Key, WrappingFailure> {
        if context.version() != self.version {
            return Err(WrappingFailure::Unavailable);
        }
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, ROTATION_CONTROL).extract(&*self.material);
        let fields = [context.derivation_info()];
        let output = prk
            .expand(&fields, hmac::HMAC_SHA256)
            .map_err(|_| WrappingFailure::Integrity)?;
        Ok(hmac::Key::from(output))
    }

    fn derive(&self, aad: &[u8]) -> Result<DataKey, Error> {
        // A fresh 256-bit random ID names a one-use wrapping subkey.
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, WRAP_AAD).extract(&*self.material);
        let info = [aad];
        let mut key = Zeroizing::new([0; 32]);
        prk.expand(&info, &aead::AES_256_GCM)
            .map_err(|_| Error::Corrupt)?
            .fill(&mut *key)
            .map_err(|_| Error::Corrupt)?;
        DataKey::new(&*key)
    }
}

impl RotationOperations for WrappingKey {
    fn sign_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
    ) -> Result<RotationTag, WrappingFailure> {
        hmac::sign(&self.control_key(context)?, bytes)
            .as_ref()
            .try_into()
            .map_err(|_| WrappingFailure::Integrity)
    }

    fn verify_rotation(
        &self,
        context: &RotationContext<'_>,
        bytes: &[u8],
        tag: &RotationTag,
    ) -> Result<(), WrappingFailure> {
        hmac::verify(&self.control_key(context)?, bytes, tag)
            .map_err(|_| WrappingFailure::Integrity)
    }
}

impl WrappingOperations for WrappingKey {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        data_key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        if context.version() != self.version {
            return Err(WrappingFailure::Unavailable);
        }
        let aad = context.associated_data();
        let mut wrapped = Zeroizing::new(Vec::with_capacity(32 + TAG));
        wrapped.extend_from_slice(data_key);
        self.derive(aad)
            .and_then(|key| key.seal([0; 12], aad, &mut wrapped))
            .map_err(|_| WrappingFailure::Integrity)?;
        wrapped
            .as_slice()
            .try_into()
            .map_err(|_| WrappingFailure::Integrity)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        if context.version() != self.version {
            return Err(WrappingFailure::Unavailable);
        }
        let aad = context.associated_data();
        let mut clear = Zeroizing::new(*wrapped);
        self.derive(aad)
            .and_then(|key| key.open([0; 12], aad, &mut *clear))
            .map_err(|_| WrappingFailure::Integrity)?;
        data_key.copy_from_slice(&clear[..32]);
        Ok(())
    }
}

pub(super) fn new_epoch(
    provider: &dyn WrappingOperations,
    scope: &Scope,
    version: u64,
    already_present: impl FnOnce(KeyRef) -> bool,
) -> Result<(Epoch, WrappedDataKey), Error> {
    if version == 0 {
        return Err(Error::KeyUnavailable);
    }
    let rng = ring::rand::SystemRandom::new();
    let mut id = [0; 32];
    let mut secret = Zeroizing::new([0; 32]);
    rng.fill(&mut id).map_err(|_| Error::Entropy)?;
    rng.fill(&mut *secret).map_err(|_| Error::Entropy)?;
    let reference = KeyRef { version, id };
    if already_present(reference) {
        return Err(Error::Entropy);
    }
    let context = WrappingContext::new(scope, reference);
    let wrapped = provider.wrap(&context, &secret)?;
    Ok((
        Epoch {
            reference,
            key: DataKey::new(&*secret)?,
            invocations: 0,
            bytes: 0,
        },
        wrapped,
    ))
}

pub(super) fn unwrap_key(
    provider: &dyn WrappingOperations,
    scope: &Scope,
    version: u64,
    reference: KeyRef,
    wrapped: &[u8],
) -> Result<DataKey, Error> {
    if reference.version != version {
        return Err(Error::KeyUnavailable);
    }
    let wrapped = wrapped.try_into().map_err(|_| Error::Corrupt)?;
    let context = WrappingContext::new(scope, reference);
    let mut secret = Zeroizing::new([0; 32]);
    provider.unwrap(&context, wrapped, &mut secret)?;
    DataKey::new(&*secret)
}

pub(super) fn frame_reference(frame: &[u8]) -> Result<KeyRef, Error> {
    KeyRef::decode(frame.get(1..41).ok_or(Error::Corrupt)?)
}

pub(super) struct Epoch {
    pub reference: KeyRef,
    pub key: DataKey,
    invocations: u64,
    bytes: u64,
}

impl Epoch {
    pub fn seal(
        &mut self,
        scope: &Scope,
        address: Record<'_>,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if value.len() > MAX_VALUE {
            return Err(Error::Limit);
        }
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&self.invocations.to_be_bytes());
        let mut header = [0; HEADER];
        header[0] = VERSION;
        header[1..41].copy_from_slice(&self.reference.encode());
        header[41..53].copy_from_slice(&nonce);
        header[53..].copy_from_slice(&(value.len() as u32).to_be_bytes());
        let aad = record_aad(scope, address, key, &header)?;
        let bytes = self.bytes + (aad.len() + value.len() + TAG) as u64;
        if self.invocations == MAX_INVOCATIONS || bytes > MAX_EPOCH_BYTES {
            return Err(Error::EpochExhausted);
        }
        // Reserve before calling AEAD or the backend. Failed batches never
        // roll either bound back. A reopen always starts a fresh data key.
        self.invocations += 1;
        self.bytes = bytes;
        let mut sealed = value.to_vec();
        self.key.seal(nonce, &aad, &mut sealed)?;
        let mut frame = Vec::with_capacity(HEADER + sealed.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&sealed);
        Ok(frame)
    }
}

pub(super) fn open_value<'a>(
    scope: &Scope,
    address: Record<'_>,
    key: &[u8],
    mut frame: Vec<u8>,
    load: impl FnOnce(KeyRef) -> Option<&'a DataKey>,
) -> Result<Vec<u8>, Error> {
    if !(OVERHEAD..=MAX_VALUE + OVERHEAD).contains(&frame.len()) {
        return Err(Error::Corrupt);
    }
    let (header, body) = frame.split_at_mut(HEADER);
    if header[0] != VERSION {
        return Err(Error::EnvelopeVersion);
    }
    let reference = KeyRef::decode(&header[1..41])?;
    let nonce: [u8; 12] = header[41..53].try_into().expect("fixed nonce");
    let encoded_len = u32::from_be_bytes(header[53..].try_into().expect("fixed length"));
    let counter = u64::from_be_bytes(nonce[4..].try_into().expect("fixed counter"));
    if nonce[..4] != [0; 4]
        || counter >= MAX_INVOCATIONS
        || encoded_len as usize != body.len() - TAG
    {
        return Err(Error::Corrupt);
    }
    let aad = record_aad(scope, address, key, header)?;
    let secret = load(reference).ok_or(Error::Corrupt)?;
    let size = secret.open(nonce, &aad, body)?;
    frame.copy_within(HEADER..HEADER + size, 0);
    frame.truncate(size);
    Ok(frame)
}

fn record_aad(
    scope: &Scope,
    record: Record<'_>,
    key: &[u8],
    header: &[u8],
) -> Result<Vec<u8>, Error> {
    if key.is_empty() || key.len() > MAX_KEY {
        return Err(Error::Limit);
    }
    let mut aad = base_aad(RECORD_AAD, scope);
    let (family, entity) = match record {
        Record::Clock => (0, None),
        Record::Owner => (1, None),
        Record::Entity(entity) => (2, Some(entity)),
        Record::Journal => (3, None),
        Record::Checkpoint => (4, None),
        Record::Consensus => (5, None),
    };
    aad.push(family);
    field(&mut aad, key);
    if let Some(Entity {
        target,
        owner,
        kind,
        generation,
    }) = entity
    {
        if target.is_empty()
            || owner.is_empty()
            || target.len() > MAX_KEY
            || owner.len() > MAX_KEY
            || generation == 0
        {
            return Err(Error::Address);
        }
        field(&mut aad, target.as_bytes());
        field(&mut aad, owner.as_bytes());
        aad.push(kind as u8);
        aad.extend_from_slice(&generation.to_be_bytes());
    }
    aad.extend_from_slice(header);
    Ok(aad)
}

pub(super) fn wrap_aad(scope: &Scope, reference: KeyRef) -> Vec<u8> {
    let mut aad = base_aad(WRAP_AAD, scope);
    aad.extend_from_slice(&reference.encode());
    aad
}

pub(super) fn rotation_control_info(scope: &Scope, version: u64) -> Vec<u8> {
    let mut info = base_aad(ROTATION_CONTROL, scope);
    info.extend_from_slice(&version.to_be_bytes());
    info
}

fn base_aad(domain: &[u8], scope: &Scope) -> Vec<u8> {
    let mut aad = domain.to_vec();
    aad.extend_from_slice(&scope.profile.to_be_bytes());
    field(&mut aad, scope.namespace.as_bytes());
    aad.extend_from_slice(&scope.store_id);
    aad
}

fn field(aad: &mut Vec<u8>, bytes: &[u8]) {
    aad.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    aad.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aes_256_gcm_known_answer_and_canonical_bytes() {
        let key = DataKey::new(&[0; 32]).unwrap();
        let mut standard = vec![0; 16];
        key.seal([0; 12], b"", &mut standard).unwrap();
        assert_eq!(
            standard,
            [
                0xce, 0xa7, 0x40, 0x3d, 0x4d, 0x60, 0x6b, 0x6e, 0x07, 0x4e, 0xc5, 0xd3, 0xba, 0xf3,
                0x9d, 0x18, 0xd0, 0xd1, 0xc8, 0xa7, 0x99, 0x99, 0x6b, 0xf0, 0x26, 0x5b, 0x98, 0xb5,
                0xd4, 0x8a, 0xb9, 0x19,
            ]
        );

        let scope = Scope::new("n".into(), [7; 32]).unwrap();
        let mut epoch = Epoch {
            reference: KeyRef {
                version: 3,
                id: [5; 32],
            },
            key: DataKey::new(&[1; 32]).unwrap(),
            invocations: 2,
            bytes: 0,
        };
        let frame = epoch.seal(&scope, Record::Clock, b"k", b"v").unwrap();
        let mut header = vec![1, 0, 0, 0, 0, 0, 0, 0, 3];
        header.extend_from_slice(&[5; 32]);
        header.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
        header.extend_from_slice(&[0, 0, 0, 1]);
        assert_eq!(&frame[..HEADER], header);
        let mut aad = b"switchyard/fixture/record/v1\0SYE\x01\0\0\0\x01n".to_vec();
        aad.extend_from_slice(&[7; 32]);
        aad.extend_from_slice(b"\0\0\0\0\x01k");
        aad.extend_from_slice(&header);
        assert_eq!(
            record_aad(&scope, Record::Clock, b"k", &header).unwrap(),
            aad
        );
        let mut independently_framed = frame[HEADER..].to_vec();
        let plain_len = epoch
            .key
            .open(
                [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2],
                &aad,
                &mut independently_framed,
            )
            .unwrap();
        assert_eq!(&independently_framed[..plain_len], b"v");
    }

    #[test]
    fn budget_refusal_does_not_wrap_nonce_or_continue_sealing() {
        let scope = Scope::new("fixture".into(), [1; 32]).unwrap();
        let mut epoch = Epoch {
            reference: KeyRef {
                version: 1,
                id: [2; 32],
            },
            key: DataKey::new(&[3; 32]).unwrap(),
            invocations: MAX_INVOCATIONS - 1,
            bytes: 0,
        };
        epoch.seal(&scope, Record::Clock, b"k", b"").unwrap();
        assert!(matches!(
            epoch.seal(&scope, Record::Clock, b"k", b""),
            Err(Error::EpochExhausted)
        ));
        epoch.invocations = 0;
        epoch.bytes = MAX_EPOCH_BYTES;
        assert!(matches!(
            epoch.seal(&scope, Record::Clock, b"k", b""),
            Err(Error::EpochExhausted)
        ));
    }
}
