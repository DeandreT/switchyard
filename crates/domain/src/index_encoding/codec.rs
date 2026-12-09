use std::num::NonZeroU64;

use ring::hmac;
use storage::{Key, Value, encryption::Error};

use crate::{EntityPath, NamespaceName, SessionId};

pub(super) const CHECK: &[u8] = b"\xf3switchyard/index-epoch\0";
const TOKEN_BYTES: usize = 32;
const MAX_ID_BYTES: usize = crate::MAX_MESSAGE_ID_CHARACTERS * 4;

/// Non-serving fixture index authority. Its version and secret stay fixed for
/// every replica/reopen of one protected index epoch.
pub struct IndexSecret {
    version: NonZeroU64,
    key: hmac::Key,
}

impl IndexSecret {
    pub fn generate(version: u64) -> Result<Self, Error> {
        let version = NonZeroU64::new(version).ok_or(Error::Address)?;
        let key = hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| Error::Entropy)?;
        Ok(Self { version, key })
    }

    /// Accept an independently held 256-bit key for this non-serving fixture.
    /// The caller owns the source bytes and must supply the same key and version
    /// at create and reopen. Neither the store nor this type can export them.
    pub fn from_key_material(version: u64, material: &[u8; 32]) -> Result<Self, Error> {
        let version = NonZeroU64::new(version).ok_or(Error::Address)?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, material);
        Ok(Self { version, key })
    }

    pub(super) fn mac(
        &self,
        purpose: u8,
        namespace: &NamespaceName,
        entity: &EntityPath,
        id: &[u8],
    ) -> hmac::Tag {
        let mut input = hmac::Context::with_key(&self.key);
        input.update(b"switchyard/fixture/index/v1\0");
        input.update(&self.version.get().to_be_bytes());
        input.update(&[purpose]);
        for field in [
            namespace.as_str().as_bytes(),
            entity.as_str().as_bytes(),
            id,
        ] {
            input.update(&(field.len() as u32).to_be_bytes());
            input.update(field);
        }
        input.sign()
    }

    pub(super) fn confirmation(&self, namespace: &NamespaceName, entity: &EntityPath) -> Value {
        let mut value = self.version.get().to_be_bytes().to_vec();
        value.extend_from_slice(self.mac(0, namespace, entity, b"").as_ref());
        value
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Family {
    Session,
    Ready,
    Lock,
    Duplicate,
    Expiry,
}

impl Family {
    pub fn from_key(key: &[u8]) -> Option<Self> {
        match key.first()? {
            8 => Some(Self::Session),
            9 => Some(Self::Ready),
            10 => Some(Self::Lock),
            12 => Some(Self::Duplicate),
            13 => Some(Self::Expiry),
            _ => None,
        }
    }

    pub fn logical_parts(self, suffix: &[u8]) -> Result<Parts<'_>, Error> {
        let (order, id, tail) = match self {
            Self::Duplicate => (&[][..], suffix, &[][..]),
            Self::Expiry | Self::Lock => {
                let (order, id) = suffix.split_at_checked(8).ok_or(Error::Address)?;
                (order, id, &[][..])
            }
            Self::Session | Self::Ready => {
                let position = suffix
                    .iter()
                    .position(|byte| *byte == 0 || (*byte == 1 && self == Self::Ready))
                    .ok_or(Error::Address)?;
                (&[][..], &suffix[..position], &suffix[position..])
            }
        };
        self.check_id(id)?;
        Ok(Parts { order, id, tail })
    }

    fn check_id(self, id: &[u8]) -> Result<(), Error> {
        let text = std::str::from_utf8(id).map_err(|_| Error::Address)?;
        if id.is_empty() || id.len() > MAX_ID_BYTES {
            return Err(Error::Address);
        }
        if matches!(self, Self::Session | Self::Ready | Self::Lock) {
            SessionId::new(text).map_err(|_| Error::Address)?;
        }
        Ok(())
    }

    pub fn physical(self, scope: &IndexScope<'_>, prefix: &[u8], parts: Parts<'_>) -> Key {
        let purpose = match self {
            Self::Duplicate | Self::Expiry => 1,
            _ => 2,
        };
        let mut key = prefix.to_vec();
        key.extend_from_slice(parts.order);
        key.extend_from_slice(
            scope
                .secret
                .mac(purpose, scope.namespace, scope.entity, parts.id)
                .as_ref(),
        );
        key.extend_from_slice(parts.tail);
        key
    }

    pub fn unpack<'a>(
        self,
        scope: &IndexScope<'_>,
        prefix: &[u8],
        physical: &[u8],
        clear: &'a [u8],
    ) -> Result<(Key, &'a [u8]), Error> {
        let size = u16::from_be_bytes(
            clear
                .get(..2)
                .ok_or(Error::Corrupt)?
                .try_into()
                .map_err(|_| Error::Corrupt)?,
        ) as usize;
        let (id, value) = clear[2..].split_at_checked(size).ok_or(Error::Corrupt)?;
        self.check_id(id).map_err(|_| Error::Corrupt)?;
        let suffix = physical.strip_prefix(prefix).ok_or(Error::Corrupt)?;
        let order_size = if matches!(self, Self::Expiry | Self::Lock) {
            8
        } else {
            0
        };
        let (order, token_and_tail) = suffix.split_at_checked(order_size).ok_or(Error::Corrupt)?;
        let tail = token_and_tail.get(TOKEN_BYTES..).ok_or(Error::Corrupt)?;
        let valid_tail = match self {
            Self::Session => tail == [0],
            Self::Ready => matches!(tail, [0, sequence @ ..] if sequence.len() == 8),
            _ => tail.is_empty(),
        };
        if !valid_tail || self.physical(scope, prefix, Parts { order, id, tail }) != physical {
            return Err(Error::Corrupt);
        }
        let mut logical = prefix.to_vec();
        logical.extend_from_slice(order);
        logical.extend_from_slice(id);
        logical.extend_from_slice(tail);
        Ok((logical, value))
    }
}

pub(super) struct IndexScope<'a> {
    pub namespace: &'a NamespaceName,
    pub entity: &'a EntityPath,
    pub secret: &'a IndexSecret,
}

pub(super) struct Parts<'a> {
    pub order: &'a [u8],
    pub id: &'a [u8],
    pub tail: &'a [u8],
}

impl Parts<'_> {
    pub fn seal_input(&self, value: &[u8]) -> Value {
        let mut clear = (self.id.len() as u16).to_be_bytes().to_vec();
        clear.extend_from_slice(self.id);
        clear.extend_from_slice(value);
        clear
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_token_and_order_fields() {
        let namespace = NamespaceName::new("fixture").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        assert!(matches!(
            IndexSecret::from_key_material(0, &[3; 32]),
            Err(Error::Address)
        ));
        let secret = IndexSecret::from_key_material(1, &[3; 32]).unwrap();
        let scope = IndexScope {
            namespace: &namespace,
            entity: &entity,
            secret: &secret,
        };
        let input = b"Case\0ID";
        let expected = [
            0x18, 0x93, 0xed, 0xc1, 0xe0, 0xbc, 0x50, 0xb9, 0xd7, 0xd3, 0xa3, 0xce, 0xc1, 0xff,
            0x05, 0x5c, 0x20, 0x57, 0xff, 0xf1, 0x94, 0xc9, 0x96, 0xb0, 0x52, 0x1b, 0x74, 0x76,
            0x4e, 0xba, 0xc3, 0xed,
        ];
        let lookup = Family::Duplicate.physical(
            &scope,
            b"\x0cfixture\0orders\0",
            Parts {
                order: b"",
                id: input,
                tail: b"",
            },
        );
        let expiry_prefix = b"\x0dfixture\0orders\0";
        let time = 10u64.to_be_bytes();
        let expiry = Family::Expiry.physical(
            &scope,
            expiry_prefix,
            Parts {
                order: &time,
                id: input,
                tail: b"",
            },
        );
        assert_eq!(&lookup[16..], &expected);
        assert_eq!(&expiry[expiry_prefix.len()..expiry_prefix.len() + 8], &time);
        assert!(expiry.ends_with(&expected));
        let other = EntityPath::new("other").unwrap();
        assert_ne!(secret.mac(1, &namespace, &other, input).as_ref(), &expected);
        assert_ne!(
            secret.mac(2, &namespace, &entity, input).as_ref(),
            &expected
        );
        assert_ne!(
            secret.mac(1, &namespace, &entity, b"case\0ID").as_ref(),
            &expected
        );
    }
}
