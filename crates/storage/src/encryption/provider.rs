use thiserror::Error;

use super::{
    Scope,
    codec::{KeyRef, wrap_aad},
};

/// The existing inventory stores a 32-byte data key encrypted with a
/// 16-byte tag; the fixture does not accept arbitrary provider blob formats.
pub type WrappedDataKey = [u8; 48];

/// Exact, independently supplied scope and data-key reference for a fixture
/// operation. The canonical associated data is shared with the local wrapper.
pub struct WrappingContext<'a> {
    scope: &'a Scope,
    reference: KeyRef,
    aad: Vec<u8>,
}

impl<'a> WrappingContext<'a> {
    pub(super) fn new(scope: &'a Scope, reference: KeyRef) -> Self {
        Self {
            scope,
            reference,
            aad: wrap_aad(scope, reference),
        }
    }

    pub fn namespace(&self) -> &str {
        &self.scope.namespace
    }

    pub fn store_id(&self) -> &[u8; 32] {
        &self.scope.store_id
    }

    pub fn profile(&self) -> u32 {
        self.scope.profile
    }

    pub fn version(&self) -> u64 {
        self.reference.version
    }

    pub fn data_key_id(&self) -> &[u8; 32] {
        &self.reference.id
    }

    pub fn associated_data(&self) -> &[u8] {
        &self.aad
    }
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum WrappingFailure {
    #[error("exact wrapping version is unavailable")]
    Unavailable,
    #[error("wrapped data key integrity check failed")]
    Integrity,
}

/// Trusted, synchronous fixture operations. Select only the exact namespace
/// and version in the context and authenticate its full associated data.
/// Implementations must implement the existing inventory codec, keep custody
/// of their wrapping keys, and neither retain nor log plaintext data keys.
/// `unwrap` must fill the output only on successful authentication.
pub trait WrappingOperations {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        data_key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure>;

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        data_key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure>;
}
