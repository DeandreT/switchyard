//! V20 is an internal escrow transition, never an ingress credential.
use super::{DurableProposalError as Error, HEADER_BYTES, decode_version, encode_version_bounded};
use crate::{
    NamespaceName, Timestamp, TransactionPlacement,
    admission::{LeaseAction, Member},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseProposal {
    placement: TransactionPlacement,
    root: Member,
    issued_at: Timestamp,
    action: LeaseAction,
}

#[derive(Serialize, Deserialize)]
struct Wire {
    namespace: String,
    member: Member,
    root: Member,
    issued_at: Timestamp,
    action: LeaseAction,
}

impl LeaseProposal {
    pub fn new(placement: TransactionPlacement, root: Member, action: LeaseAction) -> Self {
        Self {
            placement,
            root,
            issued_at: Timestamp::UNIX_EPOCH,
            action,
        }
    }
    pub fn stamp(mut self, now: Timestamp) -> Self {
        self.issued_at = now;
        self
    }
    pub fn placement(&self) -> &TransactionPlacement {
        &self.placement
    }
    pub fn namespace(&self) -> &NamespaceName {
        self.placement.namespace()
    }
    pub fn issued_at(&self) -> Timestamp {
        self.issued_at
    }
    pub fn action(&self) -> &LeaseAction {
        &self.action
    }
    pub fn root(&self) -> Member {
        self.root
    }
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        if let Some((budget, rate)) = self.action.genesis()
            && (!budget.valid()
                || rate.is_some_and(|r| !r.valid(budget.members.len()))
                || budget.members[0] != self.root
                || !budget.members.contains(self.placement.fingerprint()))
        {
            return Err(Error::InvalidAuthority);
        }
        encode_version_bounded(
            &Wire {
                namespace: self.namespace().as_str().to_owned(),
                member: *self.placement.fingerprint(),
                root: self.root,
                action: self.action.clone(),
                issued_at: self.issued_at,
            },
            20,
            4096,
        )
    }
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if !(HEADER_BYTES..=4096).contains(&bytes.len()) {
            return Err(Error::Malformed);
        }
        let wire: Wire = decode_version(bytes, 20)?;
        let namespace = NamespaceName::new(wire.namespace).map_err(|_| Error::InvalidIdentifier)?;
        let proposal = Self::new(
            TransactionPlacement::new(namespace, wire.member),
            wire.root,
            wire.action,
        )
        .stamp(wire.issued_at);
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}
