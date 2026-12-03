//! Standalone indexed retirement. The ordinary proposal codec intentionally
//! refuses this version and does not produce this distinct type.

use serde::{Deserialize, Serialize};

use super::{
    DurableProposalError as Error, HEADER_BYTES, MAGIC, encode_version_bounded,
    v1::validate_binding,
};
use crate::{
    Command, CommandKind, EntityBinding, EntityBindingKind, EntityPath, NamespaceName, Timestamp,
    machine::is_retirement_path,
};

const VERSION: u32 = 12;
const MAX_BYTES: usize = 512;

/// An exact retirement instruction for a standalone indexed owner.
///
/// For a start, the target and owner are the same path and the original
/// generation is retained. A continuation can only advance a matching
/// pending generation. Persistence bytes do not confer authenticated authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexedRetirementProposal {
    command: Command,
    binding: Option<EntityBinding>,
}

// V12 postcard payload. The field order and variant order are format data.
#[derive(Deserialize, Serialize)]
struct Wire<'a> {
    namespace: &'a str,
    owner: &'a str,
    issued_at: u64,
    action: Action,
}

#[derive(Deserialize, Serialize)]
enum Action {
    Begin { kind: OwnerKind, generation: u64 },
    Continue { generation: u64 },
}

#[derive(Deserialize, Serialize)]
enum OwnerKind {
    Queue,
    Topic,
    Subscription,
}

impl IndexedRetirementProposal {
    pub fn begin(binding: EntityBinding, issued_at: Timestamp) -> Result<Self, Error> {
        let command = Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            issued_at,
            CommandKind::BeginEntityRetirement,
        );
        validate_binding(&binding, &command)?;
        if binding.target() != binding.owner() {
            return Err(Error::InvalidAuthority);
        }
        Ok(Self {
            command,
            binding: Some(binding),
        })
    }

    pub fn continuation(
        namespace: NamespaceName,
        owner: EntityPath,
        generation: u64,
        issued_at: Timestamp,
    ) -> Result<Self, Error> {
        if generation == 0 || !is_retirement_path(&owner) {
            return Err(Error::InvalidAuthority);
        }
        Ok(Self {
            command: Command::new(
                namespace,
                owner,
                issued_at,
                CommandKind::ContinueEntityRetirement { generation },
            ),
            binding: None,
        })
    }

    pub(crate) fn command(&self) -> &Command {
        &self.command
    }

    pub(crate) fn binding(&self) -> Option<&EntityBinding> {
        self.binding.as_ref()
    }

    /// Encodes the canonical V12 instruction. Prior proposal formats are not
    /// accepted by this dedicated codec.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let action = match (&self.command.kind, self.binding()) {
            (CommandKind::BeginEntityRetirement, Some(binding)) => Action::Begin {
                kind: match binding.kind() {
                    EntityBindingKind::Queue => OwnerKind::Queue,
                    EntityBindingKind::Topic => OwnerKind::Topic,
                    EntityBindingKind::Subscription => OwnerKind::Subscription,
                },
                generation: binding.generation(),
            },
            (CommandKind::ContinueEntityRetirement { generation }, None) => Action::Continue {
                generation: *generation,
            },
            _ => return Err(Error::InvalidAuthority),
        };
        encode_version_bounded(
            &Wire {
                namespace: self.command.namespace.as_str(),
                owner: self.command.entity.as_str(),
                issued_at: self.command.issued_at.as_millis(),
                action,
            },
            VERSION,
            MAX_BYTES,
        )
    }

    /// Decodes only a canonical V12 instruction, without consulting domain state.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_BYTES {
            return Err(Error::TooLarge);
        }
        if bytes.len() < HEADER_BYTES || bytes.get(..4) != Some(MAGIC) {
            return Err(Error::Malformed);
        }
        let version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        if version != VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let length = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if length != bytes.len() - HEADER_BYTES {
            return Err(Error::Malformed);
        }
        let (wire, unused) = postcard::take_from_bytes::<Wire<'_>>(&bytes[HEADER_BYTES..])
            .map_err(|_| Error::Malformed)?;
        if !unused.is_empty() {
            return Err(Error::Malformed);
        }
        let namespace = NamespaceName::new(wire.namespace).map_err(|_| Error::InvalidIdentifier)?;
        let owner = EntityPath::from_internal(wire.owner).map_err(|_| Error::InvalidIdentifier)?;
        let issued_at = Timestamp::from_millis(wire.issued_at);
        let proposal = match wire.action {
            Action::Begin { kind, generation } => {
                let kind = match kind {
                    OwnerKind::Queue => EntityBindingKind::Queue,
                    OwnerKind::Topic => EntityBindingKind::Topic,
                    OwnerKind::Subscription => EntityBindingKind::Subscription,
                };
                Self::begin(
                    EntityBinding::new(namespace, owner.clone(), owner, kind, generation),
                    issued_at,
                )?
            }
            Action::Continue { generation } => {
                Self::continuation(namespace, owner, generation, issued_at)?
            }
        };
        if proposal.encode()? != bytes {
            return Err(Error::NonCanonical);
        }
        Ok(proposal)
    }
}
