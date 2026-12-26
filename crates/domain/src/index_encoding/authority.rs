//! Row bytes can select a location within independently supplied authority.
//! They never supply the owner, namespace or generation used to open it.

use storage::{
    Mutation,
    encryption::{Entity, EntityKind, Error, FixtureStore, Record},
};

use super::{
    codec::{CHECK, Family},
    store::{F0, F1, F2},
};
use crate::{
    EntityBindingKind as Kind, EntityPath, NamespaceName, SubscriptionName,
    identifier::SUBSCRIPTION_PATH_SEGMENT, keys, machine::decode_catalog_owner,
};

#[derive(Clone, Copy)]
pub(super) struct ExpectedOwner<'a> {
    namespace: &'a NamespaceName,
    owner: &'a EntityPath,
    shadow: Option<&'a EntityPath>,
    kind: Kind,
    generation: u64,
    composed: bool,
}

pub(super) struct Catalog<'a> {
    expected: ExpectedOwner<'a>,
    live: bool,
}

impl Catalog<'_> {
    pub(super) fn check(&self, logical: &[u8]) -> Result<(), Error> {
        match self.expected.resolve(logical, Form::Logical)? {
            Record::Entity(_) if !self.live => Err(Error::Corrupt),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
enum Form {
    Logical,
    Physical,
}

impl<'a> ExpectedOwner<'a> {
    pub(super) fn fixture(
        namespace: &'a NamespaceName,
        owner: &'a EntityPath,
        shadow: &'a EntityPath,
        composed: bool,
    ) -> Self {
        Self {
            namespace,
            owner,
            shadow: Some(shadow),
            kind: Kind::Queue,
            generation: 1,
            composed,
        }
    }

    // Initial envelope recovery has only a physical key. The fixed fixture
    // supplies this authority before the authenticated catalog is available.
    pub(super) fn physical(self, key: &[u8]) -> Result<Record<'a>, Error> {
        self.resolve(key, Form::Physical)
    }

    pub(super) fn catalog(
        self,
        store: &FixtureStore,
        mutations: &[Mutation],
    ) -> Result<Catalog<'a>, Error> {
        // Runtime rows sort before metadata. Point-read the bootstrap location
        // once under the same exclusive store guard as the batch or inspection.
        let head = keys::entity_metadata(self.namespace, self.owner);
        let retained = store.read(self.physical(&head)?, &head)?;
        let mut raw = retained.as_deref();
        for mutation in mutations {
            match mutation {
                Mutation::Put { key, value } if *key == head => {
                    // Only creation may introduce a head. Never mask an old
                    // head, even if a later mutation would restore its bytes.
                    if raw.is_some() {
                        return Err(Error::Corrupt);
                    }
                    raw = Some(value);
                }
                Mutation::Delete { key } if *key == head => return Err(Error::Corrupt),
                _ => {}
            }
        }
        if let Some(raw) = raw
            && decode_catalog_owner(raw, self.kind).map_err(|_| Error::Corrupt)? != self.generation
        {
            return Err(Error::Corrupt);
        }
        Ok(Catalog {
            expected: self,
            live: raw.is_some(),
        })
    }

    fn resolve(self, key: &[u8], form: Form) -> Result<Record<'a>, Error> {
        if key == keys::clock() {
            return Ok(Record::Clock);
        }
        if key == CHECK {
            return Ok(Record::Owner);
        }
        if matches!(key.strip_prefix(F1), Some([0 | 1])) {
            return Ok(Record::Checkpoint);
        }
        if self.composed {
            for (prefix, record) in [(F0, Record::Journal), (F2, Record::Consensus)] {
                if let Some(suffix) = key.strip_prefix(prefix) {
                    return match suffix {
                        [0 | 1] => Ok(record),
                        [2, index @ ..] if index.len() == 8 => Ok(record),
                        _ => Err(Error::Address),
                    };
                }
            }
        }
        let (namespace, target) = keys::entity_scope_parts(key).ok_or(Error::Address)?;
        if namespace != self.namespace.as_str() || self.generation == 0 {
            return Err(Error::Address);
        }
        let kind = match self.kind {
            Kind::Queue if primary(self.owner) => EntityKind::Queue,
            Kind::Topic if primary(self.owner) => EntityKind::Topic,
            Kind::Subscription if subscription(self.owner) => EntityKind::Subscription,
            _ => return Err(Error::Address),
        };
        if key.first() == Some(&0x11) && key == keys::entity_metadata(self.namespace, self.owner) {
            return Ok(Record::Owner);
        }
        let target = if target == self.owner.as_str() {
            self.owner
        } else {
            self.shadow
                .filter(|path| {
                    self.kind != Kind::Topic
                        && Family::from_key(key).is_none()
                        && path.as_str() == target
                        && target.strip_suffix(crate::DEAD_LETTER_QUEUE_SUFFIX)
                            == Some(self.owner.as_str())
                })
                .ok_or(Error::Address)?
        };
        let suffix = &key[3 + namespace.len() + target.as_str().len()..];
        check_shape(key, suffix, self.kind, form)?;
        Ok(Record::Entity(Entity {
            target: target.as_str(),
            owner: self.owner.as_str(),
            kind,
            generation: self.generation,
        }))
    }
}

fn primary(path: &EntityPath) -> bool {
    !path.is_subscription() && !path.is_dead_letter_queue() && !path.is_management()
}

fn subscription(path: &EntityPath) -> bool {
    let Some((topic, name)) = path.as_str().split_once(SUBSCRIPTION_PATH_SEGMENT) else {
        return false;
    };
    EntityPath::new(topic).is_ok_and(|topic| primary(&topic)) && SubscriptionName::new(name).is_ok()
}

fn check_shape(key: &[u8], suffix: &[u8], kind: Kind, form: Form) -> Result<(), Error> {
    let valid = match (key[0], kind) {
        (14, Kind::Topic) => keys::catalog_entity_parts(key).is_some(),
        (15, Kind::Topic) => keys::catalog_subscription_parts(key).is_some(),
        (16, Kind::Subscription) => keys::catalog_rule_parts(key).is_some(),
        (1 | 4..=10, Kind::Topic) | (12 | 13, Kind::Subscription) => false,
        (1 | 2, _) => keys::catalog_entity_parts(key).is_some(),
        (3..=13, _) => runtime_shape(key, suffix, form),
        _ => false,
    };
    valid.then_some(()).ok_or(Error::Address)
}

fn runtime_shape(key: &[u8], suffix: &[u8], form: Form) -> bool {
    if let (Form::Physical, Some(family)) = (form, Family::from_key(key)) {
        // A protected index replaces the ID with a full SHA-256 tag. The
        // authenticated ID and token are checked together by Family::unpack.
        return match family {
            Family::Session => matches!(suffix.get(32..), Some([0])),
            Family::Ready => matches!(suffix.get(32..), Some([0, seq @ ..]) if seq.len() == 8),
            Family::Lock | Family::Expiry => suffix.len() == 40,
            Family::Duplicate => suffix.len() == 32,
        };
    }
    keys::state_parts(key).is_some()
}

#[cfg(test)]
mod tests;
