//! Entity catalog reads used by data operations and the timer worker.

use storage::StateStore;

use crate::{BrokerError, EntityPath, NamespaceName, QueueConfig, codec, keys};

use super::StateMachine;

impl<S: StateStore> StateMachine<S> {
    pub fn queue_config(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> Result<Option<QueueConfig>, BrokerError> {
        let Some(config) = self.raw_queue_config(namespace, entity)? else {
            return Ok(None);
        };
        self.require_queue_owner(namespace, entity)?;
        Ok(Some(
            config
                .validate()
                .map_err(|_| BrokerError::EntityMetadataCorrupt)?,
        ))
    }

    pub(super) fn raw_queue_config(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> Result<Option<QueueConfig>, BrokerError> {
        self.store()
            .get(&keys::queue_config(namespace, entity))?
            .map(|raw| {
                codec::queue::decode_endpoint(entity, &raw).map_err(|error| match error {
                    codec::queue::EndpointProfileError::Codec(error) => error.into(),
                    codec::queue::EndpointProfileError::WrongEndpoint => {
                        BrokerError::TopicTopologyCorrupt
                    }
                })
            })
            .transpose()
    }

    /// Every queue in the store, in key order, across every namespace. The timer
    /// worker walks this to learn what there is to sweep.
    pub fn queues(&self, limit: usize) -> Result<Vec<(NamespaceName, EntityPath)>, BrokerError> {
        self.queues_after(None, limit)
    }

    /// Queues strictly after `after`, in key order across every namespace.
    ///
    /// The timer keeps the last queue from a full page and resumes here on its
    /// next tick. The cursor is an entity identity rather than a storage key so
    /// it remains meaningful if that queue is deleted between pages.
    pub fn queues_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, BrokerError> {
        let prefix = keys::queue_config_prefix();
        let after_key = after.map(|(namespace, entity)| keys::queue_config(namespace, entity));
        // `scan_from` is inclusive. Read one extra entry when resuming so the
        // cursor itself can be discarded without shrinking the requested page.
        let scan_limit = limit.saturating_add(usize::from(after_key.is_some()));
        self.store()
            .scan_from(&prefix, after_key.as_deref().unwrap_or(&prefix), scan_limit)?
            .into_iter()
            .filter(|(key, _)| {
                after_key
                    .as_ref()
                    .is_none_or(|after_key| key.as_slice() > after_key.as_slice())
            })
            .take(limit)
            .map(|(key, _)| {
                let (namespace, entity) =
                    keys::entity_scope_parts(&key).ok_or(BrokerError::MalformedIndexKey)?;
                Ok((
                    NamespaceName::new(namespace)?,
                    EntityPath::from_internal(entity)?,
                ))
            })
            .collect()
    }

    /// Every topic in the store, in key order, across every namespace.
    pub fn topics(&self, limit: usize) -> Result<Vec<(NamespaceName, EntityPath)>, BrokerError> {
        self.topics_after(None, limit)
    }

    /// Topics strictly after `after`, in key order across every namespace.
    ///
    /// Like the queue catalog, this uses entity identities as cursors so a
    /// future entity deletion cannot make a timer cursor ambiguous.
    pub fn topics_after(
        &self,
        after: Option<&(NamespaceName, EntityPath)>,
        limit: usize,
    ) -> Result<Vec<(NamespaceName, EntityPath)>, BrokerError> {
        let prefix = keys::topic_config_prefix();
        let after_key = after.map(|(namespace, entity)| keys::topic_config(namespace, entity));
        let scan_limit = limit.saturating_add(usize::from(after_key.is_some()));
        self.store()
            .scan_from(&prefix, after_key.as_deref().unwrap_or(&prefix), scan_limit)?
            .into_iter()
            .filter(|(key, _)| {
                after_key
                    .as_ref()
                    .is_none_or(|after_key| key.as_slice() > after_key.as_slice())
            })
            .take(limit)
            .map(|(key, _)| {
                let (namespace, entity) =
                    keys::entity_scope_parts(&key).ok_or(BrokerError::MalformedIndexKey)?;
                Ok((
                    NamespaceName::new(namespace)?,
                    EntityPath::from_internal(entity)?,
                ))
            })
            .collect()
    }
}
