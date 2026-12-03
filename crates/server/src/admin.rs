//! Real owner adapter for the transport-free administration service.

mod queue_delete;
mod rule_reads;
mod subscription_delete;
mod topic_delete;

use admin_api::{
    EntityBackend, EntityService, EntityTarget, ServiceError, UnsupportedFeature,
    atom::queue::{QueueBackend, QueueWrite},
    atom::subscription::{SubscriptionBackend, SubscriptionWrite},
    atom::topic::{TopicBackend, TopicWrite},
};
use domain::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogKind, AdminCatalogPage, CommandKind,
    CommandOutcome, EntityPath, NamespaceName, QueueConfig, SubscriptionConfig, SubscriptionName,
    TopicConfig,
};

use crate::{BrokerHandle, SubmitError};

pub type AdminService = EntityService<BrokerHandle>;
pub type AdminError = ServiceError<SubmitError>;

impl EntityBackend for BrokerHandle {
    type Error = SubmitError;

    async fn create(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, AdminError> {
        if !self.allows_native_admin_create() {
            return Err(ServiceError::Unsupported(
                UnsupportedFeature::DefinitionProfile,
            ));
        }
        self.submit(namespace, entity, command)
            .await
            .map_err(ServiceError::Backend)
    }

    async fn get(
        &self,
        namespace: NamespaceName,
        target: EntityTarget,
    ) -> Result<Option<AdminCatalogEntry>, AdminError> {
        self.admin_get(namespace, target).await
    }

    async fn list(
        &self,
        namespace: NamespaceName,
        kind: AdminCatalogKind,
        after: Option<AdminCatalogCursor>,
        limit: usize,
    ) -> Result<AdminCatalogPage, AdminError> {
        self.admin_list(namespace, kind, after, limit).await
    }
}

impl QueueBackend for BrokerHandle {
    async fn write_queue(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: QueueWrite,
    ) -> Result<QueueConfig, AdminError> {
        self.atom_queue_write(namespace, path, write).await
    }
}

impl TopicBackend for BrokerHandle {
    async fn write_topic(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: TopicWrite,
    ) -> Result<TopicConfig, AdminError> {
        self.atom_topic_write(namespace, path, write).await
    }
}

impl SubscriptionBackend for BrokerHandle {
    async fn write_subscription(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
    ) -> Result<SubscriptionConfig, AdminError> {
        self.atom_subscription_write(namespace, topic, name, write)
            .await
    }
}
