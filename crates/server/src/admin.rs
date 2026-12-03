//! Real owner adapter for the transport-free administration service.

mod queue_delete;
mod rule_reads;
mod subscription_delete;
mod topic_delete;

use admin_api::{
    EntityBackend, EntityRetirementOutcome, EntityService, EntityTarget, ServiceError,
    UnsupportedFeature,
    atom::queue::{QueueBackend, QueueWrite},
    atom::subscription::{SubscriptionBackend, SubscriptionWrite},
    atom::topic::{TopicBackend, TopicWrite},
};
use domain::{
    AdminCatalogCursor, AdminCatalogEntry, AdminCatalogKind, AdminCatalogPage, BrokerError,
    CommandKind, CommandOutcome, EntityBinding, EntityPath, NamespaceName, QueueConfig,
    SubscriptionConfig, SubscriptionName, TopicConfig,
};

use crate::{BrokerHandle, ProposeError, RetirementError, RetirementStart, SubmitError};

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

    fn supports_lifecycle(&self) -> bool {
        self.native_lifecycle_namespace().is_some()
    }

    async fn update(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        command: CommandKind,
    ) -> Result<CommandOutcome, AdminError> {
        require_lifecycle_scope(self, &namespace)?;
        let updating_queue = matches!(command, CommandKind::UpdateQueue { .. });
        let result = self.submit(namespace.clone(), path.clone(), command).await;
        if updating_queue
            && matches!(
                result,
                Err(SubmitError::Propose(ProposeError::Broker(
                    BrokerError::EntityMetadataCorrupt
                )))
            )
        {
            // A hidden queue has an owner head but no live profile. Require
            // the catalog's healthy-absence check before returning NotFound.
            let target = EntityTarget::Entity(path);
            if matches!(self.admin_get(namespace, target.clone()).await, Ok(None)) {
                return Err(ServiceError::NotFound { target });
            }
        }
        result.map_err(lifecycle_error)
    }

    async fn bind_retirement(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, AdminError> {
        require_lifecycle_scope(self, &namespace)?;
        self.bind_entity(namespace, path)
            .await
            .map_err(lifecycle_error)
    }

    async fn retire(&self, binding: EntityBinding) -> Result<EntityRetirementOutcome, AdminError> {
        require_lifecycle_scope(self, binding.namespace())?;
        match self.admin_retire(binding.kind(), binding).await {
            Ok(RetirementStart::Hidden(_)) => Ok(EntityRetirementOutcome::Hidden),
            Ok(RetirementStart::WaitingForSubscription { .. }) => {
                Ok(EntityRetirementOutcome::WaitingForSubscription)
            }
            Err(RetirementError::BrokerStopped) => Ok(EntityRetirementOutcome::Unknown),
            Err(RetirementError::Propose(error)) => Err(lifecycle_error(error.into())),
            Err(RetirementError::KindMismatch | RetirementError::NotOwner) => {
                Err(ServiceError::InvalidEntityPath)
            }
            Err(RetirementError::Unsupported | RetirementError::ForeignNamespace) => Err(
                ServiceError::Unsupported(UnsupportedFeature::DefinitionProfile),
            ),
        }
    }
}

fn require_lifecycle_scope(
    handle: &BrokerHandle,
    namespace: &NamespaceName,
) -> Result<(), AdminError> {
    match handle.native_lifecycle_namespace() {
        Some(expected) if expected == namespace => Ok(()),
        Some(expected) => Err(ServiceError::ForeignNamespace {
            expected: expected.clone(),
            actual: namespace.clone(),
        }),
        None => Err(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        )),
    }
}

fn lifecycle_error(error: SubmitError) -> AdminError {
    match error {
        SubmitError::Propose(ProposeError::Broker(BrokerError::CapacityStateUnsupported)) => {
            ServiceError::Unsupported(UnsupportedFeature::Capacity)
        }
        error => ServiceError::Backend(error),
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
