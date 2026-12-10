//! Real owner adapter for the transport-free administration service.

mod queue_delete;
mod rules;
mod subscription_delete;
mod topic_delete;

use admin_api::{
    EntityBackend, EntityRetirementOutcome, EntityService, EntityTarget, ServiceError,
    UnsupportedFeature,
    atom::queue::{QueueBackend, QueueWrite},
    atom::subscription::{SubscriptionBackend, SubscriptionWrite},
    atom::topic::{TopicBackend, TopicWrite},
};
use cluster::consensus::driver::primary::PrimaryError;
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
            .map_err(lifecycle_error)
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
        self.native_update(namespace, path, command).await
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
        map_retire_result(self.admin_retire(binding.kind(), binding).await)
    }
}

fn map_retire_result(
    result: Result<RetirementStart, RetirementError>,
) -> Result<EntityRetirementOutcome, AdminError> {
    match result {
        Ok(RetirementStart::Hidden(_)) => Ok(EntityRetirementOutcome::Hidden),
        Ok(RetirementStart::WaitingForSubscription { .. }) => {
            Ok(EntityRetirementOutcome::WaitingForSubscription)
        }
        Err(
            RetirementError::BrokerStopped
            | RetirementError::Propose(ProposeError::Primary(PrimaryError::Unknown)),
        ) => Ok(EntityRetirementOutcome::Unknown),
        Err(RetirementError::Propose(ProposeError::Broker(BrokerError::StaleEntityBinding))) => {
            Ok(EntityRetirementOutcome::StaleGeneration)
        }
        Err(RetirementError::Propose(error)) => Err(lifecycle_error(error.into())),
        Err(RetirementError::KindMismatch | RetirementError::NotOwner) => {
            Err(ServiceError::InvalidEntityPath)
        }
        Err(RetirementError::Unsupported | RetirementError::ForeignNamespace) => Err(
            ServiceError::Unsupported(UnsupportedFeature::DefinitionProfile),
        ),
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

pub(crate) fn lifecycle_error(error: SubmitError) -> AdminError {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retire_mapping_separates_unknown_stale_and_pre_admission_unavailable() {
        assert_eq!(
            map_retire_result(Err(RetirementError::Propose(PrimaryError::Unknown.into()))),
            Ok(EntityRetirementOutcome::Unknown)
        );
        assert_eq!(
            map_retire_result(Err(RetirementError::BrokerStopped)),
            Ok(EntityRetirementOutcome::Unknown)
        );
        assert_eq!(
            map_retire_result(Err(RetirementError::Propose(
                BrokerError::StaleEntityBinding.into()
            ))),
            Ok(EntityRetirementOutcome::StaleGeneration)
        );
        assert_eq!(
            map_retire_result(Err(RetirementError::Propose(
                PrimaryError::Unavailable.into()
            ))),
            Err(ServiceError::Backend(SubmitError::Propose(
                ProposeError::Primary(PrimaryError::Unavailable)
            )))
        );
        assert_eq!(
            lifecycle_error(SubmitError::Propose(
                BrokerError::CapacityStateUnsupported.into()
            )),
            ServiceError::Unsupported(UnsupportedFeature::Capacity)
        );
    }
}
