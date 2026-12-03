use domain::{
    CommandKind, CommandOutcome, EntityBinding, EntityBindingKind, QueueConfigUpdate,
    QueueTimeToLiveUpdate, SubscriptionConfigUpdate, TopicConfigUpdate,
};

pub const LIFECYCLE_EPOCH_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntityGeneration {
    pub generation: u64,
    pub listener_epoch: [u8; LIFECYCLE_EPOCH_BYTES],
}

use super::{
    EntityAddress, EntityBackend, EntityKind, EntityService, EntityTarget, ServiceError,
    UnsupportedFeature, validate_address,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EntityLifecycleRequest {
    pub namespace: String,
    pub address: EntityAddress,
    pub kind: EntityKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntityRetirementOutcome {
    Hidden,
    StaleGeneration,
    WaitingForSubscription,
    Unknown,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EntityUpdateOptions {
    pub default_time_to_live_millis: Option<QueueTimeToLiveUpdate>,
    pub lock_duration_millis: Option<u64>,
    pub max_delivery_count: Option<u32>,
    pub max_message_bytes: Option<usize>,
    pub requires_session: Option<bool>,
    pub requires_duplicate_detection: Option<bool>,
    pub duplicate_detection_history_millis: Option<u64>,
    pub max_size_bytes: Option<u64>,
    pub used_logical_bytes: Option<u64>,
    pub placement_group_id: Option<String>,
}

impl<B: EntityBackend> EntityService<B> {
    /// The native listener supplies a fresh epoch and shares it across its connections.
    pub fn with_lifecycle_epoch(mut self, epoch: [u8; LIFECYCLE_EPOCH_BYTES]) -> Self {
        self.lifecycle_epoch = Some(epoch);
        self
    }

    pub(crate) fn supports_lifecycle(&self) -> bool {
        self.lifecycle_epoch.is_some() && self.backend.supports_lifecycle()
    }

    pub async fn update(
        &self,
        request: EntityLifecycleRequest,
        options: EntityUpdateOptions,
    ) -> Result<(), ServiceError<B::Error>> {
        self.check_namespace(request.namespace)?;
        let target = lifecycle_address(request.address, request.kind)?;
        let (entity, command, expected) = match target {
            EntityTarget::Entity(path) if request.kind == EntityKind::Queue => (
                path,
                CommandKind::UpdateQueue {
                    update: options.queue()?,
                },
                CommandOutcome::QueueUpdated,
            ),
            EntityTarget::Entity(path) => (
                path,
                CommandKind::UpdateTopic {
                    update: options.topic()?,
                },
                CommandOutcome::TopicUpdated,
            ),
            EntityTarget::Subscription { topic, name, .. } => (
                topic,
                CommandKind::UpdateSubscription {
                    name,
                    update: options.subscription()?,
                },
                CommandOutcome::SubscriptionUpdated,
            ),
        };
        #[cfg(feature = "workload-tls")]
        self.admit()?;
        let actual = self
            .backend
            .update(self.namespace.clone(), entity, command)
            .await?;
        if actual != expected {
            return Err(ServiceError::UnexpectedOutcome {
                expected: Box::new(expected),
                actual: Box::new(actual),
            });
        }
        Ok(())
    }

    /// Resolves once and hands the retained binding to the owner for the hide.
    pub async fn delete(
        &self,
        request: EntityLifecycleRequest,
        expected: EntityGeneration,
    ) -> Result<EntityRetirementOutcome, ServiceError<B::Error>> {
        let (binding, current) = self.lifecycle_binding(request).await?;
        if current != expected {
            return Ok(EntityRetirementOutcome::StaleGeneration);
        }
        #[cfg(feature = "workload-tls")]
        self.admit()?;
        self.backend.retire(binding).await
    }

    pub async fn generation(
        &self,
        request: EntityLifecycleRequest,
    ) -> Result<EntityGeneration, ServiceError<B::Error>> {
        Ok(self.lifecycle_binding(request).await?.1)
    }

    async fn lifecycle_binding(
        &self,
        request: EntityLifecycleRequest,
    ) -> Result<(EntityBinding, EntityGeneration), ServiceError<B::Error>> {
        self.check_namespace(request.namespace)?;
        let listener_epoch = self.lifecycle_epoch.ok_or(ServiceError::Unsupported(
            UnsupportedFeature::DefinitionProfile,
        ))?;
        let target = lifecycle_address(request.address, request.kind)?;
        let expected = match request.kind {
            EntityKind::Queue => EntityBindingKind::Queue,
            EntityKind::Topic => EntityBindingKind::Topic,
            EntityKind::Subscription => EntityBindingKind::Subscription,
        };
        #[cfg(feature = "workload-tls")]
        self.admit()?;
        let binding = self
            .backend
            .bind_retirement(self.namespace.clone(), target.path().clone())
            .await?;
        if binding.kind() != expected
            || binding.namespace() != &self.namespace
            || binding.owner() != target.path()
            || binding.target() != target.path()
        {
            return Err(ServiceError::NotFound { target });
        }
        let generation = EntityGeneration {
            generation: binding.generation(),
            listener_epoch,
        };
        Ok((binding, generation))
    }
}

fn lifecycle_address<E>(
    address: EntityAddress,
    kind: EntityKind,
) -> Result<EntityTarget, ServiceError<E>> {
    let target = validate_address(address)?;
    if matches!(target, EntityTarget::Subscription { .. }) != (kind == EntityKind::Subscription) {
        return Err(ServiceError::AddressKindMismatch);
    }
    Ok(target)
}

impl EntityUpdateOptions {
    fn queue<E>(self) -> Result<QueueConfigUpdate, ServiceError<E>> {
        self.check_shared()?;
        Ok(QueueConfigUpdate {
            default_time_to_live_millis: self.default_time_to_live_millis,
            lock_duration_millis: self.lock_duration_millis,
            max_delivery_count: self.max_delivery_count,
            max_message_bytes: self.max_message_bytes,
            requires_session: self.requires_session,
            requires_duplicate_detection: self.requires_duplicate_detection,
            duplicate_detection_history_millis: self.duplicate_detection_history_millis,
            ..Default::default()
        })
    }

    fn topic<E>(self) -> Result<TopicConfigUpdate, ServiceError<E>> {
        self.check_non_queue()?;
        reject(self.lock_duration_millis, UnsupportedFeature::LockDuration)?;
        reject(
            self.max_delivery_count,
            UnsupportedFeature::MaxDeliveryCount,
        )?;
        Ok(TopicConfigUpdate {
            default_time_to_live_millis: self.default_time_to_live_millis,
            max_message_bytes: self.max_message_bytes,
        })
    }

    fn subscription<E>(self) -> Result<SubscriptionConfigUpdate, ServiceError<E>> {
        self.check_non_queue()?;
        reject(self.max_message_bytes, UnsupportedFeature::MessageSize)?;
        Ok(SubscriptionConfigUpdate {
            default_time_to_live_millis: self.default_time_to_live_millis,
            lock_duration_millis: self.lock_duration_millis,
            max_delivery_count: self.max_delivery_count,
            ..Default::default()
        })
    }

    fn check_shared<E>(&self) -> Result<(), ServiceError<E>> {
        reject(
            self.placement_group_id.as_ref(),
            UnsupportedFeature::Placement,
        )?;
        reject(self.max_size_bytes, UnsupportedFeature::Capacity)?;
        reject(self.used_logical_bytes, UnsupportedFeature::Usage)
    }

    fn check_non_queue<E>(&self) -> Result<(), ServiceError<E>> {
        self.check_shared()?;
        reject(self.requires_session, UnsupportedFeature::Sessions)?;
        reject(
            self.requires_duplicate_detection,
            UnsupportedFeature::DuplicateDetection,
        )?;
        reject(
            self.duplicate_detection_history_millis,
            UnsupportedFeature::DuplicateHistory,
        )
    }
}

fn reject<E, T>(value: Option<T>, feature: UnsupportedFeature) -> Result<(), ServiceError<E>> {
    if value.is_some() {
        return Err(ServiceError::Unsupported(feature));
    }
    Ok(())
}
