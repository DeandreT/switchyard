use admin_api::atom::{https::Refusal, queue_delete::QueueDeleteBackend};
use domain::{BrokerError, EntityBinding, EntityBindingKind, EntityPath, NamespaceName};

use crate::{BrokerHandle, ProposeError, RetirementError, RetirementStart, SubmitError};

impl QueueDeleteBackend for BrokerHandle {
    async fn bind_queue_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, Refusal> {
        self.require_admin_retirement_scope(&namespace)
            .map_err(refusal)?;
        self.bind_entity(namespace, path).await.map_err(|error| {
            refusal(match error {
                SubmitError::BrokerStopped => RetirementError::BrokerStopped,
                SubmitError::Propose(error) => RetirementError::Propose(error),
            })
        })
    }

    async fn hide_queue(&self, binding: EntityBinding) -> Result<(), Refusal> {
        match self
            .admin_retire(EntityBindingKind::Queue, binding)
            .await
            .map_err(refusal)?
        {
            RetirementStart::Hidden(_) => Ok(()),
            RetirementStart::WaitingForSubscription { .. } => Err(Refusal::Internal),
        }
    }
}

pub(super) fn refusal(error: RetirementError) -> Refusal {
    match error {
        RetirementError::Unsupported
        | RetirementError::Propose(ProposeError::Broker(BrokerError::CapacityStateUnsupported)) => {
            Refusal::Unsupported
        }
        RetirementError::ForeignNamespace => Refusal::Forbidden,
        RetirementError::KindMismatch
        | RetirementError::Propose(ProposeError::Broker(
            BrokerError::EntityNotFound | BrokerError::StaleEntityBinding,
        )) => Refusal::NotFound,
        RetirementError::NotOwner => Refusal::Invalid,
        RetirementError::BrokerStopped => Refusal::Retiring,
        _ => Refusal::Internal,
    }
}
