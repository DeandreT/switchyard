use admin_api::atom::{https::Refusal, queue_delete::QueueDeleteBackend};
use domain::{BrokerError, EntityBinding, EntityBindingKind, EntityPath, NamespaceName};

use crate::{BrokerHandle, ProposeError, RetirementError, RetirementStart, SubmitError};

impl QueueDeleteBackend for BrokerHandle {
    async fn bind_queue_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, Refusal> {
        self.bind_atom_retirement(namespace, path).await
    }

    async fn hide_queue(&self, binding: EntityBinding) -> Result<(), Refusal> {
        self.hide_atom_entity(EntityBindingKind::Queue, binding)
            .await
    }
}

impl BrokerHandle {
    pub(super) async fn bind_atom_retirement(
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

    pub(super) async fn hide_atom_entity(
        &self,
        kind: EntityBindingKind,
        binding: EntityBinding,
    ) -> Result<(), Refusal> {
        self.require_admin_retirement_scope(binding.namespace())
            .map_err(refusal)?;
        match self.admin_retire(kind, binding).await.map_err(refusal)? {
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
