use admin_api::atom::{https::Refusal, subscription_delete::SubscriptionDeleteBackend};
use domain::{EntityBinding, EntityBindingKind, EntityPath, NamespaceName};

use crate::BrokerHandle;

impl SubscriptionDeleteBackend for BrokerHandle {
    async fn bind_subscription_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> Result<EntityBinding, Refusal> {
        self.bind_atom_retirement(namespace, path).await
    }

    async fn hide_subscription(&self, binding: EntityBinding) -> Result<(), Refusal> {
        self.hide_atom_entity(EntityBindingKind::Subscription, binding)
            .await
    }
}
