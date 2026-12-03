use admin_api::atom::{
    https::Refusal,
    rules::{RuleMutation, RuleQuery, RuleReadBackend, RuleWriteBackend},
};
use domain::{EntityPath, NamespaceName, RuleDefinition, SubscriptionName};

use crate::BrokerHandle;

impl RuleReadBackend for BrokerHandle {
    async fn read_rules(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        query: RuleQuery,
    ) -> Result<Vec<RuleDefinition>, Refusal> {
        self.atom_rule_read(namespace, topic, subscription, query)
            .await
    }
}

impl RuleWriteBackend for BrokerHandle {
    async fn mutate_rule(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        mutation: RuleMutation,
    ) -> Result<Vec<u8>, Refusal> {
        self.atom_rule_write(namespace, topic, subscription, mutation)
            .await
    }
}
