use admin_api::atom::{
    https::Refusal,
    topic_delete::{TopicDeleteBackend, TopicDeleteOutcome},
};
use domain::{EntityBinding, EntityBindingKind};

use super::queue_delete::refusal;
use crate::{BrokerHandle, RetirementStart};

impl TopicDeleteBackend for BrokerHandle {
    async fn retire_topic(&self, binding: EntityBinding) -> Result<TopicDeleteOutcome, Refusal> {
        self.require_admin_retirement_scope(binding.namespace())
            .map_err(refusal)?;
        match self
            .admin_retire(EntityBindingKind::Topic, binding)
            .await
            .map_err(refusal)?
        {
            RetirementStart::Hidden(_) => Ok(TopicDeleteOutcome::Hidden),
            RetirementStart::WaitingForSubscription { .. } => {
                Ok(TopicDeleteOutcome::WaitingForSubscription)
            }
        }
    }
}
