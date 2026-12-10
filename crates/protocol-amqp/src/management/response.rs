use amqp::{ApplicationProperties, Body, Message, MessageId, Properties};
use serde_amqp::{Value, primitives::Symbol};

use crate::BrokerRejection;

use super::{
    ERROR_CONDITION_PROPERTY, STATUS_CODE_PROPERTY, STATUS_DESCRIPTION_PROPERTY,
    TRACKING_ID_PROPERTY,
};

#[derive(Clone, Debug)]
pub(crate) struct ManagementResponse {
    pub(super) correlation_id: MessageId,
    pub(super) status_code: i32,
    pub(super) status_description: String,
    pub(super) error_condition: Option<&'static str>,
    pub(super) tracking_id: Option<String>,
    pub(super) body: Value,
    /// Kept only by the request owner until its reply is handed off.
    pub(super) unpublished_deferred: Option<super::deferred::UnpublishedDeferred>,
}

impl ManagementResponse {
    pub(super) async fn recover_omitted_deferred(
        &mut self,
        broker: &impl crate::Broker,
        management: &super::ConnectionManagement,
    ) {
        if self
            .unpublished_deferred
            .as_ref()
            .is_some_and(|recovery| recovery.recover_before_reply)
            && let Some(unpublished) = self.unpublished_deferred.take()
        {
            unpublished.abandon(broker, management).await;
        }
    }

    pub(super) fn accepted(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        body: Value,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 200,
            status_description: String::from("OK"),
            error_condition: None,
            tracking_id,
            body,
            unpublished_deferred: None,
        }
    }

    pub(super) fn no_content(correlation_id: MessageId, tracking_id: Option<String>) -> Self {
        Self {
            correlation_id,
            status_code: 204,
            status_description: String::from("No Content"),
            error_condition: None,
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn bad_request(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 400,
            status_description: description.into(),
            error_condition: None,
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    /// A request field the broker refuses, such as a property value no peer
    /// could send; reported as Service Bus reports an invalid field.
    pub(super) fn invalid_field(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 400,
            status_description: description.into(),
            error_condition: Some(crate::INVALID_FIELD),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn not_allowed(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 400,
            status_description: description.into(),
            error_condition: Some(crate::NOT_ALLOWED),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn unauthorized(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 401,
            status_description: description.into(),
            error_condition: Some("amqp:unauthorized-access"),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn from_rejection(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        rejection: &BrokerRejection,
    ) -> Self {
        let condition = rejection.condition();
        let status_code = match condition {
            "amqp:unauthorized-access" => 401,
            crate::MESSAGE_LOCK_LOST | crate::SESSION_LOCK_LOST => 410,
            crate::NOT_FOUND => 404,
            crate::ENTITY_ALREADY_EXISTS => 409,
            crate::RESOURCE_LIMIT_EXCEEDED | crate::MESSAGE_SIZE_EXCEEDED => 403,
            crate::INVALID_FIELD | crate::NOT_ALLOWED | crate::PRECONDITION_FAILED => 400,
            crate::RESOURCE_LOCKED => 503,
            _ => 500,
        };
        Self {
            correlation_id,
            status_code,
            status_description: rejection.to_string(),
            error_condition: Some(condition),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn lock_lost(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 410,
            status_description: description.into(),
            error_condition: Some(crate::MESSAGE_LOCK_LOST),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn session_lock_lost(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 410,
            status_description: description.into(),
            error_condition: Some(crate::SESSION_LOCK_LOST),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    /// The response is larger than the reply link accepts. Service Bus reports
    /// a size refusal as 403 with the AMQP link condition, as for a rejection.
    pub(super) fn message_size_exceeded(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        size: u64,
        maximum: u64,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 403,
            status_description: format!(
                "the {size}-byte response exceeds the reply link's {maximum}-byte max-message-size"
            ),
            error_condition: Some(crate::MESSAGE_SIZE_EXCEEDED),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn internal(
        correlation_id: MessageId,
        tracking_id: Option<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            correlation_id,
            status_code: 500,
            status_description: description.into(),
            error_condition: Some(crate::INTERNAL_ERROR),
            tracking_id,
            body: Value::Null,
            unpublished_deferred: None,
        }
    }

    pub(super) fn into_message(self) -> Message {
        let mut application_properties = ApplicationProperties::default();
        application_properties.insert(STATUS_CODE_PROPERTY, self.status_code);
        application_properties.insert(STATUS_DESCRIPTION_PROPERTY, self.status_description);
        if let Some(condition) = self.error_condition {
            application_properties.insert(ERROR_CONDITION_PROPERTY, Symbol::from(condition));
        }
        if let Some(tracking_id) = self.tracking_id {
            application_properties.insert(TRACKING_ID_PROPERTY, tracking_id);
        }

        Message {
            properties: Some(Properties {
                correlation_id: Some(self.correlation_id),
                ..Properties::default()
            }),
            application_properties: Some(application_properties),
            body: Body::Value(self.body),
            ..Message::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use domain::BrokerError;

    use super::*;

    #[test]
    fn an_invalid_message_field_is_a_bad_management_request() {
        let rejection = BrokerRejection::Refused(BrokerError::MessageIdTooLong {
            characters: domain::MAX_MESSAGE_ID_CHARACTERS + 1,
            maximum: domain::MAX_MESSAGE_ID_CHARACTERS,
        });

        let response = ManagementResponse::from_rejection(MessageId::Ulong(1), None, &rejection);

        assert_eq!(response.status_code, 400);
        assert_eq!(response.error_condition, Some(crate::INVALID_FIELD));
    }

    #[test]
    fn a_rule_quota_refusal_is_a_forbidden_management_response() {
        let rejection = BrokerRejection::Refused(BrokerError::RuleLimitExceeded {
            maximum: domain::MAX_SUBSCRIPTION_RULES,
        });

        let response = ManagementResponse::from_rejection(MessageId::Ulong(1), None, &rejection);

        assert_eq!(response.status_code, 403);
        assert_eq!(
            response.error_condition,
            Some(crate::RESOURCE_LIMIT_EXCEEDED)
        );
    }
}
