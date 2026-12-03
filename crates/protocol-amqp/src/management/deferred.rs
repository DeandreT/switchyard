//! Service Bus request/response operations for deferred messages.

use amqp::{Body, Fields, Message, MessageId, encode_message};
use domain::{
    CommandKind, CommandOutcome, Delivery, DeliveryLock, EntityBinding, EntityPath, LockToken,
    NamespaceName, ReceiveMode, SequenceNumber, SessionHold,
};
use serde_amqp::{
    Value,
    primitives::{Binary, OrderedMap, Symbol, Uuid},
};

use crate::{Broker, BrokerRejection};

use super::{
    ASSOCIATED_LINK_NAME_PROPERTY, ConnectionManagement, ManagementResponse,
    RequestResponseDeliveryRegistration, SESSION_ID, map_body, map_value, requested_session,
    session_lookup_response, string_map_value, string_property,
};

pub const RECEIVE_BY_SEQUENCE_NUMBER_OPERATION: &str = "com.microsoft:receive-by-sequence-number";
pub const UPDATE_DISPOSITION_OPERATION: &str = "com.microsoft:update-disposition";

const SEQUENCE_NUMBERS: &str = "sequence-numbers";
const RECEIVER_SETTLE_MODE: &str = "receiver-settle-mode";
const MESSAGES: &str = "messages";
const MESSAGE: &str = "message";
const LOCK_TOKEN: &str = "lock-token";
const DISPOSITION_STATUS: &str = "disposition-status";
const PROPERTIES_TO_MODIFY: &str = "properties-to-modify";
const DEAD_LETTER_REASON: &str = "deadletter-reason";
const DEAD_LETTER_DESCRIPTION: &str = "deadletter-description";

#[allow(clippy::too_many_arguments)]
pub(super) async fn receive_by_sequence_number<B: Broker>(
    message: &Message,
    message_id: MessageId,
    tracking_id: Option<String>,
    namespace: &NamespaceName,
    entity: &EntityPath,
    broker: &B,
    management: &ConnectionManagement,
    reply_route: super::ReplyRoute,
) -> ManagementResponse {
    let Some(sequences) = sequence_numbers(&message.body) else {
        return ManagementResponse::bad_request(
            message_id,
            tracking_id,
            "sequence-numbers must be an AMQP value array of positive longs",
        );
    };
    let Some(mode) = receiver_settle_mode(&message.body) else {
        return ManagementResponse::bad_request(
            message_id,
            tracking_id,
            "receiver-settle-mode must be uint 0 or 1",
        );
    };
    let session = match optional_session(
        message,
        message_id.clone(),
        tracking_id.clone(),
        entity,
        management,
    )
    .await
    {
        Ok(session) => session,
        Err(response) => return response,
    };

    // Without a reply link its limit is unknown. Receive-and-delete would
    // lose the messages; session PeekLock could retain unpublished tokens
    // across renewals. Only ordinary expiring PeekLock can proceed.
    let reply_limit = match reply_route {
        super::ReplyRoute::Attached { limit } => limit,
        super::ReplyRoute::Pending { address }
            if mode == ReceiveMode::ReceiveAndDelete || session.is_some() =>
        {
            match management.await_reply_limit(&address).await {
                Some(limit) => limit,
                None => {
                    return ManagementResponse::bad_request(
                        message_id,
                        tracking_id,
                        if mode == ReceiveMode::ReceiveAndDelete {
                            "attach the management reply link before receive-and-delete"
                        } else {
                            "attach the management reply link before receiving a deferred session delivery"
                        },
                    );
                }
            }
        }
        super::ReplyRoute::Pending { .. } => None,
    };
    // Against a bounded reply link it is staged: lock, measure the response,
    // then delete.
    let staged = mode == ReceiveMode::ReceiveAndDelete && reply_limit.is_some();
    let binding = match session.as_ref() {
        Some(session) => session.binding.clone(),
        None => match broker.bind_entity(namespace.clone(), entity.clone()).await {
            Ok(binding) => binding,
            Err(rejection) => {
                return ManagementResponse::from_rejection(message_id, tracking_id, &rejection);
            }
        },
    };
    let hold = session.as_ref().map(|session| session.hold.clone());
    let result = broker
        .submit_bound(
            binding.clone(),
            CommandKind::ReceiveDeferred {
                sequences,
                mode: if staged { ReceiveMode::PeekLock } else { mode },
                lock_duration_millis: None,
                session: hold.clone(),
            },
        )
        .await;
    let mut deliveries = match result {
        Ok(CommandOutcome::DeferredReceived(deliveries)) => deliveries,
        Ok(other) => {
            return ManagementResponse::internal(
                message_id,
                tracking_id,
                format!("receiving deferred messages produced an unexpected outcome: {other:?}"),
            );
        }
        Err(rejection) => {
            return ManagementResponse::from_rejection(message_id, tracking_id, &rejection);
        }
    };

    // A staged receive-and-delete renders as the lock-free deliveries it becomes.
    let staged_locks = if staged {
        deliveries
            .iter_mut()
            .map(|delivery| delivery.lock.take())
            .collect()
    } else {
        Vec::new()
    };
    let entries = match encode_deliveries(&deliveries) {
        Ok(entries) => entries,
        Err(error) => {
            let mut response = ManagementResponse::internal(
                message_id,
                tracking_id,
                format!("a deferred message could not be encoded: {error}"),
            );
            response.unpublished_deferred =
                unpublished_session_deliveries(binding, hold, &deliveries, &staged_locks);
            return response;
        }
    };
    let mut response = ManagementResponse::accepted(
        message_id.clone(),
        tracking_id.clone(),
        map_body(MESSAGES, Value::List(entries)),
    );
    if let Some(limit) = reply_limit {
        let size = super::response_size(&response);
        if size > limit {
            // All or nothing: the client named these messages, and a partial
            // answer would hide the rest behind locks it never received.
            // Session renewal could otherwise keep them hidden indefinitely.
            let mut response =
                ManagementResponse::message_size_exceeded(message_id, tracking_id, size, limit);
            response.unpublished_deferred =
                unpublished_session_deliveries(binding, hold, &deliveries, &staged_locks);
            return response;
        }
    }
    if staged {
        let mut result = delete_staged(
            message_id,
            tracking_id,
            &binding,
            broker,
            deliveries,
            staged_locks,
            hold.as_ref(),
        )
        .await
        .unwrap_or(response);
        // The uncertainty description adds wire metadata to the measured
        // success. Preserve the error if a partial payload no longer fits.
        if result.status_code != 200
            && !matches!(result.body, Value::Null)
            && reply_limit.is_some_and(|limit| super::response_size(&result) > limit)
        {
            result.body = Value::Null;
        }
        return result;
    }
    let mut registered = Vec::new();
    for delivery in deliveries {
        if let Some(lock) = delivery.lock {
            let sequence = delivery.sequence;
            let registration = management
                .register_deferred_delivery(
                    entity.clone(),
                    delivery,
                    binding.clone(),
                    session.as_ref(),
                    tokio::time::Instant::now(),
                )
                .await;
            if hold.is_some() {
                registered.push((sequence, lock.token, Some(registration)));
            }
        }
    }
    if let Some(session) = hold
        && !registered.is_empty()
    {
        response.unpublished_deferred = Some(UnpublishedDeferred {
            binding,
            session,
            registered,
            recover_before_reply: false,
        });
    }
    response
}

#[derive(Clone, Debug)]
pub(super) struct UnpublishedDeferred {
    binding: EntityBinding,
    session: SessionHold,
    registered: Vec<(
        SequenceNumber,
        LockToken,
        Option<RequestResponseDeliveryRegistration>,
    )>,
    /// A separate confirmed subset may still have a response to publish.
    pub(super) recover_before_reply: bool,
}

impl UnpublishedDeferred {
    pub(super) async fn abandon(self, broker: &impl Broker, management: &ConnectionManagement) {
        for (sequence, token, registration) in self.registered {
            if let Some(registration) = registration {
                management
                    .unregister_request_response_delivery(&registration)
                    .await;
            }
            abandon_session_delivery(broker, &self.binding, &self.session, sequence, token).await;
        }
    }
}

fn unpublished_session_deliveries(
    binding: EntityBinding,
    session: Option<SessionHold>,
    deliveries: &[Delivery],
    staged_locks: &[Option<DeliveryLock>],
) -> Option<UnpublishedDeferred> {
    let session = session?;
    let registered: Vec<_> = deliveries
        .iter()
        .enumerate()
        .filter_map(|(index, delivery)| {
            let lock = delivery
                .lock
                .or_else(|| staged_locks.get(index).copied().flatten())?;
            Some((delivery.sequence, lock.token, None))
        })
        .collect();
    (!registered.is_empty()).then_some(UnpublishedDeferred {
        binding,
        session,
        registered,
        recover_before_reply: true,
    })
}

async fn abandon_session_delivery(
    broker: &impl Broker,
    binding: &EntityBinding,
    session: &SessionHold,
    sequence: SequenceNumber,
    lock_token: LockToken,
) {
    let result = crate::broker::submit_delivery(
        broker,
        binding,
        CommandKind::Abandon {
            sequence,
            lock_token,
            replacement_envelope: None,
        },
        Some(session),
    )
    .await;
    if !matches!(result, Ok(CommandOutcome::Abandoned { .. })) {
        tracing::debug!(%sequence, ?result, "unpublished deferred delivery abandon did not complete");
    }
}

/// Deletes measured, locked deliveries of a staged receive-and-delete.
///
/// Returns `None` when all were deleted, so the measured response stands.
/// On a definite refusal, only confirmed deletions are returned. On an
/// unknown outcome, stop immediately and return an error with any confirmed
/// deletions; never present the failed or unattempted items as delivered.
async fn delete_staged<B: Broker>(
    message_id: MessageId,
    tracking_id: Option<String>,
    binding: &domain::EntityBinding,
    broker: &B,
    deliveries: Vec<Delivery>,
    locks: Vec<Option<domain::DeliveryLock>>,
    session: Option<&SessionHold>,
) -> Option<ManagementResponse> {
    let mut deleted = Vec::with_capacity(deliveries.len());
    let mut failure = None;
    let mut omitted = Vec::new();
    let with_omitted = |mut response: ManagementResponse, omitted: Vec<_>| {
        if let Some(session) = session
            && !omitted.is_empty()
        {
            response.unpublished_deferred = Some(UnpublishedDeferred {
                binding: binding.clone(),
                session: session.clone(),
                registered: omitted,
                recover_before_reply: true,
            });
        }
        response
    };
    let mut pending = deliveries.into_iter().zip(locks);
    while let Some((delivery, lock)) = pending.next() {
        let Some(lock) = lock else {
            failure.get_or_insert_with(|| {
                ManagementResponse::internal(
                    message_id.clone(),
                    tracking_id.clone(),
                    "a staged deferred receive returned no lock",
                )
            });
            continue;
        };
        let completed = crate::broker::submit_delivery(
            broker,
            binding,
            CommandKind::Complete {
                sequence: delivery.sequence,
                lock_token: lock.token,
            },
            session,
        )
        .await;
        match completed {
            Ok(CommandOutcome::Completed) => deleted.push(delivery),
            Ok(other) => {
                failure.get_or_insert_with(|| {
                    ManagementResponse::internal(
                        message_id.clone(),
                        tracking_id.clone(),
                        format!(
                            "deleting a deferred message produced an unexpected outcome: {other:?}"
                        ),
                    )
                });
            }
            Err(rejection @ BrokerRejection::MutationOutcomeUnknown) => {
                let mut response =
                    ManagementResponse::from_rejection(message_id, tracking_id, &rejection);
                if !deleted.is_empty()
                    && let Ok(entries) = encode_deliveries(&deleted)
                {
                    response.body = map_body(MESSAGES, Value::List(entries));
                }
                // The ambiguous original may have completed; only the
                // untouched tail (and earlier definite refusals) can unwind.
                omitted.extend(
                    pending.filter_map(|(delivery, lock)| {
                        Some((delivery.sequence, lock?.token, None))
                    }),
                );
                return Some(with_omitted(response, omitted));
            }
            Err(rejection) => {
                omitted.push((delivery.sequence, lock.token, None));
                failure.get_or_insert_with(|| {
                    ManagementResponse::from_rejection(
                        message_id.clone(),
                        tracking_id.clone(),
                        &rejection,
                    )
                });
            }
        }
    }
    let failure = failure?;
    if deleted.is_empty() {
        return Some(with_omitted(failure, omitted));
    }
    let response = match encode_deliveries(&deleted) {
        Ok(entries) => ManagementResponse::accepted(
            message_id,
            tracking_id,
            map_body(MESSAGES, Value::List(entries)),
        ),
        Err(error) => ManagementResponse::internal(
            message_id,
            tracking_id,
            format!("a deferred message could not be encoded: {error}"),
        ),
    };
    Some(with_omitted(response, omitted))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update_disposition<B: Broker>(
    message: &Message,
    message_id: MessageId,
    tracking_id: Option<String>,
    _namespace: &NamespaceName,
    entity: &EntityPath,
    broker: &B,
    management: &ConnectionManagement,
) -> ManagementResponse {
    let Some(tokens) = super::lock_tokens(&message.body) else {
        return ManagementResponse::bad_request(
            message_id,
            tracking_id,
            "lock-tokens must be an AMQP value array of UUIDs",
        );
    };
    if tokens.len() != 1 {
        return ManagementResponse::bad_request(
            message_id,
            tracking_id,
            "exactly one lock token is required",
        );
    }
    if let Err(response) = optional_session(
        message,
        message_id.clone(),
        tracking_id.clone(),
        entity,
        management,
    )
    .await
    {
        return response;
    }

    let link_name = message
        .application_properties
        .as_ref()
        .and_then(|properties| string_property(properties, ASSOCIATED_LINK_NAME_PROPERTY));
    let lock_token = tokens[0];
    let Some(delivery) = management
        .managed_delivery(entity, link_name, lock_token)
        .await
    else {
        return ManagementResponse::lock_lost(
            message_id,
            tracking_id,
            "the lock token is not active for this entity",
        );
    };
    let properties = match properties_to_modify(&message.body) {
        Ok(properties) => properties,
        Err(description) => {
            return ManagementResponse::bad_request(message_id, tracking_id, description);
        }
    };
    let Some(status) = string_map_value(&message.body, DISPOSITION_STATUS) else {
        return ManagementResponse::bad_request(
            message_id,
            tracking_id,
            "disposition-status must be an AMQP value string",
        );
    };
    let (kind, expected) = match disposition_command(
        status,
        message,
        delivery.managed.sequence,
        lock_token,
        properties.as_ref(),
    ) {
        Ok(disposition) => disposition,
        Err(DispositionError::Request(description)) => {
            return ManagementResponse::bad_request(message_id, tracking_id, description);
        }
        Err(DispositionError::Patch(error)) => {
            return ManagementResponse::invalid_field(message_id, tracking_id, error.to_string());
        }
    };

    match delivery.managed.submit(broker, kind).await {
        Ok(outcome) if expected.matches(&outcome) => {
            management.unregister_managed_delivery(&delivery).await;
            ManagementResponse::accepted(message_id, tracking_id, Value::Null)
        }
        Ok(other) => ManagementResponse::internal(
            message_id,
            tracking_id,
            format!("updating a disposition produced an unexpected outcome: {other:?}"),
        ),
        Err(rejection) => {
            if super::definitive_message_lock_loss(&rejection) {
                management.unregister_managed_delivery(&delivery).await;
                return ManagementResponse::lock_lost(
                    message_id,
                    tracking_id,
                    rejection.to_string(),
                );
            }
            ManagementResponse::from_rejection(message_id, tracking_id, &rejection)
        }
    }
}

async fn optional_session(
    message: &Message,
    message_id: MessageId,
    tracking_id: Option<String>,
    entity: &EntityPath,
    management: &ConnectionManagement,
) -> Result<Option<super::SessionRegistration>, ManagementResponse> {
    if map_value(&message.body, SESSION_ID).is_none() {
        return Ok(None);
    }
    requested_session(message, entity, management)
        .await
        .map(Some)
        .map_err(|error| session_lookup_response(message_id, tracking_id, error))
}

fn sequence_numbers(body: &Body) -> Option<Vec<SequenceNumber>> {
    let Value::Array(values) = map_value(body, SEQUENCE_NUMBERS)? else {
        return None;
    };
    values
        .iter()
        .map(|value| match value {
            Value::Long(value) if *value > 0 => u64::try_from(*value).ok().map(SequenceNumber::new),
            _ => None,
        })
        .collect()
}

fn receiver_settle_mode(body: &Body) -> Option<ReceiveMode> {
    match map_value(body, RECEIVER_SETTLE_MODE) {
        Some(Value::Uint(0)) => Some(ReceiveMode::ReceiveAndDelete),
        Some(Value::Uint(1)) => Some(ReceiveMode::PeekLock),
        _ => None,
    }
}

fn encode_deliveries(deliveries: &[Delivery]) -> Result<Vec<Value>, crate::ProtocolError> {
    deliveries
        .iter()
        .map(|delivery| {
            let message = crate::message::write_delivery_from(delivery, None)?;
            let encoded = encode_message(&message).map_err(|error| {
                crate::ProtocolError::InvalidEnvelope {
                    detail: error.to_string(),
                }
            })?;
            let mut entry = OrderedMap::new();
            entry.insert(
                Value::String(String::from(MESSAGE)),
                Value::Binary(Binary::from(encoded)),
            );
            if let Some(lock) = delivery.lock {
                entry.insert(
                    Value::String(String::from(LOCK_TOKEN)),
                    Value::Uuid(lock_uuid(lock.token)),
                );
            }
            Ok(Value::Map(entry))
        })
        .collect()
}

fn lock_uuid(lock_token: LockToken) -> Uuid {
    let mut bytes = [0_u8; 16];
    bytes[8..].copy_from_slice(&lock_token.as_u64().to_be_bytes());
    Uuid::from(bytes)
}

fn properties_to_modify(body: &Body) -> Result<Option<Fields>, &'static str> {
    let Some(value) = map_value(body, PROPERTIES_TO_MODIFY) else {
        return Ok(None);
    };
    let Value::Map(properties) = value else {
        return Err("properties-to-modify must be an AMQP value map");
    };
    let mut fields = Fields::new();
    for (name, value) in properties {
        let name = match name {
            Value::String(name) => name.as_str(),
            Value::Symbol(name) => name.as_str(),
            _ => return Err("properties-to-modify keys must be strings or symbols"),
        };
        fields.insert(Symbol::from(name), value.clone());
    }
    Ok(Some(fields))
}

/// Why a disposition request cannot become a broker command.
#[derive(Debug)]
enum DispositionError {
    /// The request itself is malformed.
    Request(&'static str),
    /// A property change no peer could send.
    Patch(crate::ProtocolError),
}

fn disposition_command(
    status: &str,
    message: &Message,
    sequence: SequenceNumber,
    lock_token: LockToken,
    properties: Option<&Fields>,
) -> Result<(CommandKind, ExpectedDisposition), DispositionError> {
    let has_properties = properties.is_some_and(|properties| !properties.is_empty());
    if status == "completed" {
        return if has_properties {
            Err(DispositionError::Request(
                "properties-to-modify is not supported for completion",
            ))
        } else {
            Ok((
                CommandKind::Complete {
                    sequence,
                    lock_token,
                },
                ExpectedDisposition::Completed,
            ))
        };
    }
    if !matches!(status, "defered" | "abandoned" | "suspended") {
        return Err(DispositionError::Request(
            "disposition-status must be completed, abandoned, defered, or suspended",
        ));
    }
    // The broker applies a patch to the locked copy wherever its lock came
    // from, so a link-received lock can change properties too. Without a
    // property change the legacy command leaves the copy's bytes unchanged.
    let patch = properties
        .map(crate::message::property_patch)
        .transpose()
        .map_err(DispositionError::Patch)?
        .filter(|patch| !patch.is_empty());
    Ok(match (status, patch) {
        ("defered", Some(patch)) => (
            CommandKind::DeferWithPatch {
                sequence,
                lock_token,
                patch,
            },
            ExpectedDisposition::Deferred,
        ),
        ("defered", None) => (
            CommandKind::Defer {
                sequence,
                lock_token,
                replacement_envelope: None,
            },
            ExpectedDisposition::Deferred,
        ),
        ("abandoned", Some(patch)) => (
            CommandKind::AbandonWithPatch {
                sequence,
                lock_token,
                patch,
            },
            ExpectedDisposition::Abandoned,
        ),
        ("abandoned", None) => (
            CommandKind::Abandon {
                sequence,
                lock_token,
                replacement_envelope: None,
            },
            ExpectedDisposition::Abandoned,
        ),
        (_, patch) => {
            let reason = optional_string(message, DEAD_LETTER_REASON)
                .unwrap_or("RejectedByReceiver")
                .to_owned();
            let description = optional_string(message, DEAD_LETTER_DESCRIPTION)
                .unwrap_or("the receiver rejected the message")
                .to_owned();
            let kind = match patch {
                Some(patch) => CommandKind::DeadLetterWithPatch {
                    sequence,
                    lock_token,
                    reason,
                    description,
                    patch,
                },
                None => CommandKind::DeadLetter {
                    sequence,
                    lock_token,
                    reason,
                    description,
                    replacement_envelope: None,
                },
            };
            (kind, ExpectedDisposition::DeadLettered)
        }
    })
}

fn optional_string<'a>(message: &'a Message, name: &str) -> Option<&'a str> {
    match map_value(&message.body, name) {
        Some(Value::String(value)) => Some(value),
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum ExpectedDisposition {
    Completed,
    Abandoned,
    DeadLettered,
    Deferred,
}

impl ExpectedDisposition {
    fn matches(self, outcome: &CommandOutcome) -> bool {
        matches!(
            (self, outcome),
            (Self::Completed, CommandOutcome::Completed)
                | (Self::Abandoned, CommandOutcome::Abandoned { .. })
                | (Self::DeadLettered, CommandOutcome::DeadLettered)
                | (Self::Deferred, CommandOutcome::Deferred)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_amqp::primitives::Array;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct RecordingBroker {
        commands: Arc<Mutex<Vec<CommandKind>>>,
        rejection: Arc<Mutex<Option<crate::BrokerRejection>>>,
        staged_deliveries: Vec<Delivery>,
        unknown_completion: Option<SequenceNumber>,
    }

    impl RecordingBroker {
        fn refusing(rejection: crate::BrokerRejection) -> Self {
            Self {
                rejection: Arc::new(Mutex::new(Some(rejection))),
                ..Self::default()
            }
        }
    }

    impl Broker for RecordingBroker {
        async fn bind_entity(
            &self,
            namespace: NamespaceName,
            entity: EntityPath,
        ) -> Result<domain::EntityBinding, crate::BrokerRejection> {
            Ok(crate::broker::test_binding(namespace, entity))
        }
        async fn submit(
            &self,
            _namespace: NamespaceName,
            _entity: EntityPath,
            _kind: CommandKind,
        ) -> Result<CommandOutcome, crate::BrokerRejection> {
            panic!("bound outcome fixture cannot submit by name")
        }
        fn submit_bound(
            &self,
            _binding: domain::EntityBinding,
            kind: CommandKind,
        ) -> impl std::future::Future<Output = Result<CommandOutcome, crate::BrokerRejection>> + Send
        {
            let commands = Arc::clone(&self.commands);
            let rejection = Arc::clone(&self.rejection);
            let staged_deliveries = self.staged_deliveries.clone();
            let unknown_completion = self.unknown_completion;
            async move {
                commands
                    .lock()
                    .expect("the command recorder is not poisoned")
                    .push(kind.clone());
                if let Some(rejection) = rejection
                    .lock()
                    .expect("the rejection recorder is not poisoned")
                    .clone()
                {
                    return Err(rejection);
                }
                let operation = match &kind {
                    CommandKind::SessionDelivery(delivery) => delivery.operation(),
                    kind => kind,
                };
                let outcome = match operation {
                    CommandKind::ReceiveDeferred { .. } => {
                        CommandOutcome::DeferredReceived(staged_deliveries)
                    }
                    CommandKind::Complete { sequence, .. }
                        if Some(*sequence) == unknown_completion =>
                    {
                        return Err(BrokerRejection::MutationOutcomeUnknown);
                    }
                    CommandKind::Complete { .. } => CommandOutcome::Completed,
                    CommandKind::Defer { .. } | CommandKind::DeferWithPatch { .. } => {
                        CommandOutcome::Deferred
                    }
                    CommandKind::Abandon { .. } | CommandKind::AbandonWithPatch { .. } => {
                        CommandOutcome::Abandoned {
                            dead_lettered: false,
                        }
                    }
                    CommandKind::DeadLetter { .. } | CommandKind::DeadLetterWithPatch { .. } => {
                        CommandOutcome::DeadLettered
                    }
                    _ => panic!("unexpected test command: {kind:?}"),
                };
                Ok(outcome)
            }
        }

        fn deliverable(
            &self,
            _namespace: &NamespaceName,
            _entity: &EntityPath,
        ) -> impl std::future::Future<Output = ()> + Send {
            std::future::pending()
        }
    }

    fn body(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Body {
        let mut map = OrderedMap::new();
        for (name, value) in entries {
            map.insert(Value::String(name.to_owned()), value);
        }
        Body::Value(Value::Map(map))
    }

    #[test]
    fn receive_request_uses_signed_sequence_numbers_and_uint_settle_mode() {
        let request = body([
            (
                SEQUENCE_NUMBERS,
                Value::Array(Array::from(vec![Value::Long(7), Value::Long(9)])),
            ),
            (RECEIVER_SETTLE_MODE, Value::Uint(1)),
        ]);

        assert_eq!(
            sequence_numbers(&request),
            Some(vec![SequenceNumber::new(7), SequenceNumber::new(9)])
        );
        assert_eq!(receiver_settle_mode(&request), Some(ReceiveMode::PeekLock));
    }

    impl RecordingBroker {
        fn commands(&self) -> Vec<CommandKind> {
            self.commands
                .lock()
                .expect("the command recorder is not poisoned")
                .clone()
        }
    }

    fn receive_request(settle_mode: u32) -> Message {
        Message {
            body: body([
                (
                    SEQUENCE_NUMBERS,
                    Value::Array(Array::from(vec![Value::Long(7)])),
                ),
                (RECEIVER_SETTLE_MODE, Value::Uint(settle_mode)),
            ]),
            ..Message::default()
        }
    }

    async fn receive_with(
        broker: &RecordingBroker,
        management: &ConnectionManagement,
        settle_mode: u32,
        reply_route: super::super::ReplyRoute,
    ) -> ManagementResponse {
        receive_by_sequence_number(
            &receive_request(settle_mode),
            MessageId::Ulong(1),
            None,
            &NamespaceName::new("local").expect("a valid namespace"),
            &EntityPath::new("orders").expect("a valid entity"),
            broker,
            management,
            reply_route,
        )
        .await
    }

    fn received_mode(broker: &RecordingBroker) -> Vec<ReceiveMode> {
        broker
            .commands()
            .into_iter()
            .filter_map(|kind| match kind {
                CommandKind::ReceiveDeferred { mode, .. } => Some(mode),
                _ => None,
            })
            .collect()
    }

    fn pending() -> super::super::ReplyRoute {
        super::super::ReplyRoute::Pending {
            address: String::from("replies"),
        }
    }

    #[tokio::test]
    async fn receive_delete_without_a_reply_link_is_refused_before_any_command() {
        let broker = RecordingBroker::default();
        let management = ConnectionManagement::new();

        let response = receive_with(&broker, &management, 0, pending()).await;

        assert_eq!(response.status_code, 400);
        assert_eq!(
            response.status_description,
            "attach the management reply link before receive-and-delete"
        );
        assert!(broker.commands().is_empty(), "nothing may be deleted");
    }

    #[tokio::test]
    async fn receive_delete_waits_for_a_reply_link_attaching_just_after_the_request() {
        let broker = RecordingBroker::default();
        let management = ConnectionManagement::new();
        let late = std::sync::Arc::clone(&management);
        let attach = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            late.register_limited_reply_route(String::from("replies"), Some(4096))
                .await
        });

        let response = receive_with(&broker, &management, 0, pending()).await;
        let _route = attach.await.expect("the reply link attaches");

        assert_eq!(response.status_code, 200);
        // The late link is bounded, so the delete is staged behind a lock.
        assert_eq!(received_mode(&broker), vec![ReceiveMode::PeekLock]);
    }

    #[tokio::test]
    async fn peek_lock_by_sequence_needs_no_attached_reply_link() {
        let broker = RecordingBroker::default();
        let management = ConnectionManagement::new();

        let response = receive_with(&broker, &management, 1, pending()).await;

        assert_eq!(response.status_code, 200);
        assert_eq!(received_mode(&broker), vec![ReceiveMode::PeekLock]);
    }

    #[test]
    fn receive_delete_is_settle_mode_zero() {
        let request = body([(RECEIVER_SETTLE_MODE, Value::Uint(0))]);
        assert_eq!(
            receiver_settle_mode(&request),
            Some(ReceiveMode::ReceiveAndDelete)
        );
    }

    #[test]
    fn malformed_sequence_arrays_are_not_reinterpreted() {
        for value in [
            Value::List(vec![Value::Long(1)]),
            Value::Array(Array::from(vec![Value::Long(0)])),
            Value::Array(Array::from(vec![Value::String(String::from("1"))])),
        ] {
            assert_eq!(sequence_numbers(&body([(SEQUENCE_NUMBERS, value)])), None);
        }
    }

    #[test]
    fn the_service_bus_defer_status_keeps_its_historical_spelling() {
        let (kind, expected) = disposition_command(
            "defered",
            &Message::default(),
            SequenceNumber::new(7),
            LockToken::new(9),
            None,
        )
        .expect("defered is the wire spelling");
        assert_eq!(
            kind,
            CommandKind::Defer {
                sequence: SequenceNumber::new(7),
                lock_token: LockToken::new(9),
                replacement_envelope: None,
            }
        );
        assert!(expected.matches(&CommandOutcome::Deferred));
        assert!(
            disposition_command(
                "deferred",
                &Message::default(),
                SequenceNumber::new(7),
                LockToken::new(9),
                None,
            )
            .is_err()
        );
    }

    fn patch_entry(name: &str, value: Value) -> domain::OverlayProperty {
        domain::OverlayProperty {
            name: name.to_owned(),
            value: serde_amqp::to_vec(&value).expect("the patch value encodes"),
        }
    }

    #[test]
    fn management_dispositions_send_property_changes_as_patches() {
        let sequence = SequenceNumber::new(7);
        let lock_token = LockToken::new(9);
        let mut properties = Fields::new();
        properties.insert(Symbol::from("reviewed-by"), Value::String("sdk".into()));
        // Broker-owned dead-letter names never become patch entries.
        properties.insert(
            Symbol::from(crate::DEAD_LETTER_DESCRIPTION_PROPERTY),
            Value::String("forged".into()),
        );
        let patch = vec![patch_entry("reviewed-by", Value::String("sdk".into()))];

        let (abandon, abandon_outcome) = disposition_command(
            "abandoned",
            &Message::default(),
            sequence,
            lock_token,
            Some(&properties),
        )
        .expect("abandon supports properties-to-modify");
        assert_eq!(
            abandon,
            CommandKind::AbandonWithPatch {
                sequence,
                lock_token,
                patch: patch.clone(),
            }
        );
        assert!(abandon_outcome.matches(&CommandOutcome::Abandoned {
            dead_lettered: false,
        }));

        let (defer, defer_outcome) = disposition_command(
            "defered",
            &Message::default(),
            sequence,
            lock_token,
            Some(&properties),
        )
        .expect("defer supports properties-to-modify");
        assert_eq!(
            defer,
            CommandKind::DeferWithPatch {
                sequence,
                lock_token,
                patch: patch.clone(),
            }
        );
        assert!(defer_outcome.matches(&CommandOutcome::Deferred));

        let dead_letter_request = Message {
            body: body([
                (DEAD_LETTER_REASON, Value::String("InvalidOrder".into())),
                (
                    DEAD_LETTER_DESCRIPTION,
                    Value::String("the order is incomplete".into()),
                ),
            ]),
            ..Message::default()
        };
        let (dead_letter, dead_letter_outcome) = disposition_command(
            "suspended",
            &dead_letter_request,
            sequence,
            lock_token,
            Some(&properties),
        )
        .expect("dead-letter supports properties-to-modify");
        assert_eq!(
            dead_letter,
            CommandKind::DeadLetterWithPatch {
                sequence,
                lock_token,
                reason: String::from("InvalidOrder"),
                description: String::from("the order is incomplete"),
                patch,
            }
        );
        assert!(dead_letter_outcome.matches(&CommandOutcome::DeadLettered));
    }

    #[test]
    fn management_dispositions_without_property_changes_keep_legacy_commands() {
        let sequence = SequenceNumber::new(7);
        let lock_token = LockToken::new(9);
        let empty = Fields::new();
        let mut reserved_only = Fields::new();
        reserved_only.insert(
            Symbol::from(crate::DEAD_LETTER_REASON_PROPERTY),
            Value::String("forged".into()),
        );
        for properties in [None, Some(&empty), Some(&reserved_only)] {
            let (abandon, _) = disposition_command(
                "abandoned",
                &Message::default(),
                sequence,
                lock_token,
                properties,
            )
            .expect("abandon is valid");
            assert_eq!(
                abandon,
                CommandKind::Abandon {
                    sequence,
                    lock_token,
                    replacement_envelope: None,
                }
            );
        }
        let mut properties = Fields::new();
        properties.insert(Symbol::from("reviewed-by"), Value::String("sdk".into()));
        assert!(matches!(
            disposition_command(
                "completed",
                &Message::default(),
                sequence,
                lock_token,
                Some(&properties),
            ),
            Err(DispositionError::Request(_))
        ));
    }

    fn fixture_binding(entity: &EntityPath) -> domain::EntityBinding {
        crate::broker::test_binding(NamespaceName::new("tenant").unwrap(), entity.clone())
    }

    fn locked_delivery(sequence: u64, token: u64, lock_duration_millis: u64) -> Delivery {
        Delivery {
            sequence: SequenceNumber::new(sequence),
            message_id: format!("deferred-{sequence}"),
            body: Vec::new(),
            enqueued_at: domain::Timestamp::from_millis(10),
            scheduled_enqueue_at: None,
            expires_at: None,
            delivery_count: 1,
            lock: Some(domain::DeliveryLock {
                token: LockToken::new(token),
                locked_until: domain::Timestamp::from_millis(100),
                lock_duration_millis,
            }),
            session_id: None,
            dead_letter: None,
            envelope: None,
            origin: domain::DeliveryOrigin::Deferred,
        }
    }

    #[tokio::test]
    async fn staged_delete_reports_unknown_after_a_known_completion() {
        let broker = RecordingBroker {
            staged_deliveries: (7..=9).map(|n| locked_delivery(n, n, 1_000)).collect(),
            unknown_completion: Some(SequenceNumber::new(8)),
            ..RecordingBroker::default()
        };
        let management = ConnectionManagement::new();
        let mut request = receive_request(0);
        request.body = body([
            (
                SEQUENCE_NUMBERS,
                Value::Array(Array::from(vec![
                    Value::Long(7),
                    Value::Long(8),
                    Value::Long(9),
                ])),
            ),
            (RECEIVER_SETTLE_MODE, Value::Uint(0)),
        ]);
        let response = receive_by_sequence_number(
            &request,
            MessageId::Ulong(1),
            None,
            &NamespaceName::new("local").unwrap(),
            &EntityPath::new("orders").unwrap(),
            &broker,
            &management,
            super::super::ReplyRoute::Attached { limit: Some(4_096) },
        )
        .await;
        assert_eq!(response.status_code, 500);
        assert_eq!(response.error_condition, Some(crate::INTERNAL_ERROR));
        assert!(
            response
                .status_description
                .contains("do not automatically resubmit")
        );

        let mut confirmed = locked_delivery(7, 7, 1_000);
        confirmed.lock = None;
        assert_eq!(
            response.body,
            map_body(
                MESSAGES,
                Value::List(encode_deliveries(&[confirmed]).unwrap())
            )
        );
        let commands = broker.commands();
        let [
            CommandKind::ReceiveDeferred { mode, .. },
            CommandKind::Complete {
                sequence: first, ..
            },
            CommandKind::Complete {
                sequence: ambiguous,
                ..
            },
        ] = commands.as_slice()
        else {
            panic!("expected a retained lock and exactly two original completions: {commands:?}");
        };
        assert_eq!(*mode, ReceiveMode::PeekLock);
        assert_eq!(*first, SequenceNumber::new(7));
        assert_eq!(*ambiguous, SequenceNumber::new(8));

        let broker = RecordingBroker {
            unknown_completion: Some(SequenceNumber::new(8)),
            ..RecordingBroker::default()
        };
        let mut staged: Vec<_> = (7..=9).map(|n| locked_delivery(n, n, 1_000)).collect();
        let locks = staged
            .iter_mut()
            .map(|delivery| delivery.lock.take())
            .collect();
        let session = SessionHold::new(domain::SessionId::new("cart").unwrap(), LockToken::new(1));
        let mut result = delete_staged(
            MessageId::Ulong(2),
            None,
            &fixture_binding(&EntityPath::new("orders").unwrap()),
            &broker,
            staged,
            locks,
            Some(&session),
        )
        .await
        .unwrap();
        result.recover_omitted_deferred(&broker, &management).await;
        assert_eq!(result.status_code, 500);
        assert_eq!(result.body, response.body);
        let commands = broker.commands();
        let [
            CommandKind::SessionDelivery(first),
            CommandKind::SessionDelivery(ambiguous),
            CommandKind::SessionDelivery(recovered),
        ] = commands.as_slice()
        else {
            panic!("only the known, ambiguous, and definitely omitted items: {commands:?}");
        };
        assert!(
            [first, ambiguous, recovered]
                .iter()
                .all(|delivery| delivery.hold() == &session)
        );
        assert!(
            matches!(first.operation(), CommandKind::Complete { sequence, .. } if *sequence == SequenceNumber::new(7))
        );
        assert!(
            matches!(ambiguous.operation(), CommandKind::Complete { sequence, .. } if *sequence == SequenceNumber::new(8))
        );
        assert!(
            matches!(recovered.operation(), CommandKind::Abandon { sequence, .. } if *sequence == SequenceNumber::new(9))
        );
    }

    #[tokio::test]
    async fn request_response_locks_expire_and_are_purged_monotonically() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let started = tokio::time::Instant::now();
        management
            .register_request_response_delivery_at(
                entity.clone(),
                locked_delivery(7, 9, 1_000),
                fixture_binding(&entity),
                started,
            )
            .await;

        assert!(
            management
                .request_response_delivery_at(
                    &entity,
                    LockToken::new(9),
                    started + std::time::Duration::from_millis(999),
                )
                .await
                .is_some()
        );
        assert_eq!(
            management
                .request_response_delivery_at(
                    &entity,
                    LockToken::new(9),
                    started + std::time::Duration::from_millis(1_000),
                )
                .await,
            None
        );
        assert!(
            management
                .request_response_deliveries
                .read()
                .await
                .is_empty()
        );

        // Insertion is also a purge point, bounding a continuously used
        // connection to entries whose monotonic lifetimes are still active.
        management
            .register_request_response_delivery_at(
                entity.clone(),
                locked_delivery(8, 10, 1),
                fixture_binding(&entity),
                started,
            )
            .await;
        management
            .register_request_response_delivery_at(
                entity.clone(),
                locked_delivery(9, 11, 1_000),
                fixture_binding(&entity),
                started + std::time::Duration::from_millis(1),
            )
            .await;
        assert_eq!(management.request_response_deliveries.read().await.len(), 1);
    }

    #[tokio::test]
    async fn a_deferred_session_token_outlives_its_initial_message_deadline() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").unwrap();
        let hold = SessionHold::new(domain::SessionId::new("cart").unwrap(), LockToken::new(2));
        let started = tokio::time::Instant::now();
        let session_horizon =
            started + std::time::Duration::from_millis(domain::MAX_LOCK_DURATION_MILLIS);
        let registration = super::super::SessionRegistration {
            link_name: "receiver".into(),
            entity: entity.clone(),
            hold: hold.clone(),
            binding: fixture_binding(&entity),
            identity: Arc::new(Mutex::new(super::super::SessionTokenHorizon::new(started))),
        };
        management
            .register_deferred_delivery(
                entity.clone(),
                locked_delivery(7, 9, 1_000),
                registration.binding.clone(),
                Some(&registration),
                started,
            )
            .await;
        let after_initial_deadline = started + std::time::Duration::from_millis(1_001);
        let selected = management
            .request_response_delivery_at(&entity, LockToken::new(9), after_initial_deadline)
            .await
            .expect("the live grant remains the broker's authority");
        assert_eq!(selected.session, Some(hold));

        let renewal = super::super::PendingSessionRenewal::start(&registration.identity);
        assert!(
            management
                .request_response_delivery_at(&entity, LockToken::new(9), session_horizon)
                .await
                .is_some(),
            "an unresolved renewal may already have extended the original grant"
        );
        renewal.finish(false);
        assert_eq!(
            management
                .request_response_delivery_at(&entity, LockToken::new(9), session_horizon)
                .await,
            None
        );
    }

    #[tokio::test]
    async fn a_successful_renewal_rearms_the_monotonic_registry_deadline() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let started = tokio::time::Instant::now();
        let registration = management
            .register_request_response_delivery_at(
                entity.clone(),
                locked_delivery(7, 9, 1_000),
                fixture_binding(&entity),
                started,
            )
            .await;
        management
            .refresh_request_response_delivery_at(
                Some(&registration),
                2_000,
                started + std::time::Duration::from_millis(900),
            )
            .await;

        let renewed = management
            .request_response_delivery_at(
                &entity,
                LockToken::new(9),
                started + std::time::Duration::from_millis(2_899),
            )
            .await
            .expect("the renewed registry entry remains live");
        assert_eq!(renewed.sequence, SequenceNumber::new(7));
        assert_eq!(
            management
                .request_response_delivery_at(
                    &entity,
                    LockToken::new(9),
                    started + std::time::Duration::from_millis(2_900),
                )
                .await,
            None
        );
    }

    #[tokio::test]
    async fn a_request_response_lock_needs_no_associated_link() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let delivery = Delivery {
            sequence: SequenceNumber::new(7),
            message_id: String::from("deferred"),
            body: Vec::new(),
            enqueued_at: domain::Timestamp::from_millis(10),
            scheduled_enqueue_at: None,
            expires_at: None,
            delivery_count: 1,
            lock: Some(domain::DeliveryLock {
                token: LockToken::new(9),
                locked_until: domain::Timestamp::from_millis(100),
                lock_duration_millis: 60_000,
            }),
            session_id: None,
            dead_letter: None,
            envelope: None,
            origin: domain::DeliveryOrigin::Deferred,
        };
        let entries = encode_deliveries(std::slice::from_ref(&delivery))
            .expect("the deferred response entry encodes");
        let [Value::Map(entry)] = entries.as_slice() else {
            panic!("one delivery must produce one AMQP map entry")
        };
        assert!(matches!(
            entry.get(&Value::String(String::from(MESSAGE))),
            Some(Value::Binary(encoded))
                if amqp::decode_message(encoded).is_ok()
        ));
        assert_eq!(
            entry.get(&Value::String(String::from(LOCK_TOKEN))),
            Some(&Value::Uuid(lock_uuid(LockToken::new(9))))
        );
        management
            .register_request_response_delivery(entity.clone(), delivery, fixture_binding(&entity))
            .await;

        assert_eq!(
            management
                .managed_delivery(&entity, None, LockToken::new(9))
                .await
                .map(|delivery| delivery.managed.sequence),
            Some(SequenceNumber::new(7))
        );
        assert_eq!(
            management
                .managed_delivery(
                    &EntityPath::new("other").expect("valid entity"),
                    None,
                    LockToken::new(9),
                )
                .await,
            None
        );
    }

    #[tokio::test]
    async fn a_committed_request_response_settlement_removes_its_registry_entry() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let delivery = Delivery {
            sequence: SequenceNumber::new(7),
            message_id: String::from("deferred"),
            body: Vec::new(),
            enqueued_at: domain::Timestamp::from_millis(10),
            scheduled_enqueue_at: None,
            expires_at: None,
            delivery_count: 1,
            lock: Some(domain::DeliveryLock {
                token: LockToken::new(9),
                locked_until: domain::Timestamp::from_millis(100),
                lock_duration_millis: 60_000,
            }),
            session_id: None,
            dead_letter: None,
            envelope: None,
            origin: domain::DeliveryOrigin::Deferred,
        };
        management
            .register_request_response_delivery(entity.clone(), delivery, fixture_binding(&entity))
            .await;
        let request = Message {
            body: body([
                (
                    crate::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(lock_uuid(LockToken::new(9)))])),
                ),
                (DISPOSITION_STATUS, Value::String(String::from("completed"))),
            ]),
            ..Message::default()
        };
        let broker = RecordingBroker::default();

        let response = update_disposition(
            &request,
            MessageId::Ulong(1),
            None,
            &namespace,
            &entity,
            &broker,
            &management,
        )
        .await;

        assert_eq!(response.status_code, 200);
        assert_eq!(
            broker
                .commands
                .lock()
                .expect("the command recorder is not poisoned")
                .as_slice(),
            &[CommandKind::Complete {
                sequence: SequenceNumber::new(7),
                lock_token: LockToken::new(9),
            }]
        );
        assert_eq!(
            management
                .managed_delivery(&entity, None, LockToken::new(9))
                .await,
            None
        );
    }

    #[tokio::test]
    async fn a_missing_managed_message_is_lock_lost_and_removes_the_registry_entry() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        management
            .register_request_response_delivery(
                entity.clone(),
                locked_delivery(7, 9, 60_000),
                fixture_binding(&entity),
            )
            .await;
        let request = Message {
            body: body([
                (
                    crate::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(lock_uuid(LockToken::new(9)))])),
                ),
                (DISPOSITION_STATUS, Value::String(String::from("completed"))),
            ]),
            ..Message::default()
        };
        let broker = RecordingBroker::refusing(crate::BrokerRejection::Refused(
            domain::BrokerError::MessageNotFound {
                sequence: SequenceNumber::new(7),
            },
        ));

        let response = update_disposition(
            &request,
            MessageId::Ulong(1),
            None,
            &namespace,
            &entity,
            &broker,
            &management,
        )
        .await;

        assert_eq!(response.status_code, 410);
        assert_eq!(response.error_condition, Some(crate::MESSAGE_LOCK_LOST));
        assert_eq!(
            management
                .managed_delivery(&entity, None, LockToken::new(9))
                .await,
            None
        );
    }

    #[tokio::test]
    async fn a_link_received_lock_can_modify_properties_through_management() {
        let management = ConnectionManagement::new();
        let entity = EntityPath::new("orders").expect("valid entity");
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let link = "receiver-link";
        management
            .register_delivery(
                link,
                entity.clone(),
                SequenceNumber::new(7),
                LockToken::new(9),
                crate::broker::ReceivingAuthority::Ordinary(crate::broker::test_binding(
                    namespace.clone(),
                    entity.clone(),
                )),
            )
            .await;
        let mut properties = OrderedMap::new();
        properties.insert(
            Value::String(String::from("reviewed-by")),
            Value::String(String::from("sdk")),
        );
        let request = Message {
            application_properties: Some(
                amqp::ApplicationProperties::builder()
                    .insert(ASSOCIATED_LINK_NAME_PROPERTY, link)
                    .build(),
            ),
            body: body([
                (
                    crate::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(lock_uuid(LockToken::new(9)))])),
                ),
                (DISPOSITION_STATUS, Value::String(String::from("abandoned"))),
                (PROPERTIES_TO_MODIFY, Value::Map(properties)),
            ]),
            ..Message::default()
        };
        let broker = RecordingBroker::default();

        let response = update_disposition(
            &request,
            MessageId::Ulong(1),
            None,
            &namespace,
            &entity,
            &broker,
            &management,
        )
        .await;

        assert_eq!(response.status_code, 200, "{}", response.status_description);
        assert_eq!(
            broker
                .commands
                .lock()
                .expect("the command recorder is not poisoned")
                .as_slice(),
            &[CommandKind::AbandonWithPatch {
                sequence: SequenceNumber::new(7),
                lock_token: LockToken::new(9),
                patch: vec![patch_entry("reviewed-by", Value::String("sdk".into()))],
            }]
        );
    }

    /// The real broker behind the management handler, as the listener runs it.
    #[derive(Clone)]
    struct RealBroker(server::BrokerHandle);

    impl Broker for RealBroker {
        async fn bind_entity(
            &self,
            namespace: NamespaceName,
            entity: EntityPath,
        ) -> Result<domain::EntityBinding, crate::BrokerRejection> {
            self.0
                .bind_entity(namespace, entity)
                .await
                .map_err(|error| match error {
                    server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                        crate::BrokerRejection::Refused(error)
                    }
                    other => crate::BrokerRejection::Unavailable(other.to_string()),
                })
        }
        async fn submit_bound(
            &self,
            binding: domain::EntityBinding,
            kind: CommandKind,
        ) -> Result<CommandOutcome, crate::BrokerRejection> {
            self.0
                .submit_bound(binding, kind)
                .await
                .map_err(|error| match error {
                    server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                        crate::BrokerRejection::Refused(error)
                    }
                    other => crate::BrokerRejection::Unavailable(other.to_string()),
                })
        }
        fn submit(
            &self,
            namespace: NamespaceName,
            entity: EntityPath,
            kind: CommandKind,
        ) -> impl std::future::Future<Output = Result<CommandOutcome, crate::BrokerRejection>> + Send
        {
            let handle = self.0.clone();
            async move {
                handle
                    .submit(namespace, entity, kind)
                    .await
                    .map_err(|error| match error {
                        server::SubmitError::Propose(server::ProposeError::Broker(error)) => {
                            crate::BrokerRejection::Refused(error)
                        }
                        other => crate::BrokerRejection::Unavailable(other.to_string()),
                    })
            }
        }

        fn deliverable(
            &self,
            _namespace: &NamespaceName,
            _entity: &EntityPath,
        ) -> impl std::future::Future<Output = ()> + Send {
            std::future::pending()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_patch_value_is_invalid_field_and_leaves_the_copy_and_lock() {
        let owner = server::Broker::spawn(server::LocalProposer::new(
            domain::StateMachine::new(storage::MemoryStore::default()),
            server::ManualClock::at(1_000),
        ));
        let broker = RealBroker(owner.handle());
        let namespace = NamespaceName::new("tenant").expect("valid namespace");
        let entity = EntityPath::new("orders").expect("valid entity");
        let submit = |kind| {
            owner
                .handle()
                .submit_blocking(namespace.clone(), entity.clone(), kind)
                .expect("the setup command commits")
        };
        submit(CommandKind::CreateQueue {
            config: domain::QueueConfig::default(),
        });
        let original = amqp::Message::builder()
            .application_properties(
                amqp::ApplicationProperties::builder()
                    .insert("stage", "received")
                    .build(),
            )
            .body(Body::Data(vec![b"kept".to_vec().into()]))
            .build();
        submit(CommandKind::SendContent {
            content: domain::MessageContent::Amqp(
                amqp::encode_message(&original).expect("the original encodes"),
            ),
        });
        let CommandOutcome::Received(Some(delivery)) = submit(CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        }) else {
            panic!("the message was locked")
        };
        let token = delivery.lock.expect("a peek lock").token;
        let link = "receiver-link";
        let management = ConnectionManagement::new();
        management
            .register_delivery(
                link,
                entity.clone(),
                delivery.sequence,
                token,
                crate::broker::ReceivingAuthority::Ordinary(
                    broker
                        .0
                        .bind_entity_blocking(namespace.clone(), entity.clone())
                        .unwrap(),
                ),
            )
            .await;
        let peek = || {
            submit(CommandKind::Peek {
                from_sequence: delivery.sequence,
                max_messages: 1,
                session: None,
            })
        };
        let before = peek();
        let request = |properties: OrderedMap<Value, Value>| Message {
            application_properties: Some(
                amqp::ApplicationProperties::builder()
                    .insert(ASSOCIATED_LINK_NAME_PROPERTY, link)
                    .build(),
            ),
            body: body([
                (
                    crate::LOCK_TOKENS,
                    Value::Array(Array::from(vec![Value::Uuid(lock_uuid(token))])),
                ),
                (DISPOSITION_STATUS, Value::String(String::from("abandoned"))),
                (PROPERTIES_TO_MODIFY, Value::Map(properties)),
            ]),
            ..Message::default()
        };
        let one = |value: Value| {
            let mut properties = OrderedMap::new();
            properties.insert(
                Value::String(String::from("stage")),
                Value::String(String::from("patched")),
            );
            properties.insert(Value::String(String::from("refused")), value);
            properties
        };

        for (refused, why) in [
            // Inside the size headroom, but larger than any filterable property
            // value may be: the broker's content checks refuse it.
            (
                Value::Binary(vec![0_u8; 300 * 1024].into()),
                "domain content refusal",
            ),
            // A shape the AMQP codec cannot encode as one received value.
            (
                Value::Array(Array::from(vec![Value::String(String::from("café"))])),
                "protocol patch refusal",
            ),
        ] {
            let response = update_disposition(
                &request(one(refused)),
                MessageId::Ulong(1),
                None,
                &namespace,
                &entity,
                &broker,
                &management,
            )
            .await;
            assert_eq!(
                response.status_code, 400,
                "{why}: {}",
                response.status_description
            );
            assert_eq!(
                response.error_condition,
                Some(crate::INVALID_FIELD),
                "{why}"
            );
            assert_eq!(peek(), before, "{why}: the copy and its lock are unchanged");
            assert!(
                management
                    .managed_delivery(&entity, Some(link), token)
                    .await
                    .is_some(),
                "{why}: the lock stays registered"
            );
        }

        // The lock is still live: an unpatched abandon settles it.
        let response = update_disposition(
            &request(OrderedMap::new()),
            MessageId::Ulong(2),
            None,
            &namespace,
            &entity,
            &broker,
            &management,
        )
        .await;
        assert_eq!(response.status_code, 200, "{}", response.status_description);
        let CommandOutcome::Received(Some(redelivered)) = submit(CommandKind::Receive {
            mode: ReceiveMode::PeekLock,
            lock_duration_millis: None,
            session: None,
        }) else {
            panic!("the abandoned message comes round again")
        };
        assert_eq!(
            redelivered
                .envelope
                .map(|envelope| envelope.overlay().to_vec()),
            Some(Vec::new()),
            "no refused patch reached the copy"
        );
    }
}
