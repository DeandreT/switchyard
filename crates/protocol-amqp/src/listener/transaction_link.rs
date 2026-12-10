//! AMQP link handling for the explicitly installed local coordinator.

use std::sync::Arc;

use amqp::{
    Accepted, AmqpError, Body, Delivery, EngineError, Error, ErrorCondition, Outcome, Receiver,
    Rejected, Symbol,
    transaction::{Control, Declared, TransactionalState},
};
use auth::Permission;
use domain::{
    EntityBinding, EntityBindingKind, MAX_TRANSACTION_SEND_BYTES, TransactionOperation,
    TransactionTargetRole, validate_transaction_amqp_bytes,
};
use futures_util::FutureExt;
use tokio::time::Instant;

use crate::{
    Broker, BrokerRejection,
    authorization::ConnectionAuthorization,
    transaction::{Discharge, DischargePlan, Refusal, Registry},
};

use super::{
    ConnectionRetirementRequest, error_for, rejection_error, session_custody::LeafResult,
    unauthorized_error,
};

pub(super) const CONTROL_MESSAGE_BYTES: u64 = 4096;

pub(crate) fn refusal_error(refusal: &Refusal) -> Error {
    let condition = match refusal {
        Refusal::Unknown | Refusal::Reused => "amqp:transaction:unknown-id",
        Refusal::Expired => "amqp:transaction:timeout",
        Refusal::Rollback | Refusal::Scope => "amqp:transaction:rollback",
        Refusal::Busy => "amqp:illegal-state",
        Refusal::Capacity => "amqp:resource-limit-exceeded",
        Refusal::InvalidOperation => "amqp:invalid-field",
        Refusal::Unauthorized => return unauthorized_error(refusal.to_string()),
        Refusal::Broker(error) => return rejection_error(error),
    };
    Error::new(
        ErrorCondition::Custom(Symbol::from(condition)),
        refusal.to_string(),
        None,
    )
}

/// Non-fallback rejection mapping for transactional on-link `Complete`.
///
/// Known active-transaction operation failures (including stale bindings and
/// missing/ineligible targets) report `amqp:transaction:rollback` rather than
/// `amqp:not-found`, preventing SDK fallback to management `update-disposition`.
pub(super) fn complete_refusal_error(refusal: &Refusal) -> Error {
    let condition = match refusal {
        Refusal::Unknown | Refusal::Reused => "amqp:transaction:unknown-id",
        Refusal::Expired => "amqp:transaction:timeout",
        Refusal::Unauthorized | Refusal::Broker(BrokerRejection::PolicyDenied) => {
            return unauthorized_error(refusal.to_string());
        }
        #[cfg(feature = "workload-tls")]
        Refusal::Broker(BrokerRejection::AuthorizationExpired) => {
            return unauthorized_error(refusal.to_string());
        }
        Refusal::Broker(
            rejection @ (BrokerRejection::QuorumUnavailable
            | BrokerRejection::RequestRetired
            | BrokerRejection::Unavailable(_)
            | BrokerRejection::MutationOutcomeUnknown),
        ) => return rejection_error(rejection),
        Refusal::Busy => "amqp:illegal-state",
        Refusal::Capacity => "amqp:resource-limit-exceeded",
        Refusal::Rollback
        | Refusal::Scope
        | Refusal::InvalidOperation
        | Refusal::Broker(BrokerRejection::Refused(_) | BrokerRejection::InvalidRequest(_)) => {
            "amqp:transaction:rollback"
        }
    };
    Error::new(
        ErrorCondition::Custom(Symbol::from(condition)),
        refusal.to_string(),
        None,
    )
}

pub(super) async fn serve_coordinator<B: Broker>(
    mut receiver: Receiver,
    broker: B,
    registry: Arc<Registry>,
    authorization: Arc<ConnectionAuthorization>,
    retirement: Option<ConnectionRetirementRequest>,
) -> LeafResult {
    let controller = registry.controller()?;
    let detached = receiver.on_detach_owned();
    tokio::pin!(detached);
    loop {
        let delivery = tokio::select! {
            biased;
            () = &mut detached => return Ok(()),
            delivery = receiver.recv() => delivery,
        };
        let delivery = match delivery {
            Ok(delivery) => delivery,
            Err(EngineError::RemoteDetached | EngineError::RemoteClosed | EngineError::Stopped) => {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let authorized = tokio::select! {
            biased;
            () = &mut detached => return Ok(()),
            authorized = authorization.has_valid_grant() => authorized,
        };
        if registry.is_closed()
            || retirement
                .as_ref()
                .is_some_and(ConnectionRetirementRequest::is_requested)
        {
            return Ok(());
        }
        if delivery.premature_discharge() {
            drop(controller);
            return match receiver
                .close_with_error(refusal_error(&Refusal::Rollback))
                .await
            {
                Ok(())
                | Err(
                    EngineError::RemoteDetached | EngineError::RemoteClosed | EngineError::Stopped,
                ) => Ok(()),
                Err(error) => Err(error.into()),
            };
        }
        let result = if delivery.is_settled() {
            receiver
                .close_with_error(error_for(
                    AmqpError::IllegalState,
                    "a coordinator command must be unsettled".into(),
                ))
                .await
        } else if !authorized {
            receiver
                .reject(&delivery, Some(refusal_error(&Refusal::Unauthorized)))
                .await
        } else {
            let control = match &delivery.message().body {
                Body::Value(body)
                    if delivery.transaction().is_none()
                        && delivery.message_format() == 0
                        && delivery.encoded_message().len() as u64 <= CONTROL_MESSAGE_BYTES =>
                {
                    Control::from_value(body.clone())
                }
                _ => Err(std::io::Error::other(
                    "expected a bounded, ordinary coordinator command",
                )),
            };
            match control {
                Ok(Control::Declare) => match controller.declare(Instant::now()) {
                    Ok(id) => receiver.settle_declared(&delivery, Declared { id }).await,
                    Err(refusal) => {
                        receiver
                            .reject(&delivery, Some(refusal_error(&refusal)))
                            .await
                    }
                },
                Ok(Control::Discharge { id, fail }) => {
                    let result = discharge(
                        controller.discharge(&id, fail, Instant::now()),
                        &broker,
                        &registry,
                        &authorization,
                        &receiver,
                        retirement.as_ref(),
                    )
                    .await;
                    match result {
                        Ok(()) => receiver.accept(&delivery).await,
                        Err(refusal) => {
                            let wire_error = match &refusal {
                                Refusal::Broker(
                                    BrokerRejection::Refused(_)
                                    | BrokerRejection::InvalidRequest(_),
                                ) => Error::new(
                                    ErrorCondition::Custom(Symbol::from(
                                        "amqp:transaction:rollback",
                                    )),
                                    refusal.to_string(),
                                    None,
                                ),
                                _ => refusal_error(&refusal),
                            };
                            receiver.reject(&delivery, Some(wire_error)).await
                        }
                    }
                }
                Err(error) => {
                    receiver
                        .reject(
                            &delivery,
                            Some(error_for(AmqpError::InvalidField, error.to_string())),
                        )
                        .await
                }
            }
        };
        match result {
            Ok(()) if !delivery.is_settled() => {}
            Ok(())
            | Err(EngineError::RemoteDetached | EngineError::RemoteClosed | EngineError::Stopped) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn discharge<B: Broker>(
    plan: Result<Discharge<'_>, Refusal>,
    broker: &B,
    registry: &Registry,
    authorization: &ConnectionAuthorization,
    receiver: &Receiver,
    retirement: Option<&ConnectionRetirementRequest>,
) -> Result<(), Refusal> {
    let Discharge::Apply {
        plan,
        original,
        deadline,
    } = plan?
    else {
        return Ok(());
    };
    match &plan {
        DischargePlan::LocalQueue {
            transaction,
            needs_send,
            needs_listen,
        } => {
            let path = transaction.binding().target().as_str();
            for (required, permission) in [
                (*needs_send, Permission::Send),
                (*needs_listen, Permission::Listen),
            ] {
                if required
                    && authorization
                        .authorize_entity(path, permission)
                        .await
                        .is_err()
                {
                    return original.finish(Err(Refusal::Unauthorized));
                }
            }
        }
        DischargePlan::PlacementGroup { permissions, .. } => {
            // One bounded authorization check of every explicit send target
            // (Send) and every explicit completion target (Listen) against the
            // currently valid grant/identity before submission. Topic fanout
            // inherits topic Send and never requires direct child grants.
            for (entity, needs_send, needs_listen) in permissions {
                let path = entity.as_str();
                for (required, permission) in [
                    (*needs_send, Permission::Send),
                    (*needs_listen, Permission::Listen),
                ] {
                    if required
                        && authorization
                            .authorize_entity(path, permission)
                            .await
                            .is_err()
                    {
                        return original.finish(Err(Refusal::Unauthorized));
                    }
                }
            }
        }
    }
    if Instant::now() >= deadline {
        return original.finish(Err(Refusal::Expired));
    }
    if registry.is_closed()
        || retirement.is_some_and(ConnectionRetirementRequest::is_requested)
        || receiver.on_detach_owned().now_or_never().is_some()
    {
        return original.finish(Err(Refusal::Rollback));
    }
    // Once begun, this is the one original submission. The session family
    // joins this coordinator leaf after native retirement, even if the reply
    // can no longer be sent. No transport wait races the owner's result.
    let submitted = match plan {
        DischargePlan::LocalQueue { transaction, .. } => {
            broker.submit_queue_transaction(transaction).await
        }
        DischargePlan::PlacementGroup { transaction, .. } => {
            broker
                .submit_placement_group_transaction(transaction, deadline)
                .await
        }
    };
    original.finish(submitted.map_err(Refusal::from))
}

pub(super) async fn stage_send<B: Broker>(
    receiver: &Receiver,
    delivery: &Delivery,
    binding: &EntityBinding,
    has_transfer_destination: bool,
    registry: Option<&Registry>,
    state: &TransactionalState,
    broker: &B,
) -> Result<(), EngineError> {
    let operation = if has_transfer_destination
        || delivery.is_settled()
        || delivery.message_format() != 0
        || state.outcome.is_some()
    {
        Err(Refusal::InvalidOperation)
    } else if delivery.encoded_message().len() > MAX_TRANSACTION_SEND_BYTES {
        Err(Refusal::Capacity)
    } else if let Err(error) = validate_transaction_amqp_bytes(delivery.encoded_message()) {
        match error {
            domain::TransactionError::UnsupportedAmqp { .. } => Err(Refusal::InvalidOperation),
            domain::TransactionError::Operation { source, .. } => {
                Err(BrokerRejection::Refused(source).into())
            }
            _ => Err(Refusal::InvalidOperation),
        }
    } else if let Some(placement) = registry.and_then(Registry::placement) {
        let role = match binding.kind() {
            EntityBindingKind::Queue => Ok(TransactionTargetRole::QueueSend),
            EntityBindingKind::Topic => Ok(TransactionTargetRole::TopicPublish),
            EntityBindingKind::Subscription => Err(Refusal::Scope),
        };
        match role.and_then(|role| {
            if binding.target() != binding.owner() || binding.target().is_dead_letter_queue() {
                return Err(Refusal::Scope);
            }
            let authority = placement
                .bind_authority(binding.clone())
                .map_err(|_| Refusal::Scope)?;
            Ok((authority, role))
        }) {
            Ok((authority, role)) => {
                match broker.validate_transaction_target(authority, role).await {
                    Ok(()) => Ok(TransactionOperation::SendAmqp {
                        bytes: delivery.encoded_message().to_vec(),
                    }),
                    Err(error) => Err(error.into()),
                }
            }
            Err(refusal) => Err(refusal),
        }
    } else if registry.is_some() {
        if let Err(error) = broker
            .validate_queue_transaction_binding(binding.clone())
            .await
        {
            Err(error.into())
        } else {
            Ok(TransactionOperation::SendAmqp {
                bytes: delivery.encoded_message().to_vec(),
            })
        }
    } else {
        Err(Refusal::Unknown)
    };
    if receiver.on_detach_owned().now_or_never().is_some() {
        return Err(EngineError::RemoteDetached);
    }
    let result = registry
        .ok_or(Refusal::Unknown)
        .and_then(|registry| registry.stage(&state.id, binding.clone(), operation, Instant::now()));
    if delivery.is_settled() {
        return receiver
            .close_with_error(refusal_error(&Refusal::InvalidOperation))
            .await;
    }
    receiver
        .settle_transaction(
            delivery,
            TransactionalState {
                id: state.id.clone(),
                outcome: Some(staged_outcome(result)),
            },
        )
        .await
}

pub(super) fn staged_outcome(result: Result<(), Refusal>) -> Outcome {
    match result {
        Ok(()) => Outcome::Accepted(Accepted),
        Err(refusal) => Outcome::Rejected(Rejected {
            error: Some(refusal_error(&refusal)),
        }),
    }
}

pub(super) fn staged_complete_outcome(result: Result<(), Refusal>) -> Outcome {
    match result {
        Ok(()) => Outcome::Accepted(Accepted),
        Err(refusal) => Outcome::Rejected(Rejected {
            error: Some(complete_refusal_error(&refusal)),
        }),
    }
}

#[cfg(test)]
mod tests {
    use domain::BrokerError;

    use super::*;

    #[test]
    fn transactional_complete_refusals_never_emit_amqp_not_found() {
        let cases = [
            (
                Refusal::Broker(BrokerRejection::Refused(BrokerError::StaleEntityBinding)),
                "amqp:transaction:rollback",
            ),
            (
                Refusal::Broker(BrokerRejection::Refused(BrokerError::QueueNotFound)),
                "amqp:transaction:rollback",
            ),
            (
                Refusal::Broker(BrokerRejection::Refused(BrokerError::SubscriptionNotFound)),
                "amqp:transaction:rollback",
            ),
            (
                Refusal::Broker(BrokerRejection::Refused(
                    BrokerError::TransactionUnsupportedProfile,
                )),
                "amqp:transaction:rollback",
            ),
            (Refusal::Scope, "amqp:transaction:rollback"),
            (Refusal::InvalidOperation, "amqp:transaction:rollback"),
            (Refusal::Rollback, "amqp:transaction:rollback"),
            (Refusal::Unknown, "amqp:transaction:unknown-id"),
            (Refusal::Expired, "amqp:transaction:timeout"),
            (Refusal::Busy, "amqp:illegal-state"),
            (Refusal::Capacity, "amqp:resource-limit-exceeded"),
            (Refusal::Unauthorized, "amqp:unauthorized-access"),
            (
                Refusal::Broker(BrokerRejection::PolicyDenied),
                "amqp:unauthorized-access",
            ),
            (
                Refusal::Broker(BrokerRejection::QuorumUnavailable),
                crate::RESOURCE_LOCKED,
            ),
            (
                Refusal::Broker(BrokerRejection::RequestRetired),
                crate::RESOURCE_LOCKED,
            ),
            (
                Refusal::Broker(BrokerRejection::Unavailable("transient".into())),
                crate::RESOURCE_LOCKED,
            ),
            (
                Refusal::Broker(BrokerRejection::MutationOutcomeUnknown),
                crate::INTERNAL_ERROR,
            ),
        ];
        for (refusal, expected) in cases {
            let error = complete_refusal_error(&refusal);
            let symbol = error.condition.as_symbol();
            let condition = symbol.as_str();
            assert_ne!(
                condition,
                crate::NOT_FOUND,
                "must never trigger SDK fallback"
            );
            assert_eq!(condition, expected);
        }
    }
}
