//! AMQP link handling for the explicitly installed local coordinator.

use std::sync::Arc;

use amqp::{
    Accepted, AmqpError, Body, Delivery, EngineError, Error, ErrorCondition, Outcome, Receiver,
    Rejected, Symbol,
    transaction::{Control, Declared, TransactionalState},
};
use auth::Permission;
use domain::{EntityBinding, MAX_TRANSACTION_SEND_BYTES, TransactionOperation};
use futures_util::FutureExt;
use tokio::time::Instant;

use crate::{
    Broker, BrokerRejection,
    authorization::ConnectionAuthorization,
    transaction::{Discharge, Refusal, Registry},
};

use super::{
    ConnectionRetirementRequest, error_for, rejection_error, session_custody::LeafResult,
    unauthorized_error,
};

pub(super) const CONTROL_MESSAGE_BYTES: u64 = 4096;

pub(super) fn refusal_error(refusal: &Refusal) -> Error {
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
        transaction,
        original,
        deadline,
        needs_send,
        needs_listen,
    } = plan?
    else {
        return Ok(());
    };
    let path = transaction.binding().target().as_str();
    for (required, permission) in [
        (needs_send, Permission::Send),
        (needs_listen, Permission::Listen),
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
    original.finish(
        broker
            .submit_queue_transaction(transaction)
            .await
            .map_err(Refusal::from),
    )
}

pub(super) async fn stage_send<B: Broker>(
    receiver: &Receiver,
    delivery: &Delivery,
    binding: &EntityBinding,
    registry: Option<&Registry>,
    state: &TransactionalState,
    broker: &B,
) -> Result<(), EngineError> {
    let operation =
        if delivery.is_settled() || delivery.message_format() != 0 || state.outcome.is_some() {
            Err(Refusal::InvalidOperation)
        } else if delivery.encoded_message().len() > MAX_TRANSACTION_SEND_BYTES {
            Err(Refusal::Capacity)
        } else if let Err(error) = broker
            .validate_queue_transaction_binding(binding.clone())
            .await
        {
            Err(error.into())
        } else {
            Ok(TransactionOperation::SendAmqp {
                bytes: delivery.encoded_message().to_vec(),
            })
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
