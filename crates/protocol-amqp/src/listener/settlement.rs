//! Receiving-link delivery and settlement.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use amqp::{
    AmqpError, DeliveryConfirmation, DeliveryState, DeliveryTag, EngineError, Fields, Outcome,
    PendingDelivery, Sender,
};
use domain::{
    CommandKind, CommandOutcome, Delivery, EntityBindingKind, EntityPath, LockToken, NamespaceName,
    ReceiveMode, SessionHold, TransactionOperation, TransactionTargetRole,
};
use futures_util::FutureExt;
use serde_amqp::{Value, primitives::Symbol};
use tokio::sync::watch;
use tracing::{Instrument, debug, warn};

use crate::{
    Broker, BrokerRejection,
    management::{ConnectionManagement, DeliveryRegistration},
};

use super::{
    ConnectionRetirementRequest, LinkAuthorization, ReceivingLinkProtocol, error_for,
    rejection_error,
    transaction_link::{
        complete_refusal_error, refusal_error, staged_complete_outcome, staged_outcome,
    },
    unauthorized_error,
};
use crate::transaction::{Refusal, Registry};

#[cfg(test)]
mod attachment_handoff_tests;
mod custody;
#[cfg(test)]
mod delivery_owner_tests;
#[cfg(test)]
mod ingress_tests;
mod intake;
mod pending_transfer;
#[cfg(test)]
mod receiving_custody_tests;
#[cfg(test)]
mod test_support;
mod workers;
use custody::{OriginalCleanup, ReceivingCustody};
use intake::ReceiveIntake;
use pending_transfer::PendingTransfer;
#[cfg(test)]
use workers::SettlementWorkers;

/// How long a receiving link waits on a wakeup before asking the broker anyway.
///
/// The wakeup is the mechanism; this is the net under it. A notification can be
/// lost when several links wait on one entity, so a waiter re-asks on a coarse
/// interval rather than trusting the signal absolutely.
const EMPTY_QUEUE_FALLBACK: Duration = Duration::from_secs(3);

/// Bounds broker locks retained by one link even when the peer grants a very
/// large credit window and delays every disposition.
const MAX_IN_FLIGHT_DELIVERIES: usize = 32;
static RECEIVE_ATTEMPTS: AtomicU64 = AtomicU64::new(0);

struct SettlementCompletion {
    registration: Option<DeliveryRegistration>,
    result: Result<(), SettlementFailure>,
}

#[derive(Clone)]
struct SettlementContext<B> {
    authority: crate::broker::ReceivingAuthority,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    authorization: Option<LinkAuthorization>,
    management: std::sync::Arc<ConnectionManagement>,
}

enum SettlementFailure {
    Unauthorized,
    Engine(EngineError),
    Protocol(crate::ProtocolError),
    Transaction(amqp::Error),
}

enum PumpExit {
    Clean,
    Unauthorized,
    Broker(BrokerRejection),
    Transaction(amqp::Error),
    /// The next delivery's rendered size exceeds the peer's link limit.
    MessageSizeExceeded {
        size: u64,
        maximum: u64,
    },
    Engine(EngineError),
    Protocol(crate::ProtocolError),
}

/// Drives a link the client receives on with bounded, credit-driven concurrency.
///
/// A broker delivery is fetched only after the preceding transfer consumed
/// remote credit and reached the wire. Once started, its remote disposition is
/// independent: several peek locks may remain outstanding and settle in any
/// order without stalling new credit.
#[cfg(test)]
pub(super) async fn serve_receiving_client<B: Broker>(
    sender: Sender,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    mode: ReceiveMode,
    session: Option<SessionHold>,
    protocol: ReceivingLinkProtocol,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let entry =
        prepare_receiving_entry(&sender, namespace, entity, broker, mode, session, protocol);
    serve_receiving_entry(sender, entry).await
}

pub(super) struct PreparedReceivingEntry<B> {
    retirement: Option<ConnectionRetirementRequest>,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    mode: ReceiveMode,
    session: Option<SessionHold>,
    authorization: Option<LinkAuthorization>,
    management: std::sync::Arc<ConnectionManagement>,
    link_name: String,
    context: SettlementContext<B>,
    custody: ReceivingCustody<'static, B>,
    detached: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
}

impl<B> PreparedReceivingEntry<B> {
    pub(super) fn with_retirement(
        mut self,
        retirement: Option<ConnectionRetirementRequest>,
    ) -> Self {
        self.retirement = retirement;
        self
    }
}

/// Prepare every callback/allocation-prone receiving-entry field before the
/// attachment owner transfers its ready Sender and exact session grant.
pub(super) fn prepare_receiving_entry<B: Broker>(
    sender: &Sender,
    namespace: NamespaceName,
    entity: EntityPath,
    broker: B,
    mode: ReceiveMode,
    session: Option<SessionHold>,
    protocol: ReceivingLinkProtocol,
) -> PreparedReceivingEntry<B> {
    let ReceivingLinkProtocol {
        authority,
        authorization,
        management,
        session_registration,
    } = protocol;
    let link_name = sender.name().to_owned();
    let settlement_context = SettlementContext {
        authority,
        namespace: namespace.clone(),
        entity: entity.clone(),
        broker: broker.clone(),
        authorization: authorization.clone(),
        management: management.clone(),
    };
    let custody = ReceivingCustody::new(&settlement_context, session.clone(), session_registration);
    let detached = Box::pin(sender.on_detach_owned());
    PreparedReceivingEntry {
        retirement: None,
        namespace,
        entity,
        broker,
        mode,
        session,
        authorization,
        management,
        link_name,
        context: settlement_context,
        custody,
        detached,
    }
}

pub(super) async fn serve_receiving_entry<B: Broker>(
    sender: Sender,
    entry: PreparedReceivingEntry<B>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let PreparedReceivingEntry {
        retirement,
        namespace,
        entity,
        broker,
        mode,
        session,
        authorization,
        management,
        link_name,
        context: settlement_context,
        custody,
        mut detached,
    } = entry;
    // A receive-and-delete is irreversible, so against a peer with a size
    // limit it is staged: lock, measure the rendered transfer, then delete.
    let staged_mode = match mode {
        ReceiveMode::ReceiveAndDelete if sender.max_message_size().is_some() => {
            ReceiveMode::PeekLock
        }
        mode => mode,
    };
    let trace_receive = mode == ReceiveMode::PeekLock
        && session.is_none()
        && tracing::enabled!(target: "switchyard_receipt", tracing::Level::DEBUG)
        && std::env::var("SWITCHYARD_TRACE_RECEIVE_LINK").is_ok_and(|name| name == link_name);
    let mut custody = custody.into_borrowed().with_retirement(retirement.as_ref());

    // The pump borrows custody: unwinding it cannot drop admitted originals.
    let pumped = std::panic::AssertUnwindSafe(observe_pump(async {
    let ReceivingCustody {
        workers: in_flight, intake, received, transfer, transferred,
        transfer_registration, transfer_context, registrations: registered_deliveries,
        credit_release, ..
    } = &mut custody;
    'pump: loop {
        if in_flight.len() == MAX_IN_FLIGHT_DELIVERIES {
            tokio::select! {
                biased;
                () = wait_until_link_unauthorized(authorization.as_ref()), if authorization.is_some() => {
                    break 'pump PumpExit::Unauthorized;
                }
                drain = sender.on_drain() => match drain {
                    Ok(request) => {
                        if let Err(error) = sender.drained(request).await {
                            break 'pump PumpExit::Engine(error);
                        }
                    }
                    Err(error) => break 'pump PumpExit::Engine(error),
                },
                completion = in_flight.next() => {
                    let completion = completion
                        .expect("a full in-flight set cannot end before yielding a completion");
                    if let Some(exit) = handle_completion(completion, registered_deliveries) {
                        break 'pump exit;
                    }
                }
            }
            continue;
        }

        // Reserve before touching broker state. In receive-and-delete mode the
        // following Receive is irreversible, so readiness alone is not enough:
        // a concurrent drain must not revoke the credit that will carry it.
        let reservation = {
            let credit = sender.on_credit();
            tokio::pin!(credit);
            loop {
                tokio::select! {
                    biased;
                    () = wait_until_link_unauthorized(authorization.as_ref()), if authorization.is_some() => {
                        break 'pump PumpExit::Unauthorized;
                    }
                    completion = in_flight.next(), if !in_flight.is_empty() => {
                        let completion = completion
                            .expect("a non-empty in-flight set must yield a completion");
                        if let Some(exit) = handle_completion(completion, registered_deliveries) {
                            break 'pump exit;
                        }
                    }
                    credit = &mut credit => match credit {
                        Ok(reservation) => break reservation,
                        Err(error) => break 'pump PumpExit::Engine(error),
                    },
                }
            }
        };

        // Authorization preparation is not the broker's first-poll frontier.
        if let Some(authorization) = authorization.as_ref() {
            let authorized = tokio::select! {
                biased;
                () = &mut detached => break 'pump PumpExit::Clean,
                authorized = authorization.ensure() => authorized,
            };
            if authorized.is_err() {
                break 'pump PumpExit::Unauthorized;
            }
        }
        let wakeup = broker.deliverable(&namespace, &entity);
        tokio::pin!(wakeup);
        let receive_control = crate::RequestControl::new();
        let receive_origin = receive_control.originated_at();
        let submit_control = receive_control.clone();
        let receive_future = {
            let authority = &settlement_context.authority;
            let broker = &broker;
            let namespace = &namespace;
            let entity = &entity;
            let session = &session;
            let link_name = &link_name;
            async move {
                let submit = authority.submit_with_control(
                    broker,
                    namespace.clone(),
                    entity.clone(),
                    CommandKind::Receive {
                        mode: staged_mode,
                        lock_duration_millis: None,
                        session: session.clone(),
                    },
                    submit_control,
                );
                if !trace_receive {
                    return submit.await;
                }
                let attempt = RECEIVE_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
                async {
                    debug!(target: "switchyard_receipt", "native Receive submitted");
                    let result = submit.await;
                    let outcome = match &result {
                        Ok(CommandOutcome::Received(Some(_))) => "delivery granted",
                        Ok(CommandOutcome::Received(None)) => "empty",
                        Ok(_) => "unexpected outcome",
                        Err(BrokerRejection::MutationOutcomeUnknown) => "unknown",
                        Err(BrokerRejection::QuorumUnavailable) => "unavailable",
                        Err(_) => "refused",
                    };
                    debug!(target: "switchyard_receipt", outcome, "native Receive returned");
                    result
                }
                .instrument(tracing::debug_span!(
                    target: "switchyard_receipt", "native_receive", link = %link_name, attempt
                ))
                .await
            }
        };
        *intake = Some(ReceiveIntake::with_control(
            reservation,
            receive_control,
            receive_future,
        ));
        {
            let original = intake.as_mut().expect("one reserved Receive attempt");
            loop {
                tokio::select! {
                    biased;
                    () = &mut detached => {
                        original.retire();
                        break 'pump PumpExit::Clean;
                    }
                    () = wait_until_link_unauthorized(authorization.as_ref()), if authorization.is_some() => {
                        original.retire();
                        break 'pump PumpExit::Unauthorized;
                    }
                    completion = in_flight.next(), if !in_flight.is_empty() => {
                        let completion = completion
                            .expect("a non-empty in-flight set must yield a completion");
                        if let Some(exit) = handle_completion(completion, registered_deliveries) {
                            break 'pump exit;
                        }
                    }
                    _ = original.observe() => break,
                }
            }
        }
        *received = intake
            .as_mut()
            .expect("one reserved Receive attempt")
            .take_packet();
        #[cfg(test)]
        custody::pump_checkpoint(custody::PanicFrontier::ReceivePacket);
        let packet = received.as_ref().expect("the observed Receive owns a packet");
        let fetched = packet.result.as_ref().expect("active Receive was not retired").clone();
        let mut delivery = match received_delivery(fetched) {
            Ok(Some(delivery)) => delivery,
            Ok(None) => {
                let packet = received.take().expect("retained empty Receive packet");
                *credit_release = Some(OriginalCleanup::new(packet.reservation.release()));
                *intake = None;
                let original = credit_release.as_mut().expect("retained original credit release");
                original.finish().await;
                if let Some(payload) = original.take_panic() { std::panic::resume_unwind(payload); }
                if let Some(Err(error)) = original.take_result() {
                    break 'pump PumpExit::Engine(error);
                }
                *credit_release = None;
                let fallback = tokio::time::sleep(EMPTY_QUEUE_FALLBACK);
                tokio::pin!(fallback);
                loop {
                    tokio::select! {
                        biased;
                        () = wait_until_link_unauthorized(authorization.as_ref()), if authorization.is_some() => {
                            break 'pump PumpExit::Unauthorized;
                        }
                        completion = in_flight.next(), if !in_flight.is_empty() => {
                            let completion = completion
                                .expect("a non-empty in-flight set must yield a completion");
                            if let Some(exit) = handle_completion(completion, registered_deliveries) {
                                break 'pump exit;
                            }
                        }
                        drain = sender.on_drain() => match drain {
                            Ok(request) => {
                                if let Err(error) = sender.drained(request).await {
                                    break 'pump PumpExit::Engine(error);
                                }
                                break;
                            }
                            Err(error) => break 'pump PumpExit::Engine(error),
                        },
                        () = &mut wakeup => break,
                        () = &mut fallback => break,
                    }
                }
                continue 'pump;
            }
            Err(rejection) => {
                break 'pump PumpExit::Broker(rejection);
            }
        };

        // A staged receive-and-delete renders as the lock-free delivery it becomes.
        let staged_lock = if staged_mode == mode { None } else { delivery.lock.take() };
        debug_assert_eq!(staged_lock.is_some(), staged_mode != mode);
        // Azure sets DeadLetterSource only after a DLQ message has been
        // auto-forwarded to another entity, not while it is drained directly.
        let message = match crate::message::write_delivery_from(&delivery, None) {
            Ok(message) => message,
            Err(error) => break 'pump PumpExit::Protocol(error),
        };
        // Refuse before anything irreversible. The lock stays to expire: a
        // dead-lettered copy would render just as large, and abandoning would
        // redeliver at once to the same peer.
        match sender.check_message_size(&message) {
            Ok(()) => {}
            Err(EngineError::MessageSizeExceeded { size, maximum }) => {
                debug!(sequence = %delivery.sequence, size, maximum, "delivery exceeds the link's max-message-size");
                break 'pump PumpExit::MessageSizeExceeded { size, maximum };
            }
            Err(error) => break 'pump PumpExit::Engine(error),
        }
        if let Some(lock) = staged_lock {
            let completed = crate::broker::submit_delivery_with_control(
                &broker,
                settlement_context.authority.binding(),
                CommandKind::Complete { sequence: delivery.sequence, lock_token: lock.token },
                session.as_ref(),
                crate::RequestControl::from_origin(receive_origin, None),
            )
            .await;
            match completed {
                Ok(CommandOutcome::Completed) => {}
                Ok(other) => {
                    break 'pump PumpExit::Broker(BrokerRejection::Unavailable(format!(
                        "deleting a measured receive-and-delete produced an unexpected outcome: {other:?}"
                    )));
                }
                Err(rejection) => break 'pump PumpExit::Broker(rejection),
            }
        }
        let lock_token = delivery.lock.map(|lock| lock.token);
        *transfer_registration = if let Some(lock) = delivery.lock {
            let registration = management
                .register_received_delivery(
                    &link_name,
                    entity.clone(),
                    delivery.sequence,
                    lock.token,
                    settlement_context.authority.binding(),
                    session.clone(),
                )
                .await;
            registered_deliveries.push(registration.clone());
            Some(registration)
        } else {
            None
        };
        let delivery_tag = match lock_token {
            Some(token) => lock_delivery_tag(token),
            None => sequence_delivery_tag(delivery.sequence),
        };

        // Prepare the only worker context while the Receive packet and receipt
        // remain owned. A failing broker clone cannot lose a ready transfer or
        // be retried by late adoption during cleanup.
        debug_assert!(transfer_context.is_none());
        *transfer_context = Some(settlement_context.clone());

        // `send_pending` resolves only after this transfer consumed remote
        // credit and was written. Existing remote outcomes remain live while
        // it waits, so slow credit cannot serialize unrelated settlements.
        let packet = received.take().expect("retained Receive packet before native handoff");
        *transfer = Some(PendingTransfer::new(
            delivery,
            sender.send_pending_with_credit(packet.reservation, message, delivery_tag),
        ));
        *intake = None;
        {
            let original = transfer.as_mut().expect("one retained native start");
            loop {
                tokio::select! {
                    biased;
                    () = &mut detached => break 'pump PumpExit::Clean,
                    () = wait_until_link_unauthorized(authorization.as_ref()), if authorization.is_some() => {
                        break 'pump PumpExit::Unauthorized;
                    }
                    completion = in_flight.next(), if !in_flight.is_empty() => {
                        let completion = completion
                            .expect("a non-empty in-flight set must yield a completion");
                        if let Some(exit) = handle_completion(completion, registered_deliveries) {
                            break 'pump exit;
                        }
                    }
                    _ = original.observe() => break,
                }
            }
        }
        *transferred = transfer
            .as_mut()
            .expect("one retained native start")
            .take_packet();
        #[cfg(test)]
        custody::pump_checkpoint(custody::PanicFrontier::TransferPacket);
        let packet = transferred.as_ref().expect("the observed native start owns a packet");
        debug_assert!(packet.started && !packet.retired);
        if let Some(Err(error)) = packet.result.as_ref() {
                debug!(sequence = %packet.delivery.sequence, %error, "native start failed after broker delivery");
                let packet = transferred.take().expect("retained failed native packet");
                let Err(error) = packet.result.expect("failed native result") else { unreachable!() };
                *transfer = None;
                break 'pump PumpExit::Engine(error);
        }
        let worker_context = transfer_context.take().expect("prepared native handoff context");
        let packet = transferred.take().expect("retained successful native packet");
        *transfer = None;
        let Ok(pending) = packet.result.expect("active native start was not retired") else { unreachable!() };
        let delivery = packet.delivery;
        let registration = transfer_registration.take();
        let retirement = in_flight.subscribe();
        in_flight.spawn(
            registration.clone(),
            settle_started_delivery(
                pending,
                delivery,
                registration,
                worker_context,
                retirement,
            ),
        );
    }
    })).catch_unwind().await;
    let exit = match pumped {
        Ok(exit) => Some(exit),
        Err(payload) => {
            custody.record_primary(payload);
            None
        }
    };

    let faulted = exit.is_none()
        || !custody.workers.failures().is_empty()
        || matches!(&exit, Some(PumpExit::Protocol(_)))
        || matches!(&exit, Some(PumpExit::Engine(error)) if !ends_only_the_link(error));
    if faulted && let Some(retirement) = retirement.as_ref() {
        retirement.request();
    }

    custody.finish(&settlement_context).await;
    if let Some(payload) = custody.take_panic() {
        std::panic::resume_unwind(payload);
    }
    let join_error = custody.workers.into_join_error();
    let exit = exit.expect("a panicked pump is reported after original cleanup");

    match exit {
        // The engine already answered a remote Detach before surfacing the
        // notification. Closing this stale endpoint after the asynchronous
        // lock/session cleanup could target a new link that reused its handle.
        PumpExit::Clean => match join_error {
            Some(error) => Err(error.into()),
            None => Ok(()),
        },
        PumpExit::Unauthorized => {
            // A processed original Detach wins over a new late auth Close.
            tokio::select! {
                biased;
                () = &mut detached => {}
                closed = sender.close_with_error(unauthorized_error(
                    "the link's authorization has expired",
                )) => closed?,
            }
            Ok(())
        }
        PumpExit::Broker(rejection) => {
            sender.close_with_error(rejection_error(&rejection)).await?;
            Ok(())
        }
        PumpExit::Transaction(error) => {
            tokio::select! {
                biased;
                () = &mut detached => {}
                closed = sender.close_with_error(error) => closed?,
            }
            Ok(())
        }
        PumpExit::MessageSizeExceeded { size, maximum } => {
            sender
                .close_with_error(amqp::Error::new(
                    amqp::ErrorCondition::Custom(Symbol::from(crate::MESSAGE_SIZE_EXCEEDED)),
                    format!(
                        "the {size}-byte message exceeds the link's {maximum}-byte max-message-size"
                    ),
                    None,
                ))
                .await?;
            Ok(())
        }
        PumpExit::Protocol(error) => {
            let _ = sender
                .close_with_error(error_for(AmqpError::InternalError, error.to_string()))
                .await;
            Err(error.into())
        }
        // The engine already detached a link whose delivery exceeded the peer's
        // limit; like a remote Detach, closing again could hit a reused handle.
        PumpExit::Engine(
            EngineError::RemoteClosed
            | EngineError::RemoteDetached
            | EngineError::Stopped
            | EngineError::MessageSizeExceeded { .. },
        ) => match join_error {
            Some(error) => Err(error.into()),
            None => Ok(()),
        },
        PumpExit::Engine(error) => {
            let _ = sender.close().await;
            Err(error.into())
        }
    }
}

/// An engine error that retires this link alone, never its connection.
fn ends_only_the_link(error: &EngineError) -> bool {
    matches!(
        error,
        EngineError::RemoteClosed
            | EngineError::RemoteDetached
            | EngineError::Stopped
            | EngineError::MessageSizeExceeded { .. }
    )
}

async fn observe_pump<F: std::future::Future>(pump: F) -> F::Output {
    #[cfg(test)]
    {
        tokio::pin!(pump);
        std::future::poll_fn(|context| {
            custody::pump_poll(context);
            pump.as_mut().poll(context)
        })
        .await
    }
    #[cfg(not(test))]
    {
        pump.await
    }
}

fn handle_completion(
    completion: SettlementCompletion,
    registered_deliveries: &mut Vec<DeliveryRegistration>,
) -> Option<PumpExit> {
    if let Some(registration) = completion.registration.as_ref() {
        registered_deliveries.retain(|retained| retained != registration);
    }
    match completion.result {
        Ok(()) => None,
        Err(SettlementFailure::Unauthorized) => Some(PumpExit::Unauthorized),
        Err(SettlementFailure::Engine(
            EngineError::RemoteClosed | EngineError::RemoteDetached | EngineError::Stopped,
        )) => Some(PumpExit::Clean),
        Err(SettlementFailure::Engine(error)) => Some(PumpExit::Engine(error)),
        Err(SettlementFailure::Protocol(error)) => Some(PumpExit::Protocol(error)),
        Err(SettlementFailure::Transaction(error)) => Some(PumpExit::Transaction(error)),
    }
}

async fn unregister_deliveries(
    management: &ConnectionManagement,
    registered_deliveries: &mut Vec<DeliveryRegistration>,
) {
    while let Some(registration) = registered_deliveries.last() {
        management.unregister_delivery(registration).await;
        registered_deliveries.pop();
    }
}

async fn wait_until_link_unauthorized(authorization: Option<&LinkAuthorization>) {
    match authorization {
        Some(authorization) => authorization.wait_until_unauthorized().await,
        None => std::future::pending().await,
    }
}

/// Frees the session a link held, so the next receiver need not wait out the
/// lock. Failure is survivable: expiry frees it anyway.
#[cfg(test)]
pub(super) async fn release_session<B: Broker>(
    broker: &B,
    namespace: &NamespaceName,
    entity: &EntityPath,
    session: Option<&SessionHold>,
) {
    let Some(hold) = session else { return };
    if let Err(rejection) = broker
        .submit(
            namespace.clone(),
            entity.clone(),
            CommandKind::ReleaseSession {
                session: hold.clone(),
            },
        )
        .await
    {
        debug!(session = %hold.session_id, %rejection, "session not released, leaving it to expire");
    }
}

fn received_delivery(
    result: intake::RawReceiveResult,
) -> Result<Option<Delivery>, BrokerRejection> {
    match result? {
        CommandOutcome::Received(delivery) => Ok(delivery),
        other => {
            // A receive that produced anything else means the broker and the
            // edge disagree about the command, which is not a client problem.
            Err(BrokerRejection::Unavailable(format!(
                "receive produced an unexpected outcome: {other:?}"
            )))
        }
    }
}

/// Awaits and applies one independently identified remote disposition.
///
/// The lock is already committed and the transfer is already on the wire. A
/// peer that never answers therefore costs a redelivery rather than a lost
/// message, without preventing later delivery identities from settling first.
async fn settle_started_delivery<B: Broker>(
    pending: PendingDelivery,
    delivery: Delivery,
    registration: Option<DeliveryRegistration>,
    context: SettlementContext<B>,
    mut retirement: watch::Receiver<bool>,
) -> Result<(), SettlementFailure> {
    let SettlementContext {
        authority,
        entity,
        broker,
        authorization,
        management,
        ..
    } = context;
    // Observe an already-ready disposition even when retirement is sticky;
    // only a genuinely unanswered transport wait can be discarded.
    let remote = tokio::select! {
        biased;
        remote = pending.delivery_state() => Some(remote),
        () = wait_for_retirement(&mut retirement) => None,
    };
    if let Some(registration) = registration.as_ref() {
        management.unregister_delivery(registration).await;
    }
    let Some(remote) = remote else { return Ok(()) };
    let amqp::ObservedDeliveryState {
        state,
        confirmation,
        work,
    } = remote.map_err(SettlementFailure::Engine)?;
    let settlement_control = crate::RequestControl::new();
    let authorized = match authorization.as_ref() {
        Some(authorization) => authorization.ensure().await.is_ok(),
        None => true,
    };
    if let DeliveryState::Transactional(mut state) = state {
        let binding = authority.binding();
        let placement = management
            .transactions
            .as_deref()
            .and_then(Registry::placement);
        let operation = match (delivery.lock, registration.as_ref(), &state.outcome) {
            _ if !authorized => Err(Refusal::Unauthorized),
            // In first mode or after a settled disposition the peer cannot
            // observe when staging finishes. Refuse the transaction instead
            // of racing an immediately following discharge.
            _ if confirmation.is_none() => Err(Refusal::InvalidOperation),
            (Some(lock), Some(registration), Some(Outcome::Accepted(_)))
                if registration.session().is_none()
                    && registration.lock_token() == lock.token
                    && registration.sequence() == delivery.sequence
                    && registration.binding() == binding
                    && registration.entity() == &entity =>
            {
                if let Some(placement) = placement {
                    let role = match binding.kind() {
                        EntityBindingKind::Queue => Ok(TransactionTargetRole::QueueSettle),
                        EntityBindingKind::Subscription => {
                            Ok(TransactionTargetRole::SubscriptionSettle)
                        }
                        EntityBindingKind::Topic => Err(Refusal::Scope),
                    };
                    match role.and_then(|role| {
                        if binding.target() != binding.owner()
                            || binding.target().is_dead_letter_queue()
                        {
                            return Err(Refusal::Scope);
                        }
                        let authority = placement
                            .bind_authority(binding.clone())
                            .map_err(|_| Refusal::Scope)?;
                        Ok((authority, role))
                    }) {
                        Ok((authority, role)) => broker
                            .validate_transaction_target(authority, role)
                            .await
                            .map_err(Refusal::from)
                            .map(|()| TransactionOperation::Complete {
                                binding: registration.binding().clone(),
                                sequence: delivery.sequence,
                                lock_token: lock.token,
                            }),
                        Err(refusal) => Err(refusal),
                    }
                } else if management.transactions.is_some() {
                    broker
                        .validate_queue_transaction_binding(binding.clone())
                        .await
                        .map_err(Refusal::from)
                        .map(|()| TransactionOperation::Complete {
                            binding: registration.binding().clone(),
                            sequence: delivery.sequence,
                            lock_token: lock.token,
                        })
                } else {
                    Err(Refusal::Unknown)
                }
            }
            _ => Err(Refusal::InvalidOperation),
        };
        if *retirement.borrow() {
            return Ok(());
        }
        let result = management
            .transactions
            .as_deref()
            .ok_or(Refusal::Unknown)
            .and_then(|registry: &Registry| {
                registry.stage(
                    &state.id,
                    binding.clone(),
                    operation,
                    tokio::time::Instant::now(),
                )
            });
        drop(work);
        if confirmation.is_none()
            && let Err(refusal) = &result
        {
            let error = if placement.is_some() {
                complete_refusal_error(refusal)
            } else {
                refusal_error(refusal)
            };
            return Err(SettlementFailure::Transaction(error));
        }
        state.outcome = Some(if placement.is_some() {
            staged_complete_outcome(result)
        } else {
            staged_outcome(result)
        });
        return confirm_if_needed(
            confirmation,
            DeliveryState::Transactional(state),
            &mut retirement,
        )
        .await;
    }
    let outcome = Outcome::try_from(state).map_err(|_| {
        SettlementFailure::Engine(EngineError::InvalidState(
            "ordinary delivery outcome required".into(),
        ))
    })?;

    if !authorized {
        confirm_if_needed(
            confirmation,
            DeliveryState::Rejected(amqp::Rejected {
                error: Some(unauthorized_error(
                    "the link's authorization expired before settlement committed",
                )),
            }),
            &mut retirement,
        )
        .await?;
        return Err(SettlementFailure::Unauthorized);
    }

    let Some(lock) = delivery.lock else {
        // Receive-and-delete is already durable. In receiver settle mode second
        // the peer still expects its outcome to be acknowledged, so echo the
        // state against this delivery's independent identity.
        return confirm_if_needed(
            confirmation,
            delivery_state_for_outcome(&outcome),
            &mut retirement,
        )
        .await;
    };
    let sequence = delivery.sequence;
    let (kind, expected) = match settlement_command(outcome, sequence, lock.token) {
        Ok(settlement) => settlement,
        Err(error) => {
            // Only a property change no peer could send fails here. The
            // message keeps its lock until it expires, unchanged.
            confirm_if_needed(
                confirmation,
                DeliveryState::Rejected(amqp::Rejected {
                    error: Some(error_for(AmqpError::InvalidField, error.to_string())),
                }),
                &mut retirement,
            )
            .await?;
            return Err(SettlementFailure::Protocol(error));
        }
    };

    // Service Bus treats the second-mode confirmation as the result of the
    // durable broker operation, not as an echo of the requested disposition.
    // A polled submission may already be queued, so retirement cannot cancel it.
    match crate::broker::submit_delivery_with_control(
        &broker,
        authority.binding(),
        kind,
        registration
            .as_ref()
            .and_then(DeliveryRegistration::session),
        settlement_control,
    )
    .await
    {
        Ok(outcome) if expected.matches(&outcome) => {
            confirm_if_needed(
                confirmation,
                DeliveryState::Accepted(amqp::Accepted),
                &mut retirement,
            )
            .await?
        }
        Ok(other) => {
            confirm_if_needed(
                confirmation,
                DeliveryState::Rejected(amqp::Rejected {
                    error: Some(error_for(
                        AmqpError::InternalError,
                        format!("settlement produced an unexpected outcome: {other:?}"),
                    )),
                }),
                &mut retirement,
            )
            .await?;
            warn!(%sequence, ?other, "settlement produced an unexpected broker outcome");
        }
        Err(rejection) => {
            confirm_if_needed(
                confirmation,
                DeliveryState::Rejected(amqp::Rejected {
                    error: Some(rejection_error(&rejection)),
                }),
                &mut retirement,
            )
            .await?;
            // A settlement that fails is not fatal to the link: the lock
            // expires and the message comes round again.
            warn!(%sequence, %rejection, "settlement failed, leaving the lock to expire");
        }
    }
    Ok(())
}

async fn confirm_if_needed(
    confirmation: Option<DeliveryConfirmation>,
    state: DeliveryState,
    retirement: &mut watch::Receiver<bool>,
) -> Result<(), SettlementFailure> {
    match confirmation {
        Some(confirmation) => tokio::select! {
            biased;
            () = wait_for_retirement(retirement) => Ok(()),
            result = confirmation.confirm(state) => result.map_err(SettlementFailure::Engine),
        },
        None => Ok(()),
    }
}

async fn wait_for_retirement(retirement: &mut watch::Receiver<bool>) {
    loop {
        if *retirement.borrow_and_update() || retirement.changed().await.is_err() {
            return;
        }
    }
}

fn settlement_command(
    outcome: Outcome,
    sequence: domain::SequenceNumber,
    lock_token: LockToken,
) -> Result<(CommandKind, SettlementOutcome), crate::ProtocolError> {
    match outcome {
        Outcome::Accepted(_) => Ok((
            CommandKind::Complete {
                sequence,
                lock_token,
            },
            SettlementOutcome::Completed,
        )),
        // Rejected means the client will never process it, so it goes to the
        // dead-letter queue rather than round again.
        Outcome::Rejected(rejected) => {
            let DeadLetterDisposition {
                reason,
                description,
                properties,
            } = dead_letter_disposition(rejected);
            let kind = match disposition_patch(properties.as_ref())? {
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
            Ok((kind, SettlementOutcome::DeadLettered))
        }
        // Service Bus uses this Modified outcome for deferral. Property
        // changes ride in its message-annotations map even though the service
        // applies them to application properties.
        Outcome::Modified(modified) if modified.undeliverable_here == Some(true) => {
            let kind = match disposition_patch(modified.message_annotations.as_ref())? {
                Some(patch) => CommandKind::DeferWithPatch {
                    sequence,
                    lock_token,
                    patch,
                },
                None => CommandKind::Defer {
                    sequence,
                    lock_token,
                    replacement_envelope: None,
                },
            };
            Ok((kind, SettlementOutcome::Deferred))
        }
        // Released means "not now": back to the queue, with the delivery
        // count already incremented by receive.
        Outcome::Released(_) => Ok((
            CommandKind::Abandon {
                sequence,
                lock_token,
                replacement_envelope: None,
            },
            SettlementOutcome::Abandoned,
        )),
        // The official .NET client carries Abandon properties-to-modify in the
        // Modified outcome's message-annotations field.
        Outcome::Modified(modified) => {
            let kind = match disposition_patch(modified.message_annotations.as_ref())? {
                Some(patch) => CommandKind::AbandonWithPatch {
                    sequence,
                    lock_token,
                    patch,
                },
                None => CommandKind::Abandon {
                    sequence,
                    lock_token,
                    replacement_envelope: None,
                },
            };
            Ok((kind, SettlementOutcome::Abandoned))
        }
    }
}

/// The copy-local patch a disposition carries, or `None` when it changes no
/// property, which keeps the legacy command and the copy's bytes unchanged.
fn disposition_patch(
    properties: Option<&Fields>,
) -> Result<Option<Vec<domain::OverlayProperty>>, crate::ProtocolError> {
    let Some(properties) = properties else {
        return Ok(None);
    };
    let patch = crate::message::property_patch(properties)?;
    Ok((!patch.is_empty()).then_some(patch))
}

fn delivery_state_for_outcome(outcome: &Outcome) -> DeliveryState {
    match outcome {
        Outcome::Accepted(value) => DeliveryState::Accepted(value.clone()),
        Outcome::Rejected(value) => DeliveryState::Rejected(value.clone()),
        Outcome::Released(value) => DeliveryState::Released(value.clone()),
        Outcome::Modified(value) => DeliveryState::Modified(value.clone()),
    }
}

#[derive(Clone, Copy)]
enum SettlementOutcome {
    Completed,
    Abandoned,
    DeadLettered,
    Deferred,
}

impl SettlementOutcome {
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

fn lock_delivery_tag(token: LockToken) -> DeliveryTag {
    let mut tag = [0_u8; 16];
    tag[8..].copy_from_slice(&token.as_u64().to_be_bytes());
    tag.to_vec().into()
}

fn sequence_delivery_tag(sequence: domain::SequenceNumber) -> DeliveryTag {
    sequence.as_u64().to_be_bytes().to_vec().into()
}

/// Reads the Service Bus dead-letter contract from a rejected delivery.
///
/// The official clients put an application-supplied reason and description in
/// the AMQP error's info map. A generic AMQP client may reject without either,
/// in which case the stable Switchyard fallback still explains how the message
/// reached the dead-letter queue.
#[derive(Debug, Eq, PartialEq)]
struct DeadLetterDisposition {
    reason: String,
    description: String,
    properties: Option<Fields>,
}

fn dead_letter_disposition(rejected: amqp::Rejected) -> DeadLetterDisposition {
    let Some(error) = rejected.error else {
        return DeadLetterDisposition {
            reason: String::from("RejectedByReceiver"),
            description: String::from("the receiver rejected the message"),
            properties: None,
        };
    };

    let reason = error
        .info
        .as_ref()
        .and_then(|info| string_field(info, crate::DEAD_LETTER_REASON_PROPERTY))
        .unwrap_or_else(|| String::from("RejectedByReceiver"));
    let description = error
        .info
        .as_ref()
        .and_then(|info| string_field(info, crate::DEAD_LETTER_DESCRIPTION_PROPERTY))
        .or(error.description)
        .unwrap_or_else(|| String::from("the receiver rejected the message"));
    // Azure's direct-link dead-letter outcome uses this condition and places
    // both reserved dead-letter metadata and application-property changes in
    // Error.info. Keep the custom fields in the durable envelope; reason and
    // description remain broker-owned dead-letter metadata.
    let properties = matches!(
        &error.condition,
        amqp::ErrorCondition::Custom(condition) if condition.as_str() == "com.microsoft:dead-letter"
    )
    .then(|| error.info.unwrap_or_default())
    .and_then(|mut properties| {
        properties.shift_remove(&Symbol::from(crate::DEAD_LETTER_REASON_PROPERTY));
        properties.shift_remove(&Symbol::from(crate::DEAD_LETTER_DESCRIPTION_PROPERTY));
        (!properties.is_empty()).then_some(properties)
    });
    DeadLetterDisposition {
        reason,
        description,
        properties,
    }
}

fn string_field(fields: &Fields, name: &str) -> Option<String> {
    fields
        .get(&Symbol::from(name))
        .and_then(|value| match value {
            Value::String(value) => Some(value.clone()),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use amqp::{Error as AmqpProtocolError, ErrorCondition, Modified, Released};
    use domain::OverlayProperty;

    use super::*;

    #[test]
    fn an_engine_size_refusal_retires_only_its_link() {
        assert!(ends_only_the_link(&EngineError::MessageSizeExceeded {
            size: 2,
            maximum: 1,
        }));
        assert!(ends_only_the_link(&EngineError::RemoteDetached));
        assert!(!ends_only_the_link(&EngineError::InvalidState(
            String::from("a protocol fault")
        )));
    }

    fn patch_entry(name: &str, value: Value) -> OverlayProperty {
        OverlayProperty {
            name: name.to_owned(),
            value: serde_amqp::to_vec(&value).expect("the patch value encodes"),
        }
    }

    #[test]
    fn a_lock_token_is_a_guid_sized_delivery_tag() {
        let tag = lock_delivery_tag(LockToken::new(42));
        assert_eq!(tag.len(), 16);
        assert_eq!(&tag[8..], &42_u64.to_be_bytes());
    }

    #[test]
    fn a_service_bus_rejection_keeps_details_and_patches_property_changes() {
        let sequence = domain::SequenceNumber::new(7);
        let token = LockToken::new(9);
        let mut info = Fields::default();
        info.insert(
            Symbol::from(crate::DEAD_LETTER_REASON_PROPERTY),
            Value::String(String::from("InvalidOrder")),
        );
        info.insert(
            Symbol::from(crate::DEAD_LETTER_DESCRIPTION_PROPERTY),
            Value::String(String::from("the order has no customer")),
        );
        info.insert(
            Symbol::from("reviewed-by"),
            Value::String(String::from("fraud-team")),
        );
        let rejected = amqp::Rejected {
            error: Some(AmqpProtocolError::new(
                ErrorCondition::Custom(Symbol::from("com.microsoft:dead-letter")),
                "the receiver rejected the message",
                Some(info),
            )),
        };

        let (command, expected) = settlement_command(Outcome::Rejected(rejected), sequence, token)
            .expect("the dead-letter patch is valid");
        assert_eq!(
            command,
            CommandKind::DeadLetterWithPatch {
                sequence,
                lock_token: token,
                reason: String::from("InvalidOrder"),
                description: String::from("the order has no customer"),
                patch: vec![patch_entry(
                    "reviewed-by",
                    Value::String(String::from("fraud-team"))
                )],
            },
            "reason and description stay broker-owned, never patch entries"
        );
        assert!(expected.matches(&CommandOutcome::DeadLettered));
    }

    #[test]
    fn a_rejection_without_property_changes_keeps_the_legacy_command() {
        let sequence = domain::SequenceNumber::new(7);
        let token = LockToken::new(9);
        let mut info = Fields::default();
        info.insert(
            Symbol::from(crate::DEAD_LETTER_REASON_PROPERTY),
            Value::String(String::from("InvalidOrder")),
        );
        let rejected = amqp::Rejected {
            error: Some(AmqpProtocolError::new(
                ErrorCondition::Custom(Symbol::from("com.microsoft:dead-letter")),
                "described",
                Some(info),
            )),
        };
        let (command, _) = settlement_command(Outcome::Rejected(rejected), sequence, token)
            .expect("the rejection is valid");
        assert_eq!(
            command,
            CommandKind::DeadLetter {
                sequence,
                lock_token: token,
                reason: String::from("InvalidOrder"),
                description: String::from("described"),
                replacement_envelope: None,
            }
        );
    }

    #[test]
    fn a_generic_rejection_gets_stable_dead_letter_details() {
        assert_eq!(
            dead_letter_disposition(amqp::Rejected::default()),
            DeadLetterDisposition {
                reason: String::from("RejectedByReceiver"),
                description: String::from("the receiver rejected the message"),
                properties: None,
            }
        );
    }

    #[test]
    fn independent_outcomes_map_to_their_own_broker_commands() {
        let sequence = domain::SequenceNumber::new(7);
        let token = LockToken::new(9);

        let (complete, expected) =
            settlement_command(Outcome::Accepted(amqp::Accepted), sequence, token)
                .expect("accepted maps to complete");
        assert_eq!(
            complete,
            CommandKind::Complete {
                sequence,
                lock_token: token
            }
        );
        assert!(expected.matches(&CommandOutcome::Completed));

        for outcome in [
            Outcome::Released(Released),
            Outcome::Modified(Modified::default()),
            Outcome::Modified(Modified {
                message_annotations: Some(Fields::new()),
                ..Modified::default()
            }),
        ] {
            let (abandon, expected) = settlement_command(outcome, sequence, token)
                .expect("released outcomes map to abandon");
            assert_eq!(
                abandon,
                CommandKind::Abandon {
                    sequence,
                    lock_token: token,
                    replacement_envelope: None,
                }
            );
            assert!(expected.matches(&CommandOutcome::Abandoned {
                dead_lettered: false
            }));
        }
    }

    #[test]
    fn ordinary_modified_abandon_patches_property_changes() {
        let sequence = domain::SequenceNumber::new(7);
        let token = LockToken::new(9);
        let mut properties = Fields::new();
        properties.insert(Symbol::from("attempt"), Value::Int(2));
        properties.insert(Symbol::from("cleared"), Value::Null);

        let (command, expected) = settlement_command(
            Outcome::Modified(Modified {
                message_annotations: Some(properties),
                ..Modified::default()
            }),
            sequence,
            token,
        )
        .expect("the abandon patch is valid");
        assert_eq!(
            command,
            CommandKind::AbandonWithPatch {
                sequence,
                lock_token: token,
                patch: vec![
                    patch_entry("attempt", Value::Int(2)),
                    patch_entry("cleared", Value::Null),
                ],
            }
        );
        assert!(expected.matches(&CommandOutcome::Abandoned {
            dead_lettered: false
        }));
    }

    #[test]
    fn service_bus_modified_defers_and_patches_property_changes() {
        let sequence = domain::SequenceNumber::new(7);
        let token = LockToken::new(9);
        let mut properties = Fields::new();
        properties.insert(
            Symbol::from("deferred-by"),
            Value::String(String::from("dotnet")),
        );
        // The reserved dead-letter names are broker-owned on every path.
        properties.insert(
            Symbol::from(crate::DEAD_LETTER_REASON_PROPERTY),
            Value::String(String::from("forged")),
        );

        let (command, expected) = settlement_command(
            Outcome::Modified(Modified {
                undeliverable_here: Some(true),
                message_annotations: Some(properties),
                ..Modified::default()
            }),
            sequence,
            token,
        )
        .expect("the defer patch is valid");
        assert_eq!(
            command,
            CommandKind::DeferWithPatch {
                sequence,
                lock_token: token,
                patch: vec![patch_entry(
                    "deferred-by",
                    Value::String(String::from("dotnet"))
                )],
            }
        );
        assert!(expected.matches(&CommandOutcome::Deferred));

        let (command, _) = settlement_command(
            Outcome::Modified(Modified {
                undeliverable_here: Some(true),
                ..Modified::default()
            }),
            sequence,
            token,
        )
        .expect("a plain deferral is valid");
        assert_eq!(
            command,
            CommandKind::Defer {
                sequence,
                lock_token: token,
                replacement_envelope: None,
            }
        );
    }

    #[tokio::test]
    async fn an_active_settlement_survives_its_pump_waiter_being_dropped() {
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let (release_tx, release) = tokio::sync::oneshot::channel();
        let (finished_tx, finished) = tokio::sync::oneshot::channel();
        let mut workers = SettlementWorkers::new();
        workers.spawn(None, async move {
            let _ = started_tx.send(());
            let _ = release.await;
            let _ = finished_tx.send(());
            Ok(())
        });

        started.await.expect("the shielded settlement starts");
        drop(workers);
        release_tx
            .send(())
            .expect("dropping the waiter leaves the settlement alive");
        tokio::time::timeout(crate::test_deadline::WAIT, finished)
            .await
            .expect("the detached settlement finishes")
            .expect("the detached settlement retains its completion channel");
    }
}
