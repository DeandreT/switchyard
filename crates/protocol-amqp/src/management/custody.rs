//! Consumed original work, with broker invocation distinct from preparation.

use std::{
    any::Any,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};

use amqp::{EngineError, Outcome};
use domain::{CommandKind, CommandOutcome, EntityBinding, EntityPath, NamespaceName};
use futures_util::FutureExt;
use tokio::{sync::mpsc, time::Instant};
use tracing::debug;

use super::{ConnectionManagement, ManagementResponse};
use crate::{
    Broker, BrokerRejection, RequestControl,
    listener::connection_custody::ConnectionRetirementRequest,
};

pub(super) type PanicPayload = Box<dyn Any + Send>;

struct Progress {
    started: bool,
    retired: bool,
    originated_at: Instant,
    deadline: Option<Instant>,
    active: Option<RequestControl>,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            started: false,
            retired: false,
            originated_at: Instant::now(),
            deadline: None,
            active: None,
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct OperationControl(Arc<Mutex<Progress>>);

impl OperationControl {
    pub(super) fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(super) fn with_deadline(deadline: Instant) -> Self {
        Self(Arc::new(Mutex::new(Progress {
            deadline: Some(deadline),
            ..Progress::default()
        })))
    }

    pub(super) fn begin(&self) -> bool {
        let mut progress = self
            .0
            .lock()
            .expect("management custody lock is not poisoned");
        if progress.retired {
            return false;
        }
        progress.started = true;
        true
    }

    pub(super) fn begin_control(&self) -> Result<RequestControl, BrokerRejection> {
        let mut progress = self
            .0
            .lock()
            .expect("management custody lock is not poisoned");
        if progress.retired {
            return Err(BrokerRejection::RequestRetired);
        }
        if progress
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(BrokerRejection::QuorumUnavailable);
        }
        progress.started = true;
        let control = RequestControl::from_origin(progress.originated_at, progress.deadline);
        progress.active = Some(control.clone());
        Ok(control)
    }

    pub(super) fn begin_with_control(
        &self,
        control: RequestControl,
    ) -> Result<RequestControl, BrokerRejection> {
        let mut progress = self
            .0
            .lock()
            .expect("management custody lock is not poisoned");
        if progress.retired {
            drop(progress);
            control.cancel_before_admission();
            return Err(BrokerRejection::RequestRetired);
        }
        let bounded = control.narrow(progress.originated_at, progress.deadline);
        bounded.check_pre_admission()?;
        progress.started = true;
        progress.active = Some(bounded.clone());
        Ok(bounded)
    }

    pub(super) fn retire(&self) {
        let active = {
            let mut progress = self
                .0
                .lock()
                .expect("management custody lock is not poisoned");
            progress.retired = true;
            progress.active.take()
        };
        if let Some(control) = active {
            control.cancel_before_admission();
        }
    }

    pub(super) fn started(&self) -> bool {
        self.0
            .lock()
            .expect("management custody lock is not poisoned")
            .started
    }

    pub(super) fn is_retired(&self) -> bool {
        self.0
            .lock()
            .expect("management custody lock is not poisoned")
            .retired
    }
}

#[derive(Clone)]
pub(super) struct RequestBroker<B> {
    actual: B,
    control: OperationControl,
    binding: Arc<Result<EntityBinding, BrokerRejection>>,
}

impl<B> RequestBroker<B> {
    #[cfg(test)]
    pub(super) fn new(actual: B) -> Self {
        Self::with_sender(
            actual,
            Arc::new(Err(BrokerRejection::Unavailable(
                "no request-link authority in this fixture".into(),
            ))),
        )
    }

    pub(super) fn with_sender(
        actual: B,
        binding: Arc<Result<EntityBinding, BrokerRejection>>,
    ) -> Self {
        Self {
            actual,
            control: OperationControl::new(),
            binding,
        }
    }

    #[cfg(test)]
    pub(super) fn with_sender_and_deadline(
        actual: B,
        binding: Arc<Result<EntityBinding, BrokerRejection>>,
        deadline: Instant,
    ) -> Self {
        Self {
            actual,
            control: OperationControl::with_deadline(deadline),
            binding,
        }
    }

    pub(super) fn control(&self) -> OperationControl {
        self.control.clone()
    }

    pub(super) fn actual(&self) -> &B {
        &self.actual
    }
}

impl<B: Broker> Broker for RequestBroker<B> {
    async fn bind_entity(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
    ) -> Result<EntityBinding, BrokerRejection> {
        match self.control.begin_control() {
            Ok(_) => {}
            Err(BrokerRejection::RequestRetired) => {
                return Err(BrokerRejection::Unavailable(
                    "management request retired before binding".into(),
                ));
            }
            Err(rejection) => return Err(rejection),
        }
        // Return the original pre-Attach capture, including a capture refusal.
        // Capability operations bypass it with their selected original binding.
        let binding = self.binding.as_ref().clone()?;
        if binding.namespace() != &namespace || binding.target() != &entity {
            return Err(BrokerRejection::Refused(
                domain::BrokerError::StaleEntityBinding,
            ));
        }
        Ok(binding)
    }

    async fn bind_entity_with_control(
        &self,
        namespace: NamespaceName,
        entity: EntityPath,
        control: RequestControl,
    ) -> Result<EntityBinding, BrokerRejection> {
        match self.control.begin_with_control(control) {
            Ok(_) => {}
            Err(BrokerRejection::RequestRetired) => {
                return Err(BrokerRejection::Unavailable(
                    "management request retired before binding".into(),
                ));
            }
            Err(rejection) => return Err(rejection),
        }
        let binding = self.binding.as_ref().clone()?;
        if binding.namespace() != &namespace || binding.target() != &entity {
            return Err(BrokerRejection::Refused(
                domain::BrokerError::StaleEntityBinding,
            ));
        }
        Ok(binding)
    }

    async fn submit_bound(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let control = self.control.begin_control()?;
        let result = self
            .actual
            .submit_bound_with_control(binding, kind, control.clone())
            .await;
        if control.is_cancelled() && matches!(result, Err(BrokerRejection::QuorumUnavailable)) {
            return Err(BrokerRejection::RequestRetired);
        }
        result
    }

    async fn submit_bound_with_control(
        &self,
        binding: EntityBinding,
        kind: CommandKind,
        control: RequestControl,
    ) -> Result<CommandOutcome, BrokerRejection> {
        let control = self.control.begin_with_control(control)?;
        let result = self
            .actual
            .submit_bound_with_control(binding, kind, control.clone())
            .await;
        if control.is_cancelled() && matches!(result, Err(BrokerRejection::QuorumUnavailable)) {
            return Err(BrokerRejection::RequestRetired);
        }
        result
    }

    async fn submit(
        &self,
        _namespace: NamespaceName,
        _entity: EntityPath,
        _kind: CommandKind,
    ) -> Result<CommandOutcome, BrokerRejection> {
        // Even an eager underlying method is invoked only inside this
        // retained first poll. Started is not proof of broker admission.
        if !self.control.begin() {
            return Err(BrokerRejection::Unavailable(
                "management request retired before broker invocation".to_owned(),
            ));
        }
        Err(BrokerRejection::Unavailable(
            "management operations require retained authority".into(),
        ))
    }

    fn deliverable(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> impl Future<Output = ()> + Send {
        self.actual.deliverable(namespace, entity)
    }
}

pub(super) struct OperationPacket<T> {
    pub(super) result: Option<T>,
    pub(super) started: bool,
    pub(super) retired: bool,
    pub(super) panicked: bool,
}

pub(super) struct PendingOperation<'a, T> {
    actual: Option<Pin<Box<dyn Future<Output = T> + Send + 'a>>>,
    control: OperationControl,
    result: Option<T>,
    available: bool,
    panicked: bool,
}

impl<'a, T> PendingOperation<'a, T> {
    pub(super) fn new(
        actual: impl Future<Output = T> + Send + 'a,
        control: OperationControl,
    ) -> Self {
        Self {
            actual: Some(Box::pin(actual)),
            control,
            result: None,
            available: true,
            panicked: false,
        }
    }

    pub(super) async fn observe(&mut self) -> Option<&T> {
        assert!(self.available, "cannot observe consumed management work");
        if self.actual.is_some() {
            poll_fn(|context| {
                let polled = catch_unwind(AssertUnwindSafe(|| {
                    self.actual
                        .as_mut()
                        .expect("original management work is retained")
                        .as_mut()
                        .poll(context)
                }));
                match polled {
                    Ok(Poll::Pending) => Poll::Pending,
                    Ok(Poll::Ready(result)) => {
                        self.result = Some(result);
                        self.actual = None;
                        Poll::Ready(())
                    }
                    Err(payload) => {
                        self.panicked = true;
                        self.actual = None;
                        resume_unwind(payload)
                    }
                }
            })
            .await;
        }
        self.result.as_ref()
    }

    pub(super) fn retire(&mut self) {
        self.control.retire();
        if !self.control.started() {
            self.actual = None;
        }
    }

    pub(super) async fn finish(&mut self) -> Option<&T> {
        self.retire();
        self.observe().await
    }

    pub(super) fn take_packet(&mut self) -> Option<OperationPacket<T>> {
        if self.actual.is_some() || !self.available {
            return None;
        }
        self.available = false;
        Some(OperationPacket {
            result: self.result.take(),
            started: self.control.started(),
            retired: self.control.is_retired(),
            panicked: self.panicked,
        })
    }
}

#[derive(Default)]
pub(super) struct RequestCustody<'a> {
    pub(super) request: Option<PendingOperation<'a, ManagementResponse>>,
    pub(super) request_packet: Option<OperationPacket<ManagementResponse>>,
    pub(super) response: Option<ManagementResponse>,
    pub(super) native: Option<PendingOperation<'a, Result<(), EngineError>>>,
    pub(super) native_packet: Option<OperationPacket<Result<(), EngineError>>>,
    pub(super) close: Option<PendingOperation<'a, Result<(), EngineError>>>,
    pub(super) close_packet: Option<OperationPacket<Result<(), EngineError>>>,
    cleanup_panic: Option<PanicPayload>,
    native_panic: Option<PanicPayload>,
    close_panic: Option<PanicPayload>,
}

impl RequestCustody<'_> {
    pub(super) fn take_unpublished_deferred(
        &mut self,
    ) -> Option<super::deferred::UnpublishedDeferred> {
        if let Some(response) = self.response.as_mut() {
            response.unpublished_deferred.take()
        } else {
            self.request_packet
                .as_mut()?
                .result
                .as_mut()?
                .unpublished_deferred
                .take()
        }
    }

    pub(super) fn capture_request(&mut self) {
        self.request_packet = Some(
            self.request
                .as_mut()
                .expect("original request is retained")
                .take_packet()
                .expect("request capture follows completion"),
        );
        self.request = None;
    }

    pub(super) fn capture_native(&mut self) {
        self.native_packet = Some(
            self.native
                .as_mut()
                .expect("original acknowledgement is retained")
                .take_packet()
                .expect("acknowledgement capture follows completion"),
        );
        self.native = None;
    }

    #[cfg(test)]
    pub(super) async fn finish(&mut self, detached: impl Future<Output = ()> + Send) {
        self.finish_with_retirement(detached, None).await;
    }

    pub(super) async fn finish_with_retirement(
        &mut self,
        detached: impl Future<Output = ()> + Send,
        retirement: Option<&ConnectionRetirementRequest>,
    ) {
        if let Some(original) = self.request.as_mut() {
            original.retire();
        }
        if let Some(original) = self.native.as_mut() {
            original.retire();
        }
        if let Some(original) = self.request.as_mut() {
            let new_panic =
                if let Err(payload) = AssertUnwindSafe(original.finish()).catch_unwind().await {
                    self.cleanup_panic = Some(payload);
                    true
                } else {
                    false
                };
            self.capture_request();
            request_fault(retirement, new_panic);
        }
        if let Some(original) = self.native.as_mut() {
            let unfinished = original.actual.is_some();
            let new_panic =
                if let Err(payload) = AssertUnwindSafe(original.finish()).catch_unwind().await {
                    self.native_panic = Some(payload);
                    true
                } else {
                    false
                };
            self.capture_native();
            request_fault(
                retirement,
                new_panic || (unfinished && packet_error(self.native_packet.as_ref())),
            );
        }
        if let Some(original) = self.close.as_mut() {
            let unfinished = original.actual.is_some();
            let new_panic = if let Err(payload) = AssertUnwindSafe(finish_close(original, detached))
                .catch_unwind()
                .await
            {
                self.close_panic = Some(payload);
                true
            } else {
                false
            };
            self.close_packet = Some(
                original
                    .take_packet()
                    .expect("request Close capture follows completion"),
            );
            self.close = None;
            request_fault(
                retirement,
                new_panic || (unfinished && packet_error(self.close_packet.as_ref())),
            );
        }
    }

    pub(super) fn take_cleanup_panic(&mut self) -> Option<PanicPayload> {
        self.cleanup_panic
            .take()
            .or_else(|| self.native_panic.take())
            .or_else(|| self.close_panic.take())
    }

    pub(super) fn take_native_error(&mut self) -> Option<EngineError> {
        take_error(self.native_packet.as_mut()).or_else(|| take_error(self.close_packet.as_mut()))
    }

    pub(super) fn report(&self) {
        if let Some(packet) = self.request_packet.as_ref() {
            report_packet(packet, "request");
        }
        if let Some(packet) = self.native_packet.as_ref() {
            report_packet(packet, "acknowledgement");
        }
        if let Some(packet) = self.close_packet.as_ref() {
            report_packet(packet, "request close");
        }
    }
}

pub(super) struct ReplyCustody<'a> {
    pub(super) responses: mpsc::Receiver<ManagementResponse>,
    pub(super) original: Option<PendingOperation<'a, Result<Outcome, EngineError>>>,
    pub(super) packet: Option<OperationPacket<Result<Outcome, EngineError>>>,
    pub(super) close: Option<PendingOperation<'a, Result<(), EngineError>>>,
    pub(super) close_packet: Option<OperationPacket<Result<(), EngineError>>>,
    address: String,
    route: mpsc::Sender<ManagementResponse>,
    management: &'a ConnectionManagement,
    unregistered: bool,
    cleanup_panic: Option<PanicPayload>,
    close_panic: Option<PanicPayload>,
}

impl<'a> ReplyCustody<'a> {
    pub(super) fn new(
        responses: mpsc::Receiver<ManagementResponse>,
        address: String,
        route: mpsc::Sender<ManagementResponse>,
        management: &'a ConnectionManagement,
    ) -> Self {
        Self {
            responses,
            original: None,
            packet: None,
            close: None,
            close_packet: None,
            address,
            route,
            management,
            unregistered: false,
            cleanup_panic: None,
            close_panic: None,
        }
    }

    pub(super) fn capture_packet(&mut self) {
        self.packet = Some(
            self.original
                .as_mut()
                .expect("original reply is retained")
                .take_packet()
                .expect("reply capture follows completion"),
        );
        self.original = None;
    }

    #[cfg(test)]
    pub(super) async fn finish(&mut self, detached: impl Future<Output = ()> + Send) {
        self.finish_with_retirement(detached, None).await;
    }

    pub(super) async fn finish_with_retirement(
        &mut self,
        detached: impl Future<Output = ()> + Send,
        retirement: Option<&ConnectionRetirementRequest>,
    ) {
        if let Some(original) = self.original.as_mut() {
            original.retire();
        }
        self.responses.close();
        // An unauthorized Close can wake an already queued no-credit reply.
        // Both originals remain owned here if this borrowed finish is cancelled.
        // A retry must not promote the retained terminal result or panic cache.
        tokio::join!(
            async {
                if let Some(original) = self.original.as_mut() {
                    let unfinished = original.actual.is_some();
                    let new_panic = if let Err(payload) =
                        AssertUnwindSafe(original.finish()).catch_unwind().await
                    {
                        self.cleanup_panic = Some(payload);
                        true
                    } else {
                        false
                    };
                    request_fault(
                        retirement,
                        new_panic
                            || (unfinished && matches!(original.result.as_ref(), Some(Err(_)))),
                    );
                }
            },
            async {
                if let Some(original) = self.close.as_mut() {
                    let unfinished = original.actual.is_some();
                    let new_panic = if let Err(payload) =
                        AssertUnwindSafe(finish_close(original, detached))
                            .catch_unwind()
                            .await
                    {
                        self.close_panic = Some(payload);
                        true
                    } else {
                        false
                    };
                    request_fault(
                        retirement,
                        new_panic
                            || (unfinished && matches!(original.result.as_ref(), Some(Err(_)))),
                    );
                }
            },
        );
        if self.original.is_some() {
            self.capture_packet();
        }
        if let Some(original) = self.close.as_mut() {
            self.close_packet = Some(
                original
                    .take_packet()
                    .expect("reply Close capture follows completion"),
            );
            self.close = None;
        }
        if !self.unregistered {
            self.management
                .unregister_reply_route(&self.address, &self.route)
                .await;
            self.unregistered = true;
        }
    }

    pub(super) fn take_cleanup_panic(&mut self) -> Option<PanicPayload> {
        self.cleanup_panic
            .take()
            .or_else(|| self.close_panic.take())
    }

    pub(super) fn take_native_error(&mut self) -> Option<EngineError> {
        take_error(self.packet.as_mut()).or_else(|| take_error(self.close_packet.as_mut()))
    }

    pub(super) fn report(&self) {
        if let Some(packet) = self.packet.as_ref() {
            report_packet(packet, "reply");
        }
        if let Some(packet) = self.close_packet.as_ref() {
            report_packet(packet, "reply close");
        }
    }
}

fn request_fault(retirement: Option<&ConnectionRetirementRequest>, fault: bool) {
    if fault && let Some(retirement) = retirement {
        retirement.request();
    }
}

fn packet_error<T>(packet: Option<&OperationPacket<Result<T, EngineError>>>) -> bool {
    packet.is_some_and(|packet| matches!(packet.result.as_ref(), Some(Err(_))))
}

async fn finish_close(
    original: &mut PendingOperation<'_, Result<(), EngineError>>,
    detached: impl Future<Output = ()> + Send,
) {
    tokio::pin!(detached);
    tokio::select! {
        biased;
        () = &mut detached => { let _ = original.finish().await; }
        _ = original.observe() => {}
    }
}

fn take_error<T>(
    packet: Option<&mut OperationPacket<Result<T, EngineError>>>,
) -> Option<EngineError> {
    packet.and_then(|packet| match packet.result.take() {
        Some(Err(error)) => Some(error),
        _ => None,
    })
}

fn report_packet<T>(packet: &OperationPacket<T>, phase: &'static str) {
    debug!(
        started = packet.started,
        retired = packet.retired,
        panicked = packet.panicked,
        phase,
        "original management result retained"
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PumpPoint {
    RequestBroker,
    RequestNative,
    RequestRouting,
    ReplyNative,
    #[cfg(test)]
    RequestPrepared,
    #[cfg(test)]
    RequestResponse,
    #[cfg(test)]
    ReplyPrepared,
    #[cfg(test)]
    ReplyResult,
    #[cfg(test)]
    ReplyIdle,
}

pub(super) async fn pump_fault(point: PumpPoint) {
    #[cfg(test)]
    if let Ok(fault) = PUMP_FAULT.try_with(Arc::clone)
        && fault.point == point
    {
        fault.reached.notify_one();
        fault.trigger.notified().await;
        std::panic::panic_any("controlled outer management pump panic");
    }
    let _ = point;
    std::future::pending::<()>().await;
}

#[cfg(test)]
pub(super) async fn pump_checkpoint(point: PumpPoint) {
    if PUMP_FAULT
        .try_with(|fault| fault.point == point)
        .unwrap_or(false)
    {
        pump_fault(point).await;
    }
}

#[cfg(test)]
pub(super) struct PumpFault {
    pub(super) point: PumpPoint,
    pub(super) reached: tokio::sync::Notify,
    pub(super) trigger: tokio::sync::Notify,
}

#[cfg(test)]
impl PumpFault {
    pub(super) fn new(point: PumpPoint) -> Arc<Self> {
        Arc::new(Self {
            point,
            reached: tokio::sync::Notify::new(),
            trigger: tokio::sync::Notify::new(),
        })
    }
}

#[cfg(test)]
tokio::task_local! { pub(super) static PUMP_FAULT: Arc<PumpFault>; }

#[cfg(test)]
mod control_tests {
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::*;
    use crate::broker::test_binding;

    #[derive(Clone)]
    struct CapturingBroker {
        controls: Arc<Mutex<Vec<RequestControl>>>,
        admit_immediately: bool,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl Broker for CapturingBroker {
        async fn submit(
            &self,
            _: NamespaceName,
            _: EntityPath,
            _: CommandKind,
        ) -> Result<CommandOutcome, BrokerRejection> {
            unreachable!("management requests must stay bound")
        }

        async fn submit_bound_with_control(
            &self,
            _: EntityBinding,
            _: CommandKind,
            control: RequestControl,
        ) -> Result<CommandOutcome, BrokerRejection> {
            self.controls.lock().unwrap().push(control.clone());
            if self.admit_immediately {
                assert!(control.try_admit());
            }
            self.entered.notify_one();
            self.release.notified().await;
            if control.is_cancelled() {
                return Err(BrokerRejection::QuorumUnavailable);
            }
            Ok(CommandOutcome::Completed)
        }

        async fn deliverable(&self, _: &NamespaceName, _: &EntityPath) {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn request_broker_preserves_deadline_and_cancels_pre_admission_on_retire() {
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new("orders").unwrap();
        let binding = test_binding(namespace.clone(), entity.clone());

        let origin = Instant::now();
        let deadline = origin + Duration::from_secs(2);
        let controls = Arc::new(Mutex::new(Vec::new()));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let actual = CapturingBroker {
            controls: Arc::clone(&controls),
            admit_immediately: false,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        let broker = RequestBroker::with_sender_and_deadline(
            actual,
            Arc::new(Ok(binding.clone())),
            deadline,
        );

        tokio::time::advance(Duration::from_millis(750)).await;
        let call = tokio::spawn({
            let broker = broker.clone();
            let binding = binding.clone();
            async move {
                broker
                    .submit_bound(binding, CommandKind::ActivateScheduled)
                    .await
            }
        });
        entered.notified().await;
        {
            let captured = controls.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(captured[0].originated_at(), origin);
            assert_eq!(captured[0].deadline(), Some(deadline));
        }
        // Retiring before admission cancels the queued RequestControl.
        broker.control().retire();
        release.notify_one();
        assert_eq!(call.await.unwrap(), Err(BrokerRejection::RequestRetired));
        assert!(controls.lock().unwrap()[0].is_cancelled());

        // An already-admitted request completes even if retirement arrives later.
        let admitted_controls = Arc::new(Mutex::new(Vec::new()));
        let admitted_entered = Arc::new(Notify::new());
        let admitted_release = Arc::new(Notify::new());
        let admitted_broker = RequestBroker::with_sender_and_deadline(
            CapturingBroker {
                controls: Arc::clone(&admitted_controls),
                admit_immediately: true,
                entered: Arc::clone(&admitted_entered),
                release: Arc::clone(&admitted_release),
            },
            Arc::new(Ok(binding.clone())),
            Instant::now() + Duration::from_secs(2),
        );
        let admitted_call = tokio::spawn({
            let broker = admitted_broker.clone();
            async move {
                broker
                    .submit_bound(binding, CommandKind::ActivateScheduled)
                    .await
            }
        });
        admitted_entered.notified().await;
        admitted_broker.control().retire();
        admitted_release.notify_one();
        assert_eq!(admitted_call.await.unwrap(), Ok(CommandOutcome::Completed));
        assert!(admitted_controls.lock().unwrap()[0].is_admitted());
    }
}
