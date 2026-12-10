use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use admin_api::{
    native_rules::{MAX_RULE_REPLY_BYTES, MAX_RULE_REQUEST_BYTES},
    wire::subscription_rule_service_server::SubscriptionRuleServiceServer,
};
use hyper::{
    Request, Response,
    body::{Body as HttpBody, Bytes, Frame},
};
use tokio::time::{Instant, Sleep, sleep_until};
use tonic::{Status, body::Body, metadata::MetadataMap, server::NamedService};
use tower::{Service, ServiceExt};

use super::{OwnedRpc, Rpc, request_control_from_metadata};

pub(super) const MAX_IN_FLIGHT: usize = 16;
const BODY_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(super) struct RuleService {
    owned: OwnedRpc,
    inner: SubscriptionRuleServiceServer<Rpc>,
}

pub(super) fn service(owned: OwnedRpc) -> RuleService {
    let inner = SubscriptionRuleServiceServer::from_arc(owned.rpc.clone())
        .max_decoding_message_size(MAX_RULE_REQUEST_BYTES)
        .max_encoding_message_size(MAX_RULE_REPLY_BYTES);
    RuleService { owned, inner }
}

impl NamedService for RuleService {
    const NAME: &'static str = SubscriptionRuleServiceServer::<Rpc>::NAME;
}

impl Service<Request<Body>> for RuleService {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let owned = self.owned.clone();
        let inner = self.inner.clone();
        Box::pin(async move {
            let metadata = MetadataMap::from_headers(request.headers().clone());
            let control = match request_control_from_metadata(&metadata) {
                Ok(control) => control,
                Err(status) => return Ok(status.into_http()),
            };
            // The small rule-specific budget limits decoded state as well as
            // wire bytes; every accepted rule call still uses an ordinary
            // listener-wide permit retained through actual join.
            let Ok(permit) = owned.retirement.rule_calls.clone().try_acquire_owned() else {
                return Ok(
                    Status::resource_exhausted("native rule RPC capacity reached").into_http(),
                );
            };
            let rpc = owned.rpc.clone();
            let body_deadline = {
                let default_deadline = Instant::now() + BODY_DEADLINE;
                control
                    .deadline()
                    .map_or(default_deadline, |deadline| deadline.min(default_deadline))
            };
            let response = owned
                .call_with_control(control, async move {
                    let _permit = permit;
                    // Tonic does not see the request body until this retained task
                    // has checked the same credentials as the typed handler.
                    rpc.authorize(&metadata)?;
                    let request = request.map(|body| {
                        Body::new(DeadlineBody {
                            body,
                            expiry: Box::pin(sleep_until(body_deadline)),
                        })
                    });
                    match inner.oneshot(request).await {
                        Ok(response) => Ok(response),
                        Err(never) => match never {},
                    }
                })
                .await;
            Ok(response.unwrap_or_else(Status::into_http))
        })
    }
}

struct DeadlineBody {
    body: Body,
    expiry: Pin<Box<Sleep>>,
}

impl HttpBody for DeadlineBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // Only reads of the request body have this deadline. It never cancels
        // an accepted broker operation or releases custody early.
        if self.expiry.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Status::deadline_exceeded(
                "native rule body deadline",
            ))));
        }
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}
