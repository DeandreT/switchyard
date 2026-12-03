//! Explicit topic retirement on the singleton Delete route shared with queues.

use std::future::Future;

use domain::{EntityBinding, EntityBindingKind};
use hyper::{Method, StatusCode};

use super::{
    https::{AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Refusal, Reply},
    queue_delete::{QueueDelete, QueueDeleteBackend},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicDeleteOutcome {
    Hidden,
    WaitingForSubscription,
}

pub trait TopicDeleteBackend: Send + Sync + 'static {
    fn retire_topic(
        &self,
        binding: EntityBinding,
    ) -> impl Future<Output = Result<TopicDeleteOutcome, Refusal>> + Send;
}

/// The pinned clients send identical DELETEs for queues and topics. An
/// explicitly installed handler selects the real kind from one retained binding.
pub struct TopicDelete<H, B, T> {
    singleton: QueueDelete<H, B>,
    topics: T,
}

impl<H, B, T> TopicDelete<H, B, T> {
    pub fn new(singleton: QueueDelete<H, B>, topics: T) -> Self {
        Self { singleton, topics }
    }
}

impl<H: Handler, B: QueueDeleteBackend, T: TopicDeleteBackend> Handler for TopicDelete<H, B, T> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        self.singleton.select(head)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            if head.method() != Method::DELETE {
                return self.singleton.handle(request).await;
            }
            let binding = self.singleton.bind(head).await?;
            #[cfg(feature = "workload-tls")]
            if head
                .connection
                .as_ref()
                .is_some_and(|connection| connection.ensure_live().is_err())
            {
                return Err(Refusal::Forbidden);
            }
            match binding.kind() {
                EntityBindingKind::Queue => self.singleton.hide_queue(binding).await,
                EntityBindingKind::Topic => match self.topics.retire_topic(binding).await? {
                    TopicDeleteOutcome::Hidden => Ok(Reply::new(StatusCode::OK, Vec::new())),
                    TopicDeleteOutcome::WaitingForSubscription => Ok(Reply::new(
                        StatusCode::CONFLICT,
                        b"topic is still live; subscription retirement is in progress".to_vec(),
                    )),
                },
                EntityBindingKind::Subscription => Err(Refusal::NotFound),
            }
        })
    }
}
