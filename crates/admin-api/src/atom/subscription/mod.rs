//! Closed singleton subscription PUT. The established GET handler is delegated.
mod xml;

use std::future::Future;

use domain::{
    EntityPath, NamespaceName, SqlRuleFilter, SubscriptionConfig, SubscriptionConfigUpdate,
    SubscriptionName,
};
use hyper::{Method, StatusCode};

use super::{
    https::{
        Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile,
        Refusal, Reply,
    },
    subscription_get,
    topic::{TopicBackend, TopicDefinitions},
    xml::XML_BYTES,
};
use crate::{ServiceError, UnsupportedFeature, rpc::BackendErrorClassifier};

#[derive(Clone, Debug)]
pub enum SubscriptionWrite {
    Create {
        config: SubscriptionConfig,
        initial_sql: Option<SqlRuleFilter>,
    },
    Update {
        update: SubscriptionConfigUpdate,
        requires_session: bool,
    },
}

impl SubscriptionWrite {
    pub fn supports_reply(config: SubscriptionConfig) -> bool {
        subscription_get::supports_profile(config)
    }
}

pub trait SubscriptionBackend: TopicBackend {
    fn write_subscription(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        name: SubscriptionName,
        write: SubscriptionWrite,
    ) -> impl Future<Output = Result<SubscriptionConfig, ServiceError<Self::Error>>> + Send;
}

pub struct SubscriptionDefinitions<B, C> {
    namespace: NamespaceName,
    backend: B,
    definitions: TopicDefinitions<B, C>,
}

impl<B: SubscriptionBackend, C: BackendErrorClassifier<B::Error> + Clone>
    SubscriptionDefinitions<B, C>
{
    pub fn new(namespace: NamespaceName, backend: B, classifier: C) -> Self {
        let definitions = TopicDefinitions::new(namespace.clone(), backend.clone(), classifier);
        Self {
            namespace,
            backend,
            definitions,
        }
    }

    fn selected(&self, head: &AuthorizedHead) -> bool {
        head.method() == Method::PUT
            && head.profile() == Profile::DefinitionWrite
            && matches!(head.address(), Address::Subscription { .. })
    }

    async fn put(&self, request: AuthorizedRequest) -> Result<Reply, Refusal> {
        let head = request.head();
        let Address::Subscription { topic, name } = head.address() else {
            return Err(Refusal::Unsupported);
        };
        if [topic.as_str(), name.as_str()]
            .iter()
            .any(|part| part.trim().is_empty() || part.contains(['@', '?', '#', '*']))
        {
            return Err(Refusal::Invalid);
        }
        let replace = head.queue_replace();
        let write = xml::write(request.body(), replace).map_err(|_| Refusal::Invalid)?;
        #[cfg(feature = "workload-tls")]
        if head
            .connection
            .as_ref()
            .is_some_and(|connection| connection.ensure_live().is_err())
        {
            return Err(Refusal::Forbidden);
        }
        let config = self
            .backend
            .write_subscription(self.namespace.clone(), topic.clone(), name.clone(), write)
            .await
            .map_err(|error| match error {
                ServiceError::Unsupported(UnsupportedFeature::Sessions) => Refusal::Invalid,
                error => self.definitions.failure(error),
            })?;
        let status = if replace {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        };
        subscription_get::definition_reply(status, name, config)
    }
}

impl<B: SubscriptionBackend + 'static, C: BackendErrorClassifier<B::Error> + Clone + 'static>
    Handler for SubscriptionDefinitions<B, C>
{
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if !self.selected(head) {
            return self.definitions.select(head);
        }
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        if head.reply_bytes() < XML_BYTES {
            return Err(Refusal::Unsupported);
        }
        Ok(BodyMode::Bytes)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        if self.selected(request.head()) {
            Box::pin(self.put(request))
        } else {
            self.definitions.handle(request)
        }
    }
}
