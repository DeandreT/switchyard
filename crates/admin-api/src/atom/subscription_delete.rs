//! Exact subscription Delete for an explicitly installed local owner.

use std::future::Future;

use domain::{EntityBinding, EntityBindingKind, EntityPath, NamespaceName};
use hyper::{Method, StatusCode};

use super::https::{
    Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile, Refusal,
    Reply,
};

/// Binds the authorized subscription path once, then hides exactly that
/// incarnation. Success means the owner committed the hide and owns cleanup.
pub trait SubscriptionDeleteBackend: Send + Sync + 'static {
    fn bind_subscription_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> impl Future<Output = Result<EntityBinding, Refusal>> + Send;

    fn hide_subscription(
        &self,
        binding: EntityBinding,
    ) -> impl Future<Output = Result<(), Refusal>> + Send;
}

pub struct SubscriptionDelete<H, B> {
    namespace: NamespaceName,
    fallback: H,
    backend: B,
}

impl<H, B> SubscriptionDelete<H, B> {
    pub fn new(namespace: NamespaceName, fallback: H, backend: B) -> Self {
        Self {
            namespace,
            fallback,
            backend,
        }
    }

    fn target(&self, head: &AuthorizedHead) -> Result<Option<EntityPath>, Refusal> {
        if head.method() != Method::DELETE {
            return Ok(None);
        }
        let Address::Subscription { topic, name } = head.address() else {
            return Ok(None);
        };
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        if head.profile() != Profile::DefinitionDelete {
            return Err(Refusal::Invalid);
        }
        let path = topic.subscription(name).map_err(|_| Refusal::Invalid)?;
        if !super::xml::valid_scalar(path.as_str()) {
            return Err(Refusal::Invalid);
        }
        Ok(Some(path))
    }
}

impl<H: Handler, B: SubscriptionDeleteBackend> Handler for SubscriptionDelete<H, B> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if self.target(head)?.is_some() {
            Ok(BodyMode::Empty)
        } else {
            self.fallback.select(head)
        }
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            let Some(path) = self.target(head)? else {
                return self.fallback.handle(request).await;
            };
            let binding = self
                .backend
                .bind_subscription_delete(self.namespace.clone(), path.clone())
                .await?;
            if binding.namespace() != &self.namespace
                || binding.target() != &path
                || binding.owner() != &path
            {
                return Err(Refusal::Internal);
            }
            if binding.kind() != EntityBindingKind::Subscription {
                return Err(Refusal::NotFound);
            }
            #[cfg(feature = "workload-tls")]
            if head
                .connection
                .as_ref()
                .is_some_and(|connection| connection.ensure_live().is_err())
            {
                return Err(Refusal::Forbidden);
            }
            self.backend.hide_subscription(binding).await?;
            Ok(Reply::new(StatusCode::OK, Vec::new()))
        })
    }
}
