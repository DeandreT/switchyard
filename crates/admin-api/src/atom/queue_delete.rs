//! Queue-only Delete on an explicitly installed authenticated HTTPS handler.

use std::future::Future;

use domain::{EntityBinding, EntityBindingKind, EntityPath, NamespaceName};
use hyper::{Method, StatusCode};

use super::https::{
    Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile, Refusal,
    Reply,
};

/// Captures the authorized name once and commits only against that binding.
/// A successful hide transfers cleanup custody to the backend.
pub trait QueueDeleteBackend: Send + Sync + 'static {
    fn bind_queue_delete(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
    ) -> impl Future<Output = Result<EntityBinding, Refusal>> + Send;

    fn hide_queue(
        &self,
        binding: EntityBinding,
    ) -> impl Future<Output = Result<(), Refusal>> + Send;
}

pub struct QueueDelete<H, B> {
    namespace: NamespaceName,
    definitions: H,
    backend: B,
}

impl<H, B> QueueDelete<H, B> {
    pub fn new(namespace: NamespaceName, definitions: H, backend: B) -> Self {
        Self {
            namespace,
            definitions,
            backend,
        }
    }

    pub(super) fn target<'a>(&self, head: &'a AuthorizedHead) -> Result<&'a EntityPath, Refusal> {
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        match head.address() {
            Address::Entity(path)
                if head.profile() == Profile::DefinitionDelete
                    && super::xml::valid_scalar(path.as_str()) =>
            {
                Ok(path)
            }
            _ => Err(Refusal::Invalid),
        }
    }
}

impl<H, B: QueueDeleteBackend> QueueDelete<H, B> {
    pub(super) async fn bind(&self, head: &AuthorizedHead) -> Result<EntityBinding, Refusal> {
        let path = self.target(head)?;
        let binding = self
            .backend
            .bind_queue_delete(self.namespace.clone(), path.clone())
            .await?;
        if binding.namespace() != &self.namespace
            || binding.target() != path
            || binding.owner() != path
        {
            return Err(Refusal::Internal);
        }
        Ok(binding)
    }

    pub(super) async fn hide_queue(&self, binding: EntityBinding) -> Result<Reply, Refusal> {
        self.backend.hide_queue(binding).await?;
        Ok(Reply::new(StatusCode::OK, Vec::new()))
    }
}

impl<H: Handler, B: QueueDeleteBackend> Handler for QueueDelete<H, B> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if head.method() != Method::DELETE {
            return self.definitions.select(head);
        }
        self.target(head)?;
        Ok(BodyMode::Empty)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            if head.method() != Method::DELETE {
                return self.definitions.handle(request).await;
            }
            let binding = self.bind(head).await?;
            if binding.kind() != EntityBindingKind::Queue {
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
            // Never resolve the path again after a stale binding refusal.
            self.hide_queue(binding).await
        })
    }
}
