//! Ordinary non-finite topics on the same singleton route as queues.
mod finite;
mod xml;
pub use finite::{FiniteTopicBackend, FiniteTopicDefinitions, FiniteTopicWrite};

use std::future::Future;

use domain::{EntityPath, NamespaceName, TopicConfig, TopicConfigUpdate};
use hyper::{Method, StatusCode};

use super::{
    https::{
        Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile,
        Refusal, Reply,
    },
    queue::{self, QueueBackend, QueueDefinitions},
    xml::{Error, description, parse_definition},
};
use crate::{EntityProfile, ServiceError, UnsupportedFeature, rpc::BackendErrorClassifier};

#[derive(Clone, Copy, Debug)]
pub enum TopicWrite {
    Create(TopicConfig),
    Update {
        update: TopicConfigUpdate,
        requires_duplicate_detection: bool,
        duplicate_detection_history_millis: Option<u64>,
    },
}

impl TopicWrite {
    /// Checked on the prospective profile before the serialized owner writes.
    pub fn supports_reply(config: TopicConfig) -> bool {
        xml::check_profile(config).is_ok()
    }
}

pub trait TopicBackend: QueueBackend {
    fn write_topic(
        &self,
        namespace: NamespaceName,
        path: EntityPath,
        write: TopicWrite,
    ) -> impl Future<Output = Result<TopicConfig, ServiceError<Self::Error>>> + Send;
}

/// Installed definition handler. A singleton GET has no requested kind on the
/// wire; the catalog supplies the kind in the same read as the profile.
pub struct TopicDefinitions<B, C> {
    queue: QueueDefinitions<B, C>,
    backend: B,
}

impl<B: TopicBackend, C: BackendErrorClassifier<B::Error> + Clone> TopicDefinitions<B, C> {
    pub fn new(namespace: NamespaceName, backend: B, classifier: C) -> Self {
        Self {
            queue: QueueDefinitions::new(namespace, backend.clone(), classifier),
            backend,
        }
    }

    pub(super) fn failure(&self, error: ServiceError<B::Error>) -> Refusal {
        self.queue.failure(error)
    }

    async fn put(&self, request: &AuthorizedRequest, path: &EntityPath) -> Result<Reply, Refusal> {
        let doc = parse_definition(request.body()).map_err(|_| Refusal::Invalid)?;
        let description = description(&doc).map_err(|_| Refusal::Invalid)?;
        if description.tag_name().name() == "QueueDescription" {
            return self.queue.put(request, path, description).await;
        }
        if !sdk_topic_name(path) {
            return Err(Refusal::Invalid);
        }
        let head = request.head();
        let replace = head.queue_replace();
        let write = xml::write(description, replace).map_err(|_| Refusal::Invalid)?;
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
            .write_topic(head.namespace().clone(), path.clone(), write)
            .await
            .map_err(|error| match error {
                ServiceError::Unsupported(
                    UnsupportedFeature::DuplicateDetection | UnsupportedFeature::DuplicateHistory,
                ) => Refusal::Invalid,
                error => self.queue.failure(error),
            })?;
        reply(
            if replace {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            },
            config,
            path,
        )
    }
}

impl<B: TopicBackend + 'static, C: BackendErrorClassifier<B::Error> + Clone + 'static> Handler
    for TopicDefinitions<B, C>
{
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        self.queue.select(head)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        Box::pin(async move {
            let head = request.head();
            let Address::Entity(path) = head.address() else {
                return self.queue.handle(request).await;
            };
            match (head.method(), head.profile()) {
                (method, Profile::DefinitionSingleton) if method == Method::GET => {
                    match self.queue.get(head, path).await? {
                        EntityProfile::Topic(config) => reply(StatusCode::OK, config, path),
                        EntityProfile::Queue(config) => queue::reply(StatusCode::OK, config, path),
                        _ => Err(Refusal::Unsupported),
                    }
                }
                (method, Profile::DefinitionWrite) if method == Method::PUT => {
                    self.put(&request, path).await
                }
                _ => Err(Refusal::Unsupported),
            }
        })
    }
}

pub(super) fn reply(
    status: StatusCode,
    config: TopicConfig,
    path: &EntityPath,
) -> Result<Reply, Refusal> {
    if !sdk_topic_name(path) {
        return Err(Refusal::Unsupported);
    }
    let bytes = xml::entry(path, config).map_err(|error| match error {
        Error::Invalid => Refusal::Internal,
        Error::Unsupported => Refusal::Unsupported,
    })?;
    Ok(Reply::definition(status, bytes))
}

fn sdk_topic_name(path: &EntityPath) -> bool {
    // Both pinned clients validate the decoded Atom title when reading it.
    // Routing already enforces the length and slash limits.
    let name = path.as_str();
    !name.trim().is_empty() && !name.contains(['@', '?', '#', '*'])
}
