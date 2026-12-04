//! Explicitly installed subscription rule administration.
pub(super) mod input;
mod writes;
mod xml;

use std::future::Future;

use domain::{EntityPath, NamespaceName, RuleDefinition, RuleName, SubscriptionName};
pub use writes::{RuleCreate, RuleMutation, RuleWriteBackend, RuleWrites, rule_entry};

use super::https::{
    Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile, Refusal,
    Reply,
};

pub enum RuleQuery {
    Get(RuleName),
    List { skip: u32, limit: u32 },
}

pub trait RuleReadBackend: Send + Sync + 'static {
    /// Read one checked page or named rule in one serialized owner turn.
    fn read_rules(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        query: RuleQuery,
    ) -> impl Future<Output = Result<Vec<RuleDefinition>, Refusal>> + Send;
}

pub struct RuleReads<H, B> {
    namespace: NamespaceName,
    downstream: H,
    backend: B,
}

impl<H, B> RuleReads<H, B> {
    pub fn new(namespace: NamespaceName, downstream: H, backend: B) -> Self {
        Self {
            namespace,
            downstream,
            backend,
        }
    }

    fn selected(head: &AuthorizedHead) -> bool {
        matches!(head.profile(), Profile::RuleGet | Profile::RuleList { .. })
    }
}

impl<H: Handler, B: RuleReadBackend> Handler for RuleReads<H, B> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        if !Self::selected(head) {
            return self.downstream.select(head);
        }
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        Ok(BodyMode::Empty)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        let head = request.head();
        if !Self::selected(head) {
            return self.downstream.handle(request);
        }
        Box::pin(async move {
            let head = request.head();
            if head.namespace() != &self.namespace {
                return Err(Refusal::Forbidden);
            }
            let Address::Rule {
                topic,
                subscription,
                name,
            } = head.address()
            else {
                return Err(Refusal::Internal);
            };
            let query = match (head.profile(), name) {
                (Profile::RuleGet, Some(name)) => RuleQuery::Get(name.clone()),
                (Profile::RuleList { skip, limit }, None) => RuleQuery::List { skip, limit },
                _ => return Err(Refusal::Internal),
            };
            let result = self
                .backend
                .read_rules(
                    self.namespace.clone(),
                    topic.clone(),
                    subscription.clone(),
                    query,
                )
                .await
                .and_then(|rules| match name {
                    Some(name) => match rules.as_slice() {
                        [] => Err(Refusal::NotFound),
                        [rule] if rule.name == *name => {
                            xml::document(&rules, false, head.reply_bytes())
                        }
                        _ => Err(Refusal::Internal),
                    },
                    None => xml::document(&rules, true, head.reply_bytes()),
                });
            match result {
                Ok(bytes) => Ok(Reply::atom_entry(bytes)),
                Err(failure) => xml::error(failure),
            }
        })
    }
}
