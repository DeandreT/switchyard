use std::future::Future;

use domain::{
    DEFAULT_RULE_NAME, EntityPath, NamespaceName, RuleDefinition, RuleFilter, RuleName,
    SqlRuleAction, SqlRuleFilter, SubscriptionName, Timestamp,
};
use hyper::StatusCode;

use super::{input, xml};
use crate::atom::https::{
    Address, AuthorizedHead, AuthorizedRequest, BodyMode, Handler, HandlerFuture, Profile, Refusal,
    Reply,
};

/// One mutation under the exact subscription's Manage grant.
pub enum RuleMutation {
    Create {
        definition: Box<RuleCreate>,
        reply_bytes: usize,
    },
    UpdateDefaultSql {
        filter: SqlRuleFilter,
        reply_bytes: usize,
    },
    Delete(RuleName),
}

pub struct RuleCreate {
    pub name: RuleName,
    pub filter: RuleFilter,
    pub action: Option<SqlRuleAction>,
}

impl RuleCreate {
    /// Prepare the exact response before committing the command.
    pub fn reply(&self, created_at: Timestamp, limit: usize) -> Result<Vec<u8>, Refusal> {
        let rule = RuleDefinition {
            name: self.name.clone(),
            filter: self.filter.clone(),
            action: self.action.clone(),
            created_at,
        };
        rule_entry(&rule, limit)
    }
}

pub fn rule_entry(rule: &RuleDefinition, limit: usize) -> Result<Vec<u8>, Refusal> {
    xml::document(std::slice::from_ref(rule), false, limit)
}

pub trait RuleWriteBackend: Send + Sync + 'static {
    /// Return a prepared Atom entry after Create or Update, and an empty body after Delete.
    fn mutate_rule(
        &self,
        namespace: NamespaceName,
        topic: EntityPath,
        subscription: SubscriptionName,
        mutation: RuleMutation,
    ) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
}

pub struct RuleWrites<H, B> {
    namespace: NamespaceName,
    downstream: H,
    backend: B,
}

impl<H, B> RuleWrites<H, B> {
    pub fn new(namespace: NamespaceName, downstream: H, backend: B) -> Self {
        Self {
            namespace,
            downstream,
            backend,
        }
    }

    fn selected(head: &AuthorizedHead) -> Option<BodyMode> {
        match head.profile() {
            Profile::RuleCreate | Profile::RuleUpdate => Some(BodyMode::Bytes),
            Profile::RuleDelete => Some(BodyMode::Empty),
            _ => None,
        }
    }
}

impl<H: Handler, B: RuleWriteBackend> Handler for RuleWrites<H, B> {
    fn select(&self, head: &AuthorizedHead) -> Result<BodyMode, Refusal> {
        let Some(mode) = Self::selected(head) else {
            return self.downstream.select(head);
        };
        if head.namespace() != &self.namespace {
            return Err(Refusal::Forbidden);
        }
        Ok(mode)
    }

    fn handle(&self, request: AuthorizedRequest) -> HandlerFuture<'_> {
        if Self::selected(request.head()).is_none() {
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
                name: Some(name),
            } = head.address()
            else {
                return Err(Refusal::Internal);
            };
            let parse = || input::create(request.body(), name);
            let (mutation, status) = match head.profile() {
                Profile::RuleCreate => {
                    let definition = match parse() {
                        Ok(definition) => definition,
                        Err(refusal) => return xml::error(refusal),
                    };
                    (
                        RuleMutation::Create {
                            definition: Box::new(definition),
                            reply_bytes: head.reply_bytes(),
                        },
                        StatusCode::CREATED,
                    )
                }
                Profile::RuleUpdate => {
                    if name.as_str() != DEFAULT_RULE_NAME {
                        return xml::error(Refusal::Unsupported);
                    }
                    let filter = match parse() {
                        Ok(RuleCreate {
                            filter: RuleFilter::Sql(filter),
                            action: None,
                            ..
                        }) => filter,
                        Ok(_) => return xml::error(Refusal::Unsupported),
                        Err(refusal) => return xml::error(refusal),
                    };
                    (
                        RuleMutation::UpdateDefaultSql {
                            filter,
                            reply_bytes: head.reply_bytes(),
                        },
                        StatusCode::OK,
                    )
                }
                Profile::RuleDelete => (RuleMutation::Delete(name.clone()), StatusCode::OK),
                _ => return Err(Refusal::Internal),
            };
            #[cfg(feature = "workload-tls")]
            if head
                .connection
                .as_ref()
                .is_some_and(|connection| connection.ensure_live().is_err())
            {
                return Err(Refusal::Forbidden);
            }
            match self
                .backend
                .mutate_rule(
                    self.namespace.clone(),
                    topic.clone(),
                    subscription.clone(),
                    mutation,
                )
                .await
            {
                Ok(body) if head.profile() != Profile::RuleDelete => {
                    Ok(Reply::definition(status, body))
                }
                Ok(body) if body.is_empty() => Ok(Reply::new(status, body)),
                Ok(_) => Err(Refusal::Internal),
                Err(failure) => xml::error(failure),
            }
        })
    }
}
