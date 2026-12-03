use domain::{EntityPath, MAX_RULE_PAGE, NamespaceName, RuleName, SubscriptionName};
use prost::Message;
use tonic::{Request, Response, Status};

use super::{BackendErrorClassifier, EntityRpc, denied};
use crate::{
    EntityBackend,
    native_rules::{Backend, Error, MAX_RULE_REPLY_BYTES, Operation, Reply, Scope},
    wire,
};

mod conversion;

const MAX_CURSOR: usize = 1_024;

fn status(error: Error) -> Status {
    match error {
        Error::Invalid => Status::invalid_argument("invalid subscription rule request"),
        Error::Missing => Status::not_found("subscription or rule not found"),
        Error::Duplicate => Status::already_exists("rule already exists"),
        Error::Stale => Status::failed_precondition("subscription incarnation changed"),
        Error::Limit => Status::resource_exhausted("subscription rule limit reached"),
        Error::Unsupported => Status::unimplemented("native rules unsupported by this owner"),
        Error::Unavailable => Status::unavailable("rule backend unavailable"),
        Error::Precondition => Status::failed_precondition("rule operation refused"),
        Error::Unknown => {
            Status::internal("rule mutation may have committed; do not automatically resubmit")
        }
        Error::Internal => Status::internal("rule operation failed"),
    }
}

struct Target {
    scope: Scope,
    path: EntityPath,
}

impl Target {
    fn new(namespace: NamespaceName, scope: wire::RuleScope) -> Result<Self, Error> {
        let topic = EntityPath::new(scope.topic).map_err(|_| Error::Invalid)?;
        if topic.is_dead_letter_queue() || topic.is_subscription() || topic.is_management() {
            return Err(Error::Invalid);
        }
        let subscription = SubscriptionName::new(scope.subscription).map_err(|_| Error::Invalid)?;
        let path = topic
            .subscription(&subscription)
            .map_err(|_| Error::Invalid)?;
        if scope.expected_generation == Some(0) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            path,
            scope: Scope {
                namespace,
                topic,
                subscription,
                expected_generation: scope.expected_generation,
            },
        })
    }

    fn cursor_prefix(&self, generation: u64) -> Vec<u8> {
        let mut bytes = vec![1];
        bytes.extend_from_slice(&generation.to_be_bytes());
        bytes.extend_from_slice(self.scope.namespace.as_str().as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(self.path.as_str().as_bytes());
        bytes.push(0);
        bytes
    }

    fn use_cursor(&mut self, cursor: &[u8]) -> Result<RuleName, Error> {
        if cursor.len() > MAX_CURSOR {
            return Err(Error::Invalid);
        }
        let generation = cursor
            .get(1..9)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_be_bytes)
            .filter(|generation| *generation != 0)
            .ok_or(Error::Invalid)?;
        if self
            .scope
            .expected_generation
            .is_some_and(|value| value != generation)
        {
            return Err(Error::Invalid);
        }
        let prefix = self.cursor_prefix(generation);
        let name = cursor
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::Invalid)?;
        let name = std::str::from_utf8(name).map_err(|_| Error::Invalid)?;
        let after = RuleName::new(name).map_err(|_| Error::Invalid)?;
        if name != after.as_str() {
            return Err(Error::Invalid);
        }
        self.scope.expected_generation = Some(generation);
        Ok(after)
    }
}

fn rule_name(name: String) -> Result<RuleName, Status> {
    RuleName::new(name).map_err(|_| status(Error::Invalid))
}

impl<B, C> EntityRpc<B, C>
where
    B: EntityBackend + Backend,
    C: BackendErrorClassifier<B::Error>,
{
    fn rule_target(&self, scope: Option<wire::RuleScope>) -> Result<Target, Status> {
        let requested = scope.ok_or_else(|| status(Error::Invalid))?;
        let namespace =
            NamespaceName::new(requested.namespace.as_str()).map_err(|_| status(Error::Invalid))?;
        if &namespace != self.service.namespace() {
            return Err(denied());
        }
        Target::new(namespace, requested).map_err(status)
    }

    async fn submit_rule(&self, scope: Scope, operation: Operation) -> Result<Reply, Status> {
        #[cfg(feature = "workload-tls")]
        if self
            .connection
            .as_ref()
            .is_some_and(|connection| connection.ensure_live().is_err())
        {
            return Err(super::unauthenticated());
        }
        self.service
            .backend()
            .subscription_rules(scope, operation)
            .await
            .map_err(status)
    }
}

#[tonic::async_trait]
impl<B, C> wire::subscription_rule_service_server::SubscriptionRuleService for EntityRpc<B, C>
where
    B: EntityBackend + Backend,
    C: BackendErrorClassifier<B::Error> + 'static,
{
    async fn create_rule(
        &self,
        request: Request<wire::CreateRuleRequest>,
    ) -> Result<Response<wire::RuleMutation>, Status> {
        self.authorize(request.metadata())?;
        let body = request.into_inner();
        let target = self.rule_target(body.scope)?;
        let name = rule_name(body.name)?;
        let filter = conversion::filter(body.filter).map_err(status)?;
        let action = body.sql_action.map(domain::SqlRuleAction::new);
        let reply = self
            .submit_rule(
                target.scope,
                Operation::Create {
                    name,
                    filter: Box::new(filter),
                    action,
                },
            )
            .await?;
        Ok(Response::new(wire::RuleMutation {
            generation: reply.generation,
        }))
    }

    async fn get_rule(
        &self,
        request: Request<wire::GetRuleRequest>,
    ) -> Result<Response<wire::SubscriptionRule>, Status> {
        self.authorize(request.metadata())?;
        let body = request.into_inner();
        let target = self.rule_target(body.scope)?;
        let reply = self
            .submit_rule(target.scope, Operation::Get(rule_name(body.name)?))
            .await?;
        let [rule] = reply
            .rules
            .try_into()
            .map_err(|_| status(Error::Internal))?;
        Ok(Response::new(
            conversion::definition(rule, reply.generation).map_err(status)?,
        ))
    }

    async fn list_rules(
        &self,
        request: Request<wire::ListRulesRequest>,
    ) -> Result<Response<wire::ListRulesResponse>, Status> {
        self.authorize(request.metadata())?;
        let body = request.into_inner();
        let mut target = self.rule_target(body.scope)?;
        if !(1..=MAX_RULE_PAGE).contains(&body.page_size) {
            return Err(status(Error::Invalid));
        }
        let after = body
            .continuation
            .as_deref()
            .map(|cursor| target.use_cursor(cursor))
            .transpose()
            .map_err(status)?;
        let limit = body.page_size as usize;
        let reply = self
            .submit_rule(target.scope.clone(), Operation::List { after, limit })
            .await?;
        let mut page = wire::ListRulesResponse {
            generation: reply.generation,
            ..Default::default()
        };
        let mut bytes = page.encoded_len();
        let mut last = None;
        for rule in reply.rules {
            let name = rule.name.clone();
            let wire_rule = conversion::definition(rule, reply.generation).map_err(status)?;
            // At most six bytes for the repeated field tag and length prefix.
            let size = 6 + wire_rule.encoded_len();
            if page.rules.len() == limit || bytes + size > MAX_RULE_REPLY_BYTES - MAX_CURSOR - 8 {
                let last: RuleName = last.ok_or_else(|| status(Error::Limit))?;
                let mut cursor = target.cursor_prefix(reply.generation);
                cursor.extend_from_slice(last.as_str().as_bytes());
                page.continuation = Some(cursor);
                break;
            }
            bytes += size;
            page.rules.push(wire_rule);
            last = Some(name);
        }
        Ok(Response::new(page))
    }

    async fn delete_rule(
        &self,
        request: Request<wire::DeleteRuleRequest>,
    ) -> Result<Response<wire::RuleMutation>, Status> {
        self.authorize(request.metadata())?;
        let body = request.into_inner();
        let target = self.rule_target(body.scope)?;
        let reply = self
            .submit_rule(target.scope, Operation::Delete(rule_name(body.name)?))
            .await?;
        Ok(Response::new(wire::RuleMutation {
            generation: reply.generation,
        }))
    }
}
