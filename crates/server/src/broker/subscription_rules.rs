use admin_api::native_rules::{Backend, Error, Operation, Reply, Scope};
use cluster::consensus::driver::primary::PrimaryError;
use domain::{
    BrokerError, CommandKind, CommandOutcome, EntityBinding, EntityBindingKind, MAX_RULE_PAGE,
};
use storage::StateStore;

use crate::{BrokerHandle, Clock, LocalProposer, ProposeError};

use super::Request;

impl Backend for BrokerHandle {
    async fn subscription_rules(&self, scope: Scope, operation: Operation) -> Result<Reply, Error> {
        let is_read = matches!(operation, Operation::Get(_) | Operation::List { .. });
        let (reply, result) = flume::bounded(1);
        self.enqueue(Request::NativeSubscriptionRules {
            scope,
            operation,
            reply,
        })
        .await
        .map_err(|_| Error::Unavailable)?;
        result.recv_async().await.map_err(|_| {
            if is_read {
                Error::Unavailable
            } else {
                Error::Unknown
            }
        })?
    }
}

pub(super) fn execute<S: StateStore, C: Clock>(
    proposer: &LocalProposer<S, C>,
    scope: Scope,
    operation: Operation,
) -> Result<Reply, Error> {
    let machine = proposer.machine();
    let member = machine
        .admin_subscription(&scope.namespace, &scope.topic, &scope.subscription)
        .map_err(|_| Error::Internal)?
        .ok_or(Error::Missing)?;
    // No other owner operation can run between the checked catalog read,
    // authority capture, continuation check and read or bound mutation.
    let binding = machine
        .bind_entity(&scope.namespace, &member.path)
        .map_err(domain_error)?;
    if binding.kind() != EntityBindingKind::Subscription || binding.owner() != &member.path {
        return Err(Error::Internal);
    }
    let generation = binding.generation();
    if scope
        .expected_generation
        .is_some_and(|expected| expected != generation)
    {
        return Err(Error::Stale);
    }

    let rules = match operation {
        Operation::Get(name) => {
            let rules = machine
                .admin_rule_catalog(&scope.namespace, binding.target())
                .map_err(|_| Error::Internal)?;
            vec![
                rules
                    .into_iter()
                    .find(|rule| rule.name == name)
                    .ok_or(Error::Missing)?,
            ]
        }
        Operation::List { after, limit } if (1..=MAX_RULE_PAGE as usize).contains(&limit) => {
            machine
                .admin_rule_catalog(&scope.namespace, binding.target())
                .map_err(|_| Error::Internal)?
                .into_iter()
                .filter(|rule| after.as_ref().is_none_or(|name| &rule.name > name))
                .take(limit + 1)
                .collect()
        }
        Operation::List { .. } => return Err(Error::Invalid),
        Operation::Create {
            name,
            filter,
            action,
        } => apply(
            proposer,
            &binding,
            match action {
                Some(action) => CommandKind::CreateRuleWithAction {
                    name,
                    filter: *filter,
                    action,
                },
                None => CommandKind::CreateRule {
                    name,
                    filter: *filter,
                },
            },
            CommandOutcome::RuleCreated,
        )?,
        Operation::Delete(name) => apply(
            proposer,
            &binding,
            CommandKind::DeleteRule { name },
            CommandOutcome::RuleDeleted,
        )?,
    };
    Ok(Reply { generation, rules })
}

fn apply<S: StateStore, C: Clock>(
    proposer: &LocalProposer<S, C>,
    binding: &EntityBinding,
    kind: CommandKind,
    expected: CommandOutcome,
) -> Result<Vec<domain::RuleDefinition>, Error> {
    if proposer
        .propose_bound(binding, kind)
        .map_err(propose_error)?
        != expected
    {
        return Err(Error::Unknown);
    }
    Ok(Vec::new())
}

fn propose_error(error: ProposeError) -> Error {
    match error {
        ProposeError::ClockWentBackward { .. }
        | ProposeError::Primary(PrimaryError::ClockRegression { .. }) => Error::Precondition,
        ProposeError::Primary(PrimaryError::Unavailable) => Error::Unavailable,
        ProposeError::Primary(PrimaryError::Unknown)
        | ProposeError::LocalTopicOutcomeUnknown
        | ProposeError::Broker(BrokerError::Storage(_)) => Error::Unknown,
        ProposeError::Primary(
            PrimaryError::WrongNamespace
            | PrimaryError::InvalidCommand(_)
            | PrimaryError::UnstagedReceiveDelete
            | PrimaryError::InvalidRead,
        ) => Error::Invalid,
        ProposeError::Primary(PrimaryError::Read(error)) | ProposeError::Broker(error) => {
            domain_error(error)
        }
        _ => Error::Internal,
    }
}

fn domain_error(error: BrokerError) -> Error {
    match error {
        BrokerError::EntityNotFound
        | BrokerError::SubscriptionNotFound
        | BrokerError::RuleNotFound { .. } => Error::Missing,
        BrokerError::StaleEntityBinding => Error::Stale,
        BrokerError::RuleAlreadyExists { .. } => Error::Duplicate,
        BrokerError::RuleConfig(_) => Error::Invalid,
        BrokerError::RuleLimitExceeded { .. } | BrokerError::SqlRuleLimitExceeded { .. } => {
            Error::Limit
        }
        BrokerError::CapacityStateUnsupported => Error::Unsupported,
        _ => Error::Internal,
    }
}

#[cfg(test)]
mod tests {
    use domain::Timestamp;

    use super::*;

    #[test]
    fn propose_error_preserves_primary_and_domain_boundaries() {
        assert_eq!(
            propose_error(PrimaryError::Unavailable.into()),
            Error::Unavailable
        );
        assert_eq!(propose_error(PrimaryError::Unknown.into()), Error::Unknown);
        assert_eq!(
            propose_error(
                PrimaryError::ClockRegression {
                    now: Timestamp::from_millis(100),
                    floor: Timestamp::from_millis(1_000),
                    allowed_millis: 500,
                }
                .into()
            ),
            Error::Precondition
        );
        assert_eq!(
            propose_error(PrimaryError::WrongNamespace.into()),
            Error::Invalid
        );
        assert_eq!(
            propose_error(PrimaryError::Read(BrokerError::StaleEntityBinding).into()),
            Error::Stale
        );
        assert_eq!(
            propose_error(BrokerError::CapacityStateUnsupported.into()),
            Error::Unsupported
        );
    }
}
