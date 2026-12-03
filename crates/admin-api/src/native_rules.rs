//! Typed requests at the native rule service's serialized owner boundary.

use std::future::Future;

use domain::{
    EntityPath, NamespaceName, RuleDefinition, RuleFilter, RuleName, SqlRuleAction,
    SubscriptionName,
};

mod correlation;
pub use correlation::RuleCreateCorrelation;

/// Wire bounds, separate from the domain's filter, action, and rule-count limits.
pub const MAX_RULE_REQUEST_BYTES: usize = 320 * 1024;
pub const MAX_RULE_REPLY_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_CORRELATION_PROPERTIES: usize = 1_024;

#[derive(Clone, Debug)]
pub struct Scope {
    pub namespace: NamespaceName,
    pub topic: EntityPath,
    pub subscription: SubscriptionName,
    pub expected_generation: Option<u64>,
}

#[derive(Debug)]
pub enum Operation {
    Create {
        name: RuleName,
        filter: Box<RuleFilter>,
        action: Option<SqlRuleAction>,
    },
    Get(RuleName),
    List {
        after: Option<RuleName>,
        limit: usize,
    },
    Delete(RuleName),
}

/// All results derive from the same owner turn and the same subscription generation.
pub struct Reply {
    pub generation: u64,
    pub rules: Vec<RuleDefinition>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Error {
    Invalid,
    Missing,
    Duplicate,
    Stale,
    Limit,
    Unsupported,
    Unavailable,
    Precondition,
    Unknown,
    Internal,
}

pub trait Backend: Send + Sync + 'static {
    fn subscription_rules(
        &self,
        scope: Scope,
        operation: Operation,
    ) -> impl Future<Output = Result<Reply, Error>> + Send;
}
