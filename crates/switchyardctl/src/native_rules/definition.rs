use admin_api::wire::{
    self, correlation_operand::Value as WireOperand, rule_create_filter::Filter as CreateFilter,
    subscription_rule_filter::Filter as WireFilter,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Definition {
    pub filter: Filter,
    pub sql_action: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Filter {
    MatchAll(bool),
    Sql(String),
    Correlation(Box<Correlation>),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Correlation {
    correlation_id: Option<String>,
    message_id: Option<String>,
    to: Option<String>,
    reply_to: Option<String>,
    subject: Option<String>,
    session_id: Option<String>,
    reply_to_session_id: Option<String>,
    content_type: Option<String>,
    #[serde(default)]
    application_properties: Vec<Property>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Property {
    name: String,
    operand: Operand,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Operand {
    Bool(bool),
    Int(i32),
    Long(i64),
    Uint(u32),
    Ulong(u64),
    String(String),
    Binary(Vec<u8>),
    AmqpScalar(Vec<u8>),
}

impl From<Operand> for WireOperand {
    fn from(operand: Operand) -> Self {
        match operand {
            Operand::Bool(value) => Self::BoolValue(value),
            Operand::Int(value) => Self::IntValue(value),
            Operand::Long(value) => Self::LongValue(value),
            Operand::Uint(value) => Self::UintValue(value),
            Operand::Ulong(value) => Self::UlongValue(value),
            Operand::String(value) => Self::StringValue(value),
            Operand::Binary(value) => Self::BinaryValue(value),
            Operand::AmqpScalar(value) => Self::AmqpScalar(value),
        }
    }
}

impl From<WireOperand> for Operand {
    fn from(operand: WireOperand) -> Self {
        match operand {
            WireOperand::BoolValue(value) => Self::Bool(value),
            WireOperand::IntValue(value) => Self::Int(value),
            WireOperand::LongValue(value) => Self::Long(value),
            WireOperand::UintValue(value) => Self::Uint(value),
            WireOperand::UlongValue(value) => Self::Ulong(value),
            WireOperand::StringValue(value) => Self::String(value),
            WireOperand::BinaryValue(value) => Self::Binary(value),
            WireOperand::AmqpScalar(value) => Self::AmqpScalar(value),
        }
    }
}

impl From<Filter> for wire::RuleCreateFilter {
    fn from(filter: Filter) -> Self {
        let filter = match filter {
            Filter::MatchAll(value) => CreateFilter::MatchAll(value),
            Filter::Sql(value) => CreateFilter::Sql(value),
            Filter::Correlation(value) => {
                CreateFilter::Correlation(wire::RuleCreateCorrelation(wire::RuleCorrelation {
                    correlation_id: value.correlation_id,
                    message_id: value.message_id,
                    to: value.to,
                    reply_to: value.reply_to,
                    subject: value.subject,
                    session_id: value.session_id,
                    reply_to_session_id: value.reply_to_session_id,
                    content_type: value.content_type,
                    application_properties: value
                        .application_properties
                        .into_iter()
                        .map(|item| wire::RuleApplicationProperty {
                            name: item.name,
                            operand: Some(wire::CorrelationOperand {
                                value: Some(item.operand.into()),
                            }),
                        })
                        .collect(),
                }))
            }
        };
        Self {
            filter: Some(filter),
        }
    }
}

impl TryFrom<WireFilter> for Filter {
    type Error = &'static str;

    fn try_from(filter: WireFilter) -> Result<Self, Self::Error> {
        Ok(match filter {
            WireFilter::MatchAll(value) => Self::MatchAll(value),
            WireFilter::Sql(value) => Self::Sql(value),
            WireFilter::Correlation(value) => Self::Correlation(Box::new(Correlation {
                correlation_id: value.correlation_id,
                message_id: value.message_id,
                to: value.to,
                reply_to: value.reply_to,
                subject: value.subject,
                session_id: value.session_id,
                reply_to_session_id: value.reply_to_session_id,
                content_type: value.content_type,
                application_properties: value
                    .application_properties
                    .into_iter()
                    .map(|item| {
                        let operand = item
                            .operand
                            .and_then(|operand| operand.value)
                            .ok_or("server omitted a typed rule operand")?;
                        Ok(Property {
                            name: item.name,
                            operand: operand.into(),
                        })
                    })
                    .collect::<Result<_, Self::Error>>()?,
            })),
        })
    }
}

pub(super) fn json(rule: wire::SubscriptionRule) -> Result<serde_json::Value, String> {
    let filter = rule
        .filter
        .and_then(|filter| filter.filter)
        .ok_or("server omitted the rule filter")?;
    let filter = Filter::try_from(filter)?;
    Ok(json!({
        "name": rule.name,
        "filter": filter,
        "sql_action": rule.sql_action,
        "created_at_millis": rule.created_at_millis,
        "generation": rule.generation,
    }))
}
