use std::collections::BTreeMap;

use domain::{CorrelationFilter, CorrelationValue, RuleDefinition, RuleFilter, SqlRuleFilter};
use message_content::{Binary, Text, Value, Width};

use crate::{
    native_rules::{Error, MAX_CORRELATION_PROPERTIES},
    wire::{self, correlation_operand::Value as Operand, subscription_rule_filter::Filter},
};

fn operand(value: Operand) -> Option<CorrelationValue> {
    let value = match value {
        Operand::BoolValue(value) => Value::Bool(value),
        Operand::IntValue(value) => Value::Int(value),
        Operand::LongValue(value) => Value::Long(value),
        Operand::UintValue(value) => Value::UInt(value),
        Operand::UlongValue(value) => Value::ULong(value),
        Operand::StringValue(text) => Value::String(Text {
            width: width(text.len()),
            text,
        }),
        Operand::BinaryValue(bytes) => Value::Binary(Binary {
            width: width(bytes.len()),
            bytes,
        }),
        Operand::AmqpScalar(bytes) => {
            let raw = CorrelationValue::new(bytes).ok()?;
            let canonical = CorrelationValue::from_property(&raw.decode_scalar()?).ok()?;
            return (raw == canonical).then_some(raw);
        }
    };
    CorrelationValue::from_property(&value).ok()
}

fn width(len: usize) -> Width {
    if len <= usize::from(u8::MAX) {
        Width::One
    } else {
        Width::Four
    }
}

fn project(value: CorrelationValue) -> Result<Operand, Error> {
    let decoded = value.decode_scalar().ok_or(Error::Internal)?;
    if CorrelationValue::from_property(&decoded).ok().as_ref() != Some(&value) {
        return Ok(Operand::AmqpScalar(value.as_bytes().to_vec()));
    }
    Ok(match decoded {
        Value::Bool(value) => Operand::BoolValue(value),
        Value::Int(value) => Operand::IntValue(value),
        Value::Long(value) => Operand::LongValue(value),
        Value::UInt(value) => Operand::UintValue(value),
        Value::ULong(value) => Operand::UlongValue(value),
        Value::String(value) => Operand::StringValue(value.text),
        Value::Binary(value) => Operand::BinaryValue(value.bytes),
        _ => Operand::AmqpScalar(value.as_bytes().to_vec()),
    })
}

pub(super) fn filter(filter: Option<wire::SubscriptionRuleFilter>) -> Result<RuleFilter, Error> {
    let filter = filter
        .and_then(|value| value.filter)
        .ok_or(Error::Invalid)?;
    match filter {
        Filter::MatchAll(true) => Ok(RuleFilter::True),
        Filter::MatchAll(false) => Ok(RuleFilter::False),
        Filter::Sql(expression) => Ok(RuleFilter::Sql(SqlRuleFilter::new(expression))),
        Filter::Correlation(filter) => {
            if filter.application_properties.len() > MAX_CORRELATION_PROPERTIES {
                return Err(Error::Invalid);
            }
            let mut application_properties = BTreeMap::new();
            for property in filter.application_properties {
                let value = property
                    .operand
                    .and_then(|operand| operand.value)
                    .and_then(operand)
                    .ok_or(Error::Invalid)?;
                if application_properties
                    .insert(property.name.to_ascii_lowercase(), value)
                    .is_some()
                {
                    return Err(Error::Invalid);
                }
            }
            Ok(RuleFilter::Correlation(CorrelationFilter {
                correlation_id: filter.correlation_id,
                message_id: filter.message_id,
                to: filter.to,
                reply_to: filter.reply_to,
                subject: filter.subject,
                session_id: filter.session_id,
                reply_to_session_id: filter.reply_to_session_id,
                content_type: filter.content_type,
                application_properties,
            }))
        }
    }
}

pub(super) fn definition(
    rule: RuleDefinition,
    generation: u64,
) -> Result<wire::SubscriptionRule, Error> {
    let filter = match rule.filter {
        RuleFilter::True => Filter::MatchAll(true),
        RuleFilter::False => Filter::MatchAll(false),
        RuleFilter::Sql(filter) => Filter::Sql(filter.expression().to_owned()),
        RuleFilter::Correlation(filter) => {
            if filter.application_properties.len() > MAX_CORRELATION_PROPERTIES {
                return Err(Error::Unsupported);
            }
            let application_properties = filter
                .application_properties
                .into_iter()
                .map(|(name, value)| {
                    Ok(wire::RuleApplicationProperty {
                        name,
                        operand: Some(wire::CorrelationOperand {
                            value: Some(project(value)?),
                        }),
                    })
                })
                .collect::<Result<Vec<_>, Error>>()?;
            Filter::Correlation(wire::RuleCorrelation {
                correlation_id: filter.correlation_id,
                message_id: filter.message_id,
                to: filter.to,
                reply_to: filter.reply_to,
                subject: filter.subject,
                session_id: filter.session_id,
                reply_to_session_id: filter.reply_to_session_id,
                content_type: filter.content_type,
                application_properties,
            })
        }
    };
    Ok(wire::SubscriptionRule {
        name: rule.name.display_name().to_owned(),
        filter: Some(wire::SubscriptionRuleFilter {
            filter: Some(filter),
        }),
        sql_action: rule.action.map(|action| action.expression().to_owned()),
        created_at_millis: rule.created_at.as_millis(),
        generation,
    })
}
