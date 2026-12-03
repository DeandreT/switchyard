//! Input grammar for the pinned SDKs' RuleDescription, with no extension nodes.
use std::collections::BTreeMap;

use domain::{
    CorrelationFilter, CorrelationValue, RuleFilter, RuleName, SqlRuleAction, SqlRuleFilter,
};
use message_content::{Text, Value, Width};
use roxmltree::Node;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::{
    RuleCreate,
    xml::{XSD, XSI},
};
use crate::atom::{
    https::Refusal,
    xml::{CONNECT, blank, description, parse_definition, scalar_fields},
};

type Result<T> = std::result::Result<T, Refusal>;

pub(super) fn create(bytes: &[u8], expected: &RuleName) -> Result<RuleCreate> {
    let doc = parse_definition(bytes).map_err(|_| Refusal::Invalid)?;
    let rule = description(&doc).map_err(|_| Refusal::Invalid)?;
    if !rule.has_tag_name((CONNECT, "RuleDescription")) {
        return Err(Refusal::Invalid);
    }
    let mut members = members(rule)?;
    let name = RuleName::new(text(take(&mut members, "Name")?)?).map_err(|_| Refusal::Invalid)?;
    if &name != expected {
        return Err(Refusal::Invalid);
    }
    let filter = filter(take(&mut members, "Filter")?)?;
    let action = members.remove("Action").map(action).transpose()?;
    if !members.is_empty() {
        return Err(Refusal::Unsupported);
    }
    Ok(RuleCreate {
        name,
        filter,
        action,
    })
}

fn filter(node: Node<'_, '_>) -> Result<RuleFilter> {
    let kind = xml_type(node)?;
    match kind {
        "TrueFilter" if sql(node)? == "1=1" => Ok(RuleFilter::True),
        "FalseFilter" if sql(node)? == "1=0" => Ok(RuleFilter::False),
        "SqlFilter" => Ok(RuleFilter::Sql(SqlRuleFilter::new(sql(node)?))),
        "CorrelationFilter" => Ok(RuleFilter::Correlation(correlation(node)?)),
        _ => Err(Refusal::Unsupported),
    }
}

fn action(node: Node<'_, '_>) -> Result<SqlRuleAction> {
    if xml_type(node)? != "SqlRuleAction" {
        return Err(Refusal::Unsupported);
    }
    Ok(SqlRuleAction::new(sql(node)?))
}

fn sql<'a>(node: Node<'a, '_>) -> Result<&'a str> {
    let mut fields = scalar_fields(node.children()).map_err(|_| Refusal::Unsupported)?;
    if fields
        .remove("Parameters")
        .is_some_and(|value| !value.is_empty())
    {
        return Err(Refusal::Unsupported);
    }
    let expression = fields.remove("SqlExpression").ok_or(Refusal::Invalid)?;
    if !fields.is_empty() {
        return Err(Refusal::Unsupported);
    }
    Ok(expression)
}

fn correlation(node: Node<'_, '_>) -> Result<CorrelationFilter> {
    let mut fields = members(node)?;
    let mut application_properties = BTreeMap::new();
    if let Some(properties) = fields.remove("Properties") {
        if properties.attributes().len() != 0 {
            return Err(Refusal::Invalid);
        }
        for property in properties.children().filter(|node| !blank(*node)) {
            if !property.has_tag_name((CONNECT, "KeyValueOfstringanyType"))
                || property.attributes().len() != 0
            {
                return Err(Refusal::Unsupported);
            }
            let mut pair = members(property)?;
            let key = text(take(&mut pair, "Key")?)?.to_ascii_lowercase();
            let value = property_value(take(&mut pair, "Value")?)?;
            if !pair.is_empty() || application_properties.insert(key, value).is_some() {
                return Err(Refusal::Invalid);
            }
        }
    }
    let mut get = |key| {
        fields
            .remove(key)
            .map(|node| text(node).map(str::to_owned))
            .transpose()
    };
    let result = CorrelationFilter {
        correlation_id: get("CorrelationId")?,
        message_id: get("MessageId")?,
        to: get("To")?,
        reply_to: get("ReplyTo")?,
        subject: get("Label")?,
        session_id: get("SessionId")?,
        reply_to_session_id: get("ReplyToSessionId")?,
        content_type: get("ContentType")?,
        application_properties,
    };
    if !fields.is_empty() {
        return Err(Refusal::Unsupported);
    }
    Ok(result)
}

fn property_value(node: Node<'_, '_>) -> Result<CorrelationValue> {
    let (prefix, kind) = xml_type(node)?
        .split_once(':')
        .ok_or(Refusal::Unsupported)?;
    if node.lookup_namespace_uri(Some(prefix)) != Some(XSD) {
        return Err(Refusal::Unsupported);
    }
    let input = text_content(node)?;
    let value = match kind {
        "string" => Value::String(Text {
            text: input.to_owned(),
            width: if u8::try_from(input.len()).is_ok() {
                Width::One
            } else {
                Width::Four
            },
        }),
        "int" => Value::Int(input.parse().map_err(|_| Refusal::Invalid)?),
        "long" => Value::Long(input.parse().map_err(|_| Refusal::Invalid)?),
        "boolean" => Value::Bool(match input {
            "true" | "1" => true,
            "false" | "0" => false,
            _ => return Err(Refusal::Invalid),
        }),
        "double" => {
            let number: f64 = input.parse().map_err(|_| Refusal::Invalid)?;
            if !number.is_finite() {
                return Err(Refusal::Unsupported);
            }
            Value::Double(number.to_bits())
        }
        "dateTime" => {
            let nanos = OffsetDateTime::parse(input, &Rfc3339)
                .map_err(|_| Refusal::Invalid)?
                .unix_timestamp_nanos();
            if nanos % 1_000_000 != 0 {
                return Err(Refusal::Unsupported);
            }
            Value::Timestamp(i64::try_from(nanos / 1_000_000).map_err(|_| Refusal::Unsupported)?)
        }
        _ => return Err(Refusal::Unsupported),
    };
    CorrelationValue::from_property(&value).map_err(|_| Refusal::Invalid)
}

fn members<'a, 'input: 'a>(node: Node<'a, 'input>) -> Result<BTreeMap<&'a str, Node<'a, 'input>>> {
    let mut fields = BTreeMap::new();
    for field in node.children().filter(|node| !blank(*node)) {
        if !field.is_element()
            || field.tag_name().namespace() != Some(CONNECT)
            || fields.insert(field.tag_name().name(), field).is_some()
        {
            return Err(Refusal::Invalid);
        }
    }
    Ok(fields)
}

fn take<'a, 'input>(
    fields: &mut BTreeMap<&str, Node<'a, 'input>>,
    key: &str,
) -> Result<Node<'a, 'input>> {
    fields.remove(key).ok_or(Refusal::Invalid)
}

fn xml_type<'a>(node: Node<'a, '_>) -> Result<&'a str> {
    if node.attributes().len() != 1 {
        return Err(Refusal::Invalid);
    }
    node.attribute((XSI, "type")).ok_or(Refusal::Invalid)
}

fn text<'a>(node: Node<'a, '_>) -> Result<&'a str> {
    if node.attributes().len() != 0 {
        return Err(Refusal::Invalid);
    }
    text_content(node)
}

fn text_content<'a>(node: Node<'a, '_>) -> Result<&'a str> {
    let mut children = node.children();
    if children.next().is_some_and(|child| !child.is_text()) || children.next().is_some() {
        return Err(Refusal::Invalid);
    }
    Ok(node.text().unwrap_or(""))
}
