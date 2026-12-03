//! Closed Atom entry/feed projection of existing domain rule representations.
use domain::{
    CorrelationFilter, DEFAULT_RULE_NAME, MAX_CORRELATION_VALUE_BYTES, RuleDefinition, RuleFilter,
};
use message_content::{Limits, Value, decode_value};
use quick_xml::{
    Writer,
    events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event},
};
use time::OffsetDateTime;

use crate::atom::{
    https::{Refusal, Reply},
    xml::{ATOM, Bounded, CONNECT, scalar, valid_xml_text, writer, writer_bounded},
};

const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";
const XSD: &str = "http://www.w3.org/2001/XMLSchema";
type Output = Writer<Bounded>;
type Result<T> = std::result::Result<T, Refusal>;

pub(super) fn document(
    rules: &[RuleDefinition],
    feed: bool,
    reply_bytes: usize,
) -> Result<Vec<u8>> {
    let mut w = writer_bounded(reply_bytes);
    emit(
        &mut w,
        Event::Decl(BytesDecl::new("1.0", Some("utf-8"), None)),
    )?;
    if feed {
        start(&mut w, "feed", &[("xmlns", ATOM)])?;
    }
    for rule in rules {
        entry(&mut w, rule)?;
    }
    if feed {
        end(&mut w, "feed")?;
    }
    Ok(w.into_inner().into_bytes())
}

fn entry(w: &mut Output, rule: &RuleDefinition) -> Result<()> {
    let name = if rule.name.as_str() == DEFAULT_RULE_NAME {
        "$Default"
    } else {
        rule.name.display_name()
    };
    start(w, "entry", &[("xmlns", ATOM)])?;
    text(w, "title", name)?;
    start(w, "content", &[("type", "application/xml")])?;
    start(
        w,
        "RuleDescription",
        &[("xmlns", CONNECT), ("xmlns:i", XSI)],
    )?;
    match &rule.filter {
        RuleFilter::True => typed_sql(w, "Filter", "TrueFilter", "1=1")?,
        RuleFilter::False => typed_sql(w, "Filter", "FalseFilter", "1=0")?,
        RuleFilter::Sql(filter) => typed_sql(w, "Filter", "SqlFilter", filter.expression())?,
        RuleFilter::Correlation(filter) => correlation(w, filter)?,
    }
    if let Some(action) = &rule.action {
        typed_sql(w, "Action", "SqlRuleAction", action.expression())?;
    }
    text(w, "Name", name)?;
    text(
        w,
        "CreatedAt",
        &timestamp(i128::from(rule.created_at.as_millis()))?,
    )?;
    for node in ["RuleDescription", "content", "entry"] {
        end(w, node)?;
    }
    Ok(())
}

fn typed_sql(w: &mut Output, node: &str, kind: &str, expression: &str) -> Result<()> {
    start(w, node, &[("i:type", kind)])?;
    text(w, "SqlExpression", expression)?;
    emit(w, Event::Empty(BytesStart::new("Parameters")))?;
    end(w, node)
}

fn correlation(w: &mut Output, filter: &CorrelationFilter) -> Result<()> {
    start(w, "Filter", &[("i:type", "CorrelationFilter")])?;
    for (node, value) in [
        ("CorrelationId", &filter.correlation_id),
        ("MessageId", &filter.message_id),
        ("To", &filter.to),
        ("ReplyTo", &filter.reply_to),
        ("Label", &filter.subject),
        ("SessionId", &filter.session_id),
        ("ReplyToSessionId", &filter.reply_to_session_id),
        ("ContentType", &filter.content_type),
    ] {
        if let Some(value) = value {
            text(w, node, value)?;
        }
    }
    start(w, "Properties", &[])?;
    for (name, encoded) in &filter.application_properties {
        let value = decode_value(
            encoded.as_bytes(),
            Limits {
                max_bytes: MAX_CORRELATION_VALUE_BYTES,
                max_depth: 1,
                max_nodes: 1,
                max_work: MAX_CORRELATION_VALUE_BYTES + 16,
            },
        )
        .map_err(|_| Refusal::Internal)?;
        let (kind, value) = match value {
            Value::String(v) => ("x:string", v.text),
            Value::Int(v) => ("x:int", v.to_string()),
            Value::Long(v) => ("x:long", v.to_string()),
            Value::Bool(v) => ("x:boolean", v.to_string()),
            Value::Timestamp(v) => ("x:dateTime", timestamp(i128::from(v))?),
            Value::Double(v) if f64::from_bits(v).is_finite() => {
                ("x:double", f64::from_bits(v).to_string())
            }
            _ => return Err(Refusal::Unsupported),
        };
        start(w, "KeyValueOfstringanyType", &[])?;
        text(w, "Key", name)?;
        start(w, "Value", &[("xmlns:x", XSD), ("i:type", kind)])?;
        value_text(w, &value)?;
        end(w, "Value")?;
        end(w, "KeyValueOfstringanyType")?;
    }
    end(w, "Properties")?;
    end(w, "Filter")
}

fn timestamp(millis: i128) -> Result<String> {
    let date = OffsetDateTime::from_unix_timestamp_nanos(millis * 1_000_000)
        .map_err(|_| Refusal::Unsupported)?;
    let year = date.year();
    if !(1..=9999).contains(&year) {
        return Err(Refusal::Unsupported);
    }
    Ok(format!(
        "{year:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        u8::from(date.month()),
        date.day(),
        date.hour(),
        date.minute(),
        date.second(),
        date.millisecond()
    ))
}

fn start(w: &mut Output, node: &str, attributes: &[(&str, &str)]) -> Result<()> {
    emit(
        w,
        Event::Start(BytesStart::new(node).with_attributes(attributes.iter().copied())),
    )
}

fn end(w: &mut Output, node: &str) -> Result<()> {
    emit(w, Event::End(BytesEnd::new(node)))
}

fn text(w: &mut Output, node: &str, value: &str) -> Result<()> {
    start(w, node, &[])?;
    value_text(w, value)?;
    end(w, node)
}

fn value_text(w: &mut Output, value: &str) -> Result<()> {
    if !valid_xml_text(value) {
        return Err(Refusal::Unsupported);
    }
    // Preserve CR in stored SQL/property values through XML line normalization.
    for (index, part) in value.split('\r').enumerate() {
        if index != 0 {
            emit(
                w,
                Event::GeneralRef(quick_xml::events::BytesRef::new("#13")),
            )?;
        }
        emit(w, Event::Text(BytesText::new(part)))?;
    }
    Ok(())
}

fn emit(w: &mut Output, event: Event<'_>) -> Result<()> {
    w.write_event(event).map_err(|_| Refusal::TooLarge)
}

pub(super) fn error(failure: Refusal) -> Result<Reply> {
    let detail = match failure {
        Refusal::NotFound => "subscription or rule not found",
        Refusal::Unsupported => "rule profile unsupported",
        Refusal::TooLarge => "rule response exceeds the Atom reply limit",
        Refusal::Retiring => "rule backend unavailable",
        _ => "rule read failed",
    };
    let mut w = writer();
    start(&mut w, "Error", &[])?;
    let status = failure.status();
    scalar(&mut w, "Code", &status.as_u16().to_string()).map_err(|_| Refusal::Internal)?;
    scalar(&mut w, "Detail", detail).map_err(|_| Refusal::Internal)?;
    end(&mut w, "Error")?;
    Ok(Reply::xml_error(status, w.into_inner().into_bytes()))
}
