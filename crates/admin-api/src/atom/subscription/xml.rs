use domain::{
    DEFAULT_RULE_NAME, QueueTimeToLiveUpdate, SqlRuleFilter, SubscriptionConfig,
    SubscriptionConfigUpdate,
};
use roxmltree::Node;

use super::SubscriptionWrite;
use crate::atom::rules::input;
use crate::atom::xml::{
    CONNECT, Error, MAX_TTL_MILLIS, UNLIMITED, blank, boolean, description, number,
    parse_definition, parse_duration, scalar_fields,
};

const DEFAULT_RULE: &str = "DefaultRuleDescription";
const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";

pub(super) fn write(bytes: &[u8], replace: bool) -> Result<SubscriptionWrite, Error> {
    let doc = parse_definition(bytes)?;
    let node = description(&doc)?;
    if node.tag_name().name() != "SubscriptionDescription" {
        return Err(Error::Invalid);
    }
    let mut rules = node
        .children()
        .filter(|node| node.has_tag_name((CONNECT, DEFAULT_RULE)));
    let rule = rules.next();
    if rules.next().is_some() || (replace && rule.is_some()) {
        return Err(Error::Invalid);
    }
    let initial_sql = rule.map(initial_filter).transpose()?.flatten();
    let mut fields = scalar_fields(node.children().filter(|node| Some(*node) != rule))?;
    let mut take = |key| fields.remove(key).ok_or(Error::Invalid);
    let lock_duration_millis = parse_duration(take("LockDuration")?)?;
    let max_delivery_count = number::<u32>(take("MaxDeliveryCount")?)?;
    let requires_session = boolean(take("RequiresSession")?)?;
    let dead_lettering_on_message_expiration = boolean(take("DeadLetteringOnMessageExpiration")?)?;
    let dead_lettering_on_filter_evaluation_exceptions =
        boolean(take("DeadLetteringOnFilterEvaluationExceptions")?)?;
    let ttl = match fields.remove("DefaultMessageTimeToLive") {
        None | Some(UNLIMITED) => None,
        Some(value) => Some(parse_duration(value)?),
    };
    if !(5_000..=300_000).contains(&lock_duration_millis)
        || !(1..=i32::MAX as u32).contains(&max_delivery_count)
        || ttl.is_some_and(|ttl| !(1_000..=MAX_TTL_MILLIS).contains(&ttl))
        || fields.into_iter().any(|field| {
            !matches!(
                field,
                ("EnableBatchedOperations", "true") | ("Status", "Active")
            )
        })
    {
        return Err(Error::Invalid);
    }
    if replace {
        let lifetime = ttl.map_or(QueueTimeToLiveUpdate::Unlimited, |millis| {
            QueueTimeToLiveUpdate::Finite { millis }
        });
        Ok(SubscriptionWrite::Update {
            update: SubscriptionConfigUpdate {
                lock_duration_millis: Some(lock_duration_millis),
                max_delivery_count: Some(max_delivery_count),
                default_time_to_live_millis: Some(lifetime),
                dead_lettering_on_message_expiration: Some(dead_lettering_on_message_expiration),
                dead_lettering_on_filter_evaluation_exceptions: Some(
                    dead_lettering_on_filter_evaluation_exceptions,
                ),
            },
            requires_session,
        })
    } else {
        Ok(SubscriptionWrite::Create {
            config: SubscriptionConfig {
                lock_duration_millis,
                max_delivery_count,
                default_time_to_live_millis: ttl,
                dead_lettering_on_message_expiration,
                dead_lettering_on_filter_evaluation_exceptions,
                requires_session,
            },
            initial_sql,
        })
    }
}

fn initial_filter(rule: Node<'_, '_>) -> Result<Option<SqlRuleFilter>, Error> {
    if rule.attributes().len() != 0 {
        return Err(Error::Invalid);
    }
    let mut children = rule.children().filter(|node| !blank(*node));
    let (Some(filter), Some(name), None) = (children.next(), children.next(), children.next())
    else {
        return Err(Error::Invalid);
    };
    if !filter.has_tag_name((CONNECT, "Filter"))
        || filter.attributes().len() != 1
        || !name.has_tag_name((CONNECT, "Name"))
        || name.attributes().len() != 0
        || !name.children().all(|node| node.is_text())
        || name.text() != Some(DEFAULT_RULE_NAME)
    {
        return Err(Error::Invalid);
    }
    if filter.attribute((XSI, "type")) == Some("TrueFilter") {
        let fields = scalar_fields(filter.children())?;
        if fields.len() == 2
            && fields.get("SqlExpression") == Some(&"1=1")
            && fields.get("Parameters") == Some(&"")
        {
            return Ok(None);
        }
    } else if input::xml_type(filter, CONNECT) == Ok("SqlFilter") {
        let expression = input::sql(filter).map_err(|_| Error::Invalid)?;
        return Ok(Some(SqlRuleFilter::new(expression)));
    }
    Err(Error::Invalid)
}
