//! Pure canonical address/profile recognition. No backend or generation reads.
use super::Refusal;
use auth::ResourceScope;
use domain::{EntityPath, MAX_RULE_PAGE, RuleName, SubscriptionName};
use hyper::{Method, Uri};
use percent_encoding::percent_decode_str;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Address {
    Namespace,
    Topics,
    Entity(EntityPath),
    Subscriptions(EntityPath),
    Subscription {
        topic: EntityPath,
        name: SubscriptionName,
    },
    Rule {
        topic: EntityPath,
        subscription: SubscriptionName,
        name: Option<RuleName>,
    },
    Unsupported,
}

impl Address {
    pub(super) fn scope(&self, root: &ResourceScope) -> Result<ResourceScope, Refusal> {
        let path = match self {
            Self::Namespace | Self::Topics | Self::Unsupported => return Ok(root.clone()),
            Self::Entity(path) | Self::Subscriptions(path) => path.to_string(),
            Self::Subscription { topic, name }
            | Self::Rule {
                topic,
                subscription: name,
                ..
            } => topic
                .subscription(name)
                .map_err(|_| Refusal::Invalid)?
                .to_string(),
        };
        ResourceScope::entity(root.host(), path).map_err(|_| Refusal::Invalid)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Profile {
    DefinitionSingleton,
    TopicDefinitions { skip: u64 },
    DefinitionWrite,
    DefinitionDelete,
    RuleGet,
    RuleList { skip: u32, limit: u32 },
    RuleCreate,
    RuleDelete,
    RuntimeUnavailable,
    Unsupported,
}

pub(super) fn address(uri: &Uri) -> Result<Address, Refusal> {
    if uri.scheme().is_some() || uri.authority().is_some() || uri.path().len() > 2048 {
        return Err(Refusal::Invalid);
    }
    let path = uri.path().strip_prefix('/').ok_or(Refusal::Invalid)?;
    if path.is_empty() {
        return Ok(Address::Namespace);
    }
    let parts = path.split('/').map(decode).collect::<Result<Vec<_>, _>>()?;
    if parts.iter().any(|part| {
        part.is_empty()
            || part == "."
            || part == ".."
            || part.contains(['/', '\\', '?', '#'])
            || part.chars().any(char::is_control)
    }) {
        return Err(Refusal::Invalid);
    }
    if parts[0].starts_with('$') {
        if parts.len() == 2
            && parts[0].eq_ignore_ascii_case("$resources")
            && parts[1].eq_ignore_ascii_case("topics")
        {
            return Ok(Address::Topics);
        }
        return Ok(
            if parts.len() == 2
                && parts[0].eq_ignore_ascii_case("$resources")
                && parts[1].eq_ignore_ascii_case("queues")
            {
                Address::Namespace
            } else {
                Address::Unsupported
            },
        );
    }
    // The well-known segment is reserved only BELOW a nonempty topic path.
    // Leading `subscriptions` and ordinary `rules` segments are valid entity
    // names; a subscription's name may itself be either word.
    if let Some(index) = parts.iter().enumerate().find_map(|(index, part)| {
        (index != 0 && part.eq_ignore_ascii_case("subscriptions")).then_some(index)
    }) {
        let topic = ordinary(parts[..index].join("/"))?;
        return match parts.len() - index {
            1 => Ok(Address::Subscriptions(topic)),
            2 => Ok(Address::Subscription {
                topic,
                name: SubscriptionName::new(parts[index + 1].clone())
                    .map_err(|_| Refusal::Invalid)?,
            }),
            count @ (3 | 4) if parts[index + 2].eq_ignore_ascii_case("rules") => {
                Ok(Address::Rule {
                    topic,
                    subscription: SubscriptionName::new(parts[index + 1].clone())
                        .map_err(|_| Refusal::Invalid)?,
                    name: if count == 4 {
                        Some(
                            RuleName::new(parts[index + 3].clone())
                                .map_err(|_| Refusal::Invalid)?,
                        )
                    } else {
                        None
                    },
                })
            }
            _ => Ok(Address::Unsupported),
        };
    }
    Ok(Address::Entity(ordinary(parts.join("/"))?))
}

fn ordinary(value: String) -> Result<EntityPath, Refusal> {
    let path = EntityPath::new(value).map_err(|_| Refusal::Invalid)?;
    if path.is_subscription() || path.is_management() || path.is_dead_letter_queue() {
        return Err(Refusal::Invalid);
    }
    Ok(path)
}

pub(super) fn profile(uri: &Uri, address: &Address, method: &Method) -> Result<Profile, Refusal> {
    let mut values = BTreeMap::new();
    let query = uri.query().ok_or(Refusal::Invalid)?;
    if query.len() > 2048 {
        return Err(Refusal::Invalid);
    }
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').ok_or(Refusal::Invalid)?;
        let key = decode(&key.replace('+', " "))?;
        let value = decode(&value.replace('+', " "))?;
        let supported_key = match key.as_str() {
            "api-version" | "enrich" | "$skip" | "$top" => true,
            "definition-only" => matches!(address, Address::Topics),
            _ => false,
        };
        if !supported_key || values.insert(key, value).is_some() {
            return Err(Refusal::Invalid);
        }
    }
    if !matches!(
        values.get("api-version").map(String::as_str),
        Some("2021-05" | "2024-05")
    ) {
        return Err(Refusal::Invalid);
    }
    if !matches!(
        values.get("enrich").map(String::as_str),
        None | Some("True" | "False")
    ) {
        return Err(Refusal::Invalid);
    }
    if let Address::Rule { name, .. } = address {
        if name.is_some() && values.len() == 1 {
            match *method {
                Method::PUT => return Ok(Profile::RuleCreate),
                Method::DELETE => return Ok(Profile::RuleDelete),
                _ => {}
            }
        }
        if method != Method::GET || values.get("enrich").map(String::as_str) != Some("False") {
            return Err(Refusal::Invalid);
        }
        return match name {
            Some(_) if values.len() == 2 => Ok(Profile::RuleGet),
            // Keep the historical refusal for unpaged rule collections.
            None if values.len() == 2 => Ok(Profile::Unsupported),
            None if values.len() == 4 => {
                let number = |key| {
                    values
                        .get(key)
                        .and_then(|value| crate::atom::xml::number::<u32>(value).ok())
                        .ok_or(Refusal::Invalid)
                };
                let skip = number("$skip")?;
                let limit = number("$top")?;
                if !(1..=MAX_RULE_PAGE).contains(&limit) {
                    return Err(Refusal::Invalid);
                }
                Ok(Profile::RuleList { skip, limit })
            }
            _ => Err(Refusal::Invalid),
        };
    }
    let collection = matches!(
        address,
        Address::Namespace | Address::Topics | Address::Subscriptions(_)
    );
    let mut skip = None;
    if values.contains_key("$skip") || values.contains_key("$top") {
        if !collection {
            return Err(Refusal::Invalid);
        }
        let number = |key| {
            values
                .get(key)
                .filter(|value| {
                    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
                })
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(Refusal::Invalid)
        };
        skip = Some(number("$skip")?);
        if !(1..=100).contains(&number("$top")?) {
            return Err(Refusal::Invalid);
        }
    }
    if let Some(mode) = values.get("definition-only") {
        // Both SDK collection methods normally send the same request. A
        // successful definition feed cannot double as runtime evidence.
        if method == Method::GET
            && mode == "true"
            && values.get("enrich").is_some_and(|value| value == "False")
            && let Some(skip) = skip
        {
            return Ok(Profile::TopicDefinitions { skip });
        }
        return Err(Refusal::Invalid);
    }
    if matches!(address, Address::Unsupported) {
        return Ok(Profile::Unsupported);
    }
    if method == Method::DELETE
        && matches!(address, Address::Entity(_) | Address::Subscription { .. })
        && values.len() == 1
    {
        return Ok(Profile::DefinitionDelete);
    }
    if method == Method::PUT
        && matches!(address, Address::Entity(_) | Address::Subscription { .. })
        && values.len() == 1
    {
        return Ok(Profile::DefinitionWrite);
    }
    if collection || values.get("enrich").map(String::as_str) != Some("False") {
        return Ok(Profile::RuntimeUnavailable);
    }
    Ok(Profile::DefinitionSingleton)
}

fn decode(value: &str) -> Result<String, Refusal> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(Refusal::Invalid);
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    percent_decode_str(value)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| Refusal::Invalid)
}
