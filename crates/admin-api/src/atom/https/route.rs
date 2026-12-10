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
    /// Opt-in Switchyard-owned namespace-root policy profile (`/$switchyard/namespace-policy`).
    NamespacePolicy,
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
            Self::Namespace | Self::Topics | Self::NamespacePolicy | Self::Unsupported => {
                return Ok(root.clone());
            }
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
    RuleUpdate,
    RuleDelete,
    NamespacePolicyGet,
    NamespacePolicyMutate,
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
        if parts.len() == 2 && parts[0] == "$switchyard" && parts[1] == "namespace-policy" {
            return Ok(Address::NamespacePolicy);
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
    let api_version = values.get("api-version").map(String::as_str);
    if matches!(address, Address::NamespacePolicy) {
        if values.len() != 1 || api_version != Some("switchyard-policy-v1") {
            return Err(Refusal::Invalid);
        }
        return match *method {
            Method::GET => Ok(Profile::NamespacePolicyGet),
            Method::POST => Ok(Profile::NamespacePolicyMutate),
            _ => Err(Refusal::Invalid),
        };
    }
    if !matches!(api_version, Some("2021-05" | "2024-05")) {
        return Err(Refusal::Invalid);
    }
    let enrich = values.get("enrich").map(String::as_str);
    if !matches!(enrich, None | Some("True" | "False")) {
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
        if method != Method::GET {
            return Err(Refusal::Invalid);
        }
        return match (name, enrich, api_version, values.len()) {
            (Some(_), Some("False"), _, 2) => Ok(Profile::RuleGet),
            // Keep the historical refusal for unpaged rule collections.
            (None, Some("False"), _, 2) => Ok(Profile::Unsupported),
            // Sift's 2021-05 rule collection is definition-only by address:
            // its stock pager omits enrich and never asks for entity counts.
            (None, Some("False"), _, 4) | (None, None, Some("2021-05"), 3) => {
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
    if collection || enrich != Some("False") {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn get(target: &str) -> Result<Profile, Refusal> {
        let uri: Uri = target.parse().unwrap();
        profile(&uri, &address(&uri).unwrap(), &Method::GET)
    }

    #[test]
    fn only_the_paged_2021_rule_collection_allows_omitted_enrich() {
        let rule = "/topic/subscriptions/member/rules";
        let sdk = format!("{rule}?api-version=2024-05&enrich=False&$skip=100&$top=100");
        let sift = format!("{rule}?api-version=2021-05&%24skip=100&%24top=100");
        let page = Profile::RuleList {
            skip: 100,
            limit: 100,
        };
        assert_eq!(get(&sdk), Ok(page));
        assert_eq!(get(&sift), Ok(page));
        for target in [
            format!("{rule}?api-version=2024-05&$skip=100&$top=100"),
            format!("{rule}?api-version=2021-05"),
            format!("{rule}?api-version=2021-05&$top=100"),
            format!("{rule}?api-version=2021-05&$skip=0&$top=101"),
            format!("{rule}?api-version=2021-05&enrich=True&$skip=0&$top=100"),
            format!("{rule}/selected?api-version=2021-05"),
        ] {
            assert_eq!(get(&target), Err(Refusal::Invalid), "{target}");
        }
        assert_eq!(
            get("/$Resources/topics?api-version=2021-05&%24skip=0&%24top=100"),
            Ok(Profile::RuntimeUnavailable)
        );
    }

    #[test]
    fn namespace_policy_route_uses_exact_switchyard_path_and_version() {
        let uri: Uri = "/$switchyard/namespace-policy?api-version=switchyard-policy-v1"
            .parse()
            .unwrap();
        let addr = address(&uri).unwrap();
        assert_eq!(addr, Address::NamespacePolicy);
        assert_eq!(
            profile(&uri, &addr, &Method::GET),
            Ok(Profile::NamespacePolicyGet)
        );
        assert_eq!(
            profile(&uri, &addr, &Method::POST),
            Ok(Profile::NamespacePolicyMutate)
        );
        assert_eq!(profile(&uri, &addr, &Method::PUT), Err(Refusal::Invalid));
        assert_eq!(profile(&uri, &addr, &Method::DELETE), Err(Refusal::Invalid));

        for rejected in [
            "/$switchyard/namespace-policy?api-version=2024-05",
            "/$switchyard/namespace-policy?api-version=switchyard-policy-v1&enrich=False",
            "/$switchyard/namespace-policy?api-version=switchyard-policy-v1&namespace=other",
        ] {
            let uri: Uri = rejected.parse().unwrap();
            let addr = address(&uri).unwrap();
            assert_eq!(profile(&uri, &addr, &Method::GET), Err(Refusal::Invalid));
        }

        // Case-folded or nested paths are not the canonical policy endpoint.
        for alias in [
            "/$Switchyard/namespace-policy?api-version=switchyard-policy-v1",
            "/$switchyard/Namespace-Policy?api-version=switchyard-policy-v1",
            "/$switchyard/namespace-policy/extra?api-version=switchyard-policy-v1",
        ] {
            let uri: Uri = alias.parse().unwrap();
            assert_eq!(address(&uri).unwrap(), Address::Unsupported);
        }
    }
}
