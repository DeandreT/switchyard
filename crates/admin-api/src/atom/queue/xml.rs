//! Closed input and truthful definition output for ordinary SDK queue requests.

use std::{collections::BTreeSet, io};

use domain::{EntityPath, QueueConfig, QueueConfigUpdate, QueueTimeToLiveUpdate};
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use roxmltree::{Document, Node, ParsingOptions};

use crate::atom::xml::{
    ATOM, CONNECT, MAX_TTL_MILLIS, UNLIMITED, XML_BYTES, duration, scalar, writer,
};

/// Pinned SDKs always serialize MaxSizeInMegabytes, including this default on
/// non-finite queues. Treat exactly that request sentinel as no capacity setting.
const SDK_DEFAULT_CAPACITY: &str = "1024";
const MAX_XML_NODES: u32 = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Error {
    Invalid,
    Unsupported,
}

pub(super) struct Input {
    patch: QueueConfigUpdate,
}

impl Input {
    pub(super) fn parse(bytes: &[u8], replace: bool) -> Result<Self, Error> {
        if bytes.len() > XML_BYTES {
            return Err(Error::Invalid);
        }
        let xml = std::str::from_utf8(bytes).map_err(|_| Error::Invalid)?;
        // The closed SDK request shape has no XML declaration. The parser
        // otherwise accepts declaration values outside the XML grammar.
        if xml.trim_start_matches('\u{feff}').starts_with("<?xml") {
            return Err(Error::Invalid);
        }
        let doc = Document::parse_with_options(
            xml,
            ParsingOptions {
                allow_dtd: false,
                nodes_limit: MAX_XML_NODES,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Invalid)?;
        if doc
            .descendants()
            .any(|node| node.is_comment() || node.is_pi())
        {
            return Err(Error::Invalid);
        }
        let content = only_child(doc.root_element(), ATOM, "entry", None)?;
        let description = only_child(content, ATOM, "content", Some(("type", "application/xml")))?;
        element(description, CONNECT, "QueueDescription", None)?;
        let mut patch = QueueConfigUpdate::default();
        let mut seen = BTreeSet::new();
        for field in description.children() {
            if blank(field) {
                continue;
            }
            if !field.is_element() || field.tag_name().namespace() != Some(CONNECT) {
                return Err(Error::Invalid);
            }
            let name = field.tag_name().name();
            if !seen.insert(name) || field.attributes().len() != 0 {
                return Err(Error::Invalid);
            }
            let mut children = field.children();
            if children.next().is_some_and(|node| !node.is_text()) || children.next().is_some() {
                return Err(Error::Unsupported);
            }
            let value = field.text().unwrap_or("");
            match name {
                "LockDuration" => patch.lock_duration_millis = Some(parse_duration(value)?),
                "MaxDeliveryCount" => patch.max_delivery_count = Some(number(value)?),
                "RequiresSession" => patch.requires_session = Some(boolean(value)?),
                "RequiresDuplicateDetection" => {
                    patch.requires_duplicate_detection = Some(boolean(value)?)
                }
                "DuplicateDetectionHistoryTimeWindow" => {
                    patch.duplicate_detection_history_millis = Some(parse_duration(value)?);
                }
                "DefaultMessageTimeToLive" => {
                    patch.default_time_to_live_millis = Some(if value == UNLIMITED {
                        QueueTimeToLiveUpdate::Unlimited
                    } else {
                        QueueTimeToLiveUpdate::Finite {
                            millis: parse_duration(value)?,
                        }
                    });
                }
                "DeadLetteringOnMessageExpiration" => {
                    patch.dead_lettering_on_message_expiration = Some(boolean(value)?);
                }
                "MaxMessageSizeInKilobytes" => {
                    patch.max_message_bytes = Some(
                        number::<usize>(value)?
                            .checked_mul(1024)
                            .ok_or(Error::Invalid)?,
                    );
                }
                "MaxSizeInMegabytes" if value == SDK_DEFAULT_CAPACITY => {}
                "IsAnonymousAccessible" | "EnablePartitioning" | "EnableExpress"
                    if value == "false" => {}
                "EnableBatchedOperations" if value == "true" => {}
                "Status" if value == "Active" => {}
                "AuthorizationRules" if value.is_empty() => {}
                _ => return Err(Error::Unsupported),
            }
        }
        // The pinned client uses replacement PUT, omitting the default
        // TimeSpan.MaxValue rather than sending it on an unbounded queue.
        if replace && patch.default_time_to_live_millis.is_none() {
            patch.default_time_to_live_millis = Some(QueueTimeToLiveUpdate::Unlimited);
        }
        if patch.lock_duration_millis.is_none()
            || patch.requires_session.is_none()
            || patch.requires_duplicate_detection.is_none()
            || patch.max_delivery_count.is_none()
            || patch.dead_lettering_on_message_expiration.is_none()
        {
            return Err(Error::Invalid);
        }
        if patch
            .lock_duration_millis
            .is_some_and(|lock| !(5_000..=300_000).contains(&lock))
            || patch
                .max_delivery_count
                .is_some_and(|count| !(1..=i32::MAX as u32).contains(&count))
            || matches!(
                patch.default_time_to_live_millis,
                Some(QueueTimeToLiveUpdate::Finite { millis }) if !(1_000..=MAX_TTL_MILLIS).contains(&millis)
            )
        {
            return Err(Error::Invalid);
        }
        Ok(Self { patch })
    }

    pub(super) fn create(self) -> Result<QueueConfig, Error> {
        let config = QueueConfig {
            requires_session: self.patch.requires_session.unwrap_or_default(),
            requires_duplicate_detection: self
                .patch
                .requires_duplicate_detection
                .unwrap_or_default(),
            ..QueueConfig::default()
        };
        let config = self.patch.apply(config).map_err(|_| Error::Invalid)?;
        check_profile(config).map_err(|_| Error::Invalid)?;
        Ok(config)
    }

    pub(super) fn update(self) -> QueueConfigUpdate {
        self.patch
    }
}

pub(super) fn check_profile(config: QueueConfig) -> Result<(), Error> {
    if config.capacity.is_finite()
        || !(5_000..=300_000).contains(&config.lock_duration_millis)
        || config.max_delivery_count > i32::MAX as u32
        || config
            .default_time_to_live_millis
            .is_some_and(|ttl| !(1_000..=MAX_TTL_MILLIS).contains(&ttl))
        || !config.max_message_bytes.is_multiple_of(1024)
        || config.max_message_bytes / 1024 > i64::MAX as usize
    {
        return Err(Error::Unsupported);
    }
    config.validate().map_err(|_| Error::Invalid)?;
    Ok(())
}

pub(super) fn entry(path: &EntityPath, config: QueueConfig) -> Result<Vec<u8>, Error> {
    check_profile(config)?;
    let mut w = writer();
    let result = (|| -> io::Result<()> {
        w.write_event(Event::Decl(BytesDecl::new("1.0", Some("utf-8"), None)))?;
        w.write_event(Event::Start(
            BytesStart::new("entry").with_attributes([("xmlns", ATOM)]),
        ))?;
        w.create_element("title")
            .with_attribute(("type", "text"))
            .write_text_content(BytesText::new(path.as_str()))?;
        w.write_event(Event::Start(
            BytesStart::new("content").with_attributes([("type", "application/xml")]),
        ))?;
        w.write_event(Event::Start(
            BytesStart::new("QueueDescription").with_attributes([("xmlns", CONNECT)]),
        ))?;
        scalar(
            &mut w,
            "LockDuration",
            &duration(config.lock_duration_millis),
        )?;
        scalar(
            &mut w,
            "RequiresDuplicateDetection",
            if config.requires_duplicate_detection {
                "true"
            } else {
                "false"
            },
        )?;
        scalar(
            &mut w,
            "RequiresSession",
            if config.requires_session {
                "true"
            } else {
                "false"
            },
        )?;
        scalar(
            &mut w,
            "DefaultMessageTimeToLive",
            &config
                .default_time_to_live_millis
                .map(duration)
                .unwrap_or_else(|| UNLIMITED.into()),
        )?;
        scalar(
            &mut w,
            "DeadLetteringOnMessageExpiration",
            if config.dead_lettering_on_message_expiration {
                "true"
            } else {
                "false"
            },
        )?;
        scalar(
            &mut w,
            "DuplicateDetectionHistoryTimeWindow",
            &duration(config.duplicate_detection_history_millis),
        )?;
        scalar(
            &mut w,
            "MaxDeliveryCount",
            &config.max_delivery_count.to_string(),
        )?;
        scalar(
            &mut w,
            "MaxMessageSizeInKilobytes",
            &(config.max_message_bytes / 1024).to_string(),
        )?;
        for name in ["QueueDescription", "content", "entry"] {
            w.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Ok(())
    })();
    result.map_err(|_| Error::Unsupported)?;
    Ok(w.into_inner().into_bytes())
}

fn blank(node: Node<'_, '_>) -> bool {
    node.is_text() && node.text().is_some_and(|text| text.trim().is_empty())
}

fn element(
    node: Node<'_, '_>,
    namespace: &str,
    name: &str,
    attribute: Option<(&str, &str)>,
) -> Result<(), Error> {
    if !node.has_tag_name((namespace, name))
        || node.attributes().len() != usize::from(attribute.is_some())
        || attribute.is_some_and(|(key, value)| node.attribute(key) != Some(value))
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn only_child<'a, 'input>(
    node: Node<'a, 'input>,
    namespace: &str,
    name: &str,
    attribute: Option<(&str, &str)>,
) -> Result<Node<'a, 'input>, Error> {
    element(node, namespace, name, attribute)?;
    let mut children = node.children().filter(|child| !blank(*child));
    let child = children.next().ok_or(Error::Invalid)?;
    if children.next().is_some() {
        return Err(Error::Invalid);
    }
    Ok(child)
}

fn boolean(value: &str) -> Result<bool, Error> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::Invalid),
    }
}

fn number<T: std::str::FromStr>(value: &str) -> Result<T, Error> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Invalid);
    }
    value.parse().map_err(|_| Error::Invalid)
}

// The selected SDK shapes use fixed lengths, never XSD month/year arithmetic.
// Millisecond storage refuses sub-millisecond durations instead of rounding.
fn parse_duration(value: &str) -> Result<u64, Error> {
    let mut tail = value.strip_prefix('P').ok_or(Error::Invalid)?;
    let mut total = 0u64;
    let mut found = false;
    for (suffix, scale) in [
        ('D', 86_400_000),
        ('H', 3_600_000),
        ('M', 60_000),
        ('S', 1000),
    ] {
        if suffix == 'H' {
            let Some(time) = tail.strip_prefix('T') else {
                break;
            };
            if time.is_empty() {
                return Err(Error::Invalid);
            }
            tail = time;
        }
        let Some((component, rest)) = tail.split_once(suffix) else {
            continue;
        };
        let (integer, fraction) = match component.split_once('.') {
            Some((whole, digits)) if suffix == 'S' && (1..=7).contains(&digits.len()) => {
                let ticks = number::<u64>(digits)? * 10u64.pow((7 - digits.len()) as u32);
                if !ticks.is_multiple_of(10_000) {
                    return Err(Error::Invalid);
                }
                (whole, ticks / 10_000)
            }
            Some(_) => return Err(Error::Invalid),
            None => (component, 0),
        };
        total = number::<u64>(integer)?
            .checked_mul(scale)
            .and_then(|part| total.checked_add(part))
            .and_then(|part| part.checked_add(fraction))
            .ok_or(Error::Invalid)?;
        tail = rest;
        found = true;
    }
    if !found || !tail.is_empty() {
        return Err(Error::Invalid);
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: &str = concat!(
        r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">"#,
        r#"<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">"#,
        "<LockDuration>PT1M0.001S</LockDuration><MaxSizeInMegabytes>1024</MaxSizeInMegabytes>",
        "<RequiresDuplicateDetection>true</RequiresDuplicateDetection><RequiresSession>false</RequiresSession>",
        "<DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
        "<DuplicateDetectionHistoryTimeWindow>PT1M</DuplicateDetectionHistoryTimeWindow>",
        "<MaxDeliveryCount>14</MaxDeliveryCount><EnableBatchedOperations>true</EnableBatchedOperations>",
        "<IsAnonymousAccessible>false</IsAnonymousAccessible><AuthorizationRules />",
        "<Status>Active</Status><EnablePartitioning>false</EnablePartitioning>",
        "<EnableExpress>false</EnableExpress><MaxMessageSizeInKilobytes>128</MaxMessageSizeInKilobytes>",
        "</QueueDescription></content></entry>",
    );

    #[test]
    fn pinned_put_shape_round_trips_supported_fields_and_unlimited_ttl() {
        let config = Input::parse(BODY.as_bytes(), false)
            .unwrap()
            .create()
            .unwrap();
        assert_eq!(config.lock_duration_millis, 60_001);
        assert_eq!(config.max_message_bytes, 128 * 1024);
        assert!(config.requires_duplicate_detection);
        assert!(!config.dead_lettering_on_message_expiration);
        assert!(!config.capacity.is_finite());
        let patch = Input::parse(BODY.as_bytes(), true).unwrap().update();
        assert_eq!(
            patch.default_time_to_live_millis,
            Some(QueueTimeToLiveUpdate::Unlimited)
        );
        let path = EntityPath::new("orders").unwrap();
        let xml = String::from_utf8(entry(&path, config).unwrap()).unwrap();
        assert!(xml.contains("<MaxMessageSizeInKilobytes>128</MaxMessageSizeInKilobytes>"));
        assert!(xml.contains(UNLIMITED));
        for unavailable in ["CountDetails", "MaxSizeInMegabytes", "MessageCount"] {
            assert!(!xml.contains(unavailable));
        }
    }

    #[test]
    fn malformed_or_unsupported_body_cannot_produce_write_intent() {
        let duplicates = BODY.replace(
            "<MaxDeliveryCount>14</MaxDeliveryCount>",
            "<MaxDeliveryCount>14</MaxDeliveryCount><MaxDeliveryCount>1</MaxDeliveryCount>",
        );
        let namespace = BODY.replace(CONNECT, "urn:wrong");
        let dtd = format!("<!DOCTYPE entry [<!ENTITY expansion 'x'>]>{BODY}");
        let forwarding = BODY.replace(
            "</QueueDescription>",
            "<ForwardTo>other</ForwardTo></QueueDescription>",
        );
        let capacity = BODY.replace(">1024<", ">2048<");
        let sub_millisecond = BODY.replace("0.001S", "0.0001S");
        for input in [
            duplicates,
            namespace,
            dtd,
            forwarding,
            capacity,
            sub_millisecond,
        ] {
            assert!(Input::parse(input.as_bytes(), true).is_err());
        }
        assert!(Input::parse(&[b'x'; XML_BYTES + 1], true).is_err());
    }
}
