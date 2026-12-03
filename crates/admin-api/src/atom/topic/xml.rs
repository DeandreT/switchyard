use std::io;

use domain::{EntityPath, QueueTimeToLiveUpdate, TopicConfig, TopicConfigUpdate};
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use roxmltree::Node;

use super::TopicWrite;
use crate::atom::xml::{
    ATOM, CONNECT, Error, MAX_TTL_MILLIS, UNLIMITED, boolean, duration, fields, number,
    parse_duration, scalar, writer,
};

pub(super) fn write(description: Node<'_, '_>, replace: bool) -> Result<TopicWrite, Error> {
    if description.tag_name().name() != "TopicDescription" {
        return Err(Error::Invalid);
    }
    let mut ttl = None;
    let mut size = None;
    let mut duplicate_detection = None;
    let mut duplicate_history = None;
    for (name, value) in fields(description)? {
        match name {
            "DefaultMessageTimeToLive" if value == UNLIMITED => {}
            "DefaultMessageTimeToLive" => {
                let millis = parse_duration(value)?;
                if !(1_000..=MAX_TTL_MILLIS).contains(&millis) {
                    return Err(Error::Invalid);
                }
                ttl = Some(millis);
            }
            "MaxMessageSizeInKilobytes" => {
                let kib = number::<usize>(value)?;
                if kib == 0 || kib > i64::MAX as usize {
                    return Err(Error::Invalid);
                }
                size = Some(kib.checked_mul(1024).ok_or(Error::Invalid)?);
            }
            "RequiresDuplicateDetection" => duplicate_detection = Some(boolean(value)?),
            "DuplicateDetectionHistoryTimeWindow" => {
                let millis = parse_duration(value)?;
                if !(domain::MIN_DUPLICATE_DETECTION_HISTORY_MILLIS
                    ..=domain::MAX_DUPLICATE_DETECTION_HISTORY_MILLIS)
                    .contains(&millis)
                {
                    return Err(Error::Invalid);
                }
                duplicate_history = Some(millis);
            }
            // Request defaults emitted by both SDK pins; never report phantom capacity.
            "MaxSizeInMegabytes" if value == "1024" => {}
            "EnableBatchedOperations" if value == "true" => {}
            "FilteringMessagesBeforePublishing"
            | "IsAnonymousAccessible"
            | "SupportOrdering"
            | "EnablePartitioning"
            | "EnableSubscriptionPartitioning"
            | "EnableExpress"
                if value == "false" => {}
            "AuthorizationRules" if value.is_empty() => {}
            "Status" if value == "Active" => {}
            _ => return Err(Error::Invalid),
        }
    }
    let requires_duplicate_detection = duplicate_detection.ok_or(Error::Invalid)?;
    if replace {
        // The SDK omits TimeSpan.MaxValue in the replacement document.
        let lifetime = ttl.map_or(QueueTimeToLiveUpdate::Unlimited, |millis| {
            QueueTimeToLiveUpdate::Finite { millis }
        });
        return Ok(TopicWrite::Update {
            update: TopicConfigUpdate {
                default_time_to_live_millis: Some(lifetime),
                max_message_bytes: size,
            },
            requires_duplicate_detection,
            duplicate_detection_history_millis: duplicate_history,
        });
    }
    let defaults = TopicConfig::default();
    let config = TopicConfig {
        default_time_to_live_millis: ttl,
        max_message_bytes: size.unwrap_or(defaults.max_message_bytes),
        requires_duplicate_detection,
        duplicate_detection_history_millis: duplicate_history
            .unwrap_or(defaults.duplicate_detection_history_millis),
        ..defaults
    };
    check_profile(config).map_err(|_| Error::Invalid)?;
    Ok(TopicWrite::Create(config))
}

pub(super) fn check_profile(config: TopicConfig) -> Result<(), Error> {
    if !matches!(config.capacity, domain::TopicCapacity::NonFinite)
        || !config.max_message_bytes.is_multiple_of(1024)
        || config.max_message_bytes / 1024 > i64::MAX as usize
        || config
            .default_time_to_live_millis
            .is_some_and(|ttl| !(1_000..=MAX_TTL_MILLIS).contains(&ttl))
    {
        return Err(Error::Unsupported);
    }
    config.validate().map_err(|_| Error::Invalid)?;
    Ok(())
}

pub(super) fn entry(path: &EntityPath, config: TopicConfig) -> Result<Vec<u8>, Error> {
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
            BytesStart::new("TopicDescription").with_attributes([("xmlns", CONNECT)]),
        ))?;
        let ttl = config.default_time_to_live_millis.map(duration);
        scalar(
            &mut w,
            "DefaultMessageTimeToLive",
            ttl.as_deref().unwrap_or(UNLIMITED),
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
            "DuplicateDetectionHistoryTimeWindow",
            &duration(config.duplicate_detection_history_millis),
        )?;
        scalar(
            &mut w,
            "MaxMessageSizeInKilobytes",
            &(config.max_message_bytes / 1024).to_string(),
        )?;
        for name in ["TopicDescription", "content", "entry"] {
            w.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Ok(())
    })();
    result.map_err(|_| Error::Unsupported)?;
    Ok(w.into_inner().into_bytes())
}
