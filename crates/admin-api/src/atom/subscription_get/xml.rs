//! Write-only XML with a pre-allocation byte guard; no raw markup or input parser.
use super::Failure;
use domain::SubscriptionConfig;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use std::io;

#[cfg(test)]
pub(super) use crate::atom::xml::XML_BYTES;
pub(super) use crate::atom::xml::{ATOM, CONNECT, MAX_TTL_MILLIS};
use crate::atom::xml::{UNLIMITED, duration, scalar, writer};

pub(super) fn entry(name: &str, config: SubscriptionConfig) -> Result<Vec<u8>, Failure> {
    // The only textual identity is a domain-valid ASCII subscription name.
    domain::SubscriptionName::new(name).map_err(|_| Failure::Internal)?;
    if !supports_profile(config) {
        return Err(Failure::Unsupported);
    }
    let SubscriptionConfig {
        lock_duration_millis,
        max_delivery_count,
        default_time_to_live_millis,
        dead_lettering_on_message_expiration,
        dead_lettering_on_filter_evaluation_exceptions,
        requires_session,
    } = config;
    let mut w = writer();
    let result = (|| -> io::Result<()> {
        w.write_event(Event::Decl(BytesDecl::new("1.0", Some("utf-8"), None)))?;
        w.write_event(Event::Start(
            BytesStart::new("entry").with_attributes([("xmlns", ATOM)]),
        ))?;
        w.create_element("title")
            .with_attribute(("type", "text"))
            .write_text_content(BytesText::new(name))?;
        w.write_event(Event::Start(
            BytesStart::new("content").with_attributes([("type", "application/xml")]),
        ))?;
        w.write_event(Event::Start(
            BytesStart::new("SubscriptionDescription").with_attributes([("xmlns", CONNECT)]),
        ))?;
        scalar(&mut w, "LockDuration", &duration(lock_duration_millis))?;
        scalar(
            &mut w,
            "RequiresSession",
            if requires_session { "true" } else { "false" },
        )?;
        scalar(
            &mut w,
            "DefaultMessageTimeToLive",
            &default_time_to_live_millis
                .map(duration)
                .unwrap_or_else(|| UNLIMITED.into()),
        )?;
        scalar(
            &mut w,
            "DeadLetteringOnMessageExpiration",
            if dead_lettering_on_message_expiration {
                "true"
            } else {
                "false"
            },
        )?;
        scalar(
            &mut w,
            "DeadLetteringOnFilterEvaluationExceptions",
            if dead_lettering_on_filter_evaluation_exceptions {
                "true"
            } else {
                "false"
            },
        )?;
        scalar(&mut w, "MaxDeliveryCount", &max_delivery_count.to_string())?;
        for name in ["SubscriptionDescription", "content", "entry"] {
            w.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Ok(())
    })();
    result.map_err(|_| Failure::Internal)?;
    Ok(w.into_inner().into_bytes())
}

pub(super) fn supports_profile(config: SubscriptionConfig) -> bool {
    (5_000..=300_000).contains(&config.lock_duration_millis)
        && config.max_delivery_count <= i32::MAX as u32
        && config
            .default_time_to_live_millis
            .is_none_or(|ttl| (1_000..=MAX_TTL_MILLIS).contains(&ttl))
}

pub(super) fn error(failure: Failure) -> io::Result<Vec<u8>> {
    let mut w = writer();
    w.write_event(Event::Decl(BytesDecl::new("1.0", Some("utf-8"), None)))?;
    w.write_event(Event::Start(BytesStart::new("Error")))?;
    scalar(&mut w, "Code", &failure.status().as_u16().to_string())?;
    scalar(&mut w, "Detail", failure.message())?;
    w.write_event(Event::End(BytesEnd::new("Error")))?;
    Ok(w.into_inner().into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scalar_encoding_is_exact_and_forbids_invalid_xml() {
        let mut w = writer();
        scalar(&mut w, "value", "<&\"'>").unwrap();
        assert_eq!(
            std::str::from_utf8(&w.into_inner().into_bytes()).unwrap(),
            "<value>&lt;&amp;&quot;&apos;&gt;</value>"
        );
        for value in ["\0", "\u{FFFE}", "\u{FFFF}"] {
            assert!(scalar(&mut writer(), "value", value).is_err());
        }
    }
}
