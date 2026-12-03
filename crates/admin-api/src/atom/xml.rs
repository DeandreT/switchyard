//! Shared bounded XML values and output sink for closed Atom adapters.

use quick_xml::{Writer, events::BytesText};
use roxmltree::{Document, Node, ParsingOptions};
use std::collections::BTreeMap;
use std::io::{self, Write};

pub(super) const XML_BYTES: usize = 4096;
pub(super) const MAX_TTL_MILLIS: u64 = (i64::MAX as u64) / 10_000;
pub(super) const ATOM: &str = "http://www.w3.org/2005/Atom";
pub(super) const CONNECT: &str =
    "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
pub(super) const UNLIMITED: &str = "P10675199DT2H48M5.4775807S";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Error {
    Invalid,
    Unsupported,
}

pub(super) fn parse_definition(bytes: &[u8]) -> Result<Document<'_>, Error> {
    parse_definition_with_nodes(bytes, 64)
}

pub(super) fn parse_definition_with_nodes(
    bytes: &[u8],
    nodes_limit: u32,
) -> Result<Document<'_>, Error> {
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
            nodes_limit,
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
    Ok(doc)
}

pub(super) fn description<'a, 'input>(
    doc: &'a Document<'input>,
) -> Result<Node<'a, 'input>, Error> {
    let content = only_child(doc.root_element(), "entry", None)?;
    let description = only_child(content, "content", Some(("type", "application/xml")))?;
    if description.tag_name().namespace() != Some(CONNECT) || description.attributes().len() != 0 {
        return Err(Error::Invalid);
    }
    Ok(description)
}

pub(super) fn fields<'a>(description: Node<'a, '_>) -> Result<BTreeMap<&'a str, &'a str>, Error> {
    scalar_fields(description.children())
}

pub(super) fn scalar_fields<'a, 'input: 'a>(
    nodes: impl Iterator<Item = Node<'a, 'input>>,
) -> Result<BTreeMap<&'a str, &'a str>, Error> {
    let mut fields = BTreeMap::new();
    for field in nodes.filter(|node| !blank(*node)) {
        if !field.is_element()
            || field.tag_name().namespace() != Some(CONNECT)
            || field.attributes().len() != 0
        {
            return Err(Error::Invalid);
        }
        let mut children = field.children();
        if children.next().is_some_and(|node| !node.is_text()) || children.next().is_some() {
            return Err(Error::Unsupported);
        }
        if fields
            .insert(field.tag_name().name(), field.text().unwrap_or(""))
            .is_some()
        {
            return Err(Error::Invalid);
        }
    }
    Ok(fields)
}

fn only_child<'a, 'input>(
    node: Node<'a, 'input>,
    name: &str,
    attribute: Option<(&str, &str)>,
) -> Result<Node<'a, 'input>, Error> {
    if !node.has_tag_name((ATOM, name))
        || node.attributes().len() != usize::from(attribute.is_some())
        || attribute.is_some_and(|(key, value)| node.attribute(key) != Some(value))
    {
        return Err(Error::Invalid);
    }
    let mut children = node.children().filter(|child| !blank(*child));
    let child = children.next().ok_or(Error::Invalid)?;
    if children.next().is_some() {
        return Err(Error::Invalid);
    }
    Ok(child)
}

pub(super) fn blank(node: Node<'_, '_>) -> bool {
    node.is_text() && node.text().is_some_and(|text| text.trim().is_empty())
}

pub(super) fn boolean(value: &str) -> Result<bool, Error> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::Invalid),
    }
}

pub(super) fn number<T: std::str::FromStr>(value: &str) -> Result<T, Error> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Invalid);
    }
    value.parse().map_err(|_| Error::Invalid)
}

// Selected SDK shapes use fixed lengths, never XSD month/year arithmetic.
// Millisecond storage refuses sub-millisecond durations rather than rounding.
pub(super) fn parse_duration(value: &str) -> Result<u64, Error> {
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

pub(super) struct Bounded(Vec<u8>, usize);

impl Bounded {
    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.1.saturating_sub(self.0.len()) {
            return Err(io::Error::other("XML output bound"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn writer() -> Writer<Bounded> {
    writer_bounded(XML_BYTES)
}

pub(super) fn writer_bounded(limit: usize) -> Writer<Bounded> {
    Writer::new(Bounded(Vec::with_capacity(limit.min(XML_BYTES)), limit))
}

pub(super) fn scalar(
    writer: &mut Writer<Bounded>,
    name: &'static str,
    value: &str,
) -> io::Result<()> {
    if !valid_scalar(value) {
        return Err(io::Error::other("invalid XML scalar"));
    }
    writer
        .create_element(name)
        .write_text_content(BytesText::new(value))?;
    Ok(())
}

pub(super) fn valid_scalar(value: &str) -> bool {
    value.len() <= 512 && valid_xml_text(value)
}

pub(super) fn valid_xml_text(value: &str) -> bool {
    value.chars().all(|c| {
        matches!(c, '\u{9}' | '\u{A}' | '\u{D}' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}')
    })
}

pub(super) fn duration(millis: u64) -> String {
    let seconds = millis / 1000;
    format!(
        "P{}DT{}H{}M{}.{:03}S",
        seconds / 86400,
        seconds / 3600 % 24,
        seconds / 60 % 60,
        seconds % 60,
        millis % 1000
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reply_sink_refuses_without_extending() {
        let mut output = writer().into_inner();
        output.write_all(&[b'x'; XML_BYTES]).unwrap();
        assert!(output.write_all(b"x").is_err());
        assert_eq!(output.0.len(), XML_BYTES);
        assert_eq!(output.0.capacity(), XML_BYTES);
    }
}
