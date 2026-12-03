//! Shared bounded XML values and output sink for closed Atom adapters.

use quick_xml::{Writer, events::BytesText};
use std::io::{self, Write};

pub(super) const XML_BYTES: usize = 4096;
pub(super) const MAX_TTL_MILLIS: u64 = (i64::MAX as u64) / 10_000;
pub(super) const ATOM: &str = "http://www.w3.org/2005/Atom";
pub(super) const CONNECT: &str =
    "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
pub(super) const UNLIMITED: &str = "P10675199DT2H48M5.4775807S";

pub(super) struct Bounded(Vec<u8>);

impl Bounded {
    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > XML_BYTES.saturating_sub(self.0.len()) {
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
    Writer::new(Bounded(Vec::with_capacity(XML_BYTES)))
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
    value.len() <= 512 && value.chars().all(|c| {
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
