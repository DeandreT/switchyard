use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{self, DecodeContext, WireType, message, string},
};

use super::MAX_CORRELATION_PROPERTIES;
use crate::wire::RuleApplicationProperty;

/// The `RuleCorrelation` protobuf message, with an allocation bound enforced
/// before prost decodes or appends another repeated property.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleCorrelation {
    pub correlation_id: Option<String>,
    pub message_id: Option<String>,
    pub to: Option<String>,
    pub reply_to: Option<String>,
    pub subject: Option<String>,
    pub session_id: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub content_type: Option<String>,
    pub application_properties: Vec<RuleApplicationProperty>,
}

impl RuleCorrelation {
    fn strings(&self) -> [Option<&String>; 8] {
        [
            self.correlation_id.as_ref(),
            self.message_id.as_ref(),
            self.to.as_ref(),
            self.reply_to.as_ref(),
            self.subject.as_ref(),
            self.session_id.as_ref(),
            self.reply_to_session_id.as_ref(),
            self.content_type.as_ref(),
        ]
    }
}

impl Message for RuleCorrelation {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        for (index, value) in self.strings().into_iter().enumerate() {
            if let Some(value) = value {
                string::encode(index as u32 + 1, value, buf);
            }
        }
        message::encode_repeated(9, &self.application_properties, buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        let field = match tag {
            1 => &mut self.correlation_id,
            2 => &mut self.message_id,
            3 => &mut self.to,
            4 => &mut self.reply_to,
            5 => &mut self.subject,
            6 => &mut self.session_id,
            7 => &mut self.reply_to_session_id,
            8 => &mut self.content_type,
            9 => {
                if self.application_properties.len() >= MAX_CORRELATION_PROPERTIES {
                    // prost's constructor is explicitly intended for custom Message impls.
                    #[allow(deprecated)]
                    return Err(DecodeError::new("rule correlation property limit"));
                }
                return message::merge_repeated(
                    wire_type,
                    &mut self.application_properties,
                    buf,
                    ctx,
                );
            }
            _ => return encoding::skip_field(wire_type, tag, buf, ctx),
        };
        string::merge(wire_type, field.get_or_insert_with(String::new), buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        let strings: usize = self
            .strings()
            .into_iter()
            .enumerate()
            .filter_map(|(index, value)| {
                value.map(|value| string::encoded_len(index as u32 + 1, value))
            })
            .sum();
        strings + message::encoded_len_repeated(9, &self.application_properties)
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}
