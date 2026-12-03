use prost::{
    DecodeError, Message,
    bytes::{Buf, BufMut},
    encoding::{DecodeContext, WireType},
};

use super::MAX_CORRELATION_PROPERTIES;
use crate::wire::RuleCorrelation;

/// Same protobuf fields as `RuleCorrelation`, with a limit enforced before
/// prost appends another property to an inbound Create request. The read
/// message retains every representable rule already admitted by the domain.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleCreateCorrelation(pub RuleCorrelation);

impl Message for RuleCreateCorrelation {
    fn encode_raw(&self, buf: &mut impl BufMut) {
        self.0.encode_raw(buf);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: WireType,
        buf: &mut impl Buf,
        ctx: DecodeContext,
    ) -> Result<(), DecodeError> {
        if tag == 9 && self.0.application_properties.len() >= MAX_CORRELATION_PROPERTIES {
            // prost exposes this constructor for custom Message implementations.
            #[allow(deprecated)]
            return Err(DecodeError::new("rule correlation property limit"));
        }
        self.0.merge_field(tag, wire_type, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        self.0.encoded_len()
    }

    fn clear(&mut self) {
        self.0.clear();
    }
}
