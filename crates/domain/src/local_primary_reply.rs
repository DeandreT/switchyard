//! Ephemeral same-build reply fields for the opt-in loopback primary router.
//! Never a store, proposal, or general authority format.

pub(super) mod envelope {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::{FilterProperties, MessageEnvelope, OverlayProperty};

    #[derive(Serialize)]
    struct Borrowed<'a> {
        original: &'a [u8],
        projection: &'a FilterProperties,
        overlay: &'a [OverlayProperty],
        removals: &'a [String],
    }

    #[derive(Deserialize)]
    struct Owned {
        original: Vec<u8>,
        projection: FilterProperties,
        overlay: Vec<OverlayProperty>,
        removals: Vec<String>,
    }

    pub(crate) fn serialize<S: Serializer>(
        envelope: &Option<MessageEnvelope>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        envelope
            .as_ref()
            .map(|envelope| Borrowed {
                original: envelope.as_bytes(),
                projection: envelope.filter_properties(),
                overlay: envelope.overlay(),
                removals: envelope.removals(),
            })
            .serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<MessageEnvelope>, D::Error> {
        Ok(Option::<Owned>::deserialize(deserializer)?.map(|value| {
            MessageEnvelope::new(value.original)
                .with_filter_properties(value.projection)
                .with_overlay(value.overlay)
                .with_removals(value.removals)
        }))
    }
}

pub(super) mod rules {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::{RuleDefinition, codec::rule};

    pub(crate) fn serialize<S: Serializer>(
        rules: &[RuleDefinition],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let bytes = rules
            .iter()
            .map(rule::encode)
            .collect::<Result<Vec<_>, _>>()
            .map_err(serde::ser::Error::custom)?;
        bytes.serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<RuleDefinition>, D::Error> {
        Vec::<Vec<u8>>::deserialize(deserializer)?
            .iter()
            .map(|bytes| rule::decode(bytes).map_err(serde::de::Error::custom))
            .collect()
    }
}
