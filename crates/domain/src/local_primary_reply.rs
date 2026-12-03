//! Ephemeral same-build reply fields for the opt-in loopback primary router.
//! Never a store, proposal, or general authority format.

pub(super) fn sql_feature<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<&'static str, D::Error> {
    use serde::Deserialize;

    // Compiler-owned descriptors only. Never retain a peer's text or leak
    // an allocation to satisfy the typed static descriptor.
    const FEATURES: &[&str] = &[
        "binary operator",
        "LIKE ANY",
        "function scope",
        "function",
        "function modifiers",
        "function operand",
        "expression",
        "scalar operand",
        "static property key",
        "unary arithmetic",
        "integer literal range",
        "numeric literal",
        "nonfinite numeric literal",
        "literal",
        "property name",
        "property scope",
        "property operand",
        "system property",
        "SQL action property scope",
        "SQL action property name",
        "SQL action expression",
        "SQL action literal",
        "SQL action integer range",
    ];
    let feature = <&str>::deserialize(deserializer)?;
    FEATURES
        .iter()
        .copied()
        .find(|candidate| *candidate == feature)
        .ok_or_else(|| serde::de::Error::custom("unknown SQL compiler descriptor"))
}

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
