//! Restricted AMQP 1.0 transaction values for explicitly enabled peers.

use std::io;

use serde_amqp::{
    Value,
    descriptor::Descriptor,
    primitives::{Array, Binary, Symbol},
};

use crate::{DeliveryState, Outcome};

use super::{
    ACCEPTED, ERROR, MODIFIED, REJECTED, RELEASED, binary_field, bool_field,
    delivery_state_from_value, delivery_state_to_value, described, field, invalid_data, list,
    symbol_array, symbol_array_field, take_list,
};

const COORDINATOR: u64 = 0x30;
const DECLARE: u64 = 0x31;
const DISCHARGE: u64 = 0x32;
const DECLARED: u64 = 0x33;
const TRANSACTIONAL_STATE: u64 = 0x34;

pub(super) fn is_coordinator(value: &Value) -> bool {
    has_descriptor(value, COORDINATOR, "amqp:coordinator:list")
}

pub(super) fn is_transactional_state(value: &Value) -> bool {
    has_descriptor(value, TRANSACTIONAL_STATE, "amqp:transactional-state:list")
}

pub(super) fn is_declared(value: &Value) -> bool {
    has_descriptor(value, DECLARED, "amqp:declared:list")
}

fn has_descriptor(value: &Value, numeric: u64, symbolic: &str) -> bool {
    let Value::Described(value) = value else {
        return false;
    };
    match &value.descriptor {
        Descriptor::Code(code) => *code == numeric,
        Descriptor::Name(name) => name.as_str() == symbolic,
    }
}

pub const LOCAL_TRANSACTIONS: &str = "amqp:local-transactions";
pub const MULTIPLE_TRANSACTION_SESSIONS: &str = "amqp:multi-ssns-per-txn";
pub const MULTIPLE_SESSION_TRANSACTIONS: &str = "amqp:multi-txns-per-ssn";
pub const MAX_TRANSACTION_ID_BYTES: usize = 32;
const MAX_CAPABILITIES: usize = 8;
const MAX_CAPABILITY_BYTES: usize = 128;

/// An opaque local transaction identifier, not authority over a connection or
/// a queue. A live coordinator must check both when resolving an identifier.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionId(Binary);

impl TransactionId {
    pub fn new(value: Binary) -> io::Result<Self> {
        if !(1..=MAX_TRANSACTION_ID_BYTES).contains(&value.as_slice().len()) {
            return Err(invalid_data("invalid transaction ID length"));
        }
        Ok(Self(value))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Coordinator {
    capabilities: Option<Array<Symbol>>,
}

impl Coordinator {
    pub fn new(capabilities: Option<Array<Symbol>>) -> io::Result<Self> {
        let capabilities = capabilities.filter(|values| !values.is_empty());
        if capabilities.as_ref().is_some_and(|values| {
            values.len() > MAX_CAPABILITIES
                || values.iter().any(|symbol| {
                    let text = symbol.as_str();
                    text.is_empty() || text.len() > MAX_CAPABILITY_BYTES || !text.is_ascii()
                })
        }) {
            return Err(invalid_data("transaction coordinator capability bound"));
        }
        Ok(Self { capabilities })
    }

    pub fn capabilities(&self) -> Option<&Array<Symbol>> {
        self.capabilities.as_ref()
    }

    pub fn to_value(&self) -> Value {
        described(COORDINATOR, list(vec![symbol_array(&self.capabilities)]))
    }

    pub fn from_value(value: Value) -> io::Result<Self> {
        let (code, fields) = composite(value)?;
        if code != COORDINATOR {
            return Err(invalid_data("terminus is not an AMQP coordinator"));
        }
        limit(&fields, 1)?;
        let capabilities = match field(&fields, 0) {
            Value::Symbol(symbol) => Some(Array::from(vec![symbol])),
            _ => symbol_array_field(&fields, 0)?,
        };
        Self::new(capabilities)
    }
}

/// Coordinator message body. Global transaction IDs are outside this profile.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Control {
    Declare,
    Discharge { id: TransactionId, fail: bool },
}

impl Control {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Declare => described(DECLARE, Value::List(Vec::new())),
            Self::Discharge { id, fail } => described(
                DISCHARGE,
                list(vec![
                    Value::Binary(id.0.clone()),
                    if *fail {
                        Value::Bool(true)
                    } else {
                        Value::Null
                    },
                ]),
            ),
        }
    }

    pub fn from_value(value: Value) -> io::Result<Self> {
        let (code, fields) = composite(value)?;
        match code {
            DECLARE => {
                limit(&fields, 1)?;
                if field(&fields, 0) != Value::Null {
                    return Err(invalid_data("global transaction IDs are unsupported"));
                }
                Ok(Self::Declare)
            }
            DISCHARGE => {
                limit(&fields, 2)?;
                Ok(Self::Discharge {
                    id: id_field(&fields)?,
                    fail: bool_field(&fields, 1)?.unwrap_or(false),
                })
            }
            _ => Err(invalid_data("unknown transaction control descriptor")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Declared {
    pub id: TransactionId,
}

impl Declared {
    pub fn to_value(&self) -> Value {
        described(DECLARED, list(vec![Value::Binary(self.id.0.clone())]))
    }

    pub fn from_value(value: Value) -> io::Result<Self> {
        let (code, fields) = composite(value)?;
        if code != DECLARED {
            return Err(invalid_data("value is not an AMQP declared outcome"));
        }
        limit(&fields, 1)?;
        Ok(Self {
            id: id_field(&fields)?,
        })
    }
}

/// A transfer/disposition state that cannot be mistaken for `Outcome`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionalState {
    pub id: TransactionId,
    pub outcome: Option<Outcome>,
}

impl TransactionalState {
    pub fn to_value(&self) -> io::Result<Value> {
        let outcome = match &self.outcome {
            Some(outcome) => delivery_state_to_value(&match outcome {
                Outcome::Accepted(value) => DeliveryState::Accepted(value.clone()),
                Outcome::Rejected(value) => DeliveryState::Rejected(value.clone()),
                Outcome::Released(value) => DeliveryState::Released(value.clone()),
                Outcome::Modified(value) => DeliveryState::Modified(value.clone()),
            })?,
            None => Value::Null,
        };
        Ok(described(
            TRANSACTIONAL_STATE,
            list(vec![Value::Binary(self.id.0.clone()), outcome]),
        ))
    }

    pub fn from_value(value: Value) -> io::Result<Self> {
        let (code, fields) = composite(value)?;
        if code != TRANSACTIONAL_STATE {
            return Err(invalid_data("value is not an AMQP transactional state"));
        }
        limit(&fields, 2)?;
        Ok(Self {
            id: id_field(&fields)?,
            outcome: match field(&fields, 1) {
                Value::Null => None,
                outcome => {
                    let (code, mut nested) = composite(outcome)?;
                    let maximum = match code {
                        ACCEPTED | RELEASED => 0,
                        REJECTED => 1,
                        MODIFIED => 3,
                        _ => return Err(invalid_data("unsupported nested transaction outcome")),
                    };
                    limit(&nested, maximum)?;
                    if code == REJECTED
                        && let Some(error) = nested.first_mut()
                        && *error != Value::Null
                    {
                        let (code, fields) = composite(std::mem::replace(error, Value::Null))?;
                        if code != ERROR {
                            return Err(invalid_data(
                                "transaction rejection requires an AMQP error",
                            ));
                        }
                        limit(&fields, 3)?;
                        *error = described(ERROR, Value::List(fields));
                    }
                    let state = delivery_state_from_value(described(code, Value::List(nested)))?;
                    Some(
                        Outcome::try_from(state)
                            .map_err(|_| invalid_data("transaction outcome expected"))?,
                    )
                }
            },
        })
    }
}

fn composite(value: Value) -> io::Result<(u64, Vec<Value>)> {
    let Value::Described(value) = value else {
        return Err(invalid_data("AMQP transaction value is not described"));
    };
    let code = match value.descriptor {
        Descriptor::Code(code) => code,
        Descriptor::Name(name) => match name.as_str() {
            "amqp:coordinator:list" => COORDINATOR,
            "amqp:declare:list" => DECLARE,
            "amqp:discharge:list" => DISCHARGE,
            "amqp:declared:list" => DECLARED,
            "amqp:transactional-state:list" => TRANSACTIONAL_STATE,
            "amqp:accepted:list" => ACCEPTED,
            "amqp:rejected:list" => REJECTED,
            "amqp:released:list" => RELEASED,
            "amqp:modified:list" => MODIFIED,
            "amqp:error:list" => ERROR,
            _ => return Err(invalid_data("unknown symbolic transaction descriptor")),
        },
    };
    Ok((code, take_list(value.value)?))
}

fn limit(fields: &[Value], maximum: usize) -> io::Result<()> {
    if fields.len() > maximum {
        return Err(invalid_data("too many transaction fields"));
    }
    Ok(())
}

fn id_field(fields: &[Value]) -> io::Result<TransactionId> {
    let binary =
        binary_field(fields, 0)?.ok_or_else(|| invalid_data("transaction ID is required"))?;
    TransactionId::new(binary)
}

#[cfg(test)]
mod tests;
