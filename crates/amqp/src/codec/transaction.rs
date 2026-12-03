//! Restricted AMQP 1.0 transaction values. These explicit codecs do not
//! advertise a coordinator or change ordinary frame or delivery admission.

use std::io;

use serde_amqp::{
    Value,
    primitives::{Array, Binary, Symbol},
};

use crate::{DeliveryState, Outcome};

use super::{
    ACCEPTED, MODIFIED, REJECTED, RELEASED, binary_field, bool_field, delivery_state_from_value,
    delivery_state_to_value, described, field, invalid_data, list, symbol_array,
    symbol_array_field, take_described, take_list,
};

const COORDINATOR: u64 = 0x30;
const DECLARE: u64 = 0x31;
const DISCHARGE: u64 = 0x32;
const DECLARED: u64 = 0x33;
const TRANSACTIONAL_STATE: u64 = 0x34;

pub const LOCAL_TRANSACTIONS: &str = "amqp:local-transactions";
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
        if capabilities.as_ref().is_some_and(|values| {
            values.len() > MAX_CAPABILITIES
                || values.iter().any(|symbol| {
                    symbol.as_str().is_empty() || symbol.as_str().len() > MAX_CAPABILITY_BYTES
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
        Self::new(symbol_array_field(&fields, 0)?)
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
                    let (code, nested) = composite(outcome)?;
                    let maximum = match code {
                        ACCEPTED | RELEASED => 0,
                        REJECTED => 1,
                        MODIFIED => 3,
                        _ => return Err(invalid_data("unsupported nested transaction outcome")),
                    };
                    limit(&nested, maximum)?;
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
    let (code, value) = take_described(value)?;
    Ok((code, take_list(value)?))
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
