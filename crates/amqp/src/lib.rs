//! AMQP 1.0 wire types and connection drivers used by Switchyard.

#![forbid(unsafe_code)]

mod codec;
mod server;
#[cfg(test)]
mod test_deadline;
mod types;

pub use crate::{
    codec::{
        AMQP_HEADER, AMQP_PROTOCOL_ID, Frame, ProtocolHeader, SASL_HEADER, SASL_PROTOCOL_ID,
        decode_message, decode_stored_message, decode_stored_value, decode_value, encode_frame,
        encode_message, read_frame, read_protocol_header, read_transaction_frame, transaction,
        write_frame, write_protocol_header,
    },
    server::{
        ConnectionShutdownError, ConnectionStop, CreditReservation, Delivery, DeliveryConfirmation,
        DeliveryIdentity, DeliveryOutcome, DrainRequest, EngineError, IncomingSession,
        LinkEndpoint, ObservedDeliveryState, PendingDelivery, Receiver, SaslAuthenticator, Sender,
        ServerConnection, ServerSession, TransactionSettlement,
    },
    types::*,
};
pub use serde_amqp::{
    Value,
    primitives::{Array, Binary, OrderedMap, Symbol, Uuid},
};

#[cfg(feature = "test-client")]
pub use crate::server::{
    ClientConnection, ClientDelivery, ClientReceiver, ClientSender, ClientSession,
};
