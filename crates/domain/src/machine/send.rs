//! Singular and atomic batch sends.

use storage::{StateStore, WriteBatch};

use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, MAX_MESSAGE_ID_CHARACTERS, MessageContent,
    MessageEnvelope, MessageInput, MessageRecord, MessageRecordFormat, MessageState, QueueConfig,
    SequenceNumber, codec, keys,
};

use super::{StateMachine, require_session_agreement};

#[derive(Clone, Copy)]
pub(super) struct SendInput<'a> {
    pub(super) message_id: &'a str,
    pub(super) body: &'a [u8],
    pub(super) time_to_live_millis: Option<u64>,
    pub(super) session_id: Option<&'a crate::SessionId>,
    pub(super) scheduled_enqueue_at: Option<crate::Timestamp>,
    pub(super) envelope: Option<&'a MessageEnvelope>,
    /// Legacy sends write V1 records; content sends write V2.
    pub(super) format: MessageRecordFormat,
}

impl<'a> From<&'a MessageInput> for SendInput<'a> {
    fn from(input: &'a MessageInput) -> Self {
        Self {
            message_id: &input.message_id,
            body: &input.body,
            time_to_live_millis: input.time_to_live_millis,
            session_id: input.session_id.as_ref(),
            scheduled_enqueue_at: input.scheduled_enqueue_at,
            envelope: input.envelope.as_ref(),
            format: MessageRecordFormat::V1,
        }
    }
}

impl<'a> SendInput<'a> {
    /// A send derived from original content, stored as a V2 record.
    pub(super) fn content(input: &'a MessageInput, content: &crate::MessageContent) -> Self {
        Self {
            format: if matches!(
                content,
                MessageContent::AmqpTextIds(_) | MessageContent::AmqpQueueGroupId(_)
            ) {
                MessageRecordFormat::V3
            } else {
                MessageRecordFormat::V2
            },
            ..Self::from(input)
        }
    }
}

struct PreparedMessage {
    record: MessageRecord,
    encoded: Vec<u8>,
}

struct PersistedMessages {
    sequences: Vec<SequenceNumber>,
    stored: u32,
}

impl<S: StateStore> StateMachine<S> {
    pub(super) fn send(
        &self,
        command: &Command,
        input: SendInput<'_>,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let persisted = self.persist_messages(command, &[input], true, batch)?;
        let sequence = persisted.sequences[0];
        if persisted.stored == 1 {
            Ok(CommandOutcome::Sent { sequence })
        } else {
            Ok(CommandOutcome::DuplicateSuppressed { sequence })
        }
    }

    /// Forwarding already deduplicates by the durable source operation ID.
    /// Independent forwarded operations may carry the same message ID.
    pub(super) fn send_forwarded(
        &self,
        command: &Command,
        input: SendInput<'_>,
        batch: &mut WriteBatch,
    ) -> Result<SequenceNumber, BrokerError> {
        let persisted = self.persist_messages(command, &[input], false, batch)?;
        Ok(persisted.sequences[0])
    }

    pub(super) fn send_batch(
        &self,
        command: &Command,
        inputs: &[SendInput<'_>],
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        if inputs.is_empty() {
            return Err(BrokerError::EmptyMessageBatch);
        }
        let persisted = self.persist_messages(command, inputs, true, batch)?;
        Ok(CommandOutcome::BatchSent {
            sequences: persisted.sequences,
            stored: persisted.stored,
        })
    }

    /// A batch publishes to a topic and is stored directly on a queue.
    pub(super) fn send_inputs(
        &self,
        command: &Command,
        inputs: &[SendInput<'_>],
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        if self
            .topic_config(&command.namespace, &command.entity)?
            .is_some()
        {
            self.publish(command, inputs, batch)
        } else {
            self.send_batch(command, inputs, batch)
        }
    }

    /// Validates and encodes every child before adding any storage mutation.
    fn persist_messages(
        &self,
        command: &Command,
        inputs: &[SendInput<'_>],
        deduplicate: bool,
        batch: &mut WriteBatch,
    ) -> Result<PersistedMessages, BrokerError> {
        if command.entity.is_dead_letter_queue() {
            return Err(BrokerError::DeadLetterQueueIsReserved);
        }
        if command.entity.is_subscription() {
            return Err(BrokerError::SubscriptionSendNotAllowed);
        }
        let config = self.load_config(command)?;
        // On an ordinary queue a single AMQP transfer's group-id is metadata,
        // not a request for session ownership. Keep the original envelope but
        // use the ordinary ready index, including on later redelivery.
        let ordinary;
        let inputs = match (&command.kind, inputs) {
            (
                CommandKind::SendContent {
                    content: MessageContent::AmqpQueueGroupId(_),
                },
                [input],
            ) if !config.requires_session && input.scheduled_enqueue_at.is_none() => {
                ordinary = [SendInput {
                    session_id: None,
                    ..*input
                }];
                &ordinary[..]
            }
            _ => inputs,
        };
        for input in inputs {
            validate_input(&config, input)?;
        }
        validate_batch_session(&config, inputs)?;
        let store_message = if deduplicate {
            self.stage_duplicate_history(
                command,
                &config,
                inputs.iter().map(|input| input.message_id),
                batch,
            )?
        } else {
            vec![true; inputs.len()]
        };

        let mut counters = self.load_counters(command)?;
        let mut prepared = Vec::with_capacity(inputs.len());
        let mut sequences = Vec::with_capacity(inputs.len());
        for (input, store_message) in inputs.iter().zip(store_message) {
            let next_sequence = counters
                .next_sequence
                .checked_add(1)
                .ok_or(BrokerError::SequenceNumberExhausted)?;
            let sequence = SequenceNumber::new(counters.next_sequence);
            counters.next_sequence = next_sequence;
            sequences.push(sequence);
            if store_message {
                let lifetime_millis = effective_time_to_live(
                    input.time_to_live_millis,
                    config.default_time_to_live_millis,
                );
                let record = message_record(command, *input, sequence, lifetime_millis);
                let encoded = codec::message::encode(&record)?;
                prepared.push(PreparedMessage { record, encoded });
            }
        }
        let encoded_counters = codec::encode(&counters)?;
        let stored = u32::try_from(prepared.len()).unwrap_or(u32::MAX);

        let namespace = &command.namespace;
        let entity = &command.entity;
        for PreparedMessage { record, encoded } in prepared {
            batch.push_put(keys::message(namespace, entity, record.sequence), encoded);
            if let Some(enqueue_at) = record.scheduled_enqueue_at {
                batch.push_put(
                    keys::scheduled(namespace, entity, enqueue_at, record.sequence),
                    Vec::new(),
                );
            } else {
                batch.push_put(self.ready_key(command, &record), Vec::new());
                if let Some(expires_at) = record.expires_at {
                    batch.push_put(
                        keys::expiry(namespace, entity, expires_at, record.sequence),
                        Vec::new(),
                    );
                }
            }
        }
        batch.push_put(keys::queue_counters(namespace, entity), encoded_counters);
        Ok(PersistedMessages { sequences, stored })
    }
}

fn validate_input(config: &QueueConfig, input: &SendInput<'_>) -> Result<(), BrokerError> {
    require_session_agreement(config, input.session_id.is_some())?;
    let message_id_characters = input.message_id.chars().count();
    if message_id_characters > MAX_MESSAGE_ID_CHARACTERS {
        return Err(BrokerError::MessageIdTooLong {
            characters: message_id_characters,
            maximum: MAX_MESSAGE_ID_CHARACTERS,
        });
    }
    let message_bytes = input
        .envelope
        .map_or(input.body.len(), MessageEnvelope::len);
    if message_bytes > config.max_message_bytes {
        return Err(BrokerError::MessageTooLarge {
            body_bytes: message_bytes,
            maximum_bytes: config.max_message_bytes,
        });
    }
    Ok(())
}

fn validate_batch_session(
    config: &QueueConfig,
    inputs: &[SendInput<'_>],
) -> Result<(), BrokerError> {
    if !config.requires_session || inputs.len() < 2 {
        return Ok(());
    }
    let session_id = inputs[0]
        .session_id
        .expect("session agreement is validated before batch agreement");
    if inputs[1..]
        .iter()
        .any(|input| input.session_id != Some(session_id))
    {
        return Err(BrokerError::MessageBatchSessionMismatch);
    }
    Ok(())
}

pub(super) fn message_record(
    command: &Command,
    input: SendInput<'_>,
    sequence: SequenceNumber,
    lifetime_millis: Option<u64>,
) -> MessageRecord {
    let lifetime_starts_at = input.scheduled_enqueue_at.unwrap_or(command.issued_at);
    let expires_at = lifetime_millis.map(|millis| lifetime_starts_at.saturating_add_millis(millis));
    MessageRecord {
        sequence,
        message_id: input.message_id.to_owned(),
        body: input.body.to_vec(),
        enqueued_at: command.issued_at,
        scheduled_enqueue_at: input.scheduled_enqueue_at,
        expires_at,
        delivery_count: 0,
        state: if input.scheduled_enqueue_at.is_some() {
            MessageState::Scheduled
        } else {
            MessageState::Ready
        },
        session_id: input.session_id.cloned(),
        dead_letter: None,
        envelope: input.envelope.cloned(),
        format: input.format,
    }
}

/// Applies an entity default as both the fallback and ceiling for a message's
/// explicit lifetime. `None` is an unbounded value.
pub(super) fn effective_time_to_live(
    requested: Option<u64>,
    entity_default: Option<u64>,
) -> Option<u64> {
    match (requested, entity_default) {
        (Some(requested), Some(entity_default)) => Some(requested.min(entity_default)),
        (Some(requested), None) => Some(requested),
        (None, Some(entity_default)) => Some(entity_default),
        (None, None) => None,
    }
}
