//! Message lock and time-to-live expiry transitions.

use storage::{StateStore, WriteBatch};

use crate::{BrokerError, Command, CommandOutcome, DeadLetterReason, MessageState, codec, keys};

use super::{EXPIRED_DESCRIPTION, StateMachine, TIMER_SCAN_LIMIT, exceeded_delivery_limit};

impl<S: StateStore> StateMachine<S> {
    pub(super) fn expire_locks(
        &self,
        command: &Command,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let config = self.load_config(command)?;
        let namespace = &command.namespace;
        let entity = &command.entity;
        let locks = self
            .store()
            .scan_prefix(&keys::lock_prefix(namespace, entity), TIMER_SCAN_LIMIT)?;

        let mut returned_to_ready = 0;
        let mut dead_lettered = 0;
        let mut deleted = 0;
        let mut rescheduled = 0;
        for (key, value) in locks {
            let (locked_until, sequence) =
                keys::trailing_deadline(&key).ok_or(BrokerError::MalformedIndexKey)?;
            if locked_until > command.issued_at {
                break;
            }

            let mut record = self.selected_message(command, sequence, &key, &value)?;
            let origin = match &mut record.state {
                MessageState::Locked { origin, .. } => *origin,
                MessageState::SessionLocked {
                    check_at,
                    origin,
                    session_token,
                    ..
                } => {
                    if *check_at != locked_until {
                        return Err(BrokerError::MalformedIndexKey);
                    }
                    let session_id = record
                        .session_id
                        .as_ref()
                        .ok_or(BrokerError::SessionRequired)?;
                    let grant = self.load_session(command, session_id)?;
                    if let Some(grant) = grant.live_lock_at(command.issued_at)
                        && grant.token == *session_token
                    {
                        // Renewal changes only the grant. When this ordered
                        // candidate is first due, move it out of the scan.
                        *check_at = grant.locked_until;
                        batch.push_delete(key);
                        batch.push_put(
                            keys::lock(namespace, entity, grant.locked_until, sequence),
                            Vec::new(),
                        );
                        batch.push_put(
                            keys::message(namespace, entity, sequence),
                            codec::message::encode(&record)?,
                        );
                        rescheduled += 1;
                        continue;
                    }
                    *origin
                }
                _ => return Err(BrokerError::MessageNotLocked { sequence }),
            };

            // TTL takes precedence over redelivery once the lock lapses; the
            // entity's expiry policy decides between the shadow and deletion.
            if record.is_expired_at(command.issued_at) {
                if self.expire_message(command, &config, record, EXPIRED_DESCRIPTION, batch)? {
                    dead_lettered += 1;
                } else {
                    deleted += 1;
                }
            } else if exceeded_delivery_limit(command, &config, &record) {
                self.move_to_dead_letter(
                    command,
                    record,
                    DeadLetterReason::MaxDeliveryCountExceeded,
                    String::from("the message reached its maximum delivery count"),
                    batch,
                )?;
                dead_lettered += 1;
            } else {
                self.return_unsettled(command, record, locked_until, origin, batch)?;
                returned_to_ready += 1;
            }
        }

        Ok(if rescheduled == 0 {
            CommandOutcome::LocksExpired {
                returned_to_ready,
                dead_lettered,
                deleted,
            }
        } else {
            CommandOutcome::LocksExpiredWithReschedules {
                returned_to_ready,
                dead_lettered,
                deleted,
                rescheduled,
            }
        })
    }

    pub(super) fn expire_messages(
        &self,
        command: &Command,
        batch: &mut WriteBatch,
    ) -> Result<CommandOutcome, BrokerError> {
        let namespace = &command.namespace;
        let entity = &command.entity;
        let expiring = self
            .store()
            .scan_prefix(&keys::expiry_prefix(namespace, entity), TIMER_SCAN_LIMIT)?;
        if !expiring.is_empty() {
            self.fence_retired_target(namespace, entity)?;
        }

        // Loaded only once a due message proves the entity exists, so a sweep of
        // an empty index keeps its existing outcome.
        let mut config = None;
        let mut dead_lettered = 0;
        let mut deleted = 0;
        let mut index_entries_retired = 0;
        for (key, value) in expiring {
            let (expires_at, sequence) =
                keys::trailing_deadline(&key).ok_or(BrokerError::MalformedIndexKey)?;
            if expires_at > command.issued_at {
                break;
            }

            let record = self.selected_message(command, sequence, &key, &value)?;
            match record.state {
                MessageState::Ready => {
                    let config = match config {
                        Some(config) => config,
                        None => *config.insert(self.load_config(command)?),
                    };
                    if self.expire_message(command, &config, record, EXPIRED_DESCRIPTION, batch)? {
                        dead_lettered += 1;
                    } else {
                        deleted += 1;
                    }
                }
                // A lock protects a message from TTL until settlement, abandon,
                // or lock expiry. Deferred messages are checked only when a
                // client explicitly retrieves their sequence. Scheduled
                // messages never enter the expiry index before activation.
                MessageState::Locked { .. }
                | MessageState::SessionLocked { .. }
                | MessageState::Deferred
                | MessageState::Scheduled => {
                    batch.push_delete(key);
                    index_entries_retired += 1;
                }
            }
        }

        Ok(CommandOutcome::MessagesExpired {
            dead_lettered,
            deleted,
            index_entries_retired,
        })
    }
}
