//! Turning an intent into an applied command.
//!
//! This is the seam consensus slots into. On a single node the proposer stamps a
//! command and applies it here. Replicated, the same stamping happens on the
//! leader and the command is applied once the entry commits — the state
//! machine's contract does not change, because the timestamp is decided before
//! replication rather than after it.

use cluster::consensus::driver::primary::PrimaryError;
use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, EntityBinding, EntityPath,
    NamespaceName, QueueTransaction, SqlRuleFilter, StateMachine, SubscriptionConfig,
    SubscriptionName, Timestamp, TransactionError,
};
use storage::StateStore;
use thiserror::Error;

use crate::Clock;

/// How far the host clock may step backward before the proposer refuses.
///
/// Ordinary clock discipline moves time by small amounts. A jump past this is
/// not discipline, and stamping through it would either regress the log or
/// invent deadlines from a time the node no longer believes in.
pub const DEFAULT_MAX_CLOCK_REGRESSION_MILLIS: u64 = 500;

pub struct LocalProposer<S, C> {
    machine: StateMachine<S>,
    clock: C,
    max_clock_regression_millis: u64,
}

impl<S: StateStore, C: Clock> LocalProposer<S, C> {
    pub fn new(machine: StateMachine<S>, clock: C) -> Self {
        Self {
            machine,
            clock,
            max_clock_regression_millis: DEFAULT_MAX_CLOCK_REGRESSION_MILLIS,
        }
    }

    pub fn with_max_clock_regression_millis(mut self, millis: u64) -> Self {
        self.max_clock_regression_millis = millis;
        self
    }

    pub fn machine(&self) -> &StateMachine<S> {
        &self.machine
    }

    /// Stamps `kind` with the current time and applies it.
    pub fn propose(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        domain::capacity_fence::check_command(self.machine.store(), namespace, entity)?;
        let issued_at = self.stamp()?;
        let command = Command::new(namespace.clone(), entity.clone(), issued_at, kind);
        Ok(self.machine.apply(&command)?)
    }

    pub(crate) fn create_subscription_with_sql(
        &self,
        namespace: &NamespaceName,
        topic: &EntityPath,
        name: &SubscriptionName,
        config: SubscriptionConfig,
        filter: SqlRuleFilter,
    ) -> Result<CommandOutcome, ProposeError> {
        domain::capacity_fence::check_command(self.machine.store(), namespace, topic)?;
        filter.compile().map_err(BrokerError::from)?;
        let issued_at = self.stamp()?;
        Ok(self.machine.create_local_subscription_with_sql(
            namespace, topic, name, config, filter, issued_at,
        )?)
    }

    pub fn bind_entity(
        &self,
        namespace: &NamespaceName,
        entity: &EntityPath,
    ) -> Result<EntityBinding, ProposeError> {
        Ok(self.machine.bind_entity(namespace, entity)?)
    }

    /// Checks the retained owner before observing the host clock, then rechecks
    /// in the deterministic machine before its ordinary applied-clock path.
    pub fn propose_bound(
        &self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<CommandOutcome, ProposeError> {
        let command = self.prepare_bound(binding, kind)?;
        Ok(self.machine.apply_bound(&command)?)
    }

    pub(crate) fn prepare_bound(
        &self,
        binding: &EntityBinding,
        kind: CommandKind,
    ) -> Result<BoundCommand, ProposeError> {
        let issued_at = self.stamp_bound(binding)?;
        let command = Command::new(
            binding.namespace().clone(),
            binding.target().clone(),
            issued_at,
            kind,
        );
        Ok(BoundCommand::new(binding.clone(), command))
    }

    pub(crate) fn stamp_bound(&self, binding: &EntityBinding) -> Result<Timestamp, ProposeError> {
        self.check_binding(binding)?;
        self.stamp()
    }

    pub(crate) fn stamp_bound_sql(
        &self,
        binding: &EntityBinding,
        filter: &SqlRuleFilter,
    ) -> Result<Timestamp, ProposeError> {
        self.check_binding(binding)?;
        filter.compile().map_err(BrokerError::from)?;
        self.stamp()
    }

    pub(crate) fn propose_queue_transaction(
        &mut self,
        transaction: QueueTransaction,
    ) -> Result<Vec<CommandOutcome>, protocol_amqp::BrokerRejection> {
        use protocol_amqp::BrokerRejection;

        self.validate_queue_transaction_binding(transaction.binding())?;
        let issued_at = self
            .stamp()
            .map_err(|error| BrokerRejection::Unavailable(error.to_string()))?;
        self.machine
            .apply_queue_transaction(transaction, issued_at)
            .map_err(transaction_rejection)
    }

    pub(crate) fn validate_queue_transaction_binding(
        &self,
        binding: &EntityBinding,
    ) -> Result<(), protocol_amqp::BrokerRejection> {
        self.machine
            .validate_queue_transaction_binding(binding)
            .map_err(transaction_rejection)
    }

    fn check_binding(&self, binding: &EntityBinding) -> Result<(), BrokerError> {
        domain::capacity_fence::check_bound_profile(
            self.machine.store(),
            binding.namespace(),
            binding.target(),
        )?;
        self.machine.validate_binding(binding)?;
        domain::capacity_fence::check_command(
            self.machine.store(),
            binding.namespace(),
            binding.target(),
        )
    }

    /// The timestamp to put on the next command.
    ///
    /// The state machine refuses a command that precedes the one it last
    /// applied, so a proposer that passed a backward reading straight through
    /// would stall the node. A small step backward reuses the applied timestamp
    /// instead: time stands still for a moment rather than moving either way.
    fn stamp(&self) -> Result<Timestamp, ProposeError> {
        let now = self.clock.now();
        let last_applied = self.machine.last_applied_time()?;
        stamp(now, last_applied, self.max_clock_regression_millis)
    }
}

pub(crate) fn stamp(
    now: Timestamp,
    last_applied: Timestamp,
    allowed_millis: u64,
) -> Result<Timestamp, ProposeError> {
    if now >= last_applied {
        return Ok(now);
    }
    if last_applied.as_millis() - now.as_millis() > allowed_millis {
        return Err(ProposeError::ClockWentBackward {
            last_applied,
            now,
            allowed_millis,
        });
    }
    Ok(last_applied)
}

fn transaction_rejection(error: TransactionError) -> protocol_amqp::BrokerRejection {
    use protocol_amqp::BrokerRejection;

    match error {
        TransactionError::Commit(_) => BrokerRejection::MutationOutcomeUnknown,
        TransactionError::Owner(error) | TransactionError::Operation { source: error, .. } => {
            BrokerRejection::Refused(error)
        }
        other => BrokerRejection::InvalidRequest(other.to_string()),
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ProposeError {
    #[error(
        "host clock reads {now} but {last_applied} has been applied, a regression beyond the {allowed_millis}ms tolerance"
    )]
    ClockWentBackward {
        last_applied: Timestamp,
        now: Timestamp,
        allowed_millis: u64,
    },
    /// A command produced an outcome of the wrong shape, which means the
    /// proposer and the state machine disagree about what it does.
    #[error("command produced an unexpected outcome: {outcome}")]
    UnexpectedOutcome { outcome: String },
    #[error("local topic mutation outcome is unknown")]
    LocalTopicOutcomeUnknown,
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Primary(#[from] PrimaryError),
}

#[cfg(test)]
mod tests {
    use domain::{QueueConfig, SequenceNumber};
    use storage::MemoryStore;

    use super::*;
    use crate::ManualClock;

    fn proposer(clock: ManualClock) -> LocalProposer<MemoryStore, ManualClock> {
        LocalProposer::new(StateMachine::new(MemoryStore::default()), clock)
    }

    fn names() -> (NamespaceName, EntityPath) {
        (
            NamespaceName::new("tenant").expect("a valid namespace"),
            EntityPath::new("orders").expect("a valid entity path"),
        )
    }

    fn create_queue(
        proposer: &LocalProposer<MemoryStore, ManualClock>,
    ) -> Result<(), ProposeError> {
        let (namespace, entity) = names();
        proposer.propose(
            &namespace,
            &entity,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
        Ok(())
    }

    fn send(
        proposer: &LocalProposer<MemoryStore, ManualClock>,
    ) -> Result<CommandOutcome, ProposeError> {
        let (namespace, entity) = names();
        proposer.propose(
            &namespace,
            &entity,
            CommandKind::Send {
                message_id: String::from("first"),
                body: Vec::new(),
                time_to_live_millis: None,
                session_id: None,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
    }

    #[test]
    fn stamps_commands_with_the_clock_it_was_given() -> Result<(), ProposeError> {
        let clock = ManualClock::at(1_000);
        let proposer = proposer(clock.clone());
        create_queue(&proposer)?;

        clock.set(2_000);
        send(&proposer)?;
        assert_eq!(
            proposer.machine().last_applied_time()?,
            Timestamp::from_millis(2_000)
        );
        Ok(())
    }

    #[test]
    fn a_small_step_backward_holds_time_still() -> Result<(), ProposeError> {
        let clock = ManualClock::at(1_000);
        let proposer = proposer(clock.clone());
        create_queue(&proposer)?;

        // Ordinary clock discipline. The command still applies, stamped at the
        // timestamp already applied rather than at a regressed one.
        clock.set(1_000 - DEFAULT_MAX_CLOCK_REGRESSION_MILLIS);
        assert_eq!(
            send(&proposer)?,
            CommandOutcome::Sent {
                sequence: SequenceNumber::new(1)
            }
        );
        assert_eq!(
            proposer.machine().last_applied_time()?,
            Timestamp::from_millis(1_000)
        );
        Ok(())
    }

    #[test]
    fn a_large_step_backward_is_refused_rather_than_stamped_through()
    -> Result<(), Box<dyn std::error::Error>> {
        let clock = ManualClock::at(10_000);
        let proposer = proposer(clock.clone());
        create_queue(&proposer)?;

        clock.set(10_000 - DEFAULT_MAX_CLOCK_REGRESSION_MILLIS - 1);
        assert_eq!(
            send(&proposer),
            Err(ProposeError::ClockWentBackward {
                last_applied: Timestamp::from_millis(10_000),
                now: Timestamp::from_millis(10_000 - DEFAULT_MAX_CLOCK_REGRESSION_MILLIS - 1),
                allowed_millis: DEFAULT_MAX_CLOCK_REGRESSION_MILLIS,
            })
        );
        // The refusal wrote nothing, so the node recovers by itself once the
        // host clock catches up.
        assert_eq!(
            proposer
                .machine()
                .ready_sequences(&names().0, &names().1, 16)?,
            Vec::new()
        );

        clock.set(10_001);
        assert!(send(&proposer).is_ok());
        Ok(())
    }

    #[test]
    fn invalid_sql_default_refuses_before_observing_host_clock()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        #[derive(Clone)]
        struct CountingClock {
            now: Timestamp,
            reads: Arc<AtomicUsize>,
        }
        impl Clock for CountingClock {
            fn now(&self) -> Timestamp {
                self.reads.fetch_add(1, Ordering::SeqCst);
                self.now
            }
        }

        let reads = Arc::new(AtomicUsize::new(0));
        let proposer = LocalProposer::new(
            StateMachine::new(MemoryStore::default()),
            CountingClock {
                now: Timestamp::from_millis(5_000),
                reads: Arc::clone(&reads),
            },
        );
        let (namespace, topic) = names();
        proposer.propose(
            &namespace,
            &topic,
            CommandKind::CreateTopic {
                config: domain::TopicConfig::default(),
            },
        )?;
        let before_create = reads.load(Ordering::SeqCst);
        let sub_name = SubscriptionName::new("filtered")?;
        assert!(matches!(
            proposer.create_subscription_with_sql(
                &namespace,
                &topic,
                &sub_name,
                SubscriptionConfig::default(),
                SqlRuleFilter::new("user.region ="),
            ),
            Err(ProposeError::Broker(BrokerError::RuleConfig(
                domain::RuleConfigError::Sql(_)
            )))
        ));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            before_create,
            "invalid initial SQL must refuse before stamping host time"
        );

        proposer.create_subscription_with_sql(
            &namespace,
            &topic,
            &sub_name,
            SubscriptionConfig::default(),
            SqlRuleFilter::new("user.region = 'west'"),
        )?;
        let sub_path = topic.subscription(&sub_name)?;
        let binding = proposer.bind_entity(&namespace, &sub_path)?;
        let before_replace = reads.load(Ordering::SeqCst);
        assert!(matches!(
            proposer.stamp_bound_sql(&binding, &SqlRuleFilter::new("user.region =")),
            Err(ProposeError::Broker(BrokerError::RuleConfig(
                domain::RuleConfigError::Sql(_)
            )))
        ));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            before_replace,
            "invalid replacement SQL must refuse before stamping host time"
        );
        Ok(())
    }
}
