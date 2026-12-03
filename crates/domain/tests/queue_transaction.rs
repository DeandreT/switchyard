use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use domain::{
    BoundCommand, BrokerError, Command, CommandKind, CommandOutcome, EntityBinding, EntityPath,
    LockToken, MAX_TRANSACTION_OPERATIONS, MAX_TRANSACTION_SEND_BYTES, NamespaceName, QueueConfig,
    QueueTransaction, ReceiveMode, SequenceNumber, StateMachine, Timestamp, TransactionError,
    TransactionOperation as Op,
};
use storage::{Key, StateStore, StorageError, StoreSnapshot, Value, WriteBatch};
use testkit::{DurableProvider, MemoryProvider, StoreProvider};

#[path = "queue_transaction/amqp.rs"]
mod amqp;

fn time(value: u64) -> Timestamp {
    Timestamp::from_millis(value)
}

fn send(id: &str, len: usize) -> Op {
    Op::Send {
        message_id: id.into(),
        body: vec![b'x'; len],
        time_to_live_millis: Some(10_000),
    }
}

fn seq(value: u64) -> SequenceNumber {
    SequenceNumber::new(value)
}

fn complete(binding: &EntityBinding, sequence: u64, lock_token: LockToken) -> Op {
    Op::Complete {
        binding: binding.clone(),
        sequence: seq(sequence),
        lock_token,
    }
}

struct Queue<S> {
    machine: StateMachine<S>,
    binding: EntityBinding,
}

impl<S: StateStore> Queue<S> {
    fn new(store: S, config: QueueConfig) -> Self {
        Self::named(store, "orders", config)
    }

    fn named(store: S, path: &str, config: QueueConfig) -> Self {
        let machine = StateMachine::new(store);
        let namespace = NamespaceName::new("tenant").unwrap();
        let entity = EntityPath::new(path).unwrap();
        machine
            .apply(&Command::new(
                namespace.clone(),
                entity.clone(),
                time(1),
                CommandKind::CreateQueue { config },
            ))
            .unwrap();
        let binding = machine.bind_entity(&namespace, &entity).unwrap();
        Self { machine, binding }
    }

    fn transact(&mut self, at: u64, ops: Vec<Op>) -> Result<Vec<CommandOutcome>, TransactionError> {
        self.machine
            .apply_queue_transaction(QueueTransaction::new(self.binding.clone(), ops)?, time(at))
    }

    fn receive(&self, at: u64, expected: u64) -> LockToken {
        let outcome = self
            .machine
            .apply(&Command::new(
                self.binding.namespace().clone(),
                self.binding.target().clone(),
                time(at),
                CommandKind::Receive {
                    mode: ReceiveMode::PeekLock,
                    lock_duration_millis: None,
                    session: None,
                },
            ))
            .unwrap();
        let CommandOutcome::Received(Some(delivery)) = outcome else {
            panic!("expected a delivery, got {outcome:?}");
        };
        assert_eq!(delivery.sequence, seq(expected));
        delivery.lock.unwrap().token
    }

    fn image(&self) -> StoreSnapshot {
        self.machine.store().snapshot().unwrap()
    }

    fn ready(&self) -> Vec<SequenceNumber> {
        self.machine
            .ready_sequences(self.binding.namespace(), self.binding.target(), 64)
            .unwrap()
    }
}

fn transactional_token_reuse<P: StoreProvider>(provider: P) {
    let mut queue = Queue::new(
        provider.open().unwrap(),
        QueueConfig {
            requires_duplicate_detection: true,
            ..Default::default()
        },
    );
    assert_eq!(
        queue.transact(2, vec![send("existing", 1)]).unwrap(),
        [CommandOutcome::Sent { sequence: seq(1) }]
    );
    let old = queue.receive(3, 1);
    let before = queue.image();

    // The first settlement, two sends (including a duplicate), counters and
    // Clock must all roll back when the same live token is used again.
    assert_eq!(
        queue.transact(
            4,
            vec![
                complete(&queue.binding, 1, old),
                send("new", 2),
                send("new", 3),
                complete(&queue.binding, 1, old),
            ]
        ),
        Err(TransactionError::Operation {
            index: 3,
            source: BrokerError::MessageNotFound { sequence: seq(1) },
        })
    );
    assert_eq!(queue.image(), before);
    let binding = queue.binding.clone();
    drop(queue);

    let mut queue = Queue {
        machine: StateMachine::new(provider.open().unwrap()),
        binding,
    };
    assert_eq!(queue.image(), before);
    assert_eq!(queue.machine.last_applied_time().unwrap(), time(3));
    assert_eq!(
        queue
            .transact(
                5,
                vec![
                    complete(&queue.binding, 1, old),
                    send("new", 2),
                    send("new", 3)
                ]
            )
            .unwrap(),
        [
            CommandOutcome::Completed,
            CommandOutcome::Sent { sequence: seq(2) },
            CommandOutcome::DuplicateSuppressed { sequence: seq(3) },
        ]
    );
    assert_eq!(queue.ready(), [seq(2)]);
    let committed = queue.image();
    let binding = queue.binding.clone();
    drop(queue);

    let mut queue = Queue {
        machine: StateMachine::new(provider.open().unwrap()),
        binding,
    };
    assert_eq!(queue.image(), committed);
    assert_eq!(queue.machine.last_applied_time().unwrap(), time(5));
    let current = queue.receive(6, 2);
    assert_ne!(old, current);
    let before = queue.image();
    assert_eq!(
        queue.transact(
            7,
            vec![send("rollback-again", 1), complete(&queue.binding, 2, old)]
        ),
        Err(TransactionError::Operation {
            index: 1,
            source: BrokerError::LockTokenMismatch { sequence: seq(2) },
        })
    );
    assert_eq!(queue.image(), before);
    assert_eq!(
        queue
            .transact(7, vec![complete(&queue.binding, 2, current)])
            .unwrap(),
        [CommandOutcome::Completed]
    );
}

#[test]
fn late_reused_token_rolls_back_sends_history_settlement_counters_and_clock() {
    transactional_token_reuse(MemoryProvider::new());
    transactional_token_reuse(DurableProvider::temporary().unwrap());
}

fn bounds<P: StoreProvider>(provider: P) {
    let mut queue = Queue::new(provider.open().unwrap(), QueueConfig::default());
    let initial = queue.image();
    assert_eq!(
        queue.transact(2, vec![]),
        Err(TransactionError::OperationCount)
    );
    assert_eq!(
        queue.transact(
            2,
            (0..=MAX_TRANSACTION_OPERATIONS)
                .map(|_| send("", 0))
                .collect()
        ),
        Err(TransactionError::OperationCount),
    );
    let half = MAX_TRANSACTION_SEND_BYTES / 2;
    assert_eq!(
        queue.transact(2, vec![send("é", half), send("", half - 1)]),
        Err(TransactionError::SendBytes)
    );
    assert_eq!(queue.image(), initial);
    let mut exact: Vec<_> = (0..MAX_TRANSACTION_OPERATIONS - 2)
        .map(|_| send("", 0))
        .collect();
    exact.extend([send("é", half), send("", half - "é".len())]);
    let outcomes = queue.transact(2, exact).unwrap();
    assert_eq!(outcomes.len(), MAX_TRANSACTION_OPERATIONS);
    assert_eq!(queue.ready().len(), MAX_TRANSACTION_OPERATIONS);
    assert_eq!(queue.machine.last_applied_time().unwrap(), time(2));
    let before = queue.image();
    assert!(matches!(
        queue.transact(1, vec![send("", 1)]),
        Err(TransactionError::Operation {
            index: 0,
            source: BrokerError::ClockRegression { .. }
        })
    ));
    assert_eq!(queue.image(), before);
}

#[test]
fn exact_operation_and_utf8_body_budgets_apply_without_overflow_or_partial_work() {
    bounds(MemoryProvider::new());
    bounds(DurableProvider::temporary().unwrap());
}

#[test]
fn ordinary_size_refusal_and_unsupported_queue_bindings_never_apply_earlier_operations() {
    let mut queue = Queue::new(
        storage::MemoryStore::default(),
        QueueConfig {
            max_message_bytes: 16,
            ..Default::default()
        },
    );
    let before = queue.image();
    assert_eq!(
        queue.transact(2, vec![send("fits", 16), send("large", 17)]),
        Err(TransactionError::Operation {
            index: 1,
            source: BrokerError::MessageTooLarge {
                body_bytes: 17,
                maximum_bytes: 16
            },
        })
    );
    assert_eq!(queue.image(), before);

    let shadow = queue.binding.target().dead_letter_queue().unwrap();
    let shadow = queue
        .machine
        .bind_entity(queue.binding.namespace(), &shadow)
        .unwrap();
    assert!(matches!(
        QueueTransaction::new(shadow, vec![send("", 0)]),
        Err(TransactionError::UnsupportedQueue)
    ));

    let mut session = Queue::new(
        storage::MemoryStore::default(),
        QueueConfig {
            requires_session: true,
            ..Default::default()
        },
    );
    let before = session.image();
    assert_eq!(
        session.transact(2, vec![send("", 0)]),
        Err(TransactionError::UnsupportedQueue)
    );
    assert_eq!(session.image(), before);
}

#[test]
fn a_foreign_delivery_with_the_same_lock_numbers_cannot_replace_the_retained_binding() {
    let store = storage::MemoryStore::default();
    let mut queue = Queue::new(store.clone(), QueueConfig::default());
    let mut foreign = Queue::named(store, "other-orders", QueueConfig::default());
    queue.transact(2, vec![send("primary", 1)]).unwrap();
    foreign.transact(2, vec![send("foreign", 1)]).unwrap();
    let local = queue.receive(3, 1);
    let foreign_token = foreign.receive(3, 1);
    assert_eq!(
        foreign_token, local,
        "sequence/token numbers are queue-local"
    );

    let before = queue.image();
    assert_eq!(
        queue.transact(
            4,
            vec![
                send("would roll back", 1),
                complete(&foreign.binding, 1, foreign_token)
            ]
        ),
        Err(TransactionError::Operation {
            index: 1,
            source: BrokerError::InvalidEntityBinding
        })
    );
    assert_eq!(queue.image(), before);
    assert_eq!(
        queue
            .transact(4, vec![complete(&queue.binding, 1, local)])
            .unwrap(),
        [CommandOutcome::Completed]
    );
    assert_eq!(
        foreign
            .transact(4, vec![complete(&foreign.binding, 1, foreign_token)])
            .unwrap(),
        [CommandOutcome::Completed]
    );
}

#[test]
fn retired_and_recreated_queue_refuses_original_binding_before_clock() {
    let mut queue = Queue::new(storage::MemoryStore::default(), QueueConfig::default());
    let namespace = queue.binding.namespace().clone();
    let entity = queue.binding.target().clone();
    let generation = queue.binding.generation();
    let command = |kind| Command::new(namespace.clone(), entity.clone(), time(2), kind);
    assert_eq!(
        queue
            .machine
            .apply_bound(&BoundCommand::new(
                queue.binding.clone(),
                command(CommandKind::BeginEntityRetirement),
            ))
            .unwrap(),
        CommandOutcome::EntityRetirementStarted { generation }
    );
    let before = queue.image();
    assert_eq!(
        queue.transact(0, vec![send("stale", 1)]),
        Err(TransactionError::Owner(BrokerError::StaleEntityBinding))
    );
    assert_eq!(queue.image(), before);
    assert!(matches!(
        queue
            .machine
            .apply(&command(CommandKind::ContinueEntityRetirement {
                generation
            }))
            .unwrap(),
        CommandOutcome::EntityRetirementProgress { complete: true, .. }
    ));
    queue
        .machine
        .apply(&command(CommandKind::CreateQueue {
            config: QueueConfig::default(),
        }))
        .unwrap();
    let before = queue.image();
    assert_eq!(
        queue.transact(0, vec![send("still stale", 1)]),
        Err(TransactionError::Owner(BrokerError::StaleEntityBinding))
    );
    assert_eq!(queue.image(), before);
    queue.binding = queue.machine.bind_entity(&namespace, &entity).unwrap();
    assert!(queue.binding.generation() > generation);
    assert!(matches!(
        queue
            .transact(3, vec![send("fresh", 1)])
            .unwrap()
            .as_slice(),
        [CommandOutcome::Sent { .. }]
    ));
}

#[test]
fn finite_profile_and_orphan_isolated_rows_are_refused_before_planning() {
    let config = QueueConfig {
        capacity: domain::QueueCapacity::Finite {
            max_size_bytes: domain::QUEUE_CAPACITY_GRANULARITY_BYTES,
        },
        ..Default::default()
    };
    let mut legacy = Queue::new(storage::MemoryStore::default(), QueueConfig::default());
    legacy
        .machine
        .store()
        .apply(WriteBatch::default().put(
            domain::keys::queue_config(legacy.binding.namespace(), legacy.binding.target()),
            domain::codec::queue::encode(&config).unwrap(),
        ))
        .unwrap();
    let before = legacy.image();
    assert_eq!(
        legacy.transact(0, vec![send("finite", 1)]),
        Err(TransactionError::UnsupportedQueue)
    );
    assert_eq!(legacy.image(), before);

    let mut isolated = Queue::new(storage::MemoryStore::default(), QueueConfig::default());
    isolated.transact(2, vec![send("seed counter", 1)]).unwrap();
    let counters =
        domain::keys::queue_counters(isolated.binding.namespace(), isolated.binding.target());
    let store = isolated.machine.store();
    let value = store.get(&counters).unwrap().unwrap();
    store
        .apply(
            WriteBatch::default().put(domain::capacity_fence::data_key(&counters).unwrap(), value),
        )
        .unwrap();
    let before = isolated.image();
    assert_eq!(
        isolated.transact(0, vec![send("orphan", 1)]),
        Err(TransactionError::Owner(BrokerError::CapacityStateCorrupt))
    );
    assert_eq!(isolated.image(), before);
}

#[test]
fn an_empty_valid_v4_capacity_owner_refuses_before_reading_clock() {
    use domain::{
        capacity_fence, keys,
        retained_accounting::{CapacityOwner, RetainedUsage, keys::usage, usage_codec},
    };

    let mut queue = Queue::new(storage::MemoryStore::default(), QueueConfig::default());
    let owner = CapacityOwner::new(
        queue.binding.namespace().clone(),
        queue.binding.target().clone(),
        queue.binding.generation(),
    )
    .unwrap();
    let shadow = queue
        .machine
        .queue_config(owner.namespace(), owner.shadow())
        .unwrap()
        .unwrap();
    let finite = QueueConfig {
        capacity: domain::QueueCapacity::Finite {
            max_size_bytes: domain::QUEUE_CAPACITY_GRANULARITY_BYTES,
        },
        ..Default::default()
    };
    queue
        .machine
        .store()
        .apply(
            WriteBatch::default()
                .put(
                    keys::queue_config(owner.namespace(), owner.parent()),
                    capacity_fence::encode_profile(&owner, owner.parent(), &finite).unwrap(),
                )
                .put(
                    keys::queue_config(owner.namespace(), owner.shadow()),
                    capacity_fence::encode_profile(&owner, owner.shadow(), &shadow).unwrap(),
                )
                .put(
                    usage(&owner),
                    usage_codec::encode(
                        &owner,
                        RetainedUsage::new(owner.generation(), 0, 0, 0).unwrap(),
                    )
                    .unwrap(),
                )
                .put(keys::clock(), vec![255]),
        )
        .unwrap();
    assert!(matches!(
        queue.machine.last_applied_time(),
        Err(BrokerError::Codec(_))
    ));
    let before = queue.image();
    assert_eq!(
        queue.transact(2, vec![send("finite-v4", 1)]),
        Err(TransactionError::Owner(
            BrokerError::CapacityStateUnsupported
        ))
    );
    assert_eq!(queue.image(), before);
}

#[derive(Clone)]
struct CommitFault<S> {
    store: S,
    attempts: Arc<AtomicUsize>,
    fault: Arc<AtomicUsize>,
}

impl<S: StateStore> StateStore for CommitFault<S> {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.store.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.store.scan_from(prefix, start, limit)
    }

    fn snapshot(&self) -> Result<StoreSnapshot, StorageError> {
        self.store.snapshot()
    }

    fn apply(&self, batch: WriteBatch) -> Result<(), StorageError> {
        let fault = self.fault.swap(0, Ordering::SeqCst);
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if fault != 1 {
            self.store.apply(batch)?;
        }
        if fault != 0 {
            return Err(StorageError::Backend {
                operation: "test commit",
                detail: format!("injected failure {fault}"),
            });
        }
        Ok(())
    }
}

fn atomic_fault<P: StoreProvider>(provider: P, fault_at: usize) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let fault = Arc::new(AtomicUsize::new(0));
    let mut queue = Queue::new(
        CommitFault {
            store: provider.open().unwrap(),
            attempts: attempts.clone(),
            fault: fault.clone(),
        },
        QueueConfig::default(),
    );
    queue.transact(2, vec![send("initial", 1)]).unwrap();
    let token = queue.receive(3, 1);
    let before = queue.image();
    let prior_attempts = attempts.load(Ordering::SeqCst);
    fault.store(fault_at, Ordering::SeqCst);
    assert!(matches!(
        queue.transact(
            4,
            vec![
                send("two", 2),
                complete(&queue.binding, 1, token),
                send("three", 3)
            ]
        ),
        Err(TransactionError::Commit(_)),
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), prior_attempts + 1);
    let binding = queue.binding.clone();
    drop(queue);

    let reopened = Queue {
        machine: StateMachine::new(provider.open().unwrap()),
        binding,
    };
    if fault_at == 1 {
        assert_eq!(reopened.image(), before);
    } else {
        assert_eq!(reopened.ready(), [seq(2), seq(3)]);
        assert_eq!(reopened.machine.last_applied_time().unwrap(), time(4));
        let binding = &reopened.binding;
        assert!(
            reopened
                .machine
                .message(binding.namespace(), binding.target(), seq(1))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reopened
                .machine
                .message(binding.namespace(), binding.target(), seq(2))
                .unwrap()
                .unwrap()
                .body,
            b"xx"
        );
        assert_eq!(
            reopened
                .machine
                .message(binding.namespace(), binding.target(), seq(3))
                .unwrap()
                .unwrap()
                .body,
            b"xxx"
        );
    }
}

#[test]
fn one_attempt_and_reopen_observes_none_or_the_complete_batch_on_commit_error() {
    for fault in [1, 2] {
        atomic_fault(MemoryProvider::new(), fault);
        atomic_fault(DurableProvider::temporary().unwrap(), fault);
    }
}
