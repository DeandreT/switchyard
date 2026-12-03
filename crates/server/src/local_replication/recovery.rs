//! Test-only fault at the native backend boundary. A fault never edits a batch,
//! returns fabricated success, or accesses the store from the pipe task.

use std::{
    io,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

use cluster::consensus::driver::{primary::ForwardOwner, testing::NetworkControl};
use serde_json::{Value as Json, json};
use storage::{
    ConsensusBackend, ConsensusFjallStore, Key, Mutation, StorageError, Value, WriteBatch,
};

const ENTRY_PREFIX: &[u8] = b"\xf2switchyard/consensus\0\x02";
const MAX_HOLD: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug)]
enum Fault {
    Append(u64),
    Indexed,
}

#[derive(Default)]
enum Phase {
    #[default]
    Idle,
    Armed(Fault),
    Holding(u64),
    Released,
    Failed,
}

#[derive(Clone, Default)]
pub(super) struct DiskControl(Arc<(Mutex<Phase>, Condvar)>);

impl DiskControl {
    fn arm(&self, fault: Fault) -> io::Result<()> {
        let mut phase = self.0.0.lock().expect("fixture disk gate");
        if !matches!(*phase, Phase::Idle) {
            return Err(io::Error::other("disk fault already active"));
        }
        *phase = Phase::Armed(fault);
        Ok(())
    }

    fn release(&self) -> io::Result<()> {
        let mut phase = self.0.0.lock().expect("fixture disk gate");
        if !matches!(*phase, Phase::Holding(_)) {
            return Err(io::Error::other("no native disk hold to release"));
        }
        *phase = Phase::Released;
        self.0.1.notify_one();
        Ok(())
    }

    pub(super) fn cancel(&self) {
        *self.0.0.lock().expect("fixture disk gate") = Phase::Idle;
        self.0.1.notify_one();
    }

    fn held_index(&self) -> Option<u64> {
        let Phase::Holding(index) = *self.0.0.lock().expect("fixture disk gate") else {
            return None;
        };
        Some(index)
    }

    fn before_write(&self, batch: &WriteBatch) -> Result<(), StorageError> {
        let (state, changed) = &*self.0;
        let mut phase = state.lock().expect("fixture disk gate");
        let Phase::Armed(fault) = *phase else {
            return Ok(());
        };
        let matched = batch.mutations().iter().any(|mutation| {
            let Mutation::Put { key, .. } = mutation else {
                return false;
            };
            match fault {
                Fault::Append(index) => {
                    key.strip_prefix(ENTRY_PREFIX) == Some(&index.to_be_bytes())
                }
                Fault::Indexed => key.first() == Some(&0xf1),
            }
        });
        if !matched {
            return Ok(());
        }
        if matches!(fault, Fault::Indexed) {
            *phase = Phase::Failed;
            eprintln!("recovery disk fault: refusing original indexed batch before SyncAll");
            return Err(disk_error("injected pre-indexed SyncAll failure"));
        }
        let Fault::Append(index) = fault else {
            unreachable!("indexed failure has returned");
        };
        *phase = Phase::Holding(index);
        eprintln!("recovery disk hold: original append index={index} before SyncAll");
        let start = Instant::now();
        while matches!(*phase, Phase::Holding(_)) {
            let remaining = MAX_HOLD.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                break;
            }
            (phase, _) = changed
                .wait_timeout(phase, remaining)
                .expect("fixture disk gate");
        }
        if matches!(*phase, Phase::Released) {
            *phase = Phase::Idle;
            Ok(())
        } else {
            *phase = Phase::Failed;
            Err(disk_error("native append hold expired or control closed"))
        }
    }
}

fn disk_error(detail: &str) -> StorageError {
    StorageError::Backend {
        operation: "write native recovery fixture batch",
        detail: detail.into(),
    }
}

pub(super) struct Backend {
    store: ConsensusFjallStore,
    disk: Option<DiskControl>,
}

impl Backend {
    pub(super) fn new(store: ConsensusFjallStore, disk: Option<DiskControl>) -> Self {
        Self { store, disk }
    }
}

impl ConsensusBackend for Backend {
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

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        if let Some(disk) = &self.disk {
            disk.before_write(&batch)?;
        }
        self.store.apply(batch)
    }
}

#[derive(Default)]
pub(super) struct Recovery {
    pub(super) disk: DiskControl,
    forwarding: Option<ForwardControls>,
}

struct ForwardControls {
    lose_reply: Box<dyn Fn() + Send + Sync>,
    forwards: Box<dyn Fn() -> usize + Send + Sync>,
}

impl Recovery {
    pub(super) fn attach(&mut self, forwarding: &ForwardOwner) {
        self.forwarding = Some(ForwardControls {
            lose_reply: Box::new(forwarding.mutation_reply_loss()),
            forwards: Box::new(forwarding.mutation_forward_count()),
        });
    }

    pub(super) fn command(&self, frame: &[u8; 35], links: &NetworkControl) -> io::Result<()> {
        match frame[2] {
            b'A' if frame[3] <= 1 => links.pause_application(frame[3] == 1),
            b'D' => {
                let index = u64::from_be_bytes(frame[3..11].try_into().expect("fixed index"));
                if index == 0 {
                    return Err(io::Error::other("append hold requires a nonzero index"));
                }
                self.disk.arm(Fault::Append(index))?;
            }
            b'U' => self.disk.release()?,
            b'F' => self.disk.arm(Fault::Indexed)?,
            b'L' => {
                let forwarding = self
                    .forwarding
                    .as_ref()
                    .ok_or_else(|| io::Error::other("forwarding was not attached"))?;
                (forwarding.lose_reply)();
            }
            _ => return Err(io::Error::other("invalid recovery fixture control")),
        }
        Ok(())
    }

    pub(super) fn evidence(&self) -> Json {
        json!({
            "held_index": self.disk.held_index(),
            "forwards": self.forwarding.as_ref().map(|controls| (controls.forwards)()),
        })
    }
}
