//! One post-SyncAll failure at the ordinary consensus backend boundary.

use std::{
    fs::File,
    io::{self, Read, Write},
    thread,
    time::{Duration, Instant},
};

use cluster::consensus::{ConsensusIdentity, driver::testing::native_create_append};
use storage::{ConsensusBackend, ConsensusFjallStore, Key, StorageError, Value, WriteBatch};

use super::partition::fixture_input;

pub(super) fn control(
    identity: &ConsensusIdentity,
    reopen: bool,
    partition: bool,
) -> io::Result<Option<File>> {
    if std::env::var_os("SWITCHYARD_TEST_NATIVE_PERSISTENCE_PIPE").as_deref() != Some("1".as_ref())
    {
        return Ok(None);
    }
    if reopen || partition {
        return Err(io::Error::other(
            "native persistence fixture requires fresh stores and exclusive pipe custody",
        ));
    }
    let fd = fixture_input(identity)?.into_nonblocking_fd()?;
    Ok(Some(File::from(fd)))
}

pub(super) struct Backend {
    inner: ConsensusFjallStore,
    control: Option<File>,
}

impl Backend {
    pub(super) fn new(inner: ConsensusFjallStore, control: Option<File>) -> Self {
        Self { inner, control }
    }
}

fn wait_for_failure(pipe: &mut File) -> &'static str {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut byte = [0];
    while Instant::now() < deadline {
        match pipe.read(&mut byte) {
            Ok(1) if byte == [b'f'] => return "injected after SyncAll",
            Ok(_) => return "fixture pipe closed or invalid",
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return "fixture pipe read failed",
        }
    }
    "fixture hold exceeded its deadline"
}

impl ConsensusBackend for Backend {
    fn get(&self, key: &[u8]) -> Result<Option<Value>, StorageError> {
        self.inner.get(key)
    }

    fn scan_from(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, StorageError> {
        self.inner.scan_from(prefix, start, limit)
    }

    fn apply(&mut self, batch: WriteBatch) -> Result<(), StorageError> {
        let original = if self.control.is_some() {
            native_create_append(&batch).map_err(|error| StorageError::Backend {
                operation: "match native persistence fixture append",
                detail: error.to_string(),
            })?
        } else {
            None
        };
        self.inner.apply(batch)?;
        if let Some(original) = original
            && let Some(mut pipe) = self.control.take()
        {
            let marker = writeln!(
                io::stderr().lock(),
                "native persistence held after SyncAll term={} index={} sha256={}",
                original.term,
                original.index,
                original.digest
            );
            let detail = match marker {
                Ok(()) => wait_for_failure(&mut pipe),
                Err(_) => "fixture could not report the held append",
            };
            return Err(StorageError::Backend {
                operation: "acknowledge native fixture persistence",
                detail: detail.into(),
            });
        }
        Ok(())
    }
}
