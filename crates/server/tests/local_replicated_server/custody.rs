//! Keep fixture inspection and child-exit evidence separate from server state.

use std::{
    fs,
    io::{self, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, ExitStatus},
};

use super::{Process, Result};

pub(super) const REPLICA_JOINED: &str = "local replica and store joined";
pub(super) const SHUTDOWN_COMPLETE: &str = "shutdown complete";

impl Process {
    pub(super) async fn wait_for_follower_shutdown(
        &mut self,
        mut receipt: impl Write,
    ) -> Result<(ExitStatus, String)> {
        let (status, log) = self.wait().await?;
        let (termination, code) = if let Some(code) = status.code() {
            ("exit", code)
        } else if let Some(signal) = status.signal() {
            ("signal", signal)
        } else {
            ("unknown", 0)
        };
        // Preserve the observation before the socket check can return early.
        // Report marker presence, not a validated shutdown or test result.
        let _ = writeln!(
            receipt,
            "follower shutdown observation: case=follower_serves_real_consumers_and_joins_three_stores phase=before-eof voter=3 generation=initial reaped=true termination={termination}:{code} replica_join_marker={} shutdown_complete_marker={}",
            log.contains(REPLICA_JOINED),
            log.contains(SHUTDOWN_COMPLETE),
        );
        Ok((status, log))
    }
}

/// Copy a stopped fixture store without opening it natively. Fjall recovery
/// performs IO even when the caller only reads logical rows.
pub(super) fn inspection_copy(source: &Path) -> io::Result<tempfile::TempDir> {
    let copy = tempfile::Builder::new()
        .prefix("store-inspection-")
        .tempdir_in(source.parent().expect("fixture store has a parent"))?;
    copy_store_files(source, copy.path()).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("copy stopped store {}: {error}", source.display()),
        )
    })?;
    eprintln!(
        "fixture store inspection uses private copy: original={} copy={}",
        source.display(),
        copy.path().display(),
    );
    Ok(copy)
}

fn copy_store_files(source: &Path, target: &Path) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        if kind.is_dir() {
            fs::create_dir(&to)?;
            copy_store_files(&from, &to)?;
        } else if kind.is_file() {
            fs::copy(from, to)?;
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected fixture store entry {}", from.display()),
            ));
        }
    }
    Ok(())
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.graceful_only {
            return;
        }
        finish_child(&mut self.child, &self.log, &self.store, io::stderr());
    }
}

fn finish_child(child: &mut Child, log: &Path, store: &Path, mut receipt: impl Write) {
    let pid = child.id();
    let outcome = match child.try_wait() {
        Ok(Some(status)) => format!("cleanup=none status={status}"),
        before_cleanup => {
            // Preserve the existing last-resort kill and wait. Even if the
            // status is available afterward, it may have raced with the kill.
            let kill = child.kill();
            let status = child.wait().map_or_else(
                |error| format!("unknown ({error})"),
                |status| status.to_string(),
            );
            format!(
                "cleanup=kill-attempted status={status} before_cleanup={before_cleanup:?} kill_result={kill:?}"
            )
        }
    };
    // A failed diagnostic must not panic during cleanup of a failing test.
    let _ = writeln!(
        receipt,
        "fixture child exit: pid={pid} log={} store={} {outcome} reaped_utc={}",
        log.display(),
        store.display(),
        time::OffsetDateTime::now_utc(),
    );
}

#[cfg(test)]
mod tests {
    use std::{os::unix::fs::MetadataExt, process::Command};

    use storage::{ConsensusBackend, ConsensusFjallStore, WriteBatch};

    use super::*;

    #[tokio::test]
    async fn follower_shutdown_observation_survives_later_harness_error() -> Result {
        let mut receipt = Vec::new();
        let result: Result = async {
            let root = tempfile::tempdir()?;
            let log = root.path().join("ordinary-child.log");
            fs::write(
                &log,
                format!("INFO {REPLICA_JOINED}\nunreported-test-sentinel\n"),
            )?;
            let mut process = Process {
                child: Command::new("/bin/false").spawn()?,
                log,
                store: root.path().join("store-3"),
                amqp: "127.0.0.1:0".parse()?,
                admin: "127.0.0.1:0".parse()?,
                graceful_only: false,
            };
            let (status, _) = process.wait_for_follower_shutdown(&mut receipt).await?;
            assert_eq!(status.code(), Some(1));
            assert!(!receipt.is_empty());
            Err("later harness check failed".into())
        }
        .await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "later harness check failed"
        );
        assert_eq!(
            String::from_utf8(receipt)?,
            "follower shutdown observation: case=follower_serves_real_consumers_and_joins_three_stores phase=before-eof voter=3 generation=initial reaped=true termination=exit:1 replica_join_marker=true shutdown_complete_marker=false\n"
        );
        Ok(())
    }

    #[test]
    fn stopped_store_inspection_uses_independent_files() -> Result {
        let root = tempfile::tempdir()?;
        let original = root.path().join("store-1");
        let mut store = ConsensusFjallStore::open(&original)?;
        let mut batch = WriteBatch::default();
        batch.push_put(b"row".to_vec(), b"retained".to_vec());
        store.apply(batch)?;
        drop(store);

        let copy = inspection_copy(&original)?;
        for file in ["0.jnl", "lock", "keyspaces/0/current"] {
            let source = original.join(file);
            let inspected = copy.path().join(file);
            assert_ne!(
                fs::metadata(&source)?.ino(),
                fs::metadata(&inspected)?.ino()
            );
            assert_eq!(fs::read(&source)?, fs::read(&inspected)?);
        }
        assert!(
            super::super::retained_rows(copy.path())?
                .contains(&(b"row".to_vec(), b"retained".to_vec()))
        );
        drop(copy);
        assert!(original.join("0.jnl").is_file());
        Ok(())
    }

    #[tokio::test]
    async fn child_exit_receipt_reports_a_waited_ordinary_process() -> Result {
        let root = tempfile::tempdir()?;
        let mut process = Process {
            child: Command::new("/bin/false").spawn()?,
            log: root.path().join("ordinary-child.log"),
            store: root.path().join("store-1"),
            amqp: "127.0.0.1:0".parse()?,
            admin: "127.0.0.1:0".parse()?,
            graceful_only: false,
        };
        fs::write(&process.log, "original log\n")?;
        let (status, log) = process.wait().await?;
        assert_eq!(status.code(), Some(1));
        assert_eq!(log, "original log\n");

        let mut receipt = Vec::new();
        finish_child(
            &mut process.child,
            &process.log,
            &process.store,
            &mut receipt,
        );
        let receipt = String::from_utf8(receipt)?;
        let (outcome, utc) = receipt.split_once(" reaped_utc=").expect("UTC receipt");
        assert!(utc.ends_with(" +00:00:00\n"));
        assert_eq!(receipt.lines().count(), 1);
        assert_eq!(
            outcome,
            format!(
                "fixture child exit: pid={} log={} store={} cleanup=none status={status}",
                process.child.id(),
                process.log.display(),
                process.store.display(),
            )
        );
        assert_eq!(fs::read_to_string(&process.log)?, log);
        Ok(())
    }
}
