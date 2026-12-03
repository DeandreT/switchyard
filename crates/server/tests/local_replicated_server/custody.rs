//! Keep fixture inspection and child-exit evidence separate from server state.

use std::{
    fs,
    io::{self, Write},
    path::Path,
    process::Child,
};

use super::Process;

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
        "fixture child exit: pid={pid} log={} store={} {outcome}",
        log.display(),
        store.display(),
    );
}

#[cfg(test)]
mod tests {
    use std::{os::unix::fs::MetadataExt, process::Command};

    use storage::{ConsensusBackend, ConsensusFjallStore, WriteBatch};

    use super::{super::Result, *};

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
        assert_eq!(
            receipt,
            format!(
                "fixture child exit: pid={} log={} store={} cleanup=none status={status}\n",
                process.child.id(),
                process.log.display(),
                process.store.display(),
            )
        );
        assert_eq!(fs::read_to_string(&process.log)?, log);
        Ok(())
    }
}
