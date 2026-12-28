use std::{
    io::{self, Write},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(super) const READER: &str = "SWITCHYARD_PRIVATE_NAMESPACE_READER";
const SELECTOR: &str = "encryption::namespace::tests::cold_reader";
const WAIT: Duration = Duration::from_secs(90);
const CLEANUP: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(50);

struct ReaderChild<'a> {
    child: Child,
    fixture: &'a mut tempfile::TempDir,
    reaped: bool,
    reason: &'static str,
}

impl ReaderChild<'_> {
    fn observe(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        if let Some(exit) = status {
            self.reaped = true;
            let _ = writeln!(
                io::stderr().lock(),
                "namespace_reader exit parent={} pid={} code={:?} status=\"{exit}\" reaped=true reason={} timed_out={}",
                std::process::id(),
                self.child.id(),
                exit.code(),
                self.reason,
                self.reason == "timeout"
            );
        }
        Ok(status)
    }
}

impl Drop for ReaderChild<'_> {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        // A failed wait must still terminate the child. Never turn a late
        // successful exit into a pass or block indefinitely during unwind.
        let deadline = Instant::now() + CLEANUP;
        let mut kill = self.child.kill().map_err(|err| err.kind());
        loop {
            let wait = self.observe();
            if self.reaped {
                return;
            }
            if Instant::now() >= deadline {
                // The child may still own the store when the parent unwinds.
                self.fixture.disable_cleanup(true);
                let _ = writeln!(
                    io::stderr().lock(),
                    "namespace_reader cleanup_failed parent={} pid={} reaped=false reason={} timed_out={} kill={kill:?} wait={:?}",
                    std::process::id(),
                    self.child.id(),
                    self.reason,
                    self.reason == "timeout",
                    wait.err().map(|err| err.kind())
                );
                return;
            }
            thread::sleep(POLL);
            if kill.is_err() {
                kill = self.child.kill().map_err(|err| err.kind());
            }
        }
    }
}

pub(super) fn run(fixture: &mut tempfile::TempDir) {
    let exe = std::env::current_exe().unwrap();
    let parent = std::process::id();
    let started_unix_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut reader = ReaderChild {
        child: Command::new(&exe)
            .args(["--ignored", "--exact", SELECTOR])
            .env(READER, fixture.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|err| panic!(
                "namespace_reader spawn_failed parent={parent} started_unix_ns={started_unix_ns} exe={exe:?} selector={SELECTOR} error={:?}",
                err.kind()
            )),
        fixture,
        reaped: false,
        reason: "unwind",
    };
    let deadline = Instant::now() + WAIT;
    writeln!(
        io::stderr().lock(),
        "namespace_reader start parent={parent} pid={} started_unix_ns={started_unix_ns} exe={exe:?} selector={SELECTOR}",
        reader.child.id()
    ).expect("record namespace reader start");
    loop {
        if Instant::now() >= deadline {
            reader.reason = "timeout";
            drop(reader);
            panic!("namespace reader timed out");
        }
        reader.reason = "exit";
        match reader.observe() {
            Ok(Some(status)) => {
                assert!(status.success(), "namespace reader failed");
                return;
            }
            Ok(None) => {
                reader.reason = "unwind";
                thread::sleep(POLL);
            }
            Err(err) => {
                reader.reason = "wait_failed";
                drop(reader);
                panic!("namespace reader wait failed: {:?}", err.kind());
            }
        }
    }
}
