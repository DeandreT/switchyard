//! Real binary startup refusal, not an AMQP authentication or transport proof.

use std::{
    cell::Cell,
    error::Error,
    fs,
    io::{self, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use rcgen::{CertifiedKey, generate_simple_self_signed};
use tempfile::TempDir;
use time::OffsetDateTime;

#[allow(dead_code)]
mod admin_tls;
#[path = "startup_guards/production.rs"]
mod production;

#[path = "../src/test_deadline.rs"]
mod test_deadline;

use test_deadline::WAIT;

struct StartupChild {
    child: Option<Child>,
    invocation: String,
    reason: &'static str,
}

impl Drop for StartupChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pid = child.id();
            let kill = child.kill().map_err(|e| e.kind());
            let wait = child.wait().map_err(|e| e.kind());
            // A failed invocation stays failed. Never panic again during unwind.
            let _ = writeln!(
                io::stderr().lock(),
                "startup_guard cleanup id={} pid={pid} reason={} kill={kill:?} wait={wait:?} reaped={}",
                self.invocation,
                self.reason,
                wait.is_ok()
            );
        }
    }
}

fn bounded_output(command: &mut Command) -> io::Result<Output> {
    // Each synchronous test runs its cases in order on its own test thread.
    thread_local! { static SEQUENCE: Cell<u32> = const { Cell::new(0) }; }
    let sequence = SEQUENCE.replace(SEQUENCE.get() + 1);
    let invocation = format!(
        "{}:{sequence}",
        thread::current().name().unwrap_or("startup_guards")
    );
    let parent = std::process::id();
    let exe = env!("CARGO_BIN_EXE_switchyard");
    assert!(command.get_program() == exe);
    // All fixture arguments are flag/value pairs except a trailing reopen flag.
    let flags = command
        .get_args()
        .step_by(2)
        .map(|arg| {
            let flag = arg.to_str().unwrap();
            assert!(
                flag.starts_with("--") && flag.bytes().all(|b| b == b'-' || b.is_ascii_lowercase())
            );
            flag
        })
        .collect::<Vec<_>>()
        .join(",");
    let started_unix_ns = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let child = command.spawn().inspect_err(|e| {
        eprintln!(
            "startup_guard spawn_failed id={invocation} parent={parent} started_unix_ns={started_unix_ns} exe={exe:?} flags={flags:?} error={:?}",
            e.kind()
        );
    })?;
    let pid = child.id();
    let mut process = StartupChild {
        child: Some(child),
        invocation,
        reason: "unwind",
    };
    let deadline = Instant::now() + WAIT;
    eprintln!(
        "startup_guard start id={} parent={parent} pid={pid} started_unix_ns={started_unix_ns} exe={exe:?} flags={flags:?}",
        process.invocation
    );
    loop {
        let child = process.child.as_mut().expect("the startup child is owned");
        if let Some(status) = child
            .try_wait()
            .inspect_err(|_| process.reason = "wait_failed")?
        {
            // try_wait already reaped the child, even if collecting output fails.
            let output = process.child.take().unwrap().wait_with_output();
            eprintln!(
                "startup_guard exit id={} pid={pid} code={:?} status=\"{status}\" reaped=true output={:?}",
                process.invocation,
                status.code(),
                output.as_ref().map(|_| ()).map_err(io::Error::kind)
            );
            return output;
        }
        if Instant::now() >= deadline {
            process.reason = "timeout";
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "startup did not refuse before the deadline",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

struct StartupFixture {
    _directory: TempDir,
    certificate: PathBuf,
    private_key: PathBuf,
    shared_access_key: PathBuf,
    data_directory: PathBuf,
    occupied_listener: TcpListener,
}

impl StartupFixture {
    fn new() -> Result<Self, Box<dyn Error>> {
        let directory = TempDir::new()?;
        let certificate = directory.path().join("certificate.pem");
        let private_key = directory.path().join("private-key.pem");
        let shared_access_key = directory.path().join("shared-access-key.txt");
        let data_directory = directory.path().join("must-not-be-created");
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec![String::from("localhost")])?;
        fs::write(&certificate, cert.pem())?;
        fs::write(&private_key, key_pair.serialize_pem())?;
        fs::write(&shared_access_key, "startup-test-key\n")?;
        let occupied_listener = TcpListener::bind("127.0.0.1:0")?;
        Ok(Self {
            _directory: directory,
            certificate,
            private_key,
            shared_access_key,
            data_directory,
            occupied_listener,
        })
    }

    fn command(&self, storage: &str, voters: u16) -> io::Result<Command> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_switchyard"));
        command
            .args(["--mode", "production", "--storage", storage])
            .arg("--voters")
            .arg(voters.to_string())
            .arg("--data-dir")
            .arg(&self.data_directory)
            .arg("--tls-certificate")
            .arg(&self.certificate)
            .arg("--tls-private-key")
            .arg(&self.private_key)
            .arg("--shared-access-key-name")
            .arg("RootManageSharedAccessKey")
            .arg("--shared-access-key-file")
            .arg(&self.shared_access_key)
            .args(["--namespace", "startup-guard"])
            .arg("--listen")
            .arg(self.occupied_listener.local_addr()?.to_string())
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(command)
    }

    fn assert_refusal(&self, output: Output, expected: &str) -> Result<(), Box<dyn Error>> {
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8(output.stderr)?;
        let stdout = String::from_utf8(output.stdout)?;
        assert!(
            stderr.trim() == format!("switchyard: {expected}"),
            "unexpected startup refusal"
        );
        assert!(!stdout.contains("configuration is valid"));
        assert!(!stdout.contains("accepting AMQP connections"));
        assert!(
            !self.data_directory.exists(),
            "startup opened the data directory"
        );
        Ok(())
    }
}

#[test]
fn development_default_still_reaches_the_standalone_listener() -> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    let output = bounded_output(
        Command::new(env!("CARGO_BIN_EXE_switchyard"))
            .arg("--listen")
            .arg(fixture.occupied_listener.local_addr()?.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8(output.stderr)?.contains("could not listen on"));
    Ok(())
}

#[test]
fn production_durable_cli_refuses_before_storage_or_listening() -> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    for voters in [3, 5] {
        let mut command = fixture.command("fjall", voters)?;
        let output = bounded_output(&mut command)?;
        fixture.assert_refusal(
            output,
            "production mode requires quorum replication, which is not implemented",
        )?;
    }
    Ok(())
}

#[test]
fn production_memory_cli_keeps_its_existing_backend_refusal() -> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    for voters in [3, 5] {
        let mut command = fixture.command("memory", voters)?;
        let output = bounded_output(&mut command)?;
        fixture.assert_refusal(output, "production mode cannot run on in-memory storage")?;
    }
    Ok(())
}

/// Rewrites only the marker, as an older build's store would hold it.
fn stamp_store_format(directory: &std::path::Path, version: u32) -> Result<(), Box<dyn Error>> {
    let database = fjall::Database::builder(directory).open()?;
    let meta = database.keyspace("meta", fjall::KeyspaceCreateOptions::default)?;
    let mut batch = database
        .batch()
        .durability(Some(fjall::PersistMode::SyncAll));
    batch.insert(&meta, b"format_version", version.to_be_bytes());
    batch.commit()?;
    Ok(())
}

fn stored_format(directory: &std::path::Path) -> Result<Vec<u8>, Box<dyn Error>> {
    use fjall::Readable;
    let database = fjall::Database::builder(directory).open()?;
    let meta = database.keyspace("meta", fjall::KeyspaceCreateOptions::default)?;
    let marker = database.snapshot().get(&meta, b"format_version")?;
    Ok(marker.map(|marker| marker.to_vec()).unwrap_or_default())
}

#[test]
fn development_durable_cli_refuses_older_stores_before_listening() -> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    let directory = TempDir::new()?;
    drop(storage::FjallStore::open(directory.path())?);
    for (version, expected) in [
        (
            2_u32,
            format!(
                "store directory {0} holds format 2; stop every writer, then run `switchyardctl store upgrade --data-dir {0}`",
                directory.path().display()
            ),
        ),
        (
            1,
            String::from(
                "store directory holds format version 1, but this build reads and writes version 3",
            ),
        ),
    ] {
        stamp_store_format(directory.path(), version)?;
        // The occupied listener proves the storage refusal precedes listening.
        let output = bounded_output(
            Command::new(env!("CARGO_BIN_EXE_switchyard"))
                .args(["--mode", "development", "--storage", "fjall"])
                .arg("--data-dir")
                .arg(directory.path())
                .arg("--listen")
                .arg(fixture.occupied_listener.local_addr()?.to_string())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        )?;
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8(output.stderr)?;
        assert!(
            stderr.trim() == format!("switchyard: {expected}"),
            "unexpected store format refusal"
        );
        assert!(!String::from_utf8(output.stdout)?.contains("accepting AMQP connections"));
        assert_eq!(stored_format(directory.path())?, version.to_be_bytes());
    }
    Ok(())
}

fn free_loopback_ports() -> io::Result<[std::net::SocketAddr; 6]> {
    let sockets: [TcpListener; 6] = [
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
    ];
    Ok(sockets.map(|listener| listener.local_addr().expect("bound loopback port")))
}

fn write_valid_placement(
    path: &std::path::Path,
    local: u64,
    ports: &[std::net::SocketAddr; 6],
) -> io::Result<()> {
    let json = serde_json::json!({
        "cluster": "startup-guard-fixture",
        "group": "orders",
        "local": local,
        "voters": [
            {"id": 1, "raft": ports[0], "forward": ports[1]},
            {"id": 2, "raft": ports[2], "forward": ports[3]},
            {"id": 3, "raft": ports[4], "forward": ports[5]}
        ]
    });
    fs::write(path, serde_json::to_vec(&json)?)
}

fn assert_refused_before_listen(
    output: Output,
    expected_substring: &str,
) -> Result<(), Box<dyn Error>> {
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;
    assert!(
        stderr.contains(expected_substring),
        "missing expected startup refusal: {expected_substring:?}"
    );
    assert!(
        !stderr.contains("could not listen on"),
        "client socket bind ran ahead of configuration/storage refusal"
    );
    assert!(!stdout.contains("accepting AMQP connections"));
    Ok(())
}

#[test]
fn production_refuses_local_replication_flag_before_storage_or_listening()
-> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    let directory = TempDir::new()?;
    let placement = directory.path().join("placement.json");
    let ports = free_loopback_ports()?;
    write_valid_placement(&placement, 1, &ports)?;

    let mut command = fixture.command("fjall", 3)?;
    command.arg("--local-replication").arg(&placement);
    let output = bounded_output(&mut command)?;
    fixture.assert_refusal(
        output,
        "local replication configuration is invalid: requires development mode",
    )?;
    Ok(())
}

#[test]
fn local_replication_refuses_invalid_placement_quorum_tls_and_auth_before_listening()
-> Result<(), Box<dyn Error>> {
    let fixture = StartupFixture::new()?;
    let root = TempDir::new()?;
    let data_dir = root.path().join("never-created");
    let ports = free_loopback_ports()?;
    let valid_placement = root.path().join("valid.json");
    write_valid_placement(&valid_placement, 1, &ports)?;

    let bad_json = root.path().join("bad.json");
    fs::write(&bad_json, "{not-valid-json")?;
    let two_voters = root.path().join("two-voters.json");
    fs::write(
        &two_voters,
        serde_json::to_vec(&serde_json::json!({
            "cluster": "startup-guard-fixture",
            "group": "orders",
            "local": 1,
            "voters": [
                {"id": 1, "raft": ports[0], "forward": ports[1]},
                {"id": 2, "raft": ports[2], "forward": ports[3]}
            ]
        }))?,
    )?;
    let duplicate_voter = root.path().join("duplicate.json");
    fs::write(
        &duplicate_voter,
        serde_json::to_vec(&serde_json::json!({
            "cluster": "startup-guard-fixture",
            "group": "orders",
            "local": 1,
            "voters": [
                {"id": 1, "raft": ports[0], "forward": ports[1]},
                {"id": 1, "raft": ports[2], "forward": ports[3]},
                {"id": 3, "raft": ports[4], "forward": ports[5]}
            ]
        }))?,
    )?;
    let missing_local = root.path().join("missing-local.json");
    write_valid_placement(&missing_local, 9, &ports)?;

    let occupied = fixture.occupied_listener.local_addr()?.to_string();
    let run = |extra: &[&str]| -> Result<Output, Box<dyn Error>> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_switchyard"));
        command
            .args(["--mode", "development", "--namespace", "tenant"])
            .args(["--listen", &occupied])
            .args(extra)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(bounded_output(&mut command)?)
    };

    let valid_str = valid_placement.to_str().unwrap();
    let data_str = data_dir.to_str().unwrap();
    let missing_str = root.path().join("missing.json");
    let cert_str = fixture.certificate.to_str().unwrap();
    let key_str = fixture.shared_access_key.to_str().unwrap();

    // Missing/invalid placement, ineligible voter counts, duplicate/missing local voter.
    for (args, expected) in [
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                missing_str.to_str().unwrap(),
            ],
            "local replication configuration is invalid:",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                bad_json.to_str().unwrap(),
            ],
            "local replication configuration is invalid:",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                two_voters.to_str().unwrap(),
            ],
            "local replication configuration is invalid:",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "2",
                "--local-replication",
                valid_str,
            ],
            "requires --voters 3",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                duplicate_voter.to_str().unwrap(),
            ],
            "local replication configuration is invalid:",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                missing_local.to_str().unwrap(),
            ],
            "local voter is not in the placement",
        ),
        // Memory storage cannot bypass durable consensus.
        (
            vec![
                "--storage",
                "memory",
                "--voters",
                "3",
                "--local-replication",
                valid_str,
            ],
            "requires --storage fjall",
        ),
        // Incomplete TLS, incomplete SAS, SAS on plaintext, and incomplete admin TLS/auth.
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                valid_str,
                "--tls-certificate",
                cert_str,
            ],
            "TLS configuration requires both --tls-certificate and --tls-private-key",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                valid_str,
                "--shared-access-key-name",
                "RootManageSharedAccessKey",
            ],
            "shared-access authentication requires both --shared-access-key-name and --shared-access-key-file",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                valid_str,
                "--shared-access-key-name",
                "RootManageSharedAccessKey",
                "--shared-access-key-file",
                key_str,
            ],
            "shared-access authentication cannot be enabled on a plaintext listener",
        ),
        (
            vec![
                "--storage",
                "fjall",
                "--data-dir",
                data_str,
                "--voters",
                "3",
                "--local-replication",
                valid_str,
                "--admin-listen",
                "127.0.0.1:45999",
            ],
            "native administration configuration is invalid:",
        ),
    ] {
        let output = run(&args)?;
        assert_refused_before_listen(output, expected)?;
        assert!(
            !data_dir.exists(),
            "refused configuration touched --data-dir"
        );
    }
    Ok(())
}

#[test]
fn local_replication_refuses_unavailable_incompatible_and_unrecovered_storage_before_listening()
-> Result<(), Box<dyn Error>> {
    use cluster::consensus::{ConsensusIdentity, ConsensusStore, RetainedLogLimits, Voter};
    use domain::NamespaceName;
    use storage::{ConsensusBackend, ConsensusFjallStore, StateStore, WriteBatch};

    let fixture = StartupFixture::new()?;
    let root = TempDir::new()?;
    let ports = free_loopback_ports()?;
    let placement = root.path().join("placement.json");
    write_valid_placement(&placement, 1, &ports)?;
    let identity = ConsensusIdentity::new(
        "startup-guard-fixture".into(),
        "orders".into(),
        NamespaceName::new("tenant")?,
        [
            Voter {
                id: 1,
                endpoint: ports[0],
            },
            Voter {
                id: 2,
                endpoint: ports[2],
            },
            Voter {
                id: 3,
                endpoint: ports[4],
            },
        ],
    )?;
    let occupied = fixture.occupied_listener.local_addr()?.to_string();

    let run = |data_dir: &std::path::Path, reopen: bool| -> Result<Output, Box<dyn Error>> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_switchyard"));
        command
            .args([
                "--mode",
                "development",
                "--storage",
                "fjall",
                "--voters",
                "3",
                "--namespace",
                "tenant",
                "--listen",
                &occupied,
            ])
            .arg("--data-dir")
            .arg(data_dir)
            .arg("--local-replication")
            .arg(&placement)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if reopen {
            command.arg("--local-replication-reopen");
        }
        Ok(bounded_output(&mut command)?)
    };

    // 1. Unavailable storage: file target instead of directory, retained untouched.
    let file_target = root.path().join("not-a-directory");
    let original_bytes = b"not a consensus store";
    fs::write(&file_target, original_bytes)?;
    assert_refused_before_listen(run(&file_target, false)?, "local replication:")?;
    assert_eq!(fs::read(&file_target)?, original_bytes);

    // 2. Unavailable storage: reopen against a nonexistent directory creates nothing.
    let absent = root.path().join("absent-reopen");
    assert_refused_before_listen(run(&absent, true)?, "local replication:")?;
    assert!(
        !absent.exists(),
        "failed reopen must not create a directory"
    );

    // 3. Incompatible storage: ordinary standalone format-3 store is rejected both
    //    for fresh start and reopen, with zero writes and no standalone fallback.
    let standalone_dir = root.path().join("standalone-v3");
    let before_standalone = {
        let store = storage::FjallStore::open(&standalone_dir)?;
        store.apply(
            WriteBatch::default().put(b"standalone-sentinel".to_vec(), b"retained".to_vec()),
        )?;
        store.snapshot()?
    };
    assert_refused_before_listen(run(&standalone_dir, false)?, "local replication:")?;
    assert_refused_before_listen(run(&standalone_dir, true)?, "local replication:")?;
    assert_eq!(
        storage::FjallStore::open(&standalone_dir)?.snapshot()?,
        before_standalone
    );

    // 4. Incompatible storage: foreign-voter consensus store (voter 2 opened as voter 1)
    //    is rejected on reopen AND rejected as NotFresh without --local-replication-reopen.
    let voter2_dir = root.path().join("voter-2-store");
    let before_voter2 = {
        let store = ConsensusFjallStore::open(&voter2_dir)?;
        let consensus =
            ConsensusStore::bootstrap(store, identity.clone(), 2, RetainedLogLimits::default())?;
        drop(consensus);
        let reopened = ConsensusFjallStore::reopen(&voter2_dir)?;
        reopened.scan_from(b"", b"", 64)?
    };
    assert_refused_before_listen(
        run(&voter2_dir, true)?,
        "persisted consensus identity differs",
    )?;
    assert_refused_before_listen(
        run(&voter2_dir, false)?,
        "fresh mode requires physically empty backend",
    )?;
    assert_eq!(
        ConsensusFjallStore::reopen(&voter2_dir)?.scan_from(b"", b"", 64)?,
        before_voter2
    );

    // 5. Unrecovered / corrupt consensus metadata is rejected before client listening.
    let corrupt_dir = root.path().join("corrupt-consensus");
    {
        let mut store = ConsensusFjallStore::open(&corrupt_dir)?;
        store.apply(WriteBatch::default().put(
            b"\xF2switchyard/consensus\0\x00".to_vec(),
            b"truncated-corrupt-root".to_vec(),
        ))?;
    }
    assert_refused_before_listen(run(&corrupt_dir, true)?, "local replication:")?;
    Ok(())
}
