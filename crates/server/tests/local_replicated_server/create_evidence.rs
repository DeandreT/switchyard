//! Best-effort observations while the original voters still belong to the caller.

use std::{
    fs::File,
    io::{self, Write},
    os::unix::fs::FileExt,
    path::Path,
    time::Duration,
};

use tokio::time::Instant;
use tonic::{Code, Status};

use super::{Process, log_field};

pub(super) enum Create {
    FollowerOrders,
    FollowerTtl,
    FollowerSessions,
    Restart,
    WrongVoter,
    Renewal,
    Publication(u64),
}

impl Create {
    fn label(&self) -> (&'static str, u64) {
        match self {
            Self::FollowerOrders => ("follower/orders", 3),
            Self::FollowerTtl => ("follower/ttl-expiry", 3),
            Self::FollowerSessions => ("follower/sessions", 3),
            Self::Restart => ("restart/orders", 3),
            Self::WrongVoter => ("wrong-voter/orders", 2),
            Self::Renewal => ("renewal/sessions", 3),
            Self::Publication(voter) => ("publication/healthy-create", *voter),
        }
    }

    fn failure(&self, elapsed: Duration, failure: &Failure) -> String {
        let (operation, ingress) = self.label();
        let outcome = match failure {
            Failure::Cancelled => "cancelled".into(),
            Failure::Unknown => "Internal/Unknown".into(),
            Failure::Status(code) => format!("{code:?}"),
        };
        format!(
            "CreateEntity operation={operation} ingress={ingress} elapsed={elapsed:?} outcome={outcome}"
        )
    }
}

enum Failure {
    Cancelled,
    Unknown,
    Status(Code),
}

impl Failure {
    fn classify(status: &Status) -> Self {
        if status.code() == Code::Internal
            && status.message() == admin_api::rpc::MUTATION_OUTCOME_UNKNOWN
        {
            Self::Unknown
        } else {
            Self::Status(status.code())
        }
    }
}

const TAIL: usize = 16 * 1024;

fn observation(path: &Path) -> io::Result<String> {
    let file = File::open(path)?;
    let offset = file.metadata()?.len().saturating_sub(TAIL as u64);
    let mut bytes = [0; TAIL];
    let count = file.read_at(&mut bytes, offset)?;
    Ok(leadership(&bytes[..count], offset != 0))
}

fn leadership(bytes: &[u8], truncated: bool) -> String {
    // Ignore partial records at both edges of the snapshot. Never print log text.
    let mut lines = bytes.split(|&byte| byte == b'\n');
    if truncated {
        lines.next();
    }
    lines.next_back();
    for bytes in lines.rev() {
        let Ok(line) = str::from_utf8(bytes) else {
            continue;
        };
        if (line.contains("local replica changed leadership")
            || line.contains("local replica observed primary"))
            && let (Some(term), Some(leader @ 0..=3)) =
                (log_field(line, "term"), log_field(line, "leader"))
        {
            return format!("term={term} leader={leader}");
        }
    }
    "unobserved".into()
}

struct Attempt<'a> {
    operation: Create,
    voters: [&'a Process; 3],
    began: Instant,
    failure: Option<Failure>,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        // Dropping an in-flight call (including an enclosing timeout) says
        // nothing about whether the original committed.
        let Some(failure) = &self.failure else {
            return;
        };
        let mut report = self.operation.failure(self.began.elapsed(), failure);
        for (index, voter) in self.voters.iter().enumerate() {
            let state = observation(&voter.log).unwrap_or_else(|_| "unavailable".into());
            report.push_str(&format!(" voter{}=[{state}]", index + 1));
        }
        let _ = writeln!(io::stderr(), "{report}");
    }
}

pub(super) async fn observe_create<T>(
    operation: Create,
    voters: [&Process; 3],
    call: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let mut attempt = Attempt {
        operation,
        voters,
        began: Instant::now(),
        failure: Some(Failure::Cancelled),
    };
    let result = call.await;
    attempt.failure = result.as_ref().err().map(Failure::classify);
    result
}

#[tokio::test(start_paused = true)]
async fn failed_creates_use_fixed_labels_and_codes() {
    let began = Instant::now();
    tokio::time::advance(Duration::from_millis(2617)).await;
    let status = Status::internal("private payload /secret/path");
    for (operation, label, voter) in [
        (Create::FollowerOrders, "follower/orders", 3),
        (Create::FollowerTtl, "follower/ttl-expiry", 3),
        (Create::FollowerSessions, "follower/sessions", 3),
        (Create::Restart, "restart/orders", 3),
        (Create::WrongVoter, "wrong-voter/orders", 2),
        (Create::Renewal, "renewal/sessions", 3),
        (Create::Publication(1), "publication/healthy-create", 1),
    ] {
        assert_eq!(
            operation.failure(began.elapsed(), &Failure::classify(&status)),
            format!(
                "CreateEntity operation={label} ingress={voter} elapsed=2.617s outcome=Internal"
            )
        );
    }
    assert!(
        Create::Restart
            .failure(Duration::ZERO, &Failure::Cancelled)
            .ends_with("outcome=cancelled")
    );
    let unknown = Status::internal(admin_api::rpc::MUTATION_OUTCOME_UNKNOWN);
    assert!(
        Create::WrongVoter
            .failure(began.elapsed(), &Failure::classify(&unknown))
            .ends_with("outcome=Internal/Unknown")
    );
}

#[test]
fn voter_snapshot_excludes_raw_and_partial_records() -> io::Result<()> {
    let mut file = tempfile::NamedTempFile::new()?;
    writeln!(file, "local replica observed primary term=1 leader=2")?;
    file.write_all(&vec![b'x'; TAIL])?;
    writeln!(file, "local replica changed leadership term=2 leader=1")?;
    assert_eq!(observation(file.path())?, "unobserved");
    writeln!(file, "local replica observed primary term=2 leader=1")?;
    writeln!(
        file,
        "local replica changed leadership term=3 leader=0 token=secret"
    )?;
    writeln!(file, "local replica changed leadership term=4 leader=999")?;
    writeln!(
        file,
        "local replica changed leadership term=/private leader=1"
    )?;
    write!(file, "local replica changed leadership term=5 leader=2")?;
    assert_eq!(observation(file.path())?, "term=3 leader=0");
    Ok(())
}
