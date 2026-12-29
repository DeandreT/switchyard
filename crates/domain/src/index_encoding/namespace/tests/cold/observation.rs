//! Optional live checks for the real ignored tests. The observer supplies a fresh
//! run ID and anonymous stdin/stdout pipes to one exact, uncaptured parent test.
use std::io::{self, Read, Write};
use tokio::process::Child;

const OBSERVE: &str = "SWITCHYARD_CATALOG_OBSERVE";

pub(super) fn session() -> Option<String> {
    std::env::var_os(OBSERVE).map(|value| {
        let id = value.to_str().filter(|s| {
            s.len() == 16
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        });
        id.expect("invalid cold observation ID").to_owned()
    })
}

fn frames(id: &str, stage: &str, pid: u32) -> (String, String) {
    let identity = format!("{id} {stage} {pid}\n");
    (
        format!("catalog-ready {identity}"),
        format!("catalog-allow {identity}"),
    )
}

fn permitted(input: impl Read, expected: &str) -> bool {
    let mut reply = Vec::new();
    input
        .take(expected.len() as u64 + 1)
        .read_to_end(&mut reply)
        .is_ok()
        && reply == expected.as_bytes()
}

// Only the disposable child blocks on stdio. Its parent owns the opposite ends
// and enforces the original deadline across entry, permission and exit.
pub(super) fn enter(stage: &str) {
    if let Some(id) = session() {
        let (ready, allow) = frames(&id, stage, std::process::id());
        io::stderr()
            .write_all(ready.as_bytes())
            .expect("cold entry unavailable");
        assert!(permitted(io::stdin().lock(), &allow), "cold entry denied");
    }
}

// Consume exactly one frame without reading ahead into the next stage. Reject
// the first wrong byte even if the sender leaves a short, malformed line open.
#[cfg(unix)]
async fn receive(
    input: &mut (impl tokio::io::AsyncRead + Unpin),
    expected: &str,
) -> io::Result<()> {
    use tokio::io::AsyncReadExt;

    for byte in expected.bytes() {
        if input.read_u8().await? != byte {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(super) async fn authorize(
    child: &mut Child,
    id: &str,
    stage: &str,
    pid: u32,
    kind: &mut &'static str,
) -> io::Result<()> {
    use std::os::fd::AsFd;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::unix::pipe,
    };

    // Use reactor-backed pipes: a blocking stdin task could outlive cancellation.
    let mut replies = pipe::Receiver::from_owned_fd(io::stdin().as_fd().try_clone_to_owned()?)?;
    let mut reports = pipe::Sender::from_owned_fd(io::stdout().as_fd().try_clone_to_owned()?)?;
    let spawned = super::report("spawned", stage, pid, None, false);
    reports.write_all(format!("{spawned}\n").as_bytes()).await?;

    let (ready, allow) = frames(id, stage, pid);
    let mut entry = child.stderr.take().ok_or(io::ErrorKind::BrokenPipe)?;
    receive(&mut entry, &ready).await?;
    // Regenerate the indication locally. Never relay child output.
    reports.write_all(ready.as_bytes()).await?;
    *kind = "reply";
    receive(&mut replies, &allow).await?;
    // The reader is last. Require observer EOF before granting its permission.
    if stage.ends_with("reader") && replies.read(&mut [0]).await? != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    *kind = "delivery";
    let mut gate = child.stdin.take().ok_or(io::ErrorKind::BrokenPipe)?;
    gate.write_all(allow.as_bytes()).await
}

#[cfg(unix)]
#[tokio::test]
async fn entry_and_permission_are_directional_and_stage_bound() {
    let (ready, allow) = frames("0123456789abcdef", "writer", 42);
    let (_, reader) = frames("0123456789abcdef", "reader", 43);
    assert!(receive(&mut ready.as_bytes(), &ready).await.is_ok());
    assert!(receive(&mut allow.as_bytes(), &ready).await.is_err());
    assert!(receive(&mut ready.as_bytes(), &allow).await.is_err());
    assert!(
        receive(&mut ready.trim_end().as_bytes(), &ready)
            .await
            .is_err()
    );
    let duplicate = allow.repeat(2);
    let mut input = duplicate.as_bytes();
    receive(&mut input, &allow).await.unwrap();
    assert!(receive(&mut input, &reader).await.is_err());
}

#[cfg(not(unix))]
pub(super) async fn authorize(
    _: &mut Child,
    _: &str,
    _: &str,
    _: u32,
    _: &mut &'static str,
) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[test]
fn permission_requires_one_exact_reply_for_this_entry() {
    let (ready, allow) = frames("0123456789abcdef", "bootstrap::reader", 42);
    assert!(permitted(allow.as_bytes(), &allow));
    for invalid in [
        String::new(),
        ready,
        allow.trim_end().to_owned(),
        allow.repeat(2),
        allow.replace("reader", "writer"),
        allow.replace("bootstrap::", ""),
        allow.replace("42", "43"),
        allow.replace("abcdef", "abcdef0"),
    ] {
        assert!(!permitted(invalid.as_bytes(), &allow));
    }
}
