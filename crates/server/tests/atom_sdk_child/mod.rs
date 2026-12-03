use std::{path::Path, process::Stdio, time::Duration};

use serde_json::json;
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::process::Command;

pub const SELECTORS: [&str; 2] = ["declared-current", "previous"];

pub fn entries(variable: &str) -> [Vec<String>; 2] {
    let entries: [Vec<String>; 2] =
        serde_json::from_str(&std::env::var(variable).unwrap()).unwrap();
    for (entry, selector) in entries.iter().zip(SELECTORS) {
        assert_eq!(entry.len(), 6);
        assert!(Path::new(&entry[0]).is_absolute() && entry[1] == selector);
    }
    entries
}

pub async fn run(
    entry: &[String],
    mode: &str,
    port: u16,
    cert: &rcgen::Certificate,
    token: String,
) {
    let random = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new()).unwrap();
    let nonce: String = random.expose().iter().map(|b| format!("{b:02x}")).collect();
    let selector = &entry[1];
    let pin = format!("{:x}", Sha256::digest(cert.der()));
    println!(
        "SWITCHYARD_ATOM_LAUNCH {}",
        json!({
            "schema": 1, "nonce": nonce, "selector": selector, "mode": mode,
            "entry": entry[0], "entry_sha256": entry[4], "approval_sha256": entry[5],
        })
    );
    let started_utc = OffsetDateTime::now_utc().format(&Rfc3339).unwrap();
    let mut child = Command::new("dotnet")
        .args(entry)
        .arg(mode)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .env("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false")
        .env("SWITCHYARD_SDK_NONCE", &nonce)
        .env(
            "SWITCHYARD_ATOM_QUEUE_ENDPOINT",
            format!("https://127.0.0.1:{port}"),
        )
        .env("SWITCHYARD_ATOM_QUEUE_LEAF_SHA256", pin)
        .env("SWITCHYARD_ATOM_QUEUE_TOKEN", token)
        .env_remove("SWITCHYARD_SDK_DIAGNOSTICS")
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    let (status, timed_out) =
        match tokio::time::timeout(Duration::from_secs(45), child.wait()).await {
            Ok(status) => (status.unwrap(), false),
            Err(_) => {
                child.start_kill().unwrap();
                (child.wait().await.unwrap(), true)
            }
        };
    #[cfg(unix)]
    let signal = std::os::unix::process::ExitStatusExt::signal(&status);
    #[cfg(not(unix))]
    let signal: Option<i32> = None;
    println!(
        "SWITCHYARD_ATOM_EXIT {}",
        json!({
            "schema": 1, "nonce": nonce, "selector": selector, "mode": mode,
            "pid": pid, "started_utc": started_utc,
            "finished_utc": OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
            "code": status.code(), "signal": signal, "timed_out": timed_out,
        })
    );
    assert!(!timed_out, "pinned SDK timed out: {selector} ({mode})");
    assert!(status.success(), "pinned SDK failed: {selector} ({mode})");
}
