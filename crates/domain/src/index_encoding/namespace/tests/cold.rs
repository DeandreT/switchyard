use super::*;
use serde_json::json;
use std::{
    io::{Read, Seek},
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{process::Command, time::timeout};

#[cfg(feature = "namespace-bootstrap-fixture")]
mod bootstrap;

const CHILD_ROOT: &str = "SWITCHYARD_CATALOG_CHILD_ROOT";

fn event(kind: &str, stage: &str, child: u32, status: Option<i32>, timed_out: bool) {
    println!(
        "catalog-reopen {}",
        json!({
            "event": kind, "stage": stage, "pid": std::process::id(),
            "child_pid": child, "status": status, "timed_out": timed_out,
            "utc_unix_ns": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos().to_string()
        })
    );
}

async fn child(root: &Path, stage: &str) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut output = tempfile::tempfile().unwrap();
    let mut process = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::{stage}"),
            "--color",
            "never",
        ])
        .env(CHILD_ROOT, root)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(output.try_clone().unwrap())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = process.id().unwrap();
    event("spawned", stage, pid, None, false);
    let wait = timeout(Duration::from_secs(90), process.wait()).await;
    let timed_out = wait.is_err();
    let waited = matches!(&wait, Ok(Ok(_)));
    let status = match wait {
        Ok(Ok(status)) => status,
        _ => {
            let _ = process.start_kill();
            match timeout(Duration::from_secs(5), process.wait()).await {
                Ok(Ok(status)) => status,
                _ => {
                    event("reap_failed", stage, pid, None, timed_out);
                    panic!("catalog child could not be reaped");
                }
            }
        }
    };
    event("reaped", stage, pid, status.code(), timed_out);
    output.rewind().unwrap();
    let mut summary = String::new();
    output.take(8192).read_to_string(&mut summary).unwrap();
    // Never echo a child's panic or its assertion operands.
    let passed =
        waited && status.success() && summary.contains("test result: ok. 1 passed; 0 failed");
    event(
        if passed { "passed" } else { "failed" },
        stage,
        pid,
        status.code(),
        timed_out,
    );
    assert!(passed, "expected one passing catalog child test");
}

#[test]
#[ignore = "selected by the catalog cold-restart parent"]
fn writer() {
    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap());
    drop(create(&root.join("empty")));
    let mut catalog = create(&root.join("queues"));
    catalog.insert(path("orders"), drained()).unwrap();
    catalog.insert(path("returns"), fresh(9)).unwrap();
    catalog.insert(path("spare"), fresh(2)).unwrap();
    assert!(catalog.insert(path("returns"), fresh(10)).is_err());
    assert_eq!(catalog.queue(&path("returns")), Some(&fresh(9)));
    let late = root.join("late");
    seed_pair(&late, fresh(8));
    let shadow = path("last").dead_letter_queue().unwrap();
    edit_record(&late, keys::queue_config(&namespace(), &shadow), None);
}

#[test]
#[ignore = "selected by the catalog cold-restart parent"]
fn reader() {
    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap());
    for group in ["empty", "queues"] {
        let dir = root.join(group);
        let before = image(&dir);
        for (ns, id) in [
            (namespace(), [8; 32]),
            (NamespaceName::new("other").unwrap(), GROUP),
        ] {
            assert!(QueueCatalog::reopen(&dir, ns, id, &FixtureKeyOperations(&keys()), 1).is_err());
            assert_eq!(image(&dir), before);
        }
        let catalog = reopen(&dir).unwrap();
        if group == "empty" {
            assert!(before.1.is_empty());
            assert!(catalog.queue(&path("orders")).is_none());
        } else {
            let orders = catalog.queue(&path("orders")).unwrap();
            assert_eq!(orders.generation, 1);
            assert!(!orders.config.dead_lettering_on_message_expiration);
            assert!(orders.shadow_config().dead_lettering_on_message_expiration);
            assert_eq!(
                orders.counters,
                QueueCounters {
                    next_sequence: 2,
                    next_lock_token: 2
                }
            );
            assert_eq!(
                orders.shadow_counters,
                QueueCounters {
                    next_sequence: 1,
                    next_lock_token: 2
                }
            );
            assert_eq!(catalog.queue(&path("returns")), Some(&fresh(9)));
            assert_eq!(catalog.queue(&path("spare")), Some(&fresh(2)));
            assert_eq!(before.1.len(), 11);
        }
        drop(catalog);
        let after = image(&dir);
        assert_eq!(before.1, after.1);
        assert_ne!(before.0, after.0);
    }
    refused(&root.join("late"));
}

#[tokio::test]
async fn cold_restart_authenticates_empty_and_multi_queue_groups_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    child(dir.path(), "writer").await;
    let late = image(&dir.path().join("late"));
    child(dir.path(), "reader").await;
    assert_eq!(image(&dir.path().join("late")), late);
}
