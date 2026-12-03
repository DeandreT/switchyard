//! Executes the real pinned Sift management library against the Atom owner.
use std::{env, path::Path, process::Stdio, sync::Arc, time::Duration};

use admin_api::atom::{
    https::HttpsListener,
    rules::{RuleReads, RuleWrites},
    subscription::SubscriptionDefinitions,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{
    CommandKind, CommandOutcome, EntityPath, NamespaceName, RuleFilter, RuleName, SqlRuleAction,
    SqlRuleFilter, StateMachine, SubscriptionConfig, SubscriptionName, TopicConfig,
};
use server::{Broker, BrokerHandle, LocalProposer, ManualClock, classify_admin_error};
use sha2::{Digest, Sha256};
use storage::StateStore;
use testkit::{DurableProvider, StoreProvider};
use tokio::{io::AsyncReadExt, net::TcpListener, process::Command, time::timeout};

#[allow(dead_code)]
mod admin_tls;
#[allow(dead_code)]
mod atom_http;

const SIFT_SOURCE: &str = "5ee62ada4ac8901d5756c73c551dd42243a07c32";
const SELECTOR: &str = "client::switchyard_management_gate::actual_management_client";
const CREATE_SELECTOR: &str = "client::switchyard_management_gate::actual_rule_create_media_type";
const LIST_SELECTOR: &str = "client::switchyard_management_gate::actual_rule_list";
const CHILD_LIMIT: Duration = Duration::from_secs(40);
const GET: &str = "?api-version=2021-05";
const LIST: &str = "?api-version=2021-05&%24skip=0&%24top=100";

struct ChildReceipt {
    exit: Option<i32>,
    stdout: Vec<u8>,
    failure: Option<String>,
}

async fn run_sift(command: &mut Command) -> ChildReceipt {
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return ChildReceipt {
                exit: None,
                stdout: Vec::new(),
                failure: Some(format!("spawn failed: {error}")),
            };
        }
    };
    let mut output = Vec::new();
    let mut stdout = child.stdout.take().expect("piped Sift stdout");
    let result = timeout(CHILD_LIMIT, async {
        let (status, _) = tokio::try_join!(child.wait(), stdout.read_to_end(&mut output))?;
        Ok::<_, std::io::Error>(status.code())
    })
    .await;
    let (exit, failure) = match result {
        Ok(Ok(exit)) => (exit, None),
        result => {
            let reason = match result {
                Ok(Err(error)) => format!("wait or stdout failed: {error}"),
                Err(_) => "40-second child deadline expired".into(),
                Ok(Ok(_)) => unreachable!(),
            };
            let kill = child.start_kill();
            let reaped = timeout(Duration::from_secs(5), child.wait()).await;
            (
                None,
                Some(format!("{reason}; kill: {kill:?}; reap: {reaped:?}")),
            )
        }
    };
    ChildReceipt {
        exit,
        stdout: output,
        failure,
    }
}

fn digest(path: &Path) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()))
}

async fn seed(handle: &BrokerHandle, namespace: &NamespaceName) -> [EntityPath; 2] {
    let topic = EntityPath::new("sift-topic").unwrap();
    assert_eq!(
        handle
            .submit(
                namespace.clone(),
                topic.clone(),
                CommandKind::CreateTopic {
                    config: TopicConfig::default(),
                }
            )
            .await
            .unwrap(),
        CommandOutcome::TopicCreated,
    );
    let names = ["workers", "workers-extra"].map(|name| SubscriptionName::new(name).unwrap());
    let paths = names
        .each_ref()
        .map(|name| topic.subscription(name).unwrap());
    for (name, path) in names.into_iter().zip(&paths) {
        assert_eq!(
            handle
                .submit(
                    namespace.clone(),
                    topic.clone(),
                    CommandKind::CreateSubscription {
                        name,
                        config: SubscriptionConfig::default(),
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::SubscriptionCreated {
                entity: path.clone()
            },
        );
        assert_eq!(
            handle
                .submit(
                    namespace.clone(),
                    path.clone(),
                    CommandKind::CreateRule {
                        name: RuleName::new("selected").unwrap(),
                        filter: RuleFilter::False,
                    }
                )
                .await
                .unwrap(),
            CommandOutcome::RuleCreated,
        );
    }
    paths
}

async fn seed_paged_rules(handle: &BrokerHandle, namespace: &NamespaceName, member: &EntityPath) {
    for index in (0..98).rev() {
        let command = CommandKind::CreateRule {
            name: RuleName::new(format!("r{index:03}")).unwrap(),
            filter: RuleFilter::False,
        };
        assert_eq!(
            handle
                .submit(namespace.clone(), member.clone(), command)
                .await
                .unwrap(),
            CommandOutcome::RuleCreated,
        );
    }
    let command = CommandKind::CreateRuleWithAction {
        name: RuleName::new("z-paged").unwrap(),
        filter: RuleFilter::Sql(SqlRuleFilter::new("score < 7")),
        action: SqlRuleAction::new("SET user.tag = 'a&b'"),
    };
    assert_eq!(
        handle
            .submit(namespace.clone(), member.clone(), command)
            .await
            .unwrap(),
        CommandOutcome::RuleCreated,
    );
}

#[derive(Clone, Copy)]
enum Scenario {
    Management,
    RuleCreate,
    RuleList,
}

#[tokio::test]
#[ignore = "requires the exact externally built pinned Sift management test executable"]
async fn pinned_sift_management_uses_real_https_routes() {
    exercise_sift(Scenario::Management).await;
}

#[tokio::test]
#[ignore = "requires the exact externally built pinned Sift management test executable"]
async fn pinned_sift_rule_create_checks_media_then_refuses_unsupported_xml() {
    exercise_sift(Scenario::RuleCreate).await;
}

#[tokio::test]
#[ignore = "requires the exact externally built pinned Sift management test executable"]
async fn pinned_sift_rule_list_uses_existing_paged_profile() {
    exercise_sift(Scenario::RuleList).await;
}

async fn exercise_sift(scenario: Scenario) {
    let selector = match scenario {
        Scenario::Management => SELECTOR,
        Scenario::RuleCreate => CREATE_SELECTOR,
        Scenario::RuleList => LIST_SELECTOR,
    };
    let binary = std::path::PathBuf::from(env::var_os("SWITCHYARD_SIFT_BINARY").unwrap());
    assert!(binary.is_absolute());
    assert_eq!(binary.canonicalize().unwrap(), binary);
    let sha256 = env::var("SWITCHYARD_SIFT_BINARY_SHA256").unwrap();
    assert_eq!(digest(&binary), sha256);
    let nonce: String = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new())
        .unwrap()
        .expose()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();

    let identity = atom_http::Identity::new().unwrap();
    let namespace = NamespaceName::new("tenant").unwrap();
    let mut policy = admin_tls::policy();
    policy["bindings"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "subject": "member",
            "scope": format!("{}/sift-topic/subscriptions/workers", admin_tls::ROOT),
            "permissions": ["manage"],
        }));
    let config = admin_api::atom::https::Configuration::new(
        identity.chain.as_bytes(),
        identity.key.as_bytes(),
        JwtPolicy::from_json(&policy.to_string()).unwrap(),
        namespace.clone(),
        ResourceScope::parse(admin_tls::ROOT).unwrap(),
    )
    .unwrap();
    let store = DurableProvider::temporary().unwrap().preserving_failures();
    let db = store.open().unwrap();
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(db.clone()),
        ManualClock::at(1),
    ));
    let handle = broker.handle();
    let [member, sibling] = seed(&handle, &namespace).await;
    if matches!(scenario, Scenario::RuleList) {
        seed_paged_rules(&handle, &namespace, &member).await;
    }
    let before = db.snapshot().unwrap();
    let mut expected = before.entries().to_vec();
    let selected = keys(&namespace, &member, "selected");
    assert_eq!(
        expected.iter().filter(|(key, _)| key == &selected).count(),
        1
    );
    expected.retain(|(key, _)| key != &selected);

    let definitions =
        SubscriptionDefinitions::new(namespace.clone(), handle.clone(), classify_admin_error);
    let reads = RuleReads::new(namespace.clone(), definitions, handle.clone());
    let handler = RuleWrites::new(namespace.clone(), reads, handle);
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let endpoint = format!("https://localhost:{}/", address.port());
    println!(
        "SWITCHYARD_SIFT_FIXTURE {}",
        serde_json::json!({
            "nonce": nonce, "address": address, "endpoint": endpoint, "auth": "fixture bearer JWT",
            "ca_sha256": format!("{:x}", Sha256::digest(identity.ca.as_ref())),
            "chain_pem_sha256": format!("{:x}", Sha256::digest(identity.chain.as_bytes())),
        })
    );
    let mut listener = HttpsListener::with_handler(socket, config, Arc::new(handler));
    let retire = listener.retirement_handle();
    let run = async {
        // A separate control using the existing CA-bound TLS client distinguishes
        // listener/auth failures from a client-specific connection failure.
        let operator = admin_tls::sign(admin_tls::claims("operator"));
        let control = timeout(
            Duration::from_secs(4),
            atom_http::exchange(
                address,
                &identity,
                &operator,
                "/$namespaceinfo?api-version=2021-05",
            ),
        )
        .await;
        let control_status = match control {
            Ok(Ok(reply)) => reply
                .split_ascii_whitespace()
                .nth(1)
                .and_then(|n| n.parse::<u16>().ok()),
            Ok(Err(error)) => {
                eprintln!("Sift fixture TLS control failed: {error}");
                None
            }
            Err(_) => {
                eprintln!("Sift fixture TLS control timed out");
                None
            }
        };
        println!(
            "SWITCHYARD_SIFT_TLS_CONTROL {}",
            serde_json::json!({
                "nonce": nonce, "peer": address, "method": "GET",
                "target": "/$namespaceinfo?api-version=2021-05", "status": control_status,
            })
        );
        let output = run_sift(
            Command::new(&binary)
                .args([selector, "--ignored", "--exact", "--nocapture"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .env_clear()
                .env("SWITCHYARD_SIFT_ENDPOINT", endpoint)
                .env("SWITCHYARD_SIFT_CA_PEM", &identity.ca_pem)
                .env("SWITCHYARD_SIFT_OPERATOR", &operator)
                .env(
                    "SWITCHYARD_SIFT_MEMBER",
                    admin_tls::sign(admin_tls::claims("member")),
                )
                .env("SWITCHYARD_SIFT_NONCE", &nonce),
        )
        .await;
        retire.request();
        (control_status, output)
    };
    let (_, (control_status, output)) = tokio::join!(listener.serve(), run);
    timeout(CHILD_LIMIT, listener.finish()).await.unwrap();
    let listener_failure = listener.take_failure();
    let stdout = String::from_utf8_lossy(&output.stdout);
    print!("{stdout}");
    assert_eq!(digest(&binary), sha256);
    drop(broker);
    drop(db);
    let reopened = store.open().unwrap();
    let actual = reopened.snapshot().unwrap();
    let sibling_present = reopened
        .get(&keys(&namespace, &sibling, "selected"))
        .unwrap()
        .is_some();
    let catalog_effect = if actual == before {
        "unchanged"
    } else if actual.entries() == expected {
        "exact rule removed"
    } else {
        "unexpected changes"
    };
    println!(
        "SWITCHYARD_SIFT_REOPEN {}",
        serde_json::json!({
            "nonce": nonce, "catalog_effect": catalog_effect, "sibling_present": sibling_present,
            "child_exit": output.exit, "child_failure": output.failure,
        })
    );
    assert!(listener_failure.is_none(), "{listener_failure:?}");
    assert_eq!(control_status, Some(501));
    assert!(output.failure.is_none(), "{:?}", output.failure);
    assert_eq!(output.exit, Some(0));
    assert!(stdout.contains("test result: ok. 1 passed; 0 failed;"));
    let mut observations = stdout.lines().filter_map(|line| {
        line.split_once("SWITCHYARD_SIFT_OBSERVATION ")
            .map(|(_, json)| json)
    });
    let observation: serde_json::Value =
        serde_json::from_str(observations.next().unwrap()).unwrap();
    assert!(observations.next().is_none());
    assert_eq!(observation["schema"], 1);
    assert_eq!(observation["source"], SIFT_SOURCE);
    assert_eq!(observation["nonce"], nonce);
    assert_eq!(observation["version"], "0.1.1");
    assert_eq!(observation["stock_loopback"], "constructor-refused");
    let mut expected_requests = match scenario {
        Scenario::RuleCreate => Vec::new(),
        Scenario::RuleList => serde_json::json!([
            [
                "GET",
                format!("/sift-topic/subscriptions/workers-extra/rules{LIST}"),
                403
            ],
            [
                "GET",
                format!("/sift-topic/subscriptions/workers/rules{LIST}"),
                200
            ],
            [
                "GET",
                format!("/sift-topic/subscriptions/workers/rules{GET}&%24skip=100&%24top=100"),
                200
            ],
        ])
        .as_array()
        .unwrap()
        .clone(),
        Scenario::Management => serde_json::json!([
            [
                "DELETE",
                format!("/sift-topic/subscriptions/workers-extra/rules/selected{GET}"),
                403
            ],
            [
                "DELETE",
                format!("/sift-topic/subscriptions/workers/rules/selected{GET}"),
                200
            ],
            [
                "DELETE",
                format!("/sift-topic/subscriptions/workers/rules/selected{GET}"),
                404
            ],
            ["GET", format!("/$namespaceinfo{GET}"), 501],
            ["GET", format!("/sift-queue{GET}"), 400],
            ["GET", format!("/$Resources/queues{LIST}"), 400],
            ["GET", format!("/$Resources/topics{LIST}"), 400],
            [
                "GET",
                format!("/sift-topic/subscriptions/workers{GET}"),
                400
            ],
            [
                "GET",
                format!("/sift-topic/subscriptions/workers/rules{LIST}"),
                200
            ],
        ])
        .as_array()
        .unwrap()
        .clone(),
    };
    if !matches!(scenario, Scenario::RuleList) {
        assert_eq!(
            observation["pinned_create_content_type"],
            "application/atom+xml;type=entry;charset=utf-8"
        );
        assert_eq!(observation["pinned_create_xml_declaration"], true);
        assert_eq!(observation["pinned_create_empty_rule_action"], true);
        assert_eq!(observation["create_reached_rule_decoder"], true);
        expected_requests.push(serde_json::json!([
            "PUT",
            format!("/sift-topic/subscriptions/workers/rules/new-rule{GET}"),
            400
        ]));
    }
    assert_eq!(
        observation["requests"],
        serde_json::Value::Array(expected_requests)
    );
    let durable_effect = if matches!(scenario, Scenario::Management) {
        "exact rule removed"
    } else {
        "unchanged"
    };
    assert_eq!(catalog_effect, durable_effect);
    assert!(sibling_present);
    println!(
        "SWITCHYARD_SIFT_CUSTODY {}",
        serde_json::json!({
            "schema": 1, "nonce": nonce, "source": SIFT_SOURCE, "binary": binary,
            "sha256": sha256, "exit": output.exit, "durable_effect": durable_effect,
        })
    );
}

fn keys(namespace: &NamespaceName, path: &EntityPath, name: &str) -> Vec<u8> {
    domain::keys::subscription_rule(namespace, path, &RuleName::new(name).unwrap())
}
