//! Actual TLS/h2 listener, serialized broker, generated client and CLI binary.
#[allow(dead_code)]
#[path = "../../server/tests/admin_tls/mod.rs"]
mod jwt_fixture;

use std::{error::Error, num::NonZeroU64, path::Path, process::Output, time::Duration};

use admin_api::native_rules::MAX_CORRELATION_PROPERTIES;
use admin_api::wire::{
    self, correlation_operand::Value as Operand, rule_create_filter::Filter as CreateFilter,
    subscription_rule_filter::Filter,
    subscription_rule_service_client::SubscriptionRuleServiceClient,
};
use auth::{JwtPolicy, ResourceScope};
use domain::{
    CommandKind, CorrelationFilter, CorrelationValue, EntityBindingKind, EntityPath, NamespaceName,
    RuleFilter, RuleName, StateMachine, SubscriptionName, TopicConfig,
    topic_accounting::TopicLedger,
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use serde_json::{Value, json};
use server::{
    AdminListenerService, AdminRetirement, AdminTlsConfig, Broker, LocalProposer, RetirementStart,
    RetirementStatus, SystemClock,
};
use storage::{FjallStore, MemoryStore, StateStore};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};
use tonic::{
    Code, Request,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const WAIT: Duration = Duration::from_secs(60);

struct Fixture {
    broker: Broker,
    retirement: AdminRetirement,
    listener: JoinHandle<AdminListenerService>,
    endpoint: String,
    certificate: String,
    files: TempDir,
    credential: String,
}

impl Fixture {
    async fn start(broker: Broker) -> TestResult<Self> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".into()])?;
        let certificate = cert.pem();
        let config = AdminTlsConfig::new(
            protocol_amqp::tls_server_config(
                certificate.as_bytes(),
                key_pair.serialize_pem().as_bytes(),
            )?,
            JwtPolicy::from_json(&jwt_fixture::policy().to_string())?,
            ResourceScope::parse(jwt_fixture::ROOT)?,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("https://localhost:{}", listener.local_addr()?.port());
        let mut listener =
            AdminListenerService::new(listener, config, broker.handle(), namespace(), WAIT);
        let retirement = listener.retirement_handle();
        let listener = tokio::spawn(async move {
            listener.serve().await;
            listener
        });
        let files = TempDir::new()?;
        let credential = jwt_fixture::sign(jwt_fixture::claims("operator"));
        std::fs::write(files.path().join("ca.pem"), &certificate)?;
        std::fs::write(files.path().join("token"), &credential)?;
        Ok(Self {
            broker,
            retirement,
            listener,
            endpoint,
            certificate,
            files,
            credential,
        })
    }

    async fn channel(&self) -> TestResult<Channel> {
        Ok(Endpoint::from_shared(self.endpoint.clone())?
            .connect_timeout(WAIT)
            .timeout(WAIT)
            .tls_config(
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.certificate)),
            )?
            .connect()
            .await?)
    }

    fn request<T>(&self, body: T) -> Request<T> {
        jwt_fixture::request(body, &self.credential)
    }

    async fn invoke(&self, args: &[&str]) -> TestResult<Output> {
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_switchyardctl"))
            .args([
                "--endpoint",
                &self.endpoint,
                "--namespace",
                "tenant",
                "--ca-file",
            ])
            .arg(self.files.path().join("ca.pem"))
            .arg("--token-file")
            .arg(self.files.path().join("token"))
            .args(args)
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(WAIT, child).await??;
        assert!(!String::from_utf8_lossy(&output.stdout).contains(&self.credential));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(&self.credential));
        Ok(output)
    }

    async fn cli(&self, args: &[&str]) -> TestResult<Value> {
        let output = self.invoke(args).await?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        Ok(serde_json::from_slice(&output.stdout)?)
    }

    async fn finish(self) -> TestResult {
        self.retirement.request();
        let mut listener = tokio::time::timeout(WAIT, self.listener).await??;
        tokio::time::timeout(WAIT, listener.finish()).await?;
        assert!(listener.take_failure().is_none());
        drop((listener, self.broker));
        Ok(())
    }

    async fn create_subscription(&self, member: &str) -> TestResult {
        self.cli(&["subscription", "create", "orders", member])
            .await?;
        Ok(())
    }
}

fn namespace() -> NamespaceName {
    NamespaceName::new("tenant").expect("test namespace")
}

fn scope(member: &str) -> Option<wire::RuleScope> {
    Some(wire::RuleScope {
        namespace: "tenant".into(),
        topic: "Orders".into(),
        subscription: member.into(),
        expected_generation: None,
    })
}

fn get(name: &str) -> wire::GetRuleRequest {
    wire::GetRuleRequest {
        scope: scope("Workers"),
        name: name.into(),
    }
}

fn create(name: &str, filter: CreateFilter) -> wire::CreateRuleRequest {
    wire::CreateRuleRequest {
        scope: scope("Workers"),
        name: name.into(),
        filter: Some(wire::RuleCreateFilter {
            filter: Some(filter),
        }),
        sql_action: None,
    }
}

fn correlation(filter: wire::RuleCorrelation) -> CreateFilter {
    CreateFilter::Correlation(wire::RuleCreateCorrelation(filter))
}

fn property(name: &str, operand: Operand) -> wire::RuleApplicationProperty {
    wire::RuleApplicationProperty {
        name: name.into(),
        operand: Some(wire::CorrelationOperand {
            value: Some(operand),
        }),
    }
}

fn list(member: &str, page_size: u32, continuation: Option<Vec<u8>>) -> wire::ListRulesRequest {
    wire::ListRulesRequest {
        scope: scope(member),
        page_size,
        continuation,
    }
}

async fn open(directory: &Path) -> TestResult<Fixture> {
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(FjallStore::open(directory)?),
        SystemClock,
    ));
    Fixture::start(broker).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_cli_and_grpc_round_trip_typed_rules_and_reopen() -> TestResult {
    let directory = TempDir::new()?;
    let fixture = open(directory.path()).await?;
    fixture.cli(&["topic", "create", "orders"]).await?;
    fixture.create_subscription("workers").await?;
    fixture.create_subscription("other").await?;
    let mut client = SubscriptionRuleServiceClient::new(fixture.channel().await?);
    let create_typed = create(
        "Zulu",
        correlation(wire::RuleCorrelation {
            subject: Some("Order".into()),
            application_properties: vec![
                property("Attempt", Operand::IntValue(7)),
                property("Other", Operand::LongValue(7)),
                property("Encoded", Operand::AmqpScalar(vec![0x50, 7])),
            ],
            ..Default::default()
        }),
    );
    let generation = client
        .create_rule(fixture.request(create_typed))
        .await?
        .into_inner()
        .generation;
    // The domain and AMQP rule writes predate the native Create property cap.
    // Seed through the same serialize-and-apply rule command as that adapter.
    let handle = fixture.broker.handle();
    let target = EntityPath::new("orders")?.subscription(&SubscriptionName::new("other")?)?;
    let binding = handle.bind_entity(namespace(), target).await?;
    let property_value = CorrelationValue::new(vec![0x41])?;
    let legacy_properties = (0..=MAX_CORRELATION_PROPERTIES)
        .map(|index| (format!("p{index}"), property_value.clone()))
        .collect();
    handle
        .submit_bound(
            binding,
            CommandKind::CreateRule {
                name: RuleName::new("LegacyWide")?,
                filter: RuleFilter::Correlation(CorrelationFilter {
                    application_properties: legacy_properties,
                    ..Default::default()
                }),
            },
        )
        .await?;
    let legacy = client
        .list_rules(fixture.request(list("other", 10, None)))
        .await?
        .into_inner();
    let Some(Filter::Correlation(legacy)) = legacy.rules[1]
        .filter
        .as_ref()
        .and_then(|filter| filter.filter.as_ref())
    else {
        panic!("preexisting rule was not projected");
    };
    assert_eq!(
        legacy.application_properties.len(),
        MAX_CORRELATION_PROPERTIES + 1
    );
    let typed = client
        .get_rule(fixture.request(get("zULU")))
        .await?
        .into_inner();
    assert_eq!(typed.name, "Zulu");
    assert_eq!(typed.generation, generation);
    let Some(Filter::Correlation(correlation)) =
        typed.filter.clone().and_then(|filter| filter.filter)
    else {
        panic!("typed correlation filter was not returned");
    };
    assert_eq!(correlation.subject.as_deref(), Some("Order"));
    assert_eq!(
        correlation.application_properties,
        [
            property("attempt", Operand::IntValue(7)),
            property("encoded", Operand::AmqpScalar(vec![0x50, 7])),
            property("other", Operand::LongValue(7)),
        ]
    );

    let definition = fixture.files.path().join("definition.json");
    let sql = " Region = 'west' ";
    let action = " SET user.flag = TRUE; REMOVE user.stale; ";
    std::fs::write(
        &definition,
        json!({"filter":{"sql":sql},"sql_action":action}).to_string(),
    )?;
    let created = fixture
        .cli(&[
            "rule",
            "create",
            "orders",
            "workers",
            "Alpha",
            "--definition-file",
            definition.to_str().unwrap(),
        ])
        .await?;
    assert_eq!(created["generation"], generation);
    let sql_rule = client
        .get_rule(fixture.request(get("ALPHA")))
        .await?
        .into_inner();
    assert_eq!(sql_rule.sql_action.as_deref(), Some(action));
    assert_eq!(
        sql_rule.filter.as_ref().unwrap().filter,
        Some(Filter::Sql(sql.into()))
    );

    let first = client
        .list_rules(fixture.request(list("WORKERS", 1, None)))
        .await?
        .into_inner();
    assert_eq!(first.rules[0].name.to_ascii_lowercase(), "$default");
    let cursor = first.continuation.clone().expect("rule page continuation");
    let second = client
        .list_rules(fixture.request(list("workers", 1, Some(cursor.clone()))))
        .await?
        .into_inner();
    assert_eq!(second.rules.as_slice(), std::slice::from_ref(&sql_rule));
    assert!(second.continuation.is_some());
    assert_eq!(
        client
            .list_rules(fixture.request(list("other", 1, Some(cursor))))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let cli_page = fixture
        .cli(&["rule", "list", "orders", "workers", "--page-size", "1"])
        .await?;
    let names = cli_page["rules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|rule| rule["name"].as_str().unwrap().to_ascii_lowercase())
        .collect::<Vec<_>>();
    assert_eq!(names, ["$default", "alpha", "zulu"]);
    assert_eq!(cli_page["rules"][1]["sql_action"], action);
    assert_eq!(
        cli_page["rules"][2]["filter"]["correlation"]["application_properties"][0]["operand"],
        json!({"int": 7})
    );
    let cli_first = fixture
        .cli(&[
            "rule",
            "list",
            "orders",
            "workers",
            "--page-size",
            "1",
            "--single-page",
        ])
        .await?;
    assert_eq!(cli_first["rules"][0]["name"], "$default");
    let cli_second = fixture
        .cli(&[
            "rule",
            "list",
            "orders",
            "workers",
            "--page-size",
            "1",
            "--single-page",
            "--continuation",
            cli_first["continuation"]
                .as_str()
                .expect("base64 continuation"),
        ])
        .await?;
    assert_eq!(cli_second["rules"][0]["name"], "Alpha");
    fixture.finish().await?;

    let fixture = open(directory.path()).await?;
    let mut client = SubscriptionRuleServiceClient::new(fixture.channel().await?);
    let reopened = client
        .list_rules(fixture.request(list("workers", 3, None)))
        .await?
        .into_inner();
    assert_eq!(reopened.generation, generation);
    assert_eq!(&reopened.rules[1..], &[sql_rule, typed]);
    assert_eq!(
        fixture
            .cli(&["rule", "get", "orders", "workers", "ALPHA"])
            .await?["filter"]["sql"],
        sql
    );
    let generation_arg = generation.to_string();
    fixture
        .cli(&[
            "rule",
            "delete",
            "orders",
            "workers",
            "ALPHA",
            "--expected-generation",
            &generation_arg,
        ])
        .await?;
    client
        .delete_rule(fixture.request(wire::DeleteRuleRequest {
            scope: scope("workers"),
            name: "zulu".into(),
        }))
        .await?;
    assert_eq!(
        client
            .get_rule(fixture.request(get("alpha")))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    fixture.finish().await?;

    let fixture = open(directory.path()).await?;
    assert_eq!(
        fixture.cli(&["rule", "list", "orders", "workers"]).await?["rules"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    fixture.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusals_and_stale_generation_leave_the_store_unchanged() -> TestResult {
    let store = MemoryStore::default();
    let broker = Broker::spawn_with_admin_retirement(
        LocalProposer::new(StateMachine::new(store.clone()), SystemClock),
        namespace(),
    );
    let fixture = Fixture::start(broker).await?;
    fixture.cli(&["topic", "create", "orders"]).await?;
    fixture.create_subscription("workers").await?;
    let mut client = SubscriptionRuleServiceClient::new(fixture.channel().await?);
    let valid = create("Visible", CreateFilter::MatchAll(false));
    client.create_rule(fixture.request(valid.clone())).await?;
    let before = store.snapshot()?;
    let excessive = create(
        "TooMany",
        correlation(wire::RuleCorrelation {
            application_properties: (0..=MAX_CORRELATION_PROPERTIES)
                .map(|index| property(&format!("p{index}"), Operand::BoolValue(true)))
                .collect(),
            ..Default::default()
        }),
    );
    // An unauthenticated request with an otherwise undecodable body must
    // report the credential failure, not reach the protobuf decoder.
    assert_eq!(
        client
            .create_rule(Request::new(excessive.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert!(
        client
            .create_rule(fixture.request(excessive))
            .await
            .is_err()
    );
    assert_eq!(
        client
            .create_rule(Request::new(valid.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for subject in ["sender", "entity", "foreign"] {
        let token = jwt_fixture::sign(jwt_fixture::claims(subject));
        assert_eq!(
            client
                .create_rule(jwt_fixture::request(valid.clone(), &token))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let mut foreign = valid.clone();
    foreign.scope.as_mut().unwrap().namespace = "other".into();
    assert_eq!(
        client
            .create_rule(fixture.request(foreign))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .create_rule(fixture.request(valid))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    for filter in [
        CreateFilter::Sql("SET x = 4".into()),
        correlation(wire::RuleCorrelation {
            session_id: Some("unsupported".into()),
            ..Default::default()
        }),
        correlation(wire::RuleCorrelation {
            application_properties: vec![
                property("X", Operand::BoolValue(true)),
                property("x", Operand::IntValue(1)),
            ],
            ..Default::default()
        }),
        correlation(wire::RuleCorrelation {
            application_properties: vec![property("X", Operand::AmqpScalar(vec![0x45]))],
            ..Default::default()
        }),
    ] {
        assert_eq!(
            client
                .create_rule(fixture.request(create("Invalid", filter)))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    let mut invalid_action = create("Invalid", CreateFilter::MatchAll(true));
    invalid_action.sql_action = Some("SET sys.Subject = 'unsupported'".into());
    assert_eq!(
        client
            .create_rule(fixture.request(invalid_action))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .list_rules(fixture.request(list("workers", 101, None)))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .list_rules(fixture.request(list("workers", 1, Some(vec![1, 0]))))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .delete_rule(fixture.request(wire::DeleteRuleRequest {
                scope: scope("workers"),
                name: "missing".into()
            }))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let cli = fixture
        .invoke(&[
            "rule",
            "list",
            "orders",
            "workers",
            "--page-size",
            "1",
            "--max-pages",
            "1",
        ])
        .await?;
    assert!(!cli.status.success());
    assert!(cli.stdout.is_empty());
    assert!(String::from_utf8_lossy(&cli.stderr).contains("page budget exhausted"));
    assert_eq!(before, store.snapshot()?);

    let page = client
        .list_rules(fixture.request(list("workers", 1, None)))
        .await?
        .into_inner();
    let handle = fixture.broker.handle();
    let member = SubscriptionName::new("workers")?;
    let target = EntityPath::new("orders")?.subscription(&member)?;
    let binding = handle.bind_entity(namespace(), target).await?;
    assert_eq!(page.generation, binding.generation());
    let RetirementStart::Hidden(receipt) = handle
        .admin_retire(EntityBindingKind::Subscription, binding)
        .await?
    else {
        panic!("subscription retirement did not commit");
    };
    tokio::time::timeout(WAIT, async {
        loop {
            if handle.admin_retirement_status(receipt.clone()).await? == RetirementStatus::Complete
            {
                return Ok::<_, server::RetirementError>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    fixture.create_subscription("workers").await?;
    let after_recreate = store.snapshot()?;
    assert_eq!(
        client
            .list_rules(fixture.request(list("workers", 1, page.continuation)))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let old_scope = scope("workers").map(|mut scope| {
        scope.expected_generation = Some(page.generation);
        scope
    });
    let mut stale = create("Refused", CreateFilter::MatchAll(true));
    stale.scope = old_scope.clone();
    assert_eq!(
        client
            .create_rule(fixture.request(stale))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        client
            .delete_rule(fixture.request(wire::DeleteRuleRequest {
                scope: old_scope,
                name: "$default".into()
            }))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(after_recreate, store.snapshot()?);
    assert_ne!(
        client
            .get_rule(fixture.request(get("$Default")))
            .await?
            .into_inner()
            .generation,
        page.generation
    );
    fixture.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rule_pages_continue_at_the_reply_byte_bound() -> TestResult {
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        SystemClock,
    ));
    let fixture = Fixture::start(broker).await?;
    fixture.cli(&["topic", "create", "orders"]).await?;
    fixture.create_subscription("workers").await?;
    let mut client = SubscriptionRuleServiceClient::new(fixture.channel().await?);
    let definition = fixture.files.path().join("wide-definition.json");
    let binary = vec![255_u8; 100 * 1024];
    std::fs::write(
        &definition,
        serde_json::to_vec(&json!({"filter":{"correlation":{"application_properties":[
            {"name":"value","operand":{"binary":binary}}
        ]}}}))?,
    )?;
    fixture
        .cli(&[
            "rule",
            "create",
            "orders",
            "workers",
            "Rule-00",
            "--definition-file",
            definition.to_str().unwrap(),
        ])
        .await?;
    for index in 1..18 {
        let body = create(
            &format!("Rule-{index:02}"),
            correlation(wire::RuleCorrelation {
                application_properties: vec![property(
                    "value",
                    Operand::BinaryValue(vec![77; 250 * 1024]),
                )],
                ..Default::default()
            }),
        );
        client.create_rule(fixture.request(body)).await?;
    }
    let first = client
        .list_rules(fixture.request(list("workers", 100, None)))
        .await?
        .into_inner();
    assert!(!first.rules.is_empty());
    assert!(first.rules.len() < 19);
    let second = client
        .list_rules(fixture.request(list(
            "workers",
            100,
            Some(first.continuation.expect("byte-bounded page continuation")),
        )))
        .await?
        .into_inner();
    assert!(second.continuation.is_none());
    let names = first
        .rules
        .into_iter()
        .chain(second.rules)
        .map(|rule| rule.name)
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        std::iter::once("$default".to_owned())
            .chain((0..18).map(|index| format!("Rule-{index:02}")))
            .collect::<Vec<_>>()
    );
    fixture.finish().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finite_owner_refuses_native_rule_calls() -> TestResult {
    let topic = EntityPath::new("orders")?;
    let ledger =
        TopicLedger::memory_with_limit(namespace(), topic.clone(), NonZeroU64::new(1_048_576))?;
    let broker = Broker::spawn_finite_topic(ledger, SystemClock)?;
    broker
        .handle()
        .submit(
            namespace(),
            topic,
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )
        .await?;
    let fixture = Fixture::start(broker).await?;
    let mut client = SubscriptionRuleServiceClient::new(fixture.channel().await?);
    assert_eq!(
        client
            .create_rule(fixture.request(create("Refused", CreateFilter::MatchAll(true))))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        client
            .list_rules(fixture.request(list("workers", 1, None)))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    fixture.finish().await
}
