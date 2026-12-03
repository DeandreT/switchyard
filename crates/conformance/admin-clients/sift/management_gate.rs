//! Appended as a test-only child of the exact upstream `sift_mgmt::client` module.
//! Only endpoint, trust and credential construction differ from stock Sift.
use std::{cell::RefCell, env, error::Error, net::Ipv4Addr, sync::Mutex, time::Duration};

use async_trait::async_trait;
use azure_core::credentials::{AccessToken, TokenRequestOptions};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

use super::{Authorizer, ManagementClient, MgmtError, RuleProperties, TokenCredential, Url};
use crate::RuleFilter;

const SOURCE: &str = "5ee62ada4ac8901d5756c73c551dd42243a07c32";
const TOPIC: &str = "sift-topic";
const MEMBER: &str = "workers";

thread_local! {
    static RESPONSES: RefCell<Option<Vec<(Url, u16)>>> = const { RefCell::new(None) };
}

pub(super) fn observe_response(response: &reqwest::Response) {
    RESPONSES.with_borrow_mut(|responses| {
        if let Some(responses) = responses {
            eprintln!(
                "SWITCHYARD_SIFT_HTTP_RESPONSE {}",
                serde_json::json!({
                    "url": response.url().as_str(), "status": response.status().as_u16(),
                    "peer": response.remote_addr().map(|address| address.to_string()),
                })
            );
            responses.push((response.url().clone(), response.status().as_u16()));
        }
    });
}

struct FixtureToken(String);

impl std::fmt::Debug for FixtureToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FixtureToken(<redacted>)")
    }
}

#[async_trait]
impl TokenCredential for FixtureToken {
    async fn get_token(
        &self,
        scopes: &[&str],
        _: Option<TokenRequestOptions>,
    ) -> azure_core::Result<AccessToken> {
        assert_eq!(scopes, [crate::auth::SERVICE_BUS_SCOPE]);
        Ok(AccessToken::new(
            self.0.clone(),
            time::OffsetDateTime::now_utc() + time::Duration::minutes(2),
        ))
    }
}

// The upstream client emits the final URL and method before reqwest sends.
// Retain only those fields; no error body or credential enters the transcript.
#[derive(Default)]
struct Trace(Mutex<Vec<(String, String)>>);

#[derive(Default)]
struct RequestFields {
    url: Option<String>,
    method: Option<String>,
}

impl Visit for RequestFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "url" => self.url = Some(format!("{value:?}")),
            "message" => {
                self.method = match format!("{value:?}").as_str() {
                    "management GET" => Some("GET".into()),
                    "management PUT" => Some("PUT".into()),
                    "management DELETE" => Some("DELETE".into()),
                    _ => None,
                };
            }
            _ => {}
        }
    }
}

impl Subscriber for Trace {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sift_mgmt::client" && metadata.is_event()
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut fields = RequestFields::default();
        event.record(&mut fields);
        if let (Some(method), Some(url)) = (fields.method, fields.url) {
            eprintln!(
                "SWITCHYARD_SIFT_REQUEST_PREPARED {}",
                serde_json::json!({
                    "method": method, "url": url,
                })
            );
            self.0.lock().unwrap().push((method, url));
        }
    }
}

fn check<T>(
    operation: &'static str,
    result: Result<T, MgmtError>,
    expected: bool,
    mismatches: &mut Vec<&'static str>,
) {
    let outcome = match &result {
        Ok(_) => serde_json::json!({"kind": "Ok"}),
        Err(MgmtError::Http(error)) => {
            // The fixture has one fixed loopback origin. Record connector/TLS
            // causes without logging request headers, body or token.
            let mut causes = Vec::new();
            let mut cause = error.source();
            while let Some(current) = cause {
                causes.push(current.to_string());
                cause = current.source();
            }
            serde_json::json!({
                "kind": "Http", "connect": error.is_connect(),
                "timeout": error.is_timeout(), "causes": causes,
            })
        }
        Err(MgmtError::Server { status, .. }) => {
            serde_json::json!({"kind": "Server", "status": status})
        }
        Err(MgmtError::BadRequest { .. }) => serde_json::json!({"kind": "BadRequest"}),
        Err(MgmtError::Forbidden { .. }) => serde_json::json!({"kind": "Forbidden"}),
        Err(MgmtError::Unauthorized { .. }) => serde_json::json!({"kind": "Unauthorized"}),
        Err(MgmtError::NotFound { .. }) => serde_json::json!({"kind": "NotFound"}),
        Err(MgmtError::Authentication(_)) => serde_json::json!({"kind": "Authentication"}),
        Err(MgmtError::Conflict { .. }) => serde_json::json!({"kind": "Conflict"}),
        Err(MgmtError::Throttled { .. }) => serde_json::json!({"kind": "Throttled"}),
        Err(MgmtError::Xml(_)) => serde_json::json!({"kind": "Xml"}),
        Err(MgmtError::Url(_)) => serde_json::json!({"kind": "Url"}),
    };
    eprintln!(
        "SWITCHYARD_SIFT_RESULT {}",
        serde_json::json!({
            "operation": operation, "outcome": outcome, "matched_expected": expected,
        })
    );
    if !expected {
        mismatches.push(operation);
    }
}

macro_rules! observe {
    ($mismatches:expr, $operation:literal, $call:expr, $expected:pat) => {{
        let result = $call.await;
        let expected = matches!(result, $expected);
        check($operation, result, expected, $mismatches);
    }};
}

#[tokio::test]
#[ignore = "requires the task-owned Switchyard HTTPS listener and identity"]
async fn actual_management_client() {
    exercise(false).await;
}

#[tokio::test]
#[ignore = "requires the task-owned Switchyard HTTPS listener and identity"]
async fn actual_rule_create_media_type() {
    exercise(true).await;
}

async fn exercise(create_only: bool) {
    let base = Url::parse(&env::var("SWITCHYARD_SIFT_ENDPOINT").unwrap()).unwrap();
    assert_eq!(base.scheme(), "https");
    assert_eq!(base.host_str(), Some("localhost"));
    assert_eq!(base.path(), "/");
    assert!(base.query().is_none() && base.fragment().is_none());
    assert!(base.username().is_empty() && base.password().is_none());
    let address = (
        Ipv4Addr::LOCALHOST,
        base.port().expect("explicit fixture port"),
    )
        .into();
    let member = std::sync::Arc::new(FixtureToken(env::var("SWITCHYARD_SIFT_MEMBER").unwrap()));
    let operator = std::sync::Arc::new(FixtureToken(env::var("SWITCHYARD_SIFT_OPERATOR").unwrap()));
    let nonce = env::var("SWITCHYARD_SIFT_NONCE").unwrap();
    eprintln!(
        "SWITCHYARD_SIFT_START {}",
        serde_json::json!({
            "nonce": nonce, "source": SOURCE, "requested_peer": format!("{address}"), "endpoint": base.as_str(),
        })
    );
    let trace = std::sync::Arc::new(Trace::default());
    let _trace = tracing::subscriber::set_default(trace.clone());
    RESPONSES.with_borrow_mut(|responses| *responses = Some(Vec::new()));

    // Stock Entra construction refuses localhost before any client can send.
    assert!(matches!(
        ManagementClient::new_with_credential(&base, member.clone()),
        Err(MgmtError::Authentication(_))
    ));
    assert!(trace.0.lock().unwrap().is_empty());
    RESPONSES.with_borrow(|responses| assert!(responses.as_ref().unwrap().is_empty()));
    eprintln!(
        "SWITCHYARD_SIFT_STOCK_CONSTRUCTOR {}",
        serde_json::json!({
            "nonce": nonce, "kind": "Authentication", "request_prepared": false, "http_responses": 0,
        })
    );

    let ca = reqwest::Certificate::from_pem(env::var("SWITCHYARD_SIFT_CA_PEM").unwrap().as_bytes())
        .unwrap();
    let http = reqwest::Client::builder()
        .use_rustls_tls()
        .resolve("localhost", address)
        .https_only(true)
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .tls_built_in_root_certs(false)
        .add_root_certificate(ca)
        .user_agent(super::USER_AGENT)
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let client = ManagementClient {
        http: http.clone(),
        base: base.clone(),
        authorizer: Authorizer::Bearer(operator),
    };
    let member = ManagementClient {
        http,
        base: base.clone(),
        authorizer: Authorizer::Bearer(member),
    };

    let mut mismatches = Vec::new();
    if !create_only {
        observe_management_routes(&client, &member, &mut mismatches).await;
    }
    let new_rule = RuleProperties {
        topic: TOPIC.into(),
        subscription: MEMBER.into(),
        name: "new-rule".into(),
        filter: RuleFilter::True,
        action: None,
    };
    // Use the pinned serializer only to identify the stock request shape.
    // The public method below independently constructs and sends the PUT.
    let pinned_body = crate::write::rule_body(&new_rule);
    let create = member.create_rule(&new_rule).await;
    // The rule adapter emits this XML error; earlier route and header
    // validation use the generic HTTPS response, also with status 400.
    let reached_rule_decoder = matches!(
        &create,
        Err(MgmtError::BadRequest { detail })
            if detail == "<Error><Code>400</Code><Detail>invalid rule request</Detail></Error>"
    );
    check("create-rule", create, reached_rule_decoder, &mut mismatches);

    let trace = trace.0.lock().unwrap();
    let responses = RESPONSES.with_borrow_mut(|responses| responses.take().unwrap());
    assert_eq!(trace.len(), responses.len());
    let targets: Vec<_> = trace
        .iter()
        .zip(responses)
        .map(|((method, url), (response_url, status))| {
            let url = Url::parse(url).unwrap();
            assert_eq!(url, response_url);
            assert_eq!(url.origin(), base.origin());
            (
                method,
                format!("{}?{}", url.path(), url.query().unwrap()),
                status,
            )
        })
        .collect();
    println!(
        "SWITCHYARD_SIFT_OBSERVATION {}",
        serde_json::json!({
            "schema": 1,
            "nonce": nonce,
            "source": SOURCE,
            "version": env!("CARGO_PKG_VERSION"),
            "stock_loopback": "constructor-refused",
            "requests": targets,
            "pinned_create_content_type": super::ATOM_CONTENT_TYPE,
            "pinned_create_xml_declaration": pinned_body.starts_with("<?xml version=\"1.0\" encoding=\"utf-8\"?>"),
            "pinned_create_empty_rule_action": pinned_body.contains("i:type=\"EmptyRuleAction\""),
            "create_reached_rule_decoder": reached_rule_decoder,
        })
    );
    assert!(
        mismatches.is_empty(),
        "unexpected Sift results: {mismatches:?}"
    );
}

async fn observe_management_routes(
    client: &ManagementClient,
    member: &ManagementClient,
    mismatches: &mut Vec<&'static str>,
) {
    // An unrelated discovery refusal cannot prevent the actual Delete from
    // being attempted. Retain every mismatch and fail the test at the end.
    observe!(
        mismatches,
        "delete-sibling",
        member.delete_rule(TOPIC, "workers-extra", "selected"),
        Err(MgmtError::Forbidden { .. })
    );
    observe!(
        mismatches,
        "delete-named-rule",
        member.delete_rule(TOPIC, MEMBER, "selected"),
        Ok(())
    );
    observe!(
        mismatches,
        "delete-missing-rule",
        member.delete_rule(TOPIC, MEMBER, "selected"),
        Err(MgmtError::NotFound { .. })
    );
    observe!(
        mismatches,
        "get-namespace-info",
        client.get_namespace_info(),
        Err(MgmtError::Server { status: 501, .. })
    );
    observe!(
        mismatches,
        "get-queue",
        client.get_queue("sift-queue"),
        Err(MgmtError::BadRequest { .. })
    );
    observe!(
        mismatches,
        "list-queues",
        client.list_queues(),
        Err(MgmtError::BadRequest { .. })
    );
    observe!(
        mismatches,
        "list-topics",
        client.list_topics(),
        Err(MgmtError::BadRequest { .. })
    );
    observe!(
        mismatches,
        "get-subscription",
        client.get_subscription(TOPIC, MEMBER),
        Err(MgmtError::BadRequest { .. })
    );
    observe!(
        mismatches,
        "list-rules",
        member.list_rules(TOPIC, MEMBER),
        Err(MgmtError::BadRequest { .. })
    );
}
