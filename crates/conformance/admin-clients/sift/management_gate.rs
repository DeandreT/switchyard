//! Appended as a test-only child of the exact upstream `sift_mgmt::client` module.
//! Only endpoint, trust and credential construction differ from stock Sift.
use std::{cell::RefCell, env, net::Ipv4Addr, sync::Mutex, time::Duration};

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
            self.0.lock().unwrap().push((method, url));
        }
    }
}

#[tokio::test]
#[ignore = "requires the task-owned Switchyard HTTPS listener and identity"]
async fn actual_management_client() {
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

    let ca = reqwest::Certificate::from_pem(env::var("SWITCHYARD_SIFT_CA_PEM").unwrap().as_bytes())
        .unwrap();
    let http = reqwest::Client::builder()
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

    assert!(matches!(
        client.get_namespace_info().await,
        Err(MgmtError::Server { status: 501, .. })
    ));
    assert!(matches!(
        client.get_queue("sift-queue").await,
        Err(MgmtError::BadRequest { .. })
    ));
    assert!(matches!(
        client.list_queues().await,
        Err(MgmtError::BadRequest { .. })
    ));
    assert!(matches!(
        client.list_topics().await,
        Err(MgmtError::BadRequest { .. })
    ));
    assert!(matches!(
        client.get_subscription(TOPIC, MEMBER).await,
        Err(MgmtError::BadRequest { .. })
    ));
    assert!(matches!(
        member.list_rules(TOPIC, MEMBER).await,
        Err(MgmtError::BadRequest { .. })
    ));
    let new_rule = RuleProperties {
        topic: TOPIC.into(),
        subscription: MEMBER.into(),
        name: "new-rule".into(),
        filter: RuleFilter::True,
        action: None,
    };
    assert!(matches!(
        member.create_rule(&new_rule).await,
        Err(MgmtError::Server { status: 415, .. })
    ));
    assert!(matches!(
        member.delete_rule(TOPIC, "workers-extra", "selected").await,
        Err(MgmtError::Forbidden { .. })
    ));
    member.delete_rule(TOPIC, MEMBER, "selected").await.unwrap();
    assert!(matches!(
        member.delete_rule(TOPIC, MEMBER, "selected").await,
        Err(MgmtError::NotFound { .. })
    ));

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
            "nonce": env::var("SWITCHYARD_SIFT_NONCE").unwrap(),
            "source": SOURCE,
            "version": env!("CARGO_PKG_VERSION"),
            "stock_loopback": "constructor-refused",
            "requests": targets,
        })
    );
}
