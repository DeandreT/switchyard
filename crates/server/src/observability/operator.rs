//! One bounded, read-only consumer of the configured development supervisor.
use std::{
    convert::Infallible,
    fmt::Write,
    fs::File,
    io::{self, Read},
    net::SocketAddr,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use auth::{JwtPolicy, Permission, ResourceScope};
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, body::Bytes, header, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use protocol_amqp::ServerIdentity;
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_rustls::TlsAcceptor;

use super::{Check, Snapshot, View};

const CONNECTIONS: usize = 8;
const LIMIT: usize = 8192;

struct Access {
    policy: JwtPolicy,
    root: ResourceScope,
    validity: (u64, u64),
}

pub struct Operator {
    address: SocketAddr,
    tls: TlsAcceptor,
    access: Arc<Access>,
}

impl Operator {
    pub fn load(
        address: SocketAddr,
        namespace: &str,
        certificate: &Path,
        key: &Path,
        policy: &Path,
    ) -> Result<Self, &'static str> {
        if !address.ip().is_loopback() {
            return Err("operator listener requires loopback");
        }
        let read = |path: &Path, max: u64| {
            let mut bytes = Vec::new();
            File::open(path)
                .and_then(|file| file.take(max + 1).read_to_end(&mut bytes))
                .map_err(|_| "cannot read operator configuration")?;
            if bytes.len() as u64 > max {
                return Err("oversized operator configuration");
            }
            Ok(bytes)
        };
        let (mut tls, validity) =
            ServerIdentity::new(&read(certificate, 65536)?, &read(key, 16384)?)
                .map_err(|_| "invalid operator TLS identity")?
                .into_parts();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let host = if namespace.contains('.') {
            namespace.to_ascii_lowercase()
        } else {
            format!("{namespace}.servicebus.windows.net")
        };
        let root = ResourceScope::namespace(host).map_err(|_| "invalid operator namespace")?;
        let policy = JwtPolicy::from_json(
            std::str::from_utf8(&read(policy, 65536)?).map_err(|_| "invalid operator policy")?,
        )
        .map_err(|_| "invalid operator policy")?;
        if policy.audience() != format!("urn:switchyard:operator:{}", root.host()) {
            return Err("expected dedicated operator audience");
        }
        Ok(Self {
            address,
            tls: TlsAcceptor::from(Arc::new(tls)),
            access: Arc::new(Access {
                policy,
                root,
                validity: validity.ok_or("unknown operator identity validity")?,
            }),
        })
    }

    pub async fn bind(self, view: View) -> io::Result<Listener> {
        Ok(Listener {
            socket: TcpListener::bind(self.address).await?,
            operator: self,
            view,
        })
    }
}

pub struct Listener {
    socket: TcpListener,
    operator: Operator,
    view: View,
}

impl Listener {
    pub fn address(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// The supervisor owns this future. Dropping it closes the socket and
    /// aborts the bounded set of connections, none of which own broker work.
    pub async fn serve(self) -> io::Error {
        let mut active = JoinSet::new();
        loop {
            tokio::select! {
                _ = active.join_next(), if !active.is_empty() => {}
                accepted = self.socket.accept(), if active.len() < CONNECTIONS => {
                    let (stream, _) = match accepted {
                        Ok(pair) => pair,
                        Err(error) => return error,
                    };
                    let tls = self.operator.tls.clone();
                    let access = self.operator.access.clone();
                    let view = self.view.clone();
                    active.spawn(timeout(Duration::from_secs(5), async move {
                        let Ok(stream) = tls.accept(stream).await else { return };
                        let service = service_fn(move |req| {
                            let response = access.respond(req, &view);
                            async move { Ok::<_, Infallible>(response) }
                        });
                        let _ = http1::Builder::new()
                            .keep_alive(false)
                            .max_headers(32)
                            .max_buf_size(16384)
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    }));
                }
            }
        }
    }
}

impl Access {
    fn authorized<B>(&self, request: &Request<B>) -> Option<()> {
        let mut headers = request.headers().get_all(header::AUTHORIZATION).iter();
        let (scheme, token) = headers.next()?.to_str().ok()?.split_once(' ')?;
        if headers.next().is_some() || !scheme.eq_ignore_ascii_case("Bearer") {
            return None;
        }
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()?
            .as_secs();
        let (start, end) = self.validity;
        let grant = self.policy.validate(token, &self.root, now).ok()?;
        (start <= now && now <= end && grant.allows(&self.root, Permission::Manage, now))
            .then_some(())
    }

    fn respond<B>(&self, request: Request<B>, view: &View) -> Response<Full<Bytes>> {
        let uri = request.uri();
        let (status, body) = if self.authorized(&request).is_none() {
            (StatusCode::UNAUTHORIZED, String::new())
        } else if request.method() != Method::GET
            || uri.query().is_some()
            || uri.authority().is_some()
        {
            (StatusCode::NOT_FOUND, String::new())
        } else {
            match uri.path() {
                "/ready" | "/live" | "/metrics" => render(uri.path(), view.snapshot()),
                _ => (StatusCode::NOT_FOUND, String::new()),
            }
        };
        Response::builder()
            .status(status)
            .header(header::CACHE_CONTROL, "no-store")
            .header(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )
            .body(Full::new(Bytes::from(body)))
            .expect("fixed response headers")
    }
}

pub(super) fn render(path: &str, s: Snapshot) -> (StatusCode, String) {
    if path != "/metrics" {
        let pass = if path == "/live" {
            s.live
        } else {
            s.ready == Check::Ready
        };
        return if pass {
            (StatusCode::OK, "1\n".into())
        } else {
            (StatusCode::SERVICE_UNAVAILABLE, "0\n".into())
        };
    }
    let mut out = String::with_capacity(LIMIT);
    writeln!(out, "switchyard_live {}", u8::from(s.live)).unwrap();
    for (name, state) in [
        ("authority", s.authority),
        ("applied", s.applied),
        ("caught_up", s.caught_up),
        ("pressure", s.pressure),
        ("storage", s.storage),
        ("keys", s.keys),
        ("trust", s.trust),
        ("clock", s.clock),
        ("timers", s.timers),
        ("reads", s.reads),
        ("writes", s.writes),
        ("maintenance", s.maintenance),
        ("aggregate", s.ready),
    ] {
        writeln!(
            out,
            "switchyard_check{{check=\"{name}\",state=\"{state:?}\"}} 1"
        )
        .unwrap();
    }
    if let Some(age) = s.age {
        writeln!(out, "switchyard_sample_age_seconds {}", age.as_secs_f64()).unwrap();
    }
    if let Some(b) = s.barrier {
        writeln!(
            out,
            "switchyard_apply_gap_entries {}",
            b.committed - b.applied
        )
        .unwrap();
    }
    if let Some(count) = s.pre_admission_full {
        writeln!(out, "switchyard_pre_admission_full_total {count}").unwrap();
    }
    for f in s.families {
        let family = f.family;
        writeln!(
            out,
            "switchyard_timer_check{{family=\"{family:?}\",state=\"{:?}\"}} 1",
            f.check
        )
        .unwrap();
        writeln!(
            out,
            "switchyard_timer_frontier_known{{family=\"{family:?}\"}} {}",
            u8::from(f.frontier_known)
        )
        .unwrap();
        for (kind, age) in [
            ("coverage", f.coverage_age),
            ("progress", f.progress_age),
            ("oldest_due", f.oldest_due_age),
        ] {
            if let Some(age) = age {
                writeln!(
                    out,
                    "switchyard_timer_{kind}_age_seconds{{family=\"{family:?}\"}} {}",
                    age.as_secs_f64()
                )
                .unwrap();
            }
        }
        if let Some(problem) = f.problem {
            writeln!(
                out,
                "switchyard_timer_problem{{family=\"{family:?}\",problem=\"{problem:?}\"}} 1"
            )
            .unwrap();
        }
    }
    if out.len() > LIMIT {
        return (StatusCode::INTERNAL_SERVER_ERROR, String::new());
    }
    (StatusCode::OK, out)
}
