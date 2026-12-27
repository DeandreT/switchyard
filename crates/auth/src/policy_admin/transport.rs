//! Mutual-TLS client endpoint for private managed forwarding, reusing the
//! workload certificate and SPIFFE identity profile.

use std::{
    fmt, io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rustls::{
    ClientConfig, HandshakeKind, RootCertStore,
    client::Resumption,
    crypto::ring,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Instant, timeout_at},
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use x509_parser::extensions::GeneralName;

use crate::workload::{
    MAX_CERT_BYTES, MAX_CHAIN_BYTES, MAX_CHAIN_CERTS, WorkloadError,
    certificate::{Interval, certificate, interval, pem_certificates, require_ca},
    valid_domain, valid_principal,
};

const MAX_HANDSHAKE_SECONDS: u64 = 60;
const MAX_ROOTS: usize = 8;

/// Immutable mTLS client endpoint bound to an ephemeral CA, trust domain, and
/// local voter client certificate. Session resumption is disabled.
#[derive(Clone)]
pub struct PreparedForwardClientTls {
    trust_domain: String,
    root_interval: Interval,
    config: Arc<ClientConfig>,
    handshake_timeout: Duration,
}

impl fmt::Debug for PreparedForwardClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedForwardClientTls")
            .field("trust_domain", &self.trust_domain)
            .finish_non_exhaustive()
    }
}

fn valid_server_dns(dns: &str) -> bool {
    valid_domain(dns) && matches!(ServerName::try_from(dns), Ok(ServerName::DnsName(_)))
}

/// Check declared names only. This establishes neither trust-domain membership
/// nor possession of a credential.
pub fn valid_destination_syntax(dns: &str, principal: &str) -> bool {
    valid_server_dns(dns)
        && principal
            .strip_prefix("spiffe://")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(domain, _)| valid_principal(principal, domain))
}

impl PreparedForwardClientTls {
    /// Check a configured destination against the same trust domain as a dial.
    pub fn valid_destination(&self, dns: &str, principal: &str) -> bool {
        valid_server_dns(dns) && valid_principal(principal, &self.trust_domain)
    }

    /// Builds a ring/rustls mTLS client endpoint requiring a client certificate
    /// and explicit root CA bundle. Never consults OS trust stores or session
    /// caches.
    pub fn new(
        trust_domain: impl Into<String>,
        roots_pem: &[&[u8]],
        client_certificate_chain_pem: &[u8],
        client_private_key_pem: &[u8],
        alpn: Vec<Vec<u8>>,
        handshake_timeout: Duration,
    ) -> Result<Self, WorkloadError> {
        let trust_domain = trust_domain.into();
        if !valid_domain(&trust_domain)
            || roots_pem.is_empty()
            || roots_pem.len() > MAX_ROOTS
            || handshake_timeout.is_zero()
            || handshake_timeout > Duration::from_secs(MAX_HANDSHAKE_SECONDS)
            || alpn.len() > 8
            || alpn.iter().any(|p| p.is_empty() || p.len() > 255)
            || client_private_key_pem.len() > 32 * 1024
        {
            return Err(WorkloadError::InvalidTlsConfiguration);
        }

        let mut root_store = RootCertStore::empty();
        let mut root_interval: Option<Interval> = None;
        for root_pem in roots_pem {
            let ders = pem_certificates(root_pem, 1)?;
            let der = &ders[0];
            let parsed = certificate(der)?;
            require_ca(&parsed)?;
            let current = interval(&parsed)?;
            root_interval = Some(match root_interval {
                Some(existing) => existing.intersection(current)?,
                None => current,
            });
            root_store
                .add(CertificateDer::from(der.clone()))
                .map_err(|_| WorkloadError::InvalidTlsConfiguration)?;
        }
        let root_interval = root_interval.ok_or(WorkloadError::InvalidTlsConfiguration)?;
        root_interval.check(epoch_seconds()?)?;

        let chain = pem_certificates(client_certificate_chain_pem, MAX_CHAIN_CERTS)?;
        for der in &chain {
            certificate(der)?;
        }
        let key = parse_private_key(client_private_key_pem)?;

        let provider = Arc::new(ring::default_provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(|_| WorkloadError::InvalidTlsConfiguration)?
            .with_root_certificates(root_store)
            .with_client_auth_cert(chain.into_iter().map(CertificateDer::from).collect(), key)
            .map_err(|_| WorkloadError::InvalidTlsConfiguration)?;
        config.resumption = Resumption::disabled();
        config.alpn_protocols = alpn;

        Ok(Self {
            trust_domain,
            root_interval,
            config: Arc::new(config),
            handshake_timeout,
        })
    }

    /// Completes a non-resumed mTLS handshake and verifies that the server's
    /// leaf certificate carries `expected_server_principal` as its sole SPIFFE
    /// URI SAN within `trust_domain` and is valid right now.
    pub async fn connect_before<Io>(
        &self,
        stream: Io,
        server_dns_name: &str,
        expected_server_principal: &str,
        original_deadline: Instant,
    ) -> Result<AdmittedForwardClientStream<Io>, WorkloadError>
    where
        Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if !valid_principal(expected_server_principal, &self.trust_domain) {
            return Err(WorkloadError::IdentityDenied);
        }
        let deadline = original_deadline.min(Instant::now() + self.handshake_timeout);
        if Instant::now() >= deadline {
            return Err(WorkloadError::DeadlineExpired);
        }
        self.root_interval.check(epoch_seconds()?)?;
        let server_name = ServerName::try_from(server_dns_name.to_owned())
            .map_err(|_| WorkloadError::InvalidTlsConfiguration)?;
        let stream = timeout_at(
            deadline,
            TlsConnector::from(self.config.clone()).connect(server_name, stream),
        )
        .await
        .map_err(|_| WorkloadError::DeadlineExpired)?
        .map_err(|_| WorkloadError::HandshakeFailed)?;
        if Instant::now() >= deadline {
            return Err(WorkloadError::DeadlineExpired);
        }
        if stream.get_ref().1.handshake_kind() == Some(HandshakeKind::Resumed) {
            return Err(WorkloadError::HandshakeFailed);
        }
        let now = epoch_seconds()?;
        self.root_interval.check(now)?;
        let Some(chain) = stream.get_ref().1.peer_certificates() else {
            return Err(WorkloadError::InvalidCertificate);
        };
        let Some((leaf, intermediates)) = chain.split_first() else {
            return Err(WorkloadError::InvalidCertificate);
        };
        let validity = verify_server_chain(
            &self.trust_domain,
            self.root_interval,
            leaf,
            intermediates,
            expected_server_principal,
            now,
        )?;
        Ok(AdmittedForwardClientStream {
            stream,
            peer_principal: expected_server_principal.to_owned(),
            validity,
        })
    }
}

/// Verified outgoing mTLS stream bound to one expected destination voter.
pub struct AdmittedForwardClientStream<Io> {
    stream: TlsStream<Io>,
    peer_principal: String,
    validity: Interval,
}

impl<Io> AdmittedForwardClientStream<Io> {
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.stream.get_ref().1.alpn_protocol()
    }

    pub fn peer_principal(&self) -> &str {
        &self.peer_principal
    }

    pub fn ensure_live(&self) -> Result<(), WorkloadError> {
        self.validity.check(epoch_seconds()?)
    }
}

impl<Io: AsyncRead + AsyncWrite + Unpin> AsyncRead for AdmittedForwardClientStream<Io> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl<Io: AsyncRead + AsyncWrite + Unpin> AsyncWrite for AdmittedForwardClientStream<Io> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

fn verify_server_chain(
    trust_domain: &str,
    root_interval: Interval,
    leaf: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    expected_principal: &str,
    now: u64,
) -> Result<Interval, WorkloadError> {
    if intermediates.len() >= MAX_CHAIN_CERTS
        || leaf.len() > MAX_CERT_BYTES
        || intermediates.iter().any(|der| der.len() > MAX_CERT_BYTES)
        || leaf.len() + intermediates.iter().map(|der| der.len()).sum::<usize>() > MAX_CHAIN_BYTES
    {
        return Err(WorkloadError::TooLarge);
    }
    let cert = certificate(leaf)?;
    let mut validity = root_interval.intersection(interval(&cert)?)?;
    for der in intermediates {
        let intermediate = certificate(der)?;
        require_ca(&intermediate)?;
        validity = validity.intersection(interval(&intermediate)?)?;
    }
    validity.check(now)?;

    let bc = cert
        .basic_constraints()
        .map_err(|_| WorkloadError::InvalidCertificate)?;
    let ku = cert
        .key_usage()
        .map_err(|_| WorkloadError::InvalidCertificate)?;
    let eku = cert
        .extended_key_usage()
        .map_err(|_| WorkloadError::InvalidCertificate)?;
    if bc.is_some_and(|bc| bc.value.ca)
        || ku.is_none_or(|ku| !ku.value.digital_signature())
        || eku.is_none_or(|eku| !eku.value.server_auth || eku.value.any)
    {
        return Err(WorkloadError::InvalidCertificate);
    }
    let san = cert
        .subject_alternative_name()
        .map_err(|_| WorkloadError::InvalidCertificate)?
        .ok_or(WorkloadError::InvalidCertificate)?;
    let mut uris = san
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::URI(uri) => Some(*uri),
            _ => None,
        });
    let Some(uri) = uris.next() else {
        return Err(WorkloadError::InvalidCertificate);
    };
    if uris.next().is_some() {
        return Err(WorkloadError::InvalidCertificate);
    }
    if !valid_principal(uri, trust_domain) || uri != expected_principal {
        return Err(WorkloadError::IdentityDenied);
    }
    Ok(validity)
}

fn parse_private_key(private_key_pem: &[u8]) -> Result<PrivateKeyDer<'static>, WorkloadError> {
    let key_pem = private_key_pem.trim_ascii();
    if ![
        b"-----BEGIN PRIVATE KEY-----".as_slice(),
        b"-----BEGIN RSA PRIVATE KEY-----",
        b"-----BEGIN EC PRIVATE KEY-----",
    ]
    .iter()
    .any(|header| key_pem.starts_with(header))
    {
        return Err(WorkloadError::InvalidTlsConfiguration);
    }
    let (key, remaining) = rustls_pemfile::read_one_from_slice(key_pem)
        .map_err(|_| WorkloadError::InvalidTlsConfiguration)?
        .ok_or(WorkloadError::InvalidTlsConfiguration)?;
    if !remaining.trim_ascii().is_empty() {
        return Err(WorkloadError::InvalidTlsConfiguration);
    }
    match key {
        rustls_pemfile::Item::Pkcs1Key(key) => Ok(key.into()),
        rustls_pemfile::Item::Pkcs8Key(key) => Ok(key.into()),
        rustls_pemfile::Item::Sec1Key(key) => Ok(key.into()),
        _ => Err(WorkloadError::InvalidTlsConfiguration),
    }
}

fn epoch_seconds() -> Result<u64, WorkloadError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|time| time.as_secs())
        .map_err(|_| WorkloadError::ClockUnavailable)
}
