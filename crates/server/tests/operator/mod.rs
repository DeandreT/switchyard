use std::{fs, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use crate::admin_tls;
use rustls::{ClientConfig, RootCertStore, crypto::ring};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::TlsConnector;

const AUD: &str = "urn:switchyard:operator:tenant.servicebus.windows.net";

pub fn bearer(subject: &str) -> String {
    let mut claims = admin_tls::claims(subject);
    claims["aud"] = AUD.into();
    format!("Authorization: Bearer {}\r\n", admin_tls::sign(claims))
}

pub fn setup(root: &Path) -> TlsConnector {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(root.join("ops.pem"), identity.cert.pem()).unwrap();
    fs::write(root.join("ops-key.pem"), identity.key_pair.serialize_pem()).unwrap();
    let mut policy = admin_tls::policy();
    policy["audience"] = AUD.into();
    for i in 0..60 {
        policy["bindings"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "subject": format!("private-{i}"),
                "scope": format!("amqps://namespace-{i}.example/orders-{i}"),
                "permissions":["manage"]
            }));
    }
    fs::write(root.join("ops.json"), policy.to_string()).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(identity.cert.der().clone()).unwrap();
    TlsConnector::from(Arc::new(
        ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

pub async fn get(
    tls: &TlsConnector,
    address: SocketAddr,
    path: &str,
    headers: &str,
) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let socket = TcpStream::connect(address).await.unwrap();
        let mut stream = tls
            .connect("localhost".try_into().unwrap(), socket)
            .await
            .unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n").as_bytes(),
            )
            .await
            .unwrap();
        let mut raw = String::new();
        stream.take(16384).read_to_string(&mut raw).await.unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        assert!(head.contains("cache-control: no-store"));
        assert!(body.len() <= 8192);
        (
            head.split_whitespace().nth(1).unwrap().parse().unwrap(),
            body.into(),
        )
    })
    .await
    .unwrap()
}
