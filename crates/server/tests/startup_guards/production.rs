use super::*;
use serde_json::{Value, json};
use storage::{ConsensusBackend, ConsensusFjallStore, WriteBatch};

const UNAVAILABLE: &str = "production replication unavailable: protected storage owner and authenticated peer transport are not integrated";

struct Production {
    fixture: StartupFixture,
    peers: [TcpListener; 6],
    placement: PathBuf,
    policy: PathBuf,
}

impl Production {
    fn new() -> Result<Self, Box<dyn Error>> {
        let fixture = StartupFixture::new()?;
        let placement = fixture._directory.path().join("placement.json");
        let policy = fixture._directory.path().join("policy.json");
        let mut jwt = admin_tls::policy();
        jwt["bindings"] = json!([{"subject":"sender","scope":format!("{}/orders", admin_tls::ROOT),"permissions":["send"]}]);
        fs::write(&policy, serde_json::to_vec(&jwt)?)?;
        let peers = [
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
        ];
        let setup = Self {
            fixture,
            peers,
            placement,
            policy,
        };
        setup.write(&setup.manifest())?;
        Ok(setup)
    }

    fn manifest(&self) -> Value {
        let mut manifest = self.legacy();
        for (index, voter) in manifest["voters"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            let id = voter["id"].as_u64().unwrap();
            voter["forward"] = json!(self.peers[3 + index].local_addr().unwrap());
            voter["server_dns"] = json!(format!("node{id}.example"));
            voter["principal"] = json!(format!("spiffe://example/node/{id}"));
        }
        manifest
    }

    fn legacy(&self) -> Value {
        let addresses = self
            .peers
            .each_ref()
            .map(|socket| socket.local_addr().unwrap());
        json!({
            "cluster":"test", "group":"orders", "local":2, "startup":"bootstrap",
            "voters":[
                {"id":2,"raft":addresses[0]},
                {"id":1,"raft":addresses[1]},
                {"id":3,"raft":addresses[2]}
            ]
        })
    }

    fn write(&self, manifest: &Value) -> io::Result<()> {
        fs::write(&self.placement, serde_json::to_vec(manifest)?)
    }

    fn refuse(
        &self,
        changes: &[(&str, Option<&str>)],
        expected: &str,
    ) -> Result<(), Box<dyn Error>> {
        let fixture = &self.fixture;
        let listen = fixture.occupied_listener.local_addr()?.to_string();
        let mut flags = std::collections::BTreeMap::from([
            ("--mode", "production"),
            ("--production-replication", self.placement.to_str().unwrap()),
            ("--namespace", "tenant"),
            ("--voters", "3"),
            ("--listen", listen.as_str()),
            ("--storage", "fjall"),
            ("--data-dir", fixture.data_directory.to_str().unwrap()),
            ("--tls-certificate", fixture.certificate.to_str().unwrap()),
            ("--tls-private-key", fixture.private_key.to_str().unwrap()),
            ("--jwt-policy-file", self.policy.to_str().unwrap()),
        ]);
        for &(flag, value) in changes {
            if let Some(value) = value {
                flags.insert(flag, value);
            } else {
                flags.remove(flag);
            }
        }
        let existed = fixture.data_directory.exists();
        let output = bounded_output(
            Command::new(env!("CARGO_BIN_EXE_switchyard"))
                .args(flags.into_iter().flat_map(|(key, value)| [key, value]))
                .env("RUST_LOG", "info")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        )?;
        assert!(!String::from_utf8_lossy(&output.stdout).contains("configuration is valid"));
        for stream in [&output.stdout, &output.stderr] {
            let text = String::from_utf8_lossy(stream);
            for sensitive in [
                "peer-private",
                "-----BEGIN",
                "spiffe://",
                "node2.example",
                "sentinel-secret",
            ] {
                assert!(
                    !text.contains(sensitive),
                    "peer input exposed in CLI output"
                );
            }
        }
        assert_refused_before_listen(output, expected)?;
        assert_eq!(fixture.data_directory.exists(), existed);
        Ok(())
    }
}

const INVALID_TLS: &str = "invalid local peer TLS credentials";

impl Production {
    fn pair(&self, protocol: &str) -> Result<Value, Box<dyn Error>> {
        use rcgen::{
            BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
            KeyUsagePurpose, SanType,
        };
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let issuer = KeyPair::generate()?;
        let ca = ca.self_signed(&issuer)?;
        let save = |field: &str, data: String| -> io::Result<String> {
            let name = format!("peer-private-{protocol}-{field}");
            fs::write(self.fixture._directory.path().join(&name), data)?;
            Ok(name)
        };
        let bindings = [1, 2, 3].map(|id| {
            json!({
                "principal":format!("spiffe://example/node/{id}"),
                "scope":format!("{}/orders", admin_tls::ROOT), "permissions":["send"]
            })
        });
        let policy = json!({
            "version":1, "trust_domain":"example", "roots_pem":[ca.pem()],
            "client_auth":"required", "bindings":bindings
        });
        let mut files = json!({
            "server_policy":save("policy", policy.to_string())?,
            "client_root":save("root", ca.pem())?,
            "client_domain":save("domain", "example\n".into())?
        });
        for id in [1, 2] {
            for role in ["server", "client"] {
                let mut leaf = CertificateParams::default();
                leaf.subject_alt_names.push(SanType::URI(
                    format!("spiffe://example/node/{id}").try_into().unwrap(),
                ));
                leaf.key_usages = vec![KeyUsagePurpose::DigitalSignature];
                leaf.extended_key_usages = vec![if role == "server" {
                    leaf.subject_alt_names.push(SanType::DnsName(
                        format!("node{id}.example").try_into().unwrap(),
                    ));
                    ExtendedKeyUsagePurpose::ServerAuth
                } else {
                    ExtendedKeyUsagePurpose::ClientAuth
                }];
                let key = KeyPair::generate()?;
                let cert = leaf.signed_by(&key, &ca, &issuer)?;
                for (kind, data) in [("chain", cert.pem()), ("key", key.serialize_pem())] {
                    let name = save(&format!("{role}-{kind}-{id}"), data)?;
                    if id == 2 {
                        files[format!("{role}_{kind}")] = json!(name);
                    }
                }
            }
        }
        Ok(files)
    }

    fn with_credentials(&self) -> Result<Value, Box<dyn Error>> {
        let mut manifest = self.manifest();
        manifest["peer_tls"] = json!({"raft":self.pair("raft")?, "forward":self.pair("forward")?});
        Ok(manifest)
    }
}

#[test]
fn both_peer_pairs_are_checked_before_bootstrap_and_reopen() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    let mut manifest = setup.with_credentials()?;
    let directory = &setup.fixture.data_directory;
    let mut store = None;
    for intent in ["bootstrap", "reopen"] {
        if intent == "reopen" {
            let mut held = ConsensusFjallStore::open(directory)?;
            held.apply(WriteBatch::default().put(b"sentinel".to_vec(), b"retained".to_vec()))?;
            store = Some(held);
        }
        manifest["startup"] = json!(intent);
        setup.write(&manifest)?;
        // All seven listeners stay occupied. Reopen also holds the exclusive store lock.
        setup.refuse(&[], UNAVAILABLE)?;
        for protocol in ["raft", "forward"] {
            for role in ["server", "client"] {
                let mut wrong = manifest.clone();
                for kind in ["chain", "key"] {
                    wrong["peer_tls"][protocol][format!("{role}_{kind}")] =
                        json!(format!("peer-private-{protocol}-{role}-{kind}-1"));
                }
                setup.write(&wrong)?;
                setup.refuse(&[], INVALID_TLS)?;
            }
            let mut wrong = manifest.clone();
            let other = if protocol == "raft" {
                "forward"
            } else {
                "raft"
            };
            wrong["peer_tls"][protocol]["client_root"] =
                manifest["peer_tls"][other]["client_root"].clone();
            setup.write(&wrong)?;
            setup.refuse(&[], INVALID_TLS)?;
        }
        if store.is_none() {
            assert!(!directory.exists());
        }
    }
    drop(store);
    assert_eq!(
        ConsensusFjallStore::reopen(directory)?.scan_from(b"", b"", 64)?,
        vec![(b"sentinel".to_vec(), b"retained".to_vec())]
    );
    Ok(())
}

#[test]
fn peer_files_are_explicit_bounded_and_independent_of_amqp() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    let valid = setup.with_credentials()?;
    let mut legacy = setup.legacy();
    legacy["peer_tls"] = valid["peer_tls"].clone();
    setup.write(&legacy)?;
    setup.refuse(&[], "requires complete voter placement")?;
    for pointer in [
        "/peer_tls",
        "/peer_tls/raft",
        "/peer_tls/forward/client_domain",
    ] {
        let mut bad = valid.clone();
        *bad.pointer_mut(pointer).unwrap() = Value::Null;
        setup.write(&bad)?;
        setup.refuse(&[], "expected fixed-three")?;
    }
    for protocol in ["raft", "forward"] {
        let mut bad = valid.clone();
        bad["peer_tls"].as_object_mut().unwrap().remove(protocol);
        setup.write(&bad)?;
        setup.refuse(&[], "expected fixed-three")?;
        for field in valid["peer_tls"][protocol].as_object().unwrap().keys() {
            let mut bad = valid.clone();
            bad["peer_tls"][protocol]
                .as_object_mut()
                .unwrap()
                .remove(field);
            setup.write(&bad)?;
            setup.refuse(&[], "expected fixed-three")?;
        }
    }
    let duplicate = valid.to_string().replacen(
        r#""client_key":"#,
        r#""client_key":"sentinel-secret","client_key":"#,
        1,
    );
    fs::write(&setup.placement, duplicate)?;
    setup.refuse(&[], "expected fixed-three")?;
    let root = setup.fixture._directory.path();
    fs::write(root.join("peer-private-large"), vec![b' '; 32 * 1024 + 1])?;
    fs::write(root.join("peer-private-invalid"), "sentinel-secret")?;
    for name in [
        "",
        "../peer-private",
        "peer-private-missing",
        "peer-private-large",
        "peer-private-invalid",
        "-----BEGIN PRIVATE KEY-----\nsentinel-secret",
    ] {
        let mut bad = valid.clone();
        bad["peer_tls"]["forward"]["client_key"] = json!(name);
        setup.write(&bad)?;
        setup.refuse(&[], INVALID_TLS)?;
    }
    setup.write(&valid)?;
    let cert = root.join("peer-private-raft-server-chain-2");
    let key = root.join("peer-private-raft-server-key-2");
    setup.refuse(
        &[
            ("--tls-certificate", cert.to_str()),
            ("--tls-private-key", key.to_str()),
        ],
        INVALID_TLS,
    )?;
    Ok(())
}

#[test]
fn both_peer_policies_require_scoped_explicit_voter_bindings() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    let valid = setup.with_credentials()?;
    setup.write(&valid)?;
    for protocol in ["raft", "forward"] {
        let path = setup.fixture._directory.path().join(
            valid["peer_tls"][protocol]["server_policy"]
                .as_str()
                .unwrap(),
        );
        let policy: Value = serde_json::from_slice(&fs::read(&path)?)?;
        for (pointer, value) in [
            ("/client_auth", json!("optional")),
            (
                "/bindings/0/scope",
                json!("amqps://other.servicebus.windows.net"),
            ),
            ("/bindings/2/permissions", json!([])),
            ("/bindings/0/principal", json!("spiffe://example/node/99")),
            ("/trust_domain", json!("other")),
        ] {
            let mut bad = policy.clone();
            *bad.pointer_mut(pointer).unwrap() = value;
            fs::write(&path, bad.to_string())?;
            setup.refuse(&[], INVALID_TLS)?;
        }
        let mut absent = policy.clone();
        absent.as_object_mut().unwrap().remove("client_auth");
        fs::write(&path, absent.to_string())?;
        setup.refuse(&[], INVALID_TLS)?;
        fs::write(path, policy.to_string())?;
    }
    setup.refuse(&[], UNAVAILABLE)?;
    Ok(())
}

#[test]
fn placement_refuses_incomplete_or_ambiguous_identity_before_any_bind() -> Result<(), Box<dyn Error>>
{
    let setup = Production::new()?;
    setup.refuse(&[], UNAVAILABLE)?;
    setup.write(&setup.legacy())?;
    setup.refuse(&[], UNAVAILABLE)?;
    let valid = setup.manifest();
    for (pointer, value, expected) in [
        ("/local", json!(4), "local voter"),
        ("/group", json!(""), "invalid cluster"),
        ("/voters", json!([]), "expected fixed-three"),
        ("/voters/0/id", json!(1), "voter IDs"),
        ("/voters/1/id", json!(0), "voter IDs"),
        (
            "/voters/2/raft",
            valid["voters"][0]["raft"].clone(),
            "Raft endpoints",
        ),
        (
            "/voters/2/raft",
            json!(setup.fixture.occupied_listener.local_addr()?),
            "separate from peer",
        ),
        ("/voters/1/raft", json!("0.0.0.0:7777"), "concrete unicast"),
        ("/voters/1/raft", json!("127.0.0.1:0"), "concrete unicast"),
        (
            "/voters/0/forward",
            valid["voters"][1]["forward"].clone(),
            "must be distinct",
        ),
        (
            "/voters/0/forward",
            valid["voters"][0]["raft"].clone(),
            "must be distinct",
        ),
        (
            "/voters/0/forward",
            valid["voters"][2]["raft"].clone(),
            "must be distinct",
        ),
        (
            "/voters/2/forward",
            json!(setup.fixture.occupied_listener.local_addr()?),
            "separate from peer",
        ),
        (
            "/voters/1/forward",
            json!(format!("0.0.0.0:{}", setup.peers[0].local_addr()?.port())),
            "concrete unicast",
        ),
        ("/voters/1/forward", json!("[::]:7777"), "concrete unicast"),
        (
            "/voters/1/forward",
            json!("[::ffff:127.0.0.1]:7777"),
            "concrete unicast",
        ),
        (
            "/voters/1/forward",
            json!("255.255.255.255:7777"),
            "concrete unicast",
        ),
        (
            "/voters/1/forward",
            json!("127.0.0.1:0"),
            "concrete unicast",
        ),
        (
            "/voters/1/forward",
            json!("localhost:7777"),
            "expected fixed-three",
        ),
        (
            "/voters/0/server_dns",
            json!("node1.example"),
            "must be unique",
        ),
        (
            "/voters/0/server_dns",
            json!("NODE1.example"),
            "invalid voter",
        ),
        (
            "/voters/0/server_dns",
            json!("bad..example"),
            "invalid voter",
        ),
        ("/voters/0/server_dns", json!("127.0.0.1"), "invalid voter"),
        (
            "/voters/0/principal",
            valid["voters"][2]["principal"].clone(),
            "must be unique",
        ),
        (
            "/voters/0/principal",
            json!("spiffe://example/../node"),
            "invalid voter",
        ),
        ("/voters/0/principal", json!(""), "invalid voter"),
        (
            "/voters/1/raft",
            json!("not an address"),
            "expected fixed-three",
        ),
        ("/startup", json!("auto"), "expected fixed-three"),
        (
            "/startup",
            json!({"bootstrap":null}),
            "expected fixed-three",
        ),
        ("/startup", json!("reopen"), "requires a populated"),
    ] {
        let mut placement = valid.clone();
        *placement.pointer_mut(pointer).unwrap() = value;
        setup.write(&placement)?;
        setup.refuse(&[], expected)?;
    }
    let mut missing = valid.clone();
    missing.as_object_mut().unwrap().remove("startup");
    setup.write(&missing)?;
    setup.refuse(&[], "expected fixed-three")?;
    for field in ["id", "raft", "forward", "server_dns", "principal"] {
        let mut partial = valid.clone();
        partial["voters"][1].as_object_mut().unwrap().remove(field);
        setup.write(&partial)?;
        setup.refuse(&[], "expected fixed-three")?;
    }
    let mut mixed = valid.clone();
    mixed["voters"][2] = setup.legacy()["voters"][2].clone();
    setup.write(&mixed)?;
    setup.refuse(&[], "expected fixed-three")?;
    let mut partial = setup.legacy();
    partial["voters"][0]["forward"] = valid["voters"][0]["forward"].clone();
    setup.write(&partial)?;
    setup.refuse(&[], "expected fixed-three")?;
    partial["voters"][0]["forward"] = Value::Null;
    setup.write(&partial)?;
    setup.refuse(&[], "expected fixed-three")?;
    setup.write(&valid)?;
    let wildcard = format!("0.0.0.0:{}", setup.peers[4].local_addr()?.port());
    setup.refuse(&[("--listen", Some(&wildcard))], "concrete unicast")?;
    let duplicate = setup
        .manifest()
        .to_string()
        .replacen('{', r#"{"startup":"reopen","#, 1);
    fs::write(&setup.placement, duplicate)?;
    setup.refuse(&[], "expected fixed-three")?;
    let duplicate = valid.to_string().replacen(
        r#""forward":"#,
        r#""forward":"127.0.0.1:9000","forward":"#,
        1,
    );
    fs::write(&setup.placement, duplicate)?;
    setup.refuse(&[], "expected fixed-three")?;
    fs::write(&setup.placement, [b' '; 4097])?;
    setup.refuse(&[], "placement exceeds")?;
    Ok(())
}

#[test]
fn production_requires_durable_storage_and_scoped_tls_clients() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    for (flag, value, expected) in [
        ("--mode", Some("development"), "requires production mode"),
        ("--voters", Some("5"), "requires --voters 3"),
        ("--storage", Some("memory"), "in-memory storage"),
        ("--data-dir", None, "needs a data directory"),
        ("--transport", Some("amqp-websockets"), "only AMQP TCP"),
        ("--admin-listen", Some("127.0.0.1:8443"), "only AMQP TCP"),
        ("--atom-jwt-policy-file", Some("unused"), "only AMQP TCP"),
        ("--shared-access-key-name", Some("root"), "only AMQP TCP"),
        ("--namespace", Some("tenant..invalid"), "invalid namespace"),
        ("--namespace", Some("other"), "JWT bindings"),
        ("--tls-private-key", None, "TLS configuration requires both"),
        ("--jwt-policy-file", None, "requires --jwt-policy-file"),
    ] {
        setup.refuse(&[(flag, value)], expected)?;
    }
    setup.refuse(
        &[("--tls-certificate", None), ("--tls-private-key", None)],
        "requires a TLS certificate",
    )?;
    setup.refuse(
        &[(
            "--tls-certificate",
            setup.fixture.shared_access_key.to_str(),
        )],
        "contains no certificates",
    )?;
    fs::write(&setup.policy, serde_json::to_vec(&admin_tls::policy())?)?;
    setup.refuse(&[], "JWT bindings")?;
    fs::write(&setup.policy, "invalid policy")?;
    setup.refuse(&[], "policy file is invalid")?;
    Ok(())
}

#[test]
#[cfg(feature = "workload-tls")]
fn production_rejects_client_workload_policies_before_listening() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    for flag in [
        "--amqp-workload-policy-file",
        "--admin-workload-policy-file",
        "--atom-workload-policy-file",
    ] {
        setup.refuse(
            &[(flag, Some("unused"))],
            "workload policies are unsupported",
        )?;
    }
    Ok(())
}

#[test]
fn bootstrap_leaves_an_empty_directory_empty() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    let directory = &setup.fixture.data_directory;
    fs::create_dir(directory)?;
    setup.refuse(&[], UNAVAILABLE)?;
    assert!(fs::read_dir(directory)?.next().is_none());
    let mut placement = setup.manifest();
    placement["voters"][0]["principal"] = json!("not a principal");
    setup.write(&placement)?;
    setup.refuse(&[], "invalid voter")?;
    assert!(fs::read_dir(directory)?.next().is_none());
    Ok(())
}

#[test]
fn neither_intent_opens_or_changes_a_populated_voter() -> Result<(), Box<dyn Error>> {
    let setup = Production::new()?;
    let directory = &setup.fixture.data_directory;
    // Keep the exclusive store lock throughout: even a recovery open would fail.
    let mut store = ConsensusFjallStore::open(directory)?;
    store.apply(WriteBatch::default().put(b"sentinel".to_vec(), b"retained".to_vec()))?;
    let before = store.scan_from(b"", b"", 64)?;
    setup.refuse(&[], "bootstrap requires an absent or empty")?;
    let mut placement = setup.manifest();
    placement["startup"] = json!("reopen");
    setup.write(&placement)?;
    setup.refuse(&[], UNAVAILABLE)?;
    placement["voters"][0]["forward"] = placement["voters"][1]["raft"].clone();
    setup.write(&placement)?;
    setup.refuse(&[], "must be distinct")?;
    placement["voters"] = setup.legacy()["voters"].clone();
    setup.write(&placement)?;
    setup.refuse(&[], UNAVAILABLE)?;
    drop(store);
    assert_eq!(
        ConsensusFjallStore::reopen(directory)?.scan_from(b"", b"", 64)?,
        before
    );
    Ok(())
}
