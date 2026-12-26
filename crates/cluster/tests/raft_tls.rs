//! Generated local identities only. The same fixed placement is used for
//! the retained owner and the one-frame transport refusal cases.

#![recursion_limit = "256"]

#[path = "raft_tls/ordinary_forward.rs"]
mod ordinary_forward;

#[cfg(feature = "protected-peer-fixture")]
#[path = "raft_tls/protected_replica.rs"]
mod protected_replica;

use std::{sync::Arc, time::Duration};

use auth::{
    ResourceScope,
    policy_admin::transport::PreparedForwardClientTls,
    workload::{PreparedWorkloadTls, WorkloadPolicy},
};
use cluster::{
    consensus::{
        ConsensusIdentity, Voter,
        driver::{
            DriverOptions, Role,
            application::ApplicationLimits,
            primary::{PrimaryClock, PrimaryOwner, PrimaryRouter, ReadQuery, ReadValue},
        },
    },
    transport::{
        FRAME_HEADER_BYTES, FrameCodec, PeerTransport, RAFT_ALPN, RaftTls, TransportError,
        TransportLimits, Usage, VoterPlacement, VoterTrust,
    },
};
use domain::{CommandKind, EntityPath, NamespaceName, Timestamp};
use futures_util::FutureExt;
use raft::eraftpb::{Message, MessageType};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use serde_json::json;
use storage::ConsensusFjallStore;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(20);
const DOMAIN: &str = "raft.internal";
const SCOPE: &str = "amqps://tenant.servicebus.windows.net";

fn deadline() -> Instant {
    Instant::now() + WAIT
}

fn voter(id: u64) -> VoterTrust {
    VoterTrust {
        id,
        server_dns: format!("voter-{id}.{DOMAIN}"),
        principal: format!("spiffe://{DOMAIN}/tenant/voter/{id}"),
    }
}

fn identity() -> ConsensusIdentity {
    let sockets: [_; 3] =
        std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    ConsensusIdentity::new(
        "tls-cluster".into(),
        "tls-group".into(),
        NamespaceName::new("tenant").unwrap(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: sockets[i].local_addr().unwrap(),
        }),
    )
    .unwrap()
}

struct Authority(Certificate, KeyPair);

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().unwrap();
        Self(params.self_signed(&key).unwrap(), key)
    }

    fn leaf(&self, id: u64, dns: Option<String>, expired: bool) -> (String, String) {
        let mut params = CertificateParams::default();
        params
            .subject_alt_names
            .push(SanType::URI(voter(id).principal.try_into().unwrap()));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![if let Some(name) = dns {
            params
                .subject_alt_names
                .push(SanType::DnsName(name.try_into().unwrap()));
            ExtendedKeyUsagePurpose::ServerAuth
        } else {
            ExtendedKeyUsagePurpose::ClientAuth
        }];
        if expired {
            params.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let key = KeyPair::generate().unwrap();
        let leaf = params.signed_by(&key, &self.0, &self.1).unwrap();
        (leaf.pem(), key.serialize_pem())
    }

    fn server(&self, id: u64, dns: String, alpn: Vec<Vec<u8>>) -> PreparedWorkloadTls {
        let bindings = [1, 2, 3, 4].map(|id| {
            json!({
                "principal": voter(id).principal, "scope": SCOPE, "permissions": ["send"]
            })
        });
        let config = json!({
            "version": 1, "trust_domain": DOMAIN, "roots_pem": [self.0.pem()],
            "client_auth": "required", "bindings": bindings
        });
        let policy =
            WorkloadPolicy::from_json(&config.to_string(), ResourceScope::parse(SCOPE).unwrap())
                .unwrap();
        let (cert, key) = self.leaf(id, Some(dns), false);
        PreparedWorkloadTls::new(policy, cert.as_bytes(), key.as_bytes(), alpn, WAIT).unwrap()
    }

    fn client(
        &self,
        issuer: &Self,
        id: u64,
        expired: bool,
        alpn: Vec<Vec<u8>>,
    ) -> PreparedForwardClientTls {
        let (cert, key) = issuer.leaf(id, None, expired);
        PreparedForwardClientTls::new(
            DOMAIN,
            &[self.0.pem().as_bytes()],
            cert.as_bytes(),
            key.as_bytes(),
            alpn,
            WAIT,
        )
        .unwrap()
    }

    fn tls(&self, identity: &ConsensusIdentity, id: u64) -> RaftTls {
        RaftTls::new(
            VoterPlacement::new(identity.clone(), [3, 1, 2].map(voter)).unwrap(),
            self.server(id, voter(id).server_dns, vec![RAFT_ALPN.to_vec()]),
            self.client(self, id, false, vec![RAFT_ALPN.to_vec()]),
        )
        .unwrap()
    }
}

fn clock() -> PrimaryClock {
    PrimaryClock::new(|| Timestamp::from_millis(1000), 500)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_tls_voters_replicate_read_join_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::new();
    let identity = identity();
    let mut bound = Vec::new();
    for id in 1..=3 {
        bound.push(
            PrimaryOwner::bind_tls(
                identity.clone(),
                id,
                DriverOptions {
                    election_ticks: 300,
                    ..Default::default()
                },
                ApplicationLimits::default(),
                clock(),
                true,
                ca.tls(&identity, id),
                || ConsensusFjallStore::open(dir.path().join(format!("store-{id}"))),
            )
            .await
            .unwrap(),
        );
    }
    let queue = EntityPath::new("orders").unwrap();
    let mut index = 0;
    for leader in [0, 1] {
        let replicas = std::array::from_fn(|i| bound[i].1.clone());
        let router = PrimaryRouter::new(identity.clone(), replicas.clone(), 3).unwrap();
        let tasks: Vec<_> = bound
            .drain(..)
            .enumerate()
            .map(|(i, (mut owner, _))| {
                tokio::spawn(async move {
                    let report = owner.run().await;
                    assert_eq!((report.panics, report.cancelled), (0, 0));
                    if leader == 1 && i == 0 {
                        assert!(report.refused > 0, "reopened listener accepted plaintext");
                    }
                    assert!(owner.error().is_none(), "{:?}", owner.error());
                    owner.into_closed().ok().unwrap()
                })
            })
            .collect();
        let result = std::panic::AssertUnwindSafe(timeout(WAIT, async {
            if leader == 1 {
                let mut socket = TcpStream::connect(identity.voters()[0].endpoint)
                    .await
                    .unwrap();
                let frame = FrameCodec::new(identity.clone(), 2, TransportLimits::default())
                    .unwrap()
                    .encode(&heartbeat(2, 1))
                    .unwrap();
                socket.write_all(&frame).await.unwrap();
                let _ = socket.read_u8().await;
            }
            let before = replicas[leader].driver_status().observed_last;
            replicas[leader].campaign().unwrap().wait().await.unwrap();
            loop {
                let s = replicas[leader].driver_status();
                if s.role == Role::Leader && s.applied > before && s.applied == s.observed_last {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
            if leader == 0 {
                index = router
                    .propose(
                        identity.namespace(),
                        queue.clone(),
                        CommandKind::CreateQueue {
                            config: Default::default(),
                        },
                        deadline(),
                    )
                    .await
                    .unwrap()
                    .raft_index;
            }
            // The default pool has one original. A receipt can wake its
            // borrower before the owner releases that credit. Observe both
            // release and replication before admitting the one quorum read.
            while replicas.iter().any(|replica| {
                let status = replica.status();
                status.originals != 0 || status.applied_raft < index
            }) {
                sleep(Duration::from_millis(5)).await;
            }
            let read = router
                .read(
                    identity.namespace(),
                    ReadQuery::BindEntity(queue.clone()),
                    deadline(),
                )
                .await
                .unwrap();
            assert!(read.read_index >= index && read.applied_index >= read.read_index);
            assert!(matches!(read.value, ReadValue::Binding(_)));
        }))
        .catch_unwind()
        .await;
        for replica in replicas {
            replica.retire();
        }
        let mut closed = Vec::new();
        for task in tasks {
            closed.push(timeout(WAIT, task).await.unwrap().unwrap());
        }
        match result {
            Ok(timed) => timed.unwrap(),
            Err(payload) => std::panic::resume_unwind(payload),
        }
        if leader == 0 {
            for owner in closed {
                bound.push(owner.reopen().await.unwrap());
            }
        }
    }
}

#[tokio::test]
async fn placement_and_local_key_mismatches_fail_before_store_open() {
    let identity = identity();
    for invalid in [
        voter(1),
        voter(4),
        VoterTrust {
            principal: voter(2).principal,
            ..voter(3)
        },
        VoterTrust {
            server_dns: voter(2).server_dns,
            ..voter(3)
        },
    ] {
        assert!(VoterPlacement::new(identity.clone(), [voter(1), voter(2), invalid]).is_err());
    }
    let ca = Authority::new();
    for invalid in [
        VoterTrust {
            principal: "spiffe://wrong/peer".into(),
            ..voter(3)
        },
        VoterTrust {
            server_dns: "127.0.0.1".into(),
            ..voter(3)
        },
    ] {
        assert!(
            RaftTls::new(
                VoterPlacement::new(identity.clone(), [voter(1), voter(2), invalid]).unwrap(),
                ca.server(1, voter(1).server_dns, vec![RAFT_ALPN.to_vec()]),
                ca.client(&ca, 1, false, vec![RAFT_ALPN.to_vec()]),
            )
            .is_err()
        );
    }
    let wrong_client = RaftTls::new(
        VoterPlacement::new(identity.clone(), [1, 2, 3].map(voter)).unwrap(),
        ca.server(1, voter(1).server_dns, vec![RAFT_ALPN.to_vec()]),
        ca.client(&ca, 2, false, vec![RAFT_ALPN.to_vec()]),
    )
    .unwrap();
    let foreign = ConsensusIdentity::new(
        "other".into(),
        "tls-group".into(),
        identity.namespace().clone(),
        identity.voters().clone(),
    )
    .unwrap();
    for tls in [wrong_client, ca.tls(&identity, 2), ca.tls(&foreign, 1)] {
        assert!(
            PrimaryOwner::bind_tls::<ConsensusFjallStore>(
                identity.clone(),
                1,
                DriverOptions::default(),
                ApplicationLimits::default(),
                clock(),
                true,
                tls,
                || panic!("opened storage before validation")
            )
            .await
            .is_err()
        );
    }
}

fn heartbeat(from: u64, to: u64) -> Message {
    Message {
        msg_type: MessageType::MsgHeartbeat,
        from,
        to,
        term: 1,
        ..Default::default()
    }
}

async fn no_dispatch(_: Message) -> Result<(), TransportError> {
    panic!("unauthorized dispatch")
}

#[tokio::test]
async fn refuse_unauthorized_clients_before_dispatch_and_join_stalled_handshakes() {
    let ca = Authority::new();
    let identity = identity();
    let address = identity.voters()[0].endpoint;
    let limits = TransportLimits {
        io_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let (mut transport, sender) = PeerTransport::bind_tls(
        identity.clone(),
        1,
        limits.clone(),
        ca.tls(&identity, 1),
        no_dispatch,
    )
    .await
    .unwrap();
    let mut updates = sender.subscribe();
    let owner = tokio::spawn(async move { transport.serve().await });
    let frame = |from, to| {
        FrameCodec::new(identity.clone(), from, limits.clone())
            .unwrap()
            .encode(&heartbeat(from, to))
            .unwrap()
    };
    let server = voter(1);
    timeout(WAIT, async {
        let mut plain = TcpStream::connect(address).await.unwrap();
        plain.write_all(&frame(2, 1)).await.unwrap();
        drop(plain);
        let mut partial = TcpStream::connect(address).await.unwrap();
        partial.write_all(&[22, 3]).await.unwrap();
        drop(partial);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.0.der().clone()).unwrap();
        let mut anonymous = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        anonymous.alpn_protocols = vec![RAFT_ALPN.to_vec()];
        let _ = tokio_rustls::TlsConnector::from(Arc::new(anonymous))
            .connect(
                server.server_dns.clone().try_into().unwrap(),
                TcpStream::connect(address).await.unwrap(),
            )
            .await;
        for client in [
            ca.client(&Authority::new(), 2, false, vec![RAFT_ALPN.to_vec()]),
            ca.client(&ca, 2, true, vec![RAFT_ALPN.to_vec()]),
            ca.client(&ca, 4, false, vec![RAFT_ALPN.to_vec()]),
            ca.client(&ca, 2, false, vec![b"other".to_vec()]),
            ca.client(&ca, 2, false, vec![]),
        ] {
            if let Ok(mut stream) = client
                .connect_before(
                    TcpStream::connect(address).await.unwrap(),
                    &server.server_dns,
                    &server.principal,
                    deadline(),
                )
                .await
            {
                let _ = stream.write_all(&frame(2, 1)).await;
                let _ = stream.flush().await;
            }
        }
        updates.wait_for(|s| s.report.joined == 8).await.unwrap();
        // Keep the socket open and withhold the body: both mismatches must
        // be refused at the header, without waiting for the I/O deadline.
        for (joined, bad) in [(9, frame(3, 1)), (10, frame(2, 3))] {
            let mut stream = ca
                .client(&ca, 2, false, vec![RAFT_ALPN.to_vec()])
                .connect_before(
                    TcpStream::connect(address).await.unwrap(),
                    &server.server_dns,
                    &server.principal,
                    deadline(),
                )
                .await
                .unwrap();
            stream.write_all(&bad[..FRAME_HEADER_BYTES]).await.unwrap();
            stream.flush().await.unwrap();
            updates
                .wait_for(|s| s.report.joined == joined)
                .await
                .unwrap();
        }
        assert_eq!(sender.status().report.refused, 10);
        let _idle = TcpStream::connect(address).await.unwrap();
        updates
            .wait_for(|s| s.report.deadlines == 1 && s.global.connections == 0)
            .await
            .unwrap();
        let _stall = TcpStream::connect(address).await.unwrap();
        updates
            .wait_for(|s| s.global.connections == 1 && s.report.joined == 11 && s.global.bytes > 0)
            .await
            .unwrap();
        sender.retire();
    })
    .await
    .unwrap();
    let report = timeout(WAIT, owner).await.unwrap().unwrap();
    assert_eq!(
        (report.joined, report.dispatched, report.panics),
        (12, 0, 0)
    );
    assert_eq!(sender.status().global, Usage::default());
}

#[tokio::test]
async fn dial_checks_server_dns_principal_and_negotiated_alpn_before_writing() {
    let ca = Authority::new();
    let identity = identity();
    let listener = TcpListener::bind(identity.voters()[1].endpoint)
        .await
        .unwrap();
    let (mut transport, sender) = PeerTransport::bind_tls(
        identity.clone(),
        1,
        TransportLimits::default(),
        ca.tls(&identity, 1),
        no_dispatch,
    )
    .await
    .unwrap();
    let owner = tokio::spawn(async move { transport.serve().await });
    for server in [
        ca.server(2, voter(3).server_dns, vec![RAFT_ALPN.to_vec()]),
        ca.server(3, voter(2).server_dns, vec![RAFT_ALPN.to_vec()]),
        ca.server(2, voter(2).server_dns, vec![]),
    ] {
        let mut receipt = sender.try_send(heartbeat(1, 2)).unwrap();
        let (socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        let result = server.accept_before(socket, deadline()).await;
        assert!(matches!(
            timeout(WAIT, receipt.wait()).await.unwrap(),
            Err(TransportError::Tls)
        ));
        if let Ok(mut stream) = result {
            assert!(timeout(WAIT, stream.read_u8()).await.unwrap().is_err());
        }
    }
    let mut receipt = sender.try_send(heartbeat(1, 2)).unwrap();
    let (mut plain, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    assert_eq!(timeout(WAIT, plain.read_u8()).await.unwrap().unwrap(), 22);
    drop(plain);
    assert!(timeout(WAIT, receipt.wait()).await.unwrap().is_err());
    sender.retire();
    let report = timeout(WAIT, owner).await.unwrap().unwrap();
    assert_eq!((report.joined, report.written, report.panics), (4, 0, 0));
    assert_eq!(sender.status().global, Usage::default());
}
