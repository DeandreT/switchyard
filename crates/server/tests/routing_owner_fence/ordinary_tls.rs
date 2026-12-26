use super::*;
use cluster::consensus::driver::primary::{ORDINARY_FORWARD_ALPN, PreparedOrdinaryVoter};

#[path = "../../../cluster/tests/raft_tls/authority.rs"]
mod authority;
#[path = "../../../cluster/src/consensus/driver/application/protected/tests/endpoints.rs"]
mod endpoints;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_broker_routes_bound_send_and_quorum_reads_across_tls_restart() -> TestResult {
    let directory = Arc::new(TempDir::new()?);
    let raft = endpoints::reserve();
    let forward = endpoints::reserve();
    let addresses = forward.each_ref().map(endpoints::address);
    let namespace = NamespaceName::new("tenant")?;
    let placement = ConsensusIdentity::new(
        "tls-broker".into(),
        "fixed-group".into(),
        namespace.clone(),
        std::array::from_fn(|i| Voter {
            id: i as u64 + 1,
            endpoint: endpoints::address(&raft[i]),
        }),
    )?;
    let ca = authority::Authority::new();
    let queue = EntityPath::new("ordinary")?;
    for (fresh, leader) in [(true, 0), (false, 1)] {
        let clocks = std::array::from_fn(|_| CountingClock::new(1_000));
        let mut bound = Vec::with_capacity(3);
        for (slot, voter) in placement.voters().iter().enumerate() {
            let id = voter.id;
            let options = DriverOptions {
                tick_interval: Some(Duration::from_millis(30)),
                heartbeat_ticks: 1,
                election_ticks: 300,
                ..Default::default()
            };
            let alpn = vec![ORDINARY_FORWARD_ALPN.to_vec()];
            let prepared = PreparedOrdinaryVoter::prepare(
                id,
                ca.tls(&placement, id),
                addresses,
                ca.server(id, authority::voter(id).server_dns, alpn.clone()),
                ca.client(&ca, id, false, alpn),
                options,
                ApplicationLimits::default(),
            )
            .await?;
            let path = directory.path().join(format!("store-{id}"));
            bound.push(
                prepared
                    .bind(clocks[slot].primary(), fresh, || {
                        ConsensusFjallStore::open(path)
                    })
                    .await?,
            );
        }
        let cluster = ReplicatedCluster::run(directory.clone(), placement.clone(), clocks, bound);
        let before = cluster.replicas[leader].driver_status().observed_last;
        cluster.wait_for_leader(leader).await;
        wait_for("current-term barrier and follower leader hints", || {
            cluster.replicas[leader].driver_status().applied > before
                && cluster.replicas.iter().all(|replica| {
                    replica.driver_status().leader_id == placement.voters()[leader].id
                })
        })
        .await;
        let router = cluster.forward_router(2);
        assert_eq!(router.ingress().unwrap().role, Role::Follower);
        let broker = Broker::spawn_replicated(router, Handle::current());
        let handle = broker.handle();
        let admin = AdminService::new(namespace.clone(), handle.clone());
        if fresh {
            admin.create(queue_request("tenant", "ordinary")).await?;
            let binding = handle.bind_entity(namespace.clone(), queue.clone()).await?;
            handle.submit_bound(binding, send_command("one")).await?;
            assert_eq!(cluster.clocks[leader].samples(), cluster.total_samples());
            assert!(cluster.total_samples() > 0);
        }
        let samples = cluster.total_samples();
        let page = admin
            .list(ListEntitiesRequest {
                namespace: "tenant".into(),
                kind: AdminCatalogKind::Queues,
                continuation: None,
                limit: 2,
            })
            .await?;
        assert_eq!(page.entities.len(), 1);
        assert_eq!(page.entities[0].path.as_str(), queue.as_str());
        assert_eq!(
            handle
                .ready_sequences(namespace.clone(), queue.clone(), 8)
                .await?,
            vec![SequenceNumber::new(1)]
        );
        assert_eq!(cluster.total_samples(), samples);
        cluster.sync_followers_to(leader).await;
        stop_broker(broker).await;
        cluster.finish().await;
    }
    Ok(())
}
