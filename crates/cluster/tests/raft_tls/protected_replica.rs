//! Exercise the library's own listener binds, without the unit-test sockets.
use super::*;
use cluster::consensus::driver::application::protected::{
    RotatingProviderVoterStore,
    replica::{Owner, VoterInput, bootstrap, restart},
};
use domain::index_encoding::IndexSecret;
use std::collections::BTreeMap;
use storage::encryption::{FixtureKeyOperations, WrappingKey};

#[path = "../../src/consensus/driver/application/protected/tests/endpoints.rs"]
mod endpoints;

async fn drain<const N: usize>(owners: [Owner; N]) {
    for (mut owner, replica) in owners {
        let drive = async {
            replica.tick().unwrap().wait().await.unwrap();
            replica.retire();
        };
        let (report, ()) = tokio::join!(owner.run(), drive);
        assert_eq!(
            (report.panics, report.cancelled, report.listener_errors),
            (0, 0, 0)
        );
        owner.finish().await;
        assert!(owner.error().is_none());
        assert!(replica.driver_status().finished);
    }
}

#[tokio::test]
async fn protected_voters_bind_and_reopen_a_retained_majority() {
    let leases = endpoints::reserve();
    let ids = [1, 2, 3];
    let identity = ConsensusIdentity::new(
        "protected-tls".into(),
        "retained".into(),
        NamespaceName::new("tenant").unwrap(),
        std::array::from_fn(|i| Voter {
            id: ids[i],
            endpoint: endpoints::address(&leases[i]),
        }),
    )
    .unwrap();
    let placement = VoterPlacement::new(identity, ids.map(voter)).unwrap();
    let entity = EntityPath::new("orders").unwrap();
    let ca = Authority::new();
    let roots = ids.map(|_| tempfile::tempdir().unwrap());
    let paths = roots
        .each_ref()
        .map(|root| root.path().canonicalize().unwrap());
    let keys = ids.map(|_| BTreeMap::from([(2, WrappingKey::generate(2).unwrap())]));
    let operations = keys.each_ref().map(FixtureKeyOperations);
    let index = Arc::new(IndexSecret::generate(7).unwrap());
    let voters = ids.map(|id| {
        (
            ca.server(id, voter(id).server_dns, vec![RAFT_ALPN.to_vec()]),
            ca.client(&ca, id, false, vec![RAFT_ALPN.to_vec()]),
        )
    });
    let input = |i: usize| VoterInput {
        id: ids[i],
        store: RotatingProviderVoterStore {
            path: &paths[i],
            active: 2,
            operations: &operations[i],
            index: index.clone(),
        },
        server: voters[i].0.clone(),
        client: voters[i].1.clone(),
    };
    timeout(WAIT, async {
        let all = bootstrap(placement.clone(), entity.clone(), [0, 1, 2].map(input))
            .await
            .unwrap();
        drain(all).await;
        let pair = restart(placement, entity, [0, 2].map(input)).await.unwrap();
        assert_eq!(pair.each_ref().map(|(_, replica)| replica.id()), [1, 3]);
        drain(pair).await;
    })
    .await
    .unwrap();
    drop(leases);
}
