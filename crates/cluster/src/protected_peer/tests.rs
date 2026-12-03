use super::*;
use crate::consensus::Voter;
use domain::{
    Command, CommandKind, CommandOutcome, DurableProposal, EntityPath, IndexedApplyOutcome,
    NamespaceName, QueueConfig, SessionId, Timestamp, index_encoding::IndexSecret,
};
use std::sync::Arc;
use storage::encryption::WrappingKey;

struct Fixture {
    root: tempfile::TempDir,
    namespace: NamespaceName,
    identity: ConsensusIdentity,
    index: Arc<IndexSecret>,
    wrapping: [WrappingKey; VOTERS],
    links: [LinkKey; VOTERS],
}

impl Fixture {
    fn new() -> Self {
        let namespace = NamespaceName::new("fixture").unwrap();
        let identity = ConsensusIdentity::new(
            "local".into(),
            "protected".into(),
            namespace.clone(),
            std::array::from_fn(|i| Voter {
                id: (i + 1) as u64,
                endpoint: ([127, 0, 0, 1], 15101 + i as u16).into(),
            }),
        )
        .unwrap();
        Self {
            root: tempfile::tempdir().unwrap(),
            namespace,
            identity,
            index: Arc::new(IndexSecret::generate(1).unwrap()),
            wrapping: std::array::from_fn(|_| WrappingKey::generate(1).unwrap()),
            links: std::array::from_fn(|_| LinkKey::generate().unwrap()),
        }
    }

    fn topology(&self) -> LinkKeys<'_> {
        [
            [None, Some(&self.links[0]), Some(&self.links[1])],
            [Some(&self.links[0]), None, Some(&self.links[2])],
            [Some(&self.links[1]), Some(&self.links[2]), None],
        ]
    }

    fn owner(&self, id: u64, index: Arc<IndexSecret>) -> ProtectedApplication {
        ProtectedApplication::create(
            &self.root.path().join(format!("voter-{id}")),
            self.identity.clone(),
            id,
            EntityPath::new("orders").unwrap(),
            &self.wrapping[id as usize - 1],
            index,
        )
        .unwrap()
    }

    fn original(&self, tick: u64, kind: CommandKind) -> Vec<u8> {
        DurableProposal::unbound(Command::new(
            self.namespace.clone(),
            EntityPath::new("orders").unwrap(),
            Timestamp::from_millis(tick),
            kind,
        ))
        .encode()
        .unwrap()
    }

    fn create(&self) -> Vec<u8> {
        self.original(
            1,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_session: true,
                    requires_duplicate_detection: true,
                    ..QueueConfig::default()
                },
            },
        )
    }
}

#[test]
fn all_peers_authenticate_before_exact_originals_cross_both_directions() {
    let fixture = Fixture::new();
    let [mut a, mut b, mut c] =
        std::array::from_fn(|i| fixture.owner((i + 1) as u64, fixture.index.clone()));
    let create = fixture.create();
    let context = b"fixture independent context";
    a.persist_local_original(&create, context).unwrap();
    {
        let mut group = ProtectedPeers::admit(
            &fixture.identity,
            [&mut a, &mut b, &mut c],
            fixture.topology(),
        )
        .unwrap();
        assert_eq!(group.exchange(1, 2, 1).unwrap(), 1);
        assert_eq!(group.exchange(1, 3, 1).unwrap(), 1);
    }
    for owner in [&mut a, &mut b, &mut c] {
        assert_eq!(
            owner.apply_next().unwrap(),
            Some(IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)),
        );
    }
    let session = SessionId::new("fixture-session").unwrap();
    let send = fixture.original(
        2,
        CommandKind::Send {
            message_id: "fixture-id".into(),
            body: b"fixture-payload".to_vec(),
            time_to_live_millis: None,
            session_id: Some(session.clone()),
            scheduled_enqueue_at: None,
            envelope: None,
        },
    );
    b.persist_local_original(&send, context).unwrap();
    {
        let mut group = ProtectedPeers::admit(
            &fixture.identity,
            [&mut a, &mut b, &mut c],
            fixture.topology(),
        )
        .unwrap();
        assert_eq!(group.exchange(2, 1, 2).unwrap(), 2);
        assert_eq!(group.exchange(2, 3, 2).unwrap(), 2);
    }
    for owner in [&mut a, &mut b, &mut c] {
        let retained = owner.retained_peer_original(2).unwrap();
        assert_eq!(&retained.data[..], send.as_slice());
        assert_eq!(&retained.context[..], context);
        assert!(matches!(
            owner.apply_next().unwrap(),
            Some(IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. }))
        ));
        assert_eq!(
            owner.ready_sequences(&session).unwrap(),
            [domain::SequenceNumber::new(1)]
        );
    }
    assert_eq!(a.progress().unwrap(), b.progress().unwrap());
    assert_eq!(b.progress().unwrap(), c.progress().unwrap());
}

#[test]
fn incomplete_authentication_and_wrong_epoch_do_not_publish_originals() {
    let fixture = Fixture::new();
    let mut a = fixture.owner(1, fixture.index.clone());
    let mut b = fixture.owner(2, fixture.index.clone());
    let mut c = fixture.owner(3, Arc::new(IndexSecret::generate(1).unwrap()));
    a.persist_local_original(&fixture.create(), b"").unwrap();
    let before = [
        a.progress().unwrap(),
        b.progress().unwrap(),
        c.progress().unwrap(),
    ];
    assert!(matches!(
        ProtectedPeers::admit(
            &fixture.identity,
            [&mut b, &mut a, &mut c],
            fixture.topology(),
        ),
        Err(PeerError::Incompatible)
    ));
    let mut incomplete = fixture.topology();
    incomplete[0][1] = None;
    assert!(matches!(
        ProtectedPeers::admit(&fixture.identity, [&mut a, &mut b, &mut c], incomplete,),
        Err(PeerError::Authentication)
    ));
    let wrong = LinkKey::generate().unwrap();
    let mut incorrect = fixture.topology();
    incorrect[0][1] = Some(&wrong);
    assert!(matches!(
        ProtectedPeers::admit(&fixture.identity, [&mut a, &mut b, &mut c], incorrect,),
        Err(PeerError::Authentication)
    ));
    assert!(matches!(
        ProtectedPeers::admit(
            &fixture.identity,
            [&mut a, &mut b, &mut c],
            fixture.topology(),
        ),
        Err(PeerError::Incompatible)
    ));
    assert_eq!(
        before,
        [
            a.progress().unwrap(),
            b.progress().unwrap(),
            c.progress().unwrap()
        ]
    );
    assert!(b.retained_peer_original(1).is_err());
    assert!(c.retained_peer_original(1).is_err());
}

#[test]
fn stale_round_wrong_direction_and_duplicate_frames_refuse_before_persistence() {
    let fixture = Fixture::new();
    let [mut a, mut b, mut c] =
        std::array::from_fn(|i| fixture.owner((i + 1) as u64, fixture.index.clone()));
    a.persist_local_original(&fixture.create(), b"").unwrap();
    let before = b.progress().unwrap();
    let stale = {
        let peers = ProtectedPeers::admit(
            &fixture.identity,
            [&mut a, &mut b, &mut c],
            fixture.topology(),
        )
        .unwrap();
        peers.frame(0, 1, 1).unwrap()
    };
    let mut peers = ProtectedPeers::admit(
        &fixture.identity,
        [&mut a, &mut b, &mut c],
        fixture.topology(),
    )
    .unwrap();
    assert!(matches!(
        peers.receive(0, 1, &stale),
        Err(PeerError::Authentication)
    ));
    let exact = peers.frame(0, 1, 1).unwrap();
    assert!(matches!(
        peers.receive(1, 0, &exact),
        Err(PeerError::Authentication)
    ));
    let mut altered = peers.frame(0, 1, 1).unwrap();
    altered.context.push(1);
    assert!(matches!(
        peers.receive(0, 1, &altered),
        Err(PeerError::Authentication)
    ));
    assert_eq!(peers.owners[1].progress().unwrap(), before);
    assert_eq!(peers.receive(0, 1, &exact).unwrap(), 1);
    assert!(matches!(
        peers.receive(0, 1, &exact),
        Err(PeerError::Sequence)
    ));
    assert_eq!(peers.owners[1].progress().unwrap().consensus_committed, 1);
}

#[test]
fn compatible_owners_still_require_the_final_link_and_distinct_pair_keys() {
    let fixture = Fixture::new();
    let [mut a, mut b, mut c] =
        std::array::from_fn(|i| fixture.owner((i + 1) as u64, fixture.index.clone()));
    a.persist_local_original(&fixture.create(), b"").unwrap();
    let before = [
        a.progress().unwrap(),
        b.progress().unwrap(),
        c.progress().unwrap(),
    ];
    let mut incomplete = fixture.topology();
    incomplete[2][1] = None;
    let only = Some(&fixture.links[0]);
    let reused = [[None, only, only], [only, None, only], [only, only, None]];
    for keys in [incomplete, reused] {
        assert!(matches!(
            ProtectedPeers::admit(&fixture.identity, [&mut a, &mut b, &mut c], keys),
            Err(PeerError::Authentication)
        ));
        assert_eq!(
            before,
            [
                a.progress().unwrap(),
                b.progress().unwrap(),
                c.progress().unwrap()
            ]
        );
        assert!(b.retained_peer_original(1).is_err());
        assert!(c.retained_peer_original(1).is_err());
    }
}

#[test]
fn authenticated_wrong_profile_group_and_stale_challenge_are_rejected() {
    let link = LinkKey::generate().unwrap();
    let base = Claim {
        group: [5; 32],
        voter: 1,
        profile: APPLICATION_PROFILE,
        epoch: [9; 32],
    };
    let target = Claim { voter: 2, ..base };
    let challenges = ([1; 32], [2; 32]);
    for (from, to) in [
        (Claim { profile: 3, ..base }, target),
        (Claim { profile: 4, ..base }, target),
        (Claim { profile: 0, ..base }, target),
        (
            Claim {
                group: [6; 32],
                ..base
            },
            target,
        ),
        (
            base,
            Claim {
                epoch: [10; 32],
                ..target
            },
        ),
    ] {
        let tag = hmac::sign(&link.0, &transcript(from, to, challenges.0, challenges.1));
        assert!(matches!(
            valid_hello(from, to, challenges.0, challenges.1, &tag, &link),
            Err(PeerError::Incompatible)
        ));
    }
    let tag = hmac::sign(
        &link.0,
        &transcript(base, target, challenges.0, challenges.1),
    );
    assert!(matches!(
        valid_hello(base, target, challenges.0, [3; 32], &tag, &link),
        Err(PeerError::Authentication)
    ));
}
