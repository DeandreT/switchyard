use super::*;
use raft::eraftpb::HardState;
use storage::encryption::{
    APPLICATION_PROFILE, Error as EnvelopeError, WrappedDataKey, WrappingContext, WrappingFailure,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Operation {
    Wrap,
    Unwrap,
}

struct Provider<'a> {
    key: &'a WrappingKey,
    expected_store: [u8; 32],
    unavailable: bool,
    calls: Mutex<Vec<(Operation, [u8; 32])>>,
}

impl Provider<'_> {
    fn check(&self, operation: Operation, context: &WrappingContext<'_>) {
        assert_eq!(context.namespace(), "tenant");
        assert_eq!(context.profile(), APPLICATION_PROFILE);
        assert_eq!(context.store_id(), &self.expected_store);
        assert_eq!(context.version(), self.key.version());
        self.calls
            .lock()
            .unwrap()
            .push((operation, *context.data_key_id()));
    }

    fn take_calls(&self) -> Vec<(Operation, [u8; 32])> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl WrappingOperations for Provider<'_> {
    fn wrap(
        &self,
        context: &WrappingContext<'_>,
        key: &[u8; 32],
    ) -> Result<WrappedDataKey, WrappingFailure> {
        self.check(Operation::Wrap, context);
        WrappingOperations::wrap(self.key, context, key)
    }

    fn unwrap(
        &self,
        context: &WrappingContext<'_>,
        wrapped: &WrappedDataKey,
        key: &mut [u8; 32],
    ) -> Result<(), WrappingFailure> {
        self.check(Operation::Unwrap, context);
        if self.unavailable {
            return Err(WrappingFailure::Unavailable);
        }
        WrappingOperations::unwrap(self.key, context, wrapped, key)
    }
}

fn inputs<'a>(
    fixture: &'a Fixture,
    providers: &'a [Provider<'_>; 3],
) -> [ProviderVoterStore<'a>; 3] {
    array::from_fn(|i| ProviderVoterStore {
        path: &fixture.paths[i],
        wrapping_version: fixture.wrapping[i].version(),
        wrapping: &providers[i],
        index: fixture.index.clone(),
    })
}

#[tokio::test]
async fn later_voter_key_refusal_preserves_retained_stores_before_recovery() {
    let fixture = Fixture::new();
    let original = fixture.create();
    let context = b"independent retained context";
    let group = fixture.identity.fingerprint();
    let voters = fixture.identity.voters();
    // Seed the existing concrete-key profile at the durable boundary between
    // Ready persistence and application projection. The pending original
    // makes early replay observable without repeating the live transport test.
    for (i, voter) in voters.iter().enumerate() {
        let prepared = Prepared::open(
            &fixture.identity,
            &fixture.entity,
            voter.id,
            ProviderVoterStore::from(fixture.store(i, fixture.index.clone())),
            &options(),
            ApplicationLimits::default(),
            true,
        )
        .unwrap();
        let (mut store, _, _, _) = prepared.validated.consume();
        store
            .persist(
                &[Entry {
                    index: 1,
                    term: 1,
                    data: original.clone().into(),
                    context: context.to_vec().into(),
                    ..Entry::default()
                }],
                Some(&HardState {
                    term: 1,
                    commit: 1,
                    ..HardState::default()
                }),
            )
            .unwrap();
    }
    let before: [_; 3] = array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()));
    assert!(before.iter().all(|rows| {
        rows.iter().any(|(key, _)| key[0] == 0xf2)
            && !rows.iter().any(|(key, _)| matches!(key[0], 0xf0 | 0xf1))
    }));
    let mut providers: [_; 3] = array::from_fn(|i| Provider {
        key: &fixture.wrapping[i],
        expected_store: scope_id(&group, voters[i].id),
        unavailable: i == 2,
        calls: Mutex::default(),
    });
    assert!(matches!(
        bind_group_with_provider(
            fixture.identity.clone(),
            fixture.entity.clone(),
            inputs(&fixture, &providers),
            fixture.keys.clone(),
            false,
        )
        .await,
        Err(DriverError::Application(ApplicationError::Protected(
            FixtureError::Envelope(EnvelopeError::KeyUnavailable)
        )))
    ));
    let original_ids = providers.each_ref().map(|provider| {
        let calls = provider.take_calls();
        let [(Operation::Unwrap, id)] = calls.as_slice() else {
            panic!("refused group should only unwrap the one persisted key per voter");
        };
        *id
    });
    assert_eq!(
        before,
        array::from_fn(|i| fixture.sealed_rows(i, fixture.index.clone()))
    );

    providers[2].unavailable = false;
    let peers = bind_group_with_provider(
        fixture.identity.clone(),
        fixture.entity.clone(),
        inputs(&fixture, &providers),
        fixture.keys.clone(),
        false,
    )
    .await
    .unwrap();
    for (i, (mut peer, handle)) in peers.into_iter().enumerate() {
        let calls = providers[i].take_calls();
        let [
            (Operation::Unwrap, recovered),
            (Operation::Unwrap, verified),
            (Operation::Wrap, fresh),
        ] = calls.as_slice()
        else {
            panic!("expected one retained epoch and one new writer");
        };
        assert_eq!(*recovered, original_ids[i]);
        assert_eq!(recovered, verified);
        assert_ne!(recovered, fresh);
        let hub = &peer.0.hub;
        let status = handle.status();
        assert_eq!(
            (
                status.committed_raft,
                status.projected_commit,
                status.applied_ordinal
            ),
            (1, 1, 1)
        );
        let consensus = ConsensusStore::open(
            hub.f2(),
            fixture.identity.clone(),
            voters[i].id,
            options().retained,
        )
        .unwrap();
        let entry = consensus.read_entries(1, 1).unwrap().pop().unwrap();
        assert_eq!(entry.context.as_ref(), context);
        assert_eq!(entry.data.as_ref(), original.as_slice());
        let key = crate::journal::entry_key(1);
        let row = hub.readonly().get(&key).unwrap().unwrap();
        assert_eq!(
            crate::journal::decode_entry(&key, &row).unwrap().payload(),
            original
        );
        IndexedWriter::open(hub.readonly())
            .unwrap()
            .verify_latest_applied(&DurableProposal::decode(&original).unwrap())
            .unwrap();
        peer.finish().await;
    }
}
