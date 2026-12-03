use super::*;
use domain::{
    BoundCommand, BrokerError, Command, CommandOutcome, IndexedWriter, MessageEnvelope,
    NamespaceName, QueueConfig, StateMachine, TopicConfig,
};
use storage::{FjallStore, MemoryStore};

const SECRET_ID: &str = "fixture-secret-message";
const SESSION: &str = "fixture-secret-session";
const BODY: &[u8] = b"fixture-retained-application-body";
const CONTEXT: &[u8] = b"fixture-independent-consensus-context";

struct Fixture {
    path: tempfile::TempDir,
    key: WrappingKey,
    index: Arc<IndexSecret>,
    identity: ConsensusIdentity,
    entity: EntityPath,
}

impl Fixture {
    fn new() -> Self {
        let voters = std::array::from_fn(|i| crate::consensus::Voter {
            id: 1 + i as u64,
            endpoint: ([127, 0, 0, 1], 15000 + i as u16).into(),
        });
        Self {
            path: tempfile::tempdir().unwrap(),
            key: WrappingKey::generate(1).unwrap(),
            index: Arc::new(IndexSecret::generate(1).unwrap()),
            identity: ConsensusIdentity::new(
                "local".into(),
                "protected".into(),
                NamespaceName::new("fixture").unwrap(),
                voters,
            )
            .unwrap(),
            entity: EntityPath::new("orders").unwrap(),
        }
    }

    fn create(&self) -> ProtectedApplication {
        ProtectedApplication::create(
            self.path.path(),
            self.identity.clone(),
            1,
            self.entity.clone(),
            &self.key,
            self.index.clone(),
        )
        .unwrap()
    }

    fn reopen(&self) -> Result<ProtectedApplication, ApplicationError> {
        ProtectedApplication::reopen(
            self.path.path(),
            self.identity.clone(),
            1,
            self.entity.clone(),
            &self.key,
            self.index.clone(),
        )
    }

    fn command(&self, at: u64, kind: CommandKind) -> Command {
        Command::new(
            self.identity.namespace().clone(),
            self.entity.clone(),
            Timestamp::from_millis(at),
            kind,
        )
    }

    fn create_command(&self) -> Command {
        self.command(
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

    fn send(&self, session: Option<SessionId>) -> Command {
        self.command(
            2,
            CommandKind::Send {
                message_id: SECRET_ID.into(),
                body: BODY.to_vec(),
                time_to_live_millis: None,
                session_id: session,
                scheduled_enqueue_at: None,
                envelope: None,
            },
        )
    }

    fn seed(&self, owner: &mut ProtectedApplication) -> DurableProposal {
        let command = self.create_command();
        let original = DurableProposal::unbound(command.clone());
        assert_eq!(
            owner
                .persist_local_original(&original.encode().unwrap(), b"")
                .unwrap(),
            1
        );
        assert_eq!(
            owner.apply_next().unwrap(),
            Some(IndexedApplyOutcome::Applied(CommandOutcome::QueueCreated)),
        );
        self.bound_send()
    }

    fn bound_send(&self) -> DurableProposal {
        // Obtain the actual same generation through the existing authority
        // constructor; no reconstructed raw fields or synthetic checkpoint.
        let control = StateMachine::new(MemoryStore::default());
        control.apply(&self.create_command()).unwrap();
        let binding = control
            .bind_entity(self.identity.namespace(), &self.entity)
            .unwrap();
        let session = SessionId::new(SESSION).unwrap();
        DurableProposal::bound(BoundCommand::new(binding, self.send(Some(session)))).unwrap()
    }
}

fn ordered_rows(owner: &ProtectedApplication) -> Vec<(Key, Value)> {
    owner.index.local_physical_rows().unwrap()
}

fn domain_rows(owner: &ProtectedApplication) -> Vec<(Key, Value)> {
    ordered_rows(owner)
        .into_iter()
        .filter(|(key, _)| key[0] <= 0x11)
        .collect()
}

fn progress(owner: &ProtectedApplication) -> (u64, u64, u64, u64) {
    let p = owner.progress().unwrap();
    (
        p.consensus_committed,
        p.journal_appended,
        p.journal_committed,
        p.applied,
    )
}

fn verify_send(owner: &ProtectedApplication, bytes: &[u8], proposal: &DurableProposal) {
    assert_eq!(progress(owner), (2, 2, 2, 2));
    assert_eq!(
        owner.progress().unwrap().latest_applied_digest,
        Some(IndexedWriter::<MemoryStore>::proposal_digest(proposal).unwrap())
    );
    assert_eq!(
        owner
            .ready_sequences(&SessionId::new(SESSION).unwrap())
            .unwrap(),
        [SequenceNumber::new(1)]
    );
    assert_eq!(owner.consensus.application_ordinal(2).unwrap(), Some(2));
    let entry = owner.entry(2).unwrap();
    assert_eq!(&entry.data[..], bytes);
    assert_eq!(&entry.context[..], CONTEXT);
    assert_eq!(
        owner.journal.read_committed(2, 1).unwrap()[0].payload(),
        bytes
    );
    let physical = ordered_rows(owner);
    for tag in [0x00, 0x03, 0x09, 0x0C, 0x0D, 0xF0, 0xF1, 0xF2] {
        assert!(physical.iter().any(|(key, _)| key[0] == tag));
    }
    for (key, value) in physical {
        for clear in [
            SECRET_ID.as_bytes(),
            SESSION.as_bytes(),
            BODY,
            CONTEXT,
            bytes,
        ] {
            assert!(!key.windows(clear.len()).any(|sample| sample == clear));
            assert!(!value.windows(clear.len()).any(|sample| sample == clear));
        }
    }
}

#[test]
fn one_fjall_owner_replays_exact_original_into_protected_indexes_and_checkpoint() {
    let fixture = Fixture::new();
    let mut owner = fixture.create();
    let original = fixture.seed(&mut owner);
    let bytes = original.encode().unwrap();
    let before = domain_rows(&owner);
    assert_eq!(owner.persist_local_original(&bytes, CONTEXT).unwrap(), 2);
    assert!(matches!(
        owner.persist_local_original(&bytes, CONTEXT),
        Err(ApplicationError::Pending)
    ));
    assert_eq!(progress(&owner), (2, 1, 1, 1));
    assert_eq!(domain_rows(&owner), before);
    assert_eq!(&owner.entry(2).unwrap().data[..], bytes.as_slice());
    drop(owner);
    assert!(FjallStore::open(fixture.path.path()).is_err());
    let mut owner = fixture.reopen().unwrap();
    assert_eq!(progress(&owner), (2, 1, 1, 1));
    assert!(matches!(
        owner.apply_next().unwrap(),
        Some(IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. }))
    ));
    verify_send(&owner, &bytes, &original);
    let before_reopen = ordered_rows(&owner);
    drop(owner);
    let mut owner = fixture.reopen().unwrap();
    verify_send(&owner, &bytes, &original);
    assert_eq!(owner.apply_next().unwrap(), None);
    assert_eq!(ordered_rows(&owner), before_reopen);
}

#[test]
fn preadmission_refusal_and_committed_business_refusal_have_distinct_boundaries() {
    let fixture = Fixture::new();
    let mut owner = fixture.create();
    let before_create = ordered_rows(&owner);
    assert!(matches!(
        owner.persist_local_original(&fixture.bound_send().encode().unwrap(), CONTEXT),
        Err(ApplicationError::Fixture(FixtureError::Unsupported))
    ));
    assert_eq!(progress(&owner), (0, 0, 0, 0));
    assert_eq!(ordered_rows(&owner), before_create);
    fixture.seed(&mut owner);
    let original_rows = ordered_rows(&owner);
    let mut foreign = fixture.send(None);
    foreign.namespace = NamespaceName::new("foreign").unwrap();
    let unsupported = fixture.command(2, CommandKind::BeginEntityRetirement);
    // V12 is deliberately not in the ordinary original codec. Also check an
    // ordinary encodable command outside the selected fixture surface.
    assert!(owner.persist_local_original(b"opaque", CONTEXT).is_err());
    assert!(DurableProposal::unbound(unsupported).encode().is_err());
    for denied in [foreign, fixture.command(2, CommandKind::ActivateScheduled)] {
        assert!(matches!(
            owner.persist_local_original(
                &DurableProposal::unbound(denied).encode().unwrap(),
                CONTEXT
            ),
            Err(ApplicationError::Fixture(FixtureError::Unsupported))
        ));
    }
    let topic = StateMachine::new(MemoryStore::default());
    topic
        .apply(&fixture.command(
            1,
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        ))
        .unwrap();
    let binding = topic
        .bind_entity(fixture.identity.namespace(), &fixture.entity)
        .unwrap();
    let bound = DurableProposal::bound(BoundCommand::new(binding, fixture.send(None))).unwrap();
    let mut opaque = fixture.send(Some(SessionId::new(SESSION).unwrap()));
    let CommandKind::Send { envelope, .. } = &mut opaque.kind else {
        unreachable!()
    };
    *envelope = Some(MessageEnvelope::new(vec![0xff]));
    for denied in [bound, DurableProposal::unbound(opaque)] {
        assert!(matches!(
            owner.persist_local_original(&denied.encode().unwrap(), CONTEXT),
            Err(ApplicationError::Fixture(FixtureError::Unsupported))
        ));
    }
    assert_eq!(ordered_rows(&owner), original_rows);
    let refused = DurableProposal::unbound(fixture.send(None));
    let rows = domain_rows(&owner);
    owner
        .persist_local_original(&refused.encode().unwrap(), CONTEXT)
        .unwrap();
    assert_eq!(
        owner.apply_next().unwrap(),
        Some(IndexedApplyOutcome::Refused(BrokerError::SessionRequired))
    );
    assert_eq!(domain_rows(&owner), rows);
    assert_eq!(progress(&owner), (2, 2, 2, 2));
    drop(owner);
    let owner = fixture.reopen().unwrap();
    assert_eq!(domain_rows(&owner), rows);
    assert_eq!(
        owner.progress().unwrap().latest_applied_digest,
        Some(IndexedWriter::<MemoryStore>::proposal_digest(&refused).unwrap())
    );
}

#[test]
fn faults_around_indexed_apply_publish_no_outcome_and_reopen_finds_whole_batch() {
    for fault in [1, 2] {
        let fixture = Fixture::new();
        let mut owner = fixture.create();
        let original = fixture.seed(&mut owner);
        let before = domain_rows(&owner);
        let bytes = original.encode().unwrap();
        owner.persist_local_original(&bytes, CONTEXT).unwrap();
        owner.apply_fault = fault;
        assert!(matches!(owner.apply_next(), Err(ApplicationError::Retired)));
        assert!(matches!(owner.progress(), Err(ApplicationError::Retired)));
        drop(owner);
        let mut owner = fixture.reopen().unwrap();
        if fault == 1 {
            assert_eq!(progress(&owner), (2, 2, 2, 1));
            assert_eq!(domain_rows(&owner), before);
            assert!(matches!(
                owner.apply_next().unwrap(),
                Some(IndexedApplyOutcome::Applied(CommandOutcome::Sent { .. }))
            ));
        } else {
            assert_eq!(owner.apply_next().unwrap(), None);
        }
        verify_send(&owner, &bytes, &original);
    }
}

#[test]
fn mismatched_log_wrong_keys_and_other_profiles_do_not_adopt() {
    let fixture = Fixture::new();
    let other = tempfile::tempdir().unwrap();
    let ordinary = FjallStore::open(other.path()).unwrap();
    drop(ordinary);
    assert!(
        ProtectedApplication::reopen(
            other.path(),
            fixture.identity.clone(),
            1,
            fixture.entity.clone(),
            &fixture.key,
            fixture.index.clone(),
        )
        .is_err()
    );
    let index_only = tempfile::tempdir().unwrap();
    let store_id = scope_id(&fixture.identity, 1).unwrap();
    let index = ProtectedIndexFixture::create_fjall(
        index_only.path(),
        fixture.identity.namespace().clone(),
        fixture.entity.clone(),
        store_id,
        &fixture.key,
        fixture.index.clone(),
    )
    .unwrap();
    drop(index);
    assert!(
        ProtectedApplication::reopen(
            index_only.path(),
            fixture.identity.clone(),
            1,
            fixture.entity.clone(),
            &fixture.key,
            fixture.index.clone(),
        )
        .is_err()
    );
    let mut owner = fixture.create();
    let original = fixture.seed(&mut owner);
    owner
        .persist_local_original(&original.encode().unwrap(), CONTEXT)
        .unwrap();
    assert!(
        ProtectedApplication::reopen(
            fixture.path.path(),
            fixture.identity.clone(),
            1,
            fixture.entity.clone(),
            &fixture.key,
            fixture.index.clone(),
        )
        .is_err()
    );
    drop(owner);
    assert!(
        ProtectedApplication::reopen(
            fixture.path.path(),
            fixture.identity.clone(),
            2,
            fixture.entity.clone(),
            &fixture.key,
            fixture.index.clone(),
        )
        .is_err()
    );
    assert!(
        ProtectedApplication::reopen(
            fixture.path.path(),
            fixture.identity.clone(),
            1,
            fixture.entity.clone(),
            &WrappingKey::generate(1).unwrap(),
            fixture.index.clone(),
        )
        .is_err()
    );
    assert!(
        ProtectedApplication::reopen(
            fixture.path.path(),
            fixture.identity.clone(),
            1,
            fixture.entity.clone(),
            &fixture.key,
            Arc::new(IndexSecret::generate(1).unwrap()),
        )
        .is_err()
    );
    let mut owner = fixture.reopen().unwrap();
    let alternate = DurableProposal::unbound(fixture.send(None))
        .encode()
        .unwrap();
    // Seed an authenticated but wrong F0 original through its existing codec.
    owner.journal.append(2, &alternate).unwrap();
    let expected = ordered_rows(&owner);
    drop(owner);
    assert!(matches!(
        fixture.reopen(),
        Err(ApplicationError::Corrupt(
            "F0 differs from exact F2 original"
        ))
    ));
    // A read-only, explicitly scoped envelope opener sees unchanged rows.
    let authority = LocalApplicationIndex::new(
        fixture.identity.namespace().clone(),
        fixture.entity.clone(),
        fixture.index.clone(),
    )
    .unwrap();
    let storage = FixtureStore::recover_fjall(
        fixture.path.path(),
        authority.scope(store_id).unwrap(),
        Some(&fixture.key),
        |address| authority.address(address),
    )
    .unwrap();
    let control = authority
        .attach(Arc::new(Mutex::new(storage)), false)
        .unwrap();
    assert_eq!(control.local_physical_rows().unwrap(), expected);
    assert_eq!(control.applied_index().unwrap(), 1);
}

#[test]
fn refuses_before_f2_when_projection_cannot_be_reserved() {
    let fixture = Fixture::new();
    let mut owner = fixture.create();
    let original = fixture.seed(&mut owner);
    let bytes = original.encode().unwrap();
    let context = vec![0xA5; crate::consensus::MAX_CONSENSUS_CONTEXT_BYTES];
    for admitted in 0..32 {
        let before = owner.progress().unwrap();
        match owner.persist_local_original(&bytes, &context) {
            Ok(_) => {
                assert!(matches!(
                    owner.apply_next().unwrap(),
                    Some(IndexedApplyOutcome::Applied(_))
                ));
            }
            Err(ApplicationError::Fixture(FixtureError::Envelope(
                storage::encryption::Error::Limit,
            ))) => {
                assert_eq!(owner.progress().unwrap(), before);
                assert_eq!(owner.apply_next().unwrap(), None);
                assert!((1..32).contains(&admitted));
                drop(owner);
                let owner = fixture.reopen().unwrap();
                assert_eq!(owner.progress().unwrap(), before);
                return;
            }
            Err(error) => panic!("unexpected fixture admission result: {error}"),
        }
    }
    panic!("scope admitted more than the full projection budget");
}
