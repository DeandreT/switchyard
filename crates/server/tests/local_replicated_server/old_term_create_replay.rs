//! Delayed and repeated old-term Raft replies against one in-flight native TLS CreateEntity.

use std::{fmt::Write as _, os::unix::process::ExitStatusExt};

use domain::IndexedWriter;

use super::*;

const QUEUE: &str = "old-term-replay-create";
const LOCK_MILLIS: u64 = 45_000;
const REPLAY_COUNT: u32 = 3;
const HOLD_WINDOW: Duration = Duration::from_millis(150);
const FIXTURE_WINDOW: Duration = Duration::from_secs(120);
const POLL_SLOW: Duration = Duration::from_millis(200);
const POLL_FAST: Duration = Duration::from_millis(15);

struct Fixture(tempfile::TempDir);

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(self.0.path().join("key.pem"))
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("could not remove ephemeral fixture TLS key: {error}");
        }
    }
}

struct Committed {
    old_term: u64,
    new_term: u64,
    winning_term: u64,
    index: u64,
}

fn hex_digest(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

async fn common_prefix(
    nodes: &mut [VoterProcess],
    phase: &str,
    min_term: u64,
    min_commit: u64,
    expected_leader: Option<u64>,
) -> Result<Status> {
    let [a, b, c] = nodes else {
        return Err(format!("{phase}: expected three voters").into());
    };
    timeout(WAIT, async {
        loop {
            let (first, second, third) =
                tokio::try_join!(a.set(b'?', 0), b.set(b'?', 0), c.set(b'?', 0))?;
            let leader_matches = expected_leader.is_none_or(|leader| first.leader == leader);
            if first.term >= min_term
                && (1..=3).contains(&first.leader)
                && leader_matches
                && first.commit >= min_commit
                && [&first, &second, &third].iter().all(|s| {
                    (s.term, s.leader, s.commit) == (first.term, first.leader, first.commit)
                        && s.last == s.commit
                        && s.applied == s.commit
                })
            {
                let leader_slot = usize::try_from(first.leader - 1)?;
                let leader_status = match leader_slot {
                    0 => &first,
                    1 => &second,
                    2 => &third,
                    _ => unreachable!("validated 1..=3 leader"),
                };
                if leader_status.role == "Leader" {
                    return Ok(match leader_slot {
                        0 => first,
                        1 => second,
                        2 => third,
                        _ => unreachable!("validated 1..=3 leader"),
                    });
                }
            }
            sleep(POLL_SLOW).await;
        }
    })
    .await
    .map_err(|error| format!("{phase}: {error}"))?
}

async fn set_follower_read_block(nodes: &mut [VoterProcess], owner: usize, block: bool) -> Result {
    let [a, b, c] = nodes else {
        return Err("expected three voters when toggling follower read blocks".into());
    };
    let (first, second) = match owner {
        0 => (b, c),
        1 => (a, c),
        2 => (a, b),
        _ => return Err(format!("invalid owner slot {owner}").into()),
    };
    let value = u8::from(block);
    tokio::try_join!(first.set(b'm', value), second.set(b'm', value))?;
    Ok(())
}

async fn advance_owner_term(
    nodes: &mut [VoterProcess],
    owner: usize,
    old_term: u64,
    base_commit: u64,
) -> Result<Status> {
    let owner_id = u64::try_from(owner + 1)?;
    let observer = (owner + 1) % 3;
    partition(nodes, owner).await?;
    let mid = nodes[observer]
        .await_status_interval("elect replacement majority", POLL_SLOW, |s| {
            s.term > old_term
                && s.leader != 0
                && s.leader != owner_id
                && s.commit > base_commit
                && s.applied >= s.commit
        })
        .await?;
    heal(nodes).await?;
    let converged =
        common_prefix(nodes, "mid-term healed prefix", mid.term, mid.commit, None).await?;
    let mid_leader = usize::try_from(converged.leader - 1)?;
    if mid_leader == owner {
        return Ok(converged);
    }
    let partner = 3 - owner - mid_leader;
    nodes[partner].set(b'v', 1).await?;
    partition(nodes, mid_leader).await?;
    let elected = nodes[owner]
        .await_status_interval(
            "re-elect original owner in strictly newer term",
            POLL_SLOW,
            |s| {
                s.role == "Leader"
                    && s.term > converged.term
                    && s.commit > converged.commit
                    && s.applied >= s.commit
            },
        )
        .await?;
    nodes[partner].set(b'v', 0).await?;
    heal(nodes).await?;
    common_prefix(
        nodes,
        "new-term healed prefix",
        elected.term,
        elected.commit,
        Some(owner_id),
    )
    .await
}

async fn close_nodes(nodes: &mut [VoterProcess]) -> Result<Vec<String>> {
    let mut outcome = Ok(());
    for node in &mut *nodes {
        let signal = match node.process.child.try_wait() {
            Ok(None) => node.process.signal(),
            Ok(Some(status)) => Err(format!("voter exited before shutdown: {status}").into()),
            Err(error) => Err(error.into()),
        };
        outcome = outcome.and(signal);
    }
    let deadline = Instant::now() + Duration::from_secs(SHUTDOWN_SECONDS + 10);
    let mut logs = Vec::new();
    for (slot, node) in nodes.iter_mut().enumerate() {
        let observed: Result<_> = match timeout_at(deadline, node.process.wait()).await {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        let observed = observed.and_then(|(status, log)| {
            let raw_status = status.into_raw();
            println!(
                "old_term_create_replay_clean_exit voter={} pid={} raw_status={} status={status} reaped=true",
                slot + 1,
                node.process.child.id(),
                raw_status,
            );
            if raw_status != 0 {
                return Err(format!(
                    "voter {} exited with non-zero raw_status={raw_status}",
                    slot + 1
                )
                .into());
            }
            verify_shutdown(status, &log)?;
            logs.push(log);
            Ok(())
        });
        outcome = outcome.and(observed);
    }
    outcome?;
    Ok(logs)
}

fn verify_stores(
    nodes: &[VoterProcess],
    identity: &ConsensusIdentity,
    committed: &Committed,
) -> Result {
    let mut expected = None;
    let target = EntityPath::new(QUEUE)?;
    for (slot, voter) in nodes.iter().enumerate() {
        let mut copy = inspection_copy(&voter.process.store)?;
        copy.disable_cleanup(true);
        let raft = retained_raft(copy.path(), identity, (slot + 1) as u64)?;
        assert_eq!(raft.hard_state()?.commit, committed.index);
        assert_eq!(raft.last_index()?, committed.index);
        let prefix = committed_prefix(&raft, committed.index)?;
        assert!(
            prefix[..prefix.len() - 1]
                .iter()
                .all(|entry| entry.data.is_empty()),
            "unexpected non-blank entry before the single Create"
        );
        let entry = prefix.last().ok_or("missing committed Create entry")?;
        assert_eq!(
            (entry.term, entry.index),
            (committed.winning_term, committed.index)
        );
        assert!(entry.term >= committed.new_term && entry.term > committed.old_term);
        assert!(
            entry.context.is_empty(),
            "native Create has empty F2 context"
        );
        let proposal = DurableProposal::decode(&entry.data)?;
        assert!(matches!(
            proposal.authority(),
            DurableProposalAuthority::Unbound
        ));
        let command = proposal.command();
        assert_eq!(
            (&command.namespace, &command.entity),
            (identity.namespace(), &target)
        );
        let CommandKind::CreateQueue { config } = &command.kind else {
            return Err("retained original is not the issued CreateQueue".into());
        };
        assert_eq!(config.lock_duration_millis, LOCK_MILLIS);
        let (originals, machine) = persisted(copy.path())?;
        assert_eq!(originals.len(), 1);
        assert_eq!(originals[0].as_slice(), entry.data.as_ref());
        let replay = CommittedReplay::open(machine.store().clone())?;
        assert_eq!(
            (
                replay.last_appended_index()?,
                replay.committed_index()?,
                replay.applied_index()?,
            ),
            (1, 1, 1)
        );
        IndexedWriter::open(machine.store().clone())?.verify_latest_applied(&proposal)?;
        assert_eq!(
            machine
                .queue_config(identity.namespace(), &target)?
                .as_ref(),
            Some(config)
        );
        let same = (prefix, originals, machine.store().snapshot()?);
        if let Some(expected) = &expected {
            assert_eq!(&same, expected, "closed stores disagree across voters");
        } else {
            expected = Some(same);
        }
        copy.disable_cleanup(retain_fixture());
        println!(
            "old_term_create_replay_retained voter={} term={} index={} ordinal=1 queue={NAMESPACE}/{QUEUE}",
            slot + 1,
            committed.winning_term,
            committed.index,
        );
    }
    Ok(())
}

async fn qualify(root: &Path) -> Result {
    let cert = write_admin_identity(root)?;
    let token = admin_tls::sign(admin_tls::claims("operator"));
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|slot| Voter {
            id: (slot + 1) as u64,
            endpoint: endpoints[4 * slot],
        }),
    )?;
    let mut nodes = Vec::with_capacity(3);
    let result: Result<Committed> = match timeout(FIXTURE_WINDOW, async {
        for slot in 0..3 {
            let node = VoterProcess::start_with(root, slot, endpoints, &voters, |command| {
                // Keep background sweeps out of the primary admission slot.
                command.args(["--sweep-interval-millis", "300000"]).env(
                    "RUST_LOG",
                    "info,server::shutdown=info,switchyard::local_replication=debug",
                );
            })
            .await?;
            nodes.push(node);
        }
        for node in &mut nodes {
            node.ready().await?;
        }

        let baseline = common_prefix(&mut nodes, "initial common prefix", 1, 1, None).await?;
        let owner_id = baseline.leader;
        let owner = usize::try_from(owner_id - 1)?;
        let capturer = (owner + 1) % 3;
        let helper = (owner + 2) % 3;
        let old_term = baseline.term;
        let base_commit = baseline.commit;
        let after_context = baseline.read.map_or([0u8; 16], |(_, context)| context);

        // Capture a genuine earlier-term Raft ReadIndex reply on one follower
        // while the other follower confirms the read-only catalog list.
        let mut hold = [0u8; 32];
        hold[0] = u8::try_from(owner_id)?;
        hold[1..17].copy_from_slice(&after_context);
        nodes[capturer].control(b'h', hold).await?;

        let mut owner_admin = admin_tls::client(nodes[owner].process.admin, &cert, "localhost").await?;
        let listed = timeout(
            WAIT,
            owner_admin.list_entities(admin_tls::request(admin_tls::list(), &token)),
        )
        .await??
        .into_inner();
        if !listed.entities.is_empty() {
            return Err("fresh cluster unexpectedly contained entities before Create".into());
        }
        let saved = nodes[capturer]
            .await_status_interval("retain old-term ReadIndex reply", POLL_FAST, |s| {
                s.saved.is_some()
            })
            .await?;
        let (saved_term, old_context) = saved.saved.ok_or("missing saved old-term reply")?;
        let digest = saved
            .saved_digest
            .ok_or("missing saved old-term reply digest")?;
        let owner_after_list = nodes[owner].set(b'?', 0).await?;
        if saved_term != old_term
            || owner_after_list.term != old_term
            || owner_after_list.read != Some((old_term, old_context))
            || old_context <= after_context
            || owner_after_list.commit != base_commit
            || owner_after_list.last != base_commit
            || owner_after_list.applied != base_commit
        {
            return Err(format!(
                "captured old-term reply mismatch: old_term={old_term} saved_term={saved_term} owner_term={} read={:?} commit={} last={} applied={}",
                owner_after_list.term,
                owner_after_list.read,
                owner_after_list.commit,
                owner_after_list.last,
                owner_after_list.applied,
            )
            .into());
        }
        println!(
            "old_term_reply_captured owner={owner_id} capturer={} term={old_term} sha256={}",
            capturer + 1,
            hex_digest(&digest),
        );

        let new_baseline = advance_owner_term(&mut nodes, owner, old_term, base_commit).await?;
        let new_term = new_baseline.term;
        let before_commit = new_baseline.commit;
        if new_term <= old_term || before_commit <= base_commit {
            return Err(format!(
                "leadership did not advance cleanly: old_term={old_term} new_term={new_term} base_commit={base_commit} before_commit={before_commit}"
            )
            .into());
        }
        let capturer_status = nodes[capturer].set(b'?', 0).await?;
        assert_eq!(capturer_status.saved, Some((old_term, old_context)));
        assert_eq!(capturer_status.saved_digest, Some(digest));

        // Block current-term ReadIndex replies on both followers and watch for
        // the exact captured old-term reply after the leader steps it.
        set_follower_read_block(&mut nodes, owner, true).await?;
        nodes[owner].control(b'w', digest).await?;
        let before = nodes[owner].set(b'?', 0).await?;
        assert_eq!(before.role, "Leader");
        assert_eq!(before.term, new_term);
        assert_eq!(before.leader, owner_id);
        assert_eq!((before.last, before.commit, before.applied), (before_commit, before_commit, before_commit));
        assert_eq!(before.replies_observed, 0);

        let mut request = create(QUEUE);
        request.lock_duration_millis = Some(LOCK_MILLIS);
        println!(
            "old_term_create_submit client_calls=1 resubmissions=0 voter={owner_id} term={new_term} queue={NAMESPACE}/{QUEUE}"
        );
        let create_call = owner_admin.create_entity(admin_tls::request(request, &token));
        tokio::pin!(create_call);

        let guarded = async {
            let emitted = nodes[owner]
                .await_status_interval("new-term Create emitted its ReadIndex heartbeat", POLL_FAST, |s| {
                    s.read != before.read && s.read.is_some_and(|(term, _)| term == new_term)
                })
                .await?;
            let (_, fresh_context) = emitted.read.ok_or("missing fresh ReadIndex heartbeat")?;
            assert_ne!(fresh_context, old_context);
            assert_eq!(emitted.role, "Leader");
            assert_eq!(emitted.term, new_term);
            assert_eq!(emitted.confirmed_reads, before.confirmed_reads);
            assert_eq!((emitted.last, emitted.commit, emitted.applied), (before_commit, before_commit, before_commit));

            for count in 1..=REPLAY_COUNT {
                nodes[capturer].set(b'r', 0).await?;
                let observed = nodes[owner]
                    .await_status_interval(
                        "captured old-term reply stepped by new-term leader",
                        POLL_FAST,
                        |s| s.replies_observed == count,
                    )
                    .await?;
                assert_eq!(observed.role, "Leader");
                assert_eq!(observed.term, new_term);
                assert_eq!(observed.confirmed_reads, before.confirmed_reads);
                assert_eq!(
                    (observed.last, observed.commit, observed.applied),
                    (before_commit, before_commit, before_commit)
                );
                println!(
                    "old_term_create_replay_stepped count={count} old_term={old_term} new_term={new_term} owner={owner_id} capturer={} replies_observed={} confirmed_reads={} last={} commit={} applied={}",
                    capturer + 1,
                    observed.replies_observed,
                    observed.confirmed_reads,
                    observed.last,
                    observed.commit,
                    observed.applied,
                );
            }

            sleep(HOLD_WINDOW).await;
            let held = nodes[owner].set(b'?', 0).await?;
            assert_eq!(held.role, "Leader");
            assert_eq!(held.term, new_term);
            assert_eq!(held.replies_observed, REPLAY_COUNT);
            assert_eq!(held.confirmed_reads, before.confirmed_reads);
            assert_eq!(
                (held.last, held.commit, held.applied),
                (before_commit, before_commit, before_commit)
            );
            println!(
                "old_term_create_replay_held hold_ms={} owner={owner_id} term={new_term} replies_observed={} confirmed_reads={} last={} commit={} applied={}",
                HOLD_WINDOW.as_millis(),
                held.replies_observed,
                held.confirmed_reads,
                held.last,
                held.commit,
                held.applied,
            );
            Ok::<_, Box<dyn Error>>(())
        };

        tokio::select! {
            biased;
            result = &mut create_call => {
                return Err(format!(
                    "in-flight CreateEntity resolved before current-term follower replies were unblocked: {result:?}"
                )
                .into());
            }
            result = guarded => result?,
        }

        set_follower_read_block(&mut nodes, owner, false).await?;
        let created = timeout(WAIT, create_call).await??.into_inner();
        assert_eq!(
            (
                created.namespace.as_str(),
                created.path.as_str(),
                created.kind,
                created.lock_duration_millis,
            ),
            (
                NAMESPACE,
                QUEUE,
                EntityKind::Queue as i32,
                Some(LOCK_MILLIS),
            )
        );
        let after = nodes[owner].set(b'?', 0).await?;
        let winning_index = before_commit + 1;
        assert_eq!(after.role, "Leader");
        assert_eq!(after.term, new_term);
        assert_eq!(after.confirmed_reads, before.confirmed_reads + 1);
        assert_eq!(after.replies_observed, REPLAY_COUNT);
        assert_eq!(
            (after.last, after.commit, after.applied),
            (winning_index, winning_index, winning_index)
        );
        println!(
            "old_term_create_committed client_calls=1 resubmissions=0 owner={owner_id} old_term={old_term} term={} index={winning_index} confirmed_reads={} replies_observed={}",
            after.term,
            after.confirmed_reads,
            after.replies_observed,
        );

        let converged = common_prefix(
            &mut nodes,
            "converged post-create prefix",
            after.term,
            winning_index,
            Some(owner_id),
        )
        .await?;
        assert_eq!(
            (converged.term, converged.last, converged.commit, converged.applied),
            (after.term, winning_index, winning_index, winning_index)
        );

        let mut follower_admin =
            admin_tls::client(nodes[helper].process.admin, &cert, "localhost").await?;
        let fetched = timeout(
            WAIT,
            follower_admin.get_entity(admin_tls::request(
                wire::GetEntityRequest {
                    namespace: NAMESPACE.to_owned(),
                    path: QUEUE.to_owned(),
                    ..Default::default()
                },
                &token,
            )),
        )
        .await??
        .into_inner();
        assert_eq!(fetched, created);

        Ok(Committed {
            old_term,
            new_term,
            winning_term: after.term,
            index: winning_index,
        })
    })
    .await
    {
        Ok(result) => result,
        Err(error) => Err(error.into()),
    };

    let closed = close_nodes(&mut nodes).await;
    let committed = result?;
    let logs = closed?;
    assert_eq!(logs.len(), 3);
    verify_stores(&nodes, &identity, &committed)?;
    println!(
        "old_term_create_replay_agreement old_term={} new_term={} winning_term={} index={} ordinal=1 replays={REPLAY_COUNT} voters=3",
        committed.old_term, committed.new_term, committed.winning_term, committed.index,
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_old_term_reply_cannot_satisfy_inflight_native_create() -> Result {
    let mut fixture = Fixture(replica_fixture("switchyard-old-term-create-replay-")?);
    println!(
        "old_term_create_replay_fixture stores={}",
        fixture.0.path().display()
    );
    qualify(fixture.0.path()).await?;
    fixture.0.disable_cleanup(retain_fixture());
    Ok(())
}
