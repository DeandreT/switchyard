//! Native TLS reply loss and cancellation, each on a fresh fixed group.

use super::*;
use admin_api::rpc::MUTATION_OUTCOME_UNKNOWN;
use domain::IndexedWriter;
use std::os::unix::process::ExitStatusExt;

const LOST: &str = "native-lost-reply";
const CANCELLED: &str = "native-cancelled-create";
const REQUEST_WINDOW: Duration = Duration::from_millis(2750);
const GROUP_WINDOW: Duration = Duration::from_secs(100);

#[derive(Clone, Copy)]
enum Case {
    Loss,
    Cancellation,
}

impl Case {
    fn queue(self) -> &'static str {
        match self {
            Self::Loss => LOST,
            Self::Cancellation => CANCELLED,
        }
    }
}

fn event(line: &str, name: &str) -> bool {
    line.split_ascii_whitespace()
        .filter_map(|field| field.strip_prefix("event="))
        .any(|value| value.trim_matches('"') == name)
}

fn unique(log: &str, name: &str, select: impl Fn(&str) -> bool) -> Result<usize> {
    let mut lines = log
        .lines()
        .enumerate()
        .filter(|(_, line)| event(line, name) && select(line));
    let (index, _) = lines
        .next()
        .ok_or_else(|| format!("missing {name} receipt"))?;
    if lines.next().is_some() {
        return Err(format!("multiple {name} receipts").into());
    }
    Ok(index)
}

async fn caught_up(nodes: &mut [VoterProcess]) -> Result<(usize, u64, u64)> {
    let baseline = nodes[0]
        .await_status("initial caught-up quorum", |s| {
            s.leader != 0 && s.commit > 0 && s.last == s.commit && s.applied == s.commit
        })
        .await?;
    for node in nodes {
        node.await_status("common applied baseline", |s| {
            s.term == baseline.term
                && s.leader == baseline.leader
                && s.last == baseline.commit
                && s.commit == baseline.commit
                && s.applied == baseline.commit
        })
        .await?;
    }
    Ok((
        usize::try_from(baseline.leader)? - 1,
        baseline.term,
        baseline.commit,
    ))
}

async fn lose_reply(
    nodes: &mut [VoterProcess],
    owner: usize,
    ingress: usize,
    admin: &mut EntityServiceClient<Channel>,
    token: &str,
) -> Result {
    nodes[owner].set(b'D', u8::try_from(ingress + 1)?).await?;
    let reply = match timeout(
        WAIT,
        admin.create_entity(admin_tls::request(create(LOST), token)),
    )
    .await?
    {
        Err(status) => status,
        Ok(_) => return Err("fixture returned the applied owner reply".into()),
    };
    println!("native_create_reply_loss client_calls=1 resubmissions=0 {reply}");
    if reply.code() != Code::Internal || reply.message() != MUTATION_OUTCOME_UNKNOWN {
        return Err(format!("unexpected native reply: {reply}").into());
    }
    Ok(())
}

async fn cancel_create(
    owner: &mut VoterProcess,
    term: u64,
    before: u64,
    mut admin: EntityServiceClient<Channel>,
    token: &str,
) -> Result {
    owner.set(b'A', 1).await?;
    let request = admin_tls::request(create(CANCELLED), token);
    let deadline = Instant::now() + REQUEST_WINDOW;
    let mut original = tokio::spawn(async move { admin.create_entity(request).await });
    let committed = tokio::select! {
        ended = &mut original => {
            return Err(format!("native original ended before cancellation: {ended:?}").into());
        }
        status = timeout_at(deadline, owner.await_status("commit while apply is paused", |s| {
            s.role == "Leader" && s.term == term && s.last == before + 1
                && s.commit == before + 1 && s.applied == before
        })) => status,
    };
    original.abort();
    let cancelled = original.await;
    let committed = committed??;
    if !matches!(cancelled, Err(error) if error.is_cancelled()) {
        return Err("original native call was not cancelled".into());
    }
    timeout_at(
        deadline,
        owner.process.wait_log(|line| event(line, "waiter_dropped")),
    )
    .await??;
    let held = timeout_at(deadline, owner.set(b'?', 0)).await??;
    if (held.term, held.last, held.commit, held.applied)
        != (term, committed.last, committed.commit, before)
    {
        return Err("durable commit or paused application changed before release".into());
    }
    println!(
        "native_create_before_release client_calls=1 cancelled=true waiter_dropped=true term={term} last={} commit={} applied={}",
        held.last, held.commit, held.applied
    );
    timeout_at(deadline, owner.set(b'A', 0)).await??;
    owner
        .process
        .wait_log(|line| event(line, "retained_create_completed"))
        .await?;
    Ok(())
}

fn verify_trace(
    logs: &[String],
    case: Case,
    owner: usize,
    ingress: usize,
    term: u64,
    index: u64,
) -> Result<u64> {
    let leader = &logs[owner];
    let owner_id = (owner + 1) as u64;
    let ingress_id = (ingress + 1) as u64;
    let exact = |line: &str| {
        log_field(line, "term") == Some(term) && log_field(line, "index") == Some(index)
    };
    let applied = unique(leader, "indexed_apply", |line| {
        exact(line) && line.contains("queue_created=true")
    })?;
    let ordinal = log_field(leader.lines().nth(applied).unwrap(), "ordinal")
        .ok_or("missing applied ordinal")?;
    let commit = unique(leader, "durable_commit", |line| {
        exact(line)
            && log_field(line, "voter") == Some(owner_id)
            && log_field(line, "leader") == Some(owner_id)
    })?;
    let response = unique(leader, "response_committed", |line| {
        exact(line) && log_field(line, "voter") == Some(owner_id)
    })?;
    let follower =
        log_field(leader.lines().nth(response).unwrap(), "peer").ok_or("missing decisive voter")?;
    assert!((1..=3).contains(&follower) && follower != owner_id);
    let follower_log = &logs[usize::try_from(follower)? - 1];
    let append = unique(follower_log, "persisted_append", exact)?;
    let staged = follower_log
        .lines()
        .position(|line| {
            event(line, "response_staged")
                && exact(line)
                && log_field(line, "peer") == Some(owner_id)
        })
        .ok_or("missing decisive follower's positive response")?;
    let owner_append = unique(leader, "persisted_append", exact)?;
    let published = unique(leader, "publish_result", |line| {
        exact(line) && log_field(line, "ordinal") == Some(ordinal)
    })?;
    let sent = unique(leader, "result_sent", |line| {
        exact(line)
            && log_field(line, "ordinal") == Some(ordinal)
            && line.contains("delivered=true")
    })?;
    assert!(
        append < staged
            && owner_append < response
            && response < commit
            && commit < applied
            && applied < published
            && published < sent
    );
    let count = |kind| {
        logs.iter()
            .flat_map(|log| log.lines())
            .filter(|line| event(line, kind))
            .count()
    };
    assert_eq!(count("native_create"), 1);
    unique(&logs[ingress], "native_create", |_| true)?;
    assert_eq!(count("forwarded_reply"), 0);
    match case {
        Case::Loss => {
            assert_eq!(count("forwarded_request"), 1);
            let exchange = |line: &str| {
                log_field(line, "ingress") == Some(ingress_id)
                    && log_field(line, "owner") == Some(owner_id)
            };
            let handoff = unique(&logs[ingress], "forwarded_request", exchange)?;
            assert_eq!(count("forwarded_reply_closed"), 1);
            let closed = unique(&logs[ingress], "forwarded_reply_closed", exchange)?;
            assert!(handoff < closed);
            assert_eq!(count("reply_dropped"), 1);
            let drop = unique(leader, "reply_dropped", |line| {
                exact(line)
                    && log_field(line, "ordinal") == Some(ordinal)
                    && log_field(line, "ingress") == Some(ingress_id)
                    && log_field(line, "owner") == Some(owner_id)
            })?;
            // The awakened forwarding task may run before the sender logs
            // result_sent; publish_result is recorded before the channel send.
            assert!(published < drop);
        }
        Case::Cancellation => {
            let dropped = unique(leader, "waiter_dropped", |_| true)?;
            let completed = unique(leader, "retained_create_completed", |line| {
                line.contains("backend_ok=true") && line.contains("delivered=false")
            })?;
            assert!(commit < dropped && dropped < applied && published < completed);
            assert_eq!(count("reply_dropped"), 0);
            assert_eq!(count("forwarded_request"), 0);
            assert_eq!(count("forwarded_reply_closed"), 0);
        }
    }
    for (slot, log) in logs.iter().enumerate() {
        for (line, receipt) in log.lines().enumerate() {
            if exact(receipt)
                || [
                    "native_create",
                    "forwarded_request",
                    "forwarded_reply_closed",
                    "waiter_dropped",
                    "retained_create_completed",
                ]
                .iter()
                .any(|name| event(receipt, name))
            {
                println!(
                    "native_boundary_trace voter={} line={} {receipt}",
                    slot + 1,
                    line + 1
                );
            }
        }
    }
    println!(
        "native_create_owner case={} owner={owner_id} ingress={ingress_id} decisive_voter={follower} term={term} index={index} ordinal={ordinal}",
        case.queue()
    );
    Ok(ordinal)
}

fn verify_stores(
    nodes: &[VoterProcess],
    identity: &ConsensusIdentity,
    name: &str,
    term: u64,
    index: u64,
    ordinal: u64,
) -> Result {
    let mut expected = None;
    let target = EntityPath::new(name)?;
    for (slot, voter) in nodes.iter().enumerate() {
        let copy = inspection_copy(&voter.process.store)?;
        let raft = retained_raft(copy.path(), identity, (slot + 1) as u64)?;
        assert_eq!(raft.hard_state()?.commit, index);
        assert_eq!(raft.last_index()?, index);
        let prefix = committed_prefix(&raft, index)?;
        let entry = prefix.last().ok_or("missing exact committed entry")?;
        assert_eq!((entry.term, entry.index), (term, index));
        assert!(
            entry.context.is_empty(),
            "native Create has empty F2 context"
        );
        let proposal = DurableProposal::decode(&entry.data)?;
        let command = proposal.command();
        assert_eq!(
            (&command.namespace, &command.entity),
            (identity.namespace(), &target)
        );
        let CommandKind::CreateQueue { config } = &command.kind else {
            return Err("retained original is not the issued Create".into());
        };
        let (originals, machine) = persisted(copy.path())?;
        assert_eq!(originals.len() as u64, ordinal);
        assert_eq!(
            originals.last().map(Vec::as_slice),
            Some(entry.data.as_ref())
        );
        assert_eq!(
            originals
                .iter()
                .filter(|bytes| {
                    DurableProposal::decode(bytes).is_ok_and(|p| {
                        p.command().entity == target
                            && matches!(p.command().kind, CommandKind::CreateQueue { .. })
                    })
                })
                .count(),
            1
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
            assert_eq!(&same, expected);
        } else {
            expected = Some(same);
        }
        println!(
            "native_create_retained voter={} term={term} index={index} ordinal={ordinal}",
            slot + 1
        );
    }
    Ok(())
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
    for node in nodes {
        let observed: Result<_> = match timeout_at(deadline, node.process.wait()).await {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        let observed = observed.and_then(|(status, log)| {
            println!(
                "native_boundary_exit pid={} raw_status={} status={status} forced=false",
                node.process.child.id(),
                status.into_raw()
            );
            if log.len() > 128 * 1024 || log.lines().any(|line| event(line, "observation_limit")) {
                return Err("native boundary log exceeded its observation bound".into());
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

async fn qualify(case: Case) -> Result {
    let mut root = tempfile::Builder::new()
        .prefix("switchyard-native-reply-boundary-")
        .disable_cleanup(true)
        .tempdir()?;
    println!(
        "native_boundary_fixture case={} stores={}",
        case.queue(),
        root.path().display()
    );
    let cert = write_admin_identity(root.path())?;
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
    let mut nodes = Vec::new();
    let result: Result<_> = match timeout(GROUP_WINDOW, async {
        for slot in 0..3 {
            let node = VoterProcess::start_with(root.path(), slot, endpoints, &voters, |command| {
                // Keep timer mutations out of the primary's single admission slot.
                command.args(["--sweep-interval-millis", "300000"]).env(
                    "RUST_LOG",
                    "info,server::shutdown=info,switchyard_publication=debug,switchyard_native_boundary=debug",
                );
            })
            .await?;
            nodes.push(node);
        }
        for node in &mut nodes {
            node.ready().await?;
        }
        let (owner, term, before) = caught_up(&mut nodes).await?;
        let ingress = match case {
            Case::Loss => (owner + 1) % 3,
            Case::Cancellation => owner,
        };
        let address = nodes[ingress].process.admin;
        let mut admin = admin_tls::client(address, &cert, "localhost").await?;
        match case {
            Case::Loss => lose_reply(&mut nodes, owner, ingress, &mut admin, &token).await?,
            Case::Cancellation => {
                cancel_create(&mut nodes[owner], term, before, admin, &token).await?;
            }
        }
        let index = before + 1;
        for node in &mut nodes {
            node.await_status("converged exact Create", |s| {
                s.term == term && s.commit == index && s.last == index && s.applied == index
            }).await?;
        }
        if matches!(case, Case::Cancellation) {
            let confirmed = nodes[owner].set(b'?', 0).await?.confirmed_reads;
            let mut reader = admin_tls::client(address, &cert, "localhost").await?;
            let entity = timeout(WAIT, reader.get_entity(admin_tls::request(
                wire::GetEntityRequest {
                    namespace: NAMESPACE.to_owned(),
                    path: CANCELLED.to_owned(),
                    ..Default::default()
                },
                &token,
            ))).await??.into_inner();
            let after = nodes[owner].set(b'?', 0).await?;
            if (entity.namespace.as_str(), entity.path.as_str(), entity.kind)
                != (NAMESPACE, CANCELLED, EntityKind::Queue as i32)
                || after.term != term || after.confirmed_reads != confirmed + 1
            {
                return Err("separate quorum Get did not confirm the original Create".into());
            }
            println!("native_boundary_quorum_get term={term} index={index} confirmed_reads={}", after.confirmed_reads);
        }
        Ok((owner, ingress, term, index))
    }).await {
        Ok(result) => result,
        Err(error) => Err(error.into()),
    };
    let logs = close_nodes(&mut nodes).await;
    let (owner, ingress, term, index) = result?;
    let logs = logs?;
    let ordinal = verify_trace(&logs, case, owner, ingress, term, index)?;
    verify_stores(&nodes, &identity, case.queue(), term, index, ordinal)?;
    root.disable_cleanup(std::env::var_os("SWITCHYARD_RETAIN_LOCAL_SERVER_FIXTURE").is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postcommit_forwarded_create_reply_loss_is_native_unknown() -> Result {
    qualify(Case::Loss).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_native_create_applies_once_after_waiter_drops() -> Result {
    qualify(Case::Cancellation).await
}
