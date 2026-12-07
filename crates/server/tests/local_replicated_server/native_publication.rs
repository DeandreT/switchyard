//! One healthy original across three ordinary server processes.

use std::{collections::BTreeMap, io::Read};

use super::*;

const VOTERS: [u64; 3] = [1, 2, 3];
const QUEUE: &str = "healthy-create";
const LOG_BYTES: u64 = 64 * 1024;
const VOTER_LOG_FILTER: &str = "off,server::shutdown=info,server::admin_listener=debug,switchyard=info,switchyard::local_replication=debug,\
     fjall::db=info,fjall::keyspace=debug,switchyard_publication=debug";
const PUBLICATION_EVENTS: [&str; 11] = [
    "startup_store_opened",
    "startup_primary_bound",
    "durable_commit",
    "persisted_append",
    "response_staged",
    "response_committed",
    "indexed_apply",
    "publish_result",
    "result_sent",
    "forwarded_reply",
    "observation_limit",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Position {
    term: u64,
    index: u64,
    ordinal: u64,
}

impl Position {
    fn from_reply(line: &str) -> Option<Self> {
        Some(Self {
            term: log_field(line, "term")?,
            index: log_field(line, "index")?,
            ordinal: log_field(line, "ordinal")?,
        })
    }

    fn same_entry(self, line: &str) -> bool {
        log_field(line, "term") == Some(self.term) && log_field(line, "index") == Some(self.index)
    }
}

fn event(line: &str, kind: &str) -> bool {
    line.split_ascii_whitespace().any(|field| {
        field
            .strip_prefix("event=")
            .is_some_and(|value| value.trim_matches('"') == kind)
    })
}

fn read_log(node: &Process) -> Result<String> {
    let mut log = String::new();
    File::open(&node.log)?
        .take(LOG_BYTES + 1)
        .read_to_string(&mut log)?;
    if log.len() as u64 > LOG_BYTES || log.lines().any(|line| event(line, "observation_limit")) {
        return Err(format!("publication observation over limit: {}", node.log.display()).into());
    }
    Ok(log)
}

async fn observe<T>(nodes: &mut [Process], select: impl Fn(&[String]) -> Option<T>) -> Result<T> {
    timeout(WAIT, async {
        loop {
            let logs = nodes.iter().map(read_log).collect::<Result<Vec<_>>>()?;
            for node in &mut *nodes {
                if let Some(status) = node.child.try_wait()? {
                    return Err(format!(
                        "voter PID {} exited before observation: {status}",
                        node.child.id()
                    )
                    .into());
                }
            }
            if let Some(value) = select(&logs) {
                return Ok(value);
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await?
}

fn startup_leader(logs: &[String]) -> Option<(u64, u64)> {
    let initial = |log: &str| {
        let line = log
            .lines()
            .rev()
            .find(|line| event(line, "durable_commit"))?;
        Some((log_field(line, "term")?, log_field(line, "leader")?))
    };
    let (term, leader) = initial(&logs[0])?;
    (term > 0
        && VOTERS.contains(&leader)
        && logs.iter().all(|log| initial(log) == Some((term, leader))))
    .then_some((term, leader))
}

fn diagnostic_kind(line: &str) -> Option<&'static str> {
    let (_, record) = line.split_once(' ')?;
    let (level, body) = record.trim_start().split_once(' ')?;
    if level != "DEBUG" {
        return None;
    }
    match body {
        "native administration broker stopped" => Some("admin_broker_stopped"),
        "native administration quorum request unavailable" => Some("admin_quorum_unavailable"),
        _ if body.starts_with("local replica changed leadership ") => Some("epoch"),
        _ => PUBLICATION_EVENTS
            .into_iter()
            .find(|kind| event(body, kind)),
    }
}

fn report_record(context: &str, voter: u64, kind: &str, count: usize, line: usize, record: &str) {
    // Never carry a raw field value into libtest output. Roles and flags
    // are allowlisted; all other values are parsed as bounded integers.
    let mut fields = Vec::new();
    for key in [
        "voter",
        "term",
        "index",
        "ordinal",
        "peer",
        "leader",
        "commit",
        "applied",
        "previous_commit",
    ] {
        if let Some(value) = log_field(record, key) {
            fields.push(format!("{key}={value}"));
        }
    }
    for flag in [
        "role=Leader",
        "role=Follower",
        "role=Candidate",
        "role=PreCandidate",
        "queue_created=true",
        "queue_created=false",
        "delivered=true",
        "delivered=false",
    ] {
        if record.split_ascii_whitespace().any(|field| field == flag) {
            fields.push(flag.to_owned());
        }
    }
    eprintln!(
        "publication_diagnostic context={context} voter_file={voter} kind={kind} count={count} line={} {}",
        line + 1,
        fields.join(" ")
    );
}

fn report_gate(logs: &[String], term: u64, leader: u64, ingress: u64) {
    eprintln!("publication_route startup_term={term} startup_leader={leader} ingress={ingress}");
    for (voter, log) in VOTERS.into_iter().zip(logs) {
        let complete = log.rsplit_once('\n').map_or("", |(prefix, _)| prefix);
        for kind in ["durable_commit", "epoch"] {
            if let Some((line, record)) = complete
                .lines()
                .enumerate()
                .filter(|(_, record)| diagnostic_kind(record) == Some(kind))
                .last()
            {
                report_record("gate_latest", voter, kind, 1, line, record);
            }
        }
    }
}

fn report_voter_failure(voter: u64, node: &Process) -> std::io::Result<()> {
    let mut bytes = Vec::new();
    File::open(&node.log)?
        .take(LOG_BYTES + 1)
        .read_to_end(&mut bytes)?;
    let truncated = bytes.len() as u64 > LOG_BYTES;
    bytes.truncate(LOG_BYTES as usize);
    // Join can fail while a voter is still writing. Report only complete
    // lines in the bounded prefix and explicitly mark omitted bytes.
    let complete = bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    let incomplete_line = complete != bytes.len();
    let log = String::from_utf8_lossy(&bytes[..complete]);
    let mut kinds = BTreeMap::new();
    for (line, record) in log.lines().enumerate() {
        if let Some(kind) = diagnostic_kind(record) {
            let (_, last, count) = kinds.entry(kind).or_insert(((line, record), None, 0));
            if *count != 0 {
                *last = Some((line, record));
            }
            *count += 1;
        }
    }
    eprintln!(
        "publication_voter_diagnostics voter_file={voter} kinds={} prefix_truncated={truncated} incomplete_line={incomplete_line}",
        kinds.len()
    );
    for (kind, ((line, record), last, count)) in kinds {
        report_record("failure_first", voter, kind, count, line, record);
        if let Some((line, record)) = last {
            report_record("failure_last", voter, kind, count, line, record);
        }
    }
    Ok(())
}

fn completed_observation(logs: &[String], ingress: u64) -> Option<()> {
    let reply = logs[(ingress - 1) as usize]
        .lines()
        .find(|line| event(line, "forwarded_reply"))?;
    let position = Position::from_reply(reply)?;
    let leader = log_field(reply, "peer")?;
    let owner_log = logs.get(usize::try_from(leader.checked_sub(1)?).ok()?)?;
    // Publication can wake the forwarder before the owner logs send success.
    // Wait for the matching record without treating it as a wire timestamp.
    let sent = owner_log
        .lines()
        .any(|line| event(line, "result_sent") && Position::from_reply(line) == Some(position));
    let applied = VOTERS.into_iter().zip(logs).all(|(voter, log)| {
        log.lines().any(|line| {
            event(line, "indexed_apply")
                && Position::from_reply(line) == Some(position)
                && log_field(line, "voter") == Some(voter)
                && line
                    .split_ascii_whitespace()
                    .any(|value| value == "queue_created=true")
        })
    });
    (sent && applied).then_some(())
}

fn unique(log: &str, kind: &str, matches: impl Fn(&str) -> bool) -> Result<usize> {
    let mut found = log
        .lines()
        .enumerate()
        .filter(|(_, line)| event(line, kind) && matches(line));
    let (line, _) = found.next().ok_or_else(|| format!("missing {kind}"))?;
    if found.next().is_some() {
        return Err(format!("duplicate {kind}").into());
    }
    Ok(line)
}

fn require(observed: bool, missing: &'static str) -> Result {
    if observed {
        Ok(())
    } else {
        Err(missing.into())
    }
}

fn verify_trace(logs: &[String], ingress: u64) -> Result<Position> {
    let ingress_log = &logs[(ingress - 1) as usize];
    let reply_line = unique(ingress_log, "forwarded_reply", |_| true)?;
    let reply = ingress_log
        .lines()
        .nth(reply_line)
        .ok_or("missing ingress reply")?;
    let position = Position::from_reply(reply).ok_or("incomplete position in forwarded reply")?;
    let leader = log_field(reply, "peer").ok_or("missing reply owner")?;
    require(
        VOTERS.contains(&leader) && ingress != leader && log_field(reply, "voter") == Some(ingress),
        "the native response did not have a matching remote owner",
    )?;
    let leader_log = &logs[(leader - 1) as usize];
    let owner_line =
        |line: &str| position.same_entry(line) && log_field(line, "voter") == Some(leader);
    let exact_result = |line: &str| Position::from_reply(line) == Some(position);
    let stepped = unique(leader_log, "response_committed", owner_line)?;
    let response = leader_log
        .lines()
        .nth(stepped)
        .ok_or("missing decisive response")?;
    let follower = log_field(response, "peer").ok_or("missing decisive follower")?;
    require(
        VOTERS.contains(&follower)
            && follower != leader
            && log_field(response, "previous_commit").is_some_and(|before| before < position.index),
        "no distinct configured follower advanced the commit",
    )?;
    let follower_log = &logs[(follower - 1) as usize];
    let follower_append = unique(follower_log, "persisted_append", |line| {
        position.same_entry(line) && log_field(line, "voter") == Some(follower)
    })?;
    let staged = follower_log
        .lines()
        .position(|line| {
            event(line, "response_staged")
                && position.same_entry(line)
                && log_field(line, "voter") == Some(follower)
                && log_field(line, "peer") == Some(leader)
        })
        .ok_or("missing matching positive follower response")?;
    require(
        follower_append < staged,
        "follower staged success before completed append",
    )?;
    // The fixed, fresh term/index and configured sender/recipient bind the
    // response across files. Line numbers are compared only within one log.
    let committed = unique(leader_log, "durable_commit", |line| {
        owner_line(line) && log_field(line, "leader") == Some(leader)
    })?;
    let published = unique(leader_log, "publish_result", exact_result)?;
    let sent = unique(leader_log, "result_sent", |line| {
        exact_result(line)
            && line
                .split_ascii_whitespace()
                .any(|value| value == "delivered=true")
    })?;
    require(
        stepped < committed && published < sent,
        "missing commit or publication order",
    )?;
    for (voter, log) in VOTERS.into_iter().zip(logs) {
        let append = unique(log, "persisted_append", |line| {
            position.same_entry(line) && log_field(line, "voter") == Some(voter)
        })?;
        let apply = unique(log, "indexed_apply", |line| {
            exact_result(line)
                && log_field(line, "voter") == Some(voter)
                && line
                    .split_ascii_whitespace()
                    .any(|value| value == "queue_created=true")
        })?;
        require(append < apply, "indexed apply precedes completed append")?;
        if voter == leader {
            require(
                append < stepped && committed < apply && apply < published,
                "missing leader append, commit, apply or publication order",
            )?;
        }
        for (line, record) in log
            .lines()
            .enumerate()
            .filter(|(_, line)| position.same_entry(line))
        {
            println!(
                "publication_observation voter_file={voter} line={} {record}",
                line + 1
            );
        }
    }
    println!(
        "publication_chain_observed term={} index={} ordinal={} leader={leader} decisive_follower={follower} ingress={ingress} client_ok=true",
        position.term, position.index, position.ordinal
    );
    Ok(position)
}

async fn close_group(nodes: &mut [Process], phase: &str) -> Result<Vec<(ExitStatus, String)>> {
    let mut outcome = Ok(());
    for (i, node) in nodes.iter_mut().enumerate() {
        let signal = match node.child.try_wait() {
            Ok(None) => node.signal(),
            Ok(Some(status)) => {
                Err(format!("voter {} exited before graceful shutdown: {status}", i + 1).into())
            }
            Err(error) => Err(error.into()),
        };
        println!(
            "publication_stop phase={phase} voter={} pid={} requested={}",
            i + 1,
            node.child.id(),
            signal.is_ok()
        );
        outcome = outcome.and(signal);
    }
    let deadline = Instant::now() + WAIT;
    let mut originals = Vec::with_capacity(nodes.len());
    for (i, node) in nodes.iter_mut().enumerate() {
        let waited = timeout_at(deadline, async {
            loop {
                if let Some(status) = node.child.try_wait()? {
                    return Ok::<_, std::io::Error>(status);
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
        match waited {
            Ok(Ok(status)) => {
                println!(
                    "publication_exit voter={} pid={} raw_status={} status={status} force_cleanup=false",
                    i + 1,
                    node.child.id(),
                    {
                        use std::os::unix::process::ExitStatusExt;
                        status.into_raw()
                    }
                );
                let log = read_log(node);
                match log {
                    Ok(log) => originals.push((status, log)),
                    Err(error) => outcome = outcome.and(Err(error)),
                }
            }
            Ok(Err(error)) => {
                eprintln!(
                    "publication_exit voter={} pid={} status=unknown: {error}",
                    i + 1,
                    node.child.id()
                );
                outcome = outcome.and(Err(error.into()));
            }
            Err(error) => {
                eprintln!(
                    "publication_exit voter={} pid={} status=not_reaped force_cleanup=false",
                    i + 1,
                    node.child.id()
                );
                outcome = outcome.and(Err(error.into()));
            }
        }
    }
    outcome?;
    Ok(originals)
}

fn verify_retained(nodes: &[Process], identity: &ConsensusIdentity, position: Position) -> Result {
    let mut original = None;
    for (voter, node) in VOTERS.into_iter().zip(nodes) {
        let copy = inspection_copy(&node.store)?;
        let raft = retained_raft(copy.path(), identity, voter)?;
        let bytes = committed_original(&raft, position.term, position.index)?;
        let entry = raft
            .read_entries(position.index, 1)?
            .pop()
            .ok_or("missing original context")?;
        let (applied, state) = persisted(copy.path())?;
        let ordinal = position
            .ordinal
            .checked_sub(1)
            .ok_or("invalid applied ordinal")?;
        let projected = applied
            .get(usize::try_from(ordinal)?)
            .ok_or("missing applied original")?;
        require(
            projected == &bytes,
            "F0/F1 do not contain the exact F2 original",
        )?;
        let proposal = DurableProposal::decode(&bytes)?;
        let command = proposal.command();
        let CommandKind::CreateQueue { config } = &command.kind else {
            return Err("retained original is not a native Create".into());
        };
        require(
            &command.namespace == identity.namespace() && command.entity.as_str() == QUEUE,
            "retained native Create has the wrong entity",
        )?;
        require(
            state
                .queue_config(&command.namespace, &command.entity)?
                .as_ref()
                == Some(config),
            "retained queue configuration differs from the original Create",
        )?;
        let exact = (bytes, entry.context.to_vec());
        match &original {
            Some(previous) => require(&exact == previous, "retained originals differ")?,
            None => original = Some(exact),
        }
        println!(
            "publication_retained voter={voter} term={} index={} ordinal={} exact_original_and_effect=true",
            position.term, position.index, position.ordinal
        );
    }
    Ok(())
}

#[tokio::test]
async fn native_create_publishes_after_observed_durable_majority_and_apply() -> Result {
    // Preserve evidence on failure, even if a child could not be joined.
    let root = tempfile::Builder::new()
        .prefix("switchyard-native-publication-")
        .disable_cleanup(true)
        .tempdir()?;
    let cert = write_admin_identity(root.path())?;
    let lease = EndpointLease::reserve()?;
    let endpoints = lease.addresses();
    let voters = voter_placement(endpoints);
    let identity = ConsensusIdentity::new(
        "server-fixture".into(),
        "orders".into(),
        NamespaceName::new(NAMESPACE)?,
        std::array::from_fn(|i| Voter {
            id: VOTERS[i],
            endpoint: endpoints[i * 4],
        }),
    )?;
    println!("publication_fixture {}", root.path().display());
    let mut nodes = Vec::new();
    let observed: Result<_> = async {
        for voter in 1..=3 {
            let mut node = Process::start_with_default_timers(
                root.path(),
                voter,
                endpoints,
                &voters,
                |command| {
                    command
                        .env("RUST_LOG", VOTER_LOG_FILTER)
                        .env_remove("SWITCHYARD_TRACE_RECEIVE_LINK")
                        .env_remove("SWITCHYARD_TRACE_RECEIVE_ENTITY")
                        .env_remove("SWITCHYARD_TRACE_SESSION_QUEUE_CREATE");
                },
            )?;
            node.graceful_only = true;
            println!("publication_start voter={voter} pid={}", node.child.id());
            nodes.push(node);
        }
        let ingress = observe(&mut nodes, |logs| {
            let (term, leader) = startup_leader(logs)?;
            let ingress = VOTERS.into_iter().find(|&voter| voter != leader)?;
            report_gate(logs, term, leader, ingress);
            Some(ingress)
        })
        .await
        .map_err(|error| format!("replica startup observation failed: {error}"))?;
        let address = nodes[(ingress - 1) as usize].admin;
        let token = admin_tls::sign(admin_tls::claims("operator"));
        let reply = timeout(WAIT, async {
            let mut admin = admin_tls::client(address, &cert, "localhost").await?;
            let response = admin
                .create_entity(admin_tls::request(create(QUEUE), &token))
                .await?;
            Ok::<_, Box<dyn Error>>(response)
        })
        .await??
        .into_inner();
        if reply.namespace != NAMESPACE
            || reply.path != QUEUE
            || reply.kind != EntityKind::Queue as i32
        {
            return Err("native Create returned the wrong entity".into());
        }
        println!("publication_client status=OK ingress={ingress}");
        observe(&mut nodes, |logs| completed_observation(logs, ingress)).await?;
        let logs = nodes.iter().map(read_log).collect::<Result<Vec<_>>>()?;
        verify_trace(&logs, ingress)
    }
    .await;

    let phase = if observed.is_ok() {
        "after_convergence"
    } else {
        "failed_fixture_cleanup"
    };
    let joined = close_group(&mut nodes, phase).await;
    if let Err(error) = &observed {
        eprintln!("publication observation failed: {error}");
        if let Ok(originals) = &joined {
            eprintln!(
                "publication cleanup collected {} voter waits",
                originals.len()
            );
        }
    }
    if let Err(error) = &joined {
        eprintln!("publication cleanup failed: {error}");
    }
    let verified = observed.and_then(|position| {
        let closed = joined?;
        require(closed.len() == 3, "missing closed voter")?;
        for (status, log) in &closed {
            verify_shutdown(*status, log)?;
        }
        verify_retained(&nodes, &identity, position)?;
        Ok(position)
    });
    let position = match verified {
        Ok(position) => position,
        Err(error) => {
            let retained = root.keep();
            eprintln!("publication attempt retained at {}", retained.display());
            for (voter, node) in VOTERS.into_iter().zip(&nodes) {
                if report_voter_failure(voter, node).is_err() {
                    eprintln!("publication_voter_diagnostics voter_file={voter} log=unavailable");
                }
            }
            return Err(error);
        }
    };
    if std::env::var_os("SWITCHYARD_RETAIN_LOCAL_SERVER_FIXTURE").is_none() {
        root.close()?;
    }
    println!(
        "publication_verified term={} index={} ordinal={}",
        position.term, position.index, position.ordinal
    );
    Ok(())
}
