//! Debug-feature fixture: one inherited anonymous pipe, no control listener.

use std::{
    convert::Infallible,
    future::pending,
    io::{self, Write},
    os::fd::AsFd,
    time::Duration,
};

use cluster::consensus::{
    ConsensusIdentity,
    driver::{
        primary::PrimaryReplica,
        testing::{NetworkControl, ReadResponse},
    },
};
use serde_json::json;
use tokio::{io::AsyncReadExt, net::unix::pipe::Receiver, time::timeout};

use super::OwnerResult;

const CONTROL_LIMIT: u16 = 256;
const CONTROL_TIME: Duration = Duration::from_secs(75);

pub(super) struct Pipe {
    local: u64,
    input: Receiver,
}

pub(super) fn observe_store_open<T, E>(
    enabled: bool,
    open: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    if !enabled {
        return open();
    }
    eprintln!("partition fixture Fjall open started");
    let result = open();
    eprintln!(
        "partition fixture Fjall open returned success={}",
        result.is_ok()
    );
    result
}

pub(super) async fn with_controls(
    run: impl Future<Output = OwnerResult>,
    fixture: Option<(Pipe, NetworkControl)>,
    replica: PrimaryReplica,
) -> OwnerResult {
    match fixture {
        Some((pipe, control)) => tokio::select! {
            result = run => result,
            never = pipe.serve(control, replica) => match never {},
        },
        None => run.await,
    }
}

impl Pipe {
    pub(super) fn open(local: u64, identity: &ConsensusIdentity) -> io::Result<Option<Self>> {
        if std::env::var_os("SWITCHYARD_TEST_PARTITION_PIPE").as_deref() != Some("1".as_ref()) {
            return Ok(None);
        }
        let input = fixture_input(identity)?;
        eprintln!("partition fixture pipe attached");
        Ok(Some(Self { local, input }))
    }

    pub(super) async fn serve(
        mut self,
        links: NetworkControl,
        replica: PrimaryReplica,
    ) -> Infallible {
        eprintln!("partition fixture controls ready");
        let result = timeout(CONTROL_TIME, self.commands(&links, &replica)).await;
        links.pause_application(false);
        links.clear_process_fixture();
        if !matches!(result, Ok(Ok(()))) {
            eprintln!("partition fixture control ended: {result:?}");
        }
        pending().await
    }

    async fn commands(
        &mut self,
        links: &NetworkControl,
        replica: &PrimaryReplica,
    ) -> io::Result<()> {
        for id in 1..=CONTROL_LIMIT {
            let mut input = [0; 35];
            if let Err(error) = self.input.read_exact(&mut input).await {
                return if error.kind() == io::ErrorKind::UnexpectedEof {
                    Ok(())
                } else {
                    Err(error)
                };
            }
            if u16::from_be_bytes([input[0], input[1]]) != id {
                return Err(io::Error::other("unexpected partition control sequence"));
            }
            let peer = u64::from(input[3]);
            match input[2] {
                b'?' => {}
                b'b' if input[3] < 8 => {
                    links.block([1, 2, 3].map(|voter| {
                        if input[3] & (1 << (voter - 1)) != 0 {
                            voter
                        } else {
                            0
                        }
                    }));
                }
                b'l' => links
                    .partition_on_create([1, 2, 3].map(|id| if id == self.local { 0 } else { id })),
                b'v' if peer <= 1 => links.drop_campaign(peer == 1),
                b'h' if (1..=3).contains(&peer) && peer != self.local => links
                    .hold_read_reply(peer, input[4..20].try_into().expect("fixed context frame")),
                b'm' if peer <= 1 => links.block_read_responses(peer == 1),
                b'w' => {
                    links.watch_read_reply(input[3..].try_into().expect("fixed digest frame"));
                }
                b'r' if links.replay_read_reply() => {}
                b'A' if peer <= 1 => links.pause_application(peer == 1),
                b'D' if (1..=3).contains(&peer)
                    && peer != self.local
                    && links.arm_native_create_reply_loss(peer) => {}
                _ => return Err(io::Error::other("invalid or unavailable partition control")),
            }
            // A matched reply is recorded only after publishing its effects.
            let replies_observed = links.observed_read_replies();
            let status = replica.driver_status();
            let read = |value: ReadResponse| (value.term, value.context);
            let report = json!({
                    "id": id,
                    "role": format!("{:?}", status.role),
                    "term": status.term,
                    "leader": status.leader_id,
                    "last": status.observed_last,
                    "commit": status.observed_commit,
                    "applied": status.applied,
                    "confirmed_reads": status.read_indexes_confirmed,
                    "tail": links.partition_tail(),
                    "read": links.last_read().map(read),
                    "saved": links.saved_read_reply().map(read),
                    "saved_digest": links.saved_read_reply_digest(),
                    "replies_observed": replies_observed,
            });
            // Tracing also writes to the child log. Emit the complete bounded
            // receipt in one write so it cannot be split by a tracing record.
            io::stderr().write_all(format!("PARTITION {report}\n").as_bytes())?;
        }
        Err(io::Error::other(
            "partition control command bound exhausted",
        ))
    }
}

pub(super) fn fixture_input(identity: &ConsensusIdentity) -> io::Result<Receiver> {
    if identity.cluster() != "server-fixture"
        || identity.group() != "orders"
        || identity.namespace().as_str() != "tenant"
        || identity.voters().each_ref().map(|voter| voter.id) != [1, 2, 3]
        || !std::fs::read_link("/proc/self/fd/0")?
            .as_os_str()
            .as_encoded_bytes()
            .starts_with(b"pipe:[")
    {
        return Err(io::Error::other(
            "fixture controls require an isolated fixture pipe",
        ));
    }
    Receiver::from_owned_fd(std::io::stdin().as_fd().try_clone_to_owned()?)
}
