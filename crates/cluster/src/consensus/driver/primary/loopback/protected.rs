//! One admitted stream, one request, and only the destination's own primary.

use super::{link::Channel, *};
#[cfg(test)]
use crate::consensus::driver::application::protected::replica::forward::dispatch::Frame;
use crate::consensus::driver::application::protected::{
    checked_original,
    replica::forward::{BUDGET, Control},
};
use auth::workload::AdmittedWorkloadStream;
use domain::{
    DurableProposalAuthority, DurableProposalError, MessageContent, Timestamp, TransactionPlacement,
};

impl PrimaryRouter {
    pub(in crate::consensus::driver) fn protected_forward(control: Control) -> Self {
        Self {
            placement: control.local().0.identity().clone(),
            target: Target::ProtectedForward(Box::new(control)),
        }
    }
}

impl Control {
    // Exercise the receiver independently of the ingress policy, still
    // using the real admission, framing and typed response path.
    #[cfg(test)]
    pub(in crate::consensus::driver) async fn assert_remote_refusal(
        &self,
        peer: u64,
        request: Frame,
    ) {
        let work = match request {
            Frame::Observe => Work::Observe,
            Frame::Read(query) => Work::Read(query),
            Frame::Mutation(bytes) => Work::Mutate(bytes.into()),
        };
        let result = self.send_to(peer, work, Instant::now() + BUDGET).await;
        assert!(matches!(
            result,
            Err(AttemptError::Terminal(
                PrimaryError::Unavailable
                    | PrimaryError::InvalidRead
                    | PrimaryError::InvalidCommand(_)
                    | PrimaryError::UnstagedReceiveDelete
                    | PrimaryError::WrongNamespace
            ))
        ));
    }

    #[cfg(test)]
    pub(in crate::consensus::driver) async fn assert_no_second_hop(
        &self,
        peer: u64,
        query: super::super::ReadQuery,
    ) {
        assert!(matches!(
            self.send_to(peer, Work::Read(query), Instant::now() + BUDGET)
                .await,
            Err(AttemptError::Reroute)
        ));
    }

    // The retained codec also supports named holds, scheduling and legacy
    // sends. Only admit the smaller forwarding vocabulary, at both ends.
    fn check_work(&self, work: &Work) -> Result<(), PrimaryError> {
        let (handle, entity) = self.local();
        let namespace = handle.identity().namespace();
        let bytes = match work {
            Work::Observe => return Err(PrimaryError::Unavailable),
            Work::Read(query) => return query.check_protected(entity),
            Work::Mutate(bytes) => bytes,
        };
        let invalid = DurableProposalError::InvalidAuthority;
        // Includes canonical bytes, exact queue owner, generation one and
        // the immediate-content check (including AMQP scheduling annotations).
        let original = checked_original(namespace, entity, bytes)
            .map_err(|_| DurableProposalError::InvalidAuthority)?;
        let command = original.command();
        if command.issued_at != Timestamp::UNIX_EPOCH {
            return Err(invalid.into());
        }
        match (original.authority(), &command.kind) {
            (DurableProposalAuthority::Unbound, CommandKind::CreateQueue { config })
                if !config.requires_session =>
            {
                Ok(())
            }
            (
                DurableProposalAuthority::Bound(binding),
                CommandKind::SendContent {
                    content: MessageContent::AmqpTextIds(_) | MessageContent::AmqpQueueGroupId(_),
                }
                | CommandKind::Receive {
                    mode: ReceiveMode::PeekLock,
                    session: None,
                    ..
                }
                | CommandKind::Complete { .. },
            ) if binding.namespace() == namespace && binding.target() == entity => Ok(()),
            _ => Err(invalid.into()),
        }
    }

    async fn submit_here(&self, work: Work, deadline: Instant) -> Result<Reply, AttemptError> {
        let _borrower = self.borrow_live().map_err(|_| AttemptError::Reroute)?;
        if Instant::now() >= deadline || self.driver_status().role != Role::Leader {
            return Err(AttemptError::Reroute);
        }
        #[cfg(test)]
        self.proof.submissions.fetch_add(1, Ordering::Relaxed);
        let local = PrimaryReplica(self.local().0.clone(), None);
        attempt_local(&local, work, deadline).await
    }

    pub(in crate::consensus::driver::primary) async fn route(
        &self,
        work: Work,
        deadline: Instant,
    ) -> Result<Reply, PrimaryError> {
        let deadline = deadline.min(Instant::now() + BUDGET);
        self.check_work(&work)?;
        self.live().map_err(|_| PrimaryError::Unavailable)?;
        let status = self.driver_status();
        // A hint selects a single destination. Only its real owner can
        // establish leadership and quorum; never try an alternate path.
        let result = if status.role == Role::Leader {
            self.submit_here(work, deadline).await
        } else if status.leader_id != 0 && status.leader_id != self.id() {
            self.send_to(status.leader_id, work, deadline).await
        } else {
            return Err(PrimaryError::Unavailable);
        };
        result.map_err(|error| match error {
            AttemptError::Reroute => PrimaryError::Unavailable,
            AttemptError::Terminal(error) => error,
        })
    }

    async fn send_to(
        &self,
        peer: u64,
        work: Work,
        deadline: Instant,
    ) -> Result<Reply, AttemptError> {
        let unavailable = || AttemptError::Terminal(PrimaryError::Unavailable);
        let bytes = wire::encode(&wire::Request::from_work(&work), wire::REQUEST_BYTES)
            .map_err(|_| unavailable())?;
        let mut stopped = self.stopping();
        let (mut io, _slot) = self
            .connect_live(peer, deadline)
            .await
            .map_err(|_| unavailable())?;
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() || !io.live() {
            return Err(unavailable());
        }
        let ambiguous = || {
            AttemptError::Terminal(match work {
                Work::Mutate(_) => PrimaryError::Unknown,
                _ => PrimaryError::Unavailable,
            })
        };
        let exchange = async {
            io.write_u64(budget.as_nanos() as u64).await?;
            wire::send(&mut io, &bytes).await?;
            #[cfg(test)]
            self.proof.handoffs.fetch_add(1, Ordering::Relaxed);
            wire::receive(&mut io, wire::REPLY_BYTES).await
        };
        let response: wire::Response = tokio::select! {
            biased;
            _ = stopped.changed() => return Err(ambiguous()),
            result = timeout_at(deadline, exchange) => result,
        }
        .map_err(|_| ambiguous())?
        .map_err(|_| ambiguous())?;
        if !io.live() || Instant::now() >= deadline {
            return Err(ambiguous());
        }
        response.into_result(&work, self.local().0.identity().namespace())
    }

    pub(in crate::consensus::driver) async fn incoming(
        &self,
        mut io: AdmittedWorkloadStream<TcpStream>,
        sent: Instant,
        limit: Instant,
    ) -> io::Result<()> {
        // check_peer drops the admitted stream after READY. rustls reports
        // EOF without close_notify as UnexpectedEof. Once any budget byte
        // arrives, truncation must still count as a refused request.
        let mut bytes = [0; 8];
        let received = match io.read(&mut bytes).await {
            Ok(0) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            result => result?,
        };
        io.read_exact(&mut bytes[received..]).await?;
        let budget = Duration::from_nanos(u64::from_be_bytes(bytes));
        if budget.is_zero() || budget > BUDGET {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let deadline = (sent + budget).min(limit);
        let request: wire::Request =
            bounded(deadline, wire::receive(&mut io, wire::REQUEST_BYTES)).await?;
        let identity = self.local().0.identity();
        let placement =
            TransactionPlacement::new(identity.namespace().clone(), identity.fingerprint());
        let checked = request.into_work(&placement).and_then(|(work, _)| {
            self.check_work(&work)?;
            Ok(work)
        });
        let result = match checked {
            Err(error) => {
                #[cfg(test)]
                self.proof.refused.fetch_add(1, Ordering::Relaxed);
                Err(AttemptError::Terminal(error))
            }
            Ok(work) if io.live() => tokio::select! {
                biased;
                // Drop the admission borrower on FIN or unexpected data.
                // A begun original stays in the owner's custody.
                _ = io.read_u8() => {
                    #[cfg(test)]
                    self.proof.cancelled.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                },
                result = self.submit_here(work, deadline) => result,
            },
            Ok(_) => return Err(io::ErrorKind::PermissionDenied.into()),
        };
        #[cfg(test)]
        if matches!(result, Ok(Reply::Mutation(_)))
            && self.proof.stall_reply.swap(false, Ordering::AcqRel)
        {
            self.proof.stalled.notify_one();
            let _ = io.read_u8().await;
            return Ok(());
        }
        #[cfg(test)]
        if matches!(result, Ok(Reply::Mutation(_)))
            && self.proof.lose_reply.swap(false, Ordering::AcqRel)
        {
            return Ok(());
        }
        // Encoding/transport loss closes the stream. Ingress treats loss
        // after mutation handoff as Unknown, including an oversized reply.
        let response = wire::Response::from_result(result).map_err(io::Error::other)?;
        let bytes = wire::encode(&response, wire::REPLY_BYTES)?;
        if !io.live() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        bounded(deadline, wire::send(&mut io, &bytes)).await
    }
}
