//! Optional supervision of one already admitted voter. Drive `run` alongside
//! the shutdown signal, then call `shutdown` on the same owner. All waits
//! borrow it; after cancellation or timeout keep it and resume with `join`.

use super::{Control, DriverError, Owner, ProtectedRaftPeer, Report, Service, TransportError};
use crate::transport::TransportReport;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Exit {
    Requested,
    Forwarding(Result<(), TransportError>),
    /// External retirement or driver failure. See `Voter::error` for detail.
    Raft,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Forwarding,
    Borrowers,
    Raft,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Joined {
    pub forwarding: Report,
    pub raft: TransportReport,
}

#[must_use = "drive the voter and join both owners before releasing the store"]
pub struct Voter {
    peer: ProtectedRaftPeer,
    service: Service,
    exit: Option<Exit>,
    stage: Stage,
    joined: Option<Joined>,
}

impl Voter {
    /// Reject a recombined tuple, even from another incarnation of the same
    /// voter. Return custody intact so the caller can still finish each owner.
    pub fn new(owner: Owner) -> Result<Self, Box<Owner>> {
        let (peer, service, control) = &owner;
        if !Arc::ptr_eq(
            &peer.0.handle.shared,
            &service.control.replica.handle.shared,
        ) || !Arc::ptr_eq(&service.control.slots, &control.slots)
        {
            return Err(Box::new(owner));
        }
        Ok(Self {
            peer: owner.0,
            service: owner.1,
            exit: None,
            stage: Stage::Forwarding,
            joined: None,
        })
    }

    pub fn control(&self) -> &Control {
        &self.service.control
    }

    /// First stop cause, retained even while the other side is draining.
    pub fn exit(&self) -> Option<&Exit> {
        self.exit.as_ref()
    }

    pub fn error(&self) -> Option<&DriverError> {
        self.peer.error()
    }

    pub async fn run(&mut self) -> Joined {
        if self.exit.is_none() {
            self.exit = Some(tokio::select! {
                result = self.service.serve() => Exit::Forwarding(result),
                _ = self.peer.run() => Exit::Raft,
            });
        }
        self.join().await
    }

    fn stop(&mut self) {
        if self.exit.is_none() {
            self.exit = Some(if self.control().driver_status().retired {
                Exit::Raft
            } else {
                Exit::Requested
            });
        }
        self.service.close();
        // A failed service must not leave a voter participating in Raft
        // while a caller holds an unpolled exchange.
        if matches!(self.exit, Some(Exit::Forwarding(_))) {
            self.control().retire();
        }
    }

    /// A timeout is not permission to drop the owner or reopen its directory.
    pub async fn shutdown(&mut self, deadline: Instant) -> Result<Joined, Stage> {
        if let Some(report) = self.joined {
            return Ok(report);
        }
        self.stop();
        if Instant::now() >= deadline {
            return Err(self.stage);
        }
        match timeout_at(deadline, self.drain()).await {
            Ok(report) if Instant::now() < deadline => Ok(report),
            _ => Err(self.stage),
        }
    }

    /// Request stop if still running, or resume an interrupted drain.
    pub async fn join(&mut self) -> Joined {
        self.stop();
        self.drain().await
    }

    async fn drain(&mut self) -> Joined {
        if let Some(report) = self.joined {
            return report;
        }
        if self.stage != Stage::Raft {
            // Keep processing originals while callers release their receipts.
            // Close fenced registration, including on pre-existing clones.
            let forwarding = async {
                self.service.finish().await;
                self.stage = Stage::Borrowers;
                self.service.control.borrowers.closed().await;
            };
            tokio::pin!(forwarding);
            tokio::select! {
                biased;
                () = &mut forwarding => (),
                _ = self.peer.run() => forwarding.await,
            }
        }
        self.stage = Stage::Raft;
        self.control().retire();
        let report = Joined {
            forwarding: self.service.report,
            raft: self.peer.finish().await,
        };
        self.joined = Some(report);
        report
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn disconnect(&mut self) {
        self.service.listener.take();
    }

    #[cfg(test)]
    pub(in crate::consensus::driver::application::protected) fn into_peer(
        self,
    ) -> ProtectedRaftPeer {
        assert!(self.joined.is_some());
        self.peer
    }
}
