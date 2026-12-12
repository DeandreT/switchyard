//! The development profile uses a recovered ordinary owner and private
//! loopback peers, not a wrapping service or authenticated peer transport.
//! Neither a listening socket nor a client grant is an identity observation.
use std::time::{SystemTime, UNIX_EPOCH};

use cluster::consensus::driver::{
    DriverError,
    application::{ReopenEvidence, ReopenStage},
};
use protocol_amqp::{AmqpListenerService, Broker};
use tokio::sync::watch;

use super::{Barrier, Check, Ingress, Observer, Policy, required};
use crate::AdminListenerService;

/// Before a router exists, even a successfully opened directory lacks a
/// current durable barrier. Keep startup failures separate from route loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageState {
    Recovering,
    Refused,
    Uncertain,
    Retired,
    AwaitingBarrier,
    Matched,
}

impl StorageState {
    pub fn failed_open(error: &DriverError) -> Self {
        match error {
            DriverError::Transport(_) | DriverError::Options => Self::Recovering,
            DriverError::Panic => Self::Uncertain,
            _ => Self::Refused,
        }
    }

    pub fn check(self) -> Check {
        match self {
            Self::Recovering | Self::Refused | Self::Uncertain | Self::Retired => Check::Unready,
            Self::AwaitingBarrier => Check::Unknown,
            Self::Matched => Check::Ready,
        }
    }
}

/// Non-serving projection only. There is deliberately no conversion from a
/// fixture reopen to a serving View, an external key verdict or a live grant.
#[derive(Debug, PartialEq, Eq)]
pub struct FixtureChecks {
    pub storage: Check,
    pub keys: Check,
    pub peers: Check,
}

pub fn fixture_checks(evidence: &ReopenEvidence) -> FixtureChecks {
    let (stage, started) = evidence.observation();
    let freshness = Policy::local(crate::DEFAULT_SWEEP_INTERVAL).freshness;
    fixture_stage(
        stage,
        started.is_some_and(|start| start.elapsed() < freshness),
    )
}

fn fixture_stage(stage: ReopenStage, fresh: bool) -> FixtureChecks {
    use Check::{Ready, Unknown, Unready};
    use ReopenStage::*;
    let [storage, keys, peers] = match stage {
        InventoryKeyRefused | WriterKeyRefused => [Unknown, Unready, Unknown],
        PeerRefused => [Unknown, Unknown, Unready],
        StoreRefused | Publishing | Recovering => [Unready, Unknown, Unknown],
        Recovered if fresh => [Ready; 3],
        _ => [Unknown; 3],
    };
    FixtureChecks {
        storage,
        keys,
        peers,
    }
}

#[derive(Clone)]
struct Listener {
    retired: watch::Receiver<bool>,
    identity: Identity,
}

#[derive(Clone, Copy)]
enum Identity {
    DevelopmentTcp,
    Tls(Option<(u64, u64)>),
}

impl Listener {
    fn admin(service: &AdminListenerService) -> Self {
        let (retired, interval) = service.trust_input();
        Self {
            retired,
            identity: Identity::Tls(interval),
        }
    }

    fn check(&self, now: Option<u64>) -> Check {
        if self.retired.has_changed().is_err() || *self.retired.borrow() {
            return Check::Unready;
        }
        match (self.identity, now) {
            (Identity::DevelopmentTcp, _) => Check::NotRequired,
            (Identity::Tls(Some((start, end))), Some(t)) => {
                if (start..end).contains(&t) {
                    Check::Ready
                } else {
                    Check::Unready
                }
            }
            _ => Check::Unknown,
        }
    }
}

#[derive(Clone)]
pub(super) struct Listeners {
    amqp: Listener,
    admin: Option<Listener>,
}

impl Listeners {
    pub(super) fn check(&self) -> Check {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|d| d.as_secs());
        let amqp = self.amqp.check(now);
        let admin = self
            .admin
            .as_ref()
            .map_or(Check::NotRequired, |a| a.check(now));
        if [amqp, admin] == [Check::NotRequired; 2] {
            Check::NotRequired
        } else {
            required(&[amqp, admin])
        }
    }
}

impl Observer {
    /// Attach only after both the recovered replica and all configured
    /// listeners exist. The handles observe retirement, never request it.
    pub fn with_listeners<B: Broker>(
        mut self,
        service: &AmqpListenerService<B>,
        admin: Option<&AdminListenerService>,
    ) -> Self {
        let identity = service
            .listener_validity()
            .map_or(Identity::DevelopmentTcp, Identity::Tls);
        // A view taken before configuration cannot inherit a later attachment.
        self.0.state = Default::default();
        self.0.listeners = Some(Listeners {
            amqp: Listener {
                retired: service.retirement_signal(),
                identity,
            },
            admin: admin.map(Listener::admin),
        });
        self
    }
}

pub(super) fn local(
    ingress: Option<Ingress>,
    matched: Option<Barrier>,
    draining: bool,
    trust: Option<Check>,
) -> [Check; 3] {
    // Binding a primary requires validated recovery. The matched observation
    // runs after Ready/LightReady persistence in the destination owner turn.
    // This attests that prefix only, not disk headroom or future writes.
    let storage = match ingress {
        Some(i) if i.storage_uncertain => StorageState::Uncertain,
        Some(i) if i.retired => StorageState::Retired,
        Some(_) if matched.is_some() && !draining => StorageState::Matched,
        _ => StorageState::AwaitingBarrier,
    }
    .check();
    let trust = match trust {
        Some(Check::Unready) => Check::Unready,
        Some(check) if storage == Check::Ready => check,
        _ => Check::Unknown,
    };
    [storage, Check::NotRequired, trust]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protected_attempts_do_not_borrow_success_from_another_stage() {
        use ReopenStage::*;
        let unknown = FixtureChecks {
            storage: Check::Unknown,
            keys: Check::Unknown,
            peers: Check::Unknown,
        };
        assert_eq!(fixture_checks(&ReopenEvidence::default()), unknown);
        assert_eq!(fixture_stage(Recovered, false), unknown);
        for stage in [Validating, AuthenticatingPeers, StagingWriters] {
            assert_eq!(fixture_stage(stage, true), unknown);
        }
        for stage in [InventoryKeyRefused, WriterKeyRefused] {
            let refused = fixture_stage(stage, true);
            assert_eq!(refused.keys, Check::Unready);
            assert_eq!(refused.storage, Check::Unknown);
        }
        assert_eq!(fixture_stage(PeerRefused, true).peers, Check::Unready);
        for stage in [StoreRefused, Publishing, Recovering] {
            assert_eq!(fixture_stage(stage, true).storage, Check::Unready);
        }
        let fresh = fixture_stage(Recovered, true);
        assert_eq!([fresh.storage, fresh.keys, fresh.peers], [Check::Ready; 3]);
    }

    #[test]
    fn missing_expired_and_retired_identities_are_not_plain_tcp() {
        let (signal, retired) = watch::channel(false);
        let mut listener = Listener {
            retired,
            identity: Identity::Tls(None),
        };
        assert_eq!(listener.check(Some(50)), Check::Unknown);
        listener.identity = Identity::Tls(Some((50, 60)));
        assert_eq!(listener.check(None), Check::Unknown);
        assert_eq!(listener.check(Some(49)), Check::Unready);
        assert_eq!(listener.check(Some(50)), Check::Ready);
        assert_eq!(listener.check(Some(60)), Check::Unready);
        drop(signal);
        assert_eq!(listener.check(Some(50)), Check::Unready);
    }
}
