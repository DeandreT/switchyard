//! Bounded, trusted in-process forwarding between fixed primary owners.

use std::collections::BTreeMap;

use domain::{
    BrokerError, CommandOutcome, DestinationAcknowledgement, DestinationDeliveryOutcome,
    DestinationDeliveryStatus, ForwardingOperationId, ForwardingOutboxEntry, IndexedApplyOutcome,
    PlacementBoundAuthority, SequenceNumber, TransactionPlacement,
};
use tokio::time::Instant;

use super::driver::{
    application::ApplicationResult,
    primary::{PrimaryError, PrimaryRouter, ReadQuery, ReadValue},
};

const PAGE_SIZE: usize = 4;
const MAX_ROUTES: usize = 16;

/// Result of one attempt. An unconfirmed result does not authorize source
/// deletion or imply that the destination failed to commit.
#[derive(Debug)]
pub enum ForwardingAttemptOutcome {
    Completed {
        acknowledgement: Box<DestinationAcknowledgement>,
        released_bytes: u64,
    },
    DestinationRouteUnavailable,
    DestinationRefused(BrokerError),
    DestinationUnconfirmed(PrimaryError),
    SourceRefused(BrokerError),
    SourceUnconfirmed {
        acknowledgement: Box<DestinationAcknowledgement>,
        error: PrimaryError,
    },
}

#[derive(Debug)]
pub struct ForwardingAttempt {
    pub operation: ForwardingOperationId,
    pub outcome: ForwardingAttemptOutcome,
}

/// One source-incarnation worker. The caller schedules bounded `run_page`
/// turns. All reads and writes go through fixed primary owners; no local state
/// machine, independent cursor store, or external protocol listener is needed.
pub struct ForwardingDeliveryWorker {
    source_router: PrimaryRouter,
    source: PlacementBoundAuthority,
    destinations: BTreeMap<[u8; 32], PrimaryRouter>,
    after: Option<SequenceNumber>,
    before: Option<SequenceNumber>,
    #[cfg(feature = "consensus-driver-testkit")]
    lose_destination_reply: bool,
    #[cfg(feature = "consensus-driver-testkit")]
    lose_source_reply: bool,
}

impl ForwardingDeliveryWorker {
    pub fn new(
        source_router: PrimaryRouter,
        source: PlacementBoundAuthority,
        destinations: Vec<PrimaryRouter>,
    ) -> Result<Self, PrimaryError> {
        source_router.check_private_forwarding_placement(source.placement())?;
        if source.is_shadow() || source.generation() == 0 || destinations.len() > MAX_ROUTES {
            return Err(PrimaryError::InvalidRead);
        }
        let mut routes = BTreeMap::new();
        for router in destinations {
            let placement = TransactionPlacement::new(
                source.namespace().clone(),
                router.placement().fingerprint(),
            );
            router.check_private_forwarding_placement(&placement)?;
            if routes.insert(*placement.fingerprint(), router).is_some() {
                return Err(PrimaryError::PlacementMismatch);
            }
        }
        Ok(Self {
            source_router,
            source,
            destinations: routes,
            after: None,
            before: None,
            #[cfg(feature = "consensus-driver-testkit")]
            lose_destination_reply: false,
            #[cfg(feature = "consensus-driver-testkit")]
            lose_source_reply: false,
        })
    }

    /// Discard the next committed destination response at the worker boundary.
    #[cfg(feature = "consensus-driver-testkit")]
    pub fn lose_next_destination_reply(&mut self) {
        self.lose_destination_reply = true;
    }

    /// Discard the next committed source completion response.
    #[cfg(feature = "consensus-driver-testkit")]
    pub fn lose_next_source_reply(&mut self) {
        self.lose_source_reply = true;
    }

    /// Reads at most four pending obligations and attempts each once under
    /// the caller's deadline. Each sweep ends at the source's initial sequence
    /// frontier, so new arrivals cannot postpone retries indefinitely.
    pub async fn run_page(
        &mut self,
        deadline: Instant,
    ) -> Result<Vec<ForwardingAttempt>, PrimaryError> {
        let before = match self.before {
            Some(before) => before,
            None => {
                let result = self
                    .source_router
                    .read(
                        self.source.namespace(),
                        ReadQuery::ForwardingSourceLedger(Box::new(self.source.clone())),
                        deadline,
                    )
                    .await?;
                let before = match result.value {
                    ReadValue::ForwardingSourceLedger(Some(ledger))
                        if ledger.active_obligations > 0 =>
                    {
                        ledger.next_obligation_sequence
                    }
                    ReadValue::ForwardingSourceLedger(_) => return Ok(Vec::new()),
                    _ => return Err(PrimaryError::InvalidRead),
                };
                self.before = Some(before);
                before
            }
        };
        let result = self
            .source_router
            .read(
                self.source.namespace(),
                ReadQuery::ForwardingPending {
                    source: Box::new(self.source.clone()),
                    after: self.after,
                    limit: PAGE_SIZE,
                },
                deadline,
            )
            .await?;
        let ReadValue::ForwardingPending(mut entries) = result.value else {
            return Err(PrimaryError::InvalidRead);
        };
        if let Some(end) = entries
            .iter()
            .position(|entry| entry.operation_id().obligation_sequence() >= before)
        {
            entries.truncate(end);
        }
        let len = entries.len();
        let mut attempted = Vec::with_capacity(len);
        for entry in entries {
            if Instant::now() >= deadline {
                break;
            }
            let operation = entry.operation_id().clone();
            let outcome = self.deliver(entry, deadline).await;
            self.after = Some(operation.obligation_sequence());
            attempted.push(ForwardingAttempt { operation, outcome });
        }
        if attempted.len() == len && len < PAGE_SIZE {
            self.after = None;
            self.before = None;
        }
        Ok(attempted)
    }

    async fn deliver(
        &mut self,
        entry: ForwardingOutboxEntry,
        deadline: Instant,
    ) -> ForwardingAttemptOutcome {
        use ForwardingAttemptOutcome as Outcome;
        let plan = entry.plan().clone();
        let operation = entry.operation_id().clone();
        let expected_charge = entry.charged_bytes();
        let minimum_term = entry.minimum_destination_term();
        let Some(router) = self
            .destinations
            .get(plan.destination().placement().fingerprint())
        else {
            return Outcome::DestinationRouteUnavailable;
        };
        let result = match router.deliver_forwarding(entry, deadline).await {
            Ok(result) => result,
            Err(error) => return Outcome::DestinationUnconfirmed(error),
        };
        if let IndexedApplyOutcome::Refused(error) = result.outcome {
            return Outcome::DestinationRefused(error);
        }
        #[cfg(feature = "consensus-driver-testkit")]
        if std::mem::take(&mut self.lose_destination_reply) {
            return Outcome::DestinationUnconfirmed(PrimaryError::Unknown);
        }
        let Some(acknowledgement) = acknowledgement(&plan, &operation, minimum_term, result) else {
            return Outcome::DestinationUnconfirmed(PrimaryError::Unknown);
        };
        let acknowledgement = Box::new(acknowledgement);
        let outcome = DestinationDeliveryOutcome::Acknowledged(acknowledgement.clone());
        let completion = match self
            .source_router
            .complete_forwarding_obligation(
                self.source.clone(),
                operation.obligation_sequence(),
                &outcome,
                deadline,
            )
            .await
        {
            Ok(result) => result.outcome,
            Err(error) => {
                return Outcome::SourceUnconfirmed {
                    acknowledgement,
                    error,
                };
            }
        };
        match completion {
            IndexedApplyOutcome::Applied(CommandOutcome::ForwardingObligationCompleted {
                obligation_sequence,
                released_bytes,
                destination_status,
                ..
            }) if obligation_sequence == operation.obligation_sequence()
                && released_bytes == expected_charge
                && destination_status == acknowledgement.status() =>
            {
                #[cfg(feature = "consensus-driver-testkit")]
                if std::mem::take(&mut self.lose_source_reply) {
                    return Outcome::SourceUnconfirmed {
                        acknowledgement,
                        error: PrimaryError::Unknown,
                    };
                }
                Outcome::Completed {
                    acknowledgement,
                    released_bytes,
                }
            }
            IndexedApplyOutcome::Refused(error) => Outcome::SourceRefused(error),
            _ => Outcome::SourceUnconfirmed {
                acknowledgement,
                error: PrimaryError::Unknown,
            },
        }
    }
}

fn acknowledgement(
    plan: &domain::ForwardingPlan,
    operation: &ForwardingOperationId,
    minimum_term: u64,
    result: ApplicationResult,
) -> Option<DestinationAcknowledgement> {
    let IndexedApplyOutcome::Applied(CommandOutcome::ForwardingDestinationCommitted {
        proof,
        status,
        quota_charge,
    }) = result.outcome
    else {
        return None;
    };
    // The destination owner returned this result after apply. A duplicate
    // reports the retained coordinates of its original effect.
    if proof.term < minimum_term
        || proof.term > result.term
        || proof.commit_index > result.raft_index
        || (status == DestinationDeliveryStatus::FirstCommit
            && (proof.term != result.term || proof.commit_index != result.raft_index))
    {
        return None;
    }
    let ack = DestinationAcknowledgement::new(
        operation.clone(),
        plan.destination().authority().clone(),
        proof,
        status,
        quota_charge,
    )
    .ok()?;
    plan.verify_destination_acknowledgement(operation, &ack)
        .ok()?;
    Some(ack)
}
