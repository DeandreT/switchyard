//! Frozen deterministic planning ceilings and usage tracking for immutable
//! placement-group transactions (V17).
//!
//! Every ceiling is inclusive: overflow, budget exhaustion, or a cap+1
//! observation refuses the entire transaction deterministically without partial
//! domain writes or per-message error-policy fallback.

use std::fmt;

/// Maximum client operations admitted in one placement-group transaction.
pub const MAX_GROUP_TRANSACTION_OPERATIONS: usize = 32;
/// Maximum distinct explicitly bound targets in one placement-group transaction.
pub const MAX_GROUP_TRANSACTION_TARGETS: usize = 16;
/// Maximum sum of original AMQP message bytes across sends in one transaction.
pub const MAX_GROUP_TRANSACTION_AMQP_BYTES: usize = 256 * 1024;
/// Maximum cumulative candidate topic membership rows inspected across all
/// explicit topics in one transaction.
pub const MAX_GROUP_TRANSACTION_TOPIC_MEMBERS: usize = 64;
/// Maximum cumulative subscription rule rows inspected across all candidate
/// topic memberships in one transaction.
pub const MAX_GROUP_TRANSACTION_RULE_ROWS: usize = 1_024;
/// Maximum cumulative encoded rule key+value bytes read across all candidate
/// subscriptions in one transaction.
pub const MAX_GROUP_TRANSACTION_RULE_BYTES: usize = 1024 * 1024;
/// Maximum aggregate deterministic filter/action work units across one
/// transaction, separate from per-rule SQL ceilings.
pub const MAX_GROUP_TRANSACTION_FILTER_WORK: usize = 1_048_576;
/// Maximum candidate materialized fanout copies across one transaction
/// (including action attempts, filter/action errors, and discard cases).
pub const MAX_GROUP_TRANSACTION_FANOUT_COPIES: usize = 128;
/// Maximum physical key visits including overlay reads and scans.
pub const MAX_GROUP_TRANSACTION_KEY_VISITS: usize = 4_096;
/// Maximum raw key+value bytes read across base and overlay reads/scans.
pub const MAX_GROUP_TRANSACTION_READ_BYTES: usize = 8 * 1024 * 1024;
/// Maximum generated mutations before overlay coalescing.
pub const MAX_GROUP_TRANSACTION_MUTATIONS: usize = 2_048;
/// Maximum sum of generated mutation key+value bytes before coalescing
/// (deletes charge their key length).
pub const MAX_GROUP_TRANSACTION_MUTATION_BYTES: usize = 8 * 1024 * 1024;
/// Maximum encoded terminal result and bounded deduplicated wake hints.
pub const MAX_GROUP_TRANSACTION_REPLY_BYTES: usize = 64 * 1024;

/// Which deterministic transaction ceiling was exhausted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "local-primary-replies",
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum TransactionBudgetKind {
    TopicMembers,
    RuleRows,
    RuleBytes,
    FilterActionWork,
    FanoutCopies,
    KeyVisits,
    ReadBytes,
    Mutations,
    MutationBytes,
    ReplyBytes,
}

impl fmt::Display for TransactionBudgetKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::TopicMembers => "topic membership row",
            Self::RuleRows => "subscription rule row",
            Self::RuleBytes => "encoded rule byte",
            Self::FilterActionWork => "aggregate filter/action work",
            Self::FanoutCopies => "candidate fanout copy",
            Self::KeyVisits => "key visit",
            Self::ReadBytes => "read byte",
            Self::Mutations => "generated mutation",
            Self::MutationBytes => "mutation byte",
            Self::ReplyBytes => "encoded reply and wake-hint byte",
        })
    }
}

/// Deterministic planning ceilings for one placement-group transaction.
///
/// Constructors clamp every field to the frozen V17 constants; no caller can
/// raise any built-in ceiling. Consensus replay always uses [`Self::DEFAULT`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupTransactionLimits {
    pub max_topic_members: usize,
    pub max_rule_rows: usize,
    pub max_rule_bytes: usize,
    pub max_filter_work: usize,
    pub max_fanout_copies: usize,
    pub max_key_visits: usize,
    pub max_read_bytes: usize,
    pub max_mutations: usize,
    pub max_mutation_bytes: usize,
    pub max_reply_bytes: usize,
}

impl GroupTransactionLimits {
    pub const DEFAULT: Self = Self {
        max_topic_members: MAX_GROUP_TRANSACTION_TOPIC_MEMBERS,
        max_rule_rows: MAX_GROUP_TRANSACTION_RULE_ROWS,
        max_rule_bytes: MAX_GROUP_TRANSACTION_RULE_BYTES,
        max_filter_work: MAX_GROUP_TRANSACTION_FILTER_WORK,
        max_fanout_copies: MAX_GROUP_TRANSACTION_FANOUT_COPIES,
        max_key_visits: MAX_GROUP_TRANSACTION_KEY_VISITS,
        max_read_bytes: MAX_GROUP_TRANSACTION_READ_BYTES,
        max_mutations: MAX_GROUP_TRANSACTION_MUTATIONS,
        max_mutation_bytes: MAX_GROUP_TRANSACTION_MUTATION_BYTES,
        max_reply_bytes: MAX_GROUP_TRANSACTION_REPLY_BYTES,
    };

    /// Clamps every field so caller-supplied bounds can only tighten the frozen
    /// V17 ceilings.
    pub const fn clamped(self) -> Self {
        Self {
            max_topic_members: min_usize(
                self.max_topic_members,
                MAX_GROUP_TRANSACTION_TOPIC_MEMBERS,
            ),
            max_rule_rows: min_usize(self.max_rule_rows, MAX_GROUP_TRANSACTION_RULE_ROWS),
            max_rule_bytes: min_usize(self.max_rule_bytes, MAX_GROUP_TRANSACTION_RULE_BYTES),
            max_filter_work: min_usize(self.max_filter_work, MAX_GROUP_TRANSACTION_FILTER_WORK),
            max_fanout_copies: min_usize(
                self.max_fanout_copies,
                MAX_GROUP_TRANSACTION_FANOUT_COPIES,
            ),
            max_key_visits: min_usize(self.max_key_visits, MAX_GROUP_TRANSACTION_KEY_VISITS),
            max_read_bytes: min_usize(self.max_read_bytes, MAX_GROUP_TRANSACTION_READ_BYTES),
            max_mutations: min_usize(self.max_mutations, MAX_GROUP_TRANSACTION_MUTATIONS),
            max_mutation_bytes: min_usize(
                self.max_mutation_bytes,
                MAX_GROUP_TRANSACTION_MUTATION_BYTES,
            ),
            max_reply_bytes: min_usize(self.max_reply_bytes, MAX_GROUP_TRANSACTION_REPLY_BYTES),
        }
    }
}

impl Default for GroupTransactionLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const fn min_usize(left: usize, right: usize) -> usize {
    if left < right { left } else { right }
}

/// Cumulative deterministic usage charged during one transaction plan.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GroupTransactionUsage {
    pub topic_members: usize,
    pub rule_rows: usize,
    pub rule_bytes: usize,
    pub filter_work: usize,
    pub fanout_copies: usize,
    pub key_visits: usize,
    pub read_bytes: usize,
    pub mutations: usize,
    pub mutation_bytes: usize,
    pub reply_bytes: usize,
}

/// Monotonic checked budget tracker for one placement-group transaction.
/// Charges are never refunded, and once exceeded the first exhausted limit
/// stays latched.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GroupTransactionBudget {
    limits: GroupTransactionLimits,
    used: GroupTransactionUsage,
    exceeded: Option<TransactionBudgetKind>,
}

impl GroupTransactionBudget {
    pub(crate) const fn new(limits: GroupTransactionLimits) -> Self {
        Self {
            limits: limits.clamped(),
            used: GroupTransactionUsage {
                topic_members: 0,
                rule_rows: 0,
                rule_bytes: 0,
                filter_work: 0,
                fanout_copies: 0,
                key_visits: 0,
                read_bytes: 0,
                mutations: 0,
                mutation_bytes: 0,
                reply_bytes: 0,
            },
            exceeded: None,
        }
    }

    pub(crate) const fn exceeded(&self) -> Option<TransactionBudgetKind> {
        self.exceeded
    }

    pub(crate) const fn remaining_topic_members(&self) -> usize {
        self.limits
            .max_topic_members
            .saturating_sub(self.used.topic_members)
    }

    pub(crate) const fn remaining_rule_rows(&self) -> usize {
        self.limits
            .max_rule_rows
            .saturating_sub(self.used.rule_rows)
    }

    pub(crate) const fn remaining_filter_work(&self) -> usize {
        self.limits
            .max_filter_work
            .saturating_sub(self.used.filter_work)
    }

    pub(crate) const fn remaining_key_visits(&self) -> usize {
        self.limits
            .max_key_visits
            .saturating_sub(self.used.key_visits)
    }

    pub(crate) const fn max_reply_bytes(&self) -> usize {
        self.limits.max_reply_bytes
    }

    fn charge_field(
        exceeded: &mut Option<TransactionBudgetKind>,
        used: &mut usize,
        limit: usize,
        amount: usize,
        kind: TransactionBudgetKind,
    ) -> Result<(), TransactionBudgetKind> {
        if let Some(prior) = *exceeded {
            return Err(prior);
        }
        match used.checked_add(amount) {
            Some(next) if next <= limit => {
                *used = next;
                Ok(())
            }
            _ => {
                *exceeded = Some(kind);
                Err(kind)
            }
        }
    }

    pub(crate) fn charge_topic_members(
        &mut self,
        count: usize,
    ) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.topic_members,
            self.limits.max_topic_members,
            count,
            TransactionBudgetKind::TopicMembers,
        )
    }

    pub(crate) fn charge_rule_rows(&mut self, count: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.rule_rows,
            self.limits.max_rule_rows,
            count,
            TransactionBudgetKind::RuleRows,
        )
    }

    pub(crate) fn charge_rule_bytes(&mut self, bytes: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.rule_bytes,
            self.limits.max_rule_bytes,
            bytes,
            TransactionBudgetKind::RuleBytes,
        )
    }

    pub(crate) fn charge_filter_work(&mut self, units: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.filter_work,
            self.limits.max_filter_work,
            units,
            TransactionBudgetKind::FilterActionWork,
        )
    }

    pub(crate) fn fail_filter_work(&mut self) -> TransactionBudgetKind {
        *self
            .exceeded
            .get_or_insert(TransactionBudgetKind::FilterActionWork)
    }

    pub(crate) fn charge_fanout_copy(&mut self) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.fanout_copies,
            self.limits.max_fanout_copies,
            1,
            TransactionBudgetKind::FanoutCopies,
        )
    }

    pub(crate) fn charge_key_visits(&mut self, visits: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.key_visits,
            self.limits.max_key_visits,
            visits,
            TransactionBudgetKind::KeyVisits,
        )
    }

    pub(crate) fn charge_read_bytes(&mut self, bytes: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.read_bytes,
            self.limits.max_read_bytes,
            bytes,
            TransactionBudgetKind::ReadBytes,
        )
    }

    pub(crate) fn charge_mutation(
        &mut self,
        key_bytes: usize,
        value_bytes: usize,
    ) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.mutations,
            self.limits.max_mutations,
            1,
            TransactionBudgetKind::Mutations,
        )?;
        let total_bytes = key_bytes.checked_add(value_bytes).ok_or_else(|| {
            *self
                .exceeded
                .get_or_insert(TransactionBudgetKind::MutationBytes)
        })?;
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.mutation_bytes,
            self.limits.max_mutation_bytes,
            total_bytes,
            TransactionBudgetKind::MutationBytes,
        )
    }

    pub(crate) fn charge_reply_bytes(&mut self, bytes: usize) -> Result<(), TransactionBudgetKind> {
        Self::charge_field(
            &mut self.exceeded,
            &mut self.used.reply_bytes,
            self.limits.max_reply_bytes,
            bytes,
            TransactionBudgetKind::ReplyBytes,
        )
    }
}
