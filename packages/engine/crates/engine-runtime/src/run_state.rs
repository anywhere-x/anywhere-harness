//! Committed state for one claimed Run. The Store remains the authority (MB-05).

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;

use anywhere_engine_core::{AssistantMessage, ContextUpdate, Message, StepEntry, ToolMessage};
use anywhere_engine_store::store::{RunCommitRow, ToolCatalogue, ToolSourceBatch, ToolState, ToolStateChange};
use serde_json::{Map, Value};

use crate::model_port::native::ModelSlots;

mod commit;
pub(crate) use commit::CommitIntent;
mod compaction;
mod hold;
mod intake;
#[cfg(feature = "test-model-commit-pause")]
pub use hold::ModelCommitPause;
pub use hold::{StopPartialRead, read_stop_partial};
pub(crate) use hold::discard;
pub use intake::{IntakeError, LoadedRun};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunIdentity {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub run_id: String,
}

/// V-15 and V-20 measure different things. A transaction can append several rows
/// without incrementing the document revision, or change documents without adding rows.
///
/// This is the Store's own version type (R-10): the Runtime keeps no second
/// definition of it, only the ordering rules it needs to judge receipts.
pub use anywhere_engine_store::store::RunVersion;

/// The Runtime's ordering rules for committed versions. Private to this crate:
/// the Store declares versions, the Runtime judges whether one may follow another.
pub(crate) trait VersionOrder: Copy + PartialEq {
    fn covers(self, other: Self) -> bool;
    fn follows(self, previous: Self) -> bool;
}

impl VersionOrder for RunVersion {
    fn covers(self, other: Self) -> bool {
        self.revision >= other.revision && self.journal_seq >= other.journal_seq
    }

    fn follows(self, previous: Self) -> bool {
        self.covers(previous) && self != previous && self.revision - previous.revision <= 1
    }
}

/// The committed step number and kernel entry, as declared by the Store projection.
#[derive(Clone, Debug, PartialEq)]
pub enum LogicalStep {
    Between {
        number: u64,
    },
    Open {
        number: NonZeroU64,
        /// The reply for resumption, with effective tool arguments if already prepared.
        reply: Option<Box<AssistantMessage>>,
    },
    Ended {
        number: u64,
    },
}

impl LogicalStep {
    pub fn number(&self) -> u64 {
        match self {
            Self::Between { number } | Self::Ended { number } => *number,
            Self::Open { number, .. } => number.get(),
        }
    }

    pub fn entry(&self) -> Option<StepEntry<'_>> {
        match self {
            Self::Between { .. } => Some(StepEntry::Fresh),
            Self::Open { reply: None, .. } => Some(StepEntry::RetryModel),
            Self::Open {
                reply: Some(reply), ..
            } => Some(StepEntry::Resume(reply)),
            Self::Ended { .. } => None,
        }
    }
}

/// Effective configuration and the input fact that made it active (CF-03).
/// Clones share the same immutable configuration, including on open-step resumption.
#[derive(Clone, PartialEq)]
pub struct EffectiveConfig {
    pub source_seq: NonZeroU64,
    pub value: Arc<Map<String, Value>>,
}

/// Effective token window for CF-10 and percentage tool-result budgets (TL-19/TL-20).
pub fn effective_context_window(config: &Map<String, Value>) -> u64 {
    anywhere_engine_store::store::compaction::effective_context_window(
        config.get("context").and_then(Value::as_object),
    )
}

/// CF-11 uses one default for both tool preview limits.
pub const DEFAULT_TOOL_PREVIEW_PERCENT: u64 = 10;

/// TL-19/TL-20. Each token provides four Unicode characters. Batch remainder
/// goes to the earlier calls in the committed model declaration.
pub fn tool_result_char_limit(config: &EffectiveConfig, position: Option<(usize, usize)>) -> usize {
    let context = config.value.get("context").and_then(Value::as_object);
    let window = effective_context_window(&config.value);
    let tokens = |key| {
        // A declared value that is neither a non-negative integer nor `"N%"`
        // (`"abc"`, `-1`, `1.5`, `true`) yields `None` here and is left out of
        // the minimum below, so the quota falls back to the other limit — which
        // defaults to `DEFAULT_TOOL_PREVIEW_PERCENT` when its key is absent.
        // Invalid declarations are already rejected by the admission layer (the
        // request-config contract); this path is defensive only and never runs
        // for an admitted configuration. An absent key is the legitimate case
        // and takes the default directly.
        let percent = match context.and_then(|context| context.get(key)) {
            Some(value) => {
                if let Some(tokens) = value.as_u64() {
                    return Some(tokens);
                }
                value.as_str()?.strip_suffix('%')?.parse::<u64>().ok()?
            }
            None => DEFAULT_TOOL_PREVIEW_PERCENT,
        };
        let tokens = u128::from(window) * u128::from(percent) / 100;
        Some(u64::try_from(tokens.max(1)).unwrap_or(u64::MAX))
    };
    let (index, size) = position.unwrap_or((0, 1));
    debug_assert!(index < size);
    let size = size as u64;
    let share = tokens("tool_result_batch_limit").map(|total| {
        total / size + u64::from((index as u64) < total % size)
    });
    [tokens("tool_result_limit"), share]
        .into_iter()
        .flatten()
        .map(|tokens| usize::try_from(tokens.saturating_mul(4)).unwrap_or(usize::MAX))
        .min()
        .unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tool_result_budget_tests {
    use super::*;
    use serde_json::json;

    fn with_context(context: Value) -> EffectiveConfig {
        EffectiveConfig {
            source_seq: NonZeroU64::MIN,
            value: Arc::new(Map::from_iter([("context".into(), context)])),
        }
    }

    // @proves CF-11 TL-19 TL-20
    // @scenario tool-result-offload@22e46cd275e86be3
    #[test]
    fn preview_budget_uses_the_effective_window_and_declared_call_order() {
        let defaults = with_context(json!({"window": 100}));
        assert_eq!(tool_result_char_limit(&defaults, None), 40);

        let percent = with_context(json!({"window": 200, "tool_result_limit": "5%"}));
        assert_eq!(tool_result_char_limit(&percent, None), 40);
        let changed_window = with_context(json!({"window": 400, "tool_result_limit": "5%"}));
        assert_eq!(tool_result_char_limit(&changed_window, None), 80);

        let batch = with_context(json!({"tool_result_limit": 2, "tool_result_batch_limit": 3}));
        for (index, expected) in [(3, 0), (1, 4), (0, 4), (2, 4)] {
            assert_eq!(tool_result_char_limit(&batch, Some((index, 4))), expected);
        }
        assert_eq!(tool_result_char_limit(&batch, None), 8);
    }

    // @proves CF-11 TL-19
    // Defensive fallback for an undeclarable value. The invalid limit is left
    // out of the minimum; the quota then comes from the other limit, which —
    // when its key is absent — is the default percent. So an undeclarable value
    // never yields "unlimited" on its own: the default still bounds the result.
    #[test]
    fn undeclarable_limit_values_fall_back_to_the_default_percent() {
        // Absent key: the default percent applies (10% of 100 tokens = 40 chars).
        assert_eq!(tool_result_char_limit(&with_context(json!({"window": 100})), None), 40);

        // Only tool_result_limit is declared and it is undeclarable: it is
        // dropped, and the absent batch limit contributes the default percent.
        // The result equals the default (40), not the no-budget sentinel.
        for invalid in [json!("abc"), json!(-1), json!(1.5), json!(true)] {
            let context = json!({"window": 100, "tool_result_limit": invalid.clone()});
            assert_eq!(
                tool_result_char_limit(&with_context(context), None),
                40,
                "{invalid} must be replaced by the default percent"
            );
        }

        // The same undeclarable value on the batch limit leaves the declared
        // single limit as the only bound (5 tokens = 20 chars).
        for invalid in [json!("abc"), json!(-1), json!(1.5), json!(true)] {
            let context = json!({"window": 100, "tool_result_limit": 5, "tool_result_batch_limit": invalid});
            assert_eq!(tool_result_char_limit(&with_context(context), None), 20);
        }

        // An undeclarable value never wins over a legal declaration: the
        // smaller legal limit still binds when the other is invalid.
        let invalid = with_context(json!({"window": 100, "tool_result_limit": 3, "tool_result_batch_limit": "x"}));
        assert_eq!(tool_result_char_limit(&invalid, None), 12);

        // The contract (`ContextTextLimit`: integer with `minimum: 1`, or `"N%"`)
        // already rejects an explicit zero, so this is the existing behaviour of
        // the defensive path, not a declaration the contract permits. An
        // integer is returned as declared before the one-token floor applies,
        // so zero yields a zero quota.
        let zero = with_context(json!({"window": 100, "tool_result_limit": 0}));
        assert_eq!(tool_result_char_limit(&zero, None), 0);
        let both = with_context(json!({"window": 100, "tool_result_limit": 7, "tool_result_batch_limit": 3}));
        assert_eq!(tool_result_char_limit(&both, None), 12);
    }
}

impl fmt::Debug for EffectiveConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectiveConfig")
            .field("source_seq", &self.source_seq)
            .finish_non_exhaustive()
    }
}

/// Seed from one consistent Store snapshot after claiming the Run, including on takeover.
#[derive(Clone, Debug, PartialEq)]
pub struct RunSnapshot {
    pub version: RunVersion,
    pub step: LogicalStep,
    pub config: Option<EffectiveConfig>,
    /// Committed model projection. A resumed open step needs its original reply and
    /// settled results here. The caller hydrates any folded messages on the cold path.
    pub context: Vec<Message>,
    /// Settled results for the current step, in commit order. They remain readable
    /// at step end and are discarded when the next step starts.
    pub completed_tools: Vec<ToolMessage>,
    /// A tool can hold a stable view while device I/O runs outside the Run lock.
    pub tool_state: Arc<ToolState>,
    pub tool_sources: Arc<ToolCatalogue>,
}

/// Only committed projections go here (V-18). Ports keep their drafts separately (C-02).
#[derive(Debug)]
pub struct RunDelta {
    pub step: Option<LogicalStep>,
    /// New effective configuration from committed inbox intake.
    pub config: Option<EffectiveConfig>,
    pub context: ContextUpdate,
    /// Newly settled results for the resulting step, in commit order.
    pub completed_tools: Vec<ToolMessage>,
    pub workspaces: Option<anywhere_engine_store::store::workspace::WorkspaceState>,
    pub tool_state: Vec<ToolStateChange>,
    pub tool_sources: Vec<ToolSourceBatch>,
}

impl Default for RunDelta {
    fn default() -> Self {
        Self {
            step: None,
            config: None,
            context: ContextUpdate::Unchanged,
            completed_tools: Vec::new(),
            workspaces: None,
            tool_state: Vec::new(),
            tool_sources: Vec::new(),
        }
    }
}

/// What an exact replay confirms about one durable batch, as the Store
/// verified it and decoupled from the caller's `expected`. The original
/// submission and the read-only confirmation after a lost receipt both carry
/// it, so the Run state judges them alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayReceipt {
    /// The original batch's version: the revision its last row recorded and
    /// that row's Journal sequence.
    pub version: RunVersion,
    /// The Journal sequence the original batch assigned to its first row.
    pub first_seq: NonZeroU64,
    /// The last Journal sequence the same session and agent (any Run, any
    /// writer of that subject) recorded strictly before `first_seq`; `None`
    /// when the subject recorded nothing before the batch, its first batch.
    /// The local view's Journal watermark must stand exactly here: below it a
    /// batch of this subject was never observed, above it the view already
    /// passed the batch. Rows other subjects left in between are neither.
    pub preceding: Option<NonZeroU64>,
}

/// The lease identity can be the Store's opaque token. It is kept out of diagnostics.
pub struct CommitReceipt<'a, L> {
    pub run: &'a RunIdentity,
    pub lease: &'a L,
    pub outcome: CommitOutcome,
}

#[derive(Debug)]
pub enum CommitOutcome {
    Committed {
        /// Actual Store version before the transaction, including changes by other writers.
        previous: RunVersion,
        version: RunVersion,
        delta: RunDelta,
    },
    /// A successful idempotent retry without a projection delta (C-02). The
    /// receipt names the original batch as the Store verified it; it confers
    /// no execution rights.
    AlreadyCommitted {
        receipt: ReplayReceipt,
    },
    /// An ordinary commit failure. The caller retains its drafts for retry.
    Rejected,
    LeaseLost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitEffect {
    Applied,
    AlreadyObserved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStateError {
    WrongClaim,
    CommitRejected,
    NeedsReload,
    LeaseLost,
    RunEnded,
}

impl fmt::Display for RunStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WrongClaim => "outcome belongs to another Run or lease",
            Self::CommitRejected => "Store rejected the commit",
            Self::NeedsReload => "Run needs a fresh Store snapshot",
            Self::LeaseLost => "Run lease is no longer held",
            Self::RunEnded => "Run has ended",
        })
    }
}

impl std::error::Error for RunStateError {}

/// Exactly one claim. Serialize Store submission through receipt application for
/// this Run to preserve commit order when tools finish concurrently. Notify this
/// owner when the lease is lost. A new claim constructs a new state from the Store.
pub struct RunState<L> {
    run: RunIdentity,
    lease: L,
    committed: RunSnapshot,
    blocked: Option<RunStateError>,
    model_slots: ModelSlots,
    /// Journal sequence the latest commit receipt declared for its assistant
    /// reply. A native continuation attaches to this sequence, not to an older
    /// reply that never had one.
    declared_reply_seq: Option<NonZeroU64>,
    compaction: compaction::CompactionView,
    environment_notice_step: Option<u64>,
    /// Ride-along buffer (C-05): accepted `tool.ended` drafts waiting for the
    /// next commit — normally the step close (C-03). Lost with the process
    /// (C-07); never carried across a suspend or a terminal.
    pending_tool_ends: Vec<RunCommitRow>,
    /// `step.started` and `model.call` waiting for the next commit point.
    /// They stay together and precede any buffered tool results.
    /// Same rows the process-local stop handle reads. Not a second copy.
    model_hold: std::sync::Arc<std::sync::Mutex<hold::ModelHold>>,
    /// Assistant messages already pushed into the in-memory context for those
    /// rows (V-18). The next receipt must not append them again.
    provisional_context: usize,
}

impl<L: Eq> RunState<L> {
    pub(crate) fn take_declared_reply_seq(&mut self) -> Option<NonZeroU64> {
        self.declared_reply_seq.take()
    }

    pub fn from_claim(run: RunIdentity, lease: L, snapshot: RunSnapshot) -> Self {
        Self {
            run,
            lease,
            committed: snapshot,
            blocked: None,
            model_slots: ModelSlots::new(),
            declared_reply_seq: None,
            compaction: compaction::CompactionView::default(),
            environment_notice_step: None,
            pending_tool_ends: Vec::new(),
            model_hold: hold::ModelHold::empty(),
            provisional_context: 0,
        }
    }

    pub(crate) fn environment_notice_committed(&self, step: u64) -> bool {
        self.environment_notice_step == Some(step)
    }

    pub(crate) fn mark_environment_notice_committed(&mut self, step: u64) {
        self.environment_notice_step = Some(step);
    }

    pub(crate) fn model_slots(&self) -> &ModelSlots {
        &self.model_slots
    }

    /// The last accepted version and its matching data, even after loss or a gap.
    /// Use `kernel_input` when preparing to advance instead of driving from this view.
    pub fn committed(&self) -> &RunSnapshot {
        &self.committed
    }

    /// Test support: replace the committed tool state as a commit would fold it.
    ///
    /// Production folds `tool_state` from Store receipts only. Unit tests use
    /// this to stage a committed hook state and observe whether a call read it.
    #[doc(hidden)]
    pub fn replace_tool_state_for_test(&mut self, tool_state: std::sync::Arc<ToolState>) {
        self.committed.tool_state = tool_state;
    }

    /// Test support: mark this exact claim as having lost its lease.
    ///
    /// Production learns of a lost lease from a Store receipt
    /// (`CommitOutcome::LeaseLost`), never from a direct call. Integration tests
    /// use this to drive the state machine's rejection paths.
    #[doc(hidden)]
    pub fn lose_lease(&mut self, run: &RunIdentity, lease: &L) -> Result<(), RunStateError> {
        self.check_claim(run, lease)?;
        self.blocked = Some(RunStateError::LeaseLost);
        Ok(())
    }

    /// Test support: apply one commit receipt to this state directly.
    ///
    /// Production applies receipts only through `commit_batch_or_reload` and its
    /// delivery variant, which also fence the write, confirm an ambiguous commit
    /// and reload the view. Integration tests use this to exercise the state
    /// machine's version and claim checks in isolation.
    #[doc(hidden)]
    pub fn observe(
        &mut self,
        receipt: CommitReceipt<'_, L>,
    ) -> Result<CommitEffect, RunStateError> {
        self.observe_with_admissions(receipt, false)
    }

    fn observe_with_admissions(
        &mut self,
        receipt: CommitReceipt<'_, L>,
        allow_admission_revision: bool,
    ) -> Result<CommitEffect, RunStateError> {
        self.check_claim(receipt.run, receipt.lease)?;
        if let Some(error) = self.blocked
            && !matches!(receipt.outcome, CommitOutcome::LeaseLost)
        {
            return Err(error);
        }

        match receipt.outcome {
            CommitOutcome::LeaseLost => {
                self.blocked = Some(RunStateError::LeaseLost);
                Err(RunStateError::LeaseLost)
            }
            CommitOutcome::Rejected => Err(RunStateError::CommitRejected),
            CommitOutcome::AlreadyCommitted { receipt } => {
                // A batch the local view already passed is observed, whatever
                // position the receipt names before it; the view needs nothing.
                if self.committed.version.covers(receipt.version) {
                    Ok(CommitEffect::AlreadyObserved)
                } else {
                    self.needs_reload()
                }
            }
            CommitOutcome::Committed {
                previous,
                version,
                delta,
            } => {
                if !version.follows(previous) {
                    return self.needs_reload();
                }
                if self.committed.version.covers(version) {
                    return Ok(CommitEffect::AlreadyObserved);
                }
                if matches!(self.committed.step, LogicalStep::Ended { .. }) {
                    return Err(RunStateError::RunEnded);
                }
                let known = self.committed.version;
                if !(known == previous
                    || allow_admission_revision
                        && known.journal_seq == previous.journal_seq
                        && known.revision <= previous.revision)
                {
                    return self.needs_reload();
                }
                if let Some(config) = &delta.config
                    && !(previous.journal_seq < config.source_seq.get()
                        && config.source_seq.get() <= version.journal_seq)
                {
                    return self.needs_reload();
                }
                let tool_sources = if delta.tool_sources.is_empty() {
                    None
                } else {
                    let mut catalogue = self.committed.tool_sources.as_ref().clone();
                    for batch in &delta.tool_sources {
                        if catalogue.apply(batch).is_err() {
                            return self.needs_reload();
                        }
                    }
                    Some(Arc::new(catalogue))
                };
                let old_step = self.committed.step.number();
                if delta.step.as_ref().is_some_and(|step| step.number() < old_step) {
                    return self.needs_reload();
                }
                let mut config = delta.config;
                if let Some(workspaces) = delta.workspaces {
                    let Some(mut next) = config.take().or_else(|| self.committed.config.clone()) else {
                        return self.needs_reload();
                    };
                    if workspaces.apply(Arc::make_mut(&mut next.value)).is_err() {
                        return self.needs_reload();
                    }
                    config = Some(next);
                }
                match delta.context {
                    ContextUpdate::ConfirmTools { .. } => return self.needs_reload(),
                    ContextUpdate::Unchanged => (),
                    ContextUpdate::Append(mut messages) => {
                        let skip = self.provisional_context.min(messages.len());
                        messages.drain(0..skip);
                        self.provisional_context = 0;
                        self.committed.context.extend(messages);
                    }
                    ContextUpdate::Replace { context, .. } => {
                        // A bare replacement supplies no retained-entry coordinates.
                        self.model_slots.clear();
                        self.provisional_context = 0;
                        self.committed.context = context;
                    }
                }
                if let Some(step) = delta.step {
                    if step.number() != old_step {
                        self.committed.completed_tools.clear();
                    }
                    self.committed.step = step;
                }
                self.committed.completed_tools.extend(delta.completed_tools);
                if let Some(config) = config {
                    self.committed.config = Some(config);
                }
                if !delta.tool_state.is_empty() {
                    let state = Arc::make_mut(&mut self.committed.tool_state);
                    for change in delta.tool_state {
                        change.apply(state);
                    }
                }
                if let Some(tool_sources) = tool_sources {
                    self.committed.tool_sources = tool_sources;
                }
                self.committed.version = version;
                Ok(CommitEffect::Applied)
            }
        }
    }

    /// Make a working copy for `run_steps`. Ports still publish only through Store
    /// receipts. The copy can be mutated by the kernel, including on interruption.
    pub fn kernel_input(&self) -> Result<(LogicalStep, Vec<Message>), RunStateError> {
        if let Some(error) = self.blocked {
            return Err(error);
        }
        let RunSnapshot {
            step,
            context,
            completed_tools,
            ..
        } = &self.committed;
        if matches!(step, LogicalStep::Ended { .. }) {
            return Err(RunStateError::RunEnded);
        }
        if matches!(step, LogicalStep::Open { reply: Some(_), .. }) && !completed_tools.is_empty() {
            // Refuse to resume if the kernel cannot pair a settled call from context.
            let mut missing: HashSet<_> = completed_tools
                .iter()
                .map(|tool| tool.tool_call_id.as_str())
                .collect();
            for message in context.iter().rev() {
                if let Message::Tool(tool) = message {
                    missing.remove(tool.tool_call_id.as_str());
                    if missing.is_empty() {
                        break;
                    }
                }
            }
            if !missing.is_empty() {
                if self.compaction.state.count == 0 || !matches!(context.first(), Some(Message::SummaryInfo(_))) {
                    return Err(RunStateError::NeedsReload);
                }
                // These are recovered from the verified tool facts for this open step.
                // The end hook removes the temporary entries before any model request.
                let mut working = context.clone();
                working.extend(completed_tools.iter().filter(|tool| missing.contains(tool.tool_call_id.as_str())).cloned().map(Message::Tool));
                return Ok((step.clone(), working));
            }
        }
        Ok((step.clone(), context.clone()))
    }

    fn check_claim(&self, run: &RunIdentity, lease: &L) -> Result<(), RunStateError> {
        if self.run != *run || self.lease != *lease {
            return Err(RunStateError::WrongClaim);
        }
        Ok(())
    }

    fn needs_reload(&mut self) -> Result<CommitEffect, RunStateError> {
        self.blocked = Some(RunStateError::NeedsReload);
        Err(RunStateError::NeedsReload)
    }
}

/// M-10 stamps `timestamp` on the stored projection of a message this process
/// already holds (V-18). Every other field still has to match.
pub(super) fn same_projected_context(local: &[Message], stored: &[Message]) -> bool {
    local.len() == stored.len()
        && local
            .iter()
            .zip(stored)
            .all(|(local, stored)| same_projected_message(local, stored))
}

/// `stored` must start with `local`. The returned index is where the extension
/// begins. A content divergence is `None`.
pub(super) fn projected_extension(stored: &[Message], local: &[Message]) -> Option<usize> {
    if stored.len() < local.len() {
        return None;
    }
    same_projected_context(local, &stored[..local.len()]).then_some(local.len())
}

pub(super) fn same_projected_message(local: &Message, stored: &Message) -> bool {
    if local == stored {
        return true;
    }
    let mut stored = stored.clone();
    match (local, &mut stored) {
        (Message::Assistant(src), Message::Assistant(dst)) => {
            dst.timestamp = src.timestamp;
            if src.system_reminders.len() == dst.system_reminders.len() {
                for (src, dst) in src.system_reminders.iter().zip(dst.system_reminders.iter_mut()) {
                    dst.timestamp = src.timestamp;
                }
            }
        }
        (Message::Tool(src), Message::Tool(dst)) => {
            dst.timestamp = src.timestamp;
            if src.system_reminders.len() == dst.system_reminders.len() {
                for (src, dst) in src.system_reminders.iter().zip(dst.system_reminders.iter_mut()) {
                    dst.timestamp = src.timestamp;
                }
            }
        }
        (Message::System(src), Message::System(dst)) => dst.timestamp = src.timestamp,
        (Message::SystemReminder(src), Message::SystemReminder(dst)) => {
            dst.timestamp = src.timestamp;
        }
        (Message::SummaryInfo(src), Message::SummaryInfo(dst)) => dst.timestamp = src.timestamp,
        _ => return false,
    }
    local == &stored
}
