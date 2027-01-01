//! CP-01–CP-20. Durable maintenance for one active, leased Run.

use std::future::Future;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{LeaseToken, RunVersion, RunWriteGuard, StepIntake, StoreError};

#[path = "compaction_facts.rs"]
pub(crate) mod facts;
#[path = "compaction_projection.rs"]
pub(crate) mod projection;
#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
#[path = "compaction_usage.rs"]
pub(crate) mod usage;

pub use facts::CompactionInput;
pub use projection::choose_compaction_cut;

/// CF-10. Use the declared token window or the Runtime default.
pub fn effective_context_window(context: Option<&Map<String, Value>>) -> u64 {
    context
        .and_then(|context| context.get("window"))
        .and_then(Value::as_u64)
        .filter(|window| *window > 0)
        .unwrap_or(128_000)
}

/// CF-10. Threshold shown by the agent snapshot and used by the Runtime.
pub fn effective_context_budget(context: Option<&Map<String, Value>>) -> (u64, f64) {
    (
        effective_context_window(context),
        context_ratio(context, "trigger_ratio", 0.8),
    )
}

pub fn context_ratio(context: Option<&Map<String, Value>>, field: &str, default: f64) -> f64 {
    context
        .and_then(|context| context.get(field))
        .and_then(Value::as_f64)
        .filter(|ratio| *ratio > 0.0 && *ratio < 0.9)
        .unwrap_or(default)
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct ContextCoordinate {
    pub seq: u64,
    pub idx: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ActiveContextEntry {
    pub coordinate: ContextCoordinate,
    pub message: Value,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunPurpose {
    #[default]
    Normal,
    CompactionOnly,
}

impl RunPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::CompactionOnly => "compaction_only",
        }
    }

    pub(crate) fn decode(value: &str) -> Result<Self, StoreError> {
        match value {
            "normal" => Ok(Self::Normal),
            "compaction_only" => Ok(Self::CompactionOnly),
            _ => Err(StoreError::InconsistentState),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompactionTrigger {
    Predictive,
    Reactive,
    Manual,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompactionOutcome {
    Completed,
    Failed,
    Interrupted,
    Skipped,
}

impl CompactionOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
            Self::Skipped => "skipped",
        }
    }

    pub(crate) fn decode(value: &str) -> Result<Self, StoreError> {
        match value {
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "interrupted" => Ok(Self::Interrupted),
            _ => Err(StoreError::InconsistentState),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReactiveCompaction {
    #[default]
    None,
    Pending {
        step: u64,
    },
    Finished {
        step: u64,
        outcome: CompactionOutcome,
    },
}

impl ReactiveCompaction {
    pub(crate) fn decode(step: Option<u64>, outcome: Option<&str>) -> Result<Self, StoreError> {
        match (step.filter(|step| *step > 0), outcome) {
            (None, None) if step.is_none() => Ok(Self::None),
            (Some(step), None) => Ok(Self::Pending { step }),
            (Some(step), Some(outcome)) => Ok(Self::Finished {
                step,
                outcome: CompactionOutcome::decode(outcome)?,
            }),
            _ => Err(StoreError::InconsistentState),
        }
    }

    pub(crate) fn columns(self) -> (Option<u64>, Option<&'static str>) {
        match self {
            Self::None => (None, None),
            Self::Pending { step } => (Some(step), None),
            Self::Finished { step, outcome } => (Some(step), Some(outcome.as_str())),
        }
    }
}

/// CP-09, CP-12. Stored recovery facts for the current Run, loaded with its context.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactionState {
    pub purpose: RunPurpose,
    pub count: u64,
    pub intent_through: Option<u64>,
    pub reactive: ReactiveCompaction,
    pub rewind_seq: Option<u64>,
    /// V-19. Last complete committed model usage plus subsequent input estimates.
    /// When absent, Runtime meters the next actual projected request.
    pub context_used: Option<u64>,
    pub context_archive_seq: u64,
}

impl CompactionState {
    /// CP-09, CP-12: validate the decoded projection against the same committed
    /// Run snapshot, regardless of which provider loaded it.
    pub(crate) fn checked_for_run(
        self,
        version: RunVersion,
        step: u64,
        has_open_step: bool,
    ) -> Result<Self, StoreError> {
        let outside_journal = |seq| seq == 0 || seq > version.journal_seq;
        let valid_reactive = match self.reactive {
            ReactiveCompaction::None => true,
            ReactiveCompaction::Pending { step: at } => at == step && !has_open_step,
            ReactiveCompaction::Finished { step: at, .. } => at <= step && self.count > 0,
        };
        if self.count > version.journal_seq
            || self.intent_through.is_some_and(outside_journal)
            || self.rewind_seq.is_some_and(outside_journal)
            || !valid_reactive
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(self)
    }

    /// HK-12. A crashed attempt has no outcome and reuses this operation number.
    pub fn operation_id(self, run_id: &str, step: u64) -> Result<String, StoreError> {
        let next = self
            .count
            .checked_add(1)
            .ok_or(StoreError::InconsistentState)?;
        Ok(format!("{run_id}:{step}:{next}"))
    }
}

#[derive(Clone, Copy)]
pub struct CompactionScope<'a> {
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub run_id: &'a str,
    pub lease: &'a LeaseToken,
    pub expected: RunVersion,
    /// The most recent committed logical step. Zero means no step has started.
    pub step: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CompactionHookNote {
    pub id: String,
    pub text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CompactionOperation {
    pub operation_id: String,
    pub trigger: CompactionTrigger,
    pub intent_through: Option<u64>,
    pub hook_notes: Vec<CompactionHookNote>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_applied: Vec<CompactionHookState>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CompactionHookState {
    pub hook_id: String,
    pub event_id: String,
    pub action: CompactionHookAction,
    pub state: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompactionHookAction {
    Pass,
    Inject { text: String },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CompactionArchive {
    pub device_id: String,
    pub path: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CompactionResult {
    /// The device archive has already been written and verified by the producer.
    Completed {
        cut: ContextCoordinate,
        summary: String,
        name: String,
        description: Option<String>,
        message: Value,
        archive: CompactionArchive,
        model: Option<String>,
        usage: Option<Value>,
    },
    Failed {
        reason: String,
        model: Option<String>,
        usage: Option<Value>,
    },
    /// The whole active context fits in the budget for retained original messages.
    FitsReserve,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompactionProjection {
    pub summary: ActiveContextEntry,
    /// The complete retained original tail in model order. Reuse the already
    /// loaded bodies in the Run rather than rereading or reissuing them.
    pub retained: Vec<ContextCoordinate>,
    pub reminder: ActiveContextEntry,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompactionReceipt {
    pub previous: RunVersion,
    pub version: RunVersion,
    pub state: CompactionState,
    pub projection: Option<CompactionProjection>,
    pub archive: Option<CompactionArchiveEntry>,
    pub tool_state: Vec<super::ToolStateChange>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct CompactionArchiveEntry {
    pub archive_name: String,
    pub archive_uri: String,
    pub occurred_at: f64,
}

pub fn valid_archive_name(name: &str) -> bool {
    !name.is_empty()
        && name == name.trim()
        && name.chars().count() <= 120
        && !name
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}'))
}

pub const DEFAULT_ARCHIVE_LIMIT: usize = 50;
const MAX_ARCHIVE_LIMIT: usize = 256;
const OMITTED_DIRECTORY_LIMIT: usize = 16;

pub fn archive_limit(config: &Map<String, Value>) -> usize {
    config
        .get("context")
        .and_then(|context| context.get("compaction_archive_limit"))
        .and_then(Value::as_u64)
        .filter(|limit| *limit > 0)
        .map_or(DEFAULT_ARCHIVE_LIMIT, |limit| {
            limit.min(MAX_ARCHIVE_LIMIT as u64) as usize
        })
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CompactionArchiveDirectory {
    pub entries: Vec<CompactionArchiveEntry>,
    pub omitted: u64,
    pub directories: Vec<String>,
    pub more_directories: bool,
    pub latest_seq: u64,
    /// The model-call baseline lives independently in view_agent.context_archive_seq.
    #[serde(skip)]
    pub usage_archive_seq: u64,
}

impl CompactionArchiveDirectory {
    pub fn baseline_matches(&self) -> bool {
        self.latest_seq == self.usage_archive_seq
    }

    /// A freshly confirmed compaction always appends to the current Run's directory.
    pub fn append(&mut self, seq: u64, entry: CompactionArchiveEntry, limit: usize) {
        self.latest_seq = seq;
        if self.entries.len() == limit {
            let removed = self.entries.remove(limit / 5);
            self.omitted += 1;
            self.omit(&removed);
        }
        self.entries.push(entry);
    }

    fn omit(&mut self, entry: &CompactionArchiveEntry) {
        if let Some((parent, _)) = entry.archive_uri.rsplit_once('/') {
            self.remember_directory(format!("{parent}/"));
        }
    }

    fn remember_directory(&mut self, directory: String) {
        if !self.directories.contains(&directory) {
            if self.directories.len() < OMITTED_DIRECTORY_LIMIT {
                self.directories.push(directory);
            } else {
                self.more_directories = true;
            }
        }
    }

    /// CP-20. Keep enough head and tail entries to support every permitted
    /// request limit, even if the next Run raises its limit after compaction.
    pub(crate) fn record(&mut self, seq: u64, entry: CompactionArchiveEntry) -> Result<(), StoreError> {
        if seq <= self.latest_seq {
            return Err(StoreError::InconsistentState);
        }
        self.append(seq, entry, MAX_ARCHIVE_LIMIT);
        Ok(())
    }

    pub(crate) fn encode(&self) -> Result<Option<String>, StoreError> {
        if self.entries.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(self).map(Some).map_err(StoreError::backend)
    }

    pub(crate) fn read(raw: Option<&str>, usage_seq: i64, limit: usize) -> Result<Self, StoreError> {
        if !(1..=MAX_ARCHIVE_LIMIT).contains(&limit) {
            return Err(StoreError::InconsistentState);
        }
        let mut value: Self = match raw {
            None => Self::default(),
            Some(raw) => {
                let parsed: Self = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
                if parsed.latest_seq == 0 || parsed.entries.is_empty()
                    || parsed.entries.len() > MAX_ARCHIVE_LIMIT
                    || parsed.directories.len() > OMITTED_DIRECTORY_LIMIT
                    || (parsed.omitted > 0 && parsed.entries.len() != MAX_ARCHIVE_LIMIT)
                {
                    return Err(StoreError::InconsistentState);
                }
                parsed
            }
        };
        value.usage_archive_seq = u64::try_from(usage_seq).map_err(|_| StoreError::InconsistentState)?;
        if value.entries.len() > limit {
            let head = limit / 5;
            let end = value.entries.len() - (limit - head);
            // The original omitted interval sits between the extra head and
            // tail. Merge its directory names there to keep first-use order.
            let omitted = std::mem::take(&mut value.directories);
            let removed: Vec<_> = value.entries.drain(head..end).collect();
            let split = (MAX_ARCHIVE_LIMIT / 5 - head).min(removed.len());
            for entry in &removed[..split] {
                value.omit(entry);
            }
            for directory in omitted {
                value.remember_directory(directory);
            }
            for entry in &removed[split..] {
                value.omit(entry);
            }
            value.omitted = value.omitted.checked_add(removed.len() as u64)
                .ok_or(StoreError::InconsistentState)?;
        }
        Ok(value)
    }

    pub(crate) fn extend_stored(
        raw: Option<&str>, seq: u64, entry: CompactionArchiveEntry,
    ) -> Result<Option<String>, StoreError> {
        let mut directory = Self::read(raw, 0, MAX_ARCHIVE_LIMIT)?;
        directory.record(seq, entry)?;
        directory.encode()
    }

    /// Only the offline upgrade reads the already rewind-filtered v6 cards.
    pub(crate) fn import_card(&mut self, seq: i64, payload: &str) -> Result<(), StoreError> {
        let card: Value = serde_json::from_str(payload).map_err(|_| StoreError::InconsistentState)?;
        if card.get("archive_name").is_some() {
            let entry = serde_json::from_value(card).map_err(|_| StoreError::InconsistentState)?;
            self.record(u64::try_from(seq).map_err(|_| StoreError::InconsistentState)?, entry)?;
        }
        Ok(())
    }
}

pub trait CompactionStore: Send + Sync {
    /// The current agent's own bounded archive directory.
    fn read_compaction_archives(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        limit: usize,
    ) -> impl Future<Output = Result<CompactionArchiveDirectory, StoreError>> + Send;

    /// Best-effort observation of the first summary dispatch, after authority is confirmed.
    fn compaction_summary_dispatched(&self, _scope: CompactionScope<'_>, _operation_id: &str) {}

    /// Read the current manual intent from the committed input in the active Run.
    fn read_compaction_input(
        &self,
        _scope: CompactionScope<'_>,
        _intent_through: u64,
    ) -> impl Future<Output = Result<CompactionInput, StoreError>> + Send {
        async { Err(StoreError::InconsistentState) }
    }

    fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Read the exact declaration after an ambiguous begin response. The caller
    /// still needs a current lease to start external work or commit a result.
    fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    fn commit_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<CompactionReceipt, StoreError>> + Send;

    /// Read the original durable batch after an ambiguous commit response.
    /// The anchor must follow `scope.expected.journal_seq` in this subject's
    /// history. Confirmation returns its version and confers no projection or claim.
    fn confirm_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
    ) -> impl Future<Output = Result<Option<RunVersion>, StoreError>> + Send;

    /// CP-13. Read only manual compaction requests at the end of a settled open step.
    fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<StepIntake, StoreError>> + Send;
}
