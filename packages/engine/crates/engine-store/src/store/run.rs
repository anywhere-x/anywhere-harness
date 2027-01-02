use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
    num::NonZeroU64,
    sync::Arc,
};

use serde_json::{Map, Value, json, value::RawValue};

use super::{
    CompactionState, ContextCoordinate, LeaseGrant, LeaseStore, LeaseToken, ModelCallOutcome,
    RunCommit, RunCommitOutcome, RunCommitRow, StoreError, commit::PreparedRunCommit,
};

/// The committed outcome of acquiring execution rights and opening a Run.
/// The product a claim was requested under does not own the agent. No lease was
/// created, reused or replaced and no Run was opened: the Store checked the
/// agent's committed ownership inside the claim transaction before touching the
/// lease row. Distinct from `Busy` (someone else holds a valid lease) so the
/// caller neither retries nor reports a failure.
#[derive(Debug)]
#[must_use]
pub enum ClaimedRun {
    Busy,
    Idle,
    IdleIntake(IdleIntakeReceipt),
    ProductMismatch,
    Opened {
        grant: LeaseGrant,
        run: Box<OpenedRun>,
    },
    Boundary {
        grant: LeaseGrant,
        start: Box<StartBoundary>,
    },
}

/// A single read point's inbox snapshot, kept across the product HTTP round trip.
#[derive(Debug)]
pub struct BoundarySnapshot {
    pub pending: Vec<BoundaryMessage>,
    pub seen_sources: HashSet<String>,
    pub compacted: bool,
    /// HK-15: the synchronous hook states this agent has committed, by handler
    /// id. Read from the committed tool-state view's `hook:{id}` keys with the
    /// prefix removed, so the next callback's `state_reads` are answered from
    /// this snapshot and never from a Journal re-read. The producer projects
    /// each handler's declared reads out of it when building the request.
    pub hook_states: BTreeMap<String, Map<String, Value>>,
}

/// HK-15: one adopted synchronous-hook answer whose durable effect is a state
/// update. At a read boundary the producer declares the adopted answers in
/// handler declaration order; the Store writes each as one `hook.applied`
/// Journal row after every `input.received` of the same batch and replaces or
/// clears the handler's `hook:{hook_id}` key in the same transaction.
///
/// Owned, like [`BoundaryInjection`]: the intake crosses an `async` boundary
/// into the Store's write transaction.
#[derive(Debug, Clone)]
pub struct HookAppliedDraft {
    pub hook_id: String,
    /// The event this answer belongs to. Only `step_boundary` answers travel
    /// with an intake batch today.
    pub hook_event: String,
    pub event_id: String,
    /// `pass` or `inject`.
    pub action: String,
    pub boundary_id: String,
    /// An `inject` answer's adopted notice.
    pub title: Option<String>,
    pub text: Option<String>,
    /// The handler's whole state replacement (an object) or a clear (`null`).
    /// The producer validated it against the handler's `state_writes` before
    /// adoption. Every draft in an intake carries one: this list only holds
    /// answers whose durable effect *is* a state update, so a draft without it
    /// describes a row the contract has no place for and is refused.
    pub state: Option<Value>,
}

impl HookAppliedDraft {
    /// The declared shape of one adopted answer, against the Journal registry's
    /// `hook.applied` (order 8) and HK-10. An `inject` carries its title and
    /// text; both actions carry a state update, since a `pass` with no state
    /// update is no row at all and an `inject` with none is only its inbox
    /// notice. There is no reading of a row that lacks a required field.
    pub fn validate(&self) -> Result<(), StoreError> {
        if self.hook_event != "step_boundary" {
            return Err(StoreError::RequestConflict);
        }
        // The handler id is composed into the row's source key, so it may not
        // contain the key's own separator. The event and boundary ids only
        // travel in the row's content and need the identifier rules alone.
        if !valid_hook_part(&self.hook_id)
            || !super::valid_identifier(&self.event_id)
            || !super::valid_identifier(&self.boundary_id)
        {
            return Err(StoreError::RequestConflict);
        }
        let state = self.state.as_ref().ok_or(StoreError::RequestConflict)?;
        if !state.is_object() && !state.is_null() {
            return Err(StoreError::RequestConflict);
        }
        match self.action.as_str() {
            "inject" => {
                if self.title.as_deref().is_none_or(str::is_empty)
                    || self.text.as_deref().is_none_or(str::is_empty)
                {
                    return Err(StoreError::RequestConflict);
                }
            }
            "pass" => {
                if self.title.is_some() || self.text.is_some() {
                    return Err(StoreError::RequestConflict);
                }
            }
            _ => return Err(StoreError::RequestConflict),
        }
        Ok(())
    }

    /// The `source_key` of this answer's `hook.applied` row. It is distinct
    /// from the injection's inbox row (`hook:{hook_id}:{run}:{point}`, HK-10)
    /// so both register their own run-source identity, and a replayed boundary
    /// finds the state row already committed instead of writing a second one.
    pub(crate) fn applied_source_key(&self, run_id: &str, point: &str) -> String {
        format!("hook:{}:{run_id}:{point}:applied", self.hook_id)
    }
}

/// A handler id names no separator its source key is split on, so a composed
/// key always parses back to one answer.
fn valid_hook_part(part: &str) -> bool {
    !part.is_empty() && !part.contains(':') && super::valid_identifier(part)
}

#[derive(Debug)]
pub struct BoundaryMessage {
    pub arrival: i64,
    pub kind: &'static str,
    pub source_key: String,
    pub title: String,
    pub body: String,
    pub product_input: Option<BoundaryProductInput>,
}

#[derive(Debug)]
pub struct BoundaryProductInput {
    pub request_id: String,
    pub kind: BoundaryProductInputKind,
}

#[derive(Debug)]
pub enum BoundaryProductInputKind {
    Message,
    Compact { instruction: Option<String> },
    ConfigUpdate,
}

impl BoundaryProductInput {
    pub(crate) fn from_inbox(
        request_id: &str,
        format: i64,
        compaction_intent: bool,
        body: &str,
    ) -> Result<Self, StoreError> {
        let kind = if super::admission::is_config_update(format) {
            BoundaryProductInputKind::ConfigUpdate
        } else if super::admission::is_pending_compaction(format, compaction_intent) {
            #[derive(serde::Deserialize)]
            struct Compaction {
                instruction: Option<String>,
            }
            let Compaction { instruction } =
                serde_json::from_str(body).map_err(|_| StoreError::InconsistentState)?;
            BoundaryProductInputKind::Compact { instruction }
        } else {
            BoundaryProductInputKind::Message
        };
        Ok(Self {
            request_id: request_id.into(),
            kind,
        })
    }
}

#[derive(Debug)]
pub struct StartBoundary {
    pub trigger_arrival: i64,
    pub is_main: bool,
    pub config: Map<String, Value>,
    pub snapshot: BoundarySnapshot,
}

/// Only the rows that were offered to the hook participate in this transaction.
pub struct BoundaryIntake {
    pub arrivals: HashSet<i64>,
    pub injections: Vec<BoundaryInjection>,
    /// HK-15: the answers adopted at this boundary that carry a state update, in
    /// handler declaration order. Each becomes one `hook.applied` row after
    /// every `input.received` of this batch, in the same transaction. A `pass`
    /// without a state update never appears here (HK-10: that row is omitted).
    pub applied: Vec<HookAppliedDraft>,
    pub terminal: Option<RunCommitRow>,
}

pub struct StartIntake {
    pub trigger_arrival: i64,
    pub boundary: BoundaryIntake,
}

#[derive(Debug)]
pub struct BoundaryInjection {
    pub source_key: String,
    pub title: String,
    pub body: String,
}

pub enum OpenRunMode {
    Direct,
    PrepareBoundary,
    Frozen(StartIntake),
}

pub enum RunOpening {
    Opened(Option<OpenedRun>),
    IdleIntake(IdleIntakeReceipt),
    Boundary(Box<StartBoundary>),
    FailedStart(FailedStartReceipt),
}

#[derive(Debug)]
pub struct IdleIntakeReceipt {
    pub parent_revision: Option<super::observe::docs::ParentRevision>,
    pub previous: RunVersion,
    pub version: RunVersion,
}

impl From<StepIntake> for IdleIntakeReceipt {
    fn from(intake: StepIntake) -> Self {
        Self {
            previous: intake.previous,
            version: intake.version,
            parent_revision: intake.parent_revision,
        }
    }
}

pub struct FailedStartReceipt {
    pub parent_revision: Option<super::observe::docs::ParentRevision>,
    pub previous: RunVersion,
    pub version: RunVersion,
    pub result_delivery_queued: bool,
}

impl FailedStartReceipt {
    pub(crate) fn from_commit(
        intake: StepIntake,
        terminal: RunCommitOutcome,
    ) -> Result<RunOpening, StoreError> {
        let RunCommitOutcome::Committed { version, delta, .. } = terminal else {
            return Err(StoreError::InconsistentState);
        };
        Ok(RunOpening::FailedStart(Self {
            previous: intake.previous,
            version,
            parent_revision: intake.parent_revision,
            result_delivery_queued: delta.result_delivery_queued,
        }))
    }
}

pub enum BoundaryIntakeOutcome {
    Read(StepIntake),
    Failed(RunCommitOutcome),
}

/// Intake allocates one position per selected row, in order, immediately after Run start.
pub(crate) fn trigger_input_seq(
    start_seq: u64,
    mut arrivals: impl Iterator<Item = i64>,
    trigger_arrival: i64,
) -> Result<u64, StoreError> {
    let offset = arrivals
        .position(|arrival| arrival == trigger_arrival)
        .ok_or(StoreError::InconsistentState)?;
    start_seq
        .checked_add(offset as u64)
        .and_then(|seq| seq.checked_add(1))
        .ok_or(StoreError::InconsistentState)
}

impl BoundaryIntake {
    pub(crate) fn retain_frozen<T>(
        &self,
        inputs: &mut Vec<T>,
        arrival: impl Fn(&T) -> i64,
    ) -> Result<(), StoreError> {
        inputs.retain(|input| self.arrivals.contains(&arrival(input)));
        if inputs.len() != self.arrivals.len() {
            return Err(StoreError::BoundaryInputsChanged);
        }
        Ok(())
    }

    pub(crate) fn failure(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        expected: RunVersion,
    ) -> Result<Option<PreparedRunCommit>, StoreError> {
        let Some(row) = &self.terminal else {
            return Ok(None);
        };
        if row.content.get("outcome").and_then(Value::as_str) != Some("failed") {
            return Err(StoreError::RequestConflict);
        }
        PreparedRunCommit::terminal_confirmation(RunCommit {
            product_id,
            session_id,
            agent_id,
            run_id,
            lease: token,
            expected,
            rows: std::slice::from_ref(row),
        })
        .map(Some)
    }
}

impl OpenRunMode {
    pub(crate) fn startup_failure(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        expected: RunVersion,
    ) -> Result<Option<PreparedRunCommit>, StoreError> {
        match self {
            Self::Frozen(start) => start
                .boundary
                .failure(product_id, session_id, agent_id, run_id, token, expected),
            _ => Ok(None),
        }
    }
}

impl RunOpening {
    pub(crate) fn into_claim(self, grant: LeaseGrant) -> Result<ClaimedRun, StoreError> {
        match self {
            Self::Opened(Some(run)) => Ok(ClaimedRun::Opened {
                grant,
                run: Box::new(run),
            }),
            Self::Opened(None) => Ok(ClaimedRun::Idle),
            Self::IdleIntake(receipt) => Ok(ClaimedRun::IdleIntake(receipt)),
            Self::Boundary(start) => Ok(ClaimedRun::Boundary { grant, start }),
            Self::FailedStart(_) => Err(StoreError::InconsistentState),
        }
    }
}

pub fn has_step_boundary(config: &Map<String, Value>) -> bool {
    has_sync_hook(config, "step_boundary")
}

pub fn has_stop_hook(config: &Map<String, Value>) -> bool {
    has_sync_hook(config, "stop")
}

fn has_sync_hook(config: &Map<String, Value>, event: &str) -> bool {
    match config.get("hooks") {
        Some(Value::Array(hooks)) => hooks.iter().any(|hook| {
            hook.get("event").and_then(Value::as_str) == Some(event)
                && hook.get("mode").and_then(Value::as_str) == Some("sync")
        }),
        Some(Value::Object(hooks)) => hooks
            .get(event)
            .and_then(Value::as_array)
            .is_some_and(|groups| !groups.is_empty()),
        _ => false,
    }
}

/// HK-14: one stop-gate veto notice, written outside any intake transaction.
/// The producer (the engine's hook path) explicitly fills `run_id` so the run's
/// unread notices can be retired by field, never by parsing the source key.
pub struct HookNotice<'a> {
    pub run_id: &'a str,
    pub source_key: &'a str,
    pub title: &'a str,
    pub body: &'a str,
}

/// The stop-gate transaction accepts only the state-bearing rows of this event.
pub(crate) fn prepare_stop_applied(
    request: RunCommit<'_>,
) -> Result<Option<PreparedRunCommit>, StoreError> {
    if request.rows.is_empty() {
        return Ok(None);
    }
    if request.rows.iter().any(|row| {
        row.kind != super::RunRowKind::HookApplied
            || row.content.get("hook_event").and_then(Value::as_str) != Some("stop")
            || !row.content.contains_key("state")
    }) {
        return Err(StoreError::RequestConflict);
    }
    PreparedRunCommit::try_from(request).map(Some)
}

/// HK-14: unread hook notices in the inbox and the hook lines already folded
/// into the current run's journal, by source key.
#[derive(Debug, Default)]
pub struct HookNoticeState {
    pub pending: HashSet<String>,
    pub committed: HashSet<String>,
}

pub(crate) fn prepare_hook_input(
    run_id: &str,
    key: &str,
    title: &str,
    body: &str,
    received_at: f64,
) -> (Value, String) {
    let message = super::internal_inbox::machine_message(
        super::InternalInboxKind::SystemNotice,
        title,
        body,
        None,
        received_at,
    );
    let content = json!({
        "kind": "system_notice", "source": "inbox", "title": title, "messages": [&message],
        "wake": false, "request_id": key, "hook_run_id": run_id, "into_model_input": true,
    })
    .to_string();
    (message, content)
}

/// V-20 is the document revision. V-15 is the projected Journal high-water mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunVersion {
    pub revision: u64,
    pub journal_seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenedRunKind {
    Started,
    Resumed,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RunStartTransition {
    pub previous: RunVersion,
    pub parent_revision: Option<super::observe::docs::ParentRevision>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OpenedRun {
    pub kind: OpenedRunKind,
    /// SV-10. Only a fresh start committed an intake. Its prior version and
    /// parent revision are captured by the writer, never inferred from a snapshot.
    pub start_transition: Option<RunStartTransition>,
    pub run_id: String,
    /// Immutable agent role from the same admitted snapshot.
    pub is_main: bool,
    pub snapshot: RunSnapshot,
    /// Process-local observation of the snapshot's elapsed wall time. Captured
    /// beside the database clock sample before the remaining checks and commit.
    pub wall_sampled_at: tokio::time::Instant,
}

/// The committed model projection and effective configuration, read in one transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct RunSnapshot {
    pub version: RunVersion,
    /// The most recent committed logical step number, or zero before the first step.
    pub step: u64,
    /// The journal already contains the environment producer's key at this between-step boundary.
    pub environment_notice_committed: bool,
    pub open_step: Option<OpenStepSnapshot>,
    pub last_step_ended: Option<ClosedStepSnapshot>,
    /// Latest sealed model transport envelope for this active Run (CF-25).
    pub last_model_transport: Option<Value>,
    /// Elapsed Run time from the persisted start to this snapshot, on the Store clock.
    pub elapsed_wall_seconds: f64,
    /// Database epoch seconds sampled with elapsed_wall_seconds.
    pub database_now: f64,
    pub context: Vec<Value>,
    /// Real active entry coordinates in the same model order as `context`.
    pub context_coordinates: Vec<ContextCoordinate>,
    pub compaction: CompactionState,
    /// CP-20. The same snapshot proves this agent has neither an archive
    /// directory nor a model usage baseline bound to one.
    pub archive_directory_known_empty: bool,
    pub config: Map<String, Value>,
    pub config_seq: u64,
    /// Latest tool-source declarations at this snapshot's Journal version.
    pub tool_state: super::ToolState,
    /// Effective sources for this active Run, including failed sources and initial-batch status.
    pub tool_sources: super::ToolCatalogue,
}

/// The context prefix precedes the intake, while tool state includes its updates.
/// Providers supply only committed facts. A fresh start appends the receipt once;
/// recovery loads the complete active projection instead.
#[derive(Default)]
pub(crate) struct RunSnapshotViews {
    pub(crate) context_coordinates: Vec<ContextCoordinate>,
    pub(crate) context: Vec<Value>,
    pub(crate) tool_state: super::ToolState,
}

impl RunSnapshotViews {
    pub(crate) fn started_run(
        self,
        run_id: &str,
        is_main: bool,
        purpose: super::RunPurpose,
        rewind_seq: Option<u64>,
        context_archive_seq: u64,
        receipt: StepIntake,
        (database_now, elapsed_wall_seconds, archive_directory_known_empty): (f64, f64, bool),
    ) -> Result<RunOpening, StoreError> {
        let Self {
            mut context,
            mut context_coordinates,
            tool_state,
        } = self;
        context.extend(receipt.messages);
        context_coordinates.extend(receipt.message_coordinates);
        // The effective configuration is present exactly when the agent has one.
        // A Run may be started by a machine delivery carrying the wake flag
        // (D-07) before any product input has declared a configuration: the
        // receipt then carries none and the agent is at `config_seq = 0`, and
        // the opened Run reads with an empty configuration, as it does when
        // the same Run is resumed. A configuration without a position, or a
        // position without its configuration, is a damaged row.
        if receipt.config.is_some() != (receipt.config_seq != 0) {
            return Err(StoreError::InconsistentState);
        }
        // Intake sets the Run fields and preserves the agent's rewind position.
        let compaction = CompactionState {
            purpose,
            count: 0,
            intent_through: receipt.intent_through,
            reactive: super::ReactiveCompaction::None,
            rewind_seq,
            context_used: receipt.context_used,
            context_archive_seq,
        };
        Ok(RunOpening::Opened(Some(OpenedRun {
            kind: OpenedRunKind::Started,
            start_transition: Some(crate::store::RunStartTransition {
                previous: receipt.previous,
                parent_revision: receipt.parent_revision,
            }),
            is_main,
            run_id: run_id.to_owned(),
            snapshot: RunSnapshot {
                version: receipt.version,
                step: 0,
                environment_notice_committed: false,
                open_step: None,
                last_step_ended: None,
                context,
                context_coordinates,
                compaction,
                config: receipt.config.unwrap_or_default(),
                config_seq: receipt.config_seq,
                tool_sources: Default::default(),
                tool_state,
                last_model_transport: None,
                elapsed_wall_seconds,
                database_now,
                archive_directory_known_empty,
            },
            wall_sampled_at: tokio::time::Instant::now(),
        })))
    }
}

// The archive index is owned by this agent. No timeline scan or sibling
// visibility fence is needed to prove that the index has no entries.
macro_rules! empty_archive_directory_sql {
    () => {
        "(a.context_archive_seq = 0 AND a.compaction_archives IS NULL)"
    };
}
pub(crate) use empty_archive_directory_sql;

/// The identity guard every Run-path entry shares. A Run-path request names a
/// session, an agent and a Run; each is an identifier, and one that is empty or
/// carries a control character is refused before any provider consults the
/// database, so the refusal is `InvalidIdentity` on every provider and never a
/// lookup miss, a lease answer or a conflict. The providers implement the
/// `_guarded` entry behind each default wrapper; the wrapper is the only place
/// this check lives, as `intake_step`'s default is for its own guard.
pub(crate) fn validate_run_identity(
    session_id: &str,
    agent_id: &str,
    run_id: &str,
) -> Result<(), StoreError> {
    if [session_id, agent_id, run_id].into_iter().all(super::valid_identifier) {
        Ok(())
    } else {
        Err(StoreError::InvalidIdentity)
    }
}

/// The active-Run guard every provider shares. A request names one Run of one
/// agent; the agent's row is the only authority on whether that Run is the one
/// currently open. Another Run or a non-running agent is a conflict with the
/// caller's expectation (`RequestConflict`), never a damaged store.
///
/// The open Run's configuration position is not part of this guard. A Run may
/// be started by a machine delivery carrying the wake flag (D-07) before any
/// product input has declared a configuration, so a running row at
/// `config_seq = 0` is a legal state and its reads continue; the configuration
/// a Run reads is checked where it is read (`config` present iff `config_seq`
/// is non-zero), not here.
pub(crate) fn require_active_run(
    status: &str,
    current_run_id: Option<&str>,
    run_id: &str,
) -> Result<(), StoreError> {
    if status != "running" || current_run_id != Some(run_id) {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

/// [`require_active_run`] with C-02's one replay exception. A commit request
/// anchors its expected version at a journal position. If the agent's journal
/// still sits at that position, the request is a different one from whatever
/// moved the agent, and the ordinary guard applies in full. If the journal has
/// moved past it while the agent is no longer running this Run, the caller's
/// own terminal batch may have committed during its wait (it published the
/// receipt, released the lease and left the agent idle, while the statement's
/// anchor join still shows nothing); refusing the idle status here would hide
/// that replay. So this guard stands aside and the clock statement, which
/// re-reads the anchor, decides whether it is that replay.
///
/// This is the only active-Run check that does not go through
/// [`require_active_run`] unconditionally; the exception is named here, beside
/// the guard, rather than spelled out in a provider.
pub(crate) fn require_active_unless_replayed(
    status: &str,
    current_run_id: Option<&str>,
    run_id: &str,
    expected_journal_seq: u64,
    journal_seq: u64,
) -> Result<(), StoreError> {
    if expected_journal_seq != journal_seq {
        return Ok(());
    }
    require_active_run(status, current_run_id, run_id)
}

/// The open step decoded from the three pointer columns read with the agent's
/// row. `step` and `high_water` are the same row's committed position; the
/// decoder is the only reading of the open step on every provider.
pub(crate) fn decode_open_pointers(
    model_seq: Option<u64>,
    outcome: Option<&str>,
    tools: Option<&str>,
    step: u64,
    high_water: u64,
) -> Result<Option<super::commit::projection::OpenPointers>, StoreError> {
    super::commit::projection::OpenPointers::decode(model_seq, outcome, tools, step, high_water)
}

pub(crate) fn sample_clock(now: f64, started_at: Option<f64>) -> Result<(f64, f64), StoreError> {
    let elapsed = now - started_at.ok_or(StoreError::InconsistentState)?;
    if now > 0.0 && elapsed.is_finite() {
        Ok((now, elapsed.max(0.0)))
    } else {
        Err(StoreError::InconsistentState)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OpenStepSnapshot {
    pub model_outcome: ModelCallOutcome,
    pub reply: Option<Value>,
    /// Call states in the model's declaration order.
    pub tools: Vec<CommittedTool>,
    /// Settled results in Journal commit order.
    pub completed_tools: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CommittedTool {
    pub call_id: String,
    /// For an unfinished call, the committed dispatch fact and its recorded time, if known.
    pub dispatch: Option<CommittedToolDispatch>,
    pub rewrite: Option<CommittedToolRewrite>,
    pub state: CommittedToolState,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CommittedToolDispatch {
    pub started_at: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedToolRewrite {
    pub hook_seq: u64,
    pub hook_id: String,
    pub arguments: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CommittedToolState {
    Pending,
    /// An open block, or its committed answer awaiting a tool outcome.
    Blocked {
        block: Box<super::BlockCheckpoint>,
    },
    Dispatched {
        content: Value,
    },
    Ended {
        message: Value,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClosedStepSnapshot {
    pub number: NonZeroU64,
    /// Explicit outcome and any declared reason of the committed `step.ended`.
    pub content: Map<String, Value>,
}

/// A read of one step boundary, never a reusable proof for a later step.
/// The lease credential participates in the SQL lookup and is not printable.
///
/// The fifth field asks the probe to also read the notice source of one main
/// Agent configuration (`product_id`, `config_seq`). It is not serialized: a
/// batched probe carries only the four lookup keys, and a database whose probe
/// does not read the source never sees it.
#[derive(serde::Serialize)]
pub(crate) struct StepCheck(
    pub(crate) String,
    pub(crate) String,
    pub(crate) String,
    pub(crate) String,
    #[serde(skip)]
    pub(crate) Option<(String, i64)>,
);

impl StepCheck {
    pub(crate) fn new(session: &str, agent: &str, run: &str, token: &LeaseToken) -> Self {
        Self(session.into(), agent.into(), run.into(), token.0.clone(), None)
    }

    /// The same read, also answering the notice source of this configuration.
    pub(crate) fn with_notice(mut self, product_id: &str, config_seq: i64) -> Self {
        self.4 = Some((product_id.to_owned(), config_seq));
        self
    }

    pub(crate) fn bounded(&self) -> bool {
        [&self.0, &self.1, &self.2, &self.3]
            .into_iter()
            .all(|id| id.len() <= super::read_batch::MAX_IDENTIFIER_BYTES)
    }

    pub(crate) fn session(&self) -> Option<&str> {
        Some(&self.0)
    }
}

/// Only an empty proof can skip locked intake. A result is a routing hint,
/// never permission to consume the input. A point read may keep its checkout.
pub(crate) enum StepProbe<C = ()> {
    Empty(EmptyStep),
    /// The same empty proof, with the notice source the same statement read
    /// for the main Agent's declared configuration. `None` is "the product has
    /// no enabled source of the accepted generations". Only a probe asked for
    /// it produces this; a caller that was not asked sees [`Self::Empty`].
    EmptyWithNotice(EmptyStep, Option<super::ConfigProvenance>),
    Result(String),
    LockedRead(Option<C>),
}

impl<C> StepProbe<C> {
    pub(crate) fn classify(
        proof: EmptyStep,
        main_product: Option<String>,
        kind: Option<String>,
    ) -> Self {
        match (main_product, kind) {
            (_, None) => Self::Empty(proof),
            (Some(product), Some(kind))
                if kind == super::InternalInboxKind::SubagentResult.as_str()
                    && product.len() <= super::read_batch::MAX_IDENTIFIER_BYTES =>
            {
                Self::Result(product)
            }
            _ => Self::LockedRead(None),
        }
    }
}

/// The database samples the remaining lease in the same statement that
/// proves no eligible input. Charge all elapsed time, including reply handoff.
pub(crate) struct EmptyStep(
    pub(crate) (i64, i64, i64, Option<i64>, f64),
    pub(crate) std::time::Instant,
);

impl EmptyStep {
    pub(crate) fn confirm(self, guard: &RunWriteGuard) -> Result<Option<StepIntake>, StoreError> {
        let Self((revision, seq, config, used, remaining), started) = self;
        if !remaining.is_finite() || remaining <= started.elapsed().as_secs_f64() {
            return Ok(None);
        }
        guard.check()?;
        let unsigned = |v| u64::try_from(v).map_err(|_| StoreError::InconsistentState);
        Ok(Some(StepIntake::unchanged(
            RunVersion {
                revision: unsigned(revision)?,
                journal_seq: unsigned(seq)?,
            },
            unsigned(config)?,
            used.map(unsigned).transpose()?,
        )))
    }
}

/// A committed step-boundary receipt. With no inputs the versions are equal.
#[derive(Clone, Debug, PartialEq)]
pub struct StepIntake {
    /// The directory revision raised in the same transaction, if supplied.
    pub parent_revision: Option<super::observe::docs::ParentRevision>,
    /// Actual Store version before this transaction, including other writers' admissions.
    /// For the same active Run and held lease, a newer `revision` at the same
    /// `journal_seq` includes only changes outside the execution projection. Inbox
    /// mutations without Journal rows leave its effective configuration, logical step,
    /// context, and completed results unchanged. The caller may advance that document
    /// revision before applying this receipt under the same claim.
    pub previous: RunVersion,
    pub version: RunVersion,
    pub messages: Vec<Value>,
    pub message_coordinates: Vec<ContextCoordinate>,
    pub tool_state: Vec<super::ToolStateChange>,
    /// The last manual intent newly read by this transaction, if any.
    pub intent_through: Option<u64>,
    pub context_used: Option<u64>,
    /// Effective full configuration when this transaction consumed new input.
    pub config: Option<Map<String, Value>>,
    pub config_seq: u64,
}

impl StepIntake {
    pub(crate) fn unchanged(
        version: RunVersion,
        config_seq: u64,
        context_used: Option<u64>,
    ) -> StepIntake {
        StepIntake {
            parent_revision: None,
            previous: version,
            version,
            messages: Vec::new(),
            message_coordinates: Vec::new(),
            tool_state: Vec::new(),
            intent_through: None,
            context_used,
            config: None,
            config_seq,
        }
    }
}

/// The active agent's committed position, with a complete answer sequence
/// from the requested position when the open step can prove one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectSpan {
    /// The subject's committed position this span ends on.
    pub version: RunVersion,
    /// None when the view cannot be advanced using only block answers.
    pub answers: Option<Vec<SubjectRow>>,
}

/// One block answer in a committed step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectRow {
    pub seq: u64,
    pub kind: super::RunRowKind,
    pub block_id: String,
}

/// The producer's local write-start check. The Store calls it after acquiring
/// the transaction's write locks, before entering the business write. Once
/// admitted, a transaction finishes normally and returns its receipt. The
/// check does not replace the Store's transactional lease fence.
#[derive(Clone)]
pub struct RunWriteGuard {
    check: Option<Arc<dyn Fn() -> Result<(), StoreError> + Send + Sync>>,
    secrets: Option<Arc<dyn super::SecretEquivalence>>,
    pub(crate) active_tool: Option<Arc<super::ActiveToolCard>>,
}

/// Only the queued copy of a guard records refusals. An aborted SQL group
/// may retry its other members, never the request its producer rejected.
pub(super) struct GroupRefusal(Arc<std::sync::Mutex<Option<StoreError>>>);

impl GroupRefusal {
    pub(super) fn take(self) -> Option<StoreError> {
        self.0.lock().unwrap().take()
    }
}

impl RunWriteGuard {
    pub fn new(check: impl Fn() -> Result<(), StoreError> + Send + Sync + 'static) -> Self {
        Self {
            check: Some(Arc::new(check)),
            secrets: None,
            active_tool: None,
        }
    }

    /// For trusted direct Store callers with no local execution stop signal.
    pub const fn unrestricted() -> Self {
        Self {
            check: None,
            secrets: None,
            active_tool: None,
        }
    }

    pub fn check(&self) -> Result<(), StoreError> {
        self.check.as_ref().map_or(Ok(()), |check| check())
    }

    pub(super) fn record_group_refusal(&mut self) -> Option<GroupRefusal> {
        let check = self.check.take()?;
        let refusal = GroupRefusal(Arc::default());
        let recorded = refusal.0.clone();
        self.check = Some(Arc::new(move || {
            check().map_err(|error| {
                // Preserve the original error on this member's ticket. The
                // driver only needs to know that it cannot issue COMMIT.
                recorded.lock().unwrap().get_or_insert(error);
                StoreError::WriteCancelled
            })
        }));
        Some(refusal)
    }

    /// Optional local projection input. Like the write-start check, this is
    /// never part of the durable request or its replay identity.
    pub fn with_active_tool(mut self, card: Option<Arc<super::ActiveToolCard>>) -> Self {
        self.active_tool = card;
        self
    }

    pub fn with_config_secrets(mut self, secrets: Arc<dyn super::SecretEquivalence>) -> Self {
        self.secrets = Some(secrets);
        self
    }

    pub(crate) fn config_secrets(&self) -> &dyn super::SecretEquivalence {
        self.secrets.as_deref().unwrap_or(&super::ByteEqual)
    }
}

/// Outcome of a claim attempt under a declared product (L-01).
#[derive(Debug)]
#[must_use]
pub enum LeaseClaim {
    Granted(LeaseGrant),
    /// Another holder's lease is still valid; the row was left untouched.
    Busy,
    /// The agent exists but belongs to another product; the row was left untouched.
    ProductMismatch,
}

impl LeaseClaim {
    /// The granted credential, if any.
    pub fn granted(&self) -> Option<&LeaseGrant> {
        match self {
            LeaseClaim::Granted(grant) => Some(grant),
            LeaseClaim::Busy | LeaseClaim::ProductMismatch => None,
        }
    }
}

impl From<Option<LeaseGrant>> for LeaseClaim {
    /// A product-unchecked acquisition can only be granted or busy.
    fn from(grant: Option<LeaseGrant>) -> Self {
        grant.map_or(LeaseClaim::Busy, LeaseClaim::Granted)
    }
}

/// Startup belongs to the scheduler before a Run receives its execution credential.
pub trait RunClaimStore: LeaseStore + RunIntakeStore {
    /// Claim an absent or expired lease for the agent under exactly `product_id`.
    /// The product is verified against the agent's committed row inside the same
    /// locked transaction, before any lease write. On a mismatch nothing is
    /// created, reused or replaced and `ProductMismatch` is returned.
    fn claim_lease(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> impl Future<Output = Result<LeaseClaim, StoreError>> + Send;

    /// Claim an available agent and open its Run for an admitted worker.
    /// Busy leaves the existing credential alone. Idle holds no credential.
    /// `product_id` is the product the caller declares the agent belongs to; the
    /// Store verifies it against the agent's committed row inside the claim
    /// transaction and answers `ProductMismatch` (touching no lease) otherwise.
    /// SQL providers may make claim and open one transaction.
    fn claim_and_open_run_guarded(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        holder: &str,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<ClaimedRun, StoreError>> + Send {
        self.claim_run_with_boundary(
            product_id,
            session_id,
            agent_id,
            proposed_run_id,
            holder,
            false,
            guard,
        )
    }

    fn claim_run_with_boundary(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        holder: &str,
        prepare_boundary: bool,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<ClaimedRun, StoreError>> + Send {
        async move {
            guard.check()?;
            let grant = match self
                .claim_lease(product_id, session_id, agent_id, holder)
                .await?
            {
                LeaseClaim::Granted(grant) => grant,
                LeaseClaim::Busy => return Ok(ClaimedRun::Busy),
                LeaseClaim::ProductMismatch => return Ok(ClaimedRun::ProductMismatch),
            };
            let mode = if prepare_boundary {
                OpenRunMode::PrepareBoundary
            } else {
                OpenRunMode::Direct
            };
            match self
                .open_run_in_mode(
                    session_id,
                    agent_id,
                    proposed_run_id,
                    &grant.token,
                    mode,
                    guard,
                )
                .await
            {
                Ok(result) => result.into_claim(grant),
                Err(error @ (StoreError::LeaseDenied | StoreError::CommitUnknown(_))) => Err(error),
                Err(error) => {
                    // The opening is what failed, and its category is what the
                    // caller decides on (`RequestConflict` is a Busy or Idle
                    // answer, not a lost lease). Releasing the claim is the
                    // clean-up behind that failure: a release that fails too
                    // must not replace the opening's error with its own, so the
                    // release's outcome is folded away here. An unreleased
                    // credential is bounded by its own expiry and the next
                    // patrol's takeover (L-01, P-02).
                    let _ = self.release_lease(session_id, agent_id, &grant.token).await;
                    Err(error)
                }
            }
        }
    }
}

/// Durable startup, takeover and ordinary step-boundary intake for an acquired lease.
pub trait RunIntakeStore: Send + Sync {
    /// Open the existing active Run without consuming its pending inputs, or start
    /// `proposed_run_id` with the currently eligible inputs. If idle without a waking
    /// input, release this credential and return `None`.
    fn open_run(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<Option<OpenedRun>, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, proposed_run_id)?;
            self.open_run_guarded(
                session_id,
                agent_id,
                proposed_run_id,
                token,
                RunWriteGuard::unrestricted(),
            )
            .await
        }
    }

    /// Read ordinary inputs at `before_model` for this exact current Run. The
    /// caller owns the warm context and receives only the new committed messages.
    fn intake_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<StepIntake, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.intake_step_guarded(
                session_id,
                agent_id,
                run_id,
                token,
                RunWriteGuard::unrestricted(),
            )
            .await
        }
    }

    /// Read ordinary inputs as [`Self::intake_step`] does and, when the same
    /// read can also answer it, the notice source of the main Agent's declared
    /// configuration: `(receipt, source)`. The caller names the exact
    /// configuration (`product_id`, `config_seq`) the source must belong to;
    /// the Store never widens it.
    ///
    /// The source stands beside the receipt and is never part of `StepIntake`,
    /// so it cannot reach a Run state, a committed row or a Device dispatch.
    /// It is answered only by a read that proves the boundary empty in the
    /// same snapshot. Any other outcome — new input, a locked read, a product
    /// no longer enabled or recovered — answers `None`, and the caller takes
    /// its ordinary provenance read.
    ///
    /// A Store without this entry point reports `UnsupportedDatabase` and
    /// reads nothing: the caller then takes its ordinary `intake_step`. It
    /// must never consume inputs here and answer `None`, or the caller's
    /// ordinary read would find a boundary already emptied.
    fn intake_step_for_notice(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        product_id: &str,
        config_seq: u64,
    ) -> impl Future<Output = Result<(StepIntake, Option<super::ConfigProvenance>), StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.intake_step_for_notice_guarded(
                session_id, agent_id, run_id, token, product_id, config_seq,
            )
            .await
        }
    }

    /// [`Self::intake_step_for_notice`] after the common identity guard.
    fn intake_step_for_notice_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        product_id: &str,
        config_seq: u64,
    ) -> impl Future<Output = Result<(StepIntake, Option<super::ConfigProvenance>), StoreError>> + Send {
        let _ = (session_id, agent_id, run_id, token, product_id, config_seq);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Confirm the claim and read its committed position and block answers
    /// from one snapshot. The answer chain follows only this agent's positions.
    fn read_subject_span(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        known: u64,
    ) -> impl Future<Output = Result<SubjectSpan, StoreError>> + Send {
        let _ = (product_id, session_id, agent_id, run_id, token, known);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Apply the producer check under the write locks before starting a Run or
    /// releasing an idle lease. A resumed snapshot also observes cancellation.
    fn open_run_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        proposed_run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<Option<OpenedRun>, StoreError>> + Send;

    /// Apply the producer check before consuming inbox inputs under the write locks.
    fn intake_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<StepIntake, StoreError>> + Send;

    fn open_run_in_mode(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        mode: OpenRunMode,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<RunOpening, StoreError>> + Send {
        async move {
            if !matches!(mode, OpenRunMode::Direct) {
                return Err(StoreError::InconsistentState);
            }
            self.open_run_guarded(session_id, agent_id, run_id, token, guard)
                .await
                .map(RunOpening::Opened)
        }
    }

    /// The boundary read with the Store's own hook states. Like
    /// [`Self::peek_step_boundary_with_states`], the common identity guard
    /// runs before the provider's `_guarded` entry.
    fn peek_step_boundary(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
    ) -> impl Future<Output = Result<BoundarySnapshot, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.peek_step_boundary_guarded(session_id, agent_id, run_id, token, step).await
        }
    }

    /// [`Self::peek_step_boundary`] after the common identity guard.
    fn peek_step_boundary_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
    ) -> impl Future<Output = Result<BoundarySnapshot, StoreError>> + Send {
        let _ = (session_id, agent_id, run_id, token, step);
        async { Err(StoreError::InconsistentState) }
    }

    /// MB-05: freeze the next inputs with the current owner's committed hook
    /// state. `None` is for a caller that needs the Store to load that view.
    /// The boundary read after the common identity guard. A provider that
    /// has no boundary read leaves this default.
    fn peek_step_boundary_with_states(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        hook_states: Option<BTreeMap<String, Map<String, Value>>>,
    ) -> impl Future<Output = Result<BoundarySnapshot, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.peek_step_boundary_with_states_guarded(
                session_id, agent_id, run_id, token, step, hook_states,
            )
            .await
        }
    }

    /// [`Self::peek_step_boundary_with_states`] after the common identity
    /// guard. The default composes the plain boundary read with the caller's
    /// hook states, so a provider with only `peek_step_boundary` keeps working.
    fn peek_step_boundary_with_states_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        hook_states: Option<BTreeMap<String, Map<String, Value>>>,
    ) -> impl Future<Output = Result<BoundarySnapshot, StoreError>> + Send {
        async move {
            let mut snapshot = self
                .peek_step_boundary_guarded(session_id, agent_id, run_id, token, step)
                .await?;
            if let Some(hook_states) = hook_states {
                snapshot.hook_states = hook_states;
            }
            Ok(snapshot)
        }
    }

    fn intake_frozen_step(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        intake: BoundaryIntake,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<BoundaryIntakeOutcome, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.intake_frozen_step_guarded(
                session_id, agent_id, run_id, token, step, intake, guard,
            )
            .await
        }
    }

    /// [`Self::intake_frozen_step`] after the common identity guard.
    fn intake_frozen_step_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
        step: u64,
        intake: BoundaryIntake,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<BoundaryIntakeOutcome, StoreError>> + Send {
        let _ = (session_id, agent_id, run_id, token, step, intake, guard);
        async { Err(StoreError::InconsistentState) }
    }

    /// HK-14: the source keys of hook notices still unread in the inbox and of
    /// hook lines already folded into `run_id`'s journal, for stop-gate dedup.
    fn hook_notice_state(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<HookNoticeState, StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, run_id)?;
            self.hook_notice_state_guarded(session_id, agent_id, run_id, token).await
        }
    }

    /// [`Self::hook_notice_state`] after the common identity guard.
    fn hook_notice_state_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<HookNoticeState, StoreError>> + Send {
        let _ = (session_id, agent_id, run_id, token);
        async { Err(StoreError::InconsistentState) }
    }

    /// HK-14: write one veto notice for the current run under its live lease.
    /// The run must still be current and terminal-free; an existing source key
    /// (inbox or journal) writes nothing and returns `false`.
    fn write_hook_notice(
        &self,
        session_id: &str,
        agent_id: &str,
        notice: &HookNotice<'_>,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async move {
            self.write_hook_notice_with_state(session_id, agent_id, notice, token, &[])
                .await
                .map(|(written, _)| written)
        }
    }

    /// HK-15: write the adopted stop answers in the transaction that inserts
    /// the veto notice. A duplicate notice must never apply its answers again.
    /// The notice's own Run id is an identifier this entry names, so the
    /// common guard reads it with the session and agent.
    fn write_hook_notice_with_state(
        &self,
        session_id: &str,
        agent_id: &str,
        notice: &HookNotice<'_>,
        token: &LeaseToken,
        rows: &[RunCommitRow],
    ) -> impl Future<Output = Result<(bool, Option<RunCommitOutcome>), StoreError>> + Send {
        async move {
            validate_run_identity(session_id, agent_id, notice.run_id)?;
            self.write_hook_notice_with_state_guarded(session_id, agent_id, notice, token, rows)
                .await
        }
    }

    /// [`Self::write_hook_notice_with_state`] after the common identity guard.
    fn write_hook_notice_with_state_guarded(
        &self,
        session_id: &str,
        agent_id: &str,
        notice: &HookNotice<'_>,
        token: &LeaseToken,
        rows: &[RunCommitRow],
    ) -> impl Future<Output = Result<(bool, Option<RunCommitOutcome>), StoreError>> + Send {
        let _ = (session_id, agent_id, notice, token, rows);
        async { Err(StoreError::InconsistentState) }
    }

    /// Reload the exact active Run under its current lease in a consistent,
    /// read-only transaction. A rejected credential returns `LeaseDenied` and
    /// a different or ended Run returns `RequestConflict`.
    fn read_run_snapshot(
        &self,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        token: &LeaseToken,
    ) -> impl Future<Output = Result<RunSnapshot, StoreError>> + Send;
}

pub(crate) const USER_MESSAGE: &str = "user_message";

/// CF-21. Compare complete top-level values, including an explicitly present null.
/// With arbitrary-precision JSON numbers, this preserves distinctions such as
/// signed zero and adjacent integers above u64 across admission and intake.
pub(crate) fn config_delta(
    full: &Map<String, Value>,
    previous: Option<&Map<String, Value>>,
) -> Value {
    let Some(previous) = previous else {
        return Value::Object(full.clone());
    };
    let changed: Map<String, Value> = full
        .iter()
        .filter(|(key, value)| {
            key.as_str() != super::workspace::STATE && previous.get(*key) != Some(*value)
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut removed: Vec<_> = previous
        .keys()
        .filter(|key| key.as_str() != super::workspace::STATE && !full.contains_key(*key))
        .collect();
    removed.sort_unstable();
    json!({ "__delta__": true, "changed": changed, "removed": removed })
}

/// M-11. Mark a user message that a step boundary read into an
/// already-started Run. The flag lives only on persisted user messages;
/// machine deliveries already carry their own `kind`.
pub(crate) fn mark_mid_run(message: &mut Value) {
    if message.get("role").and_then(Value::as_str) == Some("user") {
        if let Some(object) = message.as_object_mut() {
            object.insert("mid_run".into(), Value::Bool(true));
        }
    }
}

pub(crate) fn plain_user_message(
    body: &str,
    received_at: f64,
    attachments: Option<&str>,
) -> Result<Value, StoreError> {
    let attachments = super::admission::images::decode_images(attachments)?
        .into_iter()
        .map(|image| {
            let mut attachment = json!(image);
            if let Some(uri) =
                crate::resource_locator::device_file_uri(&image.device_id, &image.path)
            {
                attachment["uri"] = json!(uri);
            }
            attachment
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "role": "user",
        "content": body,
        "timestamp": received_at,
        "metadata": {},
        "origin": "user",
        "attachments": attachments,
    }))
}

/// Fields carried by the existing plain-user admission path. Keep admitted metadata
/// opaque so nested product data never has to be decoded as part of intake.
pub(crate) struct PlainInput<'a> {
    pub(crate) inbox_arrival: Option<i64>,
    pub(crate) title: &'a str,
    pub(crate) request_id: &'a str,
    pub(crate) wake: bool,
    pub(crate) source_principal: &'a str,
    pub(crate) metadata: Option<&'a str>,
}

impl PlainInput<'_> {
    pub(crate) fn encode_compaction(
        &self,
        received_at: f64,
        body: &str,
        config: Option<&Value>,
        patch: bool,
    ) -> Result<String, StoreError> {
        let mut content = json!({
            "kind": USER_MESSAGE,
            "input": raw_object(body)?,
            "source": "inbox",
            "request_id": self.request_id,
            "received_at": received_at,
            "wake": self.wake,
            "compaction_intent": true,
            "source_principal": raw_object(self.source_principal)?,
        });
        if let Some(config) = config {
            content[if patch { "config_patch" } else { "config" }] = config.clone();
        }
        if let Some(arrival) = self.inbox_arrival {
            content["inbox_arrival"] = json!(arrival);
        }
        Ok(content.to_string())
    }

    pub(crate) fn encode_config_update(
        &self,
        received_at: f64,
        config: Option<&Value>,
        patch: bool,
    ) -> Result<String, StoreError> {
        let mut content = json!({
            "kind": "config_update",
            "input": {"kind": "config_update"},
            "source": "inbox",
            "request_id": self.request_id,
            "received_at": received_at,
            "into_model_input": false,
            "source_principal": serde_json::from_str::<Value>(self.source_principal)
                .map_err(|_| StoreError::InconsistentState)?,
        });
        if let Some(config) = config {
            content[if patch { "config_patch" } else { "config" }] = config.clone();
        }
        Ok(content.to_string())
    }

    pub(crate) fn encode_received(
        &self,
        message: &Value,
        config: Option<&Value>,
        compaction_intent: bool,
        into_model_input: bool,
    ) -> Result<String, StoreError> {
        self.encode_with(
            "config",
            message,
            config,
            compaction_intent,
            into_model_input,
        )
    }

    /// Same row as [`Self::encode_received`], with the actual change under
    /// `config_patch` (`data/journal.md`): the recursive diff a
    /// `config_patch` input produced, omitted when the input was equivalent.
    pub(crate) fn encode_patch_received(
        &self,
        message: &Value,
        config_patch: Option<&Value>,
        compaction_intent: bool,
        into_model_input: bool,
    ) -> Result<String, StoreError> {
        self.encode_with(
            "config_patch",
            message,
            config_patch,
            compaction_intent,
            into_model_input,
        )
    }

    fn encode_with(
        &self,
        config_key: &str,
        message: &Value,
        config: Option<&Value>,
        compaction_intent: bool,
        into_model_input: bool,
    ) -> Result<String, StoreError> {
        if !compaction_intent && !into_model_input {
            return Err(StoreError::InconsistentState);
        }
        let mut content = json!({
            "kind": USER_MESSAGE,
            "source": "inbox",
            "title": self.title,
            "messages": [message],
            "wake": self.wake,
            "compaction_intent": compaction_intent,
            "into_model_input": into_model_input,
            "request_id": self.request_id,
        });
        // M-11: the intake transaction already declared timing on this user
        // message. Persist the same declaration for the public card.
        if message.get("mid_run") == Some(&Value::Bool(true)) {
            content["mid_run"] = Value::Bool(true);
        }
        if let Some(arrival) = self.inbox_arrival {
            content["inbox_arrival"] = json!(arrival);
        }
        let content = content.to_string();
        let mut fields: BTreeMap<String, &RawValue> =
            serde_json::from_str(&content).map_err(|_| StoreError::InconsistentState)?;
        let config = config.map(Value::to_string);
        if let Some(config) = config.as_deref() {
            fields.insert(config_key.into(), raw_object(config)?);
        }
        fields.insert(
            "source_principal".into(),
            raw_object(self.source_principal)?,
        );
        if let Some(metadata) = self.metadata {
            fields.insert("metadata".into(), raw_object(metadata)?);
        }
        serde_json::to_string(&fields).map_err(|_| StoreError::InconsistentState)
    }
}

fn raw_object(raw: &str) -> Result<&RawValue, StoreError> {
    let value =
        serde_json::from_str::<&RawValue>(raw).map_err(|_| StoreError::InconsistentState)?;
    if value.get().starts_with('{') {
        Ok(value)
    } else {
        Err(StoreError::InconsistentState)
    }
}

#[cfg(test)]
mod tests {
    use super::{StoreError, require_active_run, require_active_unless_replayed};

    fn ok(result: Result<(), StoreError>) -> bool {
        matches!(result, Ok(()))
    }

    fn conflict(result: Result<(), StoreError>) -> bool {
        matches!(result, Err(StoreError::RequestConflict))
    }

    // @proves C-02
    #[test]
    fn active_guard_refuses_any_other_run_and_a_non_running_agent() {
        assert!(ok(require_active_run("running", Some("run"), "run")));
        assert!(conflict(require_active_run("running", Some("other"), "run")));
        assert!(conflict(require_active_run("running", None, "run")));
        assert!(conflict(require_active_run("idle", Some("run"), "run")));
    }

    // @proves C-02
    #[test]
    fn replay_exception_applies_only_when_the_journal_has_moved() {
        // The journal is where the caller anchored it: the ordinary guard
        // applies in full, so an idle agent or another Run is a different
        // request and is refused.
        assert!(ok(require_active_unless_replayed("running", Some("run"), "run", 7, 7)));
        assert!(conflict(require_active_unless_replayed("idle", Some("run"), "run", 7, 7)));
        assert!(conflict(require_active_unless_replayed("running", Some("other"), "run", 7, 7)));
        assert!(conflict(require_active_unless_replayed("running", None, "run", 7, 7)));
        // The journal has moved past the anchor while the agent is no longer
        // running this Run: the caller's own terminal batch may have committed
        // during its wait. The guard stands aside; the clock statement decides
        // whether this is that replay (C-02).
        assert!(ok(require_active_unless_replayed("idle", None, "run", 7, 9)));
        assert!(ok(require_active_unless_replayed("idle", Some("other"), "run", 7, 9)));
        assert!(ok(require_active_unless_replayed("running", Some("run"), "run", 7, 9)));
    }
}
