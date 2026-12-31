use std::{collections::HashSet, future::Future, num::NonZeroU64};

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::{
    ContextCoordinate, LeaseToken, RunVersion, RunWriteGuard, StoreError,
    background_process::BackgroundProcessDeclaration, delivery::PreparedToolDelivery,
    journal::content_digest, valid_identifier,
};

pub(crate) mod checkpoint;
pub(crate) mod facts;
pub(crate) mod projection;
pub(crate) mod queue;
pub(crate) mod writes;
mod active_tool;
pub use active_tool::ActiveToolCard;

/// R-11: every step-boundary producer records under `{source}:{run_id}:{step}`.
pub fn boundary_source_key(source: &str, run_id: &str, step: u64) -> String {
    format!("{source}:{run_id}:{step}")
}

pub fn environment_source_key(run_id: &str, step: u64) -> String {
    boundary_source_key(ENVIRONMENT_SOURCE, run_id, step)
}

/// The registered step-boundary producers (R-11), in assembly order: the
/// environment first. The todo reminder (TL-14) was abolished and removed.
pub const BOUNDARY_SOURCES: [&str; 1] = [ENVIRONMENT_SOURCE];

pub const ENVIRONMENT_SOURCE: &str = "environment";

/// Source-key namespace of rows the Store itself derives inside a commit,
/// such as the step end a terminal-only failure adds. No caller may submit a
/// key under it: `PreparedRow::try_from` refuses the prefix, and the derived
/// rows are built by `PreparedRow::synthetic` instead. That is what keeps a
/// caller's explicit two-row batch (`[StepEnded, RunEnded]`) apart from the
/// shape the Store synthesizes, even when both carry the same terminal key,
/// so a later terminal-only request is never mistaken for an exact replay of
/// the caller's batch.
pub const SYNTHETIC_ROW_SOURCE: &str = "store:";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunRowKind {
    ToolsResolved,
    BoundaryNotice,
    StepStarted,
    ModelCall,
    HookApplied,
    ApprovalStarted,
    ApprovalEnded,
    ToolDispatched,
    WaitStarted,
    WaitEnded,
    ToolEnded,
    StepEnded,
    RunEnded,
}

impl RunRowKind {
    /// Every kind the commit gate writes, for the registry cross-check (J-07).
    pub const ALL: [Self; 13] = [
        Self::ToolsResolved,
        Self::BoundaryNotice,
        Self::StepStarted,
        Self::ModelCall,
        Self::HookApplied,
        Self::ApprovalStarted,
        Self::ApprovalEnded,
        Self::ToolDispatched,
        Self::WaitStarted,
        Self::WaitEnded,
        Self::ToolEnded,
        Self::StepEnded,
        Self::RunEnded,
    ];

    /// The registered Journal type name (the journal-types registry). The
    /// outbound async notify subscription keys use the same names (HK-01).
    pub fn name(self) -> &'static str {
        match self {
            Self::ToolsResolved => "tools.resolved",
            Self::BoundaryNotice => "input.received",
            Self::StepStarted => "step.started",
            Self::ModelCall => "model.call",
            Self::HookApplied => "hook.applied",
            Self::ApprovalStarted => "approval.started",
            Self::ApprovalEnded => "approval.ended",
            Self::ToolDispatched => "tool.dispatched",
            Self::WaitStarted => "wait.started",
            Self::WaitEnded => "wait.ended",
            Self::ToolEnded => "tool.ended",
            Self::StepEnded => "step.ended",
            Self::RunEnded => "run.ended",
        }
    }

    /// The scope the commit gate assigns this kind (C-10): the gate stamps the
    /// run on scope=run rows and the step number only on scope=step rows.
    pub fn scope(self) -> &'static str {
        match self {
            Self::ToolsResolved | Self::RunEnded => "run",
            Self::BoundaryNotice
            | Self::StepStarted
            | Self::ModelCall
            | Self::HookApplied
            | Self::ApprovalStarted
            | Self::ApprovalEnded
            | Self::ToolDispatched
            | Self::WaitStarted
            | Self::WaitEnded
            | Self::ToolEnded
            | Self::StepEnded => "step",
        }
    }

    pub(crate) fn changes_documents(self) -> bool {
        !matches!(self, Self::StepStarted | Self::StepEnded)
    }

    pub(crate) fn is_block(self) -> bool {
        matches!(
            self,
            Self::ApprovalStarted | Self::ApprovalEnded | Self::WaitStarted | Self::WaitEnded
        )
    }
}

#[derive(Clone, PartialEq)]
pub struct RunCommitRow {
    pub kind: RunRowKind,
    /// Stable across retries and unique within the agent's Journal.
    pub source_key: String,
    /// The producer's registered Journal content, including any canonical message.
    pub content: Map<String, Value>,
}

#[derive(Clone, Copy)]
pub struct RunCommit<'a> {
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub run_id: &'a str,
    pub lease: &'a LeaseToken,
    /// The committed execution projection from which the caller prepared the batch.
    /// A newer document revision at the same Journal sequence can be merged under
    /// the same claim because inbox-only mutations leave the execution projection intact.
    pub expected: RunVersion,
    pub rows: &'a [RunCommitRow],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelCallOutcome {
    Completed,
    Failed,
    Interrupted,
}

impl ModelCallOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }

    fn from_stored(value: &str) -> Result<Self, StoreError> {
        match value {
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            // S-05 persists an interrupted call only together with step/run closure.
            _ => Err(StoreError::InconsistentState),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum RunCommitStep {
    Between {
        number: u64,
    },
    Open {
        number: NonZeroU64,
        model_outcome: ModelCallOutcome,
        reply: Option<Value>,
    },
    Ended {
        number: u64,
    },
}

/// The projection delta of one freshly committed batch. Every consumer reads
/// the batch's Journal range from the Store-declared `first_seq` and never
/// recomputes it from `previous` (MB-05: the producer declares, the consumer
/// does not infer).
#[derive(Clone, Debug, PartialEq)]
pub struct RunCommitDelta {
    /// The Journal sequence the Store assigned to this batch's first row.
    /// Required and positive: it is the lower bound of every coordinate below,
    /// and the batch's rows are exactly `first_seq..=version.journal_seq`.
    pub first_seq: NonZeroU64,
    /// The database time assigned to the batch's facts by the writer.
    pub occurred_at: f64,
    pub step: Option<RunCommitStep>,
    pub messages: Vec<Value>,
    pub message_coordinates: Vec<ContextCoordinate>,
    pub completed_tools: Vec<Value>,
    pub workspaces: Option<super::workspace::WorkspaceState>,
    /// TS-09 updates in the order of the freshly committed facts.
    pub tool_state: Vec<super::ToolStateChange>,
    /// Catalogue batches in Journal order, including an empty initial batch.
    pub tool_sources: Vec<super::ToolSourceBatch>,
    /// V-19 meter after the entire committed batch.
    pub context_used: Option<u64>,
    pub context_archive_seq: Option<u64>,
    /// SA-04. The terminal writer queued a return result in this batch.
    pub result_delivery_queued: bool,
    /// This batch ended the last active Run of its product and session.
    /// Only fresh commits carry this transition.
    pub session_became_idle: bool,
    /// This transaction changed the committed session process directory.
    pub process_directory_revision: Option<i64>,
    /// Complete public changes computed from the same transaction. `None`
    /// leaves publication to the authorized snapshot path.
    pub observation: Option<std::sync::Arc<super::observe::docs::DocsBatch>>,
    /// Opaque input for the same claim's next projection, never a publication
    /// or a substitute for validating the locked commit head.
    pub active_tool: Option<std::sync::Arc<ActiveToolCard>>,
}

impl RunCommitDelta {
    /// The only construction: a plan names the sequence it assigned to the
    /// batch's first row. There is no default, so no batch can reach a receipt
    /// without its real first sequence.
    pub(crate) fn empty(first_seq: NonZeroU64) -> Self {
        Self {
            first_seq,
            occurred_at: 0.0,
            step: None,
            messages: Vec::new(),
            message_coordinates: Vec::new(),
            completed_tools: Vec::new(),
            workspaces: None,
            tool_state: Vec::new(),
            tool_sources: Vec::new(),
            context_used: None,
            context_archive_seq: None,
            result_delivery_queued: false,
            session_became_idle: false,
            process_directory_revision: None,
            observation: None,
            active_tool: None,
        }
    }

    /// The Journal sequences the batch occupies, as the Store assigned them,
    /// checked against the version the batch followed and the rows the caller
    /// submitted. `None` unless all three hold:
    ///
    /// * the batch starts strictly after `previous.journal_seq`, so no row of
    ///   it can overlap a row an earlier version already covers;
    /// * exactly `row_count` rows fit from the declared first row to the
    ///   committed version (`row_count > 0`);
    /// * the committed version is at or after the first row.
    ///
    /// Rows between `previous` and `first_seq` are a gap other writers left
    /// before this batch and are allowed. A consumer that gets `None` treats
    /// the receipt as invalid rather than guessing which rows it named. The
    /// Runtime and the notifier both judge a receipt through this one check.
    pub fn batch_range(
        &self,
        previous: RunVersion,
        version: RunVersion,
        row_count: usize,
    ) -> Option<std::ops::RangeInclusive<u64>> {
        let row_count = u64::try_from(row_count).ok().filter(|count| *count > 0)?;
        let first = self.first_seq.get();
        (previous.journal_seq < first
            && first.checked_add(row_count - 1) == Some(version.journal_seq))
        .then_some(first..=version.journal_seq)
    }

    /// Whether a message coordinate lies inside the batch the Store declared.
    /// A sequence before `first_seq` belongs to another writer's rows (a gap
    /// before this batch) and is never this batch's message.
    pub fn contains_coordinate(&self, version: RunVersion, coordinate: &ContextCoordinate) -> bool {
        self.first_seq.get() <= coordinate.seq && coordinate.seq <= version.journal_seq
    }

    /// Whether this receipt describes one valid batch after `previous` and
    /// every message coordinate it carries lies inside that batch. This is the
    /// single check a consumer applies to a normal commit receipt.
    pub fn covers_batch(
        &self,
        previous: RunVersion,
        version: RunVersion,
        row_count: usize,
    ) -> bool {
        self.batch_range(previous, version, row_count).is_some()
            && self
                .message_coordinates
                .iter()
                .all(|coordinate| self.contains_coordinate(version, coordinate))
    }
}

/// What an exact replay confirms about one durable batch. Every field comes
/// from the Store's own anchor and from what the confirming transaction read;
/// none of it is derived from the caller's `expected`. The original submission
/// (returned as `AlreadyCommitted`) and the read-only confirmation after a lost
/// receipt both carry this one receipt, so a consumer judges them alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayReceipt {
    /// The original batch's version: the revision its last row recorded and
    /// that row's Journal sequence.
    pub version: RunVersion,
    /// The Journal sequence the original batch assigned to its first row, read
    /// from the last row's anchor and checked against the batch's row count.
    pub first_seq: NonZeroU64,
    /// The last Journal sequence the same session and agent (any Run, any
    /// writer of that subject) recorded strictly before `first_seq`. `None`
    /// means the subject had no earlier rows. To apply this batch to an older
    /// projection, its watermark must match this position exactly. A lower
    /// watermark has missed rows of this subject. A higher watermark has
    /// already reached or passed the start of the batch.
    pub preceding: Option<NonZeroU64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RunCommitOutcome {
    Committed {
        /// Actual version before this transaction, including inbox-only revisions.
        previous: RunVersion,
        version: RunVersion,
        delta: RunCommitDelta,
        /// L-04: the credential's remaining seconds, as the committing
        /// transaction read them while it verified execution authority. A fresh
        /// commit carries the sample so the immediately following external
        /// dispatch can use it within its freshness window (L-03: 1 second).
        /// `None` when the transaction verified no execution lease (a block's
        /// settlement, a free resolve), and when the batch ends the run and
        /// deletes that credential in the same transaction. A deleted lease
        /// confers no sample; the producer declares `None` rather than leaving
        /// the consumer to infer it from the batch.
        lease_remaining_seconds: Option<f64>,
        /// SV-10: the parent this subagent's commit raised in the same
        /// transaction, named by its agent ID and the new revision. `None` for
        /// a main agent's commit, a batch that left the agent-state document
        /// untouched, and any path whose raise statement does not read the new
        /// revision back (the receipt never adds a query for it).
        parent_revision: Option<super::observe::docs::ParentRevision>,
        /// The product authorization snapshot the committing transaction read.
        /// `None` today: no commit transaction reads the product auth columns,
        /// and the receipt never adds a query for them.
        product_auth: Option<super::ProductAuthSnapshot>,
    },
    /// An exact replay has no projection delta and does not confer any
    /// execution rights.
    AlreadyCommitted { receipt: ReplayReceipt },
}

pub trait RunCommitStore: super::DeliveryCommitStore {
    /// C-01, C-02, C-05. Commit a batch or confirm an exact replay. Runtime includes
    /// `StepStarted` with its final `ModelCall`, and includes `RunEnded` in the same
    /// batch as `StepEnded` when that step closes the Run.
    fn commit_run(
        &self,
        request: RunCommit<'_>,
    ) -> impl Future<Output = Result<RunCommitOutcome, StoreError>> + Send {
        self.commit_run_guarded(request, RunWriteGuard::unrestricted())
    }

    /// The same commit with a producer check under the write locks.
    fn commit_run_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<RunCommitOutcome, StoreError>> + Send;

    /// Confirm an exact durable batch after an ambiguous commit response. This
    /// operation does not acquire execution rights or mutate any facts. Return
    /// `None` only when the batch's durable identity is absent.
    fn confirm_run_commit(
        &self,
        request: RunCommit<'_>,
    ) -> impl Future<Output = Result<Option<ReplayReceipt>, StoreError>> + Send;

    /// C-02 / L-05. An ordinary wait receipt cannot prove a lease release.
    fn confirm_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> impl Future<Output = Result<Option<ReplayReceipt>, StoreError>> + Send {
        let _ = request;
        async { Err(StoreError::RequestConflict) }
    }

    /// The same read-only check, restricted to batches ending in `RunEnded`.
    fn confirm_terminal_commit(
        &self,
        request: RunCommit<'_>,
    ) -> impl Future<Output = Result<Option<ReplayReceipt>, StoreError>> + Send {
        async move {
            if !request
                .rows
                .last()
                .is_some_and(|row| row.kind == RunRowKind::RunEnded)
            {
                return Err(StoreError::RequestConflict);
            }
            self.confirm_run_commit(request).await
        }
    }

    /// L-05. The producer has already decided this batch suspends the only
    /// unsettled call. The Store deletes the credential because this entry was
    /// used, not because the batch happens to contain a dispatch and a wait.
    /// A batch that already ends the run is refused: that deletion belongs to
    /// the terminal commit (C-01).
    fn commit_run_releasing_lease(
        &self,
        request: RunCommit<'_>,
    ) -> impl Future<Output = Result<RunCommitOutcome, StoreError>> + Send {
        self.commit_run_releasing_lease_guarded(request, RunWriteGuard::unrestricted())
    }

    /// L-05. Recheck cancellation and the commit window after acquiring the
    /// write locks, before persisting the wait and releasing this credential.
    fn commit_run_releasing_lease_guarded(
        &self,
        request: RunCommit<'_>,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<RunCommitOutcome, StoreError>> + Send {
        let _ = (request, guard);
        async { Err(StoreError::RequestConflict) }
    }
}

pub(crate) struct PreparedRunCommit {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) lease: LeaseToken,
    pub(crate) expected: RunVersion,
    pub(crate) rows: Vec<PreparedRow>,
    /// L-05. The producer declared that this batch suspends the only unsettled
    /// call and the credential is deleted before COMMIT.
    release_lease: bool,
}

/// L-04, L-05, HK-14. Only a fresh commit executes its tail. Suspension
/// relinquishes the credential without ending the Run or retiring its notices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitTail {
    Continue,
    Suspend,
    EndRun,
}

impl CommitTail {
    pub(crate) fn releases_lease(self) -> bool {
        self != Self::Continue
    }

    pub(crate) fn ends_run(self) -> bool {
        self == Self::EndRun
    }

    pub(crate) fn lease_sample(self, remaining: f64) -> Option<f64> {
        (!self.releases_lease()).then_some(remaining)
    }
}

#[derive(Clone)]
pub(crate) struct PreparedRow {
    pub(crate) kind: RunRowKind,
    pub(crate) source_key: String,
    pub(crate) content: Value,
    pub(crate) serialized: String,
    pub(crate) digest: String,
    pub(crate) interrupted_context: Option<Value>,
}

/// R-06. Which agent fields can be captured with the lock, not permission
/// to publish. The fold and the checks after the lock can still withhold them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObservationCapture {
    TextClose,
    Tools { ends_run: bool },
    Boundary,
}

#[derive(Clone, Copy)]
pub(crate) struct ObservationHead {
    pub(crate) is_child: bool,
    pub(crate) has_blocks: bool,
    pub(crate) has_previous_completion: bool,
    pub(crate) context_used: Option<u64>,
    pub(crate) context_archive_seq: i64,
}

impl ObservationCapture {
    pub(crate) fn complete(self, head: ObservationHead) -> bool {
        if head.is_child || head.has_blocks {
            return false;
        }
        match self {
            Self::TextClose => true,
            Self::Tools { ends_run } => {
                head.context_archive_seq == 0 && (ends_run || !head.has_previous_completion)
            }
            Self::Boundary => {
                head.context_archive_seq == 0
                    && !head.has_previous_completion
                    && head.context_used.is_some()
            }
        }
    }
}

fn boundary_rows(rows: &[PreparedRow]) -> bool {
    rows.iter().all(|row| {
        matches!(
            row.kind,
            RunRowKind::ToolsResolved | RunRowKind::BoundaryNotice
        )
    })
}

impl PreparedRunCommit {
    // The fold rejects any rows after RunEnded. A wait alone does not declare
    // suspension: only releasing_lease() binds that decision to the digest.
    pub(crate) fn tail(&self) -> CommitTail {
        if self.release_lease {
            CommitTail::Suspend
        } else if self.rows.last().is_some_and(|row| row.kind == RunRowKind::RunEnded) {
            CommitTail::EndRun
        } else {
            CommitTail::Continue
        }
    }

    pub(crate) fn retired_hook_run(&self) -> Option<&str> {
        self.tail().ends_run().then_some(self.run_id.as_str())
    }

    /// CP-13: a successful terminal commit must not strand a manual compaction.
    pub(crate) fn completes_run(&self) -> bool {
        self.rows
            .iter()
            .any(|row| row.kind == RunRowKind::RunEnded && row.content["outcome"] == "completed")
    }

    /// The Runtime asks to close a successful text-only reply in the batch
    /// that records it.
    pub(crate) fn closes_text_step(&self) -> bool {
        let rows = match self.rows.as_slice() {
            [started, rest @ ..] if started.kind == RunRowKind::StepStarted => rest,
            rows => rows,
        };
        let [model, step, terminal] = rows else {
            return false;
        };
        model.kind == RunRowKind::ModelCall
            && model.content["outcome"] == "completed"
            && model.content["message"]["content"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
            && model.content["message"]["tool_calls"]
                .as_array()
                .is_some_and(Vec::is_empty)
            && step.kind == RunRowKind::StepEnded
            && step.content["outcome"] == "completed"
            && terminal.kind == RunRowKind::RunEnded
            && terminal.content["outcome"] == "completed"
            && terminal.content["stop_reason"]["kind"] == "model_completed"
    }

    fn tool_checkpoint_rows(&self) -> bool {
        let mut tool = false;
        for row in &self.rows {
            match row.kind {
                RunRowKind::ToolDispatched | RunRowKind::ToolEnded => tool = true,
                RunRowKind::StepStarted
                | RunRowKind::ModelCall
                | RunRowKind::StepEnded
                | RunRowKind::RunEnded => {}
                _ => return false,
            }
        }
        tool
    }

    /// The locked-head path can prefetch boundary fields, but a stand-alone
    /// reply still needs the compaction fallback. A delivery changes other docs.
    pub(crate) fn observation_capture(&self, delivery: bool) -> Option<ObservationCapture> {
        if self.closes_text_step() {
            return Some(ObservationCapture::TextClose);
        }
        if delivery {
            return None;
        }
        if boundary_rows(&self.rows) {
            return Some(ObservationCapture::Boundary);
        }
        let ends_run = self.tail().ends_run();
        (self.tool_checkpoint_rows() && (!ends_run || self.completes_run()))
            .then_some(ObservationCapture::Tools { ends_run })
    }

    /// SA-04. Even an empty answer replaces the stored candidate.
    pub(crate) fn needs_prior_answer(&self) -> bool {
        self.tail().ends_run() && !self.rows.iter().any(|row| row.subagent_answer().is_some())
    }

    /// R-06. A main-agent batch may hand its public cards to the observation
    /// publisher when it is a complete, non-blocking tool checkpoint. The
    /// provider supplies the actual SQL rows; this method owns the business
    /// classification so adapters do not invent different publication gates.
    pub(crate) fn direct_observation_candidate(&self, delivery: bool) -> bool {
        if delivery {
            return false;
        }
        if self.closes_text_step() {
            return true;
        }
        if !self.tool_checkpoint_rows() {
            let [start, model, end] = self.rows.as_slice() else {
                return false;
            };
            return start.kind == RunRowKind::StepStarted
                && model.kind == RunRowKind::ModelCall
                && model
                    .content
                    .get("message")
                    .and_then(Value::as_object)
                    .and_then(|message| message.get("tool_calls"))
                    .is_none_or(|calls| {
                        calls.is_null() || calls.as_array().is_some_and(Vec::is_empty)
                    })
                && end.kind == RunRowKind::StepEnded
                && end.content.get("outcome").and_then(Value::as_str) == Some("completed");
        }
        self.rows
            .iter()
            .filter(|row| row.kind == RunRowKind::ToolDispatched)
            .all(|row| row.content.get("allow_basis").is_some())
    }

    /// CP-13 uses the same gate for the fast text close and the ordinary completed terminal.
    pub(crate) fn checks_manual_compaction(&self) -> bool {
        self.closes_text_step() || self.completes_run()
    }

    /// T-10: only a locked, open step needs a derived end. The fold still
    /// rejects unfinished tools. Replay checks the recorded batch, not the
    /// current open pointer (which a successful close has already cleared).
    pub(crate) fn fresh_step_end(
        &self,
        open_model_seq: Option<u64>,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<Option<PreparedRow>, StoreError> {
        if open_model_seq.is_none() {
            return Ok(None);
        }
        self.failed_step_end(delivery)
    }

    /// A terminal-only failure can close an already executed step. The derived
    /// step end is deterministic so the original request can replay both facts.
    /// Its key lives in the Store-owned namespace, which no caller can submit
    /// under, so a caller's own explicit `[StepEnded, RunEnded]` batch can never
    /// share the synthesized shape even when both end in the same terminal key.
    fn failed_step_end(
        &self,
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<Option<PreparedRow>, StoreError> {
        let ([terminal], None) = (self.rows.as_slice(), delivery) else {
            return Ok(None);
        };
        if terminal.kind != RunRowKind::RunEnded || terminal.content["outcome"] != "failed" {
            return Ok(None);
        }
        let source_key = format!(
            "{SYNTHETIC_ROW_SOURCE}failure-step-end:{:x}",
            Sha256::digest(terminal.source_key.as_bytes()),
        );
        // The key is a fixed prefix plus 64 hex characters, so it is always a
        // valid identifier; the check only guards the invariant `synthetic` relies on.
        if !valid_identifier(&source_key) {
            return Err(StoreError::InconsistentState);
        }
        let content = Map::from_iter([("outcome".into(), Value::String("failed".into()))]);
        Ok(Some(PreparedRow::synthetic(
            RunRowKind::StepEnded,
            source_key,
            content,
        )))
    }

    pub(crate) fn terminal_confirmation(request: RunCommit<'_>) -> Result<Self, StoreError> {
        if !request
            .rows
            .last()
            .is_some_and(|row| row.kind == RunRowKind::RunEnded)
        {
            return Err(StoreError::RequestConflict);
        }
        Self::try_from(request)
    }
}

impl TryFrom<RunCommit<'_>> for PreparedRunCommit {
    type Error = StoreError;

    fn try_from(request: RunCommit<'_>) -> Result<Self, StoreError> {
        if request
            .rows
            .iter()
            .any(|row| matches!(row.kind, RunRowKind::ApprovalEnded | RunRowKind::WaitEnded))
        {
            // C-09 and D-04. A resolve/stop transaction owns these rows.
            return Err(StoreError::RequestConflict);
        }
        Self::with_block_ends(request)
    }
}

impl PreparedRunCommit {
    pub(crate) fn with_block_ends(request: RunCommit<'_>) -> Result<Self, StoreError> {
        if ![
            request.product_id,
            request.session_id,
            request.agent_id,
            request.run_id,
        ]
        .into_iter()
        .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        if request.rows.is_empty() {
            return Err(StoreError::RequestConflict);
        }
        let mut keys = HashSet::with_capacity(request.rows.len());
        let mut rows = Vec::with_capacity(request.rows.len());
        for row in request.rows {
            if !keys.insert(&row.source_key) {
                return Err(StoreError::RequestConflict);
            }
            rows.push(PreparedRow::try_from(row)?);
        }
        Ok(Self {
            product_id: request.product_id.to_owned(),
            session_id: request.session_id.to_owned(),
            agent_id: request.agent_id.to_owned(),
            run_id: request.run_id.to_owned(),
            lease: request.lease.clone(),
            expected: request.expected,
            rows,
            release_lease: false,
        })
    }

    pub(crate) fn releasing_lease(mut self) -> Result<Self, StoreError> {
        let last = self.rows.last_mut().ok_or(StoreError::RequestConflict)?;
        if last.kind != RunRowKind::WaitStarted || last.content["awaiting"] != "inbox" {
            return Err(StoreError::RequestConflict);
        }
        // Bind the producer's release decision to the exact durable batch.
        // Rebuilding the digest from archived rows preserves this distinction.
        last.content["lease_released"] = Value::Bool(true);
        last.content.sort_all_objects();
        last.serialized = last.content.to_string();
        last.digest = content_digest(&last.serialized);
        self.release_lease = true;
        Ok(self)
    }
}

impl TryFrom<&RunCommitRow> for PreparedRow {
    type Error = StoreError;

    /// A caller's draft. The Store-owned namespace is refused here, so a
    /// derived row can never be told apart from a submitted one by its key
    /// alone being equal; only `synthetic` mints keys under it.
    fn try_from(row: &RunCommitRow) -> Result<Self, StoreError> {
        if !valid_identifier(&row.source_key) {
            return Err(StoreError::InvalidIdentity);
        }
        if row.source_key.starts_with(SYNTHETIC_ROW_SOURCE) {
            return Err(StoreError::InvalidIdentity);
        }
        if row.kind == RunRowKind::RunEnded && row.content.contains_key("usage") {
            return Err(StoreError::RequestConflict);
        }
        if row.kind == RunRowKind::WaitStarted && row.content.contains_key("lease_released") {
            // Only the typed parking entry may declare credential release.
            return Err(StoreError::RequestConflict);
        }
        if row.kind == RunRowKind::ToolDispatched && row.content.contains_key("child_agent_id") {
            // The typed delivery path derives this from the same call and inserts
            // it alongside the outbox. Ordinary drafts cannot declare a child.
            return Err(StoreError::RequestConflict);
        }
        Ok(Self::build(
            row.kind,
            row.source_key.clone(),
            row.content.clone(),
        ))
    }
}

impl PreparedRow {
    /// A row the Store derives inside a commit. Its key must sit in the
    /// Store-owned namespace, which `try_from` refuses to callers.
    fn synthetic(kind: RunRowKind, source_key: String, content: Map<String, Value>) -> Self {
        debug_assert!(source_key.starts_with(SYNTHETIC_ROW_SOURCE));
        Self::build(kind, source_key, content)
    }

    fn build(kind: RunRowKind, source_key: String, content: Map<String, Value>) -> Self {
        let mut content = Value::Object(content);
        content.sort_all_objects();
        let serialized = content.to_string();
        let interrupted_context = if kind == RunRowKind::ModelCall {
            super::stop::partial::project_interrupted_model_context(&content)
        } else {
            None
        };
        Self {
            kind,
            source_key,
            digest: content_digest(&serialized),
            content,
            serialized,
            interrupted_context,
        }
    }
}

/// Decode only the declared fields needed to enforce the submission boundaries.
/// Message projection is structural: the Runtime-produced object passes through as-is.
pub(crate) enum RowDeclaration<'a> {
    ToolsResolved(super::ToolSourceBatch),
    BoundaryNotice {
        messages: &'a [Value],
        tool_state_update: Option<&'a Map<String, Value>>,
    },
    StepStarted,
    ModelCall {
        outcome: ModelCallOutcome,
        reply: Option<&'a Value>,
        calls: Vec<&'a str>,
    },
    BlockStarted {
        block_id: &'a str,
        call_id: &'a str,
        start: Box<super::BlockStart>,
    },
    HookRewrite {
        call_id: &'a str,
        hook_id: &'a str,
        arguments: &'a Value,
        /// HK-04, HK-15: the state replacement the same answer carries.
        state: Option<&'a Value>,
    },
    /// HK-15: any other adopted answer. `state` is the replacement it carries
    /// (an object) or its clear (`null`); `None` when the answer brought no
    /// state update. A `pass` always has one — the contract requires it.
    HookState {
        hook_id: &'a str,
        state: Option<&'a Value>,
    },
    BlockEnded {
        block_id: &'a str,
        call_id: &'a str,
        end: super::BlockEnd,
    },
    ToolDispatched {
        call_id: &'a str,
    },
    ToolEnded {
        call_id: &'a str,
        outcome: &'a str,
        interruption: Option<&'a str>,
        message: &'a Value,
        background_process: Option<BackgroundProcessDeclaration<'a>>,
        tool_state_update: Option<&'a Map<String, Value>>,
        anywhere_mcp_state: Option<(&'a str, &'a Value)>,
        workspaces: Option<super::workspace::WorkspaceState>,
    },
    StepEnded {
        outcome: &'a str,
    },
    RunEnded {
        outcome: &'a str,
        stop_reason: &'a Value,
        message: Option<&'a Value>,
    },
}

impl<'a> RowDeclaration<'a> {
    pub(crate) fn decode(kind: RunRowKind, content: &'a Value) -> Result<Self, StoreError> {
        let fields = content.as_object().ok_or(StoreError::RequestConflict)?;
        if !matches!(kind, RunRowKind::ToolEnded | RunRowKind::BoundaryNotice)
            && fields.contains_key("tool_state_update")
        {
            return Err(StoreError::RequestConflict);
        }
        // `state` belongs to the rows whose contract declares it: the
        // anywhere-mcp end state of a tool result (V-19) and, since HK-15, a
        // synchronous hook answer's own state replacement. Each branch checks
        // its declared shape.
        if !matches!(kind, RunRowKind::ToolEnded | RunRowKind::HookApplied)
            && fields.contains_key("state")
        {
            return Err(StoreError::RequestConflict);
        }
        let field = |name| fields.get(name).ok_or(StoreError::RequestConflict);
        let string = |name| field(name)?.as_str().ok_or(StoreError::RequestConflict);
        let object = |name| field(name).and_then(require_object);
        let opt_message = || fields.get("message").map(require_object).transpose();
        let call_id = || checked_id(field("call_id")?);
        match kind {
            RunRowKind::ToolsResolved => {
                super::ToolSourceBatch::decode(content).map(Self::ToolsResolved)
            }
            RunRowKind::BoundaryNotice => {
                if string("kind")? != "system_notice"
                    || !BOUNDARY_SOURCES.contains(&string("source")?)
                    || string("title")?.trim().is_empty()
                    || fields.keys().any(|key| {
                        !matches!(
                            key.as_str(),
                            "kind" | "source" | "title" | "messages" | "tool_state_update"
                        )
                    })
                {
                    return Err(StoreError::RequestConflict);
                }
                let messages = field("messages")?
                    .as_array()
                    .filter(|messages| !messages.is_empty())
                    .ok_or(StoreError::RequestConflict)?;
                if messages.iter().any(|message| {
                    message["role"] != "system-reminder"
                        || !message["kind"].as_str().is_some_and(valid_identifier)
                        || !message["title"]
                            .as_str()
                            .is_some_and(|title| !title.trim().is_empty())
                        || !message["content"].is_string()
                }) {
                    return Err(StoreError::RequestConflict);
                }
                let tool_state_update =
                    super::tool_state::declared_update(fields.get("tool_state_update"))?;
                Ok(Self::BoundaryNotice {
                    messages,
                    tool_state_update,
                })
            }
            RunRowKind::StepStarted if fields.is_empty() => Ok(Self::StepStarted),
            RunRowKind::ModelCall => {
                let attempts = field("attempts")?
                    .as_u64()
                    .filter(|n| *n > 0)
                    .ok_or(StoreError::RequestConflict)?;
                let outcome = string("outcome")?;
                let retries = field("retries")?
                    .as_array()
                    .ok_or(StoreError::RequestConflict)?;
                // S-05 knows the live attempt number, but may have no retry facts.
                let missing_retry_facts = outcome == "interrupted" && retries.is_empty();
                if (!missing_retry_facts && u64::try_from(retries.len()).ok() != Some(attempts - 1))
                    || retries.iter().any(|retry| {
                        !matches!(retry["failure_kind"].as_str(), Some("retryable" | "fatal"))
                            || retry["reason"].as_str().is_none()
                            || retry["retry_after_ms"].as_u64().is_none()
                    })
                {
                    return Err(StoreError::RequestConflict);
                }
                match (outcome, opt_message()?) {
                    ("completed", Some(reply)) => {
                        let mut seen = HashSet::new();
                        let calls = reply["tool_calls"]
                            .as_array()
                            .ok_or(StoreError::RequestConflict)?;
                        let calls = calls
                            .iter()
                            .map(|call| {
                                let id = checked_id(&call["id"])?;
                                if !seen.insert(id) {
                                    return Err(StoreError::RequestConflict);
                                }
                                Ok(id)
                            })
                            .collect::<Result<_, _>>()?;
                        Ok(Self::ModelCall {
                            outcome: ModelCallOutcome::Completed,
                            reply: Some(reply),
                            calls,
                        })
                    }
                    ("failed", None) => Ok(Self::ModelCall {
                        outcome: ModelCallOutcome::Failed,
                        reply: None,
                        calls: Vec::new(),
                    }),
                    ("interrupted", Some(reply)) => {
                        reject_fields(fields, &["transport", "usage", "failure_kind", "reason"])?;
                        reject_fields(
                            reply.as_object().ok_or(StoreError::RequestConflict)?,
                            &["system_reminders", "continuation", "context_identity"],
                        )?;
                        if super::stop::partial::declared_initiator(content).is_none()
                            || reply["role"] != "assistant"
                            || reply["finished_reason"] != "interrupted"
                            || reply["content"].as_str().is_none()
                            || reply["reasoning"].as_str().is_none()
                            || !reply["tool_calls"].as_array().is_some_and(Vec::is_empty)
                            || !reply["usage"].is_null()
                        {
                            return Err(StoreError::RequestConflict);
                        }
                        Ok(Self::ModelCall {
                            outcome: ModelCallOutcome::Interrupted,
                            reply: Some(reply),
                            calls: Vec::new(),
                        })
                    }
                    _ => Err(StoreError::RequestConflict),
                }
            }
            RunRowKind::HookApplied => {
                let hook_event = string("hook_event")?;
                let action = string("action")?;
                checked_id(field("event_id")?)?;
                let hook_id = checked_id(field("hook_id")?)?;
                // HK-15: the state replacement was validated against the
                // writer's `state_writes` declaration before adoption; the
                // commit gate only checks the row's declared shape.
                let state = fields.get("state");
                if state.is_some_and(|value| !value.is_object() && !value.is_null()) {
                    return Err(StoreError::RequestConflict);
                }
                // The extra fields of the `hook.applied` contract (order=8)
                // per event × action: (allowed, required). BASE is the four
                // fields every row carries. `pass` is written only when it
                // carries a state update, so `state` is required there; every
                // other action carries it optionally.
                const BASE: &[&str] = &["hook_id", "hook_event", "event_id", "action"];
                let (allowed, required): (&[&str], &[&str]) = match (hook_event, action) {
                    ("step_boundary", "pass") => {
                        (&["boundary_id", "state"], &["boundary_id", "state"])
                    }
                    ("step_boundary", "inject") => (
                        &["boundary_id", "title", "text", "state"],
                        &["boundary_id", "title", "text"],
                    ),
                    ("pre_tool", "pass") | ("approval", "pass") => {
                        (&["call_id", "state"], &["call_id", "state"])
                    }
                    // CF-30: a rewrite restates model output (the replacement
                    // arguments the device executes) and keeps it verbatim. It
                    // carries no public copy: `public_output` is not among the
                    // allowed fields, so a row that brings one is refused here.
                    // The masked card is made from `arguments` at projection.
                    ("pre_tool", "rewrite") => (
                        &["call_id", "arguments", "state"],
                        &["call_id", "arguments"],
                    ),
                    ("pre_tool", "deny") | ("approval", "deny") | ("approval", "allow") => {
                        (&["call_id", "state"], &["call_id"])
                    }
                    ("pre_compact", "pass") => {
                        (&["operation_id", "state"], &["operation_id", "state"])
                    }
                    ("pre_compact", "inject") => (
                        &["operation_id", "text", "state"],
                        &["operation_id", "text"],
                    ),
                    ("stop", "pass") => (&["state"], &["state"]),
                    ("stop", "veto") => (&["text", "state"], &["text"]),
                    _ => return Err(StoreError::RequestConflict),
                };
                if fields.len() < BASE.len() + required.len()
                    || fields.len() > BASE.len() + allowed.len()
                    || required.iter().any(|key| !fields.contains_key(*key))
                    || fields.keys().any(|key| {
                        !BASE.contains(&key.as_str()) && !allowed.contains(&key.as_str())
                    })
                {
                    return Err(StoreError::RequestConflict);
                }
                // Declared field types: identifiers, free strings, one object.
                for name in ["boundary_id", "operation_id", "call_id"] {
                    if fields
                        .get(name)
                        .is_some_and(|value| !valid_identifier(value.as_str().unwrap_or_default()))
                    {
                        return Err(StoreError::RequestConflict);
                    }
                }
                if ["title", "text"]
                    .iter()
                    .any(|name| fields.get(*name).is_some_and(|value| !value.is_string()))
                {
                    return Err(StoreError::RequestConflict);
                }
                if hook_event == "pre_tool" && action == "rewrite" {
                    let arguments = object("arguments")?;
                    // CF-30: the public card is masked at projection with the
                    // step's replacer; the row carries no public copy, and the
                    // decoded rewrite keeps the original arguments the device
                    // executes.
                    return Ok(Self::HookRewrite {
                        call_id: call_id()?,
                        hook_id,
                        arguments,
                        state,
                    });
                }
                // Only a `pass` row exists solely to carry a state update
                // (HK-10: without one the whole row is omitted). Every other
                // action is committed for its own effect and carries a state
                // update optionally.
                Ok(Self::HookState { hook_id, state })
            }
            RunRowKind::ApprovalStarted | RunRowKind::WaitStarted => {
                let (block_id, call_id, start) =
                    super::blocking::facts::decode_start(kind, content)?;
                Ok(Self::BlockStarted {
                    block_id,
                    call_id,
                    start: Box::new(start),
                })
            }
            RunRowKind::ApprovalEnded | RunRowKind::WaitEnded => {
                let (block_id, call_id, end) = super::blocking::facts::decode_end(kind, content)?;
                Ok(Self::BlockEnded {
                    block_id,
                    call_id,
                    end,
                })
            }
            RunRowKind::ToolDispatched => {
                if fields.get("dispatched_at").is_some_and(|value| {
                    !value
                        .as_f64()
                        .is_some_and(|time| time.is_finite() && time > 0.0)
                }) {
                    return Err(StoreError::RequestConflict);
                }
                if let Some(block_id) = fields.get("block_id") {
                    checked_id(block_id)?;
                    if fields.keys().any(|key| {
                        !matches!(
                            key.as_str(),
                            "call_id" | "block_id" | "child_agent_id" | "dispatched_at"
                        )
                    }) {
                        return Err(StoreError::RequestConflict);
                    }
                } else {
                    if let Some(source) = fields.get("arguments_source") {
                        let valid = source == "model_call"
                            || source.as_object().is_some_and(|source| {
                                source.len() == 1
                                    && source.get("hook_seq").and_then(Value::as_u64).is_some_and(
                                        |seq| (1..=9_007_199_254_740_991).contains(&seq),
                                    )
                            });
                        if !valid || fields.contains_key("arguments") {
                            return Err(StoreError::RequestConflict);
                        }
                        checked_id(field("name")?)?;
                    } else {
                        object("arguments")?;
                    }
                    object("allow_basis")?;
                }
                if let Some(child) = fields.get("child_agent_id") {
                    checked_id(child)?;
                }
                Ok(Self::ToolDispatched {
                    call_id: call_id()?,
                })
            }
            RunRowKind::ToolEnded => {
                reject_fields(fields, &["child_agent_id"])?;
                let call_id = call_id()?;
                let message = object("message")?;
                if message["tool_call_id"].as_str() != Some(call_id) {
                    return Err(StoreError::RequestConflict);
                }
                let outcome = string("outcome")?;
                let batch = fields.get("file_changes");
                let changes = match batch {
                    Some(Value::Array(items))
                        if ((1..=32).contains(&items.len())
                            || (items.len() == 33 && items.windows(2).any(|pair| {
                                pair[0]["outcome"] == "completed"
                                    && matches!(pair[0]["change"].as_str(), Some("created" | "modified"))
                                    && pair[1]["change"] == "deleted"
                                    && matches!(pair[1]["outcome"].as_str(), Some("failed" | "interrupted"))
                            })))
                            && !fields.contains_key("file_change") =>
                    {
                        items.as_slice()
                    }
                    Some(_) => return Err(StoreError::RequestConflict),
                    None => fields
                        .get("file_change")
                        .map(std::slice::from_ref)
                        .unwrap_or_default(),
                };
                let mut patch_bytes = 0;
                let mut stopped = false;
                for declaration in changes {
                    // TL-16: only a completed write declares the change, and the
                    // uncalculated-diff form keeps null counts with an empty patch.
                    let declaration = declaration.as_object().ok_or(StoreError::RequestConflict)?;
                    let change = declaration.get("change").and_then(Value::as_str);
                    let added = declaration.get("added").and_then(Value::as_i64);
                    let removed = declaration.get("removed").and_then(Value::as_i64);
                    let path = declaration.get("path").and_then(Value::as_str);
                    let patch = declaration.get("patch").and_then(Value::as_str);
                    let truncated = declaration.get("patch_truncated").and_then(Value::as_bool);
                    let declared_id = declaration.get("device_id");
                    let counts = |value: Option<i64>| value.is_none_or(|count| count >= 0);
                    patch_bytes += patch.map_or(0, str::len);
                    let item_status = declaration.get("outcome").and_then(Value::as_str);
                    let moved = batch.is_some() && change == Some("moved");
                    let valid_state = if batch.is_some() {
                        // A batch has one confirmed prefix, at most one failure, then only skipped files.
                        let edit_failure = declaration.get("edit_outcome");
                        if edit_failure.is_some()
                            && !(moved
                                && item_status == Some("completed")
                                && matches!(
                                    edit_failure.and_then(Value::as_str),
                                    Some("failed" | "interrupted")
                                ))
                        {
                            return Err(StoreError::RequestConflict);
                        }
                        let valid = match (
                            stopped,
                            edit_failure.and_then(Value::as_str).or(item_status),
                        ) {
                            (false, Some("completed")) | (true, Some("skipped")) => true,
                            (false, Some(state @ ("failed" | "interrupted")))
                                if state == outcome =>
                            {
                                stopped = true;
                                true
                            }
                            _ => false,
                        };
                        valid
                            && (item_status == Some("completed")
                                || (added.is_none() && removed.is_none()))
                    } else {
                        outcome == "completed"
                    };
                    if !valid_state
                        || patch_bytes > 262144
                        || moved != declaration.contains_key("from_path")
                        || (moved
                            && declaration["from_path"].as_str().is_none_or(|p| {
                                p.is_empty() || p.len() > 65536 || p.contains('\0')
                            }))
                        || !declaration.keys().all(|key| {
                            if batch.is_some()
                                && matches!(key.as_str(), "outcome" | "from_path" | "edit_outcome")
                            {
                                return true;
                            }
                            matches!(
                                key.as_str(),
                                "path"
                                    | "device_id"
                                    | "uri"
                                    | "change"
                                    | "added"
                                    | "removed"
                                    | "patch"
                                    | "patch_truncated"
                            )
                        })
                        || !(moved || matches!(change, Some("created" | "modified" | "deleted")))
                        || path.is_none_or(|path| {
                            path.is_empty() || path.len() > 65536 || path.contains('\0')
                        })
                        || patch.is_none_or(|patch| patch.len() > 262144)
                        || truncated.is_none()
                        || declaration.get("uri").is_some_and(|uri| {
                            let text = uri.as_str().unwrap_or_default();
                            let reference = text
                                .strip_prefix("file://")
                                .and_then(|value| value.split_once('/'));
                            !reference.zip(path).is_some_and(|((device, _), path)| {
                                crate::resource_locator::device_file_uri(device, path).as_deref()
                                    == Some(text)
                            })
                        })
                        || declared_id.is_some_and(|value| value.as_str().is_none_or(str::is_empty))
                        || added.is_some() != removed.is_some()
                        || !counts(added)
                        || !counts(removed)
                        || ((added.is_none() || removed.is_none())
                            && (patch != Some("") || truncated != Some(true)))
                    {
                        return Err(StoreError::RequestConflict);
                    }
                }
                if batch.is_some() && !stopped && outcome != "completed" {
                    return Err(StoreError::RequestConflict);
                }
                let workspaces = fields
                    .get("workspaces")
                    .map(|value| {
                        if outcome != "completed" {
                            return Err(StoreError::RequestConflict);
                        }
                        super::workspace::WorkspaceState::decode(value)
                    })
                    .transpose()?;
                let tool_state_update =
                    super::tool_state::tool_end_update(fields.get("tool_state_update"), outcome)?;
                let anywhere_mcp_state = fields
                    .get("state")
                    .map(|state| {
                        super::tool_state::anywhere_mcp_end_state(
                            state,
                            outcome,
                            message,
                            tool_state_update.is_some(),
                        )
                    })
                    .transpose()?;
                let interruption = fields
                    .get("interruption")
                    .map(|value| value.as_str().ok_or(StoreError::RequestConflict))
                    .transpose()?;
                let background_process = fields
                    .get("background_process")
                    .map(|value| BackgroundProcessDeclaration::decode(value, outcome))
                    .transpose()?;
                match (outcome, interruption) {
                    ("completed" | "failed" | "denied", None)
                    | ("interrupted", Some("unknown" | "not_started")) => Ok(Self::ToolEnded {
                        call_id,
                        outcome,
                        interruption,
                        message,
                        background_process,
                        tool_state_update,
                        anywhere_mcp_state,
                        workspaces,
                    }),
                    _ => Err(StoreError::RequestConflict),
                }
            }
            RunRowKind::StepEnded => match string("outcome")? {
                outcome @ ("completed" | "failed" | "interrupted") => {
                    Ok(Self::StepEnded { outcome })
                }
                _ => Err(StoreError::RequestConflict),
            },
            RunRowKind::RunEnded => {
                let outcome = string("outcome")?;
                let stop_reason = object("stop_reason")?;
                let message = opt_message()?;
                if stop_reason["text"].as_str().is_none() {
                    return Err(StoreError::RequestConflict);
                }
                match (outcome, stop_reason["kind"].as_str(), message) {
                    ("completed", Some("model_completed" | "compaction_done"), None)
                    | ("completed", Some("max_steps_reached" | "max_wall_s_reached"), Some(_))
                    | ("failed", Some("failed"), Some(_))
                    | ("interrupted", Some("user_stopped" | "parent_stopped"), Some(_)) => {
                        Ok(Self::RunEnded {
                            outcome,
                            stop_reason,
                            message,
                        })
                    }
                    _ => Err(StoreError::RequestConflict),
                }
            }
            _ => Err(StoreError::RequestConflict),
        }
    }
}

fn checked_id(value: &Value) -> Result<&str, StoreError> {
    value
        .as_str()
        .filter(|id| valid_identifier(id))
        .ok_or(StoreError::RequestConflict)
}

fn require_object(value: &Value) -> Result<&Value, StoreError> {
    if value.is_object() {
        Ok(value)
    } else {
        Err(StoreError::RequestConflict)
    }
}

fn reject_fields(fields: &Map<String, Value>, unsupported: &[&str]) -> Result<(), StoreError> {
    if unsupported.iter().any(|field| fields.contains_key(*field)) {
        Err(StoreError::RequestConflict)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod workspace_declaration_tests {
    use super::*;

    #[test]
    fn only_a_split_move_failure_can_use_the_extra_patch_receipt() {
        let skipped = serde_json::json!({"outcome":"skipped", "change":"created", "path":"a",
            "added":null, "removed":null, "patch":"", "patch_truncated":true});
        let mut content = serde_json::json!({"call_id":"patch", "outcome":"failed",
            "message":{"tool_call_id":"patch", "tool_name":"apply_patch"},
            "file_changes":vec![skipped; 33]});
        content["file_changes"][0]["outcome"] = Value::from("completed");
        content["file_changes"][1]["outcome"] = Value::from("failed");
        content["file_changes"][1]["path"] = Value::from("b");
        assert!(RowDeclaration::decode(RunRowKind::ToolEnded, &content).is_err());
        content["file_changes"][1]["change"] = Value::from("deleted");
        assert!(RowDeclaration::decode(RunRowKind::ToolEnded, &content).is_ok());
        content["file_changes"][2]["outcome"] = Value::from("completed");
        assert!(RowDeclaration::decode(RunRowKind::ToolEnded, &content).is_err());
    }

    #[test]
    fn workspace_completed_tool_can_declare_updated_location() {
        let content = serde_json::json!({
            "call_id":"switch", "outcome":"completed",
            "message":{"tool_call_id":"switch","tool_name":"SwitchWorkspace"},
            "workspaces":{"current_workspace_id":"second","list":[{"id":"second","cwd":"/new"}]}
        });
        assert!(RowDeclaration::decode(RunRowKind::ToolEnded, &content).is_ok());
    }

    #[test]
    fn anywhere_mcp_state_requires_a_completed_tool_and_an_unambiguous_update() {
        let mut content = serde_json::json!({
            "call_id": "read",
            "outcome": "completed",
            "message": {"tool_call_id": "read", "tool_name": "source.tool"},
            "state": {"cursor": null},
        });
        for invalid in [
            serde_json::json!({"state": [1]}),
            serde_json::json!({"outcome": "failed"}),
            serde_json::json!({"tool_state_update": {"source.tool": "legacy"}}),
        ] {
            let mut draft = content.clone();
            draft
                .as_object_mut()
                .unwrap()
                .extend(invalid.as_object().unwrap().clone());
            assert!(matches!(
                RowDeclaration::decode(RunRowKind::ToolEnded, &draft),
                Err(StoreError::RequestConflict)
            ));
        }
        content.as_object_mut().unwrap().remove("state");
        content["tool_state_update"] = serde_json::json!({"anywhere-mcp:source.tool": "legacy"});
        assert!(matches!(
            RowDeclaration::decode(RunRowKind::ToolEnded, &content),
            Err(StoreError::RequestConflict)
        ));
    }
}

/// HK-04, HK-08, HK-15: the commit gate accepts exactly the `hook.applied`
/// shapes the Journal contract declares (order=8) — five events, each with its
/// own actions and required fields — and refuses every other field set.
#[cfg(test)]
mod hook_applied_shape_tests {
    use serde_json::{Map, Value, json};

    use super::*;

    const EVENTS: [&str; 5] = [
        "step_boundary",
        "pre_tool",
        "approval",
        "pre_compact",
        "stop",
    ];

    fn decode(content: &Value) -> Result<RowDeclaration<'_>, StoreError> {
        RowDeclaration::decode(RunRowKind::HookApplied, content)
    }

    fn refused(content: &Value) {
        assert!(
            matches!(decode(content), Err(StoreError::RequestConflict)),
            "must be refused: {content}"
        );
    }

    fn accepted(content: &Value) -> RowDeclaration<'_> {
        decode(content).unwrap_or_else(|error| panic!("must be accepted: {content}: {error:?}"))
    }

    fn base(event: &str, action: &str) -> Map<String, Value> {
        json!({
            "hook_id": "tracker",
            "hook_event": event,
            "event_id": "evt-1",
            "action": action,
        })
        .as_object()
        .unwrap()
        .clone()
    }

    /// Every legal shape, as the contract's field table declares it.
    fn legal_shapes() -> Vec<(&'static str, Map<String, Value>)> {
        vec![
            ("step_boundary pass", {
                let mut row = base("step_boundary", "pass");
                row.insert("boundary_id".into(), json!("exec_start"));
                row.insert("state".into(), json!({"project_revision": "rev-12"}));
                row
            }),
            ("step_boundary inject", {
                let mut row = base("step_boundary", "inject");
                row.insert("boundary_id".into(), json!("step:3"));
                row.insert("title".into(), json!("项目提示"));
                row.insert("text".into(), json!("项目已更新到 rev-13。"));
                row
            }),
            ("step_boundary inject + state", {
                let mut row = base("step_boundary", "inject");
                row.insert("boundary_id".into(), json!("step:3"));
                row.insert("title".into(), json!("项目提示"));
                row.insert("text".into(), json!("项目已更新到 rev-13。"));
                row.insert("state".into(), json!({"project_revision": "rev-13"}));
                row
            }),
            ("pre_tool pass", {
                let mut row = base("pre_tool", "pass");
                row.insert("call_id".into(), json!("call-1"));
                row.insert("state".into(), json!({"denied_count": 0}));
                row
            }),
            ("pre_tool rewrite", {
                let mut row = base("pre_tool", "rewrite");
                row.insert("call_id".into(), json!("call-1"));
                row.insert("arguments".into(), json!({"path": "/a"}));
                row
            }),
            ("pre_tool rewrite + state", {
                let mut row = base("pre_tool", "rewrite");
                row.insert("call_id".into(), json!("call-1"));
                row.insert("arguments".into(), json!({"path": "/a"}));
                row.insert("state".into(), json!({"denied_count": 0}));
                row
            }),
            ("pre_tool deny", {
                let mut row = base("pre_tool", "deny");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("approval pass", {
                let mut row = base("approval", "pass");
                row.insert("call_id".into(), json!("call-1"));
                row.insert("state".into(), json!({"asked": 1}));
                row
            }),
            ("approval allow", {
                let mut row = base("approval", "allow");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("approval deny", {
                let mut row = base("approval", "deny");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("approval allow + state", {
                let mut row = base("approval", "allow");
                row.insert("call_id".into(), json!("call-1"));
                row.insert("state".into(), Value::Null);
                row
            }),
            ("pre_compact pass", {
                let mut row = base("pre_compact", "pass");
                row.insert("operation_id".into(), json!("op-1"));
                row.insert("state".into(), json!({"compactions": 1}));
                row
            }),
            ("pre_compact inject", {
                let mut row = base("pre_compact", "inject");
                row.insert("operation_id".into(), json!("op-1"));
                row.insert("text".into(), json!("保留项目代号。"));
                row
            }),
            ("pre_compact inject + state", {
                let mut row = base("pre_compact", "inject");
                row.insert("operation_id".into(), json!("op-1"));
                row.insert("text".into(), json!("保留项目代号。"));
                row.insert("state".into(), json!({"compactions": 2}));
                row
            }),
            ("stop pass", {
                let mut row = base("stop", "pass");
                row.insert("state".into(), Value::Null);
                row
            }),
            ("stop veto", {
                let mut row = base("stop", "veto");
                row.insert("text".into(), json!("还有未完成的检查。"));
                row
            }),
        ]
    }

    #[test]
    fn every_declared_shape_decodes_to_its_row_declaration() {
        for (name, row) in legal_shapes() {
            let content = Value::Object(row);
            let decoded = accepted(&content);
            let rewrite = content["hook_event"] == "pre_tool" && content["action"] == "rewrite";
            match (&decoded, rewrite) {
                // HK-04: an adopted rewrite names the call and its arguments.
                (
                    RowDeclaration::HookRewrite {
                        call_id,
                        hook_id,
                        arguments,
                        state,
                    },
                    true,
                ) => {
                    assert_eq!(*call_id, "call-1");
                    assert_eq!(*hook_id, "tracker");
                    assert_eq!(**arguments, content["arguments"]);
                    assert_eq!(*state, content.get("state"));
                }
                // HK-15: any other row carries its state replacement if it
                // brought one.
                (RowDeclaration::HookState { hook_id, state }, false) => {
                    assert_eq!(*hook_id, "tracker");
                    assert_eq!(*state, content.get("state"));
                }
                _ => panic!("{name}: decoded to the wrong row declaration"),
            }
        }
    }

    #[test]
    fn the_four_base_fields_are_required_and_typed() {
        // A row with no base field at all is not a hook answer.
        refused(&json!({}));
        for missing in ["hook_id", "hook_event", "event_id", "action"] {
            let mut row = base("stop", "veto");
            row.insert("text".into(), json!("继续。"));
            row.remove(missing);
            refused(&Value::Object(row));
        }
        for (field, value) in [
            ("hook_id", json!("")),
            ("hook_id", json!("bad\nid")),
            ("hook_id", json!(7)),
            ("event_id", json!("")),
            ("hook_event", json!("session_idle")),
            ("hook_event", json!("unknown_event")),
            ("action", json!("retry")),
            ("action", json!(null)),
        ] {
            let mut row = base("stop", "veto");
            row.insert("text".into(), json!("继续。"));
            row.insert(field.into(), value);
            refused(&Value::Object(row));
        }
    }

    #[test]
    fn no_event_pairs_with_an_action_the_contract_does_not_declare() {
        // Every event × action of the contract's vocabulary. A declared pair
        // with the fields it needs is accepted (the table test covers each
        // legal shape in full); the same event with another action, or the
        // same action with another event, is refused.
        let shape = |event: &str, action: &str| {
            let mut row = base(event, action);
            match (event, action) {
                ("step_boundary", "pass") => {
                    row.insert("boundary_id".into(), json!("exec_start"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("step_boundary", "inject") => {
                    row.insert("boundary_id".into(), json!("exec_start"));
                    row.insert("title".into(), json!("标题"));
                    row.insert("text".into(), json!("正文"));
                }
                ("pre_tool" | "approval", "pass") => {
                    row.insert("call_id".into(), json!("call-1"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("pre_tool", "rewrite") => {
                    row.insert("call_id".into(), json!("call-1"));
                    row.insert("arguments".into(), json!({}));
                }
                ("pre_tool" | "approval", "deny") | ("approval", "allow") => {
                    row.insert("call_id".into(), json!("call-1"));
                }
                ("pre_compact", "pass") => {
                    row.insert("operation_id".into(), json!("op-1"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("pre_compact", "inject") => {
                    row.insert("operation_id".into(), json!("op-1"));
                    row.insert("text".into(), json!("正文"));
                }
                ("stop", "pass") => {
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("stop", "veto") => {
                    row.insert("text".into(), json!("正文"));
                }
                // An undeclared pair: give it every field any action of this
                // event could need, so the pairing alone decides the outcome.
                ("step_boundary", _) => {
                    row.insert("boundary_id".into(), json!("exec_start"));
                    row.insert("title".into(), json!("标题"));
                    row.insert("text".into(), json!("正文"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("pre_tool" | "approval", _) => {
                    row.insert("call_id".into(), json!("call-1"));
                    row.insert("arguments".into(), json!({}));
                    row.insert("text".into(), json!("正文"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                ("pre_compact", _) => {
                    row.insert("operation_id".into(), json!("op-1"));
                    row.insert("text".into(), json!("正文"));
                    row.insert("state".into(), json!({"k": 1}));
                }
                _ => {
                    row.insert("text".into(), json!("正文"));
                    row.insert("state".into(), json!({"k": 1}));
                }
            }
            Value::Object(row)
        };
        let declared = |event: &str, action: &str| {
            matches!(
                (event, action),
                ("step_boundary", "pass" | "inject")
                    | ("pre_tool", "pass" | "rewrite" | "deny")
                    | ("approval", "pass" | "allow" | "deny")
                    | ("pre_compact", "pass" | "inject")
                    | ("stop", "pass" | "veto")
            )
        };
        let mut accepted_pairs = 0;
        for event in EVENTS {
            for action in ["pass", "inject", "rewrite", "allow", "deny", "veto"] {
                if declared(event, action) {
                    accepted(&shape(event, action));
                    accepted_pairs += 1;
                } else {
                    refused(&shape(event, action));
                }
            }
        }
        assert_eq!(
            accepted_pairs, 12,
            "the contract declares twelve event × action pairs"
        );
    }

    #[test]
    fn an_unknown_field_is_refused() {
        // A field outside the contract, on an otherwise legal row.
        let mut row = base("stop", "veto");
        row.insert("text".into(), json!("继续。"));
        row.insert("reason".into(), json!("not a hook.applied field"));
        refused(&Value::Object(row));
        // A field another action owns is unknown here: `title` belongs to a
        // step_boundary inject only, `arguments` to a pre_tool rewrite only.
        let mut row = base("pre_tool", "deny");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("title".into(), json!("标题"));
        refused(&Value::Object(row));
        let mut row = base("approval", "allow");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("arguments".into(), json!({}));
        refused(&Value::Object(row));
        // `text` is for inject and veto only.
        let mut row = base("approval", "pass");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("state".into(), json!({}));
        row.insert("text".into(), json!("正文"));
        refused(&Value::Object(row));
    }

    #[test]
    fn a_required_field_cannot_be_omitted() {
        let cases: [(&str, Map<String, Value>); 7] = [
            ("boundary_id", base("step_boundary", "pass")),
            ("boundary_id", {
                let mut row = base("step_boundary", "inject");
                row.insert("title".into(), json!("标题"));
                row.insert("text".into(), json!("正文"));
                row
            }),
            ("title", {
                let mut row = base("step_boundary", "inject");
                row.insert("boundary_id".into(), json!("exec_start"));
                row.insert("text".into(), json!("正文"));
                row
            }),
            ("text", {
                let mut row = base("pre_compact", "inject");
                row.insert("operation_id".into(), json!("op-1"));
                row
            }),
            ("arguments", {
                let mut row = base("pre_tool", "rewrite");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("call_id", base("approval", "allow")),
            ("text", base("stop", "veto")),
        ];
        for (missing, row) in cases {
            assert!(
                !row.contains_key(missing),
                "{missing}: fixture must omit it"
            );
            refused(&Value::Object(row));
        }
    }

    /// A `pass` row is written only to carry a state update (HK-10, HK-15), so
    /// a pass without one is refused in every event.
    #[test]
    fn a_pass_requires_a_state_update() {
        for (event, mut row) in [
            ("step_boundary", {
                let mut row = base("step_boundary", "pass");
                row.insert("boundary_id".into(), json!("exec_start"));
                row
            }),
            ("pre_tool", {
                let mut row = base("pre_tool", "pass");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("approval", {
                let mut row = base("approval", "pass");
                row.insert("call_id".into(), json!("call-1"));
                row
            }),
            ("pre_compact", {
                let mut row = base("pre_compact", "pass");
                row.insert("operation_id".into(), json!("op-1"));
                row
            }),
            ("stop", base("stop", "pass")),
        ] {
            let content = Value::Object(row.clone());
            refused(&content);
            // The same row with a state object, or a `null` clear, is legal.
            row.insert("state".into(), json!({"k": 1}));
            accepted(&Value::Object(row.clone()));
            row.insert("state".into(), Value::Null);
            accepted(&Value::Object(row));
            let _ = event;
        }
    }

    #[test]
    fn state_is_only_an_object_or_null() {
        // A string, number, array or boolean in `state` is refused whatever the
        // event and action.
        for value in [json!("rev-13"), json!(7), json!(["a"]), json!(true)] {
            for (event, action, extra) in [
                (
                    "step_boundary",
                    "pass",
                    vec![("boundary_id", json!("exec_start"))],
                ),
                ("pre_tool", "pass", vec![("call_id", json!("call-1"))]),
                (
                    "pre_tool",
                    "rewrite",
                    vec![("call_id", json!("call-1")), ("arguments", json!({}))],
                ),
                ("pre_tool", "deny", vec![("call_id", json!("call-1"))]),
                ("approval", "allow", vec![("call_id", json!("call-1"))]),
                ("approval", "deny", vec![("call_id", json!("call-1"))]),
                ("approval", "pass", vec![("call_id", json!("call-1"))]),
                ("pre_compact", "pass", vec![("operation_id", json!("op-1"))]),
                (
                    "pre_compact",
                    "inject",
                    vec![("operation_id", json!("op-1")), ("text", json!("正文"))],
                ),
                (
                    "step_boundary",
                    "inject",
                    vec![
                        ("boundary_id", json!("exec_start")),
                        ("title", json!("标题")),
                        ("text", json!("正文")),
                    ],
                ),
                ("stop", "pass", vec![]),
                ("stop", "veto", vec![("text", json!("正文"))]),
            ] {
                let mut row = base(event, action);
                for (field, value) in extra {
                    row.insert(field.into(), value);
                }
                row.insert("state".into(), value.clone());
                refused(&Value::Object(row));
            }
        }
    }

    /// Each event's identifier and text fields have declared types and belong
    /// to that event only.
    #[test]
    fn identifier_and_text_fields_are_typed() {
        for (event, action, extra, bad_field, bad_value) in [
            (
                "step_boundary",
                "inject",
                vec![("title", json!("标题")), ("text", json!("正文"))],
                "boundary_id",
                json!("bad\nid"),
            ),
            (
                "step_boundary",
                "inject",
                vec![("title", json!("标题")), ("text", json!("正文"))],
                "boundary_id",
                json!(5),
            ),
            (
                "step_boundary",
                "inject",
                vec![
                    ("boundary_id", json!("exec_start")),
                    ("text", json!("正文")),
                ],
                "title",
                json!(3),
            ),
            (
                "step_boundary",
                "inject",
                vec![
                    ("boundary_id", json!("exec_start")),
                    ("title", json!("标题")),
                ],
                "text",
                json!(null),
            ),
            (
                "pre_tool",
                "rewrite",
                vec![("arguments", json!({}))],
                "call_id",
                json!("bad id\n"),
            ),
            ("approval", "allow", vec![], "call_id", json!("")),
            (
                "pre_compact",
                "inject",
                vec![("text", json!("正文"))],
                "operation_id",
                json!(true),
            ),
            ("stop", "veto", vec![], "text", json!(9)),
        ] {
            let mut row = base(event, action);
            for (field, value) in extra {
                row.insert(field.into(), value);
            }
            row.insert(bad_field.into(), bad_value);
            refused(&Value::Object(row));
        }
        // `arguments` is an object, not a string or an array.
        for value in [json!("{}"), json!("[]"), json!(null)] {
            let mut row = base("pre_tool", "rewrite");
            row.insert("call_id".into(), json!("call-1"));
            row.insert("arguments".into(), value);
            refused(&Value::Object(row));
        }
        // The gate checks the declared types only. An empty title or text is a
        // well-typed string: refusing it is the producer's own check (the
        // intake draft validation), not the commit gate's.
        let mut row = base("step_boundary", "inject");
        row.insert("boundary_id".into(), json!("exec_start"));
        row.insert("title".into(), json!(""));
        row.insert("text".into(), json!(""));
        accepted(&Value::Object(row));
    }

    /// `call_id` is required for `pre_tool` and `approval` and forbidden for
    /// every other event; `boundary_id` and `operation_id` likewise belong to
    /// their own event only.
    #[test]
    fn an_identifier_of_another_event_is_refused() {
        let call_id_on = |event: &str, action: &str, mut extra: Vec<(&str, Value)>| {
            let mut row = base(event, action);
            for (field, value) in extra.drain(..) {
                row.insert(field.into(), value);
            }
            row.insert("call_id".into(), json!("call-1"));
            Value::Object(row)
        };
        // `call_id` on step_boundary, pre_compact or stop.
        refused(&call_id_on(
            "step_boundary",
            "pass",
            vec![("boundary_id", json!("exec_start")), ("state", json!({}))],
        ));
        refused(&call_id_on(
            "step_boundary",
            "inject",
            vec![
                ("boundary_id", json!("exec_start")),
                ("title", json!("标题")),
                ("text", json!("正文")),
            ],
        ));
        refused(&call_id_on(
            "pre_compact",
            "pass",
            vec![("operation_id", json!("op-1")), ("state", json!({}))],
        ));
        refused(&call_id_on("stop", "veto", vec![("text", json!("正文"))]));
        // `boundary_id` outside step_boundary.
        let mut row = base("pre_tool", "pass");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("state".into(), json!({}));
        row.insert("boundary_id".into(), json!("exec_start"));
        refused(&Value::Object(row));
        // `operation_id` outside pre_compact.
        let mut row = base("stop", "veto");
        row.insert("text".into(), json!("正文"));
        row.insert("operation_id".into(), json!("op-1"));
        refused(&Value::Object(row));
    }

    /// The field count is bounded by the contract: below the required minimum
    /// or above the allowed maximum is refused, so no fourth base field and no
    /// second copy of an extra field can slip in.
    #[test]
    fn the_field_count_stays_within_the_declared_range() {
        // step_boundary inject: 4 base + boundary_id + title + text = 7 at
        // least, + state = 8 at most.
        let mut row = base("step_boundary", "inject");
        row.insert("boundary_id".into(), json!("exec_start"));
        row.insert("title".into(), json!("标题"));
        row.insert("text".into(), json!("正文"));
        assert_eq!(row.len(), 7);
        accepted(&Value::Object(row.clone()));
        row.insert("state".into(), json!({}));
        assert_eq!(row.len(), 8);
        accepted(&Value::Object(row.clone()));
        // One more field is past the maximum.
        row.insert("extra".into(), json!(1));
        refused(&Value::Object(row));
        // stop veto: 4 base + text = 5 at least.
        let mut row = base("stop", "veto");
        row.insert("text".into(), json!("正文"));
        assert_eq!(row.len(), 5);
        accepted(&Value::Object(row));
    }

    /// A `pre_tool` rewrite row with these replacement arguments and nothing
    /// public beside them.
    fn rewrite(arguments: Value) -> Value {
        let mut row = base("pre_tool", "rewrite");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("arguments".into(), arguments);
        Value::Object(row)
    }

    /// CF-30. The one hook answer that restates model output — the replacement
    /// arguments the device executes — keeps it verbatim and carries no public
    /// copy: the contract has no `public_output` journal mirror.
    #[test]
    fn a_rewrite_keeps_its_arguments_verbatim_and_carries_no_public_mirror() {
        let content = rewrite(json!({"path": "/tmp/SEKRIT"}));
        assert!(
            content.get("public_output").is_none(),
            "no journal mirror is written"
        );
        match accepted(&content) {
            RowDeclaration::HookRewrite {
                call_id,
                hook_id,
                arguments,
                state,
            } => {
                assert_eq!(call_id, "call-1");
                assert_eq!(hook_id, "tracker");
                assert_eq!(
                    *arguments,
                    json!({"path": "/tmp/SEKRIT"}),
                    "the device executes the original"
                );
                assert!(state.is_none());
            }
            _ => panic!("a rewrite must decode to its rewrite declaration"),
        }
        // A state replacement fits the declared range with no mirror beside it.
        let mut row = base("pre_tool", "rewrite");
        row.insert("call_id".into(), json!("call-1"));
        row.insert("arguments".into(), json!({"path": "/a"}));
        row.insert("state".into(), json!({"denied_count": 1}));
        assert_eq!(row.len(), 7);
        accepted(&Value::Object(row));
    }

    /// CF-30. A rewrite row that brings `public_output` names a field the
    /// contract does not have. There is no mirror to validate and no validation
    /// path: every value under that key — a well-formed copy of the arguments,
    /// an unknown version, a wrong type, a scalar, a null — is refused the same
    /// way, as one unknown field. The masked copy of the arguments exists only
    /// on the projected card.
    #[test]
    fn a_rewrite_row_with_a_public_mirror_is_refused() {
        for bad in [
            json!({"v": 1, "arguments": {"path": "/tmp/[redacted]"}}),
            json!({"v": 2, "arguments": {"path": "/[redacted]"}}),
            json!({"v": 1, "name": "Read"}),
            json!({"v": 1, "title": "the file"}),
            json!({"v": 1, "id": "call-1"}),
            json!({"v": 1, "content": "text"}),
            json!({"v": 1, "arguments": "/tmp/[redacted]"}),
            json!("v1"),
            json!(null),
            json!([1]),
        ] {
            let mut row = rewrite(json!({"path": "/tmp/SEKRIT"}));
            row.as_object_mut()
                .unwrap()
                .insert("public_output".into(), bad.clone());
            assert!(
                matches!(decode(&row), Err(StoreError::RequestConflict)),
                "a row with no such contract field must be refused: {bad}"
            );
        }
        // The refusal is about the field, not the arguments: the same rewrite
        // without it is accepted.
        accepted(&rewrite(json!({"path": "/tmp/SEKRIT"})));
    }

    /// CF-30. No hook answer carries a public mirror: the field is not in the
    /// contract, so all sixteen legal shapes refuse it. A public copy of the
    /// one answer that restates model output — a `pre_tool` rewrite — is made
    /// from its `arguments` by the projection alone.
    #[test]
    fn no_hook_shape_carries_a_public_mirror() {
        let mut checked = 0;
        for (name, mut row) in legal_shapes() {
            row.insert("public_output".into(), json!({"v": 1}));
            assert!(
                matches!(
                    decode(&Value::Object(row)),
                    Err(StoreError::RequestConflict)
                ),
                "{name} must refuse public_output"
            );
            checked += 1;
        }
        // The table lists sixteen legal shapes; none of them carries a mirror.
        assert_eq!(checked, 16);
    }
}

/// The receipt's declared first sequence is the batch's lower bound. These
/// lock the public contract the Runtime and the notifier share
/// (`batch_range`, `contains_coordinate`, `covers_batch`): the batch must
/// follow `previous` without overlapping it, a gap before it is allowed, a
/// range that does not account for the submitted rows is refused, and no
/// coordinate outside the declared batch is accepted.
#[cfg(test)]
mod receipt_range_tests {
    use super::{ContextCoordinate, RunCommitDelta, RunVersion};
    use std::num::NonZeroU64;

    fn delta(first_seq: u64) -> RunCommitDelta {
        RunCommitDelta::empty(NonZeroU64::new(first_seq).expect("positive first sequence"))
    }

    fn version(revision: u64, journal_seq: u64) -> RunVersion {
        RunVersion {
            revision,
            journal_seq,
        }
    }

    fn at(seq: u64) -> ContextCoordinate {
        ContextCoordinate { seq, idx: 0 }
    }

    #[test]
    fn empty_names_the_declared_first_sequence_and_nothing_else() {
        let delta = delta(7);
        assert_eq!(delta.first_seq.get(), 7);
        assert_eq!(delta.step, None);
        assert!(delta.messages.is_empty() && delta.message_coordinates.is_empty());
        assert!(!delta.result_delivery_queued);
    }

    // The rows before the batch belong to other writers. The declaration is
    // what places this batch, so the range must not start at
    // `previous.journal_seq + 1`.
    #[test]
    fn batch_range_allows_a_gap_before_the_declared_first_row() {
        // 3 rows starting at 8 end at 10, however far the prior version is below.
        assert_eq!(
            delta(8).batch_range(version(5, 3), version(6, 10), 3),
            Some(8..=10)
        );
        // A gap of 4 rows (11..=14) written by others sits between the batches.
        assert_eq!(
            delta(15).batch_range(version(6, 10), version(7, 17), 3),
            Some(15..=17)
        );
        // A fresh agent (previous journal_seq 0) starts at 1.
        assert_eq!(
            delta(1).batch_range(version(0, 0), version(1, 1), 1),
            Some(1..=1)
        );
    }

    #[test]
    fn batch_range_ends_exactly_where_the_declared_rows_do() {
        let previous = version(5, 7);
        assert_eq!(
            delta(8).batch_range(previous, version(5, 8), 1),
            Some(8..=8)
        );
        assert_eq!(
            delta(8).batch_range(previous, version(5, 9), 2),
            Some(8..=9)
        );
        // The version says 3 rows, the caller submitted 2 (or 4): not one batch.
        assert_eq!(delta(8).batch_range(previous, version(5, 10), 2), None);
        assert_eq!(delta(8).batch_range(previous, version(5, 10), 4), None);
        // A version below the first row cannot contain the batch.
        assert_eq!(delta(8).batch_range(previous, version(5, 7), 1), None);
        // No rows submitted is never a batch.
        assert_eq!(delta(8).batch_range(previous, version(5, 8), 0), None);
    }

    // A batch that starts at or before `previous.journal_seq` would name a row
    // an earlier version already covers. The declaration is refused outright,
    // whatever else it says.
    #[test]
    fn batch_range_refuses_a_first_row_that_overlaps_the_previous_version() {
        let previous = version(5, 7);
        // On the previous version's own last row.
        assert_eq!(delta(7).batch_range(previous, version(6, 7), 1), None);
        // Inside the rows the previous version already covers.
        assert_eq!(delta(5).batch_range(previous, version(6, 6), 2), None);
        // Even a well-spanned batch is refused when it starts at `previous`.
        assert_eq!(delta(7).batch_range(previous, version(6, 9), 3), None);
    }

    #[test]
    fn coordinates_are_judged_against_the_declared_batch_only() {
        let delta = delta(8);
        let version = version(5, 10);
        assert!(
            [8, 9, 10]
                .into_iter()
                .all(|seq| delta.contains_coordinate(version, &at(seq)))
        );
        // 7 is the prior version's row (or another writer's): never this batch's.
        assert!(!delta.contains_coordinate(version, &at(7)));
        assert!(!delta.contains_coordinate(version, &at(11)));
        // Zero is not a Journal row and lies below any declared first sequence.
        assert!(!delta.contains_coordinate(version, &at(0)));
    }

    #[test]
    fn covers_batch_holds_range_and_coordinates_together() {
        let previous = version(5, 3);
        let committed = version(6, 9);
        let mut batch = delta(8);
        // No coordinates: only the range decides.
        assert!(batch.covers_batch(previous, committed, 2));
        assert!(!batch.covers_batch(previous, committed, 3));
        // A coordinate inside the batch is accepted, one in the gap is not.
        batch.message_coordinates = vec![at(9)];
        assert!(batch.covers_batch(previous, committed, 2));
        batch.message_coordinates = vec![at(9), at(4)];
        assert!(
            !batch.covers_batch(previous, committed, 2),
            "a gap row is another writer's"
        );
        // Overlapping `previous` is refused even with an otherwise valid range.
        let mut overlapping = delta(3);
        overlapping.message_coordinates = vec![at(4)];
        assert!(!overlapping.covers_batch(previous, version(6, 4), 2));
    }

    #[test]
    fn first_sequence_is_positive_by_type() {
        // The only construction takes a `NonZeroU64`; zero is unrepresentable.
        assert!(NonZeroU64::new(0).is_none());
        assert_eq!(delta(1).first_seq.get(), 1);
    }
}
