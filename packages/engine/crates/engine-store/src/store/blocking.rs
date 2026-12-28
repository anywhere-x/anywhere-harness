//! Durable approval and wait facts (A-01..A-08, D-04..D-06).

use std::future::Future;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{LeaseToken, ProductSource, RunVersion, RunWriteGuard, StoreError, valid_identifier};

pub(crate) mod approval_config;
pub(crate) mod facts;
pub(crate) mod projection;

pub use approval_config::{ApprovalConfig, ApprovalConfigScope};

/// TL-10: the longest `timeout_result` a block may carry, in Unicode
/// characters. It is one line the producer writes for the model to read as the
/// failed tool result's body, so the bound is a count of characters, not of
/// encoded bytes: 1024 CJK characters are one sentence and are accepted. The
/// protocol adapter that first reads the block and the Store that persists it
/// apply this same bound, so a block admitted by one is never refused by the
/// other.
pub const TIMEOUT_RESULT_MAX_CHARS: usize = 1024;

/// The complete effective action as it stood before approval. The caller restores
/// its historical configuration at the approval start, and independently checks
/// that execution is still authorized before any external dispatch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedAction {
    pub name: String,
    pub title: String,
    pub arguments: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_paths: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_file: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bash_execution: Option<BashExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_directories: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_execution: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BashExecution {
    pub device_id: String,
    pub stable_device_id: String,
    pub cwd: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub sandbox_paths: Option<BashSandboxPaths>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BashSandboxPaths {
    pub writable: Vec<String>,
    pub write_denied: Vec<String>,
    pub read_denied: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalReviewer {
    User,
    Ai,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalWaitBlock {
    pub kind: String,
    pub payload: Map<String, Value>,
    /// What the product asked to be told when the deadline passes with no answer
    /// (TL-10). It rides inside `block` on `wait.started`, so the failed tool
    /// result reads it back from the committed row whoever closed the wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_result: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BlockStart {
    Approval {
        action: ApprovedAction,
        reason: Map<String, Value>,
        reviewer: ApprovalReviewer,
        /// Absolute Store-clock time in epoch seconds.
        deadline: f64,
    },
    Wait(WaitStart),
}

#[derive(Clone, Debug, PartialEq)]
pub enum WaitStart {
    External {
        block: ExternalWaitBlock,
        /// The product's absolute deadline, or no time limit.
        deadline: Option<f64>,
    },
    Inbox {
        /// Absolute Store-clock time in epoch seconds.
        deadline: f64,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum BlockEnd {
    Approval(ApprovalEnd),
    Wait(WaitEnd),
}

#[derive(Clone, Debug, PartialEq)]
pub enum ApprovalEnd {
    Approved {
        reason: Option<String>,
        review: Option<Map<String, Value>>,
    },
    Rejected {
        reason: Option<String>,
        review: Option<Map<String, Value>>,
    },
    TimedOut,
    Cancelled,
    Unavailable {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitEnd {
    Resolved(WaitResult),
    TimedOut,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitResult {
    External { content: String },
    Inbox,
}

/// Recovery evidence for one unfinished call. Sequences name the committed start
/// on which the effective action and its historical configuration depend.
#[derive(Clone, Debug, PartialEq)]
pub struct BlockCheckpoint {
    pub block_id: String,
    pub started_seq: u64,
    pub format_version: i64,
    pub start: BlockStart,
    pub end: Option<BlockEnd>,
}

#[derive(Clone, Copy)]
pub struct BlockTarget<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub block_id: &'a str,
}

/// Only the product's human approval entry can submit one of these conclusions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApprovalAnswer {
    Approved,
    Rejected { reason: Option<String> },
}

/// Only an external-result wait can accept one of these product conclusions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitAnswer {
    Resolved { content: String },
    TimedOut,
    Cancelled,
}

#[derive(Clone, Copy)]
pub struct SessionBlockTarget<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub block_id: &'a str,
    /// Engine-generated input identity, sealed configuration and patch mode.
    pub config_update: Option<(&'a str, &'a Map<String, Value>, bool)>,
}

impl SessionBlockTarget<'_> {
    pub(crate) fn pending_update(
        self,
    ) -> Result<Option<super::admission::PendingMessage>, StoreError> {
        self.config_update
            .map(|(request_id, config, patch)| {
                super::admission::PendingMessage::update(
                    super::PreparedUserMessage {
                        product: self.product,
                        session_id: self.session_id,
                        agent_id: "",
                        request_id,
                        body: "",
                        title: None,
                        metadata: None,
                        config,
                    },
                    patch,
                )
            })
            .transpose()
    }
}

impl RunVersion {
    pub(crate) fn with_block_update(
        mut self,
        admission: super::ScheduledAdmission,
    ) -> Result<Self, StoreError> {
        let projection = admission.projection.ok_or(StoreError::InconsistentState)?;
        if projection.previous as u64 != self.revision {
            return Err(StoreError::InconsistentState);
        }
        self.revision = projection.committed as u64;
        Ok(self)
    }
}

pub enum SessionBlockAnswer {
    Approval(ApprovalAnswer),
    ToolResult(WaitAnswer),
}

impl SessionBlockAnswer {
    pub(crate) fn into_end(
        self,
        kind: projection::PendingKind,
    ) -> Result<BlockEnd, BlockInvalidArgument> {
        match self {
            Self::Approval(answer) => kind.approve(answer),
            Self::ToolResult(answer) => kind.resolve(answer),
        }
    }
}

pub enum SessionBlockResolution {
    Recorded {
        agent_id: String,
        version: RunVersion,
        wake: bool,
    },
    NotFound,
    InvalidArgument(BlockInvalidArgument),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockInvalidArgument {
    NotMain,
    NotApproval,
    AiApproval,
    NotToolWait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockResolution {
    Resolved { version: RunVersion, wake: bool },
    AlreadyResolved,
    NotFound,
    InvalidArgument(BlockInvalidArgument),
}

#[derive(Clone, Copy)]
pub struct BlockRun<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub run_id: &'a str,
    pub lease: &'a LeaseToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuspendOutcome {
    /// The Run still has an open block and the caller's lease was released.
    Parked,
    /// All answers have arrived. The caller still holds its lease and reloads
    /// the committed step at this version before resuming.
    WakeInline(RunVersion),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockPatrolKind {
    Deadline,
    Inbox,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BlockPatrolCursor {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    /// Required only for the deadline scan.
    pub deadline: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockPatrolChange {
    pub session_id: String,
    pub agent_id: String,
    pub product_id: String,
    pub version: RunVersion,
    pub wake: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BlockPatrolPage {
    pub changes: Vec<BlockPatrolChange>,
    pub next: Option<BlockPatrolCursor>,
}

impl BlockPatrolPage {
    /// P-04. Each result has its own transaction. A later failure must preserve
    /// earlier receipts and the cursor established by discovery.
    pub(crate) fn record(
        &mut self,
        kind: BlockPatrolKind,
        result: Result<Option<BlockPatrolChange>, StoreError>,
    ) {
        match result {
            Ok(change) => self.changes.extend(change),
            Err(error) => {
                // StoreError Display omits driver text and stored values.
                eprintln!("[engine-store] {kind:?} block patrol skipped a candidate ({error})");
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboxWaitStatus {
    /// The current agent already has a message eligible to resolve the wait.
    Ready,
    /// A known active producer can add a message to this agent's inbox.
    Waitable,
    /// No eligible content or known producer. Future unsolicited user messages
    /// alone do not count. Complete with the BL-22 hint without opening a wait.
    NoSource,
}

pub trait BlockingStore: Send + Sync {
    /// Resolve only an open block, scoped to the authenticated session.
    fn respond_to_session_block(
        &self,
        _target: SessionBlockTarget<'_>,
        _answer: SessionBlockAnswer,
    ) -> impl Future<Output = Result<SessionBlockResolution, StoreError>> + Send {
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Restore the approved action's sealed historical configuration under the
    /// current lease. The same snapshot verifies the approved row pair and the
    /// original product's current enabled generation.
    fn approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> impl Future<Output = Result<ApprovalConfig, StoreError>> + Send;

    /// A-06/A-07. Check for already received content and then for possible
    /// producers under the exact Run and lease. Leave content in the inbox.
    fn inbox_wait_status(
        &self,
        _run: BlockRun<'_>,
    ) -> impl Future<Output = Result<InboxWaitStatus, StoreError>> + Send {
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// DV-18. Observe input eligible for the current Run without taking it out
    /// of the inbox. Live producers do not make a Bash command yield.
    fn has_inbox_yield_input(
        &self,
        _run: BlockRun<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// SV-06. Verify product generation, ownership, and the pending block in one
    /// transaction. The product cannot answer an AI approval.
    fn approve(
        &self,
        target: BlockTarget<'_>,
        answer: ApprovalAnswer,
    ) -> impl Future<Output = Result<BlockResolution, StoreError>> + Send;

    /// SK-08. Only external-result waits accept a product answer.
    fn resolve(
        &self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> impl Future<Output = Result<BlockResolution, StoreError>> + Send;

    /// A-06/W-06. Observe committed Inbox content for one agent and resolve at
    /// most one current Inbox wait (D-04/D-05). The ready probe selects the first
    /// Inbox wait whose deadline is still in the future by the Store clock.
    /// A miss starts no write transaction. A hit rechecks the exact Run, block
    /// and start sequence, the Inbox and the deadline under the write fence.
    /// If the selected wait expires under lock, a second read can select another
    /// current wait from the same Run and step. The message stays in the Inbox.
    fn resolve_inbox_wait(
        &self,
        _product_id: &str,
        _session_id: &str,
        _agent_id: &str,
    ) -> impl Future<Output = Result<Option<BlockPatrolChange>, StoreError>> + Send {
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Read the Store clock when forming an engine-owned absolute deadline (N-04).
    /// This is the bare database clock and deliberately carries no test
    /// offset: the offset belongs to the comparison side only (N-04).
    fn block_clock(&self) -> impl Future<Output = Result<f64, StoreError>> + Send;

    /// W-04. Decide whether to release the claim in the same transaction that
    /// checks the pending view. A race won by the answerer resumes inline.
    fn suspend_run(
        &self,
        run: BlockRun<'_>,
    ) -> impl Future<Output = Result<SuspendOutcome, StoreError>> + Send {
        self.suspend_run_guarded(run, RunWriteGuard::unrestricted())
    }

    fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<SuspendOutcome, StoreError>> + Send;

    /// Start a round with both cursors at the beginning. A provider may return
    /// the Inbox page directly only if that same snapshot proved no deadline
    /// was due. A Deadline page still needs a separate, fresh Inbox scan.
    fn patrol_block_head(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<(BlockPatrolKind, BlockPatrolPage), StoreError>> + Send {
        async move {
            let page = self.patrol_blocks(BlockPatrolKind::Deadline, limit, None).await?;
            Ok((BlockPatrolKind::Deadline, page))
        }
    }

    /// W-06. Scan a bounded page of the relevant pending projection and write
    /// eligible ends. The cursor bounds discovery even when no waits can be closed.
    /// A failure before discovery returns an error. Candidate failures are
    /// diagnosed and skipped, preserving successful receipts and the cursor (P-04).
    fn patrol_blocks(
        &self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> impl Future<Output = Result<BlockPatrolPage, StoreError>> + Send;
}

pub(crate) fn valid_block_id(id: &str) -> bool {
    id.len() <= 160 && valid_identifier(id)
}
