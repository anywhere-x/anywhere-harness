//! Durable advancement of a single agent. Network work runs without the commit lock.

mod blocking;
mod pre_tool;
mod step_boundary;
mod stop_gate;
mod budget;
pub(crate) mod compaction;
mod environment;
mod hooks;
mod lease;
mod record;
mod responses;
mod tools;
mod write;

pub use crate::model_port::{AttemptOutcome, native::ModelContinuations};
pub use pre_tool::{PreToolConsult, PreToolFuture, PreToolOutcome, PreToolReply, PreToolRequest, hook_denial_text};
#[cfg(feature = "test-model-commit-pause")]
pub use crate::run_state::ModelCommitPause;
pub use crate::run_state::{StopPartialRead, read_stop_partial};
pub use lease::{RunHints, StopHint};
pub use step_boundary::{BoundaryConsult, BoundaryOutcome, StepBoundaryFailure, StepBoundaryOutcome, StepBoundaryRequest};
pub use stop_gate::{
    StopFailurePolicy, StopGateFailure, StopGateOutcome, StopGatePort, StopGateReply,
    StopGateRequest, StopVeto,
};
pub use blocking::{ApprovedTool, ApprovedToolAuthorization, ToolSuspension};
pub use compaction::{SummaryDraft, SummaryFailure};
pub use responses::{
    ResponsesRunModel, RunHttpWait, RunHttpWaitHook, RunProgress, RunProgressEvent, RunProgressKind,
};

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
use std::pin::pin;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::task::Poll;
use std::time::Duration;

use anywhere_engine_core::{
    AssistantMessage, Message, ModelFailed, PortError, PortFuture, RunOutcome, ToolCall,
    ToolMessage, run_steps,
};
use anywhere_engine_store::store::{
    ApprovalReviewer, ApprovedAction, BlockingStore, ClaimedRun, CompactionArchive, CompactionHookNote,
    CompactionOutcome, CompactionStore, CompactionTrigger, LeaseStore, LeaseToken, OpenedRun,
    OpenRunMode, RunOpening, ReactiveCompaction, RunClaimStore, RunCommitStore, RunIntakeStore, RunPurpose, RunWriteGuard, StartIntake,
    StoreError,
    SuspendOutcome, ToolCatalogue, ToolSourceResolution, ToolState,
};
use serde_json::{Map, Value};
use tokio::{
    sync::{Mutex, Notify, oneshot},
    time::Instant,
};

use crate::model_port::native::RunNativeContinuations;
use crate::run_state::{
    EffectiveConfig, IntakeError, LoadedRun, LogicalStep, RunIdentity, RunState, RunStateError,
};

use self::budget::RunClock;
use self::hooks::Boundaries;
pub use self::hooks::STOP_VETO_LIMIT;
use self::lease::{RunControl, StopReason};
use self::record::ModelRecorder;
pub use self::write::{COMMIT_WINDOW, check_commit_window};
#[cfg(test)]
pub(crate) use self::record::terminal_row;
use self::tools::ToolRecorder;
pub(crate) use self::write::RunWrites;

pub struct AdvanceTarget<'a> {
    /// The product the caller declares the agent belongs to. It is passed to the
    /// Store's claim, which verifies it against the agent's committed row before
    /// granting a lease; the Runtime never derives or defaults it.
    pub product_id: &'a str,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub proposed_run_id: &'a str,
    pub holder: &'a str,
}

/// R-12: the failure reason of a Run the kernel gave up on for neither of its
/// two declared reasons — not a node shutdown, not a lost execution right.
/// Fixed engine wording; the product localises it by the declared identity.
pub const UNEXPECTED_CANCELLATION: &str = "unexpected cancellation";

/// A business failure of the Run itself that no socket reported: the Run is
/// wound down `failed` with its reason on `run.ended` (R-05), the same ending
/// a kernel failure takes, and the agent returns to idle. Never a fault of the
/// engine's storage, lease or projection, so it is not an `IntakeError`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunFailure {
    /// The Run started before any input declared a configuration: a machine
    /// delivery carrying the wake flag woke an agent that has none (D-07). The
    /// Run starts as any Run does and ends at its first step boundary, before
    /// the model is asked — an assembly failure with no open step (R-12).
    ConfigurationMissing,
}

impl RunFailure {
    /// The reason recorded on `run.ended.stop_reason.text` (R-05): fixed
    /// English engine wording; the product localises it by the declared identity.
    pub const fn text(self) -> &'static str {
        match self {
            Self::ConfigurationMissing => {
                "no effective configuration: the Run was started before any input declared one"
            }
        }
    }
}

impl std::fmt::Display for RunFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text())
    }
}

impl std::error::Error for RunFailure {}

#[derive(Debug, PartialEq, Eq)]
pub enum AdvanceOutcome {
    Busy,
    Idle,
    HandedOff,
    /// The Store confirmed that the open step is parked and released the lease.
    Suspended { run: RunIdentity },
    Finished {
        run: RunIdentity,
        terminal: Terminal,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Terminal {
    ModelCompleted,
    MaxStepsReached,
    MaxWallTimeReached,
    CompactionDone,
    Failed,
}

/// Executes one logical model call, including its configurable attempts. This
/// port cannot touch the Store; the caller commits its result exactly once.
pub trait RunModel: Sync {
    type Forwarding: Send;

    /// Estimate a new model request without dispatch or device reads (CP-02).
    /// Custom ports without a provider projection use the shared text fallback.
    fn estimate_context_tokens(
        &self,
        _run: &RunIdentity,
        _config: &EffectiveConfig,
        context: &[Message],
    ) -> Option<u64> {
        Some(compaction::estimate_context(context))
    }

    /// Dedicated summary request, without a logical step or tool execution.
    fn summarize<'a>(
        &'a self,
        _run: &'a RunIdentity,
        _config: &'a EffectiveConfig,
        _folded: &'a [Message],
        _instruction: Option<&'a str>,
        _notes: &'a [CompactionHookNote],
    ) -> PortFuture<'a, Result<SummaryDraft, SummaryFailure>> {
        Box::pin(async { Err(SummaryFailure::Unavailable) })
    }

    /// The active claim supplies a check for each external operation of an HTTP summary.
    fn summarize_with_dispatch<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
        authorize_dispatch: &'a (dyn Fn() -> PortFuture<'a, Result<(), PortError>> + Sync),
    ) -> PortFuture<'a, Result<Result<SummaryDraft, SummaryFailure>, PortError>> {
        Box::pin(async move {
            authorize_dispatch().await?;
            Ok(self.summarize(run, config, folded, instruction, notes).await)
        })
    }

    /// Supply same-claim history for the folded context.
    fn summarize_with_continuations<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
        continuation: ModelContinuations<'a>,
    ) -> PortFuture<'a, Result<Result<SummaryDraft, SummaryFailure>, PortError>> {
        self.summarize_with_dispatch(
            run,
            config,
            folded,
            instruction,
            notes,
            continuation.authorize_dispatch,
        )
    }

    /// Restore the last authority-confirmed transport record of this exact Run.
    fn recover_forwarding(&self, _record: Value) -> Result<Self::Forwarding, IntakeError> {
        Err(IntakeError::InvalidProjection)
    }

    fn call<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        context: &'a [Message],
        forwarding: Option<Self::Forwarding>,
    ) -> PortFuture<'a, ModelExchange<Self::Forwarding>>;

    /// The active claim supplies private continuation and HTTP admission.
    /// Admission loss exits the driver separately from a model failure.
    fn call_with_continuations<'a>(
        &'a self,
        run: &'a RunIdentity,
        _step: NonZeroU64,
        config: &'a EffectiveConfig,
        context: &'a [Message],
        forwarding: Option<Self::Forwarding>,
        _continuation: ModelContinuations<'a>,
    ) -> PortFuture<'a, Result<ModelExchange<Self::Forwarding>, PortError>> {
        Box::pin(async move { Ok(self.call(run, config, context, forwarding).await) })
    }
}

pub struct ModelExchange<F> {
    pub outcome: Result<AssistantMessage, ModelFailed>,
    pub retries: Vec<ModelRetry>,
    pub forwarding: Option<F>,
    /// Sealed, source-bound transport receipt, suitable for the private Journal.
    pub transport: Option<Value>,
    pub timing: Option<ModelTiming>,
}

pub struct ModelTiming {
    pub duration: Duration,
    pub first_token: Option<Duration>,
    pub text_first: Option<Duration>,
}

pub struct ModelRetry {
    pub failure: ModelFailed,
    pub delayed_by: Duration,
    pub transport: Option<Value>,
}

/// Original dispatch deadline and Run credential for a trusted tool adapter.
/// An adapter that waits for resources may verify the credential together with
/// its own authorization before sending. The credential must never go on the wire.
pub struct DispatchFence<'a> {
    deadline: Instant,
    lease: &'a LeaseToken,
    run_id: &'a str,
    step: Option<u64>,
    tool_batch_position: Option<(usize, usize)>,
}

impl<'a> DispatchFence<'a> {
    fn new(
        deadline: Instant, lease: &'a LeaseToken, run_id: &'a str, step: Option<u64>,
        tool_batch_position: Option<(usize, usize)>,
    ) -> Self {
        Self { deadline, lease, run_id, step, tool_batch_position }
    }

    /// Logical step whose committed dispatch authorizes tool progress.
    pub fn step(&self) -> Option<u64> {
        self.step
    }

    /// Zero-based position and batch size in the committed model declaration (TL-20).
    pub fn tool_batch_position(&self) -> Option<(usize, usize)> {
        self.tool_batch_position
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub fn lease(&self) -> &'a LeaseToken {
        self.lease
    }

    pub fn run_id(&self) -> &'a str {
        self.run_id
    }
}

/// The current claim supplies send windows for independent preparation
/// operations. Keep one window throughout the same operation, including its
/// prerequisites. Adapters must still check durable authority before sending.
pub struct ToolPreparation<'a> {
    control: &'a RunControl,
    lease: &'a LeaseToken,
    run_id: &'a str,
}

impl<'a> ToolPreparation<'a> {
    pub fn run_id(&self) -> &'a str {
        self.run_id
    }

    pub fn begin(&self) -> Option<DispatchFence<'a>> {
        self.control.check().ok()?;
        let deadline = (Instant::now() + write::COMMIT_WINDOW).min(self.control.deadline()?);
        Some(DispatchFence::new(deadline, self.lease, self.run_id, None, None))
    }
}

#[derive(Clone, Debug)]
pub struct WorkspaceDeviceInfo {
    pub os: String,
    pub shell: String,
    pub shell_syntax: String,
}

/// Trusted tool assembly. `prepare` makes the authorization decision without
/// dispatching the action. Execution is called after a durable dispatch receipt.
/// Its future can be dropped on stop. Adapters may cancel the request best
/// effort, but an already-sent side effect can outlive the wait. With no
/// trustworthy result, the next owner settles the dispatch as `RESULT_UNKNOWN`.
pub trait RunTools: Sync {
    /// Verified OS and interpreter declarations keyed by the configured Device ID.
    fn workspace_device_info<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
    ) -> PortFuture<'a, BTreeMap<String, WorkspaceDeviceInfo>> {
        Box::pin(std::future::ready(BTreeMap::new()))
    }
    /// The same facts, read without any `await`, for the environment producer
    /// of one step boundary. The Runtime calls it only inside the synchronous
    /// span that follows its merged boundary read and hands it the accepted
    /// product source that read returned; the source is never stored and never
    /// reaches a Device dispatch.
    ///
    /// `None` means this configuration needs an asynchronous read (a routed
    /// Device, a credential the cache cannot answer) or has nothing to read;
    /// the Runtime then takes [`Self::workspace_device_info`] as before.
    /// Adapters that cannot answer synchronously leave the default.
    fn workspace_device_info_sync(
        &self,
        _config: &EffectiveConfig,
        _source: &anywhere_engine_store::store::ConfigProvenance,
    ) -> Option<BTreeMap<String, WorkspaceDeviceInfo>> {
        None
    }
    /// Whether resolving the tool sources at this boundary would contact any
    /// of them. `false` means "may": a source was added or its declaration
    /// changed, so `discover_sources` can `await` a Device. The Runtime only
    /// merges its boundary read when this is `true`, so nothing that may
    /// `await` runs between that read and the notice it answers. Adapters
    /// that cannot say leave the default.
    fn tool_sources_settled(&self, _config: &EffectiveConfig, _prior: &anywhere_engine_store::store::ToolCatalogue) -> bool {
        false
    }
    /// This call changes the location used by later calls in the same batch.
    fn orders_tool_batch(&self, _call: &ToolCall) -> bool {
        false
    }

    /// The later call waits for the earlier call's result in the same batch.
    fn tool_calls_conflict(&self, _earlier: &ToolCall, _later: &ToolCall) -> bool {
        false
    }

    /// Resolve the changes to the model's effective tool catalogue at a step boundary.
    /// Installing the committed catalogue does not perform network work.
    fn discover_sources<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _prior: &'a ToolCatalogue,
        _preparation: &'a ToolPreparation<'a>,
        _step: u64,
    ) -> PortFuture<'a, Vec<ToolSourceResolution>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    fn install_sources(&self, _sources: Arc<ToolCatalogue>) {}

    /// Prepared, non-secret binding facts for the fixed-device MCP dispatch record.
    fn mcp_execution(&self, _call: &ToolCall) -> Option<Map<String, Value>> {
        None
    }

    /// Prepared Device location and sandbox policy for a direct Bash dispatch.
    fn bash_execution(&self, _call: &ToolCall) -> Option<anywhere_engine_store::store::BashExecution> {
        None
    }

    /// Only the declaration that freezes inherited messages needs a context copy.
    fn uses_dispatch_context(&self, _call: &ToolCall) -> bool {
        false
    }

    fn prepare_with_context<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        _context: &'a [Message],
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        self.prepare(config, call)
    }

    fn prepare<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>>;

    fn prepare_for_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        context: Option<&'a [Message]>,
        _preparation: &'a ToolPreparation<'a>,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        match context {
            Some(context) => self.prepare_with_context(config, call, context),
            None => self.prepare(config, call),
        }
    }

    /// Prepare the effective call with the committed state available to the
    /// adapter's approval consultation. The Runtime commits its adopted answers.
    fn prepare_for_run_with_hooks<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        context: Option<&'a [Message]>,
        preparation: &'a ToolPreparation<'a>,
        _hook_states: &'a HookStates,
    ) -> PortFuture<'a, Result<(ToolAuthorization, Vec<HookApplied>), PortError>> {
        Box::pin(async move {
            Ok((self.prepare_for_run(config, call, context, preparation).await?, Vec::new()))
        })
    }

    fn execute<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion>;

    /// Runtime already checks the dispatch before entering this adapter. Use
    /// `fence` again if the adapter queues before sending the actual operation.
    fn execute_fenced<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        _fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, ToolCompletion> {
        self.execute(config, call)
    }

    /// Run a tool with a snapshot of the confirmed tool state at dispatch.
    fn execute_fenced_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        fence: &'a DispatchFence<'a>,
        _tool_state: &'a ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        self.execute_fenced(config, call, fence)
    }

    /// Hand off a newly committed AI approval to the independent reviewer.
    /// Implementations only enqueue this identity. This callback performs no I/O.
    fn submit_ai_review(&self, _target: anywhere_engine_store::store::ai_review::AiReviewTarget) {}

    /// Report an engine diagnostic the assembly should record: a fault that did
    /// not change the Run's outcome and so is not a durable fact. The Runtime
    /// hands the signal over here instead of writing to stderr or dropping it
    /// (R-04). The default keeps the engine silent; an assembly that wants the
    /// record overrides this. This callback performs no I/O on the Run's path.
    fn report_diagnostic(&self, _diagnostic: Diagnostic) {}

    /// Revalidate current access and reconstruct the exact frozen operation.
    fn revalidate_approved<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _call: &'a ToolCall,
        _approval: &'a ApprovedTool<'a>,
    ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
        Box::pin(async { Ok(ApprovedToolAuthorization::unavailable()) })
    }

    fn revalidate_approved_for_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        _preparation: &'a ToolPreparation<'a>,
    ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
        self.revalidate_approved(config, call, approval)
    }

    /// Execute only the operation prepared by `revalidate_approved`.
    fn execute_approved<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        call: &'a ToolCall,
        _approval: &'a ApprovedTool<'a>,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            ToolCompletion::Result(ToolMessage::new(
                call,
                "The executor for the approved action is unavailable.",
                anywhere_engine_core::ToolStatus::Failed,
            ))
        })
    }

    /// Run the approved operation with the confirmed tool state at dispatch.
    fn execute_approved_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        _tool_state: &'a ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        self.execute_approved(config, call, approval)
    }

    /// Pass the resumed Run's confirmed lease and the original dispatch deadline
    /// to adapters that need to recheck authority before each device operation.
    fn execute_approved_fenced_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        _fence: &'a DispatchFence<'a>,
        tool_state: &'a ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        self.execute_approved_with_tool_state(config, call, approval, tool_state)
    }

    fn step_boundary_enabled(&self) -> bool {
        false
    }

    /// Whether this adapter consults the `pre_tool` / `approval` decision chain
    /// (HK-03 / HK-05) with the committed hook state. The Runtime builds that
    /// state only when this answers `true` and the config declares one of the two
    /// timings; otherwise the call's committed state is never read, so the deep
    /// copy is never made.
    fn decision_hooks_enabled(&self) -> bool {
        false
    }

    fn step_boundary<'a>(
        &'a self,
        _request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<StepBoundaryOutcome, PortError>> {
        Box::pin(async { Ok(Ok(Vec::new())) })
    }

    fn step_boundary_with_state<'a>(
        &'a self,
        request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<BoundaryOutcome, PortError>> {
        Box::pin(async move {
            Ok(self.step_boundary(request).await?.map(|injections| BoundaryConsult {
                injections,
                applied: Vec::new(),
            }))
        })
    }

    /// Offer a consultation without dispatching synchronously. Runtime checks the
    /// current claim before polling the future and drops it on stop or handoff.
    fn pre_compact<'a>(
        &'a self,
        _request: PreCompactRequest<'a>,
    ) -> Option<PortFuture<'a, Result<PreCompactOutcome, PortError>>> {
        None
    }

    /// HK-03: consult the `pre_tool` timing before judging this call. `None`
    /// means no declared handler matched, so the call is judged unchanged and
    /// no round trip was paid. The future is dropped on stop or handoff.
    fn pre_tool<'a>(&'a self, _request: PreToolRequest<'a>) -> PreToolFuture<'a> {
        Box::pin(async { Ok(None) })
    }

    /// HK-14: consult the `stop` timing. The kernel only asks for vetoable ends;
    /// the adapter resolves the declared handlers, their dedup rules and the
    /// first veto in declaration order.
    fn stop_gate<'a>(
        &'a self,
        _request: StopGateRequest<'a>,
    ) -> StopGatePort<'a> {
        Box::pin(async { Ok(Ok(StopGateReply::Pass)) })
    }

    /// Publish the whole tool body through the current Device while the claim still authorizes it.
    fn publish_tool_text<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _call: &'a ToolCall,
        _text: &'a str,
        _fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, Result<ToolTextReference, ToolTextPublicationError>> {
        Box::pin(async { Err(ToolTextPublicationError::Unavailable) })
    }

    /// Publish and verify the pre-fold Markdown through the authorized current Device.
    fn archive_compaction<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _archive_key: &'a str,
        _markdown: &'a [u8],
    ) -> PortFuture<'a, Result<CompactionArchive, &'static str>> {
        Box::pin(async { Err("compaction archive device is unavailable") })
    }
}

/// The Device confirmed the full text at this path.
pub struct ToolTextReference {
    pub device_id: String,
    pub path: String,
}

pub enum ToolTextPublicationError {
    Unavailable,
    Unconfirmed,
}

/// An engine diagnostic handed to the assembly for recording. It reports a
/// fault that was contained: the Run's outcome is already decided and nothing
/// here is a durable fact, so it never enters the Journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    pub run: RunIdentity,
    /// What the diagnostic is about, stable for the assembly to route on.
    pub kind: DiagnosticKind,
    /// The bounded reason class of the fault, fixed by the engine that raised it so an
    /// assembly records a category without reading `detail` (DC-01: no consumer infers
    /// from error text).
    pub reason: DiagnosticReason,
    /// The engine's own description, including the original error text. For the engine's
    /// own logs; an assembly's durable record carries `reason`, never these words.
    pub detail: String,
}

/// Why a diagnostic was raised, in the fixed classes an assembly may count. The engine
/// that raised the fault chooses the variant; the text beside it is not the contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticReason {
    /// The callback did not answer in time.
    Timeout,
    /// The callback was unreachable or answered outside its contract.
    InvalidResponse,
    /// A handler's declared failure that is neither of the two above.
    HandlerFailed,
    /// The Run no longer holds the execution right.
    LeaseLost,
    /// The Run is handing off on engine shutdown.
    Shutdown,
    /// The Store refused or could not complete the write.
    StoreError,
    /// Anything else the engine reported.
    Other,
}

impl DiagnosticReason {
    /// The typed class of a stop-gate fault. The kernel hands the gate's error back as
    /// the port error it was; the classes are decided by the error's type, never its text.
    pub fn of_stop_gate(error: &(dyn std::error::Error + 'static)) -> Self {
        if error.is::<RunStateError>() {
            return match error.downcast_ref::<RunStateError>() {
                Some(RunStateError::LeaseLost) => Self::LeaseLost,
                Some(RunStateError::RunEnded) => Self::LeaseLost,
                _ => Self::Other,
            };
        }
        if error.is::<StoreError>() {
            return match error.downcast_ref::<StoreError>() {
                Some(StoreError::LeaseDenied) => Self::LeaseLost,
                Some(StoreError::WriteCancelled) => Self::Shutdown,
                _ => Self::StoreError,
            };
        }
        if let Some(failure) = error.downcast_ref::<StopGateFailure>() {
            return Self::of_hook_failure(failure.kind);
        }
        if error.is::<std::io::Error>() {
            return Self::Shutdown;
        }
        Self::Other
    }

    /// The typed class of a veto notice the Run could not write. Decided by the error's
    /// type: the claim is gone, the Run is handing off, or the Store itself refused.
    pub fn of_store_error(error: &StoreError) -> Self {
        match error {
            StoreError::LeaseDenied => Self::LeaseLost,
            StoreError::WriteCancelled => Self::Shutdown,
            _ => Self::StoreError,
        }
    }

    /// The class of a synchronous hook's typed failure.
    pub fn of_hook_failure(kind: PreCompactFailureKind) -> Self {
        match kind {
            PreCompactFailureKind::Timeout => Self::Timeout,
            PreCompactFailureKind::Unreachable | PreCompactFailureKind::InvalidResponse => Self::InvalidResponse,
            PreCompactFailureKind::AuthSecret => Self::HandlerFailed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticKind {
    /// The stop check itself failed. The kernel treated that as permission to
    /// end, so a product veto may not have been consulted.
    StopGateFault,
    /// A veto could not write its notice and its declared policy was to let the
    /// end through, so the Run ended without the veto fact.
    StopNoticeWriteFailed,
}

pub type HookStates = BTreeMap<String, Map<String, Value>>;

pub(super) fn committed_hook_states(state: &ToolState) -> HookStates {
    state.iter().filter_map(|(key, entry)| {
        let id = key.strip_prefix(anywhere_engine_store::store::HOOK_STATE_PREFIX)?;
        Some((id.to_owned(), entry.value.as_object()?.clone()))
    }).collect()
}

/// One validated, adopted answer carrying a state replacement or clear.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HookApplied {
    pub hook_id: String,
    pub event_id: String,
    pub action: &'static str,
    pub text: Option<String>,
    pub state: Value,
}

impl HookApplied {
    fn row(&self, timing: &str, locator: Option<(&str, &str)>) -> anywhere_engine_store::store::RunCommitRow {
        use anywhere_engine_store::store::{RunCommitRow, RunRowKind};
        let mut content = Map::from_iter([
            ("hook_event".into(), Value::String(timing.into())),
            ("hook_id".into(), Value::String(self.hook_id.clone())),
            ("event_id".into(), Value::String(self.event_id.clone())),
            ("action".into(), Value::String(self.action.into())),
            ("state".into(), self.state.clone()),
        ]);
        if let Some((field, value)) = locator {
            content.insert(field.into(), Value::String(value.into()));
        }
        if let Some(text) = &self.text {
            content.insert("text".into(), Value::String(text.clone()));
        }
        RunCommitRow {
            kind: RunRowKind::HookApplied,
            source_key: format!("hook:{timing}:{}:{}:{}", self.hook_id.len(), self.hook_id, self.event_id),
            content,
        }
    }
}

/// The frozen safe point. The outbound adapter resolves the agent role from
/// authoritative facts and sends only the callback's declared wire fields.
#[derive(Clone, Copy)]
pub struct PreCompactRequest<'a> {
    pub run: &'a RunIdentity,
    pub config: &'a EffectiveConfig,
    pub step: u64,
    pub trigger: CompactionTrigger,
    pub compaction_key: &'a str,
    pub request_id: Option<&'a str>,
    pub hook_states: &'a HookStates,
}

pub enum PreCompactOutcome {
    Continue(Vec<CompactionHookNote>),
    ContinueWithState(Vec<CompactionHookNote>, Vec<anywhere_engine_store::store::compaction::CompactionHookState>),
    /// The handler failed and declared `on_failure: fail`. The Run must close.
    Fail(PreCompactFailure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreCompactFailure {
    pub handler_id: String,
    pub reason: PreCompactFailureKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreCompactFailureKind {
    Timeout,
    Unreachable,
    InvalidResponse,
    AuthSecret,
}

impl PreCompactFailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Unreachable => "unreachable",
            Self::InvalidResponse => "invalid response",
            Self::AuthSecret => "cannot unseal auth secret",
        }
    }
}

impl std::fmt::Display for PreCompactFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "hook handler failed ({}) at timing pre_compact, handler {} declared fail",
            self.reason.as_str(), self.handler_id,
        )
    }
}

impl std::error::Error for PreCompactFailure {}

pub enum ToolAuthorization {
    Allow {
        basis: Map<String, Value>,
    },
    /// A durable orchestration action and its acceptance result share one commit.
    Delivery {
        basis: Map<String, Value>,
        action: anywhere_engine_store::store::ToolDeliveryAction,
        result: ToolMessage,
    },
    Deny {
        basis: Map<String, Value>,
        reason: String,
    },
    /// The call failed validation before dispatch. The reason explains how to correct it.
    InvalidParams {
        reason: String,
    },
    Ask {
        action: ApprovedAction,
        basis: Map<String, Value>,
        reviewer: ApprovalReviewer,
        timeout: Duration,
    },
}

pub enum ToolCompletion {
    Result(ToolMessage),
    /// A core location tool's complete post-call workspace state.
    WithWorkspaces {
        result: ToolMessage,
        workspaces: anywhere_engine_store::store::workspace::WorkspaceState,
    },
    /// The producer bounded the result to its TL-19/TL-20 share before choosing a continuation.
    SourceBounded(ToolMessage),
    /// A tool-source declaration committed in the same transaction as the result.
    WithToolState {
        result: ToolMessage,
        tool_state_update: Map<String, Value>,
    },
    WithAnywhereMcpState {
        result: ToolMessage,
        state: Value,
    },
    /// A file-writing tool's declared change (TL-16), committed in the same
    /// transaction as the completed result. The patch never enters the result
    /// text the model sees.
    WithFileChange {
        result: ToolMessage,
        file_change: Map<String, Value>,
    },
    /// One call may publish a confirmed prefix before a later file fails (TL-16).
    WithFileChanges {
        result: ToolMessage,
        file_changes: Vec<Map<String, Value>>,
    },
    /// An authenticated Device receipt identifies the still-running original process.
    /// The Store registers it in the same transaction as the tool result.
    Background {
        result: ToolMessage,
        background_process: Map<String, Value>,
    },
    Suspended(ToolSuspension),
    /// The adapter verified the dispatch frontier and classified the failure.
    DispatchFailure { code: &'static str, certainty: ToolDispatchCertainty },
    /// A dispatched operation has no trustworthy result and cannot be retried.
    Unknown,
}

pub enum ToolDispatchCertainty {
    NotSent,
    SentNotExecuted,
    SentKnown,
    SentUnknown,
}

struct Resident<F> {
    state: RunState<LeaseToken>,
    forwarding: Option<F>,
    compaction_archives: anywhere_engine_store::store::compaction::CompactionArchiveDirectory,
    archive_limit: usize,
    continuations: RunNativeContinuations,
    dispatched: std::collections::HashMap<String, Option<f64>>,
    tool_rewrites: std::collections::HashMap<String, anywhere_engine_store::store::CommittedToolRewrite>,
    blocks: blocking::RunBlocks,
    start_pending: bool,
    /// L-05. The suspending commit already deleted the credential.
    released_lease: bool,
}

impl<F> Drop for Resident<F> {
    fn drop(&mut self) {
        crate::run_state::discard(self.state.identity());
    }
}

impl<F> Resident<F> {
    fn flush_held_continuation(&mut self) {
        // The receipt named this reply's journal sequence. An earlier reply
        // that has no continuation is not a place to put this one.
        self.continuations.attach_declared(self.state.take_declared_reply_seq());
    }

    fn config(&self) -> Result<EffectiveConfig, IntakeError> {
        self.state
            .committed()
            .config
            .clone()
            .ok_or(IntakeError::InvalidProjection)
    }
}

/// Acquire, advance, and close at most one Run. A node shutdown hands off the
/// active Run; a lost lease abandons work without writing a business terminal.
pub async fn advance<S, M, T>(
    store: &S,
    target: AdvanceTarget<'_>,
    model: &M,
    tools: &T,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<AdvanceOutcome, PortError>
where
    S: RunClaimStore + RunCommitStore + CompactionStore + BlockingStore,
    M: RunModel,
    T: RunTools,
{
    advance_inner(store, target, model, tools, shutdown, None).await
}

/// Like [`advance`], with advisory notifications for committed stops and
/// restored bus subscriptions. Runtime checks its own token with the Store
/// before stopping.
pub async fn advance_with_stop_hints<S, M, T>(
    store: &S,
    target: AdvanceTarget<'_>,
    model: &M,
    tools: &T,
    shutdown: impl Future<Output = ()> + Send,
    hints: impl Into<RunHints>,
) -> Result<AdvanceOutcome, PortError>
where
    S: RunClaimStore + RunCommitStore + CompactionStore + BlockingStore,
    M: RunModel,
    T: RunTools,
{
    advance_inner(store, target, model, tools, shutdown, Some(hints.into())).await
}

async fn advance_inner<S, M, T>(
    store: &S,
    target: AdvanceTarget<'_>,
    model: &M,
    tools: &T,
    shutdown: impl Future<Output = ()> + Send,
    hints: Option<RunHints>,
) -> Result<AdvanceOutcome, PortError>
where
    S: RunClaimStore + RunCommitStore + CompactionStore + BlockingStore,
    M: RunModel,
    T: RunTools,
{
    let started = Instant::now();
    let mut shutdown = pin!(shutdown);
    let cancelled = Arc::new(AtomicBool::new(false));
    let guard = RunWriteGuard::new({
        let cancelled = Arc::clone(&cancelled);
        move || {
            if cancelled.load(Ordering::Acquire) {
                return Err(StoreError::WriteCancelled);
            }
            Ok(())
        }
    });
    let mut opening = pin!(store.claim_run_with_boundary(
        target.product_id,
        target.session_id,
        target.agent_id,
        target.proposed_run_id,
        target.holder,
        tools.step_boundary_enabled(),
        guard,
    ));
    let mut issued = false;
    let admission = poll_fn(|cx| {
        if shutdown.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        issued = true;
        opening.as_mut().poll(cx).map(Some)
    })
    .await;
    let (grant, opened, start_boundary) = match admission {
        Some(Ok(ClaimedRun::Opened { grant, run })) => (grant, Some(*run), None),
        Some(Ok(ClaimedRun::Boundary { grant, start })) => (grant, None, Some(start)),
        Some(Ok(ClaimedRun::Busy)) => return Ok(AdvanceOutcome::Busy),
        Some(Ok(ClaimedRun::Idle | ClaimedRun::IdleIntake(_))) => return Ok(AdvanceOutcome::Idle),
        // The Store verified the declared product against the agent's committed
        // row and touched no lease. Nothing to drive, nothing to release, and
        // not a failure: the hint named a product this agent does not belong to.
        // Idle rather than Busy so the dispatcher neither retries nor counts it.
        Some(Ok(ClaimedRun::ProductMismatch)) => return Ok(AdvanceOutcome::Idle),
        Some(Err(StoreError::LeaseDenied)) => return Err(RunStateError::LeaseLost.into()),
        Some(Err(error)) => return Err(error.into()),
        None => {
            if issued {
                cancelled.store(true, Ordering::Release);
                // A write that passed the guard can still commit. Drain its receipt
                // before releasing the exact token, and never guess an unknown token.
                match opening.await {
                    Ok(ClaimedRun::Opened { grant, .. } | ClaimedRun::Boundary { grant, .. }) => {
                        let control = RunControl::new(started, grant.remaining_seconds, None);
                        if control.reason() == Some(StopReason::LeaseLost) {
                            return Err(RunStateError::LeaseLost.into());
                        }
                        store.release_lease(target.session_id, target.agent_id, &grant.token).await?;
                    }
                    // None of these holds a credential, so a shutdown has nothing to release.
                    Ok(ClaimedRun::Busy | ClaimedRun::Idle | ClaimedRun::IdleIntake(_) | ClaimedRun::ProductMismatch) | Err(StoreError::WriteCancelled) => {}
                    Err(StoreError::LeaseDenied) => return Err(RunStateError::LeaseLost.into()),
                    Err(error) => return Err(error.into()),
                }
            }
            return Ok(AdvanceOutcome::HandedOff);
        }
    };
    let (bind_run, watch_hints, lease_rechecks) = if let Some(hints) = hints {
        let (send, receive) = oneshot::channel();
        (Some(send), Some((receive, hints.stops)), hints.lease_rechecks)
    } else {
        (None, None, None)
    };
    let control = Arc::new(RunControl::new(started, grant.remaining_seconds, bind_run));
    if let Some(opened) = &opened {
        control.bind_run(target.product_id, target.session_id, target.agent_id, &opened.run_id);
    }
    let writes = RunWrites::new(store, &control, &target, &grant.token);
    let finished = Notify::new();
    // Keep the provider-sized driver out of the nested select!/join! poll frames.
    let mut driver = Box::pin(async {
        let result = async {
            let opened = match (opened, start_boundary) {
                (Some(opened), None) => opened,
                (None, Some(mut start)) => {
                    let run = RunIdentity {
                        product_id: target.product_id.to_owned(),
                        session_id: target.session_id.to_owned(),
                        agent_id: target.agent_id.to_owned(),
                        run_id: target.proposed_run_id.to_owned(),
                    };
                    loop {
                        let boundary = step_boundary::consult(
                            &writes, tools, &run, start.is_main, "exec_start", &start.config, start.snapshot,
                        ).await?;
                        let opening = writes.open_run_in_mode(
                            target.session_id, target.agent_id, target.proposed_run_id, &grant.token,
                            OpenRunMode::Frozen(StartIntake { trigger_arrival: start.trigger_arrival, boundary }),
                            RunWriteGuard::unrestricted(),
                        ).await;
                        let opening = match opening {
                            Err(StoreError::BoundaryInputsChanged) => writes.open_run_in_mode(
                                target.session_id, target.agent_id, target.proposed_run_id, &grant.token,
                                OpenRunMode::PrepareBoundary, RunWriteGuard::unrestricted(),
                            ).await?,
                            result => result?,
                        };
                        match opening {
                            RunOpening::Opened(Some(opened)) => break opened,
                            RunOpening::FailedStart(_) => {
                                return Ok(AdvanceOutcome::Finished { run, terminal: Terminal::Failed });
                            }
                            RunOpening::Opened(None) | RunOpening::IdleIntake(_) => return Ok(AdvanceOutcome::Idle),
                            RunOpening::Boundary(next) => start = next,
                        }
                    }
                }
                _ => return Err(IntakeError::InvalidProjection.into()),
            };
            drive(&writes, &target, opened, model, tools).await
        }.await;
        finished.notify_one();
        writes.drain().await;
        result
    });
    let ((), result) = tokio::join!(
        biased;
        control.watch(started, store, &target, &grant.token, &finished, watch_hints, lease_rechecks),
        async {
            tokio::select! {
                biased;
                () = &mut shutdown => {
                    control.request_stop(StopReason::Shutdown);
                    driver.await
                }
                result = &mut driver => result,
            }
        },
    );
    if let Some(closed) = control.take_closed() {
        return Ok(closed);
    }
    let reason = control.reason();
    if reason == Some(StopReason::LeaseLost) {
        return Err(RunStateError::LeaseLost.into());
    }
    // The Run's own outcome outranks the closing release (N-09): when the
    // driver already failed, that failure is the one to surface, and the
    // release error must not stand in for it. A successful Run still
    // propagates a failed release, so a credential that stayed behind is
    // never reported as a clean exit.
    let released = store
        .release_lease(target.session_id, target.agent_id, &grant.token)
        .await;
    if reason == Some(StopReason::Shutdown) {
        released?;
        return Ok(AdvanceOutcome::HandedOff);
    }
    match result {
        Err(error) => Err(error),
        Ok(outcome) => {
            released?;
            Ok(outcome)
        }
    }
}

async fn drive<S, M, T>(
    store: &RunWrites<'_, S>,
    target: &AdvanceTarget<'_>,
    opened: OpenedRun,
    model: &M,
    tools: &T,
) -> Result<AdvanceOutcome, PortError>
where
    S: LeaseStore + RunIntakeStore + RunCommitStore + CompactionStore + BlockingStore,
    M: RunModel,
    T: RunTools,
{
    let control = store.control;
    control.check()?;
    let wall_sampled_at = opened.wall_sampled_at;
    let database_now = opened.snapshot.database_now;
    let archive_directory_known_empty = opened.snapshot.archive_directory_known_empty;
    let is_main = opened.is_main;
    let LoadedRun {
        state,
        dispatched,
        tool_rewrites,
        blocks,
        elapsed_wall,
        failed_open,
        last_model_transport,
        ..
    } = RunState::hydrate_snapshot(
        RunIdentity {
            product_id: target.product_id.to_owned(),
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
            run_id: opened.run_id,
        },
        store.token.clone(),
        opened.kind,
        opened.snapshot,
    )?;
    let clock = RunClock {
        database_elapsed: elapsed_wall,
        sampled_at: wall_sampled_at,
    };
    let run = state.identity().clone();
    tools.install_sources(state.committed().tool_sources.clone());
    let initial_compaction = state.compaction();
    let forwarding = last_model_transport.map(|record| model.recover_forwarding(record)).transpose()?;
    let archive_limit = state.committed().config.as_ref().map_or(
        anywhere_engine_store::store::compaction::DEFAULT_ARCHIVE_LIMIT,
        |config| anywhere_engine_store::store::compaction::archive_limit(&config.value),
    );
    let compaction_archives = if archive_directory_known_empty {
        Default::default()
    } else {
        control.external(store.store.read_compaction_archives(
            &run.product_id, &run.session_id, &run.agent_id, &run.run_id, archive_limit,
        )).await??
    };
    let resident = Mutex::new(Resident {
        state,
        forwarding,
        compaction_archives,
        archive_limit,
        continuations: RunNativeContinuations::default(),
        dispatched,
        tool_rewrites,
        blocks: blocking::RunBlocks::loaded(blocks),
        start_pending: false,
        released_lease: false,
    });
    let model_port = ModelRecorder { store, model, window: control, resident: &resident, clock };
    let tool_port = ToolRecorder {
        store, tools, window: control, resident: &resident, database_now, wall_sampled_at,
    };
    let mut boundaries = Boundaries {
        store,
        clock,
        database_now,
        window: control,
        resident: &resident,
        model,
        tools,
        is_main,
        end_pending: false,
        stop_applied: Vec::new(),
        compaction_trigger: None,
        compacted_at_pre_step: false,
        recovery_only_context: false,
        estimate: None,
        sync_tool_context: false,
        vetoes: 0,
    };
    if failed_open {
        boundaries.finish_failed_step().await?;
        return Ok(AdvanceOutcome::Finished { run, terminal: Terminal::Failed });
    }
    // A Run the Store opened at `config_seq = 0` has no effective
    // configuration: a machine delivery carrying the wake flag woke an agent
    // no product input had configured (D-07). The Run started as any Run does
    // (`run.started`, the agent running); at its first step boundary, before
    // the model is asked, the missing configuration ends it as a business
    // failure — the kernel's own failure path, R-05 — so the agent is idle
    // again and a later claim has nothing to replay. Every path below needs
    // the configuration, so none of them may see `None` as a projection fault.
    let configuration_missing = resident.lock().await.state.committed().config.is_none();
    if configuration_missing {
        boundaries.finish_failure(RunFailure::ConfigurationMissing.text()).await?;
        return Ok(AdvanceOutcome::Finished { run, terminal: Terminal::Failed });
    }
    if initial_compaction.purpose == RunPurpose::CompactionOnly {
        if initial_compaction.count == 0 {
            boundaries.prepare_tool_sources().await?;
            boundaries.maintenance().compact(CompactionTrigger::Manual).await?;
        }
        boundaries.finish(Terminal::CompactionDone).await?;
        return Ok(AdvanceOutcome::Finished { run, terminal: Terminal::CompactionDone });
    }
    let terminal = loop {
        let (reactive, number) = {
            let current = resident.lock().await;
            (current.state.compaction().reactive, current.state.committed().step.number())
        };
        match reactive {
            ReactiveCompaction::Pending { step } if step == number => {
                let update = boundaries.maintenance().compact(CompactionTrigger::Reactive).await?;
                if !matches!(update, anywhere_engine_core::ContextUpdate::Replace { .. }) {
                    boundaries.finish_overflow().await?;
                    break Terminal::Failed;
                }
                boundaries.compacted_at_pre_step = true;
            }
            ReactiveCompaction::Pending { .. } => return Err(IntakeError::InvalidProjection.into()),
            ReactiveCompaction::Finished { outcome: CompactionOutcome::Failed | CompactionOutcome::Interrupted, .. } => {
                boundaries.finish_overflow().await?;
                break Terminal::Failed;
            }
            ReactiveCompaction::Finished { step, outcome: CompactionOutcome::Completed } if step == number => {
                boundaries.compacted_at_pre_step = true;
            }
            _ => ()
        }
        let (step, mut context) = {
            let current = resident.lock().await;
            let (step, context) = current.state.kernel_input()?;
            boundaries.recovery_only_context = context.len() != current.state.committed().context.len();
            (step, context)
        };
        let entry = step.entry().ok_or(RunStateError::RunEnded)?;
        if matches!(entry, anywhere_engine_core::StepEntry::RetryModel) {
            // An already open step bypasses the kernel's before_model hook.
            boundaries.prepare_tool_sources().await?;
        }
        let result = run_steps(&mut context, entry, &model_port, &tool_port, &mut boundaries, control.interrupted()).await;
        // R-04: a fault in the stop check is treated as permission to end, so it
        // never changes the outcome and is not a durable fact. The kernel still
        // hands it back; record it through the assembly's diagnostic channel
        // instead of dropping it on the floor.
        if let Some(error) = &result.stop_gate_error {
            let run = resident.lock().await.state.identity().clone();
            tools.report_diagnostic(Diagnostic {
                run,
                kind: DiagnosticKind::StopGateFault,
                reason: DiagnosticReason::of_stop_gate(error.as_ref()),
                detail: error.to_string(),
            });
        }
        match result.outcome {
            RunOutcome::Completed { stop_reason } => {
                let terminal = Terminal::from_record(&stop_reason)
                    .filter(|terminal| *terminal != Terminal::Failed)
                    .ok_or(IntakeError::InvalidProjection)?;
                boundaries.finish(terminal).await?;
                break terminal;
            }
            RunOutcome::Failed { error } => {
                let current = resident.lock().await;
                if matches!(current.state.committed().step, LogicalStep::Ended { .. }) {
                    break Terminal::Failed;
                }
                if matches!(current.state.compaction().reactive, ReactiveCompaction::Pending { .. })
                    && error.downcast_ref::<ModelFailed>().is_some_and(|failure| failure.category == crate::model_port::FailureCategory::ContextOverflow.as_str())
                {
                    continue;
                }
                drop(current);
                // R-05: a kernel failure the Store did not already close leaves
                // this Run ended with its reason instead of a bare error, so the
                // journal never keeps an open step behind an abandoned Run.
                // Storage, lease and projection faults are not business failures:
                // the claim may be gone, and they still surface as the error.
                if is_business_failure(error.as_ref()) {
                    boundaries.finish_failure(&error.to_string()).await?;
                }
                return Err(error);
            }
            RunOutcome::Interrupted { .. } => {
                // R-12: shutdown and a lost execution right are sorted out
                // inside; the remaining unexpected cancellation ends as failed.
                break boundaries.settle_interrupted(control).await?;
            }
            RunOutcome::Suspended { .. } => {
                // C-05: a park releases the lease, so this step's buffered tool
                // results land first (the step stays open) and a successor or
                // the inline wake sees them. The commit may race the block
                // answer that ends the suspension; refresh and retry like the
                // other fenced writes.
                let released = {
                    let mut resident = resident.lock().await;
                    if resident.state.has_pending_tool_ends() || resident.state.has_pending_model_rows() {
                        resident.commit_tool_facts(store, &[]).await?;
                    }
                    resident.released_lease
                };
                if released {
                    // L-05 already deleted the credential in the suspending commit.
                    control.confirm_closed(AdvanceOutcome::Suspended { run: run.clone() });
                    return Ok(AdvanceOutcome::Suspended { run });
                }
                match store.park_blocked_run(run.clone()).await? {
                    SuspendOutcome::Parked => return Ok(AdvanceOutcome::Suspended { run }),
                    SuspendOutcome::WakeInline(version) => {
                        resident.lock().await.refresh_block_answers(store, Some(version)).await?;
                    }
                }
            }
        }
    };
    Ok(AdvanceOutcome::Finished { run, terminal })
}

impl Terminal {
    fn from_record(reason: &str) -> Option<Self> {
        match reason {
            "model_completed" => Some(Self::ModelCompleted),
            "max_steps_reached" => Some(Self::MaxStepsReached),
            "max_wall_s_reached" => Some(Self::MaxWallTimeReached),
            "compaction_done" => Some(Self::CompactionDone),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Whether a kernel failure is a business failure of the Run itself, as opposed
/// to a fault of the engine's own storage, lease or projection. Only the former
/// may end the Run with a recorded reason; the latter keep their error and
/// never write a terminal the current claim may no longer own.
fn is_business_failure(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.downcast_ref::<IntakeError>().is_some()
            || error.downcast_ref::<StoreError>().is_some()
            || error.downcast_ref::<RunStateError>().is_some()
        {
            return false;
        }
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::Interrupted)
        {
            return false;
        }
        current = error.source();
    }
    true
}
