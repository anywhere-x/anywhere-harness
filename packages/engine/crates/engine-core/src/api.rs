//! Runtime ports and the outcomes of a single kernel invocation (K-01..K-05).

use crate::{AssistantMessage, Message, ToolCall, ToolMessage, Usage};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

pub type PortFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type PortError = Box<dyn Error + Send + Sync + 'static>;

/// The Runtime declares the starting point from the current step's facts.
#[derive(Clone, Copy, Debug)]
pub enum StepEntry<'a> {
    Fresh,
    /// The step was started, but has no completed model reply.
    RetryModel,
    /// The completed reply for this open step, also represented in the caller's context.
    /// When tool preparation rewrote arguments, use the effective calls declared by
    /// the producer here, with the same identities and declaration order. Keep the
    /// original model reply in the model context.
    Resume(&'a AssistantMessage),
}

#[derive(Debug)]
#[must_use = "the Runtime handles the kernel outcome and any stop diagnostic"]
pub struct RunResult {
    pub outcome: RunOutcome,
    /// New messages in the order in which this invocation produced or received them.
    /// The input context is updated in place, including any compaction of old messages.
    pub context: Vec<Message>,
    /// Usage reported during this invocation. The Runtime sums committed calls across invocations.
    pub usage: Option<Usage>,
    /// A fault in the engine's stop check is treated as permission to end. The Runtime
    /// receives the original error as a diagnostic even if recording the boundary also failed.
    pub stop_gate_error: Option<PortError>,
}

#[derive(Debug)]
pub enum RunOutcome {
    Completed { stop_reason: String },
    Suspended { awaiting: Vec<String> },
    Interrupted { unfinished: Vec<String> },
    Failed { error: PortError },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreStepAction {
    Normal,
    Compact,
    Stop(Stop),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stop {
    pub reason: String,
    pub vetoable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HardLimit {
    MaxStepsReached,
    MaxWallTimeReached,
}

impl HardLimit {
    pub const fn reason(self) -> &'static str {
        match self {
            Self::MaxStepsReached => "max_steps_reached",
            Self::MaxWallTimeReached => "max_wall_s_reached",
        }
    }

    pub fn stop(self) -> Stop {
        Stop {
            reason: self.reason().into(),
            vetoable: false,
        }
    }
}

#[derive(Debug)]
pub enum StopDecision {
    End,
    Veto,
    /// The product's declared failure policy requires this invocation to fail (K-13).
    Fail(PortError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepEvent {
    Started,
    Ended,
}

/// Producer-declared changes to the caller's in-memory context.
#[derive(Debug)]
pub enum ContextUpdate {
    Unchanged,
    Append(Vec<Message>),
    /// Replace provisional results of the just-closed step with committed
    /// results before appending the next boundary's messages.
    ConfirmTools { results: Vec<ToolMessage>, added: Vec<Message> },
    /// Rebuild after compaction or another projection change. `added` identifies just
    /// the messages produced by the hook, since old projected items are not new output.
    Replace {
        context: Vec<Message>,
        added: Vec<Message>,
    },
}

/// The batch hook returns one disposition per declared call. Executable calls can
/// be rewritten with the same ID. Filtered calls have a result committed by the hook.
#[derive(Debug)]
pub enum PreparedTool {
    Execute(ToolCall),
    Settled(ToolMessage),
}

impl PreparedTool {
    pub(crate) fn call_id(&self) -> &str {
        match self {
            Self::Execute(call) => &call.id,
            Self::Settled(message) => &message.tool_call_id,
        }
    }
}

#[derive(Debug)]
pub enum ToolOutcome {
    Settled(ToolMessage),
    /// The caller must leave this logical step open. There is no result to append yet.
    Suspended,
}

/// Carries the adapter-declared category to the Runtime unchanged (K-18).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelFailed {
    pub category: String,
    pub detail: String,
}

impl fmt::Display for ModelFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.detail.is_empty() {
            f.write_str(&self.category)
        } else {
            write!(f, "{}: {}", self.category, self.detail)
        }
    }
}

impl Error for ModelFailed {}

/// The model port resolves the active per-step configuration and merged tool list,
/// projects the context, and records the committed reply. The producer normalizes
/// tool call IDs against occupied identities before committing the reply (M-03).
/// See [`crate::reorder_tool_results`] for the common model-context projection.
pub trait ModelPort: Sync {
    fn call<'a>(
        &'a self,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<AssistantMessage, PortError>>;
}

/// The tool port owns authorization, dispatch, suspension and result facts. It must
/// support overlapping calls declared concurrency-safe. An ordinary tool failure is
/// a settled `ToolMessage`; a port/commit error is returned as `Err`.
pub trait ToolPort: Sync {
    fn orders_batch(&self, _call: &ToolCall) -> bool {
        false
    }

    /// Whether the later call must wait for the earlier call's result.
    /// The calls are passed in the order declared by the model.
    fn conflicts(&self, _earlier: &ToolCall, _later: &ToolCall) -> bool {
        false
    }

    fn execute<'a>(&'a self, call: &'a ToolCall) -> PortFuture<'a, Result<ToolOutcome, PortError>>;
}

pub trait Hooks: Send {
    /// Check the boundary's committed budget before asking for compaction or a new step.
    /// A hard stop can be returned as `PreStepAction::Stop(limit.stop())`.
    fn pre_step<'a>(
        &'a mut self,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<PreStepAction, PortError>>;

    fn compact<'a>(
        &'a mut self,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>>;

    /// Read the inbox and carry out boundary changes before opening an ordinary new step.
    fn before_model<'a>(
        &'a mut self,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>>;

    fn before_tool_batch<'a>(
        &'a mut self,
        calls: &'a [ToolCall],
    ) -> PortFuture<'a, Result<Vec<PreparedTool>, PortError>>;

    /// Only runs for vetoable stops. Inbox intake belongs to `before_model`.
    fn stop_before<'a>(
        &'a mut self,
        stop: &'a Stop,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<StopDecision, PortError>>;

    /// Recheck durable budget facts before the final-answer stop gate, and after
    /// recording the end of a tool step. The Runtime supplies the facts and clock.
    fn hard_limit(&mut self) -> PortFuture<'_, Result<Option<HardLimit>, PortError>>;

    /// Acknowledge a committed boundary so the kernel can advance. Teardown can
    /// also return an updated context, e.g. when it consumed a compaction intent.
    fn record<'a>(
        &'a mut self,
        event: StepEvent,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>>;
}
