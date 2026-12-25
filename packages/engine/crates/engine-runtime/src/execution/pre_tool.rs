//! HK-03 / HK-04: the `pre_tool` timing port. The Runtime asks before the
//! adapter judges a call; the product can deny it or rewrite its arguments. The
//! product never grants: a rewritten call goes through the same judgement and
//! disposition as the original, and the call the Runtime hands on afterwards is
//! the rewritten one. A resumed approval is not asked again (HK-07, D-06).

use anywhere_engine_core::{PortError, PortFuture, ToolCall};
use serde_json::{Map, Value};

use crate::run_state::{EffectiveConfig, RunIdentity};

use super::{HookApplied, HookStates};

/// Everything the Runtime contributes to one `pre_tool` consultation. The
/// adapter resolves the agent role from its own binding, as it does for the
/// other synchronous timings. The arguments are the call's effective ones.
pub struct PreToolRequest<'a> {
    pub run: &'a RunIdentity,
    pub config: &'a EffectiveConfig,
    pub call: &'a ToolCall,
    pub hook_states: &'a HookStates,
}

/// The outcome of one `pre_tool` consultation, resolved across every matched
/// handler in declaration order (HK-03).
#[derive(Debug, PartialEq, Eq)]
pub enum PreToolOutcome {
    /// Not dispatched: `tool.ended(denied)` with this basis and model text.
    Deny {
        basis: Map<String, Value>,
        text: String,
    },
    /// Every handler passed: judge the call unchanged. `basis` carries the
    /// per-handler records (HK-08).
    Pass { basis: Map<String, Value> },
    /// The rewritten arguments; `rewritten_by` is the last rewriter in
    /// declaration order.
    Rewrite {
        arguments: Map<String, Value>,
        rewritten_by: String,
        event_id: String,
        basis: Map<String, Value>,
    },
}

/// PM-11: the two texts a hook denial puts in front of the model. A failure
/// denial quotes the failure reason; a handler's own denial quotes its reason.
pub fn hook_denial_text(reason: &str, failure: Option<&str>) -> String {
    match failure {
        Some(failure) => format!("The hook failed ({failure}). The operation was denied by default."),
        None => format!("The product hook denied this operation: {reason}"),
    }
}

/// The Runtime-facing consultation signature. An adapter that declares no
/// matching handler answers `None`, so the call is judged unchanged and no
/// round trip is paid.
pub struct PreToolConsult {
    pub outcome: PreToolOutcome,
    pub applied: Vec<HookApplied>,
}

pub type PreToolReply = Result<Option<PreToolConsult>, PortError>;

pub type PreToolFuture<'a> = PortFuture<'a, PreToolReply>;
