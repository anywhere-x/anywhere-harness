//! HK-14: the `stop` timing port. The kernel only asks for vetoable ends; the
//! adapter consults the product's declared handlers and applies their declared
//! failure policy. Dedup and the veto notice write stay with the Runtime so the
//! product's answer and its inbox row share one durable decision.

use std::collections::HashSet;

use anywhere_engine_core::{PortError, PortFuture};
use serde_json::{Map, Value};

use crate::run_state::RunIdentity;

use super::{HookApplied, HookStates, PreCompactFailureKind};

pub struct StopGateRequest<'a> {
    pub run: &'a RunIdentity,
    pub is_main: bool,
    pub config: &'a Map<String, Value>,
    pub step: u64,
    pub reason: &'a str,
    /// The last assistant message body, `None` when this run has none yet.
    pub last_message: Option<&'a str>,
    pub pending: &'a HashSet<String>,
    pub committed: &'a HashSet<String>,
    pub hook_states: &'a HookStates,
}

/// The adapter-resolved answer for one stop gate. `Veto` carries the handler's
/// computed source key so the Runtime writes exactly that row.
pub enum StopGateReply {
    /// Every handler allowed the end (or none were left to ask).
    Pass,
    PassWithState(Vec<HookApplied>),
    /// A prior veto's notice is still unread in the inbox: do not end, do not
    /// call again, do not write again.
    Held,
    Veto(StopVeto),
    VetoWithState(StopVeto, Vec<HookApplied>),
}

pub struct StopVeto {
    pub source_key: String,
    pub text: String,
    pub on_failure: StopFailurePolicy,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StopFailurePolicy {
    Pass,
    Fail,
}

pub type StopGateOutcome = Result<StopGateReply, StopGateFailure>;

#[derive(Debug)]
pub struct StopGateFailure {
    pub handler_id: String,
    /// The typed failure class. It is the contract a consumer reads; `reason` is
    /// its fixed Display word (DC-01: no consumer infers from error text).
    pub kind: PreCompactFailureKind,
    pub reason: &'static str,
}

impl std::fmt::Display for StopGateFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "hook handler failed ({}) at timing stop, handler {} declared fail",
            self.reason, self.handler_id,
        )
    }
}

impl std::error::Error for StopGateFailure {}

pub type StopGatePort<'a> = PortFuture<'a, Result<StopGateOutcome, PortError>>;
