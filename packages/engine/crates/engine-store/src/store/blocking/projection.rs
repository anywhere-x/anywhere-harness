use std::future::Future;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::store::{
    StoreError, commit::projection::OpenPointers, journal::content_digest, valid_identifier,
};

use super::{
    ApprovalAnswer, ApprovalEnd, ApprovalReviewer, ApprovedAction, BlockEnd, BlockInvalidArgument,
    BlockPatrolChange, BlockStart, WaitAnswer, WaitEnd, WaitResult, WaitStart,
    facts::valid_deadline, valid_block_id,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PendingKind {
    Approval(ApprovalReviewer),
    ExternalWait,
    InboxWait,
}

/// Classify a previously closed block using its committed start and end identities.
pub(crate) fn closed_block_kind(
    start: &str,
    block_kind: Option<&str>,
    end: Option<&str>,
) -> Result<PendingKind, StoreError> {
    match (start, block_kind, end) {
        ("approval.started", Some("user"), Some("approval.ended")) => {
            Ok(PendingKind::Approval(ApprovalReviewer::User))
        }
        ("approval.started", Some("ai"), Some("approval.ended")) => {
            Ok(PendingKind::Approval(ApprovalReviewer::Ai))
        }
        ("wait.started", Some("external_result"), Some("wait.ended")) => {
            Ok(PendingKind::ExternalWait)
        }
        ("wait.started", Some("inbox"), Some("wait.ended")) => Ok(PendingKind::InboxWait),
        _ => Err(StoreError::InconsistentState),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingBlock {
    pub(crate) block_id: String,
    pub(crate) call_id: String,
    pub(crate) kind: PendingKind,
    pub(crate) deadline: Option<f64>,
}

/// All storage adapters persist the same pending projection. A duplicate
/// block or call cannot be used to prove that a public wait is absent.
pub(crate) fn decode_pending(raw: Option<&str>) -> Result<Vec<PendingBlock>, StoreError> {
    use std::collections::HashSet;
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let blocks: Vec<PendingBlock> =
        serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    let mut ids = HashSet::new();
    let mut calls = HashSet::new();
    if blocks.is_empty()
        || blocks.iter().any(|block| {
            !block.valid() || !ids.insert(&block.block_id) || !calls.insert(&block.call_id)
        })
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(blocks)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BlockPointer {
    pub(crate) block: PendingBlock,
    pub(crate) started: u64,
    pub(crate) ended: Option<EndPointer>,
    /// Only the projected set of fields that must survive onto a dispatch row.
    approved_fields_digest: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EndPointer {
    pub(crate) seq: u64,
    /// Previous committed position of this agent, including non-answer facts.
    /// Archive validation does not construct an executable checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) previous_seq: Option<u64>,
    approved: bool,
}

impl ApprovedAction {
    /// The protected device directory facts remain in approval.started.
    pub fn dispatch_fields(&self) -> Map<String, Value> {
        let mut fields = Map::from_iter([
            ("name".into(), json!(self.name)),
            ("title".into(), json!(self.title)),
            ("arguments".into(), json!(self.arguments)),
        ]);
        for (field, value) in [
            ("resolved_paths", &self.resolved_paths),
            ("resolved_file", &self.resolved_file),
            ("mcp_execution", &self.mcp_execution),
        ] {
            if let Some(value) = value {
                fields.insert(field.into(), json!(value));
            }
        }
        if let Some(execution) = &self.bash_execution {
            fields.insert("bash_execution".into(), json!(execution));
        }
        fields
    }
}

impl PendingBlock {
    pub(crate) fn new(block_id: &str, call_id: &str, start: &BlockStart) -> Self {
        let kind = match start {
            BlockStart::Approval { reviewer, .. } => PendingKind::Approval(*reviewer),
            BlockStart::Wait(WaitStart::External { .. }) => PendingKind::ExternalWait,
            BlockStart::Wait(WaitStart::Inbox { .. }) => PendingKind::InboxWait,
        };
        Self {
            block_id: block_id.to_owned(),
            call_id: call_id.to_owned(),
            kind,
            deadline: start.deadline(),
        }
    }

    pub(crate) fn valid(&self) -> bool {
        valid_block_id(&self.block_id)
            && valid_identifier(&self.call_id)
            && self.deadline.is_none_or(valid_deadline)
            && (matches!(self.kind, PendingKind::ExternalWait) || self.deadline.is_some())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InboxWaitStep {
    run_id: String,
    model_seq: u64,
}

/// Exact identity selected by the committed ready probe.
#[derive(Debug, PartialEq)]
pub(crate) struct InboxWaitCandidate {
    step: InboxWaitStep,
    started_seq: u64,
    pub(crate) block: PendingBlock,
}

impl InboxWaitCandidate {
    pub(crate) fn from_open(
        run_id: String,
        open: &OpenPointers,
        now: f64,
    ) -> Result<Option<Self>, StoreError> {
        let mut waits = inbox_waits(open).peekable();
        if waits.peek().is_none() {
            return Err(StoreError::InconsistentState);
        }
        Ok(waits
            .find(|pointer| pointer.block.inbox_wait_active(now))
            .map(|pointer| Self {
                step: InboxWaitStep {
                    run_id,
                    model_seq: open.model_seq,
                },
                started_seq: pointer.started,
                block: pointer.block.clone(),
            }))
    }

    pub(crate) fn matches_step(&self, expected: Option<&InboxWaitStep>) -> bool {
        expected.is_none_or(|step| self.step == *step)
    }

    pub(crate) fn is_current(&self, run_id: Option<&str>, open: Option<&OpenPointers>) -> bool {
        run_id == Some(self.step.run_id.as_str())
            && open.is_some_and(|open| {
                open.model_seq == self.step.model_seq
                    && inbox_waits(open).any(|pointer| {
                        pointer.started == self.started_seq && pointer.block == self.block
                    })
            })
    }

    pub(crate) fn expired(&self) -> InboxWaitAttempt {
        InboxWaitAttempt::Expired(self.step.clone())
    }
}

pub(crate) enum InboxWaitAttempt {
    NoChange,
    /// This exact wait was still pending, but its deadline passed under lock.
    Expired(InboxWaitStep),
    Resolved(BlockPatrolChange),
}

impl InboxWaitAttempt {
    pub(crate) fn into_change(self) -> Option<BlockPatrolChange> {
        match self {
            Self::Resolved(change) => Some(change),
            Self::NoChange | Self::Expired(_) => None,
        }
    }
}

/// The first attempt releases its transaction before the second starts.
/// The retry can select another wait only in the original Run and step.
pub(crate) async fn retry_expired_inbox_wait<F>(
    mut attempt: impl FnMut(Option<InboxWaitStep>) -> F,
) -> Result<Option<BlockPatrolChange>, StoreError>
where
    F: Future<Output = Result<InboxWaitAttempt, StoreError>>,
{
    let result = match attempt(None).await? {
        InboxWaitAttempt::Expired(step) => attempt(Some(step)).await?,
        outcome => outcome,
    };
    Ok(result.into_change())
}

fn inbox_waits(open: &OpenPointers) -> impl Iterator<Item = &BlockPointer> {
    open.tools
        .iter()
        .filter_map(|tool| tool.block.as_ref())
        .filter(|pointer| pointer.ended.is_none() && pointer.block.kind == PendingKind::InboxWait)
}

/// The three point probes read these coordinates with the same snapshot as the
/// open Run and Inbox existence check. The fold owns the pointer representation.
pub(crate) struct InboxWaitPointers {
    pub(crate) model_seq: Option<i64>,
    pub(crate) outcome: Option<String>,
    pub(crate) tools: Option<String>,
    pub(crate) step: i64,
    pub(crate) through: i64,
}

impl InboxWaitPointers {
    pub(crate) fn decode(&self) -> Result<Option<OpenPointers>, StoreError> {
        let unsigned = |seq| u64::try_from(seq).map_err(|_| StoreError::InconsistentState);
        OpenPointers::decode(
            self.model_seq.map(unsigned).transpose()?,
            self.outcome.as_deref(),
            self.tools.as_deref(),
            unsigned(self.step)?,
            unsigned(self.through)?,
        )
    }
}

impl PendingBlock {
    fn inbox_wait_active(&self, now: f64) -> bool {
        self.kind == PendingKind::InboxWait && self.deadline.is_some_and(|at| now < at)
    }

    pub(crate) fn inbox_resolution(&self, now: f64) -> Option<BlockEnd> {
        // The deadline patrol retains the decision once this wait is due.
        self.inbox_wait_active(now)
            .then_some(BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox)))
    }
}

impl PendingKind {
    pub(crate) fn approve(self, answer: ApprovalAnswer) -> Result<BlockEnd, BlockInvalidArgument> {
        match self {
            Self::Approval(ApprovalReviewer::User) => Ok(BlockEnd::Approval(match answer {
                ApprovalAnswer::Approved => ApprovalEnd::Approved {
                    reason: None,
                    review: None,
                },
                ApprovalAnswer::Rejected { reason } => ApprovalEnd::Rejected {
                    reason,
                    review: None,
                },
            })),
            Self::Approval(ApprovalReviewer::Ai) => Err(BlockInvalidArgument::AiApproval),
            _ => Err(BlockInvalidArgument::NotApproval),
        }
    }

    pub(crate) fn resolve(self, answer: WaitAnswer) -> Result<BlockEnd, BlockInvalidArgument> {
        if self != Self::ExternalWait {
            return Err(BlockInvalidArgument::NotToolWait);
        }
        Ok(BlockEnd::Wait(match answer {
            WaitAnswer::Resolved { content } => WaitEnd::Resolved(WaitResult::External { content }),
            WaitAnswer::TimedOut => WaitEnd::TimedOut,
            WaitAnswer::Cancelled => WaitEnd::Cancelled,
        }))
    }

    pub(crate) fn cancelled(self) -> BlockEnd {
        match self {
            Self::Approval(_) => BlockEnd::Approval(ApprovalEnd::Cancelled),
            _ => BlockEnd::Wait(WaitEnd::Cancelled),
        }
    }

    pub(crate) fn timed_out(self) -> BlockEnd {
        match self {
            Self::Approval(_) => BlockEnd::Approval(ApprovalEnd::TimedOut),
            _ => BlockEnd::Wait(WaitEnd::TimedOut),
        }
    }

    pub(crate) fn is_approval(self) -> bool {
        matches!(self, Self::Approval(_))
    }

    fn accepts(self, end: &BlockEnd) -> bool {
        match (self, end) {
            (Self::Approval(reviewer), BlockEnd::Approval(end)) => match end {
                ApprovalEnd::Approved { review, .. } | ApprovalEnd::Rejected { review, .. } => {
                    review.is_some() == (reviewer == ApprovalReviewer::Ai)
                }
                ApprovalEnd::Unavailable { .. } => reviewer == ApprovalReviewer::Ai,
                ApprovalEnd::Cancelled | ApprovalEnd::TimedOut => true,
            },
            (
                Self::ExternalWait,
                BlockEnd::Wait(WaitEnd::Resolved(WaitResult::External { .. })),
            )
            | (Self::InboxWait, BlockEnd::Wait(WaitEnd::Resolved(WaitResult::Inbox)))
            | (
                Self::ExternalWait | Self::InboxWait,
                BlockEnd::Wait(WaitEnd::Cancelled | WaitEnd::TimedOut),
            ) => true,
            _ => false,
        }
    }
}

impl BlockPointer {
    pub(crate) fn new(block_id: &str, call_id: &str, start: &BlockStart, seq: u64) -> Self {
        Self {
            block: PendingBlock::new(block_id, call_id, start),
            started: seq,
            ended: None,
            approved_fields_digest: match start {
                BlockStart::Approval { action, .. } => {
                    Some(fields_digest(action.dispatch_fields()))
                }
                _ => None,
            },
        }
    }

    pub(crate) fn approved(&self) -> bool {
        self.ended.as_ref().is_some_and(|end| end.approved)
    }

    pub(crate) fn permits_dispatch(&self, dispatch: &Value) -> bool {
        if !self.approved() || dispatch.get("device_directories").is_some() {
            return false;
        }
        if let Some(block_id) = dispatch.get("block_id") {
            return block_id.as_str() == Some(&self.block.block_id)
                && dispatch["call_id"].as_str() == Some(&self.block.call_id)
                && dispatch.as_object().is_some_and(|fields| {
                    fields.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "call_id" | "block_id" | "child_agent_id" | "dispatched_at"
                        )
                    })
                });
        }
        let Some(expected_digest) = self.approved_fields_digest.as_deref() else {
            return false;
        };
        let mut fields = Map::new();
        for field in [
            "name",
            "title",
            "arguments",
            "resolved_paths",
            "resolved_file",
            "bash_execution",
            "mcp_execution",
        ] {
            if let Some(value) = dispatch.get(field) {
                fields.insert(field.into(), value.clone());
            }
        }
        expected_digest == fields_digest(fields)
    }

    pub(crate) fn resolve(
        &mut self,
        block_id: &str,
        end: &BlockEnd,
        seq: u64,
    ) -> Result<(), StoreError> {
        if self.block.block_id != block_id || self.ended.is_some() || !self.block.kind.accepts(end)
        {
            return Err(StoreError::RequestConflict);
        }
        self.ended = Some(EndPointer {
            seq,
            previous_seq: None,
            approved: matches!(end, BlockEnd::Approval(ApprovalEnd::Approved { .. })),
        });
        Ok(())
    }

    pub(crate) fn valid_for_call(
        &self,
        call: &str,
        dispatched: Option<u64>,
        ended: Option<u64>,
    ) -> bool {
        self.block.valid()
            && self.block.call_id == call
            && self.block.kind.is_approval() == self.approved_fields_digest.is_some()
            && self.ended.as_ref().is_none_or(|end| {
                end.seq > self.started
                    && end
                        .previous_seq
                        .is_none_or(|seq| (self.started..end.seq).contains(&seq))
                    && (!end.approved || self.block.kind.is_approval())
            })
            && ended
                .is_none_or(|tool_end| self.ended.as_ref().is_some_and(|end| tool_end > end.seq))
            && if self.block.kind.is_approval() {
                dispatched.is_none_or(|dispatch| {
                    self.ended
                        .as_ref()
                        .is_some_and(|end| end.approved && dispatch > end.seq)
                })
            } else {
                dispatched.is_some_and(|dispatch| dispatch < self.started)
            }
    }

    pub(crate) fn matches_start(&self, block_id: &str, call_id: &str, start: &BlockStart) -> bool {
        let start_pointer = Self::new(block_id, call_id, start, self.started);
        self.block == start_pointer.block
            && self.approved_fields_digest == start_pointer.approved_fields_digest
    }

    pub(crate) fn matches_end(&self, block_id: &str, call_id: &str, end: &BlockEnd) -> bool {
        self.block.block_id == block_id
            && self.block.call_id == call_id
            && self.block.kind.accepts(end)
            && self.approved() == matches!(end, BlockEnd::Approval(ApprovalEnd::Approved { .. }))
    }
}

fn fields_digest(fields: Map<String, Value>) -> String {
    let mut value = Value::Object(fields);
    value.sort_all_objects();
    content_digest(&value.to_string())
}
