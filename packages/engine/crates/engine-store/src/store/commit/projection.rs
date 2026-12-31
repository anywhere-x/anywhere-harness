use std::{collections::HashSet, num::NonZeroU64};

use serde_json::{Value, json};

use crate::store::{
    CommittedToolRewrite, RunVersion, StoreError, SubjectRow,
    background_process::BackgroundProcessDeclaration,
    blocking::{BlockStart, facts::start_key, projection::BlockPointer},
    valid_identifier,
};

use super::{
    ModelCallOutcome, PreparedRow, RowDeclaration, RunCommitDelta, RunCommitStep, RunRowKind,
};

pub(crate) struct ToolPointer {
    pub(crate) call_id: String,
    pub(crate) rewrite: Option<CommittedToolRewrite>,
    pub(crate) dispatched: Option<u64>,
    pub(crate) ended: Option<u64>,
    pub(crate) block: Option<BlockPointer>,
}

/// Coordinates of the current step's recovery records.
pub(crate) struct OpenPointers {
    pub(crate) model_seq: u64,
    pub(crate) outcome: ModelCallOutcome,
    pub(crate) tools: Vec<ToolPointer>,
}

impl OpenPointers {
    pub(crate) fn decode(
        model_seq: Option<u64>,
        outcome: Option<&str>,
        tools: Option<&str>,
        step: u64,
        high_water: u64,
    ) -> Result<Option<Self>, StoreError> {
        let (model_seq, outcome, tools) = match (model_seq, outcome, tools) {
            (None, None, None) => return Ok(None),
            (Some(seq), Some(outcome), Some(tools)) if step > 0 && seq > 0 && seq <= high_water => {
                (seq, ModelCallOutcome::from_stored(outcome)?, tools)
            }
            _ => return Err(StoreError::InconsistentState),
        };
        let tools: Vec<Value> =
            serde_json::from_str(tools).map_err(|_| StoreError::InconsistentState)?;
        if outcome == ModelCallOutcome::Failed && !tools.is_empty() {
            return Err(StoreError::InconsistentState);
        }
        let mut calls = HashSet::with_capacity(tools.len());
        let mut coordinates = HashSet::new();
        let tools = tools
            .iter()
            .map(|tool| {
                let call_id = tool["call_id"]
                    .as_str()
                    .filter(|id| valid_identifier(id))
                    .ok_or(StoreError::InconsistentState)?;
                if !calls.insert(call_id) {
                    return Err(StoreError::InconsistentState);
                }
                let mut pointer = |field| match tool.get(field) {
                    Some(Value::Null) => Ok(None),
                    Some(value) => value
                        .as_u64()
                        .filter(|seq| {
                            *seq > model_seq && *seq <= high_water && coordinates.insert(*seq)
                        })
                        .map(Some)
                        .ok_or(StoreError::InconsistentState),
                    None => Err(StoreError::InconsistentState),
                };
                let dispatched = pointer("dispatched")?;
                let ended = pointer("ended")?;
                let rewrite = tool
                    .get("rewrite")
                    .map(|value| {
                        let rewrite: CommittedToolRewrite =
                            serde_json::from_value(value.clone())
                                .map_err(|_| StoreError::InconsistentState)?;
                        if rewrite.hook_seq <= model_seq
                            || rewrite.hook_seq > high_water
                            || !coordinates.insert(rewrite.hook_seq)
                            || !valid_identifier(&rewrite.hook_id)
                            || dispatched.is_some_and(|seq| seq <= rewrite.hook_seq)
                            || ended.is_some_and(|seq| seq <= rewrite.hook_seq)
                        {
                            return Err(StoreError::InconsistentState);
                        }
                        Ok(rewrite)
                    })
                    .transpose()?;
                if matches!((dispatched, ended), (Some(start), Some(end)) if end <= start) {
                    return Err(StoreError::InconsistentState);
                }
                let block = tool
                    .get("block")
                    .map(|value| {
                        let block: BlockPointer = serde_json::from_value(value.clone())
                            .map_err(|_| StoreError::InconsistentState)?;
                        let mut valid_coord =
                            |seq| seq > model_seq && seq <= high_water && coordinates.insert(seq);
                        if !valid_coord(block.started)
                            || rewrite
                                .as_ref()
                                .is_some_and(|rewrite| block.started <= rewrite.hook_seq)
                            || block
                                .ended
                                .as_ref()
                                .is_some_and(|end| !valid_coord(end.seq))
                            || !block.valid_for_call(call_id, dispatched, ended)
                        {
                            return Err(StoreError::InconsistentState);
                        }
                        Ok(block)
                    })
                    .transpose()?;
                Ok(ToolPointer {
                    call_id: call_id.to_owned(),
                    rewrite,
                    dispatched,
                    ended,
                    block,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(Self {
            model_seq,
            outcome,
            tools,
        }))
    }

    pub(crate) fn encode_tools(&self) -> String {
        let tools = self
            .tools
            .iter()
            .map(|tool| {
                let mut value = json!({
                    "call_id": tool.call_id, "dispatched": tool.dispatched, "ended": tool.ended,
                });
                if let Some(block) = &tool.block {
                    value["block"] = json!(block);
                }
                if let Some(rewrite) = &tool.rewrite {
                    value["rewrite"] = json!(rewrite);
                }
                value
            })
            .collect();
        Value::Array(tools).to_string()
    }

    pub(crate) fn answers_between(
        open: Option<Self>,
        known: u64,
        through: u64,
    ) -> Option<Vec<SubjectRow>> {
        if known == through {
            return Some(Vec::new());
        }
        let open = open?;
        if known > through || known < open.model_seq {
            return None;
        }
        let mut ends: Vec<_> = open
            .tools
            .into_iter()
            .filter_map(|tool| {
                let block = tool.block?;
                let end = block.ended?;
                (end.seq > known).then_some((end, block.block))
            })
            .collect();
        ends.sort_unstable_by_key(|(end, _)| end.seq);
        let mut position = through;
        let mut answers = Vec::new();
        for (end, block) in ends.into_iter().rev() {
            if end.seq != position {
                return None;
            }
            position = end.previous_seq?;
            let kind = if block.kind.is_approval() {
                RunRowKind::ApprovalEnded
            } else {
                RunRowKind::WaitEnded
            };
            answers.push(SubjectRow {
                seq: end.seq,
                kind,
                block_id: block.block_id,
            });
        }
        if position != known {
            return None;
        }
        answers.reverse();
        Some(answers)
    }
}

pub(crate) struct Terminal<'a> {
    pub(crate) outcome: &'a str,
    pub(crate) reason: &'a Value,
}

impl Terminal<'_> {
    /// SV-10: `view_agent.last_reason` is `run.ended.stop_reason.text` — the
    /// human-readable sentence (R-05), never the whole reason object. The
    /// structure stays in the journal row; the view carries only the text.
    pub(crate) fn reason_text(&self) -> &str {
        self.reason["text"].as_str().unwrap_or_default()
    }
}

pub(crate) struct FoldedRow<'a> {
    pub(crate) terminal_content: Option<(String, String)>,
    pub(crate) draft: &'a PreparedRow,
    pub(crate) seq: u64,
    pub(crate) step: Option<u64>,
    pub(crate) call_id: Option<&'a str>,
    pub(crate) messages: &'a [Value],
    pub(crate) background_process: Option<BackgroundProcessDeclaration<'a>>,
    tool_state_update: Option<&'a serde_json::Map<String, Value>>,
    anywhere_mcp_state: Option<(&'a str, &'a Value)>,
    /// HK-15: this row's hook-state replacement (object or null), already
    /// validated against the handler's `state_writes` before adoption.
    pub(crate) hook_state: Option<(&'a str, &'a Value)>,
}

impl<'a> FoldedRow<'a> {
    pub(crate) fn context_entries(
        &self,
    ) -> impl Iterator<Item = (super::ContextCoordinate, &'a Value)> {
        self.messages.iter().enumerate().map(|(idx, message)| {
            (
                super::ContextCoordinate {
                    seq: self.seq,
                    idx: idx as u64,
                },
                message,
            )
        })
    }

    pub(crate) fn context_key(&self, idx: u64) -> String {
        if self.draft.kind == RunRowKind::BoundaryNotice {
            format!("ctx:{}:{idx}", self.seq)
        } else {
            format!("ctx:{}", self.seq)
        }
    }
}

/// M-10. Stamp the projected copy of a newly produced message.
/// Imported context retains the source time and bypasses this fold.
pub(crate) fn stamp_context_message(message: &mut Value, occurred_at: f64) {
    if uses_context_clock(message, false) {
        message["timestamp"] = json!(occurred_at);
    }
    if let Some(reminders) = message
        .get_mut("system_reminders")
        .and_then(Value::as_array_mut)
    {
        for reminder in reminders {
            if uses_context_clock(reminder, true) {
                reminder["timestamp"] = json!(occurred_at);
            }
        }
    }
}

pub(crate) fn uses_context_clock(message: &Value, nested: bool) -> bool {
    match message["role"].as_str() {
        Some("system-reminder") => true,
        Some("assistant" | "tool" | "summary-info" | "system") => !nested,
        _ => false,
    }
}

/// SA-04. An empty successful answer replaces the preceding candidate.
pub(crate) fn subagent_answer<'a>(outcome: Option<&str>, message: &'a Value) -> Option<&'a str> {
    (outcome == Some("completed") && message["tool_calls"].as_array().is_none_or(Vec::is_empty))
        .then(|| message["content"].as_str().unwrap_or_default())
}

impl PreparedRow {
    pub(super) fn subagent_answer(&self) -> Option<&str> {
        if self.kind != RunRowKind::ModelCall {
            return None;
        }
        subagent_answer(self.content["outcome"].as_str(), &self.content["message"])
    }
}

pub(crate) struct CommitPlan<'a> {
    pub(crate) model_metrics: Option<String>,
    /// The Journal sequence the plan assigned to the first row of this batch.
    /// Writers record it on the last row as the durable replay anchor
    /// (`commit_first_seq`); the plan is its only source.
    pub(crate) first_seq: u64,
    pub(crate) version: RunVersion,
    pub(crate) step: u64,
    pub(crate) open: Option<OpenPointers>,
    pub(crate) last_step_end: Option<u64>,
    pub(crate) terminal: Option<Terminal<'a>>,
    pub(crate) delta: RunCommitDelta,
    pub(crate) rows: Vec<FoldedRow<'a>>,
    pub(crate) model_call_ids: Vec<&'a str>,
}

pub(crate) enum ApprovalModel<'a> {
    InBatch(&'a Value),
    Committed(u64),
}

impl ApprovalModel<'_> {
    pub(crate) fn decode(content: &str, digest: &str, format: i64) -> Result<Value, StoreError> {
        crate::store::journal::checked_fields(content, digest, format)?;
        serde_json::from_str(content).map_err(|_| StoreError::InconsistentState)
    }
}

impl CommitPlan<'_> {
    pub(crate) fn stamp_messages(&mut self, occurred_at: f64) {
        for message in self
            .delta
            .messages
            .iter_mut()
            .chain(&mut self.delta.completed_tools)
        {
            stamp_context_message(message, occurred_at);
        }
        if let Some(RunCommitStep::Open {
            reply: Some(reply), ..
        }) = &mut self.delta.step
        {
            stamp_context_message(reply, occurred_at);
        }
    }

    pub(crate) fn approval_model(
        &self,
        open_model_seq: Option<u64>,
    ) -> Result<Option<ApprovalModel<'_>>, StoreError> {
        if !self
            .rows
            .iter()
            .any(|row| row.draft.kind == RunRowKind::ApprovalStarted)
        {
            return Ok(None);
        }
        if let Some(model) = self
            .rows
            .iter()
            .find(|row| row.draft.kind == RunRowKind::ModelCall)
        {
            return Ok(Some(ApprovalModel::InBatch(&model.draft.content)));
        }
        Ok(Some(ApprovalModel::Committed(
            open_model_seq.ok_or(StoreError::InconsistentState)?,
        )))
    }

    pub(crate) fn validate_approval_names(&self, model: &Value) -> Result<(), StoreError> {
        let calls = model["message"]["tool_calls"]
            .as_array()
            .ok_or(StoreError::InconsistentState)?;
        for approval in self
            .rows
            .iter()
            .filter(|row| row.draft.kind == RunRowKind::ApprovalStarted)
        {
            let call_id = approval.call_id.ok_or(StoreError::RequestConflict)?;
            let name = approval.draft.content["action"]["name"]
                .as_str()
                .ok_or(StoreError::RequestConflict)?;
            if !calls.iter().any(|call| {
                call["id"].as_str() == Some(call_id) && call["name"].as_str() == Some(name)
            }) {
                return Err(StoreError::RequestConflict);
            }
        }
        Ok(())
    }

    /// SA-04. The latest completed model answer without tool calls, together
    /// with the journal sequence of its public card. An empty answer still
    /// replaces an earlier one; a batch without an answer preserves it.
    pub(crate) fn subagent_answer(&self) -> Option<(u64, &str)> {
        self.rows
            .iter()
            .rev()
            .find_map(|row| row.draft.subagent_answer().map(|answer| (row.seq, answer)))
    }
}

/// Plan a batch with no process registry. Production commits always go
/// through [`plan_commit_with_process_registry`]; this entry is how tests plan
/// a batch directly, so it is built only for them.
#[cfg(test)]
pub(crate) fn plan_commit<'a>(
    previous: RunVersion,
    step: u64,
    open: Option<OpenPointers>,
    last_step_end: Option<u64>,
    rows: &'a [PreparedRow],
) -> Result<CommitPlan<'a>, StoreError> {
    plan_commit_with_process_registry(
        previous,
        previous.journal_seq,
        step,
        open,
        last_step_end,
        rows,
        false,
    )
}

/// `journal_head` is the allocation position owned by the caller's write
/// transaction. `previous` is the last committed position of this subject.
/// The caller must also persist every declared process registration in that transaction.
pub(crate) fn plan_commit_with_process_registry<'a>(
    previous: RunVersion,
    journal_head: u64,
    step: u64,
    open: Option<OpenPointers>,
    last_step_end: Option<u64>,
    rows: &'a [PreparedRow],
    has_process_registry: bool,
) -> Result<CommitPlan<'a>, StoreError> {
    if rows.is_empty() {
        return Err(StoreError::RequestConflict);
    }
    if journal_head < previous.journal_seq {
        return Err(StoreError::InconsistentState);
    }
    let row_count = u64::try_from(rows.len()).map_err(|_| StoreError::InconsistentState)?;
    let version = RunVersion {
        journal_seq: journal_head
            .checked_add(row_count)
            .ok_or(StoreError::InconsistentState)?,
        revision: previous
            .revision
            .checked_add(u64::from(
                rows.iter().any(|row| row.kind.changes_documents()),
            ))
            .ok_or(StoreError::InconsistentState)?,
    };
    // The nonempty batch fits above the allocation head, including its first row.
    let first_seq = NonZeroU64::new(journal_head + 1).ok_or(StoreError::InconsistentState)?;
    let mut plan = CommitPlan {
        model_metrics: None,
        first_seq: first_seq.get(),
        version,
        step,
        open,
        last_step_end,
        terminal: None,
        // The receipt's declared first sequence: the plan is its only source.
        delta: RunCommitDelta::empty(first_seq),
        rows: Vec::with_capacity(rows.len()),
        model_call_ids: Vec::new(),
    };
    let mut awaiting_model = false;
    let mut previous_seq = previous.journal_seq;
    for (seq, row) in (plan.first_seq..=version.journal_seq).zip(rows) {
        let declaration = RowDeclaration::decode(row.kind, &row.content)?;
        if plan.terminal.is_some()
            || (awaiting_model && !matches!(declaration, RowDeclaration::ModelCall { .. }))
        {
            return Err(StoreError::RequestConflict);
        }
        let mut call_id = None;
        let mut messages: &[Value] = &[];
        let mut background_process = None;
        let mut tool_state = None;
        let mut mcp_state = None;
        let mut hook_state = None;
        match declaration {
            RowDeclaration::BoundaryNotice {
                messages: notices,
                tool_state_update,
            } => {
                // T-07: a step boundary may share its commit with the
                // tools.resolved that immediately precedes it. Nothing else.
                if plan.open.is_some() || !super::boundary_rows(rows) {
                    return Err(StoreError::RequestConflict);
                }
                messages = notices;
                tool_state = tool_state_update;
            }
            RowDeclaration::ToolsResolved(batch) => {
                if plan.open.is_some() {
                    return Err(StoreError::RequestConflict);
                }
                plan.delta.tool_sources.push(batch);
            }
            RowDeclaration::StepStarted => {
                if seq != plan.first_seq || plan.open.is_some() {
                    return Err(StoreError::RequestConflict);
                }
                plan.step = plan
                    .step
                    .checked_add(1)
                    .ok_or(StoreError::InconsistentState)?;
                awaiting_model = true;
            }
            RowDeclaration::ModelCall {
                outcome,
                reply,
                calls,
            } => {
                if !awaiting_model {
                    return Err(StoreError::RequestConflict);
                }
                awaiting_model = false;
                let number = NonZeroU64::new(plan.step).ok_or(StoreError::InconsistentState)?;
                let reply = if outcome == ModelCallOutcome::Interrupted {
                    // The half answer is an S-05 stop fact, never a checkpoint
                    // that a successor can open for model or tool execution.
                    let [_, _, step_end, run_end] = rows else {
                        return Err(StoreError::RequestConflict);
                    };
                    if step_end.kind != RunRowKind::StepEnded
                        || step_end.content["outcome"] != "interrupted"
                        || run_end.kind != RunRowKind::RunEnded
                        || !crate::store::stop::partial::matching_stop_reason(
                            &row.content,
                            &run_end.content,
                        )
                    {
                        return Err(StoreError::RequestConflict);
                    }
                    Some(
                        row.interrupted_context
                            .as_ref()
                            .ok_or(StoreError::RequestConflict)?,
                    )
                } else {
                    reply
                };
                plan.open = Some(OpenPointers {
                    model_seq: seq,
                    outcome,
                    tools: calls
                        .iter()
                        .map(|id| ToolPointer {
                            call_id: (*id).to_owned(),
                            rewrite: None,
                            dispatched: None,
                            ended: None,
                            block: None,
                        })
                        .collect(),
                });
                plan.model_call_ids = calls;
                plan.delta.step = Some(RunCommitStep::Open {
                    number,
                    model_outcome: outcome,
                    reply: reply.cloned(),
                });
                messages = reply.map_or(&[], std::slice::from_ref);
            }
            RowDeclaration::HookRewrite {
                call_id: id,
                hook_id,
                arguments,
                state,
            } => {
                let tool = plan.tool(id)?;
                if tool.rewrite.is_some()
                    || tool.dispatched.is_some()
                    || tool.ended.is_some()
                    || tool.block.is_some()
                {
                    return Err(StoreError::RequestConflict);
                }
                tool.rewrite = Some(CommittedToolRewrite {
                    hook_seq: seq,
                    hook_id: hook_id.to_owned(),
                    arguments: arguments
                        .as_object()
                        .ok_or(StoreError::RequestConflict)?
                        .clone(),
                });
                call_id = Some(id);
                // HK-04, HK-15: the same row carries the answer's state update.
                hook_state = state.map(|state| (hook_id, state));
            }
            RowDeclaration::HookState { hook_id, state } => {
                // HK-15: the answer's durable effect here is the state
                // replacement. The row keeps the event's own coordinate; the
                // projection key is the producer-declared handler id. An
                // answer that brought no update changes no state.
                hook_state = state.map(|state| (hook_id, state));
            }
            RowDeclaration::BlockStarted {
                block_id,
                call_id: id,
                start,
            } => {
                let tool = plan.tool(id)?;
                let approval = matches!(start.as_ref(), BlockStart::Approval { .. });
                if let BlockStart::Approval { action, .. } = start.as_ref()
                    && tool
                        .rewrite
                        .as_ref()
                        .is_some_and(|rewrite| action.arguments != rewrite.arguments)
                {
                    return Err(StoreError::RequestConflict);
                }
                if row.source_key != start_key(block_id)
                    || tool.ended.is_some()
                    || approval == tool.dispatched.is_some()
                    || tool
                        .block
                        .as_ref()
                        .is_some_and(|block| approval || !block.approved())
                {
                    return Err(StoreError::RequestConflict);
                }
                tool.block = Some(BlockPointer::new(block_id, id, &start, seq));
                call_id = Some(id);
            }
            RowDeclaration::BlockEnded {
                block_id,
                call_id: id,
                end,
            } => {
                if row.source_key != block_id {
                    return Err(StoreError::RequestConflict);
                }
                let tool = plan.tool(id)?;
                if tool.ended.is_some() {
                    return Err(StoreError::RequestConflict);
                }
                let block = tool.block.as_mut().ok_or(StoreError::RequestConflict)?;
                block.resolve(block_id, &end, seq)?;
                block
                    .ended
                    .as_mut()
                    .ok_or(StoreError::InconsistentState)?
                    .previous_seq = Some(previous_seq);
                call_id = Some(id);
            }
            RowDeclaration::ToolDispatched { call_id: id } => {
                let tool = plan.tool(id)?;
                let references_approval = row.content.get("block_id").is_some();
                let arguments_match = match (row.content.get("arguments_source"), &tool.rewrite) {
                    (Some(source), Some(rewrite)) => {
                        source["hook_seq"].as_u64() == Some(rewrite.hook_seq)
                    }
                    (Some(source), None) => source == "model_call",
                    (None, Some(rewrite)) => {
                        row.content["arguments"].as_object() == Some(&rewrite.arguments)
                    }
                    (None, None) => true,
                };
                if tool.dispatched.is_some()
                    || tool.ended.is_some()
                    || (references_approval && tool.block.is_none())
                    || (!references_approval && !arguments_match)
                    || tool
                        .block
                        .as_ref()
                        .is_some_and(|block| !block.permits_dispatch(&row.content))
                {
                    return Err(StoreError::RequestConflict);
                }
                tool.dispatched = Some(seq);
                call_id = Some(id);
            }
            RowDeclaration::ToolEnded {
                call_id: id,
                outcome,
                interruption,
                message: result,
                background_process: registration,
                tool_state_update,
                anywhere_mcp_state,
                workspaces,
            } => {
                let tool = plan.tool(id)?;
                if tool.ended.is_some()
                    || tool.block.as_ref().is_some_and(|block| {
                        block.ended.is_none()
                            || (block.block.kind.is_approval()
                                && !block.approved()
                                && outcome != "denied"
                                && row.content.get("stopped_by").is_none())
                    })
                    || !valid_tool_end(outcome, interruption, tool.dispatched.is_some())
                    || (registration.is_some() && !has_process_registry)
                {
                    return Err(StoreError::RequestConflict);
                }
                if let Some(workspaces) = workspaces {
                    if tool.dispatched.is_none() {
                        return Err(StoreError::RequestConflict);
                    }
                    plan.delta.workspaces = Some(workspaces);
                }
                let tool = plan.tool(id)?;
                tool.ended = Some(seq);
                call_id = Some(id);
                messages = std::slice::from_ref(result);
                background_process = registration;
                tool_state = tool_state_update;
                mcp_state = anywhere_mcp_state;
                plan.delta.completed_tools.push(result.clone());
            }
            RowDeclaration::StepEnded { outcome } => {
                let open = plan.open.as_ref().ok_or(StoreError::RequestConflict)?;
                if open.tools.iter().any(|tool| tool.ended.is_none())
                    || (open.outcome == ModelCallOutcome::Failed && outcome == "completed")
                {
                    return Err(StoreError::RequestConflict);
                }
                plan.open = None;
                plan.last_step_end = Some(seq);
                plan.delta.step = Some(RunCommitStep::Between { number: plan.step });
            }
            RowDeclaration::RunEnded {
                outcome,
                stop_reason,
                message: notice,
            } => {
                if plan.open.is_some() {
                    return Err(StoreError::RequestConflict);
                }
                plan.terminal = Some(Terminal {
                    outcome,
                    reason: stop_reason,
                });
                plan.delta.step = Some(RunCommitStep::Ended { number: plan.step });
                messages = notice.map_or(&[], std::slice::from_ref);
            }
        }
        let folded = FoldedRow {
            terminal_content: None,
            draft: row,
            seq,
            step: plan.terminal.is_none().then_some(plan.step),
            call_id,
            messages,
            background_process,
            tool_state_update: tool_state,
            anywhere_mcp_state: mcp_state,
            hook_state,
        };
        for (coordinate, message) in folded.context_entries() {
            plan.delta.messages.push(message.clone());
            plan.delta.message_coordinates.push(coordinate);
        }
        plan.rows.push(folded);
        previous_seq = seq;
    }
    if awaiting_model {
        return Err(StoreError::RequestConflict);
    }
    // Every message coordinate this receipt names must lie inside the batch the
    // plan itself assigned, and that batch must follow `previous` without
    // overlapping it. The rows above were folded in sequence order, so this
    // holds by construction; the check keeps a future row shape from
    // publishing a coordinate that names another writer's row.
    if !plan.delta.covers_batch(previous, version, plan.rows.len()) {
        return Err(StoreError::InconsistentState);
    }
    Ok(plan)
}

impl CommitPlan<'_> {
    pub(crate) fn record_tool_state(&mut self, run_id: &str) -> Result<(), StoreError> {
        for row in &self.rows {
            if row.draft.kind == RunRowKind::BoundaryNotice {
                let step = row.step.ok_or(StoreError::RequestConflict)?;
                let source = row
                    .draft
                    .content
                    .get("source")
                    .and_then(serde_json::Value::as_str)
                    .ok_or(StoreError::RequestConflict)?;
                if row.draft.source_key != super::boundary_source_key(source, run_id, step) {
                    return Err(StoreError::RequestConflict);
                }
            }
            if let Some(fields) = row.tool_state_update {
                let step = row.step.ok_or(StoreError::InconsistentState)?;
                self.delta
                    .tool_state
                    .extend(crate::store::tool_state::tool_state_changes(
                        fields, run_id, step,
                    ));
            }
            if let Some((tool_name, state)) = row.anywhere_mcp_state {
                let step = row.step.ok_or(StoreError::InconsistentState)?;
                self.delta
                    .tool_state
                    .push(crate::store::anywhere_mcp_state_change(
                        tool_name, state, run_id, step,
                    )?);
            }
            if let Some((hook_id, state)) = row.hook_state {
                // HK-15: replace (object) or clear (`null`) this handler's own
                // namespace key. The step coordinate is the row's own; a
                // boundary state row travels with the intake batch, which the
                // caller commits before the next numbered step.
                let step = row.step.ok_or(StoreError::InconsistentState)?;
                self.delta.tool_state.push(crate::store::hook_state_change(
                    hook_id, state, run_id, step,
                )?);
            }
        }
        Ok(())
    }

    pub(crate) fn context_archive_seq(&self) -> Result<Option<i64>, StoreError> {
        let Some(row) = self.rows.iter().rev().find(|row| {
            row.draft.kind == RunRowKind::ModelCall
                && crate::store::compaction::usage::model_usage(&row.draft.content).is_some()
        }) else {
            return Ok(None);
        };
        Ok(Some(row.draft.content.get("context_archive_seq").map_or(
            Ok(0),
            |value| {
                value
                    .as_i64()
                    .filter(|seq| *seq >= 0 && (*seq as u64) < row.seq)
                    .ok_or(StoreError::InconsistentState)
            },
        )?))
    }

    /// The model port owns the sealed payload. The Store checks its explicit Run
    /// scope before preserving a final attempt or any of its retry records.
    pub(crate) fn transport_update(
        &self,
        run_id: &str,
    ) -> Result<ModelTransportUpdate<'_>, StoreError> {
        let mut update = ModelTransportUpdate::Keep;
        for row in &self.rows {
            if row.draft.kind == RunRowKind::ModelCall {
                if let Some(retries) = row.draft.content["retries"].as_array() {
                    for retry in retries {
                        if let Some(transport) = retry.get("transport") {
                            validate_transport(run_id, transport)?;
                        }
                    }
                }
                update = match row.draft.content.get("transport") {
                    Some(transport) => {
                        validate_transport(run_id, transport)?;
                        ModelTransportUpdate::Set(transport)
                    }
                    None => ModelTransportUpdate::Clear,
                };
            }
        }
        if self.terminal.is_some() {
            update = ModelTransportUpdate::Clear;
        }
        Ok(update)
    }

    fn tool(&mut self, call_id: &str) -> Result<&mut ToolPointer, StoreError> {
        self.open
            .as_mut()
            .and_then(|open| open.tools.iter_mut().find(|tool| tool.call_id == call_id))
            .ok_or(StoreError::RequestConflict)
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;

    fn row(kind: RunRowKind, source_key: &str, content: Value) -> PreparedRow {
        PreparedRow::try_from(&super::super::RunCommitRow {
            kind,
            source_key: source_key.into(),
            content: content.as_object().expect("object draft").clone(),
        })
        .expect("valid draft row")
    }

    #[test]
    fn batch_uses_the_allocation_head_for_rows_receipt_and_context() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": { "role": "assistant", "content": "fixture", "tool_calls": [] }
                }),
            ),
        ];
        let plan = plan_commit_with_process_registry(subject, 11, 0, None, None, &rows, true)
            .expect("other subjects can advance the allocation head");
        assert_eq!(plan.first_seq, 12);
        assert_eq!(plan.version.journal_seq, 13);
        assert_eq!(plan.version.revision, 4);
        assert_eq!(
            plan.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [12, 13]
        );
        assert_eq!(
            plan.delta.message_coordinates,
            [super::super::ContextCoordinate { seq: 13, idx: 0 }]
        );
        assert!(plan.delta.covers_batch(subject, plan.version, rows.len()));
    }

    #[test]
    fn batch_rejects_a_stale_or_overflowing_allocation_head() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let rows = [row(
            RunRowKind::RunEnded,
            "end",
            json!({
                "outcome": "completed",
                "stop_reason": { "kind": "model_completed", "text": "fixture" },
            }),
        )];
        for head in [6, u64::MAX] {
            assert!(matches!(
                plan_commit_with_process_registry(subject, head, 0, None, None, &rows, true),
                Err(StoreError::InconsistentState),
            ));
        }
    }

    #[test]
    fn anywhere_mcp_state_commits_replacements_and_clear_in_fact_order() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let mut rows = vec![
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": (["first", "second", "third"].map(|id| json!({
                            "id": id, "name": "source.tool", "arguments": {},
                        }))),
                    },
                }),
            ),
        ];
        for (id, state) in [
            ("first", json!({"cursor": null})),
            ("second", json!({})),
            ("third", Value::Null),
        ] {
            rows.push(row(
                RunRowKind::ToolDispatched,
                &format!("{id}-dispatch"),
                json!({
                    "call_id": id, "arguments": {}, "allow_basis": {"kind": "fixture"},
                }),
            ));
            rows.push(row(
                RunRowKind::ToolEnded,
                &format!("{id}-result"),
                json!({
                    "call_id": id, "outcome": "completed", "state": state,
                    "message": {"role": "tool", "tool_call_id": id, "tool_name": "source.tool"},
                }),
            ));
        }
        let mut plan =
            plan_commit_with_process_registry(subject, 7, 0, None, None, &rows, true).unwrap();
        plan.record_tool_state("run").unwrap();
        assert!(matches!(
            plan.collect_tool_puts("s", "a", &mut Vec::new()),
            Err(StoreError::InconsistentState)
        ));
        let mut puts = Vec::new();
        let deletion = plan.delta.tool_state.pop().unwrap();
        plan.collect_tool_puts("s", "a", &mut puts).unwrap();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].value, "{}");
        assert_eq!(
            (puts[0].session_id, puts[0].agent_id, puts[0].updated_run),
            ("s", "a", "run")
        );
        plan.delta.tool_state.push(deletion);
        let [first, second, third] = plan.delta.tool_state.as_slice() else {
            panic!("each completed call must project one state change");
        };
        assert_eq!(first.entry.as_ref().unwrap().value, json!({"cursor": null}));
        assert_eq!(second.entry.as_ref().unwrap().value, json!({}));
        assert!(third.entry.is_none());
        let mut state = crate::store::ToolState::new();
        for change in plan.delta.tool_state {
            change.apply(&mut state);
        }
        assert!(crate::store::anywhere_mcp_state(&state, "source.tool").is_none());
    }

    /// HK-15: an adopted `pass` that carries a state update projects one
    /// tool-state change under the handler's `hook:{id}` key, with the row's
    /// own Run and step coordinates.
    #[test]
    fn hook_applied_pass_with_state_projects_one_hook_state_change() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "read", "name": "source.tool", "arguments": {}}],
                    },
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "applied",
                json!({
                    "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-1",
                    "action": "pass", "call_id": "read",
                    "state": {"denied_count": 0},
                }),
            ),
        ];
        let mut plan = plan_commit_with_process_registry(subject, 7, 0, None, None, &rows, true)
            .expect("a hook.applied row belongs to the open step");
        assert!(
            plan.delta.tool_state.is_empty(),
            "the projection happens in record_tool_state"
        );
        plan.record_tool_state("run").unwrap();
        let [change] = plan.delta.tool_state.as_slice() else {
            panic!("one hook.applied row must project exactly one state change");
        };
        assert_eq!(change.key, "hook:guard");
        assert_eq!(change.key, crate::store::hook_state_key("guard"));
        let entry = change.entry.as_ref().expect("an object replaces the state");
        assert_eq!(entry.value, json!({"denied_count": 0}));
        assert_eq!((&*entry.updated_run, entry.updated_step), ("run", 1));
        let mut state = crate::store::ToolState::new();
        change.clone().apply(&mut state);
        assert_eq!(
            crate::store::hook_state(&state, "guard", &["denied_count".to_owned()]).unwrap(),
            json!({"denied_count": 0}).as_object().unwrap().clone(),
        );
    }

    /// HK-04, HK-15: an adopted `rewrite` that also carries a state update
    /// produces both the tool's rewrite pointer and the handler's state change.
    #[test]
    fn hook_applied_rewrite_with_state_projects_the_rewrite_and_the_state() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let arguments = json!({"path": "/rewritten"});
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "read", "name": "source.tool", "arguments": {"path": "/original"}}],
                    },
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "applied",
                json!({
                    "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-1",
                    "action": "rewrite", "call_id": "read", "arguments": arguments,
                    "state": {"denied_count": 0},
                }),
            ),
        ];
        let mut plan = plan_commit_with_process_registry(subject, 7, 0, None, None, &rows, true)
            .expect("an adopted rewrite belongs to the open step");
        // HK-04: the committed rewrite pointer names the hook row and arguments.
        let open = plan.open.as_ref().expect("the step stays open");
        let [tool] = open.tools.as_slice() else {
            panic!("one proposed call")
        };
        let rewrite = tool.rewrite.as_ref().expect("the adopted rewrite");
        assert_eq!((rewrite.hook_seq, rewrite.hook_id.as_str()), (10, "guard"));
        assert_eq!(rewrite.arguments, arguments.as_object().unwrap().clone());
        assert!(plan.delta.tool_state.is_empty());
        plan.record_tool_state("run").unwrap();
        // HK-15: the same row's state update reaches the handler's key.
        let [change] = plan.delta.tool_state.as_slice() else {
            panic!("the rewrite row carries exactly one state change");
        };
        assert_eq!(change.key, "hook:guard");
        let entry = change.entry.as_ref().expect("an object replaces the state");
        assert_eq!(entry.value, json!({"denied_count": 0}));
        assert_eq!((&*entry.updated_run, entry.updated_step), ("run", 1));
        assert_eq!(
            plan.rows
                .iter()
                .filter(|row| row.hook_state.is_some())
                .count(),
            1,
            "only the hook row declares a state replacement",
        );
    }

    /// HK-04: an adopted `rewrite` without a state update leaves the
    /// tool-state projection untouched, exactly as before HK-15.
    #[test]
    fn hook_applied_rewrite_without_state_projects_no_tool_state() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "read", "name": "source.tool", "arguments": {"path": "/original"}}],
                    },
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "applied",
                json!({
                    "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-1",
                    "action": "rewrite", "call_id": "read", "arguments": {"path": "/rewritten"},
                }),
            ),
        ];
        let mut plan = plan_commit_with_process_registry(subject, 7, 0, None, None, &rows, true)
            .expect("an adopted rewrite belongs to the open step");
        assert!(plan.open.as_ref().unwrap().tools[0].rewrite.is_some());
        assert!(plan.rows.iter().all(|row| row.hook_state.is_none()));
        plan.record_tool_state("run").unwrap();
        assert!(plan.delta.tool_state.is_empty());
    }

    /// HK-15: several hook rows in one batch project in fact order, and a
    /// `null` state clears the handler's key.
    #[test]
    fn hook_applied_rows_project_in_fact_order_and_null_clears() {
        let subject = RunVersion {
            journal_seq: 7,
            revision: 3,
        };
        let rows = [
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1,
                    "outcome": "completed",
                    "retries": [],
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "read", "name": "source.tool", "arguments": {}}],
                    },
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "first",
                json!({
                    "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-1",
                    "action": "pass", "call_id": "read", "state": {"denied_count": 0},
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "second",
                json!({
                    "hook_id": "guard", "hook_event": "pre_tool", "event_id": "evt-2",
                    "action": "pass", "call_id": "read", "state": null,
                }),
            ),
            row(
                RunRowKind::HookApplied,
                "third",
                json!({
                    "hook_id": "tracker", "hook_event": "pre_tool", "event_id": "evt-3",
                    "action": "pass", "call_id": "read", "state": {"seen": 1},
                }),
            ),
        ];
        let mut plan = plan_commit_with_process_registry(subject, 7, 0, None, None, &rows, true)
            .expect("hook rows belong to the open step");
        plan.record_tool_state("run").unwrap();
        let changes = plan.delta.tool_state.as_slice();
        assert_eq!(
            changes
                .iter()
                .map(|change| change.key.as_str())
                .collect::<Vec<_>>(),
            ["hook:guard", "hook:guard", "hook:tracker"],
        );
        assert!(changes[0].entry.is_some());
        assert!(changes[1].entry.is_none(), "a null state clears the key");
        assert_eq!(changes[2].entry.as_ref().unwrap().value, json!({"seen": 1}),);
        // Applying in fact order leaves the later fact standing.
        let mut state = crate::store::ToolState::new();
        for change in plan.delta.tool_state {
            change.apply(&mut state);
        }
        assert!(!state.contains_key("hook:guard"));
        assert!(state.contains_key("hook:tracker"));
    }
}

pub(crate) enum ModelTransportUpdate<'a> {
    Keep,
    Clear,
    Set(&'a Value),
}

impl ModelTransportUpdate<'_> {
    pub(crate) fn into_columns(self) -> (bool, Option<String>) {
        match self {
            Self::Keep => (false, None),
            Self::Clear => (true, None),
            Self::Set(value) => (true, Some(value.to_string())),
        }
    }
}

pub(crate) fn decode_last_model_transport(
    run_id: &str,
    content: Option<&str>,
) -> Result<Option<Value>, StoreError> {
    let Some(content) = content else {
        return Ok(None);
    };
    let value = serde_json::from_str(content).map_err(|_| StoreError::InconsistentState)?;
    validate_transport(run_id, &value).map_err(|_| StoreError::InconsistentState)?;
    Ok(Some(value))
}

fn validate_transport(run_id: &str, value: &Value) -> Result<(), StoreError> {
    let fields = value.as_object().ok_or(StoreError::RequestConflict)?;
    if fields.len() != 3
        || value["run_id"].as_str() != Some(run_id)
        || !value["source"].as_str().is_some_and(valid_identifier)
        || value["data"].is_null()
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

pub(super) fn valid_tool_end(outcome: &str, interruption: Option<&str>, dispatched: bool) -> bool {
    match (outcome, interruption) {
        ("completed", _) | ("interrupted", Some("unknown")) => dispatched,
        ("denied", _) | ("interrupted", Some("not_started")) => !dispatched,
        ("failed", _) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn message(content: &str) -> Value {
        json!({"role": "assistant", "content": content, "tool_calls": []})
    }

    fn prepared(kind: RunRowKind, source_key: &str, content: Value) -> PreparedRow {
        PreparedRow::try_from(&super::super::RunCommitRow {
            kind,
            source_key: source_key.into(),
            content: content.as_object().expect("object draft").clone(),
        })
        .expect("valid draft row")
    }

    // @proves V-19
    #[test]
    fn usage_tail_reuses_the_same_model_shape_and_never_counts_the_reply_twice() {
        use crate::store::compaction::usage::RunUsage;
        let rows = [
            prepared(RunRowKind::StepStarted, "step", json!({})),
            prepared(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1, "outcome": "completed", "retries": [],
                    "usage": {"prompt_tokens": 42, "completion_tokens": 7},
                    "message": {"role":"assistant", "content":"already counted", "tool_calls":[
                        {"id":"c", "name":"Read", "arguments":{}}
                    ]},
                }),
            ),
            prepared(
                RunRowKind::ToolDispatched,
                "dispatch",
                json!({
                    "call_id":"c", "arguments":{}, "allow_basis":{},
                }),
            ),
            prepared(
                RunRowKind::ToolEnded,
                "result",
                json!({
                    "call_id":"c", "outcome":"completed",
                    "message":{"role":"tool", "tool_call_id":"c", "content":"12345678"},
                }),
            ),
            prepared(RunRowKind::StepEnded, "end", json!({"outcome":"completed"})),
        ];
        let previous = RunVersion {
            journal_seq: 4,
            revision: 2,
        };
        let plan =
            plan_commit_with_process_registry(previous, 4, 0, None, None, &rows, true).unwrap();
        let (reply, result) = plan.rows.split_at(3);
        assert!(matches!(
            RunUsage::plan(Some(900), reply, Some("invalid")),
            Ok(RunUsage::Ready(Some(49)))
        ));
        assert!(matches!(
            RunUsage::plan(None, result, None),
            Ok(RunUsage::Ready(None))
        ));
        for (model, expected) in [
            (json!({"provider":"openai-responses"}), 51),
            (
                json!({"provider":"openai-responses", "extra_body":{"input":null}}),
                49,
            ),
        ] {
            let config = json!({"model":model, "unrelated":"\u{0}"}).to_string();
            assert!(
                matches!(RunUsage::plan(Some(900), &plan.rows, Some(&config)),
                Ok(RunUsage::Ready(Some(n))) if n == expected)
            );
            let RunUsage::NeedsModel(tail) = RunUsage::plan(Some(49), result, None).unwrap() else {
                panic!("unloaded model requires a scoped lookup")
            };
            assert_eq!(tail.with_model(&model.to_string()).unwrap(), Some(expected));
            assert_eq!(tail.with_config(&config).unwrap(), Some(expected));
        }
    }

    // @proves SA-04
    #[test]
    fn answer_locator_uses_the_selected_model_row_even_for_empty_text() {
        let previous = RunVersion {
            journal_seq: 4,
            revision: 2,
        };
        let rows = [
            prepared(RunRowKind::StepStarted, "step", json!({})),
            prepared(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "attempts": 1, "outcome": "completed", "retries": [],
                    "message": message(""),
                }),
            ),
        ];
        let plan = plan_commit_with_process_registry(
            previous,
            previous.journal_seq,
            0,
            None,
            None,
            &rows,
            true,
        )
        .expect("empty model answer is valid");
        assert_eq!(plan.subagent_answer(), Some((plan.rows[1].seq, "")));
        let calling = json!({"role": "assistant", "content": "work", "tool_calls": [{"id": "c"}]});
        assert_eq!(super::subagent_answer(Some("completed"), &calling), None);
        assert_eq!(
            super::subagent_answer(Some("failed"), &message("work")),
            None
        );
    }
}
