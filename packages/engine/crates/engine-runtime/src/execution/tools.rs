use anywhere_engine_core::{
    INTERRUPTED_TOOL_TEXT, Message, PortError, PortFuture, SystemReminder, ToolCall, ToolMessage,
    ToolOutcome, ToolPort, ToolStatus,
};
use anywhere_engine_store::store::{
    BlockCheckpoint, BlockStart, BlockingStore, CommittedToolRewrite, LeaseStore, LeaseToken, RunCommitStore, RunIntakeStore,
    RunCommitRow, RunRowKind, StoreError, tool_duration_ms,
};
use serde_json::{Map, Value, json};
use tokio::sync::Mutex;

use crate::message_codec::{decode_fields, encode_fields, encode_message};
use crate::run_state::{CommitIntent, EffectiveConfig, IntakeError, LogicalStep, RunIdentity, RunState, RunStateError, tool_result_char_limit};

use super::{
    ApprovedTool, ApprovedToolAuthorization, PreToolConsult, PreToolOutcome, PreToolRequest, Resident, RunTools,
    ToolAuthorization, ToolCompletion, committed_hook_states, hook_denial_text,
    blocking::{BlockContinuation, WaitAction, approved_tool, resume_call, wait_action},
    lease::RunControl,
    record::fact,
    write::{RunWrites, check_commit_window},
};

pub(super) struct ToolRecorder<'a, 'claim, S, T, F> {
    pub store: &'a RunWrites<'claim, S>,
    pub tools: &'a T,
    pub window: &'a RunControl,
    pub resident: &'a Mutex<Resident<F>>,
    pub database_now: f64,
    pub wall_sampled_at: tokio::time::Instant,
}

impl<S: LeaseStore + RunCommitStore + RunIntakeStore + BlockingStore, T: RunTools, F: Send> ToolPort
    for ToolRecorder<'_, '_, S, T, F>
{
    fn orders_batch(&self, call: &ToolCall) -> bool {
        self.tools.orders_tool_batch(call)
    }

    fn conflicts(&self, earlier: &ToolCall, later: &ToolCall) -> bool {
        self.tools.tool_calls_conflict(earlier, later)
    }

    fn execute<'a>(&'a self, call: &'a ToolCall) -> PortFuture<'a, Result<ToolOutcome, PortError>> {
        Box::pin(async move {
            let (config, inherited_context, run_id, saved_rewrite, hook_states) = {
                let resident = self.resident.lock().await;
                if resident.blocks.is_awaiting(&call.id) {
                    return Ok(ToolOutcome::Suspended);
                }
                if let Some(block) = resident.blocks.answered.get(&call.id).cloned() {
                    let run = resident.state.identity().clone();
                    drop(resident);
                    return self.resume(&run, call, &block).await;
                }
                if resident.dispatched.contains_key(&call.id) {
                    drop(resident);
                    return self.end(call, ToolCompletion::Unknown, None).await;
                }
                let context = (call.argument_error.is_empty() && self.tools.uses_dispatch_context(call))
                    .then(|| resident.state.committed().context.clone());
                let config = resident.state.tool_config()?;
                // HK-03 / HK-05: the committed hook state is read by the two
                // decision timings only, and only when the adapter has a chain
                // and the config declares a handler for one of them. Any other
                // call hands the adapter the empty state, which it never opens.
                let hook_states = (self.tools.decision_hooks_enabled() && has_decision_hook(&config.value))
                    .then(|| committed_hook_states(&resident.state.committed().tool_state))
                    .unwrap_or_default();
                (config, context, resident.state.identity().clone(),
                    resident.tool_rewrites.get(&call.id).cloned(),
                    hook_states)
            };
            // HK-03/HK-04: the model's own arguments must decode before the product
            // is asked, and only a fresh call is asked — a resumed approval already
            // carries its effective arguments (D-06, HK-07).
            let preparation = super::ToolPreparation { control: self.window, lease: self.store.token, run_id: &run_id.run_id };
            let mut pre_tool_applied = Vec::new();
            let (call, hook_basis, rewritten_by, event_id) = if let Some(saved) = saved_rewrite {
                let mut call = rewrite(call, saved.arguments).ok_or(IntakeError::InvalidProjection)?;
                call.argument_error.clear();
                let basis = Map::from_iter([("rewritten_by".into(), json!(saved.hook_id))]);
                (call, Some(basis), Some(saved.hook_id), None)
            } else if call.argument_error.is_empty() {
                let outcome = self.window.external(self.tools.pre_tool(PreToolRequest {
                    run: &run_id,
                    config: &config,
                    call,
                    hook_states: &hook_states,
                })).await??;
                let outcome = outcome.map(|PreToolConsult { outcome, applied }| {
                    pre_tool_applied = applied;
                    outcome
                });
                match outcome {
                    None => (call.clone(), None, None, None),
                    Some(PreToolOutcome::Deny { basis, text }) => {
                        let rows = pre_tool_applied.iter().map(|answer| answer.row("pre_tool", Some(("call_id", &call.id)))).collect::<Vec<_>>();
                        return self.deny_with_applied(call, basis, text, &rows).await;
                    }
                    Some(PreToolOutcome::Pass { basis }) => (call.clone(), Some(basis), None, None),
                    Some(PreToolOutcome::Rewrite { arguments, rewritten_by, event_id, basis }) => {
                        // HK-04: the rewritten arguments replace the call from here on;
                        // the model's own set stays in `model.call`.
                        let Some(mut rewritten) = rewrite(call, arguments) else {
                            let mut basis = basis;
                            basis.insert("rewritten_by".into(), json!(rewritten_by));
                            let reason = "The rewritten tool arguments are not a valid JSON object.";
                            let rows = pre_tool_applied.iter().filter(|answer| answer.action == "pass")
                                .map(|answer| answer.row("pre_tool", Some(("call_id", &call.id)))).collect::<Vec<_>>();
                            return self.deny_with_applied(call, basis, hook_denial_text(reason, None), &rows).await;
                        };
                        rewritten.argument_error.clear();
                        (rewritten, Some(basis), Some(rewritten_by), Some(event_id))
                    }
                }
            } else {
                (call.clone(), None, None, None)
            };
            let call = &call;
            let (authorization, approval_applied) = if call.argument_error.is_empty() {
                self.window.external(self.tools.prepare_for_run_with_hooks(
                    &config, call, inherited_context.as_deref(), &preparation, &hook_states,
                )).await??
            } else {
                (ToolAuthorization::InvalidParams {
                    reason: format!("{}\nThe tool was not dispatched.", call.argument_error),
                }, Vec::new())
            };
            // HK-04: a rewrite that fails the tool's own validation is a pre_tool
            // denial that keeps the rewriter's identity.
            let authorization = match (authorization, rewritten_by.as_ref()) {
                (ToolAuthorization::InvalidParams { reason }, Some(rewritten_by)) => {
                    let mut basis = hook_basis.clone().unwrap_or_default();
                    basis.insert("rewritten_by".into(), json!(rewritten_by));
                    let reason = format!("rewritten arguments are invalid: {reason}");
                    ToolAuthorization::Deny { basis, reason: hook_denial_text(&reason, None) }
                }
                (authorization, _) => authorization,
            };
            let mut rows = pre_tool_applied.iter().filter(|answer| answer.action != "rewrite")
                .map(|answer| answer.row("pre_tool", Some(("call_id", &call.id)))).collect::<Vec<_>>();
            if let (Some(hook_id), Some(event_id)) = (rewritten_by, event_id)
                && matches!(authorization, ToolAuthorization::Allow { .. }
                    | ToolAuthorization::Delivery { .. } | ToolAuthorization::Ask { .. })
            {
                let arguments = encode_fields(&call.arguments)?;
                let mut resident = self.resident.lock().await;
                self.window.check()?;
                let mut content = json!({
                    "hook_event": "pre_tool", "action": "rewrite", "hook_id": hook_id,
                    "event_id": event_id, "call_id": call.id, "arguments": arguments,
                });
                if let Some(answer) = pre_tool_applied.iter().find(|answer| {
                    answer.action == "rewrite" && answer.hook_id == hook_id && answer.event_id == event_id
                }) {
                    content["state"] = answer.state.clone();
                }
                rows.push(fact(resident.state.identity(), resident.state.committed().step.number(),
                    RunRowKind::HookApplied, content)?);
                resident.commit_tool_facts(self.store, &rows).await?;
                rows.clear();
                let hook_seq = resident.state.committed().version.journal_seq;
                resident.tool_rewrites.insert(call.id.clone(), CommittedToolRewrite {
                    hook_seq, hook_id, arguments,
                });
            }
            rows.extend(approval_applied.iter().map(|answer| answer.row("approval", Some(("call_id", &call.id)))));
            let authorization = with_hook_basis(authorization, hook_basis.as_ref());
            match authorization {
                ToolAuthorization::Deny { basis, reason } => self.deny_with_applied(call, basis, reason, &rows).await,
                ToolAuthorization::InvalidParams { reason } => {
                    let result = ToolMessage::new(call, reason, ToolStatus::InvalidParams);
                    self.end_with_applied(call, ToolCompletion::Result(result), None, &rows).await
                }
                ToolAuthorization::Allow { basis } => self.dispatch(call, &config, basis, None, rows).await,
                ToolAuthorization::Delivery { basis, action, result } => {
                    self.dispatch_delivery(call, basis, action, result, None, rows).await
                }
                ToolAuthorization::Ask { action, basis, reviewer, timeout } => {
                    if action.name != call.name {
                        return Err(IntakeError::InvalidProjection.into());
                    }
                    let deadline = self.store.block_deadline(timeout).await?;
                    self.open(call, BlockStart::Approval { action, reason: basis, reviewer, deadline }, rows).await
                }
            }
        })
    }
}

impl<S: LeaseStore + RunCommitStore + RunIntakeStore + BlockingStore, T: RunTools, F: Send>
    ToolRecorder<'_, '_, S, T, F>
{
    async fn resume(
        &self,
        run: &RunIdentity,
        call: &ToolCall,
        block: &BlockCheckpoint,
    ) -> Result<ToolOutcome, PortError> {
        match resume_call(call, block)? {
            BlockContinuation::Pending => Ok(ToolOutcome::Suspended),
            BlockContinuation::Settled { result, deny_basis } => {
                self.end(call, ToolCompletion::Result(result), deny_basis).await
            }
            BlockContinuation::Approved(approved_call) => {
                let history = match self.store.approved_config(run, call, block).await {
                    Ok(history) => history,
                    Err(error) => match error.downcast_ref::<StoreError>() {
                        Some(StoreError::UnverifiedProduct) => {
                            let basis = Map::from_iter([("source".into(), json!("approval_product_revoked"))]);
                            return self.deny(call, basis, "Current product authorization has been revoked.".into()).await;
                        }
                        Some(StoreError::InconsistentState | StoreError::UnsupportedJournalFormat) => {
                            let result = ToolMessage::new(
                                call,
                                "Could not verify the historical configuration for the approved action. The tool was not executed.",
                                ToolStatus::Failed,
                            );
                            return self.end(call, ToolCompletion::Result(result), None).await;
                        }
                        _ => return Err(error),
                    },
                };
                let config = EffectiveConfig { source_seq: history.source_seq, value: history.value.into() };
                let evidence = approved_tool(block, &history.provenance)?;
                let preparation = super::ToolPreparation { control: self.window, lease: self.store.token, run_id: &run.run_id };
                let authorization = self.window.external(
                    self.tools.revalidate_approved_for_run(&config, &approved_call, &evidence, &preparation),
                ).await??;
                match authorization {
                    ApprovedToolAuthorization::Allow => {
                        self.dispatch(&approved_call, &config, Map::new(), Some(&evidence), Vec::new()).await
                    }
                    ApprovedToolAuthorization::Delivery { action, result } => {
                        self.dispatch_delivery(&approved_call, Map::new(), action, result, Some(evidence.block_id), Vec::new()).await
                    }
                    ApprovedToolAuthorization::InvalidParams { reason } => {
                        let result = ToolMessage::new(call, reason, ToolStatus::InvalidParams);
                        self.end(call, ToolCompletion::Result(result), None).await
                    }
                    ApprovedToolAuthorization::Deny { basis, reason } => self.deny(call, basis, reason).await,
                }
            }
        }
    }

    async fn open(
        &self,
        call: &ToolCall,
        start: BlockStart,
        mut rows: Vec<RunCommitRow>,
    ) -> Result<ToolOutcome, PortError> {
        use anywhere_engine_store::store::{ApprovalReviewer, ai_review::AiReviewTarget};

        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let block_id = start.id(&resident.state.identity().run_id, &call.id);
        let row = start.row(&block_id, &call.id)?;
        rows.push(row);
        // BL-12 only: the dispatch row is still in this batch, so the lease
        // release is this commit. An external wait was dispatched earlier and
        // still releases through park (S-02).
        let release = matches!(start, BlockStart::Wait(anywhere_engine_store::store::WaitStart::Inbox { .. }))
            && rows.iter().any(|row| row.kind == RunRowKind::ToolDispatched)
            && sole_unsettled_call(&resident.state, &call.id);
        let intent = if release { CommitIntent::Park } else { CommitIntent::Advance };
        let (write_by, _) = resident.submit_tool_batch(self.store, &rows, intent).await?;
        if release {
            resident.released_lease = true;
            // There is no remaining call on this claim to observe the block.
            return Ok(ToolOutcome::Suspended);
        }
        let seq = resident.state.committed().version.journal_seq;
        let review = matches!(start, BlockStart::Approval { reviewer: ApprovalReviewer::Ai, .. })
            .then(|| {
                let run = resident.state.identity();
                AiReviewTarget {
                    product_id: run.product_id.clone(),
                    session_id: run.session_id.clone(),
                    agent_id: run.agent_id.clone(),
                    run_id: run.run_id.clone(),
                    block_id: block_id.clone(),
                    call_id: call.id.clone(),
                    started_seq: seq,
                }
            });
        resident.blocks.opened(call, block_id, seq);
        drop(resident);
        if let Some(review) = review {
            self.store
                .confirm_dispatch_authority(
                    write_by,
                    anywhere_engine_store::store::LeaseReadPurpose::ReceiptCoverable,
                )
                .await?;
            self.window.check()?;
            self.tools.submit_ai_review(review);
        }
        Ok(ToolOutcome::Suspended)
    }

    async fn deny(
        &self,
        call: &ToolCall,
        basis: Map<String, Value>,
        reason: String,
    ) -> Result<ToolOutcome, PortError> {
        self.deny_with_applied(call, basis, reason, &[]).await
    }

    async fn deny_with_applied(
        &self, call: &ToolCall, basis: Map<String, Value>, reason: String, rows: &[RunCommitRow],
    ) -> Result<ToolOutcome, PortError> {
        self.end_with_applied(
            call,
            ToolCompletion::Result(ToolMessage::new(call, reason, ToolStatus::Denied)),
            Some(Value::Object(basis)),
            rows,
        ).await
    }

    async fn dispatch(
        &self,
        call: &ToolCall,
        config: &EffectiveConfig,
        basis: Map<String, Value>,
        approval: Option<&ApprovedTool<'_>>,
        mut rows: Vec<RunCommitRow>,
    ) -> Result<ToolOutcome, PortError> {
        let (run, step, dispatch_by, tool_state, tool_batch_position, pending_rows) = {
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            let run = resident.state.identity().clone();
            let tool_batch_position = batch_position(&resident.state.committed().step, call);
            let mut fields = match approval {
                Some(approval) => Map::from_iter([("block_id".into(), json!(approval.block_id))]),
                None => {
                    let mut fields = direct_dispatch_fields(&resident, call, basis)?;
                    if let Some(evidence) = self.tools.mcp_execution(call) {
                        fields.insert("mcp_execution".into(), Value::Object(evidence));
                    }
                    if let Some(execution) = self.tools.bash_execution(call) {
                        fields.insert("bash_execution".into(), json!(execution));
                    }
                    fields
                }
            };
            fields.insert("call_id".into(), json!(call.id));
            let step = resident.state.committed().step.number();
            rows.push(fact(&run, step, RunRowKind::ToolDispatched, Value::Object(fields))?);
            // S-02: an external effect is committed before it is handed out.
            // A tool that declares it only decides an inbox wait keeps the
            // dispatch row until that decision is known, so a wait can share
            // that commit (BL-12) and a skip can share the result (BL-22).
            // Every other call is committed before it runs (S-02).
            let defer_dispatch = call.inbox_wait_only && approval.is_none();
            if defer_dispatch {
                let tool_state = resident.state.committed().tool_state.clone();
                (run, step, None, tool_state, tool_batch_position, rows)
            } else {
                let (dispatch_by, dispatched_at) = resident.commit_tool_facts(self.store, &rows).await?;
                let dispatched_at = dispatched_at.filter(|at| at.is_finite() && *at > 0.0)
                    .ok_or(IntakeError::InvalidProjection)?;
                resident.blocks.settled(call);
                resident.dispatched.insert(call.id.clone(), Some(dispatched_at));
                let tool_state = resident.state.committed().tool_state.clone();
                (run, step, Some(dispatch_by), tool_state, tool_batch_position, Vec::new())
            }
        };
        let completion = if let Some(dispatch_by) = dispatch_by {
            self.store
                .confirm_dispatch_authority(
                    dispatch_by,
                    anywhere_engine_store::store::LeaseReadPurpose::ReceiptCoverable,
                )
                .await?;
            self.window.external(async {
                check_commit_window(dispatch_by)?;
                let fence = super::DispatchFence::new(dispatch_by, self.store.token, &run.run_id, Some(step), tool_batch_position);
                Ok::<_, StoreError>(match approval {
                    Some(evidence) => self.tools
                        .execute_approved_fenced_with_tool_state(config, call, evidence, &fence, &tool_state)
                        .await,
                    None => self.tools.execute_fenced_with_tool_state(config, call, &fence, &tool_state).await,
                })
            }).await??
        } else {
            let deadline = tokio::time::Instant::now() + super::write::COMMIT_WINDOW;
            let fence = super::DispatchFence::new(
                deadline,
                self.store.token,
                &run.run_id,
                Some(step),
                tool_batch_position,
            );
            self.window
                .external(self.tools.execute_fenced_with_tool_state(
                    config, call, &fence, &tool_state,
                ))
                .await?
        };
        match completion {
            ToolCompletion::Suspended(wait) => match wait_action(self.store, &run, call, wait).await? {
                WaitAction::Open(start) => self.open(call, start, pending_rows).await,
                WaitAction::Settle(result) => {
                    self.end_with_applied(call, ToolCompletion::Result(result), None, &pending_rows).await
                }
            },
            completion => self.end_with_applied(call, completion, None, &pending_rows).await,
        }
    }

    async fn dispatch_delivery(
        &self,
        call: &ToolCall,
        basis: Map<String, Value>,
        action: anywhere_engine_store::store::ToolDeliveryAction,
        mut result: ToolMessage,
        approved_block_id: Option<&str>,
        mut rows: Vec<RunCommitRow>,
    ) -> Result<ToolOutcome, PortError> {
        if result.tool_call_id != call.id || result.tool_name != call.name
            || result.outcome != ToolStatus::Completed
        {
            return Err(IntakeError::InvalidProjection.into());
        }
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let run = resident.state.identity();
        let step = resident.state.committed().step.number();
        let mut fields = match approved_block_id {
            Some(block_id) => Map::from_iter([("block_id".into(), json!(block_id))]),
            None => direct_dispatch_fields(&resident, call, basis)?,
        };
        fields.insert("call_id".into(), json!(call.id));
        result.duration_ms = Some(0.0);
        let dispatch_index = rows.len();
        rows.extend([
            fact(run, step, RunRowKind::ToolDispatched, Value::Object(fields))?,
            fact(run, step, RunRowKind::ToolEnded, json!({
                "call_id": call.id,
                "outcome": "completed",
                "message": encode_message(&Message::Tool(result))?,
            }))?,
        ]);
        // SA-01: the only call of the step closes in this same commit. The
        // buffered model preface rides along inside the commit.
        if sole_unsettled_call(&resident.state, &call.id) {
            rows.push(fact(
                run,
                step,
                RunRowKind::StepEnded,
                json!({ "outcome": "completed" }),
            )?);
        }
        let delivery = anywhere_engine_store::store::ToolDelivery {
            dispatch_source_key: &rows[dispatch_index].source_key,
            action: &action,
        };
        resident.submit_tool_batch(self.store, &rows, CommitIntent::Deliver(delivery)).await?;
        // This batch's final projected message comes from ToolEnded. A
        // recovered snapshot of a closed step has no open-step tool results.
        let Some(Message::Tool(message)) = resident.state.committed().context.last()
            .filter(|message| matches!(message, Message::Tool(result)
                if result.tool_call_id == call.id && result.tool_name == call.name))
        else {
            return Err(IntakeError::InvalidProjection.into());
        };
        let message = message.clone();
        resident.blocks.settled(call);
        Ok(ToolOutcome::Settled(message))
    }

    async fn end(
        &self,
        call: &ToolCall,
        completion: ToolCompletion,
        deny_basis: Option<Value>,
    ) -> Result<ToolOutcome, PortError> {
        self.end_with_applied(call, completion, deny_basis, &[]).await
    }

    async fn end_with_applied(
        &self, call: &ToolCall, completion: ToolCompletion, deny_basis: Option<Value>, rows: &[RunCommitRow],
    ) -> Result<ToolOutcome, PortError> {
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let dispatch = resident.dispatched.get(&call.id).copied();
        let dispatched = dispatch.is_some()
            || rows.iter().any(|row| {
                row.kind == RunRowKind::ToolDispatched && row.content["call_id"] == call.id
            });
        let same_call = |result: &ToolMessage| {
            result.tool_call_id == call.id && result.tool_name == call.name
        };
        let mut dispatch_error = None;
        let mut workspace_update = None;
        let mut file_change = None;
        let mut file_changes = None;
        let mut mcp_state = None;
        let (mut result, background_process, tool_state_update, source_bounded) = match completion {
            ToolCompletion::DispatchFailure { code, certainty } if dispatched => {
                use super::ToolDispatchCertainty::{NotSent, SentKnown, SentNotExecuted, SentUnknown};
                let (stage, certainty, detail, result) = match certainty {
                    SentUnknown => (
                        "sent", "unknown", "The operation may have executed. Verify its effect before starting another request.",
                        result_unknown(call),
                    ),
                    certainty => {
                        let (stage, certainty) = match certainty {
                            NotSent => ("not_sent", "not_executed"),
                            SentNotExecuted => ("sent", "not_executed"),
                            SentKnown => ("sent", "known"),
                            SentUnknown => unreachable!(),
                        };
                        (stage, certainty, "The device operation failed.", ToolMessage::new(call, code, ToolStatus::Failed))
                    }
                };
                dispatch_error = Some(json!({"code":code,"detail":detail,"dispatch_stage":stage,"result_certainty":certainty}));
                (result, None, None, false)
            }
            ToolCompletion::Result(result)
                if same_call(&result) && result.outcome != ToolStatus::Interrupted => (result, None, None, false),
            ToolCompletion::SourceBounded(result) if dispatched && same_call(&result)
                && matches!(result.outcome, ToolStatus::Completed | ToolStatus::Failed) => (result, None, None, true),
            ToolCompletion::Background { result, background_process }
                if dispatched && same_call(&result) && result.outcome == ToolStatus::Completed
                    && background_process.get("execution_call_id").and_then(Value::as_str) == Some(call.id.as_str()) => {
                (result, Some(background_process), None, false)
            }
            ToolCompletion::WithWorkspaces { result, workspaces }
                if dispatched && same_call(&result) && result.outcome == ToolStatus::Completed => {
                workspace_update = Some(workspaces);
                (result, None, None, false)
            }
            ToolCompletion::WithToolState { result, tool_state_update }
                if dispatched && same_call(&result)
                    && matches!(result.outcome, ToolStatus::Completed | ToolStatus::Failed) => {
                (result, None, (!tool_state_update.is_empty()).then_some(tool_state_update), false)
            }
            ToolCompletion::WithAnywhereMcpState { result, state }
                if dispatched && same_call(&result) && result.outcome == ToolStatus::Completed => {
                mcp_state = Some(state);
                (result, None, None, false)
            }
            ToolCompletion::WithFileChanges { result, file_changes: declarations }
                if dispatched && same_call(&result) && matches!(result.outcome,
                    ToolStatus::Completed | ToolStatus::Failed | ToolStatus::Interrupted) => {
                file_changes = Some(declarations);
                let result = if result.outcome == ToolStatus::Interrupted {
                    let mut unknown = result_unknown(call);
                    unknown.content = result.content;
                    unknown
                } else { result };
                (result, None, None, false)
            }
            ToolCompletion::WithFileChange { result, file_change: declaration }
                if dispatched && same_call(&result) && result.outcome == ToolStatus::Completed => {
                    file_change = Some(declaration);
                    (result, None, None, false)
                }
            ToolCompletion::Result(_) | ToolCompletion::SourceBounded(_) | ToolCompletion::Background { .. }
                | ToolCompletion::WithToolState { .. } | ToolCompletion::WithAnywhereMcpState { .. }
                | ToolCompletion::WithWorkspaces { .. }
                | ToolCompletion::WithFileChanges { .. } | ToolCompletion::WithFileChange { .. } if dispatched => {
                (result_unknown(call), None, None, false)
            }
            ToolCompletion::Unknown => (result_unknown(call), None, None, false),
            _ => return Err(IntakeError::InvalidProjection.into()),
        };
        if !source_bounded && dispatch_error.is_none() && !result.content.is_empty()
            && matches!(result.outcome, ToolStatus::Completed | ToolStatus::Failed)
        {
            let config = resident.state.tool_config()?;
            let step = &resident.state.committed().step;
            let position = batch_position(step, call);
            let limit = tool_result_char_limit(&config, position);
            if let Some((preview_end, _)) = result.content.char_indices().nth(limit) {
                let step = step.number();
                let run_id = resident.state.identity().run_id.clone();
                drop(resident);
                let deadline = self.window.deadline().ok_or(RunStateError::LeaseLost)?;
                let fence = super::DispatchFence::new(deadline, self.store.token, &run_id, Some(step), position);
                let reference = self.window.external(
                    self.tools.publish_tool_text(&config, call, &result.content, &fence),
                ).await?;
                let size = result.content.len() as u64;
                result.content.truncate(preview_end);
                result.system_reminders.push(tool_text_reminder(reference, size));
                resident = self.resident.lock().await;
                self.window.check()?;
            }
        }
        let now = self.database_now + self.wall_sampled_at.elapsed().as_secs_f64();
        result.duration_ms = dispatch.flatten()
            .and_then(|started_at| tool_duration_ms(started_at, now.max(started_at)));
        let message = result.clone();
        let mut content = json!({
            "call_id": call.id,
            "outcome": outcome_name(result.outcome),
            "message": encode_message(&Message::Tool(result))?,
        });
        if let Some(process) = background_process {
            content["background_process"] = Value::Object(process);
        }
        if let Some(workspaces) = workspace_update {
            content["workspaces"] = serde_json::to_value(workspaces)
                .map_err(|_| IntakeError::InvalidProjection)?;
        }
        if let Some(update) = tool_state_update {
            content["tool_state_update"] = Value::Object(update);
        }
        if let Some(state) = mcp_state {
            content["state"] = state;
        }
        if let Some(changes) = file_changes {
            content["file_changes"] = Value::Array(changes.into_iter().map(Value::Object).collect());
        }
        if let Some(declaration) = file_change {
            content["file_change"] = Value::Object(declaration);
        }
        if source_bounded {
            content["text_result_policy"] = json!("source_bounded");
        }
        if content["outcome"] == "interrupted" {
            content["interruption"] = "unknown".into();
            content["error"] = dispatch_error.take().unwrap_or_else(|| result_unknown_error());
        }
        if let Some(error) = dispatch_error {
            content["error"] = error;
        }
        if let Some(basis) = deny_basis {
            content["deny_basis"] = basis;
        }
        let row = fact(
            resident.state.identity(), resident.state.committed().step.number(), RunRowKind::ToolEnded, content,
        )?;
        // C-05: the result rides in the pending buffer until the next commit —
        // normally this step's close batch (C-03). The kernel keeps working with
        // the local message; the committed view catches up at the close.
        if rows.is_empty() {
            resident.state.hold_tool_end(row)?;
        } else {
            let mut batch = rows.to_vec();
            batch.push(row);
            resident.commit_tool_facts(self.store, &batch).await?;
        }
        resident.blocks.settled(call);
        resident.dispatched.remove(&call.id);
        Ok(ToolOutcome::Settled(message))
    }
}

/// L-05. True when every other call this step declared already has a result.
/// The call about to suspend or close counts as accounted for.
fn sole_unsettled_call(state: &RunState<LeaseToken>, call_id: &str) -> bool {
    let LogicalStep::Open { reply: Some(reply), .. } = &state.committed().step else {
        return false;
    };
    if reply.tool_calls.is_empty() {
        return false;
    }
    let pending = state.pending_tool_end_call_ids();
    reply.tool_calls.iter().all(|call| {
        call.id == call_id
            || pending.contains(&call.id)
            || state
                .committed()
                .completed_tools
                .iter()
                .any(|tool| tool.tool_call_id == call.id)
    })
}

fn batch_position(step: &LogicalStep, call: &ToolCall) -> Option<(usize, usize)> {
    let LogicalStep::Open { reply: Some(reply), .. } = step else { return None };
    reply.tool_calls.iter().position(|candidate| candidate.id == call.id)
        .map(|index| (index, reply.tool_calls.len()))
}

fn tool_text_reminder(
    publication: Result<super::ToolTextReference, super::ToolTextPublicationError>,
    size: u64,
) -> SystemReminder {
    use anywhere_engine_core::Value as Field;
    use super::ToolTextPublicationError;

    match publication {
        Ok(reference) => {
            let uri = anywhere_engine_store::resource_locator::device_file_uri(&reference.device_id, &reference.path);
            let location = uri.clone().unwrap_or_else(|| format!("Device {} at {}", reference.device_id, reference.path));
            let mut payload: anywhere_engine_core::Fields = [
                ("device_id".into(), Field::String(reference.device_id)),
                ("path".into(), Field::String(reference.path)),
                ("mime_type".into(), Field::String("text/plain".into())),
                ("size".into(), Field::Unsigned(size)),
            ].into();
            if let Some(uri) = uri {
                payload.insert("uri".into(), Field::String(uri));
            }
            SystemReminder {
                kind: "tool_result_offloaded".into(),
                content: format!(
                    "The full tool result ({size} UTF-8 bytes) is at {location}. Use Read with this path. To continue, use the suggested range.",
                ),
                payload,
                ..SystemReminder::default()
            }
        }
        Err(error) => SystemReminder {
            kind: "tool_result_offload_failed".into(),
            content: match error {
                ToolTextPublicationError::Unavailable => "The full tool result could not be saved. Only the preview is available.",
                ToolTextPublicationError::Unconfirmed => "The Device did not confirm that it saved the full tool result. Only the preview is available.",
            }.into(),
            ..SystemReminder::default()
        },
    }
}

fn result_unknown(call: &ToolCall) -> ToolMessage {
    let mut message = ToolMessage::new(call, "", ToolStatus::Interrupted);
    message.system_reminders.push(SystemReminder {
        kind: "tool_interrupted".into(),
        content: INTERRUPTED_TOOL_TEXT.into(),
        ..SystemReminder::default()
    });
    message
}

/// The `error` block of a `tool.ended` whose dispatch has no trustworthy
/// result (S-01, S-02): the operation was sent and may have executed.
fn result_unknown_error() -> Value {
    json!({
        "code": "RESULT_UNKNOWN",
        "detail": "The operation may have executed. Verify its effect before starting another request.",
        "dispatch_stage": "sent", "result_certainty": "unknown",
    })
}

/// K-13: settle one dispatched call of the open step as `RESULT_UNKNOWN`
/// inside the transaction that closes the Run. A Run that ends through the
/// stop gate's failure exit must still close every pair it opened (T-13), so
/// each call the holder dispatched and never saw a result for gets the same
/// row the tool port writes when it has no result — one shape, one source key.
/// `started_at` is the dispatch time the holder recorded, when it has one.
pub(super) fn unknown_tool_end(
    run: &RunIdentity,
    step: u64,
    call: &ToolCall,
    started_at: Option<f64>,
    now: f64,
) -> Result<RunCommitRow, PortError> {
    let mut result = result_unknown(call);
    result.duration_ms =
        started_at.and_then(|started_at| tool_duration_ms(started_at, now.max(started_at)));
    let mut content = json!({
        "call_id": call.id,
        "outcome": outcome_name(result.outcome),
        "message": encode_message(&Message::Tool(result))?,
    });
    content["interruption"] = "unknown".into();
    content["error"] = result_unknown_error();
    fact(run, step, RunRowKind::ToolEnded, content).map_err(Into::into)
}

fn direct_dispatch_fields<F>(
    resident: &Resident<F>,
    call: &ToolCall,
    mut basis: Map<String, Value>,
) -> Result<Map<String, Value>, PortError> {
    let mut fields = Map::new();
    for key in ["resolved_file", "resolved_paths"] {
        if let Some(location) = basis.remove(key) {
            fields.insert(key.into(), location);
        }
    }
    fields.insert("allow_basis".into(), Value::Object(basis));
    fields.insert("name".into(), json!(call.name));
    let source = resident.tool_rewrites.get(&call.id)
        .map_or_else(|| json!("model_call"), |rewrite| json!({"hook_seq": rewrite.hook_seq}));
    fields.insert("arguments_source".into(), source);
    Ok(fields)
}

/// HK-04: replace the arguments without changing the tool call's identity.
fn rewrite(original: &ToolCall, arguments: Map<String, Value>) -> Option<ToolCall> {
    let arguments = decode_fields(Value::Object(arguments), "pre_tool.rewritten_arguments").ok()?;
    let mut rewritten = original.clone();
    rewritten.arguments = arguments;
    Some(rewritten)
}

/// HK-03 / HK-05: whether the config declares a `pre_tool` or `approval`
/// handler the decision chain would consult. It mirrors the adapter's own
/// flat-handler filter (`hooks` array, `event` one of the two timings, `mode`
/// `sync`), so a config it refuses here is one the adapter answers without
/// opening the hook state, and the two never disagree about a live handler.
fn has_decision_hook(config: &Map<String, Value>) -> bool {
    config.get("hooks").and_then(Value::as_array).is_some_and(|hooks| {
        hooks.iter().any(|hook| {
            matches!(
                hook.get("event").and_then(Value::as_str),
                Some("pre_tool" | "approval")
            ) && hook.get("mode").and_then(Value::as_str) == Some("sync")
        })
    })
}

/// HK-08: the hook records ride on whichever basis the call's conclusion
/// carries — `allow_basis` on a dispatch, the approval basis on a suspension.
/// They describe the conclusion, so a basis without one gets nothing.
fn with_hook_basis(
    authorization: ToolAuthorization,
    hook_basis: Option<&Map<String, Value>>,
) -> ToolAuthorization {
    let Some(hook_basis) = hook_basis.filter(|basis| !basis.is_empty()) else {
        return authorization;
    };
    let merge = |basis: &mut Map<String, Value>| {
        for (key, value) in hook_basis {
            // The adapter's own account of the judgement wins where it speaks.
            basis.entry(key.clone()).or_insert_with(|| value.clone());
        }
    };
    match authorization {
        ToolAuthorization::Allow { mut basis } => {
            merge(&mut basis);
            ToolAuthorization::Allow { basis }
        }
        ToolAuthorization::Delivery { mut basis, action, result } => {
            merge(&mut basis);
            ToolAuthorization::Delivery { basis, action, result }
        }
        ToolAuthorization::Deny { mut basis, reason } => {
            merge(&mut basis);
            ToolAuthorization::Deny { basis, reason }
        }
        ToolAuthorization::Ask { mut basis, action, reviewer, timeout } => {
            merge(&mut basis);
            ToolAuthorization::Ask { basis, action, reviewer, timeout }
        }
        invalid @ ToolAuthorization::InvalidParams { .. } => invalid,
    }
}

fn outcome_name(outcome: ToolStatus) -> &'static str {
    match outcome {
        ToolStatus::InvalidParams => "failed",
        ToolStatus::Unknown => "interrupted",
        status @ (ToolStatus::Completed | ToolStatus::Failed | ToolStatus::Denied | ToolStatus::Interrupted) => {
            status.as_str()
        }
    }
}

#[cfg(test)]
mod no_display_mirror_tests {
    use std::num::NonZeroU16;
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;

    use anywhere_engine_core::{
        AssistantMessage, Fields, Message, PortError, PortFuture, ToolCall, ToolMessage,
        ToolOutcome, ToolPort, ToolStatus, Value as CoreValue,
    };
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            ApprovalAnswer, ApprovalReviewer, ApprovedAction, BlockTarget, BlockingStore,
            CreateSessionWithBackground, CreationBackground, ExternalWaitBlock, LeaseStore,
            LeaseToken, NewSession, PreparedUserMessage, ProductSource, ProductStore,
            RunIntakeStore, RunRowKind, ScheduledAdmissionStore, SessionAdmission, ToolState,
            SuspendOutcome, WaitAnswer,
        },
    };
    use serde_json::{Map, Value, json};
    use tokio::sync::Mutex;
    use tokio::time::Instant;

    use crate::execution::{
        AdvanceTarget, ApprovedTool, ApprovedToolAuthorization, HookApplied, ModelExchange,
        HookStates, PreToolConsult, PreToolFuture, PreToolOutcome, PreToolRequest, Resident, RunModel,
        RunTools, RunWrites, ToolAuthorization, ToolCompletion, ToolPreparation, ToolSuspension,
        blocking::RunBlocks, budget::RunClock, lease::RunControl, record::ModelRecorder,
    };
    use crate::model_port::native::RunNativeContinuations;
    use crate::run_state::{EffectiveConfig, RunIdentity, RunState};

    use super::{ToolRecorder, fact};

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "tools-no-mirror-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };

    fn base_config(term: Option<&str>) -> Value {
        let mut config = json!({
            "models": [{"id": "m1", "name": "m1", "provider": "openai-responses", "base_url": "http://127.0.0.1:9/v1"}],
            "agent": {"name": "m", "model_policy": {"model_id": "m1"}, "tools": ["Bash"]},
            "permission": {"preset": "readonly"},
        });
        if let Some(term) = term {
            config["model_output_redaction"] = json!([term]);
        }
        config
    }

    fn make_call(id: &str, name: &str, title: Option<&str>, command: &str) -> ToolCall {
        let mut arguments = Fields::new();
        arguments.insert("command".into(), CoreValue::String(command.into()));
        ToolCall {
            custom: false,
            id: id.into(),
            name: name.into(),
            title: title.map(str::to_owned),
            arguments,
            side_effect: true,
            inbox_wait_only: false,
            argument_error: String::new(),
        }
    }

    struct StubModel(Mutex<Option<AssistantMessage>>);

    impl RunModel for StubModel {
        type Forwarding = ();

        fn call<'a>(
            &'a self,
            _run: &'a RunIdentity,
            _config: &'a EffectiveConfig,
            _context: &'a [Message],
            _forwarding: Option<Self::Forwarding>,
        ) -> PortFuture<'a, ModelExchange<Self::Forwarding>> {
            Box::pin(async move {
                let reply = self.0.lock().await.take().expect("stub model called once");
                ModelExchange {
                    outcome: Ok(reply),
                    retries: Vec::new(),
                    forwarding: None,
                    transport: None,
                    timing: None,
                }
            })
        }
    }

    struct Harness {
        _dir: tempfile::TempDir,
        db_path: std::path::PathBuf,
        store: SqliteProvider,
        session_id: String,
        run_id: String,
        lease: LeaseToken,
        control: Arc<RunControl>,
        resident: Mutex<Resident<()>>,
        database_now: f64,
        wall_sampled_at: Instant,
    }

    impl Harness {
        async fn start(term: Option<&str>, tool_calls: Vec<ToolCall>) -> Self {
            Self::start_with(term, None, tool_calls).await
        }

        /// `hooks` is spliced into the committed config as the `hooks` array, so
        /// a test can declare the timings the decision chain would consult.
        async fn start_with(term: Option<&str>, hooks: Option<Value>, tool_calls: Vec<ToolCall>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("tools-public-output.db");
            let store = SqliteProvider::open(&db_path, NonZeroU16::new(2).unwrap())
                .await
                .unwrap();
            store
                .product_put(
                    PRODUCT.product_id,
                    "Fixture",
                    "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n",
                )
                .await
                .unwrap();
            let SessionAdmission::Created(session_id) = store
                .create_session_current(
                    NewSession {
                        product: PRODUCT,
                        request_id: "create",
                        main_agent_id: "m",
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .await
                .unwrap()
            else {
                panic!("expected new session");
            };
            let mut config = base_config(term);
            if let Some(hooks) = hooks {
                config["hooks"] = hooks;
            }
            store
                .submit_pending_message(PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &session_id,
                    agent_id: "m",
                    request_id: "open-msg",
                    body: "hello",
                    title: None,
                    config: config.as_object().unwrap(),
                    metadata: None,
                })
                .await
                .unwrap();
            let grant = store
                .acquire_lease(&session_id, "m", "holder")
                .await
                .unwrap()
                .unwrap();
            let opened = store
                .open_run(&session_id, "m", "run-1", &grant.token)
                .await
                .unwrap()
                .unwrap();
            let database_now = opened.snapshot.database_now;
            let wall_sampled_at = opened.wall_sampled_at;
            let identity = RunIdentity {
                product_id: PRODUCT.product_id.to_owned(),
                session_id: session_id.clone(),
                agent_id: "m".into(),
                run_id: opened.run_id.clone(),
            };
            let loaded = RunState::hydrate_snapshot(
                identity,
                grant.token.clone(),
                opened.kind,
                opened.snapshot,
            )
            .unwrap();
            let resident = Resident {
                state: loaded.state,
                forwarding: None,
                compaction_archives: Default::default(),
                archive_limit: 0,
                continuations: RunNativeContinuations::default(),
                dispatched: loaded.dispatched,
                tool_rewrites: loaded.tool_rewrites,
                blocks: RunBlocks::loaded(loaded.blocks),
                start_pending: true,
                released_lease: false,
            };
            let h = Self {
                _dir: dir,
                db_path,
                store,
                session_id,
                run_id: opened.run_id,
                lease: grant.token,
                control: Arc::new(RunControl::new(Instant::now(), grant.remaining_seconds, None)),
                resident: Mutex::new(resident),
                database_now,
                wall_sampled_at,
            };
            // Stage a real model.call (via ModelRecorder) declaring these tool calls.
            {
                let model = StubModel(Mutex::new(Some(AssistantMessage {
                    content: String::new(),
                    tool_calls,
                    model: "m1".into(),
                    finished_reason: "tool_calls".into(),
                    ..AssistantMessage::default()
                })));
                let target = h.target();
                let writes = RunWrites::new(&h.store, &h.control, &target, &h.lease);
                let recorder = ModelRecorder {
                    store: &writes,
                    model: &model,
                    window: &h.control,
                    resident: &h.resident,
                    clock: RunClock {
                        database_elapsed: Duration::ZERO,
                        sampled_at: Instant::now(),
                    },
                };
                anywhere_engine_core::ModelPort::call(&recorder, &[])
                    .await
                    .unwrap();
            }
            h
        }

        fn target(&self) -> AdvanceTarget<'_> {
            AdvanceTarget {
                product_id: PRODUCT.product_id,
                session_id: &self.session_id,
                agent_id: "m",
                proposed_run_id: &self.run_id,
                holder: "holder",
            }
        }

        async fn park(&self) {
            let run = self.resident.lock().await.state.identity().clone();
            let target = self.target();
            let writes = RunWrites::new(&self.store, &self.control, &target, &self.lease);
            assert_eq!(writes.park_blocked_run(run).await.unwrap(), SuspendOutcome::Parked);
        }

        async fn reopen(&mut self) {
            let grant = self
                .store
                .acquire_lease(&self.session_id, "m", "holder-2")
                .await
                .unwrap()
                .unwrap();
            let opened = self
                .store
                .open_run(&self.session_id, "m", &self.run_id, &grant.token)
                .await
                .unwrap()
                .unwrap();
            self.database_now = opened.snapshot.database_now;
            self.wall_sampled_at = opened.wall_sampled_at;
            let identity = RunIdentity {
                product_id: PRODUCT.product_id.to_owned(),
                session_id: self.session_id.clone(),
                agent_id: "m".into(),
                run_id: opened.run_id.clone(),
            };
            let loaded = RunState::hydrate_snapshot(
                identity,
                grant.token.clone(),
                opened.kind,
                opened.snapshot,
            )
            .unwrap();
            self.lease = grant.token;
            self.control = Arc::new(RunControl::new(Instant::now(), grant.remaining_seconds, None));
            *self.resident.lock().await = Resident {
                state: loaded.state,
                forwarding: None,
                compaction_archives: Default::default(),
                archive_limit: 0,
                continuations: RunNativeContinuations::default(),
                dispatched: loaded.dispatched,
                tool_rewrites: loaded.tool_rewrites,
                blocks: RunBlocks::loaded(loaded.blocks),
                start_pending: false,
                released_lease: false,
            };
        }

        async fn close_step(&self) {
            let writes = RunWrites::new(&self.store, &self.control, &self.target(), &self.lease);
            let mut resident = self.resident.lock().await;
            let step = resident.state.committed().step.number();
            let row = fact(
                resident.state.identity(),
                step,
                RunRowKind::StepEnded,
                json!({ "outcome": "completed" }),
            )
            .unwrap();
            resident.commit_tool_facts(&writes, &[row]).await.unwrap();
        }

        fn rows(&self, kind: &str) -> Vec<Value> {
            let db = rusqlite::Connection::open(&self.db_path).unwrap();
            let mut stmt = db
                .prepare("SELECT content FROM journal WHERE session_id = ?1 AND type = ?2 ORDER BY seq")
                .unwrap();
            stmt.query_map([self.session_id.as_str(), kind], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|raw| serde_json::from_str(&raw.unwrap()).unwrap())
                .collect()
        }
    }

    #[derive(Clone)]
    enum StubMode {
        RewriteAllow { rewritten: Map<String, Value>, with_pass: bool },
        RewriteInvalid { rewritten: Map<String, Value> },
        Ask { title: String, args: Map<String, Value>, wait_payload: Option<Map<String, Value>> },
        RewriteThenAsk { rewritten: Map<String, Value>, title: String },
    }

    struct StubTools {
        mode_by_call: std::collections::HashMap<String, StubMode>,
        executed_args: StdMutex<Vec<(String, Map<String, Value>)>>,
        revalidated_source_seqs: StdMutex<Vec<u64>>,
        before_prepare: Option<Box<dyn Fn(&str) -> PortFuture<'static, ()> + Send + Sync>>,
        /// Whether this stub consults the decision chain, and the size of the
        /// committed hook state each `pre_tool` / `prepare_for_run_with_hooks`
        /// call received, in order.
        decision_hooks: bool,
        hook_states_seen: StdMutex<Vec<usize>>,
    }

    impl StubTools {
        fn new(modes: impl IntoIterator<Item = (&'static str, StubMode)>) -> Self {
            Self {
                mode_by_call: modes.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                executed_args: StdMutex::new(Vec::new()),
                revalidated_source_seqs: StdMutex::new(Vec::new()),
                before_prepare: None,
                decision_hooks: false,
                hook_states_seen: StdMutex::new(Vec::new()),
            }
        }

        fn with_decision_hooks(mut self, enabled: bool) -> Self {
            self.decision_hooks = enabled;
            self
        }
    }

    impl RunTools for StubTools {
        fn decision_hooks_enabled(&self) -> bool {
            self.decision_hooks
        }

        fn prepare_for_run_with_hooks<'a>(
            &'a self,
            config: &'a EffectiveConfig,
            call: &'a ToolCall,
            context: Option<&'a [Message]>,
            preparation: &'a ToolPreparation<'a>,
            hook_states: &'a HookStates,
        ) -> PortFuture<'a, Result<(ToolAuthorization, Vec<HookApplied>), PortError>> {
            self.hook_states_seen.lock().unwrap().push(hook_states.len());
            // The trait default pairs the authorization with no adopted answers.
            Box::pin(async move {
                let authorization = self.prepare_for_run(config, call, context, preparation).await?;
                Ok((authorization, Vec::new()))
            })
        }

        fn pre_tool<'a>(&'a self, request: PreToolRequest<'a>) -> PreToolFuture<'a> {
            let mode = self.mode_by_call.get(&request.call.id).cloned();
            self.hook_states_seen.lock().unwrap().push(request.hook_states.len());
            Box::pin(async move {
                match mode {
                    Some(StubMode::RewriteAllow { rewritten, with_pass }) => {
                        let mut applied = vec![HookApplied {
                            hook_id: "rewriter".into(),
                            event_id: format!("ev-{}", request.call.id),
                            action: "rewrite",
                            text: None,
                            state: json!({"seen": true}),
                        }];
                        if with_pass {
                            applied.push(HookApplied {
                                hook_id: "observer".into(),
                                event_id: format!("ev-pass-{}", request.call.id),
                                action: "pass",
                                text: None,
                                state: json!({"ok": true}),
                            });
                        }
                        Ok(Some(PreToolConsult {
                            outcome: PreToolOutcome::Rewrite {
                                arguments: rewritten,
                                rewritten_by: "rewriter".into(),
                                event_id: format!("ev-{}", request.call.id),
                                basis: Map::new(),
                            },
                            applied,
                        }))
                    }
                    Some(StubMode::RewriteInvalid { rewritten }) => Ok(Some(PreToolConsult {
                        outcome: PreToolOutcome::Rewrite {
                            arguments: rewritten,
                            rewritten_by: "rewriter".into(),
                            event_id: format!("ev-{}", request.call.id),
                            basis: Map::new(),
                        },
                        applied: Vec::new(),
                    })),
                    Some(StubMode::RewriteThenAsk { rewritten, .. }) => Ok(Some(PreToolConsult {
                        outcome: PreToolOutcome::Rewrite {
                            arguments: rewritten,
                            rewritten_by: "rewriter".into(),
                            event_id: format!("ev-{}", request.call.id),
                            basis: Map::new(),
                        },
                        applied: Vec::new(),
                    })),
                    _ => Ok(None),
                }
            })
        }

        fn prepare<'a>(
            &'a self,
            _config: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            let mode = self.mode_by_call.get(&call.id).cloned();
            let trigger = self.before_prepare.as_ref().map(|hook| hook(&call.id));
            Box::pin(async move {
                if let Some(future) = trigger {
                    future.await;
                }
                match mode {
                    Some(StubMode::RewriteInvalid { .. }) => Ok(ToolAuthorization::InvalidParams {
                        reason: "bad command".into(),
                    }),
                    Some(StubMode::Ask { title, args, .. }) => Ok(ToolAuthorization::Ask {
                        action: ApprovedAction {
                            name: call.name.clone(),
                            title,
                            arguments: args,
                            resolved_paths: None,
                            resolved_file: None,
                            bash_execution: None,
                            device_directories: None,
                            mcp_execution: None,
                        },
                        basis: Map::from_iter([("reason".into(), json!("needs approval"))]),
                        reviewer: ApprovalReviewer::User,
                        timeout: Duration::from_secs(60),
                    }),
                    Some(StubMode::RewriteThenAsk { title, .. }) => {
                        let arguments = crate::message_codec::encode_fields(&call.arguments)?;
                        Ok(ToolAuthorization::Ask {
                            action: ApprovedAction {
                                name: call.name.clone(),
                                title,
                                arguments,
                                resolved_paths: None,
                                resolved_file: None,
                                bash_execution: None,
                                device_directories: None,
                                mcp_execution: None,
                            },
                            basis: Map::from_iter([("reason".into(), json!("needs approval"))]),
                            reviewer: ApprovalReviewer::User,
                            timeout: Duration::from_secs(60),
                        })
                    }
                    _ => Ok(ToolAuthorization::Allow {
                        basis: Map::from_iter([("decision".into(), json!("allowed"))]),
                    }),
                }
            })
        }

        fn execute<'a>(
            &'a self,
            _config: &'a EffectiveConfig,
            call: &'a ToolCall,
        ) -> PortFuture<'a, ToolCompletion> {
            let encoded = crate::message_codec::encode_fields(&call.arguments).unwrap();
            self.executed_args
                .lock()
                .unwrap()
                .push((call.id.clone(), encoded));
            Box::pin(async move {
                ToolCompletion::Result(ToolMessage::new(call, "ok", ToolStatus::Completed))
            })
        }

        fn revalidate_approved<'a>(
            &'a self,
            config: &'a EffectiveConfig,
            _call: &'a ToolCall,
            _approval: &'a ApprovedTool<'a>,
        ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
            self.revalidated_source_seqs
                .lock()
                .unwrap()
                .push(config.source_seq.get());
            Box::pin(async { Ok(ApprovedToolAuthorization::Allow) })
        }

        fn execute_approved<'a>(
            &'a self,
            _config: &'a EffectiveConfig,
            call: &'a ToolCall,
            _approval: &'a ApprovedTool<'a>,
        ) -> PortFuture<'a, ToolCompletion> {
            let wait_payload = match self.mode_by_call.get(&call.id) {
                Some(StubMode::Ask { wait_payload, .. }) => wait_payload.clone(),
                _ => None,
            };
            Box::pin(async move {
                if let Some(payload) = wait_payload {
                    ToolCompletion::Suspended(ToolSuspension::External {
                        block: ExternalWaitBlock {
                            kind: "question".into(),
                            payload,
                        timeout_result: None,
                        },
                        deadline: None,
                    })
                } else {
                    ToolCompletion::Result(ToolMessage::new(call, "approved ok", ToolStatus::Completed))
                }
            })
        }
    }

    // @proves CF-30
    #[tokio::test]
    async fn pre_tool_rewrite_persists_the_reviewed_arguments_and_no_display_mirror() {
        const TERM: &str = "重写密词";
        let call = make_call("call-1", "Bash", Some("run"), "echo raw");
        let h = Harness::start(Some(TERM), vec![call.clone()]).await;
        let rewritten = json!({"command": format!("echo {TERM} secret"), "count": 7})
            .as_object()
            .unwrap()
            .clone();
        let tools = StubTools::new(
            [(
                "call-1",
                StubMode::RewriteAllow {
                    rewritten: rewritten.clone(),
                    with_pass: true,
                },
            )],
        );
        let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
        let recorder = ToolRecorder {
            store: &writes,
            tools: &tools,
            window: &h.control,
            resident: &h.resident,
            database_now: h.database_now,
            wall_sampled_at: h.wall_sampled_at,
        };
        let outcome = recorder.execute(&call).await.unwrap();
        assert!(matches!(outcome, ToolOutcome::Settled(_)));
        h.close_step().await;

        // Device execution received the RAW rewritten arguments.
        let executed = tools.executed_args.lock().unwrap();
        assert_eq!(executed.as_slice(), &[("call-1".into(), rewritten)]);

        let hooks = h.rows("hook.applied");
        let rewrite_row = hooks.iter().find(|r| r["action"] == "rewrite").unwrap();
        let pass_row = hooks.iter().find(|r| r["action"] == "pass").unwrap();
        assert_eq!(rewrite_row["arguments"]["command"], json!(format!("echo {TERM} secret")));
        assert_eq!(rewrite_row["arguments"]["count"], json!(7));
        // CF-30: the journal keeps the reviewed facts only; public masking belongs to the read faces.
        assert!(rewrite_row.get("public_output").is_none());
        assert!(pass_row.get("public_output").is_none());

        // Direct tool.dispatched inherits reviewed name and cites hook_seq; no duplicate args or mirror.
        let dispatches = h.rows("tool.dispatched");
        assert_eq!(dispatches.len(), 1);
        assert_eq!(dispatches[0]["name"], json!("Bash"));
        assert!(dispatches[0]["arguments_source"]["hook_seq"].as_u64().is_some());
        assert!(dispatches[0].get("arguments").is_none());
        assert!(dispatches[0].get("public_output").is_none());

        // Machine tool.ended carries no mirror.
        let ends = h.rows("tool.ended");
        assert_eq!(ends.len(), 1);
        assert!(ends[0].get("public_output").is_none());
    }

    // @proves HK-03 HK-05
    // The committed hook state is the decision chain's input, and nothing
    // else's: it is built for a call only when the adapter has a chain and the
    // config declares a `pre_tool` or `approval` handler. Every other call
    // hands both timings the empty state, so the deep copy of the Run's
    // `tool_state` is never made for a config with no decision hook.
    #[tokio::test]
    async fn committed_hook_state_is_built_only_for_a_declared_decision_hook() {
        use anywhere_engine_store::store::{ToolStateEntry, hook_state_key};

        let pre_tool = json!([{
            "event": "pre_tool", "mode": "sync", "id": "tracker",
            "http": {"url": "http://127.0.0.1:9/hook", "method": "POST"},
            "timeout_s": 1, "state_reads": ["seen"],
        }]);
        let approval_only = json!([{
            "event": "approval", "mode": "sync", "id": "approver",
            "http": {"url": "http://127.0.0.1:9/hook", "method": "POST"},
            "timeout_s": 1, "state_reads": ["seen"],
        }]);
        let unrelated = json!([{
            "event": "stop", "mode": "sync", "id": "stopper",
            "http": {"url": "http://127.0.0.1:9/hook", "method": "POST"},
            "timeout_s": 1, "state_reads": ["seen"],
        }]);
        let async_pre_tool = json!([{
            "event": "pre_tool", "mode": "async", "id": "notifier",
            "http": {"url": "http://127.0.0.1:9/hook", "method": "POST"},
            "timeout_s": 1,
        }]);

        async fn hook_states_seen(
            chain: bool,
            hooks: Value,
        ) -> Vec<usize> {
            let call = make_call("call-1", "Bash", Some("run"), "echo raw");
            let h = Harness::start_with(None, Some(hooks), vec![call.clone()]).await;
            // One committed hook state, as a prior `hook.applied` would have folded it.
            let mut committed = ToolState::new();
            committed.insert(hook_state_key("tracker"), ToolStateEntry {
                value: json!({"seen": true}),
                updated_run: h.run_id.clone(),
                updated_step: 1,
            });
            let mut resident = h.resident.lock().await;
            resident.state.replace_tool_state_for_test(Arc::new(committed));
            assert_eq!(resident.state.committed().tool_state.len(), 1);
            drop(resident);
            let tools = StubTools::new([]).with_decision_hooks(chain);
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            let outcome = recorder.execute(&call).await.unwrap();
            assert!(matches!(outcome, ToolOutcome::Settled(_)));
            let seen = tools.hook_states_seen.lock().unwrap().clone();
            h.close_step().await;
            seen
        }

        // `pre_tool` then `prepare_for_run_with_hooks` each receive the state.
        assert_eq!(
            hook_states_seen(true, pre_tool.clone()).await,
            [1, 1],
            "a declared pre_tool handler with a chain reads the committed state in both timings"
        );
        assert_eq!(
            hook_states_seen(true, approval_only.clone()).await,
            [1, 1],
            "a declared approval handler is read the same way"
        );
        // No chain, or no handler of the two timings: nothing is built.
        assert_eq!(
            hook_states_seen(false, pre_tool.clone()).await,
            [0, 0],
            "an adapter without a decision chain never receives the state"
        );
        assert_eq!(
            hook_states_seen(true, unrelated.clone()).await,
            [0, 0],
            "a `stop` handler is not a decision hook"
        );
        assert_eq!(
            hook_states_seen(true, async_pre_tool.clone()).await,
            [0, 0],
            "an asynchronous pre_tool is not consulted synchronously"
        );
        assert_eq!(
            hook_states_seen(true, json!([])).await,
            [0, 0],
            "an empty hooks array declares nothing"
        );
    }

    // @proves CF-30
    // @proves CF-04
    #[tokio::test]
    async fn approval_started_persists_the_action_and_open_resume_keeps_frozen_config() {
        const STEP1_TERM: &str = "步一密词";
        const STEP2_TERM: &str = "步二新词";
        let call_1 = make_call("call-1", "Bash", Some("t1"), "echo 1");
        let call_2 = make_call("call-2", "Bash", Some("t2"), "echo 2");
        let mut h = Harness::start(Some(STEP1_TERM), vec![call_1.clone(), call_2.clone()]).await;
        let step1_seq = h.resident.lock().await.state.tool_config().unwrap().source_seq.get();

        let action_args = json!({"command": format!("echo {STEP1_TERM} {STEP2_TERM}")})
            .as_object()
            .unwrap()
            .clone();
        let wait_payload = json!({"prompt": format!("MCP源含{STEP1_TERM}与{STEP2_TERM}")})
            .as_object()
            .unwrap()
            .clone();
        let sibling_rewritten = json!({"command": format!("cat {STEP1_TERM} {STEP2_TERM}")})
            .as_object()
            .unwrap()
            .clone();

        let tools = StubTools::new(
            [
                (
                    "call-1",
                    StubMode::Ask {
                        title: format!("审批标题含{STEP1_TERM}"),
                        args: action_args,
                        wait_payload: Some(wait_payload.clone()),
                    },
                ),
                (
                    "call-2",
                    StubMode::RewriteThenAsk {
                        rewritten: sibling_rewritten,
                        title: format!("同胞标题含{STEP1_TERM}与{STEP2_TERM}"),
                    },
                ),
            ],
        );

        // 1. Open approval for call-1 under Step 1 config.
        {
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            assert!(matches!(recorder.execute(&call_1).await.unwrap(), ToolOutcome::Suspended));
        }

        let approvals = h.rows("approval.started");
        assert_eq!(approvals.len(), 1);
        let approval_id = approvals[0]["block_id"].as_str().unwrap().to_owned();
        assert_eq!(approvals[0]["action"]["title"], json!(format!("审批标题含{STEP1_TERM}")));
        assert_eq!(approvals[0]["action"]["arguments"]["command"], json!(format!("echo {STEP1_TERM} {STEP2_TERM}")));
        assert!(approvals[0].get("public_output").is_none());

        // 2. Park while awaiting approval, submit a mid-run config change (STEP2_TERM),
        // approve call-1, and reopen the same open step.
        h.park().await;
        let step2_cfg = base_config(Some(STEP2_TERM));
        h.store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &h.session_id,
                agent_id: "m",
                request_id: "mid-run-msg",
                body: "update",
                title: None,
                config: step2_cfg.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        h.store
            .approve(
                BlockTarget {
                    product: PRODUCT,
                    session_id: &h.session_id,
                    agent_id: "m",
                    block_id: &approval_id,
                },
                ApprovalAnswer::Approved,
            )
            .await
            .unwrap();
        h.reopen().await;

        // 3. Resume call-1: uses frozen historical config, dispatches via block_id, opens external wait (no mirror).
        {
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            assert!(matches!(recorder.execute(&call_1).await.unwrap(), ToolOutcome::Suspended));
        }
        assert_eq!(*tools.revalidated_source_seqs.lock().unwrap(), vec![step1_seq]);
        let dispatches = h.rows("tool.dispatched");
        assert_eq!(dispatches.len(), 1);
        assert_eq!(dispatches[0]["block_id"], json!(approval_id));
        assert!(dispatches[0].get("public_output").is_none());

        let waits = h.rows("wait.started");
        assert_eq!(waits.len(), 1);
        assert!(waits[0].get("public_output").is_none());
        assert_eq!(waits[0]["block"]["payload"], Value::Object(wait_payload));
        let wait_id = waits[0]["block_id"].as_str().unwrap().to_owned();

        // 4. Park, resolve external wait, reopen, settle call-1, then run sibling call-2 in the SAME open step.
        h.park().await;
        h.store
            .resolve(
                BlockTarget {
                    product: PRODUCT,
                    session_id: &h.session_id,
                    agent_id: "m",
                    block_id: &wait_id,
                },
                WaitAnswer::Resolved { content: "answer".into() },
            )
            .await
            .unwrap();
        h.reopen().await;
        {
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            assert!(matches!(recorder.execute(&call_1).await.unwrap(), ToolOutcome::Settled(_)));
            assert!(matches!(recorder.execute(&call_2).await.unwrap(), ToolOutcome::Suspended));
        }

        // call-1 tool.ended carries no mirror.
        let ends = h.rows("tool.ended");
        assert_eq!(ends.len(), 1);
        assert!(ends[0].get("public_output").is_none());

        // CF-04: sibling call-2 in the resumed open step still uses Step 1's frozen config, not pending STEP2_TERM.
        let hooks = h.rows("hook.applied");
        assert_eq!(hooks.len(), 1);
        assert_eq!(
            hooks[0]["arguments"]["command"],
            json!(format!("cat {STEP1_TERM} {STEP2_TERM}")),
            "the resumed open step keeps its frozen configuration"
        );
        assert!(hooks[0].get("public_output").is_none());
        let approvals = h.rows("approval.started");
        assert_eq!(approvals.len(), 2);
        assert_eq!(
            approvals[1]["action"]["title"],
            json!(format!("同胞标题含{STEP1_TERM}与{STEP2_TERM}")),
            "the pending STEP2 term never reaches an open step"
        );
        assert_eq!(
            approvals[1]["action"]["arguments"]["command"],
            json!(format!("cat {STEP1_TERM} {STEP2_TERM}"))
        );
        assert!(approvals[1].get("public_output").is_none());
    }

    // @proves CF-30
    #[tokio::test]
    async fn commit_conflict_retry_preserves_the_same_reviewed_facts() {
        const TERM: &str = "重试密词";
        let call_1 = make_call("call-1", "Bash", Some("t1"), "echo 1");
        let call_2 = make_call("call-2", "Bash", Some("t2"), "echo 2");
        let h = Harness::start(Some(TERM), vec![call_1.clone(), call_2.clone()]).await;

        let args_1 = json!({"command": "echo 1"}).as_object().unwrap().clone();
        let rewritten_2 = json!({"command": format!("echo {TERM}")}).as_object().unwrap().clone();
        let mut tools = StubTools::new(
            [
                (
                    "call-1",
                    StubMode::Ask {
                        title: "first".into(),
                        args: args_1,
                        wait_payload: None,
                    },
                ),
                (
                    "call-2",
                    StubMode::RewriteThenAsk {
                        rewritten: rewritten_2,
                        title: format!("第二审批{TERM}"),
                    },
                ),
            ],
        );

        // Open call-1 approval first so resident.blocks tracks an unanswered block.
        {
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            assert!(matches!(recorder.execute(&call_1).await.unwrap(), ToolOutcome::Suspended));
        }
        let block_1 = h.rows("approval.started")[0]["block_id"].as_str().unwrap().to_owned();

        // Inject a concurrent approval answer for call-1 right before call-2 commits its rewrite,
        // forcing commit_tool_facts to hit StoreError::RequestConflict and retry the same batch.
        let store_clone = h.store.clone();
        let session_clone = h.session_id.clone();
        let block_clone = block_1.clone();
        tools.before_prepare = Some(Box::new(move |call_id| {
            let trigger = call_id == "call-2";
            let store = store_clone.clone();
            let session = session_clone.clone();
            let block = block_clone.clone();
            Box::pin(async move {
                if trigger {
                    store
                        .approve(
                            BlockTarget {
                                product: PRODUCT,
                                session_id: &session,
                                agent_id: "m",
                                block_id: &block,
                            },
                            ApprovalAnswer::Approved,
                        )
                        .await
                        .unwrap();
                }
            })
        }));

        {
            let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
            let recorder = ToolRecorder {
                store: &writes,
                tools: &tools,
                window: &h.control,
                resident: &h.resident,
                database_now: h.database_now,
                wall_sampled_at: h.wall_sampled_at,
            };
            assert!(matches!(recorder.execute(&call_2).await.unwrap(), ToolOutcome::Suspended));
        }

        assert_eq!(h.rows("approval.ended").len(), 1);
        let hooks = h.rows("hook.applied");
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0]["arguments"]["command"], json!(format!("echo {TERM}")));
        assert!(hooks[0].get("public_output").is_none());
        let approvals = h.rows("approval.started");
        assert_eq!(approvals.len(), 2);
        assert_eq!(approvals[1]["action"]["title"], json!(format!("第二审批{TERM}")));
        assert_eq!(approvals[1]["action"]["arguments"]["command"], json!(format!("echo {TERM}")));
        assert!(approvals[1].get("public_output").is_none());
    }

    // @proves CF-30
    #[tokio::test]
    async fn a_declared_term_never_reaches_a_rewrite_or_approval_fact_and_a_rejected_rewrite_ends_denied() {
        let call = make_call("call-noop", "Bash", Some("plain"), "echo ok");
        let h = Harness::start(Some("密词"), vec![call.clone()]).await;
        let rewritten = json!({"command": "echo 密词"}).as_object().unwrap().clone();
        let tools = StubTools::new([(
            "call-noop",
            StubMode::RewriteThenAsk { rewritten, title: "含密词".into() },
        )]);
        let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
        let recorder = ToolRecorder {
            store: &writes,
            tools: &tools,
            window: &h.control,
            resident: &h.resident,
            database_now: h.database_now,
            wall_sampled_at: h.wall_sampled_at,
        };
        assert!(matches!(recorder.execute(&call).await.unwrap(), ToolOutcome::Suspended));
        // The facts keep what the model produced and what the hook reviewed; the read faces mask.
        assert!(h.rows("hook.applied")[0].get("public_output").is_none());
        assert!(h.rows("approval.started")[0].get("public_output").is_none());

        // A rejected pre_tool rewrite emits no hook.applied(rewrite) and denies the call.
        let h_rejected = Harness::start(Some("密词"), vec![call.clone()]).await;
        let bad = json!({"command": "bad 密词"}).as_object().unwrap().clone();
        let tools_rejected = StubTools::new([("call-noop", StubMode::RewriteInvalid { rewritten: bad })]);
        let writes = RunWrites::new(
            &h_rejected.store,
            &h_rejected.control,
            &h_rejected.target(),
            &h_rejected.lease,
        );
        let recorder = ToolRecorder {
            store: &writes,
            tools: &tools_rejected,
            window: &h_rejected.control,
            resident: &h_rejected.resident,
            database_now: h_rejected.database_now,
            wall_sampled_at: h_rejected.wall_sampled_at,
        };
        assert!(matches!(recorder.execute(&call).await.unwrap(), ToolOutcome::Settled(_)));
        h_rejected.close_step().await;
        assert!(h_rejected.rows("hook.applied").is_empty());
        let ends = h_rejected.rows("tool.ended");
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0]["outcome"], json!("denied"));
        assert!(ends[0].get("public_output").is_none());
    }
}
