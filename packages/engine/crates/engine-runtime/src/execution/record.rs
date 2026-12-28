use std::collections::HashSet;
use std::num::NonZeroU64;

use anywhere_engine_core::{
    AssistantMessage, Message, ModelPort, PortError, PortFuture, SystemReminder,
};
use anywhere_engine_store::store::{
    LeaseStore, ReactiveCompaction, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
    StoreError, environment_source_key, has_stop_hook,
};
use serde_json::{Value, json};
use tokio::{sync::Mutex, time::Instant};

use crate::message_codec::encode_message;
use crate::run_state::{IntakeError, LogicalStep, RunIdentity, same_projected_message};

use super::{
    ModelContinuations, Resident, RunModel, RunWrites, Terminal, budget::RunClock,
    lease::RunControl, write::COMMIT_WINDOW,
};

pub(super) struct ModelRecorder<'a, 'claim, S, M: RunModel> {
    pub store: &'a RunWrites<'claim, S>,
    pub model: &'a M,
    pub window: &'a RunControl,
    pub resident: &'a Mutex<Resident<M::Forwarding>>,
    pub clock: RunClock,
}

impl<S: LeaseStore + RunCommitStore + RunIntakeStore, M: RunModel> ModelPort
    for ModelRecorder<'_, '_, S, M>
{
    fn call<'a>(
        &'a self,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<AssistantMessage, PortError>> {
        Box::pin(async move {
            let (
                run,
                number,
                starts_step,
                config,
                forwarding,
                mut continuations,
                slots,
                reactive_available,
                projected,
                archive_seq,
            ) = {
                let mut resident = self.resident.lock().await;
                let (number, starts_step) = match resident.state.committed().step {
                    LogicalStep::Between { number } if resident.start_pending => (
                        number
                            .checked_add(1)
                            .ok_or(IntakeError::InvalidProjection)?,
                        true,
                    ),
                    LogicalStep::Open {
                        number,
                        reply: None,
                    } if !resident.start_pending => (number.get(), false),
                    _ => return Err(IntakeError::InvalidProjection.into()),
                };
                let committed = &resident.state.committed().context;
                // The kernel's copy can predate the Store's timestamp after
                // receipt recovery. Compare the projections at the known slots.
                let config = resident.config()?;
                let (projected, directory_slot) = super::compaction::with_archive_directory(
                    context, &resident.compaction_archives,
                );
                let slots = resident
                    .state
                    .model_slots()
                    .iter()
                    .filter(|&(slot, _)| {
                        context.get(*slot).zip(committed.get(*slot)).is_some_and(
                            |(local, stored)| same_projected_message(local, stored),
                        )
                    })
                    .map(|(&slot, &seq)| (slot + usize::from(directory_slot.is_some_and(|index| slot >= index)), seq))
                    .collect();
                (
                    resident.state.identity().clone(),
                    number,
                    starts_step,
                    config,
                    resident.forwarding.take(),
                    std::mem::take(&mut resident.continuations),
                    slots,
                    resident.state.compaction().reactive == ReactiveCompaction::None,
                    projected,
                    resident.compaction_archives.latest_seq,
                )
            };
            continuations.prune(&slots);
            let step = NonZeroU64::new(number).ok_or(IntakeError::InvalidProjection)?;
            let authorize_dispatch = || -> PortFuture<'_, Result<(), PortError>> {
                Box::pin(async move {
                    // Receipt-coverable: the commit preceding this dispatch
                    // (step intake, tool sources, the previous step's end, or
                    // the claim) left a fresh authority sample on the claim;
                    // `confirm_dispatch_authority` uses it inside L-03's
                    // freshness window and only then falls back to a read.
                    let (sampled_from, remaining_seconds) = self
                        .store
                        .confirm_dispatch_authority(
                            Instant::now() + COMMIT_WINDOW,
                            anywhere_engine_store::store::LeaseReadPurpose::ReceiptCoverable,
                        )
                        .await?;
                    self.window
                        .check_dispatch_sample(sampled_from, remaining_seconds)
                })
            };
            let exchange = self
                .window
                .external(self.model.call_with_continuations(
                    &run,
                    step,
                    &config,
                    &projected,
                    forwarding,
                    ModelContinuations {
                        history: &mut continuations,
                        slots: &slots,
                        authorize_dispatch: &authorize_dispatch,
                    },
                ))
                .await??;
            let attempts = exchange.retries.len() + 1;
            let retries: Vec<Value> = exchange.retries.into_iter().map(|retry| {
                let mut content = json!({
                    "failure_kind": retry.failure.category,
                    "reason": retry.failure.detail,
                    "retry_after_ms": u64::try_from(retry.delayed_by.as_millis()).unwrap_or(u64::MAX),
                });
                if let Some(transport) = retry.transport {
                    content["transport"] = transport;
                }
                content
            }).collect();
            let mut rows = Vec::with_capacity(4);
            if starts_step {
                rows.push(fact(&run, number, RunRowKind::StepStarted, json!({}))?);
            }
            let mut outcome = exchange.outcome;
            // The Store recognizes the atomic fresh-step failure as the R-05 checkpoint.
            let recover_overflow = starts_step
                && reactive_available
                && outcome.as_ref().is_err_and(|failure| {
                    failure.category == crate::model_port::FailureCategory::ContextOverflow.as_str()
                });
            match &mut outcome {
                Ok(reply) => {
                    unique_call_ids(reply, context);
                    let message = encode_message(&Message::Assistant(reply.clone()))?;
                    let mut content = json!({"attempts": attempts, "retries": retries, "outcome": "completed", "message": message});
                    if let Some(usage) = message.get("usage").filter(|value| value.is_object()) {
                        content["usage"] = usage.clone();
                        if usage["prompt_tokens"].as_u64().is_some() && usage["completion_tokens"].as_u64().is_some() {
                            content["context_archive_seq"] = json!(archive_seq);
                        }
                    }
                    if let Some(timing) = exchange.timing {
                        content["timing"] = json!({
                            "duration_ms": timing.duration.as_secs_f64() * 1000.0,
                            "first_token_ms": timing.first_token.map(|time| time.as_secs_f64() * 1000.0),
                            "text_first_ms": timing.text_first.map(|time| time.as_secs_f64() * 1000.0),
                        });
                    }
                    if let Some(transport) = exchange.transport {
                        content["transport"] = transport;
                    }
                    rows.push(fact(&run, number, RunRowKind::ModelCall, content)?);
                }
                Err(failure) => {
                    let mut content = json!({
                        "attempts": attempts, "retries": retries,
                        "outcome": "failed", "failure_kind": failure.category, "reason": failure.detail,
                    });
                    if let Some(transport) = exchange.transport {
                        content["transport"] = transport;
                    }
                    rows.push(fact(&run, number, RunRowKind::ModelCall, content)?);
                    rows.push(fact(
                        &run,
                        number,
                        RunRowKind::StepEnded,
                        json!({ "outcome": "failed", "reason": failure.detail }),
                    )?);
                    if !recover_overflow {
                        rows.push(terminal_row(&run, Terminal::Failed, Some(&failure.detail))?);
                    }
                }
            }
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            if let Ok(reply) = &outcome
                && reply.tool_calls.is_empty()
                && !reply.content.is_empty()
                && !has_stop_hook(&config.value)
                && self.clock.limit(&config.value, number)?.is_none()
                && resident.state.compaction().intent_through.is_none()
                // The Store's atomic text-close check requires this step's rows only.
                && !resident.state.has_pending_tool_ends()
            {
                rows.push(fact(&run, number, RunRowKind::StepEnded, json!({"outcome": "completed"}))?);
                rows.push(terminal_row(&run, Terminal::ModelCompleted, None)?);
                match resident.state.commit_batch_or_reload(self.store, &rows).await {
                    Ok(_) => {
                        match resident.state.committed().context.last() {
                            Some(Message::Assistant(committed)) => return Ok(committed.clone()),
                            _ => return Err(IntakeError::InvalidProjection.into()),
                        }
                    }
                    Err(IntakeError::Storage(StoreError::PendingManualCompaction)) => {
                        // CP-13 refused the close: a manual compaction intent is
                        // unread. Nothing of this batch landed. The model rows
                        // are still in the ride-along buffer, because the commit
                        // path drains it only when the batch holds no buffered
                        // rows (`submit_commit`: the drain is for `!held`), and
                        // this close holds the reply it is trying to land.
                        // R-06: the kernel may use the answered reply before it
                        // lands, so it is handed back as the model's answer. The
                        // kernel then ends the step, `record` consumes the
                        // intent, and `finish` retries the close with the buffer
                        // still carrying it.
                        if self.window.check().is_ok() {
                            let pending = continuations.pending.take();
                            continuations.prune(resident.state.model_slots());
                            let slot = resident.state.committed().context.len().saturating_sub(1);
                            if let Some(pending) = pending
                                && let Some(&seq) = resident.state.model_slots().get(&slot)
                                && matches!(
                                    resident.state.committed().context.get(slot),
                                    Some(Message::Assistant(_))
                                )
                            {
                                continuations.commit(seq, pending);
                            }
                            resident.continuations = continuations;
                        }
                        match resident.state.committed().context.last() {
                            Some(Message::Assistant(committed)) => return Ok(committed.clone()),
                            _ => return Err(IntakeError::InvalidProjection.into()),
                        }
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            // C-05: a finished model answer waits for the next commit point.
            // A failure already carries the step end, and the text close above
            // already carried the terminal, so those still commit here.
            if rows.last().is_some_and(|row| row.kind == RunRowKind::ModelCall)
                && let Ok(reply) = &outcome
            {
                let reply = reply.clone();
                resident.state.hold_model_preface(rows, number, config.source_seq)?;
                resident.state.stage_provisional_reply(reply.clone());
                resident.state.note_open_reply(number, reply.clone());
                resident.start_pending = false;
                resident.forwarding = exchange.forwarding;
                if self.window.check().is_ok() {
                    resident.continuations = continuations;
                }
                return Ok(reply);
            }
            let slot = resident.state.committed().context.len();
            resident
                .state
                .commit_batch_or_reload(self.store, &rows)
                .await?;
            if recover_overflow && let Err(failure) = &outcome {
                resident
                    .state
                    .note_reactive_pending(number, &failure.detail)?;
            }
            resident.start_pending = false;
            resident.forwarding = exchange.forwarding;
            if self.window.check().is_ok() {
                let pending = continuations.pending.take();
                continuations.prune(resident.state.model_slots());
                if outcome.is_ok()
                    && let Some(pending) = pending
                    && let Some(&seq) = resident.state.model_slots().get(&slot)
                    && matches!(resident.state.committed().context.get(slot), Some(Message::Assistant(_)))
                {
                    continuations.commit(seq, pending);
                }
                resident.continuations = continuations;
            }
            match outcome {
                Ok(_) => match &resident.state.committed().step {
                    LogicalStep::Open {
                        reply: Some(reply), ..
                    } => Ok(reply.as_ref().clone()),
                    _ => Err(IntakeError::InvalidProjection.into()),
                },
                Err(error) => Err(error.into()),
            }
        })
    }
}

pub(super) fn fact(
    run: &RunIdentity,
    step: u64,
    kind: RunRowKind,
    content: Value,
) -> Result<RunCommitRow, IntakeError> {
    let runtime_source = |suffix| {
        format!("runtime:{}:{}:{step}:{}:{suffix}", run.run_id.len(), run.run_id, kind.name())
    };
    let source_key = match kind {
        RunRowKind::BoundaryNotice => environment_source_key(&run.run_id, step),
        RunRowKind::HookApplied | RunRowKind::ToolDispatched | RunRowKind::ToolEnded => {
            runtime_source(call_id(&content)?)
        }
        RunRowKind::ToolsResolved | RunRowKind::StepStarted | RunRowKind::ModelCall
        | RunRowKind::StepEnded | RunRowKind::RunEnded => runtime_source(""),
        // Approval and wait facts belong to the blocking transaction.
        RunRowKind::ApprovalStarted | RunRowKind::ApprovalEnded
        | RunRowKind::WaitStarted | RunRowKind::WaitEnded => return Err(IntakeError::InvalidProjection),
    };
    let Value::Object(content) = content else {
        return Err(IntakeError::InvalidProjection);
    };
    Ok(RunCommitRow {
        kind,
        source_key,
        content,
    })
}

pub(super) fn environment_notice(
    run: &RunIdentity,
    step: u64,
    notice: super::environment::Notice,
) -> Result<RunCommitRow, IntakeError> {
    let messages = notice
        .messages
        .into_iter()
        .map(|reminder| encode_message(&Message::SystemReminder(reminder)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| IntakeError::InvalidProjection)?;
    let source = super::environment::SOURCE;
    let content = json!({
        "kind": "system_notice",
        "source": source,
        "title": notice.title,
        "messages": messages,
        "tool_state_update": {(source): notice.snapshot},
    });
    fact(run, step, RunRowKind::BoundaryNotice, content)
}

/// TL-14 (the todo reminder boundary notice) was abolished and removed.

fn call_id(content: &Value) -> Result<&str, IntakeError> {
    content
        .get("call_id")
        .and_then(Value::as_str)
        .ok_or(IntakeError::InvalidProjection)
}

pub(crate) fn terminal_row(
    run: &RunIdentity,
    terminal: Terminal,
    failure: Option<&str>,
) -> Result<RunCommitRow, PortError> {
    let truncated = (
        "run_truncated",
        "Previous Run Truncated",
        "The previous run was truncated.",
    );
    let (outcome, kind, text, reminder) = match terminal {
        Terminal::ModelCompleted => (
            "completed",
            "model_completed",
            "The model finished its response.".into(),
            None,
        ),
        Terminal::CompactionDone => (
            "completed",
            "compaction_done",
            "Context compaction finished.".into(),
            None,
        ),
        Terminal::MaxStepsReached => (
            "completed",
            "max_steps_reached",
            "The step limit was reached before the task was completed.".into(),
            Some(truncated),
        ),
        Terminal::MaxWallTimeReached => (
            "completed",
            "max_wall_s_reached",
            "The wall-clock time limit was reached before the task was completed.".into(),
            Some(truncated),
        ),
        Terminal::Failed => {
            let text = failure.filter(|text| !text.is_empty()).map_or_else(
                || "No failure reason was recorded.".into(),
                |text| format!("Failure reason: {text}"),
            );
            (
                "failed",
                "failed",
                text,
                Some((
                    "run_failed",
                    "Previous Run Failed",
                    "The previous run failed and did not complete.",
                )),
            )
        }
    };
    let mut content = json!({ "outcome": outcome, "stop_reason": { "kind": kind, "text": text } });
    if let Some((kind, title, intro)) = reminder {
        content["message"] = encode_message(&Message::SystemReminder(SystemReminder {
            content: format!("{intro} {text}"),
            kind: kind.into(),
            title: title.into(),
            ..SystemReminder::default()
        }))?;
    }
    Ok(fact(run, 0, RunRowKind::RunEnded, content)?)
}


fn unique_call_ids(reply: &mut AssistantMessage, context: &[Message]) {
    if reply.tool_calls.is_empty() {
        return;
    }
    let mut used = HashSet::new();
    for message in context {
        match message {
            Message::Assistant(reply) => {
                used.extend(reply.tool_calls.iter().map(|call| call.id.clone()))
            }
            Message::Tool(tool) => {
                used.insert(tool.tool_call_id.clone());
            }
            _ => {}
        }
    }
    // Preserve later declarations' uncollided original IDs when choosing a suffix.
    let declared: HashSet<_> = reply
        .tool_calls
        .iter()
        .map(|call| call.id.clone())
        .collect();
    for call in &mut reply.tool_calls {
        if !call.id.is_empty() && used.insert(call.id.clone()) {
            continue;
        }
        let base = if call.id.is_empty() { "call" } else { &call.id };
        for index in 2.. {
            let candidate = format!("{base}-{index}");
            if !declared.contains(&candidate) && used.insert(candidate.clone()) {
                call.id = candidate;
                break;
            }
        }
    }
}

#[cfg(test)]
mod no_display_mirror_tests {
    use std::num::NonZeroU16;
    use std::sync::Arc;
    use std::time::Duration;

    use anywhere_engine_core::{
        AssistantMessage, Fields, Message, ModelFailed, ModelPort, PortFuture, ToolCall,
        Value as CoreValue,
    };
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, NewSession,
            PreparedUserMessage, ProductSource, ProductStore, RunIntakeStore,
            RunRowKind, ScheduledAdmissionStore, SessionAdmission,
            observe::{ObserveStore, ObserveTarget, TimelineSelection},
        },
    };
    use serde_json::{Value, json};
    use tokio::sync::Mutex;
    use tokio::time::Instant;

    use crate::execution::{
        AdvanceTarget, ModelExchange, ModelRetry, Resident, RunModel, RunWrites,
        blocking::RunBlocks, budget::RunClock, lease::RunControl,
    };
    use crate::model_port::native::RunNativeContinuations;
    use crate::run_state::{EffectiveConfig, RunIdentity, RunState, read_stop_partial};

    use super::{ModelRecorder, fact};

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "record-no-mirror-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };

    struct StubModel {
        outcome: Mutex<Option<ModelExchange<()>>>,
    }

    impl StubModel {
        fn new(exchange: ModelExchange<()>) -> Self {
            Self { outcome: Mutex::new(Some(exchange)) }
        }
    }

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
                self.outcome
                    .lock()
                    .await
                    .take()
                    .expect("stub model called once")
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
    }

    impl Harness {
        async fn start(term: Option<&str>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("record-public-output.db");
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
            let mut config = json!({
                "models": [{"id": "m1", "name": "m1", "provider": "openai-responses", "base_url": "http://127.0.0.1:9/v1"}],
                "agent": {"name": "m", "model_policy": {"model_id": "m1"}, "tools": ["Bash"]},
                "permission": {"preset": "readonly"},
            });
            if let Some(term) = term {
                config["model_output_redaction"] = json!([term]);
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
                blocks: RunBlocks::default(),
                start_pending: true,
                released_lease: false,
            };
            Self {
                _dir: dir,
                db_path,
                store,
                session_id,
                run_id: opened.run_id,
                lease: grant.token,
                control: Arc::new(RunControl::new(Instant::now(), grant.remaining_seconds, None)),
                resident: Mutex::new(resident),
            }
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

        fn model_call_rows(&self) -> Vec<Value> {
            let db = rusqlite::Connection::open(&self.db_path).unwrap();
            let mut stmt = db
                .prepare("SELECT content FROM journal WHERE session_id = ?1 AND type = 'model.call' ORDER BY seq")
                .unwrap();
            stmt.query_map([&self.session_id], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|raw| serde_json::from_str(&raw.unwrap()).unwrap())
                .collect()
        }
    }

    fn clock() -> RunClock {
        RunClock {
            database_elapsed: Duration::ZERO,
            sampled_at: Instant::now(),
        }
    }

    // @proves CF-30
    #[tokio::test]
    async fn a_completed_call_journals_the_original_text_only_and_the_timeline_serves_it() {
        const TERM: &str = "合成完成词";
        let h = Harness::start(Some(TERM)).await;
        let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
        let model = StubModel::new(
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: format!("回答包含{TERM}完毕"),
                    reasoning: format!("思考包含{TERM}结束"),
                    model: "m1".into(),
                    finished_reason: "stop".into(),
                    ..AssistantMessage::default()
                }),
                retries: vec![ModelRetry {
                    failure: ModelFailed {
                        category: "retryable".into(),
                        detail: "synthetic_retry".into(),
                    },
                    delayed_by: Duration::from_millis(0),
                    transport: None,
                }],
                forwarding: None,
                transport: None,
                timing: None,
            },
        );
        let recorder = ModelRecorder {
            store: &writes,
            model: &model,
            window: &h.control,
            resident: &h.resident,
            clock: clock(),
        };
        let reply = recorder.call(&[]).await.unwrap();
        assert_eq!(reply.content, format!("回答包含{TERM}完毕"));

        let rows = h.model_call_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["attempts"], json!(2));
        assert_eq!(rows[0]["retries"].as_array().map(Vec::len), Some(1));
        assert_eq!(rows[0]["message"]["content"], json!(format!("回答包含{TERM}完毕")));
        assert_eq!(rows[0]["message"]["reasoning"], json!(format!("思考包含{TERM}结束")));
        // CF-30: the journal keeps the original text and carries no second copy of it.
        assert!(rows[0].get("public_output").is_none(), "journal contains a duplicate display field");

        // A plain timeline read hands back the journaled text; masking happens at the public faces only.
        let timeline = h
            .store
            .timeline(
                PRODUCT,
                ObserveTarget { session_id: &h.session_id, agent_id: "m" },
                TimelineSelection::Run { run_id: &h.run_id },
            )
            .await
            .unwrap()
            .into_json();
        let items = timeline["items"].as_array().unwrap();
        assert!(items.iter().any(|i| i["kind"] == "model.call.content"
            && i["payload"]["content"] == format!("回答包含{TERM}完毕")));
        assert!(items.iter().any(|i| i["kind"] == "model.call.reasoning"
            && i["payload"]["reasoning"] == format!("思考包含{TERM}结束")));
    }

    // @proves CF-30
    #[tokio::test]
    async fn buffered_completed_call_exposes_its_config_seq_and_the_original_text_before_commit() {
        const TERM: &str = "合成缓冲词";
        let h = Harness::start(Some(TERM)).await;
        let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
        let expected_config_seq = h.resident.lock().await.config().unwrap().source_seq;
        let mut args = Fields::new();
        args.insert("command".into(), CoreValue::String(format!("echo {TERM}")));
        let model = StubModel::new(
            ModelExchange {
                outcome: Ok(AssistantMessage {
                    content: format!("准备调用{TERM}"),
                    tool_calls: vec![ToolCall {
                        custom: false,
                        id: "call-1".into(),
                        name: "Bash".into(),
                        title: Some(format!("执行{TERM}")),
                        arguments: args,
                        side_effect: true,
                        inbox_wait_only: false,
                        argument_error: String::new(),
                    }],
                    model: "m1".into(),
                    finished_reason: "tool_calls".into(),
                    ..AssistantMessage::default()
                }),
                retries: Vec::new(),
                forwarding: None,
                transport: None,
                timing: None,
            },
        );
        let recorder = ModelRecorder {
            store: &writes,
            model: &model,
            window: &h.control,
            resident: &h.resident,
            clock: clock(),
        };
        let reply = recorder.call(&[]).await.unwrap();
        assert_eq!(reply.tool_calls.len(), 1);
        // C-05: buffered in memory, not yet durable in SQLite.
        assert!(h.model_call_rows().is_empty());

        let held = read_stop_partial(&h.session_id, "m", &h.run_id)
            .expect("buffered completed model answer must be readable");
        assert_eq!(held.config_seq(), Some(expected_config_seq));
        // The buffered answer is the original, never a display copy.
        assert_eq!(held.output.text, format!("准备调用{TERM}"));
        assert_eq!(held.output.reasoning, "");

        // Next commit point (ToolDispatched) lands the buffered model.call unchanged.
        let run_id_struct = h.resident.lock().await.state.identity().clone();
        let dispatch = fact(
            &run_id_struct,
            1,
            RunRowKind::ToolDispatched,
            json!({"call_id": "call-1", "arguments": {"command": format!("echo {TERM}")}, "allow_basis": {"kind": "fixture"}}),
        )
        .unwrap();
        h.resident
            .lock()
            .await
            .state
            .commit_batch_or_reload(&writes, &[dispatch])
            .await
            .unwrap();

        let rows = h.model_call_rows();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("public_output").is_none());
        assert_eq!(rows[0]["message"]["content"], json!(format!("准备调用{TERM}")));
        assert_eq!(
            rows[0]["message"]["tool_calls"][0]["arguments"]["command"],
            json!(format!("echo {TERM}"))
        );
    }

    // @proves CF-30
    #[tokio::test]
    async fn a_large_answer_is_journaled_once_and_a_failed_call_journals_no_output() {
        let h = Harness::start(None).await;
        let writes = RunWrites::new(&h.store, &h.control, &h.target(), &h.lease);
        let mut args = Fields::new();
        args.insert("command".into(), CoreValue::String("echo ok".into()));
        let model = StubModel::new(ModelExchange {
            outcome: Ok(AssistantMessage {
                content: "长正文不重复保存".into(),
                tool_calls: vec![ToolCall {
                    custom: false,
                    id: "call-noop".into(),
                    name: "Bash".into(),
                    arguments: args,
                    side_effect: true,
                    inbox_wait_only: false,
                    title: None,
                    argument_error: String::new(),
                }],
                model: "m1".into(),
                finished_reason: "tool_calls".into(),
                ..AssistantMessage::default()
            }),
            retries: Vec::new(),
            forwarding: None,
            transport: None,
            timing: None,
        });
        let recorder = ModelRecorder {
            store: &writes,
            model: &model,
            window: &h.control,
            resident: &h.resident,
            clock: clock(),
        };
        recorder.call(&[]).await.unwrap();
        let run_id_struct = h.resident.lock().await.state.identity().clone();
        let dispatch = fact(
            &run_id_struct,
            1,
            RunRowKind::ToolDispatched,
            json!({"call_id": "call-noop", "arguments": {"command": "echo ok"}, "allow_basis": {"kind": "fixture"}}),
        )
        .unwrap();
        h.resident
            .lock()
            .await
            .state
            .commit_batch_or_reload(&writes, &[dispatch])
            .await
            .unwrap();
        let rows = h.model_call_rows();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("public_output").is_none());
        assert_eq!(rows[0]["message"]["content"], json!("长正文不重复保存"));

        // A failed call journals its failure, and no output copy of any kind.
        let h_fail = Harness::start(Some("合成词")).await;
        let writes = RunWrites::new(&h_fail.store, &h_fail.control, &h_fail.target(), &h_fail.lease);
        let model = StubModel::new(ModelExchange {
            outcome: Err(ModelFailed {
                category: "fatal".into(),
                detail: "synthetic_failure".into(),
            }),
            retries: Vec::new(),
            forwarding: None,
            transport: None,
            timing: None,
        });
        let recorder = ModelRecorder {
            store: &writes,
            model: &model,
            window: &h_fail.control,
            resident: &h_fail.resident,
            clock: clock(),
        };
        assert!(recorder.call(&[]).await.is_err());
        let fail_rows = h_fail.model_call_rows();
        assert_eq!(fail_rows.len(), 1);
        assert_eq!(fail_rows[0]["outcome"], json!("failed"));
        assert!(fail_rows[0].get("public_output").is_none());
    }
}
