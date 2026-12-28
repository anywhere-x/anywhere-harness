use anywhere_engine_core::{ContextUpdate, Message, PortError, PortFuture, SystemReminder};
use anywhere_engine_store::store::{
    ActiveContextEntry, CompactionArchive, CompactionOperation, CompactionResult, CompactionStore,
    CompactionTrigger, ContextCoordinate, LeaseStore, RunCommitStore, RunIntakeStore, RunRowKind,
    choose_compaction_cut,
};
use anywhere_engine_store::store::compaction::CompactionInput;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{sync::Mutex, time::Instant};

use crate::compaction_diag as diag;
use crate::{
    message_codec::{encode_message, encode_usage},
    run_state::{IntakeError, LogicalStep, RunIdentity},
};

use super::super::{
    ModelContinuations, PreCompactOutcome, PreCompactRequest, Resident, RunModel, RunTools,
    RunWrites, Terminal, committed_hook_states,
    hooks::Estimate,
    lease::RunControl,
    record::{fact, terminal_row},
    write::{COMMIT_WINDOW, compaction::CompactionWrite},
};
use super::{AttemptFailure, AttemptResult, SummaryFailure, archive::markdown, estimate_context, estimate_message, guarded_attempt, with_archive_directory};

pub(in crate::execution) struct Maintenance<'a, 'claim, S, M: RunModel, T> {
    pub store: &'a RunWrites<'claim, S>,
    pub window: &'a RunControl,
    pub resident: &'a Mutex<Resident<M::Forwarding>>,
    pub model: &'a M,
    pub tools: &'a T,
}

impl<S: CompactionStore + LeaseStore + RunIntakeStore + RunCommitStore, M: RunModel, T: RunTools>
    Maintenance<'_, '_, S, M, T>
{
    pub async fn refresh_archive_limit(&self) -> Result<(), PortError> {
        let mut resident = self.resident.lock().await;
        let limit = anywhere_engine_store::store::compaction::archive_limit(&resident.config()?.value);
        if limit != resident.archive_limit {
            let run = resident.state.identity();
            resident.compaction_archives = self.window.external(
                self.store.store.read_compaction_archives(&run.product_id, &run.session_id, &run.agent_id, &run.run_id, limit),
            ).await??;
            resident.archive_limit = limit;
        }
        Ok(())
    }

    /// CP-02: decide whether this step should compact. The lock is held only to
    /// read the configuration and the context's identity; the estimate itself
    /// runs outside it, and a step that changed neither the configuration nor
    /// the context reuses the previous estimate without reading the context.
    ///
    /// The context is keyed by its committed Journal sequence, not its length:
    /// a replacement can keep the same message count while changing every
    /// message, so the sequence is what tells one context from another.
    pub async fn predictive(&self, estimate: &mut Option<Estimate>) -> Result<bool, PortError> {
        self.refresh_archive_limit().await?;
        enum Source {
            /// The Store declared this context's usage; nothing to project.
            Baseline(u64),
            /// A prior estimate of exactly this configuration and context.
            Cached(Option<u64>),
            /// Project the context once, outside the lock.
            Project(Vec<Message>),
        }
        let (config, run, context_len, journal_seq, source) = {
            let resident = self.resident.lock().await;
            self.window.check()?;
            let config = resident.config()?;
            let run = resident.state.identity().clone();
            let context_len = resident.state.committed().context.len();
            let journal_seq = resident.state.committed().version.journal_seq;
            let fresh = estimate
                .is_some_and(|cached| cached.covers(config.source_seq, journal_seq, context_len));
            let source = if let Some(used) = resident.state.context_used().filter(|_| {
                resident.state.compaction().context_archive_seq == resident.compaction_archives.latest_seq
            }) {
                Source::Baseline(used)
            } else if context_len < 2 {
                Source::Cached(None)
            } else if fresh {
                Source::Cached(estimate.and_then(|cached| cached.used))
            } else {
                Source::Project(with_archive_directory(&resident.state.committed().context, &resident.compaction_archives).0.into_owned())
            };
            (config, run, context_len, journal_seq, source)
        };
        let used = match source {
            Source::Baseline(used) => Some(used),
            Source::Cached(used) => used,
            Source::Project(context) => {
                let used = self.model.estimate_context_tokens(&run, &config, &context);
                *estimate = Some(Estimate { source_seq: config.source_seq, journal_seq, context_len, used });
                used
            }
        };
        Ok(used.is_some_and(|used| used >= ContextBudget::read(&config.value).trigger))
    }

    pub async fn compact(&self, trigger: CompactionTrigger) -> Result<ContextUpdate, PortError> {
        self.refresh_archive_limit().await?;
        // C-05: every trigger empties the ride-along buffer before the summary
        // is declared. The buffered model answer becomes citable only then.
        {
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            if resident.state.has_pending_tool_ends() || resident.state.has_pending_model_rows() {
                resident.commit_tool_facts(self.store, &[]).await?;
            }
        }
        let (mut operation, config, run, step, expected, rewind, input, reserve, fits_reserve, hook_states) = {
            let resident = self.resident.lock().await;
            self.window.check()?;
            let state = &resident.state;
            let status = state.compaction();
            let run = state.identity();
            let scope = state.compaction_scope()?;
            let intent_through = if trigger == CompactionTrigger::Manual {
                Some(
                    status
                        .intent_through
                        .ok_or(IntakeError::InvalidProjection)?,
                )
            } else {
                None
            };
            let operation = CompactionOperation {
                operation_id: status.operation_id(&run.run_id, scope.step)?,
                trigger,
                intent_through,
                hook_notes: Vec::new(),
                hook_applied: Vec::new(),
            };
            let input = match intent_through {
                Some(seq) => Some(
                    self.window
                        .external(self.store.store.read_compaction_input(scope, seq))
                        .await??,
                ),
                None => None,
            };
            let config = resident.config()?;
            let reserve = ContextBudget::read(&config.value).reserve;
            let fits_reserve = trigger == CompactionTrigger::Manual
                && estimate_context(&state.committed().context) <= reserve;
            (
                operation,
                config,
                run.clone(),
                scope.step,
                scope.expected,
                status.rewind_seq,
                input,
                reserve,
                fits_reserve,
                committed_hook_states(&state.committed().tool_state),
            )
        };
        let trace = diag::begin(&run, &operation.operation_id);
        diag::event("prepare", json!({"step": step, "trigger": format!("{trigger:?}")}));
        let (request_id, instruction) = match &input {
            Some(CompactionInput::Explicit {
                request_id,
                instruction,
            }) => (Some(request_id.as_str()), instruction.as_deref()),
            None => (None, None),
        };
        let (notes, applied) = if !fits_reserve && let Some(consultation) = self.tools.pre_compact(PreCompactRequest {
            run: &run,
            config: &config,
            step,
            trigger,
            compaction_key: &operation.operation_id,
            request_id,
            hook_states: &hook_states,
        }) {
            self.store
                .confirm_dispatch_authority(
                    Instant::now() + COMMIT_WINDOW,
                    anywhere_engine_store::store::LeaseReadPurpose::Independent,
                )
                .await?;
            match self.window.external(consultation).await?? {
                PreCompactOutcome::Continue(notes) => (notes, Vec::new()),
                PreCompactOutcome::ContinueWithState(notes, applied) => (notes, applied),
                PreCompactOutcome::Fail(failure) => {
                    let mut resident = self.resident.lock().await;
                    self.window.check()?;
                    let state = &mut resident.state;
                    let scope = state.compaction_scope()?;
                    if scope.expected != expected || scope.step != step {
                        return Err(IntakeError::InvalidProjection.into());
                    }
                    let mut rows = Vec::with_capacity(2);
                    if matches!(state.committed().step, LogicalStep::Open { .. }) {
                        rows.push(fact(
                            &run,
                            step,
                            RunRowKind::StepEnded,
                            json!({ "outcome": "failed" }),
                        )?);
                    }
                    rows.push(terminal_row(
                        &run,
                        Terminal::Failed,
                        Some(&failure.to_string()),
                    )?);
                    state.commit_batch_or_reload(self.store, &rows).await?;
                    return Err(failure.into());
                }
            }
        } else {
            (Vec::new(), Vec::new())
        };
        let (draft, write_by) = {
            let mut resident = self.resident.lock().await;
            self.window.check()?;
            let state = &resident.state;
            let scope = state.compaction_scope()?;
            if scope.expected != expected || scope.step != step {
                return Err(IntakeError::InvalidProjection.into());
            }
            let draft = if fits_reserve {
                None
            } else {
                Draft::from_context(
                    &state.committed().context,
                    state.context_coordinates(),
                    reserve,
                    &run,
                    rewind,
                )?
            };
            if draft.is_some() {
                // Notes are a fact of the summary operation, not of an unworkable cut.
                operation.hook_notes = notes;
                operation.hook_applied = applied;
            } else if trigger == CompactionTrigger::Predictive {
                trace.finish("no_cut", json!({}));
                return Ok(ContextUpdate::Unchanged);
            }
            diag::event("declare", json!({}));
            let write_by = self.store.declare_compaction(scope, &operation).await?;
            let draft = draft.map(|draft| {
                let (projected, directory_slot) =
                    with_archive_directory(&draft.folded, &resident.compaction_archives);
                let slots = resident
                    .state
                    .model_slots()
                    .range(..draft.folded.len())
                    .map(|(&slot, &seq)| (slot + usize::from(directory_slot.is_some_and(|index| slot >= index)), seq))
                    .collect();
                let history = std::mem::take(&mut resident.continuations);
                (projected.into_owned(), draft, slots, history)
            });
            (draft, write_by)
        };
        let result = if let Some((projected, draft, slots, mut history)) = draft {
            let (sampled_from, remaining_seconds) =
                self.store
                    .confirm_dispatch_authority(
                        write_by,
                        anywhere_engine_store::store::LeaseReadPurpose::ReceiptCoverable,
                    )
                    .await?;
            self.window.check_dispatch_sample(sampled_from, remaining_seconds)?;
            let authorize_dispatch = || -> PortFuture<'_, Result<(), PortError>> {
                Box::pin(async move {
                    let (sampled_from, remaining_seconds) = self.store
                        .confirm_dispatch_authority(
                            Instant::now() + COMMIT_WINDOW,
                            anywhere_engine_store::store::LeaseReadPurpose::ReceiptCoverable,
                        )
                        .await?;
                    self.window.check_dispatch_sample(sampled_from, remaining_seconds)
                })
            };
            let attempt = guarded_attempt(
                self.window,
                async {
                    // RunControl can cancel the guarded future before this first poll.
                    self.store.compaction_summary_dispatched(
                        &run,
                        step,
                        expected,
                        &operation.operation_id,
                    );
                    diag::event("summary", json!({"messages": projected.len()}));
                    self.model
                        .summarize_with_continuations(
                            &run,
                            &config,
                            &projected,
                            instruction,
                            &operation.hook_notes,
                            ModelContinuations {
                                history: &mut history,
                                slots: &slots,
                                authorize_dispatch: &authorize_dispatch,
                            },
                        )
                        .await
                },
                async {
                    diag::event("archive", json!({}));
                    let result = self.tools
                        .archive_compaction(&config, &draft.archive_key, draft.markdown.as_bytes())
                        .await;
                    diag::event("archive_done", json!({"ok": result.is_ok()}));
                    result
                },
            )
            .await?;
            self.resident.lock().await.continuations = history;
            conclusion(draft.cut, attempt)?
        } else if fits_reserve {
            CompactionResult::FitsReserve
        } else {
            CompactionResult::Failed {
                reason: "not enough committed context to compact".into(),
                model: None,
                usage: None,
            }
        };
        let replaced = matches!(result, CompactionResult::Completed { .. });
        let mut resident = self.resident.lock().await;
        self.window.check()?;
        let state = &mut resident.state;
        let scope = state.compaction_scope()?;
        let outcome = match &result {
            CompactionResult::Completed { .. } => "completed",
            CompactionResult::Failed { .. } => "failed",
            CompactionResult::FitsReserve => "fits_reserve",
        };
        diag::event("commit", json!({"outcome": outcome}));
        let published = self.store.publish_compaction(scope, &operation, result).await;
        trace.finish(if published.is_ok() { "committed" } else { "commit_error" }, json!({"outcome": outcome}));
        let update = match published? {
            CompactionWrite::Committed(mut receipt) => {
                let archive = receipt.archive.take();
                let seq = receipt.version.journal_seq;
                let update = state.apply_compaction(receipt)?;
                if let Some(archive) = archive {
                    let limit = resident.archive_limit;
                    resident.compaction_archives.append(seq, archive, limit);
                }
                update
            }
            CompactionWrite::Confirmed(version) => {
                let deadline = Instant::now() + std::time::Duration::from_secs(2);
                let snapshot = self.store.reload_committed_snapshot(&run, scope.lease, deadline).await?;
                let update = state.apply_confirmed_compaction(version, snapshot, replaced)?;
                if replaced {
                    resident.compaction_archives = self.window.external(
                        self.store.store.read_compaction_archives(&run.product_id, &run.session_id, &run.agent_id, &run.run_id, resident.archive_limit),
                    ).await??;
                }
                update
            }
        };
        let Resident {
            state,
            continuations,
            ..
        } = &mut *resident;
        continuations.prune(state.model_slots());
        Ok(update)
    }
}

pub(super) struct ContextBudget {
    trigger: u64,
    reserve: u64,
}

impl ContextBudget {
    fn read(config: &Map<String, Value>) -> Self {
        use anywhere_engine_store::store::compaction::{context_ratio, effective_context_budget};

        let context = config.get("context").and_then(Value::as_object);
        let (window, trigger_ratio) = effective_context_budget(context);
        Self {
            trigger: (window as f64 * trigger_ratio).floor() as u64,
            reserve: (window as f64 * context_ratio(context, "reserve_ratio", 0.1)).floor() as u64,
        }
    }
}

pub(super) struct Draft {
    pub(super) cut: ContextCoordinate,
    folded: Vec<Message>,
    archive_key: String,
    markdown: String,
}

impl Draft {
    pub(super) fn from_context(
        messages: &[Message],
        coordinates: &[ContextCoordinate],
        reserve: u64,
        run: &RunIdentity,
        rewind: Option<u64>,
    ) -> Result<Option<Self>, PortError> {
        if messages.len() != coordinates.len() {
            return Err(IntakeError::InvalidProjection.into());
        }
        let entries = coordinates
            .iter()
            .zip(messages)
            .map(|(&coordinate, message)| {
                Ok(ActiveContextEntry {
                    coordinate,
                    message: encode_message(message)?,
                })
            })
            .collect::<Result<Vec<_>, crate::message_codec::MessageCodecError>>()?;
        let index: std::collections::HashMap<_, _> =
            coordinates.iter().copied().zip(messages).collect();
        let Some(cut) = choose_compaction_cut(&entries, reserve, |entry| {
            estimate_message(index[&entry.coordinate])
        })?
        else {
            return Ok(None);
        };
        let start = coordinates
            .iter()
            .position(|&coordinate| coordinate == cut)
            .ok_or(IntakeError::InvalidProjection)?;
        let mut identity = Sha256::new();
        identity.update(serde_json::to_vec(&(&run.session_id, &run.agent_id, rewind))?);
        for entry in &entries[..start] {
            let mut line = json!({
                "seq": entry.coordinate.seq,
                "idx": entry.coordinate.idx,
                "message": entry.message,
            });
            line.sort_all_objects();
            identity.update(serde_json::to_vec(&line)?);
            identity.update(b"\n");
        }
        Ok(Some(Self {
            cut,
            folded: messages[..start].to_vec(),
            archive_key: format!("{:x}", identity.finalize()),
            markdown: markdown(&messages[..start]),
        }))
    }
}

fn conclusion(
    cut: ContextCoordinate,
    attempt: AttemptResult<CompactionArchive>,
) -> Result<CompactionResult, PortError> {
    Ok(match attempt {
        AttemptResult::Completed { summary, archive } => CompactionResult::Completed {
            cut,
            summary: summary.text,
            name: summary.name,
            description: summary.description,
            message: notice(&archive)?,
            archive,
            model: Some(summary.model),
            usage: summary.usage.map(encode_usage),
        },
        AttemptResult::Failed {
            reason: AttemptFailure::Archive { summary, reason },
        } => CompactionResult::Failed {
            reason: reason.into(),
            model: Some(summary.model),
            usage: summary.usage.map(encode_usage),
        },
        AttemptResult::Failed {
            reason: AttemptFailure::Summary(reason),
        } => {
            let text = reason.to_string();
            let (model, usage) = match reason {
                SummaryFailure::Model { model, usage, .. } => (Some(model), usage.map(encode_usage)),
                SummaryFailure::Empty { model, usage } => (Some(model), usage.map(encode_usage)),
                SummaryFailure::InvalidConfig(_) | SummaryFailure::Unavailable => (None, None),
            };
            CompactionResult::Failed {
                reason: text,
                model,
                usage,
            }
        }
    })
}

fn notice(archive: &CompactionArchive) -> Result<Value, PortError> {
    let uri = anywhere_engine_store::resource_locator::device_file_uri(&archive.device_id, &archive.path);
    let location = uri.clone().unwrap_or_else(|| format!("{} at {}", archive.device_id, archive.path));
    Ok(encode_message(&Message::SystemReminder(SystemReminder {
        title: "Context Compacted".into(),
        kind: "context_compacted".into(),
        content: format!(
            "The summary at the beginning covers only the earlier part of the conversation.\n\n\
             The original messages between the summary and this reminder came later and may add to or update the summary. Read them in order and follow the latest explicit information.\n\n\
             This reminder marks where compaction happened. Continue from your current progress and retain the latest declared model, permissions, device, working directory, and task status. The summary was written later but describes an earlier state. Process new messages after this reminder as usual.\n\n\
             For details from the earlier conversation, use Read to open {location}.",
        ),
        payload: uri.into_iter().map(|uri| ("uri".into(), anywhere_engine_core::Value::String(uri))).collect(),
        ..Default::default()
    }))?)
}
