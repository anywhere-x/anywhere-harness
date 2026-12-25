use std::future::pending;
use std::num::NonZeroU64;

use anywhere_engine_core::{
    AssistantMessage, ContextUpdate, HardLimit, Hooks, Message, ModelPort, PortError, PortFuture,
    PreStepAction, PreparedTool, RunOutcome, StepEntry, StepEvent, Stop, StopDecision, SummaryInfo,
    ToolCall, ToolMessage, ToolOutcome, ToolPort, ToolStatus, UserMessage, run_steps,
};
use anywhere_engine_runtime::run_state::{
    CommitEffect, CommitOutcome, CommitReceipt, EffectiveConfig, LogicalStep, ReplayReceipt,
    RunDelta, RunIdentity, RunSnapshot, RunState, RunStateError, RunVersion,
};
use serde_json::json;

fn version(revision: u64, journal_seq: u64) -> RunVersion {
    RunVersion {
        revision,
        journal_seq,
    }
}

fn identity(run_id: &str) -> RunIdentity {
    RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "session".into(),
        agent_id: "agent".into(),
        run_id: run_id.into(),
    }
}

fn user(content: &str) -> Message {
    Message::User(UserMessage {
        content: content.into(),
        timestamp: 1.0,
        ..UserMessage::default()
    })
}

fn config(source_seq: u64, model: &str) -> EffectiveConfig {
    EffectiveConfig {
        source_seq: NonZeroU64::new(source_seq).unwrap(),
        value: json!({"model": {"name": model}})
            .as_object()
            .unwrap()
            .clone()
            .into(),
    }
}

fn snapshot() -> RunSnapshot {
    RunSnapshot {
        version: version(4, 10),
        step: LogicalStep::Between { number: 0 },
        config: Some(config(9, "initial")),
        context: vec![user("initial input")],
        completed_tools: vec![],
        tool_state: Default::default(),
        tool_sources: Default::default(),
    }
}

fn committed(previous: RunVersion, version: RunVersion, delta: RunDelta) -> CommitOutcome {
    CommitOutcome::Committed {
        previous,
        version,
        delta,
    }
}

fn observe(
    run: &mut RunState<u8>,
    identity: &RunIdentity,
    outcome: CommitOutcome,
) -> Result<CommitEffect, RunStateError> {
    run.observe(CommitReceipt {
        run: identity,
        lease: &1,
        outcome,
    })
}

fn append(content: &str) -> RunDelta {
    RunDelta {
        context: ContextUpdate::Append(vec![user(content)]),
        ..RunDelta::default()
    }
}

/// A replay receipt for a batch whose rows are `first_seq..=version.journal_seq`
/// and whose subject's preceding row is `preceding` (`None`: the batch starts
/// at sequence 1).
fn replayed(version: RunVersion, first_seq: u64, preceding: Option<u64>) -> CommitOutcome {
    assert!(first_seq <= version.journal_seq);
    CommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version,
            first_seq: NonZeroU64::new(first_seq).unwrap(),
            preceding: preceding.map(|seq| NonZeroU64::new(seq).unwrap()),
        },
    }
}

fn reply_with_tool() -> (AssistantMessage, ToolMessage) {
    let call = ToolCall {
        id: "tool-1".into(),
        name: "test".into(),
        ..ToolCall::default()
    };
    let tool = ToolMessage {
        timestamp: 12.0,
        duration_ms: Some(25.0),
        ..ToolMessage::new(&call, "committed result", ToolStatus::Completed)
    };
    let reply = AssistantMessage {
        tool_calls: vec![call],
        timestamp: 11.0,
        ..AssistantMessage::default()
    };
    (reply, tool)
}

#[test]
fn snapshot_advances_from_store_projections_across_steps() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    assert_eq!(run.committed(), &initial);
    let (reply, tool) = reply_with_tool();
    let started = LogicalStep::Open {
        number: NonZeroU64::MIN,
        reply: Some(Box::new(reply.clone())),
    };
    let receipt = committed(
        version(4, 10),
        version(5, 12),
        RunDelta {
            step: Some(started.clone()),
            context: ContextUpdate::Append(vec![Message::Assistant(reply.clone())]),
            ..RunDelta::default()
        },
    );
    assert_eq!(observe(&mut run, &id, receipt), Ok(CommitEffect::Applied));
    assert_eq!(run.committed().step, started);
    assert_eq!(run.committed().context[1], Message::Assistant(reply));
    assert!(run.committed().completed_tools.is_empty());

    let receipt = committed(
        version(5, 12),
        version(6, 13),
        RunDelta {
            context: ContextUpdate::Append(vec![Message::Tool(tool.clone())]),
            completed_tools: vec![tool.clone()],
            ..RunDelta::default()
        },
    );
    observe(&mut run, &id, receipt).unwrap();
    assert_eq!(
        run.committed().completed_tools.as_slice(),
        std::slice::from_ref(&tool)
    );
    assert_eq!(run.committed().context[2], Message::Tool(tool));

    // step.ended can move the journal waterline without changing the document revision.
    let receipt = committed(
        version(6, 13),
        version(6, 14),
        RunDelta {
            step: Some(LogicalStep::Between { number: 1 }),
            ..RunDelta::default()
        },
    );
    observe(&mut run, &id, receipt).unwrap();
    assert_eq!(run.committed().version, version(6, 14));
    assert_eq!(run.committed().step.number(), 1);
    assert_eq!(run.committed().completed_tools.len(), 1);

    let summary = Message::SummaryInfo(SummaryInfo {
        content: "compacted history".into(),
        ..SummaryInfo::default()
    });
    let replacement = vec![summary.clone(), user("retained tail")];
    let receipt = committed(
        version(6, 14),
        version(7, 15),
        RunDelta {
            context: ContextUpdate::Replace {
                context: replacement.clone(),
                added: vec![summary],
            },
            ..RunDelta::default()
        },
    );
    observe(&mut run, &id, receipt).unwrap();
    assert_eq!(run.committed().context, replacement);

    let next_step = LogicalStep::Open {
        number: NonZeroU64::new(2).unwrap(),
        reply: None,
    };
    let receipt = committed(
        version(7, 15),
        version(8, 17),
        RunDelta {
            step: Some(next_step.clone()),
            ..RunDelta::default()
        },
    );
    observe(&mut run, &id, receipt).unwrap();
    assert_eq!(run.committed().step, next_step);
    assert!(run.committed().completed_tools.is_empty());
    assert!(matches!(
        run.committed().step.entry(),
        Some(StepEntry::RetryModel)
    ));
}

#[test]
fn rejected_commits_keep_the_snapshot_and_retries_append_once() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    assert_eq!(
        observe(&mut run, &id, CommitOutcome::Rejected),
        Err(RunStateError::CommitRejected),
    );
    assert_eq!(run.committed(), &initial);

    let receipt = || committed(version(4, 10), version(5, 11), append("committed retry"));
    assert_eq!(observe(&mut run, &id, receipt()), Ok(CommitEffect::Applied));
    assert_eq!(
        observe(&mut run, &id, receipt()),
        Ok(CommitEffect::AlreadyObserved),
    );
    assert_eq!(
        observe(&mut run, &id, replayed(version(5, 11), 11, Some(10)),),
        Ok(CommitEffect::AlreadyObserved),
    );
    assert_eq!(
        run.committed().context,
        [user("initial input"), user("committed retry")],
    );
}

#[test]
fn effective_configuration_advances_from_a_committed_input_fact() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    assert_eq!(
        observe(&mut run, &id, CommitOutcome::Rejected),
        Err(RunStateError::CommitRejected)
    );
    assert_eq!(run.committed(), &initial);

    let newer = config(11, "after-intake");
    let delta = RunDelta {
        config: Some(newer.clone()),
        ..append("next message")
    };
    observe(
        &mut run,
        &id,
        committed(version(4, 10), version(5, 11), delta),
    )
    .unwrap();
    let committed_config = run.committed().config.as_ref().unwrap();
    assert_eq!(committed_config, &newer);
    assert!(std::sync::Arc::ptr_eq(
        &committed_config.value,
        &newer.value
    ));

    let wrong = RunDelta {
        config: Some(config(13, "unconfirmed")),
        ..append("unconfirmed input")
    };
    assert_eq!(
        observe(
            &mut run,
            &id,
            committed(version(5, 11), version(6, 12), wrong)
        ),
        Err(RunStateError::NeedsReload)
    );
    assert_eq!(run.committed().config.as_ref(), Some(&newer));
    assert_eq!(
        run.committed().context,
        [user("initial input"), user("next message")]
    );
}

#[test]
fn a_journal_gap_blocks_progress_even_if_the_document_revision_matches() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    let later = committed(version(4, 11), version(5, 12), append("later delivery"));
    assert_eq!(
        observe(&mut run, &id, later),
        Err(RunStateError::NeedsReload)
    );
    assert_eq!(run.committed(), &initial);
    assert!(matches!(
        run.kernel_input(),
        Err(RunStateError::NeedsReload)
    ));

    let delayed = committed(version(4, 10), version(4, 11), RunDelta::default());
    assert_eq!(
        observe(&mut run, &id, delayed),
        Err(RunStateError::NeedsReload)
    );
    assert_eq!(run.committed(), &initial);
}

#[test]
fn an_incompatible_workspace_receipt_keeps_the_snapshot_and_blocks_progress() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    let workspaces = anywhere_engine_store::store::workspace::WorkspaceState::decode(&json!({
        "current_workspace_id": "missing",
        "list": [{"id": "missing", "cwd": "/fixture"}],
    })).unwrap();
    let outcome = committed(
        initial.version,
        version(5, 12),
        RunDelta {
            step: Some(LogicalStep::Between { number: 1 }),
            workspaces: Some(workspaces),
            ..append("unconfirmed input")
        },
    );

    assert_eq!(observe(&mut run, &id, outcome), Err(RunStateError::NeedsReload));
    assert_eq!(run.committed(), &initial);
    assert!(matches!(run.kernel_input(), Err(RunStateError::NeedsReload)));
}

#[test]
fn a_revision_jump_or_idempotent_ack_ahead_of_memory_requires_reload() {
    let id = identity("run");
    let initial = snapshot();
    for outcome in [
        committed(version(4, 10), version(6, 11), append("skipped revision")),
        replayed(version(5, 11), 11, Some(10)),
    ] {
        let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
        assert_eq!(
            observe(&mut run, &id, outcome),
            Err(RunStateError::NeedsReload),
        );
        assert_eq!(run.committed(), &initial);
    }
}

#[test]
fn a_replayed_batch_the_view_already_passed_is_observed_whatever_precedes_it() {
    let id = identity("run");
    // The view stands on the row after the batch: it observed the batch
    // through an ordinary receipt and the same batch is now replayed.
    let passed = RunSnapshot {
        version: version(5, 12),
        context: vec![user("initial input"), user("batch"), user("next")],
        ..snapshot()
    };
    for preceding in [Some(10), Some(11), None] {
        let mut run = RunState::from_claim(id.clone(), 1, passed.clone());
        assert_eq!(
            observe(&mut run, &id, replayed(version(4, 11), 11, preceding)),
            Ok(CommitEffect::AlreadyObserved),
            "the view already covers the batch (preceding {preceding:?})"
        );
        assert_eq!(run.committed(), &passed);
        // An observed replay blocks nothing: the Run keeps advancing.
        assert!(run.kernel_input().is_ok(), "preceding {preceding:?}");
    }
}

#[test]
fn receipts_are_fenced_by_the_full_run_and_lease_identity() {
    let id = identity("run");
    let initial = snapshot();
    let mut run = RunState::from_claim(id.clone(), 1, initial.clone());
    let receipt = || committed(version(4, 10), version(5, 11), append("projected"));
    let other_product = RunIdentity {
        product_id: "other".into(),
        ..id.clone()
    };
    let other_session = RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "other".into(),
        ..id.clone()
    };
    let other_agent = RunIdentity {
        agent_id: "other".into(),
        ..id.clone()
    };
    for (other, lease) in [
        (identity("another-run"), 1),
        (other_agent, 1),
        (other_session, 1),
        (other_product, 1),
        (id.clone(), 2),
    ] {
        assert_eq!(
            run.observe(CommitReceipt {
                run: &other,
                lease: &lease,
                outcome: receipt(),
            }),
            Err(RunStateError::WrongClaim),
        );
        assert_eq!(
            run.lose_lease(&other, &lease),
            Err(RunStateError::WrongClaim)
        );
        assert_eq!(run.committed(), &initial);
    }
    assert_eq!(observe(&mut run, &id, receipt()), Ok(CommitEffect::Applied));
}

#[test]
fn lease_loss_rejects_late_success_and_a_new_claim_reads_a_new_snapshot() {
    let id = identity("run");
    let initial = snapshot();
    let late_receipt = || committed(version(4, 10), version(5, 11), append("db only"));
    for reported_by_commit in [true, false] {
        let mut old_run = RunState::from_claim(id.clone(), 1, initial.clone());
        if reported_by_commit {
            assert_eq!(
                observe(&mut old_run, &id, CommitOutcome::LeaseLost),
                Err(RunStateError::LeaseLost),
            );
        } else {
            old_run.lose_lease(&id, &1).unwrap();
        }
        assert_eq!(
            observe(&mut old_run, &id, late_receipt()),
            Err(RunStateError::LeaseLost),
        );
        assert!(matches!(
            old_run.kernel_input(),
            Err(RunStateError::LeaseLost)
        ));
        assert_eq!(old_run.committed(), &initial);
    }

    let rebuilt = RunSnapshot {
        version: version(5, 11),
        context: vec![user("initial input"), user("db only")],
        ..initial
    };
    let mut new_run = RunState::from_claim(id.clone(), 2, rebuilt.clone());
    assert_eq!(
        observe(&mut new_run, &id, late_receipt()),
        Err(RunStateError::WrongClaim)
    );
    assert_eq!(new_run.committed(), &rebuilt);
}

#[test]
fn a_terminal_receipt_is_visible_and_prevents_further_progress() {
    let id = identity("run");
    let mut run = RunState::from_claim(id.clone(), 1, snapshot());
    let receipt = committed(
        version(4, 10),
        version(5, 11),
        RunDelta {
            step: Some(LogicalStep::Ended { number: 0 }),
            ..RunDelta::default()
        },
    );
    observe(&mut run, &id, receipt).unwrap();
    assert_eq!(run.committed().version, version(5, 11));
    assert_eq!(run.committed().step, LogicalStep::Ended { number: 0 });
    assert!(matches!(run.kernel_input(), Err(RunStateError::RunEnded)));
    let late = committed(version(5, 11), version(6, 12), append("late"));
    assert_eq!(observe(&mut run, &id, late), Err(RunStateError::RunEnded));
    assert_eq!(run.committed().context, [user("initial input")]);
}

// @scenario takeover-resume@3ac75c8e808a12c5
#[tokio::test]
async fn kernel_uses_committed_results_and_keeps_interrupted_output_private() {
    let id = identity("run");
    for interrupted in [false, true] {
        let (mut reply, tool) = reply_with_tool();
        if interrupted {
            reply.tool_calls.push(ToolCall {
                id: "tool-2".into(),
                name: "test".into(),
                ..ToolCall::default()
            });
        }
        let initial = RunSnapshot {
            version: version(6, 13),
            config: Some(config(9, "original-step")),
            context: vec![
                user("initial input"),
                Message::Assistant(reply.clone()),
                Message::Tool(tool.clone()),
            ],
            completed_tools: vec![tool],
            tool_state: Default::default(),
            tool_sources: Default::default(),
            step: LogicalStep::Open {
                number: NonZeroU64::MIN,
                reply: Some(Box::new(reply)),
            },
        };
        let run = RunState::from_claim(id.clone(), 1, initial.clone());
        let (step, mut context) = run.kernel_input().unwrap();
        let result = tokio::spawn(async move {
                let interrupt = async {
                    if !interrupted {
                        pending::<()>().await;
                    }
                };
                run_steps(
                    &mut context,
                    step.entry().unwrap(),
                    &ResumeOnly,
                    &ResumeOnly,
                    &mut ResumeOnly,
                    interrupt,
                )
                .await
        })
        .await
        .unwrap();
        if interrupted {
            assert!(
                matches!(result.outcome, RunOutcome::Interrupted { unfinished } if unfinished == ["tool-2"])
            );
            assert!(
                matches!(&result.context[..], [Message::Tool(tool)] if tool.outcome == ToolStatus::Interrupted)
            );
        } else {
            assert!(
                matches!(result.outcome, RunOutcome::Completed { stop_reason } if stop_reason == "max_steps_reached")
            );
            assert!(result.context.is_empty());
        }
        assert_eq!(run.committed(), &initial);

        // An incomplete cold rebuild could cause the settled tool to run again.
        let mut incomplete = initial;
        incomplete.context.pop();
        let run = RunState::from_claim(id.clone(), 2, incomplete);
        assert!(matches!(
            run.kernel_input(),
            Err(RunStateError::NeedsReload)
        ));
    }
}

struct ResumeOnly;

impl ModelPort for ResumeOnly {
    fn call<'a>(&'a self, _: &'a [Message]) -> PortFuture<'a, Result<AssistantMessage, PortError>> {
        panic!("resuming a committed reply must not call the model")
    }
}

impl ToolPort for ResumeOnly {
    fn execute<'a>(&'a self, _: &'a ToolCall) -> PortFuture<'a, Result<ToolOutcome, PortError>> {
        panic!("resuming must not execute a settled tool")
    }
}

impl Hooks for ResumeOnly {
    fn pre_step<'a>(
        &'a mut self,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<PreStepAction, PortError>> {
        panic!("resume should finish the open step before starting another")
    }

    fn compact<'a>(
        &'a mut self,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        panic!("unexpected compaction")
    }

    fn before_model<'a>(
        &'a mut self,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        panic!("resume should not take a new step boundary")
    }

    fn before_tool_batch<'a>(
        &'a mut self,
        _: &'a [ToolCall],
    ) -> PortFuture<'a, Result<Vec<PreparedTool>, PortError>> {
        panic!("resume should use the committed call identities")
    }

    fn stop_before<'a>(
        &'a mut self,
        _: &'a Stop,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<StopDecision, PortError>> {
        panic!("unexpected vetoable stop")
    }

    fn hard_limit(&mut self) -> PortFuture<'_, Result<Option<HardLimit>, PortError>> {
        Box::pin(async { Ok(Some(HardLimit::MaxStepsReached)) })
    }

    fn record<'a>(
        &'a mut self,
        event: StepEvent,
        _: &'a [Message],
    ) -> PortFuture<'a, Result<ContextUpdate, PortError>> {
        assert_eq!(event, StepEvent::Ended);
        Box::pin(async { Ok(ContextUpdate::Unchanged) })
    }
}
