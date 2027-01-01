use serde_json::json;

use super::{
    facts::{
        CompactionFact, CompactionInput, StepBoundary, apply_outcome, reactive_checkpoint,
        validate_start,
    },
    projection::{CutEntry, Publication, retained_at},
    *,
};
use crate::store::{RunRowKind, commit::PreparedRow};

#[path = "../providers/sqlite/compaction_sql.rs"]
mod sqlite_projection;

#[path = "compaction_sql_tests.rs"]
mod isolated_sql;

fn coord(seq: u64, idx: u64) -> ContextCoordinate {
    ContextCoordinate { seq, idx }
}

fn entry(seq: u64, idx: u64, message: Value) -> ActiveContextEntry {
    ActiveContextEntry {
        coordinate: coord(seq, idx),
        message,
    }
}

fn user(seq: u64, idx: u64) -> ActiveContextEntry {
    entry(seq, idx, json!({"role":"user","content":"abcdefgh"}))
}

#[test]
fn restored_compaction_must_fit_the_committed_run_boundary() {
    use ReactiveCompaction::{Finished, Pending};
    let version = RunVersion { revision: 2, journal_seq: 8 };
    let state = CompactionState {
        count: 1,
        intent_through: Some(8),
        rewind_seq: Some(1),
        reactive: Pending { step: 3 },
        ..Default::default()
    };
    assert_eq!(state.checked_for_run(version, 3, false).unwrap(), state);
    let done = Finished { step: 2, outcome: CompactionOutcome::Completed };
    let finished = CompactionState { reactive: done, ..state };
    assert_eq!(finished.checked_for_run(version, 3, true).unwrap(), finished);
    for invalid in [
        CompactionState { count: 9, ..state },
        CompactionState { intent_through: Some(0), ..state },
        CompactionState { intent_through: Some(9), ..state },
        CompactionState { rewind_seq: Some(0), ..state },
        CompactionState { rewind_seq: Some(9), ..state },
        CompactionState { reactive: Pending { step: 2 }, ..state },
        CompactionState { reactive: Finished { step: 4, outcome: CompactionOutcome::Failed }, ..state },
        CompactionState { count: 0, ..finished },
    ] {
        assert!(matches!(invalid.checked_for_run(version, 3, false), Err(StoreError::InconsistentState)));
    }
    assert!(matches!(state.checked_for_run(version, 3, true), Err(StoreError::InconsistentState)));
}

#[test]
fn reserve_uses_real_row_indices_and_always_keeps_the_latest_entry() {
    let entries = [user(2, 0), user(2, 1), user(4, 0), user(9, 0)];
    let estimate =
        |entry: &ActiveContextEntry| entry.message["content"].as_str().unwrap().len() as u64 / 4;
    assert_eq!(
        choose_compaction_cut(&entries, 4, estimate).unwrap(),
        Some(coord(4, 0))
    );
    assert_eq!(
        choose_compaction_cut(&entries, 1, estimate).unwrap(),
        Some(coord(9, 0))
    );
    assert_eq!(
        choose_compaction_cut(&entries, 100, estimate).unwrap(),
        Some(coord(2, 1))
    );
    assert_eq!(
        choose_compaction_cut(&entries[..1], 4, estimate).unwrap(),
        None
    );
}

#[test]
fn cut_reunites_all_tool_results_with_their_call_even_across_intervening_entries() {
    let entries = [
        user(1, 0),
        entry(
            4,
            0,
            json!({"role":"assistant","tool_calls":[{"id":"foo"},{"id":"bar"}]}),
        ),
        entry(6, 0, json!({"role":"tool","tool_call_id":"foo"})),
        user(7, 2),
        entry(8, 0, json!({"role":"tool","tool_call_id":"bar"})),
    ];
    assert_eq!(
        choose_compaction_cut(&entries, 0, |_| 5).unwrap(),
        Some(coord(4, 0))
    );
    assert_eq!(
        choose_compaction_cut(&entries[1..], 0, |_| 5).unwrap(),
        None
    );
    let layout = entries
        .iter()
        .map(CutEntry::from_active)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(matches!(
        retained_at(&layout, coord(7, 2)),
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(
        retained_at(&layout, coord(4, 0)).unwrap(),
        [coord(4, 0), coord(6, 0), coord(7, 2), coord(8, 0)]
    );
}

#[test]
fn a_summary_with_a_newer_coordinate_belongs_to_the_folded_prefix() {
    let entries = [
        entry(9, 0, json!({"role":"summary-info","content":"old summary"})),
        user(2, 1),
        user(6, 0),
        entry(
            9,
            1,
            json!({"role":"system-reminder","kind":"context_compacted"}),
        ),
    ];
    assert_eq!(
        choose_compaction_cut(&entries, 99, |_| 5).unwrap(),
        Some(coord(2, 1))
    );
    let mut malformed = entries;
    malformed.swap(0, 1);
    assert!(matches!(
        choose_compaction_cut(&malformed, 99, |_| 5),
        Err(StoreError::InconsistentState)
    ));
}

fn operation(
    trigger: CompactionTrigger,
    intent_through: Option<u64>,
    step: u64,
) -> CompactionOperation {
    CompactionOperation {
        operation_id: format!("run:{step}:1"),
        trigger,
        intent_through,
        hook_notes: vec![CompactionHookNote {
            id: "hook".into(),
            text: "retain audit details".into(),
        }],
        hook_applied: Vec::new(),
    }
}

#[test]
fn manual_intent_recovers_the_declared_request_and_its_exact_instruction() {
    use crate::store::journal::{JOURNAL_FORMAT_VERSION, content_digest};

    fn decode(content: &Value) -> Result<CompactionInput, StoreError> {
        let content = content.to_string();
        CompactionInput::decode(&content, &content_digest(&content), JOURNAL_FORMAT_VERSION)
    }

    let mut fact = json!({
        "request_id": "request-original",
        "received_at": 12.0,
        "input": {"kind": "compact", "instruction": "  keep the exact text\n"},
    });
    assert_eq!(
        decode(&fact).unwrap(),
        CompactionInput::Explicit {
            request_id: "request-original".to_owned(),
            instruction: Some("  keep the exact text\n".to_owned()),
        }
    );
    assert!(matches!(
        CompactionInput::decode(&fact.to_string(), "incorrect", JOURNAL_FORMAT_VERSION),
        Err(StoreError::InconsistentState)
    ));
    fact["input"] = json!({"kind": "compact"});
    assert_eq!(
        decode(&fact).unwrap(),
        CompactionInput::Explicit {
            request_id: "request-original".to_owned(),
            instruction: None,
        }
    );
    fact["input"]["instruction"] = Value::Null;
    assert!(matches!(decode(&fact), Err(StoreError::InconsistentState)));
    fact["input"] = json!({"kind": "message"});
    assert!(matches!(decode(&fact), Err(StoreError::InconsistentState)));
    fact["input"] = json!({"kind": "compact"});
    fact["request_id"] = json!("");
    assert!(matches!(decode(&fact), Err(StoreError::InconsistentState)));
}

#[test]
fn only_a_legal_boundary_and_exact_pending_intent_can_start() {
    let state = CompactionState {
        intent_through: Some(21),
        ..CompactionState::default()
    };
    let manual = operation(CompactionTrigger::Manual, Some(21), 4);
    assert!(validate_start(state, "run", 4, StepBoundary::OpenSettled, &manual).is_ok());
    assert!(validate_start(state, "run", 4, StepBoundary::OpenUnsettled, &manual).is_err());
    assert!(validate_start(state, "run", 3, StepBoundary::Between, &manual).is_err());
    assert!(
        validate_start(
            state,
            "run",
            4,
            StepBoundary::Between,
            &operation(CompactionTrigger::Manual, Some(20), 4)
        )
        .is_err()
    );
    assert!(
        validate_start(
            state,
            "run",
            4,
            StepBoundary::Between,
            &operation(CompactionTrigger::Predictive, None, 4)
        )
        .is_err()
    );
    let unchanged = state;
    let failed = apply_outcome(state, &manual, 4, CompactionOutcome::Failed).unwrap();
    assert_eq!(unchanged.intent_through, Some(21));
    assert_eq!(failed.intent_through, None);
    assert_eq!(failed.operation_id("run", 4).unwrap(), "run:4:2");
}

#[test]
fn stop_fact_keeps_registered_intent_and_notes_without_a_projection() {
    let manual = operation(CompactionTrigger::Manual, Some(8), 4);
    let fact = CompactionFact::prepare(&manual, None).unwrap();
    assert_eq!(fact.content["operation_id"], "run:4:1");
    assert_eq!(fact.content["intent_through"], 8);
    assert_eq!(fact.content["outcome"], "interrupted");
    assert_eq!(
        fact.content["hook_notes"],
        json!([{"id":"hook","text":"retain audit details"}])
    );
    assert!(Publication::from_fact(&fact.content).unwrap().is_none());
    assert!(fact.content.get("cut").is_none());
    assert!(fact.content.get("archive").is_none());
}

#[test]
fn summary_and_notice_receive_new_coordinates_without_rewriting_the_tail() {
    let body = json!({
        "role":"system-reminder", "kind":"context_compacted", "title":"上下文已压缩",
        "content":"Follow the retained context. Device dev: /root/sessions/session/compaction/a.md",
        "timestamp":0.0, "metadata":{},
    });
    let result = CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut: coord(3, 1),
        summary: "the model was A".into(),
        message: body.clone(),
        archive: CompactionArchive {
            device_id: "dev".into(),
            path: "/root/sessions/session/compaction/a.md".into(),
        },
        model: Some("summarizer".into()),
        usage: Some(json!({"prompt_tokens":null})),
    };
    let predictive = operation(CompactionTrigger::Predictive, None, 0);
    let fact = CompactionFact::prepare(&predictive, Some(&result)).unwrap();
    let projection = Publication::from_fact(&fact.content)
        .unwrap()
        .unwrap()
        .project(7, 12.5, vec![coord(3, 1), coord(4, 0)])
        .unwrap();
    assert_eq!(projection.summary.coordinate, coord(7, 0));
    assert_eq!(projection.summary.message["covered_until"], 3);
    assert_eq!(projection.summary.message["timestamp"], 12.5);
    assert_eq!(projection.retained, [coord(3, 1), coord(4, 0)]);
    assert_eq!(projection.reminder.coordinate, coord(7, 1));
    assert_eq!(projection.reminder.message["content"], body["content"]);
    assert_eq!(fact.content["message"], body);
    assert_eq!(fact.content["usage"], json!({"prompt_tokens":null}));
}

#[test]
fn only_first_explicit_overflow_sets_a_nonterminal_recovery_checkpoint() {
    fn row(kind: RunRowKind, content: Value) -> PreparedRow {
        PreparedRow {
            kind,
            source_key: format!("fixture:{kind:?}"),
            serialized: content.to_string(),
            content,
            digest: String::new(),
            interrupted_context: None,
        }
    }
    let mut rows = vec![
        row(RunRowKind::StepStarted, json!({})),
        row(
            RunRowKind::ModelCall,
            json!({"outcome":"failed","failure_kind":"context_overflow"}),
        ),
        row(RunRowKind::StepEnded, json!({"outcome":"failed"})),
    ];
    assert!(reactive_checkpoint(&rows, ReactiveCompaction::None).unwrap());
    let state = CompactionState {
        reactive: ReactiveCompaction::Pending { step: 1 },
        ..CompactionState::default()
    };
    let reactive = operation(CompactionTrigger::Reactive, None, 1);
    assert!(validate_start(state, "run", 1, StepBoundary::Between, &reactive).is_ok());
    let failed = apply_outcome(state, &reactive, 1, CompactionOutcome::Failed).unwrap();
    assert_eq!(
        failed.reactive,
        ReactiveCompaction::Finished {
            step: 1,
            outcome: CompactionOutcome::Failed
        }
    );
    assert!(reactive_checkpoint(&rows, failed.reactive).is_err());
    rows.push(row(RunRowKind::RunEnded, json!({"outcome":"failed"})));
    assert!(!reactive_checkpoint(&rows, failed.reactive).unwrap());
}

#[test]
fn complete_model_usage_and_committed_entry_estimates_preserve_unknown_and_zero() {
    let complete =
        json!({"outcome":"completed","usage":{"prompt_tokens":16,"completion_tokens":5}});
    assert_eq!(usage::model_usage(&complete), Some(21));
    assert_eq!(
        usage::model_usage(
            &json!({"outcome":"completed","usage":{"prompt_tokens":0,"completion_tokens":0}})
        ),
        Some(0)
    );
    for usage in [
        json!({"prompt_tokens":5}),
        json!({"prompt_tokens":-1,"completion_tokens":0}),
        json!({"prompt_tokens":0.0,"completion_tokens":0}),
    ] {
        assert_eq!(
            usage::model_usage(&json!({"outcome":"completed","usage":usage})),
            None
        );
    }
    assert_eq!(
        usage::model_usage(&json!({"outcome":"failed","usage":complete["usage"]})),
        None
    );
    let config = json!({"model":{"provider":"openai-chat","id":"ui-1","name":"deployed","input_types":["image/*"]}});
    let model = &config["model"];
    let added = json!({"role":"user","content":"界界界界","attachments":[]});
    assert_eq!(usage::append_usage(None, model, &added), None);
    assert_eq!(usage::append_usage(Some(21), model, &added), Some(24));
    assert_eq!(
        usage::append_usage(
            Some(21),
            model,
            &json!({"role":"user","content":"abcdefgh","attachments":[
                {"mime_type":"image/png","tokens_estimated":9,"path":"/a"}
            ]})
        ),
        Some(33)
    );
    let previous = config.as_object().unwrap();
    let mut configured = config.clone();
    configured["model"]["id"] = json!("ui-2");
    assert_eq!(
        usage::intake_usage(
            Some(21),
            Some(previous),
            configured.as_object().unwrap(),
            None
        ),
        Some(21)
    );
    configured["context"] = json!({"compaction_archive_limit": 5});
    assert_eq!(
        usage::intake_usage(
            Some(21),
            Some(previous),
            configured.as_object().unwrap(),
            None
        ),
        None
    );
    configured["context"] = json!({"compaction_archive_limit": 50});
    configured["model"]["name"] = json!("another-model");
    assert_eq!(
        usage::intake_usage(
            Some(21),
            Some(previous),
            configured.as_object().unwrap(),
            Some(&added)
        ),
        None
    );
}

#[test]
fn only_successful_compaction_clears_the_calibrated_meter() {
    let state = CompactionState {
        context_used: Some(321),
        ..CompactionState::default()
    };
    let predictive = operation(CompactionTrigger::Predictive, None, 0);
    assert_eq!(
        apply_outcome(state, &predictive, 0, CompactionOutcome::Failed)
            .unwrap()
            .context_used,
        Some(321)
    );
    assert_eq!(
        apply_outcome(state, &predictive, 0, CompactionOutcome::Interrupted)
            .unwrap()
            .context_used,
        Some(321)
    );
    assert_eq!(
        apply_outcome(state, &predictive, 0, CompactionOutcome::Completed)
            .unwrap()
            .context_used,
        None
    );
}

// @scenario compaction-archive-directory@6f498b67eb099e9d
// @proves CP-20
#[test]
fn stored_archive_projection_matches_replay_at_every_limit() {
    for count in [0, 1, 4, 50, 255, 256, 257, 280, 600] {
        let mut stored = CompactionArchiveDirectory::default();
        let entry = |seq: u64| CompactionArchiveEntry {
            archive_name: format!("Topic {seq}"),
            archive_uri: format!("file://d{}/compaction/{seq}.md", (seq / 3) % 19),
            occurred_at: seq as f64,
        };
        for seq in 1..=count {
            stored.record(seq, entry(seq)).unwrap();
        }
        let raw = stored.encode().unwrap();
        assert_eq!(raw.is_none(), count == 0);
        for limit in 1..=MAX_ARCHIVE_LIMIT {
            let mut expected = CompactionArchiveDirectory::default();
            for seq in 1..=count {
                expected.append(seq, entry(seq), limit);
            }
            let actual = CompactionArchiveDirectory::read(raw.as_deref(), 0, limit).unwrap();
            assert_eq!(actual, expected, "count={count}, limit={limit}");
        }
    }
}
