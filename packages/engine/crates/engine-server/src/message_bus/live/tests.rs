// @proves SV-13 MB-06 MB-08
use super::*;

fn binding(version: &str) -> LiveBinding {
    LiveBinding {
        incarnation: "fixture".into(),
        version: version.into(),
        owner: "fixture-owner".into(),
    }
}

fn mutation(binding: &LiveBinding, operation: LiveOperation) -> LiveMutation {
    LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: Some(4),
        operation: LiveChange::Apply(operation),
    }
}

fn output(text: String) -> LiveOperation {
    LiveOperation::Put {
        item: LiveItem {
            key: "live:tool_output:fixture".into(),
            run_id: "run".into(),
            step: 4,
            started_at: 1.0,
            details: LiveKind::ToolOutput {
                call_id: "fixture".into(),
                text,
                dropped: 0,
            },
        },
    }
}

#[test]
fn bounds_tool_output_by_unicode_and_keeps_the_absolute_offset() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    let event = apply(
        &mut snapshot,
        &binding,
        mutation(&binding, output("字".repeat(MAX_TOOL_OUTPUT_CHARS + 1))),
    )
    .unwrap()
    .unwrap();
    assert_eq!(event.rev, 1);
    assert!(
        apply(
            &mut snapshot,
            &binding,
            mutation(&binding, output("字".repeat(MAX_TOOL_OUTPUT_CHARS + 1)))
        )
        .unwrap()
        .is_none()
    );
    let append = |offset| {
        mutation(
            &binding,
            LiveOperation::Append {
                key: "live:tool_output:fixture".into(),
                field: AppendField::Text,
                offset,
                text: "文".into(),
                stats: None,
            },
        )
    };
    assert!(matches!(
        apply(
            &mut snapshot,
            &binding,
            append(MAX_TOOL_OUTPUT_CHARS as u64)
        ),
        Err(LiveError::Invalid)
    ));
    let event = apply(
        &mut snapshot,
        &binding,
        append(MAX_TOOL_OUTPUT_CHARS as u64 + 1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(event.rev, 2);
    let item = &snapshot.items["live:tool_output:fixture"];
    let LiveKind::ToolOutput { text, dropped, .. } = &item.details else {
        panic!("fixture output")
    };
    assert_eq!(*dropped, 2);
    assert_eq!(text.chars().count(), MAX_TOOL_OUTPUT_CHARS);
    assert!(text.ends_with('文'));
    let roundtrip = serde_json::to_vec(&snapshot).unwrap();
    assert_eq!(
        serde_json::from_slice::<LiveSnapshot>(&roundtrip)
            .unwrap()
            .rev,
        2
    );
    let record = crate::message_bus::ObservationRecord::Live(event);
    let bytes = serde_json::to_vec(&record).unwrap();
    assert!(matches!(
        serde_json::from_slice::<crate::message_bus::ObservationRecord>(&bytes).unwrap(),
        crate::message_bus::ObservationRecord::Live(LiveEvent { rev: 2, .. })
    ));
}

#[test]
// @scenario live-execution-lifecycle@e6df67d2d4bf7d71
fn cleanup_cannot_remove_a_reused_key_or_replay_a_superseded_binding() {
    let old = binding("old");
    let current = binding("current");
    let mut snapshot = LiveSnapshot::default();
    assert!(matches!(
        apply(
            &mut snapshot,
            &current,
            mutation(&old, output("fixture".into()))
        ),
        Err(LiveError::StaleBinding)
    ));
    apply(
        &mut snapshot,
        &current,
        mutation(&current, output("fixture".into())),
    )
    .unwrap();
    let identity = LiveIdentity::from(snapshot.items.values().next().unwrap());
    let LiveOperation::Put { mut item } = output("replacement".into()) else {
        unreachable!()
    };
    item.started_at = 2.0;
    apply(
        &mut snapshot,
        &current,
        mutation(&current, LiveOperation::Put { item }),
    )
    .unwrap();
    let event = apply(
        &mut snapshot,
        &current,
        LiveMutation {
            binding: current.clone(),
            run_id: "run".into(),
            step: None,
            operation: LiveChange::RetireItems {
                identities: vec![identity],
            },
        },
    )
    .unwrap();
    assert!(event.is_none());
    assert_eq!(snapshot.rev, 2);
    let removal = reset(&mut snapshot).unwrap().unwrap();
    assert_eq!(removal.rev, 3);
    assert!(snapshot.items.is_empty());
}

// --- tool_progress (SV-13) -----------------------------------------------------

fn progress(call_id: &str, percent: u8) -> LiveOperation {
    LiveOperation::Put {
        item: LiveItem {
            key: format!("live:tool_progress:{call_id}"),
            run_id: "run".into(),
            step: 4,
            started_at: 1.0,
            details: LiveKind::ToolProgress {
                call_id: call_id.into(),
                percent,
                label: None,
            },
        },
    }
}

fn patch(key: &str, set: LivePatch) -> LiveOperation {
    LiveOperation::Patch { key: key.into(), set }
}

fn percent_of(snapshot: &LiveSnapshot, key: &str) -> Option<u8> {
    match &snapshot.items.get(key)?.details {
        LiveKind::ToolProgress { percent, .. } => Some(*percent),
        _ => None,
    }
}

// @scenario tool-progress-retires@5d2e3a1184673c98
#[test]
fn a_tool_progress_entry_is_put_once_and_its_percent_only_moves_forwards() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    let key = "live:tool_progress:call";
    assert_eq!(apply(&mut snapshot, &binding, mutation(&binding, progress("call", 0))).unwrap().unwrap().rev, 1);
    assert_eq!(percent_of(&snapshot, key), Some(0));

    // A forward move is one revision and one event.
    assert_eq!(apply(&mut snapshot, &binding, mutation(&binding, patch(key, LivePatch { percent: Some(37), ..Default::default() }))).unwrap().unwrap().rev, 2);
    assert_eq!(percent_of(&snapshot, key), Some(37));

    // The same value again, or a lower one, changes nothing: no revision, no event (SV-13).
    for stale in [37, 36, 0] {
        assert!(
            apply(&mut snapshot, &binding, mutation(&binding, patch(key, LivePatch { percent: Some(stale), ..Default::default() }))).unwrap().is_none(),
            "percent {stale} must not move the entry backwards or re-emit it"
        );
    }
    assert_eq!(snapshot.rev, 2);
    assert_eq!(percent_of(&snapshot, key), Some(37));

    // Jumping straight to done is allowed, and so is the last step to 100.
    assert!(apply(&mut snapshot, &binding, mutation(&binding, patch(key, LivePatch { percent: Some(100), ..Default::default() }))).unwrap().is_some());
    assert_eq!(percent_of(&snapshot, key), Some(100));
    // 100 is final: another 100 is not a change.
    assert!(apply(&mut snapshot, &binding, mutation(&binding, patch(key, LivePatch { percent: Some(100), ..Default::default() }))).unwrap().is_none());
}

// @scenario tool-progress-retires@5d2e3a1184673c98
#[test]
fn a_tool_progress_patch_reaches_only_a_tool_progress_entry_and_only_its_own_fields() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    apply(&mut snapshot, &binding, mutation(&binding, progress("call", 10))).unwrap().unwrap();
    apply(&mut snapshot, &binding, mutation(&binding, output("text".into()))).unwrap().unwrap();

    // The fields of other kinds do not belong to a progress entry.
    assert!(matches!(apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_progress:call", LivePatch { remaining_s: Some(3), ..Default::default() }))), Err(LiveError::Invalid)));
    assert!(matches!(apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_progress:call", LivePatch { ended_at: Some(2.0), ..Default::default() }))), Err(LiveError::Invalid)));
    // And `percent` does not belong to another kind of entry.
    assert!(matches!(apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_output:fixture", LivePatch { percent: Some(50), ..Default::default() }))), Err(LiveError::Invalid)));
    // Nor to an entry that is not there.
    assert!(matches!(apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_progress:missing", LivePatch { percent: Some(50), ..Default::default() }))), Err(LiveError::Invalid)));
    assert_eq!(percent_of(&snapshot, "live:tool_progress:call"), Some(10));
    assert_eq!(snapshot.rev, 2, "a refused patch changes neither the document nor its revision");

    // A label is a scalar of the same entry and is replaced whole.
    let labelled = apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_progress:call", LivePatch { label: Some("copying".into()), ..Default::default() }))).unwrap().unwrap();
    assert_eq!(labelled.rev, 3);
    assert!(match &snapshot.items["live:tool_progress:call"].details {
        LiveKind::ToolProgress { label, .. } => label.as_deref() == Some("copying"),
        _ => false,
    }, "the label is replaced whole");
}

// @scenario tool-progress-retires@5d2e3a1184673c98
#[test]
fn a_tool_progress_entry_is_identified_by_its_call_and_retired_whole() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    apply(&mut snapshot, &binding, mutation(&binding, progress("first", 10))).unwrap().unwrap();
    apply(&mut snapshot, &binding, mutation(&binding, progress("second", 90))).unwrap().unwrap();
    let identity = LiveIdentity::from(&snapshot.items["live:tool_progress:second"]);
    assert_eq!(identity.kind, "tool_progress");
    assert_eq!(identity.call_id.as_deref(), Some("second"));
    assert!(!identity.attempt.is_some(), "a progress entry has no model attempt");

    // Retiring one call removes exactly its own entry.
    let retired = LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: None,
        operation: LiveChange::RetireItems { identities: vec![identity] },
    };
    let event = apply(&mut snapshot, &binding, retired).unwrap().unwrap();
    assert!(matches!(event.operation, LiveOperation::Remove { ref keys } if keys.as_slice() == ["live:tool_progress:second"]));
    assert!(snapshot.items.contains_key("live:tool_progress:first"));
    assert!(!snapshot.items.contains_key("live:tool_progress:second"));

    // A progress entry is the tool's, not the model attempt's: a new model
    // attempt does not sweep it away.
    let swept = snapshot.model_identities("run", 4);
    assert!(swept.iter().all(|identity| identity.kind != "tool_progress"));
}
