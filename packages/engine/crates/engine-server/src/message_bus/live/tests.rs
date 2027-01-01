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

// @proves SV-13
// @scenario live-tool-output-not-trimmed@3dae546b0ba03467
#[test]
fn keeps_tool_output_whole_and_counts_the_offset_in_code_points() {
    // Past the former 65536-code-point tail trim: nothing is dropped from the head.
    let kept = MAX_TOOL_OUTPUT_CHARS * 2 + 3;
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    let event = apply(
        &mut snapshot,
        &binding,
        mutation(&binding, output("字".repeat(kept))),
    )
    .unwrap()
    .unwrap();
    assert_eq!(event.rev, 1);
    {
        let item = &snapshot.items["live:tool_output:fixture"];
        let LiveKind::ToolOutput { text, dropped, .. } = &item.details else {
            panic!("fixture output")
        };
        assert_eq!(*dropped, 0, "no head is trimmed");
        assert_eq!(text.chars().count(), kept);
    }
    // The same entry put again with the same text changes nothing: no rev, no event.
    assert!(
        apply(
            &mut snapshot,
            &binding,
            mutation(&binding, output("字".repeat(kept)))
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
            append(kept as u64 - 1)
        ),
        Err(LiveError::Invalid)
    ));
    let event = apply(
        &mut snapshot,
        &binding,
        append(kept as u64),
    )
    .unwrap()
    .unwrap();
    assert_eq!(event.rev, 2);
    let item = &snapshot.items["live:tool_output:fixture"];
    let LiveKind::ToolOutput { text, dropped, .. } = &item.details else {
        panic!("fixture output")
    };
    assert_eq!(*dropped, 0);
    assert_eq!(text.chars().count(), kept + 1);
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

// @scenario tool-progress-retires@785a2b5369ee3f55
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

// @scenario tool-progress-retires@785a2b5369ee3f55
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
    // A progress entry that is not there is not a failure: see
    // `a_patch_to_a_missing_tool_progress_entry_is_no_change` below.
    assert!(apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_progress:missing", LivePatch { percent: Some(50), ..Default::default() }))).unwrap().is_none());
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

// @scenario tool-progress-retires@785a2b5369ee3f55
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

// @scenario tool-progress-retires@785a2b5369ee3f55
// A tool that has already moved into `Progress` reports every later share as a
// patch. If the first `put` never reached the document (retired with its step,
// closed with its call), that patch finds nothing to change. It MUST be a
// no-change rather than an invalid publication: an invalid publication makes
// the Run's live writer stop for the rest of the run (SV-13).
#[test]
fn a_patch_to_a_missing_tool_progress_entry_is_no_change_and_never_a_failed_publication() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    let rev = snapshot.rev;

    // Nothing was ever put for this call.
    let missing = patch("live:tool_progress:never-started", LivePatch { percent: Some(40), ..Default::default() });
    assert!(apply(&mut snapshot, &binding, mutation(&binding, missing)).unwrap().is_none());
    assert!(!snapshot.items.contains_key("live:tool_progress:never-started"), "a patch never creates its entry");
    assert_eq!(snapshot.rev, rev, "a patch to a missing progress entry raises no revision");

    // The same after the entry was put and then retired.
    apply(&mut snapshot, &binding, mutation(&binding, progress("retired", 20))).unwrap().unwrap();
    let identity = LiveIdentity::from(&snapshot.items["live:tool_progress:retired"]);
    apply(&mut snapshot, &binding, LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: None,
        operation: LiveChange::RetireItems { identities: vec![identity] },
    }).unwrap().unwrap();
    let retired_rev = snapshot.rev;
    let late = patch("live:tool_progress:retired", LivePatch { percent: Some(60), label: Some("late".into()), ..Default::default() });
    assert!(apply(&mut snapshot, &binding, mutation(&binding, late)).unwrap().is_none());
    assert!(!snapshot.items.contains_key("live:tool_progress:retired"));
    assert_eq!(snapshot.rev, retired_rev);
}

// @scenario tool-progress-retires@785a2b5369ee3f55
// The relaxation above is bounded, and this test is the fence around it.
//
// A missing entry has no `kind` to read: the document transition routes a
// patch by its field set alone and never parses the key. So "only the progress
// entry is forgiven" cannot be spelled by kind here. What the fence guards:
//   - a patch carrying a field another kind owns (`ended_at`, `remaining_s`)
//     to a missing key stays Invalid — those producers own their entries;
//   - a patch to an entry that EXISTS but carries the wrong field stays
//     Invalid — the relaxation is about absence only and never hides a
//     present-but-misaddressed write.
// The accepted cost is spelled out at the end: a missing key patched with
// `{label}` alone is a no-change too, because `label` is in the forgiven set.
// That only ever swallows a write that was already invalid (no `label` reaches
// any other kind: it is consumed by the progress branch alone).
#[test]
fn the_missing_progress_relaxation_is_fenced_to_its_own_fields_and_never_hides_a_present_entry() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    let item = |key: &str, details: LiveKind| LiveOperation::Put {
        item: LiveItem { key: key.into(), run_id: "run".into(), step: 4, started_at: 1.0, details },
    };
    let thinking = item("live:run:4:thinking", LiveKind::Thinking {
        attempt: 1, text: String::new(), ended_at: None,
        stats: LiveStats { first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: true },
    });
    let retry = item("live:run:4:retry", LiveKind::ModelRetryWait { attempt: 1, remaining_s: 3 });
    let tool_output = item("live:tool_output:fixture", LiveKind::ToolOutput {
        call_id: "fixture".into(), text: String::new(), dropped: 0,
    });

    // Each of these keys is absent from the document, and the patch carries a
    // field another kind owns: refused, not swallowed as "no change".
    for (key, set) in [
        ("live:run:4:thinking", LivePatch { ended_at: Some(2.0), ..Default::default() }),
        ("live:run:4:retry", LivePatch { remaining_s: Some(5), ..Default::default() }),
    ] {
        assert!(
            matches!(apply(&mut snapshot, &binding, mutation(&binding, patch(key, set.clone()))), Err(LiveError::Invalid)),
            "a patch to the absent entry {key} carrying another kind's field must still be Invalid"
        );
    }
    assert_eq!(snapshot.rev, 0);
    assert!(snapshot.items.is_empty());

    // Once the entries exist, a patch carrying a field the kind does not own
    // is still refused: the relaxation is only about absence.
    apply(&mut snapshot, &binding, mutation(&binding, thinking)).unwrap().unwrap();
    apply(&mut snapshot, &binding, mutation(&binding, retry)).unwrap().unwrap();
    apply(&mut snapshot, &binding, mutation(&binding, tool_output)).unwrap().unwrap();
    let rev = snapshot.rev;
    assert!(matches!(
        apply(&mut snapshot, &binding, mutation(&binding, patch("live:run:4:thinking", LivePatch { percent: Some(50), ..Default::default() }))),
        Err(LiveError::Invalid)
    ));
    assert!(matches!(
        apply(&mut snapshot, &binding, mutation(&binding, patch("live:run:4:retry", LivePatch { ended_at: Some(2.0), ..Default::default() }))),
        Err(LiveError::Invalid)
    ));
    // In particular a PRESENT `tool_output` patched with `label` is refused:
    // the same patch to a MISSING key is the no-change spelled out below.
    assert!(matches!(
        apply(&mut snapshot, &binding, mutation(&binding, patch("live:tool_output:fixture", LivePatch { label: Some("x".into()), ..Default::default() }))),
        Err(LiveError::Invalid)
    ));
    assert!(matches!(
        apply(&mut snapshot, &binding, mutation(&binding, patch("live:run:4:retry", LivePatch { label: Some("x".into()), ..Default::default() }))),
        Err(LiveError::Invalid)
    ));
    assert_eq!(snapshot.rev, rev);

    // The accepted cost, pinned so a change here is a deliberate one: a patch
    // of the forgiven field set to a MISSING key is a no-change whichever kind
    // the key's name suggests. Nothing present is ever hidden by it.
    let mut absent = LiveSnapshot::default();
    for key in ["live:tool_output:fixture", "live:tool_call:fixture", "live:run:4:mcp:source"] {
        let labelled = mutation(&binding, patch(key, LivePatch { label: Some("x".into()), ..Default::default() }));
        assert!(apply(&mut absent, &binding, labelled).unwrap().is_none(), "{key}");
    }
    assert_eq!(absent.rev, 0);
    assert!(absent.items.is_empty());
}

// @scenario tool-progress-retires@785a2b5369ee3f55
// Regression fence for the missing-entry relaxation (SV-13). The original code
// found the entry with `items.get_mut(&key).filter(|item| scope(item))`, which
// folds two different situations into one `Invalid`: the entry is absent, and
// the entry exists but belongs to another step. A naive relaxation written as
// `let Some(item) = ... .filter(scope) else { return Ok(None) }` would quietly
// turn the second case — a cross-step write — into "no change". That must not
// happen: an entry outside this mutation's step is not this producer's to
// change, and the patch is refused exactly as before, never read as "nothing
// to change". The two cases are tested separately, with a step-less (cleanup)
// mutation as a third.
#[test]
fn a_progress_patch_bound_to_another_step_stays_invalid_instead_of_becoming_no_change() {
    let binding = binding("current");
    let mut snapshot = LiveSnapshot::default();
    // Put the entry under step 4 (what the `mutation` helper binds to) ...
    apply(&mut snapshot, &binding, mutation(&binding, progress("call", 10))).unwrap().unwrap();
    // ... and patch it from a mutation bound to step 5.
    let foreign = LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: Some(5),
        operation: LiveChange::Apply(patch("live:tool_progress:call", LivePatch { percent: Some(50), ..Default::default() })),
    };
    assert!(matches!(apply(&mut snapshot, &binding, foreign), Err(LiveError::Invalid)));
    assert_eq!(percent_of(&snapshot, "live:tool_progress:call"), Some(10), "an out-of-step patch changes nothing");

    // The same patch from a mutation bound to no step at all (a cleanup scope)
    // is refused for an existing entry too: cleanup never patches.
    let unbound = LiveMutation {
        binding: binding.clone(),
        run_id: "run".into(),
        step: None,
        operation: LiveChange::Apply(patch("live:tool_progress:call", LivePatch { percent: Some(50), ..Default::default() })),
    };
    assert!(matches!(apply(&mut snapshot, &binding, unbound), Err(LiveError::Invalid)),
        "a step-less mutation carries no progress publication");

    // And a missing entry stays a no-change only while the patch is a progress
    // patch: a `remaining_s` patch to a missing key is still a fault.
    let mut empty = LiveSnapshot::default();
    let wrong_field = mutation(&binding, patch("live:tool_progress:missing", LivePatch { remaining_s: Some(3), ..Default::default() }));
    assert!(matches!(apply(&mut empty, &binding, wrong_field), Err(LiveError::Invalid)));
    let wrong_field = mutation(&binding, patch("live:tool_progress:missing", LivePatch { ended_at: Some(2.0), ..Default::default() }));
    assert!(matches!(apply(&mut empty, &binding, wrong_field), Err(LiveError::Invalid)));
    assert_eq!(empty.rev, 0);
}
