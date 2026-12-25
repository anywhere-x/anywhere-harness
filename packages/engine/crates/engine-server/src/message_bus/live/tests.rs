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
