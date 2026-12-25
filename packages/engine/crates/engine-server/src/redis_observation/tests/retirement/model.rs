use super::*;

const RUN: &str = "active-run";
const COMMITTED_REVISION: i64 = 17;
const COMMITTED_STEP: u64 = 2;

async fn retire_model(bus: &dyn MessageBus, fence: &LiveRetirementFence) -> LiveRetirementOutcome {
    bus.retire_terminal_live(
        fence,
        RetirementCue::ModelCommitted {
            revision: COMMITTED_REVISION,
            through_step: COMMITTED_STEP,
        },
    )
    .await
    .unwrap()
}

async fn put_item(
    bus: &dyn MessageBus,
    binding: &LiveBinding,
    run_id: &str,
    step: u64,
    key: &str,
    details: LiveKind,
) -> PublishOutcome {
    let item = LiveItem {
        key: key.into(),
        run_id: run_id.into(),
        step,
        started_at: 1.0,
        details,
    };
    bus.publish_observation(
        TARGET,
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: run_id.into(),
            step: Some(step),
            operation: LiveChange::Apply(LiveOperation::Put { item }),
        }),
    )
    .await
    .unwrap()
}

// @proves MB-06 MB-08 SV-13
#[tokio::test]
async fn step_capture_detects_late_watch_and_writer_replacement_without_deleting_progress() {
    use crate::message_bus::StepRemoval;

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let peer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    let attempt = LiveKind::ModelAttempt { attempt: 1 };
    put_item(&writer, &binding, RUN, 1, "step", attempt.clone()).await;
    put_item(&writer, &binding, RUN, 2, "next", attempt.clone()).await;
    put(&writer, TARGET, &binding, RUN).await;
    let pending = writer.try_capture_step(TARGET, &binding, RUN, 1, None).await.unwrap().unwrap();
    assert!(!pending.watched);
    assert_eq!(pending.identities.len(), 1);
    let mut watch = peer.subscribe(TARGET).await.unwrap();
    let opening = peer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(opening.items.len(), 3);
    assert!(matches!(pending.remove.unwrap().await.unwrap(), StepRemoval::Conflict));
    assert_eq!(peer.observation_snapshot(TARGET).await.unwrap().rev, opening.rev);
    assert_eq!(len(&peer, TARGET).await, 1, "no removal before docs");

    let abandoned = writer.try_capture_step(TARGET, &binding, RUN, 1, None).await.unwrap().unwrap();
    assert!(abandoned.watched);
    drop(abandoned);
    assert_eq!(peer.observation_snapshot(TARGET).await.unwrap().items.len(), 3);
    let fresh = writer.try_capture_step(TARGET, &binding, RUN, 1, None).await.unwrap().unwrap();
    assert_eq!(docs(&writer, TARGET, 17).await, PublishOutcome::Published);
    assert!(matches!(fresh.remove.unwrap().await.unwrap(), StepRemoval::Applied));
    let after = expect_docs(&mut *watch.reader, &watch.start, 17).await;
    let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
        watch.reader.next(&after).await.unwrap() else { panic!("expected a live remove") };
    assert!(matches!(event.operation, LiveOperation::Remove { keys } if keys == ["step"]));
    let after = peer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(after.rev, opening.rev + 1);
    assert!(after.items.contains_key("next") && after.items.contains_key("shared-key"));
    assert!(!after.items.contains_key("step"));

    let stale = writer.try_capture_step(TARGET, &binding, RUN, 2, None).await.unwrap().unwrap();
    let successor = bind(&peer, TARGET, "successor").await;
    put_item(&peer, &successor, RUN, 2, "next", attempt).await;
    assert!(matches!(stale.remove.unwrap().await.unwrap(), StepRemoval::Conflict));
    assert!(peer.observation_snapshot(TARGET).await.unwrap().items.contains_key("next"));
    assert!(writer.try_capture_step(TARGET, &binding, RUN, 2, None).await.unwrap().unwrap().remove.is_none());
    watch.reader.close().await.unwrap();
}

// @scenario model-live-retirement-recovery@5077a84c7ac64fa5
#[tokio::test]
async fn dropped_model_cleanup_preserves_running_tools_and_later_steps() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let repair = fixture.bus();
    let binding = bind(&writer, TARGET, "active-writer").await;
    let attempt = LiveKind::ModelAttempt { attempt: 1 };
    for (run, step, key, details) in [
        (RUN, 1, "model-first", attempt.clone()),
        (RUN, 2, "model-second", attempt.clone()),
        (
            RUN,
            2,
            "model-tool-call",
            LiveKind::ToolCall {
                call_id: "call".into(),
                name: "tool".into(),
                index: 0,
                arguments: "{}".into(),
                title: None,
            },
        ),
        (
            RUN,
            2,
            "running-tool",
            LiveKind::ToolOutput {
                call_id: "call".into(),
                text: "still running".into(),
                dropped: 0,
            },
        ),
        ("different-run", 1, "other-run-model", attempt.clone()),
    ] {
        assert_eq!(
            put_item(&writer, &binding, run, step, key, details).await,
            PublishOutcome::Skipped
        );
    }
    let mut subscription = repair.subscribe(TARGET).await.unwrap();
    let until = repair.live_scan_boundary().await.unwrap().unwrap();
    let candidates = repair.live_scan_page(None, &until, 2).await.unwrap();
    let candidate = candidates
        .iter()
        .find(|candidate| candidate.run_id == RUN)
        .unwrap();
    let stale = repair
        .capture_live_retirement(TARGET, &candidate.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        put_item(&writer, &binding, RUN, 3, "next-step", attempt).await,
        PublishOutcome::Published
    );

    // The normal RetireItems notification was lost. A concurrent step invalidated the
    // first captured fence, so a later scan has to capture the live state again.
    assert_eq!(
        retire_model(&repair, &stale).await,
        LiveRetirementOutcome::Stale
    );
    assert_eq!(len(&repair, TARGET).await, 2);
    assert_eq!(repair.stats(), PublicationStats::default());
    let after_put = match subscription.reader.next(&subscription.start).await.unwrap() {
        ObservationRead::Event {
            cursor,
            event: ObservationRecord::Live(event),
        } => {
            assert!(
                matches!(event.operation, LiveOperation::Put { item } if item.key == "next-step")
            );
            cursor
        }
        _ => panic!("expected the newer model step"),
    };
    let fresh = repair
        .capture_live_retirement(TARGET, RUN)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retire_model(&repair, &fresh).await,
        LiveRetirementOutcome::Retired
    );
    let after_docs = expect_docs(&mut *subscription.reader, &after_put, COMMITTED_REVISION).await;
    match subscription.reader.next(&after_docs).await.unwrap() {
        ObservationRead::Event {
            event: ObservationRecord::Live(event),
            ..
        } => {
            assert!(matches!(event.operation, LiveOperation::Remove { keys }
                if keys == ["model-first", "model-second", "model-tool-call"]));
        }
        _ => panic!("expected the committed model entries to be removed after docs"),
    }
    let (active_binding, state) = repair.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(active_binding == binding);
    assert_eq!(
        state.items.keys().map(String::as_str).collect::<Vec<_>>(),
        ["next-step", "other-run-model", "running-tool"]
    );
    let candidates = repair.live_scan_page(None, &until, 2).await.unwrap();
    assert!(candidates.iter().any(|candidate| candidate.run_id == RUN));
    assert_eq!(repair.stats().docs.count, 1);
    assert_eq!(repair.stats().live.count, 1);
}

#[tokio::test]
async fn clearing_the_last_model_item_keeps_the_unwatched_writer_active() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let repair = fixture.bus();
    let binding = bind(&writer, TARGET, "active-writer").await;
    let attempt = LiveKind::ModelAttempt { attempt: 1 };
    assert_eq!(
        put_item(&writer, &binding, RUN, 2, "finished-step", attempt.clone()).await,
        PublishOutcome::Skipped
    );
    let fence = repair
        .capture_live_retirement(TARGET, RUN)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retire_model(&repair, &fence).await,
        LiveRetirementOutcome::Retired
    );
    assert!(repair.live_scan_boundary().await.unwrap().is_none());
    let (active_binding, state) = repair.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(active_binding == binding);
    assert!(state.items.is_empty());
    assert_eq!(
        put_item(&writer, &binding, RUN, 3, "next-step", attempt).await,
        PublishOutcome::Skipped
    );
    assert!(
        repair
            .capture_live_retirement(TARGET, RUN)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(len(&repair, TARGET).await, 0);
    assert_eq!(repair.stats(), PublicationStats::default());
}

// @scenario model-live-retirement-recovery@5077a84c7ac64fa5
#[tokio::test]
async fn model_retirement_drains_large_backlogs_without_removing_uncommitted_steps() {
    let fixture = IsolatedRedis::start().await;
    let bus = fixture.bus();
    let binding = bind(&bus, TARGET, "active-writer").await;
    let attempt = LiveKind::ModelAttempt { attempt: 1 };
    for step in 1..=102 {
        let key = format!("model-{step:03}");
        assert_eq!(
            put_item(&bus, &binding, RUN, step, &key, attempt.clone()).await,
            PublishOutcome::Skipped
        );
    }

    let cue = RetirementCue::ModelCommitted { revision: COMMITTED_REVISION, through_step: 101 };
    for remaining in [vec!["model-101", "model-102"], vec!["model-102"]] {
        let fence = bus.capture_live_retirement(TARGET, RUN).await.unwrap().unwrap();
        assert_eq!(
            bus.retire_terminal_live(&fence, cue).await.unwrap(),
            LiveRetirementOutcome::Retired
        );
        let snapshot = bus.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(snapshot.items.keys().map(String::as_str).collect::<Vec<_>>(), remaining);
    }
    assert_eq!(bus.stats(), PublicationStats::default());
}

#[tokio::test]
async fn unwatched_insert_and_removal_read_each_hash_once_and_send_no_stream_keys() {
    use crate::message_bus::StepRemoval;
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    let reads = || async {
        command_calls(&writer, "hmget").await + command_calls(&writer, "hget").await
            + command_calls(&writer, "hexists").await
    };
    let initial = reads().await;
    assert_eq!(put_item(&writer, &binding, RUN, 1, "one", LiveKind::ModelAttempt { attempt: 1 }).await,
        PublishOutcome::Skipped);
    let inserted = reads().await;
    let pending = writer.try_capture_step(TARGET, &binding, RUN, 1, None).await.unwrap().unwrap();
    assert!(!pending.watched);
    let captured = reads().await;
    let before = redis_input_bytes(&writer).await;
    assert!(matches!(pending.remove.unwrap().await.unwrap(), StepRemoval::Applied));
    let transferred = redis_input_bytes(&writer).await - before;
    let removed = reads().await;
    assert!(writer.observation_snapshot(TARGET).await.unwrap().items.is_empty());
    assert_eq!((inserted - initial, removed - captured), (1, 1));
    assert!(transferred < 950, "unwatched removal sent {transferred} bytes");
    assert_eq!(command_calls(&writer, "xadd").await, 0);
    assert_eq!(command_calls(&writer, "publish").await, 0);
}

// @proves SV-13 MB-06 MB-08
#[tokio::test]
async fn private_tool_evidence_and_visible_attempt_removal_need_one_stream_record() {
    use crate::message_bus::live::tool_evidence_key;
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    let marker = "attempt";
    put_item(&writer, &binding, RUN, 1, marker, LiveKind::ModelAttempt { attempt: 1 }).await;
    let mut reader = observer.subscribe(TARGET).await.unwrap();
    let key = tool_evidence_key(RUN, 1);
    let evidence = LiveItem {
        key: key.clone(), run_id: RUN.into(), step: 1, started_at: 1.0,
        details: LiveKind::ModelToolEvidence { attempt: 1 },
    };
    let before = command_calls(&writer, "xadd").await;
    assert_eq!(writer.try_model_transition(TARGET, &binding, &[marker.into()], &evidence, false, &mut None)
        .await.unwrap(), Some(PublishOutcome::Published));
    let (_, stop) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert_eq!(stop.rev, 3);
    assert!(stop.items.get(&key) == Some(&evidence));
    assert!(stop.into_public().items.is_empty());
    assert_eq!(command_calls(&writer, "xadd").await - before, 1);
    let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
        reader.reader.next(&reader.start).await.unwrap() else { panic!("missing removal") };
    assert_eq!(event.rev, 3);
    assert!(matches!(event.operation, LiveOperation::Remove { keys } if keys == [marker]));
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut read = redis::cmd("HGET");
    read.arg(keys.versions).arg("live");
    assert_eq!(inspect::<u64>(&writer, read).await, 3);
    assert_eq!(writer.stats().live.count, 1);
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn model_transition_sends_each_escaped_key_once_and_keeps_event_order() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    let keys: Vec<_> = (0..12).map(|n| format!("{n}:雪\"\\/\n{}", "x".repeat(450))).collect();
    for key in &keys {
        put_item(&writer, &binding, RUN, 1, key, LiveKind::ModelAttempt { attempt: 1 }).await;
    }
    let observer = fixture.bus();
    let mut reader = observer.subscribe(TARGET).await.unwrap();
    let item = LiveItem {
        key: "next".into(), run_id: RUN.into(), step: 1, started_at: 2.0,
        details: LiveKind::ModelAttempt { attempt: 2 },
    };
    let probes = command_calls(&writer, "hmget").await + command_calls(&writer, "hexists").await;
    let commands = ["xlen", "hget", "hset", "pexpireat", "xadd", "publish"];
    let mut before_calls = Vec::new();
    for command in commands {
        before_calls.push(command_calls(&writer, command).await);
    }
    let before = redis_input_bytes(&writer).await;
    let outcome = writer.try_model_transition(TARGET, &binding, &keys, &item, true, &mut None).await.unwrap();
    let transferred = redis_input_bytes(&writer).await - before;
    assert_eq!(outcome, Some(PublishOutcome::Published));
    let mut calls = Vec::new();
    for (command, before) in commands.into_iter().zip(before_calls) {
        calls.push((command, command_calls(&writer, command).await - before));
    }
    assert_eq!(calls, [
        ("xlen", 1), ("hget", 1), ("hset", 2), ("pexpireat", 1), ("xadd", 2), ("publish", 1),
    ]);
    assert_eq!(command_calls(&writer, "hmget").await + command_calls(&writer, "hexists").await - probes, 1);
    let ObservationRead::Event { cursor, event: ObservationRecord::Live(remove) } =
        reader.reader.next(&reader.start).await.unwrap() else { panic!("expected removal") };
    assert!(matches!(remove.operation, LiveOperation::Remove { keys: removed } if removed == keys));
    let ObservationRead::Event { event: ObservationRecord::Live(put), .. } =
        reader.reader.next(&cursor).await.unwrap() else { panic!("expected new attempt") };
    assert_eq!(put.rev, remove.rev + 1);
    assert!(matches!(put.operation, LiveOperation::Put { item: added } if added == item));
    let after = writer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(after.items.len(), 1);
    assert!(after.items.get("next") == Some(&item));
    let redis_keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut command = redis::cmd("XRANGE");
    command.arg(&redis_keys.stream).arg("-").arg("+");
    let rows: Vec<(String, Vec<String>)> = inspect(&writer, command).await;
    let retained_bytes: usize = rows.iter().filter(|(_, fields)| fields.len() > 2)
        .flat_map(|(_, fields)| fields).map(String::len).sum();
    let mut command = redis::cmd("HMGET");
    command.arg(&redis_keys.versions).arg("live").arg("stream_bytes");
    let metadata: (u64, usize) = inspect(&writer, command).await;
    assert_eq!(metadata, (put.rev, retained_bytes));
    let budget = serde_json::to_vec(&keys).unwrap().len() as u64 + 2500;
    assert!(transferred <= budget, "transition sent {transferred} bytes; budget {budget}");
    reader.reader.close().await.unwrap();
}

// @proves S-05 MB-06 SV-13
#[tokio::test]
async fn failed_tool_preview_append_preserves_the_visible_removal_and_stop_evidence() {
    use crate::message_bus::live::tool_evidence_key;
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    put_item(&writer, &binding, RUN, 1, "marker", LiveKind::ModelAttempt { attempt: 1 }).await;
    let mut reader = observer.subscribe(TARGET).await.unwrap();
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let evidence = LiveItem {
        key: tool_evidence_key(RUN, 1), run_id: RUN.into(), step: 1, started_at: 1.0,
        details: LiveKind::ModelToolEvidence { attempt: 1 },
    };
    let tool = LiveItem {
        key: "live:tool_call:first".into(),
        details: LiveKind::ToolCall {
            call_id: "first".into(), name: "Read".into(), index: 0, arguments: "{}".into(), title: None,
        },
        ..evidence.clone()
    };
    // Fill the stream. A failed second append may already have evicted
    // a real record; count what actually remains, not the first estimate.
    for version in 1..RETAINED_OBSERVATIONS {
        assert_eq!(writer.publish_docs(TARGET, version as i64).await.unwrap(), PublishOutcome::Published);
    }
    let mut tail = observer.subscribe(TARGET).await.unwrap();
    // Exactly one visible event fits: the removal succeeds and the tool put fails.
    let mut fail = redis::cmd("XSETID");
    fail.arg(&keys.stream).arg("18446744073709551615-18446744073709551614");
    assert_eq!(inspect::<String>(&writer, fail).await, "OK");
    let mut preview = None;
    assert_eq!(writer.try_model_transition_with_tool(
        TARGET, &binding, &["marker".into()], &evidence, false, Some(&tool), &mut preview,
    ).await, Err(BusError::LiveUnavailable));
    assert!(preview.is_none());
    let ObservationRead::Event { event: ObservationRecord::Live(remove), .. } =
        tail.reader.next(&tail.start).await.unwrap() else { panic!("expected marker removal") };
    assert!(matches!(remove.operation, LiveOperation::Remove { keys } if keys == ["marker"]));
    assert_eq!(remove.rev, 3);
    let mut bytes = redis::cmd("HGET");
    bytes.arg(&keys.versions).arg("stream_bytes");
    let retained = expected_stream_bytes(&writer, TARGET, "live").await
        + expected_stream_bytes(&writer, TARGET, "docs").await;
    assert_eq!(inspect::<u64>(&writer, bytes).await, retained);
    let (_, stop) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert_eq!(stop.rev, remove.rev);
    assert_eq!(stop.items.len(), 1);
    assert!(stop.items.get(&evidence.key) == Some(&evidence));
    assert!(stop.into_public().items.is_empty());
    let partial = crate::stop_observation::capture(&observer, TARGET).await.unwrap();
    assert!(partial.has_tool_delta);
    assert_eq!((partial.step, partial.attempt), (1, 1));
    let mut read = redis::cmd("HGET");
    read.arg(keys.versions).arg("live");
    assert_eq!(inspect::<u64>(&writer, read).await, remove.rev);
    tail.reader.close().await.unwrap();
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn model_transition_second_append_failure_keeps_first_watermark_and_original_progress() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    assert_eq!(put_item(&writer, &binding, RUN, 1, "old", LiveKind::ModelAttempt { attempt: 1 }).await,
        PublishOutcome::Skipped);
    let snapshot = writer.observation_snapshot(TARGET).await.unwrap();
    let observer = fixture.bus();
    let mut reader = observer.subscribe(TARGET).await.unwrap();
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    // Leave exactly one auto-generated stream ID available.
    let mut command = redis::cmd("XSETID");
    command.arg(&keys.stream).arg("18446744073709551615-18446744073709551614");
    assert_eq!(inspect::<String>(&writer, command).await, "OK");
    let item = LiveItem {
        key: "next".into(), run_id: RUN.into(), step: 1, started_at: 2.0,
        details: LiveKind::ModelAttempt { attempt: 2 },
    };
    let removed = vec!["old".into()];
    let publications = command_calls(&writer, "publish").await;
    assert_eq!(
        writer.try_model_transition(TARGET, &binding, &removed, &item, true, &mut None).await,
        Err(BusError::LiveUnavailable)
    );
    assert_eq!(command_calls(&writer, "publish").await, publications);

    let ObservationRead::Event { event: ObservationRecord::Live(remove), .. } =
        reader.reader.next(&reader.start).await.unwrap() else { panic!("expected first append") };
    assert!(matches!(remove.operation, LiveOperation::Remove { keys } if keys == removed));
    assert_eq!(remove.rev, snapshot.rev + 1);
    let mut command = redis::cmd("HGET");
    command.arg(&keys.versions).arg("live");
    assert_eq!(inspect::<u64>(&writer, command).await, remove.rev);
    let mut command = redis::cmd("PEXPIRETIME");
    command.arg(&keys.versions);
    let expires = inspect::<i64>(&writer, command).await;
    let mut command = redis::cmd("PEXPIRETIME");
    command.arg(&keys.stream);
    assert_eq!(expires, inspect::<i64>(&writer, command).await);
    assert!(expires > 0);
    let after = writer.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(after.rev, snapshot.rev);
    assert!(after.items == snapshot.items, "failed append changed progress items");
    reader.reader.close().await.unwrap();
}
