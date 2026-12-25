use crate::message_bus::{
    MAX_LIVE_SCAN_PAGE,
    live::{LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation},
};
use tokio::sync::oneshot;

use super::*;

mod model;

async fn bind(bus: &dyn MessageBus, target: Target<'_>, owner: &str) -> LiveBinding {
    let challenge = bus.prepare_live(target).await.unwrap();
    bus.activate_live(target, &challenge, owner).await.unwrap()
}

async fn put(
    bus: &dyn MessageBus,
    target: Target<'_>,
    binding: &LiveBinding,
    run: &str,
) -> PublishOutcome {
    let event = ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: run.into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put {
            item: LiveItem {
                key: "shared-key".into(),
                run_id: run.into(),
                step: 1,
                started_at: 1.0,
                details: LiveKind::Compaction { label: "compact".into() },
            },
        }),
    });
    bus.publish_observation(target, event).await.unwrap()
}

async fn retire_writer(bus: &RedisObservation, binding: &LiveBinding) -> Result<PublishOutcome, BusError> {
    bus.publish_observation(TARGET, ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: "ended".into(),
        step: None,
        operation: LiveChange::RetireRun { run_id: "ended".into() },
    })).await
}

// @proves MB-06 MB-08
#[tokio::test]
async fn empty_terminal_writer_retires_in_one_redis_request() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    for watched in [false, true] {
        let binding = bind(&writer, TARGET, "writer").await;
        if watched {
            put(&writer, TARGET, &binding, "ended").await;
            let remove = LiveMutation {
                binding: binding.clone(),
                run_id: "ended".into(),
                step: Some(1),
                operation: LiveChange::Apply(LiveOperation::Remove { keys: vec!["shared-key".into()] }),
            };
            assert_eq!(
                writer.publish_observation(TARGET, ObservationEvent::Live(remove)).await.unwrap(),
                PublishOutcome::Skipped,
            );
        }
        let mut watch = if watched { Some(observer.subscribe(TARGET).await.unwrap()) } else { None };
        let before = writer.observation_snapshot(TARGET).await.unwrap();
        assert_eq!(before.rev, if watched { 2 } else { 0 });
        let scripts = command_calls(&writer, "evalsha").await;
        let xadd = command_calls(&writer, "xadd").await;
        let publish = command_calls(&writer, "publish").await;
        assert_eq!(retire_writer(&writer, &binding).await.unwrap(), PublishOutcome::Skipped);
        let requests = command_calls(&writer, "evalsha").await - scripts;
        let after = writer.observation_snapshot(TARGET).await.unwrap();
        assert!(after.items.is_empty());
        assert_eq!(after.rev, before.rev);
        assert!(writer.live_scan_boundary().await.unwrap().is_none());
        assert!(writer.live_binding(TARGET).await.unwrap().is_none());
        let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
        let mut ttl = redis::cmd("PTTL");
        ttl.arg(&keys.progress);
        let ttl: i64 = inspect(&writer, ttl).await;
        assert!((1..=300_000).contains(&ttl), "unexpected empty progress TTL {ttl}");
        assert!(matches!(retire_writer(&writer, &binding).await, Err(BusError::LiveUnavailable)));
        assert_eq!(command_calls(&writer, "xadd").await, xadd);
        assert_eq!(command_calls(&writer, "publish").await, publish);
        assert_eq!(writer.stats(), PublicationStats::default());
        if let Some(watch) = &mut watch {
            watch.reader.close().await.unwrap();
        }
        assert_eq!(requests, 1, "warm empty writer retirement requests (watched={watched})");
    }
}

#[tokio::test]
async fn populated_terminal_writer_reuses_loaded_snapshot_and_publishes_remove() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let binding = bind(&writer, TARGET, "writer").await;
    assert_eq!(put(&writer, TARGET, &binding, "ended").await, PublishOutcome::Skipped);
    let observer = fixture.bus();
    let mut watch = observer.subscribe(TARGET).await.unwrap();
    assert_eq!(docs(&writer, TARGET, 7).await, PublishOutcome::Published);
    let scripts = command_calls(&writer, "evalsha").await;
    assert_eq!(retire_writer(&writer, &binding).await.unwrap(), PublishOutcome::Published);
    assert_eq!(command_calls(&writer, "evalsha").await - scripts, 2);
    let after = expect_docs(&mut *watch.reader, &watch.start, 7).await;
    expect_remove(&mut *watch.reader, &after).await;
    assert_eq!(writer.stats().live.count, 1);
    let snapshot = observer.observation_snapshot(TARGET).await.unwrap();
    assert!(snapshot.items.is_empty());
    assert_eq!(snapshot.rev, 2);
    assert!(writer.live_scan_boundary().await.unwrap().is_none());
    assert!(writer.live_binding(TARGET).await.unwrap().is_none());
    watch.reader.close().await.unwrap();
}

// @scenario terminal-live-retirement-recovery@76ca872b0be30c57
#[tokio::test]
async fn dropped_terminal_is_rediscovered_and_docs_precedes_remove() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let old_binding = bind(&writer, TARGET, "old-node").await;
    assert_eq!(
        put(&writer, TARGET, &old_binding, "old-run").await,
        PublishOutcome::Skipped
    );
    assert_eq!(writer.stats(), PublicationStats::default());
    let observer = fixture.bus();
    let mut watch = observer.subscribe(TARGET).await.unwrap();

    // The durable stop committed and the original node disappeared before publishing it.
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("durable.sqlite");
    let sql = Sql::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TABLE ended (session TEXT, agent TEXT, run TEXT, revision INTEGER,
                       PRIMARY KEY (session, agent, run));
                       INSERT INTO ended VALUES ('session', 'agent', 'old-run', 7);",
    )
    .unwrap();
    drop(sql);
    drop(writer);
    assert_eq!(len(&observer, TARGET).await, 1);

    let repair = fixture.bus();
    let until = repair.live_scan_boundary().await.unwrap().unwrap();
    let page = repair
        .live_scan_page(None, &until, MAX_LIVE_SCAN_PAGE)
        .await
        .unwrap();
    let [candidate] = page.as_slice() else {
        panic!("expected one retained Run")
    };
    assert_eq!(
        (
            &*candidate.session_id,
            &*candidate.agent_id,
            &*candidate.run_id
        ),
        ("session", "agent", "old-run")
    );
    let fence = repair
        .capture_live_retirement(TARGET, &candidate.run_id)
        .await
        .unwrap()
        .unwrap();
    let sql = Sql::open(&path).unwrap();
    let revision = sql
        .query_row(
            "SELECT revision FROM ended WHERE session = ?1 AND agent = ?2 AND run = ?3",
            params![candidate.session_id, candidate.agent_id, candidate.run_id],
            |row| row.get(0),
        )
        .unwrap();
    let cue = RetirementCue::Committed(revision);
    assert_eq!(
        repair.retire_terminal_live(&fence, cue).await.unwrap(),
        LiveRetirementOutcome::Retired
    );
    assert_eq!(
        repair.retire_terminal_live(&fence, cue).await.unwrap(),
        LiveRetirementOutcome::Stale
    );
    assert!(repair.live_scan_boundary().await.unwrap().is_none());
    assert!(
        observer
            .observation_snapshot(TARGET)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert!(observer.live_binding(TARGET).await.unwrap().is_none());

    let after = expect_docs(&mut *watch.reader, &watch.start, 7).await;
    expect_remove(&mut *watch.reader, &after).await;
    assert_eq!(repair.stats().docs.count, 1);
    assert_eq!(repair.stats().live.count, 1);
}

// @scenario model-live-retirement-recovery@5077a84c7ac64fa5
// @scenario live-stale-producer-after-takeover@abd0200f4528cf04
#[tokio::test]
async fn old_terminal_fence_loses_to_a_new_binding_with_the_same_item_key() {
    let fixture = IsolatedRedis::start().await;
    let old = fixture.bus();
    let replacement = fixture.bus();
    let repair = fixture.bus();
    let old_binding = bind(&old, TARGET, "old-node").await;
    assert_eq!(
        put(&old, TARGET, &old_binding, "old-run").await,
        PublishOutcome::Skipped
    );
    let (captured, fenced) = oneshot::channel();
    let (activated, installed) = oneshot::channel();
    let takeover = async {
        fenced.await.unwrap();
        let new_binding = bind(&replacement, TARGET, "new-node").await;
        assert_eq!(
            put(&replacement, TARGET, &new_binding, "new-run").await,
            PublishOutcome::Skipped
        );
        activated.send(()).unwrap();
        new_binding
    };
    let withdraw = async {
        let fence = repair
            .capture_live_retirement(TARGET, "old-run")
            .await
            .unwrap()
            .unwrap();
        captured.send(()).unwrap();
        installed.await.unwrap();
        for cue in [RetirementCue::Committed(7), RetirementCue::Archived] {
            assert_eq!(
                repair.retire_terminal_live(&fence, cue).await.unwrap(),
                LiveRetirementOutcome::Stale
            );
        }
    };
    let (new_binding, ()) = tokio::join!(takeover, withdraw);
    assert!(
        repair
            .live_binding(TARGET)
            .await
            .unwrap()
            .is_some_and(|binding| binding == new_binding)
    );
    let snapshot = repair.observation_snapshot(TARGET).await.unwrap();
    assert_eq!(snapshot.items["shared-key"].run_id, "new-run");
    let until = repair.live_scan_boundary().await.unwrap().unwrap();
    let page = repair.live_scan_page(None, &until, 2).await.unwrap();
    assert_eq!(
        page.iter()
            .map(|candidate| candidate.run_id.as_str())
            .collect::<Vec<_>>(),
        ["new-run"]
    );
    assert_eq!(len(&repair, TARGET).await, 0);
    assert_eq!(repair.stats(), PublicationStats::default());
}

// @scenario terminal-live-retirement-recovery@76ca872b0be30c57
#[tokio::test]
async fn archived_run_cleanup_emits_live_only_and_closed_watch_suppresses_both() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let repair = fixture.bus();
    for (run, watched) in [("archived", true), ("closed", false)] {
        let binding = bind(&writer, TARGET, "writer").await;
        put(&writer, TARGET, &binding, run).await;
        let mut watch = writer.subscribe(TARGET).await.unwrap();
        let fence = repair
            .capture_live_retirement(TARGET, run)
            .await
            .unwrap()
            .unwrap();
        assert!(repair.has_watch(TARGET).await.unwrap());
        if !watched {
            watch.reader.close().await.unwrap();
            let before = repair.stats();
            // The last reader can close after preflight and before append.
            assert_eq!(
                repair
                    .retire_terminal_live(&fence, RetirementCue::Committed(8))
                    .await
                    .unwrap(),
                LiveRetirementOutcome::Retired
            );
            assert!(!repair.has_watch(TARGET).await.unwrap());
            assert_eq!(len(&repair, TARGET).await, 0);
            assert_eq!(repair.stats(), before);
        } else {
            assert_eq!(
                repair
                    .retire_terminal_live(&fence, RetirementCue::Archived)
                    .await
                    .unwrap(),
                LiveRetirementOutcome::Retired
            );
            expect_remove(&mut *watch.reader, &watch.start).await;
            assert_eq!(repair.stats().docs.count, 0);
            assert_eq!(repair.stats().live.count, 1);
            watch.reader.close().await.unwrap();
        }
        assert!(
            repair
                .observation_snapshot(TARGET)
                .await
                .unwrap()
                .items
                .is_empty()
        );
        assert!(repair.live_scan_boundary().await.unwrap().is_none());
    }
}

// @scenario terminal-live-retirement-recovery@76ca872b0be30c57
#[tokio::test]
async fn nonempty_directory_pages_obey_round_boundary_and_scope() {
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let repair = fixture.bus();
    let outside = fixture.bus_at(0, "outside");
    let outside_binding = bind(&outside, TARGET, "other-node").await;
    put(&outside, TARGET, &outside_binding, "outside-run").await;
    assert!(repair.live_scan_boundary().await.unwrap().is_none());

    let binding = bind(&writer, TARGET, "writer").await;
    put(&writer, TARGET, &binding, "run-a").await;
    let until = repair.live_scan_boundary().await.unwrap().unwrap();
    let before = repair.live_scan_page(None, &until, 1).await.unwrap();
    assert_eq!(before.len(), 1);
    let mut other_item = LiveItem {
        key: "other".into(),
        run_id: "run-z".into(),
        step: 1,
        started_at: 1.0,
        details: LiveKind::Compaction { label: "compact".into() },
    };
    for (key, run) in [("other", "run-z"), ("another", "run-b")] {
        other_item.key = key.into();
        other_item.run_id = run.into();
        let mutation = LiveMutation {
            binding: binding.clone(),
            run_id: run.into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: other_item.clone(),
            }),
        };
        writer
            .publish_observation(TARGET, ObservationEvent::Live(mutation))
            .await
            .unwrap();
    }
    assert!(
        repair
            .live_scan_page(Some(&before[0].scan_key), &until, 1)
            .await
            .unwrap()
            .is_empty()
    );
    let until = repair.live_scan_boundary().await.unwrap().unwrap();
    let first = repair.live_scan_page(None, &until, 1).await.unwrap();
    let second = repair
        .live_scan_page(Some(&first[0].scan_key), &until, 1)
        .await
        .unwrap();
    let third = repair
        .live_scan_page(Some(&second[0].scan_key), &until, 1)
        .await
        .unwrap();
    assert_eq!(
        [&*first[0].run_id, &*second[0].run_id, &*third[0].run_id],
        ["run-a", "run-b", "run-z"]
    );
    assert!(
        repair
            .live_scan_page(Some(&third[0].scan_key), &until, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        repair
            .live_scan_page(None, &until, MAX_LIVE_SCAN_PAGE + 1)
            .await,
        Err(BusError::AtCapacity)
    ));
    let fence = repair
        .capture_live_retirement(TARGET, "run-b")
        .await
        .unwrap()
        .unwrap();
    // Reusing the same key under the same binding changes the captured state.
    other_item.started_at = 2.0;
    let mutation = LiveMutation {
        binding: binding.clone(),
        run_id: "run-b".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: other_item }),
    };
    writer
        .publish_observation(TARGET, ObservationEvent::Live(mutation))
        .await
        .unwrap();
    assert_eq!(
        repair
            .retire_terminal_live(&fence, RetirementCue::Archived)
            .await
            .unwrap(),
        LiveRetirementOutcome::Stale
    );
    let fence = repair
        .capture_live_retirement(TARGET, "run-b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        repair
            .retire_terminal_live(&fence, RetirementCue::Archived)
            .await
            .unwrap(),
        LiveRetirementOutcome::Retired
    );
    let remaining = repair.live_scan_page(None, &until, 100).await.unwrap();
    assert_eq!(
        remaining
            .iter()
            .map(|entry| entry.run_id.as_str())
            .collect::<Vec<_>>(),
        ["run-a", "run-z"]
    );
}

#[tokio::test]
async fn stop_snapshot_reads_exact_binding_and_internal_evidence_together() {
    use crate::message_bus::live::tool_evidence_key;

    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let reader = fixture.bus();
    assert!(reader.stop_snapshot(TARGET).await.unwrap().is_none());
    let old_binding = bind(&writer, TARGET, "first-node").await;
    let key = tool_evidence_key("old-run", 1);
    let mutation = LiveMutation {
        binding: old_binding.clone(),
        run_id: "old-run".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put {
            item: LiveItem {
                key: key.clone(),
                run_id: "old-run".into(),
                step: 1,
                started_at: 1.0,
                details: LiveKind::ModelToolEvidence { attempt: 2 },
            },
        }),
    };
    assert_eq!(
        writer
            .publish_observation(TARGET, ObservationEvent::Live(mutation))
            .await
            .unwrap(),
        PublishOutcome::Skipped
    );
    let (captured, snapshot) = reader.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(captured == old_binding);
    assert!(matches!(
        snapshot.items[&key].details,
        LiveKind::ModelToolEvidence { attempt: 2 }
    ));
    assert!(!snapshot.into_public().items.contains_key(&key));

    let new_binding = bind(&writer, TARGET, "second-node").await;
    put(&writer, TARGET, &new_binding, "new-run").await;
    let (captured, snapshot) = reader.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(captured == new_binding);
    assert!(!snapshot.items.contains_key(&key));
    assert_eq!(snapshot.items["shared-key"].run_id, "new-run");
}

async fn expect_remove(reader: &mut dyn ObservationReader, after: &Cursor) {
    match reader.next(after).await.unwrap() {
        ObservationRead::Event {
            event: ObservationRecord::Live(event),
            ..
        } => {
            assert!(
                matches!(event.operation, LiveOperation::Remove { keys } if keys == ["shared-key"])
            );
        }
        _ => panic!("expected a live remove"),
    }
}
