use anywhere_engine_store::store::observe::docs::{DocsBatch, DocsCoverage};
use serde_json::json;

use super::*;

fn batch(target: Target<'_>, from_rev: i64, to_rev: i64) -> Arc<DocsBatch> {
    let payload = json!({
        "scope": {
            "session_id": target.session_id,
            "agent_id": target.agent_id,
            "product_id": target.product_id,
        },
        "from_rev": from_rev,
        "to_rev": to_rev,
        "docs": {"inbox": {"rev": to_rev, "items": []}},
    });
    Arc::new(DocsBatch::decode(&serde_json::to_vec(&payload).unwrap()).unwrap())
}

// @proves MB-06 MB-08 SV-13
#[tokio::test]
async fn ready_step_conflict_neither_publishes_docs_nor_retires_a_newer_writer() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveOperation};
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let successor = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "original").await.unwrap();
    let mut watch = successor.subscribe(TARGET).await.unwrap();
    let put = |binding: &LiveBinding, args: &str| LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: "preview".into(), run_id: "run".into(), step: 1, started_at: 1.25,
            details: LiveKind::ToolCall {
                call_id: "call".into(), name: "Read".into(), arguments: args.into(), index: 0, title: None,
            },
        }}),
    };
    let mut preview = None;
    writer.publish_progress(TARGET, put(&binding, "a"), &mut preview).await.unwrap();
    let packet = batch(TARGET, 1, 2);
    let original = preview.take().unwrap();
    assert!(original.published);
    writer.publish_progress(TARGET, put(&binding, "b"), &mut preview).await.unwrap();
    let check = async |base: &crate::message_bus::ConfirmedPreview| {
        let before = writer.stats();
        let adds = command_calls(&writer, "xadd").await;
        assert!(!writer.try_publish_step(TARGET, &binding, "run", 1, base, &packet).await.unwrap());
        assert_eq!(writer.stats(), before);
        assert_eq!(command_calls(&writer, "xadd").await, adds);
    };
    check(&original).await;
    let latest = preview.take().unwrap();
    assert!(latest.published);
    let challenge = successor.prepare_live(TARGET).await.unwrap();
    let other = successor.activate_live(TARGET, &challenge, "successor").await.unwrap();
    successor.publish_progress(TARGET, put(&other, "c"), &mut None).await.unwrap();
    check(&latest).await;
    let (holder, state) = successor.stop_snapshot(TARGET).await.unwrap().unwrap();
    assert!(holder == other);
    assert!(matches!(&state.items["preview"].details, LiveKind::ToolCall { arguments, .. } if arguments == "c"));
    watch.reader.close().await.unwrap();
}

// @proves MB-06 MB-08 SV-03 SV-13
#[tokio::test]
async fn terminal_preview_rotates_the_binding_in_the_same_write_as_retirement() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveOperation};
    for watched in [false, true] {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let observer = fixture.bus();
        let challenge = writer.prepare_live(TARGET).await.unwrap();
        let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
        let mut preview = None;
        let put = |args: &str| LiveMutation {
            binding: binding.clone(), run_id: "run".into(), step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
                key: "preview".into(), run_id: "run".into(), step: 1, started_at: 1.25,
                details: LiveKind::ToolCall {
                    call_id: "call".into(), name: "Read".into(), arguments: args.into(), index: 0, title: None,
                },
            }}),
        };
        writer.publish_progress(TARGET, put("{"), &mut preview).await.unwrap();
        let old = preview.take().unwrap();
        assert!(!old.published);
        let mut opening = if watched {
            let sub = observer.subscribe(TARGET).await.unwrap();
            // The first subscription raced the unwatched acknowledgement.
            assert!(!writer.try_finish_preview(TARGET, &binding, "run", &old, None).await.unwrap());
            assert_eq!(writer.stop_snapshot(TARGET).await.unwrap().unwrap().1.items.len(), 1);
            Some(sub)
        } else { None };
        writer.publish_progress(TARGET, put("{}"), &mut preview).await.unwrap();
        let latest = preview.unwrap();
        assert_eq!(latest.published, watched);
        let packet = batch(TARGET, 1, 2);
        assert!(!writer.try_finish_preview(TARGET, &binding, "run", &old, None).await.unwrap());
        assert!(!writer.try_finish_preview(TARGET, &binding, "other", &latest, None).await.unwrap());
        let mut tail = if watched { Some(observer.subscribe(TARGET).await.unwrap()) } else { None };
        let before = command_calls(&writer, "evalsha").await;
        assert!(writer.try_finish_preview(TARGET, &binding, "run", &latest,
            watched.then_some(packet.as_ref())).await.unwrap());
        assert_eq!(command_calls(&writer, "evalsha").await - before, 1);
        assert!(writer.stop_snapshot(TARGET).await.unwrap().is_none());
        assert!(writer.observation_snapshot(TARGET).await.unwrap().items.is_empty());
        assert!(writer.publish_progress(TARGET, put("late"), &mut None).await.is_err());
        let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
        let mut ttl = redis::cmd("PTTL");
        ttl.arg(keys.progress);
        assert!(inspect::<i64>(&writer, ttl).await > 0);
        if let Some(tail) = tail.as_mut() {
            let ObservationRead::Event { cursor, event: ObservationRecord::DocsBatch(docs) } =
                tail.reader.next(&tail.start).await.unwrap() else { panic!("terminal docs first") };
            assert_eq!(docs.encode().unwrap(), packet.encode().unwrap());
            let ObservationRead::Event { event: ObservationRecord::Live(removal), .. } =
                tail.reader.next(&cursor).await.unwrap() else { panic!("terminal removal") };
            assert!(matches!(removal.operation, LiveOperation::Remove { keys } if keys == ["preview"]));
            tail.reader.close().await.unwrap();
        }
        if let Some(opening) = opening.as_mut() { opening.reader.close().await.unwrap(); }
    }
}

// @proves MB-06 MB-08 SV-03 SV-13
#[tokio::test]
async fn ready_step_accounts_for_both_records_once_and_delivers_docs_before_removal() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveOperation};
    let fixture = IsolatedRedis::start().await;
    let writer = fixture.bus();
    let observer = fixture.bus();
    let challenge = writer.prepare_live(TARGET).await.unwrap();
    let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let mut opening = observer.subscribe(TARGET).await.unwrap();
    let mut preview = None;
    let mutation = LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: "preview".into(), run_id: "run".into(), step: 1, started_at: 1.25,
            details: LiveKind::ToolCall {
                call_id: "call".into(), name: "Read".into(), arguments: "{}".into(), index: 0, title: None,
            },
        }}),
    };
    writer.publish_progress(TARGET, mutation, &mut preview).await.unwrap();
    let mut tail = observer.subscribe(TARGET).await.unwrap();
    let packet = batch(TARGET, 1, 2);
    let commands = ["xlen", "hget", "hset", "pexpireat", "xadd", "publish"];
    let mut before = Vec::new();
    for name in commands {
        before.push(command_calls(&writer, name).await);
    }
    assert!(writer.try_publish_step(TARGET, &binding, "run", 1, &preview.unwrap(), &packet).await.unwrap());
    let mut deltas = Vec::new();
    for (name, value) in commands.into_iter().zip(before) {
        deltas.push(command_calls(&writer, name).await - value);
    }
    assert_eq!(deltas, [1, 1, 2, 1, 2, 1]);
    let ObservationRead::Event { cursor, event: ObservationRecord::DocsBatch(docs) } =
        tail.reader.next(&tail.start).await.unwrap() else { panic!("committed projection first") };
    assert_eq!(docs.encode().unwrap(), packet.encode().unwrap());
    let ObservationRead::Event { event: ObservationRecord::Live(removal), .. } =
        tail.reader.next(&cursor).await.unwrap() else { panic!("missing removal") };
    assert!(matches!(removal.operation, LiveOperation::Remove { keys } if keys == ["preview"]));
    let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
    let mut size = redis::cmd("HGET");
    size.arg(keys.versions).arg("stream_bytes");
    assert_eq!(inspect::<u64>(&writer, size).await,
        expected_stream_bytes(&writer, TARGET, "docs_batch").await + expected_stream_bytes(&writer, TARGET, "live").await);
    opening.reader.close().await.unwrap();
    tail.reader.close().await.unwrap();
}

// @proves MB-06 MB-08 SV-03 SV-13
#[tokio::test]
async fn ready_step_preserves_stop_snapshot_and_exact_stream_bytes_on_either_append_failure() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveOperation};
    for (last, published) in [
        ("18446744073709551615-18446744073709551615", false),
        ("18446744073709551615-18446744073709551614", true),
    ] {
        let fixture = IsolatedRedis::start().await;
        let writer = fixture.bus();
        let observer = fixture.bus();
        let challenge = writer.prepare_live(TARGET).await.unwrap();
        let binding = writer.activate_live(TARGET, &challenge, "writer").await.unwrap();
        let mut watch = observer.subscribe(TARGET).await.unwrap();
        let mut preview = None;
        let mutation = LiveMutation {
            binding: binding.clone(), run_id: "run".into(), step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
                key: "preview".into(), run_id: "run".into(), step: 1, started_at: 1.25,
                details: LiveKind::ToolCall {
                    call_id: "call".into(), name: "Read".into(), arguments: "{}".into(), index: 0, title: None,
                },
            }}),
        };
        assert_eq!(writer.publish_progress(TARGET, mutation, &mut preview).await.unwrap(), PublishOutcome::Published);
        let base = preview.as_ref().unwrap();
        let (held, original) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(held == binding && original.items.contains_key("preview"));
        let packet = batch(TARGET, 1, 2);
        assert!(!writer.try_publish_step(TARGET, &binding, "other", 1, base, &packet).await.unwrap());
        assert!(!writer.try_publish_step(TARGET, &binding, "run", 2, base, &packet).await.unwrap());
        assert!(!writer.try_publish_step(TARGET, &binding, "run", 1, base, &batch(OTHER, 1, 2)).await.unwrap());
        for revision in 1..=RETAINED_OBSERVATIONS {
            assert_eq!(writer.publish_docs(TARGET, revision as i64).await.unwrap(), PublishOutcome::Published);
        }
        let mut tail = observer.subscribe(TARGET).await.unwrap();
        let keys = Keys::new(&writer.0.scope, TARGET).unwrap();
        let mut fail = redis::cmd("XSETID");
        fail.arg(&keys.stream).arg(last);
        assert_eq!(inspect::<String>(&writer, fail).await, "OK");
        let before = writer.stats();
        let calls = command_calls(&writer, "evalsha").await;
        assert!(matches!(
            writer.try_publish_step(TARGET, &binding, "run", 1, base, &packet).await,
            Err(BusError::LiveUnavailable)
        ));
        assert_eq!(command_calls(&writer, "evalsha").await - calls, 1);
        let after = writer.stats();
        assert_eq!(after.live.count, before.live.count);
        assert_eq!(after.live.unconfirmed, before.live.unconfirmed + 1);
        assert_eq!(after.docs.count, before.docs.count + u64::from(published));
        assert_eq!(after.docs.unconfirmed, before.docs.unconfirmed + u64::from(!published));
        let (current, snapshot) = observer.stop_snapshot(TARGET).await.unwrap().unwrap();
        assert!(current == held && snapshot.items == original.items && snapshot.rev == original.rev);
        let mut size = redis::cmd("HGET");
        size.arg(&keys.versions).arg("stream_bytes");
        assert_eq!(inspect::<u64>(&writer, size).await,
            expected_stream_bytes(&writer, TARGET, "docs_batch").await
                + expected_stream_bytes(&writer, TARGET, "docs").await);
        if published {
            let ObservationRead::Event { event: ObservationRecord::DocsBatch(visible), .. } =
                tail.reader.next(&tail.start).await.unwrap() else { panic!("expected the committed prefix") };
            assert!(visible.encode().unwrap() == packet.encode().unwrap());
        }
        tail.reader.close().await.unwrap();
        watch.reader.close().await.unwrap();
    }
}

#[tokio::test]
async fn docs_batches_retain_arrival_order_and_exact_coverage() {
    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let mut subscription = observer.subscribe(TARGET).await.unwrap();
    assert!(publisher.has_watch(TARGET).await.unwrap());
    assert!(!publisher.has_watch(OTHER).await.unwrap());

    let mut cursor = subscription.start.clone();
    let ranges = [(7, 8), (3, 7), (3, 8), (8, 9)];
    for (from, to) in ranges {
        assert_eq!(
            publisher
                .publish_observation(TARGET, ObservationEvent::DocsBatch(batch(TARGET, from, to)))
                .await
                .unwrap(),
            PublishOutcome::Published
        );
    }
    let reads = command_calls(&publisher, "xrange").await;
    for (from_rev, to_rev) in ranges {
        match subscription.reader.next(&cursor).await.unwrap() {
            ObservationRead::Event {
                cursor: after,
                event: ObservationRecord::DocsBatch(batch),
            } => {
                assert_eq!(batch.coverage(), DocsCoverage { from_rev, to_rev });
                assert_eq!(batch.scope().product_id, TARGET.product_id);
                cursor = after;
            }
            _ => panic!("expected each complete batch in Redis append order"),
        }
    }
    assert_eq!(command_calls(&publisher, "xrange").await - reads, 1,
        "four small committed batches must share one stream read");
    assert_eq!(publisher.stats().docs.count, ranges.len() as u64);
    assert_eq!(
        publisher.stats().docs.bytes,
        expected_stream_bytes(&publisher, TARGET, "docs_batch").await
    );
    assert_eq!(publisher.stats().live.count, 0);
}

#[tokio::test]
async fn docs_batch_gate_rechecks_after_the_last_reader_closes() {
    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let mut subscription = observer.subscribe(TARGET).await.unwrap();
    assert!(publisher.has_watch(TARGET).await.unwrap());
    assert_eq!(
        publisher
            .publish_observation(TARGET, ObservationEvent::DocsBatch(batch(OTHER, 1, 2)))
            .await
            .unwrap(),
        PublishOutcome::Dropped
    );
    assert_eq!(len(&publisher, TARGET).await, 1);
    let after_preflight = batch(TARGET, 1, 2);
    subscription.reader.close().await.unwrap();
    assert_eq!(
        publisher
            .publish_observation(TARGET, ObservationEvent::DocsBatch(after_preflight))
            .await
            .unwrap(),
        PublishOutcome::Skipped
    );
    assert!(publisher.stats().docs.count == 0);
    assert!(!publisher.has_watch(TARGET).await.unwrap());
    assert_eq!(len(&publisher, TARGET).await, 0);
}

#[tokio::test]
async fn process_directory_batch_is_retained_only_for_its_subscribers() {
    use anywhere_engine_store::store::process_reads::ProcessDirectoryBatch;

    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let target = crate::session_processes::directory_target(TARGET.product_id, TARGET.session_id);
    let batch: ProcessDirectoryBatch = serde_json::from_value(json!({
        "generation": 0, "revision": 1, "entries": [{
            "agent_id": "child", "process_id": "process", "device": "device", "note": "fixture",
            "registered_at": 1.25, "call_id": "launch", "registered": true, "state": "unknown",
            "active": false, "started_at": null, "finished_at": null, "duration_ms": null, "revision": 1
        }]
    })).unwrap();
    let batch = Arc::new(batch);
    let send = || publisher.publish_observation(target, ObservationEvent::ProcessDirectory(batch.clone()));

    let mut agent = observer.subscribe(TARGET).await.unwrap();
    assert_eq!(send().await.unwrap(), PublishOutcome::Skipped);
    let mut first = observer.subscribe(target).await.unwrap();
    let mut second = observer.subscribe(target).await.unwrap();
    assert_eq!(send().await.unwrap(), PublishOutcome::Published);
    for subscription in [&mut first, &mut second] {
        let delivered = timeout(DEADLINE, subscription.reader.next(&subscription.start))
            .await.unwrap().unwrap();
        let ObservationRead::Event { event: ObservationRecord::ProcessDirectory(delivered), .. } = delivered
        else { panic!("expected the committed process change"); };
        assert_eq!(delivered.revision, 1);
        assert_eq!(delivered.entries.len(), 1);
        assert_eq!(delivered.entries[0].record.call_id, "launch");
        assert_eq!(delivered.entries[0].record.entry.registered_at, 1.25);
        subscription.reader.close().await.unwrap();
    }
    assert_eq!(send().await.unwrap(), PublishOutcome::Skipped);
    assert_eq!(publisher.stats().docs.count, 1);
    assert_eq!(len(&publisher, target).await, 0);
    agent.reader.close().await.unwrap();
}

// `visit_buffered_live` consumes the next live record of an already fetched
// page without I/O. It must refuse while renewal is due, so the record is not
// taken ahead of the acknowledgement that renews the lease; and it must leave
// everything but a live record alone. Each refusal leaves the page intact and
// the ordinary read still returns that record afterwards.
// @proves SV-03 MB-08
#[tokio::test]
async fn buffered_live_visits_refuse_at_a_due_renewal_and_keep_the_page_intact() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation};
    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    let challenge = publisher.prepare_live(TARGET).await.unwrap();
    let binding = publisher.activate_live(TARGET, &challenge, "writer").await.unwrap();
    let put = |key: &str, attempt: u64| LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
            details: LiveKind::ModelAttempt { attempt },
        } }),
    };
    for (key, attempt) in [("first", 1), ("second", 2), ("third", 3)] {
        assert_eq!(publisher.publish_observation(TARGET, ObservationEvent::Live(put(key, attempt))).await.unwrap(), PublishOutcome::Published);
    }
    // One page carries all three records; the first `next` returns record one
    // and keeps the other two.
    let ObservationRead::Event { cursor, .. } = timeout(DEADLINE, reader.next(&start)).await.unwrap().unwrap() else {
        panic!("the first live record")
    };
    let visits = |reader: &mut RedisReader, after: &Cursor| {
        let mut taken = Vec::new();
        reader.visit_buffered_live(after, &mut |cursor, event| {
            taken.push((cursor.clone(), event.rev));
            true
        });
        taken
    };

    // A renewal that is due refuses the visit and consumes nothing.
    reader.due_for_renewal();
    assert!(visits(&mut reader, &cursor).is_empty(), "a due renewal refuses the buffered record");

    // The refusal left the page intact: the ordinary read folds the renewal
    // into its command and returns record two at the cursor the visit reported
    // for it, so nothing was skipped or reordered.
    let ObservationRead::Event { cursor: second, event: ObservationRecord::Live(event) } =
        timeout(DEADLINE, reader.next(&cursor)).await.unwrap().unwrap() else { panic!("record two follows") };
    assert_eq!(event.rev, 2);
    assert!(matches!(event.operation, LiveOperation::Put { item } if item.key == "second"));

    // Renewal is no longer due: a visit now consumes record three, and reports
    // the cursor the ordinary read would have returned for it.
    assert!(Instant::now() < reader.renew_at, "the folded renewal re-armed the lease");
    let taken = visits(&mut reader, &second);
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].1, 3);
    // A visit for a cursor the page no longer starts at consumes nothing.
    assert!(visits(&mut reader, &start).is_empty(), "only the exact page cursor is visited");
    assert!(visits(&mut reader, &second).is_empty(), "the page is empty after its last record");
    reader.close().await.unwrap();
}

// A page whose head is not a live record, or whose head is a live record the
// caller does not accept, is left untouched for the ordinary read.
// @proves SV-03 MB-08
#[tokio::test]
async fn buffered_live_visits_do_not_consume_a_document_or_a_refused_record() {
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation};
    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    let challenge = publisher.prepare_live(TARGET).await.unwrap();
    let binding = publisher.activate_live(TARGET, &challenge, "writer").await.unwrap();
    // LiveMutation is not Clone: build each publication from its own closure.
    // Two distinct live keys around one document: the second Put is a real
    // record, not a no-op replay of the first.
    let live = |key: &str| LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
            details: LiveKind::ModelAttempt { attempt: 1 },
        } }),
    };
    let document = ObservationEvent::DocsBatch(batch(TARGET, 0, 1));
    for (index, event) in [ObservationEvent::Live(live("before")), document, ObservationEvent::Live(live("after"))].into_iter().enumerate() {
        let outcome = publisher.publish_observation(TARGET, event).await.unwrap();
        assert_eq!(outcome, PublishOutcome::Published, "publication {index}");
    }
    let ObservationRead::Event { cursor, .. } = timeout(DEADLINE, reader.next(&start)).await.unwrap().unwrap() else {
        panic!("the first live record")
    };
    // The page head is the document, so `accept` is never even consulted.
    let mut consulted = 0;
    reader.visit_buffered_live(&cursor, &mut |_, _| {
        consulted += 1;
        true
    });
    assert_eq!(consulted, 0, "a document is never offered as a live record");

    let ObservationRead::Event { cursor, event } = timeout(DEADLINE, reader.next(&cursor)).await.unwrap().unwrap() else {
        panic!("the document follows")
    };
    assert!(matches!(event, ObservationRecord::DocsBatch(_)));

    // A live record the caller refuses stays in the page for the ordinary read.
    // The caller accepts only a key that is not there, so `after` is refused.
    let mut offered = 0;
    reader.visit_buffered_live(&cursor, &mut |_, event| {
        offered += 1;
        matches!(event.operation, LiveOperation::Put { ref item } if item.key == "never-published")
    });
    assert_eq!(offered, 1, "the live record after the document is offered exactly once");
    let ObservationRead::Event { cursor: last, event: ObservationRecord::Live(event) } =
        timeout(DEADLINE, reader.next(&cursor)).await.unwrap().unwrap() else { panic!("the refused record follows") };
    let _ = last;
    assert!(matches!(event.operation, LiveOperation::Put { item } if item.key == "after"),
        "a refused record is not consumed");
    reader.close().await.unwrap();
}

#[tokio::test]
async fn prefetched_events_follow_only_the_exact_cursor_and_do_not_hide_refresh_or_close() {
    let fixture = IsolatedRedis::start().await;
    let publisher = fixture.bus();
    let observer = fixture.bus();
    let (mut reader, start) = observer.open(TARGET).await.unwrap();
    for rev in 1..=3 {
        let event = ObservationEvent::DocsBatch(batch(TARGET, rev - 1, rev));
        assert_eq!(publisher.publish_observation(TARGET, event).await.unwrap(), PublishOutcome::Published);
    }
    publisher.publish_observation(TARGET, ObservationEvent::Refresh).await.unwrap();
    async fn receive(reader: &mut RedisReader, after: &Cursor, rev: i64) -> Cursor {
        let ObservationRead::Event { cursor, event: ObservationRecord::DocsBatch(data) } =
            timeout(DEADLINE, reader.next(after)).await.unwrap().unwrap() else { panic!("missing batch") };
        assert_eq!(data.coverage().to_rev, rev);
        cursor
    }
    let first = receive(&mut reader, &start, 1).await;
    let replay = receive(&mut reader, &start, 1).await;
    assert_eq!(replay, first);
    let second = receive(&mut reader, &first, 2).await;
    let third = receive(&mut reader, &second, 3).await;
    assert!(matches!(timeout(DEADLINE, reader.next(&third)).await.unwrap().unwrap(), ObservationRead::CheckStore));
    let first = receive(&mut reader, &start, 1).await;
    let tail = reader.reanchor().await.unwrap().unwrap();
    assert_eq!(tail, third);
    assert_eq!(docs(&publisher, TARGET, 4).await, PublishOutcome::Published);
    expect_docs(&mut reader, &tail, 4).await;
    let first_again = receive(&mut reader, &start, 1).await;
    assert_eq!(first_again, first);
    reader.close().await.unwrap();
    assert!(matches!(reader.next(&first).await.unwrap(), ObservationRead::Closed));
}

// W59: the pairing visit can offer no record for several different reasons.
// Each is counted under its own name, so a reader of a real engine can tell an
// idle page from a page of docs, a lease that is due for renewal, or a page
// that belongs to another position. Every refusal must leave the page intact,
// which the ordinary read proves next. The tests live beside the reader
// because they set its private state directly; no stream is involved. They
// read the counters, which exist only in the trace build.
#[cfg(feature = "database-contract-tests")]
mod refusal_counts {
    use std::future::Future;

    use super::*;
    use crate::bench_trace::observe;
    use crate::message_bus::live::{LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation};

    const NAMES: [&str; 7] = [
        "lease_permit_or_renew",
        "no_page",
        "page_mismatch",
        "page_head_docs_batch",
        "page_head_process_directory",
        "page_head_other",
        "decode_failed",
    ];

    fn named(delta: &[u64]) -> serde_json::Value {
        NAMES.iter().zip(delta)
            .map(|(name, count)| ((*name).to_owned(), serde_json::Value::from(*count)))
            .collect::<serde_json::Map<String, serde_json::Value>>()
            .into()
    }

    /// Run one visit and return the refusals it counted, by name.
    async fn visit(reader: &mut RedisReader, after: &Cursor) -> serde_json::Value {
        // The refusals are task-local, so they must be read inside the scope.
        let (delta, _, _) = observe::capture(async {
            reader.visit_buffered_live(after, &mut |_, _| true);
            observe::refusals()
        }).await;
        named(&delta)
    }

    fn only(counts: &serde_json::Value, name: &str) {
        let moved: Vec<_> = counts.as_object().unwrap().iter()
            .filter(|(_, value)| value.as_u64() != Some(0))
            .map(|(key, _)| key.as_str()).collect();
        assert_eq!(moved, [name], "exactly one refusal reason moves: {counts}");
        assert_eq!(counts[name], 1, "{counts}");
    }

    async fn record_two(reader: &mut RedisReader, after: &Cursor) {
        let ObservationRead::Event { event: ObservationRecord::Live(event), .. } =
            timeout(DEADLINE, reader.next(after)).await.unwrap().unwrap()
        else { panic!("record two follows the refused visit") };
        assert_eq!(event.rev, 2, "the page was left intact");
    }

    /// A publisher with an active live binding, and a reader holding one page
    /// of three live records after `next` returned the first. Records two and
    /// three stay buffered. The reader subscribes before anything is
    /// published: a subscription starts at the stream's tail, so records
    /// written before it are not this reader's.
    async fn buffered_page() -> (
        IsolatedRedis,
        crate::redis_observation::RedisObservation,
        LiveBinding,
        RedisReader,
        Cursor,
        Cursor,
    ) {
        let redis = IsolatedRedis::start().await;
        let publisher = redis.bus();
        let observer = redis.bus();
        let (mut reader, start) = observer.open(TARGET).await.unwrap();
        let challenge = publisher.prepare_live(TARGET).await.unwrap();
        let binding = publisher.activate_live(TARGET, &challenge, "writer").await.unwrap();
        for (key, attempt) in [("first", 1), ("second", 2), ("third", 3)] {
            assert_eq!(
                publisher.publish_observation(TARGET, ObservationEvent::Live(LiveMutation {
                    binding: binding.clone(), run_id: "run".into(), step: Some(1),
                    operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
                        key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
                        details: LiveKind::ModelAttempt { attempt },
                    } }),
                })).await.unwrap(),
                PublishOutcome::Published,
                "an observer is subscribed, so the record is published",
            );
        }
        let ObservationRead::Event { cursor, .. } =
            timeout(DEADLINE, reader.next(&start)).await.unwrap().unwrap()
        else { panic!("the page's first live record") };
        assert!(reader.prefetched.is_some(), "records two and three are buffered");
        (redis, publisher, binding, reader, cursor, start)
    }

    /// Publish one more well-formed live record, so the record before it is
    /// left in a buffered page as that page's head instead of ending a page.
    async fn live_tail(publisher: &crate::redis_observation::RedisObservation, binding: &LiveBinding, attempt: u64) {
        assert_eq!(
            publisher.publish_observation(TARGET, ObservationEvent::Live(LiveMutation {
                binding: binding.clone(), run_id: "run".into(), step: Some(1),
                operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
                    key: "tail".into(), run_id: "run".into(), step: 1, started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt },
                } }),
            })).await.unwrap(),
            PublishOutcome::Published,
        );
    }

    // A lease that is due for renewal: the visit must not take a record ahead
    // of the acknowledgement that renews it.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_due_renewal_is_counted_as_lease_permit_or_renew() {
        let (_redis, _bus, _binding, mut reader, cursor, _start) = buffered_page().await;
        reader.due_for_renewal();
        only(&visit(&mut reader, &cursor).await, "lease_permit_or_renew");
        // Intact: the ordinary read folds the renewal in and returns record two.
        record_two(&mut reader, &cursor).await;
        reader.close().await.unwrap();
    }

    // No page at all: the reader consumed everything it read.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_consumed_page_is_counted_as_no_page() {
        let (_redis, _bus, _binding, mut reader, cursor, _start) = buffered_page().await;
        // Records two and three may or may not share a page: read until the
        // reader holds nothing, which is the state this test is about.
        let mut at = cursor.clone();
        let mut seen = Vec::new();
        while reader.prefetched.is_some() {
            let ObservationRead::Event { cursor, event: ObservationRecord::Live(event) } =
                timeout(DEADLINE, reader.next(&at)).await.unwrap().unwrap()
            else { panic!("a buffered live record") };
            seen.push(event.rev);
            at = cursor;
        }
        assert_eq!(seen, [2, 3], "both remaining records, in order");
        assert!(reader.prefetched.is_none(), "the page is fully consumed");
        only(&visit(&mut reader, &cursor).await, "no_page");
        reader.close().await.unwrap();
    }

    // A page is held, but for another position than the caller asked about:
    // here the reader's own opening position, which the page has moved past.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_page_for_another_position_is_counted_as_page_mismatch() {
        let (_redis, _bus, _binding, mut reader, cursor, start) = buffered_page().await;
        assert_ne!(cursor, start, "the page belongs to the position after record one");
        only(&visit(&mut reader, &start).await, "page_mismatch");
        // Intact: the page still serves record two at its own position.
        record_two(&mut reader, &cursor).await;
        reader.close().await.unwrap();
    }

    /// Leave the reader holding a page whose next record is the head record
    /// that `append_head` writes: the record the pairing visit would offer.
    /// The stream becomes `…, tail, head` and the reader is advanced to
    /// `tail`, so the page it holds starts with `head`. A record is buffered
    /// only when a later one exists, which is why `tail` comes first; it is a
    /// real live record because the reader must be able to return it. Returns
    /// the position to visit from.
    async fn page_headed_by<F: Future<Output = ()>>(
        reader: &mut RedisReader,
        cursor: &Cursor,
        publisher: &crate::redis_observation::RedisObservation,
        binding: &LiveBinding,
        append_head: F,
    ) -> Cursor {
        live_tail(publisher, binding, 4).await;
        append_head.await;
        // Return second, third and tail. After `tail` the reader holds the
        // page that starts with the appended record.
        let mut at = cursor.clone();
        for expected in [2, 3, 4] {
            let ObservationRead::Event { cursor, event: ObservationRecord::Live(event) } =
                timeout(DEADLINE, reader.next(&at)).await.unwrap().unwrap()
            else { panic!("live record {expected}") };
            assert_eq!(event.rev, expected, "the records before the page head");
            at = cursor;
        }
        assert!(
            reader.prefetched.is_some(),
            "the reader holds the page whose head was appended"
        );
        at
    }

    // The page the reader holds starts with a committed docs batch. The
    // pairing visit has nothing live to offer.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_page_headed_by_a_docs_batch_is_counted_as_page_head_docs_batch() {
        let (_redis, bus, binding, mut reader, cursor, _start) = buffered_page().await;
        let head = batch(TARGET, 1, 2);
        let at = page_headed_by(&mut reader, &cursor, &bus, &binding, async {
            // A real committed batch, through the publisher.
            bus.publish_observation(TARGET, ObservationEvent::DocsBatch(head)).await.unwrap();
        }).await;
        only(&visit(&mut reader, &at).await, "page_head_docs_batch");
        reader.close().await.unwrap();
    }

    /// Append one raw record to the observation stream, in exactly the shape
    /// the publisher's script writes: `nonce`, `kind`, `rev`, then an optional
    /// `payload`. The reader slices a page by value position, so the order is
    /// the script's and not a guess. Used only for records no publisher writes
    /// after a live record on this target.
    async fn append_record(
        bus: &crate::redis_observation::RedisObservation,
        kind: &str,
        rev: &str,
        payload: Option<&str>,
    ) {
        let keys = Keys::new(&bus.0.scope, TARGET).unwrap();
        let mut append = redis::cmd("XADD");
        append.arg(&keys.stream).arg("*").arg("nonce").arg(nonce())
            .arg("kind").arg(kind).arg("rev").arg(rev);
        if let Some(payload) = payload {
            append.arg("payload").arg(payload);
        }
        let _: String = super::super::tests::inspect(bus, append).await;
    }

    // The page the reader holds starts with a process-directory change.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_page_headed_by_a_process_directory_is_counted_as_page_head_process_directory() {
        let (_redis, bus, binding, mut reader, cursor, _start) = buffered_page().await;
        let at = page_headed_by(&mut reader, &cursor, &bus, &binding, async {
            append_record(&bus, "process_directory", "1", Some("{}")).await;
        }).await;
        only(&visit(&mut reader, &at).await, "page_head_process_directory");
        reader.close().await.unwrap();
    }

    // The page starts with a live record whose payload does not decode. The
    // error stays in the page for the ordinary read to report; the visit
    // refuses it and counts the decode failure.
    // @proves SV-03 MB-08
    #[tokio::test]
    async fn a_live_record_that_does_not_decode_is_counted_as_decode_failed() {
        let (_redis, bus, binding, mut reader, cursor, _start) = buffered_page().await;
        // `version` is the live revision and `payload` the operation: a revision
        // of 9 with a payload that is not an operation fails to decode.
        let at = page_headed_by(&mut reader, &cursor, &bus, &binding, async {
            append_record(&bus, "live", "9", Some("{}")).await;
        }).await;
        only(&visit(&mut reader, &at).await, "decode_failed");
        reader.close().await.unwrap();
    }
}
