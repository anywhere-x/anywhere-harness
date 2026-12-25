// W59 step 1: every watermark read a stream makes is attributed to the caller
// that asked for it. These pin the attribution on the real paths, so the
// "about one read per step is the idle timer" estimate becomes a measurement.
// @proves SV-03
#![cfg(feature = "database-contract-tests")]

use super::*;
use crate::bench_trace::observe::{self, CheckSource, PairSkip};

/// The per-source counts one captured task made, by name. `capture` returns
/// the counts in the producer's declaration order; this names them the way
/// the probe does, so a test reads like the wire it will be measured from.
const CHECK_NAMES: [&str; 8] = [
    "timer_4s", "timer_15s", "check_store", "change_limit",
    "slow_consumer", "catch_up_tail", "frame_docs", "frame_live",
];

fn checks(delta: &[u64]) -> serde_json::Value {
    CHECK_NAMES.iter().zip(delta)
        .map(|(name, count)| ((*name).to_owned(), serde_json::Value::from(*count)))
        .collect()
}

const PAIR_NAMES: [&str; 6] = [
    "paired", "first_too_large", "no_eligible_record",
    "slow_consumer", "no_public_frame", "pair_too_large",
];

fn pairs(delta: &[u64]) -> serde_json::Value {
    PAIR_NAMES.iter().zip(delta)
        .map(|(name, count)| ((*name).to_owned(), serde_json::Value::from(*count)))
        .collect::<serde_json::Map<String, serde_json::Value>>()
        .into()
}

/// The one counter that moved. Any other counter moving fails the test.
fn only(map: &serde_json::Value, name: &str) -> u64 {
    let map = map.as_object().unwrap();
    let nonzero: Vec<_> = map.iter().filter(|(_, value)| value.as_u64() != Some(0)).collect();
    assert_eq!(
        nonzero.iter().map(|(key, _)| key.as_str()).collect::<Vec<_>>(),
        [name],
        "exactly one counter moves: {map:?}"
    );
    map[name].as_u64().unwrap()
}

fn none(map: &serde_json::Value) {
    let map = map.as_object().unwrap();
    assert!(
        map.values().all(|value| value.as_u64() == Some(0)),
        "no counter may move: {map:?}"
    );
}

// The idle four-second deadline is the read the candidate merges into a frame.
// With nothing buffered it is the only read, and it is attributed to `auth_at`.
#[tokio::test]
async fn an_idle_authorization_deadline_is_counted_as_timer_4s() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let before = stream.auth_at;
    stream.auth_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    let (frame, check_delta, pair_delta) =
        observe::capture(stream.next_frame()).await;
    assert_eq!(frame.unwrap(), b": ping\n\n".as_slice());
    assert_eq!(only(&checks(&check_delta), "timer_4s"), 1);
    none(&pairs(&pair_delta));
    assert!(stream.auth_at > before, "the deadline was renewed by that read");
    assert!(stream.watermark_at > Instant::now(), "the watermark poll did not fire");
}

// Both deadlines due in one pass count once, under the fifteen-second poll.
// That is the backstop which must never be folded into a frame, so the count
// must say it ran, not that the four-second timer did.
#[tokio::test]
async fn a_watermark_poll_is_counted_as_timer_15s_even_when_both_deadlines_are_due() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    stream.auth_at = Instant::now();
    stream.watermark_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    let (frame, check_delta, pair_delta) =
        observe::capture(stream.next_frame()).await;
    assert_eq!(frame.unwrap(), b": ping\n\n".as_slice());
    let checks = checks(&check_delta);
    assert_eq!(checks["timer_15s"], 1, "{checks}");
    assert_eq!(checks["timer_4s"], 0, "one pass, one read, named for the poll: {checks}");
    assert_eq!(
        checks.as_object().unwrap().values().map(|value| value.as_u64().unwrap()).sum::<u64>(),
        1,
        "{checks}"
    );
    none(&pairs(&pair_delta));
}

// A hint the pipe could not confirm asks the stream to read the Store itself.
#[tokio::test]
async fn an_unversioned_change_hint_is_counted_as_check_store() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let position = stream.position.clone();
    fixture.bus.changed_without_revision(fixture.target());
    // No new revision: the Store is read, nothing is delivered, and the loop
    // goes back to waiting. `next_frame` therefore does not return; the read
    // is what is measured, so the wait is bounded and the future dropped.
    let (_, check_delta, pair_delta) = observe::capture(tokio::time::timeout(
        Duration::from_millis(300), stream.next_frame(),
    )).await;
    assert!(check_delta.iter().any(|count| *count != 0), "the hint was read within the wait");
    assert_eq!(stream.position, position);
    assert_eq!(only(&checks(&check_delta), "check_store"), 1);
    none(&pairs(&pair_delta));
}

// A docs frame reads the Store once before it leaves, and that read is its own.
#[tokio::test]
async fn a_docs_frame_is_counted_as_frame_docs() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let before = stream.safe;
    let revision = fixture.send(&stream.principal, "counted-docs").await;
    let batch = fixture.store.committed_docs(
        fixture.target().product_id, fixture.store_target(), before, revision,
    ).await.unwrap();
    fixture.bus.publish_observation(
        fixture.target(), ObservationEvent::DocsBatch(Arc::new(batch)),
    ).await.unwrap();
    let (frame, check_delta, pair_delta) = observe::capture(stream.next_frame()).await;
    frame_value(&frame.unwrap(), "update");
    assert_eq!(stream.safe, revision);
    let checks = checks(&check_delta);
    assert_eq!(checks["frame_docs"], 1, "{checks}");
    assert_eq!(checks["timer_4s"], 0, "{checks}");
    // The in-memory bus holds no buffered page, so the pairing attempt that
    // follows every frame finds nothing to take. That is its own outcome.
    assert_eq!(only(&pairs(&pair_delta), "no_eligible_record"), 1);
}

// The opening catch-up confirms its snapshot after the estimate wait: that
// read is the catch-up tail. With no live preview to open there is no pending
// update, so one poll delivers the whole opening and one read confirms it.
#[tokio::test]
async fn the_opening_catch_up_is_counted_as_catch_up_tail() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    let (frame, check_delta, pair_delta) = observe::capture(stream.next_frame()).await;
    let frame = frame.unwrap();
    if frame_cursor(&frame).is_some() {
        frame_value(&frame, "update");
    } else {
        frame_value(&frame, "live_snapshot");
    }
    assert!(stream.opening_watermark.is_none(), "the opening was delivered");
    assert_eq!(only(&checks(&check_delta), "catch_up_tail"), 1);
    none(&pairs(&pair_delta));
}

// A catch-up that opens a live preview leaves its timeline update pending for
// the next poll, which confirms it with one more catch-up tail read and no
// other. A new connection with an empty history gets that shape: the first poll
// is the preview, the second is the pending update.
#[tokio::test]
async fn a_pending_timeline_update_is_confirmed_by_one_catch_up_tail_read() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture.bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();
    fixture.bus.publish_observation(target, ObservationEvent::Live(LiveMutation {
        binding, run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: "live:run:1:attempt".into(), run_id: "run".into(), step: 1, started_at: 1.0,
            details: LiveKind::ModelAttempt { attempt: 1 },
        }}),
    })).await.unwrap();
    assert!(stream.session_feed.pending.is_none());
    // A commit lands after the subscription attached and before the first poll,
    // so the opening catch-up has both a preview to open and a revision to carry.
    let revision = fixture.send(&stream.principal, "pending-update").await;
    let (preview, check_delta, pair_delta) = observe::capture(stream.next_frame()).await;
    assert_eq!(frame_value(&preview.unwrap(), "live_snapshot")["items"][0]["attempt"], 1);
    assert!(stream.session_feed.pending.is_some(), "the timeline update waits for the next poll");
    assert_eq!(only(&checks(&check_delta), "catch_up_tail"), 1);
    none(&pairs(&pair_delta));
    // The pending update is already authorized by the read that produced it.
    // It is confirmed again before it leaves, never delivered on the old read.
    let (update, check_delta, pair_delta) = observe::capture(stream.next_frame()).await;
    let update = frame_value(&update.unwrap(), "update");
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "pending-update");
    assert!(stream.session_feed.pending.is_none());
    assert_eq!(stream.safe, revision);
    assert_eq!(only(&checks(&check_delta), "catch_up_tail"), 1);
    none(&pairs(&pair_delta));
}

// A live frame reads the Store once before it leaves. On the in-memory bus
// there is no buffered page to pair from, so no pairing outcome is counted.
#[tokio::test]
async fn a_live_frame_is_counted_as_frame_live() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture.bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();
    fixture.bus.publish_observation(target, ObservationEvent::Live(LiveMutation {
        binding, run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put { item: LiveItem {
            key: "live:run:1:attempt".into(), run_id: "run".into(), step: 1, started_at: 1.0,
            details: LiveKind::ModelAttempt { attempt: 1 },
        }}),
    })).await.unwrap();
    let (frame, check_delta, pair_delta) = observe::capture(stream.next_frame()).await;
    assert_eq!(frame_value(&frame.unwrap(), "live")["op"]["put"]["item"]["attempt"], 1);
    assert_eq!(only(&checks(&check_delta), "frame_live"), 1);
    assert_eq!(only(&pairs(&pair_delta), "no_eligible_record"), 1, "no buffered page on the in-memory bus");
}

// A history page the Store refuses makes the stream ask the watermark whether
// that refusal is an explicit reset. That read is named for the refusal. More
// changed children than one page may carry is what refuses the page here.
#[tokio::test]
async fn a_refused_history_page_is_counted_as_change_limit() {
    // `MAX_SUBAGENT_CHANGES` is `pub(crate)` in the Store: one page carries 512.
    const MAX_SUBAGENT_CHANGES: usize = 512;
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let revision = fixture.send(&stream.principal, "refused-page").await;
    let agents: Vec<String> = (0..MAX_SUBAGENT_CHANGES + 1).map(|index| format!("child-{index:04}")).collect();
    let calls: Vec<String> = (0..MAX_SUBAGENT_CHANGES + 1).map(|index| format!("call-{index:04}")).collect();
    let children: Vec<_> = agents.iter().zip(&calls)
        .map(|(agent, call)| (agent.as_str(), call.as_str(), "created", "idle", 1))
        .collect();
    register_children(&fixture, revision, &children);
    let (outcome, check_delta, pair_delta) = observe::capture(async {
        stream.catch_up(revision, stream.position.clone(), CheckSource::CatchUpTail).await
    }).await;
    assert_eq!(only(&checks(&check_delta), "change_limit"), 1);
    none(&pairs(&pair_delta));
    // The fresh watermark confirms there is no reset, so the refusal stands as
    // it did: a slow consumer, on this connection's own frame decision.
    assert!(matches!(outcome, Err(Finish::Control(Terminal::SlowConsumer))), "{outcome:?}");
}

// A live record can never be half a transport frame: the live document budget
// is 2 MiB and the pair bound is 8 MiB. So the largest record still tries to
// pair. It travels alone only because it does not fit the reader's page with
// the next record, which is the page's decision, not the frame bound's: the
// pairing attempt finds nothing eligible and says so.
#[cfg(unix)]
#[tokio::test]
async fn the_largest_live_record_still_tries_to_pair_and_finds_nothing_eligible() {
    use crate::message_bus::live::MAX_LIVE_DOCUMENT_BYTES;
    let mut same = SameWrite::new().await;
    let item = LiveItem {
        key: "live:run:1:call".into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::ToolCall {
            call_id: "call".into(), name: "Read".into(), index: 0,
            arguments: "x".repeat(MAX_LIVE_DOCUMENT_BYTES - 256), title: None,
        },
    };
    same.send(LiveOperation::Put { item }).await;
    same.send(LiveOperation::Remove { keys: vec!["live:run:1:call".into()] }).await;
    let (frame, check_delta, pair_delta) = observe::capture(same.stream.next_frame()).await;
    let frame = frame.unwrap();
    assert_eq!(SameWrite::events(&frame).len(), 1, "a record that fills a page travels alone");
    assert!(
        frame.len() < crate::realtime::wire::MAX_FRAME_BYTES / 2,
        "a live record is under the pair bound: {} bytes",
        frame.len(),
    );
    assert_eq!(only(&checks(&check_delta), "frame_live"), 1);
    assert_eq!(only(&pairs(&pair_delta), "no_eligible_record"), 1);
    assert_eq!(same.stream.live_revision, Some(1), "the Remove stays for the next read");
}

// A pair that works: a small Put followed by a small Remove are read in one
// page, share the one authorization read and leave as one transport write.
#[cfg(unix)]
#[tokio::test]
async fn a_ready_put_and_remove_share_one_frame_read_and_are_counted_as_paired() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:attempt";
    same.send(LiveOperation::Put { item: same.item(key, 1) }).await;
    same.send(LiveOperation::Remove { keys: vec![key.into()] }).await;
    let (frame, check_delta, pair_delta) = observe::capture(same.stream.next_frame()).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 2, "the ready pair is one write");
    assert_eq!(only(&checks(&check_delta), "frame_live"), 1, "one authorization read for both");
    assert_eq!(only(&pairs(&pair_delta), "paired"), 1);
    assert_eq!(same.stream.live_revision, Some(2));
}

// An Append is never a pair's second event. After the Put that opens the
// write, the buffered Append is seen and declined: nothing eligible.
#[cfg(unix)]
#[tokio::test]
async fn a_buffered_append_is_declined_as_nothing_eligible() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:text";
    let text = |value: &str| LiveItem {
        key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::Text { attempt: 1, text: value.into(), stats: LiveStats {
            first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: false,
        } },
    };
    same.send(LiveOperation::Put { item: text("") }).await;
    same.send(LiveOperation::Append { key: key.into(), field: AppendField::Text, offset: 0,
        text: "hello".into(), stats: None }).await;
    let (frame, check_delta, pair_delta) = observe::capture(same.stream.next_frame()).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 1);
    assert_eq!(only(&checks(&check_delta), "frame_live"), 1);
    assert_eq!(only(&pairs(&pair_delta), "no_eligible_record"), 1);
}

// The vocabulary the probe reads: every source and every pairing outcome has
// one wire name, and the counters report all of them, zero or not.
#[test]
fn every_source_and_pairing_outcome_has_one_wire_name() {
    let all = observe::counters();
    let checks = all["checks"].as_object().unwrap();
    let pairs = all["pairs"].as_object().unwrap();
    assert_eq!(
        checks.keys().map(String::as_str).collect::<Vec<_>>(),
        ["timer_4s", "timer_15s", "check_store", "change_limit", "slow_consumer",
         "catch_up_tail", "frame_docs", "frame_live"]
    );
    assert_eq!(
        pairs.keys().map(String::as_str).collect::<Vec<_>>(),
        ["paired", "first_too_large", "no_eligible_record", "slow_consumer",
         "no_public_frame", "pair_too_large"]
    );
    // The two enums and the two wire vocabularies agree on their size.
    let _: CheckSource = CheckSource::FrameLive;
    let _: PairSkip = PairSkip::PairTooLarge;
    assert!(checks.values().chain(pairs.values()).all(|value| value.as_u64().is_some()));
}

// A docs cue whose page starts ahead of this connection arrives with a gap: the
// batch cannot be delivered from the pipe and the Store backfills it. That
// backfill is a docs frame, and the authorization read that lets it leave is
// the catch-up's tail read. It must be counted under the docs frame it
// authorized, not only as a nameless catch-up tail, or a reader cannot tell
// "docs frames delivered" from "backfills performed".
// @proves SV-03
#[cfg(unix)]
#[tokio::test]
async fn a_docs_frame_backfilled_from_the_store_is_counted_as_frame_docs() {
    let mut same = SameWrite::new().await;
    // Two commits. The published batch covers only the second, so its
    // coverage starts above this connection's floor: a gap the pipe cannot
    // fill, hence a backfill from the Store. A batch that started at the floor
    // would be delivered straight from the pipe and is not this case.
    let floor = same.stream.safe;
    let first = same.fixture.send(&same.stream.principal, "gap-first").await;
    let second = same.fixture.send(&same.stream.principal, "gap-second").await;
    assert!(first > floor, "the gap starts above the floor");
    same.publish_docs(first, second).await;
    let (frame, check_delta, pair_delta) = observe::capture(same.stream.next_frame()).await;
    let update = frame_value(&frame.unwrap(), "update");
    assert_eq!(update["snapshot"]["queued_inputs"][1]["request_id"], "gap-second");
    assert_eq!(same.stream.safe, second);
    let checks = checks(&check_delta);
    assert_eq!(checks["frame_docs"], 1, "the backfilled docs frame is a docs frame: {checks}");
    assert_eq!(
        checks["catch_up_tail"], 0,
        "the tail read moved under the frame it authorized; it is not also a catch-up tail: {checks}"
    );
    assert_eq!(
        checks.as_object().unwrap().values().map(|value| value.as_u64().unwrap()).sum::<u64>(),
        1,
        "still one watermark read: the fix moves the count, it adds none: {checks}"
    );
    let _ = pair_delta;
}

// W59: why a pairing visit offered no second event, in full. `NoEligibleRecord`
// is the total; the eight named refusals are its parts. On a Redis stream
// every visit that ends in `NoEligibleRecord` does so for exactly one named
// reason, so the parts add up to the total. This is the identity a reader of a
// real engine relies on to attribute an unpaired write to one cause.
const REFUSAL_NAMES: [&str; 8] = [
    "lease_permit_or_renew",
    "no_page",
    "page_mismatch",
    "page_head_docs_batch",
    "page_head_process_directory",
    "page_head_other",
    "decode_failed",
    "callback_declined",
];

/// One poll of `next_frame`, with the checks, the pairing outcomes and the
/// named refusals the poll counted. The refusals are task-local and must be
/// read inside the capture scope, which is why this is one call.
async fn poll(
    stream: &mut ObservationStream<SqliteProvider>,
) -> (Result<Bytes, Finish>, serde_json::Value, serde_json::Value, serde_json::Value) {
    // `capture` returns (output, checks, pairs); the refusals are task-local,
    // so they are read inside its scope and carried out as part of the output.
    let ((outcome, refusals), checks, pairs) = observe::capture(async {
        let outcome = stream.next_frame().await;
        (outcome, observe::refusals())
    }).await;
    let name = |names: &[&str], delta: &[u64]| -> serde_json::Value {
        names.iter().zip(delta)
            .map(|(name, count)| ((*name).to_owned(), serde_json::Value::from(*count)))
            .collect::<serde_json::Map<String, serde_json::Value>>()
            .into()
    };
    (outcome, name(&CHECK_NAMES, &checks), name(&PAIR_NAMES, &pairs), name(&REFUSAL_NAMES, &refusals))
}

/// The identity: on a Redis stream the named refusals are exactly the parts of
/// `NoEligibleRecord`, and no poll counts a refusal that is not one.
fn parts_sum_to_the_total(pairs: &serde_json::Value, refusals: &serde_json::Value) {
    let total = pairs["no_eligible_record"].as_u64().unwrap();
    let parts: u64 = refusals.as_object().unwrap().values().map(|value| value.as_u64().unwrap()).sum();
    assert_eq!(parts, total, "the named refusals are the parts of no_eligible_record\n  pairs:    {pairs}\n  refusals: {refusals}");
    // And they never appear beside another pairing outcome: a visit ends one way.
    let others: u64 = ["paired", "first_too_large", "slow_consumer", "no_public_frame", "pair_too_large"]
        .iter().map(|name| pairs[name].as_u64().unwrap()).sum();
    assert!(
        parts == 0 || others == 0,
        "a poll that refused a pairing did not also pair or decline another way\n  pairs:    {pairs}\n  refusals: {refusals}"
    );
}

// A pair that works: the visit takes the buffered Remove, so nothing was
// refused and the total is zero.
// @proves SV-03 SV-13
#[cfg(unix)]
#[tokio::test]
async fn a_paired_write_refuses_nothing_and_the_parts_sum_to_zero() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:attempt";
    same.send(LiveOperation::Put { item: same.item(key, 1) }).await;
    same.send(LiveOperation::Remove { keys: vec![key.into()] }).await;
    let (frame, _, pairs, refusals) = poll(&mut same.stream).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 2);
    assert_eq!(pairs["paired"], 1, "{pairs}");
    assert_eq!(pairs["no_eligible_record"], 0, "{pairs}");
    parts_sum_to_the_total(&pairs, &refusals);
}

// An Append is offered by the reader and declined by the stream's callback,
// because only a Put or a Remove may be a pair's second event. That is the one
// part of this `NoEligibleRecord`.
// @proves SV-03 SV-13
#[cfg(unix)]
#[tokio::test]
async fn an_append_declined_by_the_callback_is_the_whole_of_no_eligible_record() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:text";
    let text = |value: &str| LiveItem {
        key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::Text { attempt: 1, text: value.into(), stats: LiveStats {
            first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: false,
        } },
    };
    same.send(LiveOperation::Put { item: text("") }).await;
    same.send(LiveOperation::Append { key: key.into(), field: AppendField::Text, offset: 0,
        text: "hello".into(), stats: None }).await;
    let (frame, _, pairs, refusals) = poll(&mut same.stream).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 1, "the append is not a pair's second event");
    assert_eq!(pairs["no_eligible_record"], 1, "{pairs}");
    assert_eq!(refusals["callback_declined"], 1, "{refusals}");
    parts_sum_to_the_total(&pairs, &refusals);
}

// Internal tool evidence occupies a pipe position and is offered by the
// reader, but it is not a public event: the callback declines it. One poll,
// one `NoEligibleRecord`, one named part.
// @proves SV-03 SV-13
#[cfg(unix)]
#[tokio::test]
async fn internal_evidence_declined_by_the_callback_is_the_whole_of_no_eligible_record() {
    let mut same = SameWrite::new().await;
    same.send(LiveOperation::Put { item: same.item("live:run:1:attempt", 1) }).await;
    same.send(LiveOperation::Put { item: LiveItem {
        key: crate::message_bus::live::tool_evidence_key("run", 1),
        run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::ModelToolEvidence { attempt: 1 },
    }}).await;
    let (frame, _, pairs, refusals) = poll(&mut same.stream).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 1, "internal evidence is never delivered");
    assert_eq!(pairs["no_eligible_record"], 1, "{pairs}");
    assert_eq!(refusals["callback_declined"], 1, "{refusals}");
    parts_sum_to_the_total(&pairs, &refusals);
}

// A record that fills a transport page travels alone: the next record is not
// in the page the reader holds, so the reader itself offers nothing. The part
// is one of the reader's refusals, not the callback's, and it still sums.
// @proves SV-03 SV-13
#[cfg(unix)]
#[tokio::test]
async fn a_record_whose_successor_is_not_in_the_page_is_refused_by_the_reader() {
    use crate::message_bus::live::MAX_LIVE_DOCUMENT_BYTES;
    let mut same = SameWrite::new().await;
    let item = LiveItem {
        key: "live:run:1:call".into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::ToolCall {
            call_id: "call".into(), name: "Read".into(), index: 0,
            arguments: "x".repeat(MAX_LIVE_DOCUMENT_BYTES - 256), title: None,
        },
    };
    same.send(LiveOperation::Put { item }).await;
    same.send(LiveOperation::Remove { keys: vec!["live:run:1:call".into()] }).await;
    let (frame, _, pairs, refusals) = poll(&mut same.stream).await;
    assert_eq!(SameWrite::events(&frame.unwrap()).len(), 1, "a record that fills a page travels alone");
    assert_eq!(pairs["no_eligible_record"], 1, "{pairs}");
    let reader_parts: u64 = refusals.as_object().unwrap().iter()
        .filter(|(name, _)| name.as_str() != "callback_declined")
        .map(|(_, value)| value.as_u64().unwrap()).sum();
    assert_eq!(reader_parts, 1, "the reader, not the callback, refused: {refusals}");
    assert_eq!(refusals["callback_declined"], 0, "{refusals}");
    parts_sum_to_the_total(&pairs, &refusals);
}
