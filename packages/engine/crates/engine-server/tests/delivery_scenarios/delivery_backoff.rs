//! delivery-backoff: a temporary failure doubles the delay from one second up
//! to five minutes, nothing gives up, one group takes effect in production
//! order, a pre-empted stop only deletes its delivery, an expired claim is
//! re-delivered, and a stuck delivery is exposed as facts, never as content.
//!
//! The behaviour under test is the *computed* delay, so each retry is made due
//! by moving `next_attempt_at` on the row instead of sleeping out the interval.
//! The engine is never told why a row is due; it only reads the durable fact.

use super::{
    delivery_engine::{BUDGET, Engine, PUMP_FAULT_INTERVAL, eventually_in, eventually_outbox},
    dispatch_responses::Responses,
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const TOOL: &str = "DispatchSubagent";
const SEND: &str = "SendParentMessage";
const MAIN: &str = "m";
const CALL: &str = "call-backoff";
const CHILD_TASK: &str = "Produce the backoff fixture result";
const CHILD_TITLE: &str = "Backoff child";
const CHILD_RESULT: &str = "Child finished the backoff fixture";
/// One second, doubling, capped at five minutes (O-07).
const EXPECTED_DELAYS: [f64; 11] = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 300.0, 300.0];

struct Peers {
    parent: Responses,
    child: Responses,
}

impl Peers {
    async fn start() -> Self {
        Self {
            parent: Responses::start().await,
            child: Responses::start().await,
        }
    }

    fn config(&self, child_tools: Value, parent_tools: Value) -> Value {
        json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":parent_tools},
            "models":[self.parent.model("parent","parent-wire"), self.child.model("child","child-wire")],
            "permission":{"preset":"workspace_default"},
            "subagents":[{"name":"explore","description":"Backoff fixture",
                          "model_policy":{"model_id":"child"},"tools":child_tools}],
        })
    }
}

fn tool_output(turn: &super::dispatch_responses::Turn, call_id: &str) -> String {
    turn.request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .unwrap_or_else(|| panic!("missing tool output for {call_id}"))
        .to_owned()
}

fn kinds(engine: &Engine, session: &str, agent: &str) -> Vec<String> {
    engine
        .journal(session, agent)
        .into_iter()
        .map(|row| row.kind)
        .collect()
}

fn count(engine: &Engine, session: &str, agent: &str, kind: &str) -> usize {
    engine
        .journal(session, agent)
        .iter()
        .filter(|row| row.kind == kind)
        .count()
}

/// Dispatch one child from the main agent and answer the dispatch call. The
/// child's first model request stays open on the child peer.
async fn dispatch_child(
    engine: &Engine,
    peers: &mut Peers,
    session: &str,
    call: &str,
    parent_tools: Value,
    child_tools: Value,
) -> String {
    engine
        .submit(
            session,
            "initial",
            "Delegate the backoff fixture",
            &peers.config(child_tools, parent_tools),
        )
        .await;
    peers.parent.next().await.dispatch(
        call,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = peers.parent.next().await;
    assert!(tool_output(&parent, call).contains("dispatched"));
    super::delivery_engine::child_id(session, call)
}

/// Outcome of [`plant_claim_releasing_fault`].
enum Planting {
    /// The fault is gone and the claim is on the row, committed together.
    Planted,
    /// The pump held the row, so nothing was changed. The fault is still in
    /// place and the claim was not planted.
    PumpHoldsTheRow,
}

/// Drop `hold_effect` and put the stand-in claim on one delivery in a single
/// transaction, so the Engine never sees the row without either.
///
/// The claim is written only while the row holds no claim (`claim_until IS
/// NULL`). The Store sets `claim_until` for exactly as long as a claim lives
/// and clears it with the retry, so "no claim" is the durable state between
/// two attempts. If the pump has the row the statement matches nothing and
/// the whole transaction, trigger included, is rolled back.
fn plant_claim_releasing_fault(probe: &rusqlite::Connection, delivery_id: &str) -> Planting {
    probe.execute_batch("BEGIN IMMEDIATE").unwrap();
    let planted = probe
        .execute(
            "UPDATE delivery_outbox
                SET claim_token = 'vanishing-node', claim_until = unixepoch('subsec') + 30.0
              WHERE delivery_id = ?1 AND claim_until IS NULL",
            [delivery_id],
        )
        .unwrap();
    if planted != 1 {
        probe.execute_batch("ROLLBACK").unwrap();
        return Planting::PumpHoldsTheRow;
    }
    probe
        .execute_batch("DROP TRIGGER hold_effect; COMMIT")
        .unwrap();
    Planting::Planted
}

/// Make every currently due-but-deferred row of one kind due again, so the
/// engine computes the next delay without the test sleeping out the interval.
fn make_due(engine: &Engine, kind: &str) {
    engine
        .probe()
        .execute(
            "UPDATE delivery_outbox SET next_attempt_at = unixepoch('subsec') WHERE kind = ?1",
            [kind],
        )
        .unwrap();
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @proves O-07 O-10
#[tokio::test]
async fn a_temporarily_failing_delivery_backs_off_from_one_second_and_never_gives_up() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("backoff", MAIN).await;
    let child = dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([])).await;
    // Reject the *effect* of the child's result delivery: the outbox row cannot
    // be deleted, so the whole effect rolls back and the delivery is retried.
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_effect BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    let child_turn = peers.child.next().await;
    child_turn.finish(CHILD_RESULT);
    eventually_in(&engine, &session, "the first failed attempt", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "return_result" && row.attempts == 1)
            .then_some(())
    })
    .await;

    // O-07: the delay starts at one second and doubles with each failure,
    // capped at five minutes. Read `next_attempt_at - now` right after each
    // failure, while "now" is still within one poll interval of the retry, so
    // the remaining delay is the computed delay. (The row's `delay_s` column
    // is `next_attempt_at - recorded_at`, which also counts the time since the
    // delivery was recorded; it is not the computed delay.)
    let tolerance = 0.5;
    for (attempt, expected) in EXPECTED_DELAYS.iter().enumerate() {
        let attempt = attempt as i64 + 1;
        let remaining = eventually_in(&engine, &session, &format!("attempt {attempt}"), BUDGET, || {
            let row = engine
                .outbox(&session)
                .into_iter()
                .find(|row| row.kind == "return_result" && row.attempts == attempt)?;
            let now: f64 = engine
                .db
                .query_row("SELECT unixepoch('subsec')", [], |r| r.get(0))
                .unwrap();
            Some(row.next_attempt_at - now)
        })
        .await;
        assert!(
            (remaining - expected).abs() < tolerance,
            "attempt {attempt}: next delay {remaining:.3}s, expected {expected}s (O-07: double from 1s, cap 5min)"
        );
        let row = engine
            .outbox(&session)
            .into_iter()
            .find(|row| row.kind == "return_result")
            .expect("the delivery is still pending");
        assert_eq!(row.last_failure.as_deref(), Some("DELIVERY_FAILED"));
        assert!(!row.claimed, "a failed attempt releases its claim");
        if (attempt as usize) < EXPECTED_DELAYS.len() {
            make_due(&engine, "return_result");
        }
    }
    // Nothing reached the main agent and nothing was given up on.
    assert!(engine.inbox(&session, MAIN).is_empty());
    assert_eq!(
        count(&engine, &session, &child, "run.ended"),
        1,
        "the child ended once; its result is still waiting"
    );
    probe.execute_batch("DROP TRIGGER hold_effect").unwrap();
    drop(probe);
    make_due(&engine, "return_result");
    eventually_in(&engine, &session, "the result finally delivered", BUDGET, || {
        engine.inbox(&session, MAIN).iter().any(|item| item["kind"] == "subagent_result").then_some(())
    })
    .await;
    eventually_in(&engine, &session, "the delivery consumed", BUDGET, || {
        engine.outbox(&session).is_empty().then_some(())
    })
    .await;
    assert_eq!(
        count(&engine, &session, &child, "run.ended"),
        1,
        "the child still ended exactly once"
    );
    engine.stop().await;
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @proves O-09 O-07
// For delivery-fair-scan this test is the "a failing predecessor's successors
// cannot overtake it, and the group then takes effect in production order"
// half, through the real pump. It does not cover "a healthy group is delivered
// within a bounded number of batches": there is one group here and it is
// blocked. The candidate-selection half of that scenario (earliest due first,
// valid claims and not-yet-due rows excluded, fixed watermark, two nodes) is
// proved on all three databases by
// `engine-store/tests/delivery_candidate_scan.rs`, which carries the same
// binding.
#[tokio::test]
async fn a_later_delivery_of_the_same_group_cannot_overtake_one_in_backoff() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("order", MAIN).await;
    let child = dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([SEND])).await;
    // First an in-progress report, then the final result: two rows of the same
    // source and target, produced in that order.
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_progress BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'subagent_message'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the progress effect'); END;",
        )
        .unwrap();
    let child_turn = peers.child.next().await;
    child_turn.tool(
        "report",
        SEND,
        &json!({"title":"Progress","body":"checkpoint"}),
    );
    eventually_in(&engine, &session, "the progress delivery deferred", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "subagent_message" && row.attempts >= 1)
            .then_some(())
    })
    .await;
    let child_turn = peers.child.next().await;
    child_turn.finish(CHILD_RESULT);
    // The result is due now, the progress is not. The result must not be applied.
    eventually_in(&engine, &session, "the result waiting for its predecessor", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "return_result" && row.last_failure.as_deref() == Some("WAITING_FOR_PREDECESSOR"))
            .then_some(())
    })
    .await;
    assert!(engine.inbox(&session, MAIN).is_empty(), "neither row took effect");
    make_due(&engine, "subagent_message");
    // Both become due: progress first, then the result, in production order.
    probe.execute_batch("DROP TRIGGER hold_progress").unwrap();
    drop(probe);
    let order = eventually_in(&engine, &session, "both delivered in order", BUDGET, || {
        let inbox = engine.inbox(&session, MAIN);
        (inbox.len() == 2).then_some(inbox.iter().map(|item| item["kind"].as_str().unwrap().to_owned()).collect::<Vec<_>>())
    })
    .await;
    assert_eq!(order, ["subagent_message", "subagent_result"], "production order (O-09)");
    assert!(engine.outbox(&session).is_empty());
    let _ = child;
    engine.stop().await;
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @proves O-04 O-07 SA-04
#[tokio::test]
async fn a_stop_that_arrives_after_the_child_is_already_idle_only_deletes_itself() {
    // One Engine process cannot stand in for two stop nodes. What it can
    // prove is the invariant the two-node race resolves to (O-04, O-07): once
    // a stop has closed the child, a further stop delivery finds the child
    // idle, deletes itself and writes no second `run.ended`.
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("preempt", MAIN).await;
    let child =
        dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([])).await;
    let child_turn = peers.child.next().await;
    let accepted = (reqwest::StatusCode::OK, json!({"status":"stopping","agent_id":child}));
    assert_eq!(engine.stop_subagent(&session, &child).await, accepted);
    // Let the stop be what cancels the child's model call: wait for the Engine
    // to close the reply. Dropping the turn here instead would race the stop
    // delivery, and a connection torn down first ends the child's Run as
    // `failed` rather than `interrupted` (the same shape the existing
    // dispatch_subagent/stop.rs fixture relies on).
    tokio::time::timeout(BUDGET, child_turn.reply.closed())
        .await
        .expect("the stop cancels the child's open model call");
    drop(child_turn);
    eventually_in(&engine, &session, "the child stopped", BUDGET, || {
        kinds(&engine, &session, &child)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let terminal = engine
        .journal(&session, &child)
        .into_iter()
        .find(|row| row.kind == "run.ended")
        .expect("the stop wrote one terminal");
    assert_eq!(terminal.content["outcome"], "interrupted");
    assert_eq!(terminal.content["stop_reason"]["kind"], "user_stopped");
    assert!(!engine.active_lease(&session, &child), "the stop released the child's lease");
    eventually_in(&engine, &session, "the stop delivery consumed", BUDGET, || {
        (engine.outbox(&session).is_empty()).then_some(())
    })
    .await;
    // The stopped child still returns its result exactly once (SA-04).
    eventually_in(&engine, &session, "the stopped child's one result", BUDGET, || {
        let results: Vec<_> = engine
            .inbox(&session, MAIN)
            .into_iter()
            .filter(|item| item["kind"] == "subagent_result")
            .collect();
        (results.len() == 1).then_some(())
    })
    .await;

    // A second stop now finds the child idle.
    assert_eq!(engine.stop_subagent(&session, &child).await, accepted);
    eventually_in(&engine, &session, "the idle stop deleted itself", BUDGET, || {
        (engine.outbox(&session).is_empty()).then_some(())
    })
    .await;
    assert_eq!(
        count(&engine, &session, &child, "run.ended"),
        1,
        "no second run.ended for the idle child (O-04)"
    );
    assert_eq!(
        engine
            .inbox(&session, MAIN)
            .iter()
            .filter(|item| item["kind"] == "subagent_result")
            .count(),
        1,
        "the idle stop returns no second result"
    );
    assert!(
        !engine.active_lease(&session, &child),
        "an idle stop takes and releases no lasting execution right"
    );
    assert_eq!(engine.status(&session, &child).as_deref(), Some("idle"));
    engine.stop().await;
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @proves O-06 O-03
#[tokio::test]
async fn a_claim_that_expired_is_delivered_again_and_applies_once() {
    // O-06: a claim only avoids duplicate work; correctness comes from the
    // source key (O-03). A node that claimed a delivery and then vanished
    // leaves an unexpired claim behind. After "current time + 30 seconds" the
    // claim no longer keeps the row out of the candidates, a later attempt
    // takes it, and the effect lands exactly once.
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("claim", MAIN).await;
    let child = dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([])).await;
    // Hold the effect so the row survives its first claim, then let the
    // "claiming node" disappear: the claim is left in place and never applied.
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_effect BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    let child_turn = peers.child.next().await;
    child_turn.finish(CHILD_RESULT);
    // Keep the trigger in place until the Engine has actually attempted the
    // delivery and failed. `attempts >= 1` is the durable fact of that: the
    // row is back in backoff with its claim released, so it is not a
    // candidate again before `next_attempt_at` (at least 2 s out). Dropping
    // the trigger on the *recorded* fact alone raced the pump, which the
    // child's closing commit wakes at once: it could apply and delete the
    // row between the `DROP TRIGGER` and the claim planted below.
    let failed = eventually_outbox(
        &engine,
        &session,
        "the first delivery attempt failed under the trigger",
        BUDGET,
        |row| row.kind == "return_result" && row.attempts >= 1,
    )
    .await;
    assert_eq!(failed.last_failure.as_deref(), Some("DELIVERY_FAILED"));
    assert!(!failed.claimed, "the failed attempt released its claim");
    // Release the fault and plant the vanished node's claim as *one* write.
    // Two separate writes left the row visible to the pump with the trigger
    // gone and no claim, and how long that gap lasts is not the test's to
    // know: the backoff that follows the failed attempt may have any time
    // left on it by the time the fact above was read. In one transaction the
    // pump only ever sees the row with the trigger, or with the claim.
    //
    // The claim is planted only if the row is free. If the pump has taken it
    // in the meantime the whole write rolls back, trigger included, and is
    // retried once that attempt has failed and released the row again.
    tokio::time::timeout(BUDGET, async {
        loop {
            let planted = plant_claim_releasing_fault(&probe, &failed.delivery_id);
            match planted {
                Planting::Planted => break,
                Planting::PumpHoldsTheRow => {
                    eventually_outbox(
                        &engine,
                        &session,
                        "the pump's own attempt to fail and release the row",
                        BUDGET,
                        |row| row.delivery_id == failed.delivery_id && !row.claimed,
                    )
                    .await;
                }
            }
        }
    })
    .await
    .expect("the claim is planted within the budget");
    // The row's `attempts` count is whatever the Engine recorded before this
    // point; every assertion below is relative to it, never to a literal.
    let result_row = |engine: &Engine| {
        engine
            .outbox(&session)
            .into_iter()
            .find(|row| row.kind == "return_result")
            .expect("the result delivery is still pending")
    };
    let live_claim = result_row(&engine);
    assert!(live_claim.claimed, "the row is held by a live claim");
    // A live claim keeps the row out of the candidates: nothing is applied.
    // This is one of the few places where time itself is the behaviour under
    // test (the claim's validity window), so a bounded wait is legitimate.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(engine.inbox(&session, MAIN).is_empty(), "a valid claim keeps other attempts out (O-06)");
    let still = result_row(&engine);
    assert!(still.claimed, "the claim is untouched while it is valid");
    assert_eq!(still.attempts, live_claim.attempts, "no retry was recorded: nobody else attempted it");

    // The claim window passes.
    probe
        .execute_batch(
            "UPDATE delivery_outbox SET claim_until = unixepoch('subsec') - 0.001 WHERE kind = 'return_result'",
        )
        .unwrap();
    drop(probe);
    let delivered = eventually_in(&engine, &session, "the re-delivered result", BUDGET, || {
        engine
            .inbox(&session, MAIN)
            .iter()
            .any(|item| item["kind"] == "subagent_result")
            .then_some(())
    })
    .await;
    let _ = delivered;
    eventually_in(&engine, &session, "the delivery consumed", BUDGET, || {
        engine.outbox(&session).is_empty().then_some(())
    })
    .await;
    let results: Vec<_> = engine
        .inbox(&session, MAIN)
        .into_iter()
        .filter(|item| item["kind"] == "subagent_result")
        .collect();
    assert_eq!(results.len(), 1, "the re-delivery applies exactly once (O-03 source key)");
    let _ = child;
    engine.stop().await;
}

/// Shared shape of O-10: the pump reports a stuck delivery by its facts and
/// never by its content. Waits for a report that can be checked against the
/// durable row, and returns the line together with that row.
///
/// A report is the pump's read of the row at one instant, and the pump keeps
/// retrying the delivery after writing it. The first line of a window can
/// therefore be *older* than the row by the time the test reads the row, and
/// its `attempts=` is then smaller than the durable count. Asserting on such
/// a pair compares two different instants, which is what made this flaky
/// under load. Here the two agree on the attempt count before they are
/// returned: `attempts` never decreases, so a report that is not behind the
/// row describes the row as it is.
///
/// Reports repeat every fault interval and every poll re-checks each line
/// the pump has written against the row, so this returns as soon as a report
/// the row has caught up with exists. On timeout it names the missing
/// diagnostic only; the captured stderr is deliberately not printed.
///
/// Returns the line and row, and how long the report took to arrive, so a
/// caller can assert it arrived within the periods it was waiting for.
async fn reported_fault(
    engine: &Engine,
    session: &str,
    id: &str,
) -> (String, super::delivery_engine::OutboxRow, Duration) {
    let started = Instant::now();
    // A bounded poll: returns as soon as the pair exists, panics at the
    // deadline.
    tokio::time::timeout(REPORT_BUDGET, async {
        loop {
            let reports: Vec<(String, Option<i64>)> = engine
                .stderr()
                .lines()
                .filter(|line| {
                    line.contains("[delivery-pump]") && line.contains(&format!("id=\"{id}\""))
                })
                .map(|line| {
                    let attempts = line
                        .split("attempts=")
                        .nth(1)
                        .and_then(|rest| rest.split_whitespace().next())
                        .and_then(|raw| raw.parse().ok());
                    (line.to_owned(), attempts)
                })
                .collect();
            let row = engine
                .outbox(session)
                .into_iter()
                .find(|row| row.delivery_id == id);
            if let Some(row) = row
                && let Some(line) = reports
                    .into_iter()
                    .rev()
                    .find(|(_, attempts)| *attempts == Some(row.attempts))
                    .map(|(line, _)| line)
            {
                return (line, row, started.elapsed());
            }
            tokio::time::sleep(REPORT_POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("no fault diagnostic matching the durable row within {REPORT_BUDGET:?}")
    })
}

/// Every field O-10 requires must be present. A failure names the missing
/// field and nothing else: the line is the pump's own diagnostic, so echoing it
/// would print the very content the test is proving it does not contain.
fn assert_facts_only(line: &str, id: &str, attempts: i64) {
    let fields: [(&str, bool); 5] = [
        ("delivery id", line.contains(&format!("id=\"{id}\""))),
        ("kind", line.contains("kind=return_result")),
        ("attempt count", line.contains(&format!("attempts={attempts}"))),
        ("last failure reason", line.contains("reason=DELIVERY_FAILED")),
        ("waiting time", line.contains("waiting_seconds=")),
    ];
    let missing: Vec<&str> = fields
        .iter()
        .filter(|(_, present)| !present)
        .map(|(name, _)| *name)
        .collect();
    assert!(
        missing.is_empty(),
        "the fault diagnostic omits required fields: {missing:?}"
    );
}

/// A distinctive body that must never appear in any diagnostic.
const SECRET_BODY: &str = "CONTENT-MUST-NOT-LEAK-7f3a91";
/// How long to wait for a report, and why this number.
///
/// What is awaited here is the behaviour's own period, not a result that could
/// arrive sooner: the pump reports faults at most once per fault interval and
/// only on a patrol tick. That is the AGENTS.md exception "被测行为本身就是
/// 时间流逝", so the rule "give the normal path 10× headroom" for polling
/// deadlines does not apply to the period itself. The deadline is still a
/// bounded poll that returns the moment the line appears; it is never a fixed
/// sleep.
///
/// The period is the one the fixture's Engine runs (`PUMP_FAULT_INTERVAL`,
/// handed to the subprocess; production's is 30 s), not a number written here:
/// the two tests that use this poll wait for **three** fault intervals, and
/// that multiple is what each of them asserts on. Changing the fixture's
/// period moves the budget with it, so the tests can never wait for longer
/// than the period they claim to wait for.
///
/// Three periods, not one: with the generic `BUDGET` (30 s) the deadline equalled
/// the period, which passed in isolation and failed under load (the report
/// landed at the far end of its window). Three is the floor that leaves the
/// normal path real room; if this ever proves tight, the fix is a longer
/// deadline on this same poll, never a sleep elsewhere.
const REPORT_PERIODS: u32 = 3;
/// Three fault intervals, read from the fixture's period: `REPORT_PERIODS`
/// is the multiple both tests assert on, so the budget and the assertion can
/// never disagree.
const REPORT_BUDGET: Duration =
    Duration::from_millis(PUMP_FAULT_INTERVAL.as_millis() as u64 * REPORT_PERIODS as u64);
/// Each poll re-reads the captured stderr file, which costs more than a
/// prepared SQLite statement, so the interval is 100 ms rather than the 10 ms
/// used for database polls (AGENTS.md: interval follows query cost). It was
/// 500 ms when a period was 30 s; at the fixture's 1 s period that granularity
/// would have been half of what the elapsed-time assertion measures, so it
/// was scaled with the period. It is still a poll that returns as soon as the
/// line appears, never a fixed sleep.
const REPORT_POLL: Duration = Duration::from_millis(100);

/// The report arrived within the periods this test waited for. This states
/// in the test's own terms how long was waited; it does not add a bound of
/// its own, because `reported_fault` already polls inside
/// `timeout(REPORT_BUDGET, …)` and a return from it is within that budget.
/// What makes an Engine on the production 30 s period fail is the budget
/// itself: it is three of the fixture's 1 s periods, not three of 30 s, so
/// such a report never arrives inside it and the poll times out.
fn assert_within_report_periods(elapsed: Duration) {
    assert!(
        elapsed <= REPORT_BUDGET,
        "the fault report took {elapsed:?}, more than the {REPORT_PERIODS} fault intervals \
         ({REPORT_BUDGET:?}) this test waits for (PUMP_FAULT_INTERVAL = {PUMP_FAULT_INTERVAL:?})"
    );
}

async fn stuck_delivery(engine: &Engine, peers: &mut Peers, session: &str) -> rusqlite::Connection {
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_effect BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    let child_turn = peers.child.next().await;
    child_turn.finish(SECRET_BODY);
    eventually_in(engine, session, "the first failed attempt", BUDGET, || {
        engine
            .outbox(session)
            .iter()
            .any(|row| row.kind == "return_result" && row.attempts >= 1)
            .then_some(())
    })
    .await;
    probe
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @proves O-10
#[tokio::test]
async fn ten_consecutive_failures_are_exposed_as_facts_without_the_content() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("fault-attempts", MAIN).await;
    dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([])).await;
    let probe = stuck_delivery(&engine, &mut peers, &session).await;
    // Drive the attempt count to the threshold without sleeping out each
    // computed delay (the delay itself is asserted by the test above).
    for attempt in 2..=10_i64 {
        make_due(&engine, "return_result");
        eventually_in(&engine, &session, &format!("attempt {attempt}"), BUDGET, || {
            engine
                .outbox(&session)
                .iter()
                .any(|row| row.kind == "return_result" && row.attempts >= attempt)
                .then_some(())
        })
        .await;
    }
    let row = engine
        .outbox(&session)
        .into_iter()
        .find(|row| row.kind == "return_result")
        .expect("the stuck delivery");
    assert!(row.attempts >= 10, "at the fault threshold: {}", row.attempts);
    let (line, row, elapsed) = reported_fault(&engine, &session, &row.delivery_id).await;
    assert_within_report_periods(elapsed);
    assert!(
        row.attempts >= 10,
        "the report is of a delivery at the fault threshold: {}",
        row.attempts
    );
    assert_facts_only(&line, &row.delivery_id, row.attempts);
    // On failure print only the verdict, never the captured diagnostics: they
    // are exactly what must not be echoed.
    let leaked = engine.stderr().contains(SECRET_BODY);
    assert!(!leaked, "the content leaked into the Engine's diagnostics (O-10)");
    probe.execute_batch("DROP TRIGGER hold_effect").unwrap();
    engine.stop().await;
}

// @scenario delivery-backoff@c201ee2f3cf29f49
// @proves O-10
#[tokio::test]
async fn a_delivery_older_than_five_minutes_is_exposed_as_facts_without_the_content() {
    // The other trigger of O-10: waiting more than five minutes with fewer
    // than ten attempts is reported the same way. This test gets its own
    // engine so the report is the first of the pump's window.
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("fault-age", MAIN).await;
    dispatch_child(&engine, &mut peers, &session, CALL, json!([TOOL]), json!([])).await;
    let probe = stuck_delivery(&engine, &mut peers, &session).await;
    let id = engine
        .outbox(&session)
        .into_iter()
        .find(|row| row.kind == "return_result")
        .expect("the stuck delivery")
        .delivery_id;
    // Age the delivery past five minutes on the database clock, keeping it at
    // one attempt so only the age trigger applies.
    probe
        .execute(
            "UPDATE delivery_outbox SET recorded_at = unixepoch('subsec') - 301.0 WHERE delivery_id = ?1",
            [&id],
        )
        .unwrap();
    let waited: f64 = engine
        .db
        .query_row(
            "SELECT unixepoch('subsec') - recorded_at FROM delivery_outbox WHERE delivery_id = ?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(waited > 300.0, "aged past five minutes: {waited}");
    let (line, row, elapsed) = reported_fault(&engine, &session, &id).await;
    assert_within_report_periods(elapsed);
    // Only the age trigger applies here: the report is of a delivery that is
    // old, not one that has reached the attempt threshold.
    assert!(
        row.attempts < 10,
        "the age trigger, not the attempt trigger: {}",
        row.attempts
    );
    assert_facts_only(&line, &id, row.attempts);
    // The reported waiting time is the delivery's age *at the moment of the
    // report*. `recorded_at` does not move after the row was aged, so the age
    // only grows: the report's age is at least the age measured when the row
    // was aged, and at most the age the row has *now*, read after the report
    // was captured. One second of slack covers the two clocks being read on
    // either side of a second boundary.
    let reported: f64 = line
        .split("waiting_seconds=")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .expect("the waiting time")
        .parse()
        .expect("the waiting time is a number");
    let aged: f64 = engine
        .db
        .query_row(
            "SELECT unixepoch('subsec') - recorded_at FROM delivery_outbox WHERE delivery_id = ?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        reported >= waited.floor() && reported <= aged + 1.0,
        "the waiting time is the delivery's age when reported: reported {reported}, aged between {waited} and {aged}"
    );
    let leaked = engine.stderr().contains(SECRET_BODY);
    assert!(!leaked, "the content leaked into the Engine's diagnostics (O-10)");
    probe.execute_batch("DROP TRIGGER hold_effect").unwrap();
    engine.stop().await;
}
