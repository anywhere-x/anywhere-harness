//! subagent-result-immediate-resume: a child result, a mid-run report, a user
//! message or a background-process outcome ends an Inbox wait without patrol.
//!
//! Every assertion reads durable rows or the Engine's own readiness gauge.
//! "Patrol" is observed as the scheduler's `patrol_rounds` counter on
//! `/readyz` (at most one round per second): the Run that resumes the main
//! agent must be launched by the delivery's immediate cue, so the counter must
//! not advance between the child's terminal commit and the main agent's
//! `wait.ended`. A wall-clock bound backs the counter up.
//!
//! The parent and the child talk to two separate scripted model peers, so
//! "the parent's next request" is unambiguous while both run at once.

use super::{
    delivery_engine::{BUDGET, Engine, child_id, eventually, eventually_in},
    dispatch_responses::{Responses, Turn},
};
use serde_json::{Value, json};
use std::time::Duration;

const TOOL: &str = "DispatchSubagent";
const SEND: &str = "SendParentMessage";
const WAIT: &str = "WaitMailbox";
const MAIN: &str = "m";
const CALL: &str = "call-immediate";
const CHILD_TASK: &str = "Produce the fixture result";
const CHILD_TITLE: &str = "Immediate child";
const CHILD_RESULT: &str = "Child finished the immediate fixture";
/// The scheduler patrols at most once a second. A resume that waited for
/// patrol would cost at least a full interval, so a bound well below one
/// interval separates the immediate path from the patrol path.
const IMMEDIATE_BOUND: Duration = Duration::from_millis(400);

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

    /// The main agent waits with `WaitMailbox` and dispatches with `TOOL`; the
    /// child may also be given `SendParentMessage`.
    fn config(&self, child_tools: Value) -> Value {
        json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL, WAIT]},
            "models":[self.parent.model("parent","parent-wire"), self.child.model("child","child-wire")],
            "permission":{"preset":"workspace_default"},
            "subagents":[{"name":"explore","description":"Immediate fixture",
                          "model_policy":{"model_id":"child"},"tools":child_tools}],
        })
    }
}

fn tool_output(turn: &Turn, call_id: &str) -> String {
    turn.request["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["type"] == "function_call_output" && part["call_id"] == call_id)
        .and_then(|part| part["output"].as_str())
        .unwrap_or_else(|| panic!("missing tool output for {call_id}"))
        .to_owned()
}

/// The single `kind` row of one agent, panicking if there is none or several.
fn one(engine: &Engine, session: &str, agent: &str, kind: &str) -> super::delivery_engine::Fact {
    let rows = engine.journal(session, agent);
    let mut matching = rows.iter().filter(|row| row.kind == kind);
    let row = matching
        .next()
        .unwrap_or_else(|| panic!("{agent}: missing {kind}"))
        .clone();
    assert!(matching.next().is_none(), "{agent}: more than one {kind}");
    row
}

fn kinds(engine: &Engine, session: &str, agent: &str) -> Vec<String> {
    engine
        .journal(session, agent)
        .into_iter()
        .map(|row| row.kind)
        .collect()
}

/// Database-clock time of one journal row, in seconds.
fn occurred_at(engine: &Engine, seq: i64) -> f64 {
    engine
        .db
        .query_row(
            "SELECT occurred_at FROM journal WHERE seq = ?1",
            [seq],
            |row| row.get(0),
        )
        .unwrap()
}

/// Create the session, dispatch one child and park the main agent on an Inbox
/// wait. Returns the session and the child agent id. The child's first model
/// request stays open on the child peer.
async fn parked(engine: &Engine, peers: &mut Peers, child_tools: Value) -> (String, String) {
    let session = engine.create_session("immediate", MAIN).await;
    engine
        .submit(
            &session,
            "initial",
            "Delegate the immediate fixture",
            &peers.config(child_tools),
        )
        .await;
    peers.parent.next().await.dispatch(
        CALL,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = peers.parent.next().await;
    assert_eq!(parent.request["model"], "parent-wire");
    assert!(tool_output(&parent, CALL).contains("dispatched"));
    parent.tool(
        "wait",
        WAIT,
        &json!({"wait_for":"Await child","timeout_ms":900000}),
    );
    let child = child_id(&session, CALL);
    let wait = eventually("the main agent's wait.started", BUDGET, || {
        kinds(engine, &session, MAIN)
            .iter()
            .any(|kind| kind == "wait.started")
            .then_some(())
    })
    .await;
    let _ = wait;
    let started = one(engine, &session, MAIN, "wait.started");
    assert_eq!(
        started.content["awaiting"],
        json!("inbox"),
        "the wait is an Inbox wait"
    );
    assert_eq!(
        started.content["lease_released"],
        json!(true),
        "a parked Inbox wait must release the execution right (A-06, W-04)"
    );
    assert!(
        !engine.active_lease(&session, MAIN),
        "the parked main agent holds no execution lease"
    );
    (session, child)
}

/// Wait until the main agent's Inbox wait has ended and return the ending row.
async fn wait_ended(engine: &Engine, session: &str) -> super::delivery_engine::Fact {
    eventually_in(
        engine,
        session,
        "the main agent's wait.ended",
        BUDGET,
        || {
            kinds(engine, session, MAIN)
                .iter()
                .any(|kind| kind == "wait.ended")
                .then_some(())
        },
    )
    .await;
    one(engine, session, MAIN, "wait.ended")
}

/// Start immediately after an observed patrol tick. Starting at an arbitrary
/// phase can let the next tick land between two healthy, immediate transitions.
async fn start_between_patrols(engine: &Engine) -> u64 {
    let previous = engine.patrol_rounds().await;
    tokio::time::timeout(BUDGET, async {
        loop {
            let current = engine.patrol_rounds().await;
            if current > previous {
                return current;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the scheduler completes a patrol round")
}

/// Read the patrol counter before releasing the child, release it, and return
/// the counter again once the wait has ended, with the child's terminal seq.
async fn release_child_and_measure(
    engine: &Engine,
    child_turn: Turn,
    text: &str,
    session: &str,
    child: &str,
) -> (u64, u64, super::delivery_engine::Fact, i64) {
    let before = start_between_patrols(engine).await;
    let wall = std::time::Instant::now();
    child_turn.finish(text);
    let terminal = eventually("the child's run.ended", BUDGET, || {
        kinds(engine, session, child)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let _ = terminal;
    let terminal = one(engine, session, child, "run.ended");
    let ended = wait_ended(engine, session).await;
    let elapsed = wall.elapsed();
    let after = engine.patrol_rounds().await;
    assert!(
        elapsed < IMMEDIATE_BOUND,
        "the Inbox wait ended {elapsed:?} after the child was released; the immediate path must not wait for a patrol interval ({IMMEDIATE_BOUND:?})"
    );
    let _ = elapsed;
    (before, after, ended, terminal.seq)
}

async fn assert_resumed_without_patrol(
    engine: &Engine,
    session: &str,
    before: u64,
    after: u64,
    ended: &super::delivery_engine::Fact,
    terminal_seq: i64,
) {
    assert_eq!(
        ended.content["outcome"],
        json!("resolved"),
        "the Inbox wait ends as resolved"
    );
    assert_eq!(
        after, before,
        "no scheduler patrol round ran between the child's terminal commit and the main agent's wait.ended"
    );
    let db_elapsed = occurred_at(engine, ended.seq) - occurred_at(engine, terminal_seq);
    assert!(
        db_elapsed < IMMEDIATE_BOUND.as_secs_f64(),
        "database clock: {db_elapsed:.3}s between the child's run.ended and the main agent's wait.ended"
    );
    // The tool result of the wait is written once, after the wait ends: it is
    // the first step of the resumed Run, not part of ending the wait. So the
    // journal cannot be read for it right after `wait.ended` showed up, which
    // is when the three facts above were read; that read raced the resume
    // (the `tool.ended` row, and the `input.received` that empties the inbox,
    // land a moment later). Wait for the tool result, then judge "exactly
    // once" on that same snapshot.
    let rows = eventually_in(
        engine,
        session,
        "the wait's tool result",
        BUDGET,
        || {
            let rows = engine.journal(session, MAIN);
            rows.iter()
                .any(|row| row.kind == "tool.ended" && row.content["call_id"] == "wait")
                .then_some(rows)
        },
    )
    .await;
    let tool: Vec<_> = rows
        .iter()
        .filter(|row| row.kind == "tool.ended" && row.content["call_id"] == "wait")
        .collect();
    assert_eq!(tool.len(), 1, "the wait's tool result exactly once");
    assert_eq!(tool[0].content["outcome"], json!("completed"));
    let tool = tool[0];
    assert!(terminal_seq < ended.seq && ended.seq < tool.seq);
    for kind in ["wait.started", "wait.ended"] {
        assert_eq!(
            rows.iter().filter(|row| row.kind == kind).count(),
            1,
            "{kind} exactly once"
        );
    }
    // The inbox is emptied by the resumed Run reading the result, the same
    // step that writes the tool result; it is a durable state, so wait for it
    // rather than assume the read has already happened.
    eventually_in(engine, session, "the result read out of the inbox", BUDGET, || {
        engine.inbox(session, MAIN).is_empty().then_some(())
    })
    .await;
}

// Where the immediate cue comes from. `observed_store.rs` has exactly four
// `delivery_wake.trigger()` sites; which one matters depends on the commit:
//   - `publish_run_commit`, guarded by `ends_run && is_subagent`: a subagent's
//     closing commit. This is the source for the child *result* (the test
//     below) and for the retried closing above.
//   - `commit_run_with_delivery`, unguarded: any commit that carries a tool
//     delivery. This is the source for a child *progress report* sent with
//     SendParentMessage (the quiet-report test below).
//   - `open_run_in_mode`, guarded by `FailedStart && result_delivery_queued`:
//     only a Run whose opening failed, never exercised here.
//   - `confirm_run_with_delivery`, only on an exact replay: never exercised.
// The line numbers are not repeated on purpose; `grep -n delivery_wake.trigger`
// lists all four. Read the sites before changing the pump: a control that
// disables only some of them "passes" for the wrong reason.
//
// Verified by disabling all four: the result path then resumes after the
// delivery pump's own 5 s repair interval, and the report path follows the
// scheduler's patrol instead of the cue.
// @scenario subagent-result-immediate-resume@a0caa511acd41dd2
// @proves O-05 A-06 W-04 SA-04 D-07
#[tokio::test]
async fn child_result_ends_the_wait_without_patrol_and_is_read_exactly_once() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child) = parked(&engine, &mut peers, json!([])).await;
    let child_turn = peers.child.next().await;
    assert_eq!(child_turn.request["model"], "child-wire");

    let (before, after, ended, terminal) =
        release_child_and_measure(&engine, child_turn, CHILD_RESULT, &session, &child).await;
    assert_resumed_without_patrol(&engine, &session, before, after, &ended, terminal).await;

    // The main agent resumed and read the result at its next step boundary.
    let resumed = peers.parent.next_with_timeout(BUDGET).await;
    assert_eq!(resumed.request["model"], "parent-wire");
    let wire = resumed.request["input"].to_string();
    assert!(
        wire.contains("subagent_result") && wire.contains(CHILD_RESULT) && wire.contains(&child)
    );
    resumed.finish("Parent read the child result");
    let rows = eventually("the main agent's terminal", BUDGET, || {
        kinds(&engine, &session, MAIN)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let _ = rows;
    let results: Vec<_> = engine
        .journal(&session, MAIN)
        .into_iter()
        .filter(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result")
        .collect();
    assert_eq!(results.len(), 1, "the child result is read exactly once");
    assert_eq!(results[0].content["title"], CHILD_TITLE);
    assert_eq!(
        results[0].content["request_id"],
        format!("d-{session}-{child}-{terminal}-return_result"),
        "the result's source key is the delivery id derived from the child's run.ended (SA-04, O-03)"
    );
    assert_eq!(
        one(&engine, &session, MAIN, "run.ended").content["outcome"],
        "completed"
    );
    assert!(
        engine.outbox(&session).is_empty(),
        "the result delivery is consumed"
    );
    engine.stop().await;
}

// @scenario subagent-result-immediate-resume@a0caa511acd41dd2
// @proves O-03 O-05 SA-04 W-09
#[tokio::test]
async fn a_rolled_back_terminal_commit_sends_nothing_and_the_retried_one_sends_once() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child) = parked(&engine, &mut peers, json!([])).await;
    let child_turn = peers.child.next().await;
    let run = engine
        .run_id(&session, &child)
        .expect("the child holds a Run");
    // Reject the child's closing commit as a whole: its result delivery cannot
    // be recorded, so the batch that carries the answer and `run.ended` rolls
    // back together (O-03: no half-finished closing).
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_return BEFORE INSERT ON delivery_outbox
             WHEN NEW.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the result delivery'); END;",
        )
        .unwrap();
    child_turn.finish(CHILD_RESULT);

    // The step is re-asked from the last committed point inside the same Run.
    // Until then nothing may reach the main agent: no terminal fact, no
    // delivery row, no inbox content, no ended wait.
    let re_asked = peers.child.next_with_timeout(BUDGET).await;
    assert_eq!(re_asked.request["model"], "child-wire");
    let child_rows = engine.journal(&session, &child);
    assert!(
        !child_rows.iter().any(|row| row.kind == "run.ended"),
        "the rolled-back closing left no terminal fact"
    );
    assert!(
        !child_rows.iter().any(|row| row.kind == "model.call"),
        "the rolled-back closing left no half-committed model row"
    );
    assert_eq!(
        engine.run_id(&session, &child).as_deref(),
        Some(run.as_str()),
        "the retry continues the same Run"
    );
    assert!(
        engine.outbox(&session).is_empty(),
        "the rolled-back delivery row is not left behind"
    );
    assert!(
        engine.inbox(&session, MAIN).is_empty(),
        "nothing was sent to the main agent"
    );
    assert!(
        !kinds(&engine, &session, MAIN)
            .iter()
            .any(|kind| kind == "wait.ended")
    );

    // Release the fault and answer the re-asked step: the retried closing
    // commits once and its result is delivered exactly once.
    probe.execute_batch("DROP TRIGGER hold_return").unwrap();
    drop(probe);
    let before = start_between_patrols(&engine).await;
    re_asked.finish(CHILD_RESULT);
    let terminal = eventually_in(&engine, &session, "the child's run.ended", BUDGET, || {
        kinds(&engine, &session, &child)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let _ = terminal;
    let terminal = one(&engine, &session, &child, "run.ended");
    let ended = wait_ended(&engine, &session).await;
    let after = engine.patrol_rounds().await;
    assert_eq!(ended.content["outcome"], "resolved");
    assert_eq!(
        after, before,
        "the retried result also resumes the main agent without a patrol round"
    );
    let resumed = peers.parent.next_with_timeout(BUDGET).await;
    assert!(resumed.request["input"].to_string().contains(CHILD_RESULT));
    resumed.finish("Parent read the retried result");
    let results = eventually_in(
        &engine,
        &session,
        "the result read exactly once",
        BUDGET,
        || {
            let rows: Vec<_> = engine
                .journal(&session, MAIN)
                .into_iter()
                .filter(|row| {
                    row.kind == "input.received" && row.content["kind"] == "subagent_result"
                })
                .collect();
            (rows.len() == 1).then_some(rows)
        },
    )
    .await;
    assert_eq!(
        results[0].content.pointer("/messages/0/content"),
        Some(&json!(CHILD_RESULT)),
        "the retried result carries the child's answer"
    );
    assert_eq!(
        results[0].content["request_id"],
        format!("d-{session}-{child}-{}-return_result", terminal.seq),
        "the source key is derived from the one committed terminal"
    );
    assert_eq!(
        engine
            .journal(&session, &child)
            .iter()
            .filter(|row| row.kind == "run.ended")
            .count(),
        1,
        "the child ends exactly once"
    );
    assert!(
        engine
            .outbox(&session)
            .iter()
            .all(|row| row.kind != "return_result"),
        "the retried result delivery is consumed"
    );
    engine.stop().await;
}

// @scenario subagent-result-immediate-resume@a0caa511acd41dd2
// @proves A-06 D-07 W-06
#[tokio::test]
async fn a_quiet_progress_report_ends_an_open_wait_but_does_not_wake_an_idle_agent() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, _child) = parked(&engine, &mut peers, json!([SEND])).await;
    let child_turn = peers.child.next().await;
    let before = start_between_patrols(&engine).await;
    child_turn.tool(
        "report",
        SEND,
        &json!({"title":"Progress","body":"Halfway through","wake":false}),
    );
    let ended = wait_ended(&engine, &session).await;
    let after = engine.patrol_rounds().await;
    assert_eq!(
        ended.content["outcome"], "resolved",
        "a non-waking progress report still ends an open Inbox wait (A-06, W-06)"
    );
    assert_eq!(after, before, "the open wait ended without a patrol round");
    // The resumed main agent reads the report at its next step boundary, so
    // the durable evidence of the report is the `input.received` row, not an
    // unread inbox item. Its wake flag is what the producer declared.
    let report = eventually_in(
        &engine,
        &session,
        "the progress report read by the main agent",
        BUDGET,
        || {
            let items: Vec<_> = engine
                .journal(&session, MAIN)
                .into_iter()
                .filter(|row| {
                    row.kind == "input.received" && row.content["kind"] == "subagent_message"
                })
                .collect();
            (!items.is_empty()).then_some(items)
        },
    )
    .await;
    assert_eq!(
        report[0].content.pointer("/messages/0/content"),
        Some(&json!("Halfway through")),
        "the report body is read intact"
    );
    let resumed = peers.parent.next_with_timeout(BUDGET).await;
    assert!(
        resumed.request["input"]
            .to_string()
            .contains("Halfway through")
    );
    resumed.finish("Parent noted the progress");
    eventually("the main agent idle", BUDGET, || {
        (engine.status(&session, MAIN).as_deref() == Some("idle")).then_some(())
    })
    .await;

    // Now the main agent is idle. A second quiet report must not start a Run.
    let runs_before = engine
        .journal(&session, MAIN)
        .iter()
        .filter(|row| row.kind == "run.started")
        .count();
    let child_turn = peers.child.next().await;
    child_turn.tool(
        "report-2",
        SEND,
        &json!({"title":"Progress","body":"Still working","wake":false}),
    );
    // The first report was read by the resumed Run; the second is the only
    // unread one, and it stays unread because nothing wakes the idle agent.
    eventually_in(
        &engine,
        &session,
        "the second quiet report in the inbox",
        BUDGET,
        || {
            let unread: Vec<_> = engine
                .inbox(&session, MAIN)
                .into_iter()
                .filter(|item| {
                    item["kind"] == "subagent_message" && item["body"] == "Still working"
                })
                .collect();
            (unread.len() == 1).then_some(())
        },
    )
    .await;
    // Give a wrongly issued wake ample time to start a Run before denying it.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        engine
            .journal(&session, MAIN)
            .iter()
            .filter(|row| row.kind == "run.started")
            .count(),
        runs_before,
        "a non-waking report must not wake an idle main agent (D-07)"
    );
    assert_eq!(engine.status(&session, MAIN).as_deref(), Some("idle"));
    // The final result carries the wake flag (SA-04). The main agent's last
    // execution completed normally, so D-07 lets a waking machine delivery
    // start a new Run: the control case for the two quiet reports above.
    let child_turn = peers.child.next().await;
    child_turn.finish(CHILD_RESULT);
    let results = eventually_in(
        &engine,
        &session,
        "both reports and the result read by one new Run",
        BUDGET,
        || {
            let read: Vec<_> = engine
                .journal(&session, MAIN)
                .into_iter()
                .filter(|row| {
                    row.kind == "input.received"
                        && matches!(
                            row.content["kind"].as_str(),
                            Some("subagent_message" | "subagent_result")
                        )
                })
                .collect();
            (read.len() == 3).then_some(read)
        },
    )
    .await;
    assert_eq!(
        engine
            .journal(&session, MAIN)
            .iter()
            .filter(|row| row.kind == "run.started")
            .count(),
        runs_before + 1,
        "the waking result starts exactly one new Run on the idle main agent (D-07)"
    );
    assert_eq!(
        results
            .iter()
            .filter(|row| row.content["kind"] == "subagent_message")
            .count(),
        2
    );
    assert_eq!(
        results
            .iter()
            .filter(|row| row.content["kind"] == "subagent_result")
            .count(),
        1
    );
    peers
        .parent
        .next_with_timeout(BUDGET)
        .await
        .finish("Parent read everything");
    engine.stop().await;
}

// @scenario subagent-result-immediate-resume@a0caa511acd41dd2
// @proves D-07 S-06
#[tokio::test]
async fn a_late_result_after_the_main_agent_is_stopped_does_not_restart_it() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, _child) = parked(&engine, &mut peers, json!([])).await;
    let child_turn = peers.child.next().await;
    let run = engine
        .run_id(&session, MAIN)
        .expect("the parked main agent still has its Run");
    let receipt = engine.stop_run(&session, &run).await;
    assert_eq!(receipt, json!({"status":"accepted","run_id":run}));
    let ended = eventually("the main agent's interrupted terminal", BUDGET, || {
        kinds(&engine, &session, MAIN)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let _ = ended;
    let terminal = one(&engine, &session, MAIN, "run.ended");
    assert_eq!(terminal.content["outcome"], "interrupted");
    let cancelled = engine
        .journal(&session, MAIN)
        .into_iter()
        .find(|row| row.kind == "wait.ended")
        .expect("stopping the parked main agent ends its wait");
    assert_eq!(cancelled.content["outcome"], "cancelled");
    assert!(!engine.active_lease(&session, MAIN));

    let runs_before = engine
        .journal(&session, MAIN)
        .iter()
        .filter(|row| row.kind == "run.started")
        .count();
    child_turn.finish(CHILD_RESULT);
    eventually_in(
        &engine,
        &session,
        "the late result in the inbox",
        BUDGET,
        || {
            (engine
                .inbox(&session, MAIN)
                .iter()
                .any(|item| item["kind"] == "subagent_result"))
            .then_some(())
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        engine
            .journal(&session, MAIN)
            .iter()
            .filter(|row| row.kind == "run.started")
            .count(),
        runs_before,
        "a late child result must not restart a stopped main agent (D-07)"
    );
    assert_eq!(engine.status(&session, MAIN).as_deref(), Some("idle"));
    assert!(
        !engine
            .journal(&session, MAIN)
            .iter()
            .any(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result"),
        "the result stays unread until the next user message"
    );
    engine.stop().await;
}

// @scenario subagent-result-immediate-resume@a0caa511acd41dd2
// @proves O-05 P-02 W-06
#[tokio::test]
async fn a_delivery_whose_effect_failed_is_retried_by_patrol_and_applies_once() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child) = parked(&engine, &mut peers, json!([])).await;
    let child_turn = peers.child.next().await;
    // Reject the delivery's own effect (deleting the outbox row), so the
    // immediate attempt fails and only the periodic repair can deliver.
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_effect BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    child_turn.finish(CHILD_RESULT);
    eventually("the child's run.ended", BUDGET, || {
        kinds(&engine, &session, &child)
            .iter()
            .any(|kind| kind == "run.ended")
            .then_some(())
    })
    .await;
    let failed = eventually_in(
        &engine,
        &session,
        "the failed delivery attempt",
        BUDGET,
        || {
            engine
                .outbox(&session)
                .into_iter()
                .find(|row| row.kind == "return_result" && row.attempts >= 1)
        },
    )
    .await;
    assert_eq!(failed.last_failure.as_deref(), Some("DELIVERY_FAILED"));
    assert!(
        engine.inbox(&session, MAIN).is_empty(),
        "a failed effect leaves nothing in the inbox"
    );
    assert!(
        !kinds(&engine, &session, MAIN)
            .iter()
            .any(|kind| kind == "wait.ended")
    );
    probe.execute_batch("DROP TRIGGER hold_effect").unwrap();
    drop(probe);
    // The row is under exponential backoff; make it due now so the next patrol
    // round picks it up instead of sleeping out the interval.
    let probe = engine.probe();
    probe
        .execute(
            "UPDATE delivery_outbox SET next_attempt_at = unixepoch('subsec') WHERE kind = 'return_result'",
            [],
        )
        .unwrap();
    drop(probe);
    // The immediate attempt already failed, so this delivery can only arrive
    // through the periodic repair path (O-05: patrol is the fallback after a
    // failed apply). The scheduler's agent-patrol counter is a different timer
    // from the delivery repair, so it is not evidence either way and is not
    // asserted; the facts are that the repair lands and applies once.
    let ended = wait_ended(&engine, &session).await;
    assert_eq!(ended.content["outcome"], "resolved");
    let resumed = peers.parent.next_with_timeout(BUDGET).await;
    resumed.finish("Parent read the repaired result");
    let results = engine
        .journal(&session, MAIN)
        .into_iter()
        .filter(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result")
        .count();
    assert_eq!(results, 1, "the repaired delivery applies exactly once");
    assert!(engine.outbox(&session).is_empty());
    engine.stop().await;
}
