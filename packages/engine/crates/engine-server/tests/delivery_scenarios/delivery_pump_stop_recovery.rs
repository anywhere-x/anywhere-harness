//! delivery-pump-stop-recovery: the main agent's stop leaves the child alone,
//! the child's result reaches the stopped main agent exactly once without
//! waking it, an explicit single-child stop is timely, and a dispatch whose
//! immediate cue was lost is repaired by patrol exactly once.
//!
//! The "lost cue" step is produced without touching production code: the
//! delivery's effect is refused by a trigger, so the dispatch fact and the
//! delivery row both stay in the database. That is the same durable state a
//! crashed committer leaves behind (O-05: the delivery row is already written;
//! patrol delivers it). Releasing the fault lets the pump's periodic repair
//! take it, and the child is created and receive its task exactly once.

use super::{
    delivery_engine::{BUDGET, Engine, PUMP_PATROL_INTERVAL, child_id, eventually_in},
    dispatch_responses::Responses,
};
use serde_json::{Value, json};
use std::time::Duration;

const TOOL: &str = "DispatchSubagent";
const WAIT: &str = "WaitMailbox";
const MAIN: &str = "m";
const CHILD_TASK: &str = "Produce the stop-recovery fixture result";
const CHILD_TITLE: &str = "Stop-recovery child";
const CHILD_RESULT: &str = "Child finished the stop-recovery fixture";
/// The delivery pump repairs the outbox on its own cadence, once per patrol
/// interval (production: 5 s; this fixture's Engine runs
/// `PUMP_PATROL_INTERVAL`, see `delivery_engine`), and only for a row whose
/// `next_attempt_at` has passed: the first failed attempt puts the row two
/// seconds back (O-07, `1 << attempts`), and every failed attempt after it
/// doubles that. So the repair of a row that failed once waits for one backoff
/// delay plus at most one patrol tick. With production's 5 s tick the tick
/// dominated; with the fixture's 250 ms tick the backoff delay does, and a
/// budget derived from the tick alone would have timed out before the row was
/// due. The budget is therefore three times that bound: time passing is the
/// behaviour under test, and the budget is read from the periods themselves
/// so it cannot disagree with them.
const REPAIR_PERIODS: u64 = 3;
/// The first backoff delay of a failed delivery, as O-07 computes it.
const FIRST_BACKOFF_DELAY: Duration = Duration::from_secs(2);
/// `Duration` addition is not a `const fn`; the periods are summed as milliseconds.
const REPAIR_BUDGET: Duration =
    Duration::from_millis((FIRST_BACKOFF_DELAY.as_millis() + PUMP_PATROL_INTERVAL.as_millis()) as u64 * REPAIR_PERIODS);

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

    fn config(&self, parent_tools: Value) -> Value {
        json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":parent_tools},
            "models":[self.parent.model("parent","parent-wire"), self.child.model("child","child-wire")],
            "permission":{"preset":"workspace_default"},
            "subagents":[{"name":"explore","description":"Stop-recovery fixture",
                          "model_policy":{"model_id":"child"}}],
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

fn results(engine: &Engine, session: &str) -> usize {
    engine
        .inbox(session, MAIN)
        .iter()
        .filter(|item| item["kind"] == "subagent_result")
        .count()
}

/// Dispatch one child, answer the dispatch call, and park the main agent on an
/// Inbox wait so it is genuinely waiting for the child's result (the scenario's
/// precondition). Returns the session, the child id and the child's open model
/// turn. The parked main agent has released its lease (W-04), so it is stopped
/// through its still-recorded Run.
async fn dispatch(
    engine: &Engine,
    peers: &mut Peers,
) -> (String, String, super::dispatch_responses::Turn) {
    let session = engine.create_session("stop-recovery", MAIN).await;
    engine
        .submit(&session, "initial", "Delegate the stop-recovery fixture", &peers.config(json!([TOOL, WAIT])))
        .await;
    let call = "call-stop-recovery";
    peers.parent.next().await.dispatch(
        call,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = peers.parent.next().await;
    assert!(tool_output(&parent, call).contains("dispatched"));
    parent.tool("wait", WAIT, &json!({"wait_for":"Await child","timeout_ms":900000}));
    eventually_in(engine, &session, "the main agent's wait.started", BUDGET, || {
        kinds(engine, &session, MAIN).iter().any(|kind| kind == "wait.started").then_some(())
    })
    .await;
    let child_turn = peers.child.next().await;
    assert_eq!(child_turn.request["model"], "child-wire");
    let child = child_id(&session, call);
    (session, child, child_turn)
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @proves S-06 SA-04 D-07
#[tokio::test]
async fn stopping_the_main_agent_leaves_the_child_running_and_its_result_arrives_once_unread() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child, child_turn) = dispatch(&engine, &mut peers).await;
    // The child holds its own execution right while the main agent is parked.
    let child_run = engine.run_id(&session, &child).expect("the child runs");
    assert!(engine.active_lease(&session, &child));
    // The parked main agent has released its lease but still owns its Run.
    assert!(!engine.active_lease(&session, MAIN), "a parked wait holds no lease (W-04)");
    let parent_run = engine.run_id(&session, MAIN).expect("the parked main agent still has its Run");
    let receipt = engine.stop_run(&session, &parent_run).await;
    assert_eq!(receipt, json!({"status":"accepted","run_id":parent_run}));
    eventually_in(&engine, &session, "the main agent interrupted", BUDGET, || {
        kinds(&engine, &session, MAIN).iter().any(|kind| kind == "run.ended").then_some(())
    })
    .await;
    let terminal = engine
        .journal(&session, MAIN)
        .into_iter()
        .find(|row| row.kind == "run.ended")
        .expect("the stop wrote a terminal");
    assert_eq!(terminal.content["outcome"], "interrupted");

    // S-06: the main agent's stop writes no child stop delivery and does not
    // take the child's execution right.
    assert!(
        engine.outbox(&session).iter().all(|row| row.kind != "stop_subagent"),
        "stopping the main agent must not queue a child stop"
    );
    assert_eq!(engine.run_id(&session, &child).as_deref(), Some(child_run.as_str()), "the child keeps its Run");
    assert!(engine.active_lease(&session, &child), "the child keeps its execution right");
    assert_eq!(
        kinds(&engine, &session, &child).iter().any(|kind| kind == "run.ended"),
        false,
        "the child was not ended"
    );

    // The child completes normally and its result reaches the main agent once.
    child_turn.finish(CHILD_RESULT);
    eventually_in(&engine, &session, "the child's result in the inbox", BUDGET, || {
        (results(&engine, &session) == 1).then_some(())
    })
    .await;
    assert_eq!(count(&engine, &session, &child, "run.ended"), 1);
    let item = &engine.inbox(&session, MAIN)[0];
    assert_eq!(item["title"], CHILD_TITLE);
    assert_eq!(item["body"], CHILD_RESULT);

    // D-07: an interrupted main agent is not woken by a machine delivery. The
    // result stays unread; give a wrongly issued wake ample time first.
    let runs_before = count(&engine, &session, MAIN, "run.started");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(count(&engine, &session, MAIN, "run.started"), runs_before, "the result did not restart the stopped main agent");
    assert_eq!(engine.status(&session, MAIN).as_deref(), Some("idle"));
    assert!(
        !engine
            .journal(&session, MAIN)
            .iter()
            .any(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result"),
        "the result is unread until the next user message"
    );

    // The next user message starts a new Run and reads the result.
    engine
        .submit(&session, "after-stop", "Continue with the child's result", &peers.config(json!([TOOL, WAIT])))
        .await;
    let next = peers.parent.next_with_timeout(BUDGET).await;
    assert_eq!(next.request["model"], "parent-wire");
    assert!(
        next.request["input"].to_string().contains(CHILD_RESULT),
        "the new Run reads the waiting result"
    );
    next.finish("Parent read the result");
    eventually_in(&engine, &session, "the result read exactly once", BUDGET, || {
        let read: Vec<_> = engine
            .journal(&session, MAIN)
            .into_iter()
            .filter(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result")
            .collect();
        (read.len() == 1).then_some(())
    })
    .await;
    assert_eq!(count(&engine, &session, MAIN, "run.started"), runs_before + 1, "exactly one new Run");
    engine.stop().await;
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @proves S-06 SA-04 D-07 O-04
#[tokio::test]
async fn an_explicit_single_child_stop_after_the_main_agent_is_stopped_is_timely_and_returns_once() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child, child_turn) = dispatch(&engine, &mut peers).await;
    let parent_run = engine.run_id(&session, MAIN).expect("the parked main agent still has its Run");
    engine.stop_run(&session, &parent_run).await;
    eventually_in(&engine, &session, "the main agent interrupted", BUDGET, || {
        kinds(&engine, &session, MAIN).iter().any(|kind| kind == "run.ended").then_some(())
    })
    .await;

    // The product stops the one child explicitly; a repeated request is the
    // same request.
    let accepted = (reqwest::StatusCode::OK, json!({"status":"stopping","agent_id":child}));
    assert_eq!(engine.stop_subagent(&session, &child).await, accepted);
    assert_eq!(engine.stop_subagent(&session, &child).await, accepted);
    // Timeliness is measured from the accepted stop until the child is done.
    let started = std::time::Instant::now();
    tokio::time::timeout(BUDGET, child_turn.reply.closed())
        .await
        .expect("the stop cancels the child's open model call");
    drop(child_turn);
    eventually_in(&engine, &session, "the child stopped", BUDGET, || {
        (kinds(&engine, &session, &child).iter().any(|kind| kind == "run.ended")
            && !engine.active_lease(&session, &child))
            .then_some(())
    })
    .await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(2_000),
        "an explicit single-child stop is timely: {elapsed:?}"
    );
    let terminal = engine
        .journal(&session, &child)
        .into_iter()
        .find(|row| row.kind == "run.ended")
        .expect("one terminal");
    assert_eq!(terminal.content["outcome"], "interrupted");
    assert_eq!(terminal.content["stop_reason"]["kind"], "user_stopped");
    eventually_in(&engine, &session, "the stop delivery consumed", BUDGET, || {
        (engine.outbox(&session).is_empty()).then_some(())
    })
    .await;

    // The stopped child's result still returns exactly once, and the
    // interrupted main agent is still not woken by it.
    eventually_in(&engine, &session, "the stopped child's one result", BUDGET, || {
        (results(&engine, &session) == 1).then_some(())
    })
    .await;
    let runs_before = count(&engine, &session, MAIN, "run.started");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(count(&engine, &session, MAIN, "run.started"), runs_before);
    assert_eq!(engine.status(&session, MAIN).as_deref(), Some("idle"));
    assert_eq!(count(&engine, &session, &child, "run.ended"), 1, "one terminal, no second from the repeat");
    engine.stop().await;
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @proves O-05 W-09 P-02 SA-02
#[tokio::test]
async fn a_dispatch_whose_immediate_cue_was_lost_is_repaired_by_patrol_exactly_once() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let session = engine.create_session("lost-cue", MAIN).await;
    engine
        .submit(&session, "initial", "Delegate with a lost cue", &peers.config(json!([TOOL])))
        .await;
    // Refuse the child-creation delivery's effect: the dispatch fact commits
    // and its delivery row stays, exactly as when the cue is lost (O-05).
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_create BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'create_subagent'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    let call = "call-lost-cue";
    peers.parent.next().await.dispatch(
        call,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = peers.parent.next().await;
    assert!(tool_output(&parent, call).contains("dispatched"), "the dispatch tool returned");
    let child = child_id(&session, call);

    // The dispatch fact and the delivery row are both durable; the child is
    // registered as dispatched but not yet created.
    eventually_in(&engine, &session, "the create delivery pending", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "create_subagent" && row.attempts >= 1)
            .then_some(())
    })
    .await;
    assert!(
        !kinds(&engine, &session, &child).iter().any(|kind| kind == "session.created"),
        "the child is not created while the cue is lost"
    );

    // Release the fault: the pump's periodic repair delivers it, once.
    probe.execute_batch("DROP TRIGGER hold_create").unwrap();
    drop(probe);
    let child_turn = tokio::time::timeout(REPAIR_BUDGET, peers.child.next_with_timeout(REPAIR_BUDGET)).await;
    let child_turn = child_turn.expect("patrol repaired the lost delivery within its interval");
    assert_eq!(child_turn.request["model"], "child-wire");
    assert!(
        child_turn.request["input"].to_string().contains(CHILD_TASK),
        "the repaired delivery carries the task"
    );
    eventually_in(&engine, &session, "the delivery consumed", BUDGET, || {
        engine.outbox(&session).is_empty().then_some(())
    })
    .await;
    assert_eq!(
        count(&engine, &session, &child, "session.created"),
        1,
        "the child is created exactly once (no duplicate from repair)"
    );
    // Exactly one creation delivery was ever recorded for this dispatch.
    let creates = engine
        .db
        .query_row(
            "SELECT count(*) FROM journal WHERE session_id=?1 AND agent_id=?2 AND type='session.created'",
            [&session, &child],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(creates, 1);

    // W-09: the pump did not wait for the child's Run. The parent's dispatch
    // call had already returned before the child's first model request.
    let dispatch_end = engine
        .journal(&session, MAIN)
        .into_iter()
        .find(|row| row.kind == "tool.ended" && row.content["call_id"] == call)
        .expect("the dispatch call ended");
    let child_started = engine
        .journal(&session, &child)
        .into_iter()
        .find(|row| row.kind == "run.started")
        .expect("the child started");
    assert!(dispatch_end.seq < child_started.seq, "the dispatch returned before the child ran");
    parent.finish("Dispatched with a lost cue");
    child_turn.finish(CHILD_RESULT);
    // The result wakes the (completed) main agent, which reads it once. The
    // durable evidence of "delivered" is that read, not an unread inbox item.
    eventually_in(&engine, &session, "the child's result read exactly once", BUDGET, || {
        let read: Vec<_> = engine
            .journal(&session, MAIN)
            .into_iter()
            .filter(|row| row.kind == "input.received" && row.content["kind"] == "subagent_result")
            .collect();
        (read.len() == 1).then_some(())
    })
    .await;
    assert!(engine.outbox(&session).is_empty());
    engine.stop().await;
}
