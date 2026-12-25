//! delivery-crash-points: the two crash points around a delivery's effect, and
//! the archive precondition.
//!
//!   1. Crash after the effect committed: the delivery row is gone and the
//!      target row is written; a restart must not deliver it again.
//!   2. Crash before the effect: nobody touched it; after the claim expires it
//!      is delivered again, and the source key makes that exactly once.
//!   3. A session with a delivery that has not taken effect cannot be archived.
//!
//! A crash is a SIGKILL of the Engine process between two durable facts; no
//! sleep is used to pick a crash point. The facts decide the point: "effect
//! committed" is observed as the outbox row gone and the inbox row present.

use super::{
    delivery_engine::{BUDGET, Engine, eventually_in},
    dispatch_responses::Responses,
};
use serde_json::{Value, json};
use std::time::Duration;

const TOOL: &str = "DispatchSubagent";
const MAIN: &str = "m";
const CALL: &str = "call-crash";
const CHILD_TASK: &str = "Produce the crash fixture result";
const CHILD_TITLE: &str = "Crash child";
const CHILD_RESULT: &str = "Child finished the crash fixture";
/// The claim window is "current time + 30 seconds" (O-06).
const CLAIM_WINDOW_S: f64 = 30.0;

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

    fn config(&self) -> Value {
        json!({
            "agent":{"model_policy":{"model_id":"parent"},"tools":[TOOL]},
            "models":[self.parent.model("parent","parent-wire"), self.child.model("child","child-wire")],
            "permission":{"preset":"workspace_default"},
            "subagents":[{"name":"explore","description":"Crash fixture",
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

fn results(engine: &Engine, session: &str) -> usize {
    engine
        .inbox(session, MAIN)
        .iter()
        .filter(|item| item["kind"] == "subagent_result")
        .count()
}

/// Dispatch one child. Returns the session id and the child's open model turn.
async fn dispatch(engine: &Engine, peers: &mut Peers) -> (String, super::dispatch_responses::Turn) {
    let session = engine.create_session("crash", MAIN).await;
    engine
        .submit(&session, "initial", "Delegate the crash fixture", &peers.config())
        .await;
    peers.parent.next().await.dispatch(
        CALL,
        &json!({"template":"explore","task_title":CHILD_TITLE,"task":CHILD_TASK}),
    );
    let parent = peers.parent.next().await;
    assert!(tool_output(&parent, CALL).contains("dispatched"));
    let child = peers.child.next().await;
    assert_eq!(child.request["model"], "child-wire");
    (session, child)
}

/// Reject the result delivery's effect (deleting its outbox row) until dropped.
fn hold_result_effect(engine: &Engine) -> rusqlite::Connection {
    let probe = engine.probe();
    probe
        .execute_batch(
            "CREATE TRIGGER hold_result BEFORE DELETE ON delivery_outbox
             WHEN OLD.kind = 'return_result'
             BEGIN SELECT RAISE(ABORT, 'fixture holds the delivery effect'); END;",
        )
        .unwrap();
    probe
}

// @scenario delivery-crash-points@c65cf428a73925a5
// @proves O-03 O-06
#[tokio::test]
async fn a_crash_after_the_effect_committed_does_not_deliver_again_after_restart() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child_turn) = dispatch(&engine, &mut peers).await;
    child_turn.finish(CHILD_RESULT);
    // The effect committed: the outbox row is gone and the inbox row exists.
    eventually_in(&engine, &session, "the result delivered", BUDGET, || {
        (engine.outbox(&session).is_empty() && results(&engine, &session) == 1).then_some(())
    })
    .await;
    // Crash now: after the commit, before anything else. Keep the parent idle
    // so the result stays unread across the restart.
    let crashed = engine.crash().await;
    {
        let db = crashed.db();
        let still_one: i64 = db
            .query_row(
                "SELECT count(*) FROM inbox WHERE session_id=?1 AND kind='subagent_result'",
                [&session],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(still_one, 1, "the committed effect survives the crash");
        let gone: i64 = db
            .query_row(
                "SELECT count(*) FROM delivery_outbox WHERE session_id=?1",
                [&session],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(gone, 0, "the delivery row is gone with the commit");
    }
    let engine = crashed.restart().await;
    // The successor runs its startup repair; nothing may be delivered a second
    // time. Give repair ample time, then read the durable count.
    let _ = engine.patrol_rounds().await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(results(&engine, &session), 1, "no second result after the restart (O-03)");
    assert!(engine.outbox(&session).is_empty());
    engine.stop().await;
}

// @scenario delivery-crash-points@c65cf428a73925a5
// @proves O-06 O-03
#[tokio::test]
async fn a_crash_before_the_effect_delivers_exactly_once_after_the_claim_expires() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child_turn) = dispatch(&engine, &mut peers).await;
    let probe = hold_result_effect(&engine);
    child_turn.finish(CHILD_RESULT);
    eventually_in(&engine, &session, "the delivery pending", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "return_result" && row.attempts >= 1)
            .then_some(())
    })
    .await;
    // Nobody has taken effect. Release the fault *before* crashing: a trigger
    // lives in the database file, so it would survive the crash and keep
    // rejecting the effect on the successor. Then stand in for the crashed
    // node by leaving its claim in place.
    probe
        .execute_batch(&format!(
            "DROP TRIGGER hold_result;
             UPDATE delivery_outbox SET claim_token='crashed-node',
                 claim_until = unixepoch('subsec') + {CLAIM_WINDOW_S}
             WHERE kind='return_result'"
        ))
        .unwrap();
    drop(probe);
    let crashed = engine.crash().await;
    {
        let db = crashed.db();
        assert_eq!(results_from(&db, &session), 0, "no result before the crash");
        let pending: i64 = db
            .query_row(
                "SELECT count(*) FROM delivery_outbox WHERE session_id=?1 AND kind='return_result'",
                [&session],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(pending, 1, "the delivery is still in the outbox");
    }
    let engine = crashed.restart().await;
    // The claim is still inside its 30 second window: the successor must leave
    // the row alone, exactly as another node would.
    let _ = engine.patrol_rounds().await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(results(&engine, &session), 0, "a live claim keeps the successor out (O-06)");
    // The claim window passes.
    engine
        .probe()
        .execute_batch(&format!(
            "UPDATE delivery_outbox SET claim_until = unixepoch('subsec') - 0.001 WHERE kind='return_result'"
        ))
        .unwrap();
    eventually_in(&engine, &session, "the re-delivered result", BUDGET, || {
        (results(&engine, &session) == 1).then_some(())
    })
    .await;
    // The effect applies once and the row is gone.
    eventually_in(&engine, &session, "the delivery consumed", BUDGET, || {
        engine.outbox(&session).is_empty().then_some(())
    })
    .await;
    assert_eq!(results(&engine, &session), 1, "exactly once (O-03 source key)");
    engine.stop().await;
}

fn results_from(db: &rusqlite::Connection, session: &str) -> i64 {
    db.query_row(
        "SELECT count(*) FROM inbox WHERE session_id=?1 AND kind='subagent_result'",
        [session],
        |r| r.get(0),
    )
    .unwrap()
}

// @scenario delivery-crash-points@c65cf428a73925a5
// @proves AR-12
#[tokio::test]
async fn a_session_with_an_untaken_delivery_cannot_be_archived() {
    let engine = Engine::start().await;
    let mut peers = Peers::start().await;
    let (session, child_turn) = dispatch(&engine, &mut peers).await;
    // Keep the result delivery in the outbox, not yet taken effect.
    let probe = hold_result_effect(&engine);
    child_turn.finish(CHILD_RESULT);
    eventually_in(&engine, &session, "the delivery pending", BUDGET, || {
        engine
            .outbox(&session)
            .iter()
            .any(|row| row.kind == "return_result")
            .then_some(())
    })
    .await;
    // A result delivery is in flight: archive is refused (AR-12). The main
    // agent is idle and holds no block, so the only thing in the way is the
    // delivery — the precondition AR-12 adds on top of the activity check.
    let (status, body) = engine.archive(&session, "archive-inflight").await;
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], json!("ARCHIVE_BLOCKED"), "{body}");
    assert_eq!(body["error"]["details"]["activity"], json!("idle"), "{body}");
    assert_eq!(body["error"]["details"]["pending_block_count"], json!(0), "{body}");
    assert_eq!(body["error"]["details"]["queued_input_count"], json!(0), "{body}");
    assert!(
        engine.outbox(&session).iter().any(|row| row.kind == "return_result"),
        "the refusal leaves the delivery in place for the pump"
    );
    // The session is intact.
    let blocks: i64 = engine
        .db
        .query_row(
            "SELECT count(*) FROM archive_block WHERE session_id=?1",
            [&session],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(blocks, 0, "a refused archive packs nothing");
    probe.execute_batch("DROP TRIGGER hold_result").unwrap();
    drop(probe);
    engine.stop().await;
}
