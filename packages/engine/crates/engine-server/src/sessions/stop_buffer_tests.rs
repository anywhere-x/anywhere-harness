//! The product stop entry reads the ride-along buffer itself. Tests do not.

use std::collections::BTreeMap;
use std::future::pending;
use std::num::NonZeroU16;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use std::task::Poll;
use std::time::Duration;

use anywhere_engine_core::{AssistantMessage, Message, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::execution::{
    AdvanceTarget, ModelCommitPause, ModelExchange, PreToolFuture, PreToolRequest, RunModel, RunTools,
    ToolAuthorization, ToolCompletion, advance,
};
use anywhere_engine_runtime::run_state::{EffectiveConfig, RunIdentity, RunStateError};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, PreparedUserMessage,
        ProductSource, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use crate::message_bus::{
    BusError, BusFuture, Hint, HintReader, LiveBinding, LiveSnapshot, MessageBus, ObservationEvent,
    ObservationSubscription, PublishOutcome, Target,
    live::{LiveItem, LiveKind, LiveStats},
};
use crate::sessions::stop_loaded_run;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "stop-buffer",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

fn declaration() -> Value {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
}

fn owner_of(token: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"anywhere-engine/live-owner/v1\0");
    hash.update(token.as_bytes());
    format!("{:x}", hash.finalize())
}

struct FixedBus {
    snapshot: Option<(LiveBinding, LiveSnapshot)>,
}

fn unused<'a, T: Send + 'static>() -> BusFuture<'a, T> {
    Box::pin(async { panic!("this stop test does not use this bus method") })
}

impl MessageBus for FixedBus {
    fn subscribe<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, ObservationSubscription> { unused() }
    fn observation_snapshot<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, LiveSnapshot> { unused() }
    fn stop_snapshot<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, Option<(LiveBinding, LiveSnapshot)>> {
        let snapshot = self.snapshot.clone();
        Box::pin(async move { Ok(snapshot) })
    }
    fn publish_observation<'a>(&'a self, _: Target<'a>, _: ObservationEvent) -> BusFuture<'a, PublishOutcome> { unused() }
    fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> { unused() }
    fn publish_hint(&self, _: Hint) -> BusFuture<'_, PublishOutcome> { unused() }
    fn ready(&self) -> BusFuture<'_, bool> { Box::pin(async { Ok(true) }) }
    fn close(&self) {}
}

fn live_text(run_id: &str, step: u64, owner: &str, text: &str) -> (LiveBinding, LiveSnapshot) {
    let mut items = BTreeMap::new();
    items.insert("text".into(), LiveItem {
        key: "text".into(),
        run_id: run_id.into(),
        step,
        started_at: 1.0,
        details: LiveKind::Text {
            attempt: 1,
            text: text.into(),
            stats: LiveStats { first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: true },
        },
    });
    (
        LiveBinding { incarnation: "bus".into(), version: "binding".into(), owner: owner.into() },
        LiveSnapshot { rev: 1, items },
    )
}

struct HoldingTool {
    entered: Notify,
}

impl RunTools for HoldingTool {
    fn pre_tool<'a>(&'a self, _: PreToolRequest<'a>) -> PreToolFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            pending::<()>().await;
            Ok(None)
        })
    }

    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Default::default() }) })
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move { ToolCompletion::Result(ToolMessage::new(call, "file", ToolStatus::Completed)) })
    }
}

struct AnswerModel {
    calls: AtomicUsize,
    second_entered: Notify,
    /// `Some` keeps the second call parked so the answer stays out of the buffer.
    park_second: bool,
}

impl RunModel for AnswerModel {
    type Forwarding = ();

    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, _: &'a [Message], _: Option<()>) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.calls.fetch_add(1, Ordering::SeqCst);
            if turn == 0 {
                let mut reply = AssistantMessage::default();
                reply.content = "第一步回答".into();
                reply.reasoning = "还要读".into();
                reply.finished_reason = "tool_calls".into();
                reply.tool_calls.push(ToolCall {
                    custom: false,
                    id: "call-1".into(),
                    name: "Read".into(),
                    side_effect: true,
                    inbox_wait_only: false,
                    arguments: Default::default(),
                    title: None,
                    argument_error: String::new(),
                });
                return ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, timing: None, transport: None };
            }
            self.second_entered.notify_one();
            if self.park_second {
                pending::<()>().await;
            }
            let mut reply = AssistantMessage::default();
            reply.content = "不该从缓冲来".into();
            reply.finished_reason = "stop".into();
            ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, timing: None, transport: None }
        })
    }
}

async fn fixture() -> (tempfile::TempDir, SqliteProvider, Connection, String) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(8).unwrap()).await.unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
        [PRODUCT.product_id],
    ).unwrap();
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession { product: PRODUCT, request_id: "create", main_agent_id: "m", metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("session") };
    let config = declaration();
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "m", request_id: "initial",
        body: "read", title: None, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    (root, store, db, session)
}

fn target(session: &str) -> AdvanceTarget<'_> {
    AdvanceTarget {
        product_id: PRODUCT.product_id,
        session_id: session,
        agent_id: "m",
        proposed_run_id: "r-original",
        holder: "worker",
    }
}

async fn until_gate(
    gate: &Notify,
    mut driver: Pin<&mut impl std::future::Future<Output = Result<anywhere_engine_runtime::execution::AdvanceOutcome, PortError>>>,
) {
    let mut arrived = pin!(gate.notified());
    std::future::poll_fn(|cx| {
        if arrived.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        match driver.as_mut().poll(cx) {
            Poll::Ready(result) => panic!("advance ended before the gate: {result:?}"),
            Poll::Pending => Poll::Pending,
        }
    }).await;
}

struct GateTool {
    entered: Notify,
}

impl RunTools for GateTool {
    fn pre_tool<'a>(&'a self, _: PreToolRequest<'a>) -> PreToolFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            pending::<()>().await;
            Ok(None)
        })
    }
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Default::default() }) })
    }
    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move { ToolCompletion::Result(ToolMessage::new(call, "file", ToolStatus::Completed)) })
    }
}

// @scenario stop-before-model-persisted@b35099c0f842d985
#[tokio::test]
async fn session_stop_writes_the_buffered_answer_when_live_is_empty() {
    let (_root, store, db, session) = fixture().await;
    let entered = Notify::new();
    let model = AnswerModel { calls: AtomicUsize::new(0), second_entered: Notify::new(), park_second: false };
    let tool = GateTool { entered };
    let mut driver = pin!(advance(&store, target(&session), &model, &tool, pending()));
    until_gate(&tool.entered, driver.as_mut()).await;
    assert_eq!(db.query_row("SELECT count(*) FROM journal WHERE type = 'model.call'", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    let bus = FixedBus { snapshot: None };
    let outcome = stop_loaded_run(&store, &bus, PRODUCT, &session, "m", "r-original", "stopper").await.unwrap();
    assert!(matches!(outcome, anywhere_engine_store::store::StopOutcome::Accepted { .. }));
    let (content, reasoning, attempts, outcome, tools): (String, String, i64, String, String) = db.query_row(
        "SELECT json_extract(content, '$.message.content'),
                json_extract(content, '$.message.reasoning'),
                json_extract(content, '$.attempts'),
                json_extract(content, '$.outcome'),
                json_extract(content, '$.message.tool_calls')
         FROM journal WHERE type = 'model.call'",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).unwrap();
    assert_eq!(content, "第一步回答");
    assert_eq!(reasoning, "还要读");
    assert_eq!(attempts, 1);
    assert_eq!(outcome, "interrupted");
    assert_eq!(tools, "[]");
}

#[tokio::test]
async fn a_committed_step_does_not_override_the_current_live_answer() {
    let (_root, store, db, session) = fixture().await;
    let second = Notify::new();
    let model = SecondGate { calls: AtomicUsize::new(0), entered: second };
    let tool = ImmediateTool;
    let mut driver = pin!(advance(&store, target(&session), &model, &tool, pending()));
    until_gate(&model.entered, driver.as_mut()).await;
    let completed: String = db.query_row(
        "SELECT json_extract(content, '$.message.content') FROM journal
         WHERE type = 'model.call' AND json_extract(content, '$.outcome') = 'completed'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(completed, "第一步回答");
    let token: String = db.query_row("SELECT token FROM lease", [], |row| row.get(0)).unwrap();
    let run_id: String = db.query_row("SELECT run_id FROM view_agent WHERE agent_id = 'm'", [], |row| row.get(0)).unwrap();
    let step: i64 = db.query_row("SELECT step FROM view_agent WHERE agent_id = 'm'", [], |row| row.get(0)).unwrap();
    let bus = FixedBus {
        snapshot: Some(live_text(&run_id, step as u64 + 1, &owner_of(&token), "本步预览")),
    };
    let outcome = stop_loaded_run(&store, &bus, PRODUCT, &session, "m", &run_id, "stopper").await.unwrap();
    assert!(matches!(outcome, anywhere_engine_store::store::StopOutcome::Accepted { .. }));
    let interrupted: String = db.query_row(
        "SELECT json_extract(content, '$.message.content') FROM journal
         WHERE type = 'model.call' AND json_extract(content, '$.outcome') = 'interrupted'",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(interrupted, "本步预览");
    assert_ne!(interrupted, completed);
}

struct SecondGate {
    calls: AtomicUsize,
    entered: Notify,
}

impl RunModel for SecondGate {
    type Forwarding = ();
    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, _: &'a [Message], _: Option<()>) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.calls.fetch_add(1, Ordering::SeqCst);
            if turn == 0 {
                let mut reply = AssistantMessage::default();
                reply.content = "第一步回答".into();
                reply.finished_reason = "tool_calls".into();
                reply.tool_calls.push(ToolCall {
                    custom: false,
                    id: "call-1".into(), name: "Read".into(), side_effect: true, inbox_wait_only: false,
                    arguments: Default::default(), title: None, argument_error: String::new(),
                });
                return ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, timing: None, transport: None };
            }
            self.entered.notify_one();
            pending::<()>().await;
            unreachable!("the parked model call is dropped with the test");
        })
    }
}

// @proves C-02 C-05
#[tokio::test]
async fn a_failed_stop_keeps_the_buffered_answer_and_the_retry_writes_it_once() {
    let (_root, store, db, session) = fixture().await;
    let entered = Notify::new();
    let model = AnswerModel { calls: AtomicUsize::new(0), second_entered: Notify::new(), park_second: false };
    let tool = GateTool { entered };
    let mut driver = pin!(advance(&store, target(&session), &model, &tool, pending()));
    until_gate(&tool.entered, driver.as_mut()).await;
    assert_eq!(model_calls(&db), 0);
    db.execute_batch(
        "CREATE TRIGGER fail_stop_projection BEFORE UPDATE OF payload ON view_timeline
         WHEN NEW.kind = 'run' AND json_extract(NEW.payload, '$.outcome') = 'interrupted'
         BEGIN SELECT RAISE(ABORT, 'fixture stop projection failure'); END;",
    ).unwrap();
    let failed = stop_loaded_run(&store, &FixedBus { snapshot: None }, PRODUCT, &session, "m", "r-original", "stopper").await;
    assert!(failed.is_err(), "the injected projection failure must reject the stop");
    assert_eq!(model_calls(&db), 0, "a rejected stop writes no model.call");
    db.execute_batch("DROP TRIGGER fail_stop_projection;").unwrap();
    let outcome = stop_loaded_run(&store, &FixedBus { snapshot: None }, PRODUCT, &session, "m", "r-original", "stopper").await.unwrap();
    assert!(matches!(outcome, anywhere_engine_store::store::StopOutcome::Accepted { .. }));
    let bodies = model_bodies(&db);
    assert_eq!(bodies, vec!["第一步回答".to_owned()]);
    let again = stop_loaded_run(&store, &FixedBus { snapshot: None }, PRODUCT, &session, "m", "r-original", "stopper").await.unwrap();
    assert!(matches!(again, anywhere_engine_store::store::StopOutcome::Idle), "the accepted stop already made the agent idle");
    assert_eq!(model_bodies(&db), vec!["第一步回答".to_owned()], "the same buffered answer is not written twice");
}

fn model_calls(db: &Connection) -> i64 {
    db.query_row("SELECT count(*) FROM journal WHERE type = 'model.call'", [], |row| row.get(0)).unwrap()
}

fn model_bodies(db: &Connection) -> Vec<String> {
    let mut statement = db.prepare(
        "SELECT json_extract(content, '$.message.content') FROM journal WHERE type = 'model.call' ORDER BY seq",
    ).unwrap();
    statement.query_map([], |row| row.get(0)).unwrap().map(|row| row.unwrap()).collect()
}

fn model_facts(db: &Connection) -> Vec<(String, String, String)> {
    let mut statement = db.prepare(
        "SELECT coalesce(json_extract(content, '$.message.content'), ''),
                coalesce(json_extract(content, '$.message.reasoning'), ''),
                coalesce(json_extract(content, '$.outcome'), '')
         FROM journal WHERE type = 'model.call' ORDER BY seq",
    ).unwrap();
    statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
        .map(|row| row.unwrap()).collect()
}

const COMPLETE_ANSWER: &str = "完整回答正文";
const COMPLETE_REASONING: &str = "完整思考";
const TRUNCATED_LIVE: &str = "截断预览";

struct CompleteAnswer;

impl RunModel for CompleteAnswer {
    type Forwarding = ();

    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, _: &'a [Message], _: Option<()>) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let mut reply = AssistantMessage::default();
            reply.content = COMPLETE_ANSWER.into();
            reply.reasoning = COMPLETE_REASONING.into();
            reply.finished_reason = "tool_calls".into();
            reply.tool_calls.push(ToolCall {
                custom: false,
                id: "call-1".into(),
                name: "Read".into(),
                side_effect: true,
                inbox_wait_only: false,
                arguments: Default::default(),
                title: None,
                argument_error: String::new(),
            });
            ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, timing: None, transport: None }
        })
    }
}

struct ExecuteGate {
    entered: Notify,
}

impl RunTools for ExecuteGate {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Default::default() }) })
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.entered.notify_one();
            pending::<()>().await;
            ToolCompletion::Result(ToolMessage::new(call, "file", ToolStatus::Completed))
        })
    }
}

fn truncated_live(db: &Connection, run_id: &str) -> FixedBus {
    let token: String = db.query_row("SELECT token FROM lease", [], |row| row.get(0)).unwrap();
    let step: i64 = db.query_row("SELECT step FROM view_agent WHERE agent_id = 'm'", [], |row| row.get(0)).unwrap();
    FixedBus { snapshot: Some(live_text(run_id, step as u64 + 1, &owner_of(&token), TRUNCATED_LIVE)) }
}

async fn until_commit_gate(
    pause: &ModelCommitPause,
    driver: Pin<&mut impl std::future::Future<Output = Result<anywhere_engine_runtime::execution::AdvanceOutcome, PortError>>>,
) {
    tokio::time::timeout(Duration::from_secs(30), until_gate(pause.arrived(), driver))
        .await
        .expect("the buffered commit reaches the pre-SQL gate");
}

// @proves C-05 S-05
// The holder has staged the buffered answer and has not taken the session lock.
// A same-process stop in that window must record the buffered text, not the
// truncated live preview, and must not leave a second model.call.
#[tokio::test]
async fn same_process_stop_during_buffered_commit_writes_one_complete_interrupted_answer() {
    let (_root, store, db, session) = fixture().await;
    let pause = ModelCommitPause::arm(&session);
    let tool = ExecuteGate { entered: Notify::new() };
    let mut driver = pin!(advance(&store, target(&session), &CompleteAnswer, &tool, pending()));
    until_commit_gate(&pause, driver.as_mut()).await;
    assert_eq!(model_calls(&db), 0, "the gate is before the holder's SQL commits");
    let outcome = stop_loaded_run(
        &store, &truncated_live(&db, "r-original"), PRODUCT, &session, "m", "r-original", "stopper",
    ).await.unwrap();
    assert!(matches!(outcome, anywhere_engine_store::store::StopOutcome::Accepted { .. }));
    pause.release();
    let finished = tokio::time::timeout(Duration::from_secs(30), driver).await.expect("the holder observes the lost lease");
    assert_eq!(
        finished.unwrap_err().downcast_ref::<RunStateError>(),
        Some(&RunStateError::LeaseLost),
    );
    assert_eq!(
        model_facts(&db),
        vec![(COMPLETE_ANSWER.into(), COMPLETE_REASONING.into(), "interrupted".into())],
    );
}

// @proves C-05 S-05
// The opposite order: the holder finishes the buffered commit, then stop runs.
// The journal still has exactly one model.call, and its body is the full answer.
#[tokio::test]
async fn holder_commit_before_same_process_stop_keeps_one_complete_answer() {
    let (_root, store, db, session) = fixture().await;
    let pause = ModelCommitPause::arm(&session);
    let execute = Notify::new();
    let tool = ExecuteGate { entered: execute };
    let mut driver = pin!(advance(&store, target(&session), &CompleteAnswer, &tool, pending()));
    until_commit_gate(&pause, driver.as_mut()).await;
    pause.release();
    tokio::time::timeout(Duration::from_secs(30), until_gate(&tool.entered, driver.as_mut()))
        .await
        .expect("the tool runs only after the buffered commit");
    let outcome = stop_loaded_run(
        &store, &truncated_live(&db, "r-original"), PRODUCT, &session, "m", "r-original", "stopper",
    ).await.unwrap();
    assert!(matches!(outcome, anywhere_engine_store::store::StopOutcome::Accepted { .. }));
    assert_eq!(
        model_facts(&db),
        vec![(COMPLETE_ANSWER.into(), COMPLETE_REASONING.into(), "completed".into())],
    );
}

struct ImmediateTool;

impl RunTools for ImmediateTool {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Default::default() }) })
    }
    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move { ToolCompletion::Result(ToolMessage::new(call, "file", ToolStatus::Completed)) })
    }
}
