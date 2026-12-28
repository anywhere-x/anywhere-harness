use std::{future, num::NonZeroU16, path::PathBuf, sync::atomic::{AtomicUsize, Ordering}, time::Duration};

use anywhere_engine_core::{AssistantMessage, Fields, Message, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus, Value as CoreValue};
use anywhere_engine_runtime::{
    execution::{AdvanceOutcome, AdvanceTarget, ApprovedTool, ApprovedToolAuthorization, DispatchFence, ModelExchange, RunModel, RunTools, Terminal, ToolAuthorization, ToolCompletion, ToolSuspension, advance},
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{ApprovalAnswer, ApprovalReviewer, ApprovedAction, BlockPatrolKind, BlockResolution,
        BlockTarget, BlockingStore, CreateSessionWithBackground, CreationBackground, ExternalWaitBlock,
        LeaseStatus, LeaseStore, NewSession,
        PreparedUserMessage, ProductSource, ScheduledAdmissionStore, SessionAdmission, StopAgent,
        StopOutcome, StopStore, ToolState, WaitAnswer, WakeStore, observe::ObserveStore},
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use tokio::time::timeout;

const AGENT: &str = "assistant";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "blocking-fixture", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_config(fixture_config("original")).await
    }

    async fn with_config(config: Map<String, Value>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        Connection::open(&path).unwrap().execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, 'fixture', 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session) = store.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("new session should be created") };
        let fixture = Self { _directory: directory, path, session };
        fixture.send_config(&store, "first", "start", &config).await;
        fixture
    }

    async fn send(&self, request_id: &str, body: &str, workspace: &str) {
        let store = self.provider().await;
        self.send_config(&store, request_id, body, &fixture_config(workspace)).await;
    }

    async fn send_config(&self, store: &SqliteProvider, request_id: &str, body: &str, config: &Map<String, Value>) {
        store.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &self.session, agent_id: AGENT, request_id, body,
            title: None, config: &pending_config(config), metadata: None,
        }).await.unwrap();
    }

    fn rebind_current_projection(&self, binding: &str) {
        Connection::open(&self.path).unwrap().execute(
            "UPDATE view_agent SET config = ?1 WHERE session_id = ?2 AND agent_id = ?3",
            params![Value::Object(fixture_config(binding)).to_string(), self.session, AGENT],
        ).unwrap();
    }

    async fn provider(&self) -> SqliteProvider {
        SqliteProvider::open(&self.path, NonZeroU16::new(8).unwrap()).await.unwrap()
    }

    fn advance_target<'a>(&'a self, name: &'a str) -> AdvanceTarget<'a> {
        AdvanceTarget { product_id: PRODUCT.product_id, session_id: &self.session, agent_id: AGENT, proposed_run_id: name, holder: name }
    }

    fn block_target<'a>(&'a self, block_id: &'a str) -> BlockTarget<'a> {
        BlockTarget { product: PRODUCT, session_id: &self.session, agent_id: AGENT, block_id }
    }

    fn stop_target(&self) -> StopAgent<'_> {
        StopAgent { product: PRODUCT, session_id: &self.session, agent_id: AGENT, holder: "stop" }
    }

    fn facts(&self) -> Vec<(String, Option<i64>, Value)> {
        Connection::open(&self.path).unwrap().prepare(
            "SELECT type, step, content FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        ).unwrap().query_map(params![self.session, AGENT], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?))
        }).unwrap().map(|row| {
            let (kind, step, content) = row.unwrap();
            (kind, step, serde_json::from_str(&content).unwrap())
        }).collect()
    }

    fn block_id(&self, kind: &str) -> String {
        let facts = self.facts();
        let rows: Vec<_> = facts.iter().filter(|row| row.0 == kind).collect();
        let [row] = rows.as_slice() else { panic!("expected one {kind}") };
        row.2["block_id"].as_str().unwrap().to_owned()
    }
}

fn fixture_config(binding: &str) -> Map<String, Value> {
    Map::from_iter([
        ("workspace".into(), json!(binding)),
        ("devices".into(), json!({"list": [
            {"id": "device-1", "type": "local", "root": "/fixture/root", "binding_id": binding},
        ]})),
    ])
}

struct Model {
    calls: AtomicUsize,
    proposals: Vec<ToolCall>,
    result: String,
    expected_inputs: Vec<&'static str>,
}

impl RunModel for Model {
    type Forwarding = ();

    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, context: &'a [Message], _: Option<()>) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.calls.fetch_add(1, Ordering::SeqCst);
            let reply = match turn {
                0 => AssistantMessage { tool_calls: self.proposals.clone(), ..AssistantMessage::default() },
                1 => {
                    let tool = context.iter().find_map(|message| match message {
                        Message::Tool(tool) if tool.tool_call_id == "blocked" => Some(tool),
                        _ => None,
                    }).expect("the continued step must supply the blocked tool's exactly declared result");
                    assert_eq!(tool.content, self.result);
                    let inputs: Vec<&str> = context.iter().filter_map(|message| match message {
                        Message::User(message) => Some(message.content.as_str()),
                        _ => None,
                    }).collect();
                    assert_eq!(inputs, self.expected_inputs);
                    AssistantMessage { content: "done".into(), ..AssistantMessage::default() }
                }
                _ => panic!("unexpected model call"),
            };
            ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, transport: None, timing: None }
        })
    }
}

fn call(id: &str, name: &str) -> ToolCall {
    ToolCall {
        id: id.into(), name: name.into(), side_effect: true,
        // The fixture stands in for the tool declaration, which marks an inbox wait.
        inbox_wait_only: name == "WaitMailbox",
        arguments: Fields::from([("path".into(), CoreValue::String("original".into()))]),
        ..ToolCall::default()
    }
}

struct Tools {
    preparations: AtomicUsize,
    executions: AtomicUsize,
    revoke: bool,
    external_wait: bool,
    sibling: Option<(tokio::sync::Notify, tokio::sync::Notify)>,
    sibling_preparation: Option<(tokio::sync::Notify, tokio::sync::Notify)>,
    revalidation: Option<(tokio::sync::Notify, tokio::sync::Notify)>,
    fence_check: Option<(SqliteProvider, String)>,
}

impl Tools {
    fn new(external_wait: bool, revoke: bool) -> Self {
        Self {
            preparations: 0.into(),
            executions: 0.into(),
            revoke,
            external_wait,
            sibling: None,
            sibling_preparation: None,
            revalidation: None,
            fence_check: None,
        }
    }
}

impl RunTools for Tools {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            if call.id == "sibling" || call.name == "WaitMailbox" {
                if call.name == "WaitMailbox" {
                    return Ok(ToolAuthorization::Allow { basis: Map::new() });
                }
                if let Some((entered, release)) = &self.sibling_preparation {
                    entered.notify_one();
                    release.notified().await;
                }
                return Ok(ToolAuthorization::Allow { basis: Map::new() });
            }
            assert_eq!(self.preparations.fetch_add(1, Ordering::SeqCst), 0);
            Ok(ToolAuthorization::Ask {
                action: ApprovedAction {
                    name: call.name.clone(), title: "Read the approved file".into(),
                    arguments: Map::from_iter([("path".into(), json!("rewritten"))]),
                    resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
                },
                basis: Map::from_iter([("reason".into(), json!("requires product approval"))]),
                reviewer: ApprovalReviewer::User,
                timeout: Duration::from_secs(600),
            })
        })
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            if call.name == "WaitMailbox" {
                return ToolCompletion::Suspended(ToolSuspension::Inbox { timeout: Duration::from_secs(60) });
            }
            assert_eq!(call.id, "sibling");
            if let Some((entered, release)) = &self.sibling {
                entered.notify_one();
                release.notified().await;
            }
            ToolCompletion::Result(ToolMessage::new(call, "sibling done", ToolStatus::Completed))
        })
    }

    fn revalidate_approved<'a>(&'a self, config: &'a EffectiveConfig, call: &'a ToolCall, approval: &'a ApprovedTool<'a>) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
        Box::pin(async move {
            assert_eq!(config.value["workspace"], "original");
            assert_eq!(config.value["devices"]["list"][0]["binding_id"], "original");
            assert_eq!(call.arguments.get("path"), Some(&CoreValue::String("rewritten".into())));
            assert!(approval.started_seq > config.source_seq.get());
            assert_eq!(approval.format_version, 3);
            assert_eq!(approval.action.arguments["path"], "rewritten");
            assert_eq!(approval.provenance.product_id, PRODUCT.product_id);
            assert_eq!(approval.provenance.product_auth_version, PRODUCT.product_auth_version);
            if let Some((entered, release)) = &self.revalidation {
                entered.notify_one();
                release.notified().await;
            }
            Ok(if self.revoke {
                ApprovedToolAuthorization::Deny {
                    basis: Map::new(),
                    reason: "Current product authorization has been revoked.".into(),
                }
            } else {
                ApprovedToolAuthorization::Allow
            })
        })
    }

    fn execute_approved<'a>(&'a self, config: &'a EffectiveConfig, call: &'a ToolCall, approval: &'a ApprovedTool<'a>) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            assert_eq!(config.value["devices"]["list"][0]["binding_id"], "original");
            assert_eq!(call.arguments.get("path"), Some(&CoreValue::String("rewritten".into())));
            assert_eq!(approval.action.arguments["path"], "rewritten");
            assert_eq!(self.executions.fetch_add(1, Ordering::SeqCst), 0);
            if self.external_wait {
                ToolCompletion::Suspended(ToolSuspension::External {
                    block: ExternalWaitBlock { kind: "question".into(), payload: Map::new() }, deadline: None,
                })
            } else {
                ToolCompletion::Result(ToolMessage::new(call, "approved and executed", ToolStatus::Completed))
            }
        })
    }

    fn execute_approved_fenced_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        fence: &'a DispatchFence<'a>,
        state: &'a ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            if let Some((reader, session)) = &self.fence_check {
                assert_eq!(fence.run_id(), "original-run");
                assert!(fence.deadline() > tokio::time::Instant::now());
                assert!(matches!(
                    reader.lease_status(session, AGENT, fence.lease()).await.unwrap(),
                    LeaseStatus::Held { .. }
                ));
            }
            self.execute_approved_with_tool_state(config, call, approval, state).await
        })
    }
}

// @scenario approval-suspend@2f665adc90443b82
#[tokio::test]
async fn approval_and_external_wait_release_the_claim_and_recover_the_original_step() {
    let fixture = Fixture::new().await;
    let first = fixture.provider().await;
    let model = Model { calls: 0.into(), proposals: vec![call("blocked", "Read")], result: "  用户选择 B\n".into(), expected_inputs: vec!["start", "queued user input"] };
    let mut tools = Tools::new(true, false);
    tools.fence_check = Some((fixture.provider().await, fixture.session.clone()));
    let parked = timeout(Duration::from_secs(5), advance(&first, fixture.advance_target("original-run"), &model, &tools, future::pending())).await.unwrap().unwrap();
    assert!(matches!(parked, AdvanceOutcome::Suspended { run } if run.run_id == "original-run"));
    assert_eq!(tools.executions.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert!(!fixture.facts().iter().any(|fact| matches!(fact.0.as_str(), "tool.dispatched" | "step.ended" | "run.ended")));
    assert!(first.wake_target(&fixture.session, AGENT).await.unwrap().is_none());
    let id = fixture.block_id("approval.started");
    drop(first);

    fixture.send("queued", "queued user input", "new-space").await;
    // Deliberately make the current projection disagree with the approved
    // Journal prefix while retaining the same logical device ID.
    fixture.rebind_current_projection("a-different-physical-device");
    let second = fixture.provider().await;
    assert!(matches!(second.approve(fixture.block_target(&id), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::Resolved { wake: true, .. }));
    let again = timeout(Duration::from_secs(5), advance(&second, fixture.advance_target("other-node"), &model, &tools, future::pending())).await.unwrap().unwrap();
    assert!(matches!(again, AdvanceOutcome::Suspended { run } if run.run_id == "original-run"));
    assert_eq!(tools.executions.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    let id = fixture.block_id("wait.started");
    drop(second);

    let third = fixture.provider().await;
    assert!(matches!(third.resolve(fixture.block_target(&id), WaitAnswer::Resolved { content: model.result.clone() }).await.unwrap(), BlockResolution::Resolved { wake: true, .. }));
    let finished = advance(&third, fixture.advance_target("next-node"), &model, &tools, future::pending()).await.unwrap();
    assert!(matches!(finished, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"));
    let journal = fixture.facts();
    let tool_facts: Vec<_> = journal.iter().filter(|fact| fact.0.starts_with("approval.") || fact.0.starts_with("wait.") || fact.0.starts_with("tool.")).collect();
    assert_eq!(tool_facts.iter().map(|fact| fact.0.as_str()).collect::<Vec<_>>(), [
        "approval.started", "approval.ended", "tool.dispatched", "wait.started", "wait.ended", "tool.ended",
    ]);
    assert!(tool_facts.iter().all(|fact| fact.1 == Some(1)));
    assert_eq!(tool_facts[0].2["action"]["arguments"]["path"], "rewritten");
    let dispatched_at: f64 = Connection::open(&fixture.path).unwrap().query_row(
        "SELECT occurred_at FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'tool.dispatched'",
        params![fixture.session, AGENT],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(tool_facts[2].2, json!({
        "call_id": tool_facts[0].2["call_id"],
        "block_id": tool_facts[0].2["block_id"],
    }));
    let message = &tool_facts[5].2["message"];
    let duration_ms = message["duration_ms"].as_f64().unwrap();
    let (ended_at, projected): (f64, f64) = Connection::open(&fixture.path).unwrap().query_row(
        "SELECT j.occurred_at, json_extract(c.message, '$.timestamp')
         FROM journal j JOIN view_context c USING (session_id, agent_id, seq)
         WHERE j.session_id = ?1 AND j.agent_id = ?2 AND j.type = 'tool.ended'",
        params![fixture.session, AGENT],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(projected, ended_at);
    assert!(duration_ms >= 0.0 && duration_ms <= (ended_at - dispatched_at) * 1_000.0 + 10.0);
    assert_eq!(tool_facts[5].2["message"]["content"], model.result);
    assert_eq!(journal.iter().filter(|fact| fact.0 == "run.started").count(), 1);
}

#[tokio::test]
async fn answer_before_park_merges_with_a_sibling_tool_in_the_same_claim() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let product = fixture.provider().await;
    let model = Model { calls: 0.into(), proposals: vec![call("blocked", "Read"), call("sibling", "Probe")], result: "approved and executed".into(), expected_inputs: vec!["start"] };
    let mut tools = Tools::new(false, false);
    tools.sibling = Some((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let (entered, release) = tools.sibling.as_ref().unwrap();
    let drive = advance(&worker, fixture.advance_target("original-run"), &model, &tools, future::pending());
    let answer = async {
        entered.notified().await;
        let id = fixture.block_id("approval.started");
        assert!(matches!(product.approve(fixture.block_target(&id), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::Resolved { wake: false, .. }));
        release.notify_one();
    };
    let (finished, ()) = timeout(Duration::from_secs(5), async { tokio::join!(drive, answer) }).await.unwrap();
    assert!(matches!(finished.unwrap(), AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"));
    assert_eq!(tools.executions.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn approval_during_sibling_preparation_preserves_dispatch_on_retry() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let product = fixture.provider().await;
    let model = Model {
        calls: 0.into(),
        proposals: vec![call("blocked", "Read"), call("sibling", "Probe")],
        result: "approved and executed".into(),
        expected_inputs: vec!["start"],
    };
    let mut tools = Tools::new(false, false);
    tools.sibling_preparation = Some((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let (entered, release) = tools.sibling_preparation.as_ref().unwrap();
    let drive = advance(&worker, fixture.advance_target("original-run"), &model, &tools, future::pending());
    let answer = async {
        entered.notified().await;
        let id = fixture.block_id("approval.started");
        assert!(matches!(
            product.approve(fixture.block_target(&id), ApprovalAnswer::Approved).await.unwrap(),
            BlockResolution::Resolved { wake: false, .. }
        ));
        assert!(!fixture.facts().iter().any(|fact| fact.0 == "tool.dispatched"));
        release.notify_one();
    };
    let (finished, ()) = timeout(Duration::from_secs(5), async { tokio::join!(drive, answer) }).await.unwrap();
    assert!(matches!(
        finished.unwrap(),
        AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"
    ));
    let journal = fixture.facts();
    let dispatches: Vec<_> = journal.iter()
        .filter(|fact| fact.0 == "tool.dispatched")
        .map(|fact| fact.2["call_id"].as_str().unwrap())
        .collect();
    assert_eq!(dispatches, ["sibling", "blocked"]);
    assert_eq!(journal.iter().filter(|fact| fact.0 == "approval.ended").count(), 1);
    assert_eq!(journal.iter().filter(|fact| fact.0 == "run.ended").count(), 1);
}

// @scenario approval-suspend@2f665adc90443b82
// @proves L-04 L-09 D-06 T-23
#[tokio::test]
// @scenario approval-before-dispatch@2464a66b9deab261
// @scenario approved-rewrite-recovery@6e947a3d3737fb70
async fn stop_during_approved_revalidation_keeps_the_frozen_call_unstarted() {
    let fixture = Fixture::new().await;
    let first = fixture.provider().await;
    let next = fixture.provider().await;
    let stop = fixture.provider().await;
    let model = Model {
        calls: 0.into(),
        proposals: vec![call("blocked", "Read")],
        result: String::new(),
        expected_inputs: vec!["start"],
    };
    let mut tools = Tools::new(false, false);
    tools.revalidation = Some((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let (entered, release) = tools.revalidation.as_ref().unwrap();
    let parked = advance(
        &first, fixture.advance_target("original-run"), &model, &tools, future::pending(),
    ).await.unwrap();
    assert!(matches!(parked, AdvanceOutcome::Suspended { .. }));
    let id = fixture.block_id("approval.started");
    assert!(matches!(next.approve(fixture.block_target(&id), ApprovalAnswer::Approved).await.unwrap(),
        BlockResolution::Resolved { wake: true, .. }));
    let resume = advance(
        &next, fixture.advance_target("next-owner"), &model, &tools, future::pending(),
    );
    let stop = async {
        entered.notified().await;
        assert!(matches!(stop.stop_agent(fixture.stop_target()).await.unwrap(), StopOutcome::Accepted { .. }));
        release.notify_one();
    };
    let (outcome, ()) = timeout(Duration::from_secs(5), async { tokio::join!(resume, stop) }).await.unwrap();
    assert_eq!(
        outcome.unwrap_err().downcast_ref::<anywhere_engine_runtime::run_state::RunStateError>(),
        Some(&anywhere_engine_runtime::run_state::RunStateError::LeaseLost),
    );
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tools.executions.load(Ordering::SeqCst), 0);
    let facts = fixture.facts();
    assert!(!facts.iter().any(|fact| fact.0 == "tool.dispatched"));
    let tool = facts.iter().find(|fact| fact.0 == "tool.ended").unwrap();
    assert_eq!(tool.2["interruption"], "not_started");
    assert_eq!(facts.last().unwrap().0, "run.ended");
}

struct MailboxTool(AtomicUsize);

impl RunTools for MailboxTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Map::new() }) })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 0);
            ToolCompletion::Suspended(ToolSuspension::Inbox { timeout: Duration::from_secs(60) })
        })
    }
}

// @scenario blocking-closure@f95f1cd7c221fa4f
// @proves A-06 W-04 W-06 BL-22
// Scope: this locks the *claim* a parked Run gives up. The Runtime no longer
// owns a task-slot pool (`ExecutionPool` was removed with the Runtime-side
// admission limit), so the executor's capacity is not this crate's to verify
// and is not asserted here. What the test proves is that a parked Run holds
// no lease and no execution resource: a second node can claim and finish the
// same Run below, and the caller's executor is never blocked by the park.
#[tokio::test]
async fn parked_mailbox_releases_its_claim_and_leaves_input_in_its_inbox() {
    let fixture = Fixture::new().await;
    // A registered background process gives the mailbox a source while the
    // main agent is the only agent whose Run contributes to the sidebar state.
    Connection::open(&fixture.path).unwrap().execute(
        "INSERT INTO background_process (session_id, product_id, agent_id, process_id,
            call_id, device_id, note, registered_at)
         VALUES (?1, ?2, ?3, 'process', 'launch', 'device-1', 'mailbox source', 1)",
        params![fixture.session, PRODUCT.product_id, AGENT],
    ).unwrap();
    let first = fixture.provider().await;
    let worker = first.clone();
    let session = fixture.session.clone();
    // BL-13: the resumed step writes the resolved result, and its hint says
    // that any inbox message ended the wait, not that the awaited source replied.
    let result = json!({"status": "resolved", "hint": "The inbox has unread messages, so the wait ended. Any inbox message ends the wait: a user message, a subagent report or a background-process notice. This status does not say that the source you were waiting for has replied; judge that only from the messages read in at the next step."}).to_string();
    let model = std::sync::Arc::new(Model {
        calls: 0.into(),
        proposals: vec![call("blocked", "WaitMailbox")],
        result,
        expected_inputs: vec!["start", "queued user input"],
    });
    let tool = std::sync::Arc::new(MailboxTool(0.into()));
    let task = tokio::spawn({
        let (model, tool) = (model.clone(), tool.clone());
        async move {
            advance(&worker, AdvanceTarget {
                product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, proposed_run_id: "original-run", holder: "first",
            }, model.as_ref(), tool.as_ref(), future::pending()).await
        }
    });
    let parked = timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    assert!(matches!(parked, AdvanceOutcome::Suspended { run } if run.run_id == "original-run"));
    // No timeout has passed and still no answer. The park returned, so the
    // caller's executor is free for unrelated work; this is a liveness check
    // of the park itself, not a statement about executor capacity.
    assert_eq!(tokio::spawn(async { "other work" }).await.unwrap(), "other work");
    assert!(first.wake_target(&fixture.session, AGENT).await.unwrap().is_none());
    let snapshot = first.session_timeline(PRODUCT, &fixture.session, 1, None).await.unwrap()
        .opening.unwrap().into_snapshot(&fixture.session);
    assert_eq!(snapshot["agents"][0]["status"], "running");
    assert_eq!(snapshot["agents"][0]["suspended"], true);
    let mut statuses = first.session_status_read(PRODUCT, std::slice::from_ref(&fixture.session)).await.unwrap();
    let status = statuses.pop().unwrap().into_json();
    assert_eq!(status["summary"], snapshot["status_summary"]);
    assert_eq!(status["summary"]["working"], true);
    assert_eq!(status["summary"]["attention"], json!([]));
    let block_id = fixture.block_id("wait.started");
    fixture.send("queued", "queued user input", "new-space").await;
    let parked_facts = fixture.facts();
    let received: Vec<_> = parked_facts.iter().filter(|fact| fact.0 == "input.received").collect();
    let [inbox, environment] = received.as_slice() else {
        panic!("expected the original inbox input followed by the first boundary notice");
    };
    assert_eq!(inbox.1, Some(0));
    assert_eq!(inbox.2["source"], "inbox");
    assert_eq!(inbox.2["kind"], "user_message");
    assert_eq!(inbox.2["request_id"], "first");
    assert_eq!(inbox.2["messages"][0]["content"], "start");
    assert_eq!(environment.1, Some(0));
    assert_eq!(environment.2["source"], "environment");
    assert_eq!(environment.2["kind"], "system_notice");
    let kinds: Vec<_> = environment.2["messages"].as_array().unwrap().iter()
        .map(|message| message["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["model_init", "permission_init", "workspace_init"]);
    let page = first.patrol_blocks(BlockPatrolKind::Inbox, 4, None).await.unwrap();
    assert_eq!(page.changes.len(), 1);
    assert!(page.changes[0].wake);
    let facts = fixture.facts();
    let ended = facts.iter().find(|fact| fact.0 == "wait.ended").unwrap();
    assert_eq!(ended.2["block_id"], block_id);
    assert_eq!(ended.2["result"], json!({"awaiting": "inbox"}));
    let second = fixture.provider().await;
    assert!(matches!(advance(&second, fixture.advance_target("new-node"), model.as_ref(), tool.as_ref(), future::pending()).await.unwrap(),
        AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"));
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
    let finished_facts = fixture.facts();
    let received: Vec<_> = finished_facts.iter().filter(|fact| fact.0 == "input.received")
        .map(|(_, _, content)| (content["source"].as_str().unwrap(), content["request_id"].as_str()))
        .collect();
    assert_eq!(received, [("inbox", Some("first")), ("environment", None), ("inbox", Some("queued"))]);
}

// @scenario delegation-inflight-boundaries@745844b76ee5dc89
// @scenario blocking-closure@f95f1cd7c221fa4f
// @proves BL-22
#[tokio::test]
async fn mailbox_without_a_source_settles_with_a_hint_without_opening_a_block() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let model = Model {
        calls: 0.into(),
        proposals: vec![call("blocked", "WaitMailbox")],
        result: json!({
            "status": "skipped", "reason": "no_waitable_source",
            "hint": "There are no active subagents, messages in transit, or background processes. You do not need to wait again. End this step or continue with other work.",
        }).to_string(),
        expected_inputs: vec!["start"],
    };
    let tool = MailboxTool(0.into());
    assert!(matches!(advance(&worker, fixture.advance_target("run"), &model, &tool, future::pending()).await.unwrap(),
        AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    let facts = fixture.facts();
    assert_eq!(facts.iter().filter(|fact| fact.0 == "tool.dispatched").count(), 1);
    assert_eq!(facts.iter().filter(|fact| fact.0 == "wait.started").count(), 0);
    assert_eq!(tool.0.load(Ordering::SeqCst), 1);
}

// @scenario product-callback-races@e202266f73a798f3
// @scenario blocking-closure@f95f1cd7c221fa4f
// @scenario approval-suspend@2f665adc90443b82
#[tokio::test]
// @scenario approval-before-dispatch@2464a66b9deab261
// @scenario approval-deny-timeout@cdb92f17990f8cfe
async fn revoked_approval_settles_the_tool_without_dispatch_and_stop_wins_while_parked() {
    for stop in [false, true] {
        let fixture = Fixture::new().await;
        let first = fixture.provider().await;
        let tools = Tools::new(false, true);
        let model = Model { calls: 0.into(), proposals: vec![call("blocked", "Read")], result: "Current product authorization has been revoked.".into(), expected_inputs: vec!["start"] };
        assert!(matches!(advance(&first, fixture.advance_target("original-run"), &model, &tools, future::pending()).await.unwrap(), AdvanceOutcome::Suspended { .. }));
        let block = fixture.block_id("approval.started");
        let second = fixture.provider().await;
        if stop {
            assert!(matches!(second.stop_agent(fixture.stop_target()).await.unwrap(), StopOutcome::Accepted { .. }));
            assert_eq!(second.approve(fixture.block_target(&block), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::AlreadyResolved);
            assert!(second.wake_target(&fixture.session, AGENT).await.unwrap().is_none());
        } else {
            assert!(matches!(second.approve(fixture.block_target(&block), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::Resolved { wake: true, .. }));
            assert!(matches!(advance(&second, fixture.advance_target("other-node"), &model, &tools, future::pending()).await.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        }
        assert_eq!(tools.executions.load(Ordering::SeqCst), 0);
        let journal = fixture.facts();
        assert!(!journal.iter().any(|fact| fact.0 == "tool.dispatched"));
        assert_eq!(journal.iter().filter(|fact| fact.0 == "approval.ended").count(), 1);
        assert_eq!(journal.iter().find(|fact| fact.0 == "tool.ended").unwrap().2["outcome"], "denied");
    }
}

/// Move the subject's last Journal row one position up and let another subject
/// take the position it left, the way session-level numbering does when the
/// allocation head has advanced past other subjects' rows. The open-step
/// projection names the answer row too; both move together, as the Store
/// writes them in one transaction.
fn let_another_subject_take_the_position_before(fixture: &Fixture, answer_seq: i64) -> i64 {
    let moved = answer_seq + 1;
    let db = Connection::open(&fixture.path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let shifted = db.execute(
        "UPDATE journal SET seq = ?1,
            commit_first_seq = CASE WHEN commit_first_seq = ?2 THEN ?1 ELSE commit_first_seq END
         WHERE session_id = ?3 AND agent_id = ?4 AND seq = ?2",
        params![moved, answer_seq, fixture.session, AGENT],
    ).unwrap();
    assert_eq!(shifted, 1, "the answer row moves");
    let shifted_recovery = db.execute(
        "UPDATE view_run_step SET seq = ?1
         WHERE product_id = ?2 AND session_id = ?3 AND agent_id = ?4 AND seq = ?5",
        params![moved, PRODUCT.product_id, fixture.session, AGENT, answer_seq],
    ).unwrap();
    assert_eq!(shifted_recovery, 1, "the step recovery record follows the answer");
    let inserted = db.execute(
        "INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
         SELECT session_id, 'other-subject', ?1, type, occurred_at, format_version, content, content_digest, product_id
         FROM journal WHERE session_id = ?2 AND agent_id = ?3 AND seq = 1",
        params![answer_seq, fixture.session, AGENT],
    ).unwrap();
    assert_eq!(inserted, 1, "another subject takes the freed position");
    let projected = db.execute(
        "UPDATE view_agent SET folded_through = ?1, journal_head = ?1,
            open_tools = json_set(open_tools, '$[0].block.ended.seq', json(?1))
         WHERE session_id = ?2 AND agent_id = ?3 AND journal_head = ?4",
        params![moved, fixture.session, AGENT, answer_seq],
    ).unwrap();
    assert_eq!(projected, 1, "the open-step projection follows the answer row");
    db.execute_batch("COMMIT").unwrap();
    moved
}

// @proves C-02 R-01 S-02
#[tokio::test]
async fn an_answer_the_session_numbered_past_another_subject_still_continues_the_claim() {
    let fixture = Fixture::new().await;
    let worker = fixture.provider().await;
    let product = fixture.provider().await;
    let model = Model { calls: 0.into(), proposals: vec![call("blocked", "Read"), call("sibling", "Probe")], result: "approved and executed".into(), expected_inputs: vec!["start"] };
    let mut tools = Tools::new(false, false);
    tools.sibling = Some((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let (entered, release) = tools.sibling.as_ref().unwrap();
    let drive = advance(&worker, fixture.advance_target("original-run"), &model, &tools, future::pending());
    let answer = async {
        entered.notified().await;
        let id = fixture.block_id("approval.started");
        assert!(matches!(product.approve(fixture.block_target(&id), ApprovalAnswer::Approved).await.unwrap(), BlockResolution::Resolved { wake: false, .. }));
        let answer_seq: i64 = Connection::open(&fixture.path).unwrap()
            .query_row("SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'approval.ended'",
                params![fixture.session, AGENT], |row| row.get(0)).unwrap();
        let moved = let_another_subject_take_the_position_before(&fixture, answer_seq);
        // The subject's position moved by two while it recorded one answer; the
        // other position belongs to another subject.
        let own_rows_in_gap: i64 = Connection::open(&fixture.path).unwrap()
            .query_row("SELECT count(*) FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq > ?3 AND seq < ?4",
                params![fixture.session, AGENT, answer_seq, moved], |row| row.get(0)).unwrap();
        assert_eq!(own_rows_in_gap, 0);
        release.notify_one();
    };
    let (finished, ()) = timeout(Duration::from_secs(5), async { tokio::join!(drive, answer) }).await.unwrap();
    assert!(
        matches!(finished.unwrap(), AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"),
        "the claim continues across a position another subject holds"
    );
    assert_eq!(tools.executions.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.facts().iter().filter(|fact| fact.0 == "run.ended").count(), 1);
}

// @scenario read-result-source-budget@8d081ff801313ea4
#[tokio::test]
async fn recovered_tool_allowances_follow_declaration_even_when_later_reads_finish_first() {
    const CALLS: [(&str, &str); 4] = [
        ("initial-read", "Read"), ("blocked", "Probe"),
        ("earlier-read", "Read"), ("later-read", "Read"),
    ];
    const PROBE_RESULT: &str = "This source supplied an already bounded result.";
    struct ResumedReads(tokio::sync::Notify);

    impl RunTools for ResumedReads {
        fn tool_calls_conflict(&self, earlier: &ToolCall, later: &ToolCall) -> bool {
            (earlier.id == "initial-read" && later.id == "blocked")
                || (earlier.id == "blocked" && matches!(later.id.as_str(), "earlier-read" | "later-read"))
        }

        fn prepare<'a>(
            &'a self, _: &'a EffectiveConfig, call: &'a ToolCall,
        ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
            Box::pin(async move {
                if call.id == "blocked" {
                    return Ok(ToolAuthorization::Ask {
                        action: ApprovedAction {
                            name: call.name.clone(), title: "Approve fixture Probe".into(),
                            arguments: Map::from_iter([("path".into(), json!("original"))]),
                            resolved_paths: None, resolved_file: None, bash_execution: None,
                            device_directories: None, mcp_execution: None,
                        },
                        basis: Map::new(), reviewer: ApprovalReviewer::User,
                        timeout: Duration::from_secs(600),
                    });
                }
                Ok(ToolAuthorization::Allow { basis: Map::new() })
            })
        }

        fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async { panic!("fixture Reads require a dispatch fence") })
        }

        fn execute_fenced<'a>(
            &'a self, config: &'a EffectiveConfig, call: &'a ToolCall, fence: &'a DispatchFence<'a>,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                let index = CALLS.iter().position(|(id, _)| *id == call.id).unwrap();
                assert_eq!(fence.tool_batch_position(), Some((index, CALLS.len())));
                let allowance = anywhere_engine_runtime::run_state::tool_result_char_limit(
                    config, fence.tool_batch_position(),
                );
                match call.id.as_str() {
                    "earlier-read" => self.0.notified().await,
                    "later-read" => self.0.notify_one(),
                    "initial-read" => {}
                    other => panic!("unexpected fixture Read {other}"),
                }
                let text: String = "汉字😀x".chars().take(allowance).collect();
                ToolCompletion::SourceBounded(ToolMessage::new(call, text, ToolStatus::Completed))
            })
        }

        fn revalidate_approved<'a>(
            &'a self, _: &'a EffectiveConfig, _: &'a ToolCall, _: &'a ApprovedTool<'a>,
        ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
            Box::pin(async { Ok(ApprovedToolAuthorization::Allow) })
        }

        fn execute_approved<'a>(
            &'a self, _: &'a EffectiveConfig, call: &'a ToolCall, _: &'a ApprovedTool<'a>,
        ) -> PortFuture<'a, ToolCompletion> {
            Box::pin(async move {
                ToolCompletion::SourceBounded(ToolMessage::new(call, PROBE_RESULT, ToolStatus::Completed))
            })
        }
    }

    let mut config = fixture_config("original");
    config.insert("context".into(), json!({"tool_result_limit": 1, "tool_result_batch_limit": 3}));
    let fixture = Fixture::with_config(config).await;
    let model = Model {
        calls: 0.into(),
        proposals: CALLS.into_iter().map(|(id, name)| ToolCall { side_effect: false, ..call(id, name) }).collect(),
        result: PROBE_RESULT.into(), expected_inputs: vec!["start"],
    };
    let first = fixture.provider().await;
    let initial_tools = ResumedReads(tokio::sync::Notify::new());
    let parked = timeout(Duration::from_secs(5), advance(
        &first, fixture.advance_target("original-run"), &model, &initial_tools, future::pending(),
    )).await.unwrap().unwrap();
    assert!(matches!(parked, AdvanceOutcome::Suspended { run } if run.run_id == "original-run"));
    let parked = fixture.facts();
    let dispatched: Vec<_> = parked.iter().filter(|fact| fact.0 == "tool.dispatched")
        .map(|fact| fact.2["call_id"].as_str().unwrap()).collect();
    assert_eq!(dispatched, ["initial-read"]);
    assert!(parked.iter().any(|fact| fact.0 == "tool.ended" && fact.2["call_id"] == "initial-read"));
    drop(first);
    let resumed = fixture.provider().await;
    let approval = fixture.block_id("approval.started");
    assert!(matches!(resumed.approve(fixture.block_target(&approval), ApprovalAnswer::Approved).await.unwrap(),
        BlockResolution::Resolved { wake: true, .. }));
    let resumed_tools = ResumedReads(tokio::sync::Notify::new());
    let finished = timeout(Duration::from_secs(5), advance(
        &resumed, fixture.advance_target("next-node"), &model, &resumed_tools, future::pending(),
    )).await.unwrap().unwrap();
    assert!(matches!(finished, AdvanceOutcome::Finished { run, terminal: Terminal::ModelCompleted } if run.run_id == "original-run"));
    let facts = fixture.facts();
    let results: Vec<_> = facts.iter().filter(|fact| fact.0 == "tool.ended")
        .map(|fact| {
            assert_eq!(fact.2["text_result_policy"], "source_bounded");
            (
                fact.2["call_id"].as_str().unwrap(),
                fact.2["message"]["content"].as_str().unwrap(),
            )
        }).collect();
    assert_eq!(results, [
        ("initial-read", "汉字😀x"), ("blocked", PROBE_RESULT),
        ("later-read", ""), ("earlier-read", "汉字😀x"),
    ]);
}

// @scenario engine-internal-wait-same-commit@ff1ce0647f9658ef
#[tokio::test]
async fn engine_internal_wait_shares_one_commit_with_dispatch_and_the_lease() {
    let fixture = Fixture::new().await;
    Connection::open(&fixture.path).unwrap().execute(
        "INSERT INTO background_process (session_id, product_id, agent_id, process_id,
            call_id, device_id, note, registered_at)
         VALUES (?1, ?2, ?3, 'process', 'launch', 'device-1', 'mailbox source', 1)",
        params![fixture.session, PRODUCT.product_id, AGENT],
    ).unwrap();
    let worker = fixture.provider().await;
    let model = Model {
        calls: 0.into(),
        proposals: vec![{
            let mut proposal = call("blocked", "WaitMailbox");
            // The catalogue declares WaitMailbox with no external effect.
            proposal.side_effect = false;
            proposal
        }],
        result: "unused".into(),
        expected_inputs: vec!["start"],
    };
    let tool = MailboxTool(0.into());
    let parked = timeout(Duration::from_secs(5), advance(
        &worker, fixture.advance_target("original-run"), &model, &tool, future::pending(),
    )).await.unwrap().unwrap();
    assert!(matches!(parked, AdvanceOutcome::Suspended { run } if run.run_id == "original-run"));
    let db = Connection::open(&fixture.path).unwrap();
    assert_eq!(db.query_row("SELECT count(*) FROM lease", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    let mut statement = db.prepare(
        "SELECT seq, type, commit_first_seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
    ).unwrap();
    let rows = statement.query_map(params![fixture.session, AGENT], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i64>>(2)?))
    }).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    let mut groups: Vec<Vec<String>> = Vec::new();
    let mut index = 0;
    while index < rows.len() {
        let Some(offset) = rows[index..].iter().position(|(_, _, first)| first.is_some()) else {
            groups.extend(rows[index..].iter().map(|(_, kind, _)| vec![kind.clone()]));
            break;
        };
        let anchor = index + offset;
        let start = rows[anchor].2.expect("anchor names its first row");
        let start_at = rows.iter().position(|(seq, _, _)| *seq == start).expect("batch start");
        if start_at > index {
            groups.extend(rows[index..start_at].iter().map(|(_, kind, _)| vec![kind.clone()]));
        }
        groups.push(rows[start_at..=anchor].iter().map(|(_, kind, _)| kind.clone()).collect());
        index = anchor + 1;
    }
    let waiting = groups.iter().find(|group| group.iter().any(|kind| kind == "wait.started"))
        .unwrap_or_else(|| panic!("missing wait.started: {groups:?}"));
    for kind in ["step.started", "model.call", "tool.dispatched", "wait.started"] {
        assert!(waiting.iter().any(|row| row == kind), "{kind} 应与 wait.started 同一事务: {groups:?}");
    }
}

#[tokio::test]
async fn a_wait_keeps_the_lease_while_another_call_is_unsettled() {
    let fixture = Fixture::new().await;
    Connection::open(&fixture.path).unwrap().execute(
        "INSERT INTO background_process (session_id, product_id, agent_id, process_id,
            call_id, device_id, note, registered_at)
         VALUES (?1, ?2, ?3, 'process', 'launch', 'device-1', 'mailbox source', 1)",
        params![fixture.session, PRODUCT.product_id, AGENT],
    ).unwrap();
    let worker = fixture.provider().await;
    let mut mailbox = call("blocked", "WaitMailbox");
    mailbox.side_effect = false;
    let model = Model {
        calls: 0.into(),
        proposals: vec![mailbox, call("sibling", "Probe")],
        result: "unused".into(),
        expected_inputs: vec!["start"],
    };
    let mut tools = Tools::new(false, false);
    tools.sibling = Some((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let (entered, release) = tools.sibling.as_ref().unwrap();
    let drive = advance(&worker, fixture.advance_target("original-run"), &model, &tools, future::pending());
    let observe = async {
        entered.notified().await;
        let ready = timeout(Duration::from_secs(2), async {
            loop {
                let waiting = Connection::open(&fixture.path).unwrap().query_row(
                    "SELECT count(*) FROM journal WHERE type = 'wait.started'",
                    [],
                    |row| row.get::<_, i64>(0),
                ).unwrap();
                if waiting >= 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }).await;
        assert!(ready.is_ok(), "wait.started did not land while the sibling was still running");
        let lease = Connection::open(&fixture.path).unwrap().query_row(
            "SELECT count(*) FROM lease", [], |row| row.get::<_, i64>(0),
        ).unwrap();
        assert_eq!(lease, 1, "another unsettled call keeps the lease");
        release.notify_one();
    };
    let (finished, ()) = timeout(Duration::from_secs(5), async { tokio::join!(drive, observe) }).await.unwrap();
    assert!(finished.is_ok());
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
