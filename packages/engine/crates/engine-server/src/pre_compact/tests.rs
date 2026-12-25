// @proves CF-17 CF-26 HK-02 HK-06 HK-10 HK-12 HK-14 HK-15 CP-05 CP-09
use std::{future::pending, net::Ipv4Addr, num::{NonZeroU16, NonZeroU64}, sync::{Arc, OnceLock, atomic::{AtomicUsize, Ordering}}};

use anywhere_engine_core::ToolCall;
use anywhere_engine_runtime::{
    execution::{AdvanceOutcome, AdvanceTarget, ResponsesRunModel, RunTools, Terminal,
        StopHint, ToolAuthorization, ToolCompletion, advance, advance_with_stop_hints},
    model_http::ResponsesClient,
    model_port::ModelPolicy,
    run_state::{EffectiveConfig, RunIdentity, RunStateError},
};
use anywhere_engine_store::{providers::sqlite::SqliteProvider, store::{
    BoundaryMessage, BoundarySnapshot, CompactionArchive, CompactionTrigger, CreateSessionWithBackground,
    CreationBackground, NewSession, PendingCompactionConfig, PreparedUserMessage, ProductSource,
    ScheduledAdmissionStore, SessionAdmission, StopAgent, StopOutcome, StopStore,
}};
use base64::{Engine, engine::general_purpose::STANDARD};
use rand::rngs::OsRng;
use rsa::RsaPrivateKey;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    time::timeout,
};

#[path = "../../tests/pre_compact_support/mod.rs"]
mod support;
use support::{complete_model, receive, reply};

use super::*;
use crate::secrets::MasterKeyring;

const AGENT: &str = "actual-primary";
const TOKEN: &str = "synthetic-loopback-hook-bearer";
const BUDGET: Duration = Duration::from_secs(30);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "compact-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Fixture {
    _dir: tempfile::TempDir,
    store: SqliteProvider,
    db: rusqlite::Connection,
    session: String,
    model: TcpListener,
    hooks: TcpListener,
    secrets: SecretCodec,
    http: PreCompactHttp,
    policy: ModelPolicy,
    config: Value,
    archives: AtomicUsize,
}

impl Fixture {
    async fn new(handlers: &[(&str, &str, f64, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sqlite = dir.path().join("engine.db");
        let store = SqliteProvider::open(&sqlite, NonZeroU16::new(4).unwrap()).await.unwrap();
        let db = rusqlite::Connection::open(sqlite).unwrap();
        db.execute("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')", [PRODUCT.product_id]).unwrap();
        let SessionAdmission::Created(session) = store.create_session_current(NewSession {
            product: PRODUCT,
            request_id: "create",
            main_agent_id: AGENT,
            metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("isolated session") };
        let model = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let hooks = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let secrets = codec();
        let encrypted = seal(&format!("Bearer {TOKEN}"));
        let handlers: Vec<_> = handlers.iter().map(|(id, path, seconds, failure)| {
            json!({
                "id": id, "event": "pre_compact", "mode": "sync",
                "url": format!("HTTP://{}{}", hooks.local_addr().unwrap(), path),
                "headers": {"Authorization": encrypted},
                "timeout_s": seconds, "on_failure": failure,
            })
        }).collect();
        let config = secrets.receive_config(&json!({
            "models": [{"id":"summary-fixture", "provider":"openai-responses",
                        "name":"summary-fixture", "max_retries":0,
                        "base_url":format!("http://{}/v1", model.local_addr().unwrap())}],
            "agent": {"model_policy":{"model_id":"summary-fixture"},
                      "context":{"window":1024, "reserve_ratio":0.1}},
            "hooks": handlers,
        })).unwrap();
        validate_submit_config(&config).unwrap();
        assert!(!config.to_string().contains(TOKEN));
        Self {
            _dir: dir, store, db, session, model, hooks, secrets,
            http: PreCompactHttp::new().unwrap(),
            policy: ModelPolicy::new(ResponsesClient::new().unwrap()),
            config, archives: AtomicUsize::new(0),
        }
    }

    fn request<'a>(&'a self, id: &'a str, body: &'a str) -> PreparedUserMessage<'a> {
        PreparedUserMessage { product: PRODUCT, session_id: &self.session, agent_id: AGENT, request_id: id,
            body, title: None, config: self.config.as_object().unwrap(), metadata: None }
    }

    fn target<'a>(&'a self, proposed_run_id: &'a str) -> AdvanceTarget<'a> {
        AdvanceTarget { product_id: PRODUCT.product_id, session_id: &self.session, agent_id: AGENT, proposed_run_id, holder: proposed_run_id }
    }

    fn model(&self) -> impl anywhere_engine_runtime::execution::RunModel + '_ {
        ResponsesRunModel::new(
            &self.policy,
            PRODUCT.product_id,
            Some(&self.secrets),
            |_: &EffectiveConfig| Ok(Vec::new()),
        )
    }

    async fn advance(&self, run: &str, shutdown: impl Future<Output = ()> + Send) -> Result<AdvanceOutcome, PortError> {
        let callback = self.http.bind(&self.store, PRODUCT.product_id, &self.secrets);
        let tools = FixtureTools { callback: &callback, archives: &self.archives };
        advance(&self.store, self.target(run), &self.model(), &tools, shutdown).await
    }

    async fn seed(&self) {
        self.store.submit_pending_message(self.request("seed", &"original question ".repeat(70))).await.unwrap();
        let (outcome, ()) = tokio::join!(self.advance("seed", pending()), async {
            let (stream, path, _, _) = receive(&self.model).await;
            assert_eq!(path, "/v1/responses");
            complete_model(stream, "previous answer").await;
        });
        assert!(matches!(outcome.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    }

    async fn compact(&self) {
        self.store.submit_pending_compaction(
            self.request("compact", ""), PendingCompactionConfig::Config, None,
        ).await.unwrap();
    }

    async fn hook(&self) -> (TcpStream, String, Value) {
        let (stream, path, bearer, body) = receive(&self.hooks).await;
        assert_eq!(bearer.as_deref(), Some(&*format!("Bearer {TOKEN}")));
        assert!(!body.to_string().contains(TOKEN));
        (stream, path, body)
    }

    fn assert_callback(&self, body: &Value, payload: Value) {
        assert_eq!(body["event"], "pre_compact");
        assert_eq!(body["session_id"], self.session);
        assert_eq!(body["agent_id"], AGENT);
        assert!(body["event_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert_eq!(body["payload"], payload);
    }

    fn rows(&self, run: &str, kind: &str) -> Vec<Value> {
        self.db.prepare("SELECT content FROM journal WHERE run_id = ?1 AND type = ?2 ORDER BY seq").unwrap()
            .query_map([run, kind], |row| row.get::<_, String>(0)).unwrap()
            .map(|raw| serde_json::from_str(&raw.unwrap()).unwrap()).collect()
    }
}

struct FixtureTools<'a> {
    callback: &'a dyn PreCompactHook,
    archives: &'a AtomicUsize,
}

impl RunTools for FixtureTools<'_> {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("unexpected tool preparation")
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        panic!("unexpected tool execution")
    }

    fn pre_compact<'a>(&'a self, request: PreCompactRequest<'a>) -> Option<PortFuture<'a, Result<PreCompactOutcome, PortError>>> {
        self.callback.consult(request)
    }

    fn archive_compaction<'a>(&'a self, _: &'a EffectiveConfig, key: &'a str, _: &'a [u8]) -> PortFuture<'a, Result<CompactionArchive, &'static str>> {
        Box::pin(async move {
            self.archives.fetch_add(1, Ordering::Relaxed);
            Ok(CompactionArchive {
                device_id: "fixture".into(),
                path: format!("/fixture/.anywhere/compaction/{key}.md"),
            })
        })
    }
}

fn codec() -> SecretCodec {
    let master = STANDARD.encode([0x31; 32]);
    SecretCodec::new(key().clone(), Some(MasterKeyring::from_base64([("fixture", master.as_str())], "fixture").unwrap())).unwrap()
}

fn key() -> &'static Arc<RsaPrivateKey> {
    static KEY: OnceLock<Arc<RsaPrivateKey>> = OnceLock::new();
    KEY.get_or_init(|| Arc::new(RsaPrivateKey::new(&mut OsRng, 2048).unwrap()))
}

fn seal(text: &str) -> Value {
    support::seal(&key().to_public_key(), text)
}

async fn closed(mut stream: TcpStream) {
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0, "cancelled HTTP request should close");
}

fn assert_terminal(outcome: AdvanceOutcome, expected: Terminal, run_id: &str) {
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal, run } if terminal == expected && run.run_id == run_id));
}

#[tokio::test]
async fn pre_compact_posts_concurrently_and_records_notes_in_declaration_order() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("first", "/a", 4.0, "pass"), ("second", "/b", 4.0, "pass")]).await;
        fixture.seed().await;
        fixture.compact().await;
        let (outcome, ()) = tokio::join!(fixture.advance("maintain", pending()), async {
            let (a, a_path, a_body) = fixture.hook().await;
            let (b, b_path, b_body) = fixture.hook().await;
            fixture.assert_callback(&a_body, json!({"trigger":"manual","request_id":"compact"}));
            assert_eq!(b_body, a_body);
            let (first, second) = match (a_path.as_str(), b_path.as_str()) {
                ("/a", "/b") => (a, b), ("/b", "/a") => (b, a), pair => panic!("unexpected requests {pair:?}"),
            };
            reply(second, "200 OK", "", r#"{"action":"inject","text":"keep B"}"#).await;
            reply(first, "200 OK", "", r#"{"action":"inject","text":"keep A"}"#).await;
            let (stream, path, _, summary) = receive(&fixture.model).await;
            assert_eq!(path, "/v1/responses");
            let summary = summary.to_string();
            assert!(summary.find("keep A").unwrap() < summary.find("keep B").unwrap());
            complete_model(stream, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nfixture summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        });
        assert_terminal(outcome.unwrap(), Terminal::CompactionDone, "maintain");
        let rows = fixture.rows("maintain", "context.compaction");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "completed");
        assert_eq!(rows[0]["operation_id"], "maintain:0:1");
        assert_eq!(rows[0]["hook_notes"], json!([{"id":"first","text":"keep A"},{"id":"second","text":"keep B"}]));
        assert_eq!(fixture.archives.load(Ordering::Relaxed), 1);
    }).await.unwrap();
}

#[tokio::test]
async fn pre_compact_fail_policy_closes_the_open_step_and_run() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("gate", "/gate", 4.0, "fail")]).await;
        fixture.store.submit_pending_message(fixture.request("input", &"initial question ".repeat(70))).await.unwrap();
        let (outcome, ()) = tokio::join!(fixture.advance("working", pending()), async {
            let (stream, _, _, _) = receive(&fixture.model).await;
            fixture.compact().await;
            complete_model(stream, "answer").await;
            let (hook, _, body) = fixture.hook().await;
            fixture.assert_callback(&body, json!({"trigger":"manual","request_id":"compact"}));
            reply(hook, "200 OK", "", r#"{"action":"veto","text":"private response text"}"#).await;
        });
        assert_terminal(outcome.unwrap(), Terminal::Failed, "working");
        let step = fixture.rows("working", "step.ended");
        assert_eq!(step.len(), 1);
        assert_eq!(step[0]["outcome"], "failed");
        let end = fixture.rows("working", "run.ended");
        assert_eq!(end.len(), 1);
        assert_eq!(end[0]["outcome"], "failed");
        let reason = end[0]["stop_reason"]["text"].as_str().unwrap();
        assert!(reason.contains("invalid response") && reason.contains("gate"));
        assert!(!reason.contains("private response text"));
        assert!(fixture.rows("working", "context.compaction").is_empty());
        assert_eq!(fixture.archives.load(Ordering::Relaxed), 0);
    }).await.unwrap();
}

#[tokio::test]
async fn pre_compact_consults_on_reactive_no_cut_and_applies_failure_policy() {
    for hook_fails in [false, true] {
        timeout(BUDGET, async {
            let known = Fixture::new(&[("gate", "/gate", 4.0, "fail")]).await;
            known.seed().await;
            let snapshot: String = known.db.query_row(
                "SELECT value FROM view_tool_state WHERE session_id=?1 AND agent_id=?2 AND key='environment'",
                rusqlite::params![known.session, AGENT], |row| row.get(0),
            ).unwrap();
            let fixture = Fixture::new(&[("gate", "/gate", 4.0, "fail")]).await;
            // Model already knows this environment. Keep exactly one live message to test the no-cut case.
            fixture.db.execute(
                "INSERT INTO view_tool_state (session_id, agent_id, key, value, updated_run, updated_step, product_id)
                 VALUES (?1, ?2, 'environment', ?3, 'seed', 0, ?4)",
                rusqlite::params![fixture.session, AGENT, snapshot, PRODUCT.product_id],
            ).unwrap();
            fixture.store.submit_pending_message(fixture.request("input", "single question")).await.unwrap();
            let (outcome, ()) = tokio::join!(fixture.advance("overflow", pending()), async {
                let (model, _, _, request) = receive(&fixture.model).await;
                let users: Vec<_> = request["input"].as_array().unwrap().iter()
                    .filter(|message| message["role"] == "user").collect();
                assert_eq!(users.len(), 1);
                assert!(users[0]["content"].as_str().unwrap().contains("single question"));
                reply(model, "400 Bad Request", "Content-Type: application/json\r\n",
                    r#"{"error":{"code":"context_length_exceeded"}}"#).await;
                let (hook, _, body) = fixture.hook().await;
                fixture.assert_callback(&body, json!({"trigger":"overflow"}));
                let response = if hook_fails {
                    r#"{"action":"veto"}"#
                } else {
                    r#"{"action":"inject","text":"unused note"}"#
                };
                reply(hook, "200 OK", "", response).await;
            });
            assert_terminal(outcome.unwrap(), Terminal::Failed, "overflow");
            assert_eq!(fixture.rows("overflow", "model.call").len(), 1);
            assert_eq!(fixture.rows("overflow", "step.ended").len(), 1);
            assert_eq!(fixture.archives.load(Ordering::Relaxed), 0);
            let end = fixture.rows("overflow", "run.ended");
            assert_eq!(end.len(), 1);
            let rows = fixture.rows("overflow", "context.compaction");
            if hook_fails {
                assert!(rows.is_empty());
                assert!(end[0]["stop_reason"]["text"].as_str().unwrap().contains("invalid response"));
            } else {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["outcome"], "failed");
                assert!(rows[0].get("hook_notes").is_none());
            }
        }).await.unwrap();
    }
}

#[tokio::test]
async fn pre_compact_times_out_during_the_body_and_keeps_other_hook_notes() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("slow", "/slow", 1.0, "pass"), ("note", "/note", 4.0, "pass")]).await;
        fixture.seed().await;
        fixture.compact().await;
        let (outcome, ()) = tokio::join!(fixture.advance("maintain", pending()), async {
            let (a, path, body) = fixture.hook().await;
            let (b, other, second_body) = fixture.hook().await;
            fixture.assert_callback(&body, json!({"trigger":"manual","request_id":"compact"}));
            assert_eq!(second_body, body);
            let (mut slow, prompt) = match (path.as_str(), other.as_str()) {
                ("/slow", "/note") => (a, b), ("/note", "/slow") => (b, a), pair => panic!("unexpected requests {pair:?}"),
            };
            slow.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 25\r\n\r\n{").await.unwrap();
            reply(prompt, "200 OK", "", r#"{"action":"inject","text":"retained note"}"#).await;
            closed(slow).await;
            let (model, _, _, summary) = receive(&fixture.model).await;
            assert!(summary.to_string().contains("retained note"));
            complete_model(model, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nfixture summary\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        });
        assert_terminal(outcome.unwrap(), Terminal::CompactionDone, "maintain");
        let rows = fixture.rows("maintain", "context.compaction");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "completed");
        assert_eq!(rows[0]["hook_notes"], json!([{"id":"note","text":"retained note"}]));
        assert!(fixture.rows("maintain", "model.call").is_empty());
        assert_eq!(fixture.archives.load(Ordering::Relaxed), 1);
        let diagnostics = fixture.http.diagnostics().snapshot([PRODUCT.product_id, &fixture.session, AGENT]);
        assert_eq!(json!(diagnostics), json!([
            {"timing":"pre_compact","id":"slow","call_count":1,"failure_count":1,"last_failure_reason":"timeout"},
            {"timing":"pre_compact","id":"note","call_count":1,"failure_count":0,"last_failure_reason":null},
        ]));
    }).await.unwrap();
}

#[tokio::test]
async fn pre_compact_is_not_called_when_the_active_context_fits_the_reserve() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("gate", "/gate", 4.0, "fail")]).await;
        fixture.compact().await;
        let outcome = tokio::select! {
            biased;
            _ = fixture.hooks.accept() => panic!("unexpected hook call"),
            _ = fixture.model.accept() => panic!("unexpected summary call"),
            outcome = fixture.advance("empty", pending()) => outcome,
        };
        assert_terminal(outcome.unwrap(), Terminal::CompactionDone, "empty");
        let rows = fixture.rows("empty", "context.compaction");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "skipped");
        assert_eq!(rows[0]["request_id"], "compact");
        assert_eq!(rows[0]["reason"], "Context fits within the reserve budget. Compaction was skipped.");
        assert_eq!(fixture.archives.load(Ordering::Relaxed), 0);
    }).await.unwrap();
}

#[tokio::test]
// @scenario hook-node-reachability@d9a6c54ad810d445
async fn pre_compact_cancels_the_callback_and_reuses_its_key_after_handoff() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("note", "/note", 10.0, "pass")]).await;
        fixture.seed().await;
        fixture.compact().await;
        let (shutdown, cancelled) = oneshot::channel();
        let (outcome, first_body) = tokio::join!(fixture.advance("handoff", async { cancelled.await.unwrap(); }), async {
            let (hook, _, body) = fixture.hook().await;
            shutdown.send(()).unwrap();
            closed(hook).await;
            body
        });
        assert_eq!(outcome.unwrap(), AdvanceOutcome::HandedOff);
        fixture.assert_callback(&first_body, json!({"trigger":"manual","request_id":"compact"}));
        assert!(fixture.rows("handoff", "context.compaction").is_empty());
        let scope = [PRODUCT.product_id, &fixture.session, AGENT];
        assert_eq!(json!(fixture.http.diagnostics().snapshot(scope)), json!([{
            "timing":"pre_compact", "id":"note", "call_count":1,
            "failure_count":0, "last_failure_reason":null,
        }]));
        let (outcome, ()) = tokio::join!(fixture.advance("second-owner", pending()), async {
            let (hook, _, body) = fixture.hook().await;
            assert_eq!(body, first_body);
            reply(hook, "200 OK", "", r#"{"action":"inject","text":"keep after takeover"}"#).await;
            let (model, _, _, body) = receive(&fixture.model).await;
            assert!(body.to_string().contains("keep after takeover"));
            reply(model, "400 Bad Request", "Content-Type: application/json\r\n", r#"{"error":{"code":"bad_request"}}"#).await;
        });
        assert_terminal(outcome.unwrap(), Terminal::CompactionDone, "handoff");
        let rows = fixture.rows("handoff", "context.compaction");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "failed");
        assert_eq!(rows[0]["hook_notes"], json!([{"id":"note","text":"keep after takeover"}]));
        assert_eq!(json!(fixture.http.diagnostics().snapshot(scope)), json!([{
            "timing":"pre_compact", "id":"note", "call_count":2,
            "failure_count":0, "last_failure_reason":null,
        }]));
    }).await.unwrap();
}

#[tokio::test]
async fn step_boundary_skips_diagnostics_for_existing_sources() {
    let fixture = Fixture::new(&[("seen", "/seen", 1.0, "pass"), ("queued", "/queued", 1.0, "pass")]).await;
    let mut config = fixture.config.as_object().unwrap().clone();
    for declaration in config.get_mut("hooks").unwrap().as_array_mut().unwrap() {
        declaration["event"] = json!("step_boundary");
    }
    let run = RunIdentity { product_id: PRODUCT.product_id.to_owned(), session_id: fixture.session.clone(), agent_id: AGENT.into(), run_id: "selected".into() };
    let snapshot = BoundarySnapshot {
        seen_sources: HashSet::from(["hook:seen:selected:step:0".into()]),
        pending: vec![BoundaryMessage {
            arrival: 1, kind: "system_notice", source_key: "hook:queued:selected:step:0".into(),
            title: "Existing notice".into(), body: "Fixture".into(),
            product_input: None,
        }],
        compacted: false,
        hook_states: Default::default(),
    };
    let hook = fixture.http.bind(&fixture.store, PRODUCT.product_id, &fixture.secrets);
    let (injections, applied) = tokio::select! {
        biased;
        _ = fixture.hooks.accept() => panic!("existing sources must skip HTTP callbacks"),
        result = hook.step_boundary_with_state(StepBoundaryRequest { run: &run, is_main: true, point: "step:0", config: &config, snapshot: &snapshot }) => {
            let consult = result.unwrap().unwrap();
            (consult.injections, consult.applied)
        },
    };
    assert!(injections.is_empty());
    // HK-15: a handler that was not asked adopted nothing.
    assert!(applied.is_empty());
    assert!(fixture.http.diagnostics().snapshot([PRODUCT.product_id, &fixture.session, AGENT]).is_empty());
}

#[tokio::test]
// @scenario hook-stop-pending-timeout@e8e6865932487f99
async fn pre_compact_stop_cancels_either_http_wait_and_keeps_registered_notes() {
    for summary_started in [false, true] {
        timeout(BUDGET, async {
            let fixture = Fixture::new(&[("note", "/note", 10.0, "pass")]).await;
            fixture.seed().await;
            fixture.compact().await;
            let callback = fixture.http.bind(&fixture.store, PRODUCT.product_id, &fixture.secrets);
            let tools = FixtureTools { callback: &callback, archives: &fixture.archives };
            let model = fixture.model();
            let (send, hints) = watch::channel(None);
            let (outcome, ()) = tokio::join!(
                advance_with_stop_hints(&fixture.store, fixture.target("stopped"), &model, &tools, pending(), hints),
                async {
                    let (hook, _, _) = fixture.hook().await;
                    let pending = if summary_started {
                        reply(hook, "200 OK", "", r#"{"action":"inject","text":"keep after stop"}"#).await;
                        let (stream, _, _, body) = receive(&fixture.model).await;
                        assert!(body.to_string().contains("keep after stop"));
                        stream
                    } else {
                        hook
                    };
                    let outcome = fixture.store.stop_agent(StopAgent {
                        product: PRODUCT, session_id: &fixture.session, agent_id: AGENT, holder: "other-owner",
                    }).await.unwrap();
                    let StopOutcome::Accepted { run_id, .. } = outcome else { panic!("active run must stop") };
                    send.send(Some(StopHint {
                        run: RunIdentity { product_id: PRODUCT.product_id.to_owned(), session_id: fixture.session.clone(), agent_id: AGENT.into(), run_id },
                        delivery_id: None,
                    })).unwrap();
                    closed(pending).await;
                }
            );
            assert_eq!(outcome.unwrap_err().downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
            let rows = fixture.rows("stopped", "context.compaction");
            if summary_started {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["outcome"], "interrupted");
                assert_eq!(rows[0]["hook_notes"], json!([{"id":"note","text":"keep after stop"}]));
            } else {
                assert!(rows.is_empty());
            }
            assert_eq!(fixture.archives.load(Ordering::Relaxed), 0);
        }).await.unwrap();
    }
}

#[tokio::test]
async fn pre_compact_requires_confirmed_main_config_provenance() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("gate", "/gate", 4.0, "fail")]).await;
        let callback = fixture.http.bind(&fixture.store, PRODUCT.product_id, &fixture.secrets);
        let request = PreCompactRequest {
            run: &RunIdentity { product_id: PRODUCT.product_id.to_owned(), session_id: fixture.session.clone(), agent_id: AGENT.into(), run_id: "unproven".into() },
            config: &EffectiveConfig { source_seq: NonZeroU64::new(42).unwrap(), value: fixture.config.as_object().unwrap().clone().into() },
            step: 0, trigger: CompactionTrigger::Manual, compaction_key: "unproven:0:1",
            request_id: Some("compact"),
            hook_states: empty_hook_states(),
        };
        let result = tokio::select! {
            _ = fixture.hooks.accept() => panic!("a configuration without provenance sent an HTTP request"),
            outcome = callback.consult(request).unwrap() => outcome.unwrap(),
        };
        assert!(matches!(result, PreCompactOutcome::Continue(notes) if notes.is_empty()));
    }).await.unwrap();
}

#[tokio::test]
async fn pre_compact_rejects_non_http_endpoints_and_redirects() {
    timeout(BUDGET, async {
        let fixture = Fixture::new(&[("redirect", "/redirect", 4.0, "pass")]).await;
        let mut invalid = fixture.config.clone();
        let handler = &mut invalid["hooks"][0];
        handler["url"] = json!("file:///synthetic-fixture");
        assert_eq!(
            validate_submit_config(&invalid),
            Err("hooks: url must be an HTTP(S) endpoint")
        );
        let mut encrypted_url = fixture.config.clone();
        let sealed_url = fixture.secrets
            .receive_config(&json!({"url": seal("ftp://127.0.0.1/synthetic-fixture")}))
            .unwrap();
        encrypted_url["hooks"][0]["url"] = sealed_url["url"].clone();
        assert_eq!(validate_submit_config(&encrypted_url), Err("hooks: invalid flat declaration"));
        fixture.seed().await;
        fixture.compact().await;
        let (outcome, ()) = tokio::join!(fixture.advance("redirected", pending()), async {
            let (hook, path, _) = fixture.hook().await;
            assert_eq!(path, "/redirect");
            reply(hook, "302 Found", "Location: file:///synthetic-fixture\r\n", "").await;
            let (model, _, _, _) = receive(&fixture.model).await;
            complete_model(model, "---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\nsummary without a note\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone").await;
        });
        assert_terminal(outcome.unwrap(), Terminal::CompactionDone, "redirected");
        let rows = fixture.rows("redirected", "context.compaction");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["outcome"], "completed");
        assert!(rows[0].get("hook_notes").is_none());
    }).await.unwrap();
}

// @proves HK-01
#[test]
fn hook_events_and_modes_must_match_the_public_contract() {
    let config = |event: &str, mode: &str| {
        let mut hook = json!({"id":"test", "url":"https://example.test/hook", "event":event, "mode":mode});
        if mode == "sync" {
            hook["timeout_s"] = json!(1);
            hook["on_failure"] = json!("pass");
        }
        json!({"hooks":[hook]})
    };
    for timing in ["step_boundary", "pre_tool", "approval", "pre_compact", "stop"] {
        assert_eq!(validate_submit_config(&config(timing, "sync")), Ok(()), "{timing}");
    }
    assert_eq!(validate_submit_config(&config("session_idle", "async")), Ok(()));
    for (event, mode) in [
        ("on_every_keystroke", "sync"), ("tool.ended", "async"), ("stop", "async"), ("session_idle", "sync"),
    ] {
        assert!(validate_submit_config(&config(event, mode)).is_err(), "{event}/{mode}");
    }
}

// @proves HK-01 H-01
#[test]
fn session_idle_rejects_sync_only_fields_and_unsealed_authentication() {
    let hook = json!({"id":"idle", "event":"session_idle", "mode":"async",
        "url":"https://example.test/hook", "timeout_s":2.0, "max_retries":1});
    assert_eq!(validate_submit_config(&json!({"hooks":[hook]})), Ok(()));
    for (field, value) in [
        ("on_failure", json!("pass")),
        ("state_reads", json!({"idle":["revision"]})),
        ("state_writes", json!(["revision"])),
        ("headers", json!({"Authorization":"synthetic-plaintext"})),
    ] {
        let mut invalid = hook.clone();
        invalid[field] = value;
        assert!(validate_submit_config(&json!({"hooks":[invalid]})).is_err(), "{field}");
    }
}

#[test]
fn pre_compact_reply_counts_unicode_scalars() {
    let reply = |count| json!({"action":"inject","text":"🧪".repeat(count)}).to_string();
    assert_eq!(parse_flat_compact_reply(reply(8000).as_bytes()).unwrap().answer.unwrap().text.chars().count(), 8000);
    assert_eq!(parse_flat_compact_reply(reply(8001).as_bytes()), Err(Failure::InvalidResponse));
    assert_eq!(parse_flat_compact_reply(br#"{"action":"pass"}"#).unwrap(), HookReply { answer: None, state: None });
    assert_eq!(parse_flat_compact_reply(br#"{"action":"inject","text":""}"#), Err(Failure::InvalidResponse));
    assert_eq!(parse_flat_compact_reply(br#"{"action":"inject","text":"a","cut":2}"#), Err(Failure::InvalidResponse));
    for title in [Value::Null, json!(1), json!(" \t")] {
        let invalid = json!({"action":"inject", "text":"a", "title": title});
        assert_eq!(parse_flat_compact_reply(invalid.to_string().as_bytes()), Err(Failure::InvalidResponse));
    }
}

// ── HK-15: cross-round state ────────────────────────────────────────────────

/// One `step_boundary` handler, sealed the way a submitted config arrives.
fn boundary_handler(fixture: &Fixture, id: &str, path: &str, on_failure: &str) -> Value {
    json!({
        "id": id, "event": "step_boundary", "mode": "sync",
        "url": format!("HTTP://{}{}", fixture.hooks.local_addr().unwrap(), path),
        "headers": {"Authorization": seal(&format!("Bearer {TOKEN}"))},
        "timeout_s": 4.0, "on_failure": on_failure,
    })
}

/// A fixture whose only hooks are the given `step_boundary` declarations.
async fn boundary_fixture(declare: impl FnOnce(&Fixture) -> Vec<Value>) -> (Fixture, Value) {
    let fixture = Fixture::new(&[]).await;
    let config = fixture.secrets.receive_config(&json!({
        "models": [{"id":"summary-fixture", "provider":"openai-responses",
                    "name":"summary-fixture", "max_retries":0,
                    "base_url":format!("http://{}/v1", fixture.model.local_addr().unwrap())}],
        "hooks": declare(&fixture),
    })).unwrap();
    validate_submit_config(&config).unwrap();
    (fixture, config)
}

impl Fixture {
    /// The read point's identity: what `flat_boundary_payload` hashes for the
    /// `event_id`, with no pending input (so the initial anchor is the run id).
    fn boundary_point(run: &RunIdentity, point: &str) -> String {
        json!([point, run.run_id, Vec::<i64>::new()]).to_string()
    }

    /// Drive one `step_boundary` consultation against the fixture's real HTTP
    /// listener, with the given committed hook states in the snapshot.
    async fn boundary(
        &self, run: &RunIdentity, point: &str, config: &Value, hook_states: HookStates,
    ) -> Result<BoundaryOutcome, PortError> {
        let snapshot = BoundarySnapshot {
            pending: Vec::new(), seen_sources: HashSet::new(), compacted: false, hook_states,
        };
        self.http.consult_boundary(PRODUCT.product_id, &self.secrets, StepBoundaryRequest {
            run, is_main: true, point, config: config.as_object().unwrap(), snapshot: &snapshot,
        }).await
    }
}

fn run_identity(fixture: &Fixture, run_id: &str) -> RunIdentity {
    RunIdentity { product_id: PRODUCT.product_id.to_owned(), session_id: fixture.session.clone(), agent_id: AGENT.into(), run_id: run_id.into() }
}

/// Answer the one callback of a consultation that declares a single handler,
/// and hand back the request it carried.
async fn answer(fixture: &Fixture, path: &str, body: &str) -> Value {
    let (stream, got, _, request) = receive(&fixture.hooks).await;
    assert_eq!(got, path);
    reply(stream, "200 OK", "", body).await;
    request
}

/// Answer every callback of one consultation. Handlers are asked concurrently,
/// so the requests arrive in any order: each is answered by the path it was
/// sent to, and the request bodies come back in the order the paths are listed.
async fn answer_all(fixture: &Fixture, replies: &[(&str, &str)]) -> Vec<Value> {
    let mut arrived = Vec::with_capacity(replies.len());
    for _ in replies {
        let (stream, path, _, body) = receive(&fixture.hooks).await;
        arrived.push((path, stream, body));
    }
    let mut bodies = Vec::with_capacity(replies.len());
    for (path, response) in replies {
        let index = arrived.iter().position(|(got, _, _)| got == path)
            .unwrap_or_else(|| panic!("handler {path:?} was not asked; asked: {:?}", arrived.iter().map(|(got, _, _)| got).collect::<Vec<_>>()));
        let (_, stream, body) = arrived.remove(index);
        reply(stream, "200 OK", "", response).await;
        bodies.push(body);
    }
    bodies
}

fn states(pairs: &[(&str, Value)]) -> HookStates {
    pairs.iter().map(|(id, value)| ((*id).to_owned(), value.as_object().unwrap().clone())).collect()
}

/// The adopted answers as `(hook id, action, state)`, each one checked against
/// the shape the Store requires of a `hook.applied` draft.
fn adopted(consult: &BoundaryConsult) -> Value {
    Value::Array(consult.applied.iter().map(|draft| {
        draft.validate().expect("every adopted draft satisfies the store's declared shape");
        json!([draft.hook_id, draft.action, draft.state])
    }).collect())
}

// @proves HK-02 HK-15
#[tokio::test]
async fn step_boundary_projects_each_handlers_declared_reads_into_a_top_level_state() {
    timeout(BUDGET, async {
        // `tracker` reads two fields, `blind` reads one it never committed, and
        // `plain` declares nothing. All three are asked the same event.
        let (fixture, config) = boundary_fixture(|fixture| {
            let mut tracker = boundary_handler(fixture, "tracker", "/tracker", "pass");
            tracker["state_reads"] = json!({"tracker": ["project_revision", "seen_notes"]});
            tracker["state_writes"] = json!(["project_revision", "seen_notes"]);
            let mut blind = boundary_handler(fixture, "blind", "/blind", "pass");
            blind["state_reads"] = json!({"blind": ["project_revision"]});
            blind["state_writes"] = json!(["project_revision"]);
            vec![tracker, blind, boundary_handler(fixture, "plain", "/plain", "pass")]
        }).await;
        let run = run_identity(&fixture, "projected");
        let hook_states = states(&[
            // `tracker` committed more than it reads: only the declared fields leave.
            ("tracker", json!({"project_revision": "rev-12", "seen_notes": 1, "private": "x"})),
            // Another handler's state never answers for `blind`.
            ("other", json!({"project_revision": "rev-99"})),
        ]);
        let (consult, bodies) = tokio::join!(
            fixture.boundary(&run, "step:1", &config, hook_states),
            answer_all(&fixture, &[("/tracker", r#"{"action":"pass"}"#), ("/blind", r#"{"action":"pass"}"#), ("/plain", r#"{"action":"pass"}"#)]),
        );
        let [tracker, blind, plain] = <[Value; 3]>::try_from(bodies).unwrap();
        assert_eq!(tracker["state"], json!({"tracker": {"project_revision": "rev-12", "seen_notes": 1}}));
        // A declared read with no committed field omits the whole `state` — not
        // an empty object, which would claim the state exists and is empty.
        assert!(blind.get("state").is_none(), "{blind}");
        assert!(plain.get("state").is_none(), "{plain}");
        // The rest of the request is the same for every handler.
        for body in [&tracker, &blind, &plain] {
            assert_eq!(body["event"], "step_boundary");
            assert_eq!(body["session_id"], fixture.session);
            assert_eq!(body["event_id"], hook_event_id(&run, "step_boundary", &Fixture::boundary_point(&run, "step:1")));
            assert_eq!(body["payload"]["phase"], "before_step");
        }
        let consult = consult.unwrap().unwrap();
        assert!(consult.injections.is_empty());
        assert!(consult.applied.is_empty(), "a pass without a state update adopts nothing");
    }).await.unwrap();
}

// @proves HK-10 HK-15
#[tokio::test]
async fn step_boundary_adopts_a_pass_state_and_writes_nothing_for_a_bare_pass() {
    timeout(BUDGET, async {
        let (fixture, config) = boundary_fixture(|fixture| {
            ["keeper", "quiet"].iter().enumerate().map(|(index, id)| {
                let mut handler = boundary_handler(fixture, id, if index == 0 { "/keeper" } else { "/quiet" }, "pass");
                handler["state_writes"] = json!(["project_revision"]);
                handler
            }).collect()
        }).await;
        let run = run_identity(&fixture, "pass-state");
        let (consult, ()) = tokio::join!(
            fixture.boundary(&run, "exec_start", &config, HookStates::new()),
            async {
                answer_all(&fixture, &[
                    ("/keeper", r#"{"action":"pass","state":{"project_revision":"rev-12"}}"#),
                    ("/quiet", r#"{"action":"pass"}"#),
                ]).await;
            },
        );
        let consult = consult.unwrap().unwrap();
        assert!(consult.injections.is_empty());
        // A `pass` with a state update writes one `hook.applied` row naming the
        // read point; a `pass` without one writes no row at all.
        assert_eq!(adopted(&consult), json!([["keeper", "pass", {"project_revision": "rev-12"}]]));
        assert_eq!(consult.applied[0].hook_event, "step_boundary");
        assert_eq!(consult.applied[0].boundary_id, "exec_start");
        assert_eq!(consult.applied[0].event_id, hook_event_id(&run, "step_boundary", &Fixture::boundary_point(&run, "exec_start")));
        assert_eq!((consult.applied[0].title.clone(), consult.applied[0].text.clone()), (None, None));
    }).await.unwrap();
}

// @proves HK-06 HK-15
#[tokio::test]
async fn step_boundary_refuses_a_state_outside_the_declaration_under_either_on_failure() {
    for (on_failure, gate) in [("pass", false), ("fail", true)] {
        timeout(BUDGET, async {
            let (fixture, config) = boundary_fixture(|fixture| {
                [("rogue", "/rogue", on_failure), ("keeper", "/keeper", "pass")].into_iter().map(|(id, path, failure)| {
                    let mut handler = boundary_handler(fixture, id, path, failure);
                    handler["state_writes"] = json!(["project_revision"]);
                    handler
                }).collect()
            }).await;
            let run = run_identity(&fixture, "refused");
            let previous = states(&[("rogue", json!({"project_revision": "rev-12"}))]);
            let (consult, ()) = tokio::join!(
                fixture.boundary(&run, "step:2", &config, previous),
                async {
                    answer_all(&fixture, &[
                        ("/rogue", r#"{"action":"pass","state":{"undeclared":true}}"#),
                        ("/keeper", r#"{"action":"pass","state":{"project_revision":"rev-13"}}"#),
                    ]).await;
                },
            );
            if gate {
                // `fail`: the invalid answer closes the work, and the other
                // handler's valid answer is void with it. Nothing is adopted.
                let failure = consult.unwrap().unwrap_err();
                assert_eq!(failure.handler_id, "rogue");
                assert_eq!(failure.reason, "invalid response");
            } else {
                // `pass`: this handler produces nothing it would have; the run
                // goes on and the other handler's update is adopted alone. The
                // committed state of `rogue` is not replaced anywhere.
                let consult = consult.unwrap().unwrap();
                assert_eq!(adopted(&consult), json!([["keeper", "pass", {"project_revision": "rev-13"}]]));
            }
            // The refusal is counted like any other failed callback (HK-06).
            let diagnostics = json!(fixture.http.diagnostics().snapshot([PRODUCT.product_id, &fixture.session, AGENT]));
            let rogue = diagnostics.as_array().unwrap().iter().find(|entry| entry["id"] == "rogue").expect("the refused handler is on record");
            assert_eq!(rogue["failure_count"], 1);
            assert_eq!(rogue["last_failure_reason"], "invalid response");
        }).await.unwrap();
    }
}

// @proves HK-15
#[tokio::test]
async fn step_boundary_clears_the_whole_state_with_null() {
    timeout(BUDGET, async {
        let (fixture, config) = boundary_fixture(|fixture| {
            let mut tracker = boundary_handler(fixture, "tracker", "/tracker", "pass");
            tracker["state_reads"] = json!({"tracker": ["project_revision"]});
            tracker["state_writes"] = json!(["project_revision"]);
            vec![tracker]
        }).await;
        let run = run_identity(&fixture, "cleared");
        let previous = states(&[("tracker", json!({"project_revision": "rev-12"}))]);
        let (consult, request) = tokio::join!(
            fixture.boundary(&run, "step:3", &config, previous),
            answer(&fixture, "/tracker", r#"{"action":"pass","state":null}"#),
        );
        assert_eq!(request["state"], json!({"tracker": {"project_revision": "rev-12"}}));
        let consult = consult.unwrap().unwrap();
        // `null` clears the handler's whole state: the row carries an explicit null.
        assert_eq!(adopted(&consult), json!([["tracker", "pass", null]]));
    }).await.unwrap();
}

// @proves HK-10 HK-15
#[tokio::test]
async fn step_boundary_keeps_both_a_pass_and_an_inject_that_carry_a_state() {
    timeout(BUDGET, async {
        let (fixture, config) = boundary_fixture(|fixture| {
            [("passthrough", "/pass", "seen"), ("noticer", "/inject", "project_revision")].into_iter().map(|(id, path, field)| {
                let mut handler = boundary_handler(fixture, id, path, "pass");
                handler["state_writes"] = json!([field]);
                handler
            }).collect()
        }).await;
        let run = run_identity(&fixture, "both");
        let (consult, ()) = tokio::join!(
            fixture.boundary(&run, "step:4", &config, HookStates::new()),
            async {
                answer_all(&fixture, &[
                    ("/pass", r#"{"action":"pass","state":{"seen":1}}"#),
                    ("/inject", r#"{"action":"inject","title":"Project","text":"Updated.","state":{"project_revision":"rev-13"}}"#),
                ]).await;
            },
        );
        let consult = consult.unwrap().unwrap();
        // HK-10: the one injection, under its own source key.
        assert_eq!(consult.injections.len(), 1);
        assert_eq!(consult.injections[0].source_key, format!("hook:noticer:{}:step:4", run.run_id));
        assert_eq!((consult.injections[0].title.clone(), consult.injections[0].body.clone()), ("Project".into(), "Updated.".into()));
        // HK-15: both answers keep their own state update, in declaration order.
        assert_eq!(adopted(&consult), json!([
            ["passthrough", "pass", {"seen": 1}],
            ["noticer", "inject", {"project_revision": "rev-13"}],
        ]));
        assert_eq!(consult.applied[1].title.as_deref(), Some("Project"));
        assert_eq!(consult.applied[1].text.as_deref(), Some("Updated."));
    }).await.unwrap();
}

// @proves HK-06 HK-15
#[tokio::test]
async fn a_fail_handler_that_fails_voids_the_other_answers_of_the_same_event() {
    timeout(BUDGET, async {
        let (fixture, config) = boundary_fixture(|fixture| {
            [("noticer", "/inject", "pass"), ("gate", "/gate", "fail")].into_iter().map(|(id, path, failure)| {
                let mut handler = boundary_handler(fixture, id, path, failure);
                handler["state_writes"] = json!(["project_revision"]);
                handler
            }).collect()
        }).await;
        let run = run_identity(&fixture, "voided");
        let (consult, ()) = tokio::join!(
            fixture.boundary(&run, "step:5", &config, HookStates::new()),
            async {
                answer_all(&fixture, &[
                    ("/inject", r#"{"action":"inject","title":"Project","text":"Updated.","state":{"project_revision":"rev-13"}}"#),
                    ("/gate", r#"{"action":"inject","title":"Gate","text":"too long","state":{"undeclared":1}}"#),
                ]).await;
            },
        );
        // The `fail` handler's answer is invalid, so the work closes; the other
        // handler's valid answer is void with it and nothing is adopted.
        let failure = consult.unwrap().unwrap_err();
        assert_eq!(failure.handler_id, "gate");
        assert_eq!(failure.reason, "invalid response");
    }).await.unwrap();
}

/// A `stop` handler, sealed the way a submitted config arrives.
fn stop_handler(fixture: &Fixture, id: &str, path: &str, on_failure: &str, writes: &[&str]) -> Value {
    let mut handler = json!({
        "id": id, "event": "stop", "mode": "sync",
        "url": format!("HTTP://{}{}", fixture.hooks.local_addr().unwrap(), path),
        "headers": {"Authorization": seal(&format!("Bearer {TOKEN}"))},
        "timeout_s": 4.0, "on_failure": on_failure, "state_writes": writes,
    });
    handler["state_reads"] = json!({id: writes});
    handler
}

async fn stop_fixture(declare: impl FnOnce(&Fixture) -> Vec<Value>) -> (Fixture, Value) {
    let fixture = Fixture::new(&[]).await;
    let config = fixture.secrets.receive_config(&json!({"hooks": declare(&fixture)})).unwrap();
    validate_submit_config(&config).unwrap();
    (fixture, config)
}

/// Drive one `stop` gate against the fixture's listener. Nothing was answered
/// for this step before, so every handler is asked.
async fn stop_gate(
    fixture: &Fixture, run: &RunIdentity, config: &Value, hook_states: HookStates,
) -> Result<Result<StopConsult, StopGateFailure>, PortError> {
    let empty = HashSet::new();
    fixture.http.consult_stop(
        PRODUCT.product_id, &fixture.secrets,
        StopGateRequest {
            run, is_main: true, config: config.as_object().unwrap(), step: 7, reason: "completed",
            last_message: Some("done"), pending: &empty, committed: &empty,
            hook_states: empty_hook_states(),
        },
        &hook_states,
    ).await
}

/// The adopted state updates of a `stop` consultation as `(handler, action, state)`.
fn stop_adopted(consult: &StopConsult) -> Value {
    Value::Array(consult.applied.iter().map(|applied| json!([applied.hook_id, applied.action, applied.state])).collect())
}

fn stop_reply(consult: &StopConsult) -> Value {
    match &consult.reply {
        StopGateReply::Pass | StopGateReply::PassWithState(_) => json!("pass"),
        StopGateReply::Held => json!("held"),
        StopGateReply::Veto(veto) | StopGateReply::VetoWithState(veto, _) => json!({"veto": {"source_key": veto.source_key, "text": veto.text}}),
    }
}

// @proves HK-14 HK-15
#[tokio::test]
async fn stop_adopts_the_first_veto_and_keeps_every_pass_state() {
    timeout(BUDGET, async {
        // Two handlers veto, one passes; all three carry a state update.
        let (fixture, config) = stop_fixture(|fixture| vec![
            stop_handler(fixture, "quiet", "/quiet", "pass", &["rounds"]),
            stop_handler(fixture, "first", "/first", "pass", &["vetoes"]),
            stop_handler(fixture, "second", "/second", "pass", &["vetoes"]),
        ]).await;
        let run = run_identity(&fixture, "stop-merge");
        let previous = states(&[
            ("quiet", json!({"rounds": 1})),
            ("first", json!({"vetoes": 1})),
        ]);
        let (consult, bodies) = tokio::join!(
            stop_gate(&fixture, &run, &config, previous),
            answer_all(&fixture, &[
                ("/quiet", r#"{"action":"pass","state":{"rounds":2}}"#),
                ("/first", r#"{"action":"veto","text":"Keep going.","state":{"vetoes":2}}"#),
                ("/second", r#"{"action":"veto","text":"Me too.","state":{"vetoes":9}}"#),
            ]),
        );
        let [quiet, first, second] = <[Value; 3]>::try_from(bodies).unwrap();
        // HK-15: each handler reads back only its own declared fields.
        assert_eq!(quiet["state"], json!({"quiet": {"rounds": 1}}));
        assert_eq!(first["state"], json!({"first": {"vetoes": 1}}));
        // `second` committed nothing: its request carries no `state`.
        assert!(second.get("state").is_none(), "{second}");
        let consult = consult.unwrap().unwrap();
        // HK-14: the first veto in declaration order is the one adopted.
        assert_eq!(stop_reply(&consult), json!({"veto": {
            "source_key": format!("hook:first:{}:7", run.run_id), "text": "Keep going.",
        }}));
        // HK-15: the pass keeps its state, the adopted veto keeps its own, and
        // the superseded veto keeps none.
        assert_eq!(stop_adopted(&consult), json!([
            ["quiet", "pass", {"rounds": 2}],
            ["first", "veto", {"vetoes": 2}],
        ]));
        assert_eq!(consult.applied[1].text.as_deref(), Some("Keep going."));
        // Both rows name the step the gate asked about.
        for applied in &consult.applied {
            assert_eq!(applied.point, format!("{}:7", run.run_id));
        }
    }).await.unwrap();
}

// @proves HK-06 HK-14 HK-15
#[tokio::test]
async fn stop_a_fail_handler_that_fails_closes_the_gate_and_voids_the_other_answers() {
    timeout(BUDGET, async {
        let (fixture, config) = stop_fixture(|fixture| vec![
            stop_handler(fixture, "vetoer", "/vetoer", "pass", &["vetoes"]),
            stop_handler(fixture, "gate", "/gate", "fail", &["vetoes"]),
        ]).await;
        let run = run_identity(&fixture, "stop-voided");
        let (consult, ()) = tokio::join!(
            stop_gate(&fixture, &run, &config, HookStates::new()),
            async {
                answer_all(&fixture, &[
                    ("/vetoer", r#"{"action":"veto","text":"Keep going.","state":{"vetoes":1}}"#),
                    // A state outside the declaration is one more invalid answer.
                    ("/gate", r#"{"action":"pass","state":{"undeclared":1}}"#),
                ]).await;
            },
        );
        // `StopGateReply` is the Runtime's type and has no `Debug`, so the inner
        // result is read by hand.
        let Err(failure) = consult.unwrap() else { panic!("a fail handler that fails closes the gate") };
        assert_eq!(failure.handler_id, "gate");
        assert_eq!(failure.reason, "invalid response");
    }).await.unwrap();
}

// @proves HK-02 HK-15
#[test]
fn the_state_projection_and_the_write_check_follow_the_declaration() {
    // A handler that declares no state omits both fields: an explicit `null` is
    // not a declared shape and admission refuses it.
    let handler = |id: &str, reads: Option<Value>, writes: Option<Value>| {
        let mut declaration = json!({
            "id": id, "url": "http://127.0.0.1/hook", "event": "stop", "mode": "sync",
            "timeout_s": 1, "on_failure": "pass",
        });
        if let Some(reads) = reads { declaration["state_reads"] = reads; }
        if let Some(writes) = writes { declaration["state_writes"] = writes; }
        sync_handlers(&json!([declaration]), "stop").unwrap().pop().unwrap()
    };
    let tracker = handler(
        "tracker",
        Some(json!({"tracker": ["project_revision", "seen_notes"]})),
        Some(json!(["project_revision", "seen_notes"])),
    );
    assert_eq!(tracker.state_reads.as_ref().map(|reads| reads.keys().cloned().collect::<Vec<_>>()), Some(vec!["tracker".into()]));
    assert_eq!(tracker.state_writes, Some(vec!["project_revision".to_owned(), "seen_notes".to_owned()]));
    // An extra key under the handler's own id that it did not declare to read:
    // the projection never lets it out. (`private` could not have been committed
    // under this declaration — see the write check below — it is here to show
    // the read side filters on its own.)
    let committed = states(&[
        ("tracker", json!({"project_revision": "rev-12", "private": 1})),
        ("other", json!({"project_revision": "rev-99"})),
    ]);
    assert_eq!(project_hook_state(&tracker, &committed), Some(json!({"tracker": {"project_revision": "rev-12"}})));
    // No matching field, no own state, no committed state at all: omitted.
    assert_eq!(project_hook_state(&tracker, &states(&[("tracker", json!({"private": 1}))])), None);
    assert_eq!(project_hook_state(&tracker, &states(&[("other", json!({"project_revision": "rev-99"}))])), None);
    assert_eq!(project_hook_state(&tracker, &HookStates::new()), None);
    // A handler that declared no read is never read back.
    let plain = handler("plain", None, None);
    assert_eq!(project_hook_state(&plain, &committed), None);
    // The projection is attached as the request's top-level `state` only when present.
    let payload = json!({"event": "stop", "payload": {}});
    assert_eq!(with_hook_state(&payload, None), payload);
    assert_eq!(with_hook_state(&payload, Some(json!({"plain": {}})))["state"], json!({"plain": {}}));
    assert_eq!(payload.get("state"), None, "the shared payload is not mutated");

    // The write check sees the whole previous state, not only the fields read
    // back. A committed state only ever holds declared keys — admission refuses
    // an update outside the declaration — so the `private` key of the projection
    // fixture is not what a real previous state looks like.
    let own = states(&[("tracker", json!({"project_revision": "rev-12", "seen_notes": 1}))]);
    let previous = own.get("tracker");
    assert_eq!(check_hook_state(&tracker, None, previous).unwrap(), None);
    // Dropping a declared old key (`seen_notes` goes away) is the handler's to do.
    assert_eq!(check_hook_state(&tracker, Some(json!({"project_revision": "rev-13"})), previous).unwrap(), Some(json!({"project_revision": "rev-13"})));
    // A returned key outside the declaration is invalid; the old state stands.
    assert_eq!(check_hook_state(&tracker, Some(json!({"rogue": true})), None).unwrap_err(), Failure::InvalidResponse);
    // Clearing drops every old key, all declared here: valid. With nothing
    // committed it is valid too, and clears nothing.
    assert_eq!(check_hook_state(&tracker, Some(Value::Null), previous).unwrap(), Some(Value::Null));
    assert_eq!(check_hook_state(&tracker, Some(Value::Null), None).unwrap(), Some(Value::Null));
    // A narrower writer: its committed state holds a key it no longer declares.
    // Replacing the whole state or clearing it would drop that key silently, so
    // both are refused while the key is there, and admitted once it is gone.
    let narrowed = handler("narrowed", None, Some(json!(["project_revision"])));
    let stale = states(&[("narrowed", json!({"project_revision": "rev-12", "legacy": true}))]);
    let stale = stale.get("narrowed");
    assert_eq!(check_hook_state(&narrowed, Some(json!({"project_revision": "rev-13"})), stale).unwrap_err(), Failure::InvalidResponse);
    assert_eq!(check_hook_state(&narrowed, Some(Value::Null), stale).unwrap_err(), Failure::InvalidResponse);
    let current = states(&[("narrowed", json!({"project_revision": "rev-12"}))]);
    assert_eq!(check_hook_state(&narrowed, Some(Value::Null), current.get("narrowed")).unwrap(), Some(Value::Null));
    // No declaration at all: every update is invalid, an omitted one is fine.
    assert_eq!(check_hook_state(&plain, Some(Value::Null), None).unwrap_err(), Failure::InvalidResponse);
    assert_eq!(check_hook_state(&plain, None, None).unwrap(), None);
}

// @proves HK-01
#[test]
fn a_synchronous_handler_reads_only_its_own_state() {
    let reads = |id: &str, source: &str| json!({
        "id": id, "url": "http://127.0.0.1/hook", "event": "step_boundary", "mode": "sync",
        "timeout_s": 1, "on_failure": "pass", "state_reads": {source: ["project_revision"]},
    });
    assert_eq!(validate_submit_config(&json!({"hooks": [reads("tracker", "tracker")]})), Ok(()));
    for other in ["neighbor", ""] {
        assert_eq!(validate_submit_config(&json!({"hooks": [reads("tracker", other)]})), Err("hooks: invalid state declaration"));
    }
    assert_eq!(validate_submit_config(&json!({"hooks": [{
        "id": "tracker", "url": "http://127.0.0.1/hook", "event": "step_boundary", "mode": "sync",
        "timeout_s": 1, "on_failure": "pass",
        "state_reads": {"tracker": ["a"], "neighbor": ["b"]},
    }]})), Err("hooks: invalid state declaration"));
    assert_eq!(validate_submit_config(&json!({"hooks": [{
        "id": "tracker", "url": "http://127.0.0.1/hook", "event": "step_boundary", "mode": "sync",
        "timeout_s": 1, "on_failure": "pass", "state_writes": ["a", "a"],
    }]})), Err("hooks: invalid state declaration"));
    // A state declaration is present or absent, never `null`.
    for field in ["state_reads", "state_writes"] {
        let mut hook = json!({
            "id": "tracker", "url": "http://127.0.0.1/hook", "event": "step_boundary", "mode": "sync",
            "timeout_s": 1, "on_failure": "pass",
        });
        hook[field] = Value::Null;
        assert_eq!(validate_submit_config(&json!({"hooks": [hook]})), Err("hooks: invalid flat declaration"), "{field}");
    }
}

fn empty_hook_states() -> &'static HookStates {
    static EMPTY: std::sync::LazyLock<HookStates> = std::sync::LazyLock::new(HookStates::new);
    &EMPTY
}
