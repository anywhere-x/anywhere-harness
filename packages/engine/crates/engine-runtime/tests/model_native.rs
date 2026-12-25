use std::future::pending;
use std::num::NonZeroU16;
use std::path::PathBuf;
use std::time::Duration;

use anywhere_engine_core::{ModelFailed, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::context_projection::{self, ProjectionTools};
use anywhere_engine_runtime::execution::{
    AdvanceOutcome, AdvanceTarget, ResponsesRunModel, RunTools, Terminal, ToolAuthorization,
    ToolCompletion, advance,
};
use anywhere_engine_runtime::model_http::{ResponsesClient, ResponsesTool};
use anywhere_engine_runtime::model_port::ModelPolicy;
use anywhere_engine_runtime::run_state::EffectiveConfig;
use anywhere_engine_store::providers::sqlite::SqliteProvider;
use anywhere_engine_store::store::observe::{ObserveStore, ObserveTarget};
use anywhere_engine_store::store::{
    ChildDispatch, ChildPermission, CreateSessionWithBackground, CreationBackground,
    NewSession, PreparedUserMessage, ProductSource, SessionAdmission,
    ScheduledAdmissionStore, ToolDeliveryAction,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::Notify;

#[path = "support/model_native_http.rs"]
mod model_native_http;
use model_native_http::{PROTOCOLS, RESPONSES, assert_native, assert_no_native, assert_tool_pair, serve};

const LIMIT: Duration = Duration::from_secs(10);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "native-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const DISPATCH: &str = "DispatchSubagent";

struct Fixture {
    _root: tempfile::TempDir,
    db: PathBuf,
    store: SqliteProvider,
    session: String,
    base: String,
    provider: &'static str,
}

impl Fixture {
    async fn start(base: String, provider: &'static str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')", [PRODUCT.product_id]).unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("new session expected")
        };
        Self {
            _root: root,
            db: path,
            store,
            session,
            base,
            provider,
        }
    }

    async fn send(&self, request: &str, model: &str) {
        let config = json!({
            "system_prompt":"fixture system",
            "subagents":[{"name":"reader"}],
            "model":{"provider":self.provider,"base_url":self.base,"name":model,"id":request,
                "max_retries":0,"timeout_s":10,"output_idle_timeout_s":10}
        });
        self.store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "m",
                request_id: request,
                body: "fixture input",
                title: None,
                metadata: None,
                config: &pending_config(config.as_object().unwrap()),
            })
            .await
            .unwrap();
    }

    fn target<'a>(&'a self, run: &'a str, holder: &'a str) -> AdvanceTarget<'a> {
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: "m",
            proposed_run_id: run,
            holder,
        }
    }

    async fn assert_no_persisted_payload(&self) {
        let leaked: i64 = Connection::open(&self.db).unwrap().query_row(
            "SELECT count(*) FROM journal WHERE content LIKE '%ciphertext-fixture-%' OR content LIKE '%signature-fixture-%' OR content LIKE '%\"continuation\"%'",
            [], |row| row.get(0),
        ).unwrap();
        assert_eq!(leaked, 0);
        let target = ObserveTarget {
            session_id: &self.session,
            agent_id: "m",
        };
        let snapshot = self.store.context_with_wire(PRODUCT, target).await.unwrap();
        let preview = context_projection::project(&snapshot, ProjectionTools::default())
            .unwrap()
            .unwrap()
            .wire;
        let distribution = &preview["token_distribution"];
        assert_eq!(distribution["basis"], "estimate");
        assert!(distribution["total_estimated"].as_u64().unwrap() > 0);
        assert_no_native(&preview["request"]);
        let context = snapshot.into_json(&self.session, "m", false);
        let rendered = context.to_string();
        assert!(!rendered.contains("ciphertext-fixture-"));
        assert!(!rendered.contains("signature-fixture-"));
        assert!(!rendered.contains("\"continuation\""));
    }
}

struct FixtureTools<'a> {
    fixture: &'a Fixture,
    pause: Option<&'a Notify>,
}

impl RunTools for FixtureTools<'_> {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        assert_eq!(call.name, "Fixture");
        Box::pin(async {
            Ok(ToolAuthorization::Allow {
                basis: Default::default(),
            })
        })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            if let Some(pause) = self.pause {
                pause.notify_one();
                return pending().await;
            }
            let (request, model) = match call.id.as_str() {
                "same-call" => ("same-source-new-id", "source-a"),
                "same-call-2" => ("switch", "source-b"),
                "same-call-3" => ("switch-back", "source-a"),
                _ => panic!("unexpected tool identity"),
            };
            self.fixture.send(request, model).await;
            ToolCompletion::Result(ToolMessage::new(
                call,
                "fixture result",
                ToolStatus::Completed,
            ))
        })
    }
}

fn declare_tools(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(vec![declared_tool("Fixture")])
}

fn declare_dispatch_tool(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(vec![declared_tool(DISPATCH)])
}

fn declared_tool(name: &str) -> ResponsesTool {
    ResponsesTool {
        custom_grammar: None,
        name: name.into(),
        description: "Returns a fixture value".into(),
        parameters: json!({"type":"object"}),
        side_effect: false,
        inbox_wait_only: false,
        title: None,
    }
}

// @scenario responses-continuation@62e077b875bac4d2
// @proves PV-08
#[tokio::test]
// @scenario context-time-awareness@e85cda67aa5a4248
async fn complete_native_history_replays_with_final_tool_ids_only_for_the_matching_source() {
    for (provider, path) in PROTOCOLS {
        let (base, worker) = serve(
            provider,
            path,
            "Fixture",
            &[
                Some("a-first"),
                Some("a-repeat"),
                Some("b-first"),
                None,
                None,
            ],
        );
        let fixture = Fixture::start(base, provider).await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools);
        let tools = FixtureTools {
            fixture: &fixture,
            pause: None,
        };
        for run in ["first-run", "next-run"] {
            fixture.send(run, "source-a").await;
            let outcome = tokio::time::timeout(
                LIMIT,
                advance(
                    &fixture.store,
                    fixture.target(run, "worker"),
                    &model,
                    &tools,
                    pending(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                matches!(outcome, AdvanceOutcome::Finished { run: actual, terminal: Terminal::ModelCompleted } if actual.run_id == run)
            );
        }
        let requests = worker.join().unwrap();
        let [start, repeated, switched, returned, next_run] = requests.as_slice() else {
            panic!("expected five HTTP requests")
        };
        assert_eq!(
            requests
                .iter()
                .map(|request| request["model"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["source-a", "source-a", "source-b", "source-a", "source-a"]
        );
        for request in [start, switched, next_run] {
            assert_no_native(request);
        }
        assert_native(provider, repeated, "a-first", "same-call");
        let occurred_at: f64 = Connection::open(&fixture.db)
            .unwrap()
            .query_row(
                "SELECT occurred_at FROM journal WHERE type = 'tool.ended' AND call_id = 'same-call' ORDER BY seq LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let ended_at = chrono::DateTime::from_timestamp(occurred_at.floor() as i64, 0)
            .unwrap()
            .with_timezone(&chrono::Local)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        let expected = format!("<tool-result ended_at=\"{ended_at}\"");
        let contains_time = |value: &Value| match value {
            Value::String(text) => text.contains(&expected),
            _ => false,
        };
        if provider == RESPONSES {
            assert!(repeated["input"].as_array().unwrap().iter().any(|item| {
                item["type"] == "function_call_output" && contains_time(&item["output"])
            }));
        } else {
            assert!(repeated["messages"].as_array().unwrap().iter()
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .any(|item| item["type"] == "tool_result" && contains_time(&item["content"])));
        }
        assert_native(provider, returned, "a-first", "same-call");
        assert_native(provider, returned, "a-repeat", "same-call-2");
        assert_tool_pair(provider, returned, "same-call-3");
        assert_tool_pair(provider, next_run, "same-call-2");
        let rendered = returned.to_string();
        for marker in [
            "ciphertext-fixture-b-first",
            "signature-fixture-b-first",
            "ciphertext-fixture-unfinished",
        ] {
            assert!(!rendered.contains(marker));
        }
        fixture.assert_no_persisted_payload().await;
    }
}

// @scenario responses-continuation@62e077b875bac4d2
// @proves PV-08
#[tokio::test]
async fn truncated_or_unsigned_output_uses_ordinary_history_within_the_same_claim() {
    const TURNS: [&[Option<&str>]; 2] = [&[Some("truncated"), None], &[Some("unsigned"), None]];
    for (provider, path) in PROTOCOLS {
        for turns in TURNS {
            let (base, worker) = serve(provider, path, "Fixture", turns);
            let fixture = Fixture::start(base, provider).await;
            fixture.send("start", "source-a").await;
            let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
            let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools);
            let tools = FixtureTools {
                fixture: &fixture,
                pause: None,
            };
            let outcome = tokio::time::timeout(
                LIMIT,
                advance(
                    &fixture.store,
                    fixture.target("one-run", "worker"),
                    &model,
                    &tools,
                    pending(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(matches!(
                outcome,
                AdvanceOutcome::Finished {
                    terminal: Terminal::ModelCompleted,
                    ..
                }
            ));
            let requests = worker.join().unwrap();
            assert_eq!(requests[1]["model"], "source-a");
            assert_no_native(&requests[1]);
            assert_tool_pair(provider, &requests[1], "same-call");
            fixture.assert_no_persisted_payload().await;
        }
    }
}

// @scenario responses-continuation@62e077b875bac4d2
// @proves PV-08
#[tokio::test]
async fn handoff_resumes_the_same_run_with_ordinary_history() {
    for (provider, path) in PROTOCOLS {
        let (base, worker) = serve(provider, path, "Fixture", &[Some("a-first"), None]);
        let fixture = Fixture::start(base, provider).await;
        fixture.send("start", "source-a").await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools);
        let dispatched = Notify::new();
        let tools = FixtureTools {
            fixture: &fixture,
            pause: Some(&dispatched),
        };
        let shutdown = async {
            dispatched.notified().await;
            fixture.assert_no_persisted_payload().await;
        };
        let handoff = tokio::time::timeout(
            LIMIT,
            advance(
                &fixture.store,
                fixture.target("same-run", "old-worker"),
                &model,
                &tools,
                shutdown,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(handoff, AdvanceOutcome::HandedOff);
        fixture.assert_no_persisted_payload().await;
        let resumed = tokio::time::timeout(
            LIMIT,
            advance(
                &fixture.store,
                fixture.target("unused-proposal", "new-worker"),
                &model,
                &tools,
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            matches!(resumed, AdvanceOutcome::Finished { run: actual, terminal: Terminal::ModelCompleted } if actual.run_id == "same-run")
        );
        let requests = worker.join().unwrap();
        assert_no_native(&requests[1]);
        assert_tool_pair(provider, &requests[1], "same-call");
        fixture.assert_no_persisted_payload().await;
    }
}

struct DispatchDelivery;

impl RunTools for DispatchDelivery {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        assert_eq!(call.name, DISPATCH);
        Box::pin(async {
            Ok(ToolAuthorization::Delivery {
                basis: Default::default(),
                action: ToolDeliveryAction::CreateSubagent(ChildDispatch {
                    definition_name: "reader".into(),
                    agent_name: None,
                    title: None,
                    task: "read fixture".into(),
                    config: Default::default(),
                    permission: ChildPermission::Inherit,
                    background: Vec::new(),
                    workspaces: None,
                }),
                result: ToolMessage::new(call, "fixture dispatched", ToolStatus::Completed),
            })
        })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        panic!("the Store commits this dispatch")
    }
}

// @scenario responses-continuation@62e077b875bac4d2
#[tokio::test]
async fn atomic_subagent_dispatch_replays_native_reply_in_the_next_model_request() {
    for (provider, path) in PROTOCOLS {
        let (base, worker) = serve(provider, path, DISPATCH, &[Some("a-first"), None]);
        let fixture = Fixture::start(base, provider).await;
        fixture.send("start", "source-a").await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_dispatch_tool);
        let result = tokio::time::timeout(
            LIMIT,
            advance(
                &fixture.store,
                fixture.target("one-run", "worker"),
                &model,
                &DispatchDelivery,
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(
            result,
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));

        let requests = worker.join().unwrap();
        assert_no_native(&requests[0]);
        assert_native(provider, &requests[1], "a-first", "same-call");
        assert_tool_pair(provider, &requests[1], "same-call");
        fixture.assert_no_persisted_payload().await;
    }
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
