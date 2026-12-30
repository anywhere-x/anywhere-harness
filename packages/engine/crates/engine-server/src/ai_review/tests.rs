use std::{future::pending, num::NonZeroU16, sync::atomic::{AtomicUsize, Ordering}};

use anywhere_engine_core::{AssistantMessage, PortError, ToolCall, ToolMessage, ToolStatus, Value as Argument};
use anywhere_engine_runtime::{
    execution::{AdvanceOutcome, AdvanceTarget, ApprovedTool, ApprovedToolAuthorization, ModelExchange,
        RunModel, RunTools, ToolAuthorization, ToolCompletion, advance},
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::{providers::sqlite::SqliteProvider, store::{
    CreateSessionWithBackground, CreationBackground,
    ApprovalAnswer, ApprovalReviewer, ApprovedAction, BlockInvalidArgument,
    ScheduledAdmissionStore,
    BlockPatrolKind, BlockTarget, BlockingStore, NewSession, PreparedUserMessage, ProductSource,
    SessionAdmission, StopAgent, StopStore,
}};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use rand::rngs::OsRng;
use rsa::RsaPrivateKey;
use rusqlite::Connection;
use serde_json::{Map, Value};
use tokio::time::timeout;

use super::*;
use crate::{realtime::LocalObservation, secrets::MasterKeyring};

#[cfg(any(target_os = "macos", target_os = "linux"))]
mod https;

const WAIT: Duration = Duration::from_secs(30);
const AGENT: &str = "actual-main";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "review-fixture", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};

struct Fixture {
    _directory: tempfile::TempDir,
    store: SqliteProvider,
    db: Connection,
    session: String,
    stop: watch::Sender<bool>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(8).unwrap()).await.unwrap();
        let db = Connection::open(path).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db.execute("INSERT INTO products (id,name,public_key_pem,created_at) VALUES (?1,?1,'fixture','fixture')", [PRODUCT.product_id]).unwrap();
        let SessionAdmission::Created(session) = store.create_session_current(
            NewSession {
                product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("isolated fixture session"); };
        let (stop, _) = watch::channel(false);
        Self { _directory: directory, store, db, session, stop }
    }

    async fn send(&self, id: &str, body: &str, model: Value, deadline: Duration) {
        let config = json!({"agent_label":"Fixture Agent","permission":{
            "attitude":"ai_review","reviewer":{"model":model,"timeout_s":deadline.as_secs_f64()}
        }});
        self.store.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &self.session, agent_id: AGENT, request_id: id,
            body, title: None, config: &pending_config(config.as_object().unwrap()), metadata: None,
        }).await.unwrap();
    }

    async fn advance(&self, run: &str, model: bool, tools: &impl RunTools) -> AdvanceOutcome {
        advance(&self.store, AdvanceTarget {
            product_id: PRODUCT.product_id, session_id: &self.session, agent_id: AGENT, proposed_run_id: run, holder: run,
        }, &FixtureModel(model), tools, pending()).await.unwrap()
    }

    fn rows(&self, run: &str, kind: &str) -> Vec<(u64, Value)> {
        self.db.prepare("SELECT seq, content FROM journal WHERE run_id = ?1 AND type = ?2 ORDER BY seq").unwrap()
            .query_map([run, kind], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))).unwrap()
            .map(|row| {
                let (seq, value) = row.unwrap();
                (u64::try_from(seq).unwrap(), serde_json::from_str(&value).unwrap())
            })
            .collect()
    }

    async fn end(&self, run: &str) -> Value {
        timeout(WAIT, async {
            loop {
                let rows = self.rows(run, "approval.ended");
                if let [(_, end)] = rows.as_slice() { return end.clone(); }
                assert!(rows.is_empty(), "one approval conclusion");
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("approval end was not recorded")
    }

    fn target(&self, tools: &Tools, run: &str) -> AiReviewTarget {
        let targets = tools.submissions.lock().unwrap();
        let [target] = targets.as_slice() else { panic!("exactly one submission"); };
        let rows = self.rows(run, "approval.started");
        let [(seq, start)] = rows.as_slice() else { panic!("one start"); };
        assert_eq!(target.session_id, self.session);
        assert_eq!(target.agent_id, AGENT);
        assert_eq!(target.run_id, run);
        assert_eq!(target.started_seq, *seq);
        assert_eq!(target.block_id, start["block_id"]);
        assert_eq!(target.call_id, start["call_id"]);
        assert_eq!(start["reviewer"], "ai");
        target.clone()
    }
}

struct FixtureModel(bool);
impl RunModel for FixtureModel {
    type Forwarding = ();

    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, context: &'a [Message], _: Option<()>)
        -> PortFuture<'a, ModelExchange<()>>
    {
        let proposal = self.0 && !context.iter().any(|entry| matches!(entry, Message::Tool(_)));
        Box::pin(async move {
            let message = if proposal {
                AssistantMessage { tool_calls: vec![ToolCall {
                    id: "approved-call".into(), name: "Bash".into(),
                    arguments: [
                        ("command".into(), Argument::String("cat frozen".into())),
                        ("intent".into(), Argument::String("Read the frozen fixture".into())),
                    ].into(),
                    ..ToolCall::default()
                }], ..AssistantMessage::default() }
            } else {
                AssistantMessage { content: "excluded assistant reply".into(), ..AssistantMessage::default() }
            };
            ModelExchange { outcome: Ok(message), retries: Vec::new(), forwarding: None, transport: None, timing: None }
        })
    }
}

struct Tools {
    deadline: Duration,
    submissions: Mutex<Vec<AiReviewTarget>>,
    sent: AtomicUsize,
}

impl Tools {
    fn new(deadline: Duration) -> Self {
        Self { deadline, submissions: Mutex::new(Vec::new()), sent: 0.into() }
    }
}

impl RunTools for Tools {
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            Ok(ToolAuthorization::Ask {
                // A Bash call that states an intent, the shape a real approval has: the review input carries the
                // agent's own words next to the command they describe, so the criteria can ask whether they agree.
                action: ApprovedAction {
                    name: "Bash".into(), title: "Read the frozen fixture".into(),
                    arguments: Map::from_iter([
                        ("command".into(), json!("cat frozen")), ("intent".into(), json!("Read the frozen fixture")),
                    ]),
                    resolved_paths: None, resolved_file: None, bash_execution: None, device_directories: None, mcp_execution: None,
                },
                basis: Map::from_iter([
                    ("verdict".into(), json!("ask")), ("reason".into(), json!("The fixture requires review")),
                    ("in_sandbox".into(), json!(false)),
                ]),
                reviewer: ApprovalReviewer::Ai,
                timeout: self.deadline,
            })
        })
    }

    fn submit_ai_review(&self, target: AiReviewTarget) {
        self.submissions.lock().unwrap().push(target);
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        panic!("unapproved call")
    }

    fn revalidate_approved<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall, _: &'a ApprovedTool<'a>)
        -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>>
    {
        assert_eq!(call.arguments["command"], Argument::String("cat frozen".into()));
        Box::pin(async { Ok(ApprovedToolAuthorization::Allow) })
    }

    fn execute_approved<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall, _: &'a ApprovedTool<'a>)
        -> PortFuture<'a, ToolCompletion>
    {
        assert_eq!(self.sent.fetch_add(1, Ordering::SeqCst), 0);
        assert_eq!(call.arguments["command"], Argument::String("cat frozen".into()));
        Box::pin(async { ToolCompletion::Result(ToolMessage::new(call, "frozen read", ToolStatus::Completed)) })
    }
}

fn codec() -> Arc<SecretCodec> {
    let master = BASE64.encode([0x27; 32]);
    Arc::new(SecretCodec::new(key().clone(), Some(
        MasterKeyring::from_base64([("fixture", master.as_str())], "fixture").unwrap(),
    )).unwrap())
}

fn key() -> &'static Arc<RsaPrivateKey> {
    static KEY: std::sync::OnceLock<Arc<RsaPrivateKey>> = std::sync::OnceLock::new();
    KEY.get_or_init(|| Arc::new(RsaPrivateKey::new(&mut OsRng, 2048).unwrap()))
}

#[tokio::test]
async fn failed_approval_start_never_submits_a_review() {
    let fixture = Fixture::new().await;
    let tools = Tools::new(WAIT);
    fixture.send("reject-start", "owned fixture", Value::Null, WAIT).await;
    fixture.db.execute_batch(
        "CREATE TRIGGER reject_approval_start BEFORE INSERT ON journal WHEN NEW.type = 'approval.started'
         BEGIN SELECT RAISE(ABORT, 'fixture rejects approval write'); END;",
    ).unwrap();
    let outcome = advance(
        &fixture.store,
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: AGENT,
            proposed_run_id: "no-ack",
            holder: "no-ack",
        },
        &FixtureModel(true),
        &tools,
        pending(),
    ).await;
    assert!(outcome.is_err());
    assert!(fixture.rows("no-ack", "approval.started").is_empty());
    assert!(tools.submissions.lock().unwrap().is_empty());
}

#[test]
fn review_verdict_shape_is_bounded_and_closed() {
    assert!(parse_decision(r#"{"decision":"allow","risk":"low","reason":"Good"}"#).is_some());
    for bad in [
        r#"{"decision":"allow","risk":"low","reason":"  "}"#,
        r#"{"decision":"maybe","risk":"low","reason":"Good"}"#,
        r#"{"decision":"allow","risk":"very-low","reason":"Good"}"#,
        r#"{"decision":"allow","risk":"low","reason":"Good","tool":"other"}"#,
        r#"{"decision":"deny","decision":"allow","risk":"low","reason":"Good"}"#,
        r#"{"decision":"allow","risk":"low","reason":"Good"} {}"#,
    ] {
        assert!(parse_decision(bad).is_none());
    }
    assert!(parse_decision(&" ".repeat(MAX_VERDICT + 1)).is_none());
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
