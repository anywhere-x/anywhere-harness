//! Commit the Bash projection of an in-memory Device exchange through Runtime.

use std::{future::pending, num::NonZeroU16};

use anywhere_engine_core::{AssistantMessage, Message, PortError, PortFuture, ToolCall};
use anywhere_engine_runtime::{
    execution::{
        AdvanceOutcome, AdvanceTarget, ModelExchange, RunModel, RunTools, Terminal,
        ToolAuthorization, ToolCompletion, advance,
    },
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, ScheduledAdmissionStore, NewSession,
        PreparedUserMessage, ProductSource, SessionAdmission,
    },
};
use rusqlite::Connection;

use super::*;
use crate::device_tools::bash::fixture_completion;

const CALLS: &[&str] = &[
    "absent",
    "wrong-request",
    "wrong-runtime",
    "bad-body",
    "matched",
];
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "bash-receipt-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct ScriptedModel;

impl RunModel for ScriptedModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        context: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let response = if matches!(context.last(), Some(Message::Tool(_))) {
                AssistantMessage {
                    content: "fixture done".into(),
                    ..AssistantMessage::default()
                }
            } else {
                let [
                    Message::User(input),
                    Message::SystemReminder(model),
                    Message::SystemReminder(permission),
                    Message::SystemReminder(workspace),
                ] = context
                else {
                    panic!("expected original fixture input followed by environment baseline");
                };
                assert_eq!(input.content, "synthetic receipt fixture");
                assert_eq!(
                    [
                        model.kind.as_str(),
                        permission.kind.as_str(),
                        workspace.kind.as_str()
                    ],
                    ["model_init", "permission_init", "workspace_init"]
                );
                AssistantMessage {
                    tool_calls: CALLS
                        .iter()
                        .map(|id| ToolCall {
                            id: (*id).into(),
                            name: "Bash".into(),
                            side_effect: true,
                            ..ToolCall::default()
                        })
                        .collect(),
                    ..AssistantMessage::default()
                }
            };
            ModelExchange {
                outcome: Ok(response),
                retries: Vec::new(),
                forwarding: None,
                transport: None,
                timing: None,
            }
        })
    }
}

struct LoopbackTools;

impl RunTools for LoopbackTools {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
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
        Box::pin(async move { fixture_completion(call, loopback(&call.id).await) })
    }
}

async fn loopback(call_id: &str) -> Result<Value, DeviceError> {
    let (worker, mut peer) = duplex(4096);
    let (mut output, mut input) = split(worker);
    let (_shutdown, mut stop) = watch::channel(false);
    let (ready, mut head) = mpsc::channel(1);
    let deadline = Instant::now() + TEST_BUDGET;
    let (request, completion) = fixture_request(
        "original-request",
        "exec",
        Some(authorization(deadline, ready)),
    );
    let worker = fixture_serve_request(&mut input, &mut output, request, &mut stop);
    let peer = async move {
        head.recv().await.unwrap().send(Ok(())).unwrap();
        let original = frame(&mut peer).await;
        assert_eq!(original["request_id"], "original-request");
        assert_eq!(original["operation"], "exec");
        if call_id == "absent" {
            return;
        }
        let mut reply = json!({
            "runtime_instance_id":"fixture-runtime",
            "request_id":original["request_id"],"operation":original["operation"],
            "state":"completed","result_certainty":"known",
            "result":{"outcome":"backgrounded","output":"fixture","exit_code":null,
                "truncated":false,"timed_out":false,"backgrounded":true,
                "process_id":format!("process-{call_id}"),"log_path":"/fixture/process.log","reason":"budget"}
        });
        match call_id {
            "wrong-request" => reply["request_id"] = json!("different-request"),
            "wrong-runtime" => reply["runtime_instance_id"] = json!("different-runtime"),
            "bad-body" => reply["result"]["reason"] = json!("unsupported"),
            "matched" => (),
            _ => panic!("unexpected fixture call"),
        }
        let bytes = serde_json::to_vec(&reply).unwrap();
        peer.write_u32(bytes.len() as u32).await.unwrap();
        peer.write_all(&bytes).await.unwrap();
    };
    let (_, ()) = tokio::join!(worker, peer);
    completion.await.unwrap()?.decode()
}

#[tokio::test]
async fn bash_bad_receipts_end_as_unknown_and_register_no_process() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("fixture.db");
    let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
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
        panic!("expected fresh fixture session");
    };
    let config = json!({"model":{"name":"fixture","provider":"openai-responses"}});
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: "m",
            request_id: "input",
            body: "synthetic receipt fixture",
            title: None,
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let target = AdvanceTarget {
        product_id: PRODUCT.product_id,
        session_id: &session,
        agent_id: "m",
        proposed_run_id: "r-receipts",
        holder: "fixture-node",
    };
    let outcome = timeout(
        Duration::from_secs(12),
        advance(&store, target, &ScriptedModel, &LoopbackTools, pending()),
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
    let dispatches: i64 = db
        .query_row(
            "SELECT count(*) FROM journal WHERE type='tool.dispatched'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(dispatches as usize, CALLS.len());
    for id in CALLS {
        let raw: String = db.query_row("SELECT content FROM journal WHERE type='tool.ended' AND json_extract(content,'$.call_id')=?1", [id], |row| row.get(0)).unwrap();
        let ended: Value = serde_json::from_str(&raw).unwrap();
        if *id == "matched" {
            assert_eq!(ended["outcome"], "completed");
            assert_eq!(ended["background_process"]["process_id"], "process-matched");
        } else {
            assert_eq!(ended["outcome"], "interrupted", "{id}");
            assert_eq!(ended["error"]["code"], "RESULT_UNKNOWN", "{id}");
            assert!(ended.get("background_process").is_none(), "{id}");
        }
    }
    let mut registered = db
        .prepare("SELECT call_id, process_id FROM background_process")
        .unwrap();
    let rows = registered
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows, [("matched".into(), "process-matched".into())]);
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
