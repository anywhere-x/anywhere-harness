use std::future::pending;
use std::num::NonZeroU16;
use std::sync::Mutex;

use anywhere_engine_core::{
    Attachment, ModelFailed, PortError, PortFuture, SystemReminder, ToolCall, ToolMessage,
    ToolStatus,
};
use anywhere_engine_runtime::{
    context_projection::{self, ProjectionTools},
    execution::{
        AdvanceOutcome, AdvanceTarget, ResponsesRunModel, RunTools, Terminal, ToolAuthorization,
        ToolCompletion, advance,
    },
    model_http::{ModelAttachmentReader, ResponsesClient, ResponsesTool},
    model_port::ModelPolicy,
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, NormalizedImage, PreparedUserMessage, ProductSource,
        ScheduledAdmissionStore, SessionAdmission,
        observe::{ObserveStore, ObserveTarget},
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::Connection;
use serde_json::{Value, json};

use super::{
    CHAT, MESSAGES, Mock, Reply, WAIT, chat_delta, complete_anthropic, complete_chat, event,
};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "media-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const RESPONSES: &str = "openai-responses";
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aJ1sAAAAASUVORK5CYII=";
const GIF: &str = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7";
const USER_PATH: &str = "/fixture/media/user.png";
const TOOL_PATH: &str = "/fixture/media/tool.gif";
const MISSING_PATH: &str = "/fixture/media/missing.png";
const FILTERED_PATH: &str = "/fixture/media/filtered.jpeg";

#[derive(Default)]
struct Device {
    reads: Mutex<Vec<(String, String)>>,
}

impl ModelAttachmentReader for Device {
    fn read_attachment<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        attachment: &'a Attachment,
        max_bytes: usize,
    ) -> PortFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            assert_eq!(run.agent_id, "m");
            assert_eq!(attachment.device_id, "fixture-device");
            assert_eq!(config.value["model"]["input_types"], json!(["image/[gp]*"]));
            assert_eq!(max_bytes as u64, attachment.size);
            self.reads
                .lock()
                .unwrap()
                .push((run.run_id.clone(), attachment.path.clone()));
            match attachment.path.as_str() {
                USER_PATH => Some(STANDARD.decode(PNG).unwrap()),
                TOOL_PATH => Some(STANDARD.decode(GIF).unwrap()),
                MISSING_PATH => Some(vec![0, 1]), // short Device response must never be encoded
                unexpected => panic!("unexpected media read for {unexpected}"),
            }
        })
    }
}

fn reference(path: &str, mime: &str, size: usize) -> NormalizedImage {
    NormalizedImage {
        device_id: "fixture-device".into(),
        path: path.into(),
        mime_type: mime.into(),
        filename: path.rsplit('/').next().unwrap().into(),
        size: size as u64,
        tokens_estimated: Some(1),
    }
}

struct Tools;

impl RunTools for Tools {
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
        Box::pin(async move {
            let result = match call.id.as_str() {
                "first" => {
                    let image =
                        reference(TOOL_PATH, "image/gif", STANDARD.decode(GIF).unwrap().len());
                    let mut result = ToolMessage::new(
                        call,
                        format!("<tool & result>{}", "界".repeat(2_000)),
                        ToolStatus::Completed,
                    );
                    result.attachments.push(Attachment {
                        uri: None,
                        device_id: image.device_id,
                        path: image.path,
                        mime_type: image.mime_type,
                        filename: image.filename,
                        size: image.size,
                        tokens_estimated: image.tokens_estimated,
                    });
                    result.system_reminders.push(SystemReminder {
                        kind: "fixture".into(),
                        content: "one & reminder".into(),
                        ..Default::default()
                    });
                    result
                }
                "second" => ToolMessage::new(call, "second tool result", ToolStatus::Completed),
                _ => panic!("unrecognized fixture call"),
            };
            ToolCompletion::Result(result)
        })
    }
}

fn tools(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(vec![ResponsesTool {
        custom_grammar: None,
        name: "Fixture".into(),
        description: "Returns a synthetic value".into(),
        parameters: json!({"type":"object"}),
        side_effect: true,
        inbox_wait_only: false,
        title: None,
    }])
}

fn tool_reply(protocol: &str) -> String {
    match protocol {
        RESPONSES => {
            let output = ["first", "second"].map(|id| {
                json!({"type":"function_call","call_id":id,"name":"Fixture","arguments":"{}","status":"completed"})
            });
            event("response.completed", json!({"response":{"status":"completed","output":output}}))
        },
        CHAT => {
            chat_delta(
                json!({"tool_calls":[
                    {"index":0,"id":"first","type":"function","function":{"name":"Fixture","arguments":"{}"}},
                    {"index":1,"id":"second","type":"function","function":{"name":"Fixture","arguments":"{}"}}
                ]}),
                Value::Null,
            ) + &chat_delta(json!({}), json!("tool_calls"))
                + "data: [DONE]\r\n\r\n"
        }
        MESSAGES => {
            let mut stream = event("message_start", json!({"message":{}}));
            for (index, id) in ["first", "second"].into_iter().enumerate() {
                stream += &event(
                    "content_block_start",
                    json!({"index":index,"content_block":{"type":"tool_use","id":id,"name":"Fixture","input":{}}}),
                );
                stream += &event("content_block_stop", json!({"index":index}));
            }
            stream
                + &event("message_delta", json!({"delta":{"stop_reason":"tool_use"}}))
                + &event("message_stop", json!({}))
        }
        _ => unreachable!(),
    }
}

fn assert_image(protocol: &str, block: &Value, mime: &str, base64: &str) {
    let expected = match protocol {
        RESPONSES => {
            json!({"type":"input_image","image_url":format!("data:{mime};base64,{base64}")})
        }
        CHAT => {
            json!({"type":"image_url","image_url":{"url":format!("data:{mime};base64,{base64}")}})
        }
        MESSAGES => {
            json!({"type":"image","source":{"type":"base64","media_type":mime,"data":base64}})
        }
        _ => unreachable!(),
    };
    assert_eq!(*block, expected);
}

fn assert_request(protocol: &str, body: &Value, with_tools: bool) {
    let input = body[if protocol == RESPONSES {
        "input"
    } else {
        "messages"
    }]
    .as_array()
    .unwrap();
    let user_index = input.iter().position(|entry| entry["role"] == "user")
        .expect("the request contains the first committed user message");
    let first_user = input[user_index]["content"].as_array().unwrap();
    let reminders = ["model_init", "permission_init", "workspace_init"];
    let notice_indices: Vec<_> = input.iter().enumerate().filter_map(|(index, item)| {
        let text = item["content"].as_str()?;
        reminders.iter().position(|kind| text.starts_with(&format!("<system-reminder kind=\"{kind}\"")))
            .map(|kind| (index, kind))
    }).collect();
    assert_eq!(notice_indices, [(user_index + 1, 0), (user_index + 2, 1), (user_index + 3, 2)]);
    assert!(input[user_index + 1]["content"].as_str().unwrap().contains("image-fixture-model"));
    assert!(input[user_index + 1..=user_index + 3].iter().all(|entry| entry["role"] == "user"));
    assert!(
        first_user[0]["text"]
            .as_str()
            .unwrap()
            .starts_with("<user received_at=")
    );
    assert_eq!(first_user[1]["text"], "<user & message>");
    assert_eq!(first_user[2]["text"], format!("[Image file: {USER_PATH}]"));
    assert_image(protocol, &first_user[3], "image/png", PNG);
    assert!(
        first_user[4]["text"]
            .as_str()
            .unwrap()
            .contains("could not be read")
    );
    assert!(
        first_user[5]["text"]
            .as_str()
            .unwrap()
            .contains("does not support this media type")
    );
    assert_eq!(first_user[6]["text"], "</user>");
    assert!(!body.to_string().contains("AAE="));
    if !with_tools {
        return;
    }

    if protocol == MESSAGES {
        let [assistant, first_result, second_result, ..] = &input[user_index + 4..] else {
            panic!("the model's two tool results must follow the tool-use reply after the reminders");
        };
        assert_eq!(assistant["role"], "assistant");
        assert_eq!(assistant["content"][0]["type"], "tool_use");
        assert_eq!(assistant["content"][0]["id"], "first");
        assert_eq!(assistant["content"][1]["type"], "tool_use");
        assert_eq!(assistant["content"][1]["id"], "second");
        let tool = &first_result["content"][0];
        assert_eq!(tool["type"], "tool_result");
        assert_eq!(tool["tool_use_id"], "first");
        assert_eq!(second_result["content"][0]["type"], "tool_result");
        assert_eq!(second_result["content"][0]["tool_use_id"], "second");
        let blocks = tool["content"].as_array().unwrap();
        let opening = blocks[0]["text"].as_str().unwrap();
        let duration = opening.split_once(" duration_ms=\"").unwrap().1
            .strip_suffix("\">").unwrap().parse::<f64>().unwrap();
        assert!(duration >= 0.0);
        assert!(
            blocks[1]["text"]
                .as_str()
                .unwrap()
                .starts_with("<tool & result>")
        );
        assert_eq!(blocks[2]["text"], format!("[Image file: {TOOL_PATH}]"));
        assert_image(protocol, &blocks[3], "image/gif", GIF);
        assert_eq!(blocks[4]["text"], "</tool-result>");
        assert!(
            blocks[5]["text"]
                .as_str()
                .unwrap()
                .contains("one &amp; reminder")
        );
    } else {
        let (id, text) = if protocol == RESPONSES {
            ("call_id", "output")
        } else {
            ("tool_call_id", "content")
        };
        let index = input
            .iter()
            .position(|entry| entry[id] == "first" && entry[text].is_string())
            .unwrap();
        assert_eq!(input[index + 1][id], "second");
        let result = input[index][text].as_str().unwrap();
        assert!(result.contains("<tool & result>"));
        assert!(result.contains("one &amp; reminder"));
        assert_eq!(result.contains(TOOL_PATH), protocol == CHAT);
        let image_message = &input[index + 2];
        assert_eq!(image_message["role"], "user");
        let blocks = image_message["content"].as_array().unwrap();
        assert!(
            blocks[0]["text"]
                .as_str()
                .unwrap()
                .starts_with("<tool-result ended_at=")
        );
        assert_image(protocol, &blocks[1], "image/gif", GIF);
        assert_eq!(blocks[2]["text"], "</tool-result>");
    }
}

// @scenario tool-device-request-identities@b4ebb9fb3baaedcb
// @scenario context-distribution@b1d6ad87ead99b7c
// @proves M-06 M-09 PV-04 SV-01
#[tokio::test]
// @scenario context-media-projection@7a70e909d2888445
// @scenario context-view-transforms@a64c8d2a68f1d8b5
// @scenario context-source-boundaries@b463d2f73e388cf8
// @scenario image-pipeline@1b9461ee5417cad8
// @scenario image-read-policy@9b520b2ee32e64a0
async fn user_and_tool_images_cross_real_http_after_reopening_committed_history() {
    const SSE: &str = "Content-Type: text/event-stream\r\n";
    for (protocol, endpoint, done, baseline) in [
        (
            RESPONSES,
            "/gateway/v1/responses",
            event(
                "response.completed",
                json!({"response":{"status":"completed"}}),
            ),
            None,
        ),
        (CHAT, "/gateway/v1/chat/completions", complete_chat(), None),
        // Anthropic's fixture reports 7 input and 2 output tokens.
        (MESSAGES, "/gateway/v1/messages", complete_anthropic(), Some(9)),
    ] {
        let mock = Mock::start(vec![
            Reply::sse(tool_reply(protocol), SSE),
            Reply::sse(done.clone(), SSE),
            Reply::sse(done, SSE),
        ]);
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.db");
        let mut store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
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
            panic!("expected new session")
        };
        let config = json!({"model":{
            "provider":protocol,"name":"image-fixture-model","base_url":mock.base,
            "input_types":["image/[gp]*"],"max_retries":0,"timeout_s":10,"output_idle_timeout_s":10
        }});
        let images = [
            reference(USER_PATH, "image/png", STANDARD.decode(PNG).unwrap().len()),
            reference(MISSING_PATH, "image/png", 8),
            reference(FILTERED_PATH, "image/jpeg", 8),
        ];
        let device = Device::default();
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, tools)
            .with_attachment_reader(&device);
        for run in ["warm", "reopened"] {
            if run == "reopened" {
                drop(store);
                store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
                    .await
                    .unwrap();
            }
            let attachments: &[_] = if run == "warm" { &images } else { &[] };
            store
                .submit_pending_message_with_images(
                    PreparedUserMessage {
                        product: PRODUCT,
                        session_id: &session,
                        agent_id: "m",
                        request_id: run,
                        body: "<user & message>",
                        title: None,
                        config: &pending_config(config.as_object().unwrap()),
                        metadata: None,
                    },
                    attachments,
                )
                .await
                .unwrap();
            let outcome = tokio::time::timeout(
                WAIT,
                advance(
                    &store,
                    AdvanceTarget {
                        product_id: PRODUCT.product_id,
                        session_id: &session,
                        agent_id: "m",
                        proposed_run_id: run,
                        holder: run,
                    },
                    &model,
                    &Tools,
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
        let requests = mock.requests();
        for (index, request) in requests.iter().enumerate() {
            assert_eq!(request.line, format!("POST {endpoint} HTTP/1.1\r\n"));
            assert_request(protocol, &request.body, index != 0);
        }
        assert_eq!(
            *device.reads.lock().unwrap(),
            [
                ("warm", USER_PATH),
                ("warm", MISSING_PATH),
                ("warm", USER_PATH),
                ("warm", MISSING_PATH),
                ("warm", TOOL_PATH),
                ("reopened", USER_PATH),
                ("reopened", MISSING_PATH),
                ("reopened", TOOL_PATH),
            ]
            .map(|(run, path)| (run.to_owned(), path.to_owned()))
        );
        let matches: i64 = db.query_row("SELECT count(*) FROM journal WHERE instr(content, ?1) > 0 OR instr(content, ?2) > 0", [PNG, GIF], |row| row.get(0)).unwrap();
        assert_eq!(matches, 0);
        let snapshot = store
            .context_with_wire(
                PRODUCT,
                ObserveTarget {
                    session_id: &session,
                    agent_id: "m",
                },
            )
            .await
            .unwrap();
        let preview = context_projection::project(&snapshot, ProjectionTools::default())
            .unwrap()
            .unwrap()
            .wire;
        let distribution = &preview["token_distribution"];
        if let Some(baseline) = baseline {
            assert_eq!(distribution["basis"], "usage");
            assert_eq!(distribution["total_estimated"], baseline);
        } else {
            assert_eq!(distribution["basis"], "estimate");
            assert!(distribution["total_estimated"].as_u64().unwrap() > 0);
        }
        assert_eq!(distribution["complete"], false);
        assert!(preview["cards"].as_array().unwrap().iter().any(|card| {
            card["media"]
                .as_array()
                .unwrap()
                .iter()
                .any(|media| media["path"] == USER_PATH)
        }));
        let preview = preview.to_string();
        // Image bytes are still withheld (the read surface never fetches them) ...
        assert!(!preview.contains(PNG) && !preview.contains(GIF));
        // ... but the tool's text is not: SV-01 / V-13 publish it whole, past the former
        // 4096-byte display clip, so the 2000-character body appears in the preview intact.
        assert!(preview.contains(&"界".repeat(2_000)));
        let context = snapshot.into_json(&session, "m", false);
        let entries = context["entries"].as_array().unwrap();
        let tool = entries
            .iter()
            .find(|entry| entry["tool_call_id"] == "first")
            .unwrap();
        assert_eq!(tool["attachments"][0]["path"], TOOL_PATH);
        assert_eq!(tool["attachments"][0]["mime_type"], "image/gif");
        assert_eq!(
            tool["attachments"][0]["size"],
            STANDARD.decode(GIF).unwrap().len()
        );
        assert!(tool["attachments"][0].get("data").is_none());
        assert!(!context.to_string().contains(PNG) && !context.to_string().contains(GIF));
    }
}

use pending_fixture_config::pending_config;

#[path = "../support/pending_fixture_config.rs"]
mod pending_fixture_config;
