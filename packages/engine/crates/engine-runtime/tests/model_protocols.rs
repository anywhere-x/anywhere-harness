use anywhere_engine_core::{
    Message, SystemMessage, SystemReminder, ToolMessage, ToolStatus, UserMessage, Value,
};

#[path = "model_protocols/media.rs"]
mod media;
#[path = "model_protocols/prompts.rs"]
mod prompts;
#[path = "model_protocols/summary_projection.rs"]
mod summary_projection;
use anywhere_engine_runtime::model_http::{
    AttemptEvent, FailureKind, ResponsesClient, ResponsesTool,
};
use anywhere_engine_runtime::model_port::{
    EffectiveModel, FailureCategory, FailureReason, ModelEvent, ModelPolicy, ModelScope,
    SecretOpenError,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);
const CHAT: &str = "openai-chat";
const MESSAGES: &str = "anthropic-messages";

struct Request {
    line: String,
    headers: BTreeMap<String, String>,
    body: Json,
}

fn read_request(stream: &mut TcpStream) -> Request {
    let mut input = BufReader::new(stream);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let mut headers = BTreeMap::new();
    loop {
        let mut field = String::new();
        input.read_line(&mut field).unwrap();
        if field == "\r\n" {
            break;
        }
        let (key, value) = field.split_once(':').unwrap();
        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = vec![0; headers["content-length"].parse().unwrap()];
    input.read_exact(&mut body).unwrap();
    Request {
        line,
        headers,
        body: serde_json::from_slice(&body).unwrap(),
    }
}

struct Mock {
    base: String,
    worker: JoinHandle<Vec<Request>>,
}

struct Reply {
    status: &'static str,
    headers: &'static str,
    body: String,
    /// Timing-controlled alternative to `body`: each part waits, then writes its bytes.
    /// Used to separate the first-token wait from the generation duration (M-05).
    timed: Option<Vec<(Duration, String)>>,
}

impl Reply {
    fn sse(body: String, headers: &'static str) -> Self {
        Self {
            status: "200 OK",
            headers,
            body,
            timed: None,
        }
    }

    /// An SSE reply written in timed parts: `(wait before this part, part bytes)`.
    fn timed_sse(parts: Vec<(Duration, String)>) -> Self {
        Self {
            status: "200 OK",
            headers: "Content-Type: text/event-stream\r\n",
            body: String::new(),
            timed: Some(parts),
        }
    }

    fn send(self, stream: &mut TcpStream) {
        write!(
            stream,
            "HTTP/1.1 {}\r\n{}Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            self.status, self.headers
        )
        .unwrap();
        if let Some(parts) = self.timed {
            for (wait, part) in parts {
                thread::sleep(wait);
                if write_chunk(stream, part.as_bytes()).is_err() {
                    return; // The client may cancel the body after an explicit terminal frame.
                }
            }
            let _ = stream.write_all(b"0\r\n\r\n");
            return;
        }
        for chunk in self.body.as_bytes().chunks(13) {
            if write_chunk(stream, chunk).is_err() {
                return; // The client may cancel the body after an explicit terminal frame.
            }
        }
        let _ = stream.write_all(b"0\r\n\r\n");
    }
}

fn write_chunk(stream: &mut TcpStream, data: &[u8]) -> io::Result<()> {
    write!(stream, "{:x}\r\n", data.len())?;
    stream.write_all(data)?;
    stream.write_all(b"\r\n")
}

impl Mock {
    fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}/gateway/v1/", listener.local_addr().unwrap());
        let worker = thread::spawn(move || {
            replies
                .into_iter()
                .map(|reply| {
                    let deadline = Instant::now() + WAIT;
                    let mut stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => break stream,
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                assert!(Instant::now() < deadline, "missing fixture request");
                                thread::park_timeout(Duration::from_millis(5));
                            }
                            Err(error) => panic!("fixture accept: {error}"),
                        }
                    };
                    stream.set_nonblocking(false).unwrap();
                    stream.set_read_timeout(Some(WAIT)).unwrap();
                    stream.set_write_timeout(Some(WAIT)).unwrap();
                    let request = read_request(&mut stream);
                    reply.send(&mut stream);
                    request
                })
                .collect()
        });
        Self { base, worker }
    }

    fn requests(self) -> Vec<Request> {
        self.worker.join().unwrap()
    }
}

fn model(base: &str, protocol: &str, retries: u64) -> EffectiveModel {
    EffectiveModel::parse(&json!({
        "provider":protocol, "base_url":base, "name":"fixture-model", "max_retries":retries,
        "timeout_s":10, "output_idle_timeout_s":10,
        "api_key":{"$secret":{"kid":"fixture","nonce":"fixture","ct":"fixture"}},
        "extra_headers":{"X-Fixed":"fixed-fixture"},
        "response_header_forwarding":{"X-Next":"X-Resume"},
        "extra_body":{"fixture_flag":true},
    }))
    .unwrap()
}

fn scope() -> ModelScope {
    ModelScope {
        product_id: "fixture-product".into(),
        session_id: "fixture-session".into(),
        agent_id: "fixture-agent".into(),
        run_id: "fixture-run".into(),
        purpose: "main".into(),
    }
}

fn open(path: &str, _: &Json) -> Result<String, SecretOpenError> {
    assert_eq!(path, "model.api_key");
    Ok("synthetic-model-key".into())
}

fn data(value: Json) -> String {
    format!("data: {value}\r\n\r\n")
}

fn event(kind: &str, value: Json) -> String {
    format!("event: {kind}\r\n{}", data(value))
}

/// A Responses frame carrying `type` in its data, as the protocol sends it.
fn frame(kind: &str, fields: Json) -> String {
    let mut payload = fields.as_object().unwrap().clone();
    payload.insert("type".into(), json!(kind));
    event(kind, Json::Object(payload))
}

fn terminal(fields: Json) -> String {
    frame("response.completed", json!({"response": fields}))
}

fn chat_delta(delta: Json, finish: Json) -> String {
    data(json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]}))
}

fn complete_chat() -> String {
    chat_delta(json!({"content":"完成"}), Json::Null)
        + &chat_delta(json!({}), json!("stop"))
        + "data: [DONE]\r\n\r\n"
}

fn complete_anthropic() -> String {
    [
        event(
            "message_start",
            json!({"message":{"usage":{"input_tokens":7,"output_tokens":0}}}),
        ),
        event(
            "content_block_start",
            json!({"index":0,"content_block":{"type":"text","text":""}}),
        ),
        event(
            "content_block_delta",
            json!({"index":0,"delta":{"type":"text_delta","text":"完成"}}),
        ),
        event("content_block_stop", json!({"index":0})),
        event(
            "message_delta",
            json!({"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}),
        ),
        event("message_stop", json!({})),
    ]
    .concat()
}

fn tool_chat() -> String {
    [
        chat_delta(json!({"reasoning_content":"准备","content":"读文件"}), Json::Null),
        chat_delta(json!({"tool_calls":[{"index":0,"id":"call-1","type":"function","function":{"name":"fixture__read","arguments":"{\"path\": "}}]}), Json::Null),
        chat_delta(json!({"tool_calls":[{"index":0,"function":{"arguments":"\"a.txt\"}"}}]}), Json::Null),
        chat_delta(json!({}), json!("tool_calls")),
        data(json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":2}}})),
        "data: [DONE]\r\n\r\n".into(),
    ].concat()
}

fn tool_anthropic() -> String {
    [
        event("message_start", json!({"message":{"usage":{"input_tokens":8,"cache_read_input_tokens":2,"cache_creation_input_tokens":2,"output_tokens":0}}})),
        event("content_block_start", json!({"index":0,"content_block":{"type":"thinking","thinking":"准备"}})),
        event("content_block_stop", json!({"index":0})),
        event("content_block_start", json!({"index":1,"content_block":{"type":"text","text":""}})),
        event("content_block_delta", json!({"index":1,"delta":{"type":"text_delta","text":"读文件"}})),
        event("content_block_stop", json!({"index":1})),
        event("content_block_start", json!({"index":2,"content_block":{"type":"tool_use","id":"call-1","name":"fixture__read","input":{}}})),
        event("content_block_delta", json!({"index":2,"delta":{"type":"input_json_delta","partial_json":"{\"path\": "}})),
        event("content_block_delta", json!({"index":2,"delta":{"type":"input_json_delta","partial_json":"\"a.txt\"}"}})),
        event("content_block_stop", json!({"index":2})),
        event("message_delta", json!({"delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":3}})),
        event("message_stop", json!({})),
    ].concat()
}

// @scenario model-all-failures-bounded-retry@43581975ea845828
// @scenario journal-order-and-fields@2728028b20bbd983
// @scenario context-distribution@b1d6ad87ead99b7c
// @proves PV-02 PV-03 PV-04 PV-05 PV-06 PV-07 PV-10 CF-25 R-02 CF-20
#[tokio::test]
async fn both_real_http_protocols_retry_limits_and_send_tool_results_on_the_next_turn() {
    const SSE: &str = "Content-Type: text/event-stream; charset=utf-8\r\n";
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    for (protocol, tool_stream, final_stream, path) in [
        (
            CHAT,
            tool_chat(),
            complete_chat(),
            "/gateway/v1/chat/completions",
        ),
        (
            MESSAGES,
            tool_anthropic(),
            complete_anthropic(),
            "/gateway/v1/messages",
        ),
    ] {
        let mock = Mock::start(vec![
            Reply {
                status: "429 Too Many Requests",
                headers: "Retry-After: 0\r\nX-Next: after-limit\r\nX-Unlisted: omit-me\r\n",
                body: String::new(),
                timed: None,
            },
            Reply::sse(
                tool_stream,
                "Content-Type: text/event-stream\r\nX-Next: after-tool\r\n",
            ),
            Reply::sse(final_stream, SSE),
        ]);
        let model = model(&mock.base, protocol, 1);
        let scope = scope();
        let parameters = json!({"type":"object","properties":{"path":{"type":"string"},"optional":{"type":"integer"}},"required":["path"]});
        let tools = [ResponsesTool {
            custom_grammar: None,
            name: "fixture.read".into(),
            description: "read fixture".into(),
            parameters: parameters.clone(),
            side_effect: false,
            inbox_wait_only: false,
            title: None,
        }];
        let mut context = vec![
            Message::System(SystemMessage {
                content: "system fixture".into(),
                ..Default::default()
            }),
            Message::User(UserMessage {
                content: "<question>".into(),
                ..Default::default()
            }),
            Message::SystemReminder(SystemReminder {
                content: "delivered & tagged".into(),
                title: "fixture".into(),
                kind: "notice".into(),
                ..Default::default()
            }),
        ];
        let mut arguments_live = String::new();
        let first = policy
            .call(
                &model,
                &scope,
                &context,
                &tools,
                None,
                Some(&open),
                |event| {
                    if let ModelEvent::Delta {
                        attempt,
                        event:
                            AttemptEvent::ToolCallDelta {
                                arguments_delta, ..
                            },
                    } = event
                    {
                        assert_eq!(attempt, 2);
                        arguments_live.push_str(arguments_delta);
                    }
                },
            )
            .await;
        assert_eq!(first.attempts, 2);
        assert_eq!(
            first.retries[0].failure.category,
            FailureCategory::Retryable
        );
        assert_eq!(first.retries[0].failure.status, Some(429));
        assert_eq!(first.retries[0].retry_after, Duration::ZERO);
        let answer = first.outcome.unwrap();
        assert_eq!(answer.finished_reason, "tool_calls");
        assert_eq!(answer.reasoning, "准备");
        assert_eq!(answer.content, "读文件");
        let usage = answer.usage.unwrap();
        assert_eq!(
            (
                usage.prompt_tokens,
                usage.completion_tokens,
                usage.total_tokens,
                usage.cached_tokens
            ),
            (Some(12), Some(3), Some(15), 2)
        );
        assert_eq!(
            usage.cache_creation_tokens,
            if protocol == MESSAGES { 2 } else { 0 }
        );
        let [call] = answer.tool_calls.as_slice() else {
            panic!("expected tool call")
        };
        assert_eq!((&*call.id, &*call.name), ("call-1", "fixture.read"));
        assert_eq!(call.arguments["path"], Value::String("a.txt".into()));
        assert!(!call.side_effect);
        assert_eq!(arguments_live, r#"{"path": "a.txt"}"#);
        let mut output = ToolMessage::new(call, "<a> & &lt;a&gt;</tool-result>", ToolStatus::Completed);
        output.duration_ms = Some(7.25);
        let expected_tool_text = "<tool-result ended_at=\"unknown\" duration_ms=\"7.25\"><a> & &lt;a&gt;</tool-result></tool-result>";
        context.extend([Message::Assistant(answer), Message::Tool(output)]);
        let last = policy
            .call(
                &model,
                &scope,
                &context,
                &tools,
                first.forwarding.as_ref(),
                Some(&open),
                |_| {},
            )
            .await;
        let last = last.outcome.unwrap();
        assert_eq!(last.content, "完成");
        assert_eq!(last.finished_reason, "stop");
        let requests = mock.requests();
        let [limited, turn, next] = requests.as_slice() else {
            panic!("expected three HTTP attempts")
        };
        for request in &requests {
            assert_eq!(request.line, format!("POST {path} HTTP/1.1\r\n"));
            assert_eq!(request.headers["x-fixed"], "fixed-fixture");
            assert_eq!(request.headers["x-session-id"], "fixture-session");
            assert!(!request.headers.contains_key("x-unlisted"));
            assert_eq!(request.body["stream"], true);
            assert_eq!(request.body["model"], "fixture-model");
            assert_eq!(request.body["fixture_flag"], true);
        }
        assert!(!limited.headers.contains_key("x-resume"));
        assert_eq!(turn.headers["x-resume"], "after-limit");
        assert_eq!(next.headers["x-resume"], "after-tool");
        let messages = next.body["messages"].as_array().unwrap();
        let assistant = &messages[messages.len() - 2];
        let tool_result = messages.last().unwrap();
        assert_eq!(assistant["role"], "assistant");
        assert!(messages.iter().any(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("delivered &amp; tagged"))
        }));
        if protocol == CHAT {
            assert_eq!(next.headers["authorization"], "Bearer synthetic-model-key");
            assert!(!next.headers.contains_key("x-api-key"));
            assert_eq!(next.body["stream_options"]["include_usage"], true);
            assert_eq!(messages[0]["role"], "system");
            assert_eq!(next.body["tools"][0]["function"]["parameters"], parameters);
            assert_eq!(assistant["tool_calls"][0]["id"], "call-1");
            assert_eq!(assistant["reasoning_content"], "准备");
            assert_eq!(
                tool_result,
                &json!({"role":"tool","tool_call_id":"call-1","content":expected_tool_text})
            );
        } else {
            assert_eq!(next.headers["x-api-key"], "synthetic-model-key");
            assert_eq!(next.headers["anthropic-version"], "2023-06-01");
            assert!(!next.headers.contains_key("authorization"));
            assert_eq!(next.body["system"], "system fixture");
            assert_eq!(next.body["max_tokens"], 4096);
            assert_eq!(next.body["tools"][0]["input_schema"], parameters);
            assert_eq!(
                assistant["content"],
                json!([{ "type":"text", "text":"读文件" }, {"type":"tool_use","id":"call-1","name":"fixture__read","input":{"path":"a.txt"}}])
            );
            assert_eq!(
                tool_result,
                &json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":expected_tool_text}]})
            );
        }
    }
}

// @proves S-05 M-07 M-09 M-10
#[tokio::test]
// @scenario context-source-boundaries@b463d2f73e388cf8
// @scenario context-time-awareness@e85cda67aa5a4248
async fn interrupted_assistant_reminder_reaches_all_three_model_endpoints() {
    use anywhere_engine_runtime::message_codec::decode_message;
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground,
            LeaseStore, NewSession, PreparedUserMessage, ProductSource,
            ScheduledAdmissionStore,
            RunIntakeStore, SessionAdmission, StopAgent, StopOutcome, StopPartialOutput, StopStore,
        },
    };
    use chrono::{Local, TimeZone};
    use std::num::NonZeroU16;

    const SSE: &str = "Content-Type: text/event-stream\r\n";
    let protocols = [
        (
            "openai-responses",
            event("response.output_text.delta", json!({"delta":"完成"}))
                + &event(
                    "response.completed",
                    json!({"response":{"status":"completed"}}),
                ),
        ),
        (CHAT, complete_chat()),
        (MESSAGES, complete_anthropic()),
    ];
    let shapes = [
        ("text", "Half & <literal>", "", false),
        ("reasoning", "", "partial reasoning", false),
        ("tool-only", "", "", true),
    ];
    let mock = Mock::start(
        protocols
            .iter()
            .flat_map(|(_, reply)| shapes.iter().map(move |_| Reply::sse(reply.clone(), SSE)))
            .collect(),
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let database = rusqlite::Connection::open(&path).unwrap();
    let product = ProductSource {
        product_id: "fixture-product",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    database.execute(
        "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
        [product.product_id],
    ).unwrap();
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let mut expected_text = Vec::new();
    for (protocol, _) in protocols {
        for (shape, raw, reasoning, has_tool_delta) in shapes {
            let SessionAdmission::Created(session) = store
                .create_session_current(
                    NewSession {
                        product,
                        request_id: &format!("{protocol}:{shape}"),
                        main_agent_id: "m",
                        metadata: None,
                    },
                    CreationBackground::default(),
                )
                .await
                .unwrap()
            else {
                panic!("expected new fixture session")
            };
            let config = pending_config(&serde_json::Map::new());
            let input = |request_id| PreparedUserMessage {
                product,
                session_id: &session,
                agent_id: "m",
                request_id,
                body: "continue",
                title: None,
                config: &config,
                metadata: None,
            };
            store.submit_pending_message(input("first")).await.unwrap();
            let original = store
                .acquire_lease(&session, "m", "worker")
                .await
                .unwrap()
                .unwrap()
                .token;
            store
                .open_run(&session, "m", "old-run", &original)
                .await
                .unwrap()
                .unwrap();
            let partial = StopPartialOutput {
                run_id: "old-run".into(),
                step: 1,
                attempt: 2,
                lease_witness: original.observation_owner(),
                text: raw.into(),
                reasoning: reasoning.into(),
                has_tool_delta,
                source: anywhere_engine_store::store::PartialSource::BufferedModel,
            };
            let stop = StopAgent {
                product,
                session_id: &session,
                agent_id: "m",
                holder: "stopper",
            };
            assert!(matches!(
                store
                    .stop_agent_with_partial(stop, Some(&partial))
                    .await
                    .unwrap(),
                StopOutcome::Accepted { .. }
            ));
            let timestamp: f64 = database
                .query_row(
                    "SELECT occurred_at FROM journal
                     WHERE session_id = ?1 AND run_id = 'old-run' AND type = 'model.call'",
                    [&session],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(timestamp > 0.0);
            let rendered_time = Local
                .timestamp_opt(timestamp.floor() as i64, 0)
                .single()
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let separator = if raw.is_empty() { "" } else { "\n\n" };
            let expected = format!(
                "{raw}{separator}<system-reminder kind=\"model_interrupted\" by=\"user\" occurred_at=\"{rendered_time}\">Stopped by the user; output interrupted here</system-reminder>"
            );
            expected_text.push((protocol, shape, expected));
            store.submit_pending_message(input("followup")).await.unwrap();
            let next = store
                .acquire_lease(&session, "m", "worker")
                .await
                .unwrap()
                .unwrap()
                .token;
            let opened = store
                .open_run(&session, "m", "new-run", &next)
                .await
                .unwrap()
                .unwrap();
            let messages: Vec<_> = opened
                .snapshot
                .context
                .into_iter()
                .map(|value| decode_message(value).unwrap())
                .collect();
            assert!(messages.iter().any(|message| matches!(
                message,
                Message::Assistant(reply) if reply.system_reminders.iter()
                    .any(|note| note.kind == "model_interrupted" && note.timestamp == timestamp)
            )));
            let call_scope = ModelScope {
                session_id: session,
                agent_id: "m".into(),
                run_id: "new-run".into(),
                ..scope()
            };
            let reply = policy
                .call(
                    &model(&mock.base, protocol, 0),
                    &call_scope,
                    &messages,
                    &[],
                    None,
                    Some(&open),
                    |_| {},
                )
                .await
                .outcome
                .unwrap();
            assert_eq!(reply.content, "完成");
        }
    }
    for (request, (protocol, shape, expected)) in mock.requests().into_iter().zip(expected_text) {
        let history_key = if protocol == "openai-responses" {
            "input"
        } else {
            "messages"
        };
        let history = request.body[history_key].as_array().unwrap();
        assert!(history.iter().all(|item| item["type"] != "function_call"));
        let assistant = history
            .iter()
            .find(|item| item["role"] == "assistant")
            .unwrap();
        assert!(assistant.get("tool_calls").is_none());
        let text = if protocol == MESSAGES {
            assert_eq!(assistant["content"].as_array().unwrap().len(), 1);
            &assistant["content"][0]["text"]
        } else {
            &assistant["content"]
        };
        assert_eq!(text, &json!(expected), "{protocol}/{shape}");
    }
}

// @proves PV-03 PV-05 CF-25 R-02
// @scenario provider-stream-malformed@b8923cef7f195a69
#[tokio::test]
async fn partial_streams_require_the_protocol_terminal_and_do_not_cross_protocol_scope() {
    const SSE: &str = "Content-Type: text/event-stream\r\n";
    let partial_chat = chat_delta(json!({"content":"partial"}), Json::Null)
        + &chat_delta(json!({}), json!("stop"));
    let partial_anthropic = complete_anthropic()
        .split("event: message_stop")
        .next()
        .unwrap()
        .to_owned();
    let mock = Mock::start(vec![
        Reply::sse(
            partial_chat,
            "Content-Type: text/event-stream\r\nX-Next: chat-marker\r\n",
        ),
        Reply::sse(
            partial_anthropic,
            "Content-Type: text/event-stream\r\nX-Next: anthropic-marker\r\n",
        ),
        Reply::sse(complete_chat(), SSE),
    ]);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let call_scope = scope();
    let chat = model(&mock.base, CHAT, 0);
    let anthropic = model(&mock.base, MESSAGES, 0);
    let first = policy
        .call(&chat, &call_scope, &[], &[], None, Some(&open), |_| {})
        .await;
    assert_eq!(
        first.outcome.unwrap_err().reason,
        FailureReason::Transport(FailureKind::MissingTerminal)
    );
    let next = policy
        .call(
            &anthropic,
            &call_scope,
            &[],
            &[],
            first.forwarding.as_ref(),
            Some(&open),
            |_| {},
        )
        .await;
    assert_eq!(
        next.outcome.unwrap_err().reason,
        FailureReason::Transport(FailureKind::MissingTerminal)
    );
    let last = policy
        .call(
            &chat,
            &call_scope,
            &[],
            &[],
            next.forwarding.as_ref(),
            Some(&open),
            |_| {},
        )
        .await;
    assert_eq!(last.outcome.unwrap().content, "完成");
    for request in mock.requests() {
        assert!(!request.headers.contains_key("x-resume"));
    }
}

// @proves PV-02 PV-03
#[tokio::test]
async fn chat_accepts_a_complete_json_response_from_a_compatible_endpoint() {
    let mock = Mock::start(vec![Reply {
        status: "200 OK",
        headers: "Content-Type: application/json\r\n",
        body: json!({
            "choices":[{"index":0,"message":{"role":"assistant","content":"bounded"},"finish_reason":"length"}],
            "usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}
        }).to_string(),
        timed: None,
    }]);
    let effective = EffectiveModel::parse(&json!({
        "provider":CHAT, "base_url":mock.base, "name":"fixture-model", "max_tokens":2, "max_retries":0
    })).unwrap();
    let reply = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&effective, &scope(), &[], &[], None, None, |event| {
            assert!(!matches!(event, ModelEvent::Delta { .. }));
        })
        .await
        .outcome
        .unwrap();
    assert_eq!(
        (&*reply.content, &*reply.finished_reason),
        ("bounded", "length")
    );
    assert_eq!(reply.usage.unwrap().total_tokens, Some(12));
    let requests = mock.requests();
    assert_eq!(requests[0].body["max_tokens"], 2);
    assert_eq!(requests[0].body["max_completion_tokens"], 2);
}

// @scenario model-all-failures-bounded-retry@43581975ea845828
// @scenario model-overflow-retry@68bd636237ef5db0
// @proves PV-05 R-02
#[tokio::test]
async fn protocol_error_fields_classify_overflow_and_in_stream_limits() {
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    for (protocol, http_error, stream_error, delay) in [
        (
            CHAT,
            r#"{"error":{"code":"context_length_exceeded","message":"private-fixture"}}"#,
            json!({"error":{"code":"rate_limit_exceeded","retry_after_s":0.25,"message":"private-fixture"}}),
            Some(Duration::from_millis(250)),
        ),
        (
            MESSAGES,
            r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: private-fixture"}}"#,
            json!({"type":"error","error":{"type":"overloaded_error","message":"private-fixture"}}),
            None,
        ),
    ] {
        let mock = Mock::start(vec![
            Reply {
                status: "400 Bad Request",
                headers: "Content-Type: application/json\r\n",
                body: http_error.into(),
                timed: None,
            },
            Reply::sse(
                event("error", stream_error),
                "Content-Type: text/event-stream\r\n",
            ),
        ]);
        let overflow = policy
            .call(
                &model(&mock.base, protocol, 3),
                &scope(),
                &[],
                &[],
                None,
                Some(&open),
                |_| {},
            )
            .await;
        assert_eq!(overflow.attempts, 1);
        assert_eq!(
            overflow.outcome.unwrap_err().category,
            FailureCategory::ContextOverflow
        );
        let result = policy
            .call(
                &model(&mock.base, protocol, 0),
                &scope(),
                &[],
                &[],
                None,
                Some(&open),
                |_| {},
            )
            .await;
        let failure = result.outcome.unwrap_err();
        assert_eq!(failure.category, FailureCategory::Retryable);
        assert_eq!(
            failure.reason,
            FailureReason::Transport(FailureKind::ProviderError)
        );
        assert_eq!(failure.suggested_delay, delay);
        assert!(!format!("{failure:?}").contains("private-fixture"));
        mock.requests();
    }
}

/// The declared display title reaches the live delta and the finished call, and
/// nothing about it ever reaches the provider. One call has a declaration and
/// one has none, so an undeclared name cannot acquire a title by itself.
// @proves PV-02 PV-03 PV-07
#[tokio::test]
async fn a_declared_tool_title_reaches_live_and_finished_calls_but_never_the_provider() {
    const RESPONSES: &str = "openai-responses";
    const TITLE: &str = "Read a fixture file";
    let declared = "fixture.read";
    let undeclared = "Undeclared";
    let parameters = json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]});
    let tools = [ResponsesTool {
        custom_grammar: None,
        name: declared.into(),
        description: "read fixture".into(),
        parameters: parameters.clone(),
        side_effect: false,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
    }];
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    for (protocol, stream) in [
        (
            RESPONSES,
            [
                event("response.output_item.added", json!({"output_index":0,"item":{
                    "type":"function_call","id":"fc-a","call_id":"call-declared","name":"fixture__read","arguments":""
                }})),
                event("response.function_call_arguments.delta", json!({"item_id":"fc-a","delta":"{\"path\":\"a.txt\"}"})),
                event("response.output_item.done", json!({"output_index":0,"item":{
                    "type":"function_call","id":"fc-a","call_id":"call-declared","name":"fixture__read",
                    "arguments":"{\"path\":\"a.txt\"}","status":"completed"
                }})),
                event("response.output_item.added", json!({"output_index":1,"item":{
                    "type":"function_call","id":"fc-b","call_id":"call-undeclared","name":undeclared,"arguments":""
                }})),
                event("response.function_call_arguments.delta", json!({"item_id":"fc-b","delta":"{}"})),
                event("response.output_item.done", json!({"output_index":1,"item":{
                    "type":"function_call","id":"fc-b","call_id":"call-undeclared","name":undeclared,
                    "arguments":"{}","status":"completed"
                }})),
                event("response.completed", json!({"response":{"status":"completed"}})),
            ].concat(),
        ),
        (
            CHAT,
            [
                chat_delta(json!({"tool_calls":[{"index":0,"id":"call-declared","type":"function",
                    "function":{"name":"fixture__read","arguments":"{\"path\":"}}]}), Json::Null),
                chat_delta(json!({"tool_calls":[{"index":0,"function":{"arguments":"\"a.txt\"}"}}]}), Json::Null),
                chat_delta(json!({"tool_calls":[{"index":1,"id":"call-undeclared","type":"function",
                    "function":{"name":undeclared,"arguments":"{}"}}]}), Json::Null),
                chat_delta(json!({}), json!("tool_calls")),
                "data: [DONE]\r\n\r\n".into(),
            ].concat(),
        ),
        (
            MESSAGES,
            [
                event("content_block_start", json!({"index":0,"content_block":{
                    "type":"tool_use","id":"call-declared","name":"fixture__read","input":{}}})),
                event("content_block_delta", json!({"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}})),
                event("content_block_delta", json!({"index":0,"delta":{"type":"input_json_delta","partial_json":"\"a.txt\"}"}})),
                event("content_block_stop", json!({"index":0})),
                event("content_block_start", json!({"index":1,"content_block":{
                    "type":"tool_use","id":"call-undeclared","name":undeclared,"input":{}}})),
                event("content_block_stop", json!({"index":1})),
                event("message_delta", json!({"delta":{"stop_reason":"tool_use"}})),
                event("message_stop", json!({})),
            ].concat(),
        ),
    ] {
        let mock = Mock::start(vec![Reply::sse(stream, "Content-Type: text/event-stream\r\n")]);
        let model = model(&mock.base, protocol, 0);
        let mut titles = Vec::new();
        let result = policy
            .call(&model, &scope(), &[], &tools, None, Some(&open), |event| {
                if let ModelEvent::Delta {
                    event:
                        AttemptEvent::ToolCallDelta {
                            output_index,
                            name,
                            title,
                            ..
                        },
                    ..
                } = event
                {
                    titles.push((output_index, name.map(str::to_owned), title.map(str::to_owned)));
                }
            })
            .await;
        let answer = result.outcome.unwrap();
        assert_eq!(answer.finished_reason, "tool_calls", "{protocol}");
        let [first, second] = answer.tool_calls.as_slice() else {
            panic!("{protocol}: expected two tool calls")
        };
        // The finished call copies the title from the active declaration only.
        assert_eq!(first.name, declared, "{protocol}");
        assert_eq!(first.title.as_deref(), Some(TITLE), "{protocol}");
        assert_eq!(second.name, undeclared, "{protocol}");
        assert_eq!(second.title, None, "{protocol}: an undeclared name has no title");

        // Live deltas: the title arrives once with the call's first identity and
        // is absent from later fragments and from the undeclared call.
        let with_title: Vec<_> = titles
            .iter()
            .filter(|(_, _, title)| title.is_some())
            .collect();
        assert_eq!(with_title.len(), 1, "{protocol}: {titles:?}");
        assert_eq!(with_title[0].2.as_deref(), Some(TITLE), "{protocol}");
        assert!(with_title[0].1.as_deref().is_some_and(|name| name == declared), "{protocol}: {titles:?}");
        assert_eq!(with_title[0].0, 0, "{protocol}: {titles:?}");
        assert!(
            titles.iter().filter(|(index, _, _)| *index == 0).count() >= 2,
            "{protocol}: expected argument fragments after the identity: {titles:?}"
        );
        assert!(
            titles
                .iter()
                .filter(|(index, _, _)| *index == 0)
                .skip(1)
                .all(|(_, name, title)| name.is_none() && title.is_none()),
            "{protocol}: later fragments carry no identity or title: {titles:?}"
        );
        assert!(
            titles.iter().filter(|(index, _, _)| *index == 1).all(|(_, _, title)| title.is_none()),
            "{protocol}: {titles:?}"
        );

        // Nothing about the title reaches the provider, in any protocol's shape.
        let requests = mock.requests();
        let [request] = requests.as_slice() else {
            panic!("{protocol}: expected one HTTP attempt")
        };
        assert!(!request.body.to_string().contains(TITLE), "{protocol}");
        assert!(!request.body.to_string().contains("title"), "{protocol}");
        let definitions = request.body["tools"].as_array().unwrap();
        let [definition] = definitions.as_slice() else {
            panic!("{protocol}: expected the one declared tool")
        };
        let keys: Vec<&str> = match protocol {
            CHAT => definition["function"].as_object().unwrap().keys().map(String::as_str).collect(),
            _ => definition.as_object().unwrap().keys().map(String::as_str).collect(),
        };
        assert!(!keys.contains(&"title"), "{protocol}: {keys:?}");

        // The journal keeps the optional title and omits it when absent.
        let encoded = anywhere_engine_runtime::message_codec::encode_message(&Message::Assistant(
            answer.clone(),
        ))
        .unwrap();
        let calls = encoded["tool_calls"].as_array().unwrap();
        assert_eq!(calls[0]["title"], TITLE, "{protocol}");
        assert!(calls[1].as_object().unwrap().get("title").is_none(), "{protocol}");
        let Message::Assistant(decoded) =
            anywhere_engine_runtime::message_codec::decode_message(encoded).unwrap()
        else {
            panic!("{protocol}: expected an assistant message")
        };
        assert_eq!(decoded.tool_calls[0].title.as_deref(), Some(TITLE), "{protocol}");
        assert_eq!(decoded.tool_calls[1].title, None, "{protocol}");
    }
}

// @proves M-05
#[tokio::test]
async fn throughput_excludes_the_first_token_wait_on_all_three_protocols() {
    // Each protocol: pause (ttft), text delta, pause (generation), terminal with
    // 4 completion tokens. The two pauses are equal, so the first-token wait is
    // about half of the whole call: tokens/elapsed is half tokens/generation.
    //
    // The pauses are real wall-clock time (the fixture sleeps on an OS thread,
    // so a paused Tokio clock cannot stand in for them), so `PAUSE` is kept
    // small and the margin against a scheduling stall is bought by the
    // *distinctness* gap below instead. With equal pauses, the correct rate
    // exceeds tokens/elapsed by the ratio (2·P + j)/(P + j), where j is the
    // overhead on the generation pause (overhead on the first pause cancels:
    // it is in both `elapsed` and `ttft`). Staying distinct means that ratio
    // above 1 + gap, which solves to j < P·(1 − gap)/gap. A gap of 0.25 is
    // j < 3·P, so at P = 150 ms the correct rate stays distinct through a
    // 450 ms stall — wider than the 400 ms pause with a 0.5 gap allowed
    // (j < P, 400 ms; the two bounds coincide at gap 0.5, which is why that
    // pair never showed whether the formula was right) —
    // while each protocol waits 0.3 s instead of 0.8 s. The old rate,
    // tokens/elapsed, fails the gap at every j because it equals the very
    // quantity the gap measures against.
    const PAUSE: Duration = Duration::from_millis(150);
    const TOKENS: u64 = 4;
    for (protocol, first, last) in [
        (
            "openai-responses",
            frame("response.output_text.delta", json!({"output_index":0,"delta":"a"})),
            terminal(json!({"status":"completed","usage":{"input_tokens":1,"output_tokens":TOKENS}})),
        ),
        (
            CHAT,
            chat_delta(json!({"content":"a"}), Json::Null),
            chat_delta(json!({}), json!("stop"))
                + &data(json!({"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":TOKENS}}))
                + "data: [DONE]\r\n\r\n",
        ),
        (
            MESSAGES,
            event("message_start", json!({"message":{"usage":{"input_tokens":1,"output_tokens":0}}}))
                + &event("content_block_start", json!({"index":0,"content_block":{"type":"text","text":""}}))
                + &event("content_block_delta", json!({"index":0,"delta":{"type":"text_delta","text":"a"}})),
            event("content_block_stop", json!({"index":0}))
                + &event("message_delta", json!({"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":TOKENS}}))
                + &event("message_stop", json!({})),
        ),
    ] {
        let mock = Mock::start(vec![Reply::timed_sse(vec![
            (PAUSE, first),
            (PAUSE, last),
        ])]);
        let model = EffectiveModel::parse(&json!({
            "provider":protocol, "base_url":mock.base, "name":"fixture-model", "max_retries":0
        }))
        .unwrap();
        let reply = ModelPolicy::new(ResponsesClient::new().unwrap())
            .call(&model, &scope(), &[], &[], None, None, |_| {})
            .await
            .outcome
            .unwrap_or_else(|failure| panic!("{protocol}: {failure}"));
        assert_eq!(reply.content, "a", "{protocol}");
        let elapsed = Duration::from_secs_f64(reply.latency_ms / 1000.0);
        let ttft = Duration::from_secs_f64(reply.ttft_ms / 1000.0);
        // The fixture's timing reached the message intact.
        assert!(ttft >= PAUSE, "{protocol}: ttft {ttft:?} < {PAUSE:?}");
        assert!(
            elapsed >= ttft + PAUSE,
            "{protocol}: elapsed {elapsed:?} lacks the generation pause"
        );
        let whole = TOKENS as f64 / elapsed.as_secs_f64();
        let after_first = TOKENS as f64 / (elapsed - ttft).as_secs_f64();
        let tps = reply.throughput_tps;
        // M-05: the denominator is the generation duration, not the whole call.
        // The 25% band never binds (tps and after_first come from the same two
        // fields); the gap is the assertion that separates the two algorithms.
        assert!(
            (tps - after_first).abs() < after_first * 0.25,
            "{protocol}: tps {tps} is not ~tokens/(elapsed-ttft) {after_first}"
        );
        assert!(
            (tps - whole).abs() > whole * 0.25,
            "{protocol}: tps {tps} wrongly matches tokens/elapsed {whole}"
        );
        mock.requests();
    }
}

// @proves M-05
#[tokio::test]
async fn a_single_delta_terminal_records_no_throughput() {
    // The first delta is also the last: the generation duration is ~0, which
    // M-05 records as 0 rather than a diverging rate.
    let mock = Mock::start(vec![Reply::timed_sse(vec![
        (Duration::from_millis(300), frame("response.output_text.delta", json!({"output_index":0,"delta":"x"}))),
        (Duration::ZERO, terminal(json!({"status":"completed","usage":{"output_tokens":1}}))),
    ])]);
    let model = EffectiveModel::parse(&json!({
        "provider":"openai-responses", "base_url":mock.base, "name":"fixture-model", "max_retries":0
    }))
    .unwrap();
    let reply = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, None, |_| {})
        .await
        .outcome
        .unwrap();
    assert_eq!(reply.content, "x");
    assert!(reply.ttft_ms >= 300.0, "ttft {:?}", reply.ttft_ms);
    assert_eq!(reply.throughput_tps, 0.0);
    mock.requests();
}

// @proves PV-03 R-02
#[tokio::test]
async fn an_empty_terminal_output_is_retried_not_returned_as_an_empty_success() {
    // `response.completed` carries `output: []`, which discards the text that
    // arrived before it. The turn has no content and no tool call, so the
    // adapter must not return an empty success; R-02 retries it as a missing
    // terminal and, after the budget, reports the failure.
    let empty_terminal = frame("response.output_text.delta", json!({"output_index":0,"delta":"discarded"}))
        + &terminal(json!({"status":"completed","output":[]}));
    // max_retries=1 makes two attempts; each one sees the same empty terminal.
    let mock = Mock::start(vec![Reply::sse(
        empty_terminal.clone(),
        "Content-Type: text/event-stream\r\n",
    ), Reply::sse(
        empty_terminal,
        "Content-Type: text/event-stream\r\n",
    )]);
    let model = EffectiveModel::parse(&json!({
        "provider":"openai-responses", "base_url":mock.base, "name":"fixture-model", "max_retries":1
    }))
    .unwrap();
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, None, |_| {})
        .await;
    let failure = result
        .outcome
        .err()
        .unwrap_or_else(|| panic!("an empty output must not be a success"));
    assert_eq!(failure.category, FailureCategory::Retryable);
    assert_eq!(failure.reason, FailureReason::Transport(FailureKind::MissingTerminal));
    // One retry under the budget: both attempts saw the same empty terminal.
    assert_eq!(result.attempts, 2);
    assert_eq!(result.retries.len(), 1);
    assert_eq!(result.retries[0].failure.reason, failure.reason);
    assert_eq!(mock.requests().len(), 2);
}

// @proves S-05
#[tokio::test]
async fn a_model_that_answers_nothing_is_a_legitimate_empty_success_not_a_retry() {
    // The model emits an empty text delta and a terminal with no `output` field.
    // Nothing was discarded: this is the contract's "empty body" answer (the stop
    // hook receives `last_assistant_text: null`), so it is returned once, not retried.
    let empty_answer = frame("response.output_text.delta", json!({"output_index":0,"delta":""}))
        + &terminal(json!({"status":"completed","usage":{"output_tokens":1}}));
    let mock = Mock::start(vec![Reply::sse(
        empty_answer,
        "Content-Type: text/event-stream\r\n",
    )]);
    let model = EffectiveModel::parse(&json!({
        "provider":"openai-responses", "base_url":mock.base, "name":"fixture-model", "max_retries":3
    }))
    .unwrap();
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, None, |_| {})
        .await;
    let reply = result.outcome.unwrap();
    assert_eq!(reply.content, "");
    assert!(reply.tool_calls.is_empty());
    assert_eq!(reply.finished_reason, "stop");
    assert_eq!((result.attempts, result.retries.len()), (1, 0));
    assert_eq!(mock.requests().len(), 1);
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
