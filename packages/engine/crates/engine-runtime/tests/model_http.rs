use anywhere_engine_core::{
    AssistantMessage, Message, ToolMessage, ToolStatus, UserMessage, Value,
};
use anywhere_engine_runtime::model_http::{
    AttemptEvent, FailureCategory, FailureKind, ResponsesClient, ResponsesConfig, ResponsesTool,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const FIXTURE_TIMEOUT: Duration = Duration::from_secs(10);

fn config(base_url: impl Into<String>) -> ResponsesConfig {
    ResponsesConfig::new(
        base_url,
        "same-fixture-model",
        FIXTURE_TIMEOUT,
        FIXTURE_TIMEOUT,
    )
}

fn pair(name: &str, value: &str) -> (String, String) {
    (name.into(), value.into())
}

fn user(content: &str) -> Message {
    Message::User(UserMessage {
        content: content.into(),
        ..Default::default()
    })
}

// @proves M-06
#[tokio::test]
async fn a_text_only_model_is_told_about_the_attachment_without_loading_it() {
    let endpoint = Endpoint::sse(terminal(json!({"status":"completed"})));
    let Message::User(mut message) = user("Read this & continue") else {
        unreachable!();
    };
    message.attachments.push(anywhere_engine_core::Attachment {
        uri: None,
        device_id: "fixture-device".into(),
        path: "/fixture/media/sample.png".into(),
        mime_type: "image/png".into(),
        filename: "sample.png".into(),
        size: 10,
        tokens_estimated: Some(1),
    });
    ResponsesClient::new()
        .unwrap()
        .call(
            &config(&endpoint.base_url),
            &[Message::User(message)],
            &[],
            &[],
            |_| {},
        )
        .await
        .unwrap();
    let request = endpoint.request();
    let blocks = request.body["input"][0]["content"].as_array().unwrap();
    assert_eq!(blocks[1]["text"], "Read this & continue");
    assert!(
        blocks[2]["text"]
            .as_str()
            .unwrap()
            .contains("the current model does not support this media type")
    );
    assert!(blocks.iter().all(|part| part["type"] == "input_text"));
}

fn frame(kind: &str, fields: Json) -> String {
    let mut payload = fields.as_object().unwrap().clone();
    payload.insert("type".into(), json!(kind));
    format!("event: {kind}\r\ndata: {}\r\n\r\n", Json::Object(payload))
}

fn terminal(fields: Json) -> String {
    frame("response.completed", json!({"response": fields}))
}

struct Request {
    line: String,
    headers: BTreeMap<String, String>,
    body: Json,
}

fn read_request(socket: &mut TcpStream) -> Request {
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        input.read_line(&mut header).unwrap();
        if header == "\r\n" {
            break;
        }
        let (name, value) = header.split_once(':').expect("HTTP request header");
        assert!(
            headers
                .insert(name.to_ascii_lowercase(), value.trim().to_owned())
                .is_none()
        );
    }
    let mut bytes = vec![0; headers["content-length"].parse().unwrap()];
    input.read_exact(&mut bytes).unwrap();
    Request {
        line,
        headers,
        body: serde_json::from_slice(&bytes).unwrap(),
    }
}

struct Endpoint {
    base_url: String,
    worker: JoinHandle<Request>,
}

impl Endpoint {
    fn spawn(write_response: impl FnOnce(&mut TcpStream) + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let worker = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(FIXTURE_TIMEOUT)).unwrap();
            socket.set_write_timeout(Some(FIXTURE_TIMEOUT)).unwrap();
            let request = read_request(&mut socket);
            write_response(&mut socket);
            request
        });
        Self { base_url, worker }
    }

    fn response(status: &str, headers: &str, body: String) -> Self {
        let reply = format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        Self::spawn(move |socket| socket.write_all(reply.as_bytes()).unwrap())
    }

    fn sse(body: String) -> Self {
        Self::response("200 OK", "Content-Type: text/event-stream\r\n", body)
    }

    fn request(self) -> Request {
        self.worker.join().unwrap()
    }
}

fn start_chunked(socket: &mut TcpStream) {
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
}

fn chunk(socket: &mut TcpStream, data: &[u8]) -> io::Result<()> {
    write!(socket, "{:x}\r\n", data.len())?;
    socket.write_all(data)?;
    socket.write_all(b"\r\n")
}

// @scenario responses-continuation@62e077b875bac4d2
// @proves PV-02 PV-03 PV-06 PV-10
#[tokio::test]
async fn cross_chunk_sse_builds_a_complete_message_and_preserves_tool_schema() {
    let endpoint = Endpoint::spawn(|socket| {
        start_chunked(socket);
        let stream = [
            // Deliberately includes a CR/LF, multi-line data and a multibyte character.
            "\u{feff}: heartbeat\r\nevent: response.output_text.delta\r\ndata: {\r\ndata: \"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"你\"}\r\n\r\n".into(),
            frame("response.output_text.delta", json!({"output_index":0,"delta":"好"})),
            frame("response.reasoning_summary_text.delta", json!({"output_index":1,"delta":"plan"})),
            frame("response.output_item.added", json!({"output_index":2,"item":{
                "type":"function_call","id":"fc-a","call_id":"call-a","name":"local__read","arguments":""
            }})),
            frame("response.output_item.added", json!({"output_index":3,"item":{
                "type":"function_call","id":"fc-b","call_id":"call-b","name":"Optional","arguments":""
            }})),
            frame("response.function_call_arguments.delta", json!({"item_id":"fc-a","delta":"{\"path\":"})),
            frame("response.function_call_arguments.delta", json!({"output_index":3,"delta":"[\"bad-argument-fixture\"]"})),
            frame("response.function_call_arguments.delta", json!({"item_id":"fc-a","delta":"\"a.txt\"}"})),
            terminal(json!({"status":"completed","usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10,
                "input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":1}}})),
        ].concat();
        // An HTTP chunk boundary falls between each SSE byte (including UTF-8 and CRLF).
        for byte in stream.as_bytes().chunks(1) {
            chunk(socket, byte).unwrap();
        }
        socket.write_all(b"0\r\n\r\n").unwrap();
    });
    let mut config = config(format!("{}/?fixture=1", endpoint.base_url));
    config.api_key = Some("synthetic-key-fixture".into());
    config.session_id = Some("fixture-session".into());
    config.extra_headers = vec![pair("X-Fixture-Fixed", "synthetic-fixed-fixture")];
    let parameters = json!({"type":"object","properties":{"path":{"type":"string"},"optional":{"type":"string"}},"required":["path"]});
    let tools = [ResponsesTool {
        custom_grammar: None,
        name: "local.read".into(),
        description: "fixture".into(),
        parameters: parameters.clone(),
        side_effect: false,
        inbox_wait_only: false,
        title: None,
    }];
    let mut live_text = String::new();
    let mut live_reasoning = String::new();
    let mut tool_fragments = String::new();
    let reply = ResponsesClient::new()
        .unwrap()
        .call(
            &config,
            &[user("<source>&")],
            &tools,
            &[],
            |event| match event {
                AttemptEvent::TextDelta(text) => live_text.push_str(text),
                AttemptEvent::ReasoningDelta(text) => live_reasoning.push_str(text),
                AttemptEvent::ToolCallDelta {
                    output_index: 2,
                    arguments_delta,
                    ..
                } => tool_fragments.push_str(arguments_delta),
                _ => {}
            },
        )
        .await
        .unwrap();
    assert_eq!(reply.content, "你好");
    assert_eq!(live_text, reply.content);
    assert_eq!(live_reasoning, reply.reasoning);
    assert_eq!(reply.reasoning, "plan");
    assert_eq!(reply.model, "same-fixture-model");
    assert_eq!(reply.finished_reason, "tool_calls");
    let usage = reply.usage.unwrap();
    assert_eq!(
        (
            usage.prompt_tokens,
            usage.completion_tokens,
            usage.total_tokens
        ),
        (Some(7), Some(3), Some(10))
    );
    assert_eq!((usage.cached_tokens, usage.cache_creation_tokens), (2, 0));
    let [first, second] = reply.tool_calls.as_slice() else {
        panic!("expected two tool calls")
    };
    assert_eq!((&*first.id, &*first.name), ("call-a", "local.read"));
    assert_eq!(tool_fragments, r#"{"path":"a.txt"}"#);
    assert_eq!(first.arguments["path"], Value::String("a.txt".into()));
    assert!(!first.side_effect);
    assert_eq!((&*second.id, &*second.name), ("call-b", "Optional"));
    assert!(second.arguments.is_empty() && !second.argument_error.is_empty());
    assert!(!second.argument_error.contains("bad-argument-fixture"));
    assert!(second.side_effect);
    let request = endpoint.request();
    assert_eq!(request.line, "POST /v1/responses?fixture=1 HTTP/1.1\r\n");
    assert_eq!(
        request.headers["authorization"],
        "Bearer synthetic-key-fixture"
    );
    assert_eq!(
        request.headers["x-fixture-fixed"],
        "synthetic-fixed-fixture"
    );
    assert_eq!(request.headers["x-session-id"], "fixture-session");
    assert_eq!(request.headers["accept"], "text/event-stream");
    assert_eq!(
        request.body["input"][0]["content"],
        "<user received_at=\"unknown\"><source>&</user>"
    );
    assert_eq!(request.body["model"], "same-fixture-model");
    assert_eq!(request.body["stream"], true);
    assert_eq!(request.body["store"], false);
    assert_eq!(request.body["tools"][0]["name"], "local__read");
    assert_eq!(request.body["tools"][0]["strict"], false);
    assert_eq!(request.body["tools"][0]["parameters"], parameters);
    let rendered = format!("{config:?}");
    assert!(!rendered.contains("synthetic-key-fixture"));
    assert!(!rendered.contains("synthetic-fixed-fixture"));
}

// @proves PV-03
// @scenario provider-stream-malformed@b8923cef7f195a69
#[tokio::test]
async fn unrepresentable_numbers_reject_the_whole_tool_argument_object() {
    let endpoint = Endpoint::sse(terminal(json!({
        "status": "completed",
        "output": [
            {
                "type": "function_call", "status": "completed", "call_id": "call-out-of-range",
                "name": "Fixture", "arguments": r#"{"sibling":"private-argument-fixture","nested":[{"number":1e400}]}"#,
            },
            {
                "type": "function_call", "status": "completed", "call_id": "call-in-range",
                "name": "Fixture", "arguments": r#"{"wide":18446744073709551615,"fraction":1.25}"#,
            },
        ]
    })));
    let reply = ResponsesClient::new()
        .unwrap()
        .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap();
    let [invalid, valid] = reply.tool_calls.as_slice() else {
        panic!("expected both calls from the completed response")
    };
    assert_eq!(
        (&*invalid.id, &*invalid.name),
        ("call-out-of-range", "Fixture")
    );
    assert!(invalid.arguments.is_empty());
    assert!(!invalid.argument_error.is_empty());
    assert!(!invalid.argument_error.contains("1e400"));
    assert!(!invalid.argument_error.contains("private-argument-fixture"));
    assert_eq!(valid.arguments["wide"], Value::Unsigned(u64::MAX));
    assert_eq!(valid.arguments["fraction"], Value::Float(1.25));
    assert!(valid.argument_error.is_empty());
    endpoint.request();
}

// @proves PV-03 PV-05
// @scenario provider-stream-malformed@b8923cef7f195a69
#[tokio::test]
async fn a_clean_eof_completes_explicitly_closed_responses_output_items() {
    let reasoning = frame("response.reasoning_summary_text.delta", json!({
        "output_index":0,"item_id":"reasoning-0","summary_index":0,"delta":"plan"
    })) + &frame("response.output_item.done", json!({"output_index":0,"item":{
        "type":"reasoning","id":"reasoning-0","status":"completed",
        "summary":[{"type":"summary_text","text":"plan"}]
    }}));
    let text = frame("response.output_item.added", json!({"output_index":1,"item":{
        "type":"message","id":"message-1","role":"assistant","status":"in_progress","content":[]
    }})) + &frame("response.output_text.delta", json!({
        "output_index":1,"item_id":"message-1","content_index":0,"delta":"answer"
    }));
    let closed_item = frame("response.output_item.done", json!({"output_index":1,"item":{
        "type":"message","id":"message-1","role":"assistant","status":"completed",
        "content":[{"type":"output_text","text":"answer"}]
    }}));
    let completed = reasoning + &text + &closed_item;
    let client = ResponsesClient::new().unwrap();
    let endpoint = Endpoint::sse(completed.clone());
    let mut observed = String::new();
    let reply = client
        .call(&config(&endpoint.base_url), &[], &[], &[], |event| {
            if let AttemptEvent::TextDelta(text) = event {
                observed.push_str(text);
            }
        })
        .await
        .unwrap();
    assert_eq!(observed, "answer");
    assert_eq!(reply.content, "answer");
    assert_eq!(reply.reasoning, "plan");
    assert_eq!(reply.finished_reason, "stop");
    assert!(reply.usage.is_none() && reply.tool_calls.is_empty());
    endpoint.request();

    let open_item = frame("response.output_item.added", json!({"output_index":2,"item":{
        "type":"message","id":"message-2","role":"assistant","status":"in_progress","content":[]
    }}));
    let closed_tool = frame("response.output_item.done", json!({"output_index":2,"item":{
        "type":"function_call","id":"tool-2","call_id":"call-2","name":"Write",
        "status":"completed","arguments":"{\"path\":\"fixture.txt\"}"
    }}));
    let endpoint = Endpoint::sse(completed.clone() + &closed_tool);
    let reply = client
        .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap();
    let [tool_call] = reply.tool_calls.as_slice() else {
        panic!("expected one explicitly completed tool call");
    };
    assert_eq!(reply.finished_reason, "tool_calls");
    assert_eq!((&*tool_call.id, &*tool_call.name), ("call-2", "Write"));
    assert_eq!(tool_call.arguments["path"], Value::String("fixture.txt".into()));
    endpoint.request();

    let incomplete_tool = frame("response.output_item.done", json!({"output_index":2,"item":{
        "type":"function_call","id":"tool-2","call_id":"call-2","name":"Write",
        "status":"incomplete","arguments":"{}"
    }}));
    for suffix in [&open_item, &incomplete_tool, "event: response.failed\r\ndata: {"] {
        let endpoint = Endpoint::sse(completed.clone() + suffix);
        let error = client
            .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
            .await
            .unwrap_err();
        assert_eq!(error.kind, FailureKind::MissingTerminal);
        endpoint.request();
    }

    let failed = frame("response.failed", json!({"response":{
        "status":"failed","error":{"code":"server_error"}
    }}));
    let endpoint = Endpoint::sse(completed.clone() + &failed);
    let error = client
        .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap_err();
    assert_eq!(error.kind, FailureKind::ProviderError);
    endpoint.request();

    let endpoint = Endpoint::spawn(move |socket| {
        start_chunked(socket);
        chunk(socket, completed.as_bytes()).unwrap();
        // Close HTTP without the final chunk to simulate an interrupted transport.
    });
    let error = client
        .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap_err();
    assert_eq!(error.kind, FailureKind::Network);
    endpoint.request();
}

// @proves PV-03 PV-05
// @scenario provider-stream-malformed@b8923cef7f195a69
#[tokio::test]
async fn a_length_terminal_is_authoritative_but_eof_cannot_complete_partial_output() {
    let delta = frame("response.output_text.delta", json!({"delta":"partial"}));
    let closed = Endpoint::sse(format!("{delta}data: [DONE]\n\n"));
    let client = ResponsesClient::new().unwrap();
    let mut observed = String::new();
    let error = client
        .call(&config(&closed.base_url), &[], &[], &[], |event| {
            if let AttemptEvent::TextDelta(text) = event {
                observed.push_str(text);
            }
        })
        .await
        .unwrap_err();
    assert_eq!(observed, "partial");
    assert_eq!(
        (error.category, error.kind),
        (FailureCategory::Retryable, FailureKind::MissingTerminal)
    );
    closed.request();

    let finished = Endpoint::sse(
        delta
            + &frame(
                "response.incomplete",
                json!({"response":{
                    "status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},
                    "output":[{"type":"message","content":[{"type":"output_text","text":"partial answer"}]},
                        {"type":"function_call","status":"incomplete","name":"Unsafe","call_id":"not-finished","arguments":"{}"}]
                }}),
            ),
    );
    let result = client
        .call(&config(&finished.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap();
    assert_eq!(result.content, "partial answer");
    assert_eq!(result.finished_reason, "length");
    assert!(result.tool_calls.is_empty());
    finished.request();
}

// @scenario model-fixed-headers@0e7ade8d4f5306bb
// @proves CF-24 CF-25 PV-06 PV-07
#[tokio::test]
async fn invalid_config_is_rejected_before_dialing_and_redirects_stay_at_the_original_target() {
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    other.set_nonblocking(true).unwrap();
    let other_url = format!("http://{}/unexpected", other.local_addr().unwrap());
    let base = config(&other_url);
    let client = ResponsesClient::new().unwrap();
    for (fixed, rules, forwarded) in [
        (
            vec![pair("AUTHORIZATION", "private-fixture")],
            vec![],
            vec![],
        ),
        (
            vec![pair("X-One", "private-fixture"), pair("x-one", "v")],
            vec![],
            vec![],
        ),
        (
            vec![pair("X-One", "private-fixture\r\nX-Bad: v")],
            vec![],
            vec![],
        ),
        (vec![pair("Bad Name", "private-fixture")], vec![], vec![]),
        (
            vec![pair("X-One", "private-fixture")],
            vec![pair("X-Next", "x-one")],
            vec![],
        ),
        (
            vec![],
            vec![pair("X-Next", "X-Turn"), pair("X-Another", "x-turn")],
            vec![],
        ),
        (
            vec![],
            vec![pair("X-Next", "X-Turn"), pair("x-next", "X-Another")],
            vec![],
        ),
        (vec![], vec![pair("X-Next", "Host")], vec![]),
        (
            vec![],
            vec![],
            vec![pair("X-Undeclared", "private-fixture")],
        ),
        (
            vec![],
            vec![pair("X-Next", "X-Turn")],
            vec![pair("X-Turn", "private-fixture"), pair("x-turn", "v")],
        ),
        (
            vec![],
            vec![pair("X-Next", "X-Turn")],
            vec![pair("X-Turn", "private-fixture\u{7f}")],
        ),
    ] {
        let mut attempt = base.clone();
        attempt.extra_headers = fixed;
        attempt.response_header_forwarding = rules;
        let error = client
            .call(&attempt, &[], &[], &forwarded, |_| {
                panic!("no response expected")
            })
            .await
            .unwrap_err();
        assert!(matches!(error.kind, FailureKind::InvalidConfig(_)));
        assert!(!format!("{error} {error:?}").contains("private-fixture"));
    }
    for url in [
        "file:///fixture",
        "//127.0.0.1",
        "https:127.0.0.1",
        "http:///127.0.0.1",
        "http://secret-fixture@127.0.0.1",
    ] {
        let error = client
            .call(&config(url), &[], &[], &[], |_| {
                panic!("no response expected")
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind, FailureKind::InvalidConfig("model.base_url"));
        assert!(!format!("{error} {error:?}").contains("secret-fixture"));
    }
    let redirect = Endpoint::response(
        "307 Temporary Redirect",
        &format!("Location: {other_url}\r\nX-Next: redirect-marker\r\n"),
        String::new(),
    );
    let mut attempt = config(&redirect.base_url);
    attempt.api_key = Some("synthetic-redirect-key".into());
    attempt.session_id = Some("synthetic-redirect-session".into());
    attempt.extra_headers = vec![pair("X-Fixed", "synthetic-redirect-fixed")];
    attempt.response_header_forwarding = vec![pair("X-Next", "X-Turn")];
    let mut seen = Vec::new();
    let error = client
        .call(
            &attempt,
            &[],
            &[],
            &[pair("X-Turn", "synthetic-redirect-turn")],
            |event| {
                if let AttemptEvent::ResponseHeaders(headers) = event {
                    seen.extend_from_slice(headers);
                }
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        (error.kind, error.status),
        (FailureKind::Redirect, Some(307))
    );
    assert_eq!(seen, [pair("x-next", "redirect-marker")]);
    let sent = redirect.request();
    assert_eq!(
        sent.headers["authorization"],
        "Bearer synthetic-redirect-key"
    );
    assert_eq!(sent.headers["x-session-id"], "synthetic-redirect-session");
    assert_eq!(sent.headers["x-fixed"], "synthetic-redirect-fixed");
    assert_eq!(sent.headers["x-turn"], "synthetic-redirect-turn");
    assert_eq!(
        other.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @proves PV-05 PV-07
#[tokio::test]
async fn failure_returns_only_declared_single_headers_and_classifies_without_error_body_text() {
    let endpoint = Endpoint::response(
        "429 Too Many Requests",
        "Retry-After: 2\r\nX-Next: private-marker-fixture\r\nX-Multi: first\r\nX-Multi: second\r\nX-Empty: \r\nX-Unlisted: private-unlisted-fixture\r\n",
        "{\"message\":\"private-error-fixture\"}".into(),
    );
    let mut attempt = config(&endpoint.base_url);
    attempt.response_header_forwarding = vec![
        pair("X-NEXT", "X-Turn"),
        pair("X-Multi", "X-Other"),
        pair("X-Empty", "X-Old"),
    ];
    let client = ResponsesClient::new().unwrap();
    let mut headers = Vec::new();
    let failure = client
        .call(&attempt, &[], &[], &[], |event| {
            assert!(!format!("{event:?}").contains("private-marker-fixture"));
            if let AttemptEvent::ResponseHeaders(values) = event {
                headers.extend_from_slice(values);
            }
        })
        .await
        .unwrap_err();
    assert_eq!(headers, [pair("x-next", "private-marker-fixture")]);
    assert_eq!(
        (failure.category, failure.status, failure.retry_after),
        (
            FailureCategory::Retryable,
            Some(429),
            Some(Duration::from_secs(2))
        )
    );
    assert!(!format!("{failure} {failure:?}").contains("private-error-fixture"));
    endpoint.request();

    for (status, body, expected) in [
        (
            "598 Fixture",
            json!({"error":{"code":"fixture"}}),
            FailureCategory::Retryable,
        ),
        (
            "400 Bad Request",
            json!({"error":{"code":"context_length_exceeded"}}),
            FailureCategory::ContextOverflow,
        ),
        (
            "400 Bad Request",
            json!({"error":{"message":"context_length_exceeded"}}),
            FailureCategory::Fatal,
        ),
    ] {
        let endpoint = Endpoint::response(
            status,
            "Content-Type: application/json\r\n",
            body.to_string(),
        );
        let failure = client
            .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
            .await
            .unwrap_err();
        assert_eq!(failure.category, expected);
        endpoint.request();
    }
    let endpoint = Endpoint::sse(
        frame("response.output_text.delta", json!({"delta":"partial"}))
            + &frame(
                "response.failed",
                json!({"response":{"status":"failed","error":{"code":"server_error","message":"private-error-fixture"}}}),
            ),
    );
    let failure = client
        .call(&config(&endpoint.base_url), &[], &[], &[], |_| {})
        .await
        .unwrap_err();
    assert_eq!(
        (failure.category, failure.kind),
        (FailureCategory::Retryable, FailureKind::ProviderError)
    );
    assert!(!format!("{failure} {failure:?}").contains("private-error-fixture"));
    endpoint.request();
}

// @proves PV-11
#[tokio::test]
async fn network_and_effective_output_deadlines_are_independent() {
    for (output, heartbeat, expected) in [
        (false, true, FailureKind::OutputIdleTimeout),
        (true, true, FailureKind::OutputIdleTimeout),
        (false, false, FailureKind::NetworkTimeout),
    ] {
        let endpoint = Endpoint::spawn(move |socket| {
            start_chunked(socket);
            if output {
                chunk(
                    socket,
                    frame("response.output_text.delta", json!({"delta":"partial"})).as_bytes(),
                )
                .unwrap();
            }
            socket
                .set_read_timeout(Some(Duration::from_millis(25)))
                .unwrap();
            let deadline = Instant::now() + FIXTURE_TIMEOUT;
            let noise = ": ping\n\n".to_owned()
                + &frame("response.output_text.delta", json!({"delta":""}))
                + &frame(
                    "response.in_progress",
                    json!({"response":{"usage":{"total_tokens":5}}}),
                );
            loop {
                assert!(
                    Instant::now() < deadline,
                    "client left its stalled request open"
                );
                match socket.read(&mut [0]) {
                    Ok(0) => break,
                    Err(error) if error.kind() == io::ErrorKind::ConnectionReset => break,
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        ) =>
                    {
                        if heartbeat && chunk(socket, noise.as_bytes()).is_err() {
                            break;
                        }
                    }
                    other => panic!("unexpected fixture socket state: {other:?}"),
                }
            }
        });
        let mut attempt = config(&endpoint.base_url);
        let short = Duration::from_millis(500);
        if heartbeat {
            attempt.output_idle_timeout = short;
        } else {
            attempt.timeout = short;
        }
        let mut partial = String::new();
        let failure = ResponsesClient::new()
            .unwrap()
            .call(&attempt, &[], &[], &[], |event| {
                if let AttemptEvent::TextDelta(text) = event {
                    partial.push_str(text);
                }
            })
            .await
            .unwrap_err();
        assert_eq!(partial, if output { "partial" } else { "" });
        assert_eq!(
            (failure.category, failure.kind),
            (FailureCategory::Retryable, expected)
        );
        tokio::task::spawn_blocking(move || endpoint.request())
            .await
            .unwrap();
    }
}

// @proves PV-11
#[tokio::test]
async fn dropping_an_attempt_closes_its_in_flight_response() {
    let endpoint = Endpoint::spawn(|socket| {
        start_chunked(socket);
        let mut buffer = [0];
        match socket.read(&mut buffer) {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("client did not close the in-flight response: {other:?}"),
        }
    });
    let client = ResponsesClient::new().unwrap();
    let mut config = config(&endpoint.base_url);
    config.timeout = Duration::from_secs(60);
    config.output_idle_timeout = Duration::from_secs(60);
    config.response_header_forwarding = vec![pair("X-Ready", "X-Resume")];
    let (ready, headers_received) = tokio::sync::oneshot::channel();
    let mut ready = Some(ready);
    let mut call = Box::pin(client.call(&config, &[], &[], &[], |event| {
        if let AttemptEvent::ResponseHeaders(_) = event {
            ready.take().unwrap().send(()).unwrap();
        }
    }));
    tokio::select! {
        result = &mut call => panic!("request completed before cancellation: {result:?}"),
        ready = tokio::time::timeout(FIXTURE_TIMEOUT, headers_received) => ready.unwrap().unwrap(),
    }
    drop(call);
    tokio::task::spawn_blocking(move || endpoint.request())
        .await
        .unwrap();
}

struct NodeMock {
    child: Child,
    base_url: String,
}

impl NodeMock {
    fn start() -> Self {
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../mock-model/src/server.mjs");
        let child = Command::new("node")
            .arg(script)
            .env_remove("NODE_OPTIONS")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the repository's Node Mock");
        let mut mock = Self {
            child,
            base_url: String::new(),
        };
        let stdout = mock.child.stdout.take().unwrap();
        let (ready, readiness) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout)
                .read_line(&mut line)
                .map(|_| line.trim().to_owned());
            let _ = ready.send(result);
        });
        mock.base_url = readiness
            .recv_timeout(FIXTURE_TIMEOUT)
            .expect("Node Mock readiness")
            .unwrap();
        assert!(mock.base_url.starts_with("http://127.0.0.1:") && mock.base_url.ends_with("/v1"));
        mock
    }
}

impl Drop for NodeMock {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn mock_turn(
    client: &ResponsesClient,
    config: &ResponsesConfig,
    context: &[Message],
    forwarded: &[(String, String)],
) -> (AssistantMessage, Vec<(String, String)>) {
    let mut observed = None;
    let reply = client
        .call(config, context, &[], forwarded, |event| {
            if let AttemptEvent::ResponseHeaders(headers) = event {
                assert!(observed.replace(headers.to_owned()).is_none());
            }
        })
        .await
        .unwrap();
    (
        reply,
        observed.expect("one response header event for the configured rule"),
    )
}

// @scenario model-fixed-headers@0e7ade8d4f5306bb
// @proves CF-25 PV-02 PV-03 PV-06 PV-07
#[tokio::test]
async fn repository_node_mock_selects_the_fixed_header_scenario_and_requires_each_turn_marker() {
    let mock = NodeMock::start();
    let client = ResponsesClient::new().unwrap();
    let mut model = config(&mock.base_url);
    model.session_id = Some("rust-model-fixture".into());
    model.extra_headers = vec![pair("X-Mock-Scenario", "one-run-basic")];
    model.response_header_forwarding = vec![pair("X-Mock-Next-Turn", "X-Mock-Turn")];

    let mut context = vec![user("hello")];
    let (plain, headers) = mock_turn(&client, &model, &context, &[]).await;
    assert_eq!(plain.content, "Hello, how can I help you?");
    assert_eq!(
        plain.reasoning,
        "The user just said hello. Answer directly."
    );
    assert_eq!(plain.usage.unwrap().total_tokens, Some(14));
    assert!(plain.tool_calls.is_empty() && headers.is_empty());

    // Same model and endpoint. The declared fixed header selects the other script.
    model.extra_headers = vec![pair("X-Mock-Scenario", "tool-loop")];
    let (first, headers) = mock_turn(&client, &model, &context, &[]).await;
    assert_eq!(headers, [pair("x-mock-next-turn", "tool-loop.2")]);
    let [call] = first.tool_calls.as_slice() else {
        panic!("expected one fixture call")
    };
    assert_eq!((&*call.id, &*call.name), ("c1", "Bash"));
    assert_eq!(call.arguments["command"], Value::String("ls".into()));
    let output = ToolMessage::new(
        call,
        "fixture result without executing the tool",
        ToolStatus::Completed,
    );
    context.extend([Message::Assistant(first), Message::Tool(output)]);

    let missing_marker = client
        .call(&model, &context, &[], &[], |_| {})
        .await
        .unwrap_err();
    assert_eq!(
        (missing_marker.category, missing_marker.status),
        (FailureCategory::Fatal, Some(400))
    );
    // The caller maps the received source to its declared target for the next attempt.
    let next = [pair("x-mock-turn", &headers[0].1)];
    let (second, headers) = mock_turn(&client, &model, &context, &next).await;
    assert_eq!(headers, [pair("x-mock-next-turn", "tool-loop.3")]);
    let [call] = second.tool_calls.as_slice() else {
        panic!("expected one fixture call")
    };
    assert_eq!((&*call.id, &*call.name), ("c2", "Read"));
    assert_eq!(call.arguments["path"], Value::String("a.py".into()));
    let output = ToolMessage::new(
        call,
        "second fixture result without executing the tool",
        ToolStatus::Completed,
    );
    context.extend([Message::Assistant(second), Message::Tool(output)]);

    let next = [pair("x-mock-turn", &headers[0].1)];
    let (last, headers) = mock_turn(&client, &model, &context, &next).await;
    assert_eq!(last.content, "both tools finished");
    assert_eq!(last.finished_reason, "stop");
    assert_eq!(last.usage.unwrap().total_tokens, Some(38));
    assert!(headers.is_empty());
}

// @scenario write-custom-patch@b3695c1100df2e0d
#[tokio::test]
async fn patch_custom_name_is_stable_in_stream_and_replayed_history() {
    let input = "*** Begin Patch\n*** Delete File: fixture\n*** End Patch";
    let stream = frame("response.output_item.done", json!({"output_index":0,"item":{
        "type":"custom_tool_call", "name":"apply_patch", "input":input, "call_id":"patch-1", "status":"completed"
    }})) + &terminal(json!({"status":"completed"}));
    let endpoint = Endpoint::sse(stream);
    let tools = [ResponsesTool {
        name: "apply_patch".into(), title: Some("Apply Patch".into()), custom_grammar: Some("start: /.+/"),
        parameters: json!({}), description: "patch".into(), side_effect: true, inbox_wait_only: false,
    }];
    let client = ResponsesClient::new().unwrap();
    let mut live = Vec::new();
    let mut reply = client.call(&config(&endpoint.base_url), &[user("fixture")], &tools, &[], |event| {
        if let AttemptEvent::ToolCallDelta { name: Some(name), .. } = event {
            live.push(name.to_owned());
        }
    }).await.unwrap();
    assert_eq!(live, ["apply_patch"]);
    assert_eq!(endpoint.request().body["tools"][0]["name"], "apply_patch");
    assert_eq!(reply.tool_calls[0].name, "apply_patch");
    // Continue a conversation whose immutable journal predates the canonical name.
    reply.tool_calls[0].name = "ApplyPatch".into();
    let result = ToolMessage::new(&reply.tool_calls[0], "deleted", ToolStatus::Completed);
    let context = [Message::Assistant(reply), Message::Tool(result)];
    let endpoint = Endpoint::sse(frame("response.output_text.delta", json!({"delta":"done"}))
        + &terminal(json!({"status":"completed"})));
    client.call(&config(&endpoint.base_url), &context, &tools, &[], |_| {}).await.unwrap();
    let history = &endpoint.request().body["input"];
    assert_eq!(history[0], json!({"type":"custom_tool_call", "call_id":"patch-1", "name":"apply_patch", "input":input}));
    assert_eq!(history[1]["type"], "custom_tool_call_output");
    assert_eq!(history[1]["call_id"], "patch-1");

    let endpoint = Endpoint::sse(frame("response.output_text.delta", json!({"delta":"done"}))
        + &terminal(json!({"status":"completed"})));
    let mut functions_only = config(&endpoint.base_url);
    functions_only.supports_custom_tools = false;
    client.call(&functions_only, &context, &[], &[], |_| {}).await.unwrap();
    let body = endpoint.request().body;
    assert!(body.get("supports_custom_tools").is_none());
    let history = &body["input"];
    assert_eq!(history[0]["type"], "function_call");
    assert_eq!(history[0]["name"], "apply_patch");
    assert_eq!(history[0]["call_id"], "patch-1");
    assert_eq!(serde_json::from_str::<Json>(history[0]["arguments"].as_str().unwrap()).unwrap(), json!({"input":input}));
    assert_eq!(history[1]["type"], "function_call_output");
    assert_eq!(history[1]["call_id"], "patch-1");
}
