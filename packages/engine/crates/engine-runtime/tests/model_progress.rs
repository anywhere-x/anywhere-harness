use std::future::{Future, pending};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anywhere_engine_core::{
    Attachment, ModelFailed, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus,
};
use anywhere_engine_runtime::execution::{
    AdvanceOutcome, AdvanceTarget, AttemptOutcome, ResponsesRunModel, RunHttpWait,
    RunProgressEvent, RunProgressKind, RunTools, Terminal, ToolAuthorization, ToolCompletion,
    advance,
};
use anywhere_engine_runtime::model_http::{
    HttpWait, HttpWaitKind, ModelAttachmentReader, ResponsesClient, ResponsesTool,
};
use anywhere_engine_runtime::model_port::ModelPolicy;
use anywhere_engine_runtime::run_state::{EffectiveConfig, RunIdentity, RunStateError};
use anywhere_engine_store::providers::sqlite::SqliteProvider;
use anywhere_engine_store::store::{
    CreateSessionWithBackground, CreationBackground, LeaseStore, NewSession, NormalizedImage, PreparedUserMessage, ProductSource,
    RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc as async_mpsc, oneshot};

const LIMIT: Duration = Duration::from_secs(10);
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "progress-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const PROTOCOLS: &[(&str, &str)] = &[
    ("openai-responses", "/v1/responses"),
    ("openai-chat", "/v1/chat/completions"),
    ("anthropic-messages", "/v1/messages"),
];

struct Fixture {
    _root: tempfile::TempDir,
    db: Connection,
    store: SqliteProvider,
    run: RunIdentity,
}

impl Fixture {
    async fn start(protocol: &str, base_url: &str, max_retries: u64) -> Self {
        Self::start_with_images(protocol, base_url, max_retries, &[]).await
    }

    async fn start_with_images(
        protocol: &str,
        base_url: &str,
        max_retries: u64,
        images: &[NormalizedImage],
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
        let db = Connection::open(path).unwrap();
        db.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session_id) = store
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
        let mut config = json!({"model": {
            "provider": protocol, "base_url": base_url, "name": "fixture-model",
            "max_retries": max_retries, "timeout_s": 10, "output_idle_timeout_s": 10,
            "response_header_forwarding": {"X-Next":"X-Resume"}
        }});
        if !images.is_empty() {
            config["model"]["input_types"] = json!(["image/png"]);
        }
        store
            .submit_pending_message_with_images(
                PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &session_id,
                    agent_id: "m",
                    request_id: "start",
                    body: "hello fixture",
                    title: None,
                    config: &pending_config(config.as_object().unwrap()),
                    metadata: None,
                },
                images,
            )
            .await
            .unwrap();
        let lease = store
            .acquire_lease(&session_id, "m", "previous")
            .await
            .unwrap()
            .unwrap();
        let opened = store
            .open_run(&session_id, "m", "persisted-run", &lease.token)
            .await
            .unwrap()
            .unwrap();
        store
            .release_lease(&session_id, "m", &lease.token)
            .await
            .unwrap();
        Self {
            _root: root,
            db,
            store,
            run: RunIdentity {
                product_id: PRODUCT.product_id.to_owned(),
                session_id,
                agent_id: "m".into(),
                run_id: opened.run_id,
            },
        }
    }

    fn target(&self) -> AdvanceTarget<'_> {
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &self.run.session_id,
            agent_id: &self.run.agent_id,
            proposed_run_id: "unused-proposal",
            holder: "progress-fixture-worker",
        }
    }

    fn model_facts(&self) -> Vec<(u64, Value)> {
        self.db
            .prepare("SELECT step, content FROM journal WHERE type = 'model.call' ORDER BY seq")
            .unwrap()
            .query_map([], |row| {
                let step = u64::try_from(row.get::<_, i64>(0)?).unwrap();
                let content: String = row.get(1)?;
                Ok((step, serde_json::from_str(&content).unwrap()))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}

struct FixtureTools;

impl RunTools for FixtureTools {
    fn prepare<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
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
        _config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            assert_eq!(call.id, "fixture-call");
            ToolCompletion::Result(ToolMessage::new(
                call,
                "fixture-tool-output",
                ToolStatus::Completed,
            ))
        })
    }
}

fn declare_tools(_config: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(vec![ResponsesTool {
        custom_grammar: None,
        name: "Fixture".into(),
        description: "Returns a fixture value".into(),
        parameters: json!({"type":"object"}),
        side_effect: false,
        inbox_wait_only: false,
        title: None,
    }])
}

struct Mock {
    base_url: String,
    release: mpsc::SyncSender<()>,
    requests: async_mpsc::Receiver<usize>,
    worker: JoinHandle<()>,
}

/// How the mock serves its connections. `Retry` is the one logical request
/// retried on new connections (each later attempt carries the resume header);
/// `Independent(n)` is n separate first attempts, each validated as a first
/// request. The latter is what a takeover produces: the stale owner's one
/// request and the new owner's own first request carry the same body.
#[derive(Clone, Copy)]
enum Serving {
    Retry,
    Independent(usize),
}

impl Mock {
    fn start(protocol: &str, path: &str, retry: bool, cancel: bool) -> Self {
        Self::serve(protocol, path, if retry { Serving::Retry } else { Serving::Independent(1) }, cancel)
    }

    /// `n` independent first attempts. A takeover produces two: the stale
    /// owner's dispatch inside the receipt sample's freshness, and the new
    /// owner's own first request; both carry a first request's shape.
    fn start_first_attempts(protocol: &str, path: &str, n: usize) -> Self {
        Self::serve(protocol, path, Serving::Independent(n), false)
    }

    fn serve(protocol: &str, path: &str, serving: Serving, cancel: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let (release, wait) = mpsc::sync_channel(1);
        let (request, requests) = async_mpsc::channel(3);
        let retry = matches!(serving, Serving::Retry);
        let (prefix, suffix) = stream(protocol, false);
        let tool_suffix = retry.then(|| stream(protocol, true).1);
        let path = path.to_owned();
        let worker = thread::spawn(move || {
            let (count, resumed_after) = match serving {
                Serving::Retry => (3, Some(1)),
                Serving::Independent(count) => (count, None),
            };
            for request_number in 1..=count {
                let mut socket = accept(&listener);
                // Only the retry flow's last attempt carries a tool output.
                let tool_output = retry && request_number == 3;
                read_request(
                    &mut socket,
                    &path,
                    resumed_after.is_some_and(|first| request_number > first),
                    tool_output,
                );
                request.blocking_send(request_number).unwrap();
                wait.recv_timeout(LIMIT).unwrap();
                if retry && request_number == 1 {
                    socket.write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nX-Next: fixture-private-header\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").unwrap();
                    continue;
                }
                let suffix = match (request_number, tool_suffix.as_deref()) {
                    (2, Some(tool_suffix)) => tool_suffix,
                    _ => &suffix,
                };
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{prefix}",
                    prefix.len() + suffix.len(),
                ).unwrap();
                if cancel {
                    match socket.read(&mut [0]) {
                        Ok(0) => {}
                        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
                        result => panic!("the cancelled connection should close: {result:?}"),
                    }
                } else {
                    wait.recv_timeout(LIMIT).unwrap();
                    socket.write_all(suffix.as_bytes()).unwrap();
                }
            }
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        });
        Self {
            base_url,
            release,
            requests,
            worker,
        }
    }
}

fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + LIMIT;
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(LIMIT)).unwrap();
                socket.set_write_timeout(Some(LIMIT)).unwrap();
                return socket;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "HTTP request did not arrive");
                thread::park_timeout(Duration::from_millis(10));
            }
            Err(error) => panic!("fixture accept failed: {error}"),
        }
    }
}

fn read_request(socket: &mut TcpStream, path: &str, resumed: bool, tool_output: bool) {
    let mut input = BufReader::new(socket);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
    let mut length = 0;
    let mut header_resumed = false;
    loop {
        line.clear();
        assert_ne!(input.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse().unwrap();
        }
        if name.eq_ignore_ascii_case("x-resume") {
            header_resumed = value.trim() == "fixture-private-header";
        }
    }
    assert_eq!(resumed, header_resumed);
    let mut body = vec![0; length];
    input.read_exact(&mut body).unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["model"], "fixture-model");
    if tool_output {
        let result = match path {
            "/v1/responses" => body["input"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| {
                    item["type"] == "function_call_output" && item["call_id"] == "fixture-call"
                })
                .map(|item| &item["output"]),
            "/v1/chat/completions" => body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["role"] == "tool" && item["tool_call_id"] == "fixture-call")
                .map(|item| &item["content"]),
            "/v1/messages" => body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|item| item["content"].as_array())
                .flatten()
                .find(|item| item["type"] == "tool_result" && item["tool_use_id"] == "fixture-call")
                .map(|item| &item["content"]),
            _ => unreachable!("fixture path"),
        };
        assert!(
            result
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("fixture-tool-output"))
        );
    }
}

fn stream(protocol: &str, call_tool: bool) -> (String, String) {
    fn sse(kind: &str, data: Value) -> String {
        format!("event: {kind}\ndata: {data}\n\n")
    }
    fn chat_delta(delta: Value, finish_reason: Value) -> String {
        let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]});
        format!("data: {chunk}\n\n")
    }
    match protocol {
        "openai-responses" => {
            let prefix = sse(
                "response.reasoning_summary_text.delta",
                json!({"delta":"thought-fixture"}),
            );
            let mut suffix = sse(
                "response.output_text.delta",
                json!({"delta":"reply-fixture"}),
            );
            if call_tool {
                suffix.push_str(&sse("response.output_item.added", json!({"output_index":1,"item":{
                    "type":"function_call", "id":"fc-fixture", "call_id":"fixture-call", "name":"Fixture", "arguments":""
                }})));
                suffix.push_str(&sse(
                    "response.function_call_arguments.delta",
                    json!({
                        "output_index":1,"item_id":"fc-fixture","delta":"{}"
                    }),
                ));
                suffix.push_str(&sse("response.output_item.done", json!({"output_index":1,"item":{
                    "type":"function_call", "id":"fc-fixture", "call_id":"fixture-call", "name":"Fixture", "arguments":"{}"
                }})));
            }
            suffix.push_str(&sse(
                "response.completed",
                json!({"response":{"status":"completed"}}),
            ));
            (prefix, suffix)
        }
        "openai-chat" => {
            let prefix = chat_delta(json!({"reasoning_content":"thought-fixture"}), Value::Null);
            let mut suffix = chat_delta(json!({"content":"reply-fixture"}), Value::Null);
            let finish = if call_tool {
                suffix.push_str(&chat_delta(
                    json!({"tool_calls":[{"index":0,"id":"fixture-call","type":"function",
                    "function":{"name":"Fixture","arguments":"{"}}]}),
                    Value::Null,
                ));
                suffix.push_str(&chat_delta(
                    json!({"tool_calls":[{"index":0,"function":{"arguments":"}"}}]}),
                    Value::Null,
                ));
                "tool_calls"
            } else {
                "stop"
            };
            suffix.push_str(&chat_delta(json!({}), json!(finish)));
            suffix.push_str("data: [DONE]\n\n");
            (prefix, suffix)
        }
        "anthropic-messages" => {
            let prefix = sse("message_start", json!({"message":{}}))
                + &sse(
                    "content_block_start",
                    json!({"index":0,"content_block":{"type":"thinking","thinking":""}}),
                )
                + &sse(
                    "content_block_delta",
                    json!({"index":0,"delta":{"type":"thinking_delta","thinking":"thought-fixture"}}),
                )
                + &sse(
                    "content_block_delta",
                    json!({"index":0,"delta":{"type":"signature_delta","signature":"fixture-private-signature"}}),
                )
                + &sse("content_block_stop", json!({"index":0}));
            let mut suffix = sse(
                "content_block_start",
                json!({"index":1,"content_block":{"type":"text","text":""}}),
            ) + &sse(
                "content_block_delta",
                json!({"index":1,"delta":{"type":"text_delta","text":"reply-fixture"}}),
            ) + &sse("content_block_stop", json!({"index":1}));
            let finish = if call_tool {
                suffix.push_str(&sse(
                    "content_block_start",
                    json!({"index":2,"content_block":{
                        "type":"tool_use","id":"fixture-call","name":"Fixture","input":{}
                    }}),
                ));
                suffix.push_str(&sse(
                    "content_block_delta",
                    json!({"index":2,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
                ));
                suffix.push_str(&sse("content_block_stop", json!({"index":2})));
                "tool_use"
            } else {
                "end_turn"
            };
            suffix.push_str(&sse(
                "message_delta",
                json!({"delta":{"stop_reason":finish}}),
            ));
            suffix.push_str(&sse("message_stop", json!({})));
            (prefix, suffix)
        }
        _ => unreachable!("fixture protocol"),
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Progress {
    Started,
    Text(String),
    Reasoning(String),
    ToolCall(u64, Option<String>, Option<String>, String),
    Ended(AttemptOutcome),
    Retry(Duration),
}

type Coordinates = (u64, u64);
type ProgressLog = Mutex<Vec<(Coordinates, Progress, Instant)>>;
type WaitLog = Mutex<Vec<(Coordinates, HttpWait)>>;

fn report(event: RunProgressEvent<'_>, run: &RunIdentity, log: &ProgressLog, reason: &Notify) {
    assert_eq!(event.run, run);
    let item = match event.kind {
        RunProgressKind::AttemptStarted => Progress::Started,
        RunProgressKind::TextDelta(text) => Progress::Text(text.into()),
        RunProgressKind::ReasoningDelta(text) => {
            reason.notify_one();
            Progress::Reasoning(text.into())
        }
        RunProgressKind::ToolCallDelta { index, call_id, name, arguments, .. } => {
            Progress::ToolCall(index, call_id.map(str::to_owned), name.map(str::to_owned), arguments.into())
        }
        RunProgressKind::AttemptEnded { outcome } => Progress::Ended(outcome),
        RunProgressKind::RetryScheduled { delay } => Progress::Retry(delay),
    };
    log.lock()
        .unwrap()
        .push(((event.step.get(), event.attempt), item, Instant::now()));
}

fn record_wait(event: RunHttpWait<'_>, run: &RunIdentity, log: &WaitLog) {
    assert_eq!(event.run, run);
    assert!(event.wait.start < event.wait.end);
    log.lock()
        .unwrap()
        .push(((event.step.get(), event.attempt), event.wait));
}

fn count(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

async fn gate<F: Future<Output = Result<AdvanceOutcome, PortError>>, T>(
    driver: Pin<&mut F>,
    external: impl Future<Output = T>,
) -> T {
    tokio::select! {
        biased;
        outcome = driver => panic!("Run finished before releasing fixture data: {outcome:?}"),
        result = tokio::time::timeout(LIMIT, external) => result.unwrap(),
    }
}

// @proves R-02 R-09 CF-25
#[tokio::test]
async fn actual_run_progress_and_io_waits_follow_attempts_across_steps_in_all_protocols() {
    for &(protocol, path) in PROTOCOLS {
        let mut mock = Mock::start(protocol, path, true, false);
        let fixture = Fixture::start(protocol, &mock.base_url, 1).await;
        assert_eq!(fixture.run.run_id, "persisted-run");
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
        let progress_log = ProgressLog::default();
        let waits = WaitLog::default();
        let reason = Notify::new();
        let progress =
            |event: RunProgressEvent<'_>| report(event, &fixture.run, &progress_log, &reason);
        let waiting = |event: RunHttpWait<'_>| record_wait(event, &fixture.run, &waits);
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools)
            .with_progress(&progress)
            .with_http_wait(&waiting);
        let mut driver = Box::pin(advance(
            &fixture.store,
            fixture.target(),
            &model,
            &FixtureTools,
            pending(),
        ));
        let mut released = Vec::new();
        for (index, coordinates) in [(1, 1), (1, 2), (2, 1)].into_iter().enumerate() {
            assert_eq!(
                gate(driver.as_mut(), mock.requests.recv()).await,
                Some(index + 1)
            );
            released.push((coordinates, HttpWaitKind::ResponseHead, Instant::now()));
            mock.release.send(()).unwrap();
            if index > 0 {
                gate(driver.as_mut(), reason.notified()).await;
                assert_eq!(fixture.model_facts().len(), index - 1);
                released.push((coordinates, HttpWaitKind::ResponseBody, Instant::now()));
                mock.release.send(()).unwrap();
            }
        }
        assert_eq!(
            tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap(),
            AdvanceOutcome::Finished {
                run: fixture.run.clone(),
                terminal: Terminal::ModelCompleted
            }
        );
        mock.worker.join().unwrap();

        let log = progress_log.into_inner().unwrap();
        let (tool_index, first_arguments, next_arguments) = match protocol {
            "openai-responses" => (1, "", "{}"),
            "openai-chat" => (0, "{", "}"),
            "anthropic-messages" => (2, "", "{}"),
            _ => unreachable!("fixture protocol"),
        };
        assert_eq!(
            log.iter()
                .map(|(coordinates, event, _)| (*coordinates, event))
                .collect::<Vec<_>>(),
            [
                ((1, 1), &Progress::Started),
                ((1, 1), &Progress::Ended(AttemptOutcome::Failed)),
                ((1, 1), &Progress::Retry(Duration::ZERO)),
                ((1, 2), &Progress::Started),
                ((1, 2), &Progress::Reasoning("thought-fixture".into())),
                ((1, 2), &Progress::Text("reply-fixture".into())),
                ((1, 2), &Progress::ToolCall(tool_index, Some("fixture-call".into()), Some("Fixture".into()), first_arguments.into())),
                ((1, 2), &Progress::ToolCall(tool_index, None, None, next_arguments.into())),
                ((1, 2), &Progress::Ended(AttemptOutcome::Completed)),
                ((2, 1), &Progress::Started),
                ((2, 1), &Progress::Reasoning("thought-fixture".into())),
                ((2, 1), &Progress::Text("reply-fixture".into())),
                ((2, 1), &Progress::Ended(AttemptOutcome::Completed)),
            ]
        );
        let waits = waits.into_inner().unwrap();
        for (coordinates, kind, at) in released {
            assert!(
                waits.iter().any(|(observed, wait)| *observed == coordinates
                    && wait.kind == kind
                    && wait.start <= at
                    && at <= wait.end),
                "{protocol}: missing {kind:?} wait for {coordinates:?}"
            );
        }
        assert!(waits.iter().all(|(coordinates, wait)| {
            let (start, end) = match coordinates {
                (1, 1) => (0, 1),
                (1, 2) => (3, 7),
                (2, 1) => (8, 11),
                _ => return false,
            };
            log[start].2 <= wait.start
                && wait.end <= log[end].2
                && log
                    .iter()
                    .all(|(_, _, time)| *time <= wait.start || wait.end <= *time)
        }));
        assert!(
            waits
                .windows(2)
                .all(|pair| pair[0].1.end <= pair[1].1.start)
        );
        let facts = fixture.model_facts();
        assert_eq!(
            facts.iter().map(|(step, _)| *step).collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(facts[0].1["attempts"], 2);
        assert_eq!(facts[1].1["attempts"], 1);
        assert_eq!(facts[1].1["message"]["content"], "reply-fixture");
    }
}

#[derive(Default)]
struct AttachmentGate {
    entered: Notify,
    resume: Notify,
}

impl ModelAttachmentReader for AttachmentGate {
    fn read_attachment<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        attachment: &'a Attachment,
        _: usize,
    ) -> PortFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            assert_eq!(attachment.path, "/fixture/handoff.png");
            self.entered.notify_one();
            self.resume.notified().await;
            None // An unreadable attachment still permits the text request.
        })
    }
}

// @proves L-01 L-09 S-07 R-06
// A takeover lands between the step-boundary commit and the model dispatch.
// That commit's receipt declared the credential held (L-04), and the model
// request goes out inside the sample's 1-second freshness (L-03), so the stale
// owner makes one request. A model request has no external effect, and the
// stale owner's authority ends at its next commit: the Store's in-transaction
// check refuses the `model.call` (L-04, L-09), so the only model fact on
// record is the new owner's, and the Run finishes from the new owner alone.
#[tokio::test]
async fn takeover_during_model_request_preparation_leaves_only_the_new_owners_model_fact() {
    assert_model_handoff(false).await;
}

// @proves L-03 L-09
// The remainder is shortened below the 10-second margin after the step-boundary
// commit, with the token unchanged. Inside the freshness window the receipt
// sample stands (L-03: the margin stop is judged by the committing
// transaction, and at the latest by the next renewal), so this Run completes
// before a renewal can see the short remainder. The renewal's own stop on a
// Held remainder inside the margin is proven on the lease clock's unit tests.
#[tokio::test]
async fn a_held_dispatch_sample_inside_the_lease_margin_completes_before_the_renewal_margin_stops_it() {
    assert_model_handoff(true).await;
}

async fn assert_model_handoff(short_remaining_lease: bool) {
    // The short-remainder case is not a takeover: the same owner completes the
    // Run, so the mock sees that one request and nothing else.
    let requests = if short_remaining_lease { 1 } else { 2 };
    let mut mock = Mock::start_first_attempts("openai-responses", "/v1/responses", requests);
    let fixture = Fixture::start_with_images(
        "openai-responses",
        &mock.base_url,
        0,
        &[NormalizedImage {
            device_id: "fixture-device".into(),
            path: "/fixture/handoff.png".into(),
            mime_type: "image/png".into(),
            filename: "handoff.png".into(),
            size: 1,
            tokens_estimated: Some(1),
        }],
    )
    .await;
    let next_store = SqliteProvider::open(
        &fixture._root.path().join("engine.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let old_gate = AttachmentGate::default();
    let next_gate = AttachmentGate::default();
    let model = || ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools);
    let old_model = model().with_attachment_reader(&old_gate);
    let next_model = model().with_attachment_reader(&next_gate);
    let started = Instant::now();
    let mut old = Box::pin(advance(
        &fixture.store,
        fixture.target(),
        &old_model,
        &FixtureTools,
        pending(),
    ));
    // Reaching media preparation here requires the Between-step intake to have
    // succeeded. The mock has yet to receive a request from either driver.
    gate(old.as_mut(), old_gate.entered.notified()).await;
    let change_expiry = |remaining| {
        assert_eq!(
            fixture.db.execute(
                "UPDATE lease SET expires_at = unixepoch('subsec') + ?4 \
                 WHERE session_id = ?1 AND agent_id = ?2 AND holder = ?3",
                rusqlite::params![
                    fixture.run.session_id,
                    fixture.run.agent_id,
                    fixture.target().holder,
                    remaining,
                ],
            ).unwrap(),
            1,
        );
    };
    change_expiry(if short_remaining_lease { 8 } else { -1 });
    let mut next = Box::pin(advance(
        &next_store,
        AdvanceTarget { holder: "takeover-worker", ..fixture.target() },
        &next_model,
        &FixtureTools,
        pending(),
    ));
    let current_lease = || fixture.db.query_row(
        "SELECT holder, expires_at - unixepoch('subsec') FROM lease WHERE session_id = ?1 AND agent_id = ?2",
        [&fixture.run.session_id, &fixture.run.agent_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?)),
    ).unwrap();
    if !short_remaining_lease {
        gate(next.as_mut(), next_gate.entered.notified()).await;
        assert_eq!(current_lease().0, "takeover-worker");
    }

    // The stale owner's one request: the step-boundary receipt's sample is
    // still fresh when media preparation returns, so the confirmation that
    // precedes the HTTP request reads nothing and stands on the sample.
    old_gate.resume.notify_one();
    assert_eq!(gate(old.as_mut(), mock.requests.recv()).await, Some(1));
    if short_remaining_lease {
        let (holder, remaining) = current_lease();
        assert_eq!(holder, fixture.target().holder);
        assert!(remaining > 0.0 && remaining < 10.0, "the sample was still Held");
    }
    mock.release.send(()).unwrap();
    mock.release.send(()).unwrap();
    if short_remaining_lease {
        // The Run completes inside the freshness window: the margin stop is
        // the committing transaction's judgment (L-03/L-04), and no renewal
        // has run yet to see the short remainder.
        let outcome = tokio::time::timeout(LIMIT, &mut old).await.unwrap().unwrap();
        assert_eq!(
            outcome,
            AdvanceOutcome::Finished {
                run: fixture.run.clone(),
                terminal: Terminal::ModelCompleted,
            }
        );
        assert!(started.elapsed() < Duration::from_secs(10), "no renewal ran");
        assert_eq!(fixture.model_facts().len(), 1, "the stale owner is still the holder");
        assert_eq!(count(&fixture.db, "SELECT count(*) FROM lease"), 0, "the finished Run released its lease");
        mock.worker.join().unwrap();
        return;
    }
    let lost = tokio::time::timeout(LIMIT, &mut old).await.unwrap().unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(10), "must resolve before the first renewal can discover the loss");
    assert_eq!(lost.downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
    // The stale owner's model reply never became a fact: its commit was refused.
    assert!(fixture.model_facts().is_empty());
    assert_eq!(count(&fixture.db, "SELECT count(*) FROM journal WHERE type = 'run.ended'"), 0);

    next_gate.resume.notify_one();
    assert_eq!(gate(next.as_mut(), mock.requests.recv()).await, Some(2));
    mock.release.send(()).unwrap();
    mock.release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, next).await.unwrap().unwrap(),
        AdvanceOutcome::Finished {
            run: fixture.run.clone(),
            terminal: Terminal::ModelCompleted,
        },
    );
    mock.worker.join().unwrap();
    let run_rows = fixture.db
        .prepare("SELECT type, run_id FROM journal WHERE type IN ('run.started', 'run.ended') ORDER BY seq")
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(run_rows, [
        ("run.started".into(), fixture.run.run_id.clone()),
        ("run.ended".into(), fixture.run.run_id.clone()),
    ]);
    assert_eq!(fixture.model_facts().len(), 1);
}

// @proves R-09 PV-11 L-09
#[tokio::test]
async fn shutting_down_a_pending_body_closes_io_without_emitting_a_terminal_progress_event() {
    for &(protocol, path) in PROTOCOLS {
        let mut mock = Mock::start(protocol, path, false, true);
        let fixture = Fixture::start(protocol, &mock.base_url, 0).await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
        let progress_log = ProgressLog::default();
        let waits = WaitLog::default();
        let reason = Notify::new();
        let progress =
            |event: RunProgressEvent<'_>| report(event, &fixture.run, &progress_log, &reason);
        let waiting = |event: RunHttpWait<'_>| record_wait(event, &fixture.run, &waits);
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, declare_tools)
            .with_progress(&progress)
            .with_http_wait(&waiting);
        let (stop, shutdown) = oneshot::channel();
        let mut driver = Box::pin(advance(
            &fixture.store,
            fixture.target(),
            &model,
            &FixtureTools,
            async {
                shutdown.await.unwrap();
            },
        ));
        assert_eq!(gate(driver.as_mut(), mock.requests.recv()).await, Some(1));
        mock.release.send(()).unwrap();
        gate(driver.as_mut(), reason.notified()).await;
        let requested_stop = Instant::now();
        stop.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(LIMIT, driver).await.unwrap().unwrap(),
            AdvanceOutcome::HandedOff
        );
        mock.worker.join().unwrap();
        assert!(fixture.model_facts().is_empty());
        let log = progress_log.into_inner().unwrap();
        assert_eq!(
            log.iter()
                .map(|(coordinates, event, _)| (*coordinates, event))
                .collect::<Vec<_>>(),
            [
                ((1, 1), &Progress::Started),
                ((1, 1), &Progress::Reasoning("thought-fixture".into())),
            ]
        );
        let waits = waits.into_inner().unwrap();
        assert!(
            waits
                .iter()
                .any(|(coordinates, wait)| *coordinates == (1, 1)
                    && wait.kind == HttpWaitKind::ResponseBody
                    && log[1].2 <= wait.start
                    && wait.end >= requested_stop)
        );
        let terminal_rows: i64 = fixture
            .db
            .query_row(
                "SELECT count(*) FROM journal WHERE type = 'run.ended'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(terminal_rows, 0);
    }
}

// @proves R-02 R-09
#[tokio::test]
async fn a_preparation_failure_has_attempt_boundaries_and_no_external_wait() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    for &(protocol, _) in PROTOCOLS {
        let fixture = Fixture::start(protocol, &base_url, 0).await;
        let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
        let progress_log = ProgressLog::default();
        let waits = WaitLog::default();
        let reason = Notify::new();
        let progress =
            |event: RunProgressEvent<'_>| report(event, &fixture.run, &progress_log, &reason);
        let waiting = |event: RunHttpWait<'_>| record_wait(event, &fixture.run, &waits);
        let reject = |_: &EffectiveConfig| {
            Err(ModelFailed {
                category: "fatal".into(),
                detail: "fixture tool preparation failure".into(),
            })
        };
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, reject)
            .with_progress(&progress)
            .with_http_wait(&waiting);
        let outcome = tokio::time::timeout(
            LIMIT,
            advance(
                &fixture.store,
                fixture.target(),
                &model,
                &FixtureTools,
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            outcome,
            AdvanceOutcome::Finished {
                run: fixture.run.clone(),
                terminal: Terminal::Failed
            }
        );
        let log = progress_log.into_inner().unwrap();
        assert_eq!(
            log.iter()
                .map(|(coordinates, event, _)| (*coordinates, event))
                .collect::<Vec<_>>(),
            [
                ((1, 1), &Progress::Started),
                ((1, 1), &Progress::Ended(AttemptOutcome::Failed)),
            ]
        );
        assert!(waits.into_inner().unwrap().is_empty());
        let facts = fixture.model_facts();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].1["outcome"], "failed");
        assert_eq!(facts[0].1["attempts"], 1);
    }
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
