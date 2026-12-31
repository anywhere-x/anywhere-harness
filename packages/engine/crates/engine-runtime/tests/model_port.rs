use anywhere_engine_runtime::model_http::{FailureKind, ResponsesClient};
use anywhere_engine_runtime::model_port::{
    EffectiveModel, FailureCategory, FailureReason, ModelEvent, ModelPolicy, ModelProtocol,
    ModelScope, SecretOpenError,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anywhere_engine_runtime::model_port::{
    ForwardingEnvelope, ForwardingEnvelopeError, ForwardingState,
};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const TEST_TIMEOUT: Duration = Duration::from_secs(15);
const COMPLETED: &str = concat!(
    "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"whole\"}\n\n",
    "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
);
const TRUNCATED: &str = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n";

type Headers = BTreeMap<String, String>;

fn scope() -> ModelScope {
    ModelScope {
        product_id: "product".into(),
        session_id: "session".into(),
        agent_id: "agent".into(),
        run_id: "run".into(),
        purpose: "main".into(),
    }
}

fn config(endpoint: &str) -> Value {
    json!({"provider":"openai-responses", "base_url":endpoint, "name":"fixture-model"})
}

fn model(endpoint: &str, retries: u64, rules: bool) -> EffectiveModel {
    let mut value = config(endpoint);
    value["max_retries"] = json!(retries);
    if rules {
        value["response_header_forwarding"] = json!({"X-Next": "X-Resume"});
    }
    EffectiveModel::parse(&value).unwrap()
}

fn sealed(seed: &str) -> Value {
    json!({"$secret":{"kid":"fixture-key", "nonce":"fixture-nonce", "ct":seed}})
}

fn sse(body: &str, headers: &str) -> String {
    response(
        "200 OK",
        &format!("Content-Type: text/event-stream\r\n{headers}"),
        body,
    )
}

fn response(status: &str, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n{headers}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

struct Mock {
    url: String,
    worker: JoinHandle<Vec<Headers>>,
}

impl Mock {
    fn start(replies: Vec<String>) -> Self {
        let socket = listener();
        let url = url(&socket);
        let worker = thread::spawn(move || {
            let deadline = Instant::now() + TEST_TIMEOUT;
            replies
                .into_iter()
                .map(|response| {
                    let (mut stream, _) = loop {
                        match socket.accept() {
                            Ok(accepted) => break accepted,
                            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                assert!(
                                    Instant::now() < deadline,
                                    "expected model call did not arrive"
                                );
                                thread::park_timeout(Duration::from_millis(5));
                            }
                            Err(error) => panic!("listen failed: {error}"),
                        }
                    };
                    stream.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
                    stream.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
                    let headers = read_request(&mut stream);
                    stream.write_all(response.as_bytes()).unwrap();
                    headers
                })
                .collect()
        });
        Self { url, worker }
    }

    fn requests(self) -> Vec<Headers> {
        self.worker.join().unwrap()
    }
}

fn listener() -> TcpListener {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    socket
}

fn url(listener: &TcpListener) -> String {
    format!("http://{}/v1", listener.local_addr().unwrap())
}

fn read_request(stream: &mut TcpStream) -> Headers {
    // Accepted sockets can inherit O_NONBLOCK on macOS. The listener polls with a
    // deadline, then the accepted connection uses its read and write timeouts.
    stream.set_nonblocking(false).unwrap();
    let mut read = BufReader::new(stream);
    let mut line = String::new();
    read.read_line(&mut line).unwrap();
    assert_eq!(line, "POST /v1/responses HTTP/1.1\r\n");
    let mut headers = Headers::new();
    loop {
        line.clear();
        read.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = vec![0; headers["content-length"].parse().unwrap()];
    read.read_exact(&mut body).unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["stream"], true);
    assert!(body.get("id").is_none());
    headers
}

// @proves CF-23 R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
#[tokio::test]
async fn zero_retries_returns_safe_identity_and_final_fatal_failure() {
    let mock = Mock::start(vec![response(
        "401 Unauthorized",
        "",
        "private-error-fixture",
    )]);
    let mut value = config(&mock.url);
    value["id"] = json!("");
    value["max_retries"] = json!(0);
    let model = EffectiveModel::parse(&value).unwrap();
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, None, |_| {})
        .await;
    assert_eq!(result.model.provider, ModelProtocol::OpenAiResponses);
    assert_eq!(result.model.id.as_deref(), Some(""));
    assert_eq!(result.model.name, "fixture-model");
    assert_eq!(result.attempts, 1);
    assert!(result.retries.is_empty());
    let failure = result.outcome.unwrap_err();
    assert_eq!(
        (failure.category, failure.status),
        (FailureCategory::Fatal, Some(401))
    );
    assert!(!format!("{failure} {failure:?}").contains("private-error-fixture"));
    assert_eq!(mock.requests().len(), 1);
}

// @proves R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
#[tokio::test]
async fn default_budget_runs_eleven_attempts_and_preserves_the_original_categories() {
    let mut replies = vec![response("429 Too Many Requests", "Retry-After: 0\r\n", ""); 10];
    replies.push(response("403 Forbidden", "", ""));
    let mock = Mock::start(replies);
    let model = EffectiveModel::parse(&config(&mock.url)).unwrap();
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, None, |_| {})
        .await;
    assert_eq!(result.attempts, 11);
    assert_eq!(result.retries.len(), 10);
    for (index, retry) in result.retries.iter().enumerate() {
        assert_eq!(retry.attempt, index as u64 + 1);
        assert_eq!(retry.retry_after, Duration::ZERO);
        assert_eq!(retry.failure.category, FailureCategory::Retryable);
        assert_eq!(retry.failure.status, Some(429));
    }
    assert_eq!(result.outcome.unwrap_err().category, FailureCategory::Fatal);
    assert_eq!(mock.requests().len(), 11);
}

// @scenario provider-all-server-errors-retry@2d9f715f7c8e1929
// @scenario model-all-failures-bounded-retry@43581975ea845828
// @proves PV-05
#[tokio::test]
async fn every_server_error_status_shares_the_retry_budget_and_the_safe_classification() {
    for status in [500, 507, 508, 520, 521, 522, 524, 529, 599, 408, 409, 429] {
        let body = format!("synthetic upstream body for {status}");
        let mock = Mock::start(vec![
            response(&format!("{status} Upstream"), "Retry-After: 0\r\n", &body),
            sse(COMPLETED, ""),
        ]);
        let mut value = config(&mock.url);
        value["max_retries"] = json!(1);
        let model = EffectiveModel::parse(&value).unwrap();
        let result = ModelPolicy::new(ResponsesClient::new().unwrap())
            .call(&model, &scope(), &[], &[], None, None, |_| {})
            .await;
        assert_eq!(result.attempts, 2, "{status}: one retry then recovery");
        assert_eq!(result.retries.len(), 1, "{status}");
        assert_eq!(
            result.retries[0].failure.category,
            FailureCategory::Retryable,
            "{status}"
        );
        assert_eq!(result.retries[0].failure.status, Some(status));
        assert!(
            !format!("{result:?}").contains(&body),
            "{status}: the closed classification carries no upstream body text"
        );
        assert_eq!(result.outcome.expect("recovered").content, "whole", "{status}");
        assert_eq!(mock.requests().len(), 2, "{status}");
    }
    for status in [400, 401, 403, 499, 600] {
        let body = format!("synthetic fatal body for {status}");
        let mock = Mock::start(vec![response(&format!("{status} Stopped"), "", &body); 2]);
        let mut value = config(&mock.url);
        value["max_retries"] = json!(1);
        let model = EffectiveModel::parse(&value).unwrap();
        let result = ModelPolicy::new(ResponsesClient::new().unwrap())
            .call(&model, &scope(), &[], &[], None, None, |_| {})
            .await;
        assert_eq!(result.attempts, 2, "{status}: other categories share the same budget");
        assert_eq!(
            result.retries[0].failure.category,
            FailureCategory::Fatal,
            "{status} keeps its non-retryable classification"
        );
        assert_eq!(result.retries[0].failure.status, Some(status));
        assert!(
            !format!("{result:?}").contains(&body),
            "{status}: no upstream body text in the recorded reason"
        );
        assert_eq!(
            result.outcome.unwrap_err().category,
            FailureCategory::Fatal,
            "{status}"
        );
    }
}

// @proves CF-24 R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
// @scenario model-fixed-headers@0e7ade8d4f5306bb
#[tokio::test]
async fn transient_secret_preparation_is_retried_and_the_resolved_values_only_go_on_the_wire() {
    let mock = Mock::start(vec![sse(COMPLETED, "")]);
    let mut value = config(&mock.url);
    value["api_key"] = sealed("api");
    value["extra_headers"] = json!({"X-Tenant":sealed("tenant")});
    value["max_retries"] = json!(1);
    let model = EffectiveModel::parse(&value).unwrap();
    let opens = AtomicUsize::new(0);
    let open = |path: &str, envelope: &Value| match path {
        "model.api_key" => {
            assert_eq!(envelope, &sealed("api"));
            if opens.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(SecretOpenError)
            } else {
                Ok("private-api-fixture".into())
            }
        }
        "model.extra_headers.X-Tenant" => {
            assert_eq!(envelope, &sealed("tenant"));
            Ok("private-fixed-fixture".into())
        }
        _ => panic!("unexpected secret path"),
    };
    let mut began = Vec::new();
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call(&model, &scope(), &[], &[], None, Some(&open), |event| {
            if let ModelEvent::AttemptStarted { attempt } = event {
                began.push(attempt);
            }
        })
        .await;
    assert_eq!(began, [1, 2]);
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    assert_eq!(result.attempts, 2);
    assert_eq!(result.retries[0].failure.category, FailureCategory::Fatal);
    assert_eq!(
        result.retries[0].failure.reason,
        FailureReason::SecretOpen("model.api_key")
    );
    assert_eq!(result.retries[0].retry_after, Duration::from_secs(1));
    assert!(!format!("{result:?} {model:?}").contains("private-"));
    assert_eq!(result.outcome.unwrap().content, "whole");
    let requests = mock.requests();
    assert_eq!(requests[0]["authorization"], "Bearer private-api-fixture");
    assert_eq!(requests[0]["x-tenant"], "private-fixed-fixture");
}

// @proves R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
#[tokio::test]
async fn a_tool_declaration_failure_consumes_a_retry_without_leaking_its_detail() {
    let mock = Mock::start(vec![sse(COMPLETED, "")]);
    let model = model(&mock.url, 1, false);
    let mut preparations = 0;
    let result = ModelPolicy::new(ResponsesClient::new().unwrap())
        .call_preparing_tools(
            &model,
            &scope(),
            &[],
            || {
                preparations += 1;
                if preparations == 1 {
                    return Err(anywhere_engine_core::ModelFailed {
                        category: "unclassified-fixture".into(),
                        detail: "private-tool-configuration-fixture".into(),
                    });
                }
                Ok(Vec::new())
            },
            None,
            None,
            |_| {},
        )
        .await;
    assert_eq!(preparations, 2);
    assert_eq!(result.attempts, 2);
    let [retry] = result.retries.as_slice() else {
        panic!("expected one retry")
    };
    assert_eq!(retry.failure.category, FailureCategory::Fatal);
    assert_eq!(retry.failure.reason, FailureReason::ToolPreparation);
    assert!(!format!("{result:?}").contains("private-tool-configuration-fixture"));
    assert_eq!(result.outcome.unwrap().content, "whole");
    assert_eq!(mock.requests().len(), 1);
}

// @proves CF-25 PV-03 PV-07 R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
#[tokio::test]
async fn retries_use_valid_error_response_headers_and_eof_never_becomes_a_reply() {
    let mock = Mock::start(vec![
        response(
            "429 Too Many Requests",
            "Retry-After: 0\r\nX-Next: private-marker-fixture\r\nX-Not-Declared: invisible\r\n",
            "",
        ),
        sse(TRUNCATED, "X-Next: ignore-one\r\nX-Next: ignore-two\r\n"),
        sse(COMPLETED, "X-Next: \r\n"),
        sse(COMPLETED, ""),
    ]);
    let model = model(&mock.url, 2, true);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let mut deltas = Vec::new();
    let result = policy
        .call(
            &model,
            &scope(),
            &[],
            &[],
            None,
            None,
            |event| match event {
                ModelEvent::Delta {
                    attempt,
                    event: anywhere_engine_runtime::model_http::AttemptEvent::TextDelta(text),
                } => deltas.push((attempt, text.to_owned())),
                ModelEvent::Delta {
                    event: anywhere_engine_runtime::model_http::AttemptEvent::ResponseHeaders(_),
                    ..
                } => panic!("headers reached the public event callback"),
                _ => {}
            },
        )
        .await;
    assert_eq!(result.attempts, 3);
    assert_eq!(
        result.retries[1].failure.reason,
        FailureReason::Transport(FailureKind::MissingTerminal)
    );
    assert_eq!(result.retries[1].retry_after, Duration::from_secs(2));
    assert_eq!(deltas, [(2, "partial".into()), (3, "whole".into())]);
    assert_eq!(result.outcome.as_ref().unwrap().content, "whole");
    assert!(!format!("{result:?}").contains("private-marker-fixture"));
    let next = policy
        .call(
            &model,
            &scope(),
            &[],
            &[],
            result.forwarding.as_ref(),
            None,
            |_| {},
        )
        .await;
    assert_eq!(next.outcome.unwrap().content, "whole");
    let requests = mock.requests();
    assert!(!requests[0].contains_key("x-resume"));
    for sent in &requests[1..] {
        assert_eq!(sent["x-resume"], "private-marker-fixture");
        assert!(!sent.contains_key("x-not-declared"));
    }
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @proves CF-23 CF-25 PV-07
#[tokio::test]
async fn forwarding_is_bound_to_every_scope_component_source_and_rule() {
    let mock = Mock::start(
        vec![sse(COMPLETED, "X-Next: scoped-marker\r\n")]
            .into_iter()
            .chain(std::iter::repeat_n(sse(COMPLETED, ""), 11))
            .collect(),
    );
    let alternate = Mock::start(vec![sse(COMPLETED, "")]);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_mock_forwarding();
    let mut value = config(&mock.url);
    value["id"] = json!("catalog-a");
    value["max_retries"] = json!(0);
    value["extra_headers"] = json!({"X-Fixed":"fixture-one"});
    value["api_key"] = sealed("current");
    value["response_header_forwarding"] = json!({"X-Next":"X-Resume"});
    let opener = |_: &str, envelope: &Value| match envelope["$secret"]["ct"].as_str() {
        Some("current" | "resealed") => Ok("scoped-current-key".into()),
        Some("changed") => Ok("scoped-changed-key".into()),
        _ => Err(SecretOpenError),
    };
    let base_scope = scope();
    let base_model = EffectiveModel::parse(&value).unwrap();
    let first = policy
        .call(
            &base_model,
            &base_scope,
            &[],
            &[],
            None,
            Some(&opener),
            |_| {},
        )
        .await;
    assert!(first.outcome.is_ok());
    let forwarding = first.forwarding.as_ref().unwrap();
    for (field, replacement) in [
        ("id", json!("catalog-b")),
        ("api_key", sealed("resealed")),
        ("api_key", sealed("changed")),
        ("extra_headers", json!({"X-Fixed":"fixture-two"})),
        ("name", json!("different-wire-model")),
        (
            "response_header_forwarding",
            json!({"X-Next":"X-Different"}),
        ),
        ("base_url", json!(&alternate.url)),
    ] {
        let mut changed = value.clone();
        changed[field] = replacement;
        let changed = EffectiveModel::parse(&changed).unwrap();
        let reply = policy
            .call(
                &changed,
                &base_scope,
                &[],
                &[],
                Some(forwarding),
                Some(&opener),
                |_| {},
            )
            .await;
        assert!(reply.outcome.is_ok());
    }
    for index in 0..5 {
        let mut other = base_scope.clone();
        let field = match index {
            0 => &mut other.product_id,
            1 => &mut other.session_id,
            2 => &mut other.agent_id,
            3 => &mut other.run_id,
            _ => &mut other.purpose,
        };
        field.push_str("-other");
        let reply = policy
            .call(
                &base_model,
                &other,
                &[],
                &[],
                Some(forwarding),
                Some(&opener),
                |_| {},
            )
            .await;
        assert!(reply.outcome.is_ok());
    }
    let requests = mock.requests();
    assert!(!requests[0].contains_key("x-resume"));
    assert_eq!(requests[1]["x-resume"], "scoped-marker"); // display identity can change
    assert_eq!(requests[2]["x-resume"], "scoped-marker"); // same key after resealing
    for sent in &requests[3..] {
        assert!(!sent.contains_key("x-resume"));
        assert!(!sent.contains_key("x-different"));
    }
    assert!(!alternate.requests()[0].contains_key("x-resume"));
}

// @proves CF-25 PV-01 R-02
// @scenario provider-stream-malformed@b8923cef7f195a69
#[tokio::test]
async fn durable_forwarding_without_sealing_and_unknown_protocols_fail_before_connecting() {
    let socket = listener();
    let endpoint = url(&socket);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let mut value = config(&endpoint);
    value["max_retries"] = json!(0);
    value["response_header_forwarding"] = json!({"X-Next":"X-Resume"});
    for protocol in ["openai-responses", "openai-chat", "anthropic-messages"] {
        value["provider"] = json!(protocol);
        let model = EffectiveModel::parse(&value).unwrap();
        let result = policy
            .call(&model, &scope(), &[], &[], None, None, |_| {})
            .await;
        assert_eq!(
            result.outcome.unwrap_err().reason,
            FailureReason::ForwardingNeedsSealing
        );
    }
    value["provider"] = json!("unknown-fixture");
    assert_eq!(
        EffectiveModel::parse(&value).unwrap_err().field(),
        "model.provider"
    );
    assert_eq!(
        socket.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

// @proves R-02
// @scenario model-all-failures-bounded-retry@43581975ea845828
// @scenario stop-during-model-backoff@9ae52f5bc9fa4f66
#[tokio::test]
async fn overflow_exits_directly_and_dropping_during_a_capped_backoff_never_resends() {
    let overflow = Mock::start(vec![response(
        "400 Bad Request",
        "",
        "{\"error\":{\"code\":\"context_length_exceeded\"}}",
    )]);
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
    let result = policy
        .call(
            &model(&overflow.url, 3, false),
            &scope(),
            &[],
            &[],
            None,
            None,
            |_| {},
        )
        .await;
    assert_eq!(result.attempts, 1);
    assert!(result.retries.is_empty());
    assert_eq!(
        result.outcome.unwrap_err().category,
        FailureCategory::ContextOverflow
    );
    overflow.requests();

    let socket = listener();
    let endpoint = url(&socket);
    let server = socket.try_clone().unwrap();
    let handle = thread::spawn(move || {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let mut stream = loop {
            match server.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline);
                    thread::park_timeout(Duration::from_millis(5));
                }
                Err(error) => panic!("listen failed: {error}"),
            }
        };
        stream.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        read_request(&mut stream);
        let reply = response("429 Too Many Requests", "Retry-After: 999\r\n", "");
        stream.write_all(reply.as_bytes()).unwrap();
    });
    let model = model(&endpoint, 4, false);
    let scope = scope();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let mut sender = Some(sender);
    let mut call = Box::pin(policy.call(&model, &scope, &[], &[], None, None, |event| {
        if let ModelEvent::RetryScheduled(retry) = event {
            sender
                .take()
                .unwrap()
                .send((retry.attempt, retry.retry_after))
                .unwrap();
        }
    }));
    let scheduled = tokio::select! {
        outcome = &mut call => panic!("retired before backoff was cancelled: {outcome:?}"),
        scheduled = tokio::time::timeout(TEST_TIMEOUT, receiver) => scheduled.unwrap().unwrap(),
    };
    assert_eq!(scheduled, (1, Duration::from_secs(30)));
    drop(call);
    handle.join().unwrap();
    assert_eq!(
        socket.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

// A test vault exercises the Runtime boundary without duplicating the server's AEAD code.
#[derive(Default)]
struct EnvelopeVault(Mutex<Vec<([u8; 32], Vec<u8>)>>);

struct FixtureEnvelope {
    vault: Arc<EnvelopeVault>,
    active: &'static str,
    readable: Vec<&'static str>,
    reject_seal: bool,
}

impl FixtureEnvelope {
    fn new(vault: Arc<EnvelopeVault>, active: &'static str, readable: Vec<&'static str>) -> Self {
        Self {
            vault,
            active,
            readable,
            reject_seal: false,
        }
    }

    fn payload(&self, record: &Value) -> Value {
        let ticket: usize = record["data"]["$secret"]["ct"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        serde_json::from_slice(&self.vault.0.lock().unwrap()[ticket].1).unwrap()
    }
}

impl ForwardingEnvelope for FixtureEnvelope {
    fn has_master_keyring(&self) -> bool {
        !self.active.is_empty()
    }

    fn seal_forwarding(
        &self,
        scope: &[u8; 32],
        plain: &[u8],
    ) -> Result<Value, ForwardingEnvelopeError> {
        if self.reject_seal {
            return Err(ForwardingEnvelopeError);
        }
        let mut vault = self.vault.0.lock().unwrap();
        let ticket = vault.len().to_string();
        vault.push((*scope, plain.to_vec()));
        Ok(json!({"$secret":{"kid":self.active,"nonce":"fixture-nonce","ct":ticket}}))
    }

    fn open_forwarding(
        &self,
        scope: &[u8; 32],
        envelope: &Value,
    ) -> Result<Vec<u8>, ForwardingEnvelopeError> {
        let key = envelope["$secret"]["kid"]
            .as_str()
            .filter(|key| self.readable.contains(key))
            .ok_or(ForwardingEnvelopeError)?;
        assert!(!key.is_empty());
        let ticket: usize = envelope["$secret"]["ct"]
            .as_str()
            .ok_or(ForwardingEnvelopeError)?
            .parse()
            .map_err(|_| ForwardingEnvelopeError)?;
        self.vault
            .0
            .lock()
            .unwrap()
            .get(ticket)
            .filter(|(binding, _)| binding == scope)
            .map(|(_, payload)| payload.clone())
            .ok_or(ForwardingEnvelopeError)
    }
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @proves CF-25 PV-07 R-02
#[tokio::test]
async fn sealed_retry_receipts_and_the_latest_marker_survive_reopen_and_key_rotation() {
    let mock = Mock::start(vec![
        response(
            "429 Too Many Requests",
            "Retry-After: 0\r\nX-Next: private-marker-a\r\nX-Unlisted: private-unlisted\r\n",
            "",
        ),
        sse(COMPLETED, "X-Next: private-marker-b\r\n"),
        String::new(), // Connected request lost its reply before receiving headers.
        sse(COMPLETED, ""),
    ]);
    let initial = model(&mock.url, 1, true);
    let vault = Arc::new(EnvelopeVault::default());
    let old = Arc::new(FixtureEnvelope::new(vault.clone(), "old", vec!["old"]));
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(old.clone());
    let run = scope();
    let first = policy
        .call(&initial, &run, &[], &[], None, None, |event| {
            let rendered = format!("{event:?}");
            assert!(!rendered.contains("private-marker-"));
            assert!(!rendered.contains("$secret"));
        })
        .await;
    assert_eq!(first.outcome.unwrap().content, "whole");
    assert_eq!(first.attempts, 2);
    let mut retries = first.retries.into_iter();
    let stored_retry = retries.next().unwrap().transport.unwrap().into_value();
    let stored = first.transport.unwrap().into_value();
    assert_eq!(stored["source"], stored_retry["source"]);
    assert_eq!(stored["run_id"], run.run_id);
    assert_eq!(stored.as_object().unwrap().len(), 3);
    assert_eq!(
        old.payload(&stored_retry)["received"],
        json!([["x-next", "private-marker-a"]])
    );
    assert_eq!(
        old.payload(&stored)["values"],
        json!({"x-resume":"private-marker-b"})
    );
    assert_eq!(
        old.payload(&stored)["received"],
        json!([["x-next", "private-marker-b"]])
    );
    assert!(!stored.to_string().contains("private-marker-"));
    drop((first.forwarding, policy));

    let committed =
        ForwardingState::from_committed(serde_json::from_str(&stored.to_string()).unwrap())
            .unwrap();
    let skew = Arc::new(FixtureEnvelope::new(vault.clone(), "new", vec!["new"]));
    let skewed_policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(skew);
    let unusable = skewed_policy
        .call(&initial, &run, &[], &[], Some(&committed), None, |_| {})
        .await;
    assert_eq!(
        unusable.outcome.unwrap_err().reason,
        FailureReason::ForwardingOpen
    );
    assert_eq!(unusable.attempts, 1);
    assert!(unusable.transport.is_none());

    let rotated = Arc::new(FixtureEnvelope::new(vault, "new", vec!["old", "new"]));
    let reopened_policy =
        ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(rotated.clone());
    let no_retry = model(&mock.url, 0, true);
    let lost = reopened_policy
        .call(&no_retry, &run, &[], &[], Some(&committed), None, |_| {})
        .await;
    assert_eq!(
        lost.outcome.unwrap_err().category,
        FailureCategory::Retryable
    );
    let lost_record = lost.transport.unwrap().into_value();
    assert_eq!(lost_record["data"]["$secret"]["kid"], "new");
    assert!(rotated.payload(&lost_record)["received"].is_null());
    assert_eq!(
        rotated.payload(&lost_record)["values"],
        json!({"x-resume":"private-marker-b"})
    );
    let after_loss = ForwardingState::from_committed(lost_record).unwrap();
    let last = reopened_policy
        .call(&no_retry, &run, &[], &[], Some(&after_loss), None, |_| {})
        .await;
    assert!(last.outcome.is_ok());
    assert_eq!(
        rotated.payload(&last.transport.unwrap().into_value())["received"],
        json!([])
    );
    let requests = mock.requests();
    assert!(!requests[0].contains_key("x-resume"));
    assert_eq!(requests[1]["x-resume"], "private-marker-a");
    assert_eq!(requests[2]["x-resume"], "private-marker-b");
    assert_eq!(requests[3]["x-resume"], "private-marker-b");
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @proves CF-25 PV-07
#[tokio::test]
async fn committed_markers_cannot_cross_run_source_or_forwarding_rules() {
    let mock = Mock::start(vec![
        sse(COMPLETED, "X-Next: scoped-secret\r\n"),
        sse(COMPLETED, ""),
        sse(COMPLETED, ""),
        sse(COMPLETED, ""),
    ]);
    let different = Mock::start(vec![sse(COMPLETED, "")]);
    let codec = Arc::new(FixtureEnvelope::new(
        Arc::new(EnvelopeVault::default()),
        "key",
        vec!["key"],
    ));
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(codec.clone());
    let mut value = config(&mock.url);
    value["max_retries"] = json!(0);
    value["response_header_forwarding"] = json!({"X-Next":"X-Resume"});
    value["api_key"] = sealed("initial");
    let initial = EffectiveModel::parse(&value).unwrap();
    let opener = |_: &str, envelope: &Value| {
        Ok(format!(
            "fixture-{}",
            envelope["$secret"]["ct"].as_str().unwrap()
        ))
    };
    let run = scope();
    let first = policy
        .call(&initial, &run, &[], &[], None, Some(&opener), |_| {})
        .await;
    assert!(first.outcome.is_ok());
    let prior = first.transport.unwrap().into_value();
    let previous = ForwardingState::from_committed(prior.clone()).unwrap();
    let mut another = run.clone();
    another.run_id = "other-run".into();
    let next = policy
        .call(
            &initial,
            &another,
            &[],
            &[],
            Some(&previous),
            Some(&opener),
            |_| {},
        )
        .await;
    assert!(next.outcome.is_ok());
    let another_record = next.transport.unwrap().into_value();
    let mut rewrapped = prior;
    rewrapped["run_id"] = another_record["run_id"].clone();
    rewrapped["source"] = another_record["source"].clone();
    let tampered = ForwardingState::from_committed(rewrapped).unwrap();
    let rejected = policy
        .call(
            &initial,
            &another,
            &[],
            &[],
            Some(&tampered),
            Some(&opener),
            |_| {},
        )
        .await;
    assert_eq!(
        rejected.outcome.unwrap_err().reason,
        FailureReason::ForwardingOpen
    );

    for (field, replacement) in [
        ("api_key", sealed("different")),
        (
            "response_header_forwarding",
            json!({"X-Next":"X-Other-Target"}),
        ),
        ("base_url", json!(different.url)),
    ] {
        let mut changed = value.clone();
        changed[field] = replacement;
        let changed = EffectiveModel::parse(&changed).unwrap();
        let next = policy
            .call(
                &changed,
                &run,
                &[],
                &[],
                Some(&previous),
                Some(&opener),
                |_| {},
            )
            .await;
        assert!(next.outcome.is_ok());
        assert_eq!(
            codec.payload(&next.transport.unwrap().into_value())["values"],
            json!({})
        );
    }
    for sent in mock.requests().into_iter().chain(different.requests()) {
        assert!(!sent.contains_key("x-resume"));
        assert!(!sent.contains_key("x-other-target"));
    }
}

// @scenario model-response-forwarding@28a32f56d7cb23ae
// @proves CF-25 PV-07 R-02
#[tokio::test]
async fn missing_master_key_and_seal_failure_close_the_durable_call() {
    let idle = listener();
    let idle_model = model(&url(&idle), 0, true);
    let vault = Arc::new(EnvelopeVault::default());
    let keyless = Arc::new(FixtureEnvelope::new(vault.clone(), "", vec![]));
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(keyless);
    let absent = policy
        .call(&idle_model, &scope(), &[], &[], None, None, |_| {})
        .await;
    assert_eq!(
        absent.outcome.unwrap_err().reason,
        FailureReason::ForwardingNeedsSealing
    );
    assert_eq!(idle.accept().unwrap_err().kind(), io::ErrorKind::WouldBlock);

    let mock = Mock::start(vec![response(
        "429 Too Many Requests",
        "Retry-After: 0\r\nX-Next: private-marker\r\n",
        "",
    )]);
    let mut codec = FixtureEnvelope::new(vault, "key", vec!["key"]);
    codec.reject_seal = true;
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(Arc::new(codec));
    let result = policy
        .call(
            &model(&mock.url, 1, true),
            &scope(),
            &[],
            &[],
            None,
            None,
            |event| {
                assert!(!matches!(event, ModelEvent::RetryScheduled(_)));
            },
        )
        .await;
    assert_eq!(result.attempts, 1);
    assert_eq!(
        result.outcome.unwrap_err().reason,
        FailureReason::ForwardingSeal
    );
    assert!(result.transport.is_none() && result.forwarding.is_none());
    assert_eq!(mock.requests().len(), 1);
}

// @proves PV-07
#[tokio::test]
async fn tls_failure_has_no_http_receipt_to_forward() {
    let socket = listener();
    let endpoint = format!("https://{}/v1", socket.local_addr().unwrap());
    let worker = thread::spawn(move || {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let mut stream = loop {
            match socket.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline);
                    thread::park_timeout(Duration::from_millis(5));
                }
                Err(error) => panic!("listen failed: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut header = [0; 5];
        stream.read_exact(&mut header).unwrap();
        assert_eq!(header[0], 22); // TLS handshake record.
        let mut handshake = vec![0; u16::from_be_bytes([header[3], header[4]]) as usize];
        stream.read_exact(&mut handshake).unwrap();
        assert_eq!(handshake[0], 1); // ClientHello.
        stream.write_all(&[21, 3, 3, 0, 2, 2, 40]).unwrap(); // fatal handshake_failure.
    });
    let codec = Arc::new(FixtureEnvelope::new(
        Arc::new(EnvelopeVault::default()),
        "key",
        vec!["key"],
    ));
    let policy = ModelPolicy::new(ResponsesClient::new().unwrap()).with_forwarding(codec.clone());
    let result = policy
        .call(
            &model(&endpoint, 0, true),
            &scope(),
            &[],
            &[],
            None,
            None,
            |_| {},
        )
        .await;
    let failure = result.outcome.unwrap_err();
    assert_eq!(
        failure.reason,
        FailureReason::Transport(FailureKind::Network)
    );
    assert_eq!(failure.status, None);
    let record = result.transport.unwrap().into_value();
    assert_eq!(codec.payload(&record)["values"], json!({}));
    assert!(codec.payload(&record)["received"].is_null());
    worker.join().unwrap();
}

#[test]
fn parser_keeps_identity_exact_and_rejects_invalid_retry_and_timeout_types() {
    let socket = listener();
    let mut value = config(&url(&socket));
    let absent = EffectiveModel::parse(&value).unwrap();
    assert!(absent.identity().id.is_none());
    assert_eq!(absent.max_retries(), 10);
    assert_eq!(absent.timeout(), Duration::from_secs(120));
    assert_eq!(absent.output_idle_timeout(), Duration::from_secs(180));
    value["timeout_s"] = json!(1.25);
    value["output_idle_timeout_s"] = json!(0.75);
    let explicit = EffectiveModel::parse(&value).unwrap();
    assert_eq!(explicit.timeout(), Duration::from_millis(1250));
    assert_eq!(explicit.output_idle_timeout(), Duration::from_millis(750));
    for (key, invalid) in [
        ("id", json!(null)),
        ("max_retries", json!(-1)),
        ("max_retries", json!(1.0)),
        ("max_retries", json!(false)),
        ("output_idle_timeout_s", json!(0)),
        ("output_idle_timeout_s", json!("1")),
        ("timeout_s", json!(-1)),
        ("api_key", json!("untrusted-fixture-key")),
    ] {
        let mut changed = value.clone();
        changed[key] = invalid;
        let error = EffectiveModel::parse(&changed).unwrap_err();
        assert_eq!(error.field(), format!("model.{key}"));
        assert!(!format!("{error} {error:?}").contains("untrusted-fixture-key"));
    }
}

// @proves R-02 PV-11
#[test]
fn a_null_timeout_s_means_the_default_while_null_retries_and_idle_timeout_fail_the_parse() {
    // request-config.schema.json: `timeout_s` is a nullable number, so an explicit
    // null means "use the default" exactly like an omitted key or a null
    // temperature. `max_retries` and `output_idle_timeout_s` do not admit null and
    // `EffectiveModel::parse` refuses them — this locks the parser's own contract.
    // In production a null member never reaches the parser: the store drops it
    // when deriving the Runtime configuration, so the step runs on the default
    // (see execution.rs `a_null_retry_or_idle_timeout_option_is_dropped_at_intake...`).
    let socket = listener();
    let mut value = config(&url(&socket));
    value["timeout_s"] = json!(null);
    value["temperature"] = json!(null);
    let model = EffectiveModel::parse(&value).unwrap();
    assert_eq!(model.timeout(), Duration::from_secs(120));
    assert_eq!(model.max_retries(), 10);
    value["timeout_s"] = json!(30);
    let model = EffectiveModel::parse(&value).unwrap();
    assert_eq!(model.timeout(), Duration::from_secs(30));
    value["timeout_s"] = json!(null);
    for key in ["max_retries", "output_idle_timeout_s"] {
        let mut changed = value.clone();
        changed[key] = json!(null);
        let error = EffectiveModel::parse(&changed).unwrap_err();
        assert_eq!(error.field(), format!("model.{key}"));
    }
}
