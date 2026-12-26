//! TL-19 on the remote HTTP binding: `Read` pages a UTF-8 source in place
//! with a bounded request per page. The Engine side is the production path
//! (`DeviceTools::prepare` / `execute_file` -> `read` -> `read_budget` ->
//! `finish_read` -> `HttpClient`); the Device at the other end is a scripted
//! loopback that records the `length` of every `file.read`, so what the Engine
//! really asked for is on record. The Local binding is checked by
//! `local/read_paging.rs`; the two must agree, which is the story's last
//! sentence. Only synthetic fixture files are read.
//!
//! @scenario read-page-unicode-continuation@0c7c129c1ff2d99d

use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anywhere_engine_core::{AssistantMessage, Message, PortFuture, SystemReminder, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{AdvanceOutcome, AdvanceTarget, ModelExchange, RunModel, RunTools, Terminal, ToolAuthorization, ToolCompletion, advance},
    run_state::EffectiveConfig,
};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{ConfigProvenanceScope, ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground, NewSession,
        PreparedUserMessage, ProductSource, ScheduledAdmissionStore, SessionAdmission},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response, body::Bytes, header::AUTHORIZATION, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;

const TOKEN: &str = "fixture-only-device-token";
const DEVICE: &str = "isolated-test-device";
const INSTANCE: &str = "isolated-test-runtime";
const SENT_AT: &str = "2030-01-01T00:00:00.000Z";
const DEADLINE: &str = "2030-01-01T00:00:30.000Z";

/// A mixed-width UTF-8 text: 3-byte CJK, 4-byte emoji, 2-byte Latin-1, ASCII.
const SOURCE: &str = "中文😀é\n混合🎉z";
/// Repeated enough times to span exactly two Engine pages (`PAGE_BYTES` is
/// 64 KiB): 12 bytes a unit, 96 000 bytes in all.
const LONG_UNIT: &str = "汉字😀x\n";
const LONG_REPEATS: usize = 8_000;
/// Well past every bound the Engine knows; still a legal `length` argument.
const OVERSIZED: u64 = MAX_SAFE_INTEGER;
/// A UTF-8 boundary can cut off up to three bytes at either end.
const READ_SLACK: u64 = 3;

/// What one page declared, reduced to the facts the story states.
#[derive(Debug, PartialEq, Eq)]
struct Page {
    offset: u64,
    size: u64,
    next_offset: u64,
    eof: bool,
    text: String,
}

/// The remote Device: its synthetic files, the `file.read` requests it was
/// asked for, and how many writes it received. It serves only what a text
/// read needs, so any other request is a fixture failure, not a silent answer.
struct Remote {
    endpoint: String,
    reads: Arc<Mutex<Vec<(u64, u64)>>>,
    writes: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Remote {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let reads = Arc::new(Mutex::new(Vec::new()));
        let writes = Arc::new(AtomicUsize::new(0));
        let (logged, counted) = (reads.clone(), writes.clone());
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (logged, counted) = (logged.clone(), counted.clone());
                tokio::spawn(async move {
                    let service = service_fn(move |request| respond(request, logged.clone(), counted.clone()));
                    let _ = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(socket), service).await;
                });
            }
        });
        Self { endpoint, reads, writes, task }
    }

    fn config(&self) -> EffectiveConfig {
        let config = json!({
            "tools": ["Read"],
            "workspaces": { "active":"selected", "list":[{"id":"selected", "device":"ref", "path":"/workspace"}] },
            "devices": { "list":[{"id":"ref", "type":"http", "root":"/device-root", "base_url": self.endpoint,
                "device_id": DEVICE, "token":{"$secret":{"kid":"test", "nonce":"test", "ct":"test"}}}] },
            "permission": { "presence":"unattended", "attitude":"proceed", "description":"isolated read-paging fixture",
                "paths":{"write":{"allow":["{workspace}"]}} }
        });
        EffectiveConfig {
            source_seq: NonZeroU64::new(7).unwrap(),
            value: Arc::new(config.as_object().unwrap().clone()),
        }
    }

    /// The `length` of every `file.read` the Engine asked for, in order.
    fn asked(&self) -> Vec<u64> {
        self.reads.lock().unwrap().iter().map(|(_, length)| *length).collect()
    }
}

/// The two synthetic sources, by the path the Engine resolves them to.
fn source(path: &str) -> String {
    match path {
        "/workspace/lines.txt" => "a\n乙\r\n三\nend".into(),
        "/workspace/unicode.txt" => SOURCE.to_owned(),
        "/workspace/long.txt" => LONG_UNIT.repeat(LONG_REPEATS),
        other => panic!("unexpected fixture path {other}"),
    }
}

async fn respond(
    request: Request<hyper::body::Incoming>,
    reads: Arc<Mutex<Vec<(u64, u64)>>>,
    writes: Arc<AtomicUsize>,
) -> io::Result<Response<Full<Bytes>>> {
    let mut identity = json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":DEVICE,"runtime_instance_id":INSTANCE});
    if request.method() == Method::GET {
        return Ok(response(identity));
    }
    assert_eq!(request.uri().path(), "/v1/device");
    assert_eq!(request.headers()[AUTHORIZATION].to_str().unwrap(), format!("Bearer {TOKEN}"));
    let raw = request.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
    let wire: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(wire["protocol_version"], crate::device_contract::PROTOCOL_VERSION);
    assert_eq!(wire["device_id"], DEVICE);
    let operation = wire["operation"].as_str().unwrap();
    let params = &wire["params"];
    let mut receipt = json!({"device_id":DEVICE,"runtime_instance_id":INSTANCE,"request_id":wire["request_id"],
        "operation":operation,"request_fingerprint":http::fingerprint(&wire).unwrap(),"state":"completed"});
    let result = if operation == "capabilities" {
        assert_eq!(params, &json!({}));
        identity.as_object_mut().unwrap().extend(json!({
            "os":"posix", "arch":"fixture", "runtime_version":"11.0.0",
            "shell":"", "shell_syntax":"",
            "directory_status":{"home":"missing", "tmp":"missing", "desktop":"missing", "downloads":"missing",
                "documents":"missing", "pictures":"missing", "music":"missing", "movies":"missing"},
            "directories":{},
            "scan_no_follow_symlinks":true,"request_dedupe":false,"file_create_new":true,"sandbox":"none","sandbox_reason":"fixture",
            "admission_clock":{"domain":"device_runtime_monotonic", "clock_id":"clock-1", "sample_id":"sample-1",
                "runtime_instance_id":INSTANCE, "probe_request_id":wire["request_id"], "device_sent_at":SENT_AT,
                "sample_expires_at":"2030-01-01T00:05:30.000Z", "precision_ms":1,"max_rate_error_ppm":1000,
                "default_admission_horizon_ms":30000, "max_admission_horizon_ms":300000}
        }).as_object().unwrap().clone());
        identity
    } else {
        assert_eq!(wire["runtime_instance_id"], INSTANCE);
        assert_eq!(wire["admission_clock_id"], "clock-1");
        assert_eq!(wire["admission_sample_id"], "sample-1");
        assert_eq!(wire["admission_deadline_at"], DEADLINE);
        assert_eq!(params["root"], "/device-root");
        let path = params["path"].as_str().unwrap();
        let body = source(path);
        match operation {
            "file.stat" => json!({"exists":true,"resolved_path":path,"type":"file","size":body.len(),"modified_at":SENT_AT}),
            "file.read" => {
                assert_eq!(params["with_metadata"], true);
                let offset = match (params.get("start_line"), params.get("tail_lines")) {
                    (Some(line), None) if line == 100 => 99 * LONG_UNIT.len() as u64,
                    (Some(line), None) if line == 2 => 2,
                    (None, Some(count)) if count == 2 => 7,
                    (None, None) => params["offset"].as_u64().unwrap(),
                    _ => panic!("unexpected anchor: {params}"),
                };
                let length = params["length"].as_u64().unwrap();
                reads.lock().unwrap().push((offset, length));
                let bytes = body.as_bytes();
                let slice = &bytes[(offset.min(bytes.len() as u64) as usize)..((offset + length).min(bytes.len() as u64) as usize)];
                json!({"delivery":"inline","modified_at":SENT_AT,"data_b64":STANDARD.encode(slice),"offset":offset,"size":bytes.len(),
                    "byte_length":slice.len(),"next_offset":offset + slice.len() as u64,"eof":offset + slice.len() as u64 >= bytes.len() as u64})
            }
            "file.write" => {
                writes.fetch_add(1, Ordering::Relaxed);
                panic!("a paged read never writes to the Device");
            }
            other => panic!("unexpected fixture operation {other}"),
        }
    };
    receipt["result"] = result;
    Ok(response(receipt))
}

fn response(value: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .header("content-type", "application/json; charset=utf-8")
        .body(Full::new(Bytes::from(value.to_string())))
        .unwrap()
}

struct Opener;

impl OpenCredential for Opener {
    fn open(&self, sealed: &Value) -> Option<zeroize::Zeroizing<String>> {
        assert_eq!(sealed["$secret"]["kid"], "test");
        Some(zeroize::Zeroizing::new(TOKEN.into()))
    }
}

struct Authority;

impl DeviceAuthority for Authority {
    fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(std::future::ready(Some(DevicePrincipal {
            product_id: "product".into(),
            product_auth_version: 7,
            product_key_version: 3,
        })))
    }
}

fn read_call(id: &str, path: &str, offset: Option<u64>, length: Option<u64>) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "Read".into(),
        ..ToolCall::default()
    };
    call.arguments.insert("path".into(), Arg::String(path.into()));
    if offset.is_some() || length.is_some() {
        let first = offset.unwrap_or(0);
        let last = length.map(|n| (first + n - 1).min(MAX_SAFE_INTEGER).to_string()).unwrap_or_default();
        call.arguments.insert("range".into(), Arg::String(format!("bytes={first}-{last}")));
    }
    call
}

fn page(message: &ToolMessage) -> Page {
    assert_eq!(message.outcome, ToolStatus::Completed, "{}", message.content);
    let kinds: Vec<&str> = message
        .system_reminders
        .iter()
        .map(|reminder| reminder.kind.as_str())
        .collect();
    assert_eq!(kinds, ["file_read_range"], "exactly one range reminder, no offload reminder");
    let SystemReminder { payload, content, .. } = &message.system_reminders[0];
    let (Arg::Unsigned(offset), Arg::Unsigned(size), Arg::Unsigned(next_offset), Arg::Bool(eof)) = (
        &payload["offset"],
        &payload["size"],
        &payload["next_offset"],
        &payload["eof"],
    ) else {
        panic!("file_read_range payload is {payload:?}");
    };
    // The declared size is the UTF-8 length of what was actually returned,
    // and the continuation is exactly where the returned bytes end.
    assert_eq!(*size, message.content.len() as u64);
    assert_eq!(*next_offset, offset + size);
    let content: &str = content;
    assert!(
        if *eof {
            content.ends_with("End of file reached.")
        } else {
            content.ends_with(&format!("Continue with \"range\": \"bytes={next_offset}-\"."))
        },
        "{content}"
    );
    Page { offset: *offset, size: *size, next_offset: *next_offset, eof: *eof, text: message.content.clone() }
}

/// The call is allowed to dispatch; any other verdict is reported with its
/// machine-readable basis so a fixture fault names itself.
async fn assert_allowed(tools: &BoundDeviceTools<'_>, config: &EffectiveConfig, call: &ToolCall) {
    match tools.prepare(config, call).await.unwrap() {
        ToolAuthorization::Allow { .. } => {}
        ToolAuthorization::Deny { basis, reason } => {
            panic!("prepare denied `{}`: {basis:?} — {reason}", call.id)
        }
        ToolAuthorization::InvalidParams { reason } => panic!("prepare rejected `{}`: {reason}", call.id),
        _ => panic!("prepare verdict for `{}` was neither Allow nor Deny", call.id),
    }
}

/// Read `path` to its declared end, one call per page, each built from the
/// previous page's own `next_offset`.
async fn drain(tools: &BoundDeviceTools<'_>, config: &EffectiveConfig, path: &str, length: Option<u64>) -> Vec<Page> {
    let mut pages = Vec::new();
    let mut next = 0u64;
    loop {
        let call = read_call(&format!("page-{}", pages.len()), path, Some(next), length);
        assert_allowed(tools, config, &call).await;
        let ToolCompletion::Result(message) = tools.execute(config, &call).await else {
            panic!("a text read is a plain result, never an offload");
        };
        pages.push(page(&message));
        if pages.last().unwrap().eof {
            return pages;
        }
        next = pages.last().unwrap().next_offset;
        assert!(pages.len() < 64, "the fixture file is far shorter than this");
    }
}

fn assert_reassembled(pages: &[Page], source: &str) {
    assert!(!pages.is_empty(), "at least one page");
    let mut text = String::new();
    for (index, current) in pages.iter().enumerate() {
        if index > 0 {
            assert_eq!(current.offset, pages[index - 1].next_offset, "page {index} starts where the previous ended");
        }
        assert!(current.size > 0, "page {index} advances");
        assert_eq!(current.eof, index + 1 == pages.len(), "only the last page declares the end");
        text.push_str(&current.text);
    }
    assert_eq!(text, source, "pages reassemble the original");
    assert_eq!(pages.last().unwrap().next_offset, source.len() as u64);
}

/// One bounded Device read covers the requested page and both edges.
fn assert_bounded(asked: &[u64], pages: &[Page], length: Option<u64>) {
    assert_eq!(asked.len(), pages.len(), "one Device read per page");
    let target = length.unwrap_or(PAGE_BYTES).min(PAGE_BYTES);
    for (request, page) in asked.iter().zip(pages) {
        assert_eq!(*request, target + READ_SLACK + page.offset.min(READ_SLACK));
    }
}

#[tokio::test]
async fn read_accepts_only_documented_ranges_and_keeps_device_locators() {
    let remote = Remote::start().await;
    let config = remote.config();
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener, Authority);
    let tools = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    tools.agent_role().set(true).unwrap();
    let make = |spec: &str| {
        let mut call = read_call(spec, "file://ref/workspace/lines.txt", None, None);
        call.arguments.insert("range".into(), Arg::String(spec.into()));
        call
    };
    let mut pages = Vec::new();
    for spec in ["100-175", "100,175"] {
        let mut call = read_call(spec, "long.txt", None, None);
        call.arguments.insert("range".into(), Arg::String(spec.into()));
        assert_allowed(&tools, &config, &call).await;
        let ToolCompletion::Result(message) = tools.execute(&config, &call).await else { panic!("direct read") };
        assert_eq!(message.content, LONG_UNIT.repeat(76));
        let note = &message.system_reminders[0];
        assert_eq!(note.payload["next_range"], Arg::String("176,$".into()));
        pages.push(message.system_reminders);
    }
    assert_eq!(pages[0], pages[1]);
    let before = remote.asked();
    for spec in ["2,1", "0,2", "-0", "2-1", "0-2", "1--2", "1-$", "1-2,3", "bytes:0-1", "bytes=1-0", "bytes=1-3,5-8", "2,$p", "-1;ls", "9007199254740992,$"] {
        let ToolAuthorization::InvalidParams { reason } = tools.prepare(&config, &make(spec)).await.unwrap()
        else { panic!("unexpectedly accepted {spec}"); };
        assert!(reason.contains("100-200") && reason.contains("100,200"), "{reason}");
        assert!(reason.contains("No file was read.") && !reason.contains("dispatched"), "{reason}");
        assert!(!reason.contains("-1;ls"));
    }
    let mut missing = make("100-175");
    missing.arguments.remove("path");
    let ToolAuthorization::InvalidParams { reason } = tools.prepare(&config, &missing).await.unwrap()
    else { panic!("path is required"); };
    assert!(reason.contains("path") && !reason.contains("100-200"), "{reason}");
    assert_eq!(remote.asked(), before);
    for (spec, expected, start, end) in [("2,3", "乙\r\n三\n", 2, 3), ("2,$", "乙\r\n三\nend", 2, 4),
        ("-2", "三\nend", 0, 0), ("bytes=2-4", "乙", 0, 0), ("bytes=7-", "三\nend", 0, 0)] {
        let call = make(spec);
        assert_allowed(&tools, &config, &call).await;
        let ToolCompletion::Result(message) = tools.execute(&config, &call).await else { panic!("direct read") };
        assert_eq!(message.content, expected, "{spec}");
        let note = &message.system_reminders[0];
        assert_eq!(note.payload["file_size"], Arg::Unsigned(14));
        assert_eq!(note.payload["modified_at"], Arg::String(SENT_AT.into()));
        if start != 0 {
            assert_eq!(note.payload["start_line"], Arg::Unsigned(start));
            assert_eq!(note.payload["end_line"], Arg::Unsigned(end));
        }
        if spec == "2,3" { assert_eq!(note.payload["next_range"], Arg::String("4,$".into())); }
    }
}

#[tokio::test]
async fn http_read_pages_a_utf8_file_with_bounded_requests_and_no_offload() {
    let remote = Remote::start().await;
    let config = remote.config();
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener, Authority);
    let tools = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    tools.agent_role().set(true).unwrap();
    let start = remote.asked().len();

    // Step 1: an omitted length pages to the declared end.
    let omitted = drain(&tools, &config, "unicode.txt", None).await;
    assert_reassembled(&omitted, SOURCE);
    assert_bounded(&remote.asked()[start..], &omitted, None);

    // Step 1 again: an oversized length yields the very same pages.
    let start = remote.asked().len();
    let oversized = drain(&tools, &config, "unicode.txt", Some(OVERSIZED)).await;
    assert_reassembled(&oversized, SOURCE);
    assert_bounded(&remote.asked()[start..], &oversized, Some(OVERSIZED));
    assert_eq!(oversized, omitted, "an oversized length reads no differently from an omitted one");

    // Step 2: a one-byte target still advances one whole character per page.
    let start = remote.asked().len();
    let single = drain(&tools, &config, "unicode.txt", Some(1)).await;
    assert_reassembled(&single, SOURCE);
    assert_eq!(single.len(), SOURCE.chars().count(), "one character per page");
    assert!(single.iter().all(|current| current.text.chars().count() == 1));
    assert_bounded(&remote.asked()[start..], &single, Some(1));

    // Step 3: a file longer than one page takes exactly two bounded reads.
    let long_source = LONG_UNIT.repeat(LONG_REPEATS);
    let start = remote.asked().len();
    let long = drain(&tools, &config, "long.txt", None).await;
    assert_reassembled(&long, &long_source);
    assert_eq!(long.len(), 2, "one page plus the remainder");
    assert_bounded(&remote.asked()[start..], &long, None);

    // Include the whole first and last character, including all positions
    // inside a four-byte character. The original end stays fixed on rewind.
    for (offset, length, start, end) in [
        (1, 2, 0, 3), (0, 4, 0, 6), (5, 2, 3, 10), (7, 1, 6, 10),
        (8, 1, 6, 10), (9, 1, 6, 10), (11, 1, 10, 12), (22, 1, 19, 23),
        (23, 1, 23, 24), (24, 1, 24, 24), (26, 1, 26, 26),
    ] {
        let before = remote.asked().len();
        let mid = read_call(&format!("edges-{offset}"), "unicode.txt", Some(offset), Some(length));
        assert_allowed(&tools, &config, &mid).await;
        let ToolCompletion::Result(message) = tools.execute(&config, &mid).await else {
            panic!("a direct read returns a plain result");
        };
        let current = page(&message);
        let expected = SOURCE.get(start as usize..end as usize).unwrap_or("");
        assert_eq!(current, Page { offset: start, size: end - start, next_offset: end,
            eof: end >= SOURCE.len() as u64, text: expected.into() });
        let note = &message.system_reminders[0];
        assert_eq!(note.payload.get("requested_offset"), (start < offset).then_some(Arg::Unsigned(offset)).as_ref());
        assert_eq!(note.payload.get("target_end"), (end > offset + length).then_some(Arg::Unsigned(offset + length)).as_ref());
        assert_eq!(note.content.contains("UTF-8"), start < offset || end > offset + length);
        assert_eq!(remote.asked()[before..], [length + READ_SLACK + offset.min(READ_SLACK)]);
    }

    // No offloaded copy: the Device received no write. Each page above also
    // carried exactly one reminder, the range reminder, and never an offload one.
    assert_eq!(remote.writes.load(Ordering::Relaxed), 0);
}

struct ReadOnce;

impl RunModel for ReadOnce {
    type Forwarding = ();

    fn call<'a>(
        &'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, context: &'a [Message], _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let mut answer = AssistantMessage::default();
            if context.iter().any(|message| matches!(message, Message::Tool(_))) {
                answer.content = "Read finished.".into();
            } else {
                answer.tool_calls = vec![read_call("one-read", "unicode.txt", None, None)];
            }
            ModelExchange { outcome: Ok(answer), retries: Vec::new(), forwarding: None, transport: None, timing: None }
        })
    }
}

struct FencedAuthority<'a> {
    writer: &'a SqliteProvider,
    database: &'a std::path::Path,
    session: &'a str,
    agent: &'a str,
    revoking: bool,
    checks: AtomicUsize,
}

impl FencedAuthority<'_> {
    fn child(&self, config: &EffectiveConfig) -> anywhere_engine_store::store::ChildDispatchScope<'_> {
        anywhere_engine_store::store::ChildDispatchScope {
            product_id: "product", session_id: self.session, agent_id: self.agent,
            config_seq: config.source_seq, run_id: "read-run",
        }
    }

    fn scope(&self, config: &EffectiveConfig) -> ConfigProvenanceScope<'_> {
        assert_eq!(self.agent, "m");
        ConfigProvenanceScope { product_id: "product", session_id: self.session, agent_id: "m", config_seq: config.source_seq }
    }
}

impl DeviceAuthority for FencedAuthority<'_> {
    fn authorize_run<'a>(&'a self, config: &'a EffectiveConfig, is_main: bool) -> PortFuture<'a, Option<DevicePrincipal>> {
        assert_eq!(is_main, self.agent == "m");
        if is_main { return self.authorize(config); }
        Box::pin(async move { self.writer.child_config_provenance(self.child(config)).await.unwrap().map(Into::into) })
    }

    fn authorize_run_dispatch<'a>(
        &'a self, config: &'a EffectiveConfig, fence: &'a DispatchFence<'a>, is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        assert_eq!(is_main, self.agent == "m");
        assert_eq!(fence.run_id(), "read-run");
        self.authorize_dispatch(config, fence.lease())
    }

    fn authorize<'a>(&'a self, config: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move { self.writer.config_provenance(self.scope(config)).await.unwrap().map(Into::into) })
    }

    fn authorize_dispatch<'a>(
        &'a self, config: &'a EffectiveConfig, token: &'a LeaseToken,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            let check = self.checks.fetch_add(1, Ordering::Relaxed);
            if check == 0 {
                let observer = rusqlite::Connection::open(self.database).unwrap();
                let dispatched: i64 = observer.query_row(
                    "SELECT count(*) FROM journal WHERE run_id='read-run' AND type='tool.dispatched'",
                    [], |row| row.get(0),
                ).unwrap();
                assert_eq!(dispatched, 1, "the first dispatch check sees the durable intent");
                if self.revoking {
                    // Simulate the committed counters of DI-04 security recovery,
                    // not ordinary signing-key rotation. Leave the Run and its
                    // accepted source untouched while invalidating its generation.
                    assert_eq!(observer.execute(
                        "UPDATE products SET product_auth_version=product_auth_version+1,
                         product_key_version=product_key_version+1, product_revision=product_revision+1
                         WHERE id='product' AND status='enabled'", [],
                    ).unwrap(), 1);
                }
            }
            if self.agent == "m" {
                self.writer.dispatch_config_provenance(self.scope(config), token).await.unwrap().map(Into::into)
            } else {
                self.writer.dispatch_child_config_provenance(self.child(config), token).await.unwrap().map(Into::into)
            }
        })
    }
}

async fn dispatch_reader(writer: &SqliteProvider, session: &str, config: &serde_json::Map<String, Value>) -> String {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
        LeaseStore, RunCommit, RunCommitRow, RunIntakeStore, RunRowKind, RunWriteGuard, ToolDelivery, ToolDeliveryAction,
    };
    let lease = writer.acquire_lease(session, "m", "parent-node").await.unwrap().unwrap().token;
    let parent = writer.open_run(session, "m", "parent", &lease).await.unwrap().unwrap();
    let row = |kind, key: &str, body: Value| RunCommitRow {
        kind, source_key: key.to_owned(), content: body.as_object().unwrap().clone(),
    };
    let rows = [
        row(RunRowKind::StepStarted, "start", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome":"completed","attempts":1,"retries":[],
            "message":{"role":"assistant","content":"","tool_calls":[
                {"id":"spawn","name":"DispatchSubagent","arguments":{}}]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch", json!({"call_id":"spawn","arguments":{},"allow_basis":{}})),
    ];
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), agent_name: None, title: None, task: "Read a fixture".into(),
        config: config.clone(), permission: ChildPermission::Inherit, background: vec![], workspaces: None,
    });
    writer.commit_run_with_delivery(RunCommit {
        product_id: "product", session_id: session, agent_id: "m", run_id: "parent",
        lease: &lease, expected: parent.snapshot.version, rows: &rows,
    }, ToolDelivery { dispatch_source_key: "dispatch", action: &action }, RunWriteGuard::unrestricted()).await.unwrap();
    let due = writer.due_deliveries(writer.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one dispatch") };
    let claim = writer.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } = writer.apply_delivery(&claim, "delivery-node").await.unwrap()
        else { panic!("child receives the task") };
    agent_id
}

// @proves S-02 DV-28 SA-05
#[tokio::test]
async fn fenced_direct_text_read_uses_one_dispatch_check_and_refuses_revoked_product() {
    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "product", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
    };
    for (child, revoking) in [(false, true), (false, false), (true, true), (true, false)] {
        let remote = Remote::start().await;
        let mut config = remote.config().value.as_ref().clone();
        config.insert("model".into(), json!({"name":"fixture", "provider":"openai-responses"}));
        if child {
            config.insert("subagents".into(), json!([{"name":"reader","label":"Reader","tools":["Read"]}]));
        }
        let root = tempfile::tempdir().unwrap();
        let database = root.path().join("read.db");
        let writer = SqliteProvider::open(&database, NonZeroU16::MIN).await.unwrap();
        let inspect = rusqlite::Connection::open(&database).unwrap();
        inspect.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES ('product','product','fixture','2030-01-01T00:00:00Z')", [],
        ).unwrap();
        let SessionAdmission::Created(session) = writer.create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: "m", metadata: None },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("fresh Read fixture") };
        writer.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &session, agent_id: "m", request_id: "input",
            body: "Read a fixture.", title: None, config: &pending_config(&config), metadata: None,
        }).await.unwrap();
        let agent = if child { dispatch_reader(&writer, &session, &config).await } else { "m".into() };
        let authority = FencedAuthority { writer: &writer, database: &database, session: &session, agent: &agent, revoking, checks: AtomicUsize::new(0) };
        let tools = DeviceTools::new().unwrap();
        let tools = tools.bind_device_run("product", &session, &agent, &Opener, &authority);
        tools.agent_role().set(!child).unwrap();
        let run = advance(
            &writer, AdvanceTarget { product_id: "product", session_id: &session, agent_id: &agent, proposed_run_id: "read-run", holder: "test" },
            &ReadOnce, &tools, std::future::pending(),
        );
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), run).await.unwrap().unwrap();
        assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{outcome:?}");
        let raw: String = inspect.query_row(
            "SELECT content FROM journal WHERE run_id='read-run' AND type='tool.ended'",
            [], |row| row.get(0),
        ).unwrap();
        let ended: Value = serde_json::from_str(&raw).unwrap();
        if revoking {
            assert_eq!(ended["outcome"], "failed");
            assert_eq!(ended["message"]["metadata"]["code"], "AUTHORIZATION_REVOKED");
            assert!(remote.asked().is_empty(), "revoked Read sent no Device file.read");
        } else {
            assert_eq!(ended["outcome"], "completed");
            assert_eq!(ended["message"]["content"], SOURCE);
            assert_eq!(remote.asked().len(), 1, "one bounded Device file.read");
        }
        assert_eq!(authority.checks.load(Ordering::Relaxed), 1, "dispatch provenance reads, child={child}, revoking={revoking}");
    }
}

// ---------------------------------------------------------------------------
// TL-19 / TL-20: the Runtime's character allowance for this call.
//
// The allowance reaches `Read` as `DispatchFence::tool_batch_position()` and
// is resolved by the shared `run_state::tool_result_char_limit`. A `DispatchFence`
// cannot be built outside the Runtime (its constructor is private and the
// preparation path never carries a batch position), so the paging arithmetic is
// tested here as the pure functions the fenced executor calls, fed the exact
// `ReadResult` the Device returns. The fenced executor itself - feeding the
// allowance in, and the zero share's fresh size - is left to the whole-engine
// regression (multi-call batches and recovery are in any case a Runtime story).
// ---------------------------------------------------------------------------

/// A Device reply carrying `bytes` of a file whose total size is `size`, in the
/// exact shape both bindings decode into `ReadResult`.
fn reply(offset: u64, bytes: &[u8], size: u64) -> ReadResult {
    let next = offset + bytes.len() as u64;
    serde_json::from_value(json!({
        "delivery": "inline", "modified_at":SENT_AT, "data_b64": STANDARD.encode(bytes), "offset": offset, "size": size,
        "byte_length": bytes.len(), "next_offset": next, "eof": next >= size,
    }))
    .unwrap()
}

/// The `file_read_range` facts of one source-bounded page.
fn range(message: &ToolMessage) -> (u64, u64, u64, bool) {
    let SystemReminder { payload, content, .. } = &message.system_reminders[0];
    let (Arg::Unsigned(offset), Arg::Unsigned(size), Arg::Unsigned(next), Arg::Bool(eof)) = (
        &payload["offset"],
        &payload["size"],
        &payload["next_offset"],
        &payload["eof"],
    ) else {
        panic!("file_read_range payload is {payload:?}");
    };
    assert_eq!(*next, offset + size, "the continuation is exactly where the returned bytes end");
    let content: &str = content;
    assert!(
        if *eof {
            content.ends_with("End of file reached.")
        } else {
            content.ends_with(&format!("Continue with \"range\": \"bytes={next}-\"."))
        },
        "{content}"
    );
    (*offset, *size, *next, *eof)
}

/// At most four bytes per permitted character, plus the boundary bytes.
#[test]
fn read_budget_derives_a_bounded_page_from_the_character_allowance() {
    // At offset zero only the trailing edge needs slack.
    assert_eq!(read_budget(0, PAGE_BYTES, None), (PAGE_BYTES, PAGE_BYTES + READ_SLACK));
    assert_eq!(read_budget(0, OVERSIZED, None), (PAGE_BYTES, PAGE_BYTES + READ_SLACK));
    assert_eq!(read_budget(0, 1, None), (1, 1 + READ_SLACK));
    // A zero allowance asks the Device for nothing.
    assert_eq!(read_budget(0, PAGE_BYTES, Some(0)), (0, 0));
    assert_eq!(read_budget(0, OVERSIZED, Some(0)), (0, 0));
    // An allowance bounds the page target to what `chars` characters occupy,
    // and the request to that target plus one character of slack.
    assert_eq!(read_budget(0, PAGE_BYTES, Some(3)), (12, 12 + READ_SLACK));
    assert_eq!(read_budget(0, OVERSIZED, Some(3)), (12, 12 + READ_SLACK));
    assert_eq!(read_budget(0, 5, Some(3)), (5, 5 + READ_SLACK), "the model's own smaller length still wins");
    // An allowance above one page changes nothing against the page bound.
    assert_eq!(read_budget(0, PAGE_BYTES, Some(PAGE_BYTES as usize)), (PAGE_BYTES, PAGE_BYTES + READ_SLACK));
    // The slack never carries the request past the safe integer range.
    let near = MAX_SAFE_INTEGER - 1;
    assert_eq!(read_budget(near, OVERSIZED, Some(3)), (12, MAX_SAFE_INTEGER - near + READ_SLACK));
}

/// `text_page` never splits a UTF-8 character and honours a character
/// allowance on top of the byte target.
#[test]
fn text_page_returns_whole_characters_within_the_allowance() {
    let data = SOURCE.as_bytes();
    let page = |target: usize, chars: Option<usize>| text_page(data, target, chars).as_deref().map(str::to_owned);
    // No allowance: the existing behaviour, bounded only by the byte target.
    assert_eq!(page(SOURCE.len(), None).as_deref(), Some(SOURCE));
    assert_eq!(page(1, None).as_deref(), Some("中"), "one whole character past a short target");
    // An allowance trims the page to that many whole characters.
    assert_eq!(page(SOURCE.len(), Some(0)).as_deref(), Some(""));
    assert_eq!(page(SOURCE.len(), Some(1)).as_deref(), Some("中"));
    assert_eq!(page(SOURCE.len(), Some(3)).as_deref(), Some("中文😀"));
    assert_eq!(page(SOURCE.len(), Some(9)).as_deref(), Some(SOURCE));
    assert_eq!(page(SOURCE.len(), Some(1_000)).as_deref(), Some(SOURCE), "more allowance than characters returns the whole page");
    // Byte target and allowance both apply: the tighter one wins.
    assert_eq!(page(4, Some(3)).as_deref(), Some("中文"), "complete the second character");
    assert_eq!(page(7, Some(3)).as_deref(), Some("中文😀"), "complete the emoji");
    assert_eq!(page(7, Some(2)).as_deref(), Some("中文"), "the character cap still wins");
    // A missing lead byte in the supplied data is invalid UTF-8.
    assert_eq!(text_page(&data[1..], PAGE_BYTES as usize, Some(3)), None);
}

#[test]
fn corrected_pages_cover_every_byte_range_without_exceeding_the_character_budget() {
    let file = "é中文😀🎉a";
    for offset in 0..file.len() {
        for end in offset + 1..=file.len() {
            let start = file.floor_char_boundary(offset);
            let expected = &file[start..file.ceil_char_boundary(end)];
            let call = read_call("range", "unicode.txt", Some(offset as u64), Some((end - offset) as u64));
            for limit in [1, 2, 10] {
                let (target, request) = read_budget(offset as u64, (end - offset) as u64, Some(limit));
                let base = offset.saturating_sub(3);
                let bytes = &file.as_bytes()[base..file.len().min(base + request as usize)];
                let served = reply(base as u64, bytes, file.len() as u64);
                let ToolCompletion::SourceBounded(message) =
                    finish_read(&call, ReadRange::Bytes { offset: offset as u64, length: target }, target, request, Ok(served), Some(limit))
                else { panic!("range {offset}..{end} must succeed"); };
                let text: String = expected.chars().take(limit).collect();
                let next = start + text.len();
                assert_eq!(message.content, text, "range {offset}..{end}, limit {limit}");
                assert_eq!(range(&message), (start as u64, text.len() as u64, next as u64, next == file.len()));
                assert_eq!(message.system_reminders[0].payload.contains_key("target_end"), next > end);
            }
        }
    }
}

#[test]
fn invalid_utf8_is_distinct_from_a_split_character_and_unrelated_slack_is_ignored() {
    let call = read_call("invalid", "bad.txt", Some(0), None);
    for bytes in [&b"a\xffb"[..], b"a\xf0\x9f", b"\x80xyz", b"\xc0\x80"] {
        let served = reply(0, bytes, bytes.len() as u64);
        let ToolCompletion::Result(message) = finish_read(&call, ReadRange::Bytes { offset: 0, length: 4 }, 4, 7, Ok(served), None)
        else { panic!("expected an encoding error"); };
        assert_eq!(message.outcome, ToolStatus::Failed);
        assert!(message.content.contains("invalid UTF-8"));
        assert!(message.system_reminders.is_empty());
    }
    // A stray continuation after ASCII must not be mistaken for a split
    // character, even when that ASCII alone would fill the page budget.
    let stray = reply(0, b"a\x80b", 3);
    let ToolCompletion::Result(message) = finish_read(&call, ReadRange::Bytes { offset: 1, length: 1 }, 1, 5, Ok(stray), Some(1))
    else { panic!("an isolated continuation byte is invalid"); };
    assert_eq!(message.outcome, ToolStatus::Failed);
    assert_eq!(text_page(b"a\xff", 1, None).as_deref(), Some("a"));
    assert_eq!(text_page(b"a\xff", 2, Some(1)).as_deref(), Some("a"));
}

/// With an allowance the page is `SourceBounded`, carries at most that many
/// whole characters, and its continuation is exactly where its bytes end.
#[test]
fn finish_read_bounds_the_page_to_the_allowance_and_declares_source_bounded() {
    let data = SOURCE.as_bytes();
    let size = data.len() as u64;
    // The Device was asked for `4 * 3 + 3` bytes; it returns what exists.
    let (target, request) = read_budget(0, OVERSIZED, Some(3));
    assert_eq!((target, request), (12, 15));
    let sliced = &data[..(request as usize).min(data.len())];
    let call = read_call("three", "unicode.txt", Some(0), None);
    let ToolCompletion::SourceBounded(message) =
        finish_read(&call, ReadRange::Bytes { offset: 0, length: target }, target, request, Ok(reply(0, sliced, size)), Some(3))
    else {
        panic!("a page bounded at the source is `SourceBounded`, never a plain result the Runtime would trim");
    };
    assert_eq!(message.outcome, ToolStatus::Completed);
    assert_eq!(message.content, "中文😀", "three whole characters");
    assert_eq!(message.system_reminders.len(), 1, "the range reminder only: no budget reminder at a non-zero allowance");
    assert_eq!(range(&message), (0, 10, 10, false));
    // The declared continuation is the byte length of what was returned, so
    // resuming there loses nothing.
    assert_eq!(&data[10..], "é\n混合🎉z".as_bytes());

    // Without an allowance the very same reply is a plain `Result`: the direct
    // path keeps its shape and the Runtime's general policy applies to it.
    let (target, request) = read_budget(0, OVERSIZED, None);
    let ToolCompletion::Result(message) =
        finish_read(&call, ReadRange::Bytes { offset: 0, length: target }, target, request, Ok(reply(0, data, size)), None)
    else {
        panic!("a direct call is a plain result, exactly as before");
    };
    assert_eq!(message.content, SOURCE);
    assert_eq!(range(&message), (0, size, size, true));

    // An allowance above the page keeps the page bound, not the allowance.
    let (target, request) = read_budget(0, OVERSIZED, Some(1_000));
    let ToolCompletion::SourceBounded(message) =
        finish_read(&call, ReadRange::Bytes { offset: 0, length: target }, target, request, Ok(reply(0, data, size)), Some(1_000))
    else {
        panic!("any allowance makes the page source-bounded");
    };
    assert_eq!(message.content, SOURCE);
    assert_eq!(range(&message), (0, size, size, true));
}

/// A mid-page end: the Device returns fewer bytes than requested (the file's
/// remainder), the page still ends on a whole character and declares the end.
#[test]
fn finish_read_declares_the_end_only_when_the_page_reaches_it() {
    let data = SOURCE.as_bytes();
    let size = data.len() as u64;
    // Two characters from offset 10 ("é\n"): the end is not declared because
    // the returned page stops short of the file's end. The Device returns at
    // most the requested length, as a real one does.
    let (target, request) = read_budget(10, OVERSIZED, Some(2));
    let served = &data[7..(7 + request as usize).min(data.len())];
    let call = read_call("tail", "unicode.txt", Some(10), None);
    let ToolCompletion::SourceBounded(message) =
        finish_read(&call, ReadRange::Bytes { offset: 10, length: target }, target, request, Ok(reply(7, served, size)), Some(2))
    else {
        panic!("bounded at the source");
    };
    assert_eq!(message.content, "é\n");
    assert_eq!(range(&message), (10, 3, 13, false), "the end is not reached while content remains");

    // At the file's end the same allowance reports it.
    let (target, request) = read_budget(0, OVERSIZED, Some(9));
    let call = read_call("whole", "unicode.txt", Some(0), None);
    let ToolCompletion::SourceBounded(message) =
        finish_read(&call, ReadRange::Bytes { offset: 0, length: target }, target, request, Ok(reply(0, data, size)), Some(9))
    else {
        panic!("bounded at the source");
    };
    assert_eq!(range(&message), (0, size, size, true));
}

/// The zero share: no text, the position does not move, and the end is
/// declared accurately from the fresh size the executor fetched over the
/// original authorization.
#[test]
fn empty_page_declares_the_end_from_the_fresh_size_without_advancing() {
    // A non-empty file, at its start: content remains.
    let call = read_call("zero-start", "unicode.txt", Some(0), None);
    let ToolCompletion::SourceBounded(message) = empty_page(&call, 0, SOURCE.len() as u64, SENT_AT) else {
        panic!("a zero share is source-bounded");
    };
    assert_eq!(message.outcome, ToolStatus::Completed);
    assert!(message.content.is_empty(), "no text at a zero share");
    let kinds: Vec<&str> = message.system_reminders.iter().map(|reminder| reminder.kind.as_str()).collect();
    assert_eq!(kinds, ["file_read_range", "read_budget_exhausted"]);
    assert_eq!(range(&message), (0, 0, 0, false), "the position does not advance and the end is not yet reached");
    let SystemReminder { content, payload, .. } = &message.system_reminders[1];
    let content: &str = content;
    assert_eq!(content, "Result budget exhausted. No read position advanced.");
    assert_eq!(payload["next_offset"], Arg::Unsigned(0));
    assert_eq!(payload["eof"], Arg::Bool(false));

    // The same file, at its end: the end is declared accurately.
    let end = SOURCE.len() as u64;
    let call = read_call("zero-end", "unicode.txt", Some(end), None);
    let ToolCompletion::SourceBounded(message) = empty_page(&call, end, end, SENT_AT) else {
        panic!("a zero share is source-bounded");
    };
    assert_eq!(range(&message), (end, 0, end, true), "a zero share at the end still reports the end");
    let exhausted: &str = &message.system_reminders[1].content;
    assert!(
        exhausted.ends_with("Result budget exhausted. No read position advanced."),
        "{exhausted}"
    );

    // An empty file is at its end from the first byte.
    let call = read_call("zero-empty", "empty.txt", Some(0), None);
    let ToolCompletion::SourceBounded(message) = empty_page(&call, 0, 0, SENT_AT) else {
        panic!("a zero share is source-bounded");
    };
    assert_eq!(range(&message), (0, 0, 0, true));

    // An offset past the end of a shrunken file is still "at the end".
    let call = read_call("zero-past", "unicode.txt", Some(end + 5), None);
    let ToolCompletion::SourceBounded(message) = empty_page(&call, end + 5, 3, SENT_AT) else {
        panic!("a zero share is source-bounded");
    };
    assert_eq!(range(&message), (end + 5, 0, end + 5, true));
}
