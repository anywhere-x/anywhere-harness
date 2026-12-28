//! TL-19 on the Local binding: `Read` pages a UTF-8 source in place with a
//! bounded request per page. The Engine side is the production path
//! (`DeviceTools::prepare` / `execute_file` -> `read_budget` -> `finish_read`
//! -> the `LocalDevice` binding and the private frame protocol); only the
//! Device peer at the other end of the channel is scripted, so the `length`
//! of every `file.read` the Engine asked for is on record. The remote HTTP
//! binding is checked by `tests/read_paging.rs`; the two must agree, which is
//! the story's last sentence. Only synthetic fixture files are read.
//!
//! @scenario read-page-unicode-continuation@0c7c129c1ff2d99d

use std::{collections::BTreeSet, num::NonZeroU64, path::PathBuf, sync::Arc};

use anywhere_engine_core::{PortFuture, SystemReminder, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{RunTools, ToolAuthorization, ToolCompletion},
    run_state::EffectiveConfig,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, split};

use super::super::{
    DeviceAuthority, DevicePrincipal, DeviceTools, OpenCredential, PAGE_BYTES, local_scope::HostScope,
    paths::DeviceOs,
};
use super::*;

const DEVICE: &str = "fixture-device";
const INSTANCE: &str = "fixture-runtime";
const ROOT: &str = "/fixture-data";
const PATH: &str = "/fixture-data/unicode.txt";
const LONG_PATH: &str = "/fixture-data/long.txt";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const FRAME_LIMIT: usize = 32 * 1024 * 1024;
const FILE_LIMIT: usize = 16 * 1024 * 1024;
const BUDGET: Duration = Duration::from_secs(30);

/// The same mixed-width UTF-8 text the HTTP fixture reads: 3-byte CJK,
/// 4-byte emoji, 2-byte Latin-1, ASCII.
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

/// The scripted Device: two synthetic sources and the `length` of every
/// `file.read` it was asked for, over the production framing.
struct Peer {
    reads: Mutex<Vec<u64>>,
}

impl Peer {
    async fn answer(&self, operation: &str, params: &Value) -> Value {
        let body: String = match params["path"].as_str().unwrap() {
            PATH => SOURCE.into(),
            LONG_PATH => LONG_UNIT.repeat(LONG_REPEATS),
            other => panic!("unexpected fixture path {other}"),
        };
        match operation {
            "file.stat" => json!({
                "exists": true, "resolved_path": params["path"], "type": "file",
                "size": body.len(), "modified_at": MODIFIED,
            }),
            "file.read" => {
                assert_eq!(params["root"], ROOT);
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                self.reads.lock().await.push(length);
                let bytes = body.as_bytes();
                let slice = &bytes[(offset.min(bytes.len() as u64) as usize)
                    ..((offset + length).min(bytes.len() as u64) as usize)];
                json!({
                    "delivery": "inline", "modified_at":MODIFIED, "data_b64": STANDARD.encode(slice), "offset": offset,
                    "size": bytes.len(), "byte_length": slice.len(),
                    "next_offset": offset + slice.len() as u64,
                    "eof": offset + slice.len() as u64 >= bytes.len() as u64,
                })
            }
            other => panic!("unexpected Device operation {other}"),
        }
    }
}

/// Serve the Device side of the private channel until the Engine closes it,
/// exactly as the serial production Device does: one reply per frame.
async fn serve_peer(peer: Arc<Peer>, mut device: tokio::io::DuplexStream) {
    while let Ok(frame) = read_frame(&mut device, FRAME_LIMIT).await {
        let request: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(request["protocol_version"], PROTOCOL_VERSION);
        assert!(request.get("device_id").is_none());
        assert_eq!(request["runtime_instance_id"], INSTANCE);
        let operation = request["operation"].as_str().unwrap().to_owned();
        let result = peer.answer(&operation, &request["params"]).await;
        let reply = json!({
            "runtime_instance_id": INSTANCE,
            "request_id": request["request_id"], "operation": operation,
            "state": "completed", "result_certainty": "known", "result": result,
        });
        let reply = serde_json::to_vec(&reply).unwrap();
        device.write_u32(reply.len() as u32).await.unwrap();
        device.write_all(&reply).await.unwrap();
        device.flush().await.unwrap();
    }
}

struct Opener;

impl OpenCredential for Opener {
    fn open(&self, _: &Value) -> Option<zeroize::Zeroizing<String>> {
        None
    }
}

struct Authority;

impl DeviceAuthority for Authority {
    fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(std::future::ready(Some(DevicePrincipal {
            product_id: "product".into(),
            product_auth_version: 1,
            product_key_version: 1,
        })))
    }
}

fn config() -> EffectiveConfig {
    let value = json!({
        "tools": ["Read"],
        "devices": {"list":[{"id":DEVICE, "type":"local", "root":ROOT}]},
        "workspaces": {"active":"selected", "list":[{"id":"selected", "path":ROOT, "device":DEVICE}]},
        "permission": {
            "presence":"unattended", "attitude":"cautious",
            "description":"isolated read-paging fixture",
            "paths":{"write":{"allow":[ROOT]}, "read":{"deny":[]}},
        },
    });
    EffectiveConfig {
        source_seq: NonZeroU64::new(7).unwrap(),
        value: Arc::new(value.as_object().unwrap().clone()),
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

/// One `Read` through the production Local binding, with the `length` the
/// Engine asked the Device for. `Read` keeps no state between calls: the
/// continuation lives entirely in the `next_offset` each page declares, which
/// is exactly what this story is about.
async fn local_read(call: ToolCall) -> (ToolMessage, u64) {
    timeout(BUDGET, async move {
        let peer = Arc::new(Peer { reads: Mutex::new(Vec::new()) });
            let settings = crate::config::LocalRuntimeSettings {
                    operations: ["file.stat", "file.read"].into_iter().map(str::to_owned).collect(),
            profile_dir: PathBuf::from(ROOT),
            // This fixture never starts a Device process, so the host-named executable is never read.
            device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),

            read_roots: vec![PathBuf::from(ROOT)],
            write_roots: vec![PathBuf::from(ROOT)],
            deny_roots: vec![],
            allow_unsandboxed: false,
        };
        let scope = OnceLock::from(HostScope::new(&settings, DeviceOs::Posix).unwrap());
        let (requests, mut queue) = mpsc::unbounded_channel();
        let (observations, _observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let runtime = Arc::new(LocalRuntime {
            device_id: Arc::from(DEVICE),
            directories: Default::default(),
            runtime_instance_id: Arc::from(INSTANCE),
            os: DeviceOs::Posix,

            runtime_version: String::new(),
            arch: String::new(),
            sandbox: String::new(),
            sandbox_reason: String::new(),
            shell: None,
            shell_syntax: None,
            allow_unsandboxed: false,
            file_stat_hash: false,
            file_create_new: false,
            file_append: false,
            max_frame_bytes: FRAME_LIMIT,
            max_file_bytes: FILE_LIMIT,
            max_file_write_bytes: FILE_LIMIT,
            scope,
            live: Arc::new(AtomicBool::new(true)),
            requests,
            observations,
            exec_control: super::fixture_exec_control(),
            stop,
            task: Mutex::new(None),
        });
        let (engine, device) = tokio::io::duplex(FRAME_LIMIT);
        let (mut engine_output, engine_input) = split(engine);
        // The Device peer is serving before the Engine sends its first frame.
        let serving = tokio::spawn(serve_peer(Arc::clone(&peer), device));
        let worker = tokio::spawn(async move {
            let routes = Router::default();
            let reader =
                process_observation::read_replies(&mut engine_output, FRAME_LIMIT, &routes);
            tokio::pin!(reader);
            let serving = async {
                let writer = Mutex::new(engine_input);
                let mut stopping = stopping;
                loop {
                    let request = tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        value = queue.recv() => value,
                    };
                    let Some(request) = request else { break };
                    if !serve_request(&writer, &routes, request, &mut stopping).await {
                        break;
                    }
                }
            };
            tokio::pin!(serving);
            tokio::select! { () = &mut serving => (), _ = &mut reader => serving.await }
        });

        let tools = DeviceTools::new().unwrap().with_local(Arc::clone(&runtime));
        let (opener, authority) = (Opener, Authority);
        let bound = tools.bind_device_run("product", "session", "agent", &opener, &authority);
        bound.agent_role().set(true).unwrap();
        let config = config();
        let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
            panic!("the isolated read must be allowed to dispatch");
        };
        let completion = bound.execute(&config, &call).await;
        let message = match completion {
            ToolCompletion::Result(message) => message,
            _ => panic!("a text read is a plain result, never an offload"),
        };
        // Boundary correction must not need a second Device call.
        let mut reads = peer.reads.lock().await;
        assert_eq!(reads.len(), 1, "one file.read per call: {reads:?}");
        let asked = reads.pop().expect("exactly one read was recorded");
        drop(bound);
        drop(tools);
        runtime.close().await.unwrap();
        worker.await.unwrap();
        serving.await.unwrap();
        (message, asked)
    })
    .await
    .expect("the scripted read must settle inside its budget")
}

/// Read `path` to its declared end, one call per page, each built from the
/// previous page's own `next_offset`. Returns the pages and, per page, the
/// `length` the Engine asked the Device for.
async fn drain(path: &str, length: Option<u64>) -> (Vec<Page>, Vec<u64>) {
    let mut pages = Vec::new();
    let mut asked = Vec::new();
    let mut next = 0u64;
    loop {
        let call = read_call(&format!("page-{}", pages.len()), path, Some(next), length);
        let (message, request) = local_read(call).await;
        let current = page(&message);
        pages.push(current);
        asked.push(request);
        if pages.last().unwrap().eof {
            return (pages, asked);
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
async fn local_read_pages_a_utf8_file_with_bounded_requests_and_no_offload() {
    // Step 5 repeats steps 1 and 3 on the Local binding.
    let (omitted, asked) = drain(PATH, None).await;
    assert_reassembled(&omitted, SOURCE);
    assert_bounded(&asked, &omitted, None);

    let (oversized, asked) = drain(PATH, Some(OVERSIZED)).await;
    assert_eq!(oversized, omitted, "an oversized length reads no differently from an omitted one");
    assert_bounded(&asked, &oversized, Some(OVERSIZED));

    let long_source = LONG_UNIT.repeat(LONG_REPEATS);
    let (long, asked) = drain(LONG_PATH, None).await;
    assert_reassembled(&long, &long_source);
    assert_eq!(long.len(), 2, "one page plus the remainder");
    assert_bounded(&asked, &long, None);

    // Offset 5 falls in 文 and the exclusive end 7 falls in 😀.
    let (message, request) = local_read(read_call("both-edges", PATH, Some(5), Some(2))).await;
    let current = page(&message);
    assert_eq!(current, Page { offset: 3, size: 7, next_offset: 10, eof: false, text: "文😀".into() });
    let note = &message.system_reminders[0];
    assert_eq!(note.payload["requested_offset"], Arg::Unsigned(5));
    assert_eq!(note.payload["target_end"], Arg::Unsigned(7));
    assert!(note.content.contains("UTF-8"));
    assert_eq!(request, 2 + 2 * READ_SLACK);
    let (continued, _) = local_read(read_call("continue", PATH, Some(current.next_offset), None)).await;
    assert_eq!(page(&continued).text, &SOURCE[10..]);
    assert_eq!(continued.system_reminders[0].payload.len(), 6);
}

/// What a `file.stat` answered, for the paths that are not regular files.
#[derive(Clone, Copy)]
enum Stat {
    Missing,
    Directory,
}

/// `Read` of a path the Device resolved to something other than a regular
/// file. The Local `file.read` primitive serves regular files only, and the
/// resolution already learned what the path is, so the refusal must name that
/// fact by the Device's own error identity — the same identity a remote Device
/// reports for the same path — instead of one sentence for both cases.
async fn local_read_refused(path: &'static str, stat: Stat) -> ToolAuthorization {
    timeout(BUDGET, async move {
        let settings = crate::config::LocalRuntimeSettings {
            operations: ["file.stat", "file.read"].into_iter().map(str::to_owned).collect(),
            profile_dir: PathBuf::from(ROOT),
            // This fixture never starts a Device process, so the host-named executable is never read.
            device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),
            read_roots: vec![PathBuf::from(ROOT)],
            write_roots: vec![PathBuf::from(ROOT)],
            deny_roots: vec![],
            allow_unsandboxed: false,
        };
        let scope = OnceLock::from(HostScope::new(&settings, DeviceOs::Posix).unwrap());
        let (requests, mut queue) = mpsc::unbounded_channel();
        let (observations, _observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let runtime = Arc::new(LocalRuntime {
            device_id: Arc::from(DEVICE),
            directories: Default::default(),
            runtime_instance_id: Arc::from(INSTANCE),
            os: DeviceOs::Posix,
            runtime_version: String::new(),
            arch: String::new(),
            sandbox: String::new(),
            sandbox_reason: String::new(),
            shell: None,
            shell_syntax: None,
            allow_unsandboxed: false,
            file_stat_hash: false,
            file_create_new: false,
            file_append: false,
            max_frame_bytes: FRAME_LIMIT,
            max_file_bytes: FILE_LIMIT,
            max_file_write_bytes: FILE_LIMIT,
            scope,
            live: Arc::new(AtomicBool::new(true)),
            requests,
            observations,
            exec_control: super::fixture_exec_control(),
            stop,
            task: Mutex::new(None),
        });
        let (engine, device) = tokio::io::duplex(FRAME_LIMIT);
        let (mut engine_output, engine_input) = split(engine);
        // The peer answers the one `file.stat` of the resolution and records
        // every operation it is asked for, so a refused read is proven never
        // to have reached `file.read`.
        let asked = Arc::new(Mutex::new(Vec::new()));
        let recording = Arc::clone(&asked);
        let serving = tokio::spawn(async move {
            let mut device = device;
            while let Ok(frame) = read_frame(&mut device, FRAME_LIMIT).await {
                let request: Value = serde_json::from_slice(&frame).unwrap();
                let operation = request["operation"].as_str().unwrap().to_owned();
                recording.lock().await.push(operation.clone());
                assert_eq!(request["params"]["path"], path, "the resolution asks about the requested path");
                let result = match (operation.as_str(), stat) {
                    ("file.stat", Stat::Missing) => json!({"exists": false, "resolved_path": path}),
                    ("file.stat", Stat::Directory) => json!({
                        "exists": true, "resolved_path": path, "type": "dir",
                        "size": 4096, "modified_at": MODIFIED,
                    }),
                    _ => panic!("a refused read must not reach {operation}"),
                };
                let reply = json!({
                    "runtime_instance_id": INSTANCE,
                    "request_id": request["request_id"], "operation": operation,
                    "state": "completed", "result_certainty": "known", "result": result,
                });
                let reply = serde_json::to_vec(&reply).unwrap();
                device.write_u32(reply.len() as u32).await.unwrap();
                device.write_all(&reply).await.unwrap();
                device.flush().await.unwrap();
            }
        });
        let worker = tokio::spawn(async move {
            let routes = Router::default();
            let reader =
                process_observation::read_replies(&mut engine_output, FRAME_LIMIT, &routes);
            tokio::pin!(reader);
            let serving = async {
                let writer = Mutex::new(engine_input);
                let mut stopping = stopping;
                loop {
                    let request = tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        value = queue.recv() => value,
                    };
                    let Some(request) = request else { break };
                    if !serve_request(&writer, &routes, request, &mut stopping).await {
                        break;
                    }
                }
            };
            tokio::pin!(serving);
            tokio::select! { () = &mut serving => (), _ = &mut reader => serving.await }
        });

        let tools = DeviceTools::new().unwrap().with_local(Arc::clone(&runtime));
        let (opener, authority) = (Opener, Authority);
        let bound = tools.bind_device_run("product", "session", "agent", &opener, &authority);
        bound.agent_role().set(true).unwrap();
        let authorization = bound.prepare(&config(), &read_call("refused", path, None, None)).await.unwrap();
        drop(bound);
        drop(tools);
        runtime.close().await.unwrap();
        worker.await.unwrap();
        serving.await.unwrap();
        assert_eq!(*asked.lock().await, ["file.stat"], "only the resolution was asked");
        authorization
    })
    .await
    .expect("the refused read must settle inside its budget")
}

#[tokio::test]
async fn local_read_names_what_the_path_is_when_it_is_not_a_regular_file() {
    for (path, stat, code, expected) in [
        ("/fixture-data/absent.txt", Stat::Missing, "PATH_NOT_FOUND", "not found"),
        ("/fixture-data/letters", Stat::Directory, "NOT_A_FILE", "not a file"),
    ] {
        let ToolAuthorization::Deny { basis, reason } = local_read_refused(path, stat).await else {
            panic!("{path} must be refused")
        };
        assert_eq!(basis["source"], "device_binding", "{path}: {basis:?}");
        assert_eq!(basis["code"], code, "{path}: {basis:?}");
        assert!(
            reason.contains(code) && reason.contains(expected),
            "{path}: {reason}"
        );
    }
}
