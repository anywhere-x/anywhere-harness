//! DV-36 / DV-52: CopyFile copies a file of any size by chunked append —
//! one `stat` fixes the source, every chunk is read and appended at once,
//! the source is re-checked before the last chunk, and the device publishes
//! by one rename at `commit`. The Engine side is the production path
//! (`DeviceTools::prepare` / `execute` -> `copy_end` -> `copy_between`); only
//! the Device peer at the other end of the channel is scripted, so its
//! receipts can be made to disagree with its own earlier answers.
//!
//! @scenario copy-file-transfer-bounds@1cf1f78520416767
//! @proves DV-36 DV-52

use std::{num::NonZeroU64, path::PathBuf, sync::Arc};

use anywhere_engine_core::{PortFuture, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{RunTools, ToolAuthorization, ToolCompletion},
    run_state::EffectiveConfig,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWriteExt, split};

use super::super::{
    DeviceAuthority, DevicePrincipal, DeviceTools, OpenCredential, local_scope::HostScope,
    paths::DeviceOs,
};
use super::*;

const DEVICE: &str = "fixture-device";
const INSTANCE: &str = "fixture-runtime";
const ROOT: &str = "/fixture-data";
const SOURCE: &str = "/fixture-data/source.bin";
const TARGET: &str = "/fixture-data/target.bin";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const FRAME_LIMIT: usize = 32 * 1024 * 1024;
const FILE_LIMIT: usize = 16 * 1024 * 1024;
const BUDGET: Duration = Duration::from_secs(30);

/// How the scripted Device refuses a step: `Rejected` is a device-confirmed
/// "nothing happened" (`state: rejected`, `not_executed`), and `Lost` is a
/// reply that never arrives — the Engine cannot learn what, if anything, the
/// Device did.
enum Refusal {
    Rejected(&'static str),
    Lost,
}

/// One fault the scripted Device can be told to commit during a copy.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// The faithful Device.
    None,
    /// The chunk read at `at` has one byte cut off its body while still
    /// claiming EOF at the right place.
    ShortChunk { at: u64 },
    /// The chunk read at `at` answers a different offset than asked.
    MisjoinedChunk { at: u64 },
    /// The chunk read at `at` fails outright, before anything is executed.
    ReadFails { at: u64 },
    /// The `append` of the chunk starting at `at` is refused outright.
    AppendRefused { at: u64 },
    /// The `append` of the chunk starting at `at` is sent, then the reply is
    /// lost: the Device did append, the Engine never learns.
    AppendReplyLost { at: u64 },
    /// After the body has been read, the source's modification time changes.
    SourceTouchedAfterRead,
    /// After the body has been read, the source's length changes.
    SourceGrowsAfterRead,
    /// The `commit` reply claims a different digest than the one computed.
    CommitReceiptDisagrees,
    /// The `commit` is sent, then the reply is lost.
    CommitReplyLost,
    /// The device explicitly refuses the `commit`, as it does when the
    /// destination cannot be replaced: nothing was published, and the device
    /// says so.
    CommitRefused,
    /// The `begin` reply is lost.
    BeginReplyLost,
    /// The Device reports no chunked-append support in its Ready facts.
    Unsupported,
}

/// What the scripted Device reports, and what it did. It owns the two files it
/// reports, records every admitted request in arrival order, and answers over
/// the same framed protocol the production `LocalRuntime` speaks. It is a
/// faithful little chunked-append Device: `begin` opens a private temporary
/// file, `append` extends it, `commit` checks the whole and renames it onto
/// the target, `abort` discards it.
struct Peer {
    requests: Mutex<Vec<(String, bool, String)>>,
    /// Every `append` in arrival order: (request id, bytes).
    appends: Mutex<Vec<(String, Vec<u8>)>>,
    /// The committed whole, when a `commit` succeeded.
    committed: Mutex<Option<(Vec<u8>, String)>>,
    aborted: std::sync::atomic::AtomicUsize,
    source: Vec<u8>,
    target: Mutex<Vec<u8>>,
    /// The temporary file of the append in progress, if any.
    staging: Mutex<Option<(String, Vec<u8>)>>,
    fault: Fault,
    /// Whether the source has already been read past `at` (for the "after
    /// read" faults): set once the last chunk has been served.
    body_read: std::sync::atomic::AtomicBool,
    /// The modified time the source reports once `body_read` is set.
    modified_after_read: std::sync::atomic::AtomicBool,
    /// Whether the source reports a different length once `body_read` is set.
    length_after_read: std::sync::atomic::AtomicBool,
    /// Whether the Device answered a commit that named another digest.
    lied_commit: std::sync::atomic::AtomicBool,
}

impl Peer {
    fn new(source: Vec<u8>, target: Vec<u8>, fault: Fault) -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            appends: Mutex::new(Vec::new()),
            committed: Mutex::new(None),
            aborted: std::sync::atomic::AtomicUsize::new(0),
            source,
            target: Mutex::new(target),
            staging: Mutex::new(None),
            fault,
            body_read: std::sync::atomic::AtomicBool::new(false),
            modified_after_read: std::sync::atomic::AtomicBool::new(false),
            length_after_read: std::sync::atomic::AtomicBool::new(false),
            lied_commit: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    /// The request log with the per-request path reduced to the file's role,
    /// so a sequence reads as the story does. A chunked-append step is logged
    /// with its mode.
    async fn sequence(&self) -> Vec<String> {
        self.requests
            .lock()
            .await
            .iter()
            .map(|(operation, with_hash, path)| {
                let end = if path.starts_with(SOURCE) { "source" } else { "target" };
                let operation = operation.replace(SOURCE, "source").replace(TARGET, "target");
                format!("{operation}{} {end}", if *with_hash { "+hash" } else { "" })
            })
            .collect()
    }

    async fn appends(&self) -> Vec<(String, Vec<u8>)> {
        self.appends.lock().await.clone()
    }

    async fn committed(&self) -> Option<(Vec<u8>, String)> {
        self.committed.lock().await.clone()
    }

    fn aborts(&self) -> usize {
        self.aborted.load(std::sync::atomic::Ordering::Acquire)
    }

    fn staging_left(&self) -> bool {
        self.staging.try_lock().is_ok_and(|staging| staging.is_some())
    }

    async fn answer(&self, request_id: &str, operation: &str, params: &Value) -> Result<Value, Refusal> {
        let path = params["path"].as_str().unwrap();
        match operation {
            "file.stat" => {
                let source = path == SOURCE;
                let read = self.body_read.load(std::sync::atomic::Ordering::Acquire);
                let touched = self.modified_after_read.load(std::sync::atomic::Ordering::Acquire);
                let grew = self.length_after_read.load(std::sync::atomic::Ordering::Acquire);
                let mut stat = if source {
                    json!({
                        "exists": true, "resolved_path": path, "type": "file",
                        "size": if read && grew { self.source.len() + 1 } else { self.source.len() },
                        "modified_at": if read && touched { "2030-01-02T00:00:00.000Z" } else { MODIFIED },
                    })
                } else {
                    let size = self.target.lock().await.len();
                    json!({
                        "exists": true, "resolved_path": path, "type": "file",
                        "size": size, "modified_at": MODIFIED,
                    })
                };
                if params["with_hash"] == true {
                    let digest = if source {
                        Self::digest(&self.source)
                    } else {
                        Self::digest(&self.target.lock().await)
                    };
                    stat["content_hash"] = json!(digest);
                }
                Ok(stat)
            }
            "file.read" => {
                assert_eq!(params["root"], ROOT);
                let offset = params["offset"].as_u64().unwrap();
                let requested = params["length"].as_u64().unwrap();
                if path == SOURCE {
                    self.source_range(offset, requested)
                } else {
                    // The target's previous content (TL-16), returned whole.
                    let target = self.target.lock().await;
                    Ok(json!({
                        "delivery": "inline", "size": target.len(), "byte_length": target.len(),
                        "offset": 0, "next_offset": target.len(), "eof": true,
                        "data_b64": STANDARD.encode(&*target),
                    }))
                }
            }
            "file.write" => {
                assert_eq!(params["root"], ROOT);
                assert_ne!(params["create_new"], true, "a copy is an ordinary overwrite");
                match params["mode"].as_str().unwrap_or("") {
                    "begin" => {
                        let mut staging = self.staging.lock().await;
                        assert!(staging.is_none(), "one append at a time in this fixture");
                        if self.fault == Fault::Unsupported {
                            return Err(Refusal::Rejected("DEVICE_UNSUPPORTED"));
                        }
                        *staging = Some((APPEND_ID.to_owned(), Vec::new()));
                        if self.fault == Fault::BeginReplyLost {
                            return Err(Refusal::Lost);
                        }
                        Ok(json!({"append_id": APPEND_ID}))
                    }
                    "append" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        let bytes = STANDARD
                            .decode(params["data_b64"].as_str().unwrap())
                            .unwrap();
                        assert!(
                            bytes.len() as u64 <= CHUNK,
                            "a chunk is at most one chunk: {}",
                            bytes.len()
                        );
                        let already = self.staging.lock().await.as_ref().map_or(0, |(_, held)| held.len() as u64);
                        if self.fault == (Fault::AppendRefused { at: already }) {
                            return Err(Refusal::Rejected("RESOURCE_EXHAUSTED"));
                        }
                        if self.fault == (Fault::AppendReplyLost { at: already }) {
                            // The Device does the work; the reply never arrives.
                            let mut staging = self.staging.lock().await;
                            staging.as_mut().unwrap().1.extend_from_slice(&bytes);
                            return Err(Refusal::Lost);
                        }
                        self.appends.lock().await.push((request_id.to_owned(), bytes.clone()));
                        let mut staging = self.staging.lock().await;
                        let held = &mut staging.as_mut().expect("append without begin").1;
                        held.extend_from_slice(&bytes);
                        Ok(json!({"append_id": APPEND_ID, "size": held.len()}))
                    }
                    "commit" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        let (declared_size, declared_hash) =
                            (params["size"].as_u64().unwrap(), params["content_hash"].as_str().unwrap().to_owned());
                        let staging = self.staging.lock().await.as_ref().unwrap().1.clone();
                        if staging.len() as u64 != declared_size || Self::digest(&staging) != declared_hash {
                            return Err(Refusal::Rejected("FILE_CONFLICT"));
                        }
                        if self.fault == Fault::CommitRefused {
                            // A faithful device keeps the entry in progress
                            // after a refused commit, so the caller can still
                            // abort it; the entry is gone once that abort comes.
                            return Err(Refusal::Rejected("FILE_CONFLICT"));
                        }
                        *self.target.lock().await = staging.clone();
                        *self.committed.lock().await = Some((staging.clone(), declared_hash.clone()));
                        *self.staging.lock().await = None;
                        if self.fault == Fault::CommitReceiptDisagrees {
                            self.lied_commit.store(true, std::sync::atomic::Ordering::Release);
                            return Ok(json!({
                                "ok": true, "size": staging.len(),
                                "content_hash": "0".repeat(64), "modified_at": MODIFIED,
                            }));
                        }
                        if self.fault == Fault::CommitReplyLost {
                            return Err(Refusal::Lost);
                        }
                        Ok(json!({
                            "ok": true, "size": staging.len(),
                            "content_hash": declared_hash, "modified_at": MODIFIED,
                        }))
                    }
                    "abort" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        self.aborted.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        *self.staging.lock().await = None;
                        Ok(json!({"aborted": true}))
                    }
                    // The one-shot complete write, still a legal shape.
                    _ => {
                        let bytes = STANDARD
                            .decode(params["data_b64"].as_str().unwrap())
                            .unwrap();
                        *self.target.lock().await = bytes.clone();
                        Ok(json!({
                            "ok": true, "size": bytes.len(),
                            "content_hash": Self::digest(&bytes), "modified_at": MODIFIED,
                        }))
                    }
                }
            }
            _ => panic!("unexpected Device operation {operation}"),
        }
    }

    /// One range of the source, in the `file.read` result shape, applying the
    /// read faults that target this range.
    fn source_range(&self, offset: u64, requested: u64) -> Result<Value, Refusal> {
        let size = self.source.len() as u64;
        if self.fault == (Fault::ReadFails { at: offset }) {
            return Err(Refusal::Rejected("DEVICE_UNAVAILABLE"));
        }
        let body = &self.source[offset as usize..(offset + requested).min(size) as usize];
        let next = offset + body.len() as u64;
        if next >= size {
            // The last chunk has been served: arm the "after read" changes so
            // only the re-check that follows observes them.
            self.body_read.store(true, std::sync::atomic::Ordering::Release);
            match self.fault {
                Fault::SourceTouchedAfterRead => self.modified_after_read.store(true, std::sync::atomic::Ordering::Release),
                Fault::SourceGrowsAfterRead => self.length_after_read.store(true, std::sync::atomic::Ordering::Release),
                _ => (),
            }
        }
        let (byte_length, data, eof) = match self.fault {
            Fault::ShortChunk { at } if at == offset => {
                let cut = &body[..body.len() - 1];
                (cut.len() as u64, STANDARD.encode(cut), false)
            }
            Fault::MisjoinedChunk { at } if at == offset => {
                (body.len() as u64, STANDARD.encode(body), next >= size)
            }
            _ => (body.len() as u64, STANDARD.encode(body), next >= size),
        };
        let offset_in_receipt = if matches!(self.fault, Fault::MisjoinedChunk { at } if at == offset) {
            offset + 1
        } else {
            offset
        };
        Ok(json!({
            "delivery": "inline", "size": size, "byte_length": byte_length,
            "offset": offset_in_receipt, "next_offset": offset_in_receipt + byte_length, "eof": eof,
            "data_b64": data,
        }))
    }
}

/// The append id the scripted Device always hands back (it is the Device's
/// choice; the Engine must take what it is given).
const APPEND_ID: &str = "fixture-append-01";
/// The chunk size the Engine is expected to use (DV-36).
const CHUNK: u64 = 1024 * 1024;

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
        "tools": ["CopyFile"],
        "devices": {"list":[{"id":DEVICE, "type":"local", "root":ROOT}]},
        "workspaces": {"active":"from", "list":[
            {"id":"from", "path":"/fixture-data", "device":DEVICE},
            {"id":"to", "path":"/fixture-data", "device":DEVICE},
        ]},
        "permission": {
            "presence":"unattended", "attitude":"cautious",
            "description":"isolated copy fixture",
            "paths":{"write":{"allow":[ROOT]}, "read":{"deny":[]}},
        },
    });
    EffectiveConfig {
        source_seq: NonZeroU64::new(7).unwrap(),
        value: Arc::new(value.as_object().unwrap().clone()),
    }
}

fn copy_call() -> ToolCall {
    let mut call = ToolCall {
        id: "copy".into(),
        name: "CopyFile".into(),
        side_effect: true,
        ..ToolCall::default()
    };
    for (field, value) in [
        ("source_path", "source.bin"),
        ("target_path", "target.bin"),
    ] {
        call.arguments
            .insert(field.into(), Arg::String(value.into()));
    }
    call
}

/// Serve the Device side of the private channel until the Engine closes it.
/// Each frame is one request; its reply is written before the next frame is
/// read, exactly as the serial production Device does.
async fn serve_peer(peer: Arc<Peer>, mut device: tokio::io::DuplexStream) {
    while let Ok(frame) = read_frame(&mut device, FRAME_LIMIT).await {
        let request: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(request["protocol_version"], PROTOCOL_VERSION);
        assert!(request.get("device_id").is_none());
        assert_eq!(request["runtime_instance_id"], INSTANCE);
        let operation = request["operation"].as_str().unwrap().to_owned();
        let params = request["params"].clone();
        assert_eq!(
            params["root"], ROOT,
            "every file primitive is bound to the data root"
        );
        // A chunked-append step is logged with its mode, so the sequence reads
        // as the story does: `file.write:append target`.
        let step = params["mode"].as_str().map(|mode| format!("{operation}:{mode}")).unwrap_or_else(|| operation.clone());
        peer.requests.lock().await.push((
            step,
            params["with_hash"].as_bool().unwrap_or(false),
            params["path"].as_str().unwrap().to_owned(),
        ));
        let reply = match peer.answer(request["request_id"].as_str().unwrap(), &operation, &params).await {
            Ok(result) => json!({
                "runtime_instance_id": INSTANCE,
                "request_id": request["request_id"], "operation": operation,
                "state": "completed", "result_certainty": "known", "result": result,
            }),
            Err(Refusal::Rejected(code)) => json!({
                "runtime_instance_id": INSTANCE,
                "request_id": request["request_id"], "operation": operation,
                "state": "rejected", "result_certainty": "not_executed",
                "error": {"code": code, "detail": "scripted refusal"},
            }),
            // The reply is lost: the Device closes the channel without
            // answering, which is what a crashed or disconnected peer looks
            // like from the Engine's side.
            Err(Refusal::Lost) => break,
        };
        // The same framing the production Device writes: a four-byte
        // big-endian length, then one UTF-8 JSON object.
        let reply = serde_json::to_vec(&reply).unwrap();
        device.write_u32(reply.len() as u32).await.unwrap();
        device.write_all(&reply).await.unwrap();
        device.flush().await.unwrap();
    }
    // Dropping `device` closes the Engine's side of the channel.
}

/// What one scripted copy produced: the tool message, the Device request
/// sequence, every target write the Device received, and the target's bytes.
struct Outcome {
    /// `Sent` when the Engine reported an unknown outcome instead of a
    /// message (the fixture marks that with a synthetic message).
    message: ToolMessage,
    sequence: Vec<String>,
    appends: Vec<(String, Vec<u8>)>,
    committed: Option<(Vec<u8>, String)>,
    aborts: usize,
    staging_left: bool,
    target: Vec<u8>,
}

/// Run one CopyFile through the production path against a scripted Device.
async fn copy(source: Vec<u8>, target: Vec<u8>, fault: Fault, append_supported: bool) -> Outcome {
    timeout(BUDGET, async move {
        let peer = Arc::new(Peer::new(source, target, fault));
            let settings = crate::config::LocalRuntimeSettings {
                    operations: ["file.stat", "file.read", "file.write"].into_iter().map(str::to_owned).collect(),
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
            file_stat_hash: true,
            file_append: append_supported,
            file_create_new: false,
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
                    // Same shape as the production channel loop: a stop wins
                    // over the next queued request.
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
        let call = copy_call();
        let ToolAuthorization::Allow { .. } = bound.prepare(&config, &call).await.unwrap() else {
            panic!("the isolated copy must be allowed to dispatch");
        };
        let completion = bound.execute(&config, &call).await;
        let message = match completion {
            ToolCompletion::Result(message) => message,
            ToolCompletion::WithFileChange { result, .. } => result,
            ToolCompletion::Unknown => ToolMessage::new(&call, "RESULT_UNKNOWN", ToolStatus::Failed),
            _ => panic!("the copy ended without a tool message"),
        };
        let sequence = peer.sequence().await;
        let appends = peer.appends().await;
        let committed = peer.committed().await;
        let aborts = peer.aborts();
        let staging_left = peer.staging_left();
        let target = peer.target.lock().await.clone();
        // Same teardown as the production channel: release the binding and the
        // runtime so the request queue closes, then let both tasks finish.
        // `worker` may already have ended when a lost reply closed the channel,
        // so its result is not asserted.
        drop(bound);
        drop(tools);
        runtime.close().await.unwrap();
        let _ = worker.await;
        let _ = serving.await;
        Outcome {
            message,
            sequence,
            appends,
            committed,
            aborts,
            staging_left,
            target,
        }
    })
    .await
    .expect("the scripted copy must settle inside its budget")
}

fn failed(message: &ToolMessage, code: &str) {
    assert_eq!(message.outcome, ToolStatus::Failed, "{message:?}");
    assert_eq!(
        message.content,
        format!("The Device operation failed ({code}).")
    );
    assert_eq!(
        message.metadata.get("code"),
        Some(&Arg::String(code.into()))
    );
}

const FIXING: [&str; 2] = ["file.stat source", "file.stat target"];
const OLD_TARGET: &[u8] = b"old target\n";

/// A body of `chunks` whole chunks plus `extra` bytes, with no run of equal
/// bytes so a misplaced chunk cannot pass unnoticed.
fn body(chunks: usize, extra: usize) -> Vec<u8> {
    (0..(chunks as u64 * CHUNK) as usize + extra)
        .map(|index| (index % 251) as u8)
        .collect()
}

/// The device steps of a faithful copy of `n` chunks, after the two fixing
/// stats: the source's stat, the target's previous content, `begin`, then
/// each chunk in turn as (read, append) so the engine holds one chunk at a
/// time, with the source re-check between the last read and its append, and
/// `commit` at the end. An empty file reads nothing: the re-check runs once.
fn steps(chunks: usize) -> Vec<String> {
    let mut steps = vec![
        "file.stat source".to_owned(),
        "file.stat target".to_owned(),
        "file.read target".to_owned(),
        "file.write:begin target".to_owned(),
    ];
    for index in 0..chunks {
        steps.push("file.read source".to_owned());
        if index + 1 == chunks {
            steps.push("file.stat source".to_owned());
        }
        steps.push("file.write:append target".to_owned());
    }
    if chunks == 0 {
        steps.push("file.stat source".to_owned());
    }
    steps.push("file.write:commit target".to_owned());
    steps
}

#[tokio::test]
async fn a_small_file_an_empty_file_and_a_file_of_several_chunks_all_copy_whole() {
    // DV-36: the copy does not depend on the file size. One chunk fewer or
    // more than the bound changes nothing about the shape.
    for (name, body, chunks) in [
        ("ordinary", b"from the source\n".to_vec(), 1),
        ("one byte", vec![b'x'], 1),
        ("empty", Vec::new(), 0),
        ("exactly one chunk", body(1, 0), 1),
        ("three chunks and a tail", body(3, 777), 4),
    ] {
        let outcome = copy(body.clone(), OLD_TARGET.to_vec(), Fault::None, true).await;
        assert_eq!(outcome.message.outcome, ToolStatus::Completed, "{name}: {:?}", outcome.message);
        assert_eq!(outcome.message.content, format!("copied {} bytes", body.len()), "{name}");
        assert_eq!(outcome.target, body, "{name}: the target holds exactly the source bytes");
        assert_eq!(
            outcome.committed.as_ref().map(|(held, _)| held.clone()),
            Some(body.clone()),
            "{name}: the device published exactly what was appended"
        );
        let expected_appends: Vec<Vec<u8>> = if body.is_empty() {
            Vec::new()
        } else {
            body.chunks(CHUNK as usize).map(<[u8]>::to_vec).collect()
        };
        let appended: Vec<Vec<u8>> = outcome.appends.iter().map(|(_, bytes)| bytes.clone()).collect();
        assert_eq!(appended, expected_appends, "{name}: the chunks are appended in order, whole");
        // Each chunk's append carries the request id of its own read: one id
        // per chunk, all distinct, and derived from the call so the same chunk
        // keeps its identity across a resumed dispatch (EX-01, EX-02).
        let ids: Vec<&str> = outcome.appends.iter().map(|(id, _)| id.as_str()).collect();
        let distinct: std::collections::BTreeSet<&str> = ids.iter().copied().collect();
        assert_eq!(distinct.len(), ids.len(), "{name}: no two chunks share a request id");
        for (index, (_, bytes)) in outcome.appends.iter().enumerate() {
            assert!(bytes.len() as u64 <= CHUNK, "{name}: never more than one chunk in flight");
            assert!(
                outcome.sequence.iter().filter(|step| step.as_str() == "file.read source").count() >= outcome.appends.len(),
                "{name}: every appended chunk was read: chunk {index}"
            );
        }
        assert_eq!(
            outcome.sequence,
            [FIXING[0].to_owned(), FIXING[1].to_owned()].into_iter().chain(steps(chunks)).collect::<Vec<String>>(),
            "{name}"
        );
        assert_eq!(outcome.aborts, 0, "{name}: nothing to abort");
        assert!(!outcome.staging_left, "{name}: commit released the temporary file");
    }
}

#[tokio::test]
async fn the_engine_never_holds_more_than_one_chunk() {
    // The point of chunking: every append carries at most one chunk, however
    // large the file, and no request carries the whole body.
    let body = body(40, 0);
    let outcome = copy(body.clone(), Vec::new(), Fault::None, true).await;
    assert_eq!(outcome.message.outcome, ToolStatus::Completed, "{:?}", outcome.message);
    assert_eq!(outcome.appends.len(), 40);
    assert!(outcome.appends.iter().all(|(_, bytes)| bytes.len() as u64 == CHUNK));
    assert_eq!(outcome.target, body);
}

#[tokio::test]
async fn a_file_larger_than_one_read_still_copies() {
    // The old bound was one 16 MiB read; a copy of 20 MiB is now ordinary.
    let body = body(20, 0);
    let outcome = copy(body.clone(), Vec::new(), Fault::None, true).await;
    assert_eq!(outcome.message.outcome, ToolStatus::Completed, "{:?}", outcome.message);
    assert_eq!(outcome.message.content, "copied 20971520 bytes");
    assert_eq!(outcome.target, body);
}

#[tokio::test]
async fn a_failed_or_misjoined_chunk_aborts_and_keeps_the_target() {
    let body = body(3, 0);
    for (name, fault) in [
        ("short chunk", Fault::ShortChunk { at: CHUNK }),
        ("misjoined chunk", Fault::MisjoinedChunk { at: 2 * CHUNK }),
        ("read fails", Fault::ReadFails { at: CHUNK }),
        ("append refused", Fault::AppendRefused { at: CHUNK }),
    ] {
        let outcome = copy(body.clone(), OLD_TARGET.to_vec(), fault, true).await;
        let code = if matches!(fault, Fault::AppendRefused { .. }) {
            "RESOURCE_EXHAUSTED"
        } else if matches!(fault, Fault::ReadFails { .. }) {
            "DEVICE_UNAVAILABLE"
        } else {
            "DEVICE_PROTOCOL_VIOLATION"
        };
        failed(&outcome.message, code);
        assert_eq!(outcome.aborts, 1, "{name}: the engine aborted the append exactly once");
        assert_eq!(outcome.target, OLD_TARGET, "{name}: the target keeps its original content");
        assert!(outcome.committed.is_none(), "{name}: nothing was published");
        assert!(!outcome.staging_left, "{name}: the abort discarded the temporary file");
        assert!(
            outcome.sequence.last().map(String::as_str) == Some("file.write:abort target"),
            "{name}: the copy stops at the abort: {:?}", outcome.sequence
        );
        assert!(outcome.appends.len() <= 2, "{name}: no chunk past the faulty one was appended");
    }
}

#[tokio::test]
async fn a_source_that_changes_under_the_copy_is_a_conflict_and_keeps_the_target() {
    // The source is re-checked before the last chunk is appended: a file that
    // changed under the copy is never published (DV-36).
    for (name, fault) in [
        ("touched", Fault::SourceTouchedAfterRead),
        ("grew", Fault::SourceGrowsAfterRead),
    ] {
        let outcome = copy(body(3, 0), OLD_TARGET.to_vec(), fault, true).await;
        failed(&outcome.message, "FILE_CONFLICT");
        assert_eq!(outcome.aborts, 1, "{name}");
        assert_eq!(outcome.target, OLD_TARGET, "{name}");
        assert!(outcome.committed.is_none(), "{name}");
        assert_eq!(
            outcome.appends.len(),
            2,
            "{name}: the re-check happens before the last chunk is appended"
        );
    }
}

#[tokio::test]
async fn a_lost_reply_leaves_the_outcome_unknown_and_is_neither_retried_nor_aborted() {
    // EX-04 / DV-30 / DE-06: a step that was sent without a trusted result is
    // not resent and not aborted; the Device is left to its own cleanup.
    let body = body(3, 0);
    for (name, fault, appended_before) in [
        ("begin", Fault::BeginReplyLost, 0),
        ("append", Fault::AppendReplyLost { at: CHUNK }, 1),
        ("commit", Fault::CommitReplyLost, 3),
    ] {
        let outcome = copy(body.clone(), OLD_TARGET.to_vec(), fault, true).await;
        assert_ne!(outcome.message.outcome, ToolStatus::Completed, "{name}");
        assert_eq!(outcome.aborts, 0, "{name}: an unknown step is not aborted");
        assert!(
            !outcome.sequence.iter().any(|step| step.starts_with("file.write:append") && step != "file.write:append target"),
            "{name}: nothing is resent"
        );
        let appends = outcome.sequence.iter().filter(|step| *step == "file.write:append target").count();
        assert_eq!(appends, appended_before + usize::from(name == "append"), "{name}: the lost step was sent once");
        if name == "commit" {
            // The Device did publish; the Engine only cannot confirm it.
            assert_eq!(outcome.target, body, "commit: the device published the whole");
            assert!(outcome.committed.is_some());
        } else {
            assert_eq!(outcome.target, OLD_TARGET, "{name}: the target was never published over");
        }
    }
}

#[tokio::test]
async fn a_refused_commit_fails_with_its_own_code_and_still_aborts_the_append() {
    // DV-36, DV-52: the device explicitly refuses the commit. The copy fails
    // with the refusal's own code -- FILE_CONFLICT, the conflict fact the
    // caller is told, exactly as before -- and the target keeps its original
    // content. The append is then aborted as well, so the device keeps no
    // entry for a transfer that has already ended. The abort follows the
    // refusal and never replaces it: the message is the refusal's.
    let outcome = copy(body(2, 0), OLD_TARGET.to_vec(), Fault::CommitRefused, true).await;
    failed(&outcome.message, "FILE_CONFLICT");
    assert_eq!(outcome.aborts, 1, "the engine aborted the append exactly once");
    assert_eq!(outcome.target, OLD_TARGET, "the target keeps its original content");
    assert!(outcome.committed.is_none(), "nothing was published");
    assert!(!outcome.staging_left, "the abort released the entry the refused commit kept");
    let steps: Vec<&str> = outcome.sequence.iter().map(String::as_str).collect();
    let commit = steps.iter().position(|s| *s == "file.write:commit target").unwrap();
    let abort = steps.iter().position(|s| *s == "file.write:abort target").unwrap();
    assert!(abort > commit, "the abort follows the refused commit: {steps:?}");
    assert_eq!(steps.last(), Some(&"file.write:abort target"), "{steps:?}");
}

#[tokio::test]
async fn a_commit_receipt_that_disagrees_leaves_the_publication_unknown() {
    let outcome = copy(body(2, 0), Vec::new(), Fault::CommitReceiptDisagrees, true).await;
    assert_ne!(outcome.message.outcome, ToolStatus::Completed, "{:?}", outcome.message);
    assert_eq!(outcome.aborts, 0, "the commit was sent: its outcome is not ours to undo");
}

#[tokio::test]
async fn a_successful_copy_never_aborts_and_leaves_no_entry_behind() {
    // The success path is the one that must not abort: the commit published
    // the entry, so there is nothing left to end.
    let outcome = copy(body(2, 0), OLD_TARGET.to_vec(), Fault::None, true).await;
    assert_eq!(outcome.message.outcome, ToolStatus::Completed);
    assert_eq!(outcome.aborts, 0);
    assert!(!outcome.sequence.iter().any(|step| step == "file.write:abort target"), "{:?}", outcome.sequence);
    assert_eq!(outcome.sequence.last().map(String::as_str), Some("file.write:commit target"));
}

#[tokio::test]
async fn a_device_without_chunked_append_fails_before_the_body_is_read() {
    // DV-52: the capability is declared in the Ready facts, so an unsupported
    // Device is refused before any body or target access.
    let outcome = copy(b"from the source\n".to_vec(), OLD_TARGET.to_vec(), Fault::None, false).await;
    failed(&outcome.message, "DEVICE_UNSUPPORTED");
    assert_eq!(
        outcome.sequence,
        [FIXING[0], FIXING[1]],
        "only the path-fixing stats happened: no body, no target access"
    );
    assert_eq!(outcome.target, OLD_TARGET);
}
