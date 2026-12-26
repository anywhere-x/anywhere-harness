//! DV-36: CopyFile verifies one bounded, complete source snapshot before the
//! single atomic target write. The Engine side is the production path
//! (`DeviceTools::prepare` / `execute` -> `copy_end` -> `copy_between` -> the
//! `LocalDevice` bindings and the private frame protocol); only the Device peer
//! at the other end of the channel is scripted, so its `file.read` receipt can
//! be made to disagree with its own `file.stat`.
//!
//! @scenario copy-file-transfer-bounds@6b0b8a192a78dcba
//! @proves DV-36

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

/// How the scripted Device answers the one bounded `file.read` of the source.
#[derive(Clone, Copy, PartialEq)]
enum ReadReceipt {
    /// The faithful receipt: the whole file, its real total size, EOF reached.
    Faithful,
    /// The body is the whole source, but the handle says a byte still follows.
    NotAtEof,
    /// Fewer bytes than the stat declared, while still claiming EOF.
    ShortBody,
    /// The declared byte count, but a body whose SHA-256 is not the stat digest.
    WrongDigest,
    /// The same bytes and self-consistent, but the handle's declared total
    /// length is smaller than the stat size.
    HandleSmaller,
    /// The same bytes, with EOF claimed, but the handle's declared total is
    /// larger than the stat size.
    HandleLarger,
}

/// What the scripted Device reports, and what it did. It owns the two files it
/// reports, records every admitted request in arrival order, and answers over
/// the same framed protocol the production `LocalRuntime` speaks.
struct Peer {
    requests: Mutex<Vec<(String, bool, String)>>,
    writes: Mutex<Vec<(String, Vec<u8>)>>,
    source: Vec<u8>,
    target: Mutex<Vec<u8>>,
    read: ReadReceipt,
    /// The digest the hashed source stat reports once the body has been read.
    after_read: Mutex<Option<String>>,
    /// Set when the source body has been served: from then on a hashed source
    /// stat reports `after_read` instead of the real digest.
    body_read: std::sync::atomic::AtomicBool,
}

impl Peer {
    fn new(source: Vec<u8>, target: Vec<u8>, read: ReadReceipt) -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
            source,
            target: Mutex::new(target),
            read,
            after_read: Mutex::new(None),
            body_read: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    /// The request log with the per-request path reduced to the file's role,
    /// so a sequence reads as the story does.
    async fn sequence(&self) -> Vec<String> {
        self.requests
            .lock()
            .await
            .iter()
            .map(|(operation, with_hash, path)| {
                let end = if path == SOURCE { "source" } else { "target" };
                format!("{operation}{} {end}", if *with_hash { "+hash" } else { "" })
            })
            .collect()
    }

    async fn writes(&self) -> Vec<(String, Vec<u8>)> {
        self.writes.lock().await.clone()
    }

    async fn answer(&self, operation: &str, params: &Value) -> Value {
        let path = params["path"].as_str().unwrap();
        match operation {
            "file.stat" => {
                let source = path == SOURCE;
                let mut stat = if source {
                    json!({
                        "exists": true, "resolved_path": path, "type": "file",
                        "size": self.source.len(), "modified_at": MODIFIED,
                    })
                } else {
                    let size = self.target.lock().await.len();
                    json!({
                        "exists": true, "resolved_path": path, "type": "file",
                        "size": size, "modified_at": MODIFIED,
                    })
                };
                if params["with_hash"] == true {
                    let digest =
                        if source && self.body_read.load(std::sync::atomic::Ordering::Acquire) {
                            self.after_read
                                .lock()
                                .await
                                .clone()
                                .unwrap_or_else(|| Self::digest(&self.source))
                        } else if source {
                            Self::digest(&self.source)
                        } else {
                            Self::digest(&self.target.lock().await)
                        };
                    stat["content_hash"] = json!(digest);
                }
                stat
            }
            "file.read" => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["offset"], 0, "a copy reads from offset 0");
                let requested = params["length"].as_u64().unwrap();
                if path == SOURCE {
                    self.body_read
                        .store(true, std::sync::atomic::Ordering::Release);
                    self.source_receipt(requested)
                } else {
                    // The target's previous content (TL-16), returned whole.
                    let target = self.target.lock().await;
                    json!({
                        "delivery": "inline", "size": target.len(), "byte_length": target.len(),
                        "offset": 0, "next_offset": target.len(), "eof": true,
                        "data_b64": STANDARD.encode(&*target),
                    })
                }
            }
            "file.write" => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(
                    params["create_new"], false,
                    "a copy is an ordinary overwrite"
                );
                let bytes = STANDARD
                    .decode(params["data_b64"].as_str().unwrap())
                    .unwrap();
                self.writes
                    .lock()
                    .await
                    .push((path.to_owned(), bytes.clone()));
                *self.target.lock().await = bytes.clone();
                json!({
                    "ok": true, "size": bytes.len(),
                    "content_hash": Self::digest(&bytes), "modified_at": MODIFIED,
                })
            }
            _ => panic!("unexpected Device operation {operation}"),
        }
    }

    fn source_receipt(&self, requested: u64) -> Value {
        let size = self.source.len() as u64;
        assert!(
            requested >= size.max(1),
            "the one bounded read must be able to reach the whole declared file"
        );
        let b64 = |bytes: &[u8]| STANDARD.encode(bytes);
        let receipt = |size: u64, byte_length: u64, eof: bool, data: String| {
            json!({
                "delivery": "inline", "size": size, "byte_length": byte_length,
                "offset": 0, "next_offset": byte_length, "eof": eof, "data_b64": data,
            })
        };
        // Every receipt is self-consistent as a read receipt: `eof` agrees with
        // `next_offset >= size`, and `next_offset == byte_length`.
        match self.read {
            ReadReceipt::Faithful => receipt(size, size, true, b64(&self.source)),
            ReadReceipt::NotAtEof => receipt(size + 1, size, false, b64(&self.source)),
            ReadReceipt::ShortBody => {
                assert!(size > 0, "a short body needs a non-empty source");
                let body = &self.source[..size as usize - 1];
                receipt(body.len() as u64, body.len() as u64, true, b64(body))
            }
            ReadReceipt::WrongDigest => {
                let mut body = self.source.clone();
                body[0] ^= 0xff;
                receipt(size, size, true, b64(&body))
            }
            ReadReceipt::HandleSmaller => {
                assert!(size > 0, "a smaller handle needs a non-empty source");
                receipt(size - 1, size, true, b64(&self.source))
            }
            ReadReceipt::HandleLarger => receipt(size + 1, size, true, b64(&self.source)),
        }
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
        peer.requests.lock().await.push((
            operation.clone(),
            params["with_hash"].as_bool().unwrap_or(false),
            params["path"].as_str().unwrap().to_owned(),
        ));
        let result = peer.answer(&operation, &params).await;
        let reply = json!({
            "runtime_instance_id": INSTANCE,
            "request_id": request["request_id"], "operation": operation,
            "state": "completed", "result_certainty": "known", "result": result,
        });
        // The same framing the production Device writes: a four-byte
        // big-endian length, then one UTF-8 JSON object.
        let reply = serde_json::to_vec(&reply).unwrap();
        device.write_u32(reply.len() as u32).await.unwrap();
        device.write_all(&reply).await.unwrap();
        device.flush().await.unwrap();
    }
}

/// What one scripted copy produced: the tool message, the Device request
/// sequence, every target write the Device received, and the target's bytes.
struct Outcome {
    message: ToolMessage,
    sequence: Vec<String>,
    writes: Vec<(String, Vec<u8>)>,
    target: Vec<u8>,
}

/// Run one CopyFile through the production path against a scripted Device.
async fn copy(source: Vec<u8>, target: Vec<u8>, read: ReadReceipt, stat_hash: bool) -> Outcome {
    copy_then(source, target, read, stat_hash, || None).await
}

/// `digest_after_read` is the digest the scripted Device's hashed source stat
/// reports once the body has been read; `None` keeps reporting the real one.
async fn copy_then(
    source: Vec<u8>,
    target: Vec<u8>,
    read: ReadReceipt,
    stat_hash: bool,
    digest_after_read: impl FnOnce() -> Option<String>,
) -> Outcome {
    timeout(BUDGET, async move {
        let peer = Arc::new(Peer::new(source, target, read));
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
            file_stat_hash: stat_hash,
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
        // Armed after the fixing stats and before any body is read, so only
        // the re-check that follows the read observes the changed digest.
        *peer.after_read.lock().await = digest_after_read();
        let completion = bound.execute(&config, &call).await;
        let message = match completion {
            ToolCompletion::Result(message) => message,
            ToolCompletion::WithFileChange { result, .. } => result,
            _ => panic!("the copy ended without a tool message"),
        };
        let sequence = peer.sequence().await;
        let writes = peer.writes().await;
        let target = peer.target.lock().await.clone();
        drop(bound);
        drop(tools);
        runtime.close().await.unwrap();
        worker.await.unwrap();
        serving.await.unwrap();
        Outcome {
            message,
            sequence,
            writes,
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

#[tokio::test]
async fn a_small_file_and_an_empty_file_copy_whole_after_full_verification() {
    for (name, body) in [
        ("ordinary", b"from the source\n".to_vec()),
        ("empty", Vec::new()),
    ] {
        let outcome = copy(
            body.clone(),
            OLD_TARGET.to_vec(),
            ReadReceipt::Faithful,
            true,
        )
        .await;
        assert_eq!(
            outcome.message.outcome,
            ToolStatus::Completed,
            "{name}: {:?}",
            outcome.message
        );
        assert_eq!(
            outcome.message.content,
            format!("copied {} bytes", body.len()),
            "{name}"
        );
        assert_eq!(
            outcome.target, body,
            "{name}: the target holds exactly the source bytes"
        );
        assert_eq!(
            outcome.writes,
            vec![(TARGET.to_owned(), body)],
            "{name}: exactly one complete write to the fixed target"
        );
        assert_eq!(
            outcome.sequence,
            [
                // prepare: both ends are fixed by the Device's declared paths
                FIXING[0],
                FIXING[1],
                // execute: the source is pinned by a hashed stat before any body
                "file.stat+hash source",
                "file.read source",
                // the source is re-checked after the read
                "file.stat+hash source",
                // the target's previous content (TL-16), then the one write
                "file.stat target",
                "file.read target",
                "file.write target",
            ],
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_source_over_16_mib_is_refused_before_its_body_or_the_target_is_touched() {
    // One byte over the bound is refused by the stat size alone.
    let over = vec![b'x'; 16 * 1024 * 1024 + 1];
    let outcome = copy(over, OLD_TARGET.to_vec(), ReadReceipt::Faithful, true).await;
    failed(&outcome.message, "RESOURCE_EXHAUSTED");
    assert_eq!(
        outcome.sequence,
        [FIXING[0], FIXING[1], "file.stat+hash source"],
        "only the fixing stats and the size-checking hashed stat happened"
    );
    assert!(outcome.writes.is_empty(), "the target was not written");
    assert_eq!(
        outcome.target, OLD_TARGET,
        "the target keeps its original content"
    );
}

#[tokio::test]
async fn exactly_16_mib_is_still_inside_the_bound() {
    let edge: Vec<u8> = (0..16 * 1024 * 1024)
        .map(|index| (index % 251) as u8)
        .collect();
    let outcome = copy(edge.clone(), Vec::new(), ReadReceipt::Faithful, true).await;
    assert_eq!(
        outcome.message.outcome,
        ToolStatus::Completed,
        "{:?}",
        outcome.message
    );
    assert_eq!(outcome.message.content, "copied 16777216 bytes");
    assert_eq!(outcome.writes.len(), 1);
    assert!(
        outcome.writes[0].1 == edge,
        "the whole 16 MiB arrived in one write"
    );
    assert!(outcome.target == edge);
}

#[tokio::test]
async fn a_source_device_without_stat_digest_support_is_unsupported_and_untouched() {
    // The Device declares no `file.stat` digest support in its Ready facts.
    let outcome = copy(
        b"from the source\n".to_vec(),
        OLD_TARGET.to_vec(),
        ReadReceipt::Faithful,
        false,
    )
    .await;
    failed(&outcome.message, "DEVICE_UNSUPPORTED");
    assert_eq!(
        outcome.sequence,
        [FIXING[0], FIXING[1]],
        "only the path-fixing stats happened: no hashed stat, no body, no target access"
    );
    assert!(outcome.writes.is_empty());
    assert_eq!(outcome.target, OLD_TARGET);
}

#[tokio::test]
async fn a_read_that_does_not_match_the_stat_fails_and_keeps_the_target() {
    // Every receipt is self-consistent as a read receipt; each one disagrees
    // with the source's own hashed stat in exactly one way.
    let source = b"from the source\n".to_vec();
    for (name, read) in [
        ("not at EOF", ReadReceipt::NotAtEof),
        ("short body", ReadReceipt::ShortBody),
        ("wrong digest", ReadReceipt::WrongDigest),
        (
            "handle total smaller than the stat",
            ReadReceipt::HandleSmaller,
        ),
        (
            "handle total larger than the stat",
            ReadReceipt::HandleLarger,
        ),
    ] {
        let outcome = copy(source.clone(), OLD_TARGET.to_vec(), read, true).await;
        failed(&outcome.message, "DEVICE_PROTOCOL_VIOLATION");
        assert_eq!(outcome.message.tool_call_id, "copy", "{name}");
        assert_eq!(
            outcome.sequence,
            [
                FIXING[0],
                FIXING[1],
                "file.stat+hash source",
                "file.read source"
            ],
            "{name}: the copy stops right after the unverifiable read"
        );
        assert!(outcome.writes.is_empty(), "{name}: nothing was written");
        assert_eq!(
            outcome.target, OLD_TARGET,
            "{name}: the target keeps its original content"
        );
    }
}

#[tokio::test]
async fn a_source_that_changes_after_the_read_is_a_conflict_and_keeps_the_target() {
    // The read is faithful, but the re-check finds a different digest: the
    // snapshot is no longer what was verified, so nothing is published.
    let outcome = copy_then(
        b"from the source\n".to_vec(),
        OLD_TARGET.to_vec(),
        ReadReceipt::Faithful,
        true,
        || Some("0".repeat(64)),
    )
    .await;
    failed(&outcome.message, "FILE_CONFLICT");
    assert_eq!(
        outcome.sequence,
        [
            FIXING[0],
            FIXING[1],
            "file.stat+hash source",
            "file.read source",
            "file.stat+hash source",
        ],
        "the copy stops at the re-check, before the target is touched"
    );
    assert!(outcome.writes.is_empty());
    assert_eq!(outcome.target, OLD_TARGET);
}
