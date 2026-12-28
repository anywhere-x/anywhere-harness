//! DV-52: a Skill package lands on the Local binding by chunked append, over
//! the Engine's framed local channel against an isolated in-memory Device
//! peer. The Engine side is the production path (`LocalDevice::asset_step`
//! through `skill::sync_chunked`); only the Device peer is scripted, so the
//! request sequence, the per-chunk byte cap and the two authorisation axes
//! can be read off what actually crossed the pipe.
//!
// @proves DV-52

use std::sync::Mutex as StdMutex;

use tokio::io::{duplex, split};

use crate::device_endpoint::{Certainty, DispatchStage};

use super::super::{
    DeviceError, DevicePrincipal, FileBinding, Scope,
    skill::{ASSET_CHUNK_BYTES, AssetEnd, AssetTarget, AssetUse, TransferFailure, TransferIds, sync_chunked},
};
use super::*;

const FIXTURE_FRAME_LIMIT: usize = 32 * 1024 * 1024;
/// The Device's write cap. One chunk must fit inside it and the whole
/// package must not, which is what makes the transfer chunked at all.
const WRITE_CAP: usize = 1024 * 1024;
const ROOT: &str = "/fixture-data";
const SOURCE: &str = "/fixture-source/demo";
const SKILL: &str = "/fixture-source/demo";
const COPY: &str = "/fixture-data/assets/skills/demo/v-default";
const ASSET_PATH: &str = "assets/skills/demo/v-default";
const INSTANCE: &str = "runtime-fixture";
const TIME: &str = "2030-01-01T00:00:00.000Z";

/// A `directory-v1` archive of `n` reference files of one chunk each, so the
/// package is several chunks long.
fn archive(chunks: usize) -> Vec<u8> {
    let mut bytes = b"DIRV\x01".to_vec();
    let entry = |bytes: &mut Vec<u8>, path: &str, execute: u16, content: &[u8]| {
        bytes.push(1);
        bytes.extend_from_slice(&execute.to_le_bytes());
        bytes.extend_from_slice(&(path.len() as u32).to_le_bytes());
        bytes.extend_from_slice(path.as_bytes());
        bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
        bytes.extend_from_slice(content);
    };
    entry(&mut bytes, "SKILL.md", 0, b"---\nname: demo\n---\n");
    entry(&mut bytes, "run.sh", 0o111, b"#!/bin/sh\necho demo\n");
    for index in 0..chunks {
        entry(&mut bytes, &format!("refs/{index}.bin"), 0, &vec![index as u8; ASSET_CHUNK_BYTES as usize]);
    }
    bytes
}

/// What the scripted Device recorded and did.
struct Peer {
    source: Vec<u8>,
    /// `(operation, mode)` per request, in arrival order.
    requests: StdMutex<Vec<(String, String)>>,
    /// Decoded size of each `append`, in order.
    appends: StdMutex<Vec<usize>>,
    staging: StdMutex<Vec<u8>>,
    /// `Some` once `commit` accepted the package.
    published: StdMutex<Option<(Vec<u8>, String)>>,
    /// Whether the source snapshot is live, as a Device's entry table would
    /// have it: opened by `asset.pack begin`, closed by `asset.pack abort`.
    snapshot_live: StdMutex<bool>,
    /// Off: the Device declares no chunked-append mode.
    file_append: bool,
}

impl Peer {
    fn answer(&self, operation: &str, params: &Value) -> Result<Value, (&'static str, &'static str)> {
        let mode = params["mode"].as_str().unwrap_or("").to_owned();
        self.requests.lock().unwrap().push((operation.to_owned(), mode.clone()));
        if !mode.is_empty() && !self.file_append {
            return Err(("DEVICE_UNSUPPORTED", "not_executed"));
        }
        let digest = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
        Ok(match (operation, mode.as_str()) {
            ("file.stat", _) => {
                let path = params["path"].as_str().unwrap();
                assert_eq!(params["root"], ROOT);
                if path == ROOT {
                    json!({"exists":true,"type":"dir","size":0,"modified_at":TIME,"resolved_path":ROOT})
                } else {
                    json!({"exists":false,"resolved_path":path})
                }
            }
            ("asset.pack", "begin") => {
                assert_eq!(params["root"], ROOT, "the pack is bound to the data root");
                assert_eq!(params["path"], SKILL);
                assert!(params.get("data_b64").is_none());
                *self.snapshot_live.lock().unwrap() = true;
                json!({"append_id":"snapshot","byte_length":self.source.len(),"content_hash":digest(&self.source)})
            }
            ("asset.pack", "abort") => {
                // The snapshot is released by its own primitive (DV-52): the
                // same root and path its begin took, and the snapshot's id.
                assert_eq!(params["root"], ROOT, "the pack is bound to the data root");
                assert_eq!(params["path"], SKILL);
                assert_eq!(params["append_id"], "snapshot");
                assert!(params.get("name").is_none(), "asset.pack has no name parameter");
                *self.snapshot_live.lock().unwrap() = false;
                json!({"aborted":true})
            }
            ("asset.pack", "read") => {
                assert_eq!(params["append_id"], "snapshot");
                let offset = params["offset"].as_u64().unwrap() as usize;
                let length = params["length"].as_u64().unwrap() as usize;
                let end = (offset + length).min(self.source.len());
                let bytes = &self.source[offset..end];
                json!({"delivery":"inline","size":self.source.len(),"byte_length":bytes.len(),"offset":offset,
                    "next_offset":end,"eof":end == self.source.len(),"data_b64":STANDARD.encode(bytes)})
            }
            ("asset.unpack", "begin") => {
                self.check_unpack(params);
                *self.staging.lock().unwrap() = Vec::new();
                json!({"append_id":"append"})
            }
            ("asset.unpack", "append") => {
                self.check_unpack(params);
                assert_eq!(params["append_id"], "append");
                let bytes = match STANDARD.decode(params["data_b64"].as_str().unwrap()) {
                    Ok(bytes) => bytes,
                    // Not standard base64: a device refuses it as an argument
                    // fault, and the temporary file is not touched.
                    Err(_) => return Err(("INVALID_ARGUMENT", "not_executed")),
                };
                self.appends.lock().unwrap().push(bytes.len());
                let mut staging = self.staging.lock().unwrap();
                staging.extend_from_slice(&bytes);
                json!({"append_id":"append","size":staging.len()})
            }
            ("asset.unpack", "commit") => {
                self.check_unpack(params);
                assert_eq!(params["append_id"], "append");
                let staging = self.staging.lock().unwrap().clone();
                if params["size"].as_u64() != Some(staging.len() as u64)
                    || params["content_hash"].as_str() != Some(digest(&staging).as_str())
                {
                    return Err(("INVALID_ARGUMENT", "not_executed"));
                }
                let hash = digest(&staging);
                *self.published.lock().unwrap() = Some((staging.clone(), hash.clone()));
                json!({"path":COPY,"content_hash":hash})
            }
            // The target's abort ends the target's append. A snapshot is
            // another primitive's entry and is not reachable through this one,
            // as a faithful Device refuses it.
            ("asset.unpack", "abort") => {
                self.check_unpack(params);
                assert_eq!(params["append_id"], "append", "an unpack abort names only the target's append");
                *self.staging.lock().unwrap() = Vec::new();
                json!({"aborted":true})
            }
            _ => panic!("unexpected Device operation {operation} {mode}"),
        })
    }

    /// The landing is declared under the data root by its complete relative
    /// name, and takes no `path` of its own (DV-14).
    fn check_unpack(&self, params: &Value) {
        assert_eq!(params["root"], ROOT);
        assert_eq!(params["name"], ASSET_PATH);
        assert!(params.get("path").is_none(), "asset.unpack has no path parameter");
        assert!(params.get("format").is_none());
    }
}

/// Serve the Device side of the private channel until the Engine closes it.
async fn serve_peer(peer: Arc<Peer>, mut device: tokio::io::DuplexStream) {
    while let Ok(frame) = read_frame(&mut device, FIXTURE_FRAME_LIMIT).await {
        let request: Value = serde_json::from_slice(&frame).unwrap();
        let operation = request["operation"].as_str().unwrap().to_owned();
        let params = request["params"].clone();
        let reply = match peer.answer(&operation, &params) {
            Ok(result) => json!({"runtime_instance_id":INSTANCE,"request_id":request["request_id"],
                "operation":operation,"state":"completed","result_certainty":"known","result":result}),
            Err((code, certainty)) => json!({"runtime_instance_id":INSTANCE,"request_id":request["request_id"],
                "operation":operation,"state":"rejected","result_certainty":certainty,
                "error":{"code":code,"detail":"fixture refusal"}}),
        };
        let reply = serde_json::to_vec(&reply).unwrap();
        device.write_u32(reply.len() as u32).await.unwrap();
        device.write_all(&reply).await.unwrap();
        device.flush().await.unwrap();
    }
}

/// One paired Local runtime whose channel a scripted peer answers, with the
/// chunked asset operations and both roots in scope.
async fn paired(peer: Arc<Peer>) -> (Arc<LocalRuntime>, tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>) {
    let (requests, mut queue) = mpsc::unbounded_channel();
    let (observations, _observation_queue) = mpsc::unbounded_channel();
    let (stop, stopping) = watch::channel(false);
    let settings = LocalRuntimeSettings {
        operations: ["file.stat", "asset.pack", "asset.unpack"].into_iter().map(str::to_owned).collect(),
        profile_dir: ROOT.into(),
        device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),
        read_roots: vec![SOURCE.into()],
        write_roots: vec![ROOT.into()],
        deny_roots: vec![],
        allow_unsandboxed: false,
    };
    let scope = OnceLock::from(HostScope::new(&settings, DeviceOs::Posix).unwrap());
    let runtime = Arc::new(LocalRuntime {
        device_id: Arc::from("local-fixture"),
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
        file_append: peer.file_append,
        max_frame_bytes: FIXTURE_FRAME_LIMIT,
        max_file_bytes: 1024 * 1024,
        max_file_write_bytes: WRITE_CAP,
        scope,
        live: Arc::new(AtomicBool::new(true)),
        requests,
        observations,
        exec_control: fixture_exec_control(),
        stop,
        task: Mutex::new(None),
    });
    let (engine, device) = duplex(FIXTURE_FRAME_LIMIT);
    let (mut engine_output, engine_input) = split(engine);
    let serving = tokio::spawn(serve_peer(Arc::clone(&peer), device));
    let worker = tokio::spawn(async move {
        let routes = Router::default();
        let reader = process_observation::read_replies(&mut engine_output, FIXTURE_FRAME_LIMIT, &routes);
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
                if !serve_request(&writer, &routes, request, &mut stopping).await { break; }
            }
        };
        tokio::pin!(serving);
        tokio::select! { () = &mut serving => (), _ = &mut reader => serving.await }
    });
    (runtime, worker, serving)
}

fn scope_for(principal: &DevicePrincipal) -> Scope<'_> {
    Scope { principal, session_id: "fixture", agent_id: "fixture" }
}

/// Run the production chunked sync over the Local binding against a scripted
/// Device, and hand back what it returned and what the Device did.
async fn land(chunks: usize, file_append: bool) -> (Result<String, TransferFailure>, Arc<Peer>, Arc<LocalRuntime>) {
    let peer = Arc::new(Peer {
        source: archive(chunks),
        requests: StdMutex::new(Vec::new()),
        appends: StdMutex::new(Vec::new()),
        staging: StdMutex::new(Vec::new()),
        published: StdMutex::new(None),
        snapshot_live: StdMutex::new(false),
        file_append,
    });
    let (runtime, worker, serving) = paired(Arc::clone(&peer)).await;
    let principal = DevicePrincipal { product_id: "fixture".into(), product_auth_version: 1, product_key_version: 1 };
    let scope = scope_for(&principal);
    let identity = fixture_identity("fixture", "fixture", "fixture");
    // Source and target are two bindings of one runtime, both bound to the
    // data root: the pack reads the directory at `/fixture-source/demo` (a
    // read-root path, not a data root), the landing writes under
    // `/fixture-data` — the same shape as the whole-package fixture.
    let source = FileBinding::Local(runtime.bind(ROOT, identity.clone()).unwrap(), Arc::from("local-fixture"));
    let target = FileBinding::Local(runtime.bind(ROOT, identity).unwrap(), Arc::from("local-fixture"));
    let target_scope = AssetTarget::prepare(&target, &scope, &str::to_owned, ASSET_PATH, AssetUse::Publish).await.unwrap();
    let source_end = AssetEnd::of(&source, &scope);
    let target_end = AssetEnd::of(&target, &scope);
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + Duration::from_secs(30);
    let ids = TransferIds { pack: "pack", unpack: "unpack" };
    let result = sync_chunked(
        &source_end,
        SKILL,
        ROOT,
        &target_end,
        &target_scope,
        "demo",
        "v-default",
        None,
        "call",
        &ids,
        deadline,
        &authorize,
    )
    .await;
    // The ends and the target scope borrow the bindings; drop them first,
    // each before what it borrows.
    drop((source_end, target_end));
    drop(target_scope);
    drop((source, target));
    runtime.close().await.unwrap();
    worker.await.unwrap();
    serving.await.unwrap();
    (result, peer, runtime)
}

fn sequence(peer: &Peer) -> Vec<String> {
    peer.requests.lock().unwrap().iter().map(|(op, mode)| {
        if mode.is_empty() { op.clone() } else { format!("{op} {mode}") }
    }).collect()
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-14 DV-52 SW-08
#[tokio::test]
async fn skill_lands_by_chunked_append_over_the_local_binding() {
    timeout(Duration::from_secs(30), async {
        let (result, peer, runtime) = land(3, true).await;
        assert_eq!(result.unwrap(), COPY);
        // The published package is the source byte for byte with the
        // manifest appended as its last entry.
        let (published, _) = peer.published.lock().unwrap().clone().expect("the copy was published");
        assert!(published.starts_with(&archive(3)));
        let entries: Vec<(u8, u16, String)> = {
            let mut bytes = &published[..];
            assert_eq!(&bytes[..5], b"DIRV\x01", "still a directory-v1 archive");
            bytes = &bytes[5..];
            let mut all = Vec::new();
            while !bytes.is_empty() {
                let kind = bytes[0];
                let execute = u16::from_le_bytes([bytes[1], bytes[2]]);
                let len = u32::from_le_bytes(bytes[3..7].try_into().unwrap()) as usize;
                let path = String::from_utf8(bytes[7..7 + len].to_vec()).unwrap();
                let content = u64::from_le_bytes(bytes[7 + len..15 + len].try_into().unwrap()) as usize;
                bytes = &bytes[15 + len + content..];
                all.push((kind, execute, path));
            }
            all
        };
        let (kind, execute, path) = entries.last().unwrap();
        assert_eq!((*kind, *execute, path.as_str()), (1, 0, "MANIFEST.json"));
        let script = entries.iter().find(|(_, _, path)| path == "run.sh").unwrap();
        assert_eq!((script.0, script.1), (1, 0o111), "the execute bit survives the Local landing");
        // The Device saw the chunked shape on both ends, and every append was
        // within the Device's write cap while the package was far beyond it.
        let sequence = sequence(&peer);
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.pack begin").count(), 1, "{sequence:?}");
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.pack read").count(), 4, "{sequence:?}");
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.unpack begin").count(), 1, "{sequence:?}");
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.unpack append").count(), 5, "{sequence:?}");
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.unpack commit").count(), 1, "{sequence:?}");
        assert!(!sequence.iter().any(|s| matches!(s.as_str(), "asset.unpack" | "asset.pack")), "no whole-package request: {sequence:?}");
        // Nothing of either end is left behind (DV-52): the target's entry is
        // gone with its commit, and the source snapshot is released by the
        // source's own primitive once the commit has been answered.
        assert_eq!(sequence.iter().filter(|s| s.as_str() == "asset.pack abort").count(), 1, "{sequence:?}");
        assert_eq!(sequence.last().map(String::as_str), Some("asset.pack abort"), "{sequence:?}");
        assert!(!sequence.iter().any(|s| s.as_str() == "asset.unpack abort"), "{sequence:?}");
        assert!(!*peer.snapshot_live.lock().unwrap(), "the source snapshot is still live after a successful sync");
        let appends = peer.appends.lock().unwrap().clone();
        assert!(appends.iter().all(|size| *size <= WRITE_CAP), "{appends:?}");
        assert!(appends.iter().all(|size| *size <= ASSET_CHUNK_BYTES as usize), "{appends:?}");
        assert_eq!(appends.iter().max().copied(), Some(ASSET_CHUNK_BYTES as usize));
        assert!(peer.source.len() > WRITE_CAP * 3, "the package is far beyond the write cap");
        drop(runtime);
    }).await.unwrap();
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_local_sync_is_unsupported_before_any_begin_when_the_device_has_no_chunked_append() {
    timeout(Duration::from_secs(30), async {
        let (result, peer, runtime) = land(1, false).await;
        let error = result.err().expect("a Local Device without the mode is unsupported");
        let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
        assert_eq!(error.code, "DEVICE_UNSUPPORTED");
        assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
        assert_eq!(error.result_certainty, Certainty::NotExecuted);
        let sequence = sequence(&peer);
        assert!(sequence.iter().all(|s| s.as_str() == "file.stat"), "no asset operation crossed the pipe: {sequence:?}");
        assert!(peer.published.lock().unwrap().is_none());
        drop(runtime);
    }).await.unwrap();
}

// @proves DV-52
#[tokio::test]
async fn skill_local_chunked_step_refuses_a_chunk_over_the_device_write_cap() {
    // The cap is on the decoded bytes of the chunk actually sent, stated on
    // the chunk's own axis before the frame leaves the Engine. The boundary
    // is exact: `cap` and `cap - 1` go out, `cap + 1` and `cap + 2` are
    // refused — even though all three of `cap`, `cap + 1` and `cap + 2` share
    // one Base64 length, so only the padding tells them apart.
    use super::super::local::AssetStep;
    let peer = Arc::new(Peer {
        source: archive(0),
        requests: std::sync::Mutex::new(Vec::new()),
        appends: std::sync::Mutex::new(Vec::new()),
        staging: std::sync::Mutex::new(Vec::new()),
        published: std::sync::Mutex::new(None),
        snapshot_live: StdMutex::new(false),
        file_append: true,
    });
    let (runtime, worker, serving) = paired(Arc::clone(&peer)).await;
    let identity = fixture_identity("fixture", "fixture", "fixture");
    let target = runtime.bind(ROOT, identity).unwrap();
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + Duration::from_secs(30);
    for over in [1usize, 2] {
        let slot = target.reserve().await.unwrap();
        let before = peer.requests.lock().unwrap().len();
        let error: Result<Value, DeviceError> = target
            .asset_step(
                slot,
                "too-big",
                "asset.unpack",
                AssetStep::Unpack { parent: ROOT },
                json!({"mode":"append","append_id":"append","name":ASSET_PATH,
                    "data_b64":STANDARD.encode(vec![0u8; WRITE_CAP + over])}),
                deadline,
                authorize,
            )
            .await;
        let error = error.err().unwrap_or_else(|| panic!("cap + {over} bytes was not refused"));
        assert_eq!(error.code, "RESOURCE_EXHAUSTED", "cap + {over}");
        assert_eq!(error.dispatch_stage, DispatchStage::NotSent, "cap + {over}");
        assert_eq!(peer.requests.lock().unwrap().len(), before, "cap + {over}: the frame never left the Engine");
    }
    // Exactly the cap is allowed through, and reaches the Device.
    let slot = target.reserve().await.unwrap();
    let reply: Result<Value, DeviceError> = target
        .asset_step(
            slot,
            "at-cap",
            "asset.unpack",
            AssetStep::Unpack { parent: ROOT },
            json!({"mode":"append","append_id":"append","name":ASSET_PATH,
                "data_b64":STANDARD.encode(vec![0u8; WRITE_CAP])}),
            deadline,
            authorize,
        )
        .await;
    assert_eq!(reply.unwrap()["size"], WRITE_CAP, "a chunk of exactly the cap is appended");
    assert_eq!(*peer.appends.lock().unwrap(), [WRITE_CAP]);
    // The bound is one function, the one a `file.write` chunk meets. Its
    // verdict comes from the decoded byte count, so a payload that is not
    // standard base64 has no decoded count and is not judged by its encoded
    // length: it is sent, and the Device refuses it as an argument fault. The
    // old inline arithmetic here judged by length alone and would have
    // called this same payload "over the cap" -- a resource fault for what is
    // a malformed argument.
    let over_encoded = "!!!!".repeat(WRITE_CAP / 3 + 1);
    let slot = target.reserve().await.unwrap();
    let before = peer.requests.lock().unwrap().len();
    let reply: Result<Value, DeviceError> = target
        .asset_step(
            slot,
            "not-base64",
            "asset.unpack",
            AssetStep::Unpack { parent: ROOT },
            json!({"mode":"append","append_id":"append","name":ASSET_PATH,"data_b64":over_encoded}),
            deadline,
            authorize,
        )
        .await;
    let error = reply.err().expect("a payload that is not base64 is refused");
    assert_eq!(error.code, "INVALID_ARGUMENT", "refused by the Device, not by the Engine's byte cap");
    assert_eq!(error.dispatch_stage, DispatchStage::Sent, "it was sent: the Engine did not judge it by length");
    assert_eq!(peer.requests.lock().unwrap().len(), before + 1, "the frame reached the Device");
    // A length that is not a multiple of four is the same: no decoded count,
    // so the Device's own verdict.
    let slot = target.reserve().await.unwrap();
    let reply: Result<Value, DeviceError> = target
        .asset_step(
            slot,
            "ragged",
            "asset.unpack",
            AssetStep::Unpack { parent: ROOT },
            json!({"mode":"append","append_id":"append","name":ASSET_PATH,"data_b64":"AAAAA"}),
            deadline,
            authorize,
        )
        .await;
    assert_eq!(reply.err().unwrap().code, "INVALID_ARGUMENT");
    assert_eq!(*peer.appends.lock().unwrap(), [WRITE_CAP], "neither payload was appended");
    drop(target);
    runtime.close().await.unwrap();
    worker.await.unwrap();
    serving.await.unwrap();
}
