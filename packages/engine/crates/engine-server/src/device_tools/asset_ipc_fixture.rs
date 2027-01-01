//! Use the Engine's framed local channel against an isolated in-memory Device peer.

use std::collections::BTreeSet;
use tokio::io::{duplex, split};

use crate::device_endpoint::{Certainty, DispatchStage};

use super::super::{DevicePrincipal, FileBinding, Scope};
use super::*;

const FIXTURE_FRAME_LIMIT: usize = 32 * 1024 * 1024;
const ROOT: &str = "/fixture-data";
const SOURCE: &str = "/fixture-source";
const COPY: &str = "/fixture-data/assets/skills/demo/v-default";
/// The complete relative path the Engine declares for the copy (DV-14).
const ASSET_PATH: &str = "assets/skills/demo/v-default";

/// A `directory-v1` archive as the Device packs it: `DIRV\x01`, then members
/// of kind, execute bits, path length, path, content length, content.
fn fixture_archive() -> Vec<u8> {
    let content = vec![b'x'; 256 * 1024];
    let label = b"notes.md";
    let mut bytes = b"DIRV\x01".to_vec();
    bytes.push(1);
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&(label.len() as u32).to_le_bytes());
    bytes.extend_from_slice(label);
    bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&content);
    bytes
}

/// The bytes the Engine sends to the target: the pack plus the manifest it
/// appends (SW-08). Built through the Engine's own path so the fixture peer
/// never re-spells the manifest encoding.
fn sent_archive() -> Vec<u8> {
    PackedAsset::from_archive(fixture_archive())
        .with_manifest("demo", "v-default")
        .unwrap()
        .bytes()
        .to_vec()
}

#[tokio::test]
async fn skill_asset_local_ipc_checks_scope_bounds_and_lost_receipt() {
    for disconnected in [false, true] {
        timeout(Duration::from_secs(10), async {
            let (sender, mut incoming) = mpsc::unbounded_channel();
            let (observations, _no_observation) = mpsc::unbounded_channel();
            let (stop, mut stopped) = watch::channel(false);
            let operations = ["file.stat", "asset.pack", "asset.unpack"].into_iter().map(str::to_owned).collect::<BTreeSet<_>>();
            let settings = LocalRuntimeSettings {
                profile_dir: ROOT.into(), operations: operations.iter().cloned().collect(),
                // This fixture never starts a Device process, so the host-named executable is never read.
                device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),
                read_roots: vec![SOURCE.into()], write_roots: vec![ROOT.into()],
                deny_roots: vec!["/fixture-source/private".into()], allow_unsandboxed: false,
            };
            let scope = OnceLock::from(HostScope::new(&settings, DeviceOs::Posix).unwrap());
            let runtime = Arc::new(LocalRuntime {
                device_id: Arc::from("local-fixture"), runtime_instance_id: Arc::from("runtime-fixture"),
                os: DeviceOs::Posix, runtime_version:String::new(),
                arch:String::new(), sandbox:String::new(), sandbox_reason:String::new(), shell:None, shell_syntax:None,
                allow_unsandboxed:false, file_stat_hash:false, file_create_new:false, file_append:false,
                max_frame_bytes: FIXTURE_FRAME_LIMIT, max_file_bytes: 1024 * 1024, max_file_write_bytes: 1024 * 1024,
                directories: Default::default(),
                scope, live: Arc::new(AtomicBool::new(true)),
                requests:sender, observations, exec_control: super::fixture_exec_control(), stop, task:Mutex::new(None),
            });
            let identity = super::fixture_identity("local-fixture", "fixture-session", "fixture-agent");
            let binding = FileBinding::Local(runtime.bind(ROOT, identity).unwrap(), Arc::from("local-fixture"));
            let (engine, mut peer) = duplex(4096);
            let (mut engine_output, engine_input) = split(engine);
            let worker = tokio::spawn(async move {
                let routes = Router::default();
                let reader = process_observation::read_replies(&mut engine_output, FIXTURE_FRAME_LIMIT, &routes);
                tokio::pin!(reader);
                let serving = async {
                    let writer = Mutex::new(engine_input);
                    while let Some(request) = incoming.recv().await {
                        if !serve_request(&writer, &routes, request, &mut stopped).await { break; }
                    }
                };
                tokio::pin!(serving);
                tokio::select! { () = &mut serving => (), _ = &mut reader => serving.await }
            });
            let fixture = tokio::spawn(async move {
                let bytes = fixture_archive();
                for operation in ["file.stat", "file.stat", "asset.pack", "asset.unpack"] {
                    let request: Value = serde_json::from_slice(&read_frame(&mut peer, FIXTURE_FRAME_LIMIT).await.unwrap()).unwrap();
                    assert_eq!(request["operation"], operation);
                    let params = &request["params"];
                    let value = match operation {
                        "file.stat" if params["path"] == ROOT => json!({"exists":true,"type":"dir","size":0,"modified_at":"2030-01-01T00:00:00.000Z","resolved_path":ROOT}),
                        "file.stat" => json!({"exists":false,"resolved_path":params["path"]}),
                        "asset.pack" => {
                            assert_eq!(params, &json!({"root":ROOT,"path":"/fixture-source/demo"}));
                            json!({"delivery":"inline","byte_length":bytes.len(),
                                "content_hash":format!("{:x}", Sha256::digest(&bytes)),"data_b64":STANDARD.encode(&bytes)})
                        }
                        "asset.unpack" => {
                            // The Engine declares the complete relative path
                            // and appends its manifest before sending (DV-14, SW-08).
                            assert_eq!(params["root"], ROOT);
                            assert_eq!(params["name"], ASSET_PATH);
                            assert!(params.get("format").is_none());
                            let sent = sent_archive();
                            assert_eq!(params["data_b64"], STANDARD.encode(&sent));
                            if disconnected { return; }
                            json!({"path":COPY,"content_hash":format!("{:x}", Sha256::digest(&sent))})
                        }
                        _ => unreachable!(),
                    };
                    let reply = serde_json::to_vec(&json!({"runtime_instance_id":"runtime-fixture",
                        "request_id":request["request_id"],"operation":operation,"state":"completed",
                        "result_certainty":"known","result":value})).unwrap();
                    peer.write_u32(reply.len() as u32).await.unwrap();
                    peer.write_all(&reply).await.unwrap();
                }
            });
            let principal = DevicePrincipal { product_id:"fixture".into(), product_auth_version:1, product_key_version:1 };
            let scope = Scope { principal:&principal, session_id:"fixture", agent_id:"fixture" };
            let target = AssetTarget::prepare(&binding, &scope, &str::to_owned, ASSET_PATH, super::super::skill::AssetUse::Publish).await.unwrap();
            let FileBinding::Local(local, _) = &binding else { unreachable!() };
            let authorize = || std::future::ready(Ok(()));
            let deadline = Instant::now() + Duration::from_secs(5);
            let error = local.asset_pack(local.reserve().await.unwrap(), "pack-denied", SOURCE, deadline, authorize).await.err().unwrap();
            assert_eq!(error, known("PERMISSION_DENIED"));
            let pack = local.asset_pack(local.reserve().await.unwrap(), "pack-good", "/fixture-source/demo", deadline, authorize).await.unwrap();
            // SW-08: the Engine appends its manifest to what the Device packed.
            let pack = pack.with_manifest("demo", "v-default").unwrap();
            let revoked = || std::future::ready(Err(known("AUTHORIZATION_REVOKED")));
            let denied = local.asset_unpack(local.reserve().await.unwrap(), "revoked", &target, &pack, deadline, revoked).await.unwrap_err();
            assert_eq!(denied, known("AUTHORIZATION_REVOKED"));
            let expired = local.asset_unpack(local.reserve().await.unwrap(), "expired", &target, &pack, Instant::now(), authorize).await.unwrap_err();
            assert_eq!(expired, known("REQUEST_EXPIRED"));
            let result = local.asset_unpack(local.reserve().await.unwrap(), "unpack", &target, &pack, deadline, authorize).await;
            if disconnected {
                let error = result.unwrap_err();
                assert_eq!(error.dispatch_stage, DispatchStage::Sent);
                assert_eq!(error.result_certainty, Certainty::Unknown);
            } else {
                assert_eq!(result.unwrap(), COPY);
            }
            fixture.await.unwrap();
            drop(target);
            drop(binding);
            drop(runtime);
            worker.await.unwrap();
        }).await.unwrap();
    }
}
