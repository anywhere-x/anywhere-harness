// @proves DV-52
//
// The chunked-landing tests at the end of this file prove DV-52 for the
// Engine side of a Skill sync: both ends of the transfer are chunked appends,
// the Engine holds one chunk at a time, a failure never publishes, and
// nothing is left in either Device's entry table once the sync is over --
// the target's entry by commit or abort, the source snapshot by the source's
// own `asset.pack abort` on every path that ends the transfer.
use std::{
    fs, io,
    num::NonZeroU64,
    sync::{Arc, Mutex},
};

use anywhere_engine_core::PortFuture;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::Map;
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};

use super::super::{
    DevicePrincipal,
    config::{HttpConfig, WsConfig},
    http::{self, HttpClient},
    reverse::ReverseDeviceClient,
};
use super::*;
use crate::device_endpoint::{
    self as endpoint, Certainty, DispatchStage, Generation, ProductGeneration,
};

const DEVICE: &str = "fixture-skill-device";
const RUNTIME: &str = "fixture-skill-runtime";
const ROOT: &str = "/fixture-data";
const SKILL: &str = "/hidden-catalog/fixture";
/// The complete relative path the Engine declares for a copy (DV-14, SW-04).
const VERSION_PATH: &str = "assets/skills/fixture/v-default";
const COPY: &str = "/fixture-data/assets/skills/fixture/v-default";
// The retired random-copy shape: one directory below the version directory.
const NESTED_COPY: &str = "/fixture-data/assets/skills/fixture/v-default/copy-1";
const TOKEN: &str = "fixture-only-bearer";
const TIME: &str = "2030-01-01T00:00:00.000Z";
/// The Engine's packing declaration, appended as one ordinary member (SW-08).
const MANIFEST: &str = "MANIFEST.json";

#[derive(Clone, Copy, Debug)]
enum ReplyMode {
    Known,
    MissingCertainty,
    ContradictoryCertainty,
    Disconnected,
    WrongFingerprint,
    InvalidPath,
    /// A copy directory nested below the version directory (the retired shape).
    NestedCopy,
    /// The version directory's parent, not the version directory itself.
    ShallowCopy,
    /// The same directory reached through `.`/`..`, not the canonical path.
    UnnormalizedCopy,
    /// The right path, but the hash of other bytes than the ones sent.
    WrongHash,
    /// The receipt omits `content_hash` altogether.
    MissingHash,
    /// The reply still names the retired `mcp-directory-v1` format.
    RetiredFormat,
    Rejected,
}

struct DeviceFixture {
    root: TempDir,
    reply: ReplyMode,
    protocol_version: u64,
    operations: Mutex<Vec<String>>,
}

impl DeviceFixture {
    fn new(reply: ReplyMode) -> Arc<Self> {
        let root = tempfile::tempdir().unwrap();
        // Cross a read page with a multi-byte character split across its boundary.
        let mut body = "---\nname: fixture\n---\n".to_owned();
        body.push_str(&"x".repeat(PAGE_BYTES as usize - 1 - body.len()));
        body.push_str("你好\n");
        fs::write(root.path().join("SKILL.md"), body).unwrap();
        Arc::new(Self {
            root,
            reply,
            protocol_version: crate::device_contract::PROTOCOL_VERSION as u64,
            operations: Mutex::default(),
        })
    }

    fn identity(&self) -> Value {
        json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"protocol_version":self.protocol_version})
    }

    fn response(&self, wire: &Value, transport: &str) -> io::Result<Value> {
        let operation = wire["operation"].as_str().unwrap();
        self.operations.lock().unwrap().push(operation.to_owned());
        assert_eq!(wire["device_id"], DEVICE);
        assert_eq!(
            wire["authorization"],
            json!({
                "stage":"device_dispatch", "transport":transport,
                "device_auth":{"scheme":"bearer","credential":TOKEN},
                "auth_context":{"kind":"agent_session","product_id":"fixture-product","product_auth_version":"7",
                    "product_key_version":"3","session_id":"fixture-session","agent_id":"fixture-agent"},
            })
        );
        let params = &wire["params"];
        let mut reply = json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"request_id":wire["request_id"],
            "operation":operation,"request_fingerprint":http::fingerprint(wire).unwrap(),"state":"completed","result_certainty":"known"});
        if operation == "capabilities" {
            let mut facts = self.identity();
            facts.as_object_mut().unwrap().extend(json!({
                "os":"posix", "directories":{},
                "directory_status":{"home":"missing","tmp":"missing","desktop":"missing","downloads":"missing",
                    "documents":"missing","pictures":"missing","music":"missing","movies":"missing"},
                "scan_no_follow_symlinks":true, "request_dedupe":false,
                "admission_clock":{"domain":"device_runtime_monotonic","clock_id":"clock-1","sample_id":"sample-1",
                    "runtime_instance_id":RUNTIME,"probe_request_id":wire["request_id"],"device_sent_at":TIME,
                    "sample_expires_at":"2030-01-01T00:05:30.000Z","precision_ms":1,"max_rate_error_ppm":1000,
                    "default_admission_horizon_ms":30000,"max_admission_horizon_ms":300000},
            }).as_object().unwrap().clone());
            reply["result"] = facts;
            return Ok(reply);
        }
        assert_eq!(wire["runtime_instance_id"], RUNTIME);
        assert_eq!(wire["admission_sample_id"], "sample-1");
        let body_path = format!("{SKILL}/SKILL.md");
        let bytes = fs::read(self.root.path().join("SKILL.md"))?;
        reply["result"] = match operation {
            "file.stat" => match params["path"].as_str().unwrap() {
                path if path == body_path => {
                    json!({"exists":true,"resolved_path":path,"type":"file","size":bytes.len(),"modified_at":TIME})
                }
                ROOT | "/workspace" | SKILL => {
                    json!({"exists":true,"resolved_path":params["path"],"type":"dir","size":0,"modified_at":TIME})
                }
                path => json!({"exists":false,"resolved_path":path}),
            },
            "file.read" => {
                assert_eq!(params["path"], body_path);
                let offset = params["offset"].as_u64().unwrap() as usize;
                let length = params["length"].as_u64().unwrap() as usize;
                let end = (offset + length).min(bytes.len());
                json!({"delivery":"inline","size":bytes.len(),"byte_length":end-offset,"offset":offset,
                    "next_offset":end,"eof":end==bytes.len(),"data_b64":STANDARD.encode(&bytes[offset..end])})
            }
            "asset.pack" => {
                assert_eq!(params, &json!({"root":ROOT,"path":SKILL}));
                let bytes = fixture_archive();
                let mut receipt = json!({"delivery":"inline","byte_length":bytes.len(),"content_hash":format!("{:x}", Sha256::digest(&bytes)),
                    "data_b64":STANDARD.encode(bytes)});
                if matches!(self.reply, ReplyMode::RetiredFormat) {
                    receipt["format"] = json!("skill-v1");
                }
                receipt
            }
            "asset.unpack" => {
                let sent = STANDARD
                    .decode(params["data_b64"].as_str().unwrap())
                    .unwrap();
                // The Engine declares the complete relative path (DV-14) and
                // its own manifest inside the archive (SW-08): the bytes sent
                // are the Device's pack with `MANIFEST.json` appended.
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["name"], VERSION_PATH);
                assert!(params.get("format").is_none(), "no format is sent");
                assert_eq!(sent, with_manifest(&fixture_archive()));
                if matches!(
                    self.reply,
                    ReplyMode::Rejected | ReplyMode::ContradictoryCertainty
                ) {
                    let code = if matches!(self.reply, ReplyMode::Rejected) {
                        "INVALID_ARGUMENT"
                    } else {
                        "RESULT_UNKNOWN"
                    };
                    reply["state"] = json!("rejected");
                    reply["result_certainty"] = json!("not_executed");
                    reply["error"] = json!({"code":code,"detail":"isolated refusal"});
                    return Ok(reply);
                }
                let copy = self.root.path().join("published-copy");
                fs::create_dir(&copy)?;
                fs::write(copy.join("SKILL.md"), b"published fixture")?;
                if matches!(self.reply, ReplyMode::Disconnected) {
                    return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
                }
                if matches!(self.reply, ReplyMode::MissingCertainty) {
                    reply.as_object_mut().unwrap().remove("result_certainty");
                }
                if matches!(self.reply, ReplyMode::WrongFingerprint) {
                    reply["request_fingerprint"] = json!("0".repeat(64));
                }
                let path = match self.reply {
                    ReplyMode::InvalidPath => "/workspace/wrong",
                    ReplyMode::NestedCopy => NESTED_COPY,
                    ReplyMode::ShallowCopy => "/fixture-data/assets/skills/fixture",
                    ReplyMode::UnnormalizedCopy => {
                        "/fixture-data/assets/skills/fixture/../fixture/v-default"
                    }
                    _ => COPY,
                };
                // DV-14: the receipt carries the SHA-256 of the archive bytes.
                let mut result = json!({"path":path,
                    "content_hash":format!("{:x}", Sha256::digest(&sent))});
                if matches!(self.reply, ReplyMode::WrongHash) {
                    result["content_hash"] = json!(format!("{:x}", Sha256::digest(b"other bytes")));
                }
                if matches!(self.reply, ReplyMode::MissingHash) {
                    result.as_object_mut().unwrap().remove("content_hash");
                }
                result
            }
            _ => panic!("unexpected fixture operation {operation}"),
        };
        Ok(reply)
    }
}

/// One `directory-v1` member: kind, execute bits, path length, path, content
/// length, content (assets.json `entry_format`).
fn push_entry(bytes: &mut Vec<u8>, path: &str, content: &[u8]) {
    bytes.push(1);
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&(path.len() as u32).to_le_bytes());
    bytes.extend_from_slice(path.as_bytes());
    bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
    bytes.extend_from_slice(content);
}

/// What the Engine sends to the target for this skill: the Device's pack with
/// its own `MANIFEST.json` appended (SW-08). Built through the Engine's own
/// path, so the fixture never re-spells the manifest encoding.
fn with_manifest(source: &[u8]) -> Vec<u8> {
    PackedAsset(source.to_vec())
        .with_manifest("fixture", "v-default")
        .unwrap()
        .0
}

/// Every member of a `directory-v1` archive as the Engine decodes it:
/// kind, execute bits, path and content.
fn directory_entries_with_kinds(bytes: &[u8]) -> Option<Vec<(u8, u16, String, Vec<u8>)>> {
    Some(
        directory_members(bytes)?
            .into_iter()
            .map(|member| (member.kind, member.execute, member.path.to_owned(), member.content.to_vec()))
            .collect(),
    )
}

// A `directory-v1` archive as the Device packs it: `DIRV\x01`, then the
// members. Big enough to exceed the old generic HTTP response limit.
fn fixture_archive() -> Vec<u8> {
    let label = b"notes.md";
    let size = 1024 * 1024_u64;
    let mut bytes = b"DIRV\x01".to_vec();
    push_entry(&mut bytes, std::str::from_utf8(label).unwrap(), &vec![b'.'; size as usize]);
    bytes
}

struct HttpFixture {
    base: String,
    accept: JoinHandle<()>,
}

impl HttpFixture {
    fn config(&self) -> HttpConfig {
        HttpConfig {
            id: "fixture".into(),
            root: ROOT.into(),
            base_url: self.base.clone(),
            token: Value::Null,
            device_id: Some(DEVICE.into()),
            tls_ca_pem: None,
        }
    }

    async fn start(device: Arc<DeviceFixture>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let accept = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let device = device.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let device = device.clone();
                        async move {
                            let result = if request.method() == Method::GET {
                                assert_eq!(request.uri().path(), "/v1/device/identity");
                                device.identity()
                            } else {
                                assert_eq!(request.uri().path(), "/v1/device");
                                let body = request
                                    .into_body()
                                    .collect()
                                    .await
                                    .map_err(io::Error::other)?
                                    .to_bytes();
                                device.response(&serde_json::from_slice(&body)?, "http")?
                            };
                            Ok::<_, io::Error>(
                                Response::builder()
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&result).unwrap(),
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { base, accept }
    }
}

impl Drop for HttpFixture {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

impl ReverseDeviceClient for DeviceFixture {
    fn call<'a>(
        &'a self,
        product: &'a ProductGeneration,
        endpoint_id: &'a str,
        path: endpoint::Path,
        body: Option<Map<String, Value>>,
        pinned: Option<&'a Generation>,
        deadline: Option<endpoint::SendDeadline<'a>>,
        gate: Option<endpoint::SendGate<'a>>,
    ) -> PortFuture<'a, Result<endpoint::Reply, endpoint::Failure>> {
        Box::pin(async move {
            let generation = Generation {
                connection_id: "fixture-connection".into(),
                runtime_instance_id: RUNTIME.into(),
            };
            assert_eq!(
                (&*product.id, product.auth_version, product.key_version),
                ("fixture-product", 7, 3)
            );
            assert_eq!(endpoint_id, "fixture-endpoint");
            let reply = match path {
                endpoint::Path::Identity => {
                    assert!(body.is_none() && pinned.is_none());
                    self.identity()
                }
                endpoint::Path::Operation => {
                    assert_eq!(pinned, Some(&generation));
                    let body = Value::Object(body.unwrap());
                    if matches!(
                        body["operation"].as_str(),
                        Some("file.read" | "asset.pack" | "asset.unpack")
                    ) {
                        assert!(
                            deadline.is_some(),
                            "the Skill dispatch deadline must reach the broker"
                        );
                    }
                    if let Some(gate) = gate {
                        gate().await?;
                    }
                    self.response(&body, "ws")
                        .map_err(|_| endpoint::Failure::unknown("DEVICE_UNREACHABLE"))?
                }
                _ => panic!("unexpected reverse Device path"),
            };
            Ok(endpoint::Reply {
                body: reply.as_object().unwrap().clone(),
                generation,
                owner_clock: None,
            })
        })
    }
}

fn principal() -> DevicePrincipal {
    DevicePrincipal {
        product_id: "fixture-product".into(),
        product_auth_version: 7,
        product_key_version: 3,
    }
}

fn scope(principal: &DevicePrincipal) -> Scope<'_> {
    Scope {
        principal,
        session_id: "fixture-session",
        agent_id: "fixture-agent",
    }
}

async fn http_binding(fixture: &HttpFixture, scope: &Scope<'_>) -> FileBinding {
    let client = HttpClient::new().unwrap();
    FileBinding::Http(
        client
            .connect(&fixture.config(), scope, "probe-http", None, || {
                Some(zeroize::Zeroizing::new(TOKEN.into()))
            })
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "HTTP fixture binding failed: {} {:?}",
                    error.reason, error.code
                )
            }),
    )
}

// @scenario asset-atomic-publication@35ea79901752d0e7
#[tokio::test]
async fn skill_rejects_a_device_speaking_another_protocol_before_dispatching_any_asset_operation() {
    // "Older" is relative to the protocol this Engine speaks: below it is TOO_OLD, above it is
    // INCOMPATIBLE. Both are reachable and both are checked: the arithmetic is written against
    // the constant, never a number in this comment, so it holds whenever the version rises.
    let this = crate::device_contract::PROTOCOL_VERSION as u64;
    for (version, code) in [
        (this + 1, "DEVICE_PROTOCOL_INCOMPATIBLE"),
        (this - 1, "DEVICE_PROTOCOL_TOO_OLD"),
    ] {
        let mut device = DeviceFixture::new(ReplyMode::Known);
        Arc::get_mut(&mut device).unwrap().protocol_version = version;
        let fixture = HttpFixture::start(device.clone()).await;
        let principal = principal();
        let client = HttpClient::new().unwrap();
        let result = client
            .connect(&fixture.config(), &scope(&principal), "probe-other", None, || {
                panic!("an incompatible Device must not receive credentials")
            })
            .await;
        let Err(error) = result else {
            panic!("a Device speaking protocol {version} was allowed to bind")
        };
        assert_eq!(error.code, Some(code), "protocol {version}");
        assert!(device.operations.lock().unwrap().is_empty());
    }
}

async fn reverse_binding(fixture: Arc<DeviceFixture>, scope: &Scope<'_>) -> FileBinding {
    let client = HttpClient::new().unwrap();
    let config = WsConfig {
        id: "fixture".into(),
        root: ROOT.into(),
        endpoint: "fixture-endpoint".into(),
        token: Value::Null,
        device_id: Some(DEVICE.into()),
    };
    FileBinding::Http(
        client
            .connect_reverse(fixture, &config, scope, "probe-ws", None, || {
                Some(zeroize::Zeroizing::new(TOKEN.into()))
            })
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "reverse fixture binding failed: {} {:?}",
                    error.reason, error.code
                )
            }),
    )
}

// @scenario tool-device-request-identities@b4ebb9fb3baaedcb
#[tokio::test]
async fn skill_reads_full_body_and_preserves_the_expected_path_over_both_remote_bindings() {
    let principal = principal();
    let scope = scope(&principal);
    for ws in [false, true] {
        let device = DeviceFixture::new(ReplyMode::Known);
        let http = if ws {
            None
        } else {
            Some(HttpFixture::start(device.clone()).await)
        };
        let binding = match &http {
            Some(http) => http_binding(http, &scope).await,
            None => reverse_binding(device.clone(), &scope).await,
        };
        let authorize = || std::future::ready(Ok(()));
        let ids = |stage: &str| stage.to_owned();
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        let expected = fs::read_to_string(device.root.path().join("SKILL.md")).unwrap();
        let actual = read_body_at(&binding, &scope, &ids, SKILL, None, deadline, authorize)
            .await
            .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(declared_skill_name(&actual), Some("fixture"));
        let mismatch = read_body_at(
            &binding,
            &scope,
            &ids,
            SKILL,
            Some("/other/SKILL.md"),
            deadline,
            authorize,
        )
        .await
        .unwrap_err();
        assert_eq!(mismatch.code, "PERMISSION_DENIED");
        assert_eq!(
            *device.operations.lock().unwrap(),
            ["capabilities", "file.stat", "file.read", "file.read", "file.stat", "file.stat"]
        );
    }
}

// @scenario tool-device-request-identities@b4ebb9fb3baaedcb
// @scenario asset-atomic-publication@35ea79901752d0e7
#[tokio::test]
async fn skill_asset_http_and_reverse_accept_only_a_confirmed_matching_landing() {
    let principal = principal();
    let scope = scope(&principal);
    for ws in [false, true] {
        for mode in [
            ReplyMode::Known,
            ReplyMode::MissingCertainty,
            ReplyMode::ContradictoryCertainty,
            ReplyMode::Disconnected,
            ReplyMode::WrongFingerprint,
            ReplyMode::InvalidPath,
            ReplyMode::NestedCopy,
            ReplyMode::ShallowCopy,
            ReplyMode::UnnormalizedCopy,
            // The receipt names the right directory but not the archive bytes
            // that were sent: the publication is not confirmed (DV-14).
            ReplyMode::WrongHash,
            ReplyMode::Rejected,
        ] {
            let device = DeviceFixture::new(mode);
            let http = if ws {
                None
            } else {
                Some(HttpFixture::start(device.clone()).await)
            };
            let binding = match &http {
                Some(http) => http_binding(http, &scope).await,
                None => reverse_binding(device.clone(), &scope).await,
            };
            let target = AssetTarget::prepare(
                &binding,
                &scope,
                &str::to_owned,
                VERSION_PATH,
                AssetUse::Publish,
            )
            .await
            .unwrap();
            assert_eq!(target.namespace(), VERSION_PATH);
            assert_eq!(target.parent(), COPY);
            assert_eq!(target.root(), ROOT);
            let FileBinding::Http(remote) = &binding else {
                unreachable!()
            };
            let authorize = || std::future::ready(Ok(()));
            let deadline = Instant::now() + std::time::Duration::from_secs(10);
            let bytes = remote
                .asset_pack(&scope, "pack-1", SKILL, deadline, authorize)
                .await
                .unwrap();
            assert_eq!(bytes.0, fixture_archive());
            // SW-08: the Engine appends its own manifest to the packed
            // directory and re-hashes before anything is published.
            let bytes = bytes.with_manifest("fixture", "v-default").unwrap();
            assert_eq!(bytes.0, with_manifest(&fixture_archive()));
            assert_eq!(bytes.content_hash(), format!("{:x}", Sha256::digest(&bytes.0)));
            if matches!(mode, ReplyMode::Known) {
                let other = reverse_binding(device.clone(), &scope).await;
                let FileBinding::Http(other) = &other else {
                    unreachable!()
                };
                let error = other
                    .asset_unpack(&scope, "wrong-target", &target, &bytes, deadline, authorize)
                    .await
                    .unwrap_err();
                assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
                let revoked =
                    || std::future::ready(Err(DeviceError::before_send("AUTHORIZATION_REVOKED")));
                let error = remote
                    .asset_unpack(&scope, "revoked", &target, &bytes, deadline, revoked)
                    .await
                    .unwrap_err();
                assert_eq!(error.code, "AUTHORIZATION_REVOKED");
                assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
                let error = remote
                    .asset_unpack(
                        &scope,
                        "expired",
                        &target,
                        &bytes,
                        Instant::now(),
                        authorize,
                    )
                    .await
                    .unwrap_err();
                assert_eq!(error, DeviceError::before_send("REQUEST_EXPIRED"));
            }
            let result = remote
                .asset_unpack(&scope, "unpack-1", &target, &bytes, deadline, authorize)
                .await;
            match mode {
                ReplyMode::Known => assert_eq!(result.unwrap(), COPY),
                ReplyMode::Rejected => {
                    let error = result.unwrap_err();
                    assert_eq!(error.code, "INVALID_ARGUMENT");
                    assert_eq!(error.result_certainty, Certainty::NotExecuted);
                    assert!(error.receipt_verified);
                }
                // A receipt that does not name exactly the version directory,
                // or that does not report the archive bytes that were sent, is
                // an unconfirmed publication: the copy may exist, but it is not
                // confirmed as this version's, so nothing is read from it.
                ReplyMode::InvalidPath
                | ReplyMode::NestedCopy
                | ReplyMode::ShallowCopy
                | ReplyMode::UnnormalizedCopy
                | ReplyMode::WrongHash => {
                    let error = result.unwrap_err();
                    assert_eq!(error.code, "RESULT_UNKNOWN");
                    assert_eq!(error.dispatch_stage, DispatchStage::Sent);
                    assert_eq!(error.result_certainty, Certainty::Unknown);
                }
                _ => {
                    let error = result.unwrap_err();
                    assert_eq!(error.dispatch_stage, DispatchStage::Sent);
                    assert_eq!(error.result_certainty, Certainty::Unknown);
                }
            }
            let operations = device.operations.lock().unwrap();
            assert_eq!(
                operations
                    .iter()
                    .filter(|op| op.as_str() == "asset.unpack")
                    .count(),
                1
            );
            assert_eq!(
                device.root.path().join("published-copy").exists(),
                !matches!(
                    mode,
                    ReplyMode::Rejected | ReplyMode::ContradictoryCertainty
                )
            );
        }
    }
}

fn target_config(base: &str, workspaces: Value) -> EffectiveConfig {
    EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: json!({
            "skills":[{"name":"fixture","device":"source","path":SKILL}],
            "devices":{"list":[
                {"id":"source","type":"http","device_id":DEVICE,"root":ROOT,"base_url":base,"token":{"$secret":{}}},
                {"id":"target","type":"http","device_id":DEVICE,"root":ROOT,"base_url":base,"token":{"$secret":{}}}
            ]},
            "workspaces":workspaces,
            "permission":{"description":"fixture","presence":"attended","attitude":"cautious",
                "paths":{"write":{"allow":[]}},"rules":[{"tools":"Skill","decision":"ask"}]}
        })
        .as_object()
        .unwrap()
        .clone()
        .into(),
    }
}

fn target_call(device: Option<Arg>) -> ToolCall {
    let mut arguments = [("skill".into(), Arg::String("fixture".into()))]
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
    if let Some(device) = device {
        arguments.insert("device_id".into(), device);
    }
    ToolCall {
        id: "fixture-call".into(),
        name: NAME.into(),
        arguments,
        side_effect: false,
        ..ToolCall::default()
    }
}

struct TargetAuthority;

impl super::super::DeviceAuthority for TargetAuthority {
    fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(std::future::ready(Some(self::principal())))
    }

    fn authorize_approved<'a>(
        &'a self,
        _: &'a anywhere_engine_store::store::ConfigProvenance,
    ) -> PortFuture<'a, bool> {
        Box::pin(std::future::ready(true))
    }
}

struct TargetCredential;

impl super::super::OpenCredential for TargetCredential {
    fn open(&self, _: &Value) -> Option<zeroize::Zeroizing<String>> {
        Some(zeroize::Zeroizing::new(TOKEN.into()))
    }
}

#[tokio::test]
async fn skill_requires_a_configured_target_reference_before_device_io() {
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    let config = target_config("http://127.0.0.1:1", Value::Null);
    let schema = declaration(&config).unwrap().parameters;
    let empty = EffectiveConfig { source_seq: NonZeroU64::MIN, value: Default::default() };
    assert!(declaration(&empty).unwrap().parameters["properties"]["device_id"].get("enum").is_none());
    for invalid in [None, Some(Arg::Null), Some(Arg::String(" ".into()))] {
        assert!(matches!(prepare(&bound, &config, &target_call(invalid)).await, ToolAuthorization::InvalidParams { .. }));
    }
    for unknown in [DEVICE, "Target", " target "] {
        let outcome = prepare(&bound, &config, &target_call(Some(Arg::String(unknown.into())))).await;
        assert!(matches!(outcome, ToolAuthorization::Deny { basis, .. } if basis["code"] == "DEVICE_NOT_FOUND"));
    }
    assert_eq!(schema["required"], json!(["skill", "device_id"]));
    assert_eq!(schema["properties"]["device_id"]["type"], "string");
    assert_eq!(schema, declaration(&empty).unwrap().parameters);
}

#[tokio::test]
async fn skill_approval_freezes_the_explicit_target_independently_of_workspaces() {
    let device = DeviceFixture::new(ReplyMode::Known);
    let http = HttpFixture::start(device.clone()).await;
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    bound.agent_role().set(true).unwrap();
    for workspaces in [Value::Null, json!({"active":"other","list":[
        {"id":"other","device":"target","path":"/absent-on-source"}
    ]})] {
        let config = target_config(&http.base, workspaces);
        let call = target_call(Some(Arg::String("source".into())));
        let outcome = prepare(&bound, &config, &call).await;
        let (action, basis) = match outcome {
            ToolAuthorization::Ask { action, basis, .. } => (action, basis),
            ToolAuthorization::Deny { basis, reason } => panic!("unexpected denial: {reason}: {basis:?}"),
            _ => panic!("expected approval for an explicit target without an active local workspace"),
        };
        assert_eq!(action.arguments, json!({"skill":"fixture","device_id":"source"}).as_object().unwrap().clone());
        let facts = action.device_directories.as_ref().unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts["source"]["source"], SKILL);
        assert_eq!(facts["source"]["body"], format!("{SKILL}/SKILL.md"));
        let provenance = anywhere_engine_store::store::ConfigProvenance {
            product_id: "fixture-product".into(),
            product_auth_version: 7,
            product_key_version: 3,
        };
        let approval_for = |action| ApprovedTool {
            block_id: "approval",
            started_seq: 1,
            format_version: 1,
            action,
            reason: &basis,
            provenance: &provenance,
        };
        use anywhere_engine_runtime::execution::ApprovedToolAuthorization;
        assert!(matches!(approval::revalidate(&bound, &config, &call, &approval_for(&action)).await, ApprovedToolAuthorization::Allow));
        let different_target = target_call(Some(Arg::String("target".into())));
        assert!(matches!(approval::revalidate(&bound, &config, &different_target, &approval_for(&action)).await, ApprovedToolAuthorization::Deny { .. }));
        let mut legacy_action = action.clone();
        legacy_action.arguments.remove("device_id");
        assert!(matches!(approval::revalidate(&bound, &config, &target_call(None), &approval_for(&legacy_action)).await, ApprovedToolAuthorization::Deny { .. }));
    }
    assert_eq!(*device.operations.lock().unwrap(), ["capabilities", "file.stat", "capabilities", "file.stat"]);
}

// @scenario device-reference-binding@bbc6a31e00e4985b
#[tokio::test]
async fn skill_uses_the_effective_connection_not_the_reference_for_in_place_loading() {
    let source = DeviceFixture::new(ReplyMode::Known);
    let other = DeviceFixture::new(ReplyMode::Known);
    let first = HttpFixture::start(source.clone()).await;
    let second = HttpFixture::start(other.clone()).await;
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    bound.agent_role().set(true).unwrap();
    let call = target_call(Some(Arg::String("target".into())));
    let mut config = target_config(&first.base, Value::Null);
    let definitions = &mut Arc::make_mut(&mut config.value).get_mut("devices").unwrap()["list"];
    definitions[0]["root"] = json!("/source-data");
    definitions[1]["token"] = json!({"$secret":{"envelope":"resealed"}});
    definitions[1]["base_url"] = json!(format!("{}/", first.base));
    let ToolAuthorization::Ask { action, .. } = prepare(&bound, &config, &call).await else {
        panic!("expected an in-place approval");
    };
    let facts = action.device_directories.unwrap();
    assert_eq!(facts.len(), 1);
    assert_eq!(facts["target"]["body"], format!("{SKILL}/SKILL.md"));
    assert_eq!(*source.operations.lock().unwrap(), ["capabilities", "file.stat"]);
    Arc::make_mut(&mut config.value).get_mut("devices").unwrap()["list"][1]["base_url"] = json!(second.base);
    let ToolAuthorization::Ask { action, .. } = prepare(&bound, &config, &call).await else {
        panic!("expected a separate target after changing the address");
    };
    let facts = action.device_directories.unwrap();
    assert_eq!(facts.len(), 2);
    assert_eq!(facts["target"]["asset_root"], ROOT);
    assert_eq!(facts["source"]["source"], SKILL);
    assert_eq!(*other.operations.lock().unwrap(), ["capabilities", "file.stat", "file.stat"]);
}

// @scenario skill-sync@49b8bb337291c381
// @scenario skill-loading-boundaries@9145dd8c2013c730
// @proves SW-03 SW-04 SW-05 PM-24
#[tokio::test]
async fn skill_cross_device_approval_freezes_the_version_directory_and_the_source() {
    let device = DeviceFixture::new(ReplyMode::Known);
    let http = HttpFixture::start(device.clone()).await;
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    bound.agent_role().set(true).unwrap();
    let target = HttpFixture::start(device.clone()).await;
    // `None` keeps the fixture's omitted version; a value declares it.
    let versioned = |version: Option<&str>| {
        let mut config = target_config(&http.base, Value::Null);
        Arc::make_mut(&mut config.value).get_mut("devices").unwrap()["list"][1]["base_url"] = json!(target.base);
        let mut entry = json!({"name":"fixture","device":"source","path":SKILL});
        if let Some(version) = version {
            entry["version"] = json!(version);
        }
        Arc::make_mut(&mut config.value).insert("skills".into(), json!([entry]));
        config
    };
    let config = versioned(Some("v7"));
    let call = target_call(Some(Arg::String("target".into())));
    let outcome = prepare(&bound, &config, &call).await;
    let (action, basis) = match outcome {
        ToolAuthorization::Ask { action, basis, .. } => (action, basis),
        ToolAuthorization::Deny { basis, reason } => panic!("unexpected denial: {reason}: {basis:?}"),
        _ => panic!("expected approval for a cross-Device skill"),
    };
    assert_eq!(action.arguments, json!({"skill":"fixture","device_id":"target"}).as_object().unwrap().clone());
    // The approval freezes both Device bindings, the source directory and the
    // target's data root. The version directory is not stored: it is derived
    // from the declared version when the frozen facts are checked, so a copy is
    // only ever read from or published to the currently declared version path.
    // `None` evidence fields are written as null, so "absent" means null here.
    let absent = |value: &Value| value.is_null();
    let facts = action.device_directories.as_ref().unwrap();
    assert_eq!(facts.len(), 2);
    assert_eq!(facts["source"]["source"], SKILL);
    assert!(absent(&facts["source"]["asset_root"]) && absent(&facts["source"]["body"]));
    assert_eq!(facts["target"]["asset_root"], ROOT);
    assert!(absent(&facts["target"]["source"]) && absent(&facts["target"]["body"]));
    assert!(facts["target"].get("workspaces").is_none());
    let args = Arguments::read(&call).unwrap();
    let selection = Selection::read(&config, args)
        .ok()
        .expect("the declared skill resolves");
    assert_eq!(selection.version_path, "skills/fixture/v7");
    let provenance = anywhere_engine_store::store::ConfigProvenance {
        product_id: "fixture-product".into(),
        product_auth_version: 7,
        product_key_version: 3,
    };
    let approved = ApprovedTool {
        block_id: "approval",
        started_seq: 1,
        format_version: 1,
        action: &action,
        reason: &basis,
        provenance: &provenance,
    };
    let frozen = approval::frozen(&selection, &call, &approved, selection.in_place(&TargetCredential))
        .ok()
        .expect("the approval freezes this call");
    assert_eq!(
        frozen.paths.asset_parent.as_deref(),
        Some("/fixture-data/assets/skills/fixture/v7")
    );
    assert_eq!(frozen.paths.source.as_deref(), Some(SKILL));
    assert!(frozen.paths.body.is_none());
    use anywhere_engine_runtime::execution::ApprovedToolAuthorization;
    assert!(matches!(approval::revalidate(&bound, &config, &call, &approved).await, ApprovedToolAuthorization::Allow));
    // The frozen parent is derived from the declared version, so the execution
    // time check always compares the Device's actual location against the
    // version the call currently declares.
    for (declared, expected) in [
        (Some("v8"), "/fixture-data/assets/skills/fixture/v8"),
        (None, "/fixture-data/assets/skills/fixture/v-default"),
    ] {
        let revised = versioned(declared);
        let args = Arguments::read(&call).unwrap();
        let selection = Selection::read(&revised, args)
            .ok()
            .expect("the revised declaration resolves");
        let frozen = approval::frozen(&selection, &call, &approved, selection.in_place(&TargetCredential))
            .ok()
            .expect("the approval still describes the revised call");
        assert_eq!(frozen.paths.asset_parent.as_deref(), Some(expected));
    }
    // Evidence whose frozen data root is not a canonical path is refused.
    let mut tampered = action.clone();
    let directories = tampered.device_directories.as_mut().unwrap();
    directories.get_mut("target").unwrap()["asset_root"] = json!("relative/data");
    let tampered = ApprovedTool {
        block_id: "approval",
        started_seq: 1,
        format_version: 1,
        action: &tampered,
        reason: &basis,
        provenance: &provenance,
    };
    assert!(approval::frozen(&selection, &call, &tampered, selection.in_place(&TargetCredential)).is_err());
}

// @scenario skill-sync@49b8bb337291c381
// @proves SW-05
#[tokio::test]
async fn skill_approval_accepts_a_copy_inside_an_inactive_target_workspace() {
    let device = DeviceFixture::new(ReplyMode::Known);
    let http = HttpFixture::start(device.clone()).await;
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    bound.agent_role().set(true).unwrap();
    let target = HttpFixture::start(device.clone()).await;
    let mut config = target_config(&http.base, json!({"active":"other","list":[
        {"id":"other","device":"source","path":"/workspace"},
        {"id":"protected","device":"target","path":ROOT}
    ]}));
    Arc::make_mut(&mut config.value).get_mut("devices").unwrap()["list"][1]["base_url"] = json!(target.base);
    let outcome = prepare(&bound, &config, &target_call(Some(Arg::String("target".into())))).await;
    let ToolAuthorization::Ask { action, .. } = outcome else { panic!("expected approval for overlapping roots") };
    let facts = action.device_directories.unwrap();
    assert_eq!(facts["target"]["asset_root"], ROOT);
    assert_eq!(facts["source"]["source"], SKILL);
    assert_eq!(*device.operations.lock().unwrap(), ["capabilities", "file.stat", "file.stat", "capabilities", "file.stat"]);
}

// @scenario skill-sync@49b8bb337291c381
// @proves SW-01 SW-04
#[test]
fn skill_rejects_a_name_that_is_not_one_path_segment() {
    for name in ["a/b", "a\\b", "a:b", "a\nb", "a\u{7f}", ".", "..", "a.", ".a"] {
        let config = EffectiveConfig {
            source_seq: NonZeroU64::MIN,
            value: json!({"skills":[{"name":name,"device":"hidden","path":SKILL}]})
                .as_object()
                .unwrap()
                .clone()
                .into(),
        };
        let outcome = skill_source(&config, name);
        if matches!(name, "a." | ".a") {
            // A dot inside a segment is an ordinary character.
            assert_eq!(outcome.ok(), Some((Some("hidden"), SKILL, "v-default")));
        } else {
            let error = outcome.err().unwrap_or_else(|| panic!("name {name:?} was accepted"));
            assert_eq!(error.source, "tool_config");
        }
    }
    let too_long = "n".repeat(256);
    let config = EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: json!({"skills":[{"name":too_long,"device":"hidden","path":SKILL}]})
            .as_object()
            .unwrap()
            .clone()
            .into(),
    };
    assert_eq!(
        skill_source(&config, &too_long).err().map(|error| error.source),
        Some("tool_config")
    );
}

// @scenario asset-atomic-publication@35ea79901752d0e7
// @proves DV-14 SW-04 SW-05
#[test]
fn skill_asset_target_accepts_only_the_exact_version_directory_as_a_landing() {
    // The landing rule is a pure path comparison: the receipt must be this
    // version's one directory, written canonically.
    assert!(AssetTarget::is_version_directory(DeviceOs::Posix, COPY, COPY));
    for rejected in [
        "/workspace/wrong",
        NESTED_COPY,
        "/fixture-data/assets/skills/fixture",
        "/fixture-data/assets/skills/fixture/v-default/..",
        "/fixture-data/assets/skills/fixture/v-default/.",
        "/fixture-data/assets/skills/fixture/../fixture/v-default",
        "/fixture-data/assets/skills/other/v-default",
        "/fixture-data/assets/skills/fixture/v-default/SKILL.md",
        "relative/v-default",
        "",
    ] {
        assert!(
            !AssetTarget::is_version_directory(DeviceOs::Posix, COPY, rejected),
            "landing {rejected} was accepted"
        );
    }
    // A Windows Device names the same directory with its own separators and
    // compares path segments case-insensitively (DV-02).
    let windows = "C:\\data\\assets\\skills\\fixture\\v-default";
    assert!(AssetTarget::is_version_directory(
        DeviceOs::Windows,
        windows,
        "c:\\DATA\\assets\\skills\\fixture\\v-default"
    ));
    assert!(AssetTarget::is_version_directory(DeviceOs::Windows, windows, "C:/data/assets/skills/fixture/v-default"));
    assert!(!AssetTarget::is_version_directory(
        DeviceOs::Windows,
        windows,
        "C:\\data\\assets\\skills\\fixture\\v-default\\copy-1"
    ));
    assert!(!AssetTarget::is_version_directory(DeviceOs::Windows, windows, "C:\\data\\assets\\skills\\fixture\\v-default\\..\\v-default"));
    // A POSIX Device is case-sensitive and does not treat `\` as a separator.
    let uppercased = COPY.replace("v-default", "V-DEFAULT");
    assert!(!AssetTarget::is_version_directory(DeviceOs::Posix, COPY, &uppercased));
    assert!(!AssetTarget::is_version_directory(DeviceOs::Posix, COPY, &format!("{COPY}\\copy-1")));
}

#[test]
fn skill_resolves_exact_name_only_and_rejects_corrupt_archive_payloads() {
    let config = EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: json!({"skills":[
            {"name":"fixture","device":"hidden","path":SKILL}
        ]})
        .as_object()
        .unwrap()
        .clone()
        .into(),
    };
    // An omitted version is `v-default` (SW-01); a null version is the same.
    assert_eq!(
        skill_source(&config, "fixture").ok(),
        Some((Some("hidden"), SKILL, "v-default"))
    );
    assert!(skill_source(&config, SKILL).is_err());
    let versioned = |version: Value| EffectiveConfig {
        source_seq: NonZeroU64::MIN,
        value: json!({"skills":[
            {"name":"fixture","device":"hidden","path":SKILL,"version":version}
        ]})
        .as_object()
        .unwrap()
        .clone()
        .into(),
    };
    assert_eq!(
        skill_source(&versioned(Value::Null), "fixture").ok(),
        Some((Some("hidden"), SKILL, "v-default"))
    );
    assert_eq!(
        skill_source(&versioned(json!("v3")), "fixture").ok(),
        Some((Some("hidden"), SKILL, "v3"))
    );
    // The rule is the machine contract's `AssetVersion` pattern: it forbids
    // separators, control characters and the two dot names, nothing else. A
    // blank-looking or dotted version is still one path segment.
    for valid in [" ", "  ", "...", "v 3", "a.b", "é", "-"] {
        assert_eq!(
            skill_source(&versioned(json!(valid)), "fixture").ok(),
            Some((Some("hidden"), SKILL, valid)),
            "{valid:?} is one path segment"
        );
    }
    // A declared version must be one path segment. Anything that would change
    // where the copy lands, or that is not a name at all, is refused (SW-01).
    let longest = "v".repeat(255);
    assert_eq!(
        skill_source(&versioned(json!(longest)), "fixture").ok(),
        Some((Some("hidden"), SKILL, longest.as_str()))
    );
    for invalid in [
        json!(""),
        json!("."),
        json!(".."),
        json!("v3/next"),
        json!("v3\\next"),
        json!("v3:next"),
        json!("v3\n"),
        json!("v3\u{7f}"),
        json!("v3\u{0}"),
        json!("\u{e9}\u{e9}".to_owned() + &"v".repeat(254)),
        json!(7),
        json!(true),
        json!(["v3"]),
        json!({"value":"v3"}),
    ] {
        let error = skill_source(&versioned(invalid.clone()), "fixture")
            .err()
            .unwrap_or_else(|| panic!("version {invalid} was accepted"));
        assert_eq!(error.source, "tool_config");
    }
    for (byte_length, hash, data) in [
        (1, "incorrect", "YQ=="),
        (2, "incorrect", "YQ=="),
        (MAX_ASSET_BYTES + 1, "incorrect", ""),
    ] {
        let bad = AssetPackReceipt::Inline {
            byte_length,
            content_hash: hash.into(),
            data_b64: data.into(),
        };
        let error = bad.verify().map(|_| ()).unwrap_err();
        assert_eq!(error, DeviceError::invalid_receipt(), "byte_length {byte_length}");
    }
    // The declared length and the base64 envelope must describe the same
    // bytes, and the hash must be the SHA-256 of exactly those bytes.
    let archive = fixture_archive();
    for (byte_length, content_hash, data_b64) in [
        // A length that does not match the decoded bytes.
        (archive.len() - 1, format!("{:x}", Sha256::digest(&archive)), STANDARD.encode(&archive)),
        // A hash of other bytes than the ones carried.
        (archive.len(), format!("{:x}", Sha256::digest(b"other")), STANDARD.encode(&archive)),
        // A hash that is not a digest at all.
        (archive.len(), "incorrect".into(), STANDARD.encode(&archive)),
        // Base64 that is not the canonical encoding of the declared length.
        (archive.len(), format!("{:x}", Sha256::digest(&archive)), "not base64!".into()),
    ] {
        let bad = AssetPackReceipt::Inline {
            byte_length,
            content_hash,
            data_b64,
        };
        assert_eq!(bad.verify().map(|_| ()).unwrap_err(), DeviceError::invalid_receipt());
    }
    let good = AssetPackReceipt::Inline {
        byte_length: archive.len(),
        content_hash: format!("{:x}", Sha256::digest(&archive)),
        data_b64: STANDARD.encode(&archive),
    };
    assert_eq!(good.verify().unwrap().0, archive);
    assert!(
        serde_json::from_value::<AssetPackReceipt>(json!({"delivery":"stream","byte_length":0,
        "content_hash":"0".repeat(64),"stream_id":"fixture"}))
        .is_err()
    );
    // DV-14: the receipt names no format. A Device that still reports one is
    // not speaking the contract, retired skill formats included.
    for retired in ["mcp-directory-v1", "skill-v1"] {
        assert!(
            serde_json::from_value::<AssetPackReceipt>(json!({"delivery":"inline","byte_length":0,
            "content_hash":format!("{:x}", Sha256::digest(b"")), "data_b64":"", "format":retired}))
            .is_err(),
            "{retired} is not a directory-v1 receipt"
        );
    }
}

// @scenario skill-sync@49b8bb337291c381
// @scenario asset-atomic-publication@35ea79901752d0e7
// @proves SW-08 DV-14
#[test]
fn skill_engine_appends_its_own_manifest_to_the_packed_directory() {
    // Read back the last member of a `directory-v1` archive.
    fn last_entry(bytes: &[u8]) -> (u8, u16, String, Vec<u8>) {
        let entries = directory_entries_with_kinds(bytes).unwrap();
        let (kind, execute, path, content) = entries.last().unwrap();
        (*kind, *execute, path.clone(), content.clone())
    }
    // A directory with a nested file and an explicit empty-directory member
    // (kind 0), as the Device packs it.
    let mut source = b"DIRV\x01".to_vec();
    source.push(0);
    source.extend_from_slice(&0_u16.to_le_bytes());
    source.extend_from_slice(&4_u32.to_le_bytes());
    source.extend_from_slice(b"refs");
    source.extend_from_slice(&0_u64.to_le_bytes());
    push_entry(&mut source, "SKILL.md", b"---\nname: fixture\n---\n");
    push_entry(&mut source, "refs/fixture.txt", b"asset fixture");
    // One member keeps its execute bits.
    let mut executable = b"DIRV\x01".to_vec();
    executable.push(1);
    executable.extend_from_slice(&0o101_u16.to_le_bytes());
    executable.extend_from_slice(&3_u32.to_le_bytes());
    executable.extend_from_slice(b"run");
    executable.extend_from_slice(&2_u64.to_le_bytes());
    executable.extend_from_slice(b"sh");

    for (bytes, entries, members) in [
        (source, vec!["SKILL.md", "refs/fixture.txt"], 3),
        (executable, vec!["run"], 1),
    ] {
        let declared = PackedAsset(bytes.clone()).with_manifest("fixture", "v7").unwrap();
        // The source members are untouched; the manifest is one more ordinary
        // member at the end of the same archive.
        assert!(declared.0.starts_with(&bytes), "the packed members are kept byte for byte");
        assert_eq!(directory_entries(&bytes).unwrap(), entries);
        let (kind, execute, path, content) = last_entry(&declared.0);
        assert_eq!((kind, execute), (1, 0), "the manifest is a non-executable regular file");
        assert_eq!(path, MANIFEST);
        let manifest: Value = serde_json::from_slice(&content).unwrap();
        assert_eq!(
            manifest,
            json!({"name":"fixture", "version":"v7", "entries":entries}),
            "name, version and the relative member paths (SW-08)"
        );
        // The manifest is a packing declaration, never a landing record (SW-08).
        assert!(manifest.get("landed_at").is_none());
        // Only regular files are listed; directory members are not entries.
        assert!(!manifest["entries"].as_array().unwrap().iter().any(|e| e == "refs"));
        assert_eq!(directory_entries_with_kinds(&declared.0).unwrap().len(), members + 1);
        // The hash is that of the bytes actually sent, manifest included.
        assert_eq!(declared.content_hash(), format!("{:x}", Sha256::digest(&declared.0)));
        assert_eq!(declared.len(), declared.0.len());
    }

    // The name is reserved for the Engine's declaration. A source directory
    // that already carries a `MANIFEST.json` at its root is refused before
    // anything is sent: two members cannot share one path, and the Engine's
    // declaration is not overwritten.
    let mut reserved = b"DIRV\x01".to_vec();
    push_entry(&mut reserved, "SKILL.md", b"---\nname: fixture\n---\n");
    push_entry(&mut reserved, MANIFEST, b"{}");
    let error = PackedAsset(reserved).with_manifest("fixture", "v-default").map(|_| ()).unwrap_err();
    assert_eq!(error.code, "INVALID_ARGUMENT");
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    // The same name in a subdirectory is a different path and is not reserved.
    let mut nested = b"DIRV\x01".to_vec();
    push_entry(&mut nested, "nested/MANIFEST.json", b"{}");
    let declared = PackedAsset(nested).with_manifest("fixture", "v-default").unwrap();
    assert_eq!(
        directory_entries(&declared.0).unwrap(),
        ["nested/MANIFEST.json", MANIFEST]
    );
    // A look-alike name is not the reserved one.
    let mut other = b"DIRV\x01".to_vec();
    push_entry(&mut other, "MANIFEST.json.bak", b"{}");
    assert!(PackedAsset(other).with_manifest("fixture", "v-default").is_ok());
}

// @scenario asset-atomic-publication@35ea79901752d0e7
// @proves DV-14 SW-08
#[test]
fn skill_refuses_a_pack_that_is_not_one_complete_directory_archive() {
    // The Engine writes its manifest into the archive, so the bytes must be
    // one complete `directory-v1` archive before anything is published.
    let mut source = b"DIRV\x01".to_vec();
    push_entry(&mut source, "SKILL.md", b"body");
    let complete = source.clone();
    for (label, bytes) in [
        // The retired skill archive has no header.
        ("without header", complete[5..].to_vec()),
        // The retired MCP package magic is not `directory-v1`.
        ("retired magic", {
            let mut bytes = b"MCPD\x01".to_vec();
            bytes.extend_from_slice(&complete[5..]);
            bytes
        }),
        ("a later version", {
            let mut bytes = b"DIRV\x02".to_vec();
            bytes.extend_from_slice(&complete[5..]);
            bytes
        }),
        ("truncated content", complete[..complete.len() - 2].to_vec()),
        ("truncated path length", {
            let mut bytes = b"DIRV\x01".to_vec();
            bytes.push(1);
            bytes.extend_from_slice(&0_u16.to_le_bytes());
            bytes.extend_from_slice(&4_u32.to_le_bytes());
            bytes.extend_from_slice(b"SK");
            bytes
        }),
        ("not utf-8 path", {
            let mut bytes = b"DIRV\x01".to_vec();
            bytes.push(1);
            bytes.extend_from_slice(&0_u16.to_le_bytes());
            bytes.extend_from_slice(&2_u32.to_le_bytes());
            bytes.extend_from_slice(&[0xff, 0xfe]);
            bytes.extend_from_slice(&0_u64.to_le_bytes());
            bytes
        }),
    ] {
        let error = PackedAsset(bytes).with_manifest("fixture", "v-default").map(|_| ()).unwrap_err();
        // The Device's pack already passed its own hash check, so bytes that
        // are not a complete archive are a protocol violation on its side.
        assert_eq!(error, DeviceError::invalid_receipt(), "{label}");
    }
    // An archive with no regular file is still a complete archive.
    let empty = PackedAsset(b"DIRV\x01".to_vec()).with_manifest("fixture", "v-default").unwrap();
    assert_eq!(directory_entries(&empty.0).unwrap(), [MANIFEST]);
}

// @scenario asset-atomic-publication@35ea79901752d0e7
// @scenario tool-device-request-identities@b4ebb9fb3baaedcb
// @proves DV-14 SW-04
#[tokio::test]
async fn skill_unpack_receipt_must_report_the_archive_bytes_that_were_sent() {
    let principal = principal();
    let scope = scope(&principal);
    // A complete receipt whose hash is not the hash of the bytes this
    // transfer sent: the Device landed something else, so the publication is
    // not confirmed and nothing is read from the copy (DV-14).
    {
        let mode = ReplyMode::WrongHash;
        let device = DeviceFixture::new(mode);
        let http = HttpFixture::start(device.clone()).await;
        let binding = http_binding(&http, &scope).await;
        let target = AssetTarget::prepare(
            &binding,
            &scope,
            &str::to_owned,
            VERSION_PATH,
            AssetUse::Publish,
        )
        .await
        .unwrap();
        let FileBinding::Http(remote) = &binding else {
            unreachable!()
        };
        let authorize = || std::future::ready(Ok(()));
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        let bytes = remote
            .asset_pack(&scope, "pack-hash", SKILL, deadline, authorize)
            .await
            .unwrap()
            .with_manifest("fixture", "v-default")
            .unwrap();
        let result = remote
            .asset_unpack(&scope, "unpack-hash", &target, &bytes, deadline, authorize)
            .await;
        let error = result.map(|_| ()).unwrap_err();
        // The request was sent and the Device answered, so the outcome of the
        // landing is unknown: the copy may exist, but not as confirmed bytes.
        assert_eq!(error.dispatch_stage, DispatchStage::Sent);
        assert_eq!(error.result_certainty, Certainty::Unknown);
        assert_eq!(error.uncertain(), true);
        assert_eq!(error.code, "RESULT_UNKNOWN", "{mode:?}");
        assert_eq!(error.receipt_verified, false, "{mode:?}");
        assert!(
            !device.operations.lock().unwrap().iter().any(|op| op == "file.read"),
            "{mode:?}: nothing is read from an unconfirmed copy"
        );
    }
    // A receipt without `content_hash` is not a contract reply at all: it
    // fails to deserialize before any landing is confirmed, so the Engine
    // reports the protocol violation and the outcome stays unknown.
    {
        let mode = ReplyMode::MissingHash;
        let device = DeviceFixture::new(mode);
        let http = HttpFixture::start(device.clone()).await;
        let binding = http_binding(&http, &scope).await;
        let target = AssetTarget::prepare(
            &binding,
            &scope,
            &str::to_owned,
            VERSION_PATH,
            AssetUse::Publish,
        )
        .await
        .unwrap();
        let FileBinding::Http(remote) = &binding else {
            unreachable!()
        };
        let authorize = || std::future::ready(Ok(()));
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        let bytes = remote
            .asset_pack(&scope, "pack-missing-hash", SKILL, deadline, authorize)
            .await
            .unwrap()
            .with_manifest("fixture", "v-default")
            .unwrap();
        let error = remote
            .asset_unpack(&scope, "unpack-missing-hash", &target, &bytes, deadline, authorize)
            .await
            .map(|_| ())
            .unwrap_err();
        assert_eq!(error, DeviceError::invalid_receipt(), "{mode:?}");
        assert_eq!(error.code, "DEVICE_PROTOCOL_VIOLATION");
        assert_eq!(error.dispatch_stage, DispatchStage::Sent);
        assert_eq!(error.result_certainty, Certainty::Unknown);
        assert!(
            !device.operations.lock().unwrap().iter().any(|op| op == "file.read"),
            "nothing is read from an unconfirmed copy"
        );
    }
    // The retired pack format is refused the same way.
    let device = DeviceFixture::new(ReplyMode::RetiredFormat);
    let http = HttpFixture::start(device.clone()).await;
    let binding = http_binding(&http, &scope).await;
    let FileBinding::Http(remote) = &binding else {
        unreachable!()
    };
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    let error = remote
        .asset_pack(&scope, "pack-format", SKILL, deadline, authorize)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(error, DeviceError::invalid_receipt());
    assert!(!device.operations.lock().unwrap().iter().any(|op| op == "asset.unpack"));
}

// @scenario skill-sync@49b8bb337291c381
// @proves DV-14 SW-04
#[tokio::test]
async fn skill_asset_target_declares_the_complete_assets_path() {
    let principal = principal();
    let scope = scope(&principal);
    let device = DeviceFixture::new(ReplyMode::Known);
    let http = HttpFixture::start(device.clone()).await;
    let binding = http_binding(&http, &scope).await;
    // The Engine owns the layout: the complete path under the data root,
    // `assets/` first, then the version path. Each segment is one declared
    // segment, so nothing can escape or alias the root.
    for (name, expected) in [
        ("assets/skills/fixture/v-default", COPY),
        ("assets/skills/fixture/v7", "/fixture-data/assets/skills/fixture/v7"),
        // The same rule covers an MCP program package (TL-34).
        ("assets/mcp/fixture/rev-2", "/fixture-data/assets/mcp/fixture/rev-2"),
    ] {
        let target = AssetTarget::prepare(
            &binding,
            &scope,
            &str::to_owned,
            name,
            AssetUse::Publish,
        )
        .await
        .unwrap();
        assert_eq!(target.namespace(), name);
        assert_eq!(target.parent(), expected);
        assert_eq!(target.root(), ROOT);
    }
    let before = device.operations.lock().unwrap().len();
    for rejected in [
        // The version path without the Engine's `assets/` prefix.
        "skills/fixture/v-default",
        "fixture/rev-1",
        // An absolute path, or one that escapes or aliases the root.
        "/assets/skills/fixture/v-default",
        "assets/skills/../fixture/v-default",
        "assets/skills/./fixture/v-default",
        "assets/skills//v-default",
        "assets/skills/fixture/v-default/",
        "assets/",
        "assets",
        "",
        // Separator ambiguity and reserved names are not path segments.
        "assets/skills/fixture\\v-default",
        "assets/skills/fixture:v-default",
    ] {
        let error = AssetTarget::prepare(
            &binding,
            &scope,
            &str::to_owned,
            rejected,
            AssetUse::Publish,
        )
        .await
        .map(|_| ())
        .unwrap_err();
        assert_eq!(error.code, "INVALID_ARGUMENT", "{rejected:?}");
        assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    }
    // A rejected shape is refused before any Device I/O.
    assert_eq!(device.operations.lock().unwrap().len(), before);
    // `AssetTarget` validates generic path safety only (DV-14): how many
    // segments and what they mean is the caller's declaration, so any
    // well-formed `assets/…` path is a valid target. The skill layout
    // (`skills/<name>/<version>`) is produced in exactly one place.
    let declared = target_config("http://127.0.0.1:1", Value::Null);
    let call = target_call(Some(Arg::String("target".into())));
    let selection = match Selection::read(
        &declared,
        Arguments::read(&call).unwrap(),
    ) {
        Ok(selection) => selection,
        Err(error) => panic!("the declared skill resolves: {}", error.reason),
    };
    assert_eq!(selection.version_path, "skills/fixture/v-default");
    assert_eq!(selection.asset_path(), VERSION_PATH);
    assert!(selection.asset_path().starts_with("assets/skills/"));
}

// @scenario asset-atomic-publication@35ea79901752d0e7
// @proves DV-14
#[test]
fn skill_unpack_receipt_requires_the_content_hash() {
    // DV-14: the publication receipt carries the path and the SHA-256 of the
    // submitted archive bytes. A receipt without it is not a contract reply.
    assert!(
        serde_json::from_value::<AssetUnpackReceipt>(json!({"path":COPY})).is_err()
    );
    assert!(
        serde_json::from_value::<AssetUnpackReceipt>(json!({"path":COPY,"format":"skill-v1","content_hash":"0".repeat(64)}))
            .is_err()
    );
    let receipt: AssetUnpackReceipt =
        serde_json::from_value(json!({"path":COPY,"content_hash":"0".repeat(64)})).unwrap();
    assert_eq!(receipt.path, COPY);
    assert_eq!(receipt.content_hash, "0".repeat(64));
}

// @proves DV-35 SW-03
#[test]
fn binding_reuse_checks_effective_credential_and_transport_before_borrowing_a_device() {
    struct Credentials;
    impl super::super::OpenCredential for Credentials {
        fn open(&self, value: &Value) -> Option<zeroize::Zeroizing<String>> {
            let token = match value["$secret"].as_str()? {
                "first" | "resealed" => "fixture-one",
                "second" => "fixture-two",
                _ => return None,
            };
            Some(zeroize::Zeroizing::new(token.into()))
        }
    }
    let ws = |id: &str, route: &str, token: &str| DeviceConfig::Ws(WsConfig {
        id: id.into(), endpoint: format!("dep_{}", route.repeat(32)),
        root: format!("/{id}"), token: json!({"$secret":token}), device_id: None,
    });
    let first = ws("main", "a", "first");
    assert!(first.same_connection(&ws("alias", "a", "resealed"), &Credentials));
    assert!(!first.same_connection(&ws("main", "b", "first"), &Credentials));
    assert!(!first.same_connection(&ws("main", "a", "second"), &Credentials));
    assert!(!first.same_connection(&ws("main", "a", "unavailable"), &Credentials));
    let http = |ca: &str| DeviceConfig::Http(HttpConfig {
        id: "main".into(), base_url: "https://device.invalid".into(), root: ROOT.into(),
        tls_ca_pem: Some(ca.into()), token: json!({"$secret":"first"}), device_id: None,
    });
    assert!(!first.same_connection(&http("ca1"), &Credentials));
    assert!(!http("ca1").same_connection(&http("ca2"), &Credentials));
}


// ---------------------------------------------------------------------------
// Chunked landing (DV-52, SW-05, SW-08, SV-13)
//
// A Skill sync whose package is larger than one Device request. The Engine
// reads the source `asset.pack` snapshot in chunks, forwards each chunk to the
// target's chunked `asset.unpack`, and appends its `MANIFEST.json` as the last
// chunk. Only the Device peers are scripted; the Engine side is the production
// `sync_chunked` / `land_whole` over the real `Connected` binding.
// ---------------------------------------------------------------------------

/// A `directory-v1` directory member: kind 0, no execute bits, a path, no
/// content (assets.json `entry_format`).
fn push_directory(bytes: &mut Vec<u8>, path: &str) {
    bytes.push(0);
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&(path.len() as u32).to_le_bytes());
    bytes.extend_from_slice(path.as_bytes());
    bytes.extend_from_slice(&0_u64.to_le_bytes());
}

/// Like `push_entry`, with explicit execute bits so a script keeps its mode.
fn push_entry_with_mode(bytes: &mut Vec<u8>, path: &str, execute: u16, content: &[u8]) {
    bytes.push(1);
    bytes.extend_from_slice(&execute.to_le_bytes());
    bytes.extend_from_slice(&(path.len() as u32).to_le_bytes());
    bytes.extend_from_slice(path.as_bytes());
    bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
    bytes.extend_from_slice(content);
}

/// A skill directory as the source Device packs it: `SKILL.md`, a script with
/// its execute bit, an explicit empty directory, and reference files large
/// enough that the whole package is more than three chunks (> 3 MiB).
fn large_fixture_archive() -> Vec<u8> {
    let mut bytes = b"DIRV\x01".to_vec();
    push_entry_with_mode(&mut bytes, "SKILL.md", 0, b"---\nname: fixture\n---\n");
    push_entry_with_mode(&mut bytes, "run.sh", 0o111, b"#!/bin/sh\necho fixture\n");
    push_directory(&mut bytes, "refs/empty");
    for index in 0..4 {
        push_entry_with_mode(
            &mut bytes,
            &format!("refs/notes-{index}.md"),
            0,
            &vec![b'a' + index as u8; ASSET_CHUNK_BYTES as usize],
        );
    }
    bytes
}

/// How the scripted source answers one `asset.pack` `read`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PackFault {
    None,
    /// The source explicitly refuses the `read` of the second chunk.
    RejectSecondRead,
}

/// How the scripted target answers the chunked `asset.unpack`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum UnpackFault {
    None,
    /// The receipt of the third `append` reports a wrong accumulated size.
    WrongAppendSize,
    /// The target refuses its `begin` outright, before anything is executed.
    RejectBegin,
    /// The target does its `begin`, then the reply is lost.
    LoseBeginReply,
}

/// One recorded Device request: the operation, its `mode`, and for an append
/// the decoded size of the chunk.
type Recorded = (String, String, usize);

/// A scripted Device peer of a chunked sync, served over HTTP by `HttpFixture`.
/// It answers the way a faithful Device would unless a fault is armed, records
/// every request in arrival order, and — as the target — assembles the
/// package chunk by chunk exactly as the contract says the temporary file
/// grows, so the landed bytes can be compared with the source.
struct ChunkPeer {
    /// The `directory-v1` bytes the source hands out.
    source: Vec<u8>,
    pack: PackFault,
    unpack: UnpackFault,
    /// Whether the Device declares the chunked-append mode in its
    /// capabilities (DV-52). Off, every `mode` request is unsupported.
    file_append: bool,
    requests: Mutex<Vec<Recorded>>,
    /// The package the target assembled, before commit publishes it.
    staging: Mutex<Vec<u8>>,
    /// The published copy, once `commit` accepted it.
    published: Mutex<Option<(Vec<u8>, String)>>,
    reads: std::sync::atomic::AtomicUsize,
    /// Whether the source snapshot is live, as a Device's entry table would
    /// have it: opened by `asset.pack begin`, closed by `asset.pack abort`.
    snapshot_live: std::sync::atomic::AtomicBool,
    /// How many times the target's append was aborted.
    target_aborts: std::sync::atomic::AtomicUsize,
    /// Set by the peer when it wants the connection dropped instead of a
    /// reply: a reply lost on the way back.
    drop_reply: std::sync::atomic::AtomicBool,
}

impl ChunkPeer {
    fn new(source: Vec<u8>, pack: PackFault, unpack: UnpackFault) -> Arc<Self> {
        Arc::new(Self {
            source,
            pack,
            unpack,
            file_append: true,
            requests: Mutex::new(Vec::new()),
            staging: Mutex::new(Vec::new()),
            published: Mutex::new(None),
            reads: std::sync::atomic::AtomicUsize::new(0),
            snapshot_live: std::sync::atomic::AtomicBool::new(false),
            target_aborts: std::sync::atomic::AtomicUsize::new(0),
            drop_reply: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Whether the source snapshot is still live on the scripted Device.
    fn snapshot_live(&self) -> bool {
        self.snapshot_live.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many times the Engine aborted the target's append.
    fn target_aborts(&self) -> usize {
        self.target_aborts.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    /// The request sequence with the role spelled out: `asset.pack …` is the
    /// source's, `asset.unpack …` the target's. A request with no `mode` is
    /// the one-shot shape and is printed bare.
    fn sequence(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(operation, mode, _)| {
                if mode.is_empty() { operation.clone() } else { format!("{operation} {mode}") }
            })
            .collect()
    }

    /// The decoded size of every `append` the target received, in order.
    fn append_sizes(&self) -> Vec<usize> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(operation, mode, _)| operation == "asset.unpack" && mode == "append")
            .map(|(_, _, size)| *size)
            .collect()
    }

    /// The copy the target published: its package and the hash it reported.
    fn published(&self) -> Option<(Vec<u8>, String)> {
        self.published.lock().unwrap().clone()
    }

    fn response(&self, wire: &Value) -> io::Result<Value> {
        Ok(self.answer(wire))
    }

    fn answer(&self, wire: &Value) -> Value {
        let operation = wire["operation"].as_str().unwrap();
        let params = &wire["params"];
        let mode = params["mode"].as_str().unwrap_or("").to_owned();
        self.requests.lock().unwrap().push((operation.to_owned(), mode.clone(), 0));
        let mut reply = json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,"request_id":wire["request_id"],
            "operation":operation,"request_fingerprint":http::fingerprint(wire).unwrap(),"state":"completed","result_certainty":"known"});
        if operation == "capabilities" {
            // The binding probe: the same facts the other fixtures state,
            // plus this Device's own declaration of the chunked-append mode.
            let mut facts = json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,
                "protocol_version":crate::device_contract::PROTOCOL_VERSION as u64});
            facts.as_object_mut().unwrap().extend(json!({
                "os":"posix", "directories":{},
                "directory_status":{"home":"missing","tmp":"missing","desktop":"missing","downloads":"missing",
                    "documents":"missing","pictures":"missing","music":"missing","movies":"missing"},
                "scan_no_follow_symlinks":true, "request_dedupe":false,
                "file_append":self.file_append,
                "admission_clock":{"domain":"device_runtime_monotonic","clock_id":"clock-1","sample_id":"sample-1",
                    "runtime_instance_id":RUNTIME,"probe_request_id":wire["request_id"],"device_sent_at":TIME,
                    "sample_expires_at":"2030-01-01T00:05:30.000Z","precision_ms":1,"max_rate_error_ppm":1000,
                    "default_admission_horizon_ms":30000,"max_admission_horizon_ms":300000},
            }).as_object().unwrap().clone());
            reply["result"] = facts;
            return reply;
        }
        assert_eq!(wire["runtime_instance_id"], RUNTIME);
        let reject = |reply: &mut Value, code: &str| {
            reply["state"] = json!("rejected");
            reply["result_certainty"] = json!("not_executed");
            reply["error"] = json!({"code":code,"detail":"isolated refusal"});
        };
        if !mode.is_empty() && !self.file_append {
            // What a Device that never learnt the mode does with one (DV-52).
            reject(&mut reply, "DEVICE_UNSUPPORTED");
            return reply;
        }
        match (operation, mode.as_str()) {
            ("file.stat", _) => {
                let path = params["path"].as_str().unwrap();
                reply["result"] = match path {
                    ROOT | "/workspace" | SKILL => {
                        json!({"exists":true,"resolved_path":path,"type":"dir","size":0,"modified_at":TIME})
                    }
                    _ => json!({"exists":false,"resolved_path":path}),
                };
            }
            ("asset.pack", "begin") => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["path"], SKILL);
                self.snapshot_live.store(true, std::sync::atomic::Ordering::SeqCst);
                reply["result"] = json!({
                    "append_id":"source-snapshot","byte_length":self.source.len(),
                    "content_hash":Self::digest(&self.source),
                });
            }
            // The snapshot's release is the primitive's own mode (DV-52): it
            // names the snapshot's id and the path its begin took.
            ("asset.pack", "abort") => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["path"], SKILL);
                assert_eq!(params["append_id"], "source-snapshot");
                assert!(params.get("name").is_none(), "asset.pack has no name parameter");
                self.snapshot_live.store(false, std::sync::atomic::Ordering::SeqCst);
                reply["result"] = json!({"aborted":true});
            }
            ("asset.pack", "read") => {
                assert_eq!(params["append_id"], "source-snapshot");
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                let read = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.pack == PackFault::RejectSecondRead && read == 1 {
                    reject(&mut reply, "INVALID_ARGUMENT");
                    return reply;
                }
                let end = (offset + length).min(self.source.len() as u64);
                let bytes = &self.source[offset as usize..end as usize];
                reply["result"] = json!({"delivery":"inline","size":self.source.len(),"byte_length":bytes.len(),
                    "offset":offset,"next_offset":end,"eof":end == self.source.len() as u64,
                    "data_b64":STANDARD.encode(bytes)});
            }
            ("asset.unpack", "begin") => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["name"], VERSION_PATH);
                assert!(params.get("data_b64").is_none(), "begin carries no bytes");
                if self.unpack == UnpackFault::RejectBegin {
                    reject(&mut reply, "RESOURCE_EXHAUSTED");
                    return reply;
                }
                *self.staging.lock().unwrap() = Vec::new();
                reply["result"] = json!({"append_id":"target-append"});
                if self.unpack == UnpackFault::LoseBeginReply {
                    // The Device opened the append; the reply never arrives.
                    self.drop_reply.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            ("asset.unpack", "append") => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["name"], VERSION_PATH);
                assert_eq!(params["append_id"], "target-append");
                let bytes = STANDARD.decode(params["data_b64"].as_str().unwrap()).unwrap();
                let mut requests = self.requests.lock().unwrap();
                *requests.last_mut().unwrap() = (operation.to_owned(), mode.clone(), bytes.len());
                drop(requests);
                let mut staging = self.staging.lock().unwrap();
                staging.extend_from_slice(&bytes);
                let mut size = staging.len() as u64;
                let count = self.append_sizes().len();
                if self.unpack == UnpackFault::WrongAppendSize && count == 3 {
                    size += 1;
                }
                reply["result"] = json!({"append_id":"target-append","size":size});
            }
            ("asset.unpack", "commit") => {
                assert_eq!(params["append_id"], "target-append");
                let staging = self.staging.lock().unwrap().clone();
                let declared = params["size"].as_u64().unwrap();
                let hash = params["content_hash"].as_str().unwrap();
                if declared != staging.len() as u64 || hash != Self::digest(&staging) {
                    reject(&mut reply, "INVALID_ARGUMENT");
                    return reply;
                }
                *self.published.lock().unwrap() = Some((staging.clone(), Self::digest(&staging)));
                reply["result"] = json!({"path":COPY,"content_hash":Self::digest(&staging)});
            }
            // The target's append is ended by its own primitive. A snapshot is
            // another primitive's entry: an unpack abort naming it is refused
            // by a faithful Device, so the fixture refuses it too.
            ("asset.unpack", "abort") => {
                assert_eq!(params["root"], ROOT);
                assert_eq!(params["name"], VERSION_PATH);
                assert_eq!(params["append_id"], "target-append", "an unpack abort names only the target's append");
                *self.staging.lock().unwrap() = Vec::new();
                self.target_aborts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                reply["result"] = json!({"aborted":true});
            }
            _ => panic!("unexpected fixture operation {operation} {mode}"),
        }
        reply
    }
}

impl ReverseDeviceClient for ChunkPeer {
    fn call<'a>(
        &'a self,
        _: &'a ProductGeneration,
        _: &'a str,
        _: endpoint::Path,
        _: Option<Map<String, Value>>,
        _: Option<&'a Generation>,
        _: Option<endpoint::SendDeadline<'a>>,
        _: Option<endpoint::SendGate<'a>>,
    ) -> PortFuture<'a, Result<endpoint::Reply, endpoint::Failure>> {
        panic!("the chunked fixture is served over HTTP only")
    }
}

/// Serve one `ChunkPeer` over HTTP, reusing `HttpFixture`'s server shape.
async fn serve(peer: Arc<ChunkPeer>) -> HttpFixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let accept = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let peer = peer.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let peer = peer.clone();
                    async move {
                        let result = if request.method() == Method::GET {
                            assert_eq!(request.uri().path(), "/v1/device/identity");
                            json!({"device_id":DEVICE,"runtime_instance_id":RUNTIME,
                                "protocol_version":crate::device_contract::PROTOCOL_VERSION as u64})
                        } else {
                            assert_eq!(request.uri().path(), "/v1/device");
                            let body = request.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
                            let wire: Value = serde_json::from_slice(&body)?;
                            assert_eq!(wire["device_id"], DEVICE);
                            let reply = peer.response(&wire)?;
                            if peer.drop_reply.load(std::sync::atomic::Ordering::SeqCst) {
                                // The reply is lost: the connection closes
                                // without answering, as a disconnected peer
                                // looks from the Engine's side.
                                return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
                            }
                            reply
                        };
                        Ok::<_, io::Error>(Response::builder().header("content-type", "application/json")
                            .body(Full::new(Bytes::from(serde_json::to_vec(&result).unwrap()))).unwrap())
                    }
                });
                let _ = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(socket), service).await;
            });
        }
    });
    HttpFixture { base, accept }
}

/// A progress recorder standing in for `live` (SV-13): the percent of every
/// report, in order, for the call and step it was asked about.
#[derive(Default)]
struct ProgressLog {
    reports: Mutex<Vec<(String, u64, String, u8)>>,
}

impl ProgressLog {
    /// The `tool_progress` hook `BoundDeviceTools::with_tool_progress` takes.
    fn hook(self: Arc<Self>) -> impl Fn(&str, u64, &str, u8, Option<&str>) + Sync {
        move |run, step, call, percent, label| {
            assert!(label.is_none(), "a Skill transfer reports a bare percentage");
            self.reports.lock().unwrap().push((run.to_owned(), step, call.to_owned(), percent))
        }
    }

    fn percents(&self) -> Vec<u8> {
        self.reports.lock().unwrap().iter().map(|(_, _, _, percent)| *percent).collect()
    }
}

/// Both ends of a chunked sync against scripted Devices. With one peer the
/// source and the target are two `Connected` bindings to the same scripted
/// Device, so the two roles are told apart in the request log by operation
/// alone; with two, the target Device can declare something different.
struct SyncFixture {
    source: Arc<ChunkPeer>,
    target: Arc<ChunkPeer>,
    /// Whether `target` is its own Device rather than a second binding to
    /// `source`.
    separate_target: bool,
}

impl SyncFixture {
    /// One Device serving both roles.
    fn one(source: Arc<ChunkPeer>) -> Self {
        Self { target: Arc::clone(&source), source, separate_target: false }
    }

    /// Two Devices: the target keeps its own request log and capabilities,
    /// and lands the same package because it is given the source's bytes.
    fn two(source: Arc<ChunkPeer>, target: Arc<ChunkPeer>) -> Self {
        Self { source, target, separate_target: true }
    }

    /// Every request both Devices saw, source first then target.
    fn sequence(&self) -> Vec<String> {
        let mut all = self.source.sequence();
        if self.separate_target {
            all.extend(self.target.sequence());
        }
        all
    }
}

/// Run the production `sync_chunked` against scripted Devices and hand back
/// its result with the peers and the progress log.
async fn run_sync_on(
    fixture: SyncFixture,
    with_progress: bool,
) -> (Result<String, TransferFailure>, Arc<ProgressLog>) {
    let SyncFixture { source, target, separate_target } = &fixture;
    // A separate target peer answers `asset.pack` from nothing: it is the
    // target. It only ever needs the source's bytes to check `commit`, and
    // those are already inside it when the caller built it.
    let source_http = serve(Arc::clone(source)).await;
    let own_target = separate_target.then(|| Arc::clone(target));
    let target_http = match &own_target {
        Some(target) => Some(serve(Arc::clone(target)).await),
        None => None,
    };
    let principal = principal();
    let scope = scope(&principal);
    let source_binding = http_binding(&source_http, &scope).await;
    let target_binding = match &target_http {
        Some(target) => http_binding(target, &scope).await,
        None => http_binding(&source_http, &scope).await,
    };
    let target_scope = AssetTarget::prepare(
        &target_binding,
        &scope,
        &str::to_owned,
        VERSION_PATH,
        AssetUse::Publish,
    )
    .await
    .unwrap();
    let FileBinding::Http(source_remote) = &source_binding else { unreachable!() };
    let FileBinding::Http(target_remote) = &target_binding else { unreachable!() };
    let source_end = AssetEnd::Http(source_remote, &scope);
    let target_end = AssetEnd::Http(target_remote, &scope);
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    let ids = TransferIds { pack: "pack", unpack: "unpack" };
    let progress_log = Arc::new(ProgressLog::default());
    let hook = with_progress.then(|| Arc::clone(&progress_log).hook());
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    let bound = match hook.as_ref() {
        Some(hook) => bound.with_tool_progress(hook),
        None => bound,
    };
    let progress = with_progress.then(|| SkillProgress { tools: &bound, run_id: "fixture-run", step: 7 });
    let result = sync_chunked(
        &source_end,
        SKILL,
        ROOT,
        &target_end,
        &target_scope,
        "fixture",
        "v-default",
        progress.as_ref(),
        "fixture-call",
        &ids,
        deadline,
        &authorize,
    )
    .await;
    (result, progress_log)
}

/// The common case: one scripted Device serves both ends.
async fn run_sync(
    source: Vec<u8>,
    pack: PackFault,
    unpack: UnpackFault,
    with_progress: bool,
) -> (Result<String, TransferFailure>, Arc<ChunkPeer>, Arc<ProgressLog>) {
    let peer = ChunkPeer::new(source, pack, unpack);
    let (result, log) = run_sync_on(SyncFixture::one(Arc::clone(&peer)), with_progress).await;
    (result, peer, log)
}

/// Decode a `directory-v1` archive into (kind, execute, path, content).
fn members(bytes: &[u8]) -> Vec<(u8, u16, String, Vec<u8>)> {
    directory_entries_with_kinds(bytes).expect("a well-formed directory-v1 archive")
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-14 DV-52 SW-05 SW-08
#[tokio::test]
async fn skill_lands_a_package_larger_than_three_chunks_byte_for_byte_by_chunked_append() {
    let source = large_fixture_archive();
    assert!(
        source.len() as u64 > ASSET_CHUNK_BYTES * 3,
        "the fixture must exceed three chunks ({} bytes)",
        source.len()
    );
    let (landed, peer, _) = run_sync(source.clone(), PackFault::None, UnpackFault::None, false).await;
    assert_eq!(landed.unwrap(), COPY);
    // The published package is the source byte for byte with the manifest
    // appended as the very last entry, nothing else changed.
    let (published, reported) = peer.published().expect("the copy was published");
    assert_eq!(reported, format!("{:x}", Sha256::digest(&published)));
    assert!(published.starts_with(&source), "the packed members are kept byte for byte");
    let all = members(&published);
    let (kind, execute, path, content) = all.last().unwrap();
    assert_eq!((*kind, *execute), (1, 0), "the manifest is the last entry, a non-executable regular file");
    assert_eq!(path, MANIFEST);
    let manifest: Value = serde_json::from_slice(content).unwrap();
    // Every regular file of the source, in archive order, and not the
    // manifest itself (SW-08).
    assert_eq!(
        manifest,
        json!({"name":"fixture", "version":"v-default", "entries": [
            "SKILL.md", "run.sh", "refs/notes-0.md", "refs/notes-1.md", "refs/notes-2.md", "refs/notes-3.md"
        ]})
    );
    // The execute bit survived the transfer, and so did the empty directory.
    let script = all.iter().find(|(_, _, path, _)| path == "run.sh").unwrap();
    assert_eq!(script.0, 1);
    assert_eq!(script.1, 0o111);
    let empty = all.iter().find(|(_, _, path, _)| path == "refs/empty").unwrap();
    assert_eq!(empty.0, 0, "the empty directory is a directory member");
    assert_eq!(empty.3.len(), 0);
    // The Device saw exactly the chunked shape: begin, N appends, commit —
    // on both ends, with no whole-package request anywhere.
    let sequence = peer.sequence();
    let unpack: Vec<&str> = sequence.iter().map(String::as_str).filter(|s| s.starts_with("asset.unpack")).collect();
    assert_eq!(unpack.first(), Some(&"asset.unpack begin"), "{sequence:?}");
    assert_eq!(unpack.last(), Some(&"asset.unpack commit"), "{sequence:?}");
    assert!(unpack[1..unpack.len() - 1].iter().all(|s| *s == "asset.unpack append"), "{sequence:?}");
    let pack: Vec<&str> = sequence.iter().map(String::as_str).filter(|s| s.starts_with("asset.pack")).collect();
    assert_eq!(pack.first(), Some(&"asset.pack begin"), "{sequence:?}");
    assert!(pack[1..pack.len() - 1].iter().all(|s| *s == "asset.pack read"), "{sequence:?}");
    // Nothing of either end is left behind (DV-52). The target's entry is
    // gone because its commit published it: no abort was ever needed. The
    // source snapshot is released by the source's own primitive once the
    // commit has been answered, so a sync that succeeds costs the source
    // neither a private file nor a table entry.
    assert_eq!(pack.last(), Some(&"asset.pack abort"), "the source snapshot is released after the commit: {sequence:?}");
    assert_eq!(pack.iter().filter(|s| **s == "asset.pack abort").count(), 1, "released exactly once: {sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.unpack abort"), "a landing that published is not aborted: {sequence:?}");
    assert!(!peer.snapshot_live(), "the source snapshot is still live after a successful sync");
    assert_eq!(peer.target_aborts(), 0);
    // The release follows the commit, never precedes it: the snapshot is
    // needed until the last byte has been forwarded and the commit answered.
    let commit_at = sequence.iter().position(|s| s == "asset.unpack commit").unwrap();
    let release_at = sequence.iter().position(|s| s == "asset.pack abort").unwrap();
    assert!(release_at > commit_at, "{sequence:?}");
    assert!(!sequence.iter().any(|s| s.ends_with(" ") || s == "asset.unpack" || s == "asset.pack"),
        "no whole-package request was made: {sequence:?}");
    // Every append is at most one chunk, and there were several of them.
    let sizes = peer.append_sizes();
    assert!(sizes.len() >= 4, "{sizes:?}");
    assert!(sizes.iter().all(|size| *size <= ASSET_CHUNK_BYTES as usize), "{sizes:?}");
    // The reads and the appends interleave: read one, forward one.
    let ops: Vec<&str> = sequence.iter().map(String::as_str).collect();
    let first_read = ops.iter().position(|s| *s == "asset.pack read").unwrap();
    let first_append = ops.iter().position(|s| *s == "asset.unpack append").unwrap();
    assert!(first_read < first_append, "a chunk is read before it is appended: {ops:?}");
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_never_puts_a_whole_package_into_one_append() {
    // Far larger than any single chunk: the whole point of the transfer.
    let mut source = b"DIRV\x01".to_vec();
    push_entry_with_mode(&mut source, "SKILL.md", 0, b"---\nname: fixture\n---\n");
    push_entry_with_mode(&mut source, "refs/big.bin", 0, &vec![0x5a; ASSET_CHUNK_BYTES as usize * 6]);
    let (_, peer, _) = run_sync(source.clone(), PackFault::None, UnpackFault::None, false).await;
    let sizes = peer.append_sizes();
    let (published, _) = peer.published().unwrap();
    // The source package is forwarded in whole chunks with one short tail
    // (the package is 6 MiB plus SKILL.md's entry, so the tail is tiny), and
    // the manifest follows as its own last chunk.
    let chunks = source.len().div_ceil(ASSET_CHUNK_BYTES as usize);
    assert_eq!(sizes.len(), chunks + 1, "N chunks of package plus the manifest: {sizes:?}");
    assert!(sizes[..chunks].iter().all(|size| *size <= ASSET_CHUNK_BYTES as usize), "{sizes:?}");
    assert!(sizes[..chunks - 1].iter().all(|size| *size == ASSET_CHUNK_BYTES as usize), "every chunk but the tail is exactly one chunk: {sizes:?}");
    assert_eq!(sizes[chunks - 1], source.len() - ASSET_CHUNK_BYTES as usize * (chunks - 1), "the tail is what is left of the package: {sizes:?}");
    // The largest is exactly one chunk, which shows the bound is tight and
    // not merely loose.
    assert_eq!(sizes.iter().max().copied(), Some(ASSET_CHUNK_BYTES as usize));
    assert!(published.starts_with(&source));
    assert_eq!(published.len(), source.len() + sizes.last().unwrap());
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52 SV-13
#[tokio::test]
async fn skill_reports_a_monotonic_share_that_ends_at_one_hundred() {
    let source = large_fixture_archive();
    let (landed, _, log) = run_sync(source, PackFault::None, UnpackFault::None, true).await;
    landed.unwrap();
    let reports = log.reports.lock().unwrap().clone();
    assert!(!reports.is_empty(), "every append reports");
    for (run, step, call, _) in &reports {
        assert_eq!((run.as_str(), *step, call.as_str()), ("fixture-run", 7, "fixture-call"));
    }
    let percents = log.percents();
    assert!(percents.windows(2).all(|pair| pair[0] <= pair[1]), "monotonic: {percents:?}");
    assert_eq!(percents.last().copied(), Some(100), "{percents:?}");
    assert!(percents.iter().any(|p| *p > 0 && *p < 100), "an intermediate share is visible: {percents:?}");
    assert!(percents.iter().all(|p| *p <= 100), "never over 100: {percents:?}");
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-14 DV-52 SW-05
#[tokio::test]
async fn skill_refuses_a_corrupt_source_package_aborts_both_ends_and_publishes_nothing() {
    // A well-formed package whose header is wrong, an entry is truncated, or
    // a path is not UTF-8 — each is refused as INVALID_ARGUMENT, the way the
    // whole-package path refuses bytes that are not one archive.
    let good = large_fixture_archive();
    let bad_header = {
        let mut bytes = b"DIRV\x02".to_vec();
        bytes.extend_from_slice(&good[5..]);
        bytes
    };
    // Cut the package inside the second chunk, in the middle of an entry's
    // content: the chunk boundary and the entry boundary do not line up.
    let truncated = good[..(ASSET_CHUNK_BYTES as usize) * 2 + 10].to_vec();
    let bad_path = {
        let mut bytes = b"DIRV\x01".to_vec();
        bytes.push(1);
        bytes.extend_from_slice(&0_u16.to_le_bytes());
        bytes.extend_from_slice(&2_u32.to_le_bytes());
        bytes.extend_from_slice(&[0xff, 0xfe]);
        bytes.extend_from_slice(&0_u64.to_le_bytes());
        bytes
    };
    for (label, source) in [
        ("wrong header", bad_header),
        ("truncated entry", truncated),
        ("non-utf-8 path", bad_path),
    ] {
        let (landed, peer, _) = run_sync(source, PackFault::None, UnpackFault::None, false).await;
        let error = landed.err().unwrap_or_else(|| panic!("{label}: a corrupt package was landed"));
        let TransferFailure::Explicit(error) = error else { panic!("{label}: expected an explicit refusal") };
        assert_eq!(error.code, "INVALID_ARGUMENT", "{label}");
        assert_eq!(error.result_certainty, Certainty::NotExecuted, "{label}");
        let sequence = peer.sequence();
        // The target's append was aborted by its own primitive, and the
        // source snapshot was released by ITS own: one abort each, through the
        // primitive that owns the entry.
        assert_eq!(sequence.iter().filter(|s| *s == "asset.unpack abort").count(), 1, "{label}: the target append is aborted once: {sequence:?}");
        assert_eq!(sequence.iter().filter(|s| *s == "asset.pack abort").count(), 1, "{label}: the source snapshot is released once: {sequence:?}");
        assert!(!peer.snapshot_live(), "{label}: the source snapshot is still live");
        // Nothing was published: no commit, no copy.
        assert!(!sequence.contains(&"asset.unpack commit".to_owned()), "{label}: {sequence:?}");
        assert!(peer.published().is_none(), "{label}: the version path must not be created");
    }
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves SW-08 DV-52
#[tokio::test]
async fn skill_refuses_a_source_that_already_carries_a_manifest_before_that_chunk_lands() {
    let mut source = b"DIRV\x01".to_vec();
    push_entry_with_mode(&mut source, "SKILL.md", 0, b"---\nname: fixture\n---\n");
    push_entry_with_mode(&mut source, MANIFEST, 0, b"{}");
    // A big file after the manifest proves the refusal stops the transfer
    // early instead of forwarding the whole package first.
    push_entry_with_mode(&mut source, "refs/large.bin", 0, &vec![b'z'; ASSET_CHUNK_BYTES as usize * 3]);
    let (landed, peer, _) = run_sync(source, PackFault::None, UnpackFault::None, false).await;
    let error = landed.err().expect("a source with MANIFEST.json is refused");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "INVALID_ARGUMENT");
    // The chunk that first shows the manifest is never appended: the
    // manifest is in the first chunk, so nothing reaches the target.
    assert!(peer.append_sizes().is_empty(), "no chunk is appended: {:?}", peer.sequence());
    assert!(peer.published().is_none(), "the version path must not be created");
    let sequence = peer.sequence();
    assert!(sequence.contains(&"asset.unpack abort".to_owned()), "{sequence:?}");
    assert!(sequence.contains(&"asset.pack abort".to_owned()), "the source snapshot is released: {sequence:?}");
    assert!(!peer.snapshot_live(), "{sequence:?}");
    assert!(!sequence.contains(&"asset.unpack commit".to_owned()), "{sequence:?}");
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52 DV-30 EX-04
#[tokio::test]
async fn skill_treats_a_wrong_accumulated_size_as_an_unknown_outcome_and_neither_retries_nor_aborts() {
    let source = large_fixture_archive();
    let (landed, peer, _) = run_sync(source, PackFault::None, UnpackFault::WrongAppendSize, false).await;
    assert_eq!(landed, Err(TransferFailure::Unknown));
    let sequence = peer.sequence();
    // The Device's receipt disagreed with what the Engine kept: the outcome
    // of that append is unknown, so nothing is sent again and neither end is
    // aborted — the Device cleans its own residue (DV-30, EX-04).
    assert!(!sequence.contains(&"asset.unpack abort".to_owned()), "{sequence:?}");
    assert!(!sequence.contains(&"asset.pack abort".to_owned()), "{sequence:?}");
    assert!(peer.snapshot_live(), "an unknown step releases nothing on either end");
    assert!(!sequence.contains(&"asset.unpack commit".to_owned()), "{sequence:?}");
    let appends = sequence.iter().filter(|s| *s == "asset.unpack append").count();
    assert_eq!(appends, 3, "the transfer stops at the disagreeing append: {sequence:?}");
    assert!(peer.published().is_none());
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52 EX-04
#[tokio::test]
async fn skill_aborts_both_ends_when_a_source_read_is_refused_and_keeps_the_code() {
    let source = large_fixture_archive();
    let (landed, peer, _) = run_sync(source, PackFault::RejectSecondRead, UnpackFault::None, false).await;
    let error = landed.err().expect("a refused read fails the sync");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "INVALID_ARGUMENT", "the Device's own refusal keeps its code");
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    assert!(error.receipt_verified, "the refusal came back as a verified receipt");
    let sequence = peer.sequence();
    assert_eq!(sequence.iter().filter(|s| *s == "asset.unpack abort").count(), 1, "the target append is released: {sequence:?}");
    assert_eq!(sequence.iter().filter(|s| *s == "asset.pack abort").count(), 1, "the source snapshot is released: {sequence:?}");
    assert!(!peer.snapshot_live(), "{sequence:?}");
    assert!(!sequence.contains(&"asset.unpack commit".to_owned()), "{sequence:?}");
    assert!(peer.published().is_none(), "the version path must not be created");
    // The refusal was on the second read; the first chunk had been appended.
    let appends = sequence.iter().filter(|s| *s == "asset.unpack append").count();
    assert_eq!(appends, 1, "{sequence:?}");
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_lands_a_url_source_by_chunked_append_with_progress() {
    // A URL source is repacked by the Engine, so the package is held whole;
    // only the landing is chunked. The same target peer serves it.
    let pack = PackedAsset::from_archive(large_fixture_archive());
    let peer = ChunkPeer::new(Vec::new(), PackFault::None, UnpackFault::None);
    let http = serve(peer.clone()).await;
    let principal = principal();
    let scope = scope(&principal);
    let target_binding = http_binding(&http, &scope).await;
    let target_scope = AssetTarget::prepare(&target_binding, &scope, &str::to_owned, VERSION_PATH, AssetUse::Publish)
        .await
        .unwrap();
    let FileBinding::Http(target_remote) = &target_binding else { unreachable!() };
    let target_end = AssetEnd::Http(target_remote, &scope);
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    let ids = TransferIds { pack: "pack", unpack: "unpack" };
    let log = Arc::new(ProgressLog::default());
    let hook = Arc::clone(&log).hook();
    let tools = super::super::DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("fixture-product", "fixture-session", "fixture-agent", &TargetCredential, &TargetAuthority);
    let bound = bound.with_tool_progress(&hook);
    let progress = SkillProgress { tools: &bound, run_id: "fixture-run", step: 7 };
    let landed = land_whole(
        &target_end,
        &target_scope,
        &pack,
        "fixture",
        "v-default",
        Some(&progress),
        "fixture-call",
        &ids,
        deadline,
        &authorize,
    )
    .await;
    assert_eq!(landed.unwrap(), COPY);
    // The binding probe and the target's path facts come first; then the
    // landing, with no source Device anywhere in it.
    let sequence = peer.sequence();
    assert!(sequence.iter().all(|s| !s.starts_with("asset.pack")), "a URL source has no source Device: {sequence:?}");
    let landing: Vec<&str> = sequence.iter().map(String::as_str).filter(|s| s.starts_with("asset.unpack")).collect();
    assert_eq!(landing.first(), Some(&"asset.unpack begin"), "{sequence:?}");
    assert_eq!(landing.last(), Some(&"asset.unpack commit"), "{sequence:?}");
    assert!(landing[1..landing.len() - 1].iter().all(|s| *s == "asset.unpack append"), "{sequence:?}");
    let sizes = peer.append_sizes();
    assert!(sizes.iter().all(|size| *size <= ASSET_CHUNK_BYTES as usize), "{sizes:?}");
    assert!(sizes.len() >= 4, "{sizes:?}");
    let (published, _) = peer.published().unwrap();
    let all = members(&published);
    assert_eq!(all.last().unwrap().2, MANIFEST);
    let manifest: Value = serde_json::from_slice(&all.last().unwrap().3).unwrap();
    assert_eq!(manifest["entries"], json!(["SKILL.md", "run.sh", "refs/notes-0.md", "refs/notes-1.md", "refs/notes-2.md", "refs/notes-3.md"]));
    let percents = log.percents();
    assert!(percents.windows(2).all(|pair| pair[0] <= pair[1]), "{percents:?}");
    assert_eq!(percents.last().copied(), Some(100), "{percents:?}");
    assert!(percents.iter().any(|p| *p > 0 && *p < 100), "{percents:?}");
}

// @proves DV-52
#[test]
fn skill_incremental_directory_reader_matches_the_whole_package_decoder_across_every_split() {
    // Feed the same archive one byte at a time and in every chunk size: the
    // collected entries must equal what the whole-package decoder finds.
    let archive = large_fixture_archive();
    let expected = directory_entries(&archive).unwrap();
    for chunk in [1usize, 3, 7, 64, 1000, ASSET_CHUNK_BYTES as usize] {
        let mut scan = DirectoryScan::new();
        for piece in archive.chunks(chunk) {
            scan.push(piece).unwrap();
        }
        scan.finish().unwrap();
        assert_eq!(scan.entries, expected, "chunk {chunk}");
        assert!(!scan.saw_manifest);
        // Nothing but a partial field is ever remembered: the pending buffer
        // never grows to an entry's content.
        assert!(scan.pending.len() < 8, "chunk {chunk}: pending {} bytes", scan.pending.len());
    }
    // Reserved name and every malformation are detected at the byte that
    // shows them, never later.
    let mut reserved = b"DIRV\x01".to_vec();
    push_entry(&mut reserved, MANIFEST, b"{}");
    let mut scan = DirectoryScan::new();
    scan.push(&reserved).unwrap();
    assert!(scan.saw_manifest);
    for (label, bytes) in [
        ("no header", b"XXXX\x01".to_vec()),
        ("later version", b"DIRV\x02".to_vec()),
    ] {
        assert_eq!(DirectoryScan::new().push(&bytes), Err(ScanError::Header), "{label}");
    }
    // An archive with no entry at all is still one complete archive — the
    // whole-package decoder accepts it, so a skill directory with no file
    // lands as a package holding only the manifest.
    let mut scan = DirectoryScan::new();
    scan.push(b"DIRV\x01").unwrap();
    assert_eq!(scan.finish(), Ok(()));
    assert!(scan.entries.is_empty());
    // A header that is itself cut short is not.
    let mut scan = DirectoryScan::new();
    scan.push(b"DIRV").unwrap();
    assert_eq!(scan.finish(), Err(ScanError::Truncated), "a partial header is truncated");
    let mut truncated = b"DIRV\x01".to_vec();
    push_entry(&mut truncated, "a", b"hello world");
    let mut scan = DirectoryScan::new();
    scan.push(&truncated[..truncated.len() - 3]).unwrap();
    assert_eq!(scan.finish(), Err(ScanError::Truncated));
    let mut bad_path = b"DIRV\x01".to_vec();
    bad_path.push(1);
    bad_path.extend_from_slice(&0_u16.to_le_bytes());
    bad_path.extend_from_slice(&2_u32.to_le_bytes());
    bad_path.extend_from_slice(&[0xff, 0xfe]);
    bad_path.extend_from_slice(&0_u64.to_le_bytes());
    assert_eq!(DirectoryScan::new().push(&bad_path), Err(ScanError::Path));
}

// @proves DV-52
#[test]
fn skill_transfer_share_is_a_capped_whole_percent() {
    assert_eq!(transfer_share(0, 100), 0);
    assert_eq!(transfer_share(1, 100), 1);
    assert_eq!(transfer_share(50, 100), 50);
    assert_eq!(transfer_share(99, 100), 99);
    assert_eq!(transfer_share(100, 100), 100);
    // The manifest makes the total exceed the source's declared length.
    assert_eq!(transfer_share(120, 100), 100);
    assert_eq!(transfer_share(u64::MAX, 1), 100);
    // An empty source is done at once.
    assert_eq!(transfer_share(0, 0), 100);
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_refuses_before_any_begin_when_the_target_cannot_take_a_chunked_append() {
    // The target Device leaves the chunked-append mode out of its
    // capabilities. The sync fails as unsupported before either end is
    // opened: no snapshot is packed, no temporary file is begun.
    let source = large_fixture_archive();
    let source_peer = ChunkPeer::new(source.clone(), PackFault::None, UnpackFault::None);
    let mut target = ChunkPeer::new(source, PackFault::None, UnpackFault::None);
    Arc::get_mut(&mut target).unwrap().file_append = false;
    let target_peer = target;
    let (landed, _) = run_sync_on(SyncFixture::two(Arc::clone(&source_peer), Arc::clone(&target_peer)), false).await;
    let error = landed.err().expect("a target without the mode is unsupported");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "DEVICE_UNSUPPORTED");
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    // Neither Device saw an asset operation: the only traffic is the binding
    // probe and the target's path facts. No `begin` was ever sent.
    for (label, peer) in [("source", &source_peer), ("target", &target_peer)] {
        let sequence = peer.sequence();
        assert!(
            sequence.iter().all(|s| s == "capabilities" || s == "file.stat"),
            "{label}: no asset operation was sent: {sequence:?}"
        );
    }
    assert!(target_peer.published().is_none());
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_refuses_before_any_begin_when_the_source_cannot_read_its_snapshot_in_ranges() {
    // The source Device leaves the mode out: its `asset.pack` cannot be read
    // in ranges, so the sync is unsupported before either end is opened.
    let source = large_fixture_archive();
    let mut source = ChunkPeer::new(source, PackFault::None, UnpackFault::None);
    Arc::get_mut(&mut source).unwrap().file_append = false;
    let source_peer = source;
    // The target is capable: that alone does not make the sync possible.
    let target_peer = ChunkPeer::new(large_fixture_archive(), PackFault::None, UnpackFault::None);
    let (landed, _) = run_sync_on(SyncFixture::two(Arc::clone(&source_peer), Arc::clone(&target_peer)), false).await;
    let error = landed.err().expect("a source without the mode is unsupported");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "DEVICE_UNSUPPORTED");
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    for (label, peer) in [("source", &source_peer), ("target", &target_peer)] {
        let sequence = peer.sequence();
        assert!(
            sequence.iter().all(|s| s == "capabilities" || s == "file.stat"),
            "{label}: no asset operation was sent: {sequence:?}"
        );
    }
    assert!(target_peer.published().is_none());
}

// @proves DV-14 DV-52
#[tokio::test]
async fn skill_chunked_landing_goes_only_to_the_binding_the_target_was_prepared_on() {
    // The target's facts were stated by one Device binding. A second
    // connection — to the same Device or another — is not that binding, and a
    // landing declared from those facts is not valid towards it. The one-shot
    // path refuses this before anything is sent; the chunked path must too.
    let source = large_fixture_archive();
    let peer = ChunkPeer::new(source, PackFault::None, UnpackFault::None);
    let http = serve(Arc::clone(&peer)).await;
    let principal = principal();
    let scope = scope(&principal);
    let source_binding = http_binding(&http, &scope).await;
    // `target_scope` is prepared on one binding…
    let prepared_on = http_binding(&http, &scope).await;
    let target_scope = AssetTarget::prepare(&prepared_on, &scope, &str::to_owned, VERSION_PATH, AssetUse::Publish)
        .await
        .unwrap();
    // …and the landing is pointed at another.
    let other = http_binding(&http, &scope).await;
    let FileBinding::Http(source_remote) = &source_binding else { unreachable!() };
    let FileBinding::Http(other_remote) = &other else { unreachable!() };
    let source_end = AssetEnd::Http(source_remote, &scope);
    let target_end = AssetEnd::Http(other_remote, &scope);
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    let ids = TransferIds { pack: "pack", unpack: "unpack" };
    let error = sync_chunked(
        &source_end,
        SKILL,
        ROOT,
        &target_end,
        &target_scope,
        "fixture",
        "v-default",
        None,
        "fixture-call",
        &ids,
        deadline,
        &authorize,
    )
    .await
    .err()
    .expect("a landing towards another binding is refused");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "INVALID_ARGUMENT");
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    // Refused before anything is opened: neither a snapshot nor an append.
    let sequence = peer.sequence();
    assert!(
        sequence.iter().all(|s| s == "capabilities" || s == "file.stat"),
        "no asset operation was sent: {sequence:?}"
    );
    assert!(peer.published().is_none());
}

// @proves DV-52
#[tokio::test]
async fn skill_whole_held_landing_goes_only_to_the_binding_the_target_was_prepared_on() {
    // The URL-source landing has no source end, so the same rule is all that
    // stands between the package and a wrong Device.
    let pack = PackedAsset::from_archive(large_fixture_archive());
    let peer = ChunkPeer::new(Vec::new(), PackFault::None, UnpackFault::None);
    let http = serve(Arc::clone(&peer)).await;
    let principal = principal();
    let scope = scope(&principal);
    let prepared_on = http_binding(&http, &scope).await;
    let target_scope = AssetTarget::prepare(&prepared_on, &scope, &str::to_owned, VERSION_PATH, AssetUse::Publish)
        .await
        .unwrap();
    let other = http_binding(&http, &scope).await;
    let FileBinding::Http(other_remote) = &other else { unreachable!() };
    let target_end = AssetEnd::Http(other_remote, &scope);
    let authorize = || std::future::ready(Ok(()));
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    let ids = TransferIds { pack: "pack", unpack: "unpack" };
    let error = land_whole(
        &target_end,
        &target_scope,
        &pack,
        "fixture",
        "v-default",
        None,
        "fixture-call",
        &ids,
        deadline,
        &authorize,
    )
    .await
    .err()
    .expect("a landing towards another binding is refused");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "INVALID_ARGUMENT");
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    let sequence = peer.sequence();
    assert!(
        sequence.iter().all(|s| s == "capabilities" || s == "file.stat"),
        "no asset operation was sent: {sequence:?}"
    );
    assert!(peer.published().is_none());
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52
#[tokio::test]
async fn skill_releases_the_source_snapshot_when_the_target_refuses_to_open_its_append() {
    // The source snapshot is open when the target refuses its `begin`. The
    // refusal is explicit, so nothing is in flight on the target and nothing
    // more will be read from the source: the snapshot is released through the
    // source's own primitive, and a target that cannot take the transfer never
    // costs the source a private file or a table entry.
    let source = large_fixture_archive();
    let (landed, peer, _) = run_sync(source, PackFault::None, UnpackFault::RejectBegin, false).await;
    let error = landed.err().expect("a refused begin fails the sync");
    let TransferFailure::Explicit(error) = error else { panic!("expected an explicit refusal") };
    assert_eq!(error.code, "RESOURCE_EXHAUSTED", "the Device's own refusal keeps its code");
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    let sequence = peer.sequence();
    let pack_at = sequence.iter().position(|s| s == "asset.pack begin").expect("the snapshot is opened first");
    let begin_at = sequence.iter().position(|s| s == "asset.unpack begin").expect("the target is asked to begin");
    assert!(pack_at < begin_at, "the snapshot is opened before the target is asked to begin: {sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.pack read"), "no chunk is read after the refusal: {sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.unpack append"), "{sequence:?}");
    // Released exactly once, by the source's own primitive, and nothing on the
    // target needed an abort: its begin was refused.
    assert_eq!(sequence.iter().filter(|s| *s == "asset.pack abort").count(), 1, "{sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.unpack abort"), "{sequence:?}");
    assert!(!peer.snapshot_live(), "the source snapshot is still live after a refused begin");
    assert!(peer.published().is_none());
}

// @scenario asset-chunked-landing@ae075cd7a2be20f3
// @proves DV-52 DV-30 EX-04
#[tokio::test]
async fn skill_releases_nothing_when_the_targets_begin_reply_is_lost() {
    // The target's `begin` was sent and its reply never arrived. Whether the
    // target opened an append is unknown, so nothing is retried or aborted on
    // either end (EX-04, DV-30, DE-06): the source snapshot is left for the
    // Device's own idle expiry, exactly as the target's possible append is.
    let source = large_fixture_archive();
    let (landed, peer, _) = run_sync(source, PackFault::None, UnpackFault::LoseBeginReply, false).await;
    assert_eq!(landed, Err(TransferFailure::Unknown));
    let sequence = peer.sequence();
    assert!(sequence.contains(&"asset.unpack begin".to_owned()), "{sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.pack abort"), "an unknown step releases nothing: {sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.unpack abort"), "{sequence:?}");
    assert!(!sequence.iter().any(|s| s == "asset.pack read"), "{sequence:?}");
    assert!(peer.snapshot_live(), "the snapshot is the Device's to expire, not the Engine's to release on an unknown outcome");
    assert!(peer.published().is_none());
}
