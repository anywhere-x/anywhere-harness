//! TL-13 on the remote HTTP binding: `Read` of an image reads it whole in
//! bounded pages, the way a media attachment is read, whatever byte paging
//! arguments the model gave. The Engine side is the production path
//! (`DeviceTools::prepare` / `execute_file` -> `read_image` -> `HttpClient`
//! and `DeviceTools::publish`); the Device at the other end is a scripted
//! loopback that records the `length` of every `file.read` and serves a
//! synthetic image well past one HTTP frame, so what the Engine really asked
//! for is on record. Only a synthetic fixture image is read.

use std::{
    io,
    sync::{Arc, Mutex},
};

use anywhere_engine_core::{PortFuture, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{RunTools, ToolAuthorization, ToolCompletion},
    run_state::EffectiveConfig,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response, body::Bytes, header::AUTHORIZATION, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;

/// A synthetic image well past one HTTP frame (`MAX_RESPONSE` is 1 MiB) and
/// past several media pages: 800 KiB. It is a PNG in name and header only;
/// the Engine keeps bytes and never decodes the picture.
const IMAGE_BYTES: usize = 800 * 1024;
/// The page the Engine reads media over HTTP in (`attachment::HTTP_PAGE_BYTES`).
const MEDIA_PAGE: u64 = 256 * 1024;

/// The remote Device: its one synthetic image, the `file.read` requests it was
/// asked for, the bytes it was asked to keep, and the media directory. Any
/// other request is a fixture failure, not a silent answer.
struct Remote {
    endpoint: String,
    reads: Arc<Mutex<Vec<(u64, u64)>>>,
    kept: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
    task: JoinHandle<()>,
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The synthetic image: a PNG signature and IHDR so `image_tokens` has a
/// size to read, then filler to the intended length.
fn image() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(IMAGE_BYTES);
    bytes.extend_from_slice(&[
        0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, // signature
        0, 0, 0, 13, b'I', b'H', b'D', b'R', // IHDR length + type
        0, 0, 0, 64, 0, 0, 0, 64, // 64 x 64
        8, 6, 0, 0, 0, // bit depth 8, colour type 6, no interlace
    ]);
    // CRC over the IHDR payload (bytes 12..29); the Engine never checks it.
    bytes.extend_from_slice(&[0, 0, 0, 0]);
    while bytes.len() < IMAGE_BYTES {
        bytes.push(0x5a);
    }
    bytes
}

impl Remote {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let reads = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::new(Mutex::new(Vec::new()));
        let (logged, stored) = (reads.clone(), kept.clone());
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (logged, stored) = (logged.clone(), stored.clone());
                tokio::spawn(async move {
                    let service = service_fn(move |request| respond(request, logged.clone(), stored.clone()));
                    let _ = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(socket), service).await;
                });
            }
        });
        Self { endpoint, reads, kept, task }
    }

    fn config(&self) -> EffectiveConfig {
        let config = json!({
            "tools": ["Read"],
            "model": {"name": "fixture-model", "provider": "openai-responses", "input_types": ["text/plain", "image/png"]},
            "workspaces": { "active":"selected", "list":[{"id":"selected", "device":"ref", "path":"/workspace"}] },
            "devices": { "list":[{"id":"ref", "type":"http", "root":"/device-root", "base_url": self.endpoint,
                "device_id": DEVICE, "token":{"$secret":{"kid":"test", "nonce":"test", "ct":"test"}}}] },
            "permission": { "presence":"unattended", "attitude":"proceed", "description":"isolated image read fixture",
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

    /// What the Engine asked the Device to keep, in order.
    fn kept(&self) -> Vec<(String, Vec<u8>)> {
        self.kept.lock().unwrap().clone()
    }
}

async fn respond(
    request: Request<hyper::body::Incoming>,
    reads: Arc<Mutex<Vec<(u64, u64)>>>,
    kept: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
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
        let image = image();
        match operation {
            "file.stat" if path.ends_with("/media") => {
                json!({"exists":true,"resolved_path":path,"type":"dir","size":Value::Null,"modified_at":SENT_AT})
            }
            "file.stat" if path.starts_with("/device-root/media/") => {
                // Content-addressed media: the name carries the digest, so the
                // file exists only if it was kept in this run.
                let exists = kept.lock().unwrap().iter().any(|(kept, _)| kept == path);
                let (kind, size): (Value, Value) = if exists {
                    (json!("file"), json!(image.len()))
                } else {
                    (Value::Null, Value::Null)
                };
                json!({"exists":exists,"resolved_path":path,"type":kind,"size":size,"modified_at":SENT_AT})
            }
            "file.stat" if path == "/workspace/empty.png" => {
                json!({"exists":true,"resolved_path":path,"type":"file","size":0,"modified_at":SENT_AT})
            }
            "file.stat" => {
                assert_eq!(path, "/workspace/wide.png", "only the fixture image is stat'd");
                json!({"exists":true,"resolved_path":path,"type":"file","size":image.len(),"modified_at":SENT_AT})
            }
            "file.read" if path.starts_with("/device-root/media/") => {
                // `verify_existing` re-reads a kept file page by page to confirm
                // it holds the same bytes before the Engine reuses it.
                let kept = kept.lock().unwrap();
                let Some((_, bytes)) = kept.iter().find(|(kept, _)| kept == path) else {
                    panic!("verify read of a file that was not kept: {path}");
                };
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                assert!(length <= MEDIA_PAGE, "verification pages are bounded too: {length}");
                let end = ((offset + length) as usize).min(bytes.len());
                let slice = &bytes[offset as usize..end];
                json!({"delivery":"inline","data_b64":STANDARD.encode(slice),"offset":offset,"size":bytes.len(),
                    "byte_length":slice.len(),"next_offset":offset + slice.len() as u64,"eof":end == bytes.len()})
            }
            "file.read" => {
                assert_eq!(path, "/workspace/wide.png", "only the fixture image is read");
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                reads.lock().unwrap().push((offset, length));
                let end = ((offset + length) as usize).min(image.len());
                let slice = &image[offset as usize..end];
                json!({"delivery":"inline","data_b64":STANDARD.encode(slice),"offset":offset,"size":image.len(),
                    "byte_length":slice.len(),"next_offset":offset + slice.len() as u64,"eof":end == image.len()})
            }
            "file.write" => {
                assert_eq!(params["create_new"], true, "media is published only-create");
                assert!(path.starts_with("/device-root/media/"), "media is kept under the data root's media/: {path}");
                let bytes = STANDARD.decode(params["data_b64"].as_str().unwrap()).unwrap();
                let digest = format!("{:x}", Sha256::digest(&bytes));
                assert!(path.ends_with(&format!("{digest}.png")), "the kept name is the content digest: {path}");
                let mut kept = kept.lock().unwrap();
                if kept.iter().any(|(kept, _)| kept == path) {
                    return Ok(response_error(receipt, "FILE_CONFLICT"));
                }
                kept.push((path.to_owned(), bytes));
                receipt["result_certainty"] = json!("known");
                json!({"ok":true,"size":kept.last().unwrap().1.len(),"content_hash":digest,"modified_at":SENT_AT})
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

/// A completed receipt whose Device operation failed with a known, not
/// executed error: the same shape the Engine decodes for every Device error.
fn response_error(mut receipt: Value, code: &str) -> Response<Full<Bytes>> {
    receipt["state"] = json!("failed");
    receipt["result_certainty"] = json!("not_executed");
    receipt["error"] = json!({"code":code,"detail":"fixture"});
    response(receipt)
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

/// Read the image once through the production path and return the result
/// message plus the `file.read` lengths the Engine asked for.
async fn read_image(
    tools: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    remote: &Remote,
    id: &str,
    offset: Option<u64>,
    length: Option<u64>,
) -> (ToolMessage, Vec<u64>) {
    let start = remote.asked().len();
    let call = read_call(id, "wide.png", offset, length);
    assert_allowed(tools, config, &call).await;
    let ToolCompletion::Result(message) = tools.execute(config, &call).await else {
        panic!("an image read is a plain result with an attachment");
    };
    (message, remote.asked()[start..].to_vec())
}

// A remote image far past one HTTP frame is read whole in bounded media
// pages: every `file.read` asks for exactly one 256 KiB page except the
// last, the pages tile the file without a gap, and the kept media file is
// byte for byte the image. The byte paging arguments the model gave are
// ignored: a call with `offset` and `length` reads the same pages.
// @proves TL-13 TL-19
#[tokio::test]
async fn http_read_of_a_large_image_pages_it_whole_within_the_frame_bound() {
    let remote = Remote::start().await;
    let config = remote.config();
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener, Authority);
    let tools = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    tools.agent_role().set(true).unwrap();
    let image = image();
    assert!(image.len() as u64 > 3 * MEDIA_PAGE, "the fixture spans several media pages");

    // Plain: no paging arguments.
    let (message, asked) = read_image(&tools, &config, &remote, "whole", None, None).await;
    assert_eq!(message.outcome, ToolStatus::Completed, "{}", message.content);
    assert!(message.system_reminders.is_empty(), "no text range reminder on an image: {:?}", message.system_reminders);
    assert_eq!(asked.len(), 4, "800 KiB in 256 KiB pages is four Device reads: {asked:?}");
    assert_eq!(asked, [MEDIA_PAGE, MEDIA_PAGE, MEDIA_PAGE, IMAGE_BYTES as u64 - 3 * MEDIA_PAGE], "each page is bounded by the media page, the last is the rest");
    let attachments = &message.attachments;
    assert_eq!(attachments.len(), 1, "one attachment, never a page");
    assert_eq!(attachments[0].device_id, "ref", "the attachment names the configured Device");
    assert_eq!(attachments[0].mime_type, "image/png");
    assert_eq!(attachments[0].size, IMAGE_BYTES as u64, "the whole image, in bytes");
    assert_eq!(attachments[0].filename, "wide.png");
    assert_eq!(attachments[0].tokens_estimated, Some(4), "64x64 in 32-pixel tiles is 2x2 tiles");
    assert!(attachments[0].path.starts_with("/device-root/media/"), "{}", attachments[0].path);
    let kept = remote.kept();
    assert_eq!(kept.len(), 1, "one media file is kept");
    assert_eq!(kept[0].0, attachments[0].path, "the attachment names the kept file");
    assert_eq!(kept[0].1, image, "the kept media file is byte for byte the image");

    // The same image with byte paging arguments: the producer ignores them.
    let (paged, asked) = read_image(&tools, &config, &remote, "paged", Some(7), Some(5)).await;
    assert_eq!(paged.outcome, ToolStatus::Completed, "{}", paged.content);
    assert_eq!(asked.len(), 4, "paging arguments do not shorten an image read: {asked:?}");
    assert!(asked.iter().all(|length| *length <= MEDIA_PAGE), "every page stays within the bound: {asked:?}");
    assert_eq!(paged.attachments[0].size, IMAGE_BYTES as u64, "still the whole image");
    assert_eq!(remote.kept().len(), 1, "the same content-addressed file is reused, no copy");
}

// An empty file named as an image is refused as empty, not as too large,
// and nothing is read from the Device or kept on it.
// @proves TL-13
#[tokio::test]
async fn an_empty_image_is_refused_as_empty_before_any_byte_is_read() {
    let remote = Remote::start().await;
    let config = remote.config();
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener, Authority);
    let tools = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    tools.agent_role().set(true).unwrap();
    let call = read_call("empty", "empty.png", None, None);
    assert_allowed(&tools, &config, &call).await;
    let ToolCompletion::Result(message) = tools.execute(&config, &call).await else {
        panic!("a refused image read is a plain failed result");
    };
    assert_eq!(message.outcome, ToolStatus::Failed, "{}", message.content);
    assert!(message.attachments.is_empty(), "no attachment: {:?}", message.attachments);
    assert!(message.content.contains("IMAGE_EMPTY"), "the model is told it is empty: {}", message.content);
    assert!(!message.content.contains("TOO_LARGE"), "empty is not reported as too large: {}", message.content);
    assert!(remote.asked().is_empty(), "no byte is read for an empty file: {:?}", remote.asked());
    assert!(remote.kept().is_empty(), "nothing is kept for an empty file");
}
