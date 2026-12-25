//! The workspace reminder (CF-19) reads Device facts from the observation
//! cache under the principal the authority verifies *now*. The cache is keyed
//! by the full authority, but that alone does not protect a caller that still
//! holds an earlier generation: it would keep hitting its own entry. So the
//! reminder re-reads the authority on every call and never reuses a principal
//! across calls. A revoked or rotated product therefore publishes nothing,
//! even from the binding that learned the facts, and a new binding re-verifies
//! instead of inheriting them.
//!
//! The Device at the other end is a scripted loopback that reports a `run`
//! kind with a real shell, so the facts the reminder could publish are
//! recognisable (`linux`, `/bin/sh`, `posix`).

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use anywhere_engine_core::PortFuture;
use anywhere_engine_runtime::{
    execution::RunTools,
    run_state::EffectiveConfig,
};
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

/// The current answer of the product authority. `None` is a disabled product;
/// a changed version is a rotation. It stands for the Store's
/// `config_provenance`, which checks the live product row on every read.
struct CurrentAuthority {
    answer: Mutex<Option<DevicePrincipal>>,
    reads: AtomicUsize,
}

impl DeviceAuthority for CurrentAuthority {
    fn authorize<'a>(&'a self, _: &'a EffectiveConfig) -> PortFuture<'a, Option<DevicePrincipal>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let answer = self.answer.lock().unwrap().clone();
        Box::pin(std::future::ready(answer))
    }
}

struct Opener;

impl OpenCredential for Opener {
    fn open(&self, _: &Value) -> Option<zeroize::Zeroizing<String>> {
        Some(zeroize::Zeroizing::new(TOKEN.into()))
    }
}

/// A scripted HTTP Device that reports a run kind with a shell.
struct Remote {
    endpoint: String,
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
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let service = service_fn(respond);
                    let _ = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(socket), service).await;
                });
            }
        });
        Self { endpoint, task }
    }

    fn config(&self) -> EffectiveConfig {
        let config = json!({
            "tools": ["Read"],
            "workspaces": { "active":"selected", "list":[{"id":"selected", "device":"ref", "path":"/workspace"}] },
            "devices": { "list":[{"id":"ref", "type":"http", "root":"/device-root", "base_url": self.endpoint,
                "device_id": DEVICE, "token":{"$secret":{"kid":"test", "nonce":"test", "ct":"test"}}}] },
            "permission": { "presence":"unattended", "attitude":"proceed", "description":"isolated notice fixture",
                "paths":{"write":{"allow":["{workspace}"]}} }
        });
        EffectiveConfig {
            source_seq: NonZeroU64::new(7).unwrap(),
            value: Arc::new(config.as_object().unwrap().clone()),
        }
    }
}

async fn respond(request: Request<hyper::body::Incoming>) -> std::io::Result<Response<Full<Bytes>>> {
    let mut facts = json!({"protocol_version":11,"device_id":DEVICE,"runtime_instance_id":INSTANCE,
        "contract_digest":contract_digest()});
    if request.method() == Method::GET {
        return Ok(response(facts));
    }
    assert_eq!(request.uri().path(), "/v1/device");
    assert_eq!(request.headers()[AUTHORIZATION].to_str().unwrap(), format!("Bearer {TOKEN}"));
    let raw = request.into_body().collect().await.map_err(std::io::Error::other)?.to_bytes();
    let wire: Value = serde_json::from_slice(&raw).unwrap();
    let operation = wire["operation"].as_str().unwrap();
    let params = &wire["params"];
    let mut receipt = json!({"device_id":DEVICE,"runtime_instance_id":INSTANCE,"request_id":wire["request_id"],
        "operation":operation,"request_fingerprint":http::fingerprint(&wire).unwrap(),"state":"completed"});
    let result = if operation == "capabilities" {
        assert_eq!(params, &json!({}));
        facts.as_object_mut().unwrap().extend(json!({
            "os":"linux", "arch":"fixture", "runtime_version":"11.0.0",
            "shell":"/bin/sh", "shell_syntax":"posix",
            "directory_status":{"home":"missing", "tmp":"missing", "desktop":"missing", "downloads":"missing",
                "documents":"missing", "pictures":"missing", "music":"missing", "movies":"missing"},
            "directories":{},
            "scan_no_follow_symlinks":true,"request_dedupe":false,"file_create_new":true,"sandbox":"none","sandbox_reason":"fixture",
            "admission_clock":{"domain":"device_runtime_monotonic", "clock_id":"clock-1", "sample_id":"sample-1",
                "runtime_instance_id":INSTANCE, "probe_request_id":wire["request_id"], "device_sent_at":SENT_AT,
                "sample_expires_at":"2030-01-01T00:05:30.000Z", "precision_ms":1,"max_rate_error_ppm":1000,
                "default_admission_horizon_ms":30000, "max_admission_horizon_ms":300000}
        }).as_object().unwrap().clone());
        facts
    } else if operation == "file.stat" {
        json!({"exists":false,"resolved_path":params["path"]})
    } else if operation == "file.read" {
        // The contact reads a file that does not exist; the Device answers
        // with an empty page so the tool settles instead of hanging.
        json!({"delivery":"inline","modified_at":"2030-01-01T00:00:00.000Z","data_b64":"","offset":0,"size":0,"byte_length":0,"next_offset":0,"eof":true})
    } else {
        panic!("unexpected fixture operation {operation}")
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

fn generation(auth: i64, key: i64) -> DevicePrincipal {
    DevicePrincipal { product_id: "product".into(), product_auth_version: auth, product_key_version: key }
}

fn read_call(id: &str) -> ToolCall {
    let mut call = ToolCall { id: id.into(), name: "Read".into(), ..ToolCall::default() };
    call.arguments.insert("path".into(), anywhere_engine_core::Value::String("draft.txt".into()));
    call
}

async fn contact_device(tools: &BoundDeviceTools<'_>, config: &EffectiveConfig) {
    // A real tool of this binding contacts the Device. The capabilities
    // handshake is the step that records the observation the reminder reads;
    // what the tool then decides about the absent file is not under test here,
    // so any settled verdict counts as contact.
    let call = read_call("contact");
    let _ = tools.prepare(config, &call).await;
    let _ = tools.execute(config, &call).await;
}

#[tokio::test]
async fn a_revoked_product_publishes_no_facts_even_from_the_binding_that_learned_them() {
    let remote = Remote::start().await;
    let config = remote.config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("product", "session", "agent", &Opener, &authority);
    bound.agent_role().set(true).unwrap();

    // A cold route has no observation: nothing is published and the authority
    // is not consulted, because no answer could use it.
    assert!(bound.workspace_device_info(&config).await.is_empty());
    assert_eq!(authority.reads.load(Ordering::Relaxed), 0, "a cold remote route costs no authority read");

    // A real tool contacts the Device; the reminder now publishes its facts.
    contact_device(&bound, &config).await;
    let learned = bound.workspace_device_info(&config).await;
    assert_eq!(learned.get("ref").map(|info| info.os.as_str()), Some("linux"), "the verified facts are published");
    let reads_when_learned = authority.reads.load(Ordering::Relaxed);
    assert!(reads_when_learned >= 1, "publishing reads the authority");

    // The product is disabled while the binding still holds everything it
    // learned. The next reminder must publish nothing: the authority is read
    // again and refuses, so the cached facts are unreachable.
    *authority.answer.lock().unwrap() = None;
    let after_revoke = bound.workspace_device_info(&config).await;
    assert!(after_revoke.is_empty(), "a revoked product publishes no facts: {after_revoke:?}");
    assert!(authority.reads.load(Ordering::Relaxed) > reads_when_learned, "the refusal came from a fresh authority read, not from the cache");

    // Re-enabled: the same generation may publish again. Nothing was lost, it
    // was only unreachable while the product was disabled.
    *authority.answer.lock().unwrap() = Some(generation(1, 1));
    let restored = bound.workspace_device_info(&config).await;
    assert_eq!(restored.get("ref").map(|info| info.os.as_str()), Some("linux"), "the same generation recovers without contacting the Device again");
}

#[tokio::test]
async fn a_rotated_product_does_not_inherit_the_previous_generations_facts() {
    let remote = Remote::start().await;
    let config = remote.config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("product", "session", "agent", &Opener, &authority);
    bound.agent_role().set(true).unwrap();
    contact_device(&bound, &config).await;
    assert_eq!(bound.workspace_device_info(&config).await.get("ref").map(|info| info.os.as_str()), Some("linux"));

    // The key rotates. The binding still exists, but the authority now names a
    // different generation, and that generation has observed nothing.
    *authority.answer.lock().unwrap() = Some(generation(1, 2));
    let rotated = bound.workspace_device_info(&config).await;
    assert!(rotated.is_empty(), "a rotated generation publishes nothing until it observes the Device itself: {rotated:?}");

    // Rotating back is a different generation again and has observed nothing;
    // the earlier entry is not resurrected for it.
    *authority.answer.lock().unwrap() = Some(generation(1, 1));
    let back = bound.workspace_device_info(&config).await;
    assert_eq!(back.get("ref").map(|info| info.os.as_str()), Some("linux"), "the original generation still owns its own observation");
}

#[tokio::test]
async fn a_new_binding_re_verifies_instead_of_inheriting_the_facts() {
    let remote = Remote::start().await;
    let config = remote.config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let tools = DeviceTools::new().unwrap();
    let first = tools.bind_device_run("product", "session", "agent", &Opener, &authority);
    first.agent_role().set(true).unwrap();
    contact_device(&first, &config).await;
    assert_eq!(first.workspace_device_info(&config).await.get("ref").map(|info| info.os.as_str()), Some("linux"));

    // A new binding of the same Run family starts with no facts of its own. It
    // may use what the Device already told this product (the observation is
    // the Device's, not the binding's), but only after its own authority read.
    let reads_before = authority.reads.load(Ordering::Relaxed);
    *authority.answer.lock().unwrap() = None;
    let second = tools.bind_device_run("product", "session", "agent", &Opener, &authority);
    second.agent_role().set(true).unwrap();
    let inherited = second.workspace_device_info(&config).await;
    assert!(inherited.is_empty(), "a new binding under a revoked product publishes nothing: {inherited:?}");
    assert!(authority.reads.load(Ordering::Relaxed) > reads_before, "the new binding read the authority itself");
}

#[tokio::test]
async fn the_reminder_never_opens_the_credential_on_a_route_without_an_observation() {
    let remote = Remote::start().await;
    let config = remote.config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_device_run("product", "session", "agent", &Opener, &authority);
    bound.agent_role().set(true).unwrap();
    // No tool has contacted this Device. The reminder refuses on the cache
    // alone: no authority read and no credential opened (the opener would
    // still answer, so the proof is that the authority counter stays at zero).
    assert!(bound.workspace_device_info(&config).await.is_empty());
    assert_eq!(authority.reads.load(Ordering::Relaxed), 0);
}

/// A Local Device reports from this Engine's own Runtime memory, so its facts
/// are tied to the Runtime instance that reported them. The binding learns
/// them once per instance and re-reads whenever the instance changes or was
/// offline; what an earlier or dead instance reported is never served.
fn local_tools(instance: &str, shell: &str, live: bool) -> (DeviceTools, Arc<LocalRuntimeSlot>) {
    let runtime = super::local::fixture_local_runtime(instance, shell, live);
    // The slot is built here so the test keeps a handle to drive replacement.
    let slot = Arc::new(LocalRuntimeSlot::new(runtime));
    let mut tools = DeviceTools::new().unwrap();
    tools = tools.with_local_slot(slot.clone());
    (tools, slot)
}

fn local_config() -> EffectiveConfig {
    let config = json!({
        "tools": ["Read"],
        "workspaces": { "active":"selected", "list":[{"id":"selected", "device":"local", "path":"/workspace"}] },
        "devices": { "list":[{"id":"local", "type":"local", "root":"/device-root"}] },
        "permission": { "presence":"unattended", "attitude":"proceed", "description":"isolated local notice fixture" }
    });
    EffectiveConfig {
        source_seq: NonZeroU64::new(7).unwrap(),
        value: Arc::new(config.as_object().unwrap().clone()),
    }
}

fn bound_local<'a>(tools: &'a DeviceTools, authority: &'a CurrentAuthority) -> BoundDeviceTools<'a> {
    let bound = tools.bind_device_run("product", "session", "agent", &Opener, authority);
    bound.agent_role().set(true).unwrap();
    bound
}

#[tokio::test]
async fn local_facts_follow_the_runtime_instance_that_reported_them() {
    let config = local_config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let (tools, slot) = local_tools("instance-a", "/bin/sh", true);
    let bound = bound_local(&tools, &authority);

    // The live instance reports from memory. No Device request is made, so
    // the only authority reads are the reminder's own, one per call.
    let first = bound.workspace_device_info(&config).await;
    assert_eq!(first.get("local").map(|info| info.shell.as_str()), Some("/bin/sh"), "the live instance's facts are published");
    assert_eq!(authority.reads.load(Ordering::Relaxed), 1, "the authority is read on every call");

    // The same instance is asked again: the facts are reused, the authority
    // is still re-read.
    let again = bound.workspace_device_info(&config).await;
    assert_eq!(again.get("local").map(|info| info.shell.as_str()), Some("/bin/sh"));
    assert_eq!(authority.reads.load(Ordering::Relaxed), 2, "facts are cached per instance, authority is not");

    // The supervisor replaces the Runtime with a new instance whose shell
    // differs. The earlier instance's answer must not be served.
    let replacement = super::local::fixture_local_runtime("instance-b", "/bin/zsh", true);
    assert!(slot.replace(replacement), "a new instance is installed");
    let replaced = bound.workspace_device_info(&config).await;
    assert_eq!(replaced.get("local").map(|info| info.shell.as_str()), Some("/bin/zsh"), "the new instance's own facts replace the old ones");
    assert_ne!(replaced.get("local").map(|info| info.shell.as_str()), Some("/bin/sh"));
}

#[tokio::test]
async fn an_offline_local_instance_publishes_nothing_and_a_recovered_one_is_learned_again() {
    let config = local_config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let runtime = super::local::fixture_local_runtime("instance-a", "/bin/sh", true);
    let slot = Arc::new(LocalRuntimeSlot::new(runtime.clone()));
    let mut tools = DeviceTools::new().unwrap();
    tools = tools.with_local_slot(slot.clone());
    let bound = bound_local(&tools, &authority);
    assert_eq!(bound.workspace_device_info(&config).await.get("local").map(|info| info.shell.as_str()), Some("/bin/sh"));

    // The process is gone. No facts are published and nothing learned earlier
    // is kept for this instance.
    runtime.set_live_for_test(false);
    let offline = bound.workspace_device_info(&config).await;
    assert!(offline.is_empty(), "an offline instance publishes nothing: {offline:?}");

    // Still offline on the next boundary: the empty answer was not recorded as
    // a fact, so nothing is inherited.
    assert!(bound.workspace_device_info(&config).await.is_empty(), "an empty answer is never cached");

    // The same instance comes back: its facts are learned again.
    runtime.set_live_for_test(true);
    let recovered = bound.workspace_device_info(&config).await;
    assert_eq!(recovered.get("local").map(|info| info.shell.as_str()), Some("/bin/sh"), "a recovered instance is read again");
}

#[tokio::test]
async fn an_offline_local_device_reads_the_authority_but_publishes_nothing() {
    let config = local_config();
    let authority = CurrentAuthority { answer: Mutex::new(Some(generation(1, 1))), reads: AtomicUsize::new(0) };
    let (tools, _slot) = local_tools("instance-a", "/bin/sh", false);
    let bound = bound_local(&tools, &authority);
    assert!(bound.workspace_device_info(&config).await.is_empty());
    // A Local Device never consults the observation cache, so the refusal
    // test cannot spare the authority read: it is read, and yields nothing.
    assert_eq!(authority.reads.load(Ordering::Relaxed), 1);
}
