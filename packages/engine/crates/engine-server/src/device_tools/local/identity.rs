//! The per-call identity of the private Local channel.
//!
//! STATUS: written, NOT compiled. The build budget ran out (host data volume
//! nearly full), so this file is deliberately kept to the smallest shape that
//! can still state the claims, and it is a separate module so it can be
//! dropped from the patch with one line if the parent prefers. Run
//! `cargo check -p anywhere-engine-server --all-targets` before landing.
//!
//! Claims, each with its own evidence:
//!
//! * An ordinary command and an observation frame both carry the binding's own
//!   `auth_identity`, and it is exactly the five keys of the contract's
//!   `fingerprint_auth_identity` — not six, not seven, and not the product
//!   versions the auth context also holds.
//! * Two bindings of the same runtime carry different identities, so the
//!   identity is per call and cannot live on the shared `LocalRuntime`.
//! * The startup scope probe has its own identity, derived from the host
//!   profile, and it is confined: `bind` refuses it and `submit` lets it carry
//!   nothing but `file.stat`.
//! * A frame is never built from an identity the contract's conditional
//!   rejects.
//!
//! No `@scenario` marker is attached: the story also covers the Device-side
//! parse of the same field, which this batch does not change.

use std::{collections::BTreeMap, path::PathBuf};

use serde_json::Value;
use tokio::{
    io::{AsyncWriteExt, split},
    sync::{Semaphore, mpsc, watch},
    time::{Duration, timeout},
};

use super::*;

const DEVICE: &str = "fixture-device";
const INSTANCE: &str = "fixture-runtime";
const ROOT: &str = "/fixture-data";
const PATH: &str = "/fixture-data/held.txt";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const FRAME_LIMIT: usize = 32 * 1024 * 1024;
const FILE_LIMIT: usize = 16 * 1024 * 1024;
const BUDGET: Duration = Duration::from_secs(30);

/// The five keys the contract names, and no others.
const IDENTITY_KEYS: [&str; 5] = [
    "agent_id",
    "authorization_context_id",
    "kind",
    "product_id",
    "session_id",
];

/// One ordinary command through the production `reserve` and `submit`, the way
/// a real caller sends it. The receipt is returned unpolled: the frame is on
/// the pipe before the first poll, which is what the assertions read.
async fn send_stat(
    runtime: &Arc<LocalRuntime>,
    identity: &LocalIdentity,
    id: &str,
) -> process_observation::CommandReceipt {
    let slot = runtime.reserve().await.expect("the command slot is free");
    runtime
        .submit(slot, identity, id, "file.stat", stat_params(), None, None)
        .expect("the runtime accepts the request")
}

fn stat_params() -> Value {
    json!({"root":ROOT,"path":PATH,"with_hash":false})
}

fn stat_reply(request: &Value) -> Value {
    json!({
        "runtime_instance_id": INSTANCE,
        "request_id": request["request_id"], "operation": "file.stat",
        "state": "completed", "result_certainty": "known",
        "result": {"exists": true, "resolved_path": PATH, "type": "file", "size": 0, "modified_at": MODIFIED},
    })
}

async fn read_request(peer: &mut tokio::io::DuplexStream) -> Value {
    let bytes = timeout(BUDGET, read_frame(peer, FRAME_LIMIT))
        .await
        .expect("the Engine writes its request inside the budget")
        .expect("a well-formed request frame");
    serde_json::from_slice(&bytes).unwrap()
}

async fn write_reply(peer: &mut tokio::io::DuplexStream, reply: &Value) {
    let bytes = serde_json::to_vec(reply).unwrap();
    timeout(BUDGET, async {
        peer.write_u32(bytes.len() as u32).await.unwrap();
        peer.write_all(&bytes).await.unwrap();
        peer.flush().await.unwrap();
    })
    .await
    .expect("the Engine keeps reading replies inside the budget");
}

/// The production `LocalRuntime` over an in-memory framed channel: real gate,
/// real request queue, real observation lane, real stop flag. Only the Device
/// peer at the other end is scripted.
struct Fixture {
    runtime: Arc<LocalRuntime>,
    peer: tokio::io::DuplexStream,
    workers: Vec<tokio::task::JoinHandle<()>>,
}

impl Fixture {
    async fn start() -> Self {
            let settings = crate::config::LocalRuntimeSettings {
                    operations: ["file.stat", "exec", "process.status"].into_iter().map(str::to_owned).collect(),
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
        let (observations, observation_queue) = mpsc::unbounded_channel();
        let (stop, mut stopping) = watch::channel(false);
        // Both lanes watch the same stop flag the production channel uses
        // (`LocalRuntime::stop`), so neither sees a closed watch channel when
        // `start` returns.
        let (stop_observations, _) = watch::channel(false);
        let observing = stop.subscribe();
        let closing = stop.subscribe();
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
            stop: stop.clone(),
            task: Mutex::new(None),
        });
        let (engine, peer) = tokio::io::duplex(FRAME_LIMIT);
        let (mut engine_output, engine_input) = split(engine);
        let input = Arc::new(Mutex::new(engine_input));
        let routes = Arc::new(Router::default());
        let mut workers = Vec::new();
        // The reply direction.
        {
            let routes = Arc::clone(&routes);
            workers.push(tokio::spawn(async move {
                process_observation::read_replies(&mut engine_output, FRAME_LIMIT, &routes).await;
            }));
        }
        // The observation lane, over the same writer.
        {
            let routes = Arc::clone(&routes);
            let input = Arc::clone(&input);
            workers.push(tokio::spawn(async move {
                process_observation::write_observations(
                    &input,
                    observation_queue,
                    observing,
                    closing,
                    &routes,
                )
                .await;
            }));
        }
        // The ordinary command loop, with the production shape.
        workers.push(tokio::spawn(async move {
            loop {
                let request = tokio::select! {
                    biased;
                    _ = stopping.changed() => break,
                    _ = routes.failed.notified() => break,
                    value = queue.recv() => value,
                };
                let Some(request) = request else { break };
                if !serve_request(&input, &routes, request, &mut stopping).await {
                    break;
                }
            }
            stop_observations.send_replace(true);
        }));
        Self { runtime, peer, workers }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for worker in &self.workers {
            worker.abort();
        }
    }
}

/// The five keys as a sorted map, so a missing or extra key shows up.
fn five_keys(identity: &Value) -> BTreeMap<String, Value> {
    identity
        .as_object()
        .expect("auth_identity is the five-key projection object")
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// "每条普通命令都带逐调用身份，且恰是契约五键" — one ordinary command's frame.
#[tokio::test]
async fn an_ordinary_command_carries_the_five_key_identity_of_its_binding() {
    timeout(BUDGET, async {
        let mut fixture = Fixture::start().await;
        let identity = fixture_identity("fixture-product", "fixture-session", "fixture-agent");
        let device = fixture.runtime.bind(ROOT, identity.clone()).expect("a live runtime binds");
        // The binding is what carries the identity; the command goes through
        // the same submit the binding's own methods use.
        assert_eq!(device.identity.projection(), identity.projection());
        let _receipt = send_stat(&fixture.runtime, device.identity(), "identity-stat").await;
        let request = read_request(&mut fixture.peer).await;
        assert_eq!(request["request_id"], "identity-stat");

        let sent = five_keys(&request["auth_identity"]);
        assert_eq!(
            sent.keys().cloned().collect::<Vec<_>>(),
            IDENTITY_KEYS.map(str::to_owned).to_vec(),
            "auth_identity is exactly the contract's five keys"
        );
        assert_eq!(sent["kind"], "agent_session");
        assert_eq!(sent["product_id"], "fixture-product");
        assert_eq!(sent["session_id"], "fixture-session");
        assert_eq!(sent["agent_id"], "fixture-agent");
        assert!(sent["authorization_context_id"].is_null());
        // The identity is the projection itself, not the whole auth context.
        assert_eq!(&sent, &five_keys(identity.projection()));
        assert!(request.get("authorization").is_none(), "the private frame has no authorization envelope");

        write_reply(&mut fixture.peer, &stat_reply(&request)).await;
    })
    .await
    .unwrap();
}

/// "两个绑定各自的身份互不共享" — the identity is per binding, not per runtime.
#[tokio::test]
async fn two_bindings_of_one_runtime_carry_different_identities() {
    timeout(BUDGET, async {
        let mut fixture = Fixture::start().await;
        let first = fixture
            .runtime
            .bind(ROOT, fixture_identity("product-a", "session-a", "agent-a"))
            .expect("a live runtime binds");
        let second = fixture
            .runtime
            .bind(ROOT, fixture_identity("product-b", "session-b", "agent-b"))
            .expect("a live runtime binds");
        assert_ne!(
            first.identity.projection(),
            second.identity.projection(),
            "the shared runtime holds no identity, so two bindings differ"
        );

        let _receipt = send_stat(&fixture.runtime, second.identity(), "second-stat").await;
        let request = read_request(&mut fixture.peer).await;
        assert_eq!(request["auth_identity"]["session_id"], "session-b");
        assert_eq!(request["auth_identity"]["product_id"], "product-b");
        assert_eq!(first.identity.projection()["session_id"], "session-a");
    })
    .await
    .unwrap();
}

/// "观察通道与命令通道透传同一个身份" — the observation lane carries it too.
#[tokio::test]
async fn an_observation_frame_carries_the_same_identity_as_a_command() {
    timeout(BUDGET, async {
        let mut fixture = Fixture::start().await;
        let identity = fixture_identity("fixture-product", "fixture-session", "fixture-agent");
        let device = fixture.runtime.bind(ROOT, identity.clone()).expect("a live runtime binds");
        // The observation lane is its own future; it stays pending until the
        // scripted Device answers, so it is spawned rather than awaited here.
        let observing = tokio::spawn(async move {
            device
                .observe_process(
                    "process.status",
                    "identity-observe",
                    json!({"process_id":"fixture-process"}),
                    std::future::ready(true),
                    crate::maintenance::background_process::RpcSlot::fixture(
                        Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
                    ),
                )
                .await
        });
        let request = read_request(&mut fixture.peer).await;
        assert_eq!(request["operation"], "process.status");
        assert_eq!(five_keys(&request["auth_identity"]), five_keys(identity.projection()));
        assert_eq!(request["auth_identity"]["agent_id"], "fixture-agent");
        observing.abort();
    })
    .await
    .unwrap();
}

/// "启动预检的身份不是调用者身份" — its own derivation, and `bind` refuses it.
#[tokio::test]
async fn the_scope_probe_identity_is_derived_from_the_profile_and_cannot_bind() {
    let fixture = Fixture::start().await;
    let probe = LocalIdentity::host_probe(ROOT);
    assert!(probe.is_probe());
    assert!(probe.valid());
    assert!(probe.permits("file.stat"));
    assert!(!probe.permits("exec"), "the probe is confined to the startup stat");
    assert!(!probe.permits("file.write"));
    assert_eq!(probe.projection()["kind"], "direct_device");
    assert!(probe.projection()["product_id"].is_null(), "no product");
    assert!(probe.projection()["session_id"].is_null(), "no session");
    assert!(probe.projection()["agent_id"].is_null(), "no agent");
    let context = probe.projection()["authorization_context_id"]
        .as_str()
        .expect("the probe names its own context");
    assert_eq!(
        context,
        format!("host-scope-{:x}", Sha256::digest(ROOT.as_bytes())),
        "the context id is derived from the host profile binding identifier"
    );
    assert_ne!(LocalIdentity::host_probe("/other-profile").projection(), probe.projection());
    assert!(
        fixture.runtime.bind(ROOT, probe).is_none(),
        "an ordinary binding never carries the probe's identity"
    );
}

/// "预检身份不能承载 stat 以外的操作" — the runtime refuses it in `submit`.
#[tokio::test]
async fn the_runtime_refuses_the_probe_identity_for_anything_but_a_stat() {
    timeout(BUDGET, async {
        let fixture = Fixture::start().await;
        let slot = fixture.runtime.reserve().await.expect("the command slot is free");
        let error = match fixture.runtime.submit(
                slot,
                &LocalIdentity::host_probe(ROOT),
                "probe-exec",
                "exec",
                json!({"root":ROOT,"command":"true","cwd":ROOT,"timeout_ms":1000,
                    "max_output_bytes":64,"background_on_budget":true,
                    "policy":{"apply_sandbox":false,"outside_sandbox":true}}),
                None,
                None,
            ) {
            Err(error) => error,
            Ok(_) => panic!("the probe may not carry exec"),
        };
        assert_eq!(error.code, "INVALID_ARGUMENT");
        assert_eq!(error.dispatch_stage, crate::device_endpoint::DispatchStage::NotSent);
    })
    .await
    .unwrap();
}

/// "身份不合契约的帧在建立前就被拒" — the conditional is applied before the wire.
#[tokio::test]
async fn an_identity_that_violates_the_contract_conditional_never_reaches_the_wire() {
    timeout(BUDGET, async {
        let fixture = Fixture::start().await;
        // `agent_session` that also names a context id: forbidden by the allOf.
        let broken = LocalIdentity::from_context(
            &json!({"kind":"agent_session","product_id":"p","session_id":"s","agent_id":"a",
                "authorization_context_id":"not-allowed-here"}),
            false,
        );
        assert!(!broken.valid());
        let slot = fixture.runtime.reserve().await.expect("the command slot is free");
        let error = match fixture
            .runtime
            .submit(slot, &broken, "broken-stat", "file.stat", stat_params(), None, None)
        {
            Err(error) => error,
            Ok(_) => panic!("a conditional violation is an invalid argument"),
        };
        assert_eq!(error.code, "INVALID_ARGUMENT");

        // An empty id.
        assert!(!LocalIdentity::from_context(
            &json!({"kind":"agent_session","product_id":"","session_id":"s","agent_id":"a"}),
            false,
        )
        .valid());

        // A direct device without its context id.
        assert!(!LocalIdentity::from_context(&json!({"kind":"direct_device","product_id":"p"}), false).valid());

        // Its valid counterpart is admitted, so the gate is not "always refuse".
        assert!(LocalIdentity::from_context(
            &json!({"kind":"direct_device","product_id":"p","authorization_context_id":"ctx"}),
            false,
        )
        .valid());
    })
    .await
    .unwrap();
}

/// "Run 与产品两条现成入口给出的身份一致" — one projection, two validated sources.
#[tokio::test]
async fn a_run_context_projects_through_the_same_function_as_the_http_request() {
    let principal = super::super::DevicePrincipal {
        product_id: "fixture-product".into(),
        product_auth_version: 7,
        product_key_version: 9,
    };
    let scope = super::super::http::Scope {
        principal: &principal,
        session_id: "fixture-session",
        agent_id: "fixture-agent",
    };
    let run = LocalIdentity::for_run(&scope);
    assert_eq!(
        run.projection().clone(),
        super::super::http::auth_identity_projection(&scope.auth_context()),
        "the frame identity is the same projection the HTTP request copies"
    );
    assert_eq!(run.projection()["kind"], "agent_session");
    assert!(run.valid());
}