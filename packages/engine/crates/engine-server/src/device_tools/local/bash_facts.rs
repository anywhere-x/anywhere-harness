//! Which Local Devices the agent's `Bash` may reach, decided on what the Device
//! itself declares (DV-02, DV-09, DV-21) and on the host's own scope (CF-13) —
//! never on the Engine's guess about an operating system.
//!
//! The Engine side is the production `LocalRuntime`, the production channel
//! loop (`serve_request` + `read_replies`) and the production `bash::prepare` /
//! `bash::execute`; only the Device peer at the other end of the private pipe
//! is scripted. Every case is a table of declared facts, so the same judgement
//! is checked for each operating system the Device can report.
//!
//! It fixes one implementation deviation: `bash_facts` accepted only
//! `DeviceOs::Darwin`, so a Linux Rust Device whose Ready frame declared every
//! required operation was still refused by the Engine before a single `exec`
//! was sent. No specification limits the local `Bash` to macOS (DV-02: "不得按
//! 设备编号、local/http 连接方式或独立操作开关猜职责"; DV-33: the same Rust
//! executor is deployed for each platform). The host-scope conditions beside it
//! are not operating-system conditions and stay exactly as strict as before.

use std::{num::NonZeroU64, path::PathBuf, sync::Arc};

use anywhere_engine_core::{PortFuture, ToolCall, Value as Arg};
use anywhere_engine_runtime::{
    execution::{RunTools, ToolAuthorization, ToolCompletion},
    run_state::EffectiveConfig,
};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncWriteExt, split};

use super::super::{
    DeviceAuthority, DevicePrincipal, DeviceTools, OpenCredential, local_scope::HostScope,
    paths::DeviceOs,
};
use super::*;

const DEVICE: &str = "fixture-device";
const INSTANCE: &str = "fixture-runtime";
const SESSION: &str = "fixture-session";
const AGENT: &str = "fixture-agent";
const ROOT: &str = "/fixture-data";
const WORK: &str = "/fixture-data/work";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const FRAME_LIMIT: usize = 32 * 1024 * 1024;
const FILE_LIMIT: usize = 16 * 1024 * 1024;
const BUDGET: Duration = Duration::from_secs(30);

/// The operations a Local Device must declare before the agent's `Bash` may
/// reach it: one command plus everything a command handed to the background
/// needs to be observed and stopped. A subset is an honest refusal.
const SHELL_OPERATIONS: [&str; 6] = [
    "exec",
    "file.stat",
    "process.status",
    "process.log",
    "process.wait",
    "process.terminate",
];

/// What one fixture Local Device reports in its Ready frame and what its host
/// configured for it. The default is a fully declared, fully permitted Device.
struct Declared {
    os: DeviceOs,
    /// The Device data root the session's device declaration names.
    root: &'static str,
    /// The active workspace's directory on this Device.
    work: &'static str,
    shell: Option<&'static str>,
    sandbox: &'static str,
    read_roots: Vec<&'static str>,
    write_roots: Vec<&'static str>,
    deny_roots: Vec<&'static str>,
    allow_unsandboxed: bool,
    live: bool,
}

impl Declared {
    /// The same all-permitting host scope, written in the path grammar of the
    /// reported system: `C:\` on Windows, `/` elsewhere. With it the scope
    /// builds on every system, so a refusal is the gate's own verdict and not
    /// a scope that could not be resolved.
    fn all_paths(os: DeviceOs) -> Self {
        Self {
            os,
            root: if matches!(os, DeviceOs::Windows) { "C:\\" } else { ROOT },
            work: if matches!(os, DeviceOs::Windows) { "C:\\work" } else { WORK },
            shell: Some("/bin/sh"),
            sandbox: "none",
            read_roots: vec![if matches!(os, DeviceOs::Windows) { "C:\\" } else { "/" }],
            write_roots: vec![if matches!(os, DeviceOs::Windows) { "C:\\" } else { "/" }],
            deny_roots: vec![],
            allow_unsandboxed: true,
            live: true,
        }
    }
}

impl Default for Declared {
    fn default() -> Self {
        Self::all_paths(DeviceOs::Linux)
    }
}

/// The scripted Device: records every operation it is asked for, answers
/// `file.stat` with one existing directory and `exec` by echoing the policy it
/// received — or by refusing it the way a Device without a sandbox mechanism
/// does, before anything is spawned.
struct Peer {
    asked: std::sync::Mutex<Vec<String>>,
    exec: ExecAnswer,
}

#[derive(Clone, Copy)]
enum ExecAnswer {
    /// Completed: the outcome shape `bash::project` accepts for a foreground run.
    Completed,
    /// The Device's own refusal of a bounded policy it cannot execute (DV-09).
    RefuseBounded,
}

impl Peer {
    async fn answer(&self, operation: &str, params: &Value) -> Option<Value> {
        match operation {
            "file.stat" => Some(json!({
                "exists": true, "resolved_path": params["path"], "type": "dir",
                "size": 0, "modified_at": MODIFIED,
            })),
            "exec" => match self.exec {
                ExecAnswer::Completed => Some(json!({
                    "outcome":"completed", "output":format!("policy:{}", params["policy"]),
                    "exit_code":0, "truncated":false, "timed_out":false, "backgrounded":false,
                })),
                ExecAnswer::RefuseBounded => {
                    if params["policy"]["apply_sandbox"] == true {
                        None
                    } else {
                        Some(json!({
                            "outcome":"completed", "output":format!("policy:{}", params["policy"]),
                            "exit_code":0, "truncated":false, "timed_out":false, "backgrounded":false,
                        }))
                    }
                }
            },
            _ => {
                self.asked.lock().unwrap().push(format!("unexpected:{operation}"));
                None
            }
        }
    }

    /// One reply per frame, exactly as the serial production Device answers.
    async fn serve(self: Arc<Self>, mut device: tokio::io::DuplexStream) {
        while let Ok(frame) = read_frame(&mut device, FRAME_LIMIT).await {
            let request: Value = serde_json::from_slice(&frame).unwrap();
            assert_eq!(request["protocol_version"], PROTOCOL_VERSION);
            assert!(request.get("device_id").is_none());
            assert_eq!(request["runtime_instance_id"], INSTANCE);
            let operation = request["operation"].as_str().unwrap().to_owned();
            self.asked.lock().unwrap().push(operation.clone());
            let mut reply = json!({
                "runtime_instance_id": INSTANCE,
                "request_id": request["request_id"], "operation": operation,
            });
            match self.answer(&operation, &request["params"]).await {
                Some(result) => {
                    reply["state"] = json!("completed");
                    reply["result_certainty"] = json!("known");
                    reply["result"] = result;
                }
                // A bounded policy on a host with no sandbox mechanism: the
                // Device refuses before spawning, and says the request was
                // never executed.
                None => {
                    assert_eq!(operation, "exec");
                    reply["state"] = json!("rejected");
                    reply["result_certainty"] = json!("not_executed");
                    reply["error"] = json!({"code":"DEVICE_UNSUPPORTED",
                        "detail":"No verified Local command sandbox is available on this host"});
                }
            }
            let reply = serde_json::to_vec(&reply).unwrap();
            device.write_u32(reply.len() as u32).await.unwrap();
            device.write_all(&reply).await.unwrap();
            device.flush().await.unwrap();
        }
    }
}

/// One isolated Local binding: the production runtime, the production channel
/// loop and the scripted Device peer. The Engine worker runs until the pipe
/// closes.
struct Fixture {
    runtime: Arc<LocalRuntime>,
    peer: Arc<Peer>,
    /// The Device data root and the workspace directory, in the reported
    /// system's path grammar.
    root: &'static str,
    work: &'static str,
    worker: tokio::task::JoinHandle<()>,
    _stop: tokio::sync::watch::Sender<bool>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Fixture {
    fn start(declared: Declared, exec: ExecAnswer) -> Self {
        let peer = Arc::new(Peer {
            asked: Default::default(),
            exec,
        });
        let (root, work) = (declared.root, declared.work);
        // The host scope is derived from the declared roots with the same
        // `HostScope::new` the production `install_scope` uses.
        let settings = crate::config::LocalRuntimeSettings {
                    operations: SHELL_OPERATIONS.iter().map(|op| (*op).to_owned()).collect(),
            profile_dir: PathBuf::from(root),
            // This fixture never starts a Device process, so the host-named executable is never read.
            device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),

            read_roots: declared.read_roots.iter().map(|root| PathBuf::from(root)).collect(),
            write_roots: declared.write_roots.iter().map(|root| PathBuf::from(root)).collect(),
            deny_roots: declared.deny_roots.iter().map(|root| PathBuf::from(root)).collect(),
            allow_unsandboxed: declared.allow_unsandboxed,
        };
        let scope = OnceLock::from(HostScope::new(&settings, declared.os).unwrap());
        let (requests, mut queue) = mpsc::unbounded_channel();
        let (observations, _observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let runtime = Arc::new(LocalRuntime {
            device_id: Arc::from(DEVICE),
            directories: Default::default(),
            runtime_instance_id: Arc::from(INSTANCE),
            os: declared.os,

            runtime_version: String::new(),
            arch: String::new(),
            sandbox: declared.sandbox.to_owned(),
            sandbox_reason: String::new(),
            shell: declared.shell.map(str::to_owned),
            shell_syntax: declared.shell.map(|_| "fixture".to_owned()),
            allow_unsandboxed: declared.allow_unsandboxed,
            file_stat_hash: false,
            file_create_new: false,
            file_append: false,
            max_frame_bytes: FRAME_LIMIT,
            max_file_bytes: FILE_LIMIT,
            max_file_write_bytes: FILE_LIMIT,
            scope,
            live: Arc::new(AtomicBool::new(declared.live)),
            requests,
            observations,
            exec_control: super::fixture_exec_control(),
            stop: stop.clone(),
            task: Mutex::new(None),
        });
        let (engine, device) = tokio::io::duplex(FRAME_LIMIT);
        let (mut engine_output, engine_input) = split(engine);
        // The Device peer is serving before the Engine sends its first frame.
        let serving = tokio::spawn(Arc::clone(&peer).serve(device));
        let worker = tokio::spawn(async move {
            let routes = Router::default();
            let reader =
                process_observation::read_replies(&mut engine_output, FRAME_LIMIT, &routes);
            tokio::pin!(reader);
            let serving_inner = async {
                let writer = Mutex::new(engine_input);
                let mut stopping = stopping;
                loop {
                    // Same shape as the production channel loop: a stop wins
                    // over the next queued request, and a failed channel ends it.
                    let request = tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        _ = routes.failed.notified() => break,
                        value = queue.recv() => value,
                    };
                    let Some(request) = request else { break };
                    if !serve_request(&writer, &routes, request, &mut stopping).await {
                        break;
                    }
                }
            };
            tokio::pin!(serving_inner);
            tokio::select! {
                () = &mut serving_inner => (),
                _ = &mut reader => serving_inner.await,
            }
            let _ = serving.await;
        });
        Self { runtime, peer, root, work, worker, _stop: stop }
    }

    /// Everything the Device was asked for, in order.
    fn asked(&self) -> Vec<String> {
        self.peer.asked.lock().unwrap().clone()
    }

    fn execs(&self) -> usize {
        self.asked().iter().filter(|op| op.as_str() == "exec").count()
    }

    /// The bound Local Device the way `bash::prepare` holds it. Built directly
    /// rather than through `LocalRuntime::bind`, which already refuses a
    /// runtime that is not live: whether the gate admits this Device is what
    /// is under test, so the gate alone must answer.
    fn device(&self) -> LocalDevice {
        LocalDevice {
            runtime: Arc::clone(&self.runtime),
            root: self.root.to_owned(),
            identity: crate::device_tools::local::fixture_identity(DEVICE, SESSION, AGENT),
            windows_sandbox: None,
        }
    }

    /// The session configuration that selects this Device and this workspace.
    fn config(&self, bounded: bool, preset: &str) -> EffectiveConfig {
        let permission = if preset == "full_access" {
            let mut raw = json!({"permission":{"preset":preset}});
            super::super::normalize::normalize_main_permission(&mut raw).unwrap();
            raw["permission"].clone()
        } else if bounded {
            json!({
                "presence":"unattended", "attitude":"cautious", "description":"isolated local bash fixture",
                "paths":{"write":{"allow":["{workspace}"]}},
            })
        } else {
            json!({
                "presence":"unattended", "attitude":"cautious", "description":"isolated local bash fixture",
                "paths":{"write":{"allow":["*"]}},
            })
        };
        let value = json!({
            "tools": ["Bash"],
            "devices": {"list":[{"id":DEVICE, "type":"local", "root":self.root}]},
            "workspaces": {"active":"selected", "list":[{"id":"selected", "path":self.work, "device":DEVICE}]},
            "permission": permission,
        });
        EffectiveConfig {
            source_seq: NonZeroU64::new(7).unwrap(),
            value: Arc::new(value.as_object().unwrap().clone()),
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

fn bash_call(id: &str, command: &str, escape: &str) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "Bash".into(),
        side_effect: true,
        ..ToolCall::default()
    };
    call.arguments.insert("command".into(), Arg::String(command.into()));
    if !escape.is_empty() {
        call.arguments
            .insert("sandbox_escape_reason".into(), Arg::String(escape.into()));
    }
    call
}

const PLAIN: &str = "printf x > marker.txt";

fn denial(authorization: &ToolAuthorization) -> (Map<String, Value>, String) {
    match authorization {
        ToolAuthorization::Deny { basis, reason } => (basis.clone(), reason.clone()),
        ToolAuthorization::Allow { basis } => panic!("expected a denial, got an allow: {basis:?}"),
        ToolAuthorization::InvalidParams { reason } => panic!("expected a denial, got invalid params: {reason}"),
        _ => panic!("expected a denial"),
    }
}

async fn prepare(fixture: &Fixture, config: &EffectiveConfig, call: &ToolCall) -> ToolAuthorization {
    let tools = DeviceTools::new().unwrap().with_local(Arc::clone(&fixture.runtime));
    let (opener, authority) = (Opener, Authority);
    let bound = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    bound.agent_role().set(true).unwrap();
    bound.prepare(config, call).await.unwrap()
}

/// What `prepare` leaves behind when it allows a call: the recorded basis.
async fn planned(fixture: &Fixture, config: &EffectiveConfig, call: &ToolCall) -> Map<String, Value> {
    match prepare(fixture, config, call).await {
        ToolAuthorization::Allow { basis } => basis,
        ToolAuthorization::Deny { basis, reason } => {
            panic!("expected the call to be allowed, got a denial: {basis:?} {reason}")
        }
        ToolAuthorization::InvalidParams { reason } => {
            panic!("expected the call to be allowed, got invalid params: {reason}")
        }
        _ => panic!("expected the call to be allowed, got an approval or a delivery"),
    }
}

/// The `exec` parameters `bash::prepare` sends for one command, in the wire
/// shape of `bash.rs`: the policy is the only part that varies between the
/// three outcomes, so it is the argument.
fn exec_params(policy: Value) -> Value {
    json!({"root":ROOT, "cwd":WORK, "command":PLAIN, "timeout_ms":5000,
        "max_output_bytes":65536, "background_on_budget":true, "policy":policy, "note":"fixture"})
}

/// Dispatch one command through the production `bash_exec` on the bound
/// Device. `bash_exec` is what `bash::execute_prepared` calls for a Local
/// target once a Run's lease fence has authorized the dispatch; the fence's
/// part is the `recheck` it hands over, re-asked at the head of the queue, so
/// this fixture supplies one that answers "still authorized".
async fn dispatch(fixture: &Fixture, id: &str, policy: Value) -> Result<Value, DeviceError> {
    let device = fixture.device();
    let slot = device.reserve().await?;
    device
        .bash_exec(slot, id, exec_params(policy), Instant::now() + BUDGET, || async {
            Ok::<(), DeviceError>(())
        })
        .await
}

#[tokio::test]
async fn a_fully_declared_local_device_is_reached_on_linux_and_macos_alike() {
    // Contract 1: the declared facts decide. The same complete declaration is
    // accepted on Linux and on macOS, and the Device's own sandbox claim is
    // passed through untouched (`none`), never upgraded or refused by the Engine.
    for (label, os) in [("linux", DeviceOs::Linux), ("macos", DeviceOs::Darwin)] {
        timeout(BUDGET, async {
            let fixture = Fixture::start(
                Declared { os, ..Declared::default() },
                ExecAnswer::Completed,
            );
            let device = fixture.device();
            let facts = device.bash_facts();
            let facts = facts.as_ref().expect("a fully declared Local Device is reachable");
            assert_eq!(facts.stable_device_id, DEVICE);
            assert_eq!(facts.runtime_instance_id, INSTANCE);
            assert_eq!(facts.root, ROOT);
            assert_eq!(facts.sandbox, "none", "the Device's own claim is passed through");
            assert!(facts.allow_unsandboxed);
            // `prepare` allows an ordinary command and plans it.
            let config = fixture.config(false, "full_access");
            let basis = planned(&fixture, &config, &bash_call("plain", PLAIN, "")).await;
            assert_eq!(basis["code"], "no_boundary", "{label}");
            assert_eq!(fixture.execs(), 0, "{label}: prepare plans, it does not dispatch");
            // The plan really reaches the Device: the production `bash_exec`
            // writes the command and relays the Device's own receipt.
            let receipt = dispatch(&fixture, "plain-run", json!({"apply_sandbox":false,"outside_sandbox":false}))
                .await
                .unwrap_or_else(|error| panic!("{label}: the command was dispatched: {error:?}"));
            assert_eq!(receipt["outcome"], "completed", "{label}: {receipt}");
            assert_eq!(receipt["exit_code"], 0, "{label}: {receipt}");
            assert_eq!(fixture.execs(), 1, "{label}: exactly one exec");
            assert_eq!(fixture.asked(), ["file.stat", "exec"], "{label}");
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn windows_and_an_unidentified_posix_host_are_never_assumed_runnable() {
    // Contract 3: only the two explicitly named systems are accepted. Windows
    // is refused by `unrestricted_posix_files`, and `Posix` — the value the
    // Ready frame carries for a system the Device did not name — is refused
    // because it was never named. Neither sends anything to the Device.
    for (label, os) in [("windows", DeviceOs::Windows), ("unidentified posix", DeviceOs::Posix)] {
        timeout(BUDGET, async {
            // Every other condition is satisfied, so whichever one refuses is
            // the operating-system verdict alone.
            let fixture = Fixture::start(Declared::all_paths(os), ExecAnswer::Completed);
            assert!(fixture.device().bash_facts().is_none(), "{label}");
            let config = fixture.config(false, "full_access");
            let (basis, _) = denial(&prepare(&fixture, &config, &bash_call("plain", PLAIN, "")).await);
            assert_eq!(basis["source"], "device_binding", "{label}");
            assert_eq!(basis["code"], "DEVICE_UNSUPPORTED", "{label}");
            assert_eq!(fixture.execs(), 0, "{label}: nothing is dispatched");
            assert!(!fixture.asked().iter().any(|op| op.starts_with("unexpected")), "{label}");
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_missing_or_narrowed_scope_is_refused_before_anything_is_dispatched() {
    // Contract 2: each condition beside the operating system is checked on its
    // own. Removing or narrowing any one of them refuses the call with the
    // same known code, and no `exec` ever reaches the Device.
    let cases: Vec<(&str, Declared)> = vec![
        ("no shell", Declared { shell: None, ..Default::default() }),
        ("empty shell", Declared { shell: Some(""), ..Default::default() }),
        ("a denied root", Declared { deny_roots: vec!["/fixture-data/secret"], ..Default::default() }),
        ("a finite read root", Declared { read_roots: vec!["/fixture-data"], ..Default::default() }),
        ("a finite write root", Declared { write_roots: vec!["/fixture-data"], ..Default::default() }),
        ("no read root", Declared { read_roots: vec![], ..Default::default() }),
        ("no write root", Declared { write_roots: vec![], ..Default::default() }),
    ];
    for (label, declared) in cases {
        timeout(BUDGET, async {
            let fixture = Fixture::start(declared, ExecAnswer::Completed);
            assert!(fixture.device().bash_facts().is_none(), "{label}");
            let config = fixture.config(false, "full_access");
            let (basis, _) = denial(&prepare(&fixture, &config, &bash_call("plain", PLAIN, "")).await);
            assert_eq!(basis["code"], "DEVICE_UNSUPPORTED", "{label}");
            assert_eq!(basis["source"], "device_binding", "{label}");
            assert_eq!(fixture.execs(), 0, "{label}: nothing is dispatched");
            assert!(!fixture.asked().iter().any(|op| op.starts_with("unexpected")), "{label}");
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_local_device_whose_channel_is_down_is_unavailable_not_unsupported() {
    // A closed channel is not a capability verdict. The binding itself refuses
    // before the gate is consulted, with the availability code.
    timeout(BUDGET, async {
        let fixture = Fixture::start(
            Declared { live: false, ..Default::default() },
            ExecAnswer::Completed,
        );
        assert!(fixture.device().bash_facts().is_none());
        assert!(
            fixture
                .runtime
                .bind(ROOT, crate::device_tools::local::fixture_identity(DEVICE, SESSION, AGENT))
                .is_none(),
            "the binding refuses a runtime that is not live"
        );
        let config = fixture.config(false, "full_access");
        let (basis, _) = denial(&prepare(&fixture, &config, &bash_call("plain", PLAIN, "")).await);
        assert_eq!(basis["code"], "DEVICE_UNAVAILABLE");
        assert_eq!(fixture.execs(), 0);
        assert!(fixture.asked().is_empty(), "nothing reaches a Device whose channel is down");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_three_outcomes_follow_the_policy_sent_never_the_sandbox_claim_on_linux() {
    // Contract 4: the three states on a Linux Local Device that reports no
    // sandbox. The Engine decides from the policy this call will carry, and the
    // Device's `sandbox` claim is only reported.
    timeout(BUDGET, async {
        // 1. No boundary (all paths, no deny list): trusted, no policy, the
        //    command runs. Whether the Device has a sandbox does not take part.
        let fixture = Fixture::start(Declared::default(), ExecAnswer::Completed);
        let config = fixture.config(false, "full_access");
        let ToolAuthorization::Allow { basis } = prepare(&fixture, &config, &bash_call("bare", PLAIN, "")).await else {
            panic!("an unbounded command is trusted")
        };
        assert_eq!(basis["code"], "no_boundary");
        assert_eq!(basis["sandbox"], "none", "the claim is reported, not acted on");
        assert!(basis.get("escalated").is_none());
        assert_eq!(fixture.execs(), 0, "prepare never dispatches the command");
        assert_eq!(fixture.asked(), ["file.stat"], "only the workspace probe precedes the plan");

        // 2. A bounded policy on a Device with no sandbox: the Engine hands it
        //    over and the Device refuses it before anything is spawned. The
        //    refusal is relayed as the Device's own known result: one exec, no
        //    retry with another policy, no approval.
        let fixture = Fixture::start(Declared::default(), ExecAnswer::RefuseBounded);
        let config = fixture.config(true, "");
        let ToolAuthorization::Allow { basis } = prepare(&fixture, &config, &bash_call("inside", PLAIN, "")).await else {
            panic!("a bounded policy is handed to the Device, not refused by the Engine")
        };
        assert_eq!(basis["code"], "sandbox_inside");
        assert_eq!(basis["sandbox"], "none");
        // The bounded policy is really sent, and the Device's refusal comes
        // back as the Device's own verified result: known not executed, sent
        // exactly once, never retried with another policy.
        let error = dispatch(
            &fixture,
            "inside-run",
            json!({"apply_sandbox":true, "outside_sandbox":false,
                "sandbox_paths":{"writable":["/fixture-data/work"], "write_denied":[], "read_denied":[]}}),
        )
        .await
        .err().expect("a bounded policy on a Device without a sandbox is refused by the Device");
        assert_eq!(error.code, "DEVICE_UNSUPPORTED", "the Device's own code is relayed");
        let call = bash_call("inside", PLAIN, "");
        let ToolCompletion::Result(message) = super::super::bash::fixture_completion(&call, Err(error.clone())) else {
            panic!("a verified refusal must produce a failed tool message")
        };
        assert!(message.content.contains("No verified Local command sandbox is available on this host"));
        assert_eq!(error.dispatch_stage, crate::device_endpoint::DispatchStage::Sent, "it was sent");
        assert_eq!(error.result_certainty, crate::device_endpoint::Certainty::NotExecuted, "known not executed");
        assert!(error.receipt_verified, "a verified Device receipt, not an Engine guess");
        assert_eq!(fixture.execs(), 1, "one exec, never a retry with another policy");

        // 3. An escape on a Device with no sandbox asks exactly as it does on a
        //    Device with one: whether the Device has a sandbox is not part of
        //    the approval precondition. Nobody is present, so it is refused
        //    without dispatch — the same answer as on macOS.
        let (basis, _) = denial(&prepare(&fixture, &config, &bash_call("escape", PLAIN, "needs the host toolchain")).await);
        assert_eq!(basis["source"], "command");
        assert_eq!(basis.get("code"), None, "the disposition's own refusal carries no device code");
        assert_eq!(fixture.execs(), 1, "an escape nobody approved sends nothing");
        assert!(!fixture.asked().iter().any(|op| op.starts_with("unexpected")));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unsandboxed_command_still_meets_the_hosts_own_authority_on_linux() {
    // The host's `allow_unsandboxed` is its own boundary, independent of the
    // sandbox mechanism (DV-09, PM-23). On Linux as on macOS, a no-policy
    // request the host did not permit is refused before dispatch — reaching
    // the Device at all (the gate above) grants nothing by itself.
    timeout(BUDGET, async {
        let fixture = Fixture::start(
            Declared { allow_unsandboxed: false, ..Default::default() },
            ExecAnswer::Completed,
        );
        assert!(fixture.device().bash_facts().is_some(), "the Device is reachable; that alone grants nothing");
        let config = fixture.config(false, "full_access");
        let (basis, reason) = denial(&prepare(&fixture, &config, &bash_call("bare", PLAIN, "")).await);
        assert_eq!(basis["source"], "device_binding");
        assert_eq!(
            basis.get("code"), None,
            "the host's own refusal is not a device capability verdict: {basis:?}"
        );
        assert!(reason.contains("denies unsandboxed"), "{reason}");
        assert_eq!(fixture.execs(), 0, "nothing is dispatched");
        assert_eq!(fixture.asked(), ["file.stat"], "only the cwd probe precedes the host's refusal");
    })
    .await
    .unwrap();
}
