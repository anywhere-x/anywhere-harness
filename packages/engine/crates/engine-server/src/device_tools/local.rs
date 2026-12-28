//! Owner-controlled Local Device binding over the packaged executor's private stdio.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json, value::RawValue};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout, timeout_at},
};

use crate::{config::LocalRuntimeSettings, process_log::ProcessLog};

mod process_observation;
mod session_process;
mod supervision;
pub(crate) use supervision::{LocalRuntimeSlot, LocalRuntimeSupervisor};
use process_observation::{ControlRequest, Expected, ObservationRequest, Router};

use super::{
    MAX_SAFE_INTEGER, clock,
    http::{
        DeviceError, EntryType, ListResult, ReadResult, Stat, WriteResult,
        auth_identity_projection, identifier,
    },
    local_scope::{HostScope, PathAccess},
    paths::DeviceOs,
    product::ProductAdmission,
    skill::{ASSET_PACK_REPLY_BYTES, AssetPackReceipt, PackedAsset},
};
// Only the whole-package `asset_unpack` names these two, and it is built for
// the tests alone (see its own note).
#[cfg(test)]
use super::skill::{AssetTarget, AssetUnpackReceipt};

/// Who a Local call is made for. Every frame carries one, and it is the same
/// five-key projection the HTTP request copies (`fingerprint_auth_identity`),
/// so the private channel never invents an identity of its own and never has a
/// second definition of what the five keys are.
///
/// The projection is taken from an auth context this crate already validated
/// and uses on the HTTP path — `Scope::auth_context` for a Run,
/// `ProductAdmission::auth_context` for a product call — through the one
/// `auth_identity_projection`. Nothing here assembles ids by hand.
///
/// The value is per call and immutable: `LocalRuntime` holds no identity at
/// all, and a `LocalDevice` is the pair (root, identity) a caller was given.
/// There is deliberately no default and no "anonymous" member — a caller that
/// cannot name its own identity cannot send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LocalIdentity {
    /// Exactly the five keys of the contract's `fingerprint_auth_identity`.
    projection: Value,
    /// The startup scope probe: an identity defined only by the host
    /// configuration, confined to the one metadata stat that resolves roots.
    probe: bool,
}

impl LocalIdentity {
    /// The identity of one Run's call, projected from the scope the binding
    /// authenticates with.
    pub(super) fn for_run(scope: &super::http::Scope<'_>) -> Self {
        Self::from_context(&scope.auth_context(), false)
    }

    /// The identity of a product call, projected from the same context the
    /// product path sends over HTTP.
    pub(super) fn for_product(admission: ProductAdmission<'_>) -> Self {
        Self::from_context(&admission.auth_context(), false)
    }

    /// Any already-validated auth context, through the one projection.
    fn from_context(context: &Value, probe: bool) -> Self {
        Self { projection: auth_identity_projection(context), probe }
    }

    /// The scope probe's own identity: a Direct context defined only by the
    /// host configuration that `HostScope::new` accepted — no product, no
    /// session, no agent — whose context id is derived from the same host
    /// profile binding identifier the runtime already reports as its device id
    /// (`engine-local-<digest>`).
    ///
    /// This is not an authorization credential. It exists only for the startup
    /// stat, `bind` refuses it, and `permits` confines it to `file.stat`, so no
    /// ordinary call can present it.
    pub(super) fn host_probe(profile: &str) -> Self {
        Self::from_context(
            &json!({
                "kind": "direct_device",
                "product_id": Value::Null,
                "authorization_context_id": format!(
                    "host-scope-{:x}",
                    Sha256::digest(profile.as_bytes())
                ),
            }),
            true,
        )
    }

    /// Exactly the five keys, as the contract declares them.
    pub(super) fn projection(&self) -> &Value {
        &self.projection
    }

    /// The conditional the contract's `fingerprint_auth_identity` declares,
    /// applied to the projection this identity was built from. A violation is
    /// refused before a frame is built, never repaired.
    pub(super) fn valid(&self) -> bool {
        let field = |name: &str| self.projection.get(name).and_then(Value::as_str);
        let optional = |name: &str| self.projection.get(name).is_none_or(Value::is_null);
        let named = |name: &str| optional(name) || field(name).is_some_and(identifier);
        match field("kind") {
            Some("agent_session") => {
                optional("authorization_context_id")
                    && ["product_id", "session_id", "agent_id"]
                        .into_iter()
                        .all(|name| field(name).is_some_and(identifier))
            }
            Some("direct_device") => {
                named("product_id")
                    && optional("session_id")
                    && optional("agent_id")
                    && field("authorization_context_id").is_some_and(identifier)
            }
            _ => false,
        }
    }

    /// Whether this is the startup scope probe's identity rather than a
    /// caller's.
    pub(super) fn is_probe(&self) -> bool {
        self.probe
    }

    /// Whether this identity may carry this operation. The scope probe is
    /// confined to the stat it was defined for.
    pub(super) fn permits(&self, operation: &str) -> bool {
        !self.probe || operation == "file.stat"
    }
}

/// The two versions pairing rests on (DV-26), each stated once by the contract this Engine is
/// compiled against. They are measured at the ready handshake, before any business frame exists.
use crate::device_contract::LOCAL_IPC_VERSION as IPC_VERSION;
pub(super) use crate::device_contract::PROTOCOL_VERSION;
const READY_LIMIT: usize = 32 * 1024;
const RESPONSE_LIMIT: usize = 128 * 1024;
const IO_DEADLINE: Duration = Duration::from_secs(10);
// Windows verifies up to two trusted PowerShell paths (3 s each), then runs
// its Job and ConPTY probes concurrently (3 s). ConPTY cleanup can consume
// 3 s for close, 2 s for forced cleanup and 2 s for the output pump.
#[cfg(windows)]
const READY_DEADLINE: Duration = Duration::from_secs(16);
#[cfg(not(windows))]
const READY_DEADLINE: Duration = IO_DEADLINE;
const CLOSE_DEADLINE: Duration = Duration::from_secs(3);
/// The control lane's own transport budget. Deliberately *not* the original
/// command's `DispatchFence` deadline: a yield may be decided long after that
/// deadline passed and must still have a bounded window of its own (EW-04).
const CONTROL_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_RESPONSE_LIMIT: usize = 16 * 1024;
use crate::device_contract::{MANIFEST, OPERATIONS};
const INVALID_SCOPE: &str =
    "server.local_runtime.scope: the Local Device scope could not be resolved";
const START_FAILED: &str = "server.local_runtime: the installed Local Device could not establish a verified private binding";
const CLOSE_FAILED: &str = "Local Device shutdown could not be confirmed";

#[derive(Clone, Copy, Serialize)]
pub(crate) struct LocalDevices {
    pub(crate) allowed: bool,
    pub(crate) runtime_bound: bool,
    pub(crate) available: bool,
}

impl LocalDevices {
    pub(crate) fn observe(allowed: bool, runtime: Option<&LocalRuntime>) -> Self {
        let runtime = runtime.filter(|_| allowed);
        Self {
            allowed,
            runtime_bound: runtime.is_some(),
            available: runtime.is_some_and(LocalRuntime::available),
        }
    }
}

/// The inherited channel and the Engine's immutable scope form one binding.
pub(crate) struct LocalRuntime {
    device_id: Arc<str>,
    directories: std::sync::RwLock<std::collections::BTreeMap<String, Option<String>>>,
    runtime_instance_id: Arc<str>,
    os: DeviceOs,
    runtime_version: String,
    arch: String,
    sandbox: String,
    sandbox_reason: String,
    shell: Option<String>,
    shell_syntax: Option<String>,
    allow_unsandboxed: bool,
    file_stat_hash: bool,
    file_create_new: bool,
    /// Whether the Runtime declared the chunked-append mode (DV-52).
    file_append: bool,
    max_frame_bytes: usize,
    max_file_bytes: usize,
    max_file_write_bytes: usize,
    scope: OnceLock<HostScope>,
    live: Arc<AtomicBool>,
    requests: mpsc::UnboundedSender<Request>,
    observations: mpsc::UnboundedSender<ObservationRequest>,
    /// The control lane (`exec.yield`) and the fingerprints of the execs this
    /// runtime actually sent. Control is neither a command nor an observation:
    /// it has its own transport budget.
    exec_control: Arc<ExecControl>,
    stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<Result<(), &'static str>>>>,
}

/// The private control surface of one Local runtime.
///
/// `sent` is keyed by `request_id` and holds the DV-29 fingerprint the frame
/// itself was built with, its five-key identity, and the flag the frame writer
/// sets once the whole frame is on the pipe. A yield names the original id and
/// takes the rest from here — never from the caller.
pub(super) struct ExecControl {
    input: Arc<Mutex<DeviceInput>>,
    routes: Arc<Router>,
    stop: watch::Sender<bool>,
    sent: std::sync::Mutex<HashMap<String, SentExec>>,
}

/// One sent exec, exactly as this runtime built it.
#[derive(Clone)]
struct SentExec {
    fingerprint: String,
    identity: LocalIdentity,
    sent: Arc<AtomicBool>,
}

/// Removes an exec's remembered fingerprint when its receipt resolves. The
/// fingerprint must outlive the frame (a yield may arrive while it runs) but not
/// the paired receipt; a guard gives it up on every exit, so a cancelled await
/// cannot leak a sent entry.
struct SentGuard<'a> {
    control: &'a ExecControl,
    request_id: String,
}

impl Drop for SentGuard<'_> {
    fn drop(&mut self) {
        self.control.sent.lock().unwrap().remove(&self.request_id);
    }
}

impl LocalRuntime {
    /// Start the Local Device the host named and pair with it.
    ///
    /// The error is an owned string because it carries the path the host gave:
    /// a deployment that is refused here must be able to say which path was
    /// refused, and that path is not known at compile time.
    async fn start(settings: &LocalRuntimeSettings, log: Arc<ProcessLog>) -> Result<Arc<Self>, String> {
        let profile = settings.profile_dir.to_str().ok_or_else(|| START_FAILED.to_owned())?;
        // Host-only key for persisted resource bindings; never sent to the executor.
        let device_id = format!("engine-local-{:x}", Sha256::digest(profile.as_bytes()));
        // Only the path the host named. The Engine never derives a Device from
        // its own location, and never falls back to one it finds elsewhere.
        let executable = host_device_executable(&settings.device_executable)
            .map_err(|refusal| refusal.report(&settings.device_executable))?;
        let mut command = Command::new(executable);
        command
            .arg("local-ipc")
            .env_clear();
        // Forward only the host facts the Device needs, never caller command variables.
        for (name, value) in device_environment() {
            command.env(name, value);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| {
                format!(
                    "server.local_runtime.device_executable: the Local Device executable {} could not be launched ({error})",
                    settings.device_executable.display()
                )
            })?;
        let (Some(input), Some(output)) = (child.stdin.take(), child.stdout.take()) else {
            let _ = child.kill().await;
            return Err(START_FAILED.to_owned());
        };
        let (ready, input, output) = reach_ready(&mut child, input, output)
            .await
            .map_err(str::to_owned)?;
        let live = Arc::new(AtomicBool::new(true));
        let (requests, queue) = mpsc::unbounded_channel();
        let (observations, observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        // One writer, one reply router and one stop flag are shared by the
        // command loop, the observation lane and the control lane, so a yield
        // reaches the same lock and routes the original exec was sent through.
        let input = Arc::new(Mutex::new(DeviceInput(Some(input))));
        let routes = Arc::new(Router::default());
        let exec_control = Arc::new(ExecControl {
            input: Arc::clone(&input),
            routes: Arc::clone(&routes),
            stop: stop.clone(),
            sent: std::sync::Mutex::new(HashMap::new()),
        });
        let task = tokio::spawn(channel(
            child,
            input,
            output,
            queue,
            observation_queue,
            stopping,
            live.clone(),
            ready.max_frame_bytes,
            routes,
            log,
        ));
        // Every registered name is kept, with or without a path: an approval
        // snapshot must state the status of all of them (D-06).
        let directories = ready.directories.into_iter().map(|(name, path)| {
            let path = if ready.os == DeviceOs::Windows { local_device_path(ready.os, &path) } else { Some(path) };
            (name, path)
        }).collect();
        let runtime = Arc::new(Self {
            device_id: device_id.into(),
            directories: std::sync::RwLock::new(directories),
            runtime_instance_id: ready.runtime_instance_id.into(),
            os: ready.os,
            runtime_version: ready.runtime_version,
            arch: ready.arch,
            sandbox: ready.sandbox,
            sandbox_reason: ready.sandbox_reason,
            shell: ready.shell,
            shell_syntax: ready.shell_syntax,
            allow_unsandboxed: settings.allow_unsandboxed,
            file_stat_hash: ready.file_stat_hash,
            file_create_new: ready.file_create_new,
            file_append: ready.file_append,
            max_frame_bytes: ready.max_frame_bytes,
            max_file_bytes: ready.max_file_bytes,
            max_file_write_bytes: ready.max_file_write_bytes,
            scope: OnceLock::new(),
            live,
            requests,
            observations,
            exec_control,
            stop,
            task: Mutex::new(Some(task)),
        });
        if let Err(error) = runtime.install_scope(settings).await {
            let _ = runtime.close().await;
            return Err(error.to_owned());
        }
        Ok(runtime)
    }

    /// Resolve every declared root to its real path before any call is served.
    ///
    /// The probes run under their own identity: a Direct context defined only
    /// by the host configuration `HostScope::new` just accepted — no product,
    /// no session, no agent — whose context id is derived from the same host
    /// profile binding identifier the runtime already reports as its device id
    /// (`engine-local-<digest>`).
    ///
    /// This identity is not an authorization credential. It exists only here,
    /// `bind` refuses it, and `submit` accepts it for `file.stat` alone, so no
    /// ordinary call can present it and none of the Roots is reachable with it
    /// beyond the one metadata stat this loop sends.
    async fn install_scope(&self, settings: &LocalRuntimeSettings) -> Result<(), &'static str> {
        let mut scope = HostScope::new(settings, self.os)
            .ok_or("server.local_runtime.scope: a configured root is invalid for the Local Device OS")?;
        if scope.permits("file.stat") {
            let profile = settings.profile_dir.to_str().ok_or(INVALID_SCOPE)?;
            let probe = LocalIdentity::host_probe(profile);
            let resolve = async {
                let mut resolved = HashMap::<String, String>::new();
                for (index, root) in scope.roots_mut().enumerate() {
                    if let Some(path) = resolved.get(&root.declared) {
                        root.resolved.clone_from(path);
                        continue;
                    }
                    let stat = self
                        .raw_stat(
                            &probe,
                            &format!("host-scope-{index}"),
                            &root.declared,
                            &root.declared,
                        )
                        .await
                        .map_err(|error| {
                            eprintln!("Local Device scope metadata request failed ({})", error.code);
                            INVALID_SCOPE
                        })?;
                    root.resolved = stat.resolved_path;
                    resolved.insert(root.declared.clone(), root.resolved.clone());
                }
                Ok::<(), &'static str>(())
            };
            timeout(IO_DEADLINE, resolve)
                .await
                .map_err(|_| INVALID_SCOPE)??;
        }
        self.scope.set(scope).map_err(|_| INVALID_SCOPE)
    }

    pub(crate) async fn close(&self) -> Result<(), &'static str> {
        self.stop.send_replace(true);
        self.join_channel().await
    }

    async fn join_channel(&self) -> Result<(), &'static str> {
        let mut task = self.task.lock().await;
        let Some(active) = task.as_mut() else {
            return Ok(());
        };
        let outcome = active.await.map_err(|_| CLOSE_FAILED);
        task.take();
        outcome?
    }

    pub(super) fn available(&self) -> bool {
        !*self.stop.borrow() && self.live.load(Ordering::Acquire)
    }

    pub(super) fn supports(&self, operation: &str, access: PathAccess) -> bool {
        self.supports_scoped(operation, access)
    }

    fn supports_scoped(&self, operation: &str, access: PathAccess) -> bool {
        self.available()
            && self.scope.get().is_some_and(|scope| {
                scope.permits("file.stat")
                    && scope.permits(operation)
                    && scope.permits_paths(access)
            })
    }

    pub(super) fn bind(
        self: &Arc<Self>,
        root: &str,
        identity: LocalIdentity,
    ) -> Option<LocalDevice> {
        // The scope probe's identity is not a caller identity: it exists for
        // the startup stat alone and must never be handed to an ordinary
        // binding.
        if !self.available() || identity.is_probe() {
            return None;
        }
        Some(LocalDevice {
            runtime: self.clone(),
            root: self.os.absolute(root)?,
            identity,
            windows_sandbox: None,
        })
    }

    /// Bind an MCP source's own caller to this Runtime. A `local` device in an
    /// MCP source names this Engine's own Runtime, so the launch reaches the
    /// same Device the file, command and process operations use (DV-02): the
    /// caller's verified scope is the identity every frame carries.
    pub(super) fn bind_mcp(
        self: &Arc<Self>,
        scope: &super::http::Scope<'_>,
        root: &str,
    ) -> Result<LocalDevice, DeviceError> {
        self.bind(root, LocalIdentity::for_run(scope))
            .ok_or_else(|| known("DEVICE_UNSUPPORTED"))
    }

    /// Start the cumulative transport budget before queueing the request.
    async fn reserve(&self) -> Result<CommandSlot, DeviceError> {
        if !self.available() {
            return Err(unavailable());
        }
        Ok(CommandSlot { queued_at: Instant::now() })
    }

    async fn raw_stat(
        &self,
        identity: &LocalIdentity,
        id: &str,
        root: &str,
        path: &str,
    ) -> Result<Stat, DeviceError> {
        let slot = self.reserve().await?;
        self.raw_stat_reserved(slot, identity, id, root, path, false).await
    }

    async fn raw_stat_reserved(
        &self,
        slot: CommandSlot,
        identity: &LocalIdentity,
        id: &str,
        root: &str,
        path: &str,
        with_hash: bool,
    ) -> Result<Stat, DeviceError> {
        let reply = self
            .call(
                slot,
                identity,
                id,
                "file.stat",
                json!({"root":root,"path":path,"with_hash":with_hash}),
                None,
            )
            .await?;
        let mut stat: Stat = reply.decode()?;
        if stat.exists
            && (stat.kind.is_none()
                || stat.size.is_none_or(|size| size > MAX_SAFE_INTEGER)
                || stat
                    .modified_at
                    .as_deref()
                    .is_none_or(|timestamp| !clock::valid_timestamp(timestamp)))
        {
            return Err(invalid_receipt());
        }
        stat.resolved_path =
            local_device_path(self.os, &stat.resolved_path).ok_or_else(invalid_receipt)?;
        Ok(stat)
    }

    async fn call(
        &self,
        slot: CommandSlot,
        identity: &LocalIdentity,
        id: &str,
        operation: &'static str,
        params: Value,
        page: Option<Value>,
    ) -> Result<Payload, DeviceError> {
        let receipt = self.submit(slot, identity, id, operation, params, page, None)?;
        receipt.await.map_err(|_| uncertain("RESULT_UNKNOWN"))?
    }

    async fn call_at_head<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        slot: CommandSlot,
        identity: &LocalIdentity,
        id: &str,
        operation: &'static str,
        params: Value,
        deadline: Instant,
        mut recheck: impl FnMut() -> F,
    ) -> Result<Payload, DeviceError> {
        let (ready, mut request_head) = mpsc::channel(1);
        let started = Arc::new(AtomicBool::new(false));
        let sent = Arc::new(AtomicBool::new(false));
        let authorization = BashAuthorization {
            deadline,
            ready,
            started: Arc::clone(&started),
            sent: Arc::clone(&sent),
        };
        let mut result = self.submit(slot, identity, id, operation, params, None, Some(authorization))?;
        // The remembered fingerprint lives exactly as long as this receipt.
        let guard = (operation == "exec").then(|| SentGuard {
            control: self.exec_control.as_ref(),
            request_id: id.to_owned(),
        });
        let lost = |_| {
            if started.load(Ordering::Acquire) { uncertain("RESULT_UNKNOWN") } else { unavailable() }
        };
        let looped = loop {
            let permit = tokio::select! {
                biased;
                receipt = &mut result => break receipt.map_err(lost),
                head = request_head.recv() => head,
            };
            let Some(permit) = permit else { break result.await.map_err(lost) };
            tokio::select! {
                biased;
                receipt = &mut result => break receipt.map_err(lost),
                verdict = recheck() => { let _ = permit.send(verdict); }
            }
        };
        drop(guard);
        looped?
    }

    fn submit(
        &self,
        slot: CommandSlot,
        identity: &LocalIdentity,
        id: &str,
        operation: &'static str,
        params: Value,
        page: Option<Value>,
        authorization: Option<BashAuthorization>,
    ) -> Result<oneshot::Receiver<Result<Payload, DeviceError>>, DeviceError> {
        if !self.available() {
            return Err(unavailable());
        }
        // The identity is this call's own: it comes from the binding the
        // caller holds, never from the shared runtime. A frame without a
        // valid identity is refused here, before it is built, so the Device
        // is never asked to judge a call nobody can be held to.
        if !identity.valid() || !identity.permits(operation) {
            return Err(known("INVALID_ARGUMENT"));
        }
        let mut wire = json!({
            "protocol_version": PROTOCOL_VERSION,
            "runtime_instance_id": &*self.runtime_instance_id,
            "request_id": id,
            "operation": operation,
            "auth_identity": identity.projection(),
            "params": params,
        });
        if let Some(page) = page {
            wire["page"] = page;
        }
        let body = serde_json::to_vec(&wire).map_err(|_| known("INVALID_ARGUMENT"))?;
        if body.len() > self.max_frame_bytes {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        // Bash can yield only its own fenced exec. Use the exact params just
        // serialized, including any output observation key.
        let track = if let Some(gate) = authorization.as_ref().filter(|_| operation == "exec") {
            let params = wire["params"].as_object().ok_or_else(|| known("INVALID_ARGUMENT"))?;
            let fingerprint = local_fingerprint(self, id, operation, params, identity)
                .ok_or_else(|| known("INVALID_ARGUMENT"))?;
            let mut active = self.exec_control.sent.lock().unwrap();
            let std::collections::hash_map::Entry::Vacant(entry) = active.entry(id.to_owned()) else {
                return Err(known("REQUEST_CONFLICT"));
            };
            entry.insert(SentExec { fingerprint, identity: identity.clone(), sent: gate.sent.clone() });
            true
        } else {
            false
        };
        let response_limit = match operation {
            "file.read" => {
                let length = wire["params"]["length"]
                    .as_u64()
                    .unwrap_or(self.max_file_bytes as u64)
                    .min(self.max_file_bytes as u64) as usize;
                RESPONSE_LIMIT
                    .max(length.div_ceil(3) * 4 + 4096)
                    .min(self.max_frame_bytes)
            }
            "asset.pack" => ASSET_PACK_REPLY_BYTES.min(self.max_frame_bytes),
            "exec" => self.max_frame_bytes.min(8 * 1024 * 1024),
            // Search owns its result budget, including encoded matches. Its
            // reply may use the frame capacity verified during pairing.
            "search" | "glob" => self.max_frame_bytes,
            _ => RESPONSE_LIMIT,
        };
        // The budget is the operation's own declared window plus a bounded
        // transport margin, and it ends at one absolute instant counted from
        // the moment the caller began waiting for the slot. A long command
        // (`exec`, the native archive) keeps its own larger window; an
        // ordinary command has the transport budget alone.
        let budget = match operation {
            "exec" => {
                let millis = wire["params"]["timeout_ms"]
                    .as_u64()
                    .unwrap_or(30_000)
                    .min(600_000);
                Duration::from_millis(millis) + IO_DEADLINE
            }
            // The native archive has a 25-second preparation budget.
            "asset.pack" | "asset.unpack" => Duration::from_secs(30),
            _ => IO_DEADLINE,
        };
        let deadline = slot.queued_at + budget;
        let (done, result) = oneshot::channel();
        let request = Request {
            runtime_instance_id: self.runtime_instance_id.clone(),
            id: id.into(),
            operation,
            body,
            response_limit,
            deadline,
            authorization,
            done,
        };
        if self.requests.send(request).is_err() {
            if track {
                self.exec_control.sent.lock().unwrap().remove(id);
            }
            return Err(unavailable());
        }
        Ok(result)
    }
}

/// The contract's `exec_yield_result`, checked strictly: exactly the required
/// keys (plus the two the `already_backgrounded` branch adds), no extras, and
/// the original id echoed back.
fn verify_yield(original: &str, payload: Payload) -> Result<Value, DeviceError> {
    if payload.page.is_some() {
        return Err(invalid_receipt());
    }
    super::http::verify_exec_yield(original, payload.decode()?)
}

/// DV-29 on the private channel: nine keys and RFC 8785
/// canonicalization as HTTP, with the three admission clocks constant `null`
/// (this channel has no admission-clock producer).
///
/// `params` must be the *same original value the frame is built from* — for
/// `exec`, that includes the observation key already added.
fn local_fingerprint(
    runtime: &LocalRuntime,
    request_id: &str,
    operation: &str,
    params: &Map<String, Value>,
    identity: &LocalIdentity,
) -> Option<String> {
    let projection = json!({
        "protocol_version": PROTOCOL_VERSION,
        "runtime_instance_id": &*runtime.runtime_instance_id,
        "request_id": request_id,
        "operation": operation,
        "params": params,
        "admission_clock_id": Value::Null,
        "admission_sample_id": Value::Null,
        "admission_deadline_at": Value::Null,
        "auth_identity": identity.projection(),
    });
    let bytes = serde_json_canonicalizer::to_vec(&projection).ok()?;
    Some(format!("{:x}", Sha256::digest(bytes)))
}

/// The pairing handshake: read one ready frame inside the budget and verify it.
///
/// A failure means the child has already been closed: the
/// pipes are dropped and the child reaped here, so nothing can be written to a
/// Device whose pairing was refused. This is the one path `start` and the tests
/// share; it writes no request.
async fn reach_ready(
    child: &mut Child,
    input: ChildStdin,
    mut output: ChildStdout,
) -> Result<(Ready, ChildStdin, ChildStdout), &'static str> {
    let ready = async {
        let bytes = read_frame(&mut output, READY_LIMIT).await
            .map_err(|_| "server.local_runtime: could not read the Local Device ready frame")?;
        let facts = serde_json::from_slice::<Ready>(&bytes)
            .map_err(|_| "server.local_runtime: the Local Device sent an invalid ready frame")?;
        facts.verify().then_some(facts)
            .ok_or("server.local_runtime: the Local Device ready facts did not match the contract")
    };
    let reason = match timeout(READY_DEADLINE, ready).await {
        Ok(Ok(facts)) if matches!(child.try_wait(), Ok(None)) => return Ok((facts, input, output)),
        Ok(Ok(_)) => "server.local_runtime: the Local Device exited after sending its ready frame",
        Ok(Err(reason)) => reason,
        Err(_) => "server.local_runtime: the Local Device ready deadline expired",
    };
    // Both ends close before the reap, so a Device waiting for stdin EOF can exit.
    drop(input);
    drop(output);
    let _ = reap(child).await;
    Err(reason)
}

/// Why the host-named Device executable was refused. One variant per condition,
/// so a report can say which one failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeviceExecutableRefusal {
    NotAbsolute,
    Missing,
    NotARegularFile,
    SymbolicLink,
}

impl DeviceExecutableRefusal {
    /// The report names the key and the path exactly as the host gave it, and
    /// says what was wrong. It never names anything the Engine found elsewhere.
    pub(super) fn report(self, path: &Path) -> String {
        const KEY: &str = "server.local_runtime.device_executable";
        let path = path.display();
        let condition = match self {
            Self::NotAbsolute => "is not an absolute path",
            Self::Missing => "does not exist, so it is not a regular file",
            Self::NotARegularFile => "is not a regular file",
            Self::SymbolicLink => "is a symbolic link, not a regular file",
        };
        format!("{KEY}: the Local Device executable {path} {condition}")
    }
}

/// The one path the Engine will run as its local Device: the one the host
/// named. The Engine does not infer a Device from its own location, search for
/// one, or accept one found anywhere else; it checks this path and runs it.
///
/// Three conditions are checked, here and nowhere else: the path is absolute,
/// it names an existing regular file, and it is not a symbolic link. The file
/// name is not a condition — whether the process is the Device this Engine
/// pairs with is decided by the versions on its Ready frame. `symlink_metadata`
/// does not follow a link, so a link is seen as a link and refused as one.
pub(super) fn host_device_executable(path: &Path) -> Result<PathBuf, DeviceExecutableRefusal> {
    if !path.is_absolute() {
        return Err(DeviceExecutableRefusal::NotAbsolute);
    }
    // The kind of the entry at the path itself, without following a link.
    match std::fs::symlink_metadata(path) {
        Ok(entry) if entry.file_type().is_symlink() => Err(DeviceExecutableRefusal::SymbolicLink),
        Ok(entry) if entry.is_file() => Ok(path.to_path_buf()),
        Ok(_) => Err(DeviceExecutableRefusal::NotARegularFile),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Err(DeviceExecutableRefusal::Missing)
        }
        Err(_) => Err(DeviceExecutableRefusal::NotARegularFile),
    }
}

/// Local Device boot facts. The inherited engine environment is closed;
/// Windows needs the system root for the fixed PowerShell and cmd probes,
/// and account locations for the private temp and named directories.
fn device_environment() -> Vec<(&'static str, std::ffi::OsString)> {
    let names: &[&str] = if cfg!(windows) {
        &["SystemRoot", "ProgramFiles", "TEMP", "TMP", "USERPROFILE", "APPDATA", "LOCALAPPDATA"]
    } else {
        &["HOME"]
    };
    names.iter().filter_map(|&name| {
        std::env::var_os(name).filter(|value| !value.is_empty()).map(|value| (name, value))
    }).collect()
}

fn local_device_path(os: DeviceOs, path: &str) -> Option<String> {
    if matches!(os, DeviceOs::Windows) {
        // Canonical paths from the installed Windows worker can carry its verbatim prefix.
        if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
            return os.absolute(&format!(r"\\{unc}"));
        }
        if let Some(drive_path) = path.strip_prefix(r"\\?\") {
            return os.absolute(drive_path);
        }
    }
    os.absolute(path)
}

pub(super) struct LocalDevice {
    runtime: Arc<LocalRuntime>,
    root: String,
    /// This binding's own identity. It is copied into every frame the binding
    /// sends, so the shared runtime never holds one and two bindings of the
    /// same runtime never share one.
    identity: LocalIdentity,
    /// One launch/approval's own measured claim, not a re-inferred OS default.
    windows_sandbox: Option<WindowsSandboxClaim>,
}

#[derive(Deserialize)]
struct WindowsSandboxClaim {
    sandbox: String,
    sandbox_reason: String,
    // Presence (including null) is checked against the claimed mechanism.
    #[serde(flatten)]
    extra: Map<String, Value>,
}

impl WindowsSandboxClaim {
    fn decode(value: Value) -> Result<Self, DeviceError> {
        let claim: Self = serde_json::from_value(value).map_err(|_| invalid_receipt())?;
        let valid = match claim.sandbox.as_str() {
            "none" => claim.extra.is_empty(),
            "windows-acl-write" => claim.extra.len() == 1
                && claim.extra.get("sandbox_features") == Some(&json!({
                    "read_deny": false, "write_deny": false,
                    "multiple_write_roots": true, "enforcement": "partial",
                })),
            _ => false,
        };
        if !valid || claim.sandbox_reason.is_empty() {
            return Err(invalid_receipt());
        }
        Ok(claim)
    }
}

#[cfg(test)]
#[test]
fn windows_sandbox_capabilities_require_a_complete_consistent_claim() {
    let complete = json!({"sandbox":"windows-acl-write","sandbox_reason":"test producer",
        "sandbox_features":{"read_deny":false,"write_deny":false,"multiple_write_roots":true,"enforcement":"partial"}});
    assert!(WindowsSandboxClaim::decode(complete.clone()).is_ok());
    let mut absent = complete.clone();
    absent.as_object_mut().unwrap().remove("sandbox_features");
    let mut inconsistent = complete.clone();
    inconsistent["sandbox_features"]["read_deny"] = json!(true);
    let mut unexpected = complete.clone();
    unexpected["sandbox_features"]["unexpected"] = json!(true);
    let mut none_with_claim = complete;
    none_with_claim["sandbox"] = json!("none");
    for malformed in [absent, inconsistent, unexpected, none_with_claim] {
        assert_eq!(WindowsSandboxClaim::decode(malformed).err().unwrap().code, "DEVICE_PROTOCOL_VIOLATION");
    }
}

#[derive(Clone, Copy)]
enum ProductPath {
    Referent,
    Entry,
}

/// What a chunked asset step is about, which decides the Local axis it is
/// adjudicated on. A pack reads a directory (scan); an unpack onto the target
/// writes a tree below the version directory's parent (write-tree); and the
/// release of a source `asset.pack` snapshot — the primitive's own `abort`
/// carrying the snapshot's id — only deletes a private temporary file the scan
/// created, so it is judged on the scan axis, at the source directory and
/// under the same `asset.pack` permission as the pack itself (DV-52).
pub(super) enum AssetStep<'a> {
    Pack { path: &'a str },
    Unpack { parent: &'a str },
    Release { path: &'a str },
}

impl LocalDevice {
    /// The identity this binding carries.
    pub(super) fn identity(&self) -> &LocalIdentity {
        &self.identity
    }

    pub(super) fn device_id(&self) -> &str {
        &self.runtime.device_id
    }

    pub(super) fn runtime_instance_id(&self) -> &str {
        &self.runtime.runtime_instance_id
    }

    /// Named directory facts for scope expansion (`{tmp}`, DV-10): a copy of
    /// the available names with their stable paths.
    pub(super) fn directories(&self) -> std::collections::BTreeMap<String, String> {
        self.runtime
            .directories
            .read()
            .map(|guard| guard.iter().filter_map(|(name, path)| path.clone().map(|path| (name.clone(), path))).collect())
            .unwrap_or_default()
    }

    /// Every registered directory name with its status (DV-02, DV-27): the
    /// path when the name resolved to a real directory, `None` when it did
    /// not. An approval snapshot reports all of them (D-06).
    ///
    /// The Ready frame states a name only when it resolved (the contract's
    /// `directories` is `{ name: path }`), so a name the Device left out is
    /// completed here as `None`. The result therefore always covers the whole
    /// registry, whether or not the Device is running.
    pub(super) fn directory_facts(&self) -> std::collections::BTreeMap<String, Option<String>> {
        let reported = self
            .runtime
            .directories
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        super::http::DIRECTORY_NAMES
            .iter()
            .map(|name| ((*name).to_owned(), reported.get(*name).cloned().flatten()))
            .collect()
    }

    /// The Ready receipt's sandbox claim, mapped to the approval vocabulary.
    pub(super) fn sandbox(&self) -> Option<super::http::Sandbox> {
        serde_json::from_value::<super::http::Sandbox>(
            serde_json::Value::String(self.sandbox_kind().to_owned()),
        )
        .ok()
    }

    fn sandbox_kind(&self) -> &str {
        self.windows_sandbox.as_ref().map_or(&self.runtime.sandbox, |claim| &claim.sandbox)
    }

    pub(super) fn sandbox_features(&self) -> Option<&Value> {
        self.windows_sandbox.as_ref()?.extra.get("sandbox_features")
    }

    async fn sandbox_claim(&self, id: &str, probe: bool) -> Result<Option<WindowsSandboxClaim>, DeviceError> {
        let runtime = &self.runtime;
        if self.os() != DeviceOs::Windows {
            return Ok(None);
        }
        let scope = runtime.scope.get().ok_or_else(unavailable)?;
        if !scope.permits("capabilities") {
            return Ok(None);
        }
        let slot = runtime.reserve().await?;
        let reply = runtime.call(slot, &self.identity, id, "capabilities", json!({"probe_sandbox":probe}), None).await?;
        WindowsSandboxClaim::decode(reply.decode()?).map(Some)
    }

    pub(super) async fn read_sandbox(&mut self, id: &str, probe: bool) -> Result<(), DeviceError> {
        self.windows_sandbox = self.sandbox_claim(id, probe).await?;
        Ok(())
    }

    pub(super) fn os(&self) -> DeviceOs {
        self.runtime.os
    }

    pub(super) fn bash_facts(&self) -> Option<super::bash::DeviceFacts<'_>> {
        let runtime = &self.runtime;
        let scope = runtime.scope.get()?;
        // The launcher enforces write allowlists and read/write denials. It
        // cannot express a finite host read allowlist.
        //
        // Which systems may be reached is an explicit list, not "anything but
        // Windows": the Device reports `posix` for a system it did not name,
        // and an unnamed system was never verified to run this launcher. Each
        // listed system is verified by its own Device's declaration (DV-02,
        // DV-33) — the operations below, a non-empty `shell` and the host's
        // scope. Whether a bounded policy can then be executed is the
        // Device's own answer (DV-09), not an operating-system guess made here.
        if !runtime.available()
            || !matches!(runtime.os, DeviceOs::Darwin | DeviceOs::Linux | DeviceOs::Windows)
            || !scope.permits("exec")
            || !scope.permits("file.stat")
            || !self.host_launch_supported(scope)
            || runtime.shell.as_deref().is_none_or(str::is_empty)
        {
            return None;
        }
        Some(super::bash::DeviceFacts {
            root: &self.root,
            stable_device_id: &runtime.device_id,
            runtime_instance_id: &runtime.runtime_instance_id,
            sandbox: self.sandbox_kind(),
            allow_unsandboxed: runtime.allow_unsandboxed,
        })
    }

    pub(super) async fn bash_exec<Fut: Future<Output = Result<(), DeviceError>>>(
        &self,
        slot: CommandSlot,
        id: &str,
        params: Value,
        deadline: Instant,
        recheck: impl FnMut() -> Fut,
    ) -> Result<Value, DeviceError> {
        let facts = self.bash_facts().ok_or_else(|| known("DEVICE_UNSUPPORTED"))?;
        let invalid = || known("INVALID_ARGUMENT");
        if !identifier(id)
            || params.get("root").and_then(Value::as_str) != Some(facts.root)
            || !params.get("cwd").and_then(Value::as_str).is_some_and(|cwd| {
                self.os().absolute(cwd).as_deref() == Some(cwd)
            })
            || params.get("background_on_budget").and_then(Value::as_bool) != Some(true)
        {
            return Err(invalid());
        }
        let policy = params.get("policy").ok_or_else(invalid)?;
        let apply = policy.get("apply_sandbox").and_then(Value::as_bool).ok_or_else(invalid)?;
        let outside = policy.get("outside_sandbox").and_then(Value::as_bool).ok_or_else(invalid)?;
        // The host's own authority is the only Engine-side gate (DV-09, PM-23): unsandboxed work
        // must be within the Device's declared scope. Whether a *bounded* policy can be executed
        // is the Device's to answer — a Local host may have a Shell and no sandbox mechanism, and
        // it refuses the bounded request itself (DEVICE_UNSUPPORTED, known not executed). The
        // Engine does not read the Device's `sandbox` claim to refuse in its place.
        if (!apply || outside) && !facts.allow_unsandboxed {
            return Err(known("PERMISSION_DENIED"));
        }
        self.check_windows_write_roots(id, policy).await?;
        self.runtime
            .call_at_head(slot, &self.identity, id, "exec", params, deadline, recheck)
            .await?
            .decode()
    }

    /// On Windows a restricted scope cannot express a hole inside an allowed
    /// write tree. Check both the requested and resolved spellings against
    /// the host scope without changing the spelling sent to the launcher.
    async fn check_windows_write_roots(&self, id: &str, policy: &Value) -> Result<(), DeviceError> {
        if self.os() != DeviceOs::Windows || policy["apply_sandbox"] != true || policy["outside_sandbox"] == true {
            return Ok(());
        }
        let Some(roots) = policy["sandbox_paths"]["writable"].as_array() else { return Ok(()); };
        if roots.len() > 128 { return Err(known("RESOURCE_EXHAUSTED")); }
        for (index, path) in roots.iter().enumerate() {
            let path = path.as_str().ok_or_else(|| known("INVALID_ARGUMENT"))?;
            let path = self.os().resolve(&self.root, path).ok_or_else(|| known("INVALID_ARGUMENT"))?;
            let query = sandbox_request_id(id, &format!("sandbox-root-{index}"));
            let stat = self.stat(&query, &path, PathAccess::WriteTree).await?;
            if !stat.exists || stat.kind != Some(EntryType::Dir) {
                return Err(known("NOT_A_DIRECTORY"));
            }
        }
        Ok(())
    }

    /// Whether this binding could yield at all, so Bash can decide before it
    /// builds the (id, grace, callback) triple.
    pub(in super::super) fn supports_exec_yield(&self) -> bool {
        let runtime = &self.runtime;
        runtime.available()
            && self.identity.valid()
            && self.identity.permits("exec.yield")
    }

    /// Yield a running exec this binding sent.
    ///
    /// Signature Bash calls:
    /// `exec_yield(&request_id, 5000, &authorize_at_head)` where
    /// `authorize_at_head: () -> impl Future<Output = Result<(), DeviceError>> + Send`
    /// re-validates the Run's current lease and principal. It is asked again
    /// before every real first-byte attempt of the control frame.
    ///
    /// The fingerprint, the identity scope and "the original frame is whole"
    /// are this binding's own facts, never caller inputs. The control has its
    /// own budget; the original exec's dispatch deadline is not consulted.
    ///
    /// A control failure is its own `DeviceError` and never rewrites the main
    /// command's receipt, which the command lane resolves by itself.
    pub(in super::super) async fn exec_yield<A, F>(
        &self,
        request_id: &str,
        grace_ms: u64,
        mut authorize_at_head: F,
    ) -> Result<Value, DeviceError>
    where
        F: FnMut() -> A,
        A: Future<Output = Result<(), DeviceError>> + Send,
    {
        if !identifier(request_id) || grace_ms > 5000 {
            return Err(known("INVALID_ARGUMENT"));
        }
        let runtime = &self.runtime;
        if !self.identity.valid()
            || !self.identity.permits("exec.yield")
        {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        if !runtime.available() {
            return Err(unavailable());
        }
        // Only an exec this runtime actually sent, under this very identity,
        // can be named.
        let exec = runtime
            .exec_control
            .sent
            .lock()
            .unwrap()
            .get(request_id)
            .filter(|entry| entry.identity.projection() == self.identity.projection())
            .cloned();
        let Some(exec) = exec else {
            // Not sent here (or by another identity): the Device would answer
            // `not_found` for the same reason, so answer it without a frame.
            return Ok(json!({
                "original_request_id": request_id,
                "requested_reason": "inbox",
                "status": "not_found",
            }));
        };
        // The original exec's whole frame must already be on the pipe. This is
        // checked here so no caller can offer control against a half-written
        // exec — and the "not yet" answer is a local `not_in_flight`, distinct
        // from a control that was actually sent.
        if !exec.sent.load(Ordering::Acquire) {
            return Err(known("REQUEST_CONFLICT"));
        }
        let deadline = Instant::now() + CONTROL_BUDGET;
        let control_id = format!("yield-{:032x}", rand::random::<u128>());
        let body = serde_json::to_vec(&json!({
            "protocol_version": PROTOCOL_VERSION,
            "runtime_instance_id": &*runtime.runtime_instance_id,
            "request_id": &control_id,
            "operation": "exec.yield",
            "auth_identity": self.identity.projection(),
            "params": {
                "original_request_id": request_id,
                "request_fingerprint": exec.fingerprint,
                "yield_grace_ms": grace_ms,
            },
        }))
        .map_err(|_| known("INVALID_ARGUMENT"))?;
        if body.len() > runtime.max_frame_bytes.min(process_observation::REQUEST_LIMIT) {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        let expected = Expected {
            runtime_instance_id: runtime.runtime_instance_id.clone(),
            operation: "exec.yield",
            response_limit: CONTROL_RESPONSE_LIMIT.min(runtime.max_frame_bytes),
        };
        let (done, receipt) = oneshot::channel();
        let control = ControlRequest { id: control_id, expected, body, deadline, done };
        let mut stop = runtime.exec_control.stop.subscribe();
        process_observation::write_control(
            &runtime.exec_control.input,
            &runtime.exec_control.routes,
            control,
            &mut stop,
            || {
                let authorization = authorize_at_head();
                let original = &exec.sent;
                async move {
                    authorization.await?;
                    let active = runtime.exec_control.sent.lock().unwrap();
                    if active.get(request_id).is_some_and(|entry| Arc::ptr_eq(&entry.sent, original)) {
                        Ok(())
                    } else {
                        Err(known("REQUEST_CONFLICT"))
                    }
                }
            },
        )
        .await;
        let payload = timeout_at(deadline, receipt)
            .await
            .map_err(|_| uncertain("RESULT_UNKNOWN"))?
            .map_err(|_| runtime.exec_control.routes.failure())??;
        verify_yield(request_id, payload)
    }

    fn host_launch_supported(&self, scope: &HostScope) -> bool {
        match self.os() {
            DeviceOs::Windows => scope.permits("capabilities"),
            _ => scope.unrestricted_posix_files(self.os()),
        }
    }

    fn product_supports(&self, operation: &'static str) -> bool {
        let runtime = &self.runtime;
        if operation == "exec" {
            return runtime.available()
                && runtime.shell.is_some()
                && runtime.scope.get().is_some_and(|scope| {
                    scope.permits(operation) && self.host_launch_supported(scope)
                });
        }
        let access = match operation {
            "file.stat" | "file.read" => PathAccess::Read,
            "file.list" => PathAccess::Scan,
            _ => PathAccess::Write,
        };
        runtime.supports_scoped(operation, access)
    }

    pub(super) fn product_facts(&self) -> Result<(Value, Value), DeviceError> {
        let runtime = &self.runtime;
        if !runtime.available() {
            return Err(unavailable());
        }
        // What identifies the Runtime to a product: the protocol version and the ids. No digest
        // of the contract is part of it, because pairing is by version (DV-26).
        let identity = json!({"protocol_version":PROTOCOL_VERSION,
            "device_id":&*runtime.device_id,"runtime_instance_id":&*runtime.runtime_instance_id});
        let can_exec = self.product_supports("exec");
        let mut facts = identity.clone();
        let details = json!({
            "runtime_version":runtime.runtime_version,
            "os":runtime.os, "arch":runtime.arch, "sandbox":self.sandbox_kind(),
            "sandbox_reason":self.windows_sandbox.as_ref().map_or(&runtime.sandbox_reason, |claim| &claim.sandbox_reason), "scan_no_follow_symlinks":true, "request_dedupe":false,
            "file_create_new":self.product_supports("file.write") && runtime.file_create_new,
        });
        facts
            .as_object_mut()
            .unwrap()
            .extend(details.as_object().unwrap().clone());
        if runtime.os == DeviceOs::Windows {
            facts["directories"] = json!(self.directories());
        }
        if can_exec {
            if let Some(features) = self.sandbox_features() {
                facts["sandbox_features"] = features.clone();
            }
            if let Some(shell) = runtime.shell.as_deref() {
                facts["shell"] = json!(shell);
            }
            if let Some(syntax) = runtime.shell_syntax.as_deref() {
                facts["shell_syntax"] = json!(syntax);
            }
        } else {
            facts["shell"] = json!("");
        }
        Ok((identity, facts))
    }

    pub(super) async fn product_call(
        &self,
        admission: ProductAdmission<'_>,
        id: &str,
        operation: &'static str,
        params: Map<String, Value>,
    ) -> Result<Value, DeviceError> {
        let runtime = &self.runtime;
        if !self.product_supports(operation) {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        let mut params = Value::Object(params);
        let create_new = operation == "file.write" && params["create_new"] == true;
        let prepare_paths = async {
            match operation {
                "exec" => {
                    let policy = &params["policy"];
                    let apply = policy["apply_sandbox"]
                        .as_bool()
                        .ok_or(known("INVALID_ARGUMENT"))?;
                    let outside = policy["outside_sandbox"]
                        .as_bool()
                        .ok_or(known("INVALID_ARGUMENT"))?;
                    if (!apply || outside) && !runtime.allow_unsandboxed {
                        return Err(known("PERMISSION_DENIED"));
                    }
                    if apply && !outside {
                        if runtime.os == DeviceOs::Windows {
                            admission.check().await?;
                            self.sandbox_claim(&sandbox_request_id(id, "sandbox"), true).await?;
                            self.check_windows_write_roots(id, policy).await?;
                        } else if runtime.sandbox == "none" {
                            return Err(known("DEVICE_UNSUPPORTED"));
                        }
                    }
                }
                "file.move" => {
                    for field in ["from", "to"] {
                        let entry = self
                            .product_path(
                                admission,
                                id,
                                &params,
                                field,
                                PathAccess::WriteTree,
                                ProductPath::Entry,
                            )
                            .await?;
                        params[field] = json!(entry);
                    }
                }
                _ => {
                    let (access, target) = match operation {
                        "file.stat" | "file.read" => (PathAccess::Read, ProductPath::Referent),
                        "file.list" => (PathAccess::Scan, ProductPath::Referent),
                        "file.delete" => (PathAccess::WriteTree, ProductPath::Entry),
                        "file.write" if create_new => {
                            if params["path"].as_str().is_some_and(|path| {
                                path.ends_with('/')
                                    || matches!(self.os(), DeviceOs::Windows)
                                        && path.ends_with('\\')
                            }) {
                                return Err(known("INVALID_ARGUMENT"));
                            }
                            (PathAccess::Write, ProductPath::Entry)
                        }
                        _ => (PathAccess::Write, ProductPath::Referent),
                    };
                    let selected = self
                        .product_path(admission, id, &params, "path", access, target)
                        .await?;
                    if operation != "file.mkdir" {
                        params["path"] = json!(selected);
                    }
                }
            }
            Ok(())
        };
        timeout(IO_DEADLINE, prepare_paths)
            .await
            .map_err(|_| known("DEVICE_UNAVAILABLE"))??;
        if operation == "file.stat" && params["with_hash"] == true && !runtime.file_stat_hash {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        if operation == "file.write" {
            let create = params["create_new"].as_bool().unwrap_or(false);
            if create && !runtime.file_create_new {
                return Err(known("DEVICE_UNSUPPORTED"));
            }
            // A complete write or one `append` chunk carries bytes; the other
            // chunked-append modes carry none (DV-52). The cap is on the bytes
            // actually sent in this request.
            let length = params["data_b64"].as_str().and_then(decoded_len).unwrap_or(0);
            if length > runtime.max_file_write_bytes {
                return Err(known("RESOURCE_EXHAUSTED"));
            }
        }
        let slot = runtime.reserve().await?;
        admission.check().await?;
        let (operation, params) = super::product::device_operation(operation, params);
        runtime
            .call(slot, &self.identity, id, operation, params, None)
            .await?
            .decode()
    }

    async fn product_path(
        &self,
        admission: ProductAdmission<'_>,
        id: &str,
        params: &Value,
        field: &str,
        access: PathAccess,
        target: ProductPath,
    ) -> Result<String, DeviceError> {
        let invalid = || known("INVALID_ARGUMENT");
        let denied = || known("PERMISSION_DENIED");
        let requested = params[field]
            .as_str()
            .filter(|path| !path.is_empty())
            .ok_or_else(invalid)?;
        let os = self.os();
        let spelling = os.resolve(&self.root, requested).ok_or_else(invalid)?;
        let scope = self.runtime.scope.get().ok_or_else(unavailable)?;
        if !scope.permits_path(os, access, &spelling, false) {
            return Err(denied());
        }
        // Keep the original path components, including any `..` after a link.
        let absolute = Path::new(&self.root).join(requested);
        let mut ancestors = absolute.ancestors().skip(1).enumerate();
        let selected = match target {
            ProductPath::Referent => {
                self.product_path_fact(admission, id, field, 0, requested)
                    .await?
                    .resolved_path
            }
            ProductPath::Entry => {
                let separator = |ch| ch == '/' || matches!(os, DeviceOs::Windows) && ch == '\\';
                let leaf = requested
                    .trim_end_matches(separator)
                    .rsplit(separator)
                    .next()
                    .ok_or_else(invalid)?;
                if matches!(leaf, "" | "." | "..") {
                    return Err(invalid());
                }
                let (_, parent) = ancestors.next().ok_or_else(invalid)?;
                let parent = parent.to_str().ok_or_else(invalid)?;
                if scope.denies_path(os, parent, false) {
                    return Err(denied());
                }
                let parent = self
                    .product_path_fact(admission, id, field, 1, parent)
                    .await?;
                if parent.exists && parent.kind != Some(EntryType::Dir) {
                    return Err(known("NOT_A_DIRECTORY"));
                }
                os.resolve(&parent.resolved_path, leaf)
                    .ok_or_else(invalid)?
            }
        };
        if !scope.permits_path(os, access, &selected, true) {
            return Err(denied());
        }
        if scope.has_denials() {
            // An intermediate link may enter a denied tree before the path leaves it.
            for (index, parent) in ancestors {
                let parent = parent.to_str().ok_or_else(invalid)?;
                if scope.denies_path(os, parent, false) {
                    return Err(denied());
                }
                let fact = self
                    .product_path_fact(admission, id, field, index + 1, parent)
                    .await?;
                if scope.denies_path(os, &fact.resolved_path, false) {
                    return Err(denied());
                }
            }
        }
        Ok(selected)
    }

    async fn product_path_fact(
        &self,
        admission: ProductAdmission<'_>,
        id: &str,
        field: &str,
        index: usize,
        path: &str,
    ) -> Result<Stat, DeviceError> {
        let probe = format!("path-{:x}", Sha256::digest(format!("{field}:{index}:{id}")));
        let slot = self.runtime.reserve().await?;
        admission.check().await?;
        self.runtime
            .raw_stat_reserved(slot, &self.identity, &probe, &self.root, path, false)
            .await
            // Only a metadata probe was sent. The actual operation is still unsent.
            .map_err(|error| known(error.code))
    }

    pub(super) async fn stat(
        &self,
        id: &str,
        path: &str,
        access: PathAccess,
    ) -> Result<Stat, DeviceError> {
        self.stat_fenced(id, path, access, || std::future::ready(Ok(()))).await
    }

    pub(super) async fn stat_fenced<F: Future<Output = Result<(), DeviceError>>>(
        &self, id: &str, path: &str, access: PathAccess, authorize: impl FnOnce() -> F,
    ) -> Result<Stat, DeviceError> {
        let scope = self.runtime.scope.get().ok_or_else(unavailable)?;
        if !scope.permits("file.stat") || !scope.permits_path(self.os(), access, path, false) {
            return Err(known("PERMISSION_DENIED"));
        }
        let slot = self.runtime.reserve().await?;
        authorize().await?;
        let stat = self
            .runtime
            .raw_stat_reserved(slot, &self.identity, id, &self.root, path, false)
            .await?;
        if !scope.permits_path(self.os(), access, &stat.resolved_path, true) {
            return Err(known("PERMISSION_DENIED"));
        }
        Ok(stat)
    }

    /// A stat with the Device-declared SHA-256 of a regular file (DV-36). A
    /// runtime that did not declare digest support is rejected up front.
    pub(super) async fn stat_hashed(
        &self,
        id: &str,
        path: &str,
        access: PathAccess,
    ) -> Result<Stat, DeviceError> {
        if !self.runtime.available() {
            return Err(unavailable());
        }
        if !self.runtime.file_stat_hash {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        let scope = self.runtime.scope.get().ok_or_else(unavailable)?;
        if !scope.permits("file.stat") || !scope.permits_path(self.os(), access, path, false) {
            return Err(known("PERMISSION_DENIED"));
        }
        let slot = self.runtime.reserve().await?;
        let stat = self
            .runtime
            .raw_stat_reserved(slot, &self.identity, id, &self.root, path, true)
            .await?;
        if !scope.permits_path(self.os(), access, &stat.resolved_path, true) {
            return Err(known("PERMISSION_DENIED"));
        }
        if stat.exists
            && stat.kind == Some(super::http::EntryType::File)
            && !stat
                .content_hash
                .as_deref()
                .is_some_and(|digest| {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
        {
            return Err(invalid_receipt());
        }
        Ok(stat)
    }

    pub(super) async fn reserve(&self) -> Result<CommandSlot, DeviceError> {
        self.runtime.reserve().await
    }

    /// One MCP frame over this binding's private pipe: the operation and
    /// params exactly as the caller declared them, answered by the Device.
    pub(super) async fn call_local(
        &self,
        id: &str,
        operation: &'static str,
        params: Value,
        page: Option<Value>,
    ) -> Result<Payload, DeviceError> {
        let slot = self.reserve().await?;
        self.runtime.call(slot, &self.identity, id, operation, params, page).await
    }

    fn permit(&self, operation: &str, access: PathAccess, path: &str) -> Result<(), DeviceError> {
        if !self.runtime.supports_scoped(operation, access) {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        if self
            .runtime
            .scope
            .get()
            .is_none_or(|scope| !scope.permits_path(self.os(), access, path, true))
        {
            return Err(known("PERMISSION_DENIED"));
        }
        Ok(())
    }

    pub(super) async fn read(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<ReadResult, DeviceError> {
        self.read_page(slot, id, path, json!({"offset":offset, "length":length})).await
    }

    pub(super) async fn read_page(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        mut params: Value,
    ) -> Result<ReadResult, DeviceError> {
        self.permit("file.read", PathAccess::Read, path)?;
        let length = params["length"].as_u64().ok_or_else(|| known("INVALID_ARGUMENT"))?;
        params["length"] = json!(length.min(self.runtime.max_file_bytes as u64));
        params["root"] = json!(self.root);
        params["path"] = json!(path);
        self.runtime.call(slot, &self.identity, id, "file.read", params, None).await?.decode()
    }

    /// A read reserving its own channel slot. Writing tools use the write axis
    /// for the old body of the file they rewrite: it is part of the write
    /// shape, not a second read ruling (PM-13, PM-21, PM-22).
    pub(super) async fn read_by_axis(
        &self,
        id: &str,
        path: &str,
        offset: u64,
        length: u64,
        access: PathAccess,
    ) -> Result<ReadResult, DeviceError> {
        self.permit("file.read", access, path)?;
        let length = length.min(self.runtime.max_file_bytes as u64);
        let slot = self.runtime.reserve().await?;
        self.runtime
            .call(
                slot,
                &self.identity,
                id,
                "file.read",
                json!({"root":self.root, "path":path, "offset":offset, "length":length}),
                None,
            )
            .await?
            .decode()
    }

    /// Whether this Runtime declared the chunked-append mode (DV-52).
    pub(super) fn file_append(&self) -> bool {
        self.runtime.file_append
    }

    pub(super) fn asset_root(&self) -> &str {
        &self.root
    }

    pub(super) async fn read_fenced<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        range: (u64, u64),
        deadline: Instant,
        authorize: impl FnMut() -> F,
    ) -> Result<ReadResult, DeviceError> {
        self.permit("file.read", PathAccess::Read, path)?;
        let (offset, length) = range;
        let length = length.min(self.runtime.max_file_bytes as u64);
        self.runtime
            .call_at_head(
                slot, &self.identity, id, "file.read",
                json!({"root":self.root, "path":path, "offset":offset,"length":length}),
                deadline, authorize,
            )
            .await?
            .decode()
    }

    /// `path` is the source directory already authorized on this binding.
    /// The archive is `directory-v1` (DV-14): the request names no format and
    /// the Device has no asset-type branches.
    pub(super) async fn asset_pack<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        deadline: Instant,
        authorize: impl FnMut() -> F,
    ) -> Result<PackedAsset, DeviceError> {
        self.permit("asset.pack", PathAccess::Scan, path)?;
        let receipt: AssetPackReceipt = self
            .runtime
            .call_at_head(
                slot, &self.identity, id, "asset.pack", json!({"root":self.root, "path":path}),
                deadline, authorize,
            )
            .await?
            .decode()?;
        receipt.verify()
    }

    /// The whole-package landing (no `mode`): the `asset_whole_params`
    /// variant of `asset.unpack` in the Device contract, which the Device
    /// still serves. No Engine path sends it in production (a Skill sync
    /// lands through `asset_step` by chunked append, DV-52), so it is built
    /// for the tests only; they lock that the Engine can still form a
    /// request the contract admits and the Device accepts.
    #[cfg(test)]
    pub(super) async fn asset_unpack<F: Future<Output = Result<(), DeviceError>>>(
        &self,
        slot: CommandSlot,
        id: &str,
        target: &AssetTarget<'_>,
        pack: &PackedAsset,
        deadline: Instant,
        authorize: impl FnMut() -> F,
    ) -> Result<String, DeviceError> {
        if !target.matches_local(self) {
            return Err(known("INVALID_ARGUMENT"));
        }
        self.permit("asset.unpack", PathAccess::WriteTree, target.parent())?;
        if pack.len() > self.runtime.max_file_write_bytes {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        let receipt: AssetUnpackReceipt = self
            .runtime
            .call_at_head(
                slot,
                &self.identity,
                id,
                "asset.unpack",
                // `name` is the complete relative path the Engine declares
                // under the data root; no format (DV-14).
                json!({"root":target.root(), "name":target.namespace(), "data_b64":pack.encode()}),
                deadline,
                authorize,
            )
            .await?
            .decode()?;
        target.verify(self.os(), receipt, &pack.content_hash())
    }

    pub(super) async fn list(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
    ) -> Result<(ListResult, bool), DeviceError> {
        self.permit("file.list", PathAccess::Scan, path)?;
        let reply = self
            .runtime
            .call(
                slot,
                &self.identity,
                id,
                "file.list",
                json!({"root":self.root,"path":path}),
                Some(json!({"limit":128})),
            )
            .await?;
        let more = reply
            .page
            .as_ref()
            .ok_or_else(invalid_receipt)?
            .next_cursor
            .is_some();
        let entries = serde_json::from_str(reply.result.get()).map_err(|_| invalid_receipt())?;
        Ok((entries, more))
    }

    /// Paths matching one glob pattern under the search start, relative to it.
    pub(super) async fn glob(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        pattern: &str,
    ) -> Result<super::http::GlobResult, DeviceError> {
        self.permit("glob", PathAccess::Scan, path)?;
        self.runtime
            .call(
                slot,
                &self.identity,
                id,
                "glob",
                json!({"root":self.root, "path":path, "pattern":pattern}),
                None,
            )
            .await?
            .decode()
    }

    /// Line-level content hits of one regular expression under the search
    /// start, with paths relative to it.
    pub(super) async fn search(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        pattern: &str,
        include: &str,
        max_matches: u64,
    ) -> Result<super::http::SearchResult, DeviceError> {
        self.permit("search", PathAccess::Scan, path)?;
        self.runtime
            .call(
                slot,
                &self.identity,
                id,
                "search",
                json!({
                    "root":self.root, "path":path, "pattern":pattern,
                    "include":include, "max_matches":max_matches,
                }),
                None,
            )
            .await?
            .decode()
    }

    pub(super) fn check_patch(&self, op: &str, path: &str) -> Result<(), DeviceError> {
        self.permit(op, PathAccess::Write, path)
    }

    pub(super) async fn unlink(&self, id: &str, path: &str, gate: Option<super::DeviceGate<'_>>) -> Result<Value, DeviceError> {
        self.permit("file.delete", PathAccess::Write, path)?;
        let slot = self.reserve().await?;
        if let Some(check) = gate { check().await?; }
        self.runtime.call(slot, &self.identity, id, "exec",
            json!({"root":self.root,"file_mutation":{"action":"unlink","path":path}}), None).await?.decode()
    }

    pub(super) async fn write(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        bytes: &[u8],
        create_new: bool,
    ) -> Result<WriteResult, DeviceError> {
        self.permit("file.write", PathAccess::Write, path)?;
        let supported = !create_new || self.runtime.file_create_new;
        if !supported {
            return Err(known("DEVICE_UNSUPPORTED"));
        }
        if bytes.len() > self.runtime.max_file_write_bytes {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        self.runtime.call(slot, &self.identity, id, "file.write", json!({"root":self.root,"path":path,"data_b64":STANDARD.encode(bytes), "create_new":create_new}), None).await?.decode()
    }

    /// One chunked-append step of `file.write` (DV-52): same write-axis
    /// permission as a complete write, the per-chunk byte cap checked on the
    /// chunk actually sent, and the caller names the receipt shape it expects.
    pub(super) async fn append_step<T: DeserializeOwned>(
        &self,
        slot: CommandSlot,
        id: &str,
        path: &str,
        mut params: Value,
    ) -> Result<T, DeviceError> {
        self.permit("file.write", PathAccess::Write, path)?;
        if let Some(encoded) = params.get("data_b64").and_then(Value::as_str)
            && decoded_len(encoded).is_some_and(|len| len > self.runtime.max_file_write_bytes)
        {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        params["root"] = json!(self.root);
        params["path"] = json!(path);
        self.runtime.call(slot, &self.identity, id, "file.write", params, None).await?.decode()
    }

    /// One step of a chunked asset operation (DV-52): `asset.pack` with a
    /// `mode` (`begin`, `read`, `abort`), or `asset.unpack` with a `mode`
    /// (`begin`, `append`, `commit`, `abort`). The per-chunk byte cap is checked on the
    /// chunk actually sent, never on the whole package, so a package may be
    /// any size; and the caller names the receipt shape it expects.
    pub(super) async fn asset_step<
        T: DeserializeOwned,
        F: Future<Output = Result<(), DeviceError>>,
    >(
        &self,
        slot: CommandSlot,
        id: &str,
        operation: &'static str,
        step: AssetStep<'_>,
        mut params: Value,
        deadline: Instant,
        authorize: impl FnMut() -> F,
    ) -> Result<T, DeviceError> {
        match (&step, operation) {
            (AssetStep::Pack { path }, "asset.pack") => {
                self.permit("asset.pack", PathAccess::Scan, path)?;
                params["path"] = json!(path);
            }
            (AssetStep::Unpack { parent }, "asset.unpack") => {
                self.permit("asset.unpack", PathAccess::WriteTree, parent)?;
            }
            (AssetStep::Release { path }, "asset.pack") => {
                self.permit("asset.pack", PathAccess::Scan, path)?;
                params["path"] = json!(path);
            }
            _ => return Err(known("INVALID_ARGUMENT")),
        }
        // The cap is on the decoded bytes of this one chunk, never on the
        // whole package, and it is the same bound `append_step` applies to a
        // `file.write` chunk: one function decides it. The encoded length
        // alone cannot tell `cap` from `cap + 1` or `cap + 2` (three byte
        // counts share one Base64 length), so the decoded count is what is
        // compared, with the padding taken off.
        if let Some(encoded) = params.get("data_b64").and_then(Value::as_str)
            && decoded_len(encoded).is_some_and(|len| len > self.runtime.max_file_write_bytes)
        {
            return Err(known("RESOURCE_EXHAUSTED"));
        }
        params["root"] = json!(self.root);
        self.runtime
            .call_at_head(slot, &self.identity, id, operation, params, deadline, authorize)
            .await?
            .decode()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ready {
    #[serde(rename = "type")]
    kind: String,
    ipc_version: u32,
    protocol_version: u32,
    runtime_instance_id: String,
    runtime_version: String,
    os: DeviceOs,
    arch: String,
    sandbox: String,
    sandbox_reason: String,
    shell: Option<String>,
    shell_syntax: Option<String>,
    #[serde(rename = "terminal_follow")]
    _terminal_follow: Option<bool>,
    request_dedupe: bool,
    file_stat_hash: bool,
    file_create_new: bool,
    file_append: bool,
    max_frame_bytes: usize,
    max_file_bytes: usize,
    max_file_write_bytes: usize,
    /// Named directory facts (DV-02, DV-27): available names carry their
    /// stable path, the rest are absent.
    directories: BTreeMap<String, String>,
}

impl Ready {
    fn verify(&self) -> bool {
        let (Ok(manifest), Ok(operations_schema)) = (
            serde_json::from_str::<Value>(MANIFEST),
            serde_json::from_str::<Value>(OPERATIONS),
        ) else {
            return false;
        };
        let Some(catalog) = operations_schema["$defs"]["operation"]["enum"].as_array() else {
            return false;
        };
        self.kind == "ready"
            && self.ipc_version == IPC_VERSION
            && manifest["local_ipc_version"].as_u64() == Some(u64::from(IPC_VERSION))
            && self.protocol_version == PROTOCOL_VERSION
            && manifest["protocol_version"] == PROTOCOL_VERSION
            && manifest["operation_count"].as_u64() == Some(catalog.len() as u64)
            && identifier(&self.runtime_instance_id)
            && self.runtime_version == env!("CARGO_PKG_VERSION")
            && !self.arch.is_empty()
            && self.directories.iter().all(|(name, path)| {
                super::http::DIRECTORY_NAMES.contains(&name.as_str()) && local_device_path(self.os, path).is_some()
            })
            && matches!(
                self.sandbox.as_str(),
                "none" | "seatbelt" | "bubblewrap" | "windows-acl-write"
            )
            && !self.request_dedupe
            && (RESPONSE_LIMIT..=32 * 1024 * 1024).contains(&self.max_frame_bytes)
            && self.max_file_bytes <= 16 * 1024 * 1024
            && self.max_file_bytes > 0
            && self.max_file_write_bytes <= 20 * 1024 * 1024
    }
}

/// The monotonic start of a request's cumulative transport budget.
pub(super) struct CommandSlot {
    queued_at: Instant,
}

struct Request {
    runtime_instance_id: Arc<str>,
    id: String,
    operation: &'static str,
    body: Vec<u8>,
    response_limit: usize,
    /// The one absolute end of this request's cumulative budget, counted
    /// from the instant its caller started the dispatch. The
    /// queue wait, the writer lock, the first byte, the whole frame and the
    /// paired reply all spend what is left of it; none restarts it.
    deadline: Instant,
    authorization: Option<BashAuthorization>,
    done: oneshot::Sender<Result<Payload, DeviceError>>,
}

struct BashAuthorization {
    deadline: Instant,
    ready: mpsc::Sender<oneshot::Sender<Result<(), DeviceError>>>,
    started: Arc<AtomicBool>,
    /// Set only once the *whole* frame is on the pipe. Control must not be
    /// offered on a half-written exec: a yield that reached the Device before
    /// this point would name an execution it had not fully received.
    sent: Arc<AtomicBool>,
}

pub(super) struct Payload {
    result: Box<RawValue>,
    page: Option<Page>,
}

impl Payload {
    pub(super) fn decode<T: DeserializeOwned>(self) -> Result<T, DeviceError> {
        if self.page.is_some() {
            return Err(invalid_receipt());
        }
        serde_json::from_str(self.result.get()).map_err(|_| invalid_receipt())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    runtime_instance_id: String,
    request_id: String,
    operation: String,
    state: State,
    result: Option<Box<RawValue>>,
    error: Option<ReplyError>,
    result_certainty: Certainty,
    page: Option<Page>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Completed,
    Rejected,
    Failed,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Certainty {
    Known,
    NotExecuted,
    Unknown,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyError {
    code: String,
    detail: String,
}

// Tokio's ChildStdin shutdown is a no-op on Unix. Dropping the only writer
// delivers EOF while the separately owned stdout reader can still drain.
struct DeviceInput(Option<ChildStdin>);

impl AsyncWrite for DeviceInput {
    fn poll_write(
        self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let Some(input) = self.get_mut().0.as_mut() else {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        };
        std::pin::Pin::new(input).poll_write(cx, bytes)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut().0.as_mut() {
            Some(input) => std::pin::Pin::new(input).poll_flush(cx),
            None => std::task::Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        drop(self.get_mut().0.take());
        std::task::Poll::Ready(Ok(()))
    }
}

async fn channel(
    mut child: Child,
    input: Arc<Mutex<DeviceInput>>,
    output: ChildStdout,
    mut queue: mpsc::UnboundedReceiver<Request>,
    observation_queue: mpsc::UnboundedReceiver<ObservationRequest>,
    mut stop: watch::Receiver<bool>,
    live: Arc<AtomicBool>,
    max_frame_bytes: usize,
    routes: Arc<Router>,
    log: Arc<ProcessLog>,
) -> Result<(), &'static str> {
    let reader_routes = routes.clone();
    let mut reader = tokio::spawn(async move {
        process_observation::read_replies(output, max_frame_bytes, &reader_routes).await;
    });
    let (stop_observations, observing) = watch::channel(false);
    let (observing_input, observing_routes, closing) = (input.clone(), routes.clone(), stop.clone());
    let observations = tokio::spawn(async move {
        process_observation::write_observations(&observing_input, observation_queue, observing, closing, &observing_routes).await;
    });
    let mut receipts = tokio::task::JoinSet::new();
    let child_pid = child.id().unwrap_or_default();
    let mut observed_exit = None;
    let mut fault = "request_queue_closed";
    while !*stop.borrow() {
        let request = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = routes.failed.notified() => break,
            status = child.wait() => {
                observed_exit = status.ok();
                fault = "child_exit";
                break;
            }
            _ = receipts.join_next(), if !receipts.is_empty() => continue,
            value = queue.recv() => value,
        };
        let Some(request) = request else { break };
        match write_request(&input, &routes, request, &mut stop).await {
            Ok(Some(receipt)) => { receipts.spawn(receipt.deliver(stop.clone())); }
            Ok(None) => (),
            Err(()) => {
                fault = "request_write";
                break;
            }
        }
    }
    let interrupted = !*stop.borrow();
    live.store(false, Ordering::Release);
    if interrupted {
        let fault = routes.fault().unwrap_or_else(|| fault.to_owned());
        supervision::log_event(&log, &format!("local_device_channel_closed pid={child_pid} reason={fault}"));
    }
    queue.close();
    while let Some(request) = queue.recv().await {
        let _ = request.done.send(Err(unavailable()));
    }
    stop_observations.send_replace(true);
    let _ = observations.await;
    // Closing the underlying descriptor delivers EOF even while the control lane
    // still holds a reference to the writer lock.
    let _ = input.lock().await.shutdown().await;
    let exit = match observed_exit {
        Some(status) => Ok(status),
        None => reap_status(&mut child).await,
    };
    if interrupted {
        let status = exit.as_ref().map_or_else(|_| "unconfirmed".to_owned(), |status| status.to_string());
        supervision::log_event(&log, &format!("local_device_exit pid={child_pid} status={status}"));
    }
    if timeout(2 * CLOSE_DEADLINE, &mut reader).await.is_err() {
        reader.abort();
        let _ = reader.await;
    }
    routes.transport_closed();
    while receipts.join_next().await.is_some() {}
    match exit {
        Ok(status) if interrupted || status.success() => Ok(()),
        _ => Err(CLOSE_FAILED),
    }
}

struct PendingCommand {
    reply: process_observation::CommandReceipt,
    deadline: Instant,
    done: oneshot::Sender<Result<Payload, DeviceError>>,
}

impl PendingCommand {
    async fn deliver(mut self, mut stop: watch::Receiver<bool>) {
        let receipt = tokio::select! {
            biased;
            result = &mut self.reply => result,
            _ = sleep_until(self.deadline) => {
                let _ = self.done.send(Err(uncertain("RESULT_UNKNOWN")));
                // Preserve the route so a late, valid reply can be consumed.
                return;
            }
            () = async { let _ = stop.wait_for(|stopping| *stopping).await; } => {
                match timeout(CLOSE_DEADLINE, &mut self.reply).await {
                    Ok(result) => result,
                    Err(_) => {
                        let _ = self.done.send(Err(uncertain("RESULT_UNKNOWN")));
                        return;
                    }
                }
            }
        };
        let _ = self.done.send(receipt.unwrap_or_else(|_| Err(uncertain("RESULT_UNKNOWN"))));
    }
}

async fn write_request(
    input: &Mutex<impl AsyncWrite + Unpin>,
    routes: &Router,
    mut request: Request,
    stop: &mut watch::Receiver<bool>,
) -> Result<Option<PendingCommand>, ()> {
    let send_deadline = request.authorization.as_ref()
        .map_or(request.deadline, |gate| request.deadline.min(gate.deadline));
    if let Some(gate) = request.authorization.as_mut() {
        gate.deadline = send_deadline;
    }
    let mut writer = tokio::select! {
        biased;
        _ = stop.changed() => { let _ = request.done.send(Err(unavailable())); return Err(()); }
        _ = request.done.closed() => return Ok(None),
        _ = sleep_until(send_deadline) => { let _ = request.done.send(Err(known("REQUEST_EXPIRED"))); return Ok(None); }
        writer = input.lock() => writer,
    };
    if let Err(error) = routes.check(&request.id) {
        let _ = request.done.send(Err(known(error.code)));
        return if error.code == "REQUEST_CONFLICT" { Ok(None) } else { Err(()) };
    }
    let header = (request.body.len() as u32).to_be_bytes();
    let first = match request.authorization.as_ref() {
        Some(gate) => write_authorized_first(&mut *writer, &header, gate, &mut request.done, stop, routes).await,
        None => write_first(&mut *writer, &header, send_deadline, &mut request.done, stop).await,
    };
    let count = match first {
        FirstWrite::Sent(count) => count,
        FirstWrite::Unsent(error) => {
            let _ = request.done.send(Err(error));
            return if *stop.borrow() { Err(()) } else { Ok(None) };
        }
        FirstWrite::Broken => {
            let _ = request.done.send(Err(unavailable()));
            routes.fail(uncertain("DEVICE_UNAVAILABLE"), format!("request_write_header operation={}", request.operation));
            return Err(());
        }
    };
    if let Some(gate) = &request.authorization {
        gate.started.store(true, Ordering::Release);
    }
    let reply = match routes.command(&request) {
        Ok(reply) => reply,
        Err(error) => {
            let _ = request.done.send(Err(error));
            return Err(());
        }
    };
    // A partial write spoils framing. Once a frame starts, finish it under
    // the original transport budget before handing the writer to another call.
    let write_deadline = request.deadline.min(Instant::now() + IO_DEADLINE);
    let write_fault = match timeout_at(write_deadline, send_frame(&mut *writer, &header[count..], &request.body)).await {
        Ok(Ok(())) => None,
        Ok(Err(_)) => Some("request_write_body"),
        Err(_) => Some("request_write_timeout"),
    };
    if let Some(fault) = write_fault {
        let _ = request.done.send(Err(uncertain("RESULT_UNKNOWN")));
        routes.fail(uncertain("RESULT_UNKNOWN"), format!("{fault} operation={}", request.operation));
        return Err(());
    }
    if let Some(gate) = &request.authorization {
        gate.sent.store(true, Ordering::Release);
    }
    Ok(Some(PendingCommand { reply, deadline: request.deadline, done: request.done }))
}

#[cfg(test)]
async fn serve_request(
    input: &Mutex<impl AsyncWrite + Unpin>,
    routes: &Router,
    request: Request,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    match write_request(input, routes, request, stop).await {
        Ok(Some(receipt)) => { receipt.deliver(stop.clone()).await; true }
        Ok(None) => true,
        Err(()) => false,
    }
}

async fn authorize_at_head(
    gate: &BashAuthorization,
    done: &mut oneshot::Sender<Result<Payload, DeviceError>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<(), DeviceError> {
    prewrite(gate.deadline, done, stop)?;
    let (permit, allowed) = oneshot::channel();
    gate.ready.try_send(permit).map_err(|_| unavailable())?;
    tokio::select! {
        biased;
        _ = stop.changed() => Err(unavailable()),
        _ = done.closed() => Err(unavailable()),
        _ = sleep_until(gate.deadline) => Err(known("REQUEST_EXPIRED")),
        verdict = allowed => verdict.map_err(|_| unavailable())?,
    }
}

fn prewrite(
    deadline: Instant,
    done: &oneshot::Sender<Result<Payload, DeviceError>>,
    stop: &watch::Receiver<bool>,
) -> Result<(), DeviceError> {
    if *stop.borrow() || done.is_closed() {
        return Err(unavailable());
    }
    if Instant::now() >= deadline {
        return Err(known("REQUEST_EXPIRED"));
    }
    Ok(())
}

async fn write_authorized_first(
    input: &mut (impl AsyncWrite + Unpin),
    header: &[u8; 4],
    gate: &BashAuthorization,
    done: &mut oneshot::Sender<Result<Payload, DeviceError>>,
    stop: &mut watch::Receiver<bool>,
    routes: &Router,
) -> FirstWrite {
    use std::{pin::Pin, task::{Context, Poll, Wake, Waker}};
    struct Readiness(tokio::sync::Notify);
    impl Wake for Readiness {
        fn wake(self: Arc<Self>) { self.0.notify_one(); }
        fn wake_by_ref(self: &Arc<Self>) { self.0.notify_one(); }
    }
    let readiness = Arc::new(Readiness(tokio::sync::Notify::new()));
    let waker = Waker::from(readiness.clone());
    loop {
        if let Err(error) = authorize_at_head(gate, done, stop).await {
            return FirstWrite::Unsent(error);
        }
        if let Err(error) = prewrite(gate.deadline, done, stop) {
            return FirstWrite::Unsent(error);
        }
        let attempt = routes.while_open(|| {
            prewrite(gate.deadline, done, stop)?;
            Ok(Pin::new(&mut *input).poll_write(&mut Context::from_waker(&waker), header))
        });
        match attempt {
            Err(_) => return FirstWrite::Unsent(unavailable()),
            Ok(Err(error)) => return FirstWrite::Unsent(error),
            Ok(Ok(Poll::Ready(Ok(count)))) if count > 0 => return FirstWrite::Sent(count),
            Ok(Ok(Poll::Ready(_))) => return FirstWrite::Broken,
            Ok(Ok(Poll::Pending)) => (),
        }
        // The permission covered one I/O attempt. Before that attempt can
        // resume, real readiness must wake us and the caller must recheck.
        tokio::select! {
            biased;
            _ = stop.changed() => return FirstWrite::Unsent(unavailable()),
            _ = done.closed() => return FirstWrite::Unsent(unavailable()),
            _ = sleep_until(gate.deadline) => return FirstWrite::Unsent(known("REQUEST_EXPIRED")),
            _ = readiness.0.notified() => (),
        }
    }
}

enum FirstWrite {
    Sent(usize),
    Unsent(DeviceError),
    Broken,
}

async fn write_first(
    input: &mut (impl AsyncWrite + Unpin),
    header: &[u8; 4],
    deadline: Instant,
    done: &mut oneshot::Sender<Result<Payload, DeviceError>>,
    stop: &mut watch::Receiver<bool>,
) -> FirstWrite {
    if *stop.borrow() || done.is_closed() {
        return FirstWrite::Unsent(unavailable());
    }
    if Instant::now() >= deadline {
        return FirstWrite::Unsent(known("REQUEST_EXPIRED"));
    }
    // AsyncWriteExt::write is cancellation safe. Dropping a pending write
    // writes zero bytes, so this fence can stay active until the first byte.
    tokio::select! {
        biased;
        _ = stop.changed() => FirstWrite::Unsent(unavailable()),
        _ = done.closed() => FirstWrite::Unsent(unavailable()),
        _ = sleep_until(deadline) => FirstWrite::Unsent(known("REQUEST_EXPIRED")),
        result = input.write(header) => match result {
            Ok(count) if count > 0 => FirstWrite::Sent(count),
            _ => FirstWrite::Broken,
        },
    }
}

async fn send_frame(
    input: &mut (impl AsyncWrite + Unpin),
    remaining_header: &[u8],
    body: &[u8],
) -> Result<(), DeviceError> {
    input.write_all(remaining_header).await.map_err(|_| uncertain("DEVICE_UNAVAILABLE"))?;
    input.write_all(body).await.map_err(|_| uncertain("DEVICE_UNAVAILABLE"))?;
    input.flush().await.map_err(|_| uncertain("DEVICE_UNAVAILABLE"))
}

fn decode_reply(expected: &Expected, reply: Reply) -> Result<Result<Payload, DeviceError>, DeviceError> {
    if reply.runtime_instance_id != *expected.runtime_instance_id
        || reply.operation != expected.operation
        || (process_observation::handles(expected.operation) && reply.page.is_some())
        || reply
            .page
            .as_ref()
            .and_then(|page| page.next_cursor.as_deref())
            .is_some_and(|cursor| {
                cursor.len() != 32
                    || !cursor
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
    {
        return Err(invalid_receipt());
    }
    match (
        reply.state,
        reply.result_certainty,
        reply.result,
        reply.error,
        reply.page,
    ) {
        (State::Completed, Certainty::Known, Some(result), None, page) => {
            Ok(Ok(Payload { result, page }))
        }
        (State::Rejected | State::Failed, Certainty::NotExecuted, None, Some(error), None) => {
            let code = error.safe_code(process_observation::handles(expected.operation))?;
            if code == "RESULT_UNKNOWN"
                && matches!(expected.operation, "asset.unpack" | "exec" | "terminal.open")
            {
                return Err(invalid_receipt());
            }
            Ok(Err(DeviceError::verified_failure(
                code,
                crate::device_endpoint::Certainty::NotExecuted,
            ).with_exec_refusal_detail(expected.operation, Some(error.detail))))
        }
        (State::Failed, Certainty::Unknown, None, Some(error), None) => {
            Ok(Err(DeviceError::verified_failure(
                error.safe_code(false)?,
                crate::device_endpoint::Certainty::Unknown,
            )))
        }
        _ => Err(invalid_receipt()),
    }
}

impl ReplyError {
    fn safe_code(&self, process_read: bool) -> Result<&'static str, DeviceError> {
        if self.detail.chars().count() > 2048 {
            return Err(invalid_receipt());
        }
        if process_read {
            match self.code.as_str() {
                "PROCESS_NOT_FOUND" => return Ok("PROCESS_NOT_FOUND"),
                "REQUEST_CONFLICT" => return Ok("REQUEST_CONFLICT"),
                _ => (),
            }
        }
        [
            "DEVICE_UNAVAILABLE",
            "DEVICE_UNSUPPORTED",
            "FILE_CONFLICT",
            "CROSS_DEVICE_MOVE_UNSUPPORTED",
            "INVALID_ARGUMENT",
            "NOT_A_DIRECTORY",
            "NOT_A_FILE",
            "PATH_NOT_FOUND",
            "PATH_EXISTS",
            "PERMISSION_DENIED",
            "RESOURCE_EXHAUSTED",
            "RESULT_UNKNOWN",
            "RUNTIME_INSTANCE_MISMATCH",
        ]
        .into_iter()
        .find(|value| *value == self.code)
        .ok_or_else(invalid_receipt)
    }
}

async fn read_frame(
    input: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> Result<Vec<u8>, DeviceError> {
    let length = input
        .read_u32()
        .await
        .map_err(|_| uncertain("DEVICE_UNAVAILABLE"))? as usize;
    if length == 0 || length > limit {
        return Err(invalid_receipt());
    }
    let mut frame = vec![0; length];
    input
        .read_exact(&mut frame)
        .await
        .map_err(|_| uncertain("DEVICE_UNAVAILABLE"))?;
    Ok(frame)
}

async fn reap(child: &mut Child) -> Result<(), &'static str> {
    match reap_status(child).await {
        Ok(status) if status.success() => Ok(()),
        _ => Err(CLOSE_FAILED),
    }
}

async fn reap_status(child: &mut Child) -> Result<ExitStatus, &'static str> {
    match timeout(CLOSE_DEADLINE, child.wait()).await {
        Ok(result) => result.map_err(|_| CLOSE_FAILED),
        Err(_) => {
            child.start_kill().map_err(|_| CLOSE_FAILED)?;
            timeout(CLOSE_DEADLINE, child.wait()).await
                .map_err(|_| CLOSE_FAILED)?
                .map_err(|_| CLOSE_FAILED)
        }
    }
}

/// The byte count a standard-Base64 payload decodes to, without decoding it.
/// `None` when it is not standard Base64 (a multiple of four with at most two
/// trailing `=`). The encoded length alone cannot answer this: `n`, `n+1` and
/// `n+2` bytes can encode to the same length, so a cap checked on the encoded
/// length would let one or two bytes over slip through.
fn decoded_len(encoded: &str) -> Option<usize> {
    if !encoded.len().is_multiple_of(4) {
        return None;
    }
    let padding = encoded.len() - encoded.trim_end_matches('=').len();
    if padding > 2 || encoded.bytes().any(|b| !(b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='))) {
        return None;
    }
    Some(encoded.len() / 4 * 3 - padding)
}

fn known(code: &'static str) -> DeviceError {
    DeviceError::before_send(code)
}
fn uncertain(code: &'static str) -> DeviceError {
    DeviceError::unconfirmed(code)
}
fn unavailable() -> DeviceError {
    known("DEVICE_UNAVAILABLE")
}
fn sandbox_request_id(id: &str, step: &str) -> String {
    format!("sandbox-{:x}", Sha256::digest(format!("{step}:{id}")))
}

fn invalid_receipt() -> DeviceError {
    uncertain("DEVICE_PROTOCOL_VIOLATION")
}

/// An inert control surface for a fixture runtime that never yields: no fixture
/// calls `exec_yield`, and the real control always goes through the
/// `start`-built surface that shares the production writer and routes.
#[cfg(test)]
pub(super) fn fixture_exec_control() -> Arc<ExecControl> {
    let (stop, _) = watch::channel(false);
    Arc::new(ExecControl {
        input: Arc::new(Mutex::new(DeviceInput(None))),
        routes: Arc::new(Router::default()),
        stop,
        sent: std::sync::Mutex::new(HashMap::new()),
    })
}

/// A paired Local Runtime for a fixture that never starts a real Device
/// process. It carries the fields the handshake would have verified — the
/// instance id, the shell — so a workspace reminder reads real facts from it.
/// `live` is the flag the supervisor clears when the process is gone, so a
/// test can take the instance offline and bring it back without a process.
#[cfg(test)]
pub(super) fn fixture_local_runtime(instance: &str, shell: &str, live: bool) -> Arc<LocalRuntime> {
    let (requests, _) = mpsc::unbounded_channel();
    let (observations, _) = mpsc::unbounded_channel();
    let (stop, _) = watch::channel(false);
    let (exec_stop, _) = watch::channel(false);
    Arc::new(LocalRuntime {
        device_id: Arc::from("engine-local-fixture"),
        directories: Default::default(),
        runtime_instance_id: Arc::from(instance),
        os: DeviceOs::Posix,
        runtime_version: String::new(),
        arch: String::new(),
        sandbox: String::new(),
        sandbox_reason: String::new(),
        shell: Some(shell.to_owned()),
        shell_syntax: Some("posix".to_owned()),
        allow_unsandboxed: false,
        file_stat_hash: false,
        file_create_new: false,
        file_append: false,
        max_frame_bytes: 1024 * 1024,
        max_file_bytes: 1024,
        max_file_write_bytes: 1024,
        scope: OnceLock::from(
            HostScope::new(
                &crate::config::LocalRuntimeSettings {
                    operations: ["exec"].into_iter().map(str::to_owned).collect(),
                    profile_dir: PathBuf::from("/fixture"),
                    // This fixture never starts a Device process, so the host-named executable is never read.
                    device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),
                    // One unrestricted POSIX root, so the fixture reports a
                    // `run` kind with its shell, exactly as a paired
                    // unrestricted Device does.
                    read_roots: vec![PathBuf::from("/")],
                    write_roots: vec![PathBuf::from("/")],
                    deny_roots: vec![],
                    allow_unsandboxed: false,
                },
                DeviceOs::Posix,
            )
            .unwrap(),
        ),
        live: Arc::new(AtomicBool::new(live)),
        requests,
        observations,
        exec_control: fixture_exec_control(),
        stop,
        task: Mutex::new(None),
    })
}

impl LocalRuntime {
    /// Test-only: flip the flag the supervisor clears when the paired process
    /// is gone. It lets a fixture take an instance offline and bring it back
    /// without a process; production reaches this only through the supervisor.
    #[cfg(test)]
    pub(super) fn set_live_for_test(&self, live: bool) {
        self.live.store(live, Ordering::Release);
    }
}

/// A binding identity for a fixture that has no real Run behind it. It still
/// goes through the one projection: the fixture builds the same `Scope` an
/// ordinary call would carry, and the identity is that scope's own context.
#[cfg(test)]
pub(super) fn fixture_identity(product: &str, session: &str, agent: &str) -> LocalIdentity {
    let principal = super::DevicePrincipal {
        product_id: product.to_owned(),
        product_auth_version: 1,
        product_key_version: 1,
    };
    let scope = super::http::Scope { principal: &principal, session_id: session, agent_id: agent };
    LocalIdentity::for_run(&scope)
}

#[cfg(test)]
#[path = "asset_ipc_fixture.rs"]
mod asset_ipc_fixture;
#[cfg(test)]
#[path = "local/asset_chunked_fixture.rs"]
mod asset_chunked_fixture;
#[cfg(test)]
#[path = "bash_ipc_fixture.rs"]
mod bash_ipc_fixture;
#[cfg(test)]
#[path = "local/identity.rs"]
mod identity;
#[cfg(test)]
#[path = "local/yield_fingerprint_tests.rs"]
mod yield_fingerprint_tests;
#[cfg(test)]
#[path = "local/bash_facts.rs"]
mod bash_facts;
#[cfg(test)]
#[path = "local/copy_bounds.rs"]
mod copy_bounds;
#[cfg(test)]
#[path = "local/pairing.rs"]
mod pairing;
#[cfg(test)]
#[path = "local/read_paging.rs"]
mod read_paging;
#[cfg(test)]
#[path = "local/resource_lifecycle.rs"]
mod resource_lifecycle;
#[cfg(test)]
#[path = "local/executor_path.rs"]
mod executor_path;
