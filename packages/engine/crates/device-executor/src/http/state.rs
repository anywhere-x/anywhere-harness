//! The Runtime every authenticated binding shares: identity, contract,
//! credential, admission clock, the caller's binding, and the decision path
//! from a parsed request to an outcome.
//!
//! HTTP and reverse WS share the same Shell, process and MCP contract.
//! The host supplies a platform session, not a class of Device.
//!
//! One implementation of authentication and authorization, so a request
//! admitted on any host was admitted by the same rules.

use std::{
    borrow::Cow,
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use super::{
    StartupError,
    clock::Clock,
    command_paths,
    credentials::{Authorization, Credential, Transport},
    facts, wire::{self, Envelope, Schema},
};
use crate::local_ipc::{Certainty, Dispatcher, FILE_OPERATIONS, Fault, LocalDevice, Outcome, PROTOCOL_VERSION};

// The names the shared observation stream (`observe.rs`) reaches a host's
// session through. Each host builds one session: the POSIX one on macOS and
// Linux, the Windows one on Windows. Their observation interfaces are the
// same, so the stream names them once and each host resolves the name.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) use super::command_session;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) use super::command_session::ObservationOwner;
#[cfg(target_os = "windows")]
pub(super) use super::command_session_windows as command_session;
#[cfg(target_os = "windows")]
pub(super) use super::command_session_windows::ObservationOwner;
// The wake handle is platform-neutral (the one `observation_lane::Wake`), so
// both hosts re-export the same alias rather than a host's own module.
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
pub(super) use crate::local_ipc::Wake;

/// Concurrent `process.log` / `process.wait` / `exec.log` requests this Device
/// serves. Each in-flight long-poll parks one blocking worker for up to 30 s;
/// 64 bounds that pool while leaving headroom for a user's log view alongside
/// the engine's outcome waiters (BP-11 admits up to N×512 across nodes, so the
/// Device must not be the 2-slot bottleneck that starves interactive reads).
pub(super) const PROCESS_OBSERVATION_SLOTS: usize = 64;

/// The shipping capacity. The `private-http-shell-test` fixture may lower it
/// through `TEST_OBSERVATION_SLOTS_ENV` (declared next to the fixture entry in
/// `http.rs`) to prove the saturation contract without parking real workers;
/// no other build reads that variable.
fn observation_slots() -> usize {
    #[cfg(feature = "private-http-shell-test")]
    if let Some(raw) = std::env::var_os(super::TEST_OBSERVATION_SLOTS_ENV) {
        // An unusable value never reaches the semaphore: the fixture entry
        // point refuses to boot on it, exactly like an invalid CLI argument.
        return raw
            .to_str()
            .and_then(|raw| raw.parse::<usize>().ok())
            .filter(|slots| (1..=PROCESS_OBSERVATION_SLOTS).contains(slots))
            .unwrap_or(0);
    }
    PROCESS_OBSERVATION_SLOTS
}

/// The primitives whose segmented form is the chunked-append mode (DV-52).
const CHUNKED_APPEND_PRIMITIVES: &[&str] = &["file.write", "asset.pack", "asset.unpack"];

/// The scope a lane admits: the public listener's whole contract, or the operation
/// set granted by a reverse host, independently of the requesting product.
pub(super) enum Binding {
    Http,
    Reverse {
        operations: HashSet<String>,
    },
}

impl Binding {
    pub(super) fn transport(&self) -> Transport {
        match self {
            Self::Http => Transport::Http,
            Self::Reverse { .. } => Transport::Ws,
        }
    }

    pub(super) fn grants(&self, operation: &str) -> bool {
        match self {
            Self::Http => true,
            Self::Reverse { operations, .. } => {
                operations.contains(if operation == "exec.log" { "exec" } else { operation })
            }
        }
    }

    /// Whether this binding serves the chunked-append mode (DV-52), which it
    /// states as the one capability fact `file_append`.
    ///
    /// `mode` never changes the operation a request is authorized as, so a
    /// binding serves a primitive's segmented form by that primitive's own
    /// grant. The fact is one boolean and a caller reads it as "a transfer can
    /// run here", so it is true only when the binding grants ALL of
    /// `file.write`, `asset.pack` and `asset.unpack`: a binding that granted
    /// only some of them would stop a transfer halfway with PERMISSION_DENIED,
    /// after the caller had trusted a yes. One that grants none, or only some,
    /// states false.
    pub(super) fn serves_chunked_append(&self) -> bool {
        CHUNKED_APPEND_PRIMITIVES
            .iter()
            .all(|operation| self.grants(operation))
    }

    /// The operations a binding puts in scope. The public listener's scope is
    /// the whole contract, exactly what `grants` already answers for it; this
    /// only names that set so a Run profile can digest it. The reverse binding
    /// is bound to the operations its host declared.
    pub(super) fn operations(&self) -> HashSet<String> {
        match self {
            Self::Http => Self::http_operations(),
            Self::Reverse { operations, .. } => operations.clone(),
        }
    }

    /// The whole operation vocabulary, which is the public listener's scope.
    pub(super) fn http_operations() -> HashSet<String> {
        Schema::load()
            .map(|schema| schema.operations.into_iter().chain(schema.file_mutation_grants).collect())
            .unwrap_or_default()
    }
}

/// The request transport selected by the listener or the reverse IPC child.
/// Each admits its own authorization envelope. The request cannot select a
/// transport by changing its envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lane {
    Http,
    Reverse,
}

/// Who is calling, as far as authorization is concerned: the transport the
/// request arrived on, and whether it is the private test binding's own lane.
/// One `Copy` value, so every entry point states both facts once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Caller {
    pub(super) lane: Lane,
    pub(super) private_lane: bool,
}

impl Caller {
    /// The reverse lane of a host session (never the private fixture).
    pub(super) const REVERSE: Self = Self { lane: Lane::Reverse, private_lane: false };
}

/// An MCP namespace with the lane appended. The credential writes the
/// namespace as a JSON array; the lane is one more element at its end, so a
/// handle minted on one lane names an array the other lane never produces.
/// A namespace that is not such an array is returned untouched: the pool
/// then refuses it as it refuses any unknown namespace, and nothing is
/// guessed about its shape.
pub(super) fn lane_namespace(namespace: String, lane: Lane) -> String {
    let label = match lane {
        Lane::Http => "lane:http",
        Lane::Reverse => "lane:ws",
    };
    match serde_json::from_str::<serde_json::Value>(&namespace) {
        Ok(serde_json::Value::Array(mut elements)) => {
            elements.push(serde_json::json!(label));
            serde_json::Value::Array(elements).to_string()
        }
        _ => namespace,
    }
}

/// What the Run hooks are asked with: the one dispatch the decision path has
/// already authenticated and authorized. The host's Run session takes what it
/// needs; nothing here is recomputed or re-verified.
pub(super) struct CommandDispatch<'a> {
    pub(super) request: &'a Envelope,
    pub(super) fingerprint: &'a str,
    pub(super) raw: &'a serde_json::value::RawValue,
    pub(super) subject: &'a str,
    pub(super) caller: Caller,
    pub(super) disconnected: &'a dyn Fn() -> bool,
    pub(super) cancelled: &'a dyn Fn() -> bool,
}

pub(super) struct State {
    device_id: String,
    pub(super) device: LocalDevice,
    pub(super) schema: Schema,
    pub(super) credential: Credential,
    /// The scope of the HTTP listener, when this Runtime hosts one.
    pub(super) http: Binding,
    /// The reverse child's immutable scope from its `initialize` frame.
    reverse: Option<Binding>,
    pub(super) clock: Clock,
    pub(super) profile: facts::Profile,
    operations: watch::Sender<usize>,
    process_observations: std::sync::Arc<Semaphore>,
    /// Installed before serving requests. Tests can build a State without a process host.
    pub(super) command_session: Option<command_session::Session>,
    /// The chunked appends in progress on this Runtime (DV-52). The Runtime
    /// owns it, not any one request's dispatcher: a `begin` and the `append`
    /// that continues it are separate requests, and must see one table.
    pub(super) appends: crate::local_ipc::append::AppendRegistry,
    /// The fixed authorization domain for HTTP MCP, when the host put HTTP
    /// MCP in scope; `None` without it, and then no such instance can be
    /// opened or reached.
    pub(super) mcp_authorization_scope: Option<String>,
    #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
    pub(super) closing: AtomicBool,
    /// Set when a reverse worker cannot deliver a reply. Checked when the
    /// child has drained its workers, before reporting a clean exit.
    pub(super) lane_lost_flag: AtomicBool,
    /// How long the body may take after the request headers, and how long the
    /// receipt may take after that. Production constructors keep the shipping
    /// constants. Crate tests call `set_budgets` to shorten both; nothing
    /// outside this crate can set them.
    pub(super) body_budget: Duration,
    pub(super) receipt_budget: Duration,
    #[cfg(test)]
    pub(super) receipt_delay: Duration,
}

impl State {
    /// The host fixes the transport and its operation grants before any
    /// request. No calling product is bound to the Runtime at startup.
    pub(super) fn new_bound(
        device_id: String,
        credential: Credential,
        binding: Binding,
    ) -> Result<Self, StartupError> {
        if !wire::id(&device_id) { return Err(StartupError::Arguments); }
        let schema = Schema::load().ok_or(StartupError::Protocol)?;
        if let Binding::Reverse { operations, .. } = &binding
            && (!operations.contains("capabilities") || operations.iter().any(|op| !schema.knows_grant(op)))
        {
            return Err(StartupError::Arguments);
        }
        Ok(Self {
            device_id,
            device: LocalDevice::new().map_err(|_| StartupError::Protocol)?,
            schema,
            credential,
            http: Binding::Http,
            reverse: matches!(binding, Binding::Reverse { .. }).then_some(binding),
            clock: Clock::new()?,
            profile: facts::Profile::discover()?,
            operations: watch::channel(0).0,
            process_observations: std::sync::Arc::new(Semaphore::new(observation_slots())),
            command_session: None,
            appends: crate::local_ipc::append::AppendRegistry::default(),
            mcp_authorization_scope: None,
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            closing: AtomicBool::new(false),
            lane_lost_flag: AtomicBool::new(false),
            body_budget: super::transport::CONNECTION_LIMIT,
            receipt_budget: super::transport::CONNECTION_LIMIT,
            #[cfg(test)]
            receipt_delay: Duration::ZERO,
        })
    }

    /// Shorten the body and receipt budgets. Only crate tests call this.
    /// Production listeners keep the constants set in `new_bound`.
    #[cfg(test)]
    pub(super) fn set_budgets(&mut self, body: Duration, receipt: Duration) {
        self.body_budget = body;
        self.receipt_budget = receipt;
    }

    /// DV-02/DV-51: no launch profile is needed to operate a Device. The
    /// default domain includes the trusted host scope, never a token tier or
    /// an inferred working directory. STDIO checks the explicit cwd on open.
    pub(super) fn install_default_commands(&mut self) -> Result<(), Fault> {
        use sha2::{Digest, Sha256};
        let binding = self.reverse.as_ref().unwrap_or(&self.http);
        // A trusted embedding may narrow its own operation scope. Do not spawn
        // a probe command when the host has not delegated any launch operation.
        if !command_paths::LAUNCH_OPERATIONS.iter().any(|op| binding.grants(op))
            && !binding.grants("mcp.open")
        {
            return Ok(());
        }
        let mut operations: Vec<_> = binding.operations().into_iter().collect();
        operations.sort_unstable();
        let scope = serde_json_canonicalizer::to_vec(&("device-standard-v1", operations))
            .map_err(|_| Fault::rejected("INVALID_ARGUMENT", "Invalid Device MCP scope"))?;
        self.command_session = Some(command_session::Session::with_run(
            command_session::RunProfile { enable_pty: false },
            command_session::HostAuthority { allow_unsandboxed: true },
        )?);
        self.mcp_authorization_scope = Some(format!("{:x}", Sha256::digest(scope)));
        Ok(())
    }

    /// The binding associated with the caller's transport.
    pub(super) fn binding(&self, caller: Caller) -> Option<&Binding> {
        match caller.lane {
            Lane::Http => Some(&self.http),
            Lane::Reverse => self.reverse.as_ref(),
        }
    }

    /// Stop admitting work as soon as a reverse worker loses its reply.
    /// Retain the failure for the child's exit status.
    pub(super) fn lane_reply_lost(&self) {
        self.closing.store(true, Ordering::Release);
        self.lane_lost_flag.store(true, Ordering::Release);
    }

    pub(super) fn identity_facts(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol_version": PROTOCOL_VERSION,
            "device_id": self.device_id.as_str(),
            "runtime_instance_id": self.device.runtime_instance_id(),
        })
    }

    pub(super) fn authenticate(
        &self,
        authorization: &Authorization,
        caller: Caller,
    ) -> Result<Cow<'_, str>, Fault> {
        if !authorization.is_valid() {
            return Err(Fault::rejected("INVALID_ARGUMENT", "Invalid Device authorization"));
        }
        // The lane is decided by the socket the request arrived on, and the
        // credential check names that lane's transport. A `ws` envelope on the
        // HTTP socket, or an `http` envelope on the private stream, is the
        // same wrong credential as an unknown bearer — never a way across.
        let Some(binding) = self.binding(caller) else {
            return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Private Device transport is unavailable"));
        };
        let subject = self.credential.verify(authorization, binding.transport())?;
        match binding {
            Binding::Http => Ok(Cow::Borrowed(subject)),
            Binding::Reverse { .. } => {
                let context = authorization.context_projection();
                if context.product_id.is_none() {
                    return Err(Fault::rejected("PERMISSION_DENIED", "A verified calling product is required"));
                }
                let key = serde_json::to_string(&&(subject, context)).map_err(|_| {
                    Fault::rejected("INVALID_ARGUMENT", "Invalid Device caller identity")
                })?;
                Ok(Cow::Owned(key))
            }
        }
    }

    pub(super) fn authorize(&self, request: &Envelope, caller: Caller) -> Result<Cow<'_, str>, Fault> {
        let private_lane = caller.private_lane;
        let subject = self.authenticate(&request.authorization, caller)?;
        let binding = self.binding(caller).expect("authenticate admits only a bound lane");
        if request.device_id != self.device_id.as_str() {
            return Err(Fault::rejected(
                "CREDENTIAL_INVALID",
                "Device identity does not match this Runtime",
            ));
        }
        if request
            .runtime_instance_id
            .as_deref()
            .is_some_and(|id| id != self.device.runtime_instance_id())
        {
            return Err(Fault::rejected(
                "RUNTIME_INSTANCE_MISMATCH",
                "Device Runtime identity changed",
            ));
        }
        let mutation = request.file_mutation();
        let operation = mutation.as_ref().map_or(request.operation.as_str(), |mutation| mutation.grant());
        if !binding.grants(operation) {
            return Err(Fault::rejected("PERMISSION_DENIED", "Operation is outside device scope"));
        }
        if mutation.is_none() && operation != "capabilities"
            && !FILE_OPERATIONS.contains(&operation)
            && !self.serves(private_lane, operation)
        {
            return Err(Fault::rejected(
                "DEVICE_UNSUPPORTED",
                "Operation is unavailable on this Device binding",
            ));
        }
        if request.probes_sandbox()
            && !command_paths::LAUNCH_OPERATIONS.iter().any(|operation| {
                binding.grants(operation) && self.serves(private_lane, operation)
            })
        {
            return Err(Fault::rejected(
                "PERMISSION_DENIED",
                "Sandbox verification requires command execution scope",
            ));
        }
        if self.closing.load(Ordering::Acquire) {
            return Err(Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device Runtime is closing",
            ));
        }
        if operation != "capabilities" || request.admission_clock_id.is_some() {
            self.clock.verify(request, &subject)?;
        }
        Ok(subject)
    }

    pub(super) fn begin_operation(&self) -> OperationGuard {
        self.operations.send_modify(|active| *active += 1);
        OperationGuard(self.operations.clone())
    }

    pub(super) fn reserve_process_observation(
        &self,
        operation: &str,
    ) -> Result<Option<OwnedSemaphorePermit>, Fault> {
        if !matches!(operation, "process.log" | "process.wait" | "exec.log") {
            return Ok(None);
        }
        self.process_observations
            .clone()
            .try_acquire_owned()
            .map(Some)
            .map_err(|_| Fault::rejected("RESOURCE_EXHAUSTED", "Device observation capacity is exhausted"))
    }

    pub(super) async fn wait_for_operations(&self) {
        let _ = self.operations.subscribe().wait_for(|active| *active == 0).await;
    }

    /// Authorize a request and run it, in one step. The transport calls this
    /// when it has NOT already authorized; every path that DID authorize with
    /// [`State::authorize`] must use [`State::execute_authorized`] instead, so
    /// the SHA-256 verify and the bound-subject construction run once per
    /// request, not twice.
    pub(super) fn execute(
        &self,
        request: &Envelope,
        fingerprint: &str,
        caller: Caller,
        disconnected: &dyn Fn() -> bool,
    ) -> Outcome {
        let subject = match self.authorize(request, caller) {
            Ok(subject) => subject.into_owned(),
            Err(fault) => return fault.into(),
        };
        self.execute_authorized(request, fingerprint, caller, subject, disconnected)
    }

    /// Run a request whose [`State::authorize`] already produced `subject`.
    /// `subject` is exactly what `authorize` returned for THIS `request` and
    /// `caller`, so nothing here re-verifies the credential or rebuilds the
    /// bound subject string.
    pub(super) fn execute_authorized(
        &self,
        request: &Envelope,
        fingerprint: &str,
        caller: Caller,
        subject: String,
        disconnected: &dyn Fn() -> bool,
    ) -> Outcome {
        let private_lane = caller.private_lane;
        // Set by `authorize`, which admits only a bound lane.
        let binding = self.binding(caller).expect("authorize admits only a bound lane");
        if disconnected() {
            return Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device request closed before dispatch",
            )
            .into();
        }
        let runtime_closed = || self.closing.load(Ordering::Acquire);
        let cancelled = || runtime_closed() || disconnected();
        let run = || self.run_facts(private_lane);
        let result = match request.operation.as_str() {
            "capabilities" => {
                if request.probes_sandbox() {
                    self.probe_commands(private_lane, &cancelled);
                }
                match self.clock.issue(
                    &subject,
                    self.device.runtime_instance_id(),
                    &request.request_id,
                ) {
                    Ok(sample) => self.profile.describe(
                        &self.device,
                        &self.device_id,
                        &self.credential,
                        sample,
                        binding.grants("file.write"),
                        binding.serves_chunked_append(),
                        run(),
                        #[cfg(target_os = "windows")]
                        self.run_private_tmp(private_lane),
                    ),
                    Err(fault) => return fault.into(),
                }
            }
            operation => {
                let raw = match request.dispatch_params() {
                    Ok(raw) => raw,
                    Err(error) => return Fault::rejected(error.0, error.1).into(),
                };
                if let Some(mutation) = request.file_mutation() {
                    return match mutation.execute() {
                        Ok(result) => Outcome::Completed { result, result_certainty: Certainty::Known, page: None },
                        Err(fault) => fault.into(),
                    };
                }
                if let Some(mut outcome) = self.dispatch_commands(CommandDispatch {
                    request,
                    fingerprint,
                    raw: &raw,
                    subject: &subject,
                    caller,
                    disconnected,
                    cancelled: &cancelled,
                }) {
                    return self.with_device_identity(operation, outcome);
                }
                return self.with_device_identity(
                    operation,
                    Dispatcher::for_http(self.appends.clone()).dispatch(
                        &self.device,
                        operation,
                        &raw,
                        None,
                        &cancelled,
                    ),
                );
            }
        };
        Outcome::Completed {
            result,
            result_certainty: Certainty::Known,
            page: None,
        }
    }

    /// The two terminal answers whose contract carries the stable device id
    /// the registry does not know: the `terminal.open` receipt, and the
    /// `runtime_ended` fact of DV-53, whose request already proved the
    /// original terminal belongs to this very device (DV-28).
    fn with_device_identity(&self, operation: &str, mut outcome: Outcome) -> Outcome {
        let carries = operation == "terminal.open"
            || (operation == "terminal.status"
                && matches!(
                    &outcome,
                    Outcome::Completed { result, .. } if result["reason"] == "runtime_ended"
                ));
        if carries && let Outcome::Completed { result, .. } = &mut outcome {
            result["device_id"] = json!(&self.device_id);
        }
        outcome
    }

    pub(super) fn operation_receipt<'a>(
        &'a self,
        request: &'a Envelope,
        fingerprint: &'a str,
        outcome: Outcome,
    ) -> impl serde::Serialize + 'a {
        #[derive(serde::Serialize)]
        struct EnvelopeReply<'a> {
            device_id: &'a str,
            runtime_instance_id: &'a str,
            request_id: &'a str,
            operation: &'a str,
            request_fingerprint: &'a str,
            #[serde(flatten)]
            outcome: Outcome,
        }
        EnvelopeReply {
            device_id: self.device_id.as_str(),
            runtime_instance_id: self.device.runtime_instance_id(),
            request_id: &request.request_id,
            operation: &request.operation,
            request_fingerprint: fingerprint,
            outcome,
        }
    }
}

// Ownership follows the blocking operation even when its HTTP caller disconnects.
pub(super) struct OperationGuard(watch::Sender<usize>);

impl Drop for OperationGuard {
    fn drop(&mut self) {
        self.0.send_modify(|active| *active -= 1);
    }
}
