//! A fixed MCP client borrows a handle from one authenticated Device Runtime.
//! The Device owns initialization, JSON-RPC aliases, protocol headers and cleanup.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anywhere_engine_core::{PortFuture, ToolCall};
use anywhere_engine_runtime::{
    execution::{ApprovedTool, DispatchFence, ToolPreparation},
    run_state::EffectiveConfig,
};
use rand::random;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::time::{Instant, timeout};

use super::{
    DEFAULT_TIMEOUT_S, Fault, MAX_TIMEOUT_S, Source, SourceTransport, open_shape, package, string,
    transport::{Endpoint, stage_deadline},
};
use crate::device_tools::{
    BoundDeviceTools, DevicePrincipal, Failure,
    config::{self, DeviceConfig},
    http::{Connected, DeviceError, McpAdmission, Scope},
};

#[derive(Clone, Copy)]
pub(super) struct Authority<'a> {
    pub(super) bound: &'a BoundDeviceTools<'a>,
    pub(super) config: &'a EffectiveConfig,
    pub(super) principal: &'a DevicePrincipal,
    pub(super) approval: Option<&'a ApprovedTool<'a>>,
}

impl Authority<'_> {
    pub(super) async fn check(self, fence: &DispatchFence<'_>) -> Result<(), DeviceError> {
        let current = match self.approval {
            Some(approval) => {
                self.bound
                    .authority
                    .authorize_approved_skill_dispatch(approval.provenance, fence)
                    .await
            }
            None => {
                self.bound
                    .authority
                    .authorize_run_dispatch(self.config, fence, self.bound.is_main())
                    .await
                    .as_ref()
                    == Some(self.principal)
            }
        };
        if current {
            Ok(())
        } else {
            Err(DeviceError::before_send("AUTHORIZATION_REVOKED"))
        }
    }

    pub(super) fn scope(&self) -> Scope<'_> {
        self.bound.scope(self.principal)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConnectionIdentity {
    binding_id: String,
    device_id: String,
    runtime_instance_id: String,
}

pub(in crate::device_tools) struct Prepared {
    pub(super) client: Client,
    pub(super) principal: DevicePrincipal,
    pub(in crate::device_tools) execution: Map<String, Value>,
    pub(super) config: EffectiveConfig,
    pub(super) approval_id: Option<String>,
}

/// The MCP runtime a fixed source talks to. The same three shapes the file
/// operations already use: a plain HTTP Device, a reverse (WS) Device, or this
/// Engine's own Local Runtime. Everything below reaches the Device through this
/// and never asks which one it is.
pub(in crate::device_tools) enum McpDevice {
    Bound(Arc<Connected>),
    /// A Local Run binding. It has no `Connected`: its capability facts live in
    /// the Runtime it already holds, and there is no admission clock to sample
    /// because the pipe is this process's own.
    Local {
        device: Arc<super::super::local::LocalDevice>,
        binding_id: String,
        root: String,
    },
}

pub(super) struct Client {
    device: Arc<McpDevice>,
    identity: ConnectionIdentity,
    instance: String,
    timeout: Duration,
    list_tools_timeout: Option<Duration>,
    call_tool_timeout: Option<Duration>,
    pub(super) capabilities: Map<String, Value>,
}

impl McpDevice {
    fn os(&self) -> super::super::paths::DeviceOs {
        match self {
            Self::Bound(device) => device.os(),
            Self::Local { device, .. } => device.os(),
        }
    }

    fn process_identity(&self) -> (&str, &str) {
        match self {
            Self::Bound(device) => device.process_identity(),
            Self::Local { device, .. } => (device.device_id(), device.runtime_instance_id()),
        }
    }

    fn binding_id(&self) -> String {
        match self {
            Self::Bound(device) => device.mcp_binding_id(),
            Self::Local { binding_id, .. } => binding_id.clone(),
        }
    }

    fn asset_root(&self) -> &str {
        match self {
            Self::Bound(device) => device.asset_root(),
            Self::Local { root, .. } => root,
        }
    }

    async fn mcp_call<T: serde::de::DeserializeOwned, F: std::future::Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        params: serde_json::Value,
        deadline: Option<tokio::time::Instant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        match self {
            Self::Bound(device) => device.mcp_call(scope, id, operation, params, deadline, authorize).await,
            Self::Local { device, .. } => {
                authorize().await?;
                // The Local binding answers over the private pipe this process
                // owns; there is no admission clock or transport deadline to
                // enforce beyond the caller's own check.
                let _ = deadline;
                let receipt = device.call_local(id, operation, params, None).await?;
                receipt.decode::<T>()
            }
        }
    }


}

pub(super) struct Binding {
    device: McpDevice,
    identity: ConnectionIdentity,
    reference: String,
    launch: Launch,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpOpened {
    transport: String,
    instance_id: String,
    capabilities: Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StdioOpened {
    resolved_cwd: String,
    instance_id: String,
    capabilities: Map<String, Value>,
}

enum Launch {
    Http(Endpoint),
    Stdio(StdioLaunch),
}

struct StdioLaunch {
    cwd: String,
    package: Option<package::Source>,
    command: Vec<String>,
    env: Map<String, Value>,
    initialize_timeout: Option<Duration>,
    list_tools_timeout: Duration,
    call_tool_timeout: Duration,
}

impl StdioLaunch {
    fn new(
        source: &Source,
        bound: &BoundDeviceTools<'_>,
        workspace_cwd: Option<String>,
    ) -> Result<Self, Fault> {
        let package = source.raw.get("package").map(|value| {
            let package = package::Source::deserialize(value).map_err(|_| Fault::InvalidConfig)?;
            package.validate()?;
            Ok(package)
        }).transpose()?;
        let command = source
            .raw
            .get("command")
            .and_then(Value::as_array)
            .filter(|command| !command.is_empty())
            .ok_or(Fault::InvalidConfig)?
            .iter()
            .map(|arg| arg.as_str().map(str::to_owned).ok_or(Fault::InvalidConfig))
            .collect::<Result<_, _>>()?;
        let mut env = Map::new();
        if let Some(raw) = source.raw.get("env") {
            let Value::Object(fields) = open_shape(bound.secrets, raw)? else {
                return Err(Fault::InvalidConfig);
            };
            for (key, value) in fields {
                let value = string(bound.secrets, &value)?;
                env.insert(key, json!(&*value));
            }
        }
        let cwd = if package.is_some() {
            // The device-confirmed copied package directory supplies cwd.
            String::new()
        } else {
            source.raw.get("cwd")
                .map(|value| string(bound.secrets, value).map(|value| value.to_string()))
                .transpose()?
                .or(workspace_cwd)
                .unwrap_or_default()
        };
        let stages = source.stage_timeouts(bound.secrets)?;
        let default = Duration::from_secs_f64(DEFAULT_TIMEOUT_S);
        Ok(Self {
            cwd,
            package,
            command,
            env,
            initialize_timeout: stages.initialize,
            list_tools_timeout: stages.list_tools.unwrap_or(default),
            call_tool_timeout: stages.call_tool.unwrap_or(default),
        })
    }
}

fn http_params(
    source: &Source,
    endpoint: &Endpoint,
    device: &Connected,
    owner: &str,
) -> Result<Value, Fault> {
    let headers = endpoint
        .headers
        .iter()
        .map(|(name, value)| {
            let text = std::str::from_utf8(value.as_bytes()).map_err(|_| Fault::InvalidConfig)?;
            Ok((name.as_str().to_owned(), json!(text)))
        })
        .collect::<Result<Map<_, _>, Fault>>()?;
    let mut params = json!({
        "transport": "http", "root": device.asset_root(), "owner": owner,
        "name": source.name, "url": endpoint.url.as_str(), "headers": headers,
        "timeout_s": endpoint.timeout.as_secs_f64(), "stateful": endpoint.stateful,
    });
    if let Some(initialize_timeout) = endpoint.initialize_timeout {
        params["initialize_timeout_s"] = json!(initialize_timeout.as_secs_f64());
    }
    Ok(params)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sent {
    message: Value,
}

pub(super) fn request_id() -> String {
    format!("mcp-{:032x}", random::<u128>())
}

pub(super) fn device_fault(phase: &'static str, error: DeviceError) -> Fault {
    Fault::Device { phase, error }
}

pub(super) fn before_send(phase: &'static str, code: &'static str) -> Fault {
    device_fault(phase, DeviceError::before_send(code))
}

pub(super) fn preparation_fence<'a>(
    preparation: Option<&ToolPreparation<'a>>,
    phase: &'static str,
) -> Result<DispatchFence<'a>, Fault> {
    preparation
        .and_then(ToolPreparation::begin)
        .ok_or_else(|| before_send(phase, "AUTHORIZATION_REVOKED"))
}

pub(super) fn failure(fault: &Fault) -> Failure {
    let reason = match fault {
        Fault::Device { error, .. } => super::super::operation::device_error_reason(error.code),
        Fault::InvalidConfig => "The MCP source declaration is invalid (mcp_bad_declaration).",
        Fault::InvalidResponse => {
            "The MCP server returned an invalid response (mcp_invalid_response)."
        }
        Fault::InvalidResult | Fault::InvalidExtension => {
            "The MCP server returned an invalid result (mcp_invalid_result)."
        }
        Fault::Unreachable | Fault::SessionGone | Fault::StreamableMismatch => {
            "The MCP server is unreachable (mcp_unreachable)."
        }
        Fault::TimedOut => "The MCP server request timed out (mcp_timeout).",
        Fault::RpcError => "The MCP server returned an error (mcp_error).",
        Fault::Capacity => {
            "The MCP server or Device reached its resource limit (mcp_resource_exhausted)."
        }
        Fault::Unauthorized => "The MCP server rejected authorization (mcp_not_authorized).",
        Fault::Unsupported => "The MCP server does not support this operation (mcp_unsupported).",
        Fault::Conflict => "The MCP tool name conflicted with another source (mcp_name_conflict).",
        Fault::ParameterConflict => {
            "The MCP tool parameters conflicted with the reserved schema (mcp_parameter_conflict)."
        }
    };
    Failure {
        code: Some(fault.code()),
        ..Failure::new("mcp_execution", reason)
    }
}

impl Client {
    pub(super) async fn open(
        authority: Authority<'_>,
        source: &Source,
        expected: Option<&ConnectionIdentity>,
        fence: &DispatchFence<'_>,
    ) -> Result<Self, Fault> {
        Binding::connect(authority, source, None, expected, fence)
            .await?
            .open(authority, source, fence)
            .await
    }
}

fn stdio_workspace_cwd(
    config: &EffectiveConfig,
    reference: &str,
    secrets: &dyn crate::device_tools::OpenCredential,
) -> Option<String> {
    let target = DeviceConfig::find(config, reference).ok()?;
    let matches = |id: &str| DeviceConfig::find(config, id)
        .is_ok_and(|candidate| target.same_connection(&candidate, secrets));
    if let Ok((_, device, cwd)) = config::active_workspace_binding(&config.value)
        && matches(&device)
    {
        return Some(cwd);
    }
    let workspaces = config.value.get("workspaces")?.get("list")?.as_array()?;
    let mut matching = workspaces.iter().filter_map(|workspace| {
        let id = workspace.get("id")?.as_str()?;
        let (device, cwd) = config::workspace_in(&config.value, id).ok()?;
        matches(&device).then_some(cwd)
    });
    let cwd = matching.next()?;
    matching.next().is_none().then_some(cwd)
}

impl Binding {
    pub(super) async fn connect(
        authority: Authority<'_>,
        source: &Source,
        stdio_device: Option<&str>,
        expected: Option<&ConnectionIdentity>,
        fence: &DispatchFence<'_>,
    ) -> Result<Self, Fault> {
        let bound = authority.bound;
        let config = authority.config;
        let (reference, launch) = match source.transport {
            SourceTransport::Http => {
                let reference = string(
                    bound.secrets,
                    source.raw.get("device").ok_or(Fault::InvalidConfig)?,
                )?;
                if reference.trim().is_empty() {
                    return Err(Fault::InvalidConfig);
                }
                (reference.to_string(), Launch::Http(source.endpoint(bound.secrets)?))
            }
            SourceTransport::Stdio => {
                let (reference, cwd) = match stdio_device {
                    Some(reference) => (reference.to_owned(), stdio_workspace_cwd(config, reference, bound.secrets)),
                    None => {
                        // Initial discovery retains its existing single active workspace.
                        let (_, reference, cwd) = config::active_workspace_binding(&config.value)
                            .map_err(|failure| {
                                before_send("device_binding", failure.code.unwrap_or("INVALID_ARGUMENT"))
                            })?;
                        (reference, Some(cwd))
                    }
                };
                (reference, Launch::Stdio(StdioLaunch::new(source, bound, cwd)?))
            }
        };
        let declaration = DeviceConfig::find(config, &reference).map_err(|_| {
            let declared = config
                .value
                .get("devices")
                .and_then(|value| value.get("list"))
                .and_then(Value::as_array)
                .is_some_and(|devices| {
                    devices
                        .iter()
                        .any(|device| device.get("id").and_then(Value::as_str) == Some(reference.as_str()))
                });
            before_send(
                "device_binding",
                if declared {
                    "INVALID_ARGUMENT"
                } else {
                    "DEVICE_NOT_FOUND"
                },
            )
        })?;
        let scope = authority.scope();
        let current =
            || -> PortFuture<'_, Result<(), DeviceError>> { Box::pin(authority.check(fence)) };
        let admission = McpAdmission {
            scope: &scope,
            send_by: fence.deadline(),
            current: &current,
        };
        let device = bound
            .tools
            .http
            .connect_mcp(
                &declaration,
                bound.tools.reverse.clone(),
                admission,
                &request_id(),
                bound.secrets,
            )
            .await
            .map_err(|error| device_fault("device_binding", error))?;
        let (device_id, runtime_instance_id) = device.process_identity();
        let identity = ConnectionIdentity {
            binding_id: device.binding_id(),
            device_id: device_id.to_owned(),
            runtime_instance_id: runtime_instance_id.to_owned(),
        };
        if expected.is_some_and(|expected| expected != &identity) {
            return Err(before_send("device_binding", "RUNTIME_INSTANCE_MISMATCH"));
        }
        if let Launch::Stdio(stdio) = &launch
            && stdio.package.is_none()
            && device.os().absolute(&stdio.cwd).is_none()
        {
            return Err(before_send("device_binding", "MCP_LOCATION_FAILED"));
        }
        Ok(Self { device, identity, reference, launch })
    }

    pub(super) async fn open(
        self,
        authority: Authority<'_>,
        source: &Source,
        fence: &DispatchFence<'_>,
    ) -> Result<Client, Fault> {
        let Self { mut device, identity, launch, .. } = self;
        let bound = authority.bound;
        let scope = authority.scope();
        let current =
            || -> PortFuture<'_, Result<(), DeviceError>> { Box::pin(authority.check(fence)) };
        let admission = McpAdmission {
            scope: &scope,
            send_by: fence.deadline(),
            current: &current,
        };
        let id = request_id();
        let invalid_receipt = || device_fault("mcp.open", DeviceError::invalid_receipt());
        let (instance, capabilities, timeout, list_tools_timeout, call_tool_timeout) =
            match launch {
                Launch::Http(endpoint) => {
                    let connected = match &device {
                        McpDevice::Bound(connected) => connected,
                        // An HTTP launch needs a transport that can reach the URL.
                        McpDevice::Local { .. } => return Err(invalid_receipt()),
                    };
                    let params = http_params(source, &endpoint, connected, bound.session_id)?;
                    let opened: HttpOpened = device.mcp_call(
                        &scope, &id, "mcp.open", params, Some(fence.deadline()), || admission.check(),
                    ).await.map_err(|error| device_fault("mcp.open", error))?;
                    if opened.transport != "http" {
                        return Err(invalid_receipt());
                    }
                    (opened.instance_id, opened.capabilities, endpoint.timeout,
                        endpoint.list_tools_timeout, endpoint.call_tool_timeout)
                }
                Launch::Stdio(launch) => {
                    let mut send_by = fence.deadline();
                    let mut initialize_timeout = launch.initialize_timeout;
                    let mut initialize_by = None;
                    let mut package = None;
                    let cwd = match &launch.package {
                        Some(source) => {
                            let default = Duration::from_secs_f64(DEFAULT_TIMEOUT_S);
                            let limit = initialize_timeout.unwrap_or(default);
                            if limit > Duration::from_secs_f64(MAX_TIMEOUT_S) {
                                return Err(Fault::InvalidConfig);
                            }
                            let deadline = Instant::now() + limit;
                            initialize_by = Some(deadline);
                            send_by = send_by.min(deadline);
                            // The package path needs `&mut Connected`. The
                            // bound device is still owned by this launch alone,
                            // so the mutable handle is taken by replacing the
                            // enum arm — never by cloning the inner Arc, which
                            // would leave two owners and no unique borrow.
                            let mut connected_arc = match device {
                                McpDevice::Bound(connected) => connected,
                                // A program package is only served by a Device
                                // that can copy it; a Local pipe cannot.
                                McpDevice::Local { .. } => return Err(Fault::Unsupported),
                            };
                            let connected = Arc::get_mut(&mut connected_arc)
                                .ok_or(Fault::InvalidResponse)?;
                            let cwd = source.prepare(authority, connected, deadline, fence).await?;
                            connected.refresh_mcp_clock(McpAdmission {
                                scope: &scope, send_by, current: &current,
                            }, &request_id()).await.map_err(|error| device_fault("mcp.open", error))?;
                            device = McpDevice::Bound(connected_arc);
                            initialize_timeout = Some(deadline.checked_duration_since(Instant::now())
                                .filter(|remaining| !remaining.is_zero())
                                .ok_or_else(|| before_send("mcp.open", "REQUEST_EXPIRED"))?);
                            // TL-34: the launch carries the package identity, never the archive hash.
                            package = Some(source.identity());
                            cwd
                        }
                        None => launch.cwd,
                    };
                    let expected_cwd = device.os().absolute(&cwd)
                        .ok_or_else(|| before_send("device_binding", "MCP_LOCATION_FAILED"))?;
                    let mut params = json!({
                        "root": device.asset_root(), "owner": bound.session_id,
                        "name": source.name, "cwd": cwd,
                        "command": launch.command, "env": launch.env,
                    });
                    if let Some(package) = package {
                        params["package"] = package;
                    }
                    if let Some(timeout) = initialize_timeout {
                        params["initialize_timeout_s"] = json!(timeout.as_secs_f64());
                    }
                    let opening = device.mcp_call(
                        &scope, &id, "mcp.open", params, Some(send_by), || current(),
                    );
                    let opened: StdioOpened = if let Some(deadline) = initialize_by {
                        tokio::time::timeout_at(deadline, opening).await
                            .map_err(|_| device_fault("mcp.open", DeviceError::unconfirmed("MCP_INITIALIZE_FAILED")))?
                    } else {
                        opening.await
                    }.map_err(|error| device_fault("mcp.open", error))?;
                    if device.os().absolute(&opened.resolved_cwd).as_deref() != Some(expected_cwd.as_str()) {
                        return Err(invalid_receipt());
                    }
                    (opened.instance_id, opened.capabilities, Duration::from_secs_f64(MAX_TIMEOUT_S),
                        Some(launch.list_tools_timeout), Some(launch.call_tool_timeout))
                }
            };
        if !super::identifier(&instance) {
            return Err(invalid_receipt());
        }
        Ok(Client {
            device: Arc::new(device),
            identity,
            instance,
            timeout,
            list_tools_timeout,
            call_tool_timeout,
            capabilities,
        })
    }

    pub(super) fn evidence(
        &self,
        config: &EffectiveConfig,
        source: &Source,
    ) -> Map<String, Value> {
        let launch_cwd = match &self.launch {
            Launch::Http(_) => None,
            Launch::Stdio(launch) => launch.package.is_none().then_some(&launch.cwd),
        };
        let workspace = super::current_workspace_id(config);
        let cwd = workspace
            .and_then(|id| config::workspace_in(&config.value, id).ok())
            .map(|(_, cwd)| cwd);
        let mut evidence = Map::from_iter([
            ("source_name".into(), json!(source.name)),
            ("transport".into(), json!(match source.transport {
                SourceTransport::Http => "http",
                SourceTransport::Stdio => "stdio",
            })),
            ("device_id".into(), json!(self.reference)),
            ("workspace_id".into(), json!(workspace)),
            ("workspace_cwd".into(), json!(cwd)),
            ("cwd".into(), json!(launch_cwd)),
            ("connection_identity".into(), json!(self.identity)),
        ]);
        if let Launch::Stdio(launch) = &self.launch
            && let Some(package) = &launch.package
        {
            // The approval freezes the declared package source as it was
            // authorized. The version is written in its effective form so an
            // omitted version and `v-default` name the same package (TL-34).
            evidence.insert("package".into(), package.declared());
        }
        evidence
    }
}

impl Client {
    pub(super) fn identity(&self) -> &ConnectionIdentity {
        &self.identity
    }

    pub(super) fn list_tools_deadline(&self) -> Result<Option<Instant>, Fault> {
        stage_deadline(self.list_tools_timeout)
    }

    pub(super) async fn rpc_fenced(
        &mut self,
        authority: Authority<'_>,
        fence: &DispatchFence<'_>,
        method: &str,
        params: Value,
        stage_deadline_at: Option<Instant>,
    ) -> Result<Map<String, Value>, Fault> {
        let stage_deadline_at = if method == "tools/call" {
            stage_deadline(self.call_tool_timeout)?
        } else {
            stage_deadline_at
        };
        let send_by = stage_deadline_at.map_or(fence.deadline(), |at| at.min(fence.deadline()));
        let scope = authority.scope();
        let current =
            || -> PortFuture<'_, Result<(), DeviceError>> { Box::pin(authority.check(fence)) };
        let admission = McpAdmission {
            scope: &scope,
            send_by,
            current: &current,
        };
        // An admission clock exists only for a transport that can outlive this
        // process: a plain HTTP Device or a reverse (WS) one. A Local pipe is
        // this process's own, so the caller's authority check is the whole gate.
        match Arc::get_mut(&mut self.device).ok_or(Fault::InvalidResponse)? {
            McpDevice::Bound(device) => Arc::get_mut(device)
                .ok_or(Fault::InvalidResponse)?
                .refresh_mcp_clock(admission, &request_id())
                .await
                .map_err(|error| device_fault("device_binding", error))?,
            McpDevice::Local { .. } => admission
                .check()
                .await
                .map_err(|error| device_fault("device_binding", error))?,
        }
        self.rpc(&scope, method, params, send_by, stage_deadline_at, || {
            admission.check()
        })
        .await
    }

    async fn rpc<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        method: &str,
        params: Value,
        send_by: Instant,
        stage_deadline_at: Option<Instant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Map<String, Value>, Fault> {
        if !self
            .capabilities
            .contains_key(method.split('/').next().unwrap_or_default())
        {
            return Err(Fault::Unsupported);
        }
        let id = request_id();
        let remaining = match stage_deadline_at {
            Some(at) => at
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or_else(|| before_send("mcp.send", "REQUEST_EXPIRED"))?,
            None => self.timeout,
        };
        let mut cancellation = Cancel {
            device: Arc::clone(&self.device),
            instance: self.instance.clone(),
            id: id.clone(),
            principal: scope.principal.clone(),
            session: scope.session_id.into(),
            agent: scope.agent_id.into(),
            sent: AtomicBool::new(false),
            done: false,
        };
        let body = json!({
            "instance_id": self.instance,
            "message": {"jsonrpc":"2.0", "id":id, "method":method, "params":params},
            "timeout_s": remaining.min(self.timeout).as_secs_f64(),
        });
        let reply: Result<Sent, _> = self
            .device
            .mcp_call(scope, &request_id(), "mcp.send", body, Some(send_by), || async {
                authorize().await?;
                cancellation.sent.store(true, Ordering::Release);
                Ok(())
            })
            .await;
        cancellation.done = true;
        let mut reply = reply
            .map_err(|error| device_fault("mcp.send", error))?
            .message;
        let invalid = || device_fault("mcp.send", DeviceError::invalid_receipt());
        if reply.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
            || reply.get("id").and_then(Value::as_str) != Some(&id)
        {
            return Err(invalid());
        }
        let reply = reply.as_object_mut().ok_or_else(invalid)?;
        match (reply.remove("result"), reply.remove("error")) {
            (Some(Value::Object(result)), None) => Ok(result),
            (None, Some(Value::Object(error)))
                if error.get("code").and_then(Value::as_i64).is_some()
                    && error.get("message").and_then(Value::as_str).is_some() =>
            {
                Err(Fault::RpcError)
            }
            _ => Err(invalid()),
        }
    }
}

/// The Device's receipt pairs the RPC. The result still has to satisfy the
/// calling MCP method before it can establish the outcome of that call.
pub(super) fn verify_call_result<T>(result: Result<T, Fault>) -> Result<T, Fault> {
    result.map_err(|fault| match fault {
        // A generic RPC error acknowledges the request but cannot establish
        // whether the tool already produced an external effect.
        Fault::InvalidResult | Fault::RpcError => {
            device_fault("mcp.send", DeviceError::unconfirmed(fault.code()))
        }
        _ => fault,
    })
}

// Dropping a Run future does not close the borrowed client or the Device pool.
// A notification to the same authenticated route can cancel only this alias.
struct Cancel {
    device: Arc<McpDevice>,
    instance: String,
    id: String,
    principal: DevicePrincipal,
    session: String,
    agent: String,
    sent: AtomicBool,
    done: bool,
}

impl Drop for Cancel {
    fn drop(&mut self) {
        if self.done || !self.sent.load(Ordering::Acquire) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let device = Arc::clone(&self.device);
        let instance = self.instance.clone();
        let id = self.id.clone();
        let principal = self.principal.clone();
        let session = self.session.clone();
        let agent = self.agent.clone();
        runtime.spawn(async move {
            let scope = Scope {
                principal: &principal,
                session_id: &session,
                agent_id: &agent,
            };
            let params = json!({"instance_id":instance, "timeout_s":1, "message":{
                "jsonrpc":"2.0", "method":"notifications/cancelled", "params":{"requestId":id},
            }});
            let deadline = Instant::now() + Duration::from_secs(2);
            let _ = timeout(
                Duration::from_secs(2),
                device.mcp_call::<Sent, _>(
                    &scope,
                    &request_id(),
                    "mcp.send",
                    params,
                    Some(deadline),
                    || std::future::ready(Ok(())),
                ),
            )
            .await;
        });
    }
}

pub(super) fn remember(
    bound: &BoundDeviceTools<'_>,
    call: &ToolCall,
    prepared: Prepared,
) -> Result<(), Fault> {
    let mut entries = bound.mcp_prepared.lock().expect("fixed MCP preparations");
    if entries.contains_key(&call.id) {
        return Err(Fault::Conflict);
    }
    entries.insert(call.id.clone(), prepared);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stdio_default_directory_follows_the_actual_target_not_its_reference() {
        struct Credential;
        impl crate::device_tools::OpenCredential for Credential {
            fn open(&self, _: &Value) -> Option<zeroize::Zeroizing<String>> {
                Some(zeroize::Zeroizing::new("fixture".into()))
            }
        }
        let mut config = EffectiveConfig {
            source_seq: std::num::NonZeroU64::MIN,
            value: json!({
                "devices": {"list": [
                    {"type":"local","id":"first","root":"/one"},
                    {"type":"local","id":"second","root":"/two"}
                ]},
                "workspaces": {"active":"main","list":[
                    {"id":"main","device":"first","path":"/active"},
                    {"id":"other","device":"second","path":"/inactive"}
                ]}
            }).as_object().unwrap().clone().into(),
        };
        assert_eq!(stdio_workspace_cwd(&config, "second", &Credential).as_deref(), Some("/active"));
        Arc::make_mut(&mut config.value).get_mut("devices").unwrap()["list"][1] = json!({
            "type":"ws","id":"second","endpoint":"dep_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "token":{"$secret":{}},"root":"/two"
        });
        assert_eq!(stdio_workspace_cwd(&config, "second", &Credential).as_deref(), Some("/inactive"));
    }

    #[test]
    fn fixed_failure_reports_explicit_device_and_mcp_error_reasons() {
        let offline = failure(&Fault::Device {
            phase: "device_binding",
            error: DeviceError::before_send("DEVICE_UNREACHABLE"),
        });
        assert_eq!(offline.code, Some("DEVICE_UNREACHABLE"));
        assert!(
            offline.reason.contains("unreachable") && offline.reason.contains("DEVICE_UNREACHABLE"),
            "{}",
            offline.reason
        );

        for (fault, expected_code, expected_fragment) in [
            (Fault::Unreachable, "mcp_unreachable", "unreachable"),
            (Fault::TimedOut, "mcp_timeout", "timed out"),
            (Fault::Unauthorized, "mcp_not_authorized", "authorization"),
            (Fault::Unsupported, "mcp_unsupported", "does not support"),
        ] {
            let result = failure(&fault);
            assert_eq!(result.code, Some(expected_code));
            assert!(
                result.reason.contains(expected_code) && result.reason.contains(expected_fragment),
                "{expected_code}: {}",
                result.reason
            );
        }
    }
}
