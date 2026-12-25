//! Model Bash (PM-13, PM-21, PM-23/24, DV-17/18, TL-17, BP-02).

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::Duration,
};

use anywhere_engine_core::{PortError, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{
        ApprovedTool, ApprovedToolAuthorization, DispatchFence, ToolAuthorization, ToolCompletion,
    },
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction, BashExecution, StoreError};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{
    BoundDeviceTools, DevicePrincipal, EntryType, Failure, OpenCredential,
    config::{self, Attitude, Decision, DeviceConfig, FileConfig, Permission, Presence},
    http::{Connected, DeviceError, Identity, identifier},
    local::{LocalDevice, LocalIdentity},
    local_scope::PathAccess,
    paths::{DeviceOs, FileLocator, Location, resolve_locator, sensitive_write, split_locator},
};
use crate::secrets::redaction::OutputRedactor;

mod output;
pub(super) mod remote;

pub(super) const NAME: &str = "Bash";
const TITLE: &str = "Run Command";
const MIN_BUDGET_MS: u64 = 1000;
const MAX_COMMAND_BYTES: usize = 64 * 1024;
const MAX_DESCRIPTION_BYTES: usize = 4096;
const V11_OPERATIONS: &str =
    include_str!("../../../../../device-protocol/contracts/device-operations.schema.json");

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct DeviceFacts<'a> {
    pub(super) stable_device_id: &'a str,
    pub(super) runtime_instance_id: &'a str,
    pub(super) root: &'a str,
    pub(super) sandbox: &'a str,
    pub(super) allow_unsandboxed: bool,
}

pub(super) struct Prepared {
    config: EffectiveConfig,
    args: Args,
    principal: DevicePrincipal,
    is_main: bool,
    device: TargetDevice,
    binding: Binding,
    request_id: String,
    execution_call_id: String,
    params: Value,
    max_output_bytes: usize,
    note: String,
    approval_id: Option<String>,
}

impl Prepared {
    pub(super) fn execution(&self) -> BashExecution {
        self.binding.execution(&self.params)
    }
}

#[cfg(test)]
impl Prepared {
    /// The sandbox policy this plan will send, for a test to read what was
    /// decided without executing.
    pub(super) fn policy(&self) -> Value {
        self.params["policy"].clone()
    }

    /// The working directory as the target Device's OS read it, and the Device
    /// id of the explicit `cwd` locator (`None` for the active workspace's own
    /// directory or an ordinary path). The `cwd` the model wrote stays the
    /// argument and is what the frozen action's `arguments` record; this is the
    /// resolved location kept beside it.
    pub(super) fn cwd(&self) -> (&str, Option<&str>) {
        (
            self.params["cwd"].as_str().unwrap_or_default(),
            match self.args.cwd.as_ref() {
                Some(RequestedCwd::Locator(found)) => Some(found.device.as_str()),
                Some(RequestedCwd::Plain(_)) | None => None,
            },
        )
    }
}

struct Binding {
    workspace: String,
    device_id: String,
    stable_device_id: String,
    runtime_instance_id: String,
    os: DeviceOs,
}

impl Binding {
    fn execution(&self, params: &Value) -> BashExecution {
        BashExecution {
            device_id: self.device_id.clone(),
            stable_device_id: self.stable_device_id.clone(),
            cwd: params["cwd"].as_str().expect("prepared Bash work directory").to_owned(),
            sandbox_paths: serde_json::from_value(params["policy"]["sandbox_paths"].clone())
                .expect("prepared Bash sandbox paths"),
        }
    }
}

/// The device's script environment (CF-28): the `exec.env` table of the Device this
/// command will run on, as its effective config declares it. Literal values are kept as
/// written; a sealed value is opened here, once, for the request that will carry it.
///
/// The Engine does not interpret the table. It reads it whole and refuses it whole when a
/// name or value is not a variable: which names collide with the Device's base or
/// interpreter environment is the Device's own fact, and the Device answers it (merged on
/// POSIX, refused on Windows) — nothing here filters, renames or drops a variable.
#[derive(Default, PartialEq, Eq)]
pub(super) struct ScriptEnvironment(BTreeMap<String, String>);

impl ScriptEnvironment {
    /// Step 1, before anything contacts the Device: read the table for `device_id` and
    /// refuse every name or value that is not a variable. A sealed value is opened here,
    /// once, for the request that will carry it. The error names the field, never a value.
    pub(in crate::device_tools) fn read(config: &EffectiveConfig, device_id: &str, secrets: &dyn OpenCredential) -> Result<Self, Failure> {
        let invalid = || Failure::new(
            "tool_config",
            "The Device script environment in the effective configuration is not a valid table of variables.",
        );
        let devices = config.value.get("devices");
        let list = devices.and_then(|devices| devices.get("list")).and_then(Value::as_array);
        let Some(device) = list.and_then(|list| {
            // `DeviceConfig::find_declared` already refused a duplicated id.
            list.iter().find(|device| device.get("id").and_then(Value::as_str) == Some(device_id))
        }) else {
            return Ok(Self::default());
        };
        match device.get("exec") {
            None | Some(Value::Null) => return Ok(Self::default()),
            Some(exec) => {
                if !exec.is_object() {
                    return Err(invalid());
                }
            }
        }
        let env = device["exec"].get("env").ok_or_else(invalid)?;
        if env.is_null() {
            return Ok(Self::default());
        }
        let entries = env.as_object().ok_or_else(invalid)?;
        let mut table = BTreeMap::new();
        for (name, value) in entries {
            let sealed = value.as_object().is_some_and(|fields| fields.len() == 1 && fields.contains_key("$secret"));
            let value = if sealed {
                // A value the deployment cannot open refuses the command: the process is
                // never started with the variable silently missing.
                secrets.open(value).ok_or_else(invalid)?.to_string()
            } else {
                value.as_str().ok_or_else(invalid)?.to_owned()
            };
            // `$enc` and `$secret` name envelopes, never variables: a string that merely
            // looks like one is still refused as a variable name (CF-28). The intake
            // (`secrets::tree`) refuses them when they *are* envelopes; this refuses the
            // other shape, so the two halves cannot disagree.
            if name.is_empty() || name == "$enc" || name == "$secret" || name.contains(['=', '\0']) || value.contains('\0') {
                return Err(invalid());
            }
            if table.insert(name.clone(), value).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self(table))
    }

    /// Step 2, once the Device has declared `windows`: there two names that differ only
    /// by ASCII case are one variable. Refuse the whole table; never drop one of them.
    pub(in crate::device_tools) fn admit_platform(&self, windows: bool) -> Result<(), Failure> {
        if windows {
            let mut folded = BTreeSet::new();
            for name in self.0.keys() {
                if !folded.insert(name.to_ascii_uppercase()) {
                    return Err(Failure::new(
                        "tool_config",
                        "The Device script environment in the effective configuration is not a valid table of variables.",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Whether there is anything to send. A Device whose config declares no script
    /// environment receives no `env` key at all.
    pub(in crate::device_tools) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(in crate::device_tools) fn to_value(&self) -> Value {
        Value::Object(self.0.iter().map(|(name, value)| (name.clone(), Value::String(value.clone()))).collect())
    }
}

struct Limits {
    default_ms: u64,
    maximum_ms: u64,
    output_bytes: usize,
}

fn limits() -> Option<&'static Limits> {
    static LIMITS: OnceLock<Option<Limits>> = OnceLock::new();
    LIMITS
        .get_or_init(|| {
            let contract: Value = serde_json::from_str(V11_OPERATIONS).ok()?;
            let default_ms = contract
                .pointer("/x-client-defaults/exec/timeout_ms")?
                .as_u64()?;
            let maximum_ms = contract
                .pointer("/$defs/exec_params/properties/timeout_ms/maximum")?
                .as_u64()?;
            let output_bytes = contract
                .pointer("/x-client-defaults/exec/max_output_bytes")?
                .as_u64()?
                .try_into()
                .ok()?;
            (MIN_BUDGET_MS..=maximum_ms)
                .contains(&default_ms)
                .then_some(Limits {
                    default_ms,
                    maximum_ms,
                    output_bytes,
                })
        })
        .as_ref()
}

/// The model declaration is fixed by the explicit `tools` list and the device
/// contract limits, never by the active workspace, its transport or what the
/// Device reports (DV-01, DV-02): those are checked when a call is prepared.
pub(super) fn declaration(config: &EffectiveConfig) -> Option<ResponsesTool> {
    enabled(config).then(declaration_shape).flatten()
}

/// TL-05/TL-37: the built-in tool selection decides. Malformed entries are a
/// config fault that withholds the tool rather than an inventory that guesses (TL-01).
fn enabled(config: &EffectiveConfig) -> bool {
    super::config::tool_selected(config, NAME).unwrap_or(false)
}

fn declaration_shape() -> Option<ResponsesTool> {
    let limits = limits()?;
    Some(ResponsesTool {
        custom_grammar: None,
        name: NAME.into(),
        side_effect: true,
        inbox_wait_only: false,
        title: Some(TITLE.into()),
        description: "Run a shell command on a Device. Use `cwd` to choose its starting directory. At the \
            foreground time budget the same process can continue in the background; its outcome then \
            arrives as a `background_process` inbox notice with a log path, so budget for the expected \
            duration and keep waiting to WaitMailbox instead of sleeping or re-running.".into(),
        parameters: json!({
            "type":"object", "required":["command"], "additionalProperties":false,
            "properties":{
                "intent":{"type":"string","description":"Short description to show before the command and on its background record."},
                "command":{"type":"string","minLength":1,"description":"Shell command to execute. Paths inside it are read by the target Device's Shell."},
                "cwd":{"type":"string","minLength":1,
                    "description":"Starting directory. Use a path on the active workspace's Device, or a Device locator `file://<device_id>/<absolute path>`. Relative paths and omissions use the active workspace's current directory."},
                "timeout_ms":{"type":"integer","minimum":MIN_BUDGET_MS,"maximum":limits.maximum_ms,
                    "default": limits.default_ms, "x-unit":"ms", "description":"Foreground waiting budget in milliseconds."},
                "sandbox_escape_reason":{"type":"string","default":"",
                    "description":"Explain why the command needs to run outside its configured writable directories."},
            },
        }),
    })
}

#[derive(PartialEq, Eq)]
struct Args {
    command: String,
    intent: String,
    escape: String,
    budget_ms: u64,
    /// The explicit working directory as written (device-locators.md). `None`
    /// keeps the active workspace's directory. A locator is split into its
    /// Device id here and its path read once the Device's OS is known; an
    /// ordinary path is kept as written for the active workspace's Device.
    cwd: Option<RequestedCwd>,
}

#[derive(PartialEq, Eq)]
enum RequestedCwd {
    /// Rule 1: an ordinary path on the active workspace's Device — relative to
    /// the workspace's directory, or absolute and handed over as it is.
    Plain(String),
    /// Rule 2/3: names a Device; the path is read by that Device's OS.
    Locator(FileLocator),
}

impl Args {
    fn parse(call: &ToolCall, limits: &Limits) -> Result<Self, String> {
        let invalid = || {
            "Bash requires a valid command and accepts intent, timeout_ms, sandbox_escape_reason and cwd. The command was not started.".to_owned()
        };
        if call.name != NAME
            || !identifier(&call.id)
            || !call.argument_error.is_empty()
            || call.arguments.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "command" | "intent" | "timeout_ms" | "sandbox_escape_reason" | "cwd"
                )
            })
        {
            return Err(invalid());
        }
        let text = |key, maximum| match call.arguments.get(key) {
            None => Ok(String::new()),
            Some(Arg::String(text)) if text.len() <= maximum && !text.contains('\0') => {
                Ok(text.clone())
            }
            _ => Err(invalid()),
        };
        let command = text("command", MAX_COMMAND_BYTES)?;
        if command.trim().is_empty() {
            return Err(invalid());
        }
        let budget = call.arguments.get("timeout_ms");
        let value = match budget {
            None => Some(limits.default_ms),
            Some(Arg::Integer(n)) => u64::try_from(*n).ok(),
            Some(Arg::Unsigned(n)) => Some(*n),
            _ => None,
        };
        let budget_ms = value.filter(|n| (MIN_BUDGET_MS..=limits.maximum_ms).contains(n)).ok_or_else(|| {
            let (provided, problem) = match budget {
                Some(Arg::Integer(n)) if *n < MIN_BUDGET_MS as i64 => (n.to_string(), " is below the minimum"),
                Some(Arg::Integer(n)) => (n.to_string(), " is above the maximum"),
                Some(Arg::Unsigned(n)) if *n < MIN_BUDGET_MS => (n.to_string(), " is below the minimum"),
                Some(Arg::Unsigned(n)) => (n.to_string(), " is above the maximum"),
                Some(Arg::Float(n)) => (n.to_string(), " must be an integer"),
                _ => (String::from("value"), " must be an integer"),
            };
            format!("timeout_ms {provided}{problem}. The inclusive range is {MIN_BUDGET_MS} to {} milliseconds. Omitting timeout_ms uses {} milliseconds. The command was not started.", limits.maximum_ms, limits.default_ms)
        })?;
        // A `cwd` is either an ordinary path or a locator. Rule 4: a `file:`
        // value that is not a well-formed locator is a parameter error, never
        // an ordinary path by another name. An ordinary path is kept as written
        // for the active workspace's Device (rule 1).
        let cwd = match call.arguments.get("cwd") {
            None => None,
            Some(Arg::String(text)) if !text.is_empty() && !text.contains('\0') => {
                Some(match split_locator(text) {
                    Location::Plain(path) => RequestedCwd::Plain(path),
                    Location::Invalid => return Err(invalid()),
                    Location::Locator(found) => RequestedCwd::Locator(found),
                })
            }
            Some(_) => return Err(invalid()),
        };
        Ok(Self {
            command,
            intent: text("intent", MAX_DESCRIPTION_BYTES)?,
            escape: text("sandbox_escape_reason", MAX_DESCRIPTION_BYTES)?,
            budget_ms,
            cwd,
        })
    }

    fn note(&self) -> String {
        let intent = self.intent.trim();
        if intent.is_empty() {
            self.command.chars().take(60).collect()
        } else {
            intent.chars().take(200).collect()
        }
    }
}

/// The directory a command starts in. The active workspace's directory is an
/// ordinary absolute path; an explicit `cwd` is a locator whose path is read
/// by the OS the target Device reports, so it is kept as written until then.
enum WorkingDirectory {
    /// The active workspace's own directory.
    Workspace(String),
    /// Rule 1: an ordinary path on the active workspace's Device, resolved
    /// against that workspace's directory exactly as any relative path is.
    Plain { path: String, base: String },
    /// Rule 3: a locator's path, read by the OS the target Device reports.
    Locator(FileLocator),
}

impl WorkingDirectory {
    /// The absolute directory as the target Device's OS reads it, or `None`
    /// when that OS refuses it.
    fn resolve(&self, os: DeviceOs) -> Option<String> {
        match self {
            Self::Workspace(cwd) => os.absolute(cwd),
            Self::Plain { path, base } => os.resolve(base, path),
            Self::Locator(locator) => resolve_locator(&locator.raw_path, os),
        }
    }
}

struct Target {
    workspace: String,
    device_id: String,
    cwd: WorkingDirectory,
    /// Every configured workspace root on this Device. The active workspace's
    /// historical cwd is kept separately in `cwd` and never contributes to
    /// this sandbox scope.
    workspace_roots: Vec<String>,
    declaration: DeviceConfig,
}

enum TargetDevice {
    Local(LocalDevice),
    Remote(Box<Connected>),
}

impl Target {
    /// `locator`: the Device an explicit `cwd` names. Rule 2 is decided here,
    /// from configuration alone and before anything contacts a Device: the id
    /// must be declared and referenced by a workspace. `cwd` is then the
    /// locator's path as written, read later by the OS the Device reports.
    /// `cwd`: the explicit working directory as the model wrote it. Rule 2 is
    /// decided here, from configuration alone and before anything contacts a
    /// Device: a locator's Device must be declared and referenced by a
    /// workspace. A plain `cwd` depends on the active workspace (rule 1) and
    /// fails here, before dispatch, when there is none; a locator does not.
    fn read_for(config: &EffectiveConfig, cwd: Option<&RequestedCwd>) -> Result<Self, Failure> {
        match super::config::tool_selected(config, NAME) {
            Err(()) => return Err(Failure::config()),
            Ok(false) => return Err(Failure::unregistered()),
            Ok(true) => (),
        }
        // A locator needs no active workspace (acceptance table). Everything
        // else does, and `active_workspace_binding` names the reason it is
        // missing (`NO_ACTIVE_WORKSPACE`) before anything is dispatched.
        let active = match cwd {
            Some(RequestedCwd::Locator(_)) => config::active_workspace_binding(&config.value).ok(),
            Some(RequestedCwd::Plain(_)) | None => Some(config::active_workspace_binding(&config.value)?),
        };
        let (workspace, device_id, base) = match &active {
            Some((workspace, device_id, cwd)) => {
                if !identifier(workspace) || !identifier(device_id) {
                    return Err(Failure::config());
                }
                (workspace.clone(), device_id.clone(), cwd.clone())
            }
            None => (String::new(), String::new(), String::new()),
        };
        let Some(cwd) = cwd else {
            let workspace_roots = config::workspace_roots(config, &device_id)?;
            let declaration = DeviceConfig::find_for_workspace(config, &device_id)?;
            return Ok(Self {
                workspace,
                device_id,
                cwd: WorkingDirectory::Workspace(base),
                workspace_roots,
                declaration,
            });
        };
        match cwd {
            RequestedCwd::Plain(path) => {
                let workspace_roots = config::workspace_roots(config, &device_id)?;
                let declaration = DeviceConfig::find_for_workspace(config, &device_id)?;
                Ok(Self {
                    workspace,
                    device_id,
                    cwd: WorkingDirectory::Plain { path: path.clone(), base },
                    workspace_roots,
                    declaration,
                })
            }
            RequestedCwd::Locator(locator) => {
                let workspace_roots = config::workspace_roots(config, &locator.device)?;
                let file = FileConfig::for_locator(config, &locator.device)?;
                // A background registration locates its Device through its
                // workspace column (BP-01), so it must carry one that
                // references the locator's Device — not the active workspace,
                // which may point elsewhere and would misroute every later
                // read, stop and waiter.
                let workspace = config::workspace_locating_device(&config.value, &locator.device)?;
                Ok(Self {
                    workspace,
                    device_id: locator.device.clone(),
                    cwd: WorkingDirectory::Locator(locator.clone()),
                    workspace_roots,
                    declaration: file.device,
                })
            }
        }
    }

    fn local(
        &self,
        tools: &super::DeviceTools,
        scope: &super::http::Scope<'_>,
    ) -> Result<LocalDevice, Failure> {
        let DeviceConfig::Local { root, .. } = &self.declaration else {
            return Err(Failure::config());
        };
        // A Bash call is one Run's call: the binding carries that Run's own
        // identity, taken from the same scope the remote path authenticates
        // with. There is no fallback and no shared default.
        let device = tools.bind_local(root, &LocalIdentity::for_run(scope))?;
        if self.cwd.resolve(device.os()).is_none() {
            return Err(Failure::device_binding(
                "INVALID_ARGUMENT",
                "The working directory is invalid for the Local Device.",
            ));
        }
        Ok(device)
    }

    async fn remote(
        &self,
        bound: &BoundDeviceTools<'_>,
        scope: &super::http::Scope<'_>,
        probe: &str,
        approved: Option<&Identity>,
    ) -> Result<Connected, Failure> {
        let device = match &self.declaration {
            DeviceConfig::Http(declaration) => {
                bound
                    .tools
                    .http
                    .connect(declaration, scope, probe, approved, || {
                        bound.secrets.open(&declaration.token)
                    })
                    .await?
            }
            DeviceConfig::Ws(declaration) => {
                let route = bound.tools.reverse_client(&declaration.endpoint)?;
                bound
                    .tools
                    .http
                    .connect_reverse(route, declaration, scope, probe, approved, || {
                        bound.secrets.open(&declaration.token)
                    })
                    .await?
            }
            DeviceConfig::Local { .. } => return Err(Failure::config()),
        };
        remote::capabilities(&device)?;
        if self.cwd.resolve(device.os()).is_none() {
            return Err(Failure::config());
        }
        Ok(device)
    }
}

impl TargetDevice {
    fn facts(&self) -> Result<DeviceFacts<'_>, Failure> {
        match self {
            Self::Local(device) => device.bash_facts().ok_or(Failure {
                code: Some("DEVICE_UNSUPPORTED"),
                ..Failure::new(
                    "device_binding",
                    "Shell and background commands are unavailable on this device.",
                )
            }),
            Self::Remote(device) => {
                let shell = remote::capabilities(device)?;
                let (stable_device_id, runtime_instance_id) = device.process_identity();
                Ok(DeviceFacts {
                    stable_device_id,
                    runtime_instance_id,
                    root: device.asset_root(),
                    sandbox: shell.sandbox(),
                    allow_unsandboxed: false,
                })
            }
        }
    }
}

pub(super) async fn prepare(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
) -> Result<ToolAuthorization, PortError> {
    let Some(limits) = limits() else {
        return Ok(Failure::config().denied());
    };
    let args = match Args::parse(call, limits) {
        Ok(args) => args,
        Err(reason) => return Ok(ToolAuthorization::InvalidParams { reason }),
    };
    Ok(plan(bound, config, call, args, limits)
        .await
        .unwrap_or_else(denied))
}

pub(super) async fn revalidate(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
) -> ApprovedToolAuthorization {
    let restore = async {
        let limits = limits().ok_or_else(Failure::config)?;
        let args = Args::parse(call, limits).map_err(|_| Failure::arguments())?;
        restore_execution(bound, config, call, args, limits, approval).await
    };
    match restore.await {
        Ok(()) => ApprovedToolAuthorization::Allow,
        Err(error) => ApprovedToolAuthorization::Deny {
            basis: error.denial_basis(),
            reason: error.reason.into(),
        },
    }
}

async fn restore_execution(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    args: Args,
    limits: &Limits,
    approval: &ApprovedTool<'_>,
) -> Result<(), Failure> {
    let action = approval.action;
    if action.name != NAME
        || action.arguments != bash_arguments(call)?
        || action.resolved_file.is_some()
        || action.mcp_execution.is_some()
    {
        return Err(invalid_approval());
    }
    let (device_id, frozen_cwd) = match (&action.bash_execution, &action.resolved_paths) {
        (Some(execution), None) => (execution.device_id.as_str(), execution.cwd.as_str()),
        (None, Some(paths)) if paths.len() == 3 => (
            paths.get("device_id").and_then(Value::as_str).ok_or_else(invalid_approval)?,
            paths.get("cwd").and_then(Value::as_str).ok_or_else(invalid_approval)?,
        ),
        _ => return Err(invalid_approval()),
    };
    let evidence = action.device_directories.as_ref()
        .filter(|facts| facts.len() == 1)
        .and_then(|facts| facts.get(device_id))
        .ok_or_else(invalid_approval)?;
    let (workspace, stable_device_id, policy) = if let Some(execution) = &action.bash_execution {
        let policy = match &execution.sandbox_paths {
            Some(paths) => json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":paths}),
            None => json!({"apply_sandbox":false,"outside_sandbox":false}),
        };
        (evidence.get("workspace"), execution.stable_device_id.as_str(), policy)
    } else {
        // Older approvals froze the full Device policy alongside the resolved location.
        // Reuse that policy verbatim, including any deny lists on an approved escape.
        let policy = evidence.get("policy").filter(|policy| valid_legacy_policy(policy))
            .ok_or_else(invalid_approval)?;
        if action.title != args.note()
            || (policy["outside_sandbox"] == true && args.escape.trim().is_empty())
        {
            return Err(invalid_approval());
        }
        (
            action.resolved_paths.as_ref().and_then(|paths| paths.get("workspace")),
            evidence["stable_device_id"].as_str().ok_or_else(invalid_approval)?,
            policy.clone(),
        )
    };
    let target = Target {
        workspace: workspace.and_then(Value::as_str).ok_or_else(invalid_approval)?.to_owned(),
        device_id: device_id.to_owned(),
        cwd: WorkingDirectory::Workspace(frozen_cwd.to_owned()),
        workspace_roots: Vec::new(),
        declaration: DeviceConfig::find(config, device_id)?,
    };
    // CF-28: the approval froze the Device, the directory and the sandbox paths, never
    // the variables (a table may hold secrets, and an approval is a durable fact). The
    // table is read again here, from the config in force when the approved command runs.
    let env = ScriptEnvironment::read(config, &target.device_id, bound.secrets)?;
    let principal = bound.principal(config).await?;
    if super::approval::principal(bound, approval).as_ref() != Some(&principal) {
        return Err(invalid_approval());
    }
    let scope = bound.scope(&principal);
    let mut device = match &target.declaration {
        DeviceConfig::Local { .. } if evidence["producer"] == "local_bash" => {
            TargetDevice::Local(target.local(bound.tools, &scope)?)
        }
        DeviceConfig::Http(_) | DeviceConfig::Ws(_) if evidence["producer"] == "remote_bash" => {
            let identity = remote_identity(approval, &target.device_id)?;
            let device = target.remote(bound, &scope,
                &bound.request_id(config, call, "bash-capabilities"), Some(&identity)).await?;
            TargetDevice::Remote(Box::new(device))
        }
        _ => return Err(invalid_approval()),
    };
    // CF-28, step 2: the platform rule of the Device the approved command will run on.
    env.admit_platform(binding_os_is_windows(&device))?;
    let cwd_request = bound.request_id(config, call, "bash-cwd");
    let cwd = match &device {
        TargetDevice::Local(device) => device.stat(&cwd_request, frozen_cwd, PathAccess::Read).await,
        TargetDevice::Remote(device) => device.stat(&scope, &cwd_request, frozen_cwd).await,
    }.map_err(Failure::discovery)?;
    if !cwd.exists || cwd.kind != Some(EntryType::Dir) || cwd.resolved_path != frozen_cwd {
        return Err(invalid_approval());
    }
    let bounded = policy["apply_sandbox"] == true && policy["outside_sandbox"] == false;
    if bounded {
        let request = bound.request_id(config, call, "bash-sandbox-capabilities");
        match &mut device {
            TargetDevice::Local(device) => device.read_sandbox(&request, true).await,
            TargetDevice::Remote(device) => device.refresh_sandbox(&scope, &request).await,
        }.map_err(Failure::discovery)?;
    }
    let facts = device.facts()?;
    if facts.stable_device_id != stable_device_id
        || evidence["root"] != facts.root
        || (matches!(device, TargetDevice::Local(_)) && !bounded && !facts.allow_unsandboxed)
    {
        return Err(invalid_approval());
    }
    if action.bash_execution.is_none() {
        let mut verified = device_evidence(facts, &device)?;
        verified["policy"] = policy.clone();
        if evidence != &verified {
            return Err(invalid_approval());
        }
    }
    let binding = Binding {
        workspace: target.workspace,
        device_id: target.device_id,
        stable_device_id: facts.stable_device_id.into(),
        runtime_instance_id: facts.runtime_instance_id.into(),
        os: match &device {
            TargetDevice::Local(device) => device.os(),
            TargetDevice::Remote(device) => device.os(),
        },
    };
    let note = args.note();
    let params = command_params(facts.root, frozen_cwd, &args, limits, policy, &env, &note);
    let is_main = bound.agent_role.get().copied().ok_or_else(Failure::authority)?;
    let request_id = bound.request_id(config, call, "execute");
    stash(bound, config, call, args, principal, is_main, device, binding, params,
        request_id, note, limits, Some(approval.block_id.to_owned()), Map::new())?;
    Ok(())
}

fn valid_legacy_policy(policy: &Value) -> bool {
    let Some(policy) = policy.as_object() else { return false };
    match (
        policy.get("apply_sandbox").and_then(Value::as_bool),
        policy.get("outside_sandbox").and_then(Value::as_bool),
    ) {
        (Some(false), Some(false)) => policy.len() == 2,
        (Some(true), Some(_)) if policy.len() == 3 => policy
            .get("sandbox_paths")
            .and_then(Value::as_object)
            .is_some_and(|paths| paths.iter().all(|(key, paths)| {
                matches!(key.as_str(), "writable" | "read_denied" | "write_denied")
                    && paths.as_array().is_some_and(|paths| paths.iter().all(Value::is_string))
            })),
        _ => false,
    }
}

/// `env` is present only when the Device's config declares a script environment
/// (CF-28): a Device must be able to tell "no table" from "an empty one".
fn command_params(
    root: &str,
    cwd: &str,
    args: &Args,
    limits: &Limits,
    policy: Value,
    env: &ScriptEnvironment,
    note: &str,
) -> Value {
    let mut params = json!({"root":root,"cwd":cwd,"command":args.command,
        "timeout_ms":args.budget_ms,"max_output_bytes":limits.output_bytes,"background_on_budget":true,
        "policy":policy,"note":note});
    if !env.is_empty() {
        params["env"] = env.to_value();
    }
    params
}

/// Whether the target Device declared Windows: there two names that differ only by
/// case are the same variable (CF-28). Read from the binding, never from the
/// config's `os` string or from the host the Engine runs on (DV-02).
fn binding_os_is_windows(device: &TargetDevice) -> bool {
    match device {
        TargetDevice::Local(device) => device.os() == DeviceOs::Windows,
        TargetDevice::Remote(device) => device.os() == DeviceOs::Windows,
    }
}

fn invalid_approval() -> Failure {
    Failure::new(
        "approval_device_facts",
        "The approved Bash action no longer matches the verified Device and sandbox.",
    )
}

fn denied(failure: Failure) -> ToolAuthorization {
    let mut basis = failure.denial_basis();
    if failure.source == "redline" {
        basis.insert("redline".into(), json!(true));
    }
    ToolAuthorization::Deny {
        basis,
        reason: failure.reason.into(),
    }
}

async fn plan(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    args: Args,
    limits: &Limits,
) -> Result<ToolAuthorization, Failure> {
    let is_main = bound
        .agent_role
        .get()
        .copied()
        .ok_or_else(Failure::authority)?;
    let target = Target::read_for(config, args.cwd.as_ref())?;
    // CF-28, step 1: an invalid table is refused from configuration alone, before any
    // Device is connected or asked for anything.
    let env = ScriptEnvironment::read(config, &target.device_id, bound.secrets)?;
    let permission = Permission::from_effective(config)?;
    let role = if is_main { "main" } else { "subagent" };
    let rule = strongest_rule(&permission, role, &args.command);
    if let Some((index, Decision::Deny)) = rule {
        return Err(rule_failure(
            index,
            "A permission rule denies this Bash call.",
        ));
    }
    let principal = bound.principal(config).await?;
    let scope = bound.scope(&principal);
    let mut device = if matches!(target.declaration, DeviceConfig::Local { .. }) {
        TargetDevice::Local(target.local(bound.tools, &scope)?)
    } else {
        let connected = target
            .remote(
                bound,
                &scope,
                &bound.request_id(config, call, "bash-capabilities"),
                None,
            )
            .await?;
        TargetDevice::Remote(Box::new(connected))
    };
    env.admit_platform(binding_os_is_windows(&device))?;
    if matches!(device, TargetDevice::Local(_)) {
        // Refuse an unavailable command binding before doing the cwd stat.
        device.facts()?;
    }
    let cwd_request = bound.request_id(config, call, "bash-cwd");
    // Rule 3: an explicit `cwd` is read by the OS the Device reports. The
    // ordinary working directory is the active workspace's own absolute path.
    let os = match &device {
        TargetDevice::Local(device) => device.os(),
        TargetDevice::Remote(device) => device.os(),
    };
    let requested_cwd = target
        .cwd
        .resolve(os)
        .ok_or_else(Failure::arguments)?;
    let cwd = match &device {
        TargetDevice::Local(device) => {
            device
                .stat(&cwd_request, &requested_cwd, PathAccess::Read)
                .await
        }
        TargetDevice::Remote(device) => device.stat(&scope, &cwd_request, &requested_cwd).await,
    }
    .map_err(Failure::discovery)?;
    if !cwd.exists || cwd.kind != Some(EntryType::Dir) {
        return Err(Failure {
            code: Some("NOT_A_DIRECTORY"),
            ..Failure::new(
                "device_binding",
                "The working directory is unavailable as a Device directory.",
            )
        });
    }
    let cwd = cwd.resolved_path;
    // `{workspace}` expands to every declared root on the selected Device.
    // The active workspace's historical cwd only determines the default start
    // directory and never enters this policy.
    let workspace = target.workspace_roots.as_slice();
    match command_safety(&args.command, &cwd, os, 0) {
        Safety::Dangerous => {
            return Err(Failure::new(
                "command",
                "Bash refuses this dangerous command.",
            ));
        }
        Safety::Redline => return Err(Failure::new("redline", permission.disposition(true))),
        Safety::Ordinary => (),
    }
    let paths = permission.paths_for(&target.device_id);
    let escape = !args.escape.trim().is_empty();
    let potential_boundary = !paths.write.allow.iter().any(|path| path == "*")
        || !paths.write.deny.is_empty() || !paths.read.deny.is_empty();
    let (policy, policy_decision) = match &mut device {
        TargetDevice::Local(device) => {
            if os == DeviceOs::Windows && potential_boundary {
                device.read_sandbox(&bound.request_id(config, call, "bash-sandbox-capabilities"), !escape)
                    .await.map_err(Failure::discovery)?;
            }
            let facts = device.bash_facts().ok_or_else(|| Failure::device_binding(
                "DEVICE_UNSUPPORTED", "Shell and background commands are unavailable on this device."))?;
            if os == DeviceOs::Windows {
                let reads_unrestricted = device.sandbox_features().is_some_and(|features| features["read_deny"] == false);
                windows_policy(paths, &device.directories(), workspace, escape, facts.allow_unsandboxed, reads_unrestricted)?
            } else {
                shell_policy(paths, facts, os, workspace, escape)?
            }
        }
        TargetDevice::Remote(device) => {
            if os == DeviceOs::Windows {
                if potential_boundary && !escape {
                    device.refresh_sandbox(&scope, &bound.request_id(config, call, "bash-sandbox-capabilities"))
                        .await.map_err(Failure::discovery)?;
                }
                windows_policy(paths, &device.directories, workspace, escape, true,
                    remote::capabilities(device)?.windows_write_only())?
            } else {
                let (policy, decision) = remote::policy(device, paths, workspace, escape)?;
                if decision == "sandbox_inside" {
                    device.refresh_sandbox(&scope, &bound.request_id(config, call, "bash-sandbox-capabilities"))
                        .await.map_err(Failure::discovery)?;
                }
                (policy, decision)
            }
        }
    };
    let facts = device.facts()?;
    // PM-23 / DV-12: once a non-empty escape reason is honoured, this one command leaves the
    // sandbox, so it carries *no* sandbox policy — whatever the Device reports for a sandbox and
    // whoever released it (a rule, the attitude, an approval or a hook). The session's read/write
    // denies are not sandbox input for it: a Device that could not enforce them (Windows has no
    // command read isolation) is not asked to, and the Device runs under its own host authority.
    // The decision type is kept above in `policy_decision` and in the record (`sandbox_escape`,
    // `escalated`); the wire flags are never read back to learn whether an escape was approved.
    let policy = if policy_decision == "sandbox_escape" {
        json!({"apply_sandbox": false, "outside_sandbox": false})
    } else {
        policy
    };
    // PM-24: an escape the policy did not allow is a decision, not a refusal. A rule that allows or
    // asks already settled it, and `proceed` is the attitude that accepts the escape as asked; anything
    // else is put to whoever the presence names — the reviewer, a human, or (nobody present) the
    // refusal — on the frozen action, with the model's own escape reason shown (SV-12 `escalated`).
    let escape_gate = policy_decision == "sandbox_escape"
        && !matches!(rule, Some((_, Decision::Allow | Decision::Ask)))
        && !matches!(permission.attitude, Attitude::Proceed);
    let binding = Binding {
        workspace: target.workspace,
        device_id: target.device_id,
        stable_device_id: facts.stable_device_id.into(),
        runtime_instance_id: facts.runtime_instance_id.into(),
        os: match &device {
            TargetDevice::Local(device) => device.os(),
            TargetDevice::Remote(device) => device.os(),
        },
    };
    let mut basis = Map::from_iter([
        ("source".into(), json!("command")),
        ("decision".into(), json!("allowed")),
        ("code".into(), json!(policy_decision)),
        ("workspace".into(), json!(binding.workspace)),
        ("device_id".into(), json!(binding.device_id)),
        ("local_device_id".into(), json!(binding.stable_device_id)),
        (
            "runtime_instance_id".into(),
            json!(binding.runtime_instance_id),
        ),
        ("sandbox".into(), json!(facts.sandbox)),
    ]);
    let windows_features = match &device {
        TargetDevice::Local(device) => device.sandbox_features().cloned(),
        TargetDevice::Remote(device) => remote::capabilities(device)?.windows_features(),
    };
    if let Some(features) = windows_features {
        basis.insert("sandbox_features".into(), features);
    }
    if let Some((index, Decision::Allow)) = rule {
        basis.insert("rule_index".into(), json!(index));
    }
    let note = args.note();
    let params = command_params(facts.root, &cwd, &args, limits, policy, &env, &note);
    if escape_gate {
        let action = freeze_action(call, &binding, facts, &device, &params, &note)?;
        let judged = ask(config, &permission, None, false, &args.escape, action);
        let request_id = bound.request_id(config, call, "execute");
        return bound.settle_approval(config, call, judged, |hook| {
            let mut released = basis;
            for (key, value) in hook {
                released.entry(key).or_insert(value);
            }
            stash(bound, config, call, args, principal, is_main, device, binding, params,
                request_id, note, limits, None, released)
        }).await;
    }
    if let Some((index, Decision::Ask)) = rule {
        let action = freeze_action(call, &binding, facts, &device, &params, &note)?;
        let judged = ask(config, &permission, Some(index), policy_decision == "sandbox_inside", "", action);
        let request_id = bound.request_id(config, call, "execute");
        return bound.settle_approval(config, call, judged, |hook| {
            let mut released = basis;
            for (key, value) in hook {
                released.entry(key).or_insert(value);
            }
            stash(bound, config, call, args, principal, is_main, device, binding, params,
                request_id, note, limits, None, released)
        }).await;
    }
    let request_id = bound.request_id(config, call, "execute");
    stash(bound, config, call, args, principal, is_main, device, binding, params, request_id,
        note, limits, None, basis)
}

/// The allow path of Bash: record the checked command and state why it may run.
/// Shared by the judged allow and a hook's `allow` (HK-05), so a released command
/// runs exactly like an allowed one and no approval opens.
#[allow(clippy::too_many_arguments)]
fn stash(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    args: Args,
    principal: DevicePrincipal,
    is_main: bool,
    device: TargetDevice,
    binding: Binding,
    params: Value,
    request_id: String,
    note: String,
    limits: &Limits,
    approval_id: Option<String>,
    basis: Map<String, Value>,
) -> Result<ToolAuthorization, Failure> {
    let prepared = Prepared {
        config: config.clone(),
        args,
        principal,
        is_main,
        device,
        binding,
        params,
        request_id,
        execution_call_id: call.id.clone(),
        max_output_bytes: limits.output_bytes,
        note,
        approval_id,
    };
    let mut stored = bound.bash_prepared.lock().map_err(|_| Failure::config())?;
    match stored.entry(call.id.clone()) {
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(prepared);
        }
        std::collections::hash_map::Entry::Occupied(_) => return Err(Failure::arguments()),
    }
    Ok(ToolAuthorization::Allow { basis })
}

fn remote_identity(approval: &ApprovedTool<'_>, device_id: &str) -> Result<Identity, Failure> {
    let device = approval
        .action
        .device_directories
        .as_ref()
        .filter(|facts| facts.len() == 1)
        .and_then(|facts| facts.get(device_id))
        .ok_or_else(invalid_approval)?;
    device
        .get("identity")
        .and_then(|value| Identity::deserialize(value).ok())
        .ok_or_else(invalid_approval)
}

fn device_evidence(facts: DeviceFacts<'_>, device: &TargetDevice) -> Result<Value, Failure> {
    let mut evidence = json!({
        "producer": "local_bash", "stable_device_id": facts.stable_device_id,
        "runtime_instance_id": facts.runtime_instance_id, "sandbox": facts.sandbox,
        "root": facts.root,
    });
    if let TargetDevice::Local(device) = device
        && let Some(features) = device.sandbox_features()
    {
        evidence["sandbox_features"] = features.clone();
    }
    if let TargetDevice::Remote(device) = device {
        evidence["producer"] = json!("remote_bash");
        evidence["identity"] = json!(device.identity());
        evidence["shell_claims"] = json!(remote::capabilities(device)?);
        evidence["directories"] = json!(device.directories);
    }
    Ok(evidence)
}

fn freeze_action(
    call: &ToolCall,
    binding: &Binding,
    facts: DeviceFacts<'_>,
    device: &TargetDevice,
    params: &Value,
    note: &str,
) -> Result<ApprovedAction, Failure> {
    let arguments = bash_arguments(call)?;
    let mut evidence = device_evidence(facts, device)?;
    evidence["workspace"] = json!(binding.workspace);
    Ok(ApprovedAction {
        name: NAME.into(),
        title: note.into(),
        arguments,
        resolved_paths: None,
        resolved_file: None,
        bash_execution: Some(binding.execution(params)),
        device_directories: Some(Map::from_iter([(binding.device_id.clone(), evidence)])),
        mcp_execution: None,
    })
}

fn bash_arguments(call: &ToolCall) -> Result<Map<String, Value>, Failure> {
    call
        .arguments
        .iter()
        .map(|(key, value)| {
            let value = match value {
                Arg::String(value) => json!(value),
                Arg::Integer(value) => json!(value),
                Arg::Unsigned(value) => json!(value),
                _ => return Err(Failure::arguments()),
            };
            Ok((key.clone(), value))
        })
        .collect()
}

/// The judgement of a call that needs a decision before it runs: `index` is the rule that asked, or
/// `None` when no rule did and the call asks because it leaves the sandbox (PM-24: an escape the
/// policy did not allow is put to a human, with the model's own `escape` reason shown).
#[allow(clippy::too_many_arguments)]
fn ask(
    config: &EffectiveConfig,
    permission: &Permission,
    index: Option<usize>,
    in_sandbox: bool,
    escape: &str,
    action: ApprovedAction,
) -> Result<ToolAuthorization, Failure> {
    let (reviewer, timeout, disposition) = match (permission.presence, permission.attitude) {
        (_, Attitude::AiReview) => {
            let timeout = config
                .value
                .get("permission")
                .and_then(|permission| permission.pointer("/reviewer/timeout_s"))
                .and_then(Value::as_f64)
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                .filter(|timeout| !timeout.is_zero())
                .ok_or_else(|| {
                    Failure::new("permission", "The AI reviewer has no valid deadline.")
                })?;
            (ApprovalReviewer::Ai, timeout, "ai_review")
        }
        (Presence::Attended, Attitude::Cautious | Attitude::Proceed) => {
            (ApprovalReviewer::User, Duration::from_secs(600), "ask")
        }
        _ => return match index {
            Some(index) => Err(rule_failure(index, permission.disposition(false))),
            None => Err(Failure::new("command", permission.disposition(false))),
        },
    };
    let basis = match index {
        Some(index) => {
            let reason = config
                .value
                .get("permission")
                .and_then(|permission| permission.get("rules"))
                .and_then(|rules| rules.get(index))
                .and_then(|rule| rule.get("reason"))
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
                .unwrap_or("A permission rule requires approval of this Bash call.");
            Map::from_iter([
                ("source".into(), json!("rule")),
                ("decision".into(), json!("ask")),
                ("verdict".into(), json!("ask")),
                ("disposition".into(), json!(disposition)),
                ("rule_index".into(), json!(index)),
                ("reason".into(), json!(reason)),
                ("in_sandbox".into(), json!(in_sandbox)),
            ])
        }
        // The sandbox escape is its own decision, heavier than a rule: the question says so (SV-12
        // `escalated`), and the reason carries the model's own account of why it must leave the sandbox.
        None => {
            let escape = escape.trim();
            let reason = if escape.is_empty() {
                "requesting to run outside the sandbox".to_owned()
            } else {
                format!("requesting to run outside the sandbox: {}", escape.chars().take(200).collect::<String>())
            };
            Map::from_iter([
                ("source".into(), json!("command")),
                ("code".into(), json!("sandbox_escape")),
                ("decision".into(), json!("ask")),
                // Every `Ask` basis carries `verdict` next to `decision`: the AI review anchor reads `verdict` to
                // confirm the approval is reviewable, and a basis without it is rejected as unverifiable history
                // ("无法验证原审批历史") — the one shape an escalated command must never fail on.
                ("verdict".into(), json!("ask")),
                ("disposition".into(), json!(disposition)),
                ("reason".into(), json!(reason)),
                ("in_sandbox".into(), json!(false)),
                ("escalated".into(), json!(true)),
            ])
        }
    };
    Ok(ToolAuthorization::Ask {
        action,
        basis,
        reviewer,
        timeout,
    })
}

fn strongest_rule(permission: &Permission, role: &str, text: &str) -> Option<(usize, Decision)> {
    permission
        .rules
        .iter()
        .enumerate()
        .filter_map(|(index, rule)| {
            let matches = rule.matches.as_ref().is_none_or(|matches| {
                matches
                    .iter()
                    .all(|(key, expected)| key == "command_contains" && text.contains(expected))
            });
            ((rule.tools == "*" || rule.tools == NAME)
                && rule
                    .agents
                    .as_deref()
                    .is_none_or(|agent| agent == "*" || agent == role)
                && matches)
                .then_some((index, rule.decision))
        })
        .max_by_key(|(_, decision)| *decision)
}

fn rule_failure(index: usize, reason: &'static str) -> Failure {
    Failure {
        rule_index: Some(index),
        ..Failure::new("rule", reason)
    }
}

// Use only producer facts for placeholder expansion and the read-deny downgrade.
fn windows_policy(
    paths: &config::Paths,
    places: &std::collections::BTreeMap<String, String>,
    workspace: &[String],
    escape: bool,
    allow_unsandboxed: bool,
    reads_unrestricted: bool,
) -> Result<(Value, &'static str), Failure> {
    let os = DeviceOs::Windows;
    let wildcard = paths.write.allow.iter().any(|path| path == "*");
    let bounded = !wildcard || !paths.write.deny.is_empty() || (!reads_unrestricted && !paths.read.deny.is_empty());
    if !bounded || escape {
        if !allow_unsandboxed {
            return Err(Failure::new("device_binding", "The Local host denies unsandboxed Shell execution."));
        }
        return Ok((json!({"apply_sandbox":false,"outside_sandbox":false}),
            if bounded { "sandbox_escape" } else { "no_boundary" }));
    }
    let writable = if wildcard && !paths.write.deny.is_empty() {
        // The Windows launcher will refuse the non-empty write exclusion,
        // before looking at any allowed directory or starting the command.
        Vec::new()
    } else if wildcard {
        vec!["*".to_owned()]
    } else {
        if paths.write.allow.iter().any(|path| path.split(['/', '\\']).any(|part| matches!(part, "." | ".."))) {
            return Err(Failure::new("command", "Windows sandbox write roots cannot contain dot components."));
        }
        remote::concrete_paths(&paths.write.allow, os, places, workspace, false)?
    };
    let write_denied = remote::concrete_paths(&paths.write.deny, os, places, workspace, true)?;
    let read_denied = if reads_unrestricted { Vec::new() } else {
        remote::concrete_paths(&paths.read.deny, os, places, workspace, true)?
    };
    Ok((json!({
        "apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"writable":writable,"write_denied":write_denied,"read_denied":read_denied},
    }), "sandbox_inside"))
}

fn shell_policy(
    paths: &config::Paths,
    facts: DeviceFacts<'_>,
    os: DeviceOs,
    // Every configured workspace root on the selected Device. The active
    // workspace's historical cwd is deliberately not included here.
    workspace_roots: &[String],
    escape: bool,
) -> Result<(Value, &'static str), Failure> {
    let wildcard = paths.write.allow.iter().any(|root| root == "*");
    let bounded = !wildcard || !paths.write.deny.is_empty() || !paths.read.deny.is_empty();
    if !bounded {
        if !facts.allow_unsandboxed {
            return Err(Failure::new(
                "device_binding",
                "The Local host denies unsandboxed Shell execution.",
            ));
        }
        return Ok((
            json!({"apply_sandbox": false, "outside_sandbox": false}),
            "no_boundary",
        ));
    }
    // PM-23 / DV-09: whether this bounded policy can be executed is the Device's to say, exactly as
    // it is over HTTP. The Engine does not read the Device's `sandbox` claim to refuse first — a Local
    // Device may have a Shell and no sandbox mechanism, and it is then the Device that refuses the
    // bounded request before anything is spawned (DEVICE_UNSUPPORTED, known not executed). The host's
    // own authority below is a different boundary and is not a sandbox-capability judgement.
    if escape && !facts.allow_unsandboxed {
        return Err(Failure::new(
            "device_binding",
            "The Local host denies leaving the Shell writable boundary.",
        ));
    }
    let writable = if escape {
        Vec::new()
    } else if wildcard {
        // An all-paths grant with a deny list is sent as it is over HTTP. The Device decides it:
        // a restricted command cannot be granted the host root for writing, and the Device says so
        // itself (PERMISSION_DENIED) — the Engine does not refuse in its place.
        vec!["/".into()]
    } else {
        expand_paths(&paths.write.allow, os, workspace_roots, false)?
    };
    let write_denied = expand_paths(&paths.write.deny, os, workspace_roots, true)?;
    let read_denied = expand_paths(&paths.read.deny, os, workspace_roots, true)?;
    Ok((
        json!({"apply_sandbox": true, "outside_sandbox": escape,
        "sandbox_paths":{"writable":writable,"write_denied":write_denied,"read_denied":read_denied}}),
        if escape {
            "sandbox_escape"
        } else {
            "sandbox_inside"
        },
    ))
}

/// `{workspace}` expands once for every declared root on the selected
/// Device. An empty root set leaves an allowance inert and makes a deny fail.
fn expand_paths(
    paths: &[String],
    os: DeviceOs,
    workspace_roots: &[String],
    deny: bool,
) -> Result<Vec<String>, Failure> {
    const DIRS: &[&str] = &[
        "{home}",
        "{tmp}",
        "{desktop}",
        "{downloads}",
        "{documents}",
        "{pictures}",
        "{music}",
        "{movies}",
    ];
    let mut expanded = BTreeSet::new();
    for raw in paths {
        // Only expand directory facts verified on the selected Device. Local
        // Ready currently has no named directories.
        if DIRS.iter().any(|token| raw.contains(token)) {
            if deny {
                return Err(Failure::new(
                    "command",
                    "The Device did not supply a required sandbox deny directory.",
                ));
            }
            continue;
        }
        if raw.is_empty() || raw.chars().any(char::is_control) || raw.contains(['*', '?']) {
            return Err(Failure::new(
                "command",
                "The Device cannot enforce this sandbox path pattern.",
            ));
        }
        if raw.contains("{workspace}") {
            if workspace_roots.is_empty() {
                if deny {
                    return Err(Failure::new(
                        "command",
                        "The selected Device has no declared workspace root for this sandbox deny path.",
                    ));
                }
                continue;
            }
            for workspace in workspace_roots {
                let Some(workspace) = os.absolute(workspace) else {
                    return Err(Failure::new(
                        "command",
                        "The selected Device has an invalid absolute workspace root.",
                    ));
                };
                expanded.insert(raw.replace("{workspace}", &workspace));
            }
        } else {
            expanded.insert(raw.clone());
        }
    }
    Ok(expanded.into_iter().collect())
}

pub(super) async fn execute<'a>(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: Option<&DispatchFence<'a>>,
) -> ToolCompletion {
    execute_prepared(bound, config, call, fence, None).await
}

pub(super) async fn execute_approved<'a>(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: &DispatchFence<'a>,
    approval: &ApprovedTool<'_>,
) -> ToolCompletion {
    execute_prepared(bound, config, call, Some(fence), Some(approval.block_id)).await
}

async fn execute_prepared<'a>(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: Option<&DispatchFence<'a>>,
    approval_id: Option<&str>,
) -> ToolCompletion {
    let prepared = bound
        .bash_prepared
        .lock()
        .ok()
        .and_then(|mut plans| plans.remove(&call.id));
    let Some(prepared) = prepared else {
        return super::failed(call, "PERMISSION_DENIED");
    };
    let Some(fence) = fence else {
        return super::failed(call, "AUTHORIZATION_REVOKED");
    };
    if prepared.approval_id.as_deref() != approval_id
        || prepared.config.source_seq != config.source_seq
        || !Arc::ptr_eq(&prepared.config.value, &config.value)
        || limits()
            .and_then(|limits| Args::parse(call, limits).ok())
            .as_ref()
            != Some(&prepared.args)
        || prepared.execution_call_id != call.id
    {
        return super::failed(call, "PERMISSION_DENIED");
    }
    let Prepared {
        args,
        device,
        binding,
        principal,
        is_main,
        request_id,
        execution_call_id,
        params,
        max_output_bytes,
        note,
        ..
    } = prepared;
    let cwd = params["cwd"].as_str().unwrap_or_default().to_owned();
    // CF-29: declared-secret plaintext is removed from the live output stream as it is
    // observed. The final result is redacted at the unified tool boundary; this covers the
    // incremental preview the user watches while the command runs. Reuse the Run-scoped
    // cached redactor so the declared value is opened once per config version, not per call.
    let redactor = bound.output_redactor(config);
    let deadline = fence.deadline();
    let authorize_at_head = || async {
        let current = bound
            .authority
            .authorize_run_dispatch(config, fence, is_main)
            .await;
        if current.as_ref() != Some(&principal) {
            return Err(DeviceError::before_send("AUTHORIZATION_REVOKED"));
        }
        Ok(())
    };
    let receipt = match device {
        TargetDevice::Local(device) => {
            let slot = match tokio::time::timeout_at(deadline, device.reserve()).await {
                Ok(Ok(permit)) => permit,
                Ok(Err(error)) => return super::failed(call, error.code),
                Err(_) => return super::failed(call, "REQUEST_EXPIRED"),
            };
            let mut params = params;
            let observation = output::Observation::prepare(
                device.supports_exec_log(), bound, fence, &call.id, &request_id, &mut params,
            );
            let execution = device.bash_exec(slot, &request_id, params, deadline, &authorize_at_head);
            let execution = async {
                if let Some(observation) = observation {
                    let device = &device;
                    let authorize = &authorize_at_head;
                    observation.execute(execution, |id, params| async move {
                        device.process_observation("exec.log", &id, params, async { authorize().await.is_ok() }, None).await
                    }, &redactor).await
                } else {
                    execution.await
                }
            };
            if device.supports_exec_yield() {
                let request_yield = || device.exec_yield(&request_id, 5_000, &authorize_at_head);
                tokio::pin!(execution);
                tokio::select! {
                    biased;
                    receipt = &mut execution => receipt,
                    () = yield_to_inbox(bound, fence, request_yield) => execution.await,
                }
            } else {
                execution.await
            }
        }
        TargetDevice::Remote(device) => {
            let scope = &bound.scope(&principal);
            let device = device.as_ref();
            let authorize = &authorize_at_head;
            let mut params = params;
            let observation = output::Observation::prepare(
                true, bound, fence, &call.id, &request_id, &mut params,
            );
            let (body, original) = match device.prepare_exec(scope, &request_id, params) {
                Ok(prepared) => prepared,
                Err(error) => return super::failed(call, error.code),
            };
            let execution = async {
                let execution = device.execute_prepared(scope, body, &original, deadline, authorize);
                if let Some(observation) = observation {
                    let clock = &tokio::sync::Mutex::new(None);
                    observation.execute(execution, |id, params| async move {
                        device.exec_log(scope, &id, params, clock, authorize).await
                    }, &redactor).await
                } else {
                    execution.await
                }
            };
            let request_yield = || device.exec_yield(scope, &original, authorize);
            tokio::pin!(execution);
            tokio::select! {
                biased;
                receipt = &mut execution => receipt,
                () = yield_to_inbox(bound, fence, request_yield) => execution.await,
            }
        }
    };
    let mut completion = complete(
        call,
        binding,
        &execution_call_id,
        &note,
        &args.command,
        &cwd,
        max_output_bytes,
        receipt,
    );
    if let ToolCompletion::Background { background_process, .. } = &mut completion {
        let display = bound.model_output_redactor(config);
        for field in ["command", "cwd"] {
            if let Some(text) = background_process.get(field).and_then(Value::as_str) {
                background_process.insert(field.into(), json!(display.text(text)));
            }
        }
    }
    completion
}

async fn yield_to_inbox<F>(
    bound: &BoundDeviceTools<'_>,
    fence: &DispatchFence<'_>,
    request_yield: impl Fn() -> F,
) where
    F: std::future::Future<Output = Result<Value, DeviceError>>,
{
    const PROBE_INTERVAL: Duration = Duration::from_millis(500);
    const QUERY_BUDGET: Duration = Duration::from_secs(2);
    let mut probe = tokio::time::interval_at(tokio::time::Instant::now() + PROBE_INTERVAL, PROBE_INTERVAL);
    probe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        probe.tick().await;
        match tokio::time::timeout(QUERY_BUDGET, bound.authority.inbox_yield_probe(fence)).await {
            Ok(Ok(true)) => {
                // A known miss can race with the original exec becoming active.
                // Any other outcome ends control attempts. Only the original
                // exec receipt decides whether a process moved to the background.
                match request_yield().await {
                    Ok(receipt) if receipt["status"] == "not_found" => continue,
                    Err(error) if error.code == "REQUEST_CONFLICT"
                        && error.dispatch_stage == crate::device_endpoint::DispatchStage::NotSent => continue,
                    _ => return,
                }
            }
            Ok(Ok(false)) | Ok(Err(StoreError::AtCapacity | StoreError::Retryable(_))) | Err(_) => {}
            Ok(Err(_)) => return,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn complete(
    call: &ToolCall,
    binding: Binding,
    execution_call_id: &str,
    note: &str,
    command: &str,
    cwd: &str,
    max_output_bytes: usize,
    receipt: Result<Value, super::http::DeviceError>,
) -> ToolCompletion {
    match receipt {
        Ok(value) => project(
            call,
            binding,
            execution_call_id,
            note,
            command,
            cwd,
            max_output_bytes,
            value,
        ),
        Err(error) if error.uncertain() => ToolCompletion::Unknown,
        Err(error) => super::failed_with_detail(call, error.code, error.detail.as_deref()),
    }
}

#[cfg(test)]
pub(in crate::device_tools) fn fixture_completion(
    call: &ToolCall,
    receipt: Result<Value, super::http::DeviceError>,
) -> ToolCompletion {
    complete(call, tests::binding(), &call.id, "fixture", "fixture-cmd", "/fixture", 1024, receipt)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    outcome: ExecOutcome,
    output: String,
    exit_code: Value,
    truncated: bool,
    timed_out: bool,
    backgrounded: bool,
    #[serde(default, deserialize_with = "present")]
    process_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    log_path: Option<String>,
    #[serde(default, deserialize_with = "present")]
    reason: Option<Reason>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    value: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(value).map(Some)
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum ExecOutcome {
    Completed,
    Failed,
    Backgrounded,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Reason {
    Budget,
    Inbox,
}

impl Reason {
    fn declaration(&self) -> (&'static str, &'static str) {
        match self {
            Self::Budget => (
                "budget",
                "Foreground budget expired. The command moved to the background.",
            ),
            Self::Inbox => (
                "inbox",
                "A new inbox message arrived. The command yielded to the background.",
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn project(
    call: &ToolCall,
    binding: Binding,
    execution_call_id: &str,
    note: &str,
    command: &str,
    cwd: &str,
    max_output_bytes: usize,
    receipt: Value,
) -> ToolCompletion {
    let Ok(receipt) = serde_json::from_value::<Receipt>(receipt) else {
        return ToolCompletion::Unknown;
    };
    if receipt.output.len() > max_output_bytes
        || (!receipt.exit_code.is_null() && receipt.exit_code.as_i64().is_none())
        || (receipt.outcome == ExecOutcome::Backgrounded) != receipt.backgrounded
    {
        return ToolCompletion::Unknown;
    }
    let mut result = ToolMessage::new(call, receipt.output, ToolStatus::Completed);
    result.metadata.insert(
        "exit_code".into(),
        receipt.exit_code.as_i64().map_or(Arg::Null, Arg::Integer),
    );
    result
        .metadata
        .insert("truncated".into(), Arg::Bool(receipt.truncated));
    result
        .metadata
        .insert("timed_out".into(), Arg::Bool(receipt.timed_out));
    result
        .metadata
        .insert("backgrounded".into(), Arg::Bool(receipt.backgrounded));
    if receipt.truncated {
        append_fact(&mut result.content, "Output truncated to the Device limit.");
    }
    if receipt.backgrounded {
        let (Some(process_id), Some(log_path), Some(reason)) =
            (receipt.process_id, receipt.log_path, receipt.reason)
        else {
            return ToolCompletion::Unknown;
        };
        if !identifier(&process_id)
            || receipt.timed_out
            || !receipt.exit_code.is_null()
            || (!log_path.is_empty() && binding.os.absolute(&log_path).is_none())
        {
            return ToolCompletion::Unknown;
        }
        let (reason, description) = reason.declaration();
        append_fact(&mut result.content, description);
        append_fact(&mut result.content, &format!("Process ID {process_id}"));
        let log_uri = anywhere_engine_store::resource_locator::device_file_uri(&binding.device_id, &log_path);
        if !log_path.is_empty() {
            append_fact(&mut result.content, &format!("Log path {}", log_uri.as_deref().unwrap_or(&log_path)));
        }
        let mut background_process = Map::from_iter([
            ("workspace".into(), json!(binding.workspace)),
            ("device_id".into(), json!(binding.device_id)),
            ("stable_device_id".into(), json!(binding.stable_device_id)),
            (
                "runtime_instance_id".into(),
                json!(binding.runtime_instance_id),
            ),
            ("execution_call_id".into(), json!(execution_call_id)),
            ("process_id".into(), json!(process_id)),
            ("log_path".into(), json!(log_path)),
            ("reason".into(), json!(reason)),
            ("note".into(), json!(note)),
            ("command".into(), json!(command)),
            ("cwd".into(), json!(cwd)),
        ]);
        if let Some(uri) = log_uri {
            background_process.insert("log_uri".into(), json!(uri));
        }
        return ToolCompletion::Background {
            result,
            background_process,
        };
    }
    if receipt.process_id.is_some() || receipt.log_path.is_some() || receipt.reason.is_some() {
        return ToolCompletion::Unknown;
    }
    if receipt.timed_out {
        append_fact(
            &mut result.content,
            "The Device reported a command timeout.",
        );
    }
    ToolCompletion::Result(result)
}

fn append_fact(output: &mut String, fact: &str) {
    if !output.is_empty() && !output.ends_with('\n') {
        output.push('\n');
    }
    output.push_str(fact);
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Safety {
    Ordinary,
    Redline,
    Dangerous,
}

// The PM-13 literal write-shape checks mirror the fixed baseline. They do
// not determine the writable boundary, which is enforced on the Device.
fn command_safety(command: &str, cwd: &str, os: DeviceOs, depth: usize) -> Safety {
    let mut safety = Safety::Ordinary;
    let mut cwd = cwd.to_owned();
    let mut previous_download = false;
    for segment in segments(command, os) {
        let (name, args) = command_words(&segment.words, os);
        let name = name.to_ascii_lowercase();
        let operands: Vec<_> = args
            .iter()
            .filter(|word| !word.starts_with('-'))
            .map(String::as_str)
            .collect();
        let writes_disk = name == "dd"
            && args.iter().any(|word| {
                word.strip_prefix("of=/dev/").is_some_and(|name| {
                    ["sd", "disk", "nvme", "hd"]
                        .iter()
                        .any(|prefix| name.starts_with(prefix))
                })
            });
        let removes_root = name == "rm"
            && args.iter().any(|option| {
                option == "--recursive"
                    || option == "--force"
                    || option
                        .strip_prefix('-')
                        .is_some_and(|value| value.contains(['r', 'R', 'f']))
            })
            && operands
                .iter()
                .any(|path| matches!(*path, "/" | "/*" | "~"));
        let removes_windows_root = os == DeviceOs::Windows
            && matches!(name.as_str(), "remove-item" | "rm" | "ri" | "del" | "erase" | "rmdir")
            && args.iter().any(|arg| arg.eq_ignore_ascii_case("-recurse"))
            && operands.iter().any(|path| {
                let literal = path.trim_end_matches('*');
                os.resolve(&cwd, literal).as_deref().is_some_and(|path| path.len() == 3 && path.ends_with('/'))
            });
        if writes_disk
            || removes_root
            || removes_windows_root
            || name == "mkfs"
            || name.starts_with("mkfs.")
            || matches!(name.as_str(), "shutdown" | "reboot" | "halt" | "poweroff")
            || previous_download && matches!(name.as_str(), "sh" | "bash")
        {
            return Safety::Dangerous;
        }
        previous_download = segment.pipe && matches!(name.as_str(), "curl" | "wget");
        let mut targets: Vec<&str> = segment.writes.iter().map(String::as_str).collect();
        match name.as_str() {
            "set-content" | "add-content" | "clear-content" | "out-file" | "new-item"
            | "remove-item" | "copy-item" | "move-item" | "rename-item" | "tee-object"
            | "sc" | "ac" | "ni" | "ri" | "cpi" | "mi" | "rni" | "del" | "erase"
                if os == DeviceOs::Windows => targets.extend(operands.iter().copied()),
            "tee" | "truncate" => targets.extend(operands.iter().copied()),
            "cp" | "mv" | "install" | "ln" | "rsync" if operands.len() >= 2 => {
                targets.push(operands[operands.len() - 1])
            }
            "sed"
                if args
                    .iter()
                    .any(|flag| flag.starts_with("-i") || flag.starts_with("--in-place")) =>
            {
                targets.extend(operands.iter().skip(1).copied());
            }
            "dd" => targets.extend(args.iter().filter_map(|word| word.strip_prefix("of="))),
            "sh" | "bash" | "zsh" | "dash" | "ksh" if depth < 8 => {
                if let Some(script) = args
                    .iter()
                    .position(|value| value == "-c")
                    .and_then(|index| args.get(index + 1))
                {
                    safety = safety.max(command_safety(script, &cwd, os, depth + 1));
                }
            }
            _ => (),
        }
        if targets.iter().any(|target| {
            sensitive_write(target)
                || os
                    .resolve(&cwd, target)
                    .is_some_and(|path| sensitive_write(&path))
        }) {
            safety = safety.max(Safety::Redline);
        }
        if (name == "cd" || os == DeviceOs::Windows && name == "set-location")
            && let Some(path) = operands
                .last()
                .filter(|path| !path.contains(['$', '`', '*', '?']))
            && let Some(directory) = os.resolve(&cwd, path)
        {
            cwd = directory;
        }
    }
    safety
}

fn command_words(words: &[String], os: DeviceOs) -> (&str, &[String]) {
    let mut words = words;
    while let Some((first, rest)) = words.split_first() {
        let name = if os == DeviceOs::Windows {
            first.rsplit(['/', '\\']).next().unwrap_or_default()
        } else {
            first.rsplit('/').next().unwrap_or_default()
        };
        if matches!(
            name,
            "sudo" | "doas" | "env" | "command" | "nohup" | "time" | "nice" | "exec"
        ) {
            words = rest.trim_ascii_options();
        } else if first.split_once('=').is_some_and(|(key, _)| {
            !key.is_empty()
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        }) {
            words = rest;
        } else {
            return (name, rest);
        }
    }
    ("", &[])
}

trait TrimAsciiOptions {
    fn trim_ascii_options(&self) -> &Self;
}

impl TrimAsciiOptions for [String] {
    fn trim_ascii_options(&self) -> &Self {
        &self[self
            .iter()
            .take_while(|value| value.starts_with('-'))
            .count()..]
    }
}

#[derive(Default)]
struct Segment {
    words: Vec<String>,
    writes: Vec<String>,
    pipe: bool,
}

#[derive(Clone, Copy, Default)]
enum WordKind {
    #[default]
    Command,
    Write,
    Ignore,
}

fn segments(command: &str, os: DeviceOs) -> Vec<Segment> {
    let mut segments = Vec::new();
    let mut segment = Segment::default();
    let mut word = String::new();
    let mut kind = WordKind::Command;
    let mut quote = None;
    let mut input = command.chars().peekable();
    let flush = |segment: &mut Segment, word: &mut String, kind: &mut WordKind| {
        if !word.is_empty() {
            let text = std::mem::take(word);
            match std::mem::take(kind) {
                WordKind::Command => segment.words.push(text),
                WordKind::Write => segment.writes.push(text),
                WordKind::Ignore => (),
            }
        }
    };
    while let Some(ch) = input.next() {
        if quote == Some(ch) {
            quote = None;
        } else if ch == (if os == DeviceOs::Windows { '\u{60}' } else { '\\' }) && quote != Some('\'') {
            if let Some(escaped) = input.next() {
                word.push(escaped);
            }
        } else if quote.is_some() {
            word.push(ch);
        } else if matches!(ch, '\'' | '"') {
            quote = Some(ch);
        } else if matches!(ch, '>' | '<') {
            if word.bytes().all(|byte| byte.is_ascii_digit()) {
                word.clear();
            }
            flush(&mut segment, &mut word, &mut kind);
            let _ = input.next_if(|next| *next == ch);
            if ch == '>' {
                let _ = input.next_if_eq(&'|');
            }
            kind = if input.next_if_eq(&'&').is_some() || ch == '<' {
                WordKind::Ignore
            } else {
                WordKind::Write
            };
        } else if matches!(ch, ';' | '|' | '&' | '\n' | '(' | ')') {
            if ch == '&' && input.peek() == Some(&'>') {
                flush(&mut segment, &mut word, &mut kind);
                input.next();
                let _ = input.next_if_eq(&'>');
                kind = WordKind::Write;
                continue;
            }
            flush(&mut segment, &mut word, &mut kind);
            let doubled = matches!(ch, '|' | '&') && input.next_if_eq(&ch).is_some();
            segment.pipe = ch == '|' && !doubled;
            segments.push(std::mem::take(&mut segment));
            kind = WordKind::Command;
        } else if ch.is_whitespace() {
            flush(&mut segment, &mut word, &mut kind);
        } else {
            word.push(ch);
        }
    }
    flush(&mut segment, &mut word, &mut kind);
    segments.push(segment);
    segments
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn binding() -> Binding {
        Binding {
            workspace: "fixture-workspace".into(),
            device_id: "fixture-ref".into(),
            stable_device_id: "fixture-stable".into(),
            runtime_instance_id: "fixture-runtime".into(),
            os: DeviceOs::Darwin,
        }
    }

    #[test]
    fn background_log_paths_follow_the_bound_device_os() {
        let call = ToolCall {
            id: "original-call".into(),
            name: NAME.into(),
            ..ToolCall::default()
        };
        for (os, path, accepted) in [
            (DeviceOs::Windows, r"C:\work\process-logs\process-1.log", true),
            (DeviceOs::Windows, "/fixture/process-logs/process-1.log", false),
            (DeviceOs::Windows, r"C:process-1.log", false),
            (DeviceOs::Linux, "/fixture/process-logs/process-1.log", true),
            (DeviceOs::Linux, r"C:\work\process-logs\process-1.log", false),
        ] {
            let receipt = json!({"outcome":"backgrounded","output":"fixture","exit_code":null,
                "truncated":false,"timed_out":false,"backgrounded":true,"process_id":"process-1",
                "log_path":path,"reason":"budget"});
            let completion = project(&call, Binding { os, ..binding() }, &call.id, "fixture", "sleep 10", "/work", 1024, receipt);
            if accepted {
                let ToolCompletion::Background { background_process, .. } = completion else {
                    panic!("rejected a valid device log path: {path}");
                };
                assert_eq!(background_process["log_path"], path);
                assert_eq!(background_process["command"], "sleep 10");
                assert_eq!(background_process["cwd"], "/work");
            } else {
                assert!(matches!(completion, ToolCompletion::Unknown), "accepted invalid device log path: {path}");
            }
        }
    }

    #[test]
    fn invalid_background_receipts_cannot_declare_registration() {
        let call = ToolCall {
            id: "original-call".into(),
            name: NAME.into(),
            ..ToolCall::default()
        };
        let valid = json!({"outcome":"backgrounded","output":"fixture","exit_code":null,
            "truncated":false,"timed_out":false,"backgrounded":true,"process_id":"process-1",
            "log_path":"/fixture/process-logs/process-1.log","reason":"budget"});
        for (field, malformed) in [
            ("process_id", Value::Null),
            ("reason", json!("unknown")),
            ("log_path", json!("relative.log")),
            ("timed_out", json!(true)),
            ("exit_code", json!(0)),
        ] {
            let mut receipt = valid.clone();
            receipt[field] = malformed;
            assert!(matches!(
                project(&call, binding(), &call.id, "fixture", "sleep 10", "/work", 1024, receipt),
                ToolCompletion::Unknown
            ));
        }
        match project(&call, binding(), &call.id, "fixture", "sleep 10", "/work", 1024, valid) {
            ToolCompletion::Background {
                background_process, ..
            } => {
                assert_eq!(background_process["execution_call_id"], call.id);
                assert_eq!(background_process["runtime_instance_id"], "fixture-runtime");
                assert_eq!(background_process["command"], "sleep 10");
                assert_eq!(background_process["cwd"], "/work");
            }
            _ => panic!("expected the matched process declaration"),
        }
    }

    // @scenario sandbox-bare-and-workspace@37569feead09ca6b
    // @scenario sandbox-capability-none@1540a643515bf0e2
    // @proves DV-09 PM-23
    #[test]
    fn shell_policy_runs_bare_commands_unsandboxed_and_hands_a_bounded_policy_to_a_device_without_a_sandbox() {
        let facts = |sandbox: &'static str, allow_unsandboxed: bool| DeviceFacts {
            stable_device_id: "fixture-stable",
            runtime_instance_id: "fixture-runtime",
            root: "/fixture/root",
            sandbox,
            allow_unsandboxed,
        };
        let paths = |allow: &[&str], write_deny: &[&str], read_deny: &[&str]| config::Paths {
            write: config::WritePaths {
                allow: allow.iter().map(|root| root.to_string()).collect(),
                deny: write_deny.iter().map(|root| root.to_string()).collect(),
            },
            read: config::ReadPaths {
                deny: read_deny.iter().map(|root| root.to_string()).collect(),
            },
        };
        // permissions.py:425–428 handles no boundary before sandbox availability.
        // The Local host's explicit permission to run bare still applies (DV-09, PM-23).
        let Ok((policy, decision)) = shell_policy(
            &paths(&["*"], &[], &[]),
            facts("none", true),
            DeviceOs::Darwin, &["/fixture/work".to_owned()],
            false,
        ) else {
            panic!("a bare boundary must run without a sandbox")
        };
        assert_eq!(decision, "no_boundary");
        assert_eq!(policy, json!({"apply_sandbox": false, "outside_sandbox": false}));
        // The local host may forbid unsandboxed execution entirely.
        assert!(shell_policy(&paths(&["*"], &[], &[]), facts("seatbelt", false), DeviceOs::Darwin, &["/fixture/work".to_owned()], false)
            .is_err());
        // A bounded boundary on a sandbox-less Device is NOT the Engine's to refuse (PM-23, DV-09):
        // the Engine hands the same bounded policy to the Device whatever it reports for a sandbox,
        // and the Device is the one that refuses it before anything is spawned. The Engine must not
        // read the Device's `sandbox` claim to refuse in its place, and must not turn it into an
        // approval either.
        let bounded = match shell_policy(
            &paths(&["{workspace}"], &[], &[]),
            facts("none", true),
            DeviceOs::Darwin, &["/fixture/work".to_owned()],
            false,
        ) {
            Ok(bounded) => bounded,
            Err(_) => panic!("a bounded policy is handed to a Device without a sandbox, not refused by the Engine"),
        };
        assert_eq!(bounded.1, "sandbox_inside");
        assert_eq!(
            bounded.0,
            json!({"apply_sandbox":true, "outside_sandbox":false, "sandbox_paths":{
                "writable":["/fixture/work"], "write_denied":[], "read_denied":[],
            }}),
            "the Device receives the full bounded policy and decides"
        );
        // The bounded policy is identical whether the Device reports a sandbox or not: the Engine
        // does not shape the request from the Device's claim.
        let with_sandbox = match shell_policy(
            &paths(&["{workspace}"], &[], &[]),
            facts("seatbelt", true),
            DeviceOs::Darwin, &["/fixture/work".to_owned()],
            false,
        ) {
            Ok(with_sandbox) => with_sandbox,
            Err(_) => panic!("a sandboxed Device receives the same bounded policy"),
        };
        assert_eq!(with_sandbox, bounded);
        // With a verified sandbox the same bounded command runs inside, and the
        // {workspace} placeholder expands to the calling agent's current working
        // directory (DV-08, DV-10).
        let Ok((policy, decision)) = shell_policy(
            &paths(&["{workspace}"], &["{workspace}/hidden"], &["{workspace}/private"]),
            facts("seatbelt", true),
            DeviceOs::Darwin, &["/fixture/work".to_owned()],
            false,
        ) else {
            panic!("a verified sandbox must enforce the bounded boundary")
        };
        assert_eq!(decision, "sandbox_inside");
        assert_eq!(
            policy,
            json!({
                "apply_sandbox": true, "outside_sandbox": false,
                "sandbox_paths": {
                    "writable": ["/fixture/work"],
                    "write_denied": ["/fixture/work/hidden"],
                    "read_denied": ["/fixture/work/private"],
                },
            })
        );
        // Leaving the boundary still requires the host to allow unsandboxed work: that is the host's
        // own authority (scope.allow_unsandboxed), a boundary independent of the sandbox mechanism,
        // and it holds whether or not the Device has a sandbox.
        for sandbox in ["seatbelt", "none"] {
            assert!(shell_policy(
                &paths(&["{workspace}"], &[], &[]),
                facts(sandbox, false),
                DeviceOs::Darwin, &["/fixture/work".to_owned()],
                true,
            )
            .is_err(), "sandbox={sandbox}: the host's refusal of unsandboxed work is not a sandbox judgement");
        }
        // An all-paths grant that is still bounded (a deny list is present) is sent as it is over
        // HTTP — `writable: ["/"]` — and the Device decides it. The Engine does not refuse first in
        // the Device's name: a restricted command cannot be granted the host root, and that is the
        // Device's own answer (DV-09, PM-23).
        let all_paths = match shell_policy(
            &paths(&["*"], &["/fixture/secret"], &[]),
            facts("seatbelt", true),
            DeviceOs::Darwin, &["/fixture/work".to_owned()],
            false,
        ) {
            Ok(all_paths) => all_paths,
            Err(_) => panic!("an all-paths grant with a deny list is handed to the Device, not refused by the Engine"),
        };
        assert_eq!(all_paths.1, "sandbox_inside");
        assert_eq!(
            all_paths.0,
            json!({"apply_sandbox":true, "outside_sandbox":false, "sandbox_paths":{
                "writable":["/"], "write_denied":["/fixture/secret"], "read_denied":[],
            }})
        );
    }

    /// permission.md:34/37 — `{workspace}` has a value only when the active
    /// workspace is on the selected Device. Without one, an allowance carrying
    /// the placeholder authorizes nothing and a deny carrying it cannot be
    /// expanded, so the call fails. The locator's directory and `cwd` never
    /// stand in for it.
    #[test]
    fn workspace_placeholder_has_no_value_when_the_active_workspace_is_on_another_device() {
        let scoped = ["{workspace}".to_owned(), "{workspace}/docs".to_owned()];
        let plain = ["/fixture/plain".to_owned()];
        let ok = |result: Result<Vec<String>, Failure>| result.ok().expect("must expand");
        // With a root, both expand against it.
        assert_eq!(
            ok(expand_paths(&scoped, DeviceOs::Darwin, &["/fixture/work".to_owned()], false)),
            vec!["/fixture/work", "/fixture/work/docs"]
        );
        // Without one, an allowance carrying `{workspace}` authorizes nothing…
        assert!(ok(expand_paths(&scoped, DeviceOs::Darwin, &[], false)).is_empty());
        // …while an allowance that does not use it is unaffected.
        assert_eq!(ok(expand_paths(&plain, DeviceOs::Darwin, &[], false)), vec!["/fixture/plain"]);
        // …and a deny that cannot be expanded fails the call instead of
        // silently naming nothing.
        assert!(expand_paths(&scoped, DeviceOs::Darwin, &[], true).is_err());
        assert!(expand_paths(&plain, DeviceOs::Darwin, &[], true).is_ok());
    }
}
