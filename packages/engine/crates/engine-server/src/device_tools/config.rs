//! Typed consumer of the committed request-config fields used by file tools.

use std::collections::{BTreeMap, BTreeSet};

use anywhere_engine_runtime::run_state::EffectiveConfig;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;

use super::{Failure, Operation, paths::DeviceOs, asset_source::AssetSource};

/// SW-01 and SW-06 use the same request's devices for each independent catalogue.
pub(crate) fn validate_skill_inventories(config: &Value, complete: bool) -> Result<(), String> {
    let devices = if complete || config["devices"].get("list").is_some() {
        Some(config["devices"]["list"].as_array().map_or(&[][..], Vec::as_slice))
    } else {
        None
    };
    if let Some(agent) = config.get("agent") {
        validate_skill_inventory(agent.get("skills"), "agent.skills", devices)?;
    } else {
        validate_skill_inventory(config.get("skills"), "skills", devices)?;
    }
    if let Some(definitions) = config.get("subagents").and_then(Value::as_array) {
        for (index, definition) in definitions.iter().enumerate() {
            if let Some(skills) = definition.get("skills") {
                validate_skill_inventory(
                    Some(skills),
                    &format!("subagents[{index}].skills"),
                    devices,
                )?;
            }
        }
    }
    Ok(())
}

fn validate_skill_inventory(
    raw: Option<&Value>,
    field: &str,
    devices: Option<&[Value]>,
) -> Result<(), String> {
    let Some(raw) = raw.filter(|value| !value.is_null()) else {
        return Ok(());
    };
    // SW-06: the literal "all" (inherit) is a valid selection form.
    if raw.as_str() == Some("all") {
        return Ok(());
    }
    let skills = match raw.as_array() {
        Some(skills) => skills,
        None => return Err(format!("{field}: expected \"all\" or an array")),
    };
    let mut names = BTreeSet::new();
    for (index, skill) in skills.iter().enumerate() {
        let invalid = |suffix, reason| format!("{field}[{index}]{suffix}: {reason}");
        let entry = skill
            .as_object()
            .ok_or_else(|| invalid("", "expected an object"))?;
        if entry.keys().any(|key| {
            !matches!(
                key.as_str(),
                "name" | "description" | "device" | "path" | "source_uri" | "version"
            )
        }) {
            return Err(invalid("", "unexpected field in skill declaration"));
        }
        let text = |key, suffix| {
            entry
                .get(key)
                .and_then(Value::as_str)
                .filter(|text| !text.trim().is_empty())
                .ok_or_else(|| invalid(suffix, "expected a nonblank string"))
        };
        let name = text("name", ".name")?;
        if !names.insert(name) {
            return Err(invalid(".name", "duplicate skill name"));
        }
        text("description", ".description")?;
        if entry.contains_key("source_uri") {
            let uri = text("source_uri", ".source_uri")?;
            if entry.contains_key("device") || entry.contains_key("path")
                || !matches!(AssetSource::parse(uri), Some(AssetSource::Http(_)))
            {
                return Err(invalid(".source_uri", "expected a ZIP download URL"));
            }
        } else {
            let device_id = text("device", ".device")?;
            let path = text("path", ".path")?;
            let device = devices.map(|devices| {
                let mut matches = devices.iter().filter(|device| device["id"] == device_id);
                matches.next()
                    .filter(|_| matches.next().is_none())
                    .ok_or_else(|| invalid(".device", "expected a unique device in devices.list"))
            }).transpose()?;
            let absolute = |os: DeviceOs| os.absolute(path).is_some();
            let is_absolute = match device.and_then(|device| device.get("os")).and_then(Value::as_str) {
                Some("windows") => absolute(DeviceOs::Windows),
                Some("darwin" | "linux" | "posix") => absolute(DeviceOs::Posix),
                _ => absolute(DeviceOs::Posix) || absolute(DeviceOs::Windows),
            };
            if !is_absolute {
                return Err(invalid(
                    ".path",
                    "expected an absolute path on the declared device",
                ));
            }
        }
        // SW-01: an omitted or null version is the default one; a declared
        // version is one path segment. Both become directory names under
        // `assets/skills/`, as does the name, so they share the segment rule.
        match entry.get("version") {
            None | Some(Value::Null) => (),
            Some(Value::String(version)) if valid_asset_segment(version) => (),
            Some(Value::String(_)) => {
                return Err(invalid(
                    ".version",
                    "expected one path segment of 1-255 bytes without '/', '\\', ':' or control characters",
                ));
            }
            Some(_) => return Err(invalid(".version", "expected a string or null")),
        }
        if !valid_asset_segment(name) {
            return Err(invalid(
                ".name",
                "expected one path segment of 1-255 bytes without '/', '\\', ':' or control characters",
            ));
        }
    }
    Ok(())
}

pub(super) const DEFAULT_ASSET_VERSION: &str = "v-default";

/// One declared path segment (SW-01): 1-255 bytes, no `/`, `\`, `:` or control
/// character, and neither `.` nor `..`. The single rule behind every value that
/// becomes a directory name under the Device's `assets/` tree.
pub(super) fn valid_asset_segment(segment: &str) -> bool {
    !matches!(segment, "" | "." | "..")
        && segment.len() <= 255
        && !segment
            .bytes()
            .any(|byte| matches!(byte, b'/' | b'\\' | b':') || byte.is_ascii_control())
}

pub(super) struct FileConfig {
    pub(super) device: DeviceConfig,
    pub(super) workspace: String,
    pub(super) permission: Permission,
}

pub(super) enum DeviceConfig {
    Http(HttpConfig),
    Local { id: String, root: String },
    Ws(WsConfig),
}

impl DeviceConfig {
    pub(super) fn find(config: &EffectiveConfig, id: &str) -> Result<Self, Failure> {
        Self::find_in(&config.value, id)
    }

    pub(super) fn find_in(
        config: &serde_json::Map<String, Value>,
        id: &str,
    ) -> Result<Self, Failure> {
        Self::find_declared(config, id, Failure::config())
    }

    pub(super) fn find_for_workspace(config: &EffectiveConfig, id: &str) -> Result<Self, Failure> {
        if id.trim().is_empty() {
            return Err(Failure::config());
        }
        Self::find_declared(&config.value, id, Failure::device_binding(
            "DEVICE_NOT_FOUND",
            "The Device referenced by the current workspace is not in the current configuration. Select an available workspace first.",
        ))
    }

    fn find_declared(
        config: &serde_json::Map<String, Value>,
        id: &str,
        missing: Failure,
    ) -> Result<Self, Failure> {
        let devices: Option<Inventory<Value>> = section(config, "devices")?;
        let mut matches = devices
            .and_then(|devices| devices.list)
            .unwrap_or_default()
            .into_iter()
            .filter(|device| device.get("id").and_then(Value::as_str) == Some(id));
        let raw = matches.next().ok_or(missing)?;
        if matches.next().is_some() {
            return Err(Failure::config());
        }
        Self::parse(raw)
    }

    pub(super) fn parse(raw: Value) -> Result<Self, Failure> {
        let forbidden = match raw.get("type").and_then(Value::as_str) {
            Some("ws") => "base_url",
            _ => "endpoint",
        };
        if raw.get(forbidden).is_some() {
            return Err(Failure::config());
        }
        let device: Device = serde_json::from_value(raw).map_err(|_| Failure::config())?;
        if device.root.trim().is_empty() || device.id.trim().is_empty() {
            return Err(Failure::config());
        }
        match device.transport {
            Transport::Http {
                base_url,
                token,
                device_id,
                tls_ca_pem,
            } => Ok(Self::Http(HttpConfig {
                id: device.id,
                root: device.root,
                base_url,
                token: sealed_token(token)?,
                device_id,
                tls_ca_pem,
            })),
            Transport::Ws {
                endpoint,
                token,
                device_id,
            } => Ok(Self::Ws(WsConfig {
                id: device.id,
                root: device.root,
                endpoint,
                token: sealed_token(token)?,
                device_id,
            })),
            Transport::Local => Ok(Self::Local {
                id: device.id,
                root: device.root,
            }),
        }
    }

    /// Compare only the transport and effective credentials. A reference selects a
    /// declaration; its name and request data root do not identify a connection.
    /// Callers must still check resource-specific scope and Runtime ownership.
    pub(super) fn same_connection(&self, other: &Self, secrets: &dyn super::OpenCredential) -> bool {
        use super::http::{HttpClient, open_token};
        let (left, right) = match (self, other) {
            (Self::Local { .. }, Self::Local { .. }) => return true,
            (Self::Http(a), Self::Http(b)) if a.tls_ca_pem == b.tls_ca_pem
                && a.device_id == b.device_id
                && HttpClient::endpoint(a).is_some_and(|url| Some(url) == HttpClient::endpoint(b)) =>
            {
                (&a.token, &b.token)
            }
            (Self::Ws(a), Self::Ws(b)) if a.endpoint == b.endpoint && a.device_id == b.device_id => {
                (&a.token, &b.token)
            }
            _ => return false,
        };
        // Re-sealing the same token produces different envelopes.
        let Ok(token) = open_token(|| secrets.open(left)) else { return false };
        left == right || open_token(|| secrets.open(right)).is_ok_and(|other| token == other)
    }

    pub(super) fn id(&self) -> &str {
        match self {
            Self::Http(config) => &config.id,
            Self::Local { id, .. } => id,
            Self::Ws(config) => &config.id,
        }
    }

    pub(super) fn root(&self) -> &str {
        match self {
            Self::Http(config) => &config.root,
            Self::Local { root, .. } => root,
            Self::Ws(config) => &config.root,
        }
    }
}

fn sealed_token(token: Value) -> Result<Value, Failure> {
    if token
        .as_object()
        .is_some_and(|fields| fields.len() == 1 && fields.contains_key("$secret"))
    {
        Ok(token)
    } else {
        Err(Failure::config())
    }
}

#[derive(Deserialize)]
struct Inventory<T> {
    list: Option<Vec<T>>,
}

#[derive(Deserialize)]
struct WorkspaceInventory {
    list: Option<Vec<Workspace>>,
    active: Option<String>,
}

#[derive(Deserialize)]
struct Workspace {
    id: String,
    path: String,
    device: String,
}

#[derive(Deserialize)]
struct Device {
    id: String,
    root: String,
    #[serde(flatten)]
    transport: Transport,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Transport {
    Local,
    Ws {
        endpoint: String,
        token: Value,
        device_id: Option<String>,
    },
    Http {
        base_url: String,
        token: Value,
        device_id: Option<String>,
        tls_ca_pem: Option<String>,
    },
}

pub(super) struct WsConfig {
    pub(super) id: String,
    pub(super) root: String,
    pub(super) endpoint: String,
    pub(super) token: Value,
    pub(super) device_id: Option<String>,
}

pub(super) struct HttpConfig {
    pub(super) id: String,
    pub(super) root: String,
    pub(super) base_url: String,
    pub(super) token: Value,
    pub(super) device_id: Option<String>,
    pub(super) tls_ca_pem: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Permission {
    // The config owner expands presets. These metadata fields are not decision sources.
    #[serde(rename = "preset")]
    _preset: Option<String>,
    #[serde(rename = "name")]
    _name: Option<String>,
    #[serde(rename = "description")]
    _description: String,
    pub(super) presence: Presence,
    pub(super) attitude: Attitude,
    pub(super) paths: Paths,
    #[serde(default)]
    pub(super) device_paths: BTreeMap<String, Paths>,
    #[serde(default)]
    pub(super) rules: Vec<Rule>,
    #[serde(rename = "reviewer")]
    _reviewer: Option<Value>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Presence {
    Attended,
    Unattended,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Attitude {
    Cautious,
    Proceed,
    AiReview,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Paths {
    pub(super) write: WritePaths,
    #[serde(default)]
    pub(super) read: ReadPaths,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WritePaths {
    pub(super) allow: Vec<String>,
    #[serde(default)]
    pub(super) deny: Vec<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadPaths {
    #[serde(default)]
    pub(super) deny: Vec<String>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Ord, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub(super) enum Decision {
    Allow,
    Ask,
    Deny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Rule {
    pub(super) tools: String,
    pub(super) agents: Option<String>,
    #[serde(rename = "match")]
    pub(super) matches: Option<BTreeMap<String, String>>,
    pub(super) decision: Decision,
    pub(super) reason: Option<String>,
}

impl FileConfig {
    pub(super) fn read(config: &EffectiveConfig) -> Result<Self, Failure> {
        let (device_id, workspace) = active_workspace(config)?;
        let device = DeviceConfig::find_for_workspace(config, &device_id)?;
        let permission = Permission::from_effective(config)?;
        Ok(Self { device, workspace, permission })
    }

    /// Rule 2 of `device-locators.md` for the Device a locator names: the id is
    /// matched case-sensitively against `devices.list[].id`, and at least one
    /// workspace must reference that Device. Both are configuration facts, so
    /// the Device is refused here before anything contacts it.
    ///
    /// A locator does not need an active workspace (acceptance table): it
    /// carries its own absolute path and the referencing workspace need not be
    /// active. This keeps the active cwd available for search-result formatting
    /// on its own Device. Permission roots come separately from all declarations
    /// for the selected Device.
    pub(super) fn for_locator(config: &EffectiveConfig, device_id: &str) -> Result<Self, Failure> {
        // Rule 4 reads an empty Device id and rule 2 an unknown one as
        // parameter errors of the call, not as a broken configuration.
        let device = DeviceConfig::find_declared(&config.value, device_id, Failure::arguments())?;
        if !workspace_references_device(&config.value, device_id) {
            return Err(Failure::new(
                "argument_validation",
                "The locator names a Device that no workspace references.",
            ));
        }
        let permission = Permission::from_effective(config)?;
        let active = active_workspace(config).ok();
        let workspace = active
            .as_ref()
            .filter(|(active_device, _)| active_device == device_id)
            .map(|(_, cwd)| cwd.clone())
            .unwrap_or_default();
        Ok(Self { device, workspace, permission })
    }

    /// The built-in tool selection is independent of workspace and device facts (TL-05, TL-37).
    pub(super) fn check_enabled(config: &EffectiveConfig, operation: Operation) -> Result<(), Failure> {
        super::config::tool_selected(config, operation.name())
            .map_err(|_| Failure::config())
            .and_then(|selected| if selected { Ok(()) } else { Err(Failure::unregistered()) })
    }

    pub(super) fn paths(&self) -> &Paths {
        self.permission.paths_for(self.device.id())
    }
}

pub(super) fn active_workspace(config: &EffectiveConfig) -> Result<(String, String), Failure> {
    active_workspace_in(&config.value)
}

/// Declared roots on the selected Device, independently of the active workspace
/// and remembered working directories. Callers validate them on that Device.
pub(super) fn workspace_roots(
    config: &EffectiveConfig,
    device_id: &str,
) -> Result<Vec<String>, Failure> {
    let inventory: Option<Inventory<Value>> = section(&config.value, "workspaces")?;
    inventory
        .and_then(|inventory| inventory.list)
        .unwrap_or_default()
        .into_iter()
        .filter(|workspace| workspace["device"].as_str() == Some(device_id))
        .map(|raw| {
            let workspace: Workspace = serde_json::from_value(raw).map_err(|_| Failure::config())?;
            if workspace.path.trim().is_empty() {
                return Err(Failure::config());
            }
            Ok(workspace.path)
        })
        .collect()
}

/// Whether any workspace in the configuration is bound to this Device. Ids
/// compare case-sensitively, exactly as `devices.list[].id` does.
pub(super) fn workspace_references_device(
    config: &serde_json::Map<String, Value>,
    device_id: &str,
) -> bool {
    let inventory: Option<WorkspaceInventory> = section(config, "workspaces").ok().flatten();
    inventory
        .and_then(|inventory| inventory.list)
        .unwrap_or_default()
        .into_iter()
        .any(|workspace| workspace.device == device_id)
}

/// The workspace id that locates a Device for a background registration
/// (BP-01): one of the workspaces referencing that Device, because later
/// reads and stops resolve the Device through this column. When several
/// workspaces share one Device the smallest id keeps the choice
/// deterministic and independent of which workspace is active.
pub(super) fn workspace_locating_device(
    config: &serde_json::Map<String, Value>,
    device_id: &str,
) -> Result<String, Failure> {
    let inventory: Option<WorkspaceInventory> = section(config, "workspaces")?;
    let selected = inventory
        .and_then(|inventory| inventory.list)
        .unwrap_or_default()
        .into_iter()
        .filter(|workspace| workspace.device == device_id)
        .map(|workspace| workspace.id)
        .min()
        .ok_or_else(|| {
            Failure::new(
                "argument_validation",
                "The locator names a Device that no workspace references.",
            )
        })?;
    if selected.is_empty() || selected.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(Failure::config());
    }
    Ok(selected)
}

pub(super) fn active_workspace_in(
    config: &serde_json::Map<String, Value>,
) -> Result<(String, String), Failure> {
    let (_, device, cwd) = active_workspace_binding(config)?;
    Ok((device, cwd))
}

pub(super) fn active_workspace_binding(
    config: &serde_json::Map<String, Value>,
) -> Result<(String, String, String), Failure> {
    let inventory: Option<WorkspaceInventory> = section(config, "workspaces")?;
    let WorkspaceInventory { active, list } = inventory.unwrap_or(WorkspaceInventory {
        active: None,
        list: None,
    });
    let active = active.filter(|id| !id.is_empty()).ok_or(Failure {
        code: Some("NO_ACTIVE_WORKSPACE"),
        ..Failure::new("device_binding", "No active workspace is configured. Select a workspace first.")
    })?;
    let (device, cwd) = workspace_from_list(config, list, &active)?;
    Ok((active, device, cwd))
}

pub(super) fn workspace_in(
    config: &serde_json::Map<String, Value>,
    id: &str,
) -> Result<(String, String), Failure> {
    let inventory: WorkspaceInventory = section(config, "workspaces")?;
    workspace_from_list(config, inventory.list, id)
}

fn workspace_from_list(
    config: &serde_json::Map<String, Value>,
    list: Option<Vec<Workspace>>,
    id: &str,
) -> Result<(String, String), Failure> {
    let mut matches = list
        .unwrap_or_default()
        .into_iter()
        .filter(|workspace| workspace.id == id);
    let workspace = matches
        .next()
        .filter(|_| matches.next().is_none())
        .ok_or(Failure::config())?;
    if workspace.path.trim().is_empty() {
        return Err(Failure::config());
    }
    let cwd = anywhere_engine_store::store::workspace::cwd(config, id)
        .map(str::to_owned)
        .unwrap_or(workspace.path);
    Ok((workspace.device, cwd))
}

impl Permission {
    pub(super) fn from_effective(config: &EffectiveConfig) -> Result<Self, Failure> {
        Self::parse(
            config
                .value
                .get("permission")
                .cloned()
                .unwrap_or(Value::Null),
        )
    }

    pub(super) fn paths_for(&self, device_id: &str) -> &Paths {
        self.device_paths.get(device_id).unwrap_or(&self.paths)
    }

    pub(super) fn parse(value: Value) -> Result<Self, Failure> {
        let permission: Self = serde_json::from_value(value).map_err(|_| Failure::config())?;
        if permission._description.is_empty()
            || permission.rules.iter().any(|rule| {
                !valid_selector(&rule.tools)
                    || rule
                        .agents
                        .as_deref()
                        .is_some_and(|role| !matches!(role, "main" | "subagent" | "*"))
                    || rule.matches.as_ref().is_some_and(|matches| {
                        matches.iter().any(|(name, pattern)| {
                            name.is_empty() || pattern.len() > 4096 || pattern.contains('\0')
                        })
                    })
            })
        {
            return Err(Failure::config());
        }
        Ok(permission)
    }

    pub(super) fn rules_for(
        &self,
        operation: Operation,
        path: Option<&str>,
        is_main: bool,
    ) -> impl Iterator<Item = (usize, Decision)> + '_ {
        self.rules_for_name(operation.name(), Some(path.unwrap_or_default()), is_main)
    }

    pub(super) fn rules_for_name(
        &self,
        name: &'static str,
        path: Option<&str>,
        is_main: bool,
    ) -> impl Iterator<Item = (usize, Decision)> + '_ {
        // PM-02 matches the call argument, preserving its relative/absolute form.
        // Separators and a leading `./` are normalized as in the baseline matcher.
        let accepts_path = path.is_some();
        let path = path.unwrap_or_default().replace('\\', "/");
        let mut leading = path.as_str();
        while let Some(rest) = leading.strip_prefix("./") {
            leading = rest;
        }
        let path = leading.to_owned();
        let role = if is_main { "main" } else { "subagent" };
        self.rules
            .iter()
            .enumerate()
            .filter_map(move |(index, rule)| {
                let agents = rule.agents.as_deref().unwrap_or("*");
                if (agents != "*" && agents != role) || (rule.tools != "*" && write_group(&rule.tools) != write_group(name)) {
                    return None;
                }
                if rule.matches.as_ref().is_some_and(|matches| {
                    !matches.iter().all(|(matcher, pattern)| {
                        accepts_path
                            && matcher == "path_matches"
                            && super::paths::glob(&path, pattern)
                    })
                }) {
                    return None;
                }
                Some((index, rule.decision))
            })
    }

    pub(super) fn disposition(&self, redline: bool) -> &'static str {
        match (self.presence, self.attitude, redline) {
            (_, Attitude::AiReview, false) => {
                "AI approval is required but unavailable. Do not proceed without approval."
            }
            (Presence::Attended, Attitude::Cautious | Attitude::Proceed, _) => {
                "Human approval is required but unavailable. Do not proceed without approval."
            }
            _ => "Human approval is required and no approver is available.",
        }
    }
}

fn section<T: DeserializeOwned>(
    config: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<T, Failure> {
    serde_json::from_value(config.get(key).cloned().unwrap_or(Value::Null))
        .map_err(|_| Failure::config())
}

fn valid_selector(name: &str) -> bool {
    name == "*" || (!name.is_empty() && !name.contains('*'))
}

/// TL-37: resolve this agent's built-in tool selection for one tool name.
/// Omission, `null` and the literal "all" select the full set. An empty array
/// selects nothing. A pure plain array is an exact set; a pure `!`-prefixed
/// array is the full set minus the exclusions. A malformed selection (mixed
/// forms, non-strings, blank names) is a configuration fault (`Err`).
pub(crate) fn tool_selected(config: &EffectiveConfig, name: &str) -> Result<bool, ()> {
    let Some(value) = config.value.get("tools").filter(|value| !value.is_null()) else {
        return Ok(true);
    };
    if value.as_str() == Some("all") {
        return Ok(true);
    }
    let Some(items) = value.as_array() else {
        return Err(());
    };
    if items.is_empty() {
        return Ok(false);
    }
    let mut names: Vec<(&str, bool)> = Vec::with_capacity(items.len());
    for item in items {
        let Some(text) = item.as_str() else {
            return Err(());
        };
        let stripped = text.strip_prefix('!').unwrap_or(text);
        if stripped.is_empty() {
            return Err(());
        }
        names.push((stripped, text.starts_with('!')));
    }
    if names.iter().all(|(_, excluded)| *excluded) {
        Ok(!names.iter().any(|(plain, _)| write_group(plain) == write_group(name)))
    } else if names.iter().all(|(_, excluded)| !*excluded) {
        Ok(names.iter().any(|(plain, _)| write_group(plain) == write_group(name)))
    } else {
        Err(())
    }
}

/// TL-05: these wire names share one product-facing grant.
pub(super) fn write_group(name: &str) -> &str {
    match name {
        "Edit" | "apply_patch" => "Write",
        _ => name,
    }
}
