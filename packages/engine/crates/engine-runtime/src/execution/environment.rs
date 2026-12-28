//! CF-19: compare the declared environment at the final before_model boundary.

use std::{collections::BTreeMap, fmt::Write};

use anywhere_engine_core::SystemReminder;
use anywhere_engine_store::store::{ToolSourceStatus, ToolSources, ToolState, subagent_prompt_models};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::run_state::IntakeError;
use super::WorkspaceDeviceInfo;

pub(super) const SOURCE: &str = "environment";
const VERSION: u32 = 1;
/// The reference spelling the Store chose for each catalogue entry (CF-19).
const SUBLEVEL_REF: &str = anywhere_engine_store::store::SUBAGENT_MODEL_REFERENCE;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Snapshot {
    version: u32,
    model: Model,
    permission: String,
    workspaces: BTreeMap<String, Workspace>,
    location: Location,
    workspace_fallback_request_id: Option<String>,
    unavailable: BTreeMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Model {
    identity: String,
    capability: String,
    /// What makes this "the same model" between two snapshots (CF-19). The
    /// `identity` is a display spelling — a catalogue label or a bare model
    /// name — and two providers can serve the same name, so it cannot alone
    /// decide whether a `model_switch` happened. The comparison key is the
    /// catalogue `id` when there is one, else `provider/name`. It is never
    /// shown to the model. Absent on snapshots written before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
    #[serde(default)]
    catalogue_format: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    subagent_models: Vec<Value>,
}

/// Two snapshots describe the same model when everything the model is told
/// is the same. The comparison `key` is deliberately not part of this: a
/// snapshot written before it existed has none, and that alone is not a
/// change. Whether the connection changed is decided separately, from two
/// present keys, in `notice`.
impl PartialEq for Model {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.capability == other.capability
            && self.catalogue_format == other.catalogue_format
            && self.subagent_models == other.subagent_models
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Workspace {
    name: String,
    path: String,
    device_id: String,
    device: Option<Device>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Device {
    name: String,
    description: String,
    os: String,
    shell: String,
    shell_syntax: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Location {
    workspace_id: String,
    device_id: String,
    cwd: String,
    available: bool,
}

#[derive(Deserialize)]
struct WorkspaceFallback<'a> {
    request_id: &'a str,
    reason: &'a str,
    previous_workspace_id: &'a str,
    workspace_id: &'a str,
    applied: bool,
}

pub(super) struct Notice {
    pub(super) title: String,
    pub(super) messages: Vec<SystemReminder>,
    pub(super) snapshot: Value,
}

pub(super) fn notice(
    config: &Map<String, Value>,
    is_main: bool,
    sources: &ToolSources,
    state: &ToolState,
    device_info: Option<&BTreeMap<String, WorkspaceDeviceInfo>>,
) -> Result<Option<Notice>, IntakeError> {
    let previous = state
        .get(SOURCE)
        .and_then(|entry| Snapshot::deserialize(&entry.value).ok())
        .filter(|snapshot| snapshot.version == VERSION);
    let fallback = state
        .get("workspace_fallback")
        .and_then(|entry| WorkspaceFallback::deserialize(&entry.value).ok())
        .filter(|result| result.reason == "device_removed" && !result.request_id.is_empty());
    let current = Snapshot::declared(config, is_main, sources, fallback.as_ref(), device_info);
    let mut reminders = Vec::new();
    let mut push = |kind: &str, title: &str, body: String| {
        reminders.push(SystemReminder {
            kind: kind.into(),
            title: title.into(),
            content: format!("## {title}\n\n{body}"),
            ..SystemReminder::default()
        });
    };
    let model = &current.model;
    let permission = || {
        if current.permission.trim().is_empty() {
            "No permission description was provided.".to_owned()
        } else {
            current.permission.clone()
        }
    };
    let new_fallback = fallback.as_ref().filter(|result| {
        previous
            .as_ref()
            .and_then(|snapshot| snapshot.workspace_fallback_request_id.as_deref())
            != Some(result.request_id)
    });
    let list_changed = previous.as_ref().is_none_or(|old| old.workspaces != current.workspaces);
    let switched_location = || {
        if list_changed {
            // The preceding notice already shows the current folder and device.
            format!("Current workspace: {}. See the workspace list above.", specified(&current.location.workspace_id))
        } else {
            current.workspace_text(true)
        }
    };
    match &previous {
        None => {
            push(
                "model_init",
                "Current Model",
                model.with_catalogue(
                    format!(
                        "- Model: {}\n- Input capability: {}",
                        code(&model.identity),
                        model.capability,
                    ),
                    is_main,
                ),
            );
            push("permission_init", "Current Permission", permission());
            push("workspace_init", "Current Workspace", current.workspace_text(false));
        }
        Some(previous) => {
            // A connection change under the same display name is a switch too
            // (CF-19): two providers can serve one model name, and without a
            // catalogue `id` the name alone is not an identity. Only two
            // present keys decide it — a snapshot without one is not a change.
            let other_connection = matches!(
                (model.key.as_deref(), previous.model.key.as_deref()),
                (Some(current), Some(prior)) if current != prior
            );
            if model != &previous.model || other_connection {
                // The display spelling is one copyable name with no protocol in
                // it, so a provider change under the same name shows as the
                // same word twice. Say what actually changed without naming the
                // connection: the model is told it now runs elsewhere, not where.
                let text = if model.identity != previous.model.identity {
                    format!(
                        "- Previous model: {}\n- Current model: {}\n- Input capability: {}",
                        code(&previous.model.identity),
                        code(&model.identity),
                        model.capability
                    )
                } else if other_connection {
                    format!(
                        "- Model: {}\n- Input capability: {}\n\nThe model is now served through a different connection; the model itself has not changed.",
                        code(&model.identity), model.capability,
                    )
                } else if model.capability != previous.model.capability {
                    format!(
                        "- Model: {}\n- Input capability changed from {} to {}",
                        code(&model.identity),
                        code(&previous.model.capability),
                        code(&model.capability)
                    )
                } else {
                    format!(
                        "- Model: {}\n- Input capability: {}\n\nSubagent models updated.",
                        code(&model.identity), model.capability,
                    )
                };
                push(
                    "model_switch",
                    "Model Switched",
                    model.with_catalogue(text, is_main),
                );
            }
            if current.permission != previous.permission {
                push("permission_switch", "Permission Switched", permission());
            }
            if list_changed {
                push(
                    "workspace_list_change",
                    "Available Workspaces Changed",
                    current.workspace_text(false),
                );
            }
            if current.location != previous.location && new_fallback.is_none() {
                push(
                    "workspace_switch",
                    "Workspace Switched",
                    switched_location(),
                );
            }
        }
    }
    if let Some(result) = new_fallback {
        let (title, text) = if result.applied {
            (
                "Workspace Fallback Applied",
                format!(
                    "Parent fallback workspace {} was selected.",
                    code(result.workspace_id)
                ),
            )
        } else {
            (
                "Workspace Unavailable at Follow-up",
                "No valid parent fallback was available.".into(),
            )
        };
        push(
            "workspace_switch",
            title,
            format!(
                "The device for previous workspace {} had been removed. {text}\n\n{}",
                code(result.previous_workspace_id),
                switched_location(),
            ),
        );
    }
    for (name, reason) in &current.unavailable {
        if previous
            .as_ref()
            .and_then(|snapshot| snapshot.unavailable.get(name))
            != Some(reason)
        {
            let reason_text = if reason == "mcp_parameter_conflict" {
                "A STDIO MCP tool declares the top-level `$device_id` parameter, which the engine reserves for device routing. The source was not loaded.".to_owned()
            } else {
                code(reason)
            };
            push(
                "tool_unavailable",
                "Tool Source Unavailable",
                format!("- Tool source: {}\n- Reason: {reason_text}", code(name)),
            );
        }
    }
    if let Some(previous) = &previous {
        for name in previous.unavailable.keys() {
            if configured_sources(config).any(|configured| configured == name)
                && sources
                    .get(name)
                    .is_some_and(|source| source.status == ToolSourceStatus::Ok)
            {
                push(
                    "tool_recovered",
                    "Tool Source Recovered",
                    format!("- Tool source: {}", code(name)),
                );
            }
        }
    }
    if reminders.is_empty() {
        return Ok(None);
    }
    let title = match reminders.as_slice() {
        [only] => only.title.clone(),
        _ => "Environment Notice".into(),
    };
    let snapshot = serde_json::to_value(current).map_err(|_| IntakeError::InvalidProjection)?;
    Ok(Some(Notice {
        title,
        messages: reminders,
        snapshot,
    }))
}

impl Snapshot {
    fn declared(
        config: &Map<String, Value>,
        is_main: bool,
        sources: &ToolSources,
        fallback: Option<&WorkspaceFallback<'_>>,
        device_info: Option<&BTreeMap<String, WorkspaceDeviceInfo>>,
    ) -> Self {
        let model = config.get("model").unwrap_or(&Value::Null);
        let model_name = model["name"]
            .as_str()
            .filter(|name| !name.is_empty())
            .unwrap_or("unknown");
        // CF-19: the current-model line uses the catalogue's display name for
        // this model when it has one, so the model sees one spelling of a model
        // across the whole notice. The declared model name is the fallback.
        let identity = config
            .get("models")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .find(|entry| {
                entry["id"].as_str().is_some_and(|id| !id.is_empty()) && entry["id"].as_str() == model["id"].as_str()
            })
            .and_then(|entry| {
                entry["label"].as_str().filter(|label| !label.trim().is_empty()).or_else(|| entry["name"].as_str())
            })
            .map(str::to_owned)
            .unwrap_or_else(|| model_name.to_owned());
        // The comparison key (CF-19): the catalogue `id` when the model has
        // one, else the provider and name together. Never shown to the model.
        let key = model["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(|id| format!("id:{id}"))
            .unwrap_or_else(|| {
                format!("{}/{}", model["provider"].as_str().unwrap_or_default(), model_name)
            });
        let inputs = model["input_types"].as_array();
        let types: Vec<_> = ["text", "image", "audio", "video"]
            .into_iter()
            .filter(|family| {
                inputs
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .any(|mime| {
                        mime.split_once('/')
                            .is_some_and(|(prefix, _)| prefix.eq_ignore_ascii_case(family))
                    })
            })
            .collect();
        let capability = if types.is_empty() {
            "text".into()
        } else {
            types.join(", ")
        };
        let permission = config
            .get("permission")
            .map_or_else(String::new, |value| field(value, "description"));
        let devices = config
            .get("devices")
            .and_then(|value| value["list"].as_array());
        let section = config.get("workspaces").unwrap_or(&Value::Null);
        let workspaces: BTreeMap<_, _> = section["list"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| {
                let id = item["id"].as_str().filter(|id| !id.is_empty())?;
                let device_id = field(item, "device");
                let device = devices
                    .into_iter()
                    .flatten()
                    .find(|device| {
                        !device_id.is_empty() && device["id"].as_str() == Some(&device_id)
                    })
                    .map(|device| {
                        // Only the three verified fields overlay this declaration.
                        // Keep the committed configuration shared and untouched.
                        let info = device_info.and_then(|observed| observed.get(&device_id));
                        Device {
                            name: field(device, "name"),
                            description: field(device, "description"),
                            os: info.map_or_else(|| field(device, "os"), |i| i.os.clone()),
                            shell: info.map_or_else(|| field(device, "shell"), |i| i.shell.clone()),
                            shell_syntax: info.map_or_else(|| field(device, "shell_syntax"), |i| i.shell_syntax.clone()),
                        }
                    });
                Some((
                    id.to_owned(),
                    Workspace {
                        name: field(item, "name"),
                        path: field(item, "path"),
                        device_id,
                        device,
                    },
                ))
            })
            .collect();
        let workspace_id = field(section, "active");
        let workspace = workspaces.get(&workspace_id);
        let cwd = anywhere_engine_store::store::workspace::cwd(config, &workspace_id)
            .unwrap_or_else(|| workspace.map_or("", |space| &space.path))
            .to_owned();
        let location = Location {
            workspace_id,
            device_id: workspace.map_or_else(String::new, |space| space.device_id.clone()),
            available: workspace.is_some_and(|space| space.device.is_some())
                && !cwd.trim().is_empty(),
            cwd,
        };
        let unavailable = configured_sources(config)
            .filter_map(|name| {
                let source = sources
                    .get(name)
                    .filter(|source| source.status == ToolSourceStatus::Failed)?;
                // The adapter owns the public reason. Connection fields and detail stay private.
                Some((name.into(), source.reason.as_ref()?.clone()))
            })
            .collect();
        let subagent_models = if is_main {
            subagent_prompt_models(config)
        } else {
            Vec::new()
        };
        Self {
            version: VERSION,
            model: Model {
                identity,
                capability: format!("{capability} input"),
                key: Some(key),
                catalogue_format: u8::from(!subagent_models.is_empty()),
                subagent_models,
            },
            permission,
            workspaces,
            location,
            workspace_fallback_request_id: fallback.map(|result| result.request_id.into()),
            unavailable,
        }
    }

    fn workspace_text(&self, current_only: bool) -> String {
        let location = &self.location;
        // Primary device first; stable IDs keep ordering independent of labels.
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for (id, space) in &self.workspaces {
            if !current_only || id == &location.workspace_id {
                groups.entry((space.device_id != location.device_id, &space.device_id))
                    .or_default().push((id, space));
            }
        }
        let mut text = String::new();
        if !self.workspaces.contains_key(&location.workspace_id) {
            let _ = writeln!(text, "- Primary workspace: {}\n- Device ID: {}\n- Current Working Directory: {}",
                specified(&location.workspace_id), specified(&location.device_id), specified(&location.cwd));
        }
        for ((_, device_id), mut spaces) in groups {
            if !text.is_empty() { text.push('\n'); }
            let _ = write!(text, "### Device ID: {}", specified(device_id));
            if let Some(device) = &spaces[0].1.device {
                if !device.name.is_empty() && device.name != *device_id {
                    let _ = write!(text, " — {}", code(&device.name));
                }
                if !device.description.is_empty() {
                    let _ = write!(text, " ({})", code(&device.description));
                }
                for (field, value) in device.details() {
                    let _ = write!(text, "\n- {field}: {}", code(value));
                }
            } else {
                text.push_str(" (unavailable)");
            }
            spaces.sort_by_key(|(id, _)| *id != &location.workspace_id);
            for (id, space) in spaces {
                let primary = id == &location.workspace_id;
                let role = if primary { "Primary" } else { "Other" };
                let _ = write!(text, "\n- {role} workspace ID: {}", code(id));
                if !space.name.is_empty() && space.name != *id {
                    let _ = write!(text, " — {}", code(&space.name));
                }
                if primary {
                    let _ = write!(text, "\n  - Current Working Directory: {}", specified(&location.cwd));
                    if space.path == location.cwd && !space.path.is_empty() {
                        text.push_str(" (workspace root)");
                        continue;
                    }
                }
                let _ = write!(text, "\n  - Workspace root: {}", specified(&space.path));
            }
            text.push('\n');
        }
        text.push_str(if location.available {
            "\nRelative paths and commands use the primary workspace's current directory."
        } else {
            "\nThe primary workspace is unavailable; relative file and command tools have no default location. You can still reply."
        });
        text
    }
}

impl Model {
    fn with_catalogue(&self, mut body: String, is_main: bool) -> String {
        if !is_main {
            return body;
        }
        if self.subagent_models.is_empty() {
            body.push_str("\n\nNo models are available for subagents.");
        } else {
            // CF-19: every entry shows exactly the spelling its choices use, so
            // copying a choice from here can never be refused for its spelling.
            let example = self.subagent_models.iter().find_map(|model| {
                let reference = model[SUBLEVEL_REF].as_str()?;
                let level = model["thinking_levels"].as_array()?.first()?["id"].as_str()?;
                Some(format!("{reference}:{level}"))
            });
            let _ = write!(body, "\n\n### Available models for subagents\n\nFor automatic selection, use a listed `model:level` choice");
            if let Some(example) = example {
                let _ = write!(body, " (for example {})", code(&example));
            }
            body.push_str(".\n");
            for model in &self.subagent_models {
                let Some(id) = model["id"].as_str() else { continue };
                let reference = model[SUBLEVEL_REF].as_str().unwrap_or(id);
                let label = model["label"].as_str().unwrap_or(reference);
                let _ = write!(body, "\n- **{}**", code(label));
                if reference != label {
                    // A shared display name: the id is the only unambiguous spelling.
                    let _ = write!(body, "\n  - Model ID: {}", code(reference));
                }
                if let Some(description) = model["description"].as_str().filter(|text| !text.trim().is_empty()) {
                    let _ = write!(body, "\n  - Use: {}", markdown_inline(description));
                }
                if let Some(window) = model["context_window_tokens"].as_u64() {
                    let _ = write!(body, "\n  - Context window: {window} tokens");
                }
                let types = model["input_types"].as_array().into_iter().flatten()
                    .filter_map(Value::as_str).map(code).collect::<Vec<_>>();
                if !types.is_empty() {
                    let _ = write!(body, "\n  - Input types: {}", types.join(", "));
                }
                let levels = model["thinking_levels"].as_array().into_iter().flatten()
                    .filter_map(|level| level["id"].as_str())
                    .map(|level| code(&format!("{reference}:{level}"))).collect::<Vec<_>>();
                if levels.is_empty() {
                    body.push_str("\n  - Model choices: none available for explicit selection");
                } else {
                    let _ = write!(body, "\n  - Model choices: {}", levels.join(", "));
                }
            }
        }
        body
    }
}

fn markdown_inline(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.trim().chars() {
        match character {
            '\r' | '\n' => escaped.push(' '),
            '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '&' | '~' => {
                escaped.push('\\');
                escaped.push(character);
            }
            _ => escaped.push(character),
        }
    }
    escaped
}

impl Device {
    fn details(&self) -> impl Iterator<Item = (&'static str, &str)> {
        [("OS", &self.os), ("Shell", &self.shell), ("Shell syntax", &self.shell_syntax)]
            .into_iter()
            .map(|(label, text)| (label, if text.trim().is_empty() { "Unspecified" } else { text.as_str() }))
    }
}

fn configured_sources(config: &Map<String, Value>) -> impl Iterator<Item = &str> {
    config
        .get("mcps")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| item["name"].as_str())
}

fn field(value: &Value, key: &str) -> String {
    value[key].as_str().unwrap_or_default().into()
}

fn specified(value: &str) -> String {
    if value.is_empty() {
        "Unspecified".into()
    } else {
        code(value)
    }
}

fn code(value: &str) -> String {
    let text = value.replace('\r', "\\r").replace('\n', "\\n");
    let mut max = 0;
    let mut count = 0;
    for c in text.chars() {
        if c == '`' {
            count += 1;
            max = max.max(count);
        } else {
            count = 0;
        }
    }
    let fence = "`".repeat(max + 1);
    let pad = if max > 0 || text.starts_with(' ') || text.ends_with(' ') {
        " "
    } else {
        ""
    };
    format!("{fence}{pad}{text}{pad}{fence}")
}

#[cfg(test)]
mod tests;
