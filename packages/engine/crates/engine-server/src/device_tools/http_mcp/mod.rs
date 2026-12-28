//! Source catalogue and Run adapter for Engine-direct and Device MCP.

pub(super) mod fixed;
mod images;
mod package;
pub(super) mod schema;
#[cfg(test)]
mod tests;
mod transport;

use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::{
    execution::{
        ApprovedTool, ApprovedToolAuthorization, DispatchFence, ToolAuthorization, ToolCompletion,
        ToolPreparation, ToolSuspension,
    },
    message_codec::encode_fields,
    model_http::{ResponsesTool, parse_http_endpoint, wire_tool_name},
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{
    ApprovalReviewer, ApprovedAction, ExternalWaitBlock, McpToolDeclaration as DeclaredTool,
    McpToolOperation as Operation, ToolCatalogue, ToolSourceResolution, ToolSourceStatus,
    ToolSources, ToolState,
    anywhere_mcp_state, mcp_identifier as identifier,
};
use futures_util::future::join_all;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{
    BoundDeviceTools, DevicePrincipal, Failure, OpenCredential, approval,
    config::{self, Attitude, Decision, Permission, Presence},
};
use transport::{Borrowed, Endpoint, Fault};

pub(super) use fixed::Prepared as FixedPreparation;
pub(super) use transport::Pool;

const KIND: &str = "mcp";
const PROTOCOL: &str = "anywhere-v2";
const ANYWHERE_PROTOCOL: &str = "anywhere-v1";
/// TL-10: the longest `timeout_result` a block may carry. One line for the model.
const TIMEOUT_RESULT_MAX_CHARS: usize = 1024;
const ANYWHERE_INPUT: &str = "anywhere/input";
const DEFAULT_TIMEOUT_S: f64 = 30.0;
const MAX_TIMEOUT_S: f64 = 300.0;
const MAX_SOURCE_BYTES: usize = 4 * 1024 * 1024;
const MAX_HEADERS: usize = 64;
const HUMAN_TIMEOUT: Duration = Duration::from_secs(600);
const RESERVED_META: &[&str] = &[
    "session_id",
    "agent_id",
    "run_id",
    "call_id",
    "role",
    "permission",
    "workspace",
    "state",
    ANYWHERE_INPUT,
];

/// Longest provider-declared title kept for display. TL-04 bounds built-in
/// titles at 24 characters; an MCP server may report anything, so the engine
/// keeps a bounded prefix at a UTF-8 boundary rather than refusing the tool.
const MAX_TITLE_BYTES: usize = 4096;

/// The display title exactly as every consumer sees it: the server's declared
/// title, bounded at a UTF-8 boundary. The same value feeds the model
/// catalogue, the live `tool_call` preview and the persisted `ToolCall`, so
/// live and history cannot disagree. An absent or whitespace-only title stays
/// absent — the engine never invents a name (TL-04). Other whitespace is the
/// server's own text and is kept verbatim.
fn display_title(title: &str) -> Option<String> {
    if title.trim().is_empty() {
        return None;
    }
    let end = title.floor_char_boundary(title.len().min(MAX_TITLE_BYTES));
    Some(title[..end].to_owned())
}

fn declare_tool(source: &str, definition: &Value) -> Result<DeclaredTool, Fault> {
    let tool = DeclaredTool::from_mcp(source, definition).ok_or(Fault::InvalidResponse)?;
    if tool.supports_input_protocol() && !schema::supported(&tool.input_schema) {
        return Err(Fault::InvalidResponse);
    }
    Ok(tool)
}

fn model_tool(tool: DeclaredTool, transport: SourceTransport) -> Option<ResponsesTool> {
    let (tag, parameters) = match transport {
        SourceTransport::Http => ("[HTTP MCP]", tool.input_schema),
        SourceTransport::Stdio => (
            "[STDIO MCP]",
            schema::stdio_parameters(&tool.input_schema).ok()?,
        ),
    };
    Some(ResponsesTool {
        custom_grammar: None,
        name: tool.name,
        description: format!("{}\n\n{tag}", tool.description),
        parameters,
        side_effect: !tool.read_only,
        inbox_wait_only: false,
        title: display_title(&tool.title),
    })
}

fn device_ids(config: &EffectiveConfig) -> Vec<String> {
    config.value.get("devices").and_then(|value| value.get("list"))
        .and_then(Value::as_array).into_iter().flatten()
        .filter_map(|device| device.get("id").and_then(Value::as_str))
        .map(str::to_owned).collect()
}

#[derive(Clone, Copy)]
enum SourceTransport {
    Http,
    Stdio,
}

impl SourceTransport {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "http" => Some(Self::Http),
            "stdio" => Some(Self::Stdio),
            _ => None,
        }
    }
}

#[derive(Clone)]
struct Source {
    name: String,
    transport: SourceTransport,
    raw: Map<String, Value>,
}

impl Source {
    fn configured(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig) -> Vec<Self> {
        let Some(raw) = config.value.get("mcps") else {
            return Vec::new();
        };
        let Ok(Value::Array(items)) = open_shape(bound.secrets, raw) else {
            return Vec::new();
        };
        items
            .into_iter()
            .filter_map(|item| {
                let Value::Object(raw) = open_shape(bound.secrets, &item).ok()? else {
                    return None;
                };
                let name = string(bound.secrets, raw.get("name")?).ok()?.to_string();
                if !identifier(&name) {
                    return None;
                }
                let transport = SourceTransport::parse(&string(bound.secrets, raw.get("transport")?).ok()?)?;
                Some(Self { name, transport, raw })
            })
            .collect()
    }

    fn uses_device(&self) -> bool {
        matches!(self.transport, SourceTransport::Stdio) || self.raw.contains_key("device")
    }

    fn declared_tools(&self) -> Result<Option<Vec<DeclaredTool>>, Fault> {
        let Some(tools) = self.raw.get("tools") else {
            return Ok(None);
        };
        let tools = tools.as_array().ok_or(Fault::InvalidConfig)?;
        if tools.len() > 1024 {
            return Err(Fault::Capacity);
        }
        tools.iter()
            .map(|tool| declare_tool(&self.name, tool).map_err(|_| Fault::InvalidConfig))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    fn stage_timeouts(&self, secrets: &dyn OpenCredential) -> Result<StageTimeouts, Fault> {
        let Some(stages) = self.raw.get("timeouts") else {
            return Ok(StageTimeouts::default());
        };
        let stages = open_shape(secrets, stages)?;
        let stages = stages.as_object().ok_or(Fault::InvalidConfig)?;
        let stage_timeout = |key| {
            stages.get(key).map(|value| {
                let seconds = value.as_f64().ok_or(Fault::InvalidConfig)?;
                Duration::try_from_secs_f64(seconds)
                    .ok()
                    .filter(|_| seconds > 0.0)
                    .map(|timeout| timeout.max(Duration::from_nanos(1)))
                    .ok_or(Fault::InvalidConfig)
            }).transpose()
        };
        Ok(StageTimeouts {
            initialize: stage_timeout("initialize_s")?,
            list_tools: stage_timeout("list_tools_s")?,
            call_tool: stage_timeout("call_tool_s")?,
        })
    }

    fn endpoint(&self, secrets: &dyn OpenCredential) -> Result<Endpoint, Fault> {
        let url = string(secrets, self.raw.get("url").ok_or(Fault::InvalidConfig)?)?;
        let url = parse_http_endpoint(&url).ok_or(Fault::InvalidConfig)?;
        let timeout = self
            .raw
            .get("timeout_s")
            .map(|value| {
                let decoded = open_shape(secrets, value)?;
                decoded.as_f64().ok_or(Fault::InvalidConfig)
            })
            .transpose()?
            .unwrap_or(DEFAULT_TIMEOUT_S);
        if !timeout.is_finite() || !(0.0..=MAX_TIMEOUT_S).contains(&timeout) || timeout == 0.0 {
            return Err(Fault::InvalidConfig);
        }
        let timeout = Duration::try_from_secs_f64(timeout)
            .ok()
            .filter(|value| !value.is_zero())
            .ok_or(Fault::InvalidConfig)?;
        let stateful = self
            .raw
            .get("stateful")
            .map(|value| {
                open_shape(secrets, value)?
                    .as_bool()
                    .ok_or(Fault::InvalidConfig)
            })
            .transpose()?
            .unwrap_or(false);
        let mut headers = HeaderMap::new();
        if let Some(value) = self.raw.get("headers") {
            let Value::Object(fields) = open_shape(secrets, value)? else {
                return Err(Fault::InvalidConfig);
            };
            if fields.len() > MAX_HEADERS {
                return Err(Fault::InvalidConfig);
            }
            for (name, value) in fields {
                let name =
                    HeaderName::from_bytes(name.as_bytes()).map_err(|_| Fault::InvalidConfig)?;
                if matches!(
                    name.as_str(),
                    "accept"
                        | "content-type"
                        | "content-length"
                        | "transfer-encoding"
                        | "host"
                        | "connection"
                        | "mcp-session-id"
                        | "mcp-protocol-version"
                ) || headers.contains_key(&name)
                {
                    return Err(Fault::InvalidConfig);
                }
                let value = string(secrets, &value)?;
                if value.len() > 8192 || value.chars().any(char::is_control) {
                    return Err(Fault::InvalidConfig);
                }
                let mut value =
                    HeaderValue::from_bytes(value.as_bytes()).map_err(|_| Fault::InvalidConfig)?;
                value.set_sensitive(true);
                headers.insert(name, value);
            }
        }
        let stages = self.stage_timeouts(secrets)?;
        Ok(Endpoint {
            url,
            timeout,
            initialize_timeout: stages.initialize,
            list_tools_timeout: stages.list_tools,
            call_tool_timeout: stages.call_tool,
            stateful,
            headers,
        })
    }
}

#[derive(Default)]
struct StageTimeouts {
    initialize: Option<Duration>,
    list_tools: Option<Duration>,
    call_tool: Option<Duration>,
}

fn string(
    secrets: &dyn OpenCredential,
    value: &Value,
) -> Result<zeroize::Zeroizing<String>, Fault> {
    if let Some(plain) = value.as_str() {
        Ok(zeroize::Zeroizing::new(plain.to_owned()))
    } else {
        secrets.open(value).ok_or(Fault::InvalidConfig)
    }
}

fn open_shape(secrets: &dyn OpenCredential, value: &Value) -> Result<Value, Fault> {
    if value.get("$secret").is_some() {
        let clear = secrets.open(value).ok_or(Fault::InvalidConfig)?;
        serde_json::from_str(&clear).map_err(|_| Fault::InvalidConfig)
    } else {
        Ok(value.clone())
    }
}

fn open_meta(secrets: &dyn OpenCredential, value: Value) -> Result<Value, Fault> {
    match value {
        Value::Object(ref object) if object.contains_key("$secret") => secrets
            .open(&value)
            .map(|mut clear| Value::String(std::mem::take(&mut *clear)))
            .ok_or(Fault::InvalidConfig),
        Value::Object(object) => object
            .into_iter()
            .map(|(key, value)| Ok((key, open_meta(secrets, value)?)))
            .collect::<Result<Map<_, _>, Fault>>()
            .map(Value::Object),
        Value::Array(values) => values
            .into_iter()
            .map(|value| open_meta(secrets, value))
            .collect::<Result<Vec<_>, Fault>>()
            .map(Value::Array),
        value => Ok(value),
    }
}

/// Whether resolving the tool sources at this boundary would contact any
/// of them: a configured source whose declaration changed or was never
/// resolved. Synchronous, and the same comparison `discover` makes, so a
/// boundary this answers `false` for resolves without any `await` that could
/// let the configuration's product change underneath a merged read.
pub(super) fn sources_settled(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig, prior: &ToolCatalogue) -> bool {
    let configured = Source::configured(bound, config);
    let current = prior.as_sources();
    let mut seen = HashSet::new();
    configured.iter().all(|source| {
        if !seen.insert(&source.name) {
            return true;
        }
        let duplicate = configured.iter().filter(|candidate| candidate.name == source.name).count() != 1;
        let definition = if duplicate { Err(Fault::Conflict) } else { source.declared_tools() };
        let previous = current.and_then(|sources| sources.get(&source.name));
        source_unchanged(source, previous, &definition)
    })
}

/// One source's declaration against what the catalogue already resolved.
fn source_unchanged(source: &Source, previous: Option<&ToolSourceResolution>, definition: &Result<Option<Vec<DeclaredTool>>, Fault>) -> bool {
    previous.is_some_and(|row| match definition {
        Ok(None) => !pre_resolved(row)
            && (!matches!(source.transport, SourceTransport::Stdio) || !has_reserved_parameter(row)),
        Ok(Some(tools)) => pre_resolved(row) && row.tools.as_ref().is_some_and(|previous| {
            tools.len() == previous.len() && tools.iter().zip(previous).all(|(tool, old)| {
                serde_json::to_value(tool).is_ok_and(|definition| definition == *old)
            })
        }),
        Err(_) => false,
    })
}

pub(super) async fn discover(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    prior: &ToolCatalogue,
    preparation: &ToolPreparation<'_>,
    step: u64,
) -> Vec<ToolSourceResolution> {
    let configured = Source::configured(bound, config);
    let current = prior.as_sources();
    let mut occupied: HashSet<_> = bound
        .tools
        .declarations(config, bound.is_main())
        .into_iter()
        .map(|tool| wire_tool_name(&tool.name))
        .collect();
    let mut resolved: Vec<_> = current.into_iter().flat_map(ToolSources::values)
        .filter(|row| row.kind == KIND && !configured.iter().any(|source| source.name == row.name))
        .map(|row| ToolSourceResolution {
            name: row.name.clone(),
            kind: row.kind.clone(),
            status: ToolSourceStatus::Removed,
            tools: None,
            reason: None,
            detail: None,
        })
        .collect();
    let mut seen = HashSet::new();
    let mut pending = Vec::new();
    for source in &configured {
        if !seen.insert(&source.name) {
            continue;
        }
        let declared = source.raw.contains_key("tools");
        let definition = if configured.iter().filter(|candidate| candidate.name == source.name).count() != 1 { Err(Fault::Conflict) } else { source.declared_tools() };
        let previous = current.and_then(|sources| sources.get(&source.name));
        let unchanged = source_unchanged(source, previous, &definition);
        if unchanged {
            if let Some(tools) = previous.and_then(|row| row.tools.as_ref()) {
                occupied.extend(tools.iter().filter(|tool| DeclaredTool::stored_supports_input_protocol(tool))
                    .filter_map(|tool| tool["name"].as_str()).map(wire_tool_name));
            }
            continue;
        }
        pending.push((source, declared, definition));
    }
    if pending.is_empty() {
        return resolved;
    }
    let principal = if pending.iter().any(|(source, _, definition)| {
        matches!(definition, Ok(None)) && prior.discovered(&source.name).is_none()
    }) {
        bound.principal(config).await.ok()
    } else {
        None
    };
    let discoveries = join_all(pending.into_iter().map(|(source, declared, definition)| {
        let principal = &principal;
        async move {
            let row = match definition {
                Ok(Some(tools)) => source_resolution(source, declared, Ok((tools, None, None))),
                Ok(None) => match prior.discovered(&source.name) {
                    Some(cached) => cached.clone(),
                    None => {
                        let discovery = resolve_new_source(bound, config, source, preparation, step, principal.as_ref()).await;
                        let mut row = source_resolution(source, declared, discovery);
                        row.detail.get_or_insert_with(Map::new).insert("discovered".into(), json!(true));
                        row
                    }
                },
                Err(fault) => source_resolution(source, declared, Err(fault)),
            };
            (source, declared, row)
        }
    })).await;

    // Network discovery runs concurrently. Resolve name conflicts and record
    // results in configuration order, irrespective of response order.
    for (source, declared, mut row) in discoveries {
        let previous = current.and_then(|sources| sources.get(&source.name));
        if matches!(source.transport, SourceTransport::Stdio) && has_reserved_parameter(&row) {
            // An older discovery may have accepted the reserved field. Reuse its
            // discovery fact without republishing the source or redoing I/O.
            row = source_resolution(source, declared, Err(Fault::ParameterConflict));
        }
        if let Some(tools) = &row.tools {
            let visible: Vec<_> = tools.iter().filter(|tool| DeclaredTool::stored_supports_input_protocol(tool))
                .filter_map(|tool| tool["name"].as_str()).map(wire_tool_name).collect();
            let names: HashSet<_> = visible.iter().cloned().collect();
            if names.len() != visible.len() || !names.is_disjoint(&occupied) {
                let just_discovered = prior.discovered(&source.name).is_none()
                    && row.detail.as_ref().and_then(|detail| detail.get("discovered")) == Some(&Value::Bool(true));
                row = source_resolution(source, declared, Err(Fault::Conflict));
                if just_discovered {
                    row.detail.get_or_insert_with(Map::new).insert("discovered".into(), json!(true));
                }
            } else {
                occupied.extend(names);
            }
        }
        if previous != Some(&row) {
            resolved.push(row);
        }
    }
    resolved
}

fn has_reserved_parameter(row: &ToolSourceResolution) -> bool {
    row.tools.iter().flatten().any(|tool| {
        tool.get("input_schema").is_some_and(schema::stdio_uses_reserved_parameter)
    })
}

fn pre_resolved(row: &ToolSourceResolution) -> bool {
    row.detail.as_ref().and_then(|detail| detail.get("pre_resolved")) == Some(&Value::Bool(true))
}

type DiscoveredTools = (Vec<DeclaredTool>, Option<String>, Option<fixed::ConnectionIdentity>);

async fn resolve_new_source(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    source: &Source,
    preparation: &ToolPreparation<'_>,
    step: u64,
    principal: Option<&DevicePrincipal>,
) -> Result<DiscoveredTools, Fault> {
    let _progress = bound.mcp_progress.and_then(|start| {
        start(preparation.run_id(), step, &source.name)
    });
    let principal = principal.ok_or(Fault::Unauthorized)?;
    let ((tools, protocol), identity) = if source.uses_device() {
        let fence = fixed::preparation_fence(Some(preparation), "mcp.open")?;
        let authority = fixed::Authority {
            bound,
            config,
            principal,
            approval: None,
        };
        let mut client = fixed::Client::open(authority, source, None, &fence).await.map_err(|e| {
            e
        })?;
        let tools = catalogue(
            &mut Catalogue::Fixed(&mut client, authority, preparation),
            &source.name,
            matches!(source.transport, SourceTransport::Stdio),
        )
        .await?;
        let identity = matches!(source.transport, SourceTransport::Http).then(|| client.identity().clone());
        (tools, identity)
    } else {
        let endpoint = source.endpoint(bound.secrets)?;
        let client = bound.tools.http_mcp.checkout(endpoint, principal, bound.session_id)?;
        (
            catalogue(&mut Catalogue::Direct(&client), &source.name, false).await?,
            None,
        )
    };
    Ok((tools, protocol, identity))
}

fn source_resolution(source: &Source, declared: bool, discovery: Result<DiscoveredTools, Fault>) -> ToolSourceResolution {
        let discovery = discovery.and_then(|(tools, protocol, identity)| {
            if matches!(source.transport, SourceTransport::Stdio) {
                for tool in &tools {
                    if schema::stdio_uses_reserved_parameter(&tool.input_schema) {
                        return Err(Fault::ParameterConflict);
                    }
                    if tool.supports_input_protocol() {
                        schema::stdio_parameters(&tool.input_schema)
                            .map_err(|_| Fault::InvalidResponse)?;
                    }
                }
            }
            let tools = tools
                .into_iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| Fault::InvalidResponse)?;
            if serde_json::to_vec(&tools).map_or(true, |value| value.len() > MAX_SOURCE_BYTES) {
                return Err(Fault::Capacity);
            }
            Ok((tools, protocol, identity))
        });
        let mut row = ToolSourceResolution {
            name: source.name.clone(),
            kind: KIND.into(),
            status: ToolSourceStatus::Failed,
            tools: None,
            reason: None,
            detail: None,
        };
        match discovery {
            Ok((tools, protocol, identity)) => {
                row.status = ToolSourceStatus::Ok;
                row.tools = Some(tools);
                let mut detail = Map::new();
                if let Some(protocol) = protocol {
                    detail.insert("protocol".into(), json!(protocol));
                }
                if let Some(identity) = identity {
                    detail.insert("connection_identity".into(), json!(identity));
                }
                row.detail = (!detail.is_empty()).then_some(detail);
            }
            Err(fault) => {
                row.reason = Some(fault.code().into());
                if let Fault::Device { phase, error } = fault {
                    row.detail = Some(Map::from_iter([
                        ("phase".into(), json!(phase)),
                        ("dispatch_stage".into(), json!(error.dispatch_stage)),
                        ("result_certainty".into(), json!(error.result_certainty)),
                    ]));
                }
            }
        }
        if declared {
            row.detail.get_or_insert_with(Map::new).insert("pre_resolved".into(), json!(true));
        }
        row
}

enum Catalogue<'a> {
    Direct(&'a Borrowed),
    Fixed(
        &'a mut fixed::Client,
        fixed::Authority<'a>,
        &'a ToolPreparation<'a>,
    ),
}

impl Catalogue<'_> {
    async fn capabilities(&self) -> Result<&Map<String, Value>, Fault> {
        match self {
            Self::Direct(client) => client.capabilities().await,
            Self::Fixed(client, _, _) => Ok(&client.capabilities),
        }
    }

    async fn list(
        &mut self,
        method: &str,
        field: &str,
    ) -> Result<(Vec<Value>, Option<String>), Fault> {
        let deadline = match self {
            Self::Direct(client) if method == "tools/list" => client.list_tools_deadline()?,
            Self::Fixed(client, _, _) if method == "tools/list" => client.list_tools_deadline()?,
            _ => None,
        };
        let mut items = Vec::new();
        let mut cursors = HashSet::new();
        let mut cursor = None;
        let mut protocol = None;
        for _ in 0..32 {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor}));
            let mut result = match self {
                Self::Direct(client) => client.catalogue_page(method, params, deadline).await?,
                Self::Fixed(client, authority, preparation) => {
                    let fence = fixed::preparation_fence(Some(preparation), "mcp.send")?;
                    client
                        .rpc_fenced(*authority, &fence, method, params, deadline)
                        .await?
                }
            };
            let declared = result
                .get("_meta")
                .and_then(|value| value.get("protocol"))
                .and_then(Value::as_str);
            if let Some(declared) = declared {
                if protocol
                    .as_deref()
                    .is_some_and(|previous| previous != declared)
                {
                    return Err(Fault::InvalidResponse);
                }
                protocol = Some(declared.to_owned());
            }
            let Some(Value::Array(page)) = result.remove(field) else {
                return Err(Fault::InvalidResponse);
            };
            if items.len() + page.len() > 1024 {
                return Err(Fault::Capacity);
            }
            items.extend(page);
            let Some(next) = result.get("nextCursor") else {
                return Ok((items, protocol));
            };
            let next = next
                .as_str()
                .filter(|next| !next.is_empty() && next.len() <= 4096)
                .ok_or(Fault::InvalidResponse)?;
            if !cursors.insert(next.to_owned()) {
                return Err(Fault::InvalidResponse);
            }
            cursor = Some(next.to_owned());
        }
        Err(Fault::Capacity)
    }
}

async fn catalogue(
    connection: &mut Catalogue<'_>,
    source: &str,
    stdio: bool,
) -> Result<(Vec<DeclaredTool>, Option<String>), Fault> {
    let capabilities = connection.capabilities().await?;
    let has_tools = capabilities.contains_key("tools");
    let has_resources = capabilities.contains_key("resources");
    let has_prompts = capabilities.contains_key("prompts");
    let mut tools = Vec::new();
    let mut protocol = None;
    if has_tools {
        let (items, declared) = connection.list("tools/list", "tools").await?;
        protocol = declared;
        for tool in &items {
            tools.push(declare_tool(source, tool)?);
        }
    }
    if has_resources {
        let (items, _) = connection.list("resources/list", "resources").await?;
        if !items.is_empty() {
            let uris = items
                .iter()
                .map(|item| {
                    item.get("uri")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                        .ok_or(Fault::InvalidResponse)
                })
                .collect::<Result<Vec<_>, _>>()?;
            tools.push(DeclaredTool {
                name: format!("{source}.resource_read"), wire_name: String::new(),
                title: String::new(), description: format!("Read a resource from {source}"),
                input_schema: json!({"type":"object","properties":{"uri":{"type":"string","enum":uris}},"required":["uri"],"additionalProperties":false}),
                annotations: Map::from_iter([("readOnlyHint".into(), json!(true))]), meta: Map::new(), read_only: true,
                operation: Operation::Resource,
            });
        }
    }
    if has_prompts {
        let (items, _) = connection.list("prompts/list", "prompts").await?;
        for item in items {
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .filter(|value| identifier(value))
                .ok_or(Fault::InvalidResponse)?;
            let mut properties = Map::new();
            let mut required = Vec::new();
            if let Some(args) = item.get("arguments") {
                for arg in args.as_array().ok_or(Fault::InvalidResponse)? {
                    if stdio && arg["name"].as_str() == Some(schema::STDIO_DEVICE_ARG) {
                        return Err(Fault::ParameterConflict);
                    }
                    let arg_name = arg
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|value| identifier(value))
                        .ok_or(Fault::InvalidResponse)?;
                    let description = optional_text(arg, "description")?.unwrap_or_default();
                    if properties
                        .insert(
                            arg_name.into(),
                            json!({"type":"string","description":description}),
                        )
                        .is_some()
                    {
                        return Err(Fault::InvalidResponse);
                    }
                    if arg.get("required").and_then(Value::as_bool) == Some(true) {
                        required.push(arg_name);
                    }
                }
            }
            tools.push(DeclaredTool {
                name: format!("{source}.prompt_{name}"), wire_name: name.into(),
                title: optional_text(&item, "title")?.unwrap_or_default().into(),
                description: optional_text(&item, "description")?.map(ToOwned::to_owned).unwrap_or_else(|| format!("Expand prompt template {name}")),
                input_schema: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
                annotations: Map::new(), meta: Map::new(), read_only: false, operation: Operation::Prompt,
            });
        }
    }
    if tools.is_empty() {
        return Err(Fault::Unsupported);
    }
    Ok((tools, protocol))
}

fn optional_text<'a>(item: &'a Value, key: &str) -> Result<Option<&'a str>, Fault> {
    item.get(key)
        .map(|value| value.as_str().ok_or(Fault::InvalidResponse))
        .transpose()
}

impl AsRef<str> for Source {
    fn as_ref(&self) -> &str {
        &self.name
    }
}

fn active_tools<'a, S: AsRef<str> + 'a>(
    configured: &'a [S],
    sources: &'a ToolSources,
    permitted: impl Fn(&S, &ToolSourceResolution) -> bool + 'a,
) -> impl Iterator<Item = (&'a S, DeclaredTool)> + 'a {
    configured
        .iter()
        .filter(move |source| {
            let name = AsRef::<str>::as_ref(*source);
            configured.iter().filter(|other| AsRef::<str>::as_ref(*other) == name).count() == 1
        })
        .filter_map(move |source| {
            let row = sources.get(source.as_ref()).filter(|row| {
                row.kind == KIND && row.status == ToolSourceStatus::Ok && permitted(source, row)
            })?;
            Some((source, row.tools.as_ref()?))
        })
        .flat_map(|(source, items)| {
            items.iter().filter_map(move |item| {
                serde_json::from_value(item.clone()).ok().map(|tool| (source, tool))
            })
        })
}

fn published_tools<'a, S: AsRef<str> + 'a>(
    configured: &'a [S],
    sources: &'a ToolSources,
    mut occupied: HashSet<String>,
    permitted: impl Fn(&S, &ToolSourceResolution) -> bool + 'a,
) -> impl Iterator<Item = (&'a S, DeclaredTool)> + 'a {
    active_tools(configured, sources, permitted)
        .filter(|(_, tool)| tool.supports_input_protocol())
        .filter(move |(_, tool)| occupied.insert(wire_tool_name(&tool.name)))
}

fn extend_declarations<S: AsRef<str>>(
    configured: &[S],
    sources: &ToolSources,
    declarations: &mut Vec<ResponsesTool>,
    _config: &EffectiveConfig,
    transport: impl Fn(&S) -> Option<SourceTransport>,
) {
    let occupied = declarations.iter().map(|tool| wire_tool_name(&tool.name)).collect();
    let permitted = |source: &S, row: &ToolSourceResolution| match transport(source) {
        Some(SourceTransport::Http) => true,
        Some(SourceTransport::Stdio) => !has_reserved_parameter(row),
        None => false,
    };
    declarations.extend(published_tools(configured, sources, occupied, permitted).filter_map(|(source, tool)| {
        model_tool(tool, transport(source)?)
    }));
}

pub(super) fn observed_declarations(
    config: &EffectiveConfig,
    sources: &ToolSources,
    declarations: &mut Vec<ResponsesTool>,
) -> Option<()> {
    for source in sources.values().filter(|source| source.kind == KIND && source.status == ToolSourceStatus::Ok) {
        for tool in source.tools.as_ref()? {
            DeclaredTool::deserialize(tool).ok()?;
        }
    }
    let configured: Vec<_> = config.value.get("mcps").and_then(Value::as_array)
        .into_iter().flatten().filter_map(|source| {
            let name = source.get("name")?.as_str().filter(|name| identifier(name))?;
            Some((name, source))
        }).collect();
    let names: Vec<_> = configured.iter().map(|(name, _)| *name).collect();
    extend_declarations(&names, sources, declarations, config, |name| {
        let (_, source) = configured.iter().find(|(candidate, _)| candidate == name)?;
        SourceTransport::parse(source.get("transport")?.as_str()?)
    });
    Some(())
}

pub(super) fn declarations(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    declarations: &mut Vec<ResponsesTool>,
) {
    let configured = Source::configured(bound, config);
    let sources = bound.mcp_sources.lock().expect("MCP Run catalogue");
    if let Some(sources) = sources.as_sources() {
        extend_declarations(&configured, sources, declarations, config, |source| Some(source.transport));
    }
}

struct Target {
    source: Source,
    tool: DeclaredTool,
    extension: bool,
    identity: Option<fixed::ConnectionIdentity>,
    pre_resolved: bool,
}

impl Target {
    fn arguments<'a>(
        &self,
        config: &EffectiveConfig,
        arguments: &'a Map<String, Value>,
    ) -> Result<(Option<&'a str>, Value), String> {
        let mut business = arguments.clone();
        let device = if matches!(self.source.transport, SourceTransport::Stdio) {
            let device = arguments.get(schema::STDIO_DEVICE_ARG)
                .ok_or("$[\"$device_id\"]: required: provide an execution device ID")?
                .as_str().filter(|id| !id.is_empty())
                .ok_or("$[\"$device_id\"]: type: expected a nonempty device ID string")?;
            if !device_ids(config).iter().any(|id| id == device) {
                return Err("$[\"$device_id\"]: unknown execution device ID".into());
            }
            business.remove(schema::STDIO_DEVICE_ARG);
            Some(device)
        } else {
            None
        };
        let business = Value::Object(business);
        schema::validate(&self.tool.input_schema, &business)?;
        Ok((device, business))
    }
}

pub(super) fn state_conflict(catalogue: &ToolCatalogue, first: &str, second: &str) -> bool {
    let Some(sources) = catalogue.as_sources() else { return false };
    let declaration = |name: &str| {
        sources.values().filter(|source| source.kind == KIND && source.status == ToolSourceStatus::Ok)
            .filter_map(|source| source.tools.as_ref())
            .flatten()
            .find(|tool| tool["name"].as_str() == Some(name))
            .and_then(|tool| tool.pointer("/meta/anywhere~1input"))
            .filter(|input| input["protocol"] == ANYWHERE_PROTOCOL)
    };
    let (Some(left), Some(right)) = (declaration(first), declaration(second)) else {
        return false;
    };
    let writes_reads = |writer: &Value, name: &str, reader: &Value| {
        let (Some(writes), Some(reads)) = (writer["state_writes"].as_array(),
            reader["state_reads"][name].as_array()) else { return false };
        writes.iter().any(|field| reads.contains(field))
    };
    (first == second && left["state_writes"].is_array())
        || writes_reads(left, first, right)
        || writes_reads(right, second, left)
}

fn source_is_callable(source: &Source, row: &ToolSourceResolution) -> bool {
    !matches!(source.transport, SourceTransport::Stdio) || !has_reserved_parameter(row)
}

fn unsupported_input_call(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig, name: &str) -> bool {
    let configured = Source::configured(bound, config);
    let catalogue = bound.mcp_sources.lock().expect("MCP Run catalogue");
    let Some(sources) = catalogue.as_sources() else { return false };
    // A hidden tool's name is absent from the model adapter's name mapping.
    active_tools(&configured, sources, source_is_callable).any(|(_, tool)| {
        !tool.supports_input_protocol() && (tool.name == name || wire_tool_name(&tool.name) == name)
    })
}

fn target(bound: &BoundDeviceTools<'_>, config: &EffectiveConfig, name: &str) -> Option<Target> {
    if !name.contains('.') {
        return None;
    }
    let sources = bound.mcp_sources.lock().expect("MCP Run catalogue");
    let sources = sources.as_sources()?;
    let configured = Source::configured(bound, config);
    let occupied = bound
        .tools
        .declarations(config, bound.is_main())
        .into_iter()
        .map(|tool| wire_tool_name(&tool.name))
        .collect();
    let (source, tool) = published_tools(&configured, sources, occupied, source_is_callable)
        .find(|(_, tool)| tool.name == name)?;
    let record = sources.get(&source.name)?;
    if matches!(source.transport, SourceTransport::Stdio) {
        // A recovered declaration predating the routing field must also be projectable.
        schema::stdio_parameters(&tool.input_schema).ok()?;
    }
    let extension = matches!(tool.operation, Operation::Call)
        && record
            .detail
            .as_ref()
            .and_then(|fields| fields.get("protocol"))
            .and_then(Value::as_str)
            == Some(PROTOCOL);
    let identity = record
        .detail
        .as_ref()
        .and_then(|detail| detail.get("connection_identity"))
        .and_then(|value| fixed::ConnectionIdentity::deserialize(value).ok());
    let pre_resolved = pre_resolved(record);
    Some(Target {
        source: source.clone(),
        tool,
        extension,
        identity,
        pre_resolved,
    })
}

enum PreparationFailure {
    Policy(Failure),
    Fixed(Fault),
}

impl From<Failure> for PreparationFailure {
    fn from(failure: Failure) -> Self {
        Self::Policy(failure)
    }
}

impl From<Fault> for PreparationFailure {
    fn from(fault: Fault) -> Self {
        Self::Fixed(fault)
    }
}

impl PreparationFailure {
    fn denial(self) -> (Map<String, Value>, String) {
        let failure = match &self {
            Self::Policy(failure) => *failure,
            Self::Fixed(fault) => fixed::failure(fault),
        };
        let mut basis = failure.denial_basis();
        // Preparation has its own dispatch frontier and cannot establish that
        // the model's tool action was sent.
        if let Self::Fixed(Fault::Device { phase, error }) = self {
            basis.insert("phase".into(), json!(phase));
            basis.insert("dispatch_stage".into(), json!(error.dispatch_stage));
            basis.insert("result_certainty".into(), json!(error.result_certainty));
        }
        (basis, failure.reason.into())
    }
}

pub(super) async fn prepare(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    preparation: Option<&ToolPreparation<'_>>,
) -> Option<ToolAuthorization> {
    let Some(target) = target(bound, config, &call.name) else {
        return unsupported_input_call(bound, config, &call.name).then(|| ToolAuthorization::InvalidParams {
            reason: "Unsupported Anywhere MCP input protocol. The tool was not dispatched.".into(),
        });
    };
    let args = match encode_fields(&call.arguments) {
        Ok(args) => args,
        Err(_) => return Some(Failure::arguments().denied()),
    };
    let stdio_device = match target.arguments(config, &args) {
        Ok((device, _)) => device.map(str::to_owned),
        Err(reason) => return Some(ToolAuthorization::InvalidParams {
            reason: format!("{reason}\nThe tool was not dispatched."),
        }),
    };
    let decision = async {
        let principal = bound.principal(config).await?;
        let permission = Permission::from_effective(config)?;
        let mut decision = decide(config, bound.is_main(), &target.tool, args, &permission)?;
        // PM-24: the disposition would ask. HK-05: the `approval` timing is asked
        // first — `allow` calls the tool without an approval, `deny` refuses it,
        // `pass` opens the approval the judgement asked for.
        if matches!(&decision, ToolAuthorization::Ask { .. }) {
            decision = bound
                .settle_approval(config, call, Ok(decision), |hook| Ok(released_allow(hook)))
                .await?;
        }
        let authority = fixed::Authority {
            bound,
            config,
            principal: &principal,
            approval: None,
        };
        match &mut decision {
            ToolAuthorization::Ask { action, .. } => {
                if let Some(binding) = bind_fixed(authority, &target, stdio_device.as_deref(), preparation).await? {
                    action.mcp_execution = Some(binding.execution);
                }
            }
            ToolAuthorization::Allow { .. } => {
                if let Some(binding) = bind_fixed(authority, &target, stdio_device.as_deref(), preparation).await? {
                    fixed::remember(bound, call, binding.open(authority, &target.source).await?)?;
                }
            }
            _ => {}
        }
        Ok::<_, PreparationFailure>(decision)
    }
    .await;
    Some(decision.unwrap_or_else(|failure| {
        let (basis, reason) = failure.denial();
        ToolAuthorization::Deny { basis, reason }
    }))
}

struct ExecutionBinding<'a> {
    binding: fixed::Binding,
    execution: Map<String, Value>,
    fence: DispatchFence<'a>,
}

impl ExecutionBinding<'_> {
    async fn open(
        self,
        authority: fixed::Authority<'_>,
        source: &Source,
    ) -> Result<FixedPreparation, Fault> {
        let client = self.binding.open(authority, source, &self.fence).await?;
        Ok(FixedPreparation {
            client,
            execution: self.execution,
            config: authority.config.clone(),
            principal: authority.principal.clone(),
            approval_id: authority.approval.map(|approval| approval.block_id.to_owned()),
        })
    }
}

async fn bind_fixed<'a>(
    authority: fixed::Authority<'_>,
    target: &Target,
    stdio_device: Option<&str>,
    preparation: Option<&ToolPreparation<'a>>,
) -> Result<Option<ExecutionBinding<'a>>, Fault> {
    let approved = authority.approval;
    let snapshot = approved.and_then(|approval| approval.action.mcp_execution.as_ref());
    if !target.source.uses_device() {
        return if snapshot.is_some() || target.identity.is_some() {
            Err(Fault::InvalidConfig)
        } else {
            Ok(None)
        };
    }
    let frozen = snapshot
        .and_then(|fields| fields.get("connection_identity"))
        .and_then(|value| fixed::ConnectionIdentity::deserialize(value).ok());
    let identity = match target.source.transport {
        SourceTransport::Http if !target.pre_resolved => {
            Some(target.identity.as_ref().ok_or(Fault::InvalidResponse)?)
        }
        SourceTransport::Http | SourceTransport::Stdio => frozen.as_ref(),
    };
    if approved.is_some() {
        if frozen.is_none() || frozen.as_ref() != identity {
            return Err(Fault::InvalidConfig);
        }
    }
    let fence = fixed::preparation_fence(preparation, "mcp.open")?;
    if matches!(target.source.transport, SourceTransport::Stdio) && stdio_device.is_none() {
        return Err(Fault::InvalidConfig);
    }
    let binding = fixed::Binding::connect(authority, &target.source, stdio_device, identity, &fence).await?;
    let mut execution = binding.evidence(authority.config, &target.source);
    if let Some(snapshot) = snapshot {
        // Older approvals can spell the same absent workspace as an empty ID.
        // Retain that original fact after comparing all other binding fields.
        if execution.get("workspace_id") == Some(&Value::Null)
            && snapshot.get("workspace_id").and_then(Value::as_str) == Some("")
        {
            execution.insert("workspace_id".into(), Value::String(String::new()));
        }
        if snapshot != &execution {
            return Err(Fault::InvalidConfig);
        }
    }
    Ok(Some(ExecutionBinding { binding, execution, fence }))
}


/// The allow basis when the `approval` timing releases an MCP call (HK-05): the
/// hook vouched for it, so the judgement that stopped it is not credited.
fn released_allow(hook: Map<String, Value>) -> ToolAuthorization {
    let mut basis = Map::from_iter([("decision".into(), json!("allowed"))]);
    for (key, value) in hook {
        basis.entry(key).or_insert(value);
    }
    ToolAuthorization::Allow { basis }
}

fn decide(
    config: &EffectiveConfig,
    main: bool,
    tool: &DeclaredTool,
    arguments: Map<String, Value>,
    permission: &Permission,
) -> Result<ToolAuthorization, Failure> {
    let role = if main { "main" } else { "subagent" };
    let rule = permission
        .rules
        .iter()
        .enumerate()
        .filter(|(_, rule)| {
            rule.agents
                .as_deref()
                .is_none_or(|agent| agent == "*" || agent == role)
                && (rule.tools == "*" || rule.tools == tool.name)
                && rule.matches.as_ref().is_none_or(BTreeMap::is_empty)
        })
        .max_by_key(|(_, rule)| rule.decision)
        .map(|(index, rule)| (index, rule.decision));
    let rule_index = rule.map(|(index, _)| index);
    if matches!(rule, Some((_, Decision::Deny))) {
        return Err(Failure {
            rule_index,
            ..Failure::new("rule", "A permission rule denies this operation.")
        });
    }
    let explicit = matches!(rule, Some((_, Decision::Ask)));
    let trusted = matches!(rule, Some((_, Decision::Allow))) || tool.read_only;
    let source = if rule.is_some() {
        "rule"
    } else if trusted {
        "readonly"
    } else {
        "tool_source"
    };
    let mut basis = Map::from_iter([("source".into(), json!(source))]);
    if let Some(index) = rule_index {
        basis.insert("rule_index".into(), json!(index));
    }
    if !explicit && (trusted || matches!(permission.attitude, Attitude::Proceed)) {
        basis.insert("decision".into(), json!("allowed"));
        return Ok(ToolAuthorization::Allow { basis });
    }
    let reject = |reason| Failure {
        rule_index,
        ..Failure::new(source, reason)
    };
    let (reviewer, timeout, disposition) = match (permission.presence, permission.attitude) {
        (_, Attitude::AiReview) => {
            let seconds = config
                .value
                .get("permission")
                .and_then(|value| value.get("reviewer"))
                .and_then(|value| value.get("timeout_s"))
                .and_then(Value::as_f64)
                .and_then(|value| Duration::try_from_secs_f64(value).ok())
                .filter(|value| !value.is_zero())
                .ok_or_else(|| reject("The AI reviewer has no valid deadline."))?;
            (ApprovalReviewer::Ai, seconds, "ai_review")
        }
        (Presence::Attended, _) => (ApprovalReviewer::User, HUMAN_TIMEOUT, "ask"),
        _ => return Err(reject(permission.disposition())),
    };
    let verdict = if explicit { "ask" } else { "undecided" };
    let reason = rule_index
        .and_then(|index| {
            config
                .value
                .get("permission")?
                .get("rules")?
                .get(index)?
                .get("reason")?
                .as_str()
        })
        .filter(|reason| !reason.is_empty())
        .unwrap_or("The external operation requires approval.");
    basis.extend(Map::from_iter([
        ("decision".into(), json!(verdict)),
        ("verdict".into(), json!(verdict)),
        ("disposition".into(), json!(disposition)),
        ("reason".into(), json!(reason)),
        ("in_sandbox".into(), json!(false)),
    ]));
    let action = ApprovedAction {
        name: tool.name.clone(),
        title: tool.title.clone(),
        arguments,
        resolved_paths: None,
        resolved_file: None,
        bash_execution: None,
        device_directories: None,
        mcp_execution: None,
    };
    Ok(ToolAuthorization::Ask {
        action,
        basis,
        reviewer,
        timeout,
    })
}

pub(super) async fn revalidate(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
    preparation: Option<&ToolPreparation<'_>>,
) -> Option<ApprovedToolAuthorization> {
    let target = target(bound, config, &call.name)?;
    let action = approval.action;
    let restored = async {
        if action.name != target.tool.name
            || action.title != target.tool.title
            || action.resolved_paths.is_some()
            || action.resolved_file.is_some()
            || action.device_directories.is_some()
            || encode_fields(&call.arguments).ok().as_ref() != Some(&action.arguments)
            || target.arguments(config, &action.arguments).is_err()
        {
            return Err(Failure::new(
                "approval_action",
                "The approved MCP action does not match its declaration.",
            )
            .into());
        }
        let principal = approval::principal(bound, approval).ok_or_else(Failure::authority)?;
        if !bound
            .authority
            .authorize_approved(approval.provenance)
            .await
        {
            return Err(Failure::authority().into());
        }
        let authority = fixed::Authority {
            bound,
            config,
            principal: &principal,
            approval: Some(approval),
        };
        let (stdio_device, _) = target.arguments(config, &action.arguments)
            .map_err(|_| Fault::InvalidConfig)?;
        if let Some(binding) = bind_fixed(authority, &target, stdio_device, preparation).await? {
            fixed::remember(bound, call, binding.open(authority, &target.source).await?)?;
        }
        Ok::<_, PreparationFailure>(())
    }
    .await;
    Some(match restored {
        Ok(()) => ApprovedToolAuthorization::Allow,
        Err(failure) => {
            let (basis, reason) = failure.denial();
            ApprovedToolAuthorization::Deny { basis, reason }
        }
    })
}

pub(super) fn enabled(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
) -> bool {
    target(bound, config, &call.name).is_some()
}

pub(super) async fn execute(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: &DispatchFence<'_>,
    state: &ToolState,
    approval: Option<&ApprovedTool<'_>>,
) -> ToolCompletion {
    let result = async {
        let target = target(bound, config, &call.name).ok_or(Fault::Unauthorized)?;
        let principal = match approval {
            Some(approval) => approval::principal(bound, approval).ok_or(Fault::Unauthorized)?,
            None => bound
                .principal(config)
                .await
                .map_err(|_| Fault::Unauthorized)?,
        };
        let gateway_arguments = encode_fields(&call.arguments).map_err(|_| Fault::InvalidConfig)?;
        let (stdio_device, arguments) = target.arguments(config, &gateway_arguments)
            .map_err(|_| Fault::InvalidConfig)?;
        let (method, params) = match target.tool.operation {
            Operation::Call => (
                "tools/call",
                json!({"name":target.tool.wire_name,"arguments":arguments,
                "_meta": call_meta(bound, config, call, fence, state, &target)?}),
            ),
            Operation::Resource => ("resources/read", json!({"uri": arguments["uri"]})),
            Operation::Prompt => (
                "prompts/get",
                json!({"name":target.tool.wire_name,"arguments":arguments}),
            ),
        };
        let authority = || async {
            if tokio::time::Instant::now() >= fence.deadline() {
                return false;
            }
            let authorized = match approval {
                Some(approval) => {
                    bound
                        .authority
                        .authorize_approved_skill_dispatch(approval.provenance, fence)
                        .await
                }
                None => {
                    bound
                        .authority
                        .authorize_run_dispatch(config, fence, bound.is_main())
                        .await
                        .as_ref()
                        == Some(&principal)
                }
            };
            authorized && tokio::time::Instant::now() < fence.deadline()
        };
        let fixed_device = target.source.uses_device();
        let result = if fixed_device {
            let mut prepared = bound
                .mcp_prepared
                .lock()
                .expect("fixed MCP preparations")
                .remove(&call.id)
                .ok_or(Fault::Unauthorized)?;
            if prepared.config.source_seq != config.source_seq
                || stdio_device.is_some_and(|device| prepared.execution.get("device_id").and_then(Value::as_str) != Some(device))
                || prepared.principal != principal
                || prepared.approval_id.as_deref() != approval.map(|approval| approval.block_id)
                || approval.is_some_and(|approval| {
                    approval.action.mcp_execution.as_ref() != Some(&prepared.execution)
                })
            {
                return Err(Fault::Unauthorized);
            }
            let current = fixed::Authority {
                bound,
                config,
                principal: &prepared.principal,
                approval,
            };
            fixed::verify_call_result(
                prepared
                    .client
                    .rpc_fenced(current, fence, method, params, None)
                    .await,
            )?
        } else {
            let endpoint = target.source.endpoint(bound.secrets)?;
            let connection =
                bound
                    .tools
                    .http_mcp
                    .checkout(endpoint, &principal, bound.session_id)?;
            connection.execute(method, params, authority).await?
        };
        let completion = match target.tool.operation {
            Operation::Call => {
                outcome(
                    call,
                    &target,
                    state,
                    result,
                    fixed::Authority {
                        bound,
                        config,
                        principal: &principal,
                        approval,
                    },
                    fence,
                )
                .await
            }
            Operation::Resource => resource_result(call, &result),
            Operation::Prompt => prompt_result(call, &result),
        };
        if fixed_device {
            fixed::verify_call_result(completion)
        } else {
            completion
        }
    }
    .await;
    result.unwrap_or_else(|fault| match fault {
        Fault::Device {
            phase: "device_binding",
            error,
        } => {
            // Only the clock probe was sent. It cannot settle the actual tool invocation.
            ToolCompletion::DispatchFailure {
                code: error.code,
                certainty: anywhere_engine_runtime::execution::ToolDispatchCertainty::NotSent,
            }
        }
        Fault::Device { error, .. } => {
            use crate::device_endpoint::{Certainty, DispatchStage};
            use anywhere_engine_runtime::execution::ToolDispatchCertainty;
            let certainty = match (error.dispatch_stage, error.result_certainty) {
                (DispatchStage::NotSent, Certainty::NotExecuted) => ToolDispatchCertainty::NotSent,
                (DispatchStage::Sent, Certainty::NotExecuted) => {
                    ToolDispatchCertainty::SentNotExecuted
                }
                (DispatchStage::Sent, Certainty::Known) => ToolDispatchCertainty::SentKnown,
                _ => ToolDispatchCertainty::SentUnknown,
            };
            ToolCompletion::DispatchFailure {
                code: error.code,
                certainty,
            }
        }
        _ => super::result(call, fault.code(), ToolStatus::Failed),
    })
}

fn current_workspace_id(config: &EffectiveConfig) -> Option<&str> {
    config
        .value
        .get("workspaces")?
        .get("active")?
        .as_str()
        .filter(|id| !id.is_empty())
}

fn call_meta(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: &DispatchFence<'_>,
    state: &ToolState,
    target: &Target,
) -> Result<Map<String, Value>, Fault> {
    let mut meta = match target.source.raw.get("meta") {
        Some(raw) => {
            let Value::Object(mut data) = open_shape(bound.secrets, raw)? else {
                return Err(Fault::InvalidConfig);
            };
            data.retain(|key, _| !RESERVED_META.contains(&key.as_str()));
            data.into_iter()
                .map(|(key, value)| Ok((key, open_meta(bound.secrets, value)?)))
                .collect::<Result<Map<_, _>, Fault>>()?
        }
        None => Map::new(),
    };
    let permission = config
        .value
        .get("permission")
        .and_then(Value::as_object)
        .map(|effective| {
            let keys = ["preset", "name", "presence", "attitude"];
            keys.into_iter()
                .map(|key| {
                    (
                        key.to_owned(),
                        effective.get(key).cloned().unwrap_or(Value::Null),
                    )
                })
                .collect::<Map<_, _>>()
        });
    let workspace = current_workspace_id(config).map(|id| {
        let location = config::workspace_in(&config.value, id).ok();
        let cwd_uri = location.as_ref()
            .and_then(|(device, cwd)| anywhere_engine_store::resource_locator::device_file_uri(device, cwd));
        let mut workspace = json!({"id":id,"device": location.as_ref().map(|(device, _)| device), "cwd": location.map_or(String::new(), |(_, cwd)| cwd)});
        if let Some(uri) = cwd_uri {
            workspace["cwd_uri"] = json!(uri);
        }
        workspace
    });
    if let Some(declaration) = target.tool.meta.get(ANYWHERE_INPUT) {
        let context: Map<_, _> = declaration["context_fields"].as_array()
            .into_iter().flatten()
            .filter_map(|field| {
                let key = field.as_str()?;
                let value = match key {
                    "session_id" => Some(bound.session_id),
                    "agent_id" => Some(bound.agent_id),
                    "call_id" => Some(call.id.as_str()),
                    "workspace_id" => workspace.as_ref()?.get("id")?.as_str(),
                    "workspace_device" => workspace.as_ref()?.get("device")?.as_str(),
                    "workspace_cwd" => workspace.as_ref()?.get("cwd")?.as_str(),
                    _ => None,
                }
                .filter(|value| !value.trim().is_empty())?;
                Some((key.to_owned(), json!(value)))
            })
            .collect();
        let projected: Map<_, _> = declaration["state_reads"].as_object().into_iter().flatten()
            .filter_map(|(name, fields)| {
                let stored = anywhere_mcp_state(state, name)?;
                let selected: Map<_, _> = fields.as_array()?.iter().filter_map(|field| {
                    let field = field.as_str()?;
                    Some((field.to_owned(), stored.get(field)?.clone()))
                }).collect();
                (!selected.is_empty()).then(|| (name.clone(), Value::Object(selected)))
            }).collect();
        if !context.is_empty() || !projected.is_empty() {
            let mut input = json!({"protocol": ANYWHERE_PROTOCOL});
            if !context.is_empty() {
                input["context"] = Value::Object(context);
            }
            if !projected.is_empty() {
                input["state"] = Value::Object(projected);
            }
            meta.insert(ANYWHERE_INPUT.into(), input);
        }
    }
    meta.extend(Map::from_iter([
        ("session_id".into(), json!(bound.session_id)),
        ("agent_id".into(), json!(bound.agent_id)),
        ("run_id".into(), json!(fence.run_id())),
        ("call_id".into(), json!(call.id)),
        (
            "role".into(),
            json!(if bound.is_main() { "main" } else { "subagent" }),
        ),
        ("permission".into(), json!(permission)),
        ("workspace".into(), json!(workspace)),
    ]));
    if target.extension {
        meta.insert(
            "state".into(),
            state
                .get(&call.name)
                .map_or(Value::Null, |entry| entry.value.clone()),
        );
    }
    Ok(meta)
}

async fn outcome(
    call: &ToolCall,
    target: &Target,
    state: &ToolState,
    mut result: Map<String, Value>,
    authority: fixed::Authority<'_>,
    fence: &DispatchFence<'_>,
) -> Result<ToolCompletion, Fault> {
    let anywhere = match result.get("_meta").and_then(|meta| meta.get("protocol")).and_then(Value::as_str) {
        Some(ANYWHERE_PROTOCOL) => true,
        Some(version) if version.starts_with("anywhere-") => {
            return Err(Fault::InvalidExtension);
        }
        _ => false,
    };
    let is_error = match result.get("isError") {
        None => false,
        Some(Value::Bool(error)) => *error,
        Some(_) => return Err(Fault::InvalidResult),
    };
    let mut declared = if anywhere || target.extension {
        match result.remove("_meta") {
            Some(Value::Object(meta)) => meta,
            None => Map::new(),
            _ => return Err(Fault::InvalidResult),
        }
    } else {
        Map::new()
    };
    if anywhere {
        validate_anywhere_outcome(&declared, is_error)?;
        if let Some(replacement) = declared.get("state") {
            validate_state_replacement(
                target.tool.meta.get(ANYWHERE_INPUT),
                anywhere_mcp_state(state, &target.tool.name),
                replacement,
            )?;
        }
    }
    let kind = match declared.get("outcome") {
        None if is_error => "failed",
        None => "completed",
        Some(Value::String(kind)) if !is_error || kind == "failed" => kind.as_str(),
        _ => return Err(Fault::InvalidResult),
    };
    // structuredContent is an MCP producer payload. The Engine does not use it for
    // routing, state transitions, persistence or model projection; preserve the
    // wire result without imposing an object-only shape. Older MCP versions and
    // newer SDKs legitimately use different JSON values here.
    validate_structured_content(&result)?;
    let Some(Value::Array(content)) = result.remove("content") else {
        return Err(Fault::InvalidResult);
    };
    let mut text = Vec::new();
    for part in &content {
        let string = |field| {
            part.get(field)
                .and_then(Value::as_str)
                .ok_or(Fault::InvalidResult)
        };
        match string("type")? {
            "text" => text.push(string("text")?),
            "image" | "audio" => {
                let data = string("data")?;
                let mime = string("mimeType")?;
                if data.is_empty() || mime.is_empty() {
                    return Err(Fault::InvalidResult);
                }
            }
            "resource" => {
                let resource = part
                    .get("resource")
                    .and_then(Value::as_object)
                    .ok_or(Fault::InvalidResult)?;
                let is_string = |field| resource.get(field).is_some_and(Value::is_string);
                if !is_string("uri") || is_string("text") == is_string("blob") {
                    return Err(Fault::InvalidResult);
                }
            }
            "resource_link" => {
                string("uri")?;
                string("name")?;
            }
            _ => return Err(Fault::InvalidResult),
        }
    }
    let text = text.join("\n");
    match kind {
        "failed" => Ok(super::result(
            call,
            if text.is_empty() {
                "mcp_tool_failed".into()
            } else {
                text
            },
            ToolStatus::Failed,
        )),
        "suspended" => {
            let block = declared
                .get("block")
                .and_then(Value::as_object)
                .ok_or(Fault::InvalidResult)?;
            let kind = block
                .get("kind")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .ok_or(Fault::InvalidResult)?
                .to_owned();
            let payload = block
                .get("payload")
                .and_then(Value::as_object)
                .ok_or(Fault::InvalidResult)?
                .clone();
            let deadline = block
                .get("deadline_at")
                .filter(|value| !value.is_null())
                .map(|value| {
                    value
                        .as_f64()
                        .filter(|value| value.is_finite() && *value >= 0.0)
                        .ok_or(Fault::InvalidResult)
                })
                .transpose()?;
            let timeout_result = timeout_sentence(block.get("timeout_result"), deadline.is_some())?;
            Ok(ToolCompletion::Suspended(ToolSuspension::External {
                block: ExternalWaitBlock { kind, payload, timeout_result },
                deadline,
            }))
        }
        "completed" => {
            let attachments = images::materialize(&content, call, authority, fence).await?;
            let mut result = ToolMessage::new(call, text, ToolStatus::Completed);
            result.attachments = attachments;
            if let Some(state) = declared.remove("state") {
                if anywhere {
                    return Ok(ToolCompletion::WithAnywhereMcpState { result, state });
                }
                Ok(ToolCompletion::WithToolState {
                    result,
                    tool_state_update: Map::from_iter([(call.name.clone(), state)]),
                })
            } else {
                Ok(ToolCompletion::Result(result))
            }
        }
        _ => Err(Fault::InvalidResult),
    }
}

/// TL-10. The sentence a product wants spoken when its wait times out. A non-blank
/// string of at most `TIMEOUT_RESULT_MAX_CHARS` characters, and only beside a
/// `deadline_at`: with no deadline there is no timeout for it to describe, and a
/// field that can never take effect is a shape the contract does not have.
fn timeout_sentence(value: Option<&Value>, has_deadline: bool) -> Result<Option<String>, Fault> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    if !has_deadline {
        return Err(Fault::InvalidResult);
    }
    value
        .as_str()
        .filter(|text| !text.trim().is_empty() && text.chars().count() <= TIMEOUT_RESULT_MAX_CHARS)
        .map(|text| Some(text.to_owned()))
        .ok_or(Fault::InvalidResult)
}

fn validate_anywhere_outcome(declared: &Map<String, Value>, is_error: bool) -> Result<(), Fault> {
    let block = declared.get("block");
    let has_state = declared.contains_key("state");
    match declared.get("outcome").and_then(Value::as_str) {
        Some("completed") if !is_error && block.is_none() => Ok(()),
        Some("failed") if block.is_none() && !has_state => Ok(()),
        Some("suspended") if !is_error && !has_state => {
            let block = block.and_then(Value::as_object).ok_or(Fault::InvalidExtension)?;
            let kind = block.get("kind").and_then(Value::as_str);
            let valid_deadline = block.get("deadline_at").is_none_or(|value| {
                value.as_f64().is_some_and(|seconds| seconds.is_finite() && seconds >= 0.0)
            });
            let valid_sentence = timeout_sentence(
                block.get("timeout_result"),
                block.get("deadline_at").is_some_and(|value| !value.is_null()),
            )
            .is_ok();
            if !kind.is_some_and(|kind| !kind.trim().is_empty())
                || !block.get("payload").is_some_and(Value::is_object)
                || !valid_deadline
                || !valid_sentence
                || block
                    .keys()
                    .any(|key| !matches!(key.as_str(), "kind" | "payload" | "deadline_at" | "timeout_result"))
            {
                return Err(Fault::InvalidExtension);
            }
            Ok(())
        }
        _ => Err(Fault::InvalidExtension),
    }
}

fn validate_state_replacement(
    declaration: Option<&Value>,
    previous: Option<&Map<String, Value>>,
    replacement: &Value,
) -> Result<(), Fault> {
    let fields = declaration.and_then(|input| input["state_writes"].as_array())
        .filter(|fields| !fields.is_empty()).ok_or(Fault::InvalidExtension)?;
    let next = match replacement {
        Value::Object(fields) => Some(fields),
        Value::Null => None,
        _ => return Err(Fault::InvalidExtension),
    };
    let allowed = |key: &String| fields.iter().any(|field| field.as_str() == Some(key));
    let outside_declaration = next.into_iter().flat_map(Map::keys).any(|key| !allowed(key))
        || previous.into_iter().flat_map(Map::keys).any(|key| {
            next.is_none_or(|next| !next.contains_key(key)) && !allowed(key)
        });
    if outside_declaration { Err(Fault::InvalidExtension) } else { Ok(()) }
}

fn validate_structured_content(_result: &Map<String, Value>) -> Result<(), Fault> {
    // Deliberately no shape check: this field is not consumed by Engine-owned logic.
    Ok(())
}

fn resource_result(call: &ToolCall, result: &Map<String, Value>) -> Result<ToolCompletion, Fault> {
    let contents = result
        .get("contents")
        .and_then(Value::as_array)
        .ok_or(Fault::InvalidResult)?;
    let blocks = contents
        .iter()
        .map(|item| {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                Ok(text.to_owned())
            } else if let Some(blob) = item.get("blob").and_then(Value::as_str) {
                Ok(format!("[base64] {blob}"))
            } else {
                Err(Fault::InvalidResult)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(super::result(
        call,
        blocks.join("\n"),
        ToolStatus::Completed,
    ))
}

fn prompt_result(call: &ToolCall, result: &Map<String, Value>) -> Result<ToolCompletion, Fault> {
    let messages = result
        .get("messages")
        .and_then(Value::as_array)
        .ok_or(Fault::InvalidResult)?;
    let text = messages
        .iter()
        .map(|item| {
            let content = item.get("content").ok_or(Fault::InvalidResult)?;
            content
                .get("text")
                .and_then(Value::as_str)
                .ok_or(Fault::InvalidResult)
        })
        .collect::<Result<Vec<_>, _>>()?
        .join("\n");
    Ok(super::result(call, text, ToolStatus::Completed))
}

#[cfg(test)]
mod structured_content_tests {
    use serde_json::json;

    #[test]
    fn structured_content_shape_is_not_a_dispatch_gate() {
        for value in [
            json!({"sops": []}),
            json!([{"sopId": "demo-rd"}]),
            json!("human-readable result"),
            json!(null),
        ] {
            let mut result = serde_json::Map::new();
            result.insert("structuredContent".into(), value);
            assert!(super::validate_structured_content(&result).is_ok());
        }
    }
}
