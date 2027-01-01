use std::io::{self, Write};

use anywhere_engine_runtime::context_projection::{self, ContextProjectionError, ProjectionTools, ToolOrigin};
use anywhere_engine_store::store::{
    CreationBackground, ProductSource, StoreError,
    observe::{IncompleteTools, ObserveError, ObserveStore, ObserveTarget},
};
use hyper::body::Bytes;
use serde_json::{Value, json};
use tokio::{sync::Semaphore, task::spawn_blocking};

const PROJECTION_SLOTS: usize = 4;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
static PROJECTIONS: Semaphore = Semaphore::const_new(PROJECTION_SLOTS);

pub(super) async fn read(
    store: &impl ObserveStore,
    product: ProductSource<'_>,
    target: ObserveTarget<'_>,
    policy: IncompleteTools,
    background_only: bool,
) -> Result<Bytes, ObserveError> {
    let reservation = PROJECTIONS
        .try_acquire()
        .map_err(|_| StoreError::AtCapacity)?;
    // Context debugging is a diagnostic of what the model really receives: it
    // serves the captured entries and the exact native request as they are, not
    // their public copies. CF-30 redaction applies to the user-facing surfaces
    // (timeline, history, live deltas), never to this read.
    let snapshot = if background_only {
        store.context(product, target).await?
    } else {
        store.context_with_wire(product, target).await?
    };
    let (session_id, agent_id) = (target.session_id.to_owned(), target.agent_id.to_owned());
    spawn_blocking(move || {
        let _reservation = reservation;
        if background_only {
            let rev = snapshot.rev;
            let (messages, _) = snapshot.into_background(policy,None);
            let mut response = json!({"session_id":session_id,"agent_id":agent_id,"rev":rev});
            response["background_messages"] = Value::Array(messages);
            return encode(response,policy);
        }
        let mut mounts = None;
        let projection = if let Some((definitions, builtin_count)) = super::usage::declarations(&snapshot) {
            let mut origins = vec![Some(ToolOrigin::Builtin); builtin_count];
            origins.resize(definitions.len(), Some(ToolOrigin::Mcp));
            let tools = ProjectionTools { definitions: &definitions, origins: &origins };
            let projection = context_projection::project(&snapshot, tools).map_err(|error| match error {
                ContextProjectionError::InvalidInput => ObserveError::Store(StoreError::InconsistentState),
                ContextProjectionError::TooLarge => ObserveError::ContextTooLarge,
            })?;
            mounts = mount_inventory(&snapshot, &definitions, builtin_count);
            projection
        } else {
            None
        };
        let status = if projection.is_some() {
            "available"
        } else if snapshot.wire_unavailable() || snapshot.wire_source().is_some() {
            "projection_unavailable"
        } else {
            "no_effective_config"
        };
        let mut response = snapshot.into_json_with_policy(&session_id, &agent_id, false, policy);
        response["projection_status"] = status.into();
        if let Some(projection) = projection {
            if let Some(mounts) = mounts {
                response["mounts"] = mounts;
            }
            response["system_messages"] = projection.system_messages;
            response["wire"] = projection.wire;
        }
        encode(response, policy)
    })
    .await
    .map_err(|_| ObserveError::Store(StoreError::ConnectionLost))?
}

fn encode(mut response: Value, policy: IncompleteTools) -> Result<Bytes, ObserveError> {
    if policy != IncompleteTools::Preserve {
        let messages = response["background_messages"].as_array_mut().ok_or(StoreError::InconsistentState)?;
        CreationBackground::normalize_export(messages).map_err(|_| StoreError::InconsistentState)?;
    }
    // Encode the whole success body under the same reservation. Send it only
    // when it fits, so a successful background export is always complete.
    let mut body = ResponseBuffer(Vec::with_capacity(4096));
    serde_json::to_writer(&mut body, &response).map_err(|error| {
        if error.is_io() {
            ObserveError::ContextTooLarge
        } else {
            ObserveError::Store(StoreError::InconsistentState)
        }
    })?;
    Ok(body.0.into())
}

/// SV-15. Never serialize the effective config, private catalogue or reviewer model.
/// Intersect original service declarations with the exact published tool set.
fn mount_inventory(
    snapshot: &anywhere_engine_store::store::observe::ContextSnapshot,
    tools: &[anywhere_engine_runtime::model_http::ResponsesTool],
    builtin_count: usize,
) -> Option<Value> {
    let input = snapshot.wire_source()?;
    let (_, fields) = input.tool_declaration_input();
    let text = |key: &str| fields.get(key).and_then(Value::as_str);
    let (builtin, dynamic) = tools.split_at(builtin_count);
    let builtins: Vec<_> = builtin.iter().map(|tool| json!({
        "name": tool.name, "title": tool.title, "description": tool.description,
        "input_schema": tool.parameters, "read_only": !tool.side_effect,
    })).collect();
    let published: std::collections::HashSet<_> = dynamic.iter().map(|t| t.name.as_str()).collect();
    let mcps: Vec<_> = fields.get("mcps").and_then(Value::as_array).into_iter().flatten()
        .filter_map(|config| {
            let name = config.get("name")?.as_str()?;
            let source = input.resolved_tools().get(name).filter(|s| s.kind == "mcp");
            let tools: Vec<_> = source.and_then(|s| s.tools.as_ref()).into_iter().flatten()
                .filter(|tool| tool["name"].as_str().is_some_and(|id| published.contains(id)))
                .map(|tool| {
                    let mut declaration = json!({
                        "name":tool["wire_name"], "title":tool["title"], "description":tool["description"],
                        "input_schema":tool["input_schema"], "read_only":tool["read_only"],
                    });
                    if let Some(output) = tool.get("output_schema") {
                        declaration["output_schema"] = output.clone();
                    }
                    declaration
                }).collect();
            Some(json!({
                "name":name, "transport":config["transport"].as_str(), "device":config["device"].as_str(),
                "status":source.map(|s| s.status), "reason":source.and_then(|s| s.reason.as_deref()), "tools":tools,
            }))
        }).collect();
    let skills: Vec<_> = fields.get("skills").and_then(Value::as_array).into_iter().flatten()
        .filter_map(|s| Some(json!({
            "name": s["name"].as_str()?, "description":s["description"].as_str(),
            "device":s["device"].as_str(), "path":s["path"].as_str(),
        }))).collect();
    let permission = fields.get("permission").and_then(Value::as_object).map(|config| {
        let mut visible = serde_json::Map::new();
        for key in ["preset", "name", "description", "presence", "attitude", "paths", "device_paths", "rules"] {
            if let Some(value) = config.get(key) {
                visible.insert(key.to_owned(), value.clone());
            }
        }
        visible
    });
    Some(json!({
        "agent_name":text("agent_name"), "agent_label":text("agent_label"), "is_main":input.is_main(),
        "builtins":builtins, "mcps":mcps, "skills":skills, "permission":permission,
        "subagents":input.prompt_config().get("subagents").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default(),
    }))
}

struct ResponseBuffer(Vec<u8>);

impl Write for ResponseBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.0.len();
        if bytes.len() > MAX_RESPONSE_BYTES - len {
            return Err(io::Error::other("context JSON exceeds its response budget"));
        }
        let capacity = self.0.capacity();
        if len + bytes.len() > capacity {
            let next = (capacity * 2).max(len + bytes.len()).min(MAX_RESPONSE_BYTES);
            self.0.reserve_exact(next - len);
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
