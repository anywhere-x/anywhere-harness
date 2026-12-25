use std::collections::{HashMap, HashSet};

use anywhere_engine_runtime::model_http::wire_tool_name;
use anywhere_engine_store::store::{
    McpToolDeclaration, MessageAdmission, NormalizedImage, PendingCompactionConfig, PendingMessagePreflight,
    PreparedUserMessage, StoreError, config_patch, mcp_identifier,
    observe::ObserveAuthorization,
    validate_catalog_shapes,
};
use http_body_util::Full;
use hyper::{Request, Response, StatusCode, body::{Bytes, Incoming}};
use rand::{RngCore, rngs::OsRng};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{SessionError, create_error, has_marker, media, read_json_with_size};
use crate::secrets::SecretCodec;
use crate::{
    AppState, committed_docs::CommitCue, engine_store::EngineStore,
    device_tools::{MediaAdmission, MediaError},
    http::routes::json_response, identity::authenticate_product,
    message_bus::{Hint, ObservationEvent, Target},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submission {
    session_id: String,
    #[serde(default, deserialize_with = "provided_string")]
    request_id: Option<String>,
    input: Input,
    #[serde(default, deserialize_with = "provided_config")]
    config: Option<Map<String, Value>>,
    #[serde(default, deserialize_with = "provided_config")]
    config_patch: Option<Map<String, Value>>,
}

fn provided_string<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

pub(super) fn provided_config<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Map<String, Value>>, D::Error> {
    Map::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    Message {
        text: String,
        title: Option<String>,
        metadata: Option<Map<String, Value>>,
        #[serde(default)]
        images: Vec<media::UploadImage>,
    },
    Compact {
        #[serde(default, deserialize_with = "provided_string")]
        instruction: Option<String>,
    },
    ConfigUpdate,
}

pub(crate) async fn handle(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let admitted_at = state.trace.as_ref().map(|_| std::time::Instant::now());
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    let (Submission { session_id, request_id, mut input, config, config_patch }, request_bytes) =
        match read_json_with_size(request.into_body()).await {
            Ok(request) => request,
            Err(_) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid input submission"),
        };
    let images = match &mut input {
        Input::Message { images, .. } => std::mem::take(images),
        _ => Vec::new(),
    };
    let (text, title, metadata) = match &input {
        Input::Message { text, title, metadata, .. } => (text.as_str(), title.as_deref(), metadata.as_ref()),
        _ => ("", None, None),
    };
    if session_id.trim().is_empty()
        || session_id.bytes().any(|byte| byte.is_ascii_control())
        || matches!(&input, Input::Message { .. } if text.trim().is_empty() && images.is_empty())
    {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "A session ID and message text or images are required");
    }
    let request_id = match request_id {
        Some(id) if !id.trim().is_empty() && !id.contains('\0') => id,
        Some(_) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid request identifier"),
        None => match new_request_id() {
            Ok(id) => id,
            Err(_) => return unavailable(),
        },
    };
    let (config, patch) = match (config, config_patch) {
        (config, None) => (config, false),
        (None, Some(patch)) => (Some(patch), true),
        _ => return create_error(
            StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Provide at most one configuration field",
        ),
    };
    let inherited = config.is_none();
    if matches!(input, Input::ConfigUpdate) && inherited {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Configuration update requires config or config_patch");
    }
    let config = match config {
        Some(config) => match prepare_config(state, config, patch, request_bytes).await {
            Ok(config) => config,
            Err(response) => return response,
        },
        None => Map::new(),
    };
    let prepared = PreparedUserMessage {
        product: principal.product_source(),
        session_id: &session_id,
        agent_id: "",
        request_id: &request_id,
        body: text,
        title,
        metadata,
        config: &config,
    };
    let attachments = if images.is_empty() {
        Vec::new()
    } else {
        match materialize_images(state, prepared, inherited, patch, images).await {
            Ok(Some(attachments)) => attachments,
            Ok(None) => return accepted(&request_id),
            Err(response) => return response,
        }
    };
    let trace = state.trace.as_deref()
        .filter(|_| prepared.product.product_id == crate::bench_trace::PRODUCT_ID);
    let traced_agent = if let (Some(trace), Some(at)) = (trace, admitted_at) {
        match state.store.session_watermark(
            ObserveAuthorization::Request(prepared.product), &session_id,
        ).await {
            Ok((agent_id, _)) => {
                trace.begin(&session_id, &agent_id, &request_id, at);
                Some(agent_id)
            }
            Err(_) => None,
        }
    } else {
        None
    };
    let admission = async { match &input {
        Input::Compact { instruction } => {
            let mode = match (inherited, patch) {
                (true, _) => PendingCompactionConfig::Inherited,
                (_, true) => PendingCompactionConfig::Patch(&config),
                _ => PendingCompactionConfig::Config,
            };
            state.store.submit_pending_compaction(prepared, mode, instruction.as_deref()).await
        }
        Input::ConfigUpdate => state.store.submit_pending_config_update(prepared, patch).await,
        Input::Message { .. } if inherited => state.store.submit_pending_inherited_config_with_images(prepared, &attachments).await,
        Input::Message { .. } if patch => state.store.submit_pending_config_patch_with_images(prepared, &config, &attachments).await,
        Input::Message { .. } => state.store.submit_pending_message_with_images(prepared, &attachments).await,
    } };
    let admitted = crate::bench_trace::Trace::measure_store(
        trace.filter(|_| traced_agent.is_some()), &session_id,
        traced_agent.as_deref().unwrap_or_default(), crate::bench_trace::StoreCall::Admit, admission,
    ).await;
    if let (Some(trace), Some(agent_id)) = (trace, traced_agent.as_deref()) {
        if matches!(&admitted, Ok((id, receipt)) if id == agent_id
            && matches!(receipt.admission, MessageAdmission::Delivered(_))) {
            trace.confirmed(&session_id, agent_id, &request_id);
        } else {
            trace.rejected(&session_id, agent_id, &request_id);
        }
    }
    let (agent_id, receipt) = match admitted {
        Ok(result) => result,
        Err(StoreError::UnverifiedProduct) => return create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(StoreError::Forbidden | StoreError::AgentNotFound) => return create_error(StatusCode::NOT_FOUND, "SESSION_NOT_FOUND", "Session not found"),
        Err(StoreError::SessionArchived) => return create_error(StatusCode::BAD_REQUEST, "SESSION_ARCHIVED", "Session is archived"),
        Err(StoreError::InvalidIdentity) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid input submission"),
        Err(_) => return unavailable(),
    };
    if let (Some(trace), None, Some(at)) = (trace, traced_agent.as_deref(), admitted_at)
        && matches!(receipt.admission, MessageAdmission::Delivered(_))
    {
        // The pre-admission watermark is an optimization for joining the trace
        // to an agent; a successful admission already declares the authoritative
        // agent id. Do not lose benchmark evidence when that advisory read races
        // the first admission.
        trace.begin(&session_id, &agent_id, &request_id, at);
        trace.confirmed(&session_id, &agent_id, &request_id);
    }

    if matches!(receipt.admission, MessageAdmission::Delivered(_)) {
        let target = Target { product_id: principal.product_source().product_id, session_id: &session_id, agent_id: &agent_id };
        let woken = receipt.wake.is_some();
        if let Some(target) = receipt.wake {
            state.publications.hint(Hint::Wake { product_id: target.product_id, session_id: target.session_id, agent_id: target.agent_id });
        }
        if let Some(cue) = receipt.projection.and_then(|versions| CommitCue::new(versions.previous, versions.committed)) {
            state.publications.committed(target, cue);
        } else {
            state.publications.observe(target, ObservationEvent::Refresh);
        }
        if !woken {
            state.publications.observe_inbox(target);
        }
    }
    accepted(&request_id)
}

fn accepted(request_id: &str) -> Response<Full<Bytes>> {
    json_response(StatusCode::OK, &json!({"request_id": request_id, "status": "accepted"}))
}

async fn materialize_images(
    state: &AppState<impl EngineStore>,
    request: PreparedUserMessage<'_>,
    inherited: bool,
    patch: bool,
    images: Vec<media::UploadImage>,
) -> Result<Option<Vec<NormalizedImage>>, Response<Full<Bytes>>> {
    let preflight = || state.store.pending_message_preflight(
        request.product, request.session_id, request.request_id,
    );
    let (agent_id, baseline) = match preflight().await.map_err(|error| image_error(error.into()))? {
        PendingMessagePreflight::Pending => return Ok(None),
        PendingMessagePreflight::Ready { agent_id, config } => (agent_id, config),
    };
    let effective;
    let device_config = if inherited || patch {
        if patch {
            effective = config_patch::apply_input(&baseline.unwrap_or_default(), request.config)
                .map_err(|_| create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", "Cannot apply configuration patch"))?;
        } else {
            effective = baseline.ok_or_else(|| {
                create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", "Images require an effective device configuration")
            })?;
        }
        &effective
    } else {
        request.config
    };
    let outcome = media::materialize_uploads(state, MediaAdmission {
        product: request.product,
        session_id: request.session_id,
        agent_id: &agent_id,
        request_id: request.request_id,
    }, device_config, images, || async {
        matches!(preflight().await, Ok(PendingMessagePreflight::Ready { agent_id: current, .. }) if current == agent_id)
    }).await;
    match outcome {
        Err(SessionError::Media(MediaError::Denied))
            if matches!(preflight().await, Ok(PendingMessagePreflight::Pending)) => Ok(None),
        result => result.map(Some).map_err(image_error),
    }
}

fn image_error(error: SessionError) -> Response<Full<Bytes>> {
    match error {
        SessionError::InvalidInput(message) => create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", message),
        SessionError::Store(StoreError::Forbidden | StoreError::AgentNotFound) =>
            create_error(StatusCode::NOT_FOUND, "SESSION_NOT_FOUND", "Session not found"),
        SessionError::Store(StoreError::SessionArchived) =>
            create_error(StatusCode::BAD_REQUEST, "SESSION_ARCHIVED", "Session is archived"),
        SessionError::Store(StoreError::InvalidIdentity) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid input submission"),
        SessionError::Store(StoreError::UnverifiedProduct) =>
            create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        SessionError::Media(MediaError::Denied) =>
            create_error(StatusCode::FORBIDDEN, "FORBIDDEN", "Device authorization was denied"),
        SessionError::Media(MediaError::Unavailable) =>
            create_error(StatusCode::SERVICE_UNAVAILABLE, "DEVICE_UNAVAILABLE", "The selected Device could not materialize the image"),
        SessionError::Media(MediaError::ResultUnknown) =>
            create_error(StatusCode::SERVICE_UNAVAILABLE, "RESULT_UNKNOWN", "The Device did not confirm the image write"),
        _ => unavailable(),
    }
}

pub(super) async fn prepare_config(
    state: &AppState<impl EngineStore>,
    config: Map<String, Value>,
    patch: bool,
    request_bytes: usize,
) -> Result<Map<String, Value>, Response<Full<Bytes>>> {
    if (!patch && !config.get("permission").is_some_and(Value::is_object)) || config.keys().any(|key| {
        !matches!(key.as_str(), "agent" | "models" | "permission" | "devices" | "workspaces"
            | "hooks" | "mcps" | "subagents" | "max_running_subagents" | "subagent_model_ids"
            | "model_output_redaction")
            && !(patch && key == "remove")
    }) {
        return Err(create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", "Invalid execution configuration shape"));
    }
    if patch && let Err(reason) = config_patch::validate_entry(&config) {
        return Err(create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", &reason.to_string()));
    }
    let wire = Value::Object(config);
    let prepared = if has_marker(&wire, "$enc") {
        let secrets = state.secrets.clone();
        state.secret_preparation.run(&state.secret_slots, &state.shutdown, request_bytes, move || {
            seal_config(&secrets, &wire, patch)
        }).await
    } else {
        seal_config(&state.secrets, &wire, patch)
    };
    prepared.map_err(|error| match error {
        super::SessionError::Unavailable => unavailable(),
        super::SessionError::InvalidConfig(reason) => {
            create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", &reason)
        }
        _ => create_error(StatusCode::BAD_REQUEST, "INVALID_CONFIG", "Invalid execution configuration"),
    })
}

fn seal_config(
    secrets: &SecretCodec,
    wire: &Value,
    patch: bool,
) -> Result<Map<String, Value>, super::SessionError> {
    let mut sealed = secrets.receive_config(wire).map_err(|_| {
        super::SessionError::InvalidInput("Invalid configuration secret")
    })?;
    crate::device_tools::resource_config::resolve(&mut sealed, !patch)
        .map_err(super::SessionError::InvalidConfig)?;
    super::validate_subagent_definitions(&sealed)?;
    let fields = sealed.as_object().ok_or(super::SessionError::InvalidInput(
        "Expected an execution configuration object",
    ))?;
    validate_catalog_shapes(fields)
        .map_err(|reason| super::SessionError::InvalidConfig(reason.into()))?;
    validate_mcp_config(fields.get("mcps")).map_err(super::SessionError::InvalidConfig)?;
    validate_model_output_redaction(fields.get("model_output_redaction"))
        .map_err(super::SessionError::InvalidConfig)?;
    let agent = fields.get("agent");
    super::validate_budget_keys("agent.budget", agent.and_then(|agent| agent.get("budget")))
        .map_err(super::SessionError::InvalidConfig)?;
    super::validate_builtin_tools("agent.tools", agent.and_then(|agent| agent.get("tools")))?;
    if agent.and_then(|agent| agent.get("disabled_tools")).is_some_and(|value| !value.is_null()) {
        return Err(super::SessionError::InvalidConfig(
            "agent.disabled_tools: removed: use the tools selection (TL-37)".into(),
        ));
    }
    crate::device_tools::validate_skill_inventories(&sealed, !patch)
        .map_err(super::SessionError::InvalidConfig)?;
    crate::pre_compact::validate_submit_config(&sealed).map_err(super::SessionError::InvalidInput)?;
    if !patch {
        super::validate_active_workspace(&sealed)?;
        crate::device_tools::normalize_main_permission(&mut sealed)
            .map_err(super::SessionError::InvalidInput)?;
    }
    match sealed {
        Value::Object(config) => Ok(config),
        _ => Err(super::SessionError::InvalidInput("Expected an execution configuration object")),
    }
}

/// CF-30: `model_output_redaction` is null, a sealed envelope, or an array whose items
/// are non-empty strings or sealed envelopes. Refusals name the field only, never a value.
fn validate_model_output_redaction(terms: Option<&Value>) -> Result<(), String> {
    let Some(terms) = terms else {
        return Ok(());
    };
    if terms.is_null() || is_sealed_envelope(terms) {
        return Ok(());
    }
    let items = terms.as_array().ok_or("model_output_redaction: expected null, an array, or an encrypted value")?;
    for (index, item) in items.iter().enumerate() {
        if is_sealed_envelope(item) {
            continue;
        }
        if !item.as_str().is_some_and(|term| !term.is_empty()) {
            return Err(format!(
                "model_output_redaction[{index}]: expected a non-empty string or an encrypted value"
            ));
        }
    }
    Ok(())
}

/// A transport envelope already sealed by `receive_config`: `{$secret: ...}` and nothing else.
fn is_sealed_envelope(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| fields.len() == 1 && fields.contains_key("$secret"))
}

fn validate_mcp_config(mcps: Option<&Value>) -> Result<(), String> {
    let Some(mcps) = mcps else {
        return Ok(());
    };
    let sources = mcps.as_array().ok_or("mcps: expected an array")?;
    let mut source_names = HashSet::new();
    let mut model_tool_names = HashMap::new();
    for (index, source) in sources.iter().enumerate() {
        let source = source.as_object()
            .ok_or_else(|| format!("mcps[{index}]: expected an object"))?;
        let source_name = source.get("name").and_then(Value::as_str);
        if let Some(name) = source_name
            && !source_names.insert(name)
        {
            return Err(format!("mcps[{index}].name: duplicate MCP service name"));
        }
        if let Some(tools) = source.get("tools").and_then(Value::as_array) {
            let mut tool_names = HashSet::new();
            for (tool_index, tool) in tools.iter().enumerate() {
                let Some(name) = tool.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if !tool_names.insert(name) {
                    return Err(format!("mcps[{index}].tools[{tool_index}].name: duplicate MCP tool name"));
                }
                if !McpToolDeclaration::definition_supports_input_protocol(tool) {
                    continue;
                }
                if let Some(source_name) = source_name.filter(|name| mcp_identifier(name))
                    && mcp_identifier(name)
                {
                    let full_name = format!("{source_name}.{name}");
                    let model_name = wire_tool_name(&full_name);
                    if let Some(previous) = model_tool_names.insert(model_name, full_name.clone()) {
                        return Err(format!(
                            "mcps[{index}].tools[{tool_index}].name: MCP tools {previous} and {full_name} have the same model name"
                        ));
                    }
                }
            }
        }
        if let Some(timeout) = source.get("timeout_s") {
            if source.contains_key("timeouts") {
                return Err(format!("mcps[{index}]: timeout_s and timeouts are mutually exclusive"));
            }
            if source.get("transport").and_then(Value::as_str) != Some("http") {
                return Err(format!("mcps[{index}].timeout_s: only available for HTTP MCP"));
            }
            if !timeout.as_f64().is_some_and(|seconds| seconds > 0.0 && seconds <= 300.0) {
                return Err(format!("mcps[{index}].timeout_s: expected seconds greater than 0 and at most 300"));
            }
        }
        if let Some(timeouts) = source.get("timeouts") {
            let stages = timeouts.as_object()
                .ok_or_else(|| format!("mcps[{index}].timeouts: expected an object"))?;
            for (stage, value) in stages {
                if !matches!(stage.as_str(), "initialize_s" | "list_tools_s" | "call_tool_s") {
                    return Err(format!("mcps[{index}].timeouts: unknown timeout stage"));
                }
                if !value.as_f64().is_some_and(|seconds| seconds.is_finite() && seconds > 0.0) {
                    return Err(format!("mcps[{index}].timeouts.{stage}: expected finite positive seconds"));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn new_request_id() -> Result<String, rand::Error> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let mut randomness = [0; 16];
    OsRng.try_fill_bytes(&mut randomness)?;
    Ok(format!("input_{}", URL_SAFE_NO_PAD.encode(randomness)))
}

fn unavailable() -> Response<Full<Bytes>> {
    create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Input submission is unavailable")
}
