//! Product requests enter through the same authenticated Store admission path.

mod blocking;
#[cfg(test)]
mod stop_buffer_tests;
mod creation_background;
mod semantic_background;
mod history;
pub(crate) use history::{fork_from_checkpoint, rewind_from_checkpoint};
mod media;
mod secret_preparation;
mod submit;

pub(crate) use secret_preparation::SecretPreparation;
pub(crate) use blocking::respond as respond_to_block;
pub(crate) use submit::handle as submit_input;

use anywhere_engine_store::store::{
    NewSession, ProductSource,
    QueueSubagentStop, ReceiptVersions, SessionAdmission, StopAgent, StopOutcome,
    StoreError, WithdrawPendingInput, WithdrawPendingOutcome,
    observe::{ObserveAuthorization, ObserveError},
};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};

use crate::{
    AppState, committed_docs::CommitCue, device_tools::MediaError,
    engine_store::EngineStore, http::routes::json_response,
    identity::authenticate_product, message_bus::{Hint, ObservationEvent, Target},
    stop_observation,
};

pub(crate) async fn handle(state: &AppState<impl EngineStore>, request: Request<Incoming>) -> Response<Full<Bytes>> {
    if *state.shutdown.borrow() {
        return SessionError::Unavailable.into_response();
    }
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => return error.into_response(),
    };
    let product = principal.product_source();
    let result = match request.uri().path() {
        "/v1/sessions/subagents/stop" => stop_subagent(state, product, request.into_body()).await,
        "/v1/sessions/processes/abandon" => abandon_processes(state, product, request.into_body()).await,
        _ => {
            return json_response(
                StatusCode::NOT_FOUND,
                &json!({"error": "NOT_FOUND", "detail": "Route not found"}),
            );
        }
    };
    match result {
        Ok(value) => json_response(StatusCode::OK, &value),
        Err(error) => error.into_response(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateCurrent {
    request_id: String,
    #[serde(default = "main_agent")]
    main_agent_id: String,
    metadata: Option<Map<String, Value>>,
    #[serde(default)]
    background_messages: Value,
    #[serde(default, deserialize_with = "semantic_background::present")]
    messages: Option<Vec<semantic_background::Message>>,
    #[serde(default, deserialize_with = "semantic_background::present")]
    inherit_context: Option<semantic_background::Source>,
}

pub(crate) async fn create_current(
    store: &impl EngineStore,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let principal = match authenticate_product(store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return json_response(status, &json!({"error": {"code": code, "message": message}}));
        }
    };
    let mut request: CreateCurrent = match read_json(request.into_body()).await {
        Ok(request) => request,
        Err(_) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid request JSON shape"),
    };
    if request.request_id.trim().is_empty() || request.request_id.contains('\0')
        || request.main_agent_id.trim().is_empty() || request.main_agent_id.contains('\0')
    {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid request or main agent identifier");
    }
    let background = if request.inherit_context.is_some() || request.messages.is_some() {
        match semantic_background::prepare(store, principal.product_source(), &mut request).await {
            Ok(background) => background,
            Err(response) => return response,
        }
    } else {
        match creation_background::normalize(request.background_messages) {
            Ok(background) => background,
            Err(details) => return json_response(StatusCode::BAD_REQUEST, &json!({
                "error": {"code": "INVALID_BACKGROUND", "message": "Invalid background messages", "details": details}
            })),
        }
    };
    let session_id = match store.create_session_current(NewSession {
        product: principal.product_source(),
        request_id: &request.request_id,
        main_agent_id: &request.main_agent_id,
        metadata: request.metadata.as_ref(),
    }, background).await {
        Ok(SessionAdmission::Created(id) | SessionAdmission::AlreadyExists(id)) => id,
        Err(StoreError::RequestConflict) => return create_error(StatusCode::CONFLICT, "REQUEST_CONFLICT", "The creation request identifier already has different content"),
        Err(StoreError::InvalidIdentity) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid creation request"),
        Err(StoreError::UnverifiedProduct) => return create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(StoreError::SessionArchived) => return create_error(StatusCode::BAD_REQUEST, "SESSION_ARCHIVED", "Session is archived"),
        Err(_) => return create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Session storage is unavailable"),
    };
    json_response(StatusCode::OK, &json!({
        "request_id": request.request_id,
        "session_id": session_id,
        "main_agent_id": request.main_agent_id,
        "status": "created",
    }))
}

pub(crate) fn create_error(status: StatusCode, code: &'static str, message: &str) -> Response<Full<Bytes>> {
    json_response(status, &json!({"error": {"code": code, "message": message}}))
}

fn has_marker(value: &Value, marker: &str) -> bool {
    match value {
        Value::Object(map) => {
            map.contains_key(marker) || map.values().any(|value| has_marker(value, marker))
        }
        Value::Array(items) => items.iter().any(|item| has_marker(item, marker)),
        _ => false,
    }
}

fn validate_active_workspace(config: &Value) -> Result<(), SessionError> {
    let Some(workspaces) = config.get("workspaces") else {
        return Ok(());
    };
    let Some(active) = workspaces.get("active").and_then(Value::as_str).filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    if !workspaces.get("list").and_then(Value::as_array).is_some_and(|entries| {
        entries.iter().any(|entry| entry.get("id").and_then(Value::as_str) == Some(active))
    }) {
        return Err(SessionError::InvalidConfig(
            "workspaces.active: expected a workspace declared in workspaces.list".into(),
        ));
    }
    Ok(())
}

fn validate_builtin_tools(field: &str, value: Option<&Value>) -> Result<(), SessionError> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(());
    };
    // Sealed values have already passed the transport check and stay opaque.
    if value.get("$secret").is_some() {
        return Ok(());
    }
    // TL-37: the literal "all" is an explicit form of omission.
    if value.as_str() == Some("all") {
        return Ok(());
    }
    let tools = value.as_array().ok_or_else(|| {
        SessionError::InvalidConfig(format!(
            "{field}: expected \"all\" or an array of built-in tool names"
        ))
    })?;
    let exclusion = |name: &str| name.strip_prefix('!').is_some();
    let mixed = tools.iter().filter_map(Value::as_str).any(exclusion)
        && tools.iter().filter_map(Value::as_str).any(|name| !exclusion(name));
    if mixed {
        return Err(SessionError::InvalidConfig(format!(
            "{field}: plain entries and '!'-prefixed exclusions cannot be mixed"
        )));
    }
    for (index, value) in tools.iter().enumerate() {
        if value.get("$secret").is_some() {
            continue;
        }
        let name = value.as_str().ok_or_else(|| {
            SessionError::InvalidConfig(format!("{field}[{index}]: expected a built-in tool name"))
        })?;
        let name = name.strip_prefix('!').unwrap_or(name);
        if !crate::device_tools::DeviceTools::accepts_builtin_tool_config_name(name) {
            return Err(SessionError::InvalidConfig(format!(
                "{field}[{index}]: unknown built-in tool {name:?}"
            )));
        }
    }
    Ok(())
}

/// TL-38: a subagent's MCP service selection is "all" or an array of service
/// names that must exist in the session's `mcps`.
fn validate_subagent_mcps(
    field: &str,
    value: Option<&Value>,
    session_mcps: Option<&Value>,
) -> Result<(), SessionError> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(());
    };
    if value.get("$secret").is_some() {
        return Ok(());
    }
    if value.as_str() == Some("all") {
        return Ok(());
    }
    let names = value.as_array().ok_or_else(|| {
        SessionError::InvalidConfig(format!(
            "{field}: expected \"all\" or an array of service names"
        ))
    })?;
    let configured = session_mcps
        .and_then(Value::as_array)
        .map(|sources| {
            sources
                .iter()
                .filter_map(|source| source.get("name").and_then(Value::as_str))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    for (index, value) in names.iter().enumerate() {
        if value.get("$secret").is_some() {
            continue;
        }
        let name = value.as_str().ok_or_else(|| {
            SessionError::InvalidConfig(format!("{field}[{index}]: expected a service name"))
        })?;
        if !configured.contains(&name) {
            return Err(SessionError::InvalidConfig(format!(
                "{field}[{index}]: unknown MCP service {name:?}"
            )));
        }
    }
    Ok(())
}

fn validate_subagent_definitions(config: &Value) -> Result<(), SessionError> {
    let definitions_root = config;
    let Some(definitions) = config.get("subagents").filter(|value| !value.is_null()) else {
        return Ok(());
    };
    let definitions = definitions
        .as_array()
        .ok_or_else(|| SessionError::InvalidConfig("subagents: expected an array".into()))?;
    let mut names = std::collections::HashSet::new();
    // These fields are model-visible. A sealed value stays private and cannot serve as a catalogue field.
    for (index, definition) in definitions.iter().enumerate() {
        let invalid = |field, reason| {
            SessionError::InvalidConfig(format!("subagents[{index}]{field}: {reason}"))
        };
        let fields = definition
            .as_object()
            .filter(|object| !object.contains_key("$secret"))
            .ok_or_else(|| invalid("", "expected an object"))?;
        let name = fields
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty() && !name.bytes().any(|byte| byte.is_ascii_control()))
            .ok_or_else(|| invalid(".name", "expected a nonempty string without control characters"))?;
        if !names.insert(name) {
            return Err(invalid(".name", "duplicate definition name"));
        }
        if !fields
            .get("description")
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        {
            return Err(invalid(".description", "expected a nonblank string"));
        }
        if fields
            .get("label")
            .is_some_and(|value| !value.is_null() && !value.is_string())
        {
            return Err(invalid(".label", "expected a string"));
        }
        validate_builtin_tools(&format!("subagents[{index}].tools"), fields.get("tools"))?;
        if fields.contains_key("disabled_tools") {
            return Err(invalid(
                ".disabled_tools",
                "removed: use the tools selection (TL-37)",
            ));
        }
        validate_subagent_mcps(
            &format!("subagents[{index}].mcps"),
            fields.get("mcps"),
            definitions_root.get("mcps"),
        )?;
        validate_budget_keys(&format!("subagents[{index}].budget"), fields.get("budget"))
            .map_err(SessionError::InvalidConfig)?;
    }
    Ok(())
}

/// The main and every subagent definition share one closed budget key set.
/// `field` is the full location of the budget segment (`budget` or
/// `subagents[i].budget`) and prefixes the refusal, matching the other
/// configuration refusals.
/// Only a readable object is inspected. A missing, null or otherwise shaped
/// budget, and a budget that is itself one sealed envelope (an object holding
/// only `$secret`), are left to the existing budget reader: a misspelled limit
/// is never ignored silently and no envelope is opened here.
fn validate_budget_keys(field: &str, budget: Option<&Value>) -> Result<(), String> {
    const KEYS: [&str; 2] = ["max_steps", "max_wall_s"];
    let Some(limits) = budget.and_then(Value::as_object) else {
        return Ok(());
    };
    if limits.len() == 1 && limits.contains_key("$secret") {
        return Ok(());
    }
    let Some(unknown) = limits.keys().find(|key| !KEYS.contains(&key.as_str())) else {
        return Ok(());
    };
    Err(format!(
        "{field}: unknown budget key `{unknown}`; expected only {}",
        KEYS.join(" and ")
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WithdrawPending {
    session_id: String,
    input_request_id: String,
    #[serde(default, deserialize_with = "deserialize_expected_arrival")]
    expected_arrival: Option<i64>,
}

fn deserialize_expected_arrival<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<i64>, D::Error> {
    i64::deserialize(deserializer).map(Some)
}

pub(crate) async fn withdraw_pending_input(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    let WithdrawPending { session_id, input_request_id, expected_arrival } = match read_json(request.into_body()).await {
        Ok(request) => request,
        Err(_) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid input withdrawal"),
    };
    match state.store.withdraw_pending_input(WithdrawPendingInput {
        product: principal.product_source(),
        session_id: &session_id,
        input_request_id: &input_request_id,
        expected_arrival,
    }).await {
        Ok(WithdrawPendingOutcome::Withdrawn { agent_id, versions }) => {
            publish_withdrawal(state, Target { product_id: principal.product_source().product_id, session_id: &session_id, agent_id: &agent_id }, versions);
            json_response(StatusCode::OK, &json!({ "input_request_id": input_request_id, "status": "withdrawn" }))
        }
        Ok(WithdrawPendingOutcome::NotFound) => create_error(StatusCode::BAD_REQUEST, "INPUT_NOT_FOUND", "Pending input not found"),
        Err(StoreError::InvalidIdentity) => create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid input withdrawal"),
        Err(StoreError::UnverifiedProduct) => create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(StoreError::Forbidden | StoreError::AgentNotFound) => create_error(StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found"),
        Err(StoreError::SessionArchived) => create_error(StatusCode::BAD_REQUEST, "SESSION_ARCHIVED", "Session is archived"),
        Err(_) => create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Input withdrawal is unavailable"),
    }
}

fn publish_withdrawal(
    state: &AppState<impl EngineStore>,
    target: Target<'_>,
    versions: ReceiptVersions,
) {
    if let Some(cue) = CommitCue::new(versions.previous, versions.committed) {
        state.publications.committed(target, cue);
    } else {
        state.publications.observe(target, ObservationEvent::Refresh);
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopRun {
    session_id: String,
    run_id: String,
}

pub(crate) async fn stop_current_run(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if *state.shutdown.borrow() {
        return create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Execution control is unavailable");
    }
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    match stop_run(state, principal.product_source(), request.into_body()).await {
        Ok(value) => json_response(StatusCode::OK, &value),
        Err(SessionError::SessionNotFound) => create_error(StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found"),
        Err(SessionError::InvalidInput(_) | SessionError::Store(StoreError::InvalidIdentity)) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid stop request"),
        Err(SessionError::Store(StoreError::UnverifiedProduct)) =>
            create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(_) => create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Execution control is unavailable"),
    }
}

async fn stop_run(
    state: &AppState<impl EngineStore>,
    product: ProductSource<'_>,
    body: Incoming,
) -> Result<Value, SessionError> {
    let request: StopRun = read_json(body).await?;
    let (agent_id, _) = state.store.session_watermark(
        ObserveAuthorization::Request(product), &request.session_id,
    ).await.map_err(|error| match error {
        ObserveError::InvalidArgument => SessionError::InvalidInput("Invalid session identifier"),
        ObserveError::Store(StoreError::AgentNotFound | StoreError::Forbidden) => SessionError::SessionNotFound,
        ObserveError::Store(error) => SessionError::Store(error),
        _ => SessionError::Unavailable,
    })?;
    let target = Target { product_id: product.product_id, session_id: &request.session_id, agent_id: &agent_id };
    // The write itself is the one the stop-buffer tests drive (C-02/C-05): the product entry
    // and a same-process stop share this path, so the real entry is covered by them.
    let outcome = stop_loaded_run(
        &state.store,
        state.bus.as_ref(),
        product,
        target.session_id,
        target.agent_id,
        &request.run_id,
        state.scheduler.holder(),
    ).await.map_err(|error| match error {
        StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived => SessionError::SessionNotFound,
        error => SessionError::Store(error),
    })?;
    let status = if publish_stop(state, target, outcome) { "accepted" } else { "not_active" };
    Ok(json!({ "status": status, "run_id": request.run_id }))
}

/// Same-process ride-along buffer first (C-05), then live. The buffer rows stay
/// until the stop transaction commits (C-02).
pub(crate) struct PreparedStop {
    output: Option<anywhere_engine_store::store::StopPartialOutput>,
    buffered: Option<anywhere_engine_runtime::execution::StopPartialRead>,
}

impl PreparedStop {
    fn release_after(self, outcome: &StopOutcome) {
        if matches!(outcome, StopOutcome::Accepted { .. })
            && let Some(buffered) = &self.buffered
        {
            buffered.release_if_unchanged();
        }
    }
}

pub(crate) async fn partial_for_stop(
    bus: &dyn crate::message_bus::MessageBus,
    target: Target<'_>,
    run_id: &str,
) -> PreparedStop {
    if let Some(held) = anywhere_engine_runtime::execution::read_stop_partial(
        target.session_id,
        target.agent_id,
        run_id,
    ) {
        let output = held.output.clone();
        return PreparedStop { output: Some(output), buffered: Some(held) };
    }
    PreparedStop {
        output: stop_observation::capture(bus, target).await.filter(|output| output.run_id == run_id),
        buffered: None,
    }
}

/// The stop write behind `stop_current_run` and the same-process stop: the ride-along
/// buffer first (C-05), committed in one Store transaction whose success alone clears the
/// buffer rows (C-02). The product entry and the stop-buffer tests share this one path.
pub(crate) async fn stop_loaded_run(
    store: &impl EngineStore,
    bus: &dyn crate::message_bus::MessageBus,
    product: ProductSource<'_>,
    session_id: &str,
    agent_id: &str,
    run_id: &str,
    holder: &str,
) -> Result<StopOutcome, StoreError> {
    let target = Target { product_id: product.product_id, session_id, agent_id };
    let prepared = partial_for_stop(bus, target, run_id).await;
    let outcome = store.stop_run_with_partial(
        StopAgent { product, session_id, agent_id, holder },
        run_id,
        prepared.output.as_ref(),
    ).await?;
    prepared.release_after(&outcome);
    Ok(outcome)
}

fn publish_stop(
    state: &AppState<impl EngineStore>,
    target: Target<'_>,
    outcome: StopOutcome,
) -> bool {
    match outcome {
        StopOutcome::Idle => false,
        StopOutcome::Accepted { run_id, version, wake, result_delivery_queued, session_became_idle } => {
            if session_became_idle {
                state.publications.session_became_idle(target, &run_id, version);
            }
            if result_delivery_queued {
                state.delivery_wake.trigger();
            }
            state.publications.hint(Hint::Stopped {
                product_id: target.product_id.to_owned(),
                session_id: target.session_id.to_owned(),
                agent_id: target.agent_id.to_owned(),
                run_id: Some(run_id.clone()),
                delivery_id: None,
            });
            state.retirements.request(anywhere_engine_runtime::run_state::RunIdentity {
                product_id: target.product_id.to_owned(),
                session_id: target.session_id.to_owned(),
                agent_id: target.agent_id.to_owned(),
                run_id,
            });
            // SV-10: a stopped subagent has changed state; its parent's pipe is
            // told too. A main agent has no parent and nothing is published for it.
            // A stop carries no commit receipt, so the worker resolves the parent.
            state.publications.parent(target, None);
            if wake {
                state.publications.hint(Hint::Wake {
                    product_id: target.product_id.to_owned(),
                    session_id: target.session_id.to_owned(),
                    agent_id: target.agent_id.to_owned(),
                });
            }
            if let Ok(revision) = i64::try_from(version.revision) {
                state.publications.observe(target, ObservationEvent::Docs { revision });
            }
            true
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopSubagent {
    session_id: String,
    agent_id: String,
}

async fn stop_subagent(
    state: &AppState<impl EngineStore>,
    product: ProductSource<'_>,
    body: Incoming,
) -> Result<Value, SessionError> {
    let request: StopSubagent = read_json(body).await?;
    state.store.enqueue_subagent_stop(QueueSubagentStop {
        product,
        session_id: &request.session_id,
        child_agent_id: &request.agent_id,
    }).await?.ok_or(StoreError::InconsistentState)?;
    state.delivery_wake.trigger();
    Ok(json!({ "status": "stopping", "agent_id": request.agent_id }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AbandonProcesses {
    session_id: String,
    processes: Vec<ProcessEntry>,
}

#[derive(Deserialize, Serialize)]
struct ProcessEntry {
    // The caller can return archive blockers with their display fields intact.
    agent_id: String,
    process_id: String,
}

async fn abandon_processes(
    state: &AppState<impl EngineStore>,
    product: ProductSource<'_>,
    body: Incoming,
) -> Result<Value, SessionError> {
    use anywhere_engine_store::store::background_process::AbandonBackgroundProcesses;

    let request: AbandonProcesses = read_json(body).await?;
    let processes: Vec<_> = request.processes.iter()
        .map(|entry| (entry.agent_id.as_str(), entry.process_id.as_str()))
        .collect();
    let receipt = state.store.abandon_background_processes(AbandonBackgroundProcesses {
        product,
        session_id: &request.session_id,
        processes: &processes,
    }).await?;
    state.background_process_cancellation.cancel(&receipt.removed);
    if let Some(revision) = receipt.directory_revision {
        state.publications.process_directory_changed(product.product_id, &request.session_id, Some(revision));
    }
    for projection in receipt.projections {
        if let Some(cue) = CommitCue::new(projection.versions.previous, projection.versions.committed) {
            state.publications.committed(Target { product_id: product.product_id, session_id: &request.session_id, agent_id: &projection.agent_id }, cue);
        }
    }
    Ok(json!({ "status": "abandoned", "abandoned": request.processes }))
}

fn main_agent() -> String {
    "m".into()
}
async fn read_json<T: DeserializeOwned>(body: Incoming) -> Result<T, SessionError> {
    read_json_with_size(body).await.map(|(value, _)| value)
}

async fn read_json_with_size<T: DeserializeOwned>(body: Incoming) -> Result<(T, usize), SessionError> {
    let bytes = body
        .collect()
        .await
        .map_err(|_| SessionError::InvalidInput("Cannot read request body"))?
        .to_bytes();
    serde_json::from_slice(&bytes)
        .map(|value| (value, bytes.len()))
        .map_err(|_| SessionError::InvalidInput("Invalid request JSON shape"))
}

#[derive(Debug)]
pub(crate) enum SessionError {
    InvalidInput(&'static str),
    SessionNotFound,
    InvalidConfig(String),
    Unavailable,
    Media(MediaError),
    Store(StoreError),
}

impl From<StoreError> for SessionError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl SessionError {
    pub(crate) fn into_response(self) -> Response<Full<Bytes>> {
        let (status, code, detail) = match self {
            Self::InvalidInput(detail) => {
                (StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", detail.into())
            }
            Self::SessionNotFound => (
                StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found".into(),
            ),
            Self::InvalidConfig(detail) => (StatusCode::BAD_REQUEST, "INVALID_CONFIG", detail),
            Self::Media(MediaError::Denied) => (
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "Device authorization was denied".into(),
            ),
            Self::Media(MediaError::Unavailable) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "DEVICE_UNAVAILABLE",
                "The selected Device could not materialize the image".into(),
            ),
            Self::Media(MediaError::ResultUnknown) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "RESULT_UNKNOWN",
                "The Device did not confirm the image write".into(),
            ),
            Self::Store(StoreError::InvalidIdentity | StoreError::TargetIsSubagent) => (
                StatusCode::BAD_REQUEST,
                "INVALID_ARGUMENT",
                "Invalid target or request identity".into(),
            ),
            Self::Store(StoreError::TargetIsMainAgent) => (
                StatusCode::BAD_REQUEST,
                "NOT_A_SUBAGENT",
                "The target is the main agent".into(),
            ),
            Self::Store(StoreError::UnverifiedProduct) => (
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "Product authorization is no longer current".into(),
            ),
            Self::Store(StoreError::Forbidden) => (
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "The product does not own this session".into(),
            ),
            Self::Store(StoreError::AgentNotFound) => (
                StatusCode::BAD_REQUEST,
                "AGENT_NOT_FOUND",
                "Agent not found".into(),
            ),
            Self::Store(StoreError::SessionArchived) => (
                StatusCode::BAD_REQUEST,
                "SESSION_ARCHIVED",
                "Session is archived".into(),
            ),
            Self::Store(StoreError::RequestConflict) => (
                StatusCode::BAD_REQUEST,
                "REQUEST_CONFLICT",
                "The request identifier already has different content".into(),
            ),
            // A Store fault or a saturated/absent engine slot is the Engine's
            // own unavailability, never a Device the product should go check
            // (errors.md reserves `DEVICE_UNAVAILABLE` for image
            // materialisation and a Device operation that cannot connect). The
            // `Media` arm above keeps that code; this one joins the sibling
            // session routes that already answer `ENGINE_UNAVAILABLE`
            // (A11-MINOR-2).
            Self::Store(_) | Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ENGINE_UNAVAILABLE",
                "Session storage or execution is unavailable".into(),
            ),
        };
        json_response(status, &json!({ "error": code, "detail": detail }))
    }

    /// Every code `into_response` can answer for a session route, one line per
    /// arm above. `route_error_codes_match_the_openapi_operations` (in
    /// `identity::error`) holds each session route's OpenAPI `errors` against
    /// the codes a request to it can pass through, so a code changed in
    /// `into_response` cannot land without this list and the contract
    /// following it; `session_error_codes` below pins the list to the real
    /// responses.
    #[cfg(test)]
    pub(crate) const ALL_CODES: [&'static str; 12] = [
        "INVALID_ARGUMENT",
        "SESSION_NOT_FOUND",
        "INVALID_CONFIG",
        "FORBIDDEN",
        "DEVICE_UNAVAILABLE",
        "RESULT_UNKNOWN",
        "NOT_A_SUBAGENT",
        "UNAUTHORIZED",
        "AGENT_NOT_FOUND",
        "SESSION_ARCHIVED",
        "REQUEST_CONFLICT",
        "ENGINE_UNAVAILABLE",
    ];
}

// Declared at the file-module level so `#[path]` resolves from `src/`, like the
// other fixtures under `src/<module>/tests.rs`. Inside an inline module the base
// directory gains a virtual level that `..` cannot leave.
#[cfg(test)]
#[allow(dead_code)]
#[path = "../tests/pre_compact_support/mod.rs"]
mod support;

#[cfg(test)]
mod preview_defaults {
    use std::{num::NonZeroU16, sync::{Arc, OnceLock}};

    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{CreateSessionWithBackground, CreationBackground, MessageAdmission, PreDefaultContext, PreparedUserMessage, ScheduledAdmission, ScheduledAdmissionStore},
    };

    use super::support;
    use anywhere_engine_runtime::model_port::EffectiveModel;
    use crate::secrets::{MasterKeyring, SecretCodec};
    use rand::rngs::OsRng;
    use rsa::RsaPrivateKey;
    use rusqlite::{Connection, OpenFlags};

    use super::*;

    fn prepare_config(
        secrets: &SecretCodec,
        config: &Value,
    ) -> Result<(Value, Option<PreDefaultContext>), SessionError> {
        let mut sealed = secrets.receive_config(config).map_err(|error| {
            SessionError::InvalidConfig(format!("{}: {}", error.field(), error.reason()))
        })?;
        let model = sealed
            .get("model")
            .filter(|model| !model.is_null())
            .ok_or(SessionError::InvalidInput("A model configuration is required"))?;
        EffectiveModel::parse(model).map_err(|error| SessionError::InvalidConfig(error.to_string()))?;
        validate_active_workspace(&sealed)?;
        validate_builtin_tools("tools", sealed.get("tools"))?;
        if sealed.get("disabled_tools").is_some_and(|value| !value.is_null()) {
            return Err(SessionError::InvalidConfig(
                "disabled_tools: removed: use the tools selection (TL-37)".into(),
            ));
        }
        validate_budget_keys("budget", sealed.get("budget")).map_err(SessionError::InvalidConfig)?;
        validate_subagent_definitions(&sealed)?;
        crate::device_tools::validate_skill_inventories(&sealed, true).map_err(SessionError::InvalidConfig)?;
        crate::pre_compact::validate_submit_config(&sealed)
            .map_err(|detail| SessionError::InvalidConfig(detail.into()))?;
        crate::device_tools::normalize_main_permission(&mut sealed)
            .map_err(|detail| SessionError::InvalidConfig(detail.into()))?;
        let fields = sealed.as_object_mut().ok_or_else(|| {
            SessionError::InvalidConfig("Expected a configuration object".into())
        })?;
        let pre_default_context = crate::subagent_tools::normalize_tool_preview_limits(fields)
            .map_err(|detail| SessionError::InvalidConfig(detail.into()))?;
        Ok((sealed, pre_default_context))
    }

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "preview-default-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };

    fn codec() -> &'static SecretCodec {
        static CODEC: OnceLock<SecretCodec> = OnceLock::new();
        CODEC.get_or_init(|| {
            SecretCodec::new(Arc::new(RsaPrivateKey::new(&mut OsRng, 2048).unwrap()), None).unwrap()
        })
    }

    struct Fixture {
        _directory: tempfile::TempDir,
        current: SqliteProvider,
        inspect: Connection,
        session: String,
    }

    impl Fixture {
        async fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("engine.db");
            let current = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
            Connection::open(&path).unwrap().execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [PRODUCT.product_id],
            ).unwrap();
            let SessionAdmission::Created(session) = current.create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            ).await.unwrap() else {
                panic!("first request creates the fixture session");
            };
            Self {
                _directory: directory,
                current,
                inspect: Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap(),
                session,
            }
        }

        async fn admit_current(
            &self,
            key: &str,
            wire: &Value,
        ) -> Result<ScheduledAdmission, StoreError> {
            let (prepared, _) = prepare_config(codec(), wire).unwrap();
            let prepared = super::pending_fixture_config::pending_config(prepared.as_object().unwrap());
            self.current
                .submit_pending_message(message(&self.session, key, &prepared))
                .await
                .map(|(_, scheduled)| scheduled)
        }

        fn pending_config(&self, key: &str) -> Value {
            let stored: String = self.inspect.query_row(
                "SELECT config FROM inbox WHERE request_id = ?1", [key], |row| row.get(0),
            ).unwrap();
            serde_json::from_str(&stored).unwrap()
        }
    }

    fn message<'a>(session_id: &'a str, request_id: &'a str, config: &'a Map<String, Value>) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT, session_id, agent_id: "m", request_id,
            body: "preview defaults", title: None, config, metadata: None,
        }
    }

    fn wire_config() -> Value {
        json!({"model":{"name":"fixture", "provider":"openai-responses", "base_url":"http://127.0.0.1:1"}})
    }

    // @proves CF-02 CF-11
    #[tokio::test]
    async fn a_new_key_persists_only_the_effective_defaults() {
        let fixture = Fixture::new().await;
        let wire = wire_config();
        let first = fixture.admit_current("new-key", &wire).await.unwrap();
        let MessageAdmission::Delivered(original) = first.admission else {
            panic!("the new request should be admitted");
        };
        assert_eq!(fixture.pending_config("new-key")["agent"]["context"], json!({
            "tool_result_limit":"10%", "tool_result_batch_limit":"10%",
        }));
        assert_eq!(fixture.admit_current("new-key", &wire).await.unwrap().admission, MessageAdmission::AlreadyDelivered(original));
    }

    /// One synthetic transport key, shared by the codec under test and the
    /// envelope producer, so a declared `$enc` opens and is resealed.
    fn sealing_key() -> &'static Arc<rsa::RsaPrivateKey> {
        static KEY: OnceLock<Arc<rsa::RsaPrivateKey>> = OnceLock::new();
        KEY.get_or_init(|| Arc::new(rsa::RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap()))
    }

    /// A codec with a master keyring, so a declared `$enc` value is resealed
    /// into an engine-side `$secret` envelope exactly as at the write boundary.
    fn sealing_codec() -> SecretCodec {
        use base64::Engine as _;
        let master = base64::engine::general_purpose::STANDARD.encode([0x41; 32]);
        SecretCodec::new(
            sealing_key().clone(),
            Some(MasterKeyring::from_base64([("active", master.as_str())], "active").unwrap()),
        )
        .unwrap()
    }

    fn sealed_budget(plaintext: &str) -> Value {
        support::seal(&rsa::RsaPublicKey::from(sealing_key().as_ref()), plaintext)
    }

    // The main budget and every subagent definition budget accept only the
    // two budget keys. Each refusal names the location and the key.
    // @proves CF-01 CF-11
    #[test]
    fn unknown_budget_keys_are_refused_for_the_main_and_subagent_budgets_alike() {
        let secrets = codec();
        let model = wire_config()["model"].clone();
        let prepare = |budget: Option<Value>, child: Option<Value>| {
            let mut wire = json!({"model":model});
            if let Some(budget) = budget {
                wire["budget"] = budget;
            }
            if let Some(child) = child {
                wire["subagents"] = json!([{"name":"explore", "description":"Inspect the fixture", "budget":child}]);
            }
            prepare_config(secrets, &wire).map(|(sealed, _)| sealed)
        };
        for key in ["max_tokens", "max_cost_usd", "max_step"] {
            let main = prepare(Some(json!({key: 1})), None).unwrap_err();
            let expected = format!(
                "budget: unknown budget key `{key}`; expected only max_steps and max_wall_s"
            );
            assert!(
                matches!(main, SessionError::InvalidConfig(ref detail) if detail == &expected),
                "{main:?}"
            );
            let child = prepare(None, Some(json!({key: 1}))).unwrap_err();
            let expected = format!(
                "subagents[0].budget: unknown budget key `{key}`; expected only max_steps and max_wall_s"
            );
            assert!(
                matches!(child, SessionError::InvalidConfig(ref detail) if detail == &expected),
                "{child:?}"
            );
        }
        // A real key beside an unknown one does not make the unknown one pass.
        assert!(prepare(Some(json!({"max_steps":20, "max_tokens":1})), None).is_err());
        // The second definition is located by its own index.
        let wire = json!({"model":model, "subagents":[
            {"name":"first", "description":"Inspect the first fixture"},
            {"name":"second", "description":"Inspect the second fixture", "budget":{"max_tokens":1}},
        ]});
        assert!(
            matches!(prepare_config(secrets, &wire), Err(SessionError::InvalidConfig(ref detail))
            if detail.starts_with("subagents[1].budget: unknown budget key `max_tokens`"))
        );
    }

    // The check reads only a readable object. An omitted, null or sealed budget
    // keeps its existing handling: nothing is refused and no envelope is opened.
    // @proves CF-01 CF-11
    #[test]
    fn omitted_null_and_sealed_budgets_are_left_to_the_existing_reader() {
        let secrets = codec();
        let model = wire_config()["model"].clone();
        for budget in [
            None,
            Some(Value::Null),
            Some(json!({})),
            Some(json!({"max_steps":null, "max_wall_s":null})),
        ] {
            let mut wire = json!({"model":model});
            if let Some(budget) = budget {
                wire["budget"] = budget;
            }
            prepare_config(secrets, &wire).expect("an omitted, null or empty budget loads");
        }
        // `prepare_config` seals a declared `$enc` itself. A sealed envelope is
        // then opaque to the budget check: the segment is neither refused nor
        // opened, and no plaintext survives in the prepared configuration.
        let secrets = sealing_codec();
        let sealed_segment = |budget: Value| {
            let wire = json!({"model":model, "budget":budget});
            let (prepared, _) =
                prepare_config(&secrets, &wire).expect("a sealed budget is not inspected");
            prepared["budget"].clone()
        };
        // The whole budget segment is one sealed value.
        let budget = sealed_segment(sealed_budget("{\"max_steps\":20}"));
        assert!(
            budget.get("$secret").is_some(),
            "the segment is resealed as one envelope"
        );
        assert!(
            !budget.to_string().contains("max_steps"),
            "the envelope is kept unopened"
        );
        assert!(
            !budget.to_string().contains("$enc"),
            "no transport envelope is kept"
        );

        // One key's value is a sealed value beside a readable key: the readable
        // key is kept as declared and the sealed value is neither opened nor refused.
        let budget = sealed_segment(json!({"max_steps": sealed_budget("20"), "max_wall_s": 600}));
        assert!(budget["max_steps"].get("$secret").is_some());
        assert_eq!(budget["max_wall_s"], 600);

        // A sealed value never hides an unknown sibling key.
        let wire = json!({"model":model, "budget":{
            "max_steps": sealed_budget("20"), "max_tokens": sealed_budget("1"),
        }});
        assert!(
            matches!(prepare_config(&secrets, &wire), Err(SessionError::InvalidConfig(ref detail))
            if detail == "budget: unknown budget key `max_tokens`; expected only max_steps and max_wall_s")
        );
        // An object carrying `$secret` beside another key never reaches the
        // budget check: sealing refuses that shape first (CF-17, owned by the
        // secret boundary's own tests), so the check cannot be hidden behind it.
    }
}

#[cfg(test)]
#[path = "../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;

// A11-MINOR-2: a Store fault or an absent engine slot is the Engine's own
// unavailability, not a Device the product should go and check (errors.md
// reserves `DEVICE_UNAVAILABLE` for image materialisation and a Device
// operation that cannot connect; its SDK recovery is `check_device`). The two
// routes that surface `SessionError::into_response` — `POST
// /v1/sessions/subagents/stop` and `POST /v1/sessions/processes/abandon` — used
// to answer the device code for a storage failure, unlike their sibling
// `create`, `withdraw`, `stop` and `blocks/respond` routes. Pinned on the
// response builder directly: a storage failure cannot be provoked
// deterministically over HTTP from the process harness.
#[cfg(test)]
mod session_error_codes {
    use super::{MediaError, SessionError, StoreError};
    use http_body_util::BodyExt as _;

    async fn render(error: SessionError) -> (hyper::StatusCode, serde_json::Value) {
        let response = error.into_response();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn a_store_fault_or_absent_slot_is_engine_unavailable() {
        for error in [
            SessionError::Store(StoreError::AtCapacity),
            SessionError::Store(StoreError::InconsistentState),
            SessionError::Unavailable,
        ] {
            let (status, body) = render(error).await;
            assert_eq!(status, hyper::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body["error"], "ENGINE_UNAVAILABLE", "{body}");
            assert_ne!(body["error"], "DEVICE_UNAVAILABLE");
        }
    }

    // The image arm is the one legitimate `DEVICE_UNAVAILABLE` on this surface
    // and must not be swept along by the repair above.
    #[tokio::test]
    async fn an_image_that_no_device_could_materialize_stays_device_unavailable() {
        let (status, body) = render(SessionError::Media(MediaError::Unavailable)).await;
        assert_eq!(status, hyper::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], "DEVICE_UNAVAILABLE");
        let (status, body) = render(SessionError::Media(MediaError::ResultUnknown)).await;
        assert_eq!(status, hyper::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], "RESULT_UNKNOWN");
    }

    // `ALL_CODES` is the Rust side of the OpenAPI route comparison, so it must
    // be exactly what `into_response` emits: one constructible error per arm
    // covers every entry (no dead code listed), and nothing rendered is absent
    // from it (no code slipped past the list). The payload-carrying `StoreError`
    // variants share the one fallback arm with `AtCapacity`, which stands in.
    #[tokio::test]
    async fn all_codes_is_exactly_what_into_response_emits() {
        let arms = [
            SessionError::InvalidInput("x"),
            SessionError::SessionNotFound,
            SessionError::InvalidConfig("x".into()),
            SessionError::Media(MediaError::Denied),
            SessionError::Media(MediaError::Unavailable),
            SessionError::Media(MediaError::ResultUnknown),
            SessionError::Store(StoreError::InvalidIdentity),
            SessionError::Store(StoreError::TargetIsSubagent),
            SessionError::Store(StoreError::TargetIsMainAgent),
            SessionError::Store(StoreError::UnverifiedProduct),
            SessionError::Store(StoreError::Forbidden),
            SessionError::Store(StoreError::AgentNotFound),
            SessionError::Store(StoreError::SessionArchived),
            SessionError::Store(StoreError::RequestConflict),
            SessionError::Store(StoreError::AtCapacity),
            SessionError::Unavailable,
        ];
        let mut emitted = std::collections::BTreeSet::new();
        for error in arms {
            let (_, body) = render(error).await;
            let code = body["error"].as_str().unwrap().to_owned();
            assert!(
                SessionError::ALL_CODES.contains(&code.as_str()),
                "{code} is rendered but missing from SessionError::ALL_CODES"
            );
            emitted.insert(code);
        }
        for code in SessionError::ALL_CODES {
            assert!(emitted.contains(code), "{code} is listed in ALL_CODES but no arm renders it");
        }
        assert_eq!(emitted.len(), SessionError::ALL_CODES.len(), "ALL_CODES has a duplicate");
    }
}
