//! DO-01..DO-11 product-owned operations. DeviceTools owns dispatch and the
//! Device's authority, independently of every session and tool permission policy.

#[cfg(test)]
mod admission_test;
mod multipart;
mod request;
mod response;

use std::{future::Future, time::{Duration, Instant}};

use anywhere_engine_core::PortFuture;
use anywhere_engine_store::store::{ProductSource, ProductStatus, ProductStore};
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, Request, StatusCode, body::Incoming, header};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{sync::{Semaphore, SemaphorePermit, watch}, time::timeout};

use crate::{
    AppState,
    device_endpoint::{Certainty, DispatchStage},
    device_tools::{ProductConnection, ProductDeviceAuthority, ProductDeviceContext, ProductDeviceFailure},
    engine_store::EngineStore,
    http::routes::json_response,
    identity::{AuthPrincipal, IdentityError, authenticate_product},
};

use request::{Arguments, EXEC_OUTPUT_MAX, Input};
use response::{HttpResponse, Output};

const BODY_TIMEOUT: Duration = Duration::from_secs(60);
const AUTHORIZATION_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Probe,
    List,
    Stat,
    Read,
    Write,
    Mkdir,
    Delete,
    Move,
    Exec,
}

impl Operation {
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        Some(match path {
            "/v1/devices/probe" => Self::Probe,
            "/v1/devices/files/list" => Self::List,
            "/v1/devices/files/stat" => Self::Stat,
            "/v1/devices/files/read" => Self::Read,
            "/v1/devices/files/write" => Self::Write,
            "/v1/devices/files/mkdir" => Self::Mkdir,
            "/v1/devices/files/delete" => Self::Delete,
            "/v1/devices/files/move" => Self::Move,
            "/v1/devices/exec" => Self::Exec,
            _ => return None,
        })
    }

    fn side_effect(self) -> bool {
        self.audit_name().is_some()
    }

    fn audit_name(self) -> Option<&'static str> {
        match self {
            Self::Write => Some("write"),
            Self::Mkdir => Some("mkdir"),
            Self::Delete => Some("delete"),
            Self::Move => Some("move"),
            Self::Exec => Some("exec"),
            _ => None,
        }
    }
}

pub(crate) async fn handle(state: &AppState<impl EngineStore>, request: Request<Incoming>) -> HttpResponse {
    let Some(operation) = Operation::from_path(request.uri().path()) else {
        return ApiError::before("NOT_FOUND", "Route not found").into_response(false);
    };
    if request.method() != Method::POST {
        return ApiError::before("NOT_FOUND", "Route not found").into_response(false);
    }
    let result = serve(state, request, operation).await;
    match result {
        Ok(output) => output.into_response(),
        Err(error) => error.into_response(operation.side_effect()),
    }
}

async fn serve(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
    operation: Operation,
) -> Result<Output, ApiError> {
    if request.uri().scheme().is_some()
        || request.uri().authority().is_some()
        || request.uri().query().is_some()
    {
        return Err(ApiError::invalid());
    }
    let principal = admit_product(authenticate_product(&state.store, request.headers()), &state.shutdown).await?;
    let product = principal.product_source();
    let generated_request_id = matches!(operation, Operation::Mkdir | Operation::Delete).then(fresh_id);
    let audit = |input: Option<&Input>, code| {
        audit_operation(operation, product.product_id, generated_request_id.as_deref(), input, code);
    };
    let (input, _upload) = match receive_input(state, request, operation, generated_request_id.clone()).await {
        Ok(input) => input,
        Err(error) => {
            audit(None, error.code);
            return Err(error);
        }
    };
    let authority = CurrentProduct(&state.store);
    let result = invoke(state, operation, product, &authority, &input).await;
    audit(Some(&input), result.as_ref().err().map_or("ok", |error| error.code));
    result
}

async fn admit_product(
    authentication: impl Future<Output = Result<AuthPrincipal, IdentityError>>,
    shutdown: &watch::Receiver<bool>,
) -> Result<AuthPrincipal, ApiError> {
    let principal = timeout(AUTHORIZATION_TIMEOUT, authentication)
        .await
        .map_err(|_| ApiError::authority_unavailable())?
        .map_err(|error| match error {
            IdentityError::StorageUnavailable => ApiError::authority_unavailable(),
            _ => ApiError::unauthorized(),
        })?;
    // N-12/N-15: authentication may have waited while the listener started draining.
    // This is the final admission gate, before taking a body or dispatching Device work.
    if *shutdown.borrow() {
        return Err(ApiError::before("ENGINE_UNAVAILABLE", "Engine is draining"));
    }
    Ok(principal)
}

async fn receive_input(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
    operation: Operation,
    generated_request_id: Option<String>,
) -> Result<(Input, Option<SemaphorePermit<'static>>), ApiError> {
    // An accepted upload can hold both the multipart body and its base64 Device frame.
    static UPLOAD_SLOTS: Semaphore = Semaphore::const_new(4);
    let upload = if matches!(operation, Operation::Write) {
        Some(UPLOAD_SLOTS.try_acquire().map_err(|_| {
            ApiError::before("RESOURCE_EXHAUSTED", "Device upload capacity is temporarily busy")
        })?)
    } else {
        None
    };
    let (metadata, content) = if matches!(operation, Operation::Write) {
        let (meta, bytes) = multipart::receive(request).await?;
        (meta, Some(bytes))
    } else {
        if !multipart::is_json(request.headers()) {
            return Err(ApiError::invalid());
        }
        // SK-10: the multipart transport byte limit applies only to uploads.
        let body = timeout(BODY_TIMEOUT, request.into_body().collect())
            .await
            .map_err(|_| ApiError::invalid())?
            .map_err(|_| ApiError::invalid())?;
        (body.to_bytes(), None)
    };
    let slot = state.secret_slots.clone().try_acquire_owned().map_err(|_| {
        // A saturated engine-owned validation slot is capacity, not a Device
        // the product should go and check (A13/A14; errors.md,
        // `RESOURCE_EXHAUSTED` — the same code the upload slots answer above).
        ApiError::before("RESOURCE_EXHAUSTED", "Device request validation is temporarily busy")
    })?;
    let secrets = state.secrets.clone();
    tokio::task::spawn_blocking(move || {
        // Keep both reservations until ingress work ends, even if the caller disconnects.
        let _slot = slot;
        Input::decode(operation, &metadata, content, generated_request_id, &secrets)
            .map(|input| (input, upload))
    })
    .await
    // The blocking pool failed to run the engine's own validation: nothing
    // reached a Device, so the Engine is the unavailable party (A13/A14).
    .map_err(|_| ApiError::before("ENGINE_UNAVAILABLE", "Device request validation unavailable"))?
}

fn audit_operation(
    operation: Operation,
    caller: &str,
    generated_request_id: Option<&str>,
    input: Option<&Input>,
    code: &str,
) {
    let Some(name) = operation.audit_name() else { return; };
    let mut audit = json!({"caller": caller, "op": name, "result": code});
    if let Some((input, (path, request_id))) = input.and_then(|input| {
        input.args.audit_fields().map(|fields| (input, fields))
    }) {
        audit["device"] = json!(input.target.reference);
        audit["path"] = json!(if path.is_empty() { &input.target.root } else { path });
        audit["request_id"] = json!(request_id);
    } else if let Some(request_id) = generated_request_id {
        // Failed decoding leaves only authenticated identity and engine-owned metadata.
        audit["request_id"] = json!(request_id);
    }
    eprintln!("{audit}");
}

struct CurrentProduct<'a, S>(&'a S);

impl<S: ProductStore> CurrentProduct<'_, S> {
    async fn check(&self, original: ProductSource<'_>, check_expiry: bool) -> Result<(), ApiError> {
        let snapshot = timeout(AUTHORIZATION_TIMEOUT, self.0.product_auth_snapshot(original.product_id))
            .await
            .map_err(|_| ApiError::authority_unavailable())?
            .map_err(|_| ApiError::authority_unavailable())?
            .ok_or_else(ApiError::unauthorized)?;
        if !snapshot.now.is_finite() {
            return Err(ApiError::authority_unavailable());
        }
        let actual = snapshot.product;
        if actual.id == original.product_id
            && actual.status == ProductStatus::Enabled
            && actual.product_auth_version == original.product_auth_version
            && actual.product_key_version == original.product_key_version
            && (!check_expiry || snapshot.now < original.expires_at)
        {
            Ok(())
        } else {
            Err(ApiError::unauthorized())
        }
    }
}

impl<S: ProductStore> ProductDeviceAuthority for CurrentProduct<'_, S> {
    fn authorize<'a>(&'a self, source: ProductSource<'a>) -> PortFuture<'a, bool> {
        Box::pin(async move { self.check(source, true).await.is_ok() })
    }
}

async fn invoke<S: EngineStore>(
    state: &AppState<S>,
    operation: Operation,
    product: ProductSource<'_>,
    authority: &CurrentProduct<'_, S>,
    input: &Input,
) -> Result<Output, ApiError> {
    authority.check(product, true).await?;
    if input.target.local && !state.local_devices_allowed {
        return Err(ApiError::before("DEVICE_UNSUPPORTED", "Local Device use is disabled on this engine"));
    }
    let started = Instant::now();
    let probe_id = fresh_id();
    let context = ProductDeviceContext { product, authorization_context_id: &input.context };
    let probe_sandbox = matches!(&input.args, Arguments::Exec { policy, .. }
        if policy["apply_sandbox"] == true && policy["outside_sandbox"] == false);
    let device = state.device_tools.connect_product(
        &input.target.device, context, &probe_id, probe_sandbox, &state.secrets, authority,
    ).await;
    let device = match device {
        Ok(device) => device,
        Err(failure) => {
            // The only thing sent during connection setup is discovery. It
            // cannot be mistaken for a dispatched product mutation.
            authority.check(product, true).await?;
            let error = ApiError::from_setup(failure);
            return if matches!(operation, Operation::Probe) && error.probe_unreachable() {
                Ok(error.unreachable())
            } else {
                Err(error)
            };
        }
    };
    let result = execute(&device, product.product_id, input, started).await;
    if let Err(error) = authority.check(product, false).await {
        // A completed or unconfirmed effect cannot be released after losing the
        // captured product authorization. Do not turn it into a definite denial.
        return match result {
            Ok(_) if operation.side_effect() => Err(ApiError::unknown()),
            Err(failure) if operation.side_effect() && failure.certainty != Certainty::NotExecuted => Err(ApiError::unknown()),
            Err(failure) if operation.side_effect() => Err(ApiError { stage: failure.stage, ..error }),
            _ => Err(error),
        };
    }
    result
}

async fn execute(
    device: &ProductConnection<'_>,
    caller: &str,
    input: &Input,
    started: Instant,
) -> Result<Output, ApiError> {
    let root = &input.target.root;
    match &input.args {
        Arguments::Probe { only } => {
            let report = async {
                let facts = device.facts();
                let identity = device.identity();
                if facts["device_id"] != identity["device_id"]
                    || facts["runtime_instance_id"] != identity["runtime_instance_id"]
                {
                    return Err(ApiError::protocol());
                }
                response::probe(facts, root, started.elapsed().as_millis() as u64, !only)
            }.await;
            match report {
                Err(error) if error.probe_unreachable() => Ok(error.unreachable()),
                result => result,
            }
        }
        Arguments::List { paths } => batch(device, root, paths, None).await,
        Arguments::Stat { paths, with_hash } => batch(device, root, paths, Some(*with_hash)).await,
        Arguments::Read { path, offset, length } => {
            let result = call(device, &fresh_id(), "file.read", json!({"root":root,"path":path,"offset":offset,"length":length}), false).await?;
            response::read(result, *offset, *length)
        }
        Arguments::Write { path, request_id, content, create_new } => {
            let result = call(device, &call_id(caller, request_id), "file.write", json!({
                "root":root,"path":path,"data_b64":STANDARD.encode(content),"create_new":create_new,
            }), true).await?;
            response::write(result, content)
        }
        Arguments::Mkdir { path, request_id } => {
            let result = call(device, request_id, "file.mkdir", json!({"root":root,"path":path}), true).await?;
            response::mkdir_or_move(result, "created")
        }
        Arguments::Delete { path, request_id } => {
            let result = call(device, request_id, "file.delete", json!({"root":root,"path":path}), true).await?;
            response::delete(result)
        }
        Arguments::Move { from, to, overwrite, request_id } => {
            let result = call(device, &call_id(caller, request_id), "file.move", json!({
                "root":root,"from":from,"to":to,"overwrite":overwrite,
            }), true).await?;
            response::mkdir_or_move(result, "moved")
        }
        Arguments::Exec { command, cwd, timeout_ms, policy, request_id } => {
            let cwd = if cwd.is_empty() { root } else { cwd };
            let result = call(device, &call_id(caller, request_id), "exec", json!({
                "root":root,"command":command,"cwd":cwd,"timeout_ms":timeout_ms,
                "max_output_bytes":EXEC_OUTPUT_MAX,"background_on_budget":false,"policy":policy,
            }), true).await?;
            response::exec(result)
        }
    }
}

async fn batch(
    device: &ProductConnection<'_>,
    root: &str,
    paths: &[String],
    stat: Option<bool>,
) -> Result<Output, ApiError> {
    let mut results = Vec::with_capacity(paths.len());
    for path in paths {
        let (operation, params) = if let Some(with_hash) = stat {
            ("file.stat", json!({"root":root,"path":path,"with_hash":with_hash}))
        } else {
            ("file.list", json!({"root":root,"path":path}))
        };
        let result = call(device, &fresh_id(), operation, params, false).await;
        let result = match (result, stat) {
            (Ok(value), Some(with_hash)) => response::stat(value, with_hash)
                .map(|value| json!({"path":path,"ok":true,"stat":value})),
            (Ok(value), None) => response::list(value)
                .map(|value| json!({"path":path,"ok":true,"entries":value})),
            (Err(error), _) => Err(error),
        };
        results.push(result.unwrap_or_else(|error| json!({"path":path,"ok":false,"error":error.code})));
    }
    Ok(Output::Json(json!({"results":results})))
}

async fn call(
    device: &ProductConnection<'_>,
    request_id: &str,
    operation: &'static str,
    params: Value,
    mutation: bool,
) -> Result<Value, ApiError> {
    let Value::Object(params): Value = params else { return Err(ApiError::invalid()); };
    let result = device.call(request_id, operation, params).await
        .map_err(|error| ApiError::from_call(error, mutation, operation == "file.write"))?;
    if operation == "file.write"
        && (result.dispatch_stage != DispatchStage::Sent || result.result_certainty != Certainty::Known)
    {
        return Err(ApiError::unknown());
    }
    Ok(result.result)
}

fn fresh_id() -> String { format!("product-{:032x}", rand::random::<u128>()) }

fn call_id(caller: &str, request_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(caller.as_bytes());
    digest.update([0]);
    digest.update(request_id.as_bytes());
    format!("{:x}", digest.finalize())
}

fn content_type(headers: &HeaderMap) -> Result<&str, ApiError> {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let content_type = values.next().and_then(|value| value.to_str().ok()).ok_or_else(ApiError::invalid)?;
    if values.next().is_some() {
        Err(ApiError::invalid())
    } else {
        Ok(content_type)
    }
}

#[derive(Debug, Clone, Copy)]
struct ApiError {
    code: &'static str,
    detail: &'static str,
    stage: DispatchStage,
    certainty: Certainty,
}

impl ApiError {
    fn before(code: &'static str, detail: &'static str) -> Self {
        Self { code, detail, stage: DispatchStage::NotSent, certainty: Certainty::NotExecuted }
    }

    fn invalid() -> Self { Self::before("INVALID_ARGUMENT", "Invalid Device request fields or body") }
    fn invalid_token() -> Self { Self::before("INVALID_ARGUMENT", "Invalid or unavailable encrypted Device credential") }
    fn too_large() -> Self { Self::before("PAYLOAD_TOO_LARGE", "Device upload exceeds its byte limit") }
    fn missing_device() -> Self { Self::before("DEVICE_NOT_FOUND", "A known Device definition is required") }
    fn unauthorized() -> Self { Self::before("UNAUTHORIZED", "No current product authorization") }
    // The product authorization snapshot lives in the Engine's own Store; no
    // Device takes part when it times out or faults (A13/A14). The SDK's
    // recovery for `DEVICE_UNAVAILABLE` is `check_device`, which would send
    // the product to inspect a Device that was never involved (errors.md
    // reserves that code for image materialisation and a Device operation
    // that cannot connect).
    fn authority_unavailable() -> Self { Self::before("ENGINE_UNAVAILABLE", "Product authorization storage unavailable") }
    fn protocol() -> Self {
        Self { code: "DEVICE_PROTOCOL_VIOLATION", detail: "The Device did not supply a valid response", stage: DispatchStage::Sent, certainty: Certainty::Unknown }
    }
    fn unknown() -> Self {
        Self { code: "RESULT_UNKNOWN", detail: "The operation may have executed without a trusted result", stage: DispatchStage::Sent, certainty: Certainty::Unknown }
    }

    fn from_setup(failure: ProductDeviceFailure) -> Self {
        let code = if failure.code == "RESULT_UNKNOWN" {
            "DEVICE_UNAVAILABLE"
        } else {
            failure.code
        };
        Self::before(code, device_detail(code))
    }

    fn from_call(failure: ProductDeviceFailure, mutation: bool, publication: bool) -> Self {
        let not_executed = failure.result_certainty == Certainty::NotExecuted;
        // A paired non-write failure can report an exact error without guaranteeing
        // that it made no changes. File publication requires explicit certainty.
        if mutation
            && (failure.code == "RESULT_UNKNOWN"
                || (!not_executed && (publication || !failure.receipt_verified)))
        {
            return Self::unknown();
        }
        Self {
            code: failure.code,
            detail: device_detail(failure.code),
            stage: failure.dispatch_stage,
            certainty: failure.result_certainty,
        }
    }

    fn probe_unreachable(self) -> bool {
        !matches!(self.code, "INVALID_ARGUMENT" | "UNAUTHORIZED")
    }

    fn unreachable(self) -> Output {
        Output::Json(json!({"reachable":false,"error":self.code,"detail":self.detail}))
    }

    fn into_response(self, side_effect: bool) -> HttpResponse {
        let mut body = Map::from_iter([("error".into(), json!(self.code)), ("detail".into(), json!(self.detail))]);
        if side_effect {
            body.insert("dispatch_stage".into(), json!(self.stage));
            body.insert("result_certainty".into(), json!(self.certainty));
        }
        json_response(status(self.code), &body)
    }
}

fn device_detail(code: &str) -> &'static str {
    match code {
        "DEVICE_UNREACHABLE" | "DEVICE_UNAVAILABLE" => "The selected Device cannot be reached",
        "DEVICE_TLS_VERIFICATION_FAILED" => "The selected Device's HTTPS certificate could not be verified",
        "DEVICE_UNSUPPORTED" => "The selected Device does not provide this capability",
        "DEVICE_PROTOCOL_INCOMPATIBLE" => "The selected Device uses an incompatible protocol or contract",
        "DEVICE_PROTOCOL_VIOLATION" => "The Device did not supply a valid response",
        "CREDENTIAL_INVALID" | "CREDENTIAL_ROTATED" => "The Device operation credential was rejected",
        "AUTHORIZATION_REVOKED" | "UNAUTHORIZED" => "No current product authorization",
        "FILE_CONFLICT" => "Exclusive publication could not create a new file entry",
        "PERMISSION_DENIED" => "The Device denied this operation",
        _ => "The Device did not complete the request",
    }
}

fn status(code: &str) -> StatusCode {
    match code {
        "UNAUTHORIZED" | "AUTHORIZATION_REVOKED" => StatusCode::UNAUTHORIZED,
        "PERMISSION_DENIED" | "FORBIDDEN" => StatusCode::FORBIDDEN,
        "NOT_FOUND" => StatusCode::NOT_FOUND,
        "PAYLOAD_TOO_LARGE" => StatusCode::PAYLOAD_TOO_LARGE,
        // The request never reached the Device, so it is a request problem
        // (EX-04), not an availability failure.
        "DEVICE_UNREACHABLE" => StatusCode::BAD_REQUEST,
        "ENGINE_UNAVAILABLE" | "DEVICE_UNAVAILABLE" | "RESULT_UNKNOWN"
        | "RESOURCE_EXHAUSTED" => StatusCode::SERVICE_UNAVAILABLE,
        "DEVICE_PROTOCOL_VIOLATION" => StatusCode::BAD_GATEWAY,
        _ => StatusCode::BAD_REQUEST,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutation_failure_uses_paired_terminal_evidence() {
        let paired = ProductDeviceFailure {
            code: "PATH_EXISTS",
            dispatch_stage: DispatchStage::Sent,
            result_certainty: Certainty::Unknown,
            receipt_verified: true,
        };
        let failed = ApiError::from_call(paired, true, false);
        assert_eq!(failed.code, "PATH_EXISTS");
        assert_eq!(failed.stage, DispatchStage::Sent);
        assert_eq!(failed.certainty, Certainty::Unknown);
        assert_eq!(ApiError::from_call(paired, true, true).code, "RESULT_UNKNOWN");

        let unpaired = ProductDeviceFailure { receipt_verified: false, ..paired };
        assert_eq!(ApiError::from_call(unpaired, true, false).code, "RESULT_UNKNOWN");
    }
}
