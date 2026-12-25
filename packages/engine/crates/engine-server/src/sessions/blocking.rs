//! SK-08 and SV-06: authorized replies to committed Run blocks.

use anywhere_engine_store::store::{
    ApprovalAnswer, BlockInvalidArgument,
    SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, StoreError, WaitAnswer,
};
use http_body_util::Full;
use hyper::{Request, Response, StatusCode, body::{Bytes, Incoming}};
use serde::Deserialize;
use serde_json::json;

use super::{create_error, read_json_with_size, submit};
use crate::{AppState, engine_store::EngineStore, http::routes::json_response,
    identity::authenticate_product, maintenance::publish_block_resolution};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ApprovalOutcome {
    Approved,
    Rejected,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionResponse {
    session_id: String,
    block_id: String,
    response: ResponseBody,
    #[serde(default, deserialize_with = "submit::provided_config")]
    config: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, deserialize_with = "submit::provided_config")]
    config_patch: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ResponseBody {
    Approval { decision: ApprovalOutcome, reason: Option<String> },
    ToolResult(ToolResult),
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum ToolResult {
    Resolved { content: String },
    Cancelled {},
}

pub(crate) async fn respond(
    state: &AppState<impl EngineStore>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let unavailable = || create_error(StatusCode::SERVICE_UNAVAILABLE, "ENGINE_UNAVAILABLE", "Execution control is unavailable");
    if *state.shutdown.borrow() {
        return unavailable();
    }
    let principal = match authenticate_product(&state.store, request.headers()).await {
        Ok(principal) => principal,
        Err(error) => {
            let (status, code, message) = error.public_error();
            return create_error(status, code, message);
        }
    };
    let Ok((SessionResponse { session_id, block_id, response, config, config_patch }, bytes)) = read_json_with_size(request.into_body()).await else {
        return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid block response");
    };
    let update = match (config, config_patch) {
        (None, None) => None,
        (Some(_), Some(_)) => return create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Provide at most one configuration field"),
        (full, patch) => {
            let is_patch = patch.is_some();
            let sealed = match submit::prepare_config(state, full.or(patch).unwrap(), is_patch, bytes).await {
                Ok(value) => value,
                Err(response) => return response,
            };
            let Ok(id) = submit::new_request_id() else { return unavailable() };
            Some((id, sealed, is_patch))
        }
    };
    let answer = match response {
        ResponseBody::Approval { decision, reason } => SessionBlockAnswer::Approval(match decision {
            ApprovalOutcome::Approved => ApprovalAnswer::Approved,
            ApprovalOutcome::Rejected => ApprovalAnswer::Rejected { reason },
        }),
        ResponseBody::ToolResult(result) => SessionBlockAnswer::ToolResult(match result {
            ToolResult::Resolved { content } => WaitAnswer::Resolved { content },
            ToolResult::Cancelled {} => WaitAnswer::Cancelled,
        }),
    };
    let product = principal.product_source();
    match state.store.respond_to_session_block(SessionBlockTarget {
        product, session_id: &session_id, block_id: &block_id,
        config_update: update.as_ref().map(|(id, config, patch)| (id.as_str(), config, *patch)),
    }, answer).await {
        Ok(SessionBlockResolution::Recorded { agent_id, version, wake }) => {
            publish_block_resolution(&state.publications, product.product_id, &session_id, &agent_id, version, wake);
            json_response(StatusCode::OK, &json!({ "block_id": block_id, "status": "recorded" }))
        }
        Ok(SessionBlockResolution::NotFound) =>
            create_error(StatusCode::BAD_REQUEST, "BLOCK_NOT_FOUND", "Open block not found"),
        Ok(SessionBlockResolution::InvalidArgument(reason)) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", block_error_detail(reason)),
        Err(StoreError::InvalidIdentity) =>
            create_error(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", "Invalid block response"),
        Err(StoreError::UnverifiedProduct) =>
            create_error(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "Product authorization is no longer current"),
        Err(StoreError::AgentNotFound | StoreError::Forbidden | StoreError::SessionArchived) =>
            create_error(StatusCode::BAD_REQUEST, "SESSION_NOT_FOUND", "Session not found"),
        Err(_) => unavailable(),
    }
}

fn block_error_detail(reason: BlockInvalidArgument) -> &'static str {
    match reason {
        BlockInvalidArgument::NotMain => "Only a main agent block accepts session configuration",
        BlockInvalidArgument::NotApproval => "The block is not an approval",
        BlockInvalidArgument::AiApproval => "AI-reviewed approvals do not accept human replies",
        BlockInvalidArgument::NotToolWait => "The block does not accept an external result",
    }
}

#[cfg(test)]
mod tests {
    use super::ResponseBody;
    use serde_json::{from_value, json};

    #[test]
    fn tool_answers_require_the_fields_for_the_declared_outcome() {
        for answer in [
            json!({"kind":"tool_result","outcome":"resolved","content":""}),
            json!({"kind":"tool_result","outcome":"cancelled"}),
        ] {
            assert!(from_value::<ResponseBody>(answer.clone()).is_ok(), "{answer}");
        }
        for answer in [
            json!({"kind":"tool_result","outcome":"resolved"}),
            json!({"kind":"tool_result","outcome":"cancelled","content":""}),
            json!({"kind":"tool_result","outcome":"resolved","content":"","extra":true}),
            json!({"kind":"tool_result","outcome":"timed_out"}),
        ] {
            assert!(from_value::<ResponseBody>(answer.clone()).is_err(), "{answer}");
        }
    }
}
