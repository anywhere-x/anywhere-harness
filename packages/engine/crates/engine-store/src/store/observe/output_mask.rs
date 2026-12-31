//! CF-30. The step's mask hook at projection time: the caller-supplied
//! replacer (`OutputMask`) and the per-card field routing that applies it to
//! model-output fields as a card is projected. V-13: the card is published as
//! long as it was committed — nothing here clips it; the mask is the only
//! change the projection makes to the text. Which terms are redacted is
//! decided by the caller's closure (the step's mask factory); this module
//! performs no matching of its own. Persisted facts keep the original text —
//! only the projected cards pass through here, and readers never re-mask.

use std::sync::Arc;

use serde_json::{Map, Value};

use super::TimelineKind;

/// A caller-supplied replacement applied to model-output text at projection
/// time. Which terms are redacted is decided by the caller's closure (the
/// step's mask factory); this type performs no matching of its own.
#[derive(Clone)]
pub struct OutputMask {
    text: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

impl OutputMask {
    /// A whole-term replacer.
    pub fn new(f: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self { text: Arc::new(f) }
    }

    pub fn text(&self, s: &str) -> String {
        (self.text)(s)
    }
}

/// CF-30: the committed configuration in its Runtime shape. `view_agent.config`
/// stores the product declaration (with the `__input_format` marker); a
/// next-generation declaration is resolved exactly as a Run open resolves it,
/// so the mask builder sees the same effective fields the Runtime uses.
pub fn runtime_shape(config: &str) -> Result<Option<Map<String, Value>>, crate::store::StoreError> {
    let mut config: Map<String, Value> =
        serde_json::from_str(config).map_err(|_| crate::store::StoreError::InconsistentState)?;
    match config.remove(crate::store::admission::CONFIG_INPUT_FORMAT) {
        None => Ok(Some(config)),
        Some(format) if format.as_i64() == Some(crate::store::admission::PENDING_INPUT_FORMAT) => {
            crate::store::catalog_config::resolve(&config)
                .map(Some)
                .map_err(|_| crate::store::StoreError::InconsistentState)
        }
        Some(_) => Err(crate::store::StoreError::InconsistentState),
    }
}

/// Mask the public fields a card kind exposes for model output before the
/// card's fields are clipped. Other kinds (inputs,
/// runs, compaction, tool results, …) are not model output and stay untouched.
/// Field names follow `projection::timeline_patches`. There is no legacy or
/// marker branch: every card reaches here before it exists, with the mask of
/// the step that produced it.
pub(crate) fn mask_fields(kind: TimelineKind, fields: &mut Map<String, Value>, mask: &OutputMask) {
    use TimelineKind as Kind;
    match kind {
        Kind::ModelContent => mask_text_field(fields, "content", mask),
        Kind::ModelReasoning => mask_text_field(fields, "reasoning", mask),
        // The proposal/dispatch cards and the merged end card all carry the
        // model-declared name/title/arguments. The tool *result* body is not
        // model output and stays untouched (CF-29 owns it).
        Kind::ToolProposal | Kind::ToolDispatch | Kind::ToolEnd => mask_call_fields(fields, mask),
        Kind::ApprovalStart | Kind::ApprovalEnd | Kind::WaitStart | Kind::WaitEnd => {
            mask_call_fields(fields, mask);
            let container = match kind {
                Kind::ApprovalStart => "approval_request",
                Kind::ApprovalEnd => "approval_result",
                Kind::WaitStart => "wait_request",
                _ => "wait_result",
            };
            if let Some(action) = fields
                .get_mut(container)
                .and_then(Value::as_object_mut)
                .and_then(|container| container.get_mut("action"))
                .and_then(Value::as_object_mut)
            {
                mask_call_fields(action, mask);
            }
        }
        _ => {}
    }
}

fn mask_text_field(fields: &mut Map<String, Value>, key: &str, mask: &OutputMask) {
    if let Some(Value::String(text)) = fields.get_mut(key) {
        *text = mask.text(text);
    }
}

/// The public name/title/arguments triple a tool call (or an approval/wait
/// action) carries. Object keys, booleans and null stay untouched; a number
/// equal to a declared term is replaced like a string (decoded token rule).
fn mask_call_fields(fields: &mut Map<String, Value>, mask: &OutputMask) {
    mask_text_field(fields, "name", mask);
    mask_text_field(fields, "title", mask);
    if let Some(arguments) = fields.get_mut("arguments") {
        mask_json_strings(arguments, mask);
    }
}

/// Recursively mask every decoded value token inside a JSON value: strings and
/// numbers (CF-30: "structured JSON by decoded token", the same rule as CF-29).
/// Object keys are not model output and are kept. A number that equals a
/// declared term becomes the string `[redacted]`; its numeric type is not
/// kept, exactly as a matched number token in CF-29 structured output. Booleans
/// and null are copied as they are.
pub(crate) fn mask_json_strings(value: &mut Value, mask: &OutputMask) {
    match value {
        Value::String(text) => *text = mask.text(text),
        Value::Number(number) => {
            let token = number.to_string();
            let masked = mask.text(&token);
            if masked != token {
                *value = Value::String(masked);
            }
        }
        Value::Array(items) => {
            for item in items {
                mask_json_strings(item, mask);
            }
        }
        Value::Object(fields) => {
            for value in fields.values_mut() {
                mask_json_strings(value, mask);
            }
        }
        _ => {}
    }
}
