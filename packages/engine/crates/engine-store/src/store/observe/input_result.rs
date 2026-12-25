use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{ObserveError, projection::REJECTED_INPUT_ERROR_CODE, raw_fields};
use crate::store::{StoreError, archive::ArchiveFact};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InputReceiptStatus {
    Queued,
    Read,
    Rejected,
    Unknown,
}

impl InputReceiptStatus {
    pub fn into_json(self, request_id: &str) -> Value {
        let status = match self {
            Self::Queued => "queued",
            Self::Read => "read",
            Self::Rejected => "rejected",
            Self::Unknown => "unknown",
        };
        let mut result = json!({"request_id": request_id, "status": status});
        if self == Self::Rejected {
            result["error_code"] = json!(REJECTED_INPUT_ERROR_CODE);
        }
        result
    }
}

pub(crate) fn validate(session_id: &str, request_id: &str) -> Result<(), ObserveError> {
    if !crate::store::valid_identifier(session_id)
        || session_id.trim().is_empty()
        || request_id.trim().is_empty()
        || request_id.contains('\0')
    {
        return Err(ObserveError::InvalidArgument);
    }
    Ok(())
}

pub(crate) fn key(request_id: &str) -> [u8; 32] {
    Sha256::digest(request_id.as_bytes()).into()
}

pub(crate) fn status(
    request_id: &str,
    row: Option<(String, bool)>,
) -> Result<InputReceiptStatus, ObserveError> {
    match row {
        None => Ok(InputReceiptStatus::Unknown),
        Some((id, _)) if id != request_id => Err(StoreError::InconsistentState.into()),
        Some((_, true)) => Ok(InputReceiptStatus::Rejected),
        Some((_, false)) => Ok(InputReceiptStatus::Read),
    }
}

pub(crate) fn project(
    kind: &str,
    source_key: Option<&str>,
    content: &str,
) -> Result<Option<(String, bool)>, StoreError> {
    let Some(source_key) =
        source_key.filter(|key| key.starts_with("product-input:") || key.starts_with("rq-"))
    else {
        return Ok(None);
    };
    let rejected = match kind {
        "input.received" => false,
        "input.rejected" => true,
        _ => return Ok(None),
    };
    let fields = raw_fields(content)?;
    let string = |key| {
        fields
            .get(key)
            .and_then(|field| serde_json::from_str::<String>(field.get()).ok())
    };
    if !rejected
        && (fields.contains_key("origin")
            || !matches!(
                string("kind").as_deref(),
                Some("user_message" | "config_update")
            ))
    {
        return Ok(None);
    }
    let id = string("request_id").ok_or(StoreError::InconsistentState)?;
    if let Some(legacy_id) = source_key.strip_prefix("rq-")
        && legacy_id != id
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some((id, rejected)))
}

pub(crate) fn rebuild(fact: &ArchiveFact) -> Result<Option<(String, bool)>, StoreError> {
    if fact.imported {
        return Ok(None);
    }
    project(&fact.kind, fact.source_key.as_deref(), &fact.content)
}
