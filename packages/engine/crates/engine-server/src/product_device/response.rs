//! Project paired Device results onto the existing public DO-05..DO-11 response shapes.

use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes, header};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::http::routes::json_response;

use super::{ApiError, request::{EXEC_OUTPUT_MAX, SAFE_INTEGER}};

pub(super) type HttpResponse = Response<Full<Bytes>>;

pub(super) enum Output {
    Json(Value),
    File { bytes: Vec<u8>, size: u64 },
}

impl Output {
    pub(super) fn into_response(self) -> HttpResponse {
        match self {
            Self::Json(json) => json_response(StatusCode::OK, &json),
            Self::File { bytes, size } => Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::CACHE_CONTROL, "no-store")
                .header("X-File-Size", size.to_string())
                .body(Full::new(Bytes::from(bytes)))
                .expect("fixed file response headers are valid"),
        }
    }
}

pub(super) fn probe(facts: &Value, root: &str, elapsed_ms: u64, include_info: bool) -> Result<Output, ApiError> {
    let facts = capabilities(facts)?;
    let mut body = json!({
        "reachable": true,
        "latency_ms": elapsed_ms,
        "protocol_version": facts["protocol_version"],
        "capabilities": facts,
        "root": root,
    });
    if include_info {
        let info: SystemInfo = decode(Value::Object(only(&facts, &["os", "arch", "shell", "shell_syntax"])?))?;
        if !matches!(info.os.as_str(), "darwin" | "linux" | "windows" | "posix") || info.arch.is_empty() {
            return Err(ApiError::protocol());
        }
        body["system_info"] = json!(info);
    }
    Ok(Output::Json(body))
}

fn capabilities(facts: &Value) -> Result<Value, ApiError> {
    const FIELDS: &[&str] = &[
        "protocol_version", "device_id", "runtime_instance_id", "runtime_version",
        "os", "arch", "shell", "shell_syntax", "directories", "directory_status",
        "sandbox", "sandbox_features", "sandbox_reason", "scan_no_follow_symlinks",
        "request_dedupe", "credential_record", "admission_clock", "terminal_input_dedupe_window", "file_create_new",
    ];
    const DIRECTORY_NAMES: &[&str] = &["home", "tmp", "desktop", "downloads", "documents", "pictures", "music", "movies"];
    let mut result = only(facts, FIELDS)?;
    for (name, fields) in [
        ("directories", DIRECTORY_NAMES),
        ("directory_status", DIRECTORY_NAMES),
        ("credential_record", &["device_id", "credential_id", "credential_version", "authorization_subject_id", "policy_version", "status", "expires_at"][..]),
        ("admission_clock", &["domain", "clock_id", "sample_id", "runtime_instance_id", "probe_request_id", "device_sent_at", "sample_expires_at", "precision_ms", "max_rate_error_ppm", "default_admission_horizon_ms", "max_admission_horizon_ms"][..]),
        ("sandbox_features", &["read_deny", "write_deny", "multiple_write_roots", "enforcement"][..]),
    ] {
        if let Some(value) = result.get_mut(name) {
            *value = Value::Object(only(value, fields)?);
        }
    }
    // What a product is shown must state the protocol version this Engine speaks. Pairing is by
    // that version (DV-26), so it is the one number the public facts are held to.
    if result.get("protocol_version").and_then(Value::as_u64)
        != Some(u64::from(crate::device_contract::PROTOCOL_VERSION))
    {
        return Err(ApiError::protocol());
    }
    Ok(Value::Object(result))
}

fn only(value: &Value, keys: &[&str]) -> Result<Map<String, Value>, ApiError> {
    let fields = value.as_object().ok_or_else(ApiError::protocol)?;
    Ok(keys.iter().filter_map(|&key| Some((key.into(), fields.get(key)?.clone()))).collect())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SystemInfo {
    os: String,
    arch: String,
    shell: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    shell_syntax: Option<String>,
}

pub(super) fn list(value: Value) -> Result<Value, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Directory {
        entries: Vec<Entry>,
    }
    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        name: String,
        #[serde(rename = "type")]
        kind: Kind,
        size: u64,
        modified_at: String,
    }
    let directory: Directory = decode(value)?;
    if directory.entries.iter().any(|entry| {
        entry.name.is_empty() || entry.name.contains(['\0', '/']) || entry.size > SAFE_INTEGER
            || !time_shape(&entry.modified_at)
    }) {
        return Err(ApiError::protocol());
    }
    Ok(json!(directory.entries))
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Kind { File, Dir, Symlink }

pub(super) fn stat(value: Value, with_hash: bool) -> Result<Value, ApiError> {
    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Stat {
        exists: bool,
        resolved_path: String,
        #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
        kind: Option<Kind>,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        modified_at: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        content_hash: Option<String>,
    }
    let mut file: Stat = decode(value)?;
    if file.resolved_path.is_empty() || file.resolved_path.contains('\0') {
        return Err(ApiError::protocol());
    }
    if file.exists && (file.kind.is_none()
        || file.size.is_none_or(|size| size > SAFE_INTEGER)
        || file.modified_at.as_deref().is_none_or(|time| !time_shape(time)))
    {
        return Err(ApiError::protocol());
    }
    if file.exists && file.kind == Some(Kind::File) && with_hash {
        if file.content_hash.as_deref().is_none_or(|hash| !digest(hash)) {
            return Err(ApiError::protocol());
        }
    } else {
        file.content_hash = None;
    }
    Ok(json!(file))
}

pub(super) fn read(value: Value, offset: u64, length: u64) -> Result<Output, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Range {
        delivery: String,
        size: u64,
        byte_length: u64,
        offset: u64,
        next_offset: u64,
        eof: bool,
        data_b64: String,
        content_hash: Option<String>,
    }
    let range: Range = decode(value)?;
    if range.delivery != "inline" || range.size > SAFE_INTEGER || range.offset != offset
        || range.byte_length > length.min(range.size.saturating_sub(offset))
        || offset.checked_add(range.byte_length) != Some(range.next_offset)
        || range.eof != (range.next_offset >= range.size)
        || (length != 0 && !range.eof && range.byte_length == 0)
        || range.data_b64.len() as u64 != range.byte_length.div_ceil(3) * 4
    {
        return Err(ApiError::protocol());
    }
    let bytes = STANDARD.decode(range.data_b64).map_err(|_| ApiError::protocol())?;
    if bytes.len() as u64 != range.byte_length
        || range.content_hash.is_some_and(|hash| hash != sha256(&bytes))
    {
        return Err(ApiError::protocol());
    }
    Ok(Output::File { bytes, size: range.size })
}

pub(super) fn write(value: Value, bytes: &[u8]) -> Result<Output, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Receipt {
        ok: bool,
        size: u64,
        content_hash: String,
        modified_at: String,
    }
    let receipt: Receipt = decode(value).map_err(|_| ApiError::unknown())?;
    if !receipt.ok || receipt.size != bytes.len() as u64
        || receipt.content_hash != sha256(bytes) || !time_shape(&receipt.modified_at)
    {
        return Err(ApiError::unknown());
    }
    Ok(Output::Json(json!({
        "size": receipt.size, "content_hash": receipt.content_hash, "modified_at": receipt.modified_at,
    })))
}

pub(super) fn mkdir_or_move(value: Value, status: &'static str) -> Result<Output, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Receipt { ok: bool }
    let receipt: Receipt = decode(value).map_err(|_| ApiError::unknown())?;
    if !receipt.ok { return Err(ApiError::unknown()); }
    Ok(Output::Json(json!({"status":status})))
}

pub(super) fn delete(value: Value) -> Result<Output, ApiError> {
    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Receipt { deleted: bool }
    let receipt: Receipt = decode(value).map_err(|_| ApiError::unknown())?;
    Ok(Output::Json(json!(receipt)))
}

pub(super) fn exec(value: Value) -> Result<Output, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ResultFacts {
        outcome: String,
        backgrounded: bool,
        exit_code: Value,
        output: String,
        truncated: bool,
        timed_out: bool,
    }
    let mut result: ResultFacts = decode(value).map_err(|_| ApiError::unknown())?;
    if result.backgrounded || !matches!(result.outcome.as_str(), "completed" | "failed")
        || (!result.exit_code.is_null() && result.exit_code.as_i64().is_none_or(|n| n.unsigned_abs() > SAFE_INTEGER))
    {
        return Err(ApiError::unknown());
    }
    // Lossy UTF-8 projection on the Device can expand bounded command bytes.
    if result.output.len() > EXEC_OUTPUT_MAX {
        result.output.truncate(result.output.floor_char_boundary(EXEC_OUTPUT_MAX));
        result.truncated = true;
    }
    Ok(Output::Json(json!({
        "exit_code":result.exit_code, "output":result.output, "truncated":result.truncated,
        "timed_out":result.timed_out,
    })))
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, ApiError> {
    serde_json::from_value(value).map_err(|_| ApiError::protocol())
}

fn digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn sha256(bytes: &[u8]) -> String { format!("{:x}", Sha256::digest(bytes)) }

fn time_shape(value: &str) -> bool {
    (20..=40).contains(&value.len()) && value.is_ascii() && value.as_bytes()[10] == b'T'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_is_success_only_for_matching_publication() {
        let bytes = b"synthetic\0\xff";
        let receipt = json!({
            "ok": true, "size": bytes.len(), "content_hash": sha256(bytes), "modified_at":"2026-01-02T03:04:05Z",
        });
        assert!(matches!(write(receipt.clone(), bytes), Ok(Output::Json(value)) if value.as_object().unwrap().len() == 3));
        assert_eq!(write(receipt.clone(), b"short").err().unwrap().code, "RESULT_UNKNOWN");
        let mut wrong = receipt;
        wrong["content_hash"] = json!("0".repeat(64));
        assert_eq!(write(wrong, bytes).err().unwrap().code, "RESULT_UNKNOWN");
    }

    #[test]
    fn read_uses_same_handle_total_size_and_exact_bytes() {
        let value = json!({"delivery":"inline","size":20,"byte_length":2,"offset":3,"next_offset":5,"eof":false,"data_b64":"AP8="});
        assert!(matches!(read(value.clone(), 3, 2), Ok(Output::File {bytes, size:20}) if bytes == [0, 255]));
        assert_eq!(read(value, 3, 1).err().unwrap().code, "DEVICE_PROTOCOL_VIOLATION");
    }
}
