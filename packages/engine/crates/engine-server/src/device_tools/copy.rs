use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::execution::ToolCompletion;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{
    MAX_EDIT_READ_BYTES, clock, failed, result,
    file_change::{self, Prior},
    http::{self, Connected, DeviceError, DeviceGate, EntryType, ReadResult, Scope, WriteResult},
    local::LocalDevice,
    local_scope::PathAccess,
};

/// One CopyFile end during execution: the read side or the write side of a
/// fixed Device binding.
pub(super) enum CopyEnd<'a> {
    Http {
        device: &'a Connected,
        scope: &'a Scope<'a>,
        gate: Option<DeviceGate<'a>>,
    },
    Local {
        device: &'a LocalDevice,
    },
}

pub(super) struct CopyIds<'a> {
    pub(super) source_stat: &'a str,
    pub(super) source_read: &'a str,
    pub(super) source_verify: &'a str,
    pub(super) prior_stat: &'a str,
    pub(super) prior_read: &'a str,
    pub(super) write: &'a str,
}

impl CopyEnd<'_> {
    async fn stat_hashed(&self, id: &str, path: &str) -> Result<http::Stat, DeviceError> {
        match self {
            Self::Http { device, scope, .. } => device.stat_hashed(scope, id, path).await,
            Self::Local { device } => device.stat_hashed(id, path, PathAccess::Read).await,
        }
    }

    async fn read_source(
        &self,
        id: &str,
        path: &str,
        length: u64,
    ) -> Result<Option<http::InlineRead>, DeviceError> {
        let page = match self {
            Self::Http { device, scope, .. } => {
                device
                    .call::<ReadResult>(
                        scope,
                        id,
                        "file.read",
                        path,
                        json!({"offset":0, "length":length}),
                    )
                    .await?
            }
            Self::Local { device } => {
                device
                    .read_by_axis(id, path, 0, length, PathAccess::Read)
                    .await?
            }
        };
        Ok(page.into_inline(0, length))
    }

    async fn write(&self, id: &str, path: &str, bytes: &[u8]) -> Result<WriteResult, DeviceError> {
        match self {
            Self::Http {
                device,
                scope,
                gate,
            } => {
                device
                    .call_gated(
                        scope,
                        id,
                        "file.write",
                        path,
                        json!({"data_b64": STANDARD.encode(bytes)}),
                        *gate,
                    )
                    .await
            }
            Self::Local { device } => {
                let slot = device.reserve().await?;
                device.write(slot, id, path, bytes, false).await
            }
        }
    }
}

/// A bounded, verified, complete copy (DV-36): the source is fixed by a hashed
/// stat before any body is read, one bounded read must reach the declared end
/// with the declared length and SHA-256, and the target receives one atomic
/// full write. The declared change is about the target end (TL-16).
pub(super) async fn copy_between(
    call: &ToolCall,
    path: &str,
    device_id: &str,
    source: &CopyEnd<'_>,
    source_path: &str,
    target: &CopyEnd<'_>,
    ids: &CopyIds<'_>,
) -> ToolCompletion {
    const COPY_MAX_BYTES: u64 = 16 * 1024 * 1024;
    let stat = match source.stat_hashed(ids.source_stat, source_path).await {
        Ok(stat) => stat,
        Err(error) => return failed(call, error.code),
    };
    if !stat.exists {
        return failed(call, "PATH_NOT_FOUND");
    }
    if stat.kind != Some(EntryType::File) {
        return failed(call, "NOT_A_FILE");
    }
    let Some(size) = stat.size else {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    };
    if size > COPY_MAX_BYTES {
        return failed(call, "RESOURCE_EXHAUSTED");
    }
    let Some(hash) = stat.content_hash.clone() else {
        // The Device declared no stat digest support (DV-36).
        return failed(call, "DEVICE_UNSUPPORTED");
    };
    let page = match source
        .read_source(ids.source_read, source_path, size.max(1))
        .await
    {
        Ok(Some(page)) => page,
        Ok(None) => return failed(call, "DEVICE_PROTOCOL_VIOLATION"),
        Err(error) => return failed(call, error.code),
    };
    if !page.eof
        || page.bytes.len() as u64 != size
        || format!("{:x}", Sha256::digest(&page.bytes)) != hash
    {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    }
    let verify = match source.stat_hashed(ids.source_verify, source_path).await {
        Ok(verify) => verify,
        Err(error) => return failed(call, error.code),
    };
    if !verify.exists
        || verify.resolved_path != stat.resolved_path
        || verify.size != Some(size)
        || verify.content_hash.as_deref() != Some(hash.as_str())
    {
        return failed(call, "FILE_CONFLICT");
    }
    let prior = match target {
        CopyEnd::Http { device, scope, .. } => {
            prior_text_http(device, scope, ids.prior_stat, ids.prior_read, path).await
        }
        CopyEnd::Local { device } => {
            prior_text_local(device, ids.prior_stat, ids.prior_read, path).await
        }
    };
    let bytes = page.bytes;
    let reply = target.write(ids.write, path, &bytes).await;
    match reply {
        Ok(reply) if valid_publication(&reply, bytes.len(), &hash) => {
            let notice = format!("copied {} bytes", bytes.len());
            completed_file_write(call, path, device_id, prior, bytes, notice).await
        }
        Err(error) if !error.uncertain() => failed(call, error.code),
        _ => ToolCompletion::Unknown,
    }
}

/// The previous content of a write target, read through the HTTP binding. The
/// stat size keeps an oversized body out of memory; a missing target is a
/// creation, not a failure (TL-16).
pub(super) async fn prior_text_http(
    device: &Connected,
    scope: &Scope<'_>,
    stat_id: &str,
    read_id: &str,
    path: &str,
) -> Prior {
    match device.stat(scope, stat_id, path).await {
        Ok(stat) if !stat.exists => return Prior::Missing,
        Ok(stat)
            if stat
                .size
                .is_some_and(|size| size > file_change::DIFF_MAX_BYTES as u64) =>
        {
            return Prior::Oversized;
        }
        _ => {}
    }
    match device
        .call::<ReadResult>(
            scope,
            read_id,
            "file.read",
            path,
            json!({"offset":0, "length":file_change::DIFF_MAX_BYTES as u64}),
        )
        .await
    {
        Ok(reply) => match reply.into_inline(0, file_change::DIFF_MAX_BYTES as u64) {
            Some(page) if page.eof => match file_change::text(&page.bytes) {
                Some(text) => Prior::Text(text.to_owned()),
                None => Prior::Binary,
            },
            Some(_) => Prior::Oversized,
            None => Prior::Unreadable,
        },
        Err(error) if error.code == "PATH_NOT_FOUND" => Prior::Missing,
        Err(_) => Prior::Unreadable,
    }
}

/// The previous content of a write target on the Local binding. Reading the old
/// body is part of the write shape, so it is adjudicated on the write axis
/// (PM-13, PM-21, PM-22), not as a second read ruling.
pub(super) async fn prior_text_local(device: &LocalDevice, stat_id: &str, read_id: &str, path: &str) -> Prior {
    match device.stat(stat_id, path, PathAccess::Write).await {
        Ok(stat) if !stat.exists => return Prior::Missing,
        Ok(stat)
            if stat
                .size
                .is_some_and(|size| size > file_change::DIFF_MAX_BYTES as u64) =>
        {
            return Prior::Oversized;
        }
        _ => {}
    }
    match device
        .read_by_axis(
            read_id,
            path,
            0,
            file_change::DIFF_MAX_BYTES as u64,
            PathAccess::Write,
        )
        .await
    {
        Ok(page) => match page.into_inline(0, file_change::DIFF_MAX_BYTES as u64) {
            Some(page) if page.eof => match file_change::text(&page.bytes) {
                Some(text) => Prior::Text(text.to_owned()),
                None => Prior::Binary,
            },
            Some(_) => Prior::Oversized,
            None => Prior::Unreadable,
        },
        Err(error) if error.code == "PATH_NOT_FOUND" => Prior::Missing,
        Err(_) => Prior::Unreadable,
    }
}

/// Read the whole original of an Edit through the HTTP binding.
pub(super) async fn read_whole_http(
    device: &Connected,
    scope: &Scope<'_>,
    id: &str,
    path: &str,
) -> Result<Vec<u8>, DeviceError> {
    let reply: ReadResult = device
        .call(
            scope,
            id,
            "file.read",
            path,
            json!({"offset":0, "length":MAX_EDIT_READ_BYTES}),
        )
        .await?;
    let Some(page) = reply.into_inline(0, MAX_EDIT_READ_BYTES) else {
        return Err(DeviceError::invalid_receipt());
    };
    if !page.eof {
        return Err(DeviceError::before_send("RESOURCE_EXHAUSTED"));
    }
    Ok(page.bytes)
}

pub(super) struct EditPlan {
    pub(super) original: String,
    pub(super) updated: String,
}

/// The original must contain the passage exactly once: zero matches mean the
/// given context is wrong, several matches mean the choice is not the tool's
/// to make on the caller's behalf.
pub(super) fn plan_edit(
    call: &ToolCall,
    bytes: &[u8],
    old_text: &str,
    new_text: &str,
) -> Result<EditPlan, ToolCompletion> {
    let Some(original) = file_change::text(bytes).map(str::to_owned) else {
        return Err(result(
            call,
            "Edit requires a UTF-8 text file on the Device.",
            ToolStatus::Failed,
        ));
    };
    let count = original.matches(old_text).count();
    if count == 0 {
        return Err(result(
            call,
            "old_text not found in the file",
            ToolStatus::Failed,
        ));
    }
    if count > 1 {
        return Err(result(
            call,
            format!("old_text occurs {count} times; provide a longer context"),
            ToolStatus::Failed,
        ));
    }
    let updated = original.replacen(old_text, new_text, 1);
    Ok(EditPlan { original, updated })
}

/// Finish a declared write: a verified receipt completes the call and declares
/// the change, unless the previous content was binary or unreadable (TL-16).
pub(super) async fn finish_write_changed(
    call: &ToolCall,
    path: &str,
    device_id: &str,
    prior: Prior,
    after: String,
    notice: &'static str,
    reply: Result<WriteResult, DeviceError>,
) -> ToolCompletion {
    match reply {
        Ok(reply)
            if valid_publication(
                &reply,
                after.len(),
                &format!("{:x}", Sha256::digest(after.as_bytes())),
            ) =>
        {
            completed_file_write(call, path, device_id, prior, after.into_bytes(), notice.into()).await
        }
        Err(error) if !error.uncertain() => failed(call, error.code),
        _ => ToolCompletion::Unknown,
    }
}

async fn completed_file_write(
    call: &ToolCall,
    path: &str,
    device_id: &str,
    prior: Prior,
    after: Vec<u8>,
    notice: String,
) -> ToolCompletion {
    let result = ToolMessage::new(call, notice, ToolStatus::Completed);
    match file_change::calculate(path, device_id, prior, after).await {
        Some(file_change) => ToolCompletion::WithFileChange { result, file_change },
        None => ToolCompletion::Result(result),
    }
}

pub(super) fn valid_publication(reply: &WriteResult, expected_size: usize, expected_hash: &str) -> bool {
    reply.ok
        && reply.size == expected_size as u64
        && reply.content_hash == expected_hash
        && clock::valid_timestamp(&reply.modified_at)
}
