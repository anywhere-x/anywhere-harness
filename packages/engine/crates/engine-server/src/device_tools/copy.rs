use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::execution::ToolCompletion;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{
    MAX_FILE_READ_BYTES, clock, failed,
    file_change::{self, Prior},
    http::{
        self, Connected, DeviceError, DeviceGate, EntryType, ReadResult, Scope, TransferClock,
        WriteResult,
    },
    local::LocalDevice,
    local_scope::PathAccess,
    result,
};

/// The admission sample one copy is currently on (DV-36, DV-31), shared by
/// every remote end of it and living exactly as long as the copy.
pub(super) type CopyClock = tokio::sync::Mutex<TransferClock>;

/// One CopyFile end during execution: the read side or the write side of a
/// fixed Device binding.
pub(super) enum CopyEnd<'a> {
    Http {
        device: &'a Connected,
        scope: &'a Scope<'a>,
        gate: Option<DeviceGate<'a>>,
        clock: &'a CopyClock,
    },
    Local {
        device: &'a LocalDevice,
    },
}

pub(super) struct CopyIds<'a> {
    pub(super) source_stat: &'a str,
    /// The stage prefix of the chunked reads and appends; each chunk's request
    /// id is `<source_read>-<offset>` so a chunk keeps a stable identity
    /// across a resumed dispatch (EX-01, EX-02).
    pub(super) source_read: &'a str,
    pub(super) source_verify: &'a str,
    pub(super) prior_stat: &'a str,
    pub(super) prior_read: &'a str,
    /// The id of the `begin`; append/commit/abort derive theirs from it.
    pub(super) write: &'a str,
}

/// One chunk of a copy (DV-36). Small enough that the Base64 form stays far
/// inside the 32 MiB frame cap of every Device transport, and fine enough
/// that the reported percentage moves visibly on a large file.
pub(super) const COPY_CHUNK_BYTES: u64 = 1024 * 1024;

/// Where a running copy reports its share to: the live writer of this Run
/// binding, plus the call's place in it (SV-13).
pub(super) struct CopyProgress<'a> {
    pub(super) tools: &'a crate::device_tools::BoundDeviceTools<'a>,
    pub(super) run_id: &'a str,
    pub(super) step: u64,
}

impl CopyEnd<'_> {
    /// Whether the target Device declared the chunked-append mode (DV-52).
    /// Checked before anything is read: a Device without it fails the copy
    /// without touching the source body or the target.
    fn supports_append(&self) -> bool {
        match self {
            Self::Http { device, .. } => device.file_append,
            Self::Local { device } => device.file_append(),
        }
    }

    /// The source's metadata, without a digest: a chunked copy hashes the
    /// bytes itself as they pass, so the device need not read the file once
    /// more up front (DV-36).
    async fn stat(&self, id: &str, path: &str) -> Result<http::Stat, DeviceError> {
        match self {
            Self::Http { device, scope, clock, .. } => device.stat_current(scope, clock, id, path).await,
            Self::Local { device } => device.stat(id, path, PathAccess::Read).await,
        }
    }

    /// One bounded chunk of the source, read from `offset`.
    async fn read_source(
        &self,
        id: &str,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<http::InlineRead>, DeviceError> {
        let page = match self {
            Self::Http { device, scope, clock, .. } => {
                device
                    .file_call_current(
                        scope,
                        clock,
                        id,
                        "file.read",
                        path,
                        json!({"offset":offset, "length":length}),
                        None,
                    )
                    .await?
            }
            Self::Local { device } => {
                device
                    .read_by_axis(id, path, offset, length, PathAccess::Read)
                    .await?
            }
        };
        Ok(page.into_inline(offset, length))
    }

    /// One step of a chunked append (DV-52). `params` carries `mode` and what
    /// that mode needs; each mode has its own receipt shape, so the caller
    /// names the type it expects.
    async fn append_step<T: serde::de::DeserializeOwned>(
        &self,
        id: &str,
        path: &str,
        params: serde_json::Value,
    ) -> Result<T, DeviceError> {
        match self {
            Self::Http {
                device,
                scope,
                gate,
                clock,
            } => device.file_call_current(scope, clock, id, "file.write", path, params, *gate).await,
            Self::Local { device } => {
                let slot = device.reserve().await?;
                device.append_step(slot, id, path, params).await
            }
        }
    }

    /// `begin`: open the private temporary file and take its append id.
    async fn begin(&self, id: &str, path: &str) -> Result<String, DeviceError> {
        let reply = self
            .append_step::<AppendBegin>(id, path, json!({"mode": "begin"}))
            .await?;
        let reply: AppendBegin = reply;
        if reply.append_id.is_empty() || reply.append_id.len() > 256 {
            return Err(DeviceError::invalid_receipt());
        }
        Ok(reply.append_id)
    }

    /// `append`: add one chunk; the receipt must name the same id and the
    /// accumulated length the engine has kept.
    async fn append(
        &self,
        id: &str,
        path: &str,
        append_id: &str,
        chunk: &[u8],
        expected: u64,
    ) -> Result<(), DeviceError> {
        let reply = self
            .append_step::<AppendChunk>(
                id,
                path,
                json!({"mode": "append", "append_id": append_id, "data_b64": STANDARD.encode(chunk)}),
            )
            .await?;
        let reply: AppendChunk = reply;
        if reply.append_id != append_id || reply.size != expected {
            return Err(DeviceError::invalid_receipt());
        }
        Ok(())
    }

    /// `commit`: check and publish. The receipt is the ordinary publication
    /// receipt and must agree with what the engine accumulated.
    async fn commit(
        &self,
        id: &str,
        path: &str,
        append_id: &str,
        size: u64,
        hash: &str,
    ) -> Result<WriteResult, DeviceError> {
        let reply = self
            .append_step::<WriteResult>(
                id,
                path,
                json!({"mode": "commit", "append_id": append_id, "size": size, "content_hash": hash}),
            )
            .await?;
        let reply: WriteResult = reply;
        Ok(reply)
    }

    /// `abort`: discard the temporary file. A failure here is reported but
    /// never masks the failure that caused it.
    async fn abort(&self, id: &str, path: &str, append_id: &str) -> Result<(), DeviceError> {
        let reply = self
            .append_step::<AppendAbort>(id, path, json!({"mode": "abort", "append_id": append_id}))
            .await?;
        let reply: AppendAbort = reply;
        if !reply.aborted {
            return Err(DeviceError::invalid_receipt());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendBegin {
    append_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendChunk {
    append_id: String,
    size: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendAbort {
    aborted: bool,
}

/// A chunked append copy (DV-36, DV-52). The source is fixed by one `stat`;
/// it is read in chunks, each appended at once to a private temporary file
/// on the target; and the target is published by one rename only after the
/// engine's re-check of the source and the device's check of the whole
/// length and SHA-256 both agree. The engine holds one chunk at a time, so
/// whether a copy is possible does not depend on the file size. The declared
/// change is about the target end (TL-16).
pub(super) async fn copy_between(
    call: &ToolCall,
    path: &str,
    device_id: &str,
    source: &CopyEnd<'_>,
    source_path: &str,
    target: &CopyEnd<'_>,
    progress: Option<CopyProgress<'_>>,
    ids: &CopyIds<'_>,
) -> ToolCompletion {
    // 0. The target must be able to take a chunked append at all (DV-52).
    if !target.supports_append() {
        return failed(call, "DEVICE_UNSUPPORTED");
    }

    // 1. Fix the source: an ordinary file whose length is the denominator
    //    of the reported share. Nothing has been written yet, so a failure
    //    here is an ordinary failure with no cleanup.
    let stat = match source.stat(ids.source_stat, source_path).await {
        Ok(stat) => stat,
        Err(error) => return failed(call, error.code),
    };
    if !stat.exists {
        return failed(call, "PATH_NOT_FOUND");
    }
    if stat.kind != Some(EntryType::File) {
        return failed(call, "NOT_A_FILE");
    }
    let (Some(size), Some(_)) = (stat.size, stat.modified_at.as_deref()) else {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    };
    // 2. The target's previous content, for the file-change declaration
    //    (TL-16). Read before anything on the target is touched, so it is
    //    the content the copy replaces and never the copy itself.
    let prior = prior_target(target, path, ids).await;

    // 3. Open the target's chunked append. From here an explicit failure
    //    aborts; a step whose outcome is unknown is neither retried nor
    //    aborted (EX-04, DV-30, DE-06) and the device cleans its own residue.
    let append_id = match target.begin(ids.write, path).await {
        Ok(append_id) => append_id,
        Err(error) => return failed_or_unknown(call, &error),
    };
    // The loop itself holds nothing but one chunk and a hasher.
    match copy_chunks(
        source,
        source_path,
        target,
        path,
        ids,
        &append_id,
        &stat,
        progress.as_ref(),
        &call.id,
    )
    .await
    {
        Ok(copied) => {
            // 4. Source re-checked and the device checked the whole: published.
            let reply = target
                .commit(
                    &format!("{}-commit", ids.write),
                    path,
                    &append_id,
                    size,
                    &copied.digest,
                )
                .await;
            // A commit the device refused outright has ended the append as
            // far as this copy is concerned, and the device said so. The
            // refusal is already in hand — its code is the whole of the
            // conflict fact — so the append is aborted afterwards, and the
            // device keeps no entry for a transfer that will not continue.
            // The abort's own outcome is dropped: the caller sees the
            // refusal, exactly as before. A commit whose outcome is unknown
            // is not aborted (EX-04, DV-30, DE-06).
            let notice = format!("copied {} bytes", size);
            if let Err(error) = &reply
                && !error.uncertain()
            {
                let _ = target
                    .abort(&format!("{}-abort", ids.write), path, &append_id)
                    .await;
            }
            published(
                call,
                path,
                device_id,
                prior,
                size,
                copied.kept,
                &copied.digest,
                notice,
                reply,
            )
            .await
        }
        Err(CopyFailure::Explicit(code)) => {
            let _ = target
                .abort(&format!("{}-abort", ids.write), path, &append_id)
                .await;
            failed(call, code)
        }
        Err(CopyFailure::Unknown) => ToolCompletion::Unknown,
    }
}

/// Tell `live` how far the copy has got, when there is somewhere to tell.
fn report_share(progress: Option<&CopyProgress<'_>>, call_id: &str, done: u64, size: u64) {
    if let Some(progress) = progress {
        progress.tools.report_progress(
            progress.run_id,
            progress.step,
            call_id,
            share(done, size),
            None,
        );
    }
}

/// `(done / size)` as a whole number of percent, 0..=100; an empty file is
/// done at once.
fn share(done: u64, size: u64) -> u8 {
    if size == 0 {
        100
    } else {
        u8::try_from(done.saturating_mul(100) / size)
            .unwrap_or(100)
            .min(100)
    }
}

fn failed_or_unknown(call: &ToolCall, error: &DeviceError) -> ToolCompletion {
    if error.uncertain() {
        ToolCompletion::Unknown
    } else {
        failed(call, error.code)
    }
}

enum CopyFailure {
    /// The device confirmed this step did not take effect: abort and report.
    Explicit(&'static str),
    /// A sent step without a trusted result: nothing is retried or aborted.
    Unknown,
}

impl CopyFailure {
    fn of(error: &DeviceError) -> Self {
        if error.uncertain() {
            Self::Unknown
        } else {
            Self::Explicit(error.code)
        }
    }
}

/// What the chunk loop hands back: the digest of everything that passed
/// through, and the content itself only while it was small enough to keep.
struct Copied {
    digest: String,
    kept: Option<Vec<u8>>,
}

/// Reads chunk by chunk from offset 0, feeding the SHA-256 as each chunk
/// arrives and appending it to the target before asking for the next. Before
/// the very last chunk is appended the source is re-checked, so a source that
/// changed under the copy is never published (DV-36). The whole content is
/// kept only while it still fits a diff (`KEEP_FOR_DIFF_BYTES`); past that it
/// is dropped for good.
#[allow(clippy::too_many_arguments)]
async fn copy_chunks(
    source: &CopyEnd<'_>,
    source_path: &str,
    target: &CopyEnd<'_>,
    path: &str,
    ids: &CopyIds<'_>,
    append_id: &str,
    started: &http::Stat,
    progress: Option<&CopyProgress<'_>>,
    call_id: &str,
) -> Result<Copied, CopyFailure> {
    let size = started.size.unwrap_or(0);
    let mut hasher = Sha256::new();
    let mut done = 0u64;
    let mut kept: Option<Vec<u8>> = Some(Vec::new());
    while done < size {
        let length = COPY_CHUNK_BYTES.min(size - done);
        let last = done + length == size;
        let request = format!("{}-{}", ids.source_read, done);
        let page = match source
            .read_source(&request, source_path, done, length)
            .await
        {
            Ok(Some(page)) => page,
            Ok(None) => return Err(CopyFailure::Explicit("DEVICE_PROTOCOL_VIOLATION")),
            Err(error) => return Err(CopyFailure::of(&error)),
        };
        if page.bytes.len() as u64 != length || !page.joins(done, length, size) {
            return Err(CopyFailure::Explicit("DEVICE_PROTOCOL_VIOLATION"));
        }
        if last {
            // The whole body has been read. Before the last chunk is appended,
            // the source must still be the file it was at the start: a source
            // that changed under the copy is never published (DV-36).
            recheck_source(source, source_path, ids, started).await?;
        }
        hasher.update(&page.bytes);
        done += length;
        match kept.as_mut() {
            Some(kept) if done as usize <= file_change::KEEP_FOR_DIFF_BYTES => {
                kept.extend_from_slice(&page.bytes);
            }
            Some(_) => kept = None,
            None => (),
        }
        if let Err(error) = target
            .append(&request, path, append_id, &page.bytes, done)
            .await
        {
            return Err(CopyFailure::of(&error));
        }
        report_share(progress, call_id, done, size);
    }
    if size == 0 {
        recheck_source(source, source_path, ids, started).await?;
    }
    Ok(Copied {
        digest: format!("{:x}", hasher.finalize()),
        kept,
    })
}

/// The source must still be the same file: real path, length and
/// modification time all unchanged from the start of the copy (DV-36).
async fn recheck_source(
    source: &CopyEnd<'_>,
    source_path: &str,
    ids: &CopyIds<'_>,
    started: &http::Stat,
) -> Result<(), CopyFailure> {
    let now = match source.stat(ids.source_verify, source_path).await {
        Ok(now) => now,
        Err(error) => return Err(CopyFailure::of(&error)),
    };
    if !now.exists
        || now.resolved_path != started.resolved_path
        || now.size != started.size
        || now.modified_at != started.modified_at
    {
        return Err(CopyFailure::Explicit("FILE_CONFLICT"));
    }
    Ok(())
}

/// The target's previous content, for the file-change declaration (TL-16).
async fn prior_target(target: &CopyEnd<'_>, path: &str, ids: &CopyIds<'_>) -> Prior {
    match target {
        CopyEnd::Http { device, scope, clock, .. } => {
            prior_text_current(device, scope, clock, ids.prior_stat, ids.prior_read, path).await
        }
        CopyEnd::Local { device } => {
            prior_text_local(device, ids.prior_stat, ids.prior_read, path).await
        }
    }
}

/// The publication receipt must agree with what the engine accumulated;
/// anything else leaves the publication unknown (DV-36).
#[allow(clippy::too_many_arguments)]
async fn published(
    call: &ToolCall,
    path: &str,
    device_id: &str,
    prior: Prior,
    size: u64,
    kept: Option<Vec<u8>>,
    digest: &str,
    notice: String,
    reply: Result<WriteResult, DeviceError>,
) -> ToolCompletion {
    match reply {
        Ok(reply) if valid_publication(&reply, size as usize, digest) => {
            completed_file_write(call, path, device_id, prior, kept, notice).await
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

/// The previous content of a copy's target, read under the sample the copy is
/// on (DV-31). It is the first step of the copy, and a binding whose sample
/// is already at the end of its horizon must not be used for it: the copy
/// then opens on a fresh one instead of on a sample about to be refused.
async fn prior_text_current(
    device: &Connected,
    scope: &Scope<'_>,
    clock: &tokio::sync::Mutex<TransferClock>,
    stat_id: &str,
    read_id: &str,
    path: &str,
) -> Prior {
    match device.stat_current(scope, clock, stat_id, path).await {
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
        .file_call_current::<ReadResult>(
            scope,
            clock,
            read_id,
            "file.read",
            path,
            json!({"offset":0, "length":file_change::DIFF_MAX_BYTES as u64}),
            None,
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
pub(super) async fn prior_text_local(
    device: &LocalDevice,
    stat_id: &str,
    read_id: &str,
    path: &str,
) -> Prior {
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
            json!({"offset":0, "length":MAX_FILE_READ_BYTES}),
        )
        .await?;
    let Some(page) = reply.into_inline(0, MAX_FILE_READ_BYTES) else {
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
            completed_file_write(
                call,
                path,
                device_id,
                prior,
                Some(after.into_bytes()),
                notice.into(),
            )
            .await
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
    after: Option<Vec<u8>>,
    notice: String,
) -> ToolCompletion {
    let result = ToolMessage::new(call, notice, ToolStatus::Completed);
    let change = match after {
        Some(after) => file_change::calculate(path, device_id, prior, after).await,
        None => file_change::calculate_unkept(path, device_id, prior).await,
    };
    match change {
        Some(file_change) => ToolCompletion::WithFileChange {
            result,
            file_change,
        },
        None => ToolCompletion::Result(result),
    }
}

pub(super) fn valid_publication(
    reply: &WriteResult,
    expected_size: usize,
    expected_hash: &str,
) -> bool {
    reply.ok
        && reply.size == expected_size as u64
        && reply.content_hash == expected_hash
        && clock::valid_timestamp(&reply.modified_at)
}
