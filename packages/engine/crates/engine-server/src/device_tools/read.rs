use anywhere_engine_core::{
    Attachment, SystemReminder, ToolCall, ToolMessage, ToolStatus, Value as Arg, image::image_tokens,
};
use anywhere_engine_runtime::{execution::ToolCompletion, model_http::media_allowed, run_state::EffectiveConfig};
use anywhere_engine_store::store::MAX_USER_IMAGE_BYTES;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    BoundDeviceTools, DevicePrincipal, MAX_SAFE_INTEGER, MediaError, PAGE_BYTES, attachment, failed,
    http::{self, Connected, DeviceError, DeviceGate, EntryType, GlobResult, ListResult, ReadResult, Scope, SearchResult},
    local_scope::PathAccess,
    operation::{FileBinding, OutputMode, ReadRange},
    paths::DeviceOs,
    result,
};

impl ReadRange {
    pub(super) fn request(self, chars: Option<usize>) -> (u64, u64, Value) {
        let (offset, length) = match self {
            Self::Bytes { offset, length } => (offset, length),
            _ => (0, PAGE_BYTES),
        };
        let (target, request) = read_budget(offset, length, chars);
        let mut params = json!({"offset":read_start(offset), "length":request, "with_metadata":true});
        match self {
            Self::Lines { start, .. } => params["start_line"] = json!(start),
            Self::Tail(count) => params["tail_lines"] = json!(count),
            Self::Bytes { .. } => {}
        }
        (target, request, params)
    }
}

pub(super) async fn read<F: Future<Output = Result<ReadResult, DeviceError>>>(
    call: &ToolCall,
    range: ReadRange,
    chars: Option<usize>,
    send_page: impl FnOnce(Value) -> F,
) -> ToolCompletion {
    let (target, request, params) = range.request(chars);
    let reply = send_page(params).await;
    finish_read(call, range, target, request, reply, chars)
}

// One bounded Device read covers both edges. UTF-8 has at most three
// continuation bytes per character. The target is relative to the original
// offset, even when the first character starts earlier (TL-19/TL-20).
const UTF8_SLACK: u64 = 3;

pub(super) fn read_start(offset: u64) -> u64 {
    offset.saturating_sub(UTF8_SLACK)
}

pub(super) fn read_budget(offset: u64, length: u64, chars: Option<usize>) -> (u64, u64) {
    if chars == Some(0) {
        // A spent share: nothing is due, so nothing is asked for.
        return (0, 0);
    }
    let target = match chars {
        None => length.min(PAGE_BYTES),
        // A usize allowance is already bounded by the safe-integer range the
        // configuration parser admits; saturate so the plan never overflows.
        Some(chars) => length
            .min(PAGE_BYTES)
            .min(u64::try_from(chars.saturating_mul(4)).unwrap_or(u64::MAX)),
    };
    let end = (offset + target + UTF8_SLACK).min(MAX_SAFE_INTEGER);
    (target, end - read_start(offset))
}

pub(super) fn finish_empty_read(call: &ToolCall, range: ReadRange, stat: http::Stat) -> ToolCompletion {
    if !stat.exists {
        return failed(call, "PATH_NOT_FOUND");
    }
    if stat.kind != Some(EntryType::File) {
        return failed(call, "NOT_A_FILE");
    }
    let offset = match range { ReadRange::Bytes { offset, .. } => offset, _ => 0 };
    match (stat.size, stat.modified_at) {
        (Some(size), Some(time)) => empty_page(call, offset, size, &time),
        _ => failed(call, "DEVICE_PROTOCOL_VIOLATION"),
    }
}

/// The image type a path names by extension (TL-13: png/jpg/jpeg/webp/gif),
/// with the extension the media file keeps on the Device.
pub(super) fn image_type(path: &str) -> Option<(&'static str, &'static str)> {
    let extension = path.rsplit('.').next()?.to_ascii_lowercase();
    match extension.as_str() {
        "png" => Some(("image/png", "png")),
        "jpg" | "jpeg" => Some(("image/jpeg", "jpg")),
        "webp" => Some(("image/webp", "webp")),
        "gif" => Some(("image/gif", "gif")),
        _ => None,
    }
}

/// TL-13: Read of an image on a real Device. The current model's capability
/// decides, by the same rule the projection applies (`media_allowed`, M-06):
/// a model that accepts the image gets it as an `Attachment` kept on the
/// current space's Device under `media/` (DV-20), written through the one
/// trusted publication path used by user and MCP images, under the write
/// authorisation the Device already requires there; a text-only model gets a
/// plain capability error and no attachment, and the Run goes on. The byte
/// paging arguments are ignored: an image is read whole.
pub(super) async fn read_image(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    device: &FileBinding,
    path: &str,
    principal: &DevicePrincipal,
    gate: Option<DeviceGate<'_>>,
) -> ToolCompletion {
    let Some((mime, extension)) = image_type(path) else {
        return failed(call, "PATH_NOT_FOUND");
    };
    let input_types: Vec<String> = config
        .value
        .get("model")
        .and_then(|model| model.get("input_types"))
        .and_then(Value::as_array)
        .map(|types| types.iter().filter_map(Value::as_str).map(str::to_owned).collect())
        .unwrap_or_default();
    if !media_allowed(mime, &input_types) {
        // Nothing is read or kept for a model that cannot see it.
        return result(
            call,
            format!(
                "model_not_multimodal: the current model does not support viewing images ({mime}). Read a text file, or describe the image in the conversation."
            ),
            ToolStatus::Failed,
        );
    }
    // The whole image, read the way a media attachment is read (attachment.rs):
    // the size comes from a stat first, so an empty file and an oversized one
    // are told apart before a byte is due; the bytes then arrive in bounded
    // pages (the HTTP frame and the Local channel each have their own page),
    // with the execution right re-verified between pages; a stat afterwards
    // confirms the file did not change under the read. The byte paging
    // arguments the model gave are not consulted: an image is read whole.
    let scope = bound.scope(principal);
    let before = match device
        .stat_for(&scope, &bound.request_id(config, call, "image-size"), path, PathAccess::Read)
        .await
    {
        Ok(fact) => fact,
        Err(error) => return failed(call, error.code),
    };
    let Some(size) = before.size else {
        return failed(call, "PATH_NOT_FOUND");
    };
    if size == 0 {
        return failed(call, "IMAGE_EMPTY");
    }
    if size > MAX_USER_IMAGE_BYTES {
        return failed(call, "IMAGE_TOO_LARGE");
    }
    let page = match device {
        FileBinding::Http(_) => attachment::HTTP_PAGE_BYTES,
        FileBinding::Local(..) => attachment::LOCAL_MEDIA_PAGE_BYTES,
    };
    let mut bytes = Vec::new();
    if bytes.try_reserve_exact(size as usize).is_err() {
        return failed(call, "IMAGE_TOO_LARGE");
    }
    while (bytes.len() as u64) < size {
        let offset = bytes.len() as u64;
        let length = (size - offset).min(page);
        let authorised = match gate {
            Some(gate) => gate().await.is_ok(),
            None => true,
        };
        if !authorised {
            return failed(call, "AUTHORIZATION_REVOKED");
        }
        let id = bound.request_id(config, call, &format!("image-read-{offset}"));
        let reply: Result<ReadResult, DeviceError> = match device {
            FileBinding::Http(remote) => remote
                .call_gated(&scope, &id, "file.read", path, json!({"offset": offset, "length": length}), gate)
                .await,
            FileBinding::Local(local, _) => {
                let slot = match local.reserve().await {
                    Ok(slot) => slot,
                    Err(error) => return failed(call, error.code),
                };
                local.read(slot, &id, path, offset, length).await
            }
        };
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => return failed(call, error.code),
        };
        let Some(part) = reply.into_inline(offset, length) else {
            return failed(call, "DEVICE_PROTOCOL_VIOLATION");
        };
        if part.size != size || part.bytes.is_empty() {
            return failed(call, "IMAGE_CHANGED");
        }
        bytes.extend_from_slice(&part.bytes);
    }
    let after = match device
        .stat_for(&scope, &bound.request_id(config, call, "image-confirm"), path, PathAccess::Read)
        .await
    {
        Ok(fact) => fact,
        Err(error) => return failed(call, error.code),
    };
    if after != before {
        return failed(call, "IMAGE_CHANGED");
    }
    let authorised = match gate {
        Some(gate) => gate().await.is_ok(),
        None => true,
    };
    if !authorised {
        return failed(call, "AUTHORIZATION_REVOKED");
    }

    // Kept on the Device's media root, content-addressed, through the one
    // publication path: only-create receipt, verification of an existing
    // file, and the write authorisation the Device requires for media.
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let relative = format!("media/{digest}.{extension}");
    let origin = bound.request_id(config, call, &format!("read-media-{relative}"));
    let blob = bound
        .tools
        .publish(
            &config.value,
            &scope,
            &origin,
            &relative,
            &digest,
            &bytes,
            false,
            bound.secrets,
            || async { match gate { Some(gate) => gate().await.is_ok(), None => true } },
        )
        .await;
    let blob = match blob {
        Ok(blob) => blob,
        Err(MediaError::Denied) => return failed(call, "PERMISSION_DENIED"),
        Err(MediaError::Unavailable) => return failed(call, "MEDIA_UNAVAILABLE"),
        Err(MediaError::ResultUnknown) => return failed(call, "RESULT_UNKNOWN"),
    };
    let filename = std::path::Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(path)
        .to_owned();
    let mut message = ToolMessage::new(
        call,
        format!(
            "Image {mime} ({} bytes) kept on Device {} at {}.",
            bytes.len(),
            blob.device_id,
            blob.path
        ),
        ToolStatus::Completed,
    );
    message.attachments.push(Attachment {
        uri: anywhere_engine_store::resource_locator::device_file_uri(&blob.device_id, &blob.path),
        device_id: blob.device_id,
        path: blob.path,
        mime_type: mime.into(),
        filename,
        size: bytes.len() as u64,
        tokens_estimated: image_tokens(&bytes, mime),
    });
    ToolCompletion::Result(message)
}

/// The zero share of a batch (TL-19): the allowance for this call is spent
/// before a single character is due, so no text is returned and the position
/// does not move. `size` is the file's size as the Device reports it over the
/// original authorization at execution time, never a figure prepared earlier,
/// so the end is declared accurately for a file that changed since.
pub(super) fn empty_page(call: &ToolCall, offset: u64, size: u64, modified: &str) -> ToolCompletion {
    let eof = offset >= size;
    let mut message = ToolMessage::new(call, "", ToolStatus::Completed);
    let retry = match call.arguments.get("range") {
        Some(Arg::String(spec)) => spec.clone(),
        _ => format!("bytes={offset}-"),
    };
    message.system_reminders.push(range_reminder(offset, 0, size, modified, None, retry));
    message.system_reminders.push(SystemReminder {
        kind: "read_budget_exhausted".into(),
        title: "Read Budget Exhausted".into(),
        content: "Result budget exhausted. No read position advanced.".into(),
        payload: [
            ("next_offset".into(), Arg::Unsigned(offset)),
            ("eof".into(), Arg::Bool(eof)),
        ]
        .into(),
        ..SystemReminder::default()
    });
    ToolCompletion::SourceBounded(message)
}

fn range_reminder(
    offset: u64, size: u64, file_size: u64, modified: &str, lines: Option<(u64, u64)>, next_range: String,
) -> SystemReminder {
    let next = offset + size;
    let eof = next >= file_size;
    let mut note = SystemReminder {
        kind: "file_read_range".into(),
        title: "Text Read Range".into(),
        content: format!("File size: {file_size} bytes. Last modified: {modified}. Read {size} bytes starting at {offset}. "),
        payload: [
            ("offset".into(), Arg::Unsigned(offset)),
            ("next_offset".into(), Arg::Unsigned(next)),
            ("size".into(), Arg::Unsigned(size)),
            ("file_size".into(), Arg::Unsigned(file_size)),
            ("modified_at".into(), Arg::String(modified.into())),
            ("eof".into(), Arg::Bool(eof)),
        ].into(),
        ..SystemReminder::default()
    };
    if let Some((start, end)) = lines {
        note.payload.insert("start_line".into(), Arg::Unsigned(start));
        note.payload.insert("end_line".into(), Arg::Unsigned(end));
        note.content.push_str(&format!("Lines {start}-{end}. "));
    }
    if eof {
        note.content.push_str("End of file reached.");
    } else {
        note.content.push_str(&format!(r#"Continue with "range": "{next_range}"."#));
        note.payload.insert("next_range".into(), Arg::String(next_range));
    }
    note
}

pub(super) fn finish_read(
    call: &ToolCall,
    selection: ReadRange,
    target: u64,
    request_bytes: u64,
    reply: Result<ReadResult, DeviceError>,
    chars: Option<usize>,
) -> ToolCompletion {
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => return failed(call, error.code),
    };
    let Some(modified) = reply.modified_at.as_deref().filter(|time| super::clock::valid_timestamp(time)).map(str::to_owned) else {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    };
    let (base, offset) = match selection {
        ReadRange::Bytes { offset, .. } => (read_start(offset), offset),
        _ if reply.offset <= reply.size => (reply.offset, reply.offset),
        _ => return failed(call, "DEVICE_PROTOCOL_VIOLATION"),
    };
    let Some(reply) = reply.into_inline(base, request_bytes) else {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    };
    let mut start = (offset - base) as usize;
    if start >= reply.bytes.len() && !reply.eof {
        return failed(call, "DEVICE_PROTOCOL_VIOLATION");
    }
    // Ignore any partial character in the lookbehind unless it contains
    // the requested byte. An offset past EOF still reports that same offset.
    while start > 0 && matches!(reply.bytes.get(start), Some(0x80..=0xbf)) {
        start -= 1;
    }
    let actual = base + start as u64;
    let target_end = offset + target;
    let data = &reply.bytes[start.min(reply.bytes.len())..];
    // Clip the last requested line before decoding. Later bytes may not be text.
    let data = match selection {
        ReadRange::Lines { start, end: Some(end) } => {
            let mut breaks = data.iter().enumerate().filter(|(_, b)| **b == b'\n');
            match breaks.nth((end - start) as usize) {
                Some((last, _)) => &data[..=last],
                None => data,
            }
        }
        _ => data,
    };
    // A stray continuation byte following a complete character must not
    // turn into a successful page that repeats only the preceding character.
    let Some(text) = text_page(data, (target_end - actual) as usize, chars)
        .filter(|text| actual == offset || text.len() as u64 > offset - actual)
    else {
        return result(call, "The requested file range contains invalid UTF-8.", ToolStatus::Failed);
    };
    let size = text.len() as u64;
    let next = actual + size;
    let mut continuation = format!("bytes={next}-");
    let mut lines = None;
    if let ReadRange::Lines { start, end } = selection && !text.is_empty() {
        let last = start + text.split_inclusive('\n').count() as u64 - 1;
        lines = Some((start, last));
        if text.ends_with('\n') {
            continuation = match end {
                Some(stop) if last < stop => format!("{},{stop}", last + 1),
                _ => format!("{},$", last + 1),
            };
        }
    }
    let mut range = range_reminder(actual, size, reply.size, &modified, lines, continuation);
    let mut adjustment = String::new();
    if actual < offset {
        range.payload.insert("requested_offset".into(), Arg::Unsigned(offset));
        adjustment.push_str(&format!("Adjusted UTF-8 start from {offset} to {actual}. "));
    }
    if next > target_end {
        range.payload.insert("target_end".into(), Arg::Unsigned(target_end));
        adjustment.push_str(&format!("Adjusted UTF-8 end from {target_end} to {next}. "));
    }
    range.content.insert_str(0, &adjustment);
    let mut message = ToolMessage::new(call, text, ToolStatus::Completed);
    message.system_reminders.push(range);
    // A call the Runtime gave an allowance to was bounded here, at the source:
    // the Runtime must take the declared continuation as is and neither trim
    // the page again nor copy it out (TL-19 `source_bounded`). A direct call
    // keeps the plain result shape.
    match chars {
        Some(_) => ToolCompletion::SourceBounded(message),
        None => ToolCompletion::Result(message),
    }
}

/// Only decode the requested characters. A partial or invalid sequence
/// in the extra bytes after the page does not invalidate the page itself.
pub(super) fn text_page(data: &[u8], target: usize, chars: Option<usize>) -> Option<String> {
    let target = target.min(data.len());
    let valid = data.utf8_chunks().next().map_or("", |chunk| chunk.valid());
    let page = &valid[..valid.ceil_char_boundary(target)];
    if let Some(limit) = chars {
        let mut iter = page.chars();
        if limit == 0 || iter.nth(limit - 1).is_some() {
            return Some(page[..page.len() - iter.as_str().len()].to_owned());
        }
    }
    (page.len() >= target).then(|| page.to_owned())
}

pub(super) async fn list<'a>(
    device: &'a Connected,
    scope: &'a Scope<'a>,
    id: &str,
    call: &ToolCall,
    path: &str,
    gate: Option<DeviceGate<'a>>,
) -> ToolCompletion {
    match device.call_gated(scope, id, "file.list", path, json!({}), gate).await {
        Ok(reply) => finish_list(call, device.os, reply, false),
        Err(error) => failed(call, error.code),
    }
}

pub(super) fn finish_list(
    call: &ToolCall,
    os: DeviceOs,
    reply: ListResult,
    mut truncated: bool,
) -> ToolCompletion {
    let mut text = String::new();
    for entry in reply.entries {
        if entry.name.is_empty()
            || entry.name.contains(['\0', '/'])
            || (matches!(os, DeviceOs::Windows) && entry.name.contains('\\'))
        {
            return failed(call, "DEVICE_PROTOCOL_VIOLATION");
        }
        if let Some(line) = list_line(entry.kind, &entry.name) {
            if text.len() + line.len() > PAGE_BYTES as usize - 40 {
                truncated = true;
                break;
            }
            text.push_str(&line);
        }
    }
    if truncated {
        text.push_str("... (directory listing truncated)\n");
    } else if text.is_empty() {
        text.push_str("(empty directory)");
    }
    result(call, text.trim_end_matches('\n'), ToolStatus::Completed)
}

fn list_line(kind: EntryType, name: &str) -> Option<String> {
    if matches!(name, "." | "..") {
        return None;
    }
    let kind = if kind == EntryType::File { 'f' } else { 'd' };
    // Keep a single line even for a legal POSIX name containing ASCII controls.
    let name = name
        .chars()
        .map(|ch| match ch {
            '\n' | '\r' => '\u{FFFD}',
            _ => ch,
        })
        .collect::<String>();
    Some(format!("{kind} {name}\n"))
}

/// Show one search hit against the active workspace: hits are relative to the
/// search start, so a start inside the workspace joins back and strips the
/// workspace prefix, and a start outside it keeps the joined absolute path.
fn view_path(os: DeviceOs, start: &str, base: Option<&str>, hit: &str) -> String {
    let Some(base) = base else {
        // The search start is the workspace itself: hits are already relative
        // to it.
        return hit.to_owned();
    };
    let separator = if matches!(os, DeviceOs::Windows) {
        '\\'
    } else {
        '/'
    };
    let joined = format!("{start}{separator}{hit}");
    match joined.strip_prefix(&format!("{base}{separator}")) {
        Some(rest) if !rest.is_empty() => rest.to_owned(),
        _ => joined,
    }
}

pub(super) fn finish_glob(
    call: &ToolCall,
    os: DeviceOs,
    start: &str,
    base: Option<&str>,
    reply: Result<GlobResult, DeviceError>,
) -> ToolCompletion {
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => return failed(call, error.code),
    };
    let mut text = String::new();
    for path in reply.paths {
        if path.is_empty() || path.contains(['\0', '\n']) {
            return failed(call, "DEVICE_PROTOCOL_VIOLATION");
        }
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&view_path(os, start, base, &path));
    }
    if reply.truncated {
        text.push_str("\n... (path count reached the collection limit; results truncated)");
    }
    if reply.budget_exceeded {
        text.push_str(
            "\n... (scan budget exhausted; the above covers only the directories scanned so far — narrow path to a subdirectory and retry)",
        );
    }
    if text.is_empty() {
        text.push_str("(no matches)");
    }
    result(call, text, ToolStatus::Completed)
}

pub(super) fn finish_search(
    call: &ToolCall,
    os: DeviceOs,
    start: &str,
    base: Option<&str>,
    head_limit: u64,
    mode: OutputMode,
    reply: Result<SearchResult, DeviceError>,
) -> ToolCompletion {
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => return failed(call, error.code),
    };
    let mut hits = Vec::new();
    for hit in reply.matches {
        if hit.path.is_empty()
            || hit.path.contains(['\0', '\n'])
            || hit.line.contains('\0')
            || hit.line_number == 0
        {
            return failed(call, "DEVICE_PROTOCOL_VIOLATION");
        }
        hits.push((view_path(os, start, base, &hit.path), hit.line_number, hit.line));
    }
    let mut text = match mode {
        OutputMode::Content => hits
            .iter()
            .map(|(path, line_number, line)| format!("{path}:{line_number}:{line}"))
            .collect::<Vec<_>>()
            .join("\n"),
        OutputMode::Files => {
            let mut seen: Vec<String> = Vec::new();
            for (path, ..) in &hits {
                if !seen.contains(path) {
                    seen.push(path.clone());
                }
            }
            seen.join("\n")
        }
        OutputMode::Count => {
            let mut counts: Vec<(String, u64)> = Vec::new();
            for (path, ..) in &hits {
                match counts.iter_mut().find(|(seen, _)| seen == path) {
                    Some((_, count)) => *count += 1,
                    None => counts.push((path.clone(), 1)),
                }
            }
            counts
                .iter()
                .map(|(path, count)| format!("{path}:{count}"))
                .collect::<Vec<_>>()
                .join("\n")
        }
    };
    if reply.truncated {
        text.push_str(&format!(
            "\n... (hits reached head_limit={head_limit}; more may exist)"
        ));
    }
    if reply.budget_exceeded {
        text.push_str(
            "\n... (scan budget exhausted; the above covers only the directories scanned so far — narrow path to a subdirectory or add an include filter and retry)",
        );
    }
    if !reply.skipped_oversized.is_empty() {
        text.push_str(&format!(
            "\n... ({} files exceeding the size limit were skipped; the hit set does not include them)",
            reply.skipped_oversized.len()
        ));
    }
    if text.is_empty() {
        text.push_str("(no matches)");
    }
    result(call, text, ToolStatus::Completed)
}
