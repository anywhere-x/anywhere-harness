use std::{
    fs,
    io::{self, Read, Seek, SeekFrom},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{Fault, MAX_FILE_BYTES, MAX_FILE_WRITE_BYTES};
use crate::{publish_new, publish_write, read_open_range};

pub(super) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_BASE64_WRITE_BYTES: usize = MAX_FILE_WRITE_BYTES.div_ceil(3) * 4;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PathParams {
    pub(super) root: String,
    pub(super) path: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatParams {
    root: String,
    path: String,
    #[serde(default)]
    with_hash: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadParams {
    root: String,
    path: String,
    offset: u64,
    #[serde(default, deserialize_with = "present")]
    length: Option<u64>,
    #[serde(default)]
    with_metadata: bool,
    #[serde(default, deserialize_with = "present")]
    start_line: Option<u64>,
    #[serde(default, deserialize_with = "present")]
    tail_lines: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteParams {
    root: String,
    path: String,
    data_b64: String,
    #[serde(default)]
    create_new: bool,
}

// An omitted optional key is allowed. A present key must have its declared type.
pub(super) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

pub(super) fn stat(params: &RawValue, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
    let params: StatParams = parse(params)?;
    let path = target(&params.root, &params.path)?;
    let resolved = crate::resolve_target(&path).map_err(file_error)?;
    match fs::metadata(&resolved) {
        Ok(metadata) if params.with_hash && metadata.is_file() => hashed_stat(&resolved, cancelled),
        Ok(metadata) => stat_result(&resolved, &metadata),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Ok(json!({"exists":false, "resolved_path":wire_path(&resolved)?}))
        }
        Err(error) => Err(file_error(error)),
    }
}

fn hashed_stat(path: &Path, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
    const MAX_HASH_BYTES: u64 = 256 * 1024 * 1024;
    let deadline = Instant::now() + Duration::from_secs(25);
    let (mut file, before) = crate::open_regular_file(path).map_err(read_error)?;
    let limited = || Fault::rejected("RESOURCE_EXHAUSTED", "Device file hash exceeded its budget");
    if before.len() > MAX_HASH_BYTES {
        return Err(limited());
    }
    let mut state = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    let mut total = 0;
    loop {
        if cancelled() || Instant::now() >= deadline {
            return Err(limited());
        }
        let count = file.read(&mut buffer).map_err(read_error)?;
        if count == 0 {
            break;
        }
        total += count as u64;
        if total > MAX_HASH_BYTES {
            return Err(limited());
        }
        state.update(&buffer[..count]);
    }
    let after = file.metadata().map_err(file_error)?;
    if total != before.len()
        || total != after.len()
        || before.modified().map_err(file_error)? != after.modified().map_err(file_error)?
    {
        return Err(Fault::failed(
            "FILE_CONFLICT",
            "Device file changed while hashing",
            false,
        ));
    }
    let mut result = stat_result(path, &before)?;
    result["content_hash"] = json!(format!("{:x}", state.finalize()));
    Ok(result)
}

fn stat_result(resolved: &Path, metadata: &fs::Metadata) -> Result<Value, Fault> {
    let kind = if metadata.is_file() {
        "file"
    } else if metadata.is_dir() {
        "dir"
    } else {
        return Err(unsupported(
            "Only regular files and directories have Device stat results",
        ));
    };
    let size = checked_file_size(metadata.len())?;
    let modified_at = timestamp(metadata.modified().map_err(file_error)?).map_err(file_error)?;
    Ok(json!({
        "exists": true,
        "resolved_path": wire_path(resolved)?,
        "type": kind,
        "size": size,
        "modified_at": modified_at,
    }))
}

// Locate a line on the same handle as the returned bytes. A trailing LF
// terminates the last line, so it is not a separator when walking backwards.
fn line_offset(
    file: &mut fs::File,
    size: u64,
    count: u64,
    tail: bool,
    cancelled: &dyn Fn() -> bool,
) -> Result<u64, Fault> {
    let mut remaining = if tail { count } else { count - 1 };
    if remaining == 0 {
        return Ok(0);
    }
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut scanned = 0;
    let mut buffer = [0; 64 * 1024];
    while scanned < size {
        if cancelled() || Instant::now() >= deadline || scanned >= 256 * 1024 * 1024 {
            return Err(Fault::failed("RESOURCE_EXHAUSTED", "Line lookup exceeded its budget", false));
        }
        let len = (size - scanned).min(buffer.len() as u64);
        let start = if tail { size - scanned - len } else { scanned };
        file.seek(SeekFrom::Start(start)).map_err(read_error)?;
        let block = &mut buffer[..len as usize];
        file.read_exact(block).map_err(read_error)?;
        for i in 0..block.len() {
            let index = if tail { block.len() - 1 - i } else { i };
            let next = start + index as u64 + 1;
            if block[index] == b'\n' && !(tail && next == size) {
                remaining -= 1;
                if remaining == 0 {
                    return Ok(next);
                }
            }
        }
        scanned += len;
    }
    Ok(if tail { 0 } else { size })
}

pub(super) fn read(params: &RawValue, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
    let params: ReadParams = parse(params)?;
    let line = params.start_line.or(params.tail_lines);
    if params.offset > MAX_SAFE_INTEGER
        || params.length.is_some_and(|length| length > MAX_SAFE_INTEGER)
        || line.is_some_and(|n| !(1..=MAX_SAFE_INTEGER).contains(&n)
            || !params.with_metadata || params.offset != 0 || params.length.is_none()
            || (params.start_line.is_some() && params.tail_lines.is_some()))
    {
        return Err(invalid("Invalid file read range"));
    }
    let path = target(&params.root, &params.path)?;
    let maximum = MAX_FILE_BYTES as u64;
    let length = params.length.unwrap_or(maximum).min(maximum);
    let (mut file, metadata) = crate::open_regular_file(&path).map_err(read_error)?;
    let size = checked_file_size(metadata.len())?;
    let offset = match line {
        Some(count) => line_offset(&mut file, size, count, params.tail_lines.is_some(), cancelled)?,
        None => params.offset,
    };
    let bytes = read_open_range(file, offset, length.min(size.saturating_sub(offset))).map_err(read_error)?;
    let next_offset = offset + bytes.len() as u64;
    let mut result = json!({
        "delivery": "inline", "size": size, "byte_length": bytes.len(),
        "offset": offset, "next_offset": next_offset, "eof": next_offset >= size,
        "data_b64": STANDARD.encode(&bytes),
    });
    if params.with_metadata {
        result["modified_at"] = json!(timestamp(metadata.modified().map_err(file_error)?).map_err(file_error)?);
    }
    Ok(result)
}

/// `file.write`. Without `mode` it writes one complete file and this is the
/// whole of it; with `mode` it is one step of a chunked append (DV-52) and
/// the segmented state machine serves it.
pub(super) fn write(
    registry: &super::append::AppendRegistry,
    params: &RawValue,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, Fault> {
    if let Some(result) = super::append::dispatch(registry, super::append::Target::Write, params, cancelled)? {
        return Ok(result);
    }
    let params: WriteParams = parse(params)?;
    let create_new = params.create_new;
    let path = target(&params.root, &params.path)?;
    if params.data_b64.len() > MAX_BASE64_WRITE_BYTES {
        return Err(write_too_large());
    }
    let data = STANDARD
        .decode(params.data_b64)
        .map_err(|_| invalid("Invalid standard base64 file payload"))?;
    if data.len() > MAX_FILE_WRITE_BYTES {
        return Err(write_too_large());
    }
    let content_hash = format!("{:x}", Sha256::digest(&data));
    // Capture the staged inode's time before publishing it. A later writer may
    // replace the destination immediately, and its metadata belongs to that writer.
    let receipt = |file: &fs::File| timestamp(file.metadata()?.modified()?);
    let publication = if create_new {
        publish_new(&path, &data, receipt)
    } else {
        publish_write(&path, &data, receipt)
    };
    let modified_at = publication.map_err(|failure| {
        if failure.maybe_published {
            return Fault::failed(
                "RESULT_UNKNOWN",
                "Local file publication is unconfirmed",
                true,
            );
        }
        if create_new && failure.source.kind() == io::ErrorKind::AlreadyExists {
            return Fault::failed("FILE_CONFLICT", "The destination already exists", false);
        }
        file_error(failure.source)
    })?;
    Ok(json!({
        "ok": true,
        "size": data.len(),
        "content_hash": content_hash,
        "modified_at": modified_at,
    }))
}

pub(super) fn parse<'de, T: Deserialize<'de>>(params: &'de RawValue) -> Result<T, Fault> {
    serde_json::from_str(params.get()).map_err(|_| invalid("Invalid Local operation parameters"))
}

pub(super) fn valid_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(super) fn target(root: &str, path: &str) -> Result<PathBuf, Fault> {
    if root.contains('\0') || path.contains('\0') || path.is_empty() {
        return Err(invalid("Invalid Local work path"));
    }
    let root = Path::new(root);
    if !root.is_absolute() {
        return Err(invalid("Local work root must be an absolute device path"));
    }
    let path = Path::new(path);
    if path.is_absolute() {
        return Ok(path.to_owned());
    }
    // On Windows a drive-relative prefix or an unqualified root can replace
    // part of the base even though Path::is_absolute returns false.
    if path.has_root() || matches!(path.components().next(), Some(Component::Prefix(_))) {
        return Err(invalid(
            "Local work path must be relative or fully absolute",
        ));
    }
    Ok(root.join(path))
}

pub(super) fn wire_path(path: &Path) -> Result<std::borrow::Cow<'_, str>, Fault> {
    let text = path.to_str()
        .ok_or_else(|| unsupported("Device path cannot be represented as UTF-8"))?;
    #[cfg(windows)]
    if text.starts_with(r"\\?\") {
        if let Some(plain) = super::directories::directory_path(path) {
            return Ok(std::borrow::Cow::Owned(plain));
        }
    }
    Ok(std::borrow::Cow::Borrowed(text))
}

pub(super) fn checked_file_size(size: u64) -> Result<u64, Fault> {
    if size <= MAX_SAFE_INTEGER {
        Ok(size)
    } else {
        Err(Fault::failed(
            "RESOURCE_EXHAUSTED",
            "File size exceeds the contract's integer limit",
            false,
        ))
    }
}

pub(super) fn invalid(detail: &'static str) -> Fault {
    Fault::rejected("INVALID_ARGUMENT", detail)
}

pub(super) fn unsupported(detail: &'static str) -> Fault {
    Fault::rejected("DEVICE_UNSUPPORTED", detail)
}

fn write_too_large() -> Fault {
    Fault::rejected(
        "RESOURCE_EXHAUSTED",
        "File payload exceeds the Local write limit",
    )
}

fn read_error(error: io::Error) -> Fault {
    if error.kind() == io::ErrorKind::InvalidInput {
        return Fault::failed("NOT_A_FILE", "Local read requires a regular file", false);
    }
    file_error(error)
}

pub(super) fn file_error(error: io::Error) -> Fault {
    let (code, detail) = match error.kind() {
        io::ErrorKind::NotFound => ("PATH_NOT_FOUND", "Local file target was not found"),
        io::ErrorKind::NotADirectory => {
            ("NOT_A_DIRECTORY", "Local path component is not a directory")
        }
        io::ErrorKind::IsADirectory => ("NOT_A_FILE", "Local file target is a directory"),
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => {
            ("PERMISSION_DENIED", "Local filesystem denied access")
        }
        io::ErrorKind::AlreadyExists | io::ErrorKind::DirectoryNotEmpty => {
            ("PATH_EXISTS", "Local file path is already occupied")
        }
        io::ErrorKind::Unsupported => (
            "DEVICE_UNSUPPORTED",
            "Local filesystem cannot perform this operation",
        ),
        io::ErrorKind::InvalidInput => ("INVALID_ARGUMENT", "Invalid Local file target"),
        io::ErrorKind::StorageFull => (
            "RESOURCE_EXHAUSTED",
            "Local filesystem has insufficient space",
        ),
        _ => ("DEVICE_UNAVAILABLE", "Local filesystem operation failed"),
    };
    Fault::failed(code, detail, false)
}

pub(super) fn timestamp(value: SystemTime) -> io::Result<String> {
    let millis = match value.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i128,
        Err(error) => -(error.duration().as_nanos().div_ceil(1_000_000) as i128),
    };
    let day = millis.div_euclid(86_400_000);
    let within_day = millis.rem_euclid(86_400_000);
    // Gregorian 400-year cycles, with March as the first month so leap days
    // fall at the end of a year. Offset the Unix epoch to this calendar origin.
    let march_epoch = day + 719_468;
    let era = march_epoch.div_euclid(146_097);
    let day_in_era = march_epoch.rem_euclid(146_097);
    let year_in_era =
        (day_in_era - day_in_era / 1_460 + day_in_era / 36_524 - day_in_era / 146_096) / 365;
    let day_in_year = day_in_era - (365 * year_in_era + year_in_era / 4 - year_in_era / 100);
    let march_month = (5 * day_in_year + 2) / 153;
    let month = if march_month < 10 {
        march_month + 3
    } else {
        march_month - 9
    };
    let date = day_in_year - (153 * march_month + 2) / 5 + 1;
    let year = era * 400 + year_in_era + i128::from(month <= 2);
    if !(0..=9999).contains(&year) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Timestamp is outside RFC 3339",
        ));
    }
    let hour = within_day / 3_600_000;
    let minute = within_day / 60_000 % 60;
    let second = within_day / 1_000 % 60;
    let fraction = within_day % 1_000;
    Ok(format!(
        "{year:04}-{month:02}-{date:02}T{hour:02}:{minute:02}:{second:02}.{fraction:03}Z"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::value::to_raw_value;
    use std::time::Duration;

    #[test]
    fn formats_device_metadata_times_in_rfc3339() {
        assert_eq!(timestamp(UNIX_EPOCH).unwrap(), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            timestamp(UNIX_EPOCH - Duration::from_micros(1)).unwrap(),
            "1969-12-31T23:59:59.999Z",
        );
        assert_eq!(
            timestamp(UNIX_EPOCH + Duration::from_millis(951_782_400_125)).unwrap(),
            "2000-02-29T00:00:00.125Z",
        );
    }

    fn read(root: &Path, path: &str, params: Value) -> Result<Value, Fault> {
        let mut full = json!({"root": root, "path": path, "offset": 0});
        for (key, value) in params.as_object().unwrap() {
            full[key] = value.clone();
        }
        super::read(&to_raw_value(&full).unwrap(), &|| false)
    }

    /// Unwrap a completed read, reporting the fault code instead of a Debug
    /// bound `Fault` deliberately does not have.
    fn ok(result: Result<Value, Fault>) -> Value {
        result
            .map_err(|fault| fault.error.code)
            .expect("the read completes")
    }

    fn code(result: Result<Value, Fault>) -> String {
        result
            .err()
            .map(|fault| fault.error.code)
            .unwrap()
            .to_owned()
    }

    // @scenario read-page-unicode-continuation@0c7c129c1ff2d99d
    #[test]
    fn line_anchors_read_from_the_same_file_and_handle_final_newlines() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let file = root.join("notes.txt");
        for ending in ["", "\n"] {
            let text = format!("{}\r\n\n末尾🙂{ending}", "x".repeat(65535));
            fs::write(&file, &text).unwrap();
            for (key, n, offset) in [("start_line", 2, 65537), ("start_line", 3, 65538),
                ("tail_lines", 2, 65537), ("tail_lines", 1, 65538), ("tail_lines", 9, 0),
                ("start_line", 9, text.len())] {
                let result = ok(read(&root, "notes.txt", json!({key:n,"with_metadata":true,"length":16})));
                assert_eq!(result["offset"], offset);
                assert_eq!(result["size"], text.len());
                assert_eq!(result["modified_at"], timestamp(file.metadata().unwrap().modified().unwrap()).unwrap());
                assert_eq!(result["data_b64"], STANDARD.encode(&text.as_bytes()[offset..(offset+16).min(text.len())]));
            }
        }
        for params in [json!({"start_line":0}), json!({"start_line":1,"tail_lines":1}),
            json!({"offset":1,"tail_lines":1}), json!({"tail_lines":0})] {
            let mut request = json!({"with_metadata":true,"length":10});
            request.as_object_mut().unwrap().extend(params.as_object().unwrap().clone());
            assert_eq!(code(read(&root, "notes.txt", request)), "INVALID_ARGUMENT");
        }
    }

    #[test]
    fn read_rejects_ranges_that_are_not_non_negative_integers_before_touching_the_file() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let file = root.join("range.bin");
        fs::write(&file, b"0123456789").unwrap();
        // The three shapes the integer contract forbids: negative offset,
        // negative length, and a non-integer in either position.
        for (params, detail) in [
            (json!({"offset": -1}), "negative offset"),
            (json!({"length": -1}), "negative length"),
            (
                json!({"offset": -1, "length": 4}),
                "negative offset with length",
            ),
            (json!({"offset": 1.5}), "fractional offset"),
            (json!({"length": 2.5}), "fractional length"),
            (json!({"offset": "1"}), "offset as a string"),
            (json!({"offset": null}), "offset as null"),
            (json!({"length": true}), "length as a boolean"),
            (
                json!({"offset": 9_007_199_254_740_992_u64}),
                "offset past 2^53-1",
            ),
            (
                json!({"length": 9_007_199_254_740_992_u64}),
                "length past 2^53-1",
            ),
        ] {
            let fault = read(&root, "range.bin", params.clone())
                .err()
                .unwrap_or_else(|| panic!("{detail} must be refused"));
            assert_eq!(fault.error.code, "INVALID_ARGUMENT", "{detail}");
            assert!(fault.rejected, "{detail} is refused before execution");
        }
        // A file that does not exist with a bad range is still a bad range:
        // the range is validated before the path is resolved.
        assert_eq!(
            code(read(&root, "missing.bin", json!({"offset": -1}))),
            "INVALID_ARGUMENT"
        );
    }

    #[test]
    fn read_answers_empty_files_and_ranges_at_or_past_eof_without_allocating() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        fs::write(root.join("empty"), b"").unwrap();
        fs::write(root.join("ten"), b"0123456789").unwrap();
        let empty = ok(read(&root, "empty", json!({})));
        assert_eq!(empty["size"], 0);
        assert_eq!(empty["byte_length"], 0);
        assert_eq!(empty["next_offset"], 0);
        assert_eq!(empty["eof"], true);
        assert_eq!(empty["data_b64"], "");
        // Zero length is a legal range: the size is still reported.
        let zero = ok(read(&root, "ten", json!({"length": 0})));
        assert_eq!(zero["size"], 10);
        assert_eq!(zero["byte_length"], 0);
        assert_eq!(zero["next_offset"], 0);
        assert_eq!(zero["eof"], false);
        // Exactly at EOF and far past it both return no bytes and the true size.
        for offset in [10, 99, 1_000_000] {
            let past = ok(read(&root, "ten", json!({"offset": offset})));
            assert_eq!(past["size"], 10, "offset {offset}");
            assert_eq!(past["byte_length"], 0, "offset {offset}");
            assert_eq!(past["next_offset"], offset, "offset {offset}");
            assert_eq!(past["eof"], true, "offset {offset}");
        }
        // A length that runs past EOF is clipped to the file, not an error.
        let clipped = ok(read(&root, "ten", json!({"offset": 8, "length": 64})));
        assert_eq!(clipped["byte_length"], 2);
        assert_eq!(clipped["next_offset"], 10);
        assert_eq!(clipped["eof"], true);
        assert_eq!(clipped["data_b64"], "ODk=");
    }

    #[test]
    fn read_refuses_a_directory_with_not_a_file_and_a_missing_path_with_path_not_found() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        fs::create_dir(root.join("folder")).unwrap();
        let directory = read(&root, "folder", json!({})).unwrap_err();
        assert_eq!(directory.error.code, "NOT_A_FILE");
        assert!(
            !directory.rejected,
            "the path was resolved before the refusal"
        );
        let missing = read(&root, "missing", json!({})).unwrap_err();
        assert_eq!(missing.error.code, "PATH_NOT_FOUND");
        // A relative root is refused before any path is resolved.
        assert_eq!(
            code(read(Path::new("relative"), "folder", json!({}))),
            "INVALID_ARGUMENT"
        );
        assert_eq!(code(read(&root, "", json!({}))), "INVALID_ARGUMENT");
    }

    #[test]
    fn read_bounds_a_single_response_to_the_declared_file_limit() {
        const LIMIT: u64 = 16 * 1024 * 1024;
        assert_eq!(
            MAX_FILE_BYTES as u64, LIMIT,
            "the declaration, not the constant"
        );
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        // A sparse file: LIMIT + 1 bytes of size, a few bytes of disk.
        let large = root.join("sparse.bin");
        let file = fs::File::create(&large).unwrap();
        file.set_len(LIMIT + 1).unwrap();
        drop(file);
        assert!(fs::metadata(&large).unwrap().len() == LIMIT + 1);
        // Asking for more than the limit yields exactly the limit.
        let capped = ok(read(
            &root,
            "sparse.bin",
            json!({"offset": 0, "length": LIMIT + 10}),
        ));
        assert_eq!(capped["size"], LIMIT + 1);
        assert_eq!(capped["byte_length"], LIMIT);
        assert_eq!(capped["next_offset"], LIMIT);
        assert_eq!(capped["eof"], false);
        assert_eq!(
            STANDARD
                .decode(capped["data_b64"].as_str().unwrap())
                .unwrap()
                .len() as u64,
            LIMIT
        );
        // The last byte is readable on its own.
        let last = ok(read(
            &root,
            "sparse.bin",
            json!({"offset": LIMIT, "length": 64}),
        ));
        assert_eq!(last["byte_length"], 1);
        assert_eq!(last["next_offset"], LIMIT + 1);
        assert_eq!(last["eof"], true);
        assert_eq!(last["data_b64"], "AA==");
    }
}
