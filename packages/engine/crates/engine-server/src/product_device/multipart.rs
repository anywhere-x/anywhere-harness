//! DO-07 bounded upload parsing. Only complete MIME boundary lines delimit raw file bytes.

use http_body_util::BodyExt;
use hyper::{
    Request,
    body::{Bytes, Incoming},
    header,
};
use tokio::time::{Instant, timeout};

use super::{ApiError, BODY_TIMEOUT, request::WRITE_MAX};

const OVERHEAD_MAX: usize = 1024 * 1024;
const BODY_LIMIT: usize = WRITE_MAX + OVERHEAD_MAX;
/// Extra bytes read after [`BODY_LIMIT`] so the sender can finish this HTTP
/// message and read `PAYLOAD_TOO_LARGE`. Closing while those bytes are still
/// unread makes the kernel reset the connection (DO-07).
const DRAIN_MAX: usize = 64 * 1024 * 1024;

pub(super) async fn receive(request: Request<Incoming>) -> Result<(Bytes, Bytes), ApiError> {
    let boundary = boundary(super::content_type(request.headers())?)?.to_owned();
    let mut incoming = request.into_body();
    let deadline = Instant::now() + BODY_TIMEOUT;
    let mut kept = Vec::new();
    let mut seen = 0usize;
    loop {
        let allowance = deadline.saturating_duration_since(Instant::now());
        if allowance.is_zero() {
            return Err(ApiError::invalid());
        }
        let frame = timeout(allowance, incoming.frame())
            .await
            .map_err(|_| ApiError::invalid())?
            .transpose()
            .map_err(|_| ApiError::invalid())?;
        let Some(frame) = frame else { break };
        let Ok(data) = frame.into_data() else { continue };
        let next = seen.saturating_add(data.len());
        if next > BODY_LIMIT.saturating_add(DRAIN_MAX) {
            return Err(ApiError::too_large());
        }
        if next > BODY_LIMIT {
            kept = Vec::new();
        } else {
            kept.extend_from_slice(&data);
        }
        seen = next;
    }
    if seen > BODY_LIMIT {
        return Err(ApiError::too_large());
    }
    parts(Bytes::from(kept), &boundary)
}

pub(super) fn is_json(headers: &hyper::HeaderMap) -> bool {
    super::content_type(headers).is_ok_and(|value| {
        value.split(';').next().is_some_and(|media_type| {
            media_type.trim().eq_ignore_ascii_case("application/json")
        })
    })
}

fn boundary(header_value: &str) -> Result<&str, ApiError> {
    let value = parameter(header_value, "multipart/form-data", "boundary")?;
    if (1..=70).contains(&value.len())
        && !value.ends_with(' ')
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"'()+_,-./:=? ".contains(&b))
    {
        Ok(value)
    } else {
        Err(ApiError::invalid())
    }
}

fn parts(body: Bytes, boundary: &str) -> Result<(Bytes, Bytes), ApiError> {
    if body.len() > WRITE_MAX + OVERHEAD_MAX {
        return Err(ApiError::too_large());
    }
    let opening = format!("--{boundary}\r\n");
    let delimiter = format!("\r\n--{boundary}");
    if !body.starts_with(opening.as_bytes()) {
        return Err(ApiError::invalid());
    }
    let mut at = opening.len();
    let mut meta = None;
    let mut content = None;
    for index in 0..2 {
        let header_len = find(&body[at..], b"\r\n\r\n").ok_or_else(ApiError::invalid)?;
        if header_len > OVERHEAD_MAX {
            return Err(ApiError::too_large());
        }
        let name = part_name(&body[at..at + header_len])?;
        let start = at + header_len + 4;
        let (length, close) =
            delimiter_line(&body[start..], delimiter.as_bytes()).ok_or_else(ApiError::invalid)?;
        let data = body.slice(start..start + length);
        match name {
            "meta" if meta.is_none() => meta = Some(data),
            "content" if content.is_none() => content = Some(data),
            _ => return Err(ApiError::invalid()),
        }
        if close != (index == 1) {
            return Err(ApiError::invalid());
        }
        at = start + length + delimiter.len() + 2;
    }
    if !matches!(&body[at..], b"" | b"\r\n") {
        return Err(ApiError::invalid());
    }
    let meta = meta.ok_or_else(ApiError::invalid)?;
    let content = content.ok_or_else(ApiError::invalid)?;
    if content.len() > WRITE_MAX || body.len() - content.len() > OVERHEAD_MAX {
        return Err(ApiError::too_large());
    }
    Ok((meta, content))
}

fn delimiter_line(bytes: &[u8], delimiter: &[u8]) -> Option<(usize, bool)> {
    let mut offset = 0;
    while let Some(found) = find(&bytes[offset..], delimiter) {
        let at = offset + found;
        let rest = &bytes[at + delimiter.len()..];
        if rest.starts_with(b"\r\n") {
            return Some((at, false));
        }
        if rest == b"--" || rest.starts_with(b"--\r\n") {
            return Some((at, true));
        }
        offset = at + 1;
    }
    None
}

fn find(bytes: &[u8], pattern: &[u8]) -> Option<usize> {
    bytes.iter().enumerate().find_map(|(index, &byte)| {
        (byte == pattern[0] && bytes[index..].starts_with(pattern)).then_some(index)
    })
}

fn part_name(bytes: &[u8]) -> Result<&str, ApiError> {
    let header_text = std::str::from_utf8(bytes).map_err(|_| ApiError::invalid())?;
    let mut disposition = None;
    for line in header_text.split("\r\n") {
        let (key, value) = line.split_once(':').ok_or_else(ApiError::invalid)?;
        if key.eq_ignore_ascii_case(header::CONTENT_DISPOSITION.as_str())
            && disposition.replace(value.trim()).is_some()
        {
            return Err(ApiError::invalid());
        }
    }
    parameter(
        disposition.ok_or_else(ApiError::invalid)?,
        "form-data",
        "name",
    )
}

/// Split only at parameter boundaries. A filename may contain semicolons or escaped quotes.
fn parameter<'a>(header: &'a str, kind: &str, name: &str) -> Result<&'a str, ApiError> {
    let (media_type, parameters) = header.split_once(';').ok_or_else(ApiError::invalid)?;
    if !media_type.trim().eq_ignore_ascii_case(kind) {
        return Err(ApiError::invalid());
    }
    let mut quoted = false;
    let mut escaped = false;
    let mut start = 0;
    let mut result = None;
    for (index, byte) in parameters.bytes().chain(std::iter::once(b';')).enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        match byte {
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b';' if !quoted => {
                let (key, raw) = parameters[start..index]
                    .trim()
                    .split_once('=')
                    .ok_or_else(ApiError::invalid)?;
                if key.trim().eq_ignore_ascii_case(name) {
                    let raw = raw.trim();
                    let value = if let Some(quoted) = raw.strip_prefix('"') {
                        quoted.strip_suffix('"').ok_or_else(ApiError::invalid)?
                    } else {
                        raw
                    };
                    if value.is_empty()
                        || value.contains(['"', '\\', '\r', '\n'])
                        || result.replace(value).is_some()
                    {
                        return Err(ApiError::invalid());
                    }
                }
                start = index + 1;
            }
            _ => {}
        }
    }
    if quoted || escaped {
        return Err(ApiError::invalid());
    }
    result.ok_or_else(ApiError::invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_preserves_binary_ranges_and_delimiter_like_content() {
        let raw = b"\0\xff--fixture\r\n--fixture-not-a-delimiter\r\n--fixture--not-the-end\r\n";
        let mut bytes = b"--fixture\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{}\r\n--fixture\r\nContent-Disposition: form-data; name=\"content\"; filename=\"file;name=ignored\"\r\nContent-Type: application/octet-stream\r\n\r\n".to_vec();
        bytes.extend_from_slice(raw);
        bytes.extend_from_slice(b"\r\n--fixture--\r\n");
        let (meta, content) = parts(
            Bytes::from(bytes),
            boundary("multipart/form-data; boundary=\"fixture\"").unwrap(),
        )
        .unwrap();
        assert_eq!(meta, b"{}".as_slice());
        assert_eq!(content, raw.as_slice());
    }

    #[test]
    fn upload_requires_exactly_two_unique_parts_and_a_complete_close() {
        let prefix =
            "--fixture\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{}\r\n--fixture\r\n";
        for (name, end) in [
            ("meta", "--\r\n"),
            ("other", "--\r\n"),
            ("content", "-"),
            ("content", "--\r\ntrailing\r\n--fixture--\r\n"),
        ] {
            let bytes = format!(
                "{prefix}Content-Disposition: form-data; name=\"{name}\"\r\n\r\n\r\n--fixture{end}"
            );
            assert!(parts(Bytes::from(bytes), "fixture").is_err());
        }
        assert!(boundary("multipart/form-data; boundary=x; boundary=y").is_err());
    }
}
