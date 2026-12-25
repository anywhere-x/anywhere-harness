use super::{AttemptFailure, ModelProtocol, ResponsesConfig};
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use std::collections::HashSet;

const MAX_HEADERS: usize = 64;
const MAX_HEADER_BYTES: usize = 8192;
const FIXED: &str = "model.extra_headers";
const RULES: &str = "model.response_header_forwarding";
const FORWARDED: &str = "forwarded_headers";

pub(super) fn prepare(
    protocol: ModelProtocol,
    config: &ResponsesConfig,
    forwarded: &[(String, String)],
) -> Result<(HeaderMap, Vec<HeaderName>), AttemptFailure> {
    for (len, field) in [
        (config.extra_headers.len(), FIXED),
        (config.response_header_forwarding.len(), RULES),
        (forwarded.len(), FORWARDED),
    ] {
        if len > MAX_HEADERS {
            return Err(AttemptFailure::invalid_config(field));
        }
    }

    let mut sent = HeaderMap::new();
    sent.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    sent.insert(
        header::ACCEPT,
        HeaderValue::from_static("text/event-stream"),
    );
    if protocol == ModelProtocol::AnthropicMessages {
        sent.insert(
            HeaderName::from_static("anthropic-version"),
            HeaderValue::from_static("2023-06-01"),
        );
    }
    if let Some(key) = config.api_key.as_deref().filter(|key| !key.is_empty()) {
        if protocol == ModelProtocol::AnthropicMessages {
            sent.insert(
                HeaderName::from_static("x-api-key"),
                value(key, "model.api_key")?,
            );
        } else {
            sent.insert(
                header::AUTHORIZATION,
                value(&format!("Bearer {key}"), "model.api_key")?,
            );
        }
    }
    if let Some(session) = config
        .session_id
        .as_deref()
        .filter(|session| !session.is_empty())
    {
        sent.insert(
            HeaderName::from_static("x-session-id"),
            value(session, "session_id")?,
        );
    }
    for (key, raw) in &config.extra_headers {
        let key = name(key, FIXED)?;
        if reserved(&key) || sent.contains_key(&key) {
            return Err(AttemptFailure::invalid_config(FIXED));
        }
        sent.insert(key, value(raw, FIXED)?);
    }

    let mut sources = HashSet::new();
    let mut targets = HashSet::new();
    let mut ordered_sources = Vec::with_capacity(config.response_header_forwarding.len());
    for (from, to) in &config.response_header_forwarding {
        let from = name(from, RULES)?;
        let to = name(to, RULES)?;
        if reserved(&to)
            || sent.contains_key(&to)
            || !sources.insert(from.clone())
            || !targets.insert(to)
        {
            return Err(AttemptFailure::invalid_config(RULES));
        }
        ordered_sources.push(from);
    }
    for (key, raw) in forwarded {
        let key = name(key, FORWARDED)?;
        if !targets.contains(&key) || sent.contains_key(&key) || raw.trim().is_empty() {
            return Err(AttemptFailure::invalid_config(FORWARDED));
        }
        sent.insert(key, value(raw, FORWARDED)?);
    }
    Ok((sent, ordered_sources))
}

pub(super) fn selected(headers: &HeaderMap, sources: &[HeaderName]) -> Vec<(String, String)> {
    sources
        .iter()
        .filter_map(|source| {
            let all = headers.get_all(source);
            let mut values = all.iter();
            let value = std::str::from_utf8(values.next()?.as_bytes()).ok()?;
            if values.next().is_some() || value.trim().is_empty() || !valid_value(value) {
                return None;
            }
            Some((source.as_str().to_owned(), value.to_owned()))
        })
        .collect()
}

fn name(raw: &str, field: &'static str) -> Result<HeaderName, AttemptFailure> {
    HeaderName::from_bytes(raw.as_bytes()).map_err(|_| AttemptFailure::invalid_config(field))
}

fn value(raw: &str, field: &'static str) -> Result<HeaderValue, AttemptFailure> {
    if !valid_value(raw) {
        return Err(AttemptFailure::invalid_config(field));
    }
    let mut value =
        HeaderValue::from_str(raw).map_err(|_| AttemptFailure::invalid_config(field))?;
    value.set_sensitive(true);
    Ok(value)
}

fn valid_value(raw: &str) -> bool {
    raw.len() <= MAX_HEADER_BYTES && !raw.chars().any(char::is_control)
}

fn reserved(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "content-type"
            | "accept"
            | "authorization"
            | "x-api-key"
            | "anthropic-version"
            | "x-session-id"
            | "host"
            | "content-length"
            | "connection"
            | "transfer-encoding"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "proxy-connection"
            | "keep-alive"
            | "te"
            | "trailer"
            | "upgrade"
            | "forwarded"
            | "x-forwarded-for"
            | "x-forwarded-host"
            | "x-forwarded-port"
            | "x-forwarded-proto"
    )
}
