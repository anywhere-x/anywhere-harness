use serde_json::Value;
#[cfg(test)]
use subtle::ConstantTimeEq;

use super::{
    CONFIG_FIELD, ConfigSecretError, ENC, INVALID_TRANSPORT, SECRET, SecretCodec, transport,
};

const MAX_DEPTH: usize = 128;
const ENV_FIELD: &str = "devices.list[].exec.env";
const ENV_PATH: &[&str] = &["devices", "list", "exec", "env"];

#[derive(Clone, Copy)]
pub(super) enum Source {
    Wire,
    /// Only `SecretCodec::reuse_sealed_values` walks with this source.
    #[cfg(test)]
    Received,
}

pub(super) fn walk<'a>(
    codec: &SecretCodec,
    source: Source,
    value: &'a Value,
    reference: Option<&Value>,
    path: &mut Vec<&'a str>,
    depth: usize,
) -> Result<Value, ConfigSecretError> {
    let required = required_field(path);
    let is_env = path.starts_with(ENV_PATH);
    let field = required.unwrap_or(if is_env { ENV_FIELD } else { CONFIG_FIELD });
    let error = |reason| ConfigSecretError::new(field, reason);
    if depth > MAX_DEPTH {
        return Err(error("configuration tree exceeds depth limit"));
    }
    if let Some(object) = value.as_object() {
        let enc = object.get(ENC);
        let secret = object.contains_key(SECRET);
        if enc.is_some() || secret {
            if path.as_slice() == ENV_PATH {
                return Err(error(
                    "execution environment contains a reserved variable name",
                ));
            }
            if object.len() != 1 {
                return Err(error("invalid secret envelope shape"));
            }
            return match source {
                Source::Wire if secret => {
                    Err(error("engine-side sealed envelopes cannot be submitted"))
                }
                Source::Wire => {
                    let encoded = enc
                        .and_then(Value::as_str)
                        .ok_or(error(INVALID_TRANSPORT))?;
                    let ring = codec.ring(field)?;
                    let plaintext = transport::open(&codec.transport, encoded)
                        .map_err(|_| error(INVALID_TRANSPORT))?;
                    let plaintext =
                        std::str::from_utf8(&plaintext).map_err(|_| error(INVALID_TRANSPORT))?;
                    if nested_envelope(plaintext) {
                        return Err(error("nested secret envelope in decrypted value"));
                    }
                    validate_plaintext(plaintext, required.is_some(), is_env).map_err(error)?;
                    ring.seal_string(plaintext).map_err(error)
                }
                #[cfg(test)]
                Source::Received if !secret => {
                    Err(error("unexpected transport envelope in received config"))
                }
                #[cfg(test)]
                Source::Received => {
                    let current = codec.open_scoped_string(field, value)?;
                    validate_plaintext(&current, required.is_some(), is_env).map_err(error)?;
                    Ok(match reference {
                        Some(old) if old == value => old.clone(),
                        Some(old)
                            if codec.open_scoped_string(field, old).is_ok_and(|previous| {
                                bool::from(current.as_bytes().ct_eq(previous.as_bytes()))
                            }) =>
                        {
                            old.clone()
                        }
                        _ => value.clone(),
                    })
                }
            };
        }
    }
    if required.is_some() {
        return Err(error(
            "secret at closed-list position must be sent in a transport envelope",
        ));
    }
    match value {
        Value::Object(object) => {
            let mut out = serde_json::Map::new();
            for (key, child) in object {
                path.push(key);
                let old_child = reference
                    .and_then(Value::as_object)
                    .and_then(|old| old.get(key));
                let new_child = walk(codec, source, child, old_child, path, depth + 1);
                path.pop();
                out.insert(key.clone(), new_child?);
            }
            Ok(Value::Object(out))
        }
        Value::Array(values) => values
            .iter()
            .enumerate()
            .map(|(index, child)| {
                let old_child = reference
                    .and_then(Value::as_array)
                    .and_then(|old| old.get(index));
                walk(codec, source, child, old_child, path, depth + 1)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        _ => Ok(value.clone()),
    }
}

fn required_field(path: &[&str]) -> Option<&'static str> {
    // Keep these structural paths aligned with the configuration-secrets contract.
    // Traversing an array leaves the path unchanged. An object key with a dot
    // (such as hook timing `tool.ended`) is a single segment.
    Some(match path {
        ["model", "api_key"] => "model.api_key",
        ["models", "api_key"] => "models[].api_key",
        ["subagents", "model", "api_key"] => "subagents[].model.api_key",
        ["permission", "reviewer", "model", "api_key"] => "permission.reviewer.model.api_key",
        ["devices", "list", "token"] => "devices.list[].token",
        ["hooks", "headers", name]
            if ["Authorization", "Cookie", "Proxy-Authorization"]
                .iter()
                .any(|credential| name.eq_ignore_ascii_case(credential)) =>
        {
            "hooks[].headers"
        }
        _ => return None,
    })
}

fn validate_plaintext(plaintext: &str, required: bool, is_env: bool) -> Result<(), &'static str> {
    if required && plaintext.is_empty() {
        return Err("transport envelope at closed-list position must open to a non-empty string");
    }
    if is_env && plaintext.contains('\0') {
        return Err("encrypted execution environment value must not contain NUL");
    }
    Ok(())
}

// AH2 carries a literal UTF-8 string. Do not deserialize it into another config
// tree or allocate a plaintext copy. For JSON-looking plaintext, reject reserved
// member names at any depth, including equivalent JSON Unicode escapes.
fn nested_envelope(plaintext: &str) -> bool {
    let bytes = plaintext.trim_ascii_start().as_bytes();
    if !matches!(bytes.first(), Some(b'{' | b'[')) {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'"' {
            index += 1;
            continue;
        }
        index += 1;
        let start = index;
        while index < bytes.len() && bytes[index] != b'"' {
            index += if bytes[index] == b'\\' { 2 } else { 1 };
        }
        if index >= bytes.len() {
            break;
        }
        let token = &bytes[start..index];
        index += 1;
        if (json_key_is(token, ENC.as_bytes()) || json_key_is(token, SECRET.as_bytes()))
            && bytes[index..].trim_ascii_start().first() == Some(&b':')
        {
            return true;
        }
    }
    false
}

fn json_key_is(mut token: &[u8], key: &[u8]) -> bool {
    for &expected in key {
        if let Some(rest) = token.strip_prefix(b"\\u") {
            let Some(escaped) = rest.get(..4) else {
                return false;
            };
            let number = escaped.iter().try_fold(0_u16, |number, byte| {
                (*byte as char)
                    .to_digit(16)
                    .map(|digit| (number << 4) | digit as u16)
            });
            if number != Some(u16::from(expected)) {
                return false;
            }
            token = &rest[4..];
        } else if token.first() == Some(&expected) {
            token = &token[1..];
        } else {
            return false;
        }
    }
    token.is_empty()
}
