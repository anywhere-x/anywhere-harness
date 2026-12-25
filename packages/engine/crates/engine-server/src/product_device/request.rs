//! DO-01 / DO-05..DO-11 typed ingress shared by JSON and upload metadata.

use std::{collections::BTreeMap, fmt};

use hyper::body::Bytes;
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value, json, value::RawValue};

use crate::secrets::SecretCodec;

use super::{ApiError, Operation};

pub(super) const READ_MAX: u64 = 16 * 1024 * 1024;
pub(super) const WRITE_MAX: usize = 50 * 1024 * 1024;
pub(super) const EXEC_OUTPUT_MAX: usize = 1024 * 1024;
pub(super) const SAFE_INTEGER: u64 = (1 << 53) - 1;
const MAX_BATCH: usize = 200;
const EXEC_DEFAULT_TIMEOUT: u64 = 30_000;
const EXEC_MAX_TIMEOUT: u64 = 600_000;

pub(super) struct Input {
    pub(super) context: String,
    pub(super) target: Target,
    pub(super) args: Arguments,
}

pub(super) struct Target {
    pub(super) reference: String,
    pub(super) root: String,
    pub(super) local: bool,
    pub(super) device: Map<String, Value>,
}

pub(super) enum Arguments {
    Probe { only: bool },
    List { paths: Vec<String> },
    Stat { paths: Vec<String>, with_hash: bool },
    Read { path: String, offset: u64, length: u64 },
    Write { path: String, request_id: String, content: Bytes, create_new: bool },
    Mkdir { path: String, request_id: String },
    Delete { path: String, request_id: String },
    Move { from: String, to: String, overwrite: bool, request_id: String },
    Exec { command: String, cwd: String, timeout_ms: u64, policy: Value, request_id: String },
}

impl Arguments {
    pub(super) fn audit_fields(&self) -> Option<(&str, &str)> {
        match self {
            Self::Write { path, request_id, .. }
            | Self::Mkdir { path, request_id }
            | Self::Delete { path, request_id } => Some((path, request_id)),
            Self::Move { from, request_id, .. } => Some((from, request_id)),
            Self::Exec { cwd, request_id, .. } => Some((cwd, request_id)),
            _ => None,
        }
    }
}

impl Input {
    pub(super) fn decode(
        operation: Operation,
        metadata: &[u8],
        content: Option<Bytes>,
        generated_request_id: Option<String>,
        secrets: &SecretCodec,
    ) -> Result<Self, ApiError> {
        let mut fields: Fields = serde_json::from_slice(metadata).map_err(|_| ApiError::invalid())?;
        let context: String = fields.required("authorization_context_id")?;
        if !identifier(&context) {
            return Err(ApiError::invalid());
        }
        let mut workspace: Fields = fields.take("workspace")?.ok_or_else(ApiError::missing_device)?;
        let workspace_id: String = workspace.required("id")?;
        let workspace_path: String = workspace.required("path")?;
        if !identifier(&workspace_id) || !path(&workspace_path) || workspace_path.trim().is_empty() {
            return Err(ApiError::invalid());
        }
        let mut device: Fields = workspace.take("device")?.ok_or_else(ApiError::missing_device)?;
        workspace.done()?;
        let kind: Option<String> = device.take("type")?;
        let local = match kind.as_deref() {
            Some("local") => true,
            Some("ws" | "http") => false,
            _ => return Err(ApiError::missing_device()),
        };
        let kind = kind.expect("recognized Device type");
        let reference: String = device.take::<String>("id")?
            .filter(|id| identifier(id))
            .ok_or_else(ApiError::missing_device)?;
        let root: String = device.required("root")?;
        if !path(&root) {
            return Err(ApiError::invalid());
        }
        let mut declaration = Map::from_iter([
            ("type".into(), json!(kind)), ("id".into(), json!(reference)), ("root".into(), json!(root)),
        ]);
        if !local {
            let token: Fields = device.required("token")?;
            let mut token = token;
            let envelope: String = token.required("$enc")?;
            token.done()?;
            if envelope.is_empty() {
                return Err(ApiError::invalid());
            }
            declaration.insert("token".into(), json!({"$enc":envelope}));
        }
        match kind.as_str() {
            "http" => {
                let url: String = device.required("base_url")?;
                if url.trim().is_empty() {
                    return Err(ApiError::invalid());
                }
                declaration.insert("base_url".into(), json!(url));
                for name in ["device_id", "tls_ca_pem"] {
                    if let Some(value) = device.take::<String>(name)? {
                        declaration.insert(name.into(), json!(value));
                    }
                }
            }
            "ws" => {
                let endpoint: String = device.required("endpoint")?;
                if !identifier(&endpoint) {
                    return Err(ApiError::invalid());
                }
                declaration.insert("endpoint".into(), json!(endpoint));
            }
            _ => {}
        }
        // This optional request-config field is for conversation scripts only.
        // It must never inject environment variables into a direct command.
        let _ = device.take::<DeviceExecConfig>("exec")?;
        device.done()?;
        let args = decode_args(operation, &mut fields, content, generated_request_id)?;
        fields.done()?;

        // Use the existing CF-17 consumer. Only its sealed output may reach DeviceTools.
        let prepared = secrets.receive_config(&json!({"devices":{"list":[declaration]}}))
            .map_err(|_| ApiError::invalid_token())?;
        let device = prepared["devices"]["list"][0].as_object().cloned().ok_or_else(ApiError::invalid)?;
        Ok(Self { context, target: Target { reference, root, local, device }, args })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeviceExecConfig {
    #[serde(rename = "env")]
    _env: Option<BTreeMap<String, Value>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SandboxPaths {
    writable: Option<Vec<String>>,
    write_denied: Option<Vec<String>>,
    read_denied: Option<Vec<String>>,
}

impl SandboxPaths {
    fn into_value(self) -> Result<Value, ApiError> {
        let mut result = Map::new();
        for (name, paths) in [
            ("writable", self.writable), ("write_denied", self.write_denied), ("read_denied", self.read_denied),
        ] {
            if let Some(paths) = paths {
                if !paths.iter().all(|value| path(value)) {
                    return Err(ApiError::invalid());
                }
                result.insert(name.into(), json!(paths));
            }
        }
        Ok(Value::Object(result))
    }
}

fn decode_args(
    operation: Operation,
    fields: &mut Fields,
    content: Option<Bytes>,
    generated_request_id: Option<String>,
) -> Result<Arguments, ApiError> {
    let arguments = match operation {
        Operation::Probe => Arguments::Probe { only: fields.take("capabilities_only")?.unwrap_or(false) },
        Operation::List => Arguments::List { paths: batch(fields)? },
        Operation::Stat => Arguments::Stat {
            paths: batch(fields)?,
            with_hash: fields.take("with_hash")?.unwrap_or(false),
        },
        Operation::Read => {
            let offset = fields.take("offset")?.unwrap_or(0);
            let length = fields.take("length")?.unwrap_or(READ_MAX);
            if offset > SAFE_INTEGER || length > SAFE_INTEGER {
                return Err(ApiError::invalid());
            }
            // Never ask for an unrepresentable offset even if the requested end is beyond EOF.
            let length = length.min(READ_MAX).min(SAFE_INTEGER - offset);
            Arguments::Read { path: file_path(fields, "path")?, offset, length }
        }
        Operation::Write => {
            let content = content.ok_or_else(ApiError::invalid)?;
            if content.len() > WRITE_MAX {
                return Err(ApiError::too_large());
            }
            Arguments::Write {
                path: file_path(fields, "path")?,
                request_id: request_id(fields)?,
                content,
                create_new: fields.take("create_new")?.unwrap_or(false),
            }
        }
        Operation::Mkdir => Arguments::Mkdir {
            path: file_path(fields, "path")?,
            request_id: generated_request_id.ok_or_else(ApiError::invalid)?,
        },
        Operation::Delete => Arguments::Delete {
            path: file_path(fields, "path")?,
            request_id: generated_request_id.ok_or_else(ApiError::invalid)?,
        },
        Operation::Move => Arguments::Move {
            from: file_path(fields, "from")?,
            to: file_path(fields, "to")?,
            overwrite: fields.take("overwrite")?.unwrap_or(false),
            request_id: request_id(fields)?,
        },
        Operation::Exec => {
            let command: String = fields.required("command")?;
            let cwd: String = fields.take("cwd")?.unwrap_or_default();
            let timeout_ms = fields.take("timeout_ms")?.unwrap_or(EXEC_DEFAULT_TIMEOUT);
            if command.is_empty() || command.contains('\0') || cwd.contains('\0') || !(1..=EXEC_MAX_TIMEOUT).contains(&timeout_ms) {
                return Err(ApiError::invalid());
            }
            let apply: bool = fields.take("apply_sandbox")?.unwrap_or(false);
            let outside: bool = fields.take("outside_sandbox")?.unwrap_or(false);
            let mut policy = json!({"apply_sandbox":apply,"outside_sandbox":outside});
            if let Some(paths) = fields.take::<SandboxPaths>("sandbox_paths")? {
                policy["sandbox_paths"] = paths.into_value()?;
            }
            Arguments::Exec { command, cwd, timeout_ms, policy, request_id: request_id(fields)? }
        }
    };
    Ok(arguments)
}

fn batch(fields: &mut Fields) -> Result<Vec<String>, ApiError> {
    let paths: Vec<String> = fields.required("paths")?;
    if !(1..=MAX_BATCH).contains(&paths.len()) || !paths.iter().all(|value| path(value)) {
        return Err(ApiError::invalid());
    }
    Ok(paths)
}

fn file_path(fields: &mut Fields, name: &str) -> Result<String, ApiError> {
    let value: String = fields.required(name)?;
    path(&value).then_some(value).ok_or_else(ApiError::invalid)
}

fn request_id(fields: &mut Fields) -> Result<String, ApiError> {
    let value: String = fields.required("request_id")?;
    identifier(&value).then_some(value).ok_or_else(ApiError::invalid)
}

fn path(value: &str) -> bool {
    !value.is_empty() && !value.contains('\0')
}

fn identifier(value: &str) -> bool {
    !value.trim().is_empty()
        && value.chars().nth(256).is_none()
        && !value.bytes().any(|b| b < 32 || b == 127)
}

/// Preserve field boundaries so duplicate names cannot create two interpretations
/// of an authorization context, publication option, or Device selection.
struct Fields(BTreeMap<String, Box<RawValue>>);

impl Fields {
    fn take<T: de::DeserializeOwned>(&mut self, key: &str) -> Result<Option<T>, ApiError> {
        self.0.remove(key)
            .map(|raw| serde_json::from_str(raw.get()).map_err(|_| ApiError::invalid()))
            .transpose()
    }

    fn required<T: de::DeserializeOwned>(&mut self, key: &str) -> Result<T, ApiError> {
        self.take(key)?.ok_or_else(ApiError::invalid)
    }

    fn done(self) -> Result<(), ApiError> {
        if self.0.is_empty() { Ok(()) } else { Err(ApiError::invalid()) }
    }
}

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> de::Visitor<'de> for Object {
            type Value = Fields;
            fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt.write_str("an object with unique keys")
            }
            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Fields, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate field"));
                    }
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Object)
    }
}
