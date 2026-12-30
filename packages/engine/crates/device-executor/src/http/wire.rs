use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value, value::RawValue};

use std::sync::LazyLock;

use super::credentials::Authorization;
use crate::{fingerprint::Projection, local_ipc::PROTOCOL_VERSION, strict_json};

pub(super) const BAD_REQUEST: ParseError =
    ParseError("INVALID_ARGUMENT", "Invalid Device request");
const OPERATIONS: &str =
    include_str!("../../../../../device-protocol/contracts/device-operations.schema.json");
/// What a peer below this protocol is told. The number is read from the contract's manifest like every
/// other use of it, so the sentence cannot name a version this build no longer speaks: it was once written
/// as a literal "protocol 1", and stayed that way after the contract moved to 2.
static TOO_OLD_DETAIL: LazyLock<String> =
    LazyLock::new(|| format!("Device protocol {PROTOCOL_VERSION} is required"));

#[derive(Clone, Copy, Debug)]
pub(super) struct ParseError(pub(super) &'static str, pub(super) &'static str);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Envelope {
    protocol_version: u32,
    pub(super) device_id: String,
    #[serde(default, deserialize_with = "present")]
    pub(super) runtime_instance_id: Option<String>,
    pub(super) request_id: String,
    pub(super) operation: String,
    pub(super) authorization: Authorization,
    #[serde(default, deserialize_with = "present")]
    pub(super) admission_clock_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub(super) admission_sample_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub(super) admission_deadline_at: Option<String>,
    // Schema::parse installs the already decoded params without a Value round trip.
    #[serde(skip)]
    pub(super) params: Map<String, Value>,
}

pub(super) struct Schema {
    pub(super) operations: Vec<String>,
    pub(super) file_mutation_grants: Vec<String>,
}

impl Schema {
    pub(super) fn load() -> Option<Self> {
        let schema: Value = serde_json::from_str(OPERATIONS).ok()?;
        let vocabulary = schema.pointer("/$defs/operation/enum")?.as_array()?;
        let grants = schema.pointer("/$defs/file_mutation_grant/enum")?.as_array()?;
        Some(Self {
            file_mutation_grants: grants.iter().map(|item| item.as_str().map(str::to_owned)).collect::<Option<_>>()?,
            operations: vocabulary
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect::<Option<_>>()?,
        })
    }

    pub(super) fn knows_grant(&self, operation: &str) -> bool {
        self.operations.iter().chain(&self.file_mutation_grants).any(|name| name == operation)
    }

    pub(super) fn parse(&self, bytes: &[u8]) -> Result<Envelope, ParseError> {
        let raw: &RawValue = serde_json::from_slice(bytes).map_err(|_| BAD_REQUEST)?;
        let Value::Object(mut object) =
            strict_json::decode(raw, strict_json::Numbers::Device).map_err(|_| BAD_REQUEST)?
        else {
            return Err(BAD_REQUEST);
        };
        match object.get("protocol_version").and_then(Value::as_u64) {
            Some(value) if value == u64::from(PROTOCOL_VERSION) => (),
            Some(value) if value < u64::from(PROTOCOL_VERSION) => {
                return Err(ParseError(
                    "DEVICE_PROTOCOL_TOO_OLD",
                    TOO_OLD_DETAIL.as_str(),
                ));
            }
            Some(_) => {
                return Err(ParseError(
                    "DEVICE_PROTOCOL_INCOMPATIBLE",
                    "Device protocol is incompatible",
                ));
            }
            None => return Err(BAD_REQUEST),
        }
        let Some(Value::Object(params)) = object.remove("params") else {
            return Err(BAD_REQUEST);
        };
        let request = Envelope {
            params,
            ..serde_json::from_value(Value::Object(object)).map_err(|_| BAD_REQUEST)?
        };
        if !self.operations.contains(&request.operation)
            || !id(&request.device_id)
            || !id(&request.request_id)
            || request
                .runtime_instance_id
                .as_ref()
                .is_some_and(|value| !id(value))
            || !request.authorization.is_valid()
        {
            return Err(BAD_REQUEST);
        }
        match (
            &request.admission_clock_id,
            &request.admission_sample_id,
            &request.admission_deadline_at,
        ) {
            (None, None, None) if request.operation == "capabilities" => (),
            (Some(clock), Some(sample), Some(deadline))
                if id(clock) && id(sample) && super::clock::parse_time(deadline).is_some() => {}
            _ => return Err(BAD_REQUEST),
        }
        if request.operation != "capabilities" && request.runtime_instance_id.is_none() {
            return Err(BAD_REQUEST);
        }
        if !valid_params(&request.operation, &request.params) {
            return Err(BAD_REQUEST);
        }
        Ok(request)
    }
}

impl Envelope {
    /// Plain capability reads never start a sandbox probe.
    pub(super) fn probes_sandbox(&self) -> bool {
        self.operation == "capabilities" && self.params.get("probe_sandbox") == Some(&Value::Bool(true))
    }

    /// The DV-29 fingerprint of this original validated request. The ten-key
    /// projection and the RFC 8785 + SHA-256 digest live in
    /// [`crate::fingerprint`] so the private Local binding computes the same
    /// value from the same original request.
    pub(super) fn fingerprint(&self) -> Result<String, ParseError> {
        Projection {
            protocol_version: self.protocol_version,
            device_id: Some(&self.device_id),
            runtime_instance_id: self.runtime_instance_id.as_deref(),
            request_id: &self.request_id,
            operation: &self.operation,
            params: &self.params,
            admission_clock_id: self.admission_clock_id.as_deref(),
            admission_sample_id: self.admission_sample_id.as_deref(),
            admission_deadline_at: self.admission_deadline_at.as_deref(),
            auth_identity: self.authorization.context_projection(),
        }
        .digest()
        .map_err(|_| BAD_REQUEST)
    }

    pub(super) fn is_mcp_tool_call(&self) -> bool {
        self.operation == "mcp.send"
            && self.params.get("message").and_then(|value| value.get("method"))
                .and_then(Value::as_str) == Some("tools/call")
    }

    pub(super) fn file_mutation(&self) -> Option<crate::local_ipc::mutation::ExecFileMutation> {
        if self.operation == "exec" && self.params.contains_key("file_mutation") {
            return serde_json::from_value(Value::Object(self.params.clone())).ok();
        }
        None
    }

    pub(super) fn dispatch_params(&self) -> Result<Box<RawValue>, ParseError> {
        // The envelope was authenticated and paired before dispatch. Check
        // the original binding here, then pass only the Runtime to execution.
        if matches!(self.operation.as_str(), "terminal.status" | "process.status" | "process.wait" | "process.terminate") {
            match (self.params.get("original_device_id"), self.params.get("original_runtime_instance_id")) {
                (None, None) => (),
                (Some(Value::String(stable)), Some(Value::String(runtime))) if id(stable) && id(runtime) => {
                    if stable != &self.device_id {
                        let code = if self.operation == "terminal.status" { "RUNTIME_INSTANCE_MISMATCH" } else { "PERMISSION_DENIED" };
                        return Err(ParseError(code, "Original resource belongs to another Device"));
                    }
                    let mut params = self.params.clone();
                    params.remove("original_device_id");
                    return serde_json::value::to_raw_value(&params).map_err(|_| BAD_REQUEST);
                }
                _ => return Err(BAD_REQUEST),
            }
        }
        serde_json::value::to_raw_value(&self.params).map_err(|_| BAD_REQUEST)
    }
}

// The HTTP slice only dispatches these parameter shapes. Operations with no
// installed handler are rejected at the capability gate before filesystem I/O.
fn valid_params(operation: &str, params: &Map<String, Value>) -> bool {
    const PATHS: &[&str] = &["root", "path"];
    let only = |keys: &[&str]| params.keys().all(|key| keys.contains(&key.as_str()));
    let path = |key: &str| {
        params
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(valid_path)
    };
    let optional = |key: &str, validate: fn(&Value) -> bool| params.get(key).is_none_or(validate);
    let root = || {
        path("root")
            && params["root"]
                .as_str()
                .is_some_and(|path| std::path::Path::new(path).is_absolute())
    };
    let with_path = || root() && path("path");
    // `asset.unpack` names its target `name`: a nonempty string whose shape is
    // checked here and whose safety as a path is the handler's own question.
    let asset_name = || {
        params
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|name| !name.is_empty())
    };
    // An `append_id` is an id: nonempty, at most 256 characters, no control byte.
    let append_id = || params.get("append_id").and_then(Value::as_str).is_some_and(id);
    match operation {
        "exec" if params.contains_key("file_mutation") => {
            root() && serde_json::from_value::<crate::local_ipc::mutation::ExecFileMutation>(
                Value::Object(params.clone()),
            ).is_ok()
        }
        "capabilities" => only(&["probe_sandbox"]) && optional("probe_sandbox", Value::is_boolean),
        "file.list" => {
            only(PATHS) && with_path()
        }
        // One generic directory archive (DV-14). A `format` member belongs to
        // no version of these two operations and is refused as unknown.
        // With `mode` the two are the segmented forms of DV-52: `asset.pack`
        // packs once into a snapshot, reads ranges off it and releases it by
        // `abort`; `asset.unpack` receives a package by chunked append. Each
        // mode is its own complete parameter shape in the contract, so the
        // gate admits exactly the keys that shape lists and no other.
        "asset.pack" => match params.get("mode").and_then(Value::as_str) {
            None => only(&["root", "path"]) && with_path(),
            Some("begin") => only(&["root", "path", "mode"]) && with_path(),
            Some("read") => {
                only(&["root", "path", "mode", "append_id", "offset", "length"])
                    && with_path()
                    && id(params["append_id"].as_str().unwrap_or(""))
                    && params.get("offset").is_some_and(safe_offset)
                    && optional("length", safe_offset)
            }
            Some("abort") => {
                only(&["root", "path", "mode", "append_id"]) && with_path() && append_id()
            }
            Some(_) => false,
        },
        "asset.unpack" => match params.get("mode").and_then(Value::as_str) {
            None => {
                only(&["root", "name", "data_b64"])
                    && root()
                    && asset_name()
                    && params
                        .get("data_b64")
                        .and_then(Value::as_str)
                        .is_some_and(base64_shape)
            }
            Some("begin") => only(&["root", "name", "mode"]) && root() && asset_name(),
            Some("append") => {
                only(&["root", "name", "mode", "append_id", "data_b64"])
                    && root()
                    && asset_name()
                    && append_id()
                    && params
                        .get("data_b64")
                        .and_then(Value::as_str)
                        .is_some_and(base64_shape)
            }
            Some("commit") => {
                only(&["root", "name", "mode", "append_id", "size", "content_hash"])
                    && root()
                    && asset_name()
                    && append_id()
                    && params.get("size").is_some_and(safe_offset)
                    && params.get("content_hash").and_then(Value::as_str).is_some_and(digest)
            }
            Some("abort") => {
                only(&["root", "name", "mode", "append_id"]) && root() && asset_name() && append_id()
            }
            Some(_) => false,
        },
        "search" => {
            only(&["root", "path", "pattern", "include", "max_matches"])
                && with_path()
                && params.get("pattern").is_some_and(Value::is_string)
                && params.get("include").is_some_and(Value::is_string)
                && params
                    .get("max_matches")
                    .and_then(Value::as_u64)
                    .is_some_and(|count| (1..=50_000).contains(&count))
        }
        "glob" => {
            only(&["root", "path", "pattern"])
                && with_path()
                && params.get("pattern").is_some_and(Value::is_string)
        }
        "file.stat" => {
            only(&["root", "path", "with_hash"])
                && with_path()
                && optional("with_hash", Value::is_boolean)
        }
        "file.read" => {
            let anchor = params.get("start_line").or_else(|| params.get("tail_lines"));
            only(&["root", "path", "offset", "length", "with_metadata", "start_line", "tail_lines"])
                && optional("with_metadata", Value::is_boolean)
                && anchor.is_none_or(|n| safe_offset(n) && n != 0
                    && !(params.contains_key("start_line") && params.contains_key("tail_lines"))
                    && params.get("with_metadata") == Some(&Value::Bool(true))
                    && params.get("offset").and_then(Value::as_u64) == Some(0)
                    && params.contains_key("length"))
                && with_path()
                && params.get("offset").is_some_and(safe_offset)
                && optional("length", safe_offset)
        }
        // Without `mode` one complete file; with it one step of a chunked
        // append (DV-52), each mode being its own complete parameter shape.
        "file.write" => match params.get("mode").and_then(Value::as_str) {
            None => {
                only(&["root", "path", "data_b64", "create_new"])
                    && with_path()
                    && params
                        .get("data_b64")
                        .and_then(Value::as_str)
                        .is_some_and(base64_shape)
                    && optional("create_new", Value::is_boolean)
            }
            Some("begin") => only(&["root", "path", "mode"]) && with_path(),
            Some("append") => {
                only(&["root", "path", "mode", "append_id", "data_b64"])
                    && with_path()
                    && append_id()
                    && params
                        .get("data_b64")
                        .and_then(Value::as_str)
                        .is_some_and(base64_shape)
            }
            Some("commit") => {
                only(&["root", "path", "mode", "append_id", "size", "content_hash"])
                    && with_path()
                    && append_id()
                    && params.get("size").is_some_and(safe_offset)
                    && params.get("content_hash").and_then(Value::as_str).is_some_and(digest)
            }
            Some("abort") => only(&["root", "path", "mode", "append_id"]) && with_path() && append_id(),
            Some(_) => false,
        },
        _ => true,
    }
}

fn valid_path(value: &str) -> bool {
    !value.is_empty() && !value.contains('\0')
}

fn safe_offset(value: &Value) -> bool {
    value
        .as_u64()
        .is_some_and(|number| number <= 9_007_199_254_740_991)
}

fn base64_shape(value: &str) -> bool {
    if !value.len().is_multiple_of(4) {
        return false;
    }
    let unpadded = value.trim_end_matches('=');
    value.len() - unpadded.len() <= 2
        && unpadded
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
}

/// Whether `value` is 64 lower-case hex digits: the one shape of every
/// digest on the wire (bearer, CA, artifact, contract, leaf). The one
/// predicate; every module reads a digest through it.
pub(super) fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

pub(super) fn id(value: &str) -> bool {
    !value.is_empty()
        && value.chars().nth(256).is_none()
        && !value.bytes().any(|byte| byte < 32 || byte == 127)
}

pub(super) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn mcp_send(arguments: &str) -> String {
        let protocol_version = PROTOCOL_VERSION;
        format!(
            r#"{{
                "protocol_version":{protocol_version},"device_id":"fixture","runtime_instance_id":"fixture-runtime",
                "request_id":"fixture-call","operation":"mcp.send",
                "admission_clock_id":"fixture-clock","admission_sample_id":"fixture-sample",
                "admission_deadline_at":"2026-01-01T00:00:00Z",
                "authorization":{{"stage":"device_dispatch","transport":"ws",
                    "auth_context":{{"kind":"agent_session","product_id":"fixture-product",
                        "session_id":"fixture-session","agent_id":"main",
                        "product_auth_version":"1","product_key_version":"1"}},
                    "device_auth":{{"scheme":"bearer","credential":"fixture"}}}},
                "params":{{"instance_id":"fixture-mcp","timeout_s":2.5,
                    "message":{{"jsonrpc":"2.0","id":"tool-1","method":"tools/call",
                        "params":{{"name":"fixture","arguments":{arguments}}}}}}}
            }}"#
        )
    }

    // @proves DV-26 DV-28 DV-29
    /// A peer below this protocol is told which version IS required. That sentence was once a literal
    /// "protocol 1" and outlived the contract's move to 2, so a device on protocol 1 was told it needed
    /// protocol 1. The sentence is now built from the constant, and this pins it there: whatever the
    /// contract says, that is the number the peer is told.
    ///
    // @scenario device-capability-gates@3107b2583c1c1814
    /// @proves DV-04
    #[test]
    fn a_peer_below_this_protocol_is_told_the_version_this_build_actually_requires() {
        let schema = Schema::load().unwrap();
        let below = PROTOCOL_VERSION.checked_sub(1).expect("the contract states a version above zero");
        // The same exec request `http_exec_fingerprint_bytes_are_pinned` sends, at one version lower: a
        // request that is whole in every other respect, so the version is the only thing refused for it.
        let refused = schema
            .parse(
                format!(r#"{{"protocol_version":{below},"device_id":"dev-local-1","runtime_instance_id":"runtime-7",
                "request_id":"req-old","operation":"exec",
                "admission_clock_id":"clock-1","admission_sample_id":"sample-1",
                "admission_deadline_at":"2026-05-01T00:00:00Z",
                "authorization":{{"stage":"device_dispatch","transport":"http",
                    "auth_context":{{"kind":"direct_device","authorization_context_id":"ctx-9"}},
                    "device_auth":{{"scheme":"bearer","credential":"fixture"}}}},
                "params":{{"root":"/tmp/device-root","command":"printf ok","cwd":"/tmp/device-root",
                    "timeout_ms":5000,"max_output_bytes":4096,"background_on_budget":true,
                    "policy":{{"sandbox":"none","sandbox_paths":[]}}}}}}"#)
                    .as_bytes(),
            )
            .err()
            .expect("a request below this protocol is refused");
        assert_eq!(refused.0, "DEVICE_PROTOCOL_TOO_OLD");
        let expected = format!("Device protocol {PROTOCOL_VERSION} is required");
        assert_eq!(refused.1, expected);
        // And the sentence never names the version the peer IS on as the one it needs.
        assert_ne!(refused.1, format!("Device protocol {below} is required"));
    }

    #[test]
    fn original_network_binding_is_checked_before_dispatching_runtime_only_params() {
        for op in ["terminal.status", "process.status", "process.wait", "process.terminate"] {
            let mut request = Schema::load().unwrap().parse(mcp_send("{}").as_bytes()).unwrap();
            request.operation = op.into();
            let handle = if op == "terminal.status" { "terminal_id" } else { "process_id" };
            request.params = Map::from_iter([
                (handle.to_owned(), json!("handle")),
                ("original_runtime_instance_id".into(), json!("original-runtime")),
            ]);
            assert_eq!(request.dispatch_params().unwrap_err().0, "INVALID_ARGUMENT");
            request.params.insert("original_device_id".into(), json!("other"));
            let expected = if op == "terminal.status" { "RUNTIME_INSTANCE_MISMATCH" } else { "PERMISSION_DENIED" };
            assert_eq!(request.dispatch_params().unwrap_err().0, expected);
            request.params.insert("original_device_id".into(), json!("fixture"));
            let before = request.fingerprint().unwrap();
            let params: Value = serde_json::from_str(request.dispatch_params().unwrap().get()).unwrap();
            assert_eq!(params, json!({(handle):"handle", "original_runtime_instance_id":"original-runtime"}));
            assert_eq!(request.fingerprint().unwrap(), before);
        }
    }

    /// The digest of one fixed projection, for one protocol version.
    ///
    /// Derived by an implementation independent of this crate (an RFC 8785
    /// canonicalizer and SHA-256 outside Rust) from the projection
    /// `fingerprint::Projection` defines, and cross-checked against the value
    /// this test pinned before the protocol version moved: the same projection
    /// at version 1 digests to `e8b572038301d23c255d6a7b9e355c35db23090478151e9ec3f41ff6b5b35fe7`, the original pin. The protocol version is one of
    /// the projected fields, so each version has its own digest; a move of the
    /// version therefore fails here by name and asks for a new independent
    /// derivation, which is the point of pinning.
    const MCP_FINGERPRINT_AT_VERSION_2: &str =
        "c3c50bfb12ff96086e548c32faec81838e95123c57ae20d90fe2116fdbeab190";

    /// The HTTP fingerprint is the digest of the canonical projection, and the
    /// request is parsed at the protocol version THIS build speaks: the fixture
    /// states the version by reference, never as a literal that can go stale.
    ///
    /// @proves DV-29 TL-09
    #[test]
    fn http_wire_fingerprint_bytes_are_pinned() {
        let schema = Schema::load().unwrap();
        let request = schema
            .parse(mcp_send(r#"{"nested":[-0.125,1.0,18446744073709551615]}"#).as_bytes())
            .unwrap();
        assert_eq!(request.protocol_version, PROTOCOL_VERSION, "the fixture is parsed at this build's version");
        let expected = match PROTOCOL_VERSION {
            2 => MCP_FINGERPRINT_AT_VERSION_2,
            other => panic!("no independently derived fingerprint is pinned for protocol version {other}"),
        };
        assert_eq!(request.fingerprint().unwrap(), expected);
    }

    /// The same anchor for an `exec` request carrying a real admission clock
    /// sample. Derived the same way as the MCP digest above and cross-checked
    /// the same way: at version 1 this projection digests to the value the
    /// test pinned before the move, `b49111a0ffefe50f08580eec2755bdaa292220c1e3ef3e2c405a3f9c3e4b9fb0`.
    const EXEC_FINGERPRINT_AT_VERSION_2: &str =
        "96ca3f7c8d0b26269cc34bfd3afdc76b7f9c53faaf8054ded6d94599a3c905c4";

    /// The fixture states the protocol version by reference to this build's
    /// own constant. A literal here is what went stale when the version moved:
    /// a request at another version is refused as too old or incompatible
    /// before any fingerprint is taken, which is the right outcome for a peer
    /// and the wrong one for a fixture.
    ///
    /// @proves DV-29
    #[test]
    fn http_exec_fingerprint_bytes_are_pinned() {
        let schema = Schema::load().unwrap();
        let protocol_version = PROTOCOL_VERSION;
        let request = schema
            .parse(
                format!(r#"{{"protocol_version":{protocol_version},"device_id":"dev-local-1","runtime_instance_id":"runtime-7",
                "request_id":"req-exec-1","operation":"exec",
                "admission_clock_id":"clock-1","admission_sample_id":"sample-1",
                "admission_deadline_at":"2026-05-01T00:00:00Z",
                "authorization":{{"stage":"device_dispatch","transport":"http",
                    "auth_context":{{"kind":"direct_device","authorization_context_id":"ctx-9"}},
                    "device_auth":{{"scheme":"bearer","credential":"fixture"}}}},
                "params":{{"root":"/tmp/device-root","command":"printf ok","cwd":"/tmp/device-root",
                    "timeout_ms":5000,"max_output_bytes":4096,"background_on_budget":true,
                    "policy":{{"sandbox":"none","sandbox_paths":[]}}}}}}"#)
                .as_bytes(),
            )
            .unwrap();
        let expected = match PROTOCOL_VERSION {
            2 => EXEC_FINGERPRINT_AT_VERSION_2,
            other => panic!("no independently derived fingerprint is pinned for protocol version {other}"),
        };
        assert_eq!(request.fingerprint().unwrap(), expected);
    }

    // @proves DV-29 TL-09
    #[test]
    fn mcp_json_envelope_preserves_wire_values_and_fingerprint() {
        let schema = Schema::load().unwrap();
        let decimal = mcp_send(r#"{"nested":[-0.125,1.0,18446744073709551615]}"#);
        let equivalent = mcp_send(r#"{"nested":[-125e-3,1,18446744073709551615]}"#);
        let request = schema.parse(decimal.as_bytes()).unwrap();
        let equivalent = schema.parse(equivalent.as_bytes()).unwrap();
        let values = &request.params["message"]["params"]["arguments"]["nested"];
        assert_eq!(values[0].as_f64(), Some(-0.125));
        assert_eq!(values[1].as_f64(), Some(1.0));
        assert_eq!(values[2].as_u64(), Some(u64::MAX));
        assert_eq!(request.params["timeout_s"], json!(2.5));
        assert_eq!(request.fingerprint().unwrap(), equivalent.fingerprint().unwrap());
    }

    // @proves DV-29 TL-09
    #[test]
    fn mcp_json_envelope_preserves_literal_objects_and_rejects_duplicate_members() {
        let schema = Schema::load().unwrap();
        let input = mcp_send(r#"{"nested":[{"$serde_json::private::Number":"-0.125"}]}"#);
        let request = schema.parse(input.as_bytes()).unwrap();
        let args = &request.params["message"]["params"]["arguments"];
        assert_eq!(args, &json!({"nested":[{"$serde_json::private::Number":"-0.125"}]}));
        assert_ne!(
            request.fingerprint().unwrap(),
            schema.parse(mcp_send(r#"{"nested":[-0.125]}"#).as_bytes()).unwrap().fingerprint().unwrap()
        );
        let duplicate = mcp_send(r#"{"nested":[{"key":-0.125,"\u006bey":2}]}"#);
        assert!(schema.parse(duplicate.as_bytes()).is_err());
    }

    /// One request for an asset operation, with the given params: the
    /// admitted envelope of `mcp_send` with its operation and params replaced.
    fn asset_request(operation: &str, params: Value) -> String {
        let mut body: Value = serde_json::from_str(&mcp_send("{}")).unwrap();
        body["operation"] = json!(operation);
        body["params"] = params;
        body.to_string()
    }

    /// The HTTP slice admits exactly one archive format and no `format`
    /// member on either asset primitive (DV-14): the parameter shape is
    /// `additionalProperties: false` in the contract, and this gate reads the
    /// same rule, so a request carrying the retired member is refused by the
    /// Device itself before any handler or filesystem I/O.
    ///
    /// @proves DV-14
    #[test]
    fn asset_requests_refuse_a_format_member_on_the_http_wire() {
        let schema = Schema::load().unwrap();
        let root = if cfg!(windows) { "C:/device-root" } else { "/tmp/device-root" };
        let pack = json!({"root":root, "path":format!("{root}/src")});
        let unpack = json!({"root":root, "name":"assets/skills/example/v1", "data_b64":"RElSVg=="});
        // Controls: the shapes the contract admits are admitted.
        assert!(schema.parse(asset_request("asset.pack", pack.clone()).as_bytes()).is_ok());
        assert!(schema.parse(asset_request("asset.unpack", unpack.clone()).as_bytes()).is_ok());
        for (operation, mut params) in [
            ("asset.pack", pack),
            ("asset.unpack", unpack.clone()),
        ] {
            params["format"] = json!("mcp-directory-v1");
            assert!(
                schema.parse(asset_request(operation, params.clone()).as_bytes()).is_err(),
                "{operation} carried a format member through the wire gate"
            );
            params["format"] = json!("skill-v1");
            assert!(schema.parse(asset_request(operation, params).as_bytes()).is_err());
        }
        // The name is checked for shape only (a nonempty string): whether it
        // is a safe path is the unpack handler's own question.
        let mut empty = unpack.clone();
        empty["name"] = json!("");
        assert!(schema.parse(asset_request("asset.unpack", empty).as_bytes()).is_err());
        assert!(schema.parse(asset_request("asset.unpack", unpack).as_bytes()).is_ok());
    }
}
