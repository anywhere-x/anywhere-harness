//! DE-01/DE-05/DE-06 frames. The inner protocol envelope remains owned by the Device adapter.

use std::{collections::HashSet, fmt, time::Duration};

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::{Map, Value};
use zeroize::Zeroizing;

pub(crate) const CONNECT: &str = "/v1/device-endpoints/connect";
pub(crate) const DISPATCH: &str = "/v1/device-endpoints/dispatch";
pub(super) const FRAME_BYTES: usize = 33_554_432;
pub(super) const MCP_REPLY_BYTES: usize = 76_546_048;
pub(super) const HELLO_BYTES: usize = 65_536;
pub(super) const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const HEARTBEAT: Duration = Duration::from_secs(2);
pub(super) const AUTH_MAX_STALENESS: Duration = Duration::from_secs(5);
pub(super) const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const CONNECTIONS: usize = 256;
/// Maximum size of a single control receipt.
pub(super) const CONTROL_REPLY_BYTES: usize = 1_048_576;
const OBSERVATION_WAIT_MS: u64 = 1000;
const RPC_BASE_TIMEOUT: Duration = Duration::from_secs(35);
const OPERATION_MARGIN: Duration = Duration::from_secs(10);

pub(super) struct Hello {
    pub(super) proof: HelloProof,
    pub(super) device_id: String,
    pub(super) runtime_instance_id: String,
    pub(super) endpoint: Option<String>,
}

pub(super) enum HelloProof {
    Product(Zeroizing<String>),
    Independent([u8; 32]),
}

#[derive(Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum Greeting {
    #[serde(rename = "hello")]
    Product {
        #[serde(deserialize_with = "secret")]
        token: Zeroizing<String>,
        device_id: String,
        runtime_instance_id: String,
        #[serde(default, deserialize_with = "present")]
        endpoint: Option<String>,
    },
    #[serde(rename = "device_hello")]
    Independent {
        #[serde(deserialize_with = "secret")]
        reconnect_token: Zeroizing<String>,
        device_id: String,
        runtime_instance_id: String,
        #[serde(default, deserialize_with = "present")]
        endpoint: Option<String>,
    },
}

impl Hello {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, ()> {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        use sha2::{Digest, Sha256};
        let hello = match decode(bytes, HELLO_BYTES)? {
            Greeting::Product { token, device_id, runtime_instance_id, endpoint } => {
                if token.is_empty() || token.len() > 32_768 { return Err(()); }
                Self { proof: HelloProof::Product(token), device_id, runtime_instance_id, endpoint }
            }
            Greeting::Independent { reconnect_token, device_id, runtime_instance_id, endpoint } => {
                if reconnect_token.len() != 43 { return Err(()); }
                let material = Zeroizing::new(URL_SAFE_NO_PAD.decode(reconnect_token.as_bytes()).map_err(|_| ())?);
                if material.len() != 32 { return Err(()); }
                let proof = HelloProof::Independent(Sha256::digest(material.as_slice()).into());
                Self { proof, device_id, runtime_instance_id, endpoint }
            }
        };
        if !text(&hello.device_id) || !text(&hello.runtime_instance_id)
            || hello.endpoint.as_deref().is_some_and(|id| !endpoint(id)) { return Err(()); }
        Ok(hello)
    }
}

fn secret<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Zeroizing<String>, D::Error> {
    String::deserialize(deserializer).map(Zeroizing::new)
}

#[derive(Serialize)]
pub(super) struct Connected<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    endpoint: &'a str,
    connection_id: &'a str,
}

impl<'a> Connected<'a> {
    pub(super) fn new(endpoint: &'a str, connection_id: &'a str) -> Self {
        Self {
            kind: "connected",
            endpoint,
            connection_id,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Path {
    #[serde(rename = "/v1/device/identity")]
    Identity,
    #[serde(rename = "/v1/device")]
    Operation,
    #[serde(rename = "/v1/device/observations/next")]
    Next,
    #[serde(rename = "/v1/device/observations/close")]
    Close,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Method {
    Get,
    Post,
}

/// Which admitted queue a frame joins on the owning socket. `Control` is the
/// single-purpose `exec.yield` lane: it must reach a Device whose work slots
/// are all busy, and nobody has to wait for the original exec's own receipt
/// (DV-32, EW-04). `Work` is every other operation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Lane {
    Work,
    Control,
}

impl Lane {
    /// Maximum size of one response frame.
    pub(super) fn reply_bytes(self) -> usize {
        match self {
            Self::Work => MCP_REPLY_BYTES,
            Self::Control => CONTROL_REPLY_BYTES,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestTag {
    Request,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    #[serde(rename = "type")]
    kind: RequestTag,
    pub(super) id: String,
    method: Method,
    pub(super) path: Path,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) body: Option<Map<String, Value>>,
}

impl Request {
    pub(super) fn new(
        id: String,
        path: Path,
        body: Option<Map<String, Value>>,
    ) -> Result<Self, Failure> {
        let method = if path == Path::Identity {
            Method::Get
        } else {
            Method::Post
        };
        let frame = Self {
            kind: RequestTag::Request,
            id,
            method,
            path,
            body,
        };
        frame
            .validate()
            .map_err(|()| Failure::refused("INVALID_ARGUMENT"))?;
        Ok(frame)
    }

    fn validate(&self) -> Result<(), ()> {
        if !text(&self.id) {
            return Err(());
        }
        match (&self.method, self.path, &self.body) {
            (Method::Get, Path::Identity, None) | (Method::Post, Path::Operation, Some(_)) => {
                Ok(())
            }
            (Method::Post, path @ (Path::Next | Path::Close), Some(body)) => {
                let common = body
                    .get("stream_id")
                    .and_then(Value::as_str)
                    .is_some_and(text)
                    && body.get("authorization").is_some_and(Value::is_object);
                let extras = match path {
                    Path::Next => {
                        body.len() == 3
                            && body
                                .get("wait_ms")
                                .and_then(Value::as_u64)
                                .is_some_and(|delay| delay <= OBSERVATION_WAIT_MS)
                    }
                    _ => body.len() == 2,
                };
                if common && extras { Ok(()) } else { Err(()) }
            }
            _ => Err(()),
        }
    }

    /// The transport lane this frame must travel on. The producer of the frame
    /// declares it from the operation it built; no hop may re-derive it from a
    /// name, size or timing (DV-32, EW-04).
    pub(super) fn lane(&self) -> Lane {
        let control = self.path == Path::Operation
            && self.body.as_ref().is_some_and(|body| {
                body.get("operation").and_then(Value::as_str) == Some("exec.yield")
            });
        if control { Lane::Control } else { Lane::Work }
    }

    pub(super) fn response_limit(&self) -> usize {
        if self.path == Path::Operation && self.body.as_ref().is_some_and(|body| {
            body.get("operation").and_then(Value::as_str) == Some("mcp.send")
                && body.get("params").and_then(|params| params.pointer("/message/method"))
                    .and_then(Value::as_str) == Some("tools/call")
        }) {
            MCP_REPLY_BYTES
        } else {
            FRAME_BYTES
        }
    }

    pub(super) fn budget(&self) -> Duration {
        let Some(body) = self.body.as_ref().filter(|_| self.path == Path::Operation) else {
            return RPC_BASE_TIMEOUT;
        };
        let params = &body.get("params").unwrap_or(&Value::Null);
        let seconds = match body.get("operation").and_then(Value::as_str) {
            Some("exec") => params["timeout_ms"].as_f64().unwrap_or_default() / 1000.0,
            Some("process.log") => params["wait_ms"].as_f64().unwrap_or_default() / 1000.0,
            Some("mcp.open") => {
                params["initialize_timeout_s"]
                    .as_f64()
                    .unwrap_or_else(|| {
                        if params["transport"] == "http" {
                            2.0 * params["timeout_s"].as_f64().unwrap_or_default()
                        } else {
                            0.0
                        }
                    })
            }
            Some("mcp.send") => params["timeout_s"].as_f64().unwrap_or_default(),
            _ => 0.0,
        };
        // The protocol operation bounds are enforced by the Device. Untrusted numbers
        // cannot enlarge the broker's wait or induce a Duration overflow.
        let wait = Duration::from_secs_f64(seconds.clamp(0.0, 600.0));
        RPC_BASE_TIMEOUT.max(wait + OPERATION_MARGIN)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Dispatch {
    pub(super) caller: super::ProductGeneration,
    pub(super) endpoint: String,
    pub(super) connection_id: String,
    pub(super) frame: Request,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) send_before_ms: Option<u64>,
}

impl Dispatch {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, ()> {
        let dispatch: Self = decode(bytes, FRAME_BYTES)?;
        if !text(&dispatch.caller.id)
            || dispatch.caller.auth_version <= 0
            || dispatch.caller.key_version <= 0
            || !endpoint(&dispatch.endpoint)
            || !connection_id(&dispatch.connection_id)
            || dispatch
                .send_before_ms
                .is_some_and(|tick| tick > super::clock::MAX_TICK_MS)
        {
            return Err(());
        }
        dispatch.frame.validate()?;
        Ok(dispatch)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DispatchStage {
    NotSent,
    Sent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Certainty {
    NotExecuted,
    Known,
    Unknown,
}

/// A sanitized transport outcome. Never includes credential, path or peer prose.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Failure {
    pub(crate) code: String,
    detail: String,
    pub(crate) dispatch_stage: DispatchStage,
    pub(crate) result_certainty: Certainty,
}

impl Failure {
    pub(crate) fn refused(code: &str) -> Self {
        Self {
            code: code.to_owned(),
            detail: "Device endpoint request was refused".into(),
            dispatch_stage: DispatchStage::NotSent,
            result_certainty: Certainty::NotExecuted,
        }
    }

    pub(crate) fn unknown(code: &str) -> Self {
        Self {
            code: code.to_owned(),
            detail: "Device endpoint request has no trusted result".into(),
            dispatch_stage: DispatchStage::Sent,
            result_certainty: Certainty::Unknown,
        }
    }

    fn sanitize(self) -> Self {
        // Only explicit refusal is evidence that the operation did not execute.
        // A transport error cannot stand in for the complete protocol result body.
        if !error_code(&self.code) {
            return Self::unknown("DEVICE_PROTOCOL_VIOLATION");
        }
        match (
            self.dispatch_stage,
            self.result_certainty,
            self.code.as_str(),
        ) {
            (_, _, "RESULT_UNKNOWN") => Self::unknown("RESULT_UNKNOWN"),
            (DispatchStage::NotSent, Certainty::NotExecuted, code) => Self::refused(code),
            (_, _, code) => Self::unknown(code),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ResponseTag {
    Response,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Response {
    #[serde(rename = "type")]
    kind: ResponseTag,
    pub(super) id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    body: Option<Map<String, Value>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    error: Option<Failure>,
}

impl Response {
    pub(super) fn new(id: String, result: Result<Map<String, Value>, Failure>) -> Self {
        let (body, error) = match result {
            Ok(body) => (Some(body), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            kind: ResponseTag::Response,
            id,
            body,
            error,
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, ()> {
        let frame: Self = decode(bytes, MCP_REPLY_BYTES)?;
        if !text(&frame.id) {
            return Err(());
        }
        match (&frame.body, &frame.error) {
            (Some(_), None) => Ok(frame),
            (None, Some(err)) if text(&err.code) && err.detail.chars().count() <= 1024 => Ok(frame),
            _ => Err(()),
        }
    }

    /// The owning broker can report an explicit refusal before socket dispatch.
    /// Consume it here only on the correlated, authenticated owner RPC path.
    pub(super) fn result(self) -> Result<Map<String, Value>, Failure> {
        if let Some(body) = self.body {
            return Ok(body);
        }
        Err(self.error.expect("response has one outcome").sanitize())
    }
}

/// A Device WebSocket frame can carry a receipt body. The outer error has only
/// transport correlation, so its dispatch stage and certainty are discarded.
pub(super) struct DeviceResponse {
    pub(super) id: String,
    pub(super) body: Option<Map<String, Value>>,
}

impl DeviceResponse {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, ()> {
        let Response { id, body, .. } = Response::decode(bytes)?;
        Ok(Self { id, body })
    }
}

pub(super) fn encode(frame: &impl Serialize) -> Result<String, Failure> {
    let text = serde_json::to_string(frame).map_err(|_| Failure::refused("INVALID_ARGUMENT"))?;
    if text.len() > FRAME_BYTES {
        return Err(Failure::refused("PAYLOAD_TOO_LARGE"));
    }
    Ok(text)
}

fn text(value: &str) -> bool {
    !value.is_empty() && value.chars().nth(512).is_none()
}

pub(super) fn error_code(value: &str) -> bool {
    value.len() <= 80
        && value.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

pub(super) fn endpoint(value: &str) -> bool {
    locator(value, "dep_")
}
pub(super) fn connection_id(value: &str) -> bool {
    locator(value, "dcn_")
}

fn locator(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|id| {
        (32..=128).contains(&id.len())
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    })
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

fn decode<T: de::DeserializeOwned>(bytes: &[u8], limit: usize) -> Result<T, ()> {
    if bytes.len() > limit || bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(());
    }
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    Unique::deserialize(&mut parser).map_err(|_| ())?;
    parser.end().map_err(|_| ())?;
    serde_json::from_slice(bytes).map_err(|_| ())
}

// Reject duplicate names in the inner protocol object as well. Run before deserializing
// to Map, which would otherwise silently choose whichever spelling arrived last.
struct Unique;

impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> de::Visitor<'de> for Unique {
    type Value = Self;
    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("JSON with unique field names")
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }
    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut names = HashSet::new();
        while let Some(name) = map.next_key::<String>()? {
            if !names.insert(name) {
                return Err(de::Error::custom("duplicate JSON field"));
            }
            map.next_value::<Self>()?;
        }
        Ok(self)
    }
}
