//! The child protocol is newline-delimited JSON-RPC. IDs on its pipe belong to the Device.

use std::{
    io::{self, Read},
    time::Instant,
};

use serde::{Deserialize, Deserializer, de};
use serde_json::{Value, json, value::RawValue};

use super::super::{Fault, files};
use super::pipe;
use crate::strict_json;

const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_TOOL_CALL_RESPONSE: usize = 72 * 1024 * 1024;
pub(super) const INITIALIZE_ID: &str = "initialize";
const READ_CHUNK: usize = 8192;

pub(super) fn initialize() -> Value {
    json!({
        "jsonrpc": "2.0", "id": INITIALIZE_ID, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "anywhere-device", "version": "1"}}
    })
}

pub(super) fn initialized() -> Value {
    json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
}

pub(super) fn cancellation(wire_id: &str) -> Value {
    json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": wire_id}})
}

pub(super) fn encode(message: &Value) -> Result<Vec<u8>, Fault> {
    encode_bounded(message, MAX_MESSAGE_BYTES)
}

pub(super) fn encode_response(message: &Value, shape: ReplyShape) -> Result<(), Fault> {
    encode_bounded(message, shape.response_limit()).map(drop)
}

fn encode_bounded(message: &Value, limit: usize) -> Result<Vec<u8>, Fault> {
    let bytes = serde_json::to_vec(message).map_err(|_| invalid_request())?;
    if bytes.len() > limit {
        return Err(Fault::rejected(
            "RESOURCE_EXHAUSTED",
            "MCP message exceeds its byte limit",
        ));
    }
    Ok(bytes)
}

pub(super) fn decode(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    let raw = serde_json::from_slice::<&RawValue>(bytes)?;
    strict_json::decode(raw, strict_json::Numbers::Json)
}

pub(super) fn line(message: &Value) -> Result<Vec<u8>, Fault> {
    let mut bytes = encode(message)?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub(super) fn parse_request(raw: &RawValue) -> Result<Value, Fault> {
    if raw.get().len() > MAX_MESSAGE_BYTES {
        return Err(Fault::rejected(
            "RESOURCE_EXHAUSTED",
            "MCP message exceeds its byte limit",
        ));
    }
    let message = strict_json::decode(raw, strict_json::Numbers::Json)
        .map_err(|_| invalid_request())?;
    request(&message)?;
    Ok(message)
}

pub(super) fn request(message: &Value) -> Result<(&str, Option<&Value>), Fault> {
    let fields = message.as_object().ok_or_else(invalid_request)?;
    if fields.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || fields.contains_key("error")
        || fields.contains_key("result")
        || fields
            .get("params")
            .is_some_and(|p| !p.is_object() && !p.is_array())
    {
        return Err(invalid_request());
    }
    let method = fields
        .get("method")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .ok_or_else(invalid_request)?;
    let id = fields.get("id");
    if id.is_some_and(|id| !valid_id(id)) {
        return Err(invalid_request());
    }
    Ok((method, id))
}

pub(super) fn valid_id(id: &Value) -> bool {
    id.is_null() || id.is_string() || id.is_number()
}

pub(super) fn invalid_request() -> Fault {
    files::invalid("Invalid MCP JSON-RPC request")
}

#[derive(Clone, Copy)]
pub(super) enum ReplyShape {
    Initialize,
    Tools,
    Resources,
    Prompts,
    ToolCall,
    Object,
}

impl ReplyShape {
    pub(super) fn for_method(method: &str) -> Self {
        match method {
            "initialize" => Self::Initialize,
            "tools/list" => Self::Tools,
            "resources/list" => Self::Resources,
            "prompts/list" => Self::Prompts,
            "tools/call" => Self::ToolCall,
            _ => Self::Object,
        }
    }

    pub(super) fn response_limit(self) -> usize {
        match self {
            Self::ToolCall => MAX_TOOL_CALL_RESPONSE,
            _ => MAX_MESSAGE_BYTES,
        }
    }

    pub(super) fn accepts(self, message: &Value) -> bool {
        if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
            || message.get("method").is_some()
        {
            return false;
        }
        match (message.get("result"), message.get("error")) {
            (None, Some(Value::Object(error))) => {
                error
                    .get("code")
                    .is_some_and(|value| value.is_i64() || value.is_u64())
                    && error.get("message").is_some_and(Value::is_string)
            }
            (Some(Value::Object(result)), None) => match self {
                Self::Initialize => result
                    .get("capabilities")
                    .and_then(Value::as_object)
                    .is_some_and(|capabilities| capabilities.values().all(Value::is_object)),
                Self::Tools => result.get("tools").is_some_and(Value::is_array),
                Self::Resources => result.get("resources").is_some_and(Value::is_array),
                Self::Prompts => result.get("prompts").is_some_and(Value::is_array),
                Self::ToolCall | Self::Object => true,
            },
            _ => false,
        }
    }
}

/// Keeps just the unread suffix and enforces a byte limit before JSON parsing.
#[derive(Default)]
pub(super) struct Reader {
    bytes: Vec<u8>,
    scanned: usize,
}

impl Reader {
    /// Read the next frame from the peer's stdout: a pipe end that reports
    /// "nothing yet" as `WouldBlock` and the end of the stream as `Ok(0)` —
    /// the contract `pipe::Output` keeps on each host.
    pub(super) fn next(
        &mut self,
        output: &mut pipe::Output<'_>,
        deadline: Instant,
        stopped: &dyn Fn() -> bool,
    ) -> io::Result<Option<Value>> {
        loop {
            pipe::check_deadline(deadline, stopped)?;
            if let Some(relative) = self.bytes[self.scanned..]
                .iter()
                .position(|value| *value == b'\n')
            {
                let end = self.scanned + relative;
                if end > MAX_MESSAGE_BYTES {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let value = decode(&self.bytes[..end]).map_err(|_| io::ErrorKind::InvalidData)?;
                self.bytes.drain(..=end);
                self.scanned = 0;
                return Ok(Some(value));
            }
            self.scanned = self.bytes.len();
            if self.scanned > MAX_MESSAGE_BYTES {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut chunk = [0; READ_CHUNK];
            match output.read(&mut chunk) {
                Ok(0) if self.bytes.is_empty() => return Ok(None),
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) => self.bytes.extend_from_slice(&chunk[..count]),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    pipe::wait_input(output, deadline)?;
                }
                Err(error) => return Err(error),
            }
        }
    }
}

pub(super) fn strict_message<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Value, D::Error> {
    let raw = <&RawValue>::deserialize(deserializer)?;
    strict_json::decode(raw, strict_json::Numbers::Json).map_err(de::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves TL-09
    #[test]
    fn mcp_json_request_forwards_numbers_and_literal_objects_from_the_wire() {
        let input = r#"{"id":"one","jsonrpc":"2.0","method":"tools/call","params":{"arguments":{"adjustment":-0.125,"nested":[18446744073709551615,{"$serde_json::private::Number":"-0.125"}]},"name":"fixture"}}"#;
        let raw: &RawValue = serde_json::from_str(input).unwrap();
        let request = parse_request(raw).unwrap_or_else(|_| panic!("valid MCP request rejected"));
        assert_eq!(request["params"]["arguments"]["adjustment"], json!(-0.125));
        assert_eq!(encode(&request).ok().as_deref(), Some(input.as_bytes()));
    }

    // @proves TL-09
    #[test]
    fn mcp_json_reply_preserves_values_and_rejects_duplicate_members() {
        let input = br#"{"id":"one","jsonrpc":"2.0","result":{"content":[-0.125,{"$serde_json::private::Number":"-0.125"}]}}"#;
        let reply = decode(input).unwrap();
        assert_eq!(reply["result"]["content"][0], json!(-0.125));
        assert_eq!(encode(&reply).ok().as_deref(), Some(input.as_slice()));
        let duplicate = br#"{"id":"one","jsonrpc":"2.0","result":{"nested":[{"key":-0.125,"\u006bey":2}]}}"#;
        assert!(decode(duplicate).is_err());
    }
}
