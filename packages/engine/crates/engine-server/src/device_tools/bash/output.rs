//! Bridge from the Device byte cursor to the existing lease-bound tool output.

use std::{future::Future, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use crate::message_bus::Target;

use super::{BoundDeviceTools, DeviceError, DispatchFence};
use crate::secrets::redaction::{OutputRedactor, RedactionStream};

const CHUNK_BYTES: usize = 8192;
const WAIT_MS: u64 = 750;
const MAX_OFFSET: u64 = 9_007_199_254_740_991;

pub(super) struct Observation<'a, 'b> {
    bound: &'a BoundDeviceTools<'b>,
    run_id: &'a str,
    step: u64,
    call: &'a str,
    request: &'a str,
    key: String,
}

impl<'a, 'b> Observation<'a, 'b> {
    pub(super) fn prepare(
        supported: bool,
        bound: &'a BoundDeviceTools<'b>,
        fence: &'a DispatchFence<'_>,
        call: &'a str,
        request: &'a str,
        params: &mut Value,
    ) -> Option<Self> {
        if !supported || bound.tool_output.is_none() {
            return None;
        }
        let observation = Self {
            bound,
            run_id: fence.run_id(),
            step: fence.step()?,
            call,
            request,
            key: format!("{:032x}{:032x}", rand::random::<u128>(), rand::random::<u128>()),
        };
        params["output_observation_key"] = json!(&observation.key);
        Some(observation)
    }

    pub(super) async fn execute<R, E, F>(self, execution: E, read: impl Fn(String, Value) -> F, redactor: &OutputRedactor) -> R
    where
        E: Future<Output = R>,
        F: Future<Output = Result<Value, DeviceError>>,
    {
        // The stream holds back a trailing window so a secret split across fragments is never
        // shown in half. When the command's receipt wins the select, the stream future is
        // dropped — flush its held tail here so the live preview ends complete and redacted.
        let mut redaction = RedactionStream::new(redactor);
        let (run_id, step, call) = (self.run_id, self.step, self.call);
        let sink = self.bound.tool_output.as_ref();
        let result = tokio::select! {
            biased;
            receipt = execution => receipt,
            never = self.stream(read, &mut redaction) => match never {},
        };
        let tail = redaction.finish();
        if !tail.is_empty() {
            if let Some(sink) = sink {
                (sink.emit)(run_id, step, call, &tail);
            }
        }
        result
    }

    async fn stream<F>(self, read: impl Fn(String, Value) -> F, redaction: &mut RedactionStream<'_>) -> std::convert::Infallible
    where
        F: Future<Output = Result<Value, DeviceError>>,
    {
        let sink = self.bound.tool_output.as_ref().expect("prepared output sink");
        let target = || Target { product_id: self.bound.product_id, session_id: self.bound.session_id, agent_id: self.bound.agent_id };
        let mut offset = 0;
        let mut decoder = Decoder::default();
        let mut failures = 0;
        loop {
            if !matches!(timeout(Duration::from_secs(1), sink.bus.has_watch(target())).await, Ok(Ok(true))) {
                sleep(Duration::from_millis(250)).await;
                continue;
            }
            let id = format!("bash-output-{:032x}", rand::random::<u128>());
            let params = json!({"original_request_id":self.request,"output_observation_key":self.key,
                "offset":offset,"max_bytes":CHUNK_BYTES,"wait_ms":WAIT_MS});
            let value = match timeout(Duration::from_secs(3), read(id, params)).await {
                Ok(Ok(value)) => value,
                Ok(Err(error)) if matches!(error.code,
                    "DEVICE_UNSUPPORTED" | "PERMISSION_DENIED" | "AUTHORIZATION_REVOKED"
                    | "RUNTIME_INSTANCE_MISMATCH" | "DEVICE_PROTOCOL_INCOMPATIBLE"
                    | "DEVICE_PROTOCOL_VIOLATION"
                ) => break,
                _ => {
                    failures += 1;
                    if failures >= 6 {
                        break;
                    }
                    sleep(Duration::from_millis(125 << failures.min(4))).await;
                    continue;
                }
            };
            failures = 0;
            let Ok(chunk) = serde_json::from_value::<Chunk>(value) else { break; };
            let Some(bytes) = chunk.verify(self.request, offset) else { break; };
            if chunk.status == Status::Unavailable {
                sleep(Duration::from_millis(50)).await;
                continue;
            }
            let mut text = String::new();
            if chunk.base_offset > offset {
                decoder = Decoder::default();
                text.push_str("\n[… output bytes omitted …]\n");
            }
            offset = chunk.next_offset;
            decoder.append(&bytes, &mut text);
            // CF-29: redact declared-secret plaintext before the fragment is streamed to
            // observers. A trailing window is held back so a secret split across chunks is
            // never shown in half; the held tail is flushed when the command's receipt wins.
            let safe = redaction.push(&text);
            if !safe.is_empty() {
                (sink.emit)(self.run_id, self.step, self.call, &safe);
            }
        }
        std::future::pending().await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Chunk {
    original_request_id: String,
    status: Status,
    base_offset: u64,
    next_offset: u64,
    data_b64: String,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Active,
    Unavailable,
}

impl Chunk {
    fn verify(&self, request: &str, offset: u64) -> Option<Vec<u8>> {
        if self.original_request_id != request || self.base_offset < offset
            || self.next_offset > MAX_OFFSET || self.data_b64.len() > CHUNK_BYTES.div_ceil(3) * 4
        {
            return None;
        }
        let bytes = STANDARD.decode(&self.data_b64).ok()?;
        if bytes.len() > CHUNK_BYTES || self.next_offset.checked_sub(self.base_offset)? != bytes.len() as u64
            || (self.status == Status::Unavailable && (self.base_offset != offset || !bytes.is_empty()))
        {
            return None;
        }
        Some(bytes)
    }
}

#[derive(Default)]
struct Decoder(Vec<u8>);

impl Decoder {
    fn append(&mut self, bytes: &[u8], out: &mut String) {
        self.0.extend_from_slice(bytes);
        let mut suffix = self.0.as_slice();
        let missing = loop {
            match std::str::from_utf8(suffix) {
                Ok(_) => break 0,
                Err(error) => {
                    let Some(bad) = error.error_len() else { break suffix.len() - error.valid_up_to(); };
                    suffix = &suffix[error.valid_up_to() + bad..];
                }
            }
        };
        let end = self.0.len() - missing;
        out.push_str(&String::from_utf8_lossy(&self.0[..end]));
        self.0.drain(..end);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_utf8_is_decoded_once_and_bad_bytes_are_replaced() {
        let mut decoder = Decoder::default();
        let mut text = String::new();
        decoder.append(&[b'a', 0xe4, 0xb8], &mut text);
        assert_eq!(text, "a");
        decoder.append(&[0xad, 0xff, b'!'], &mut text);
        assert_eq!(text, "a中�!");
    }
}
