//! Live foreground control. The physical child remains with the foreground
//! invocation until its owner reports completion or hands it to Processes.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use super::{Fault, files, valid_id};
#[cfg(unix)]
use super::process::ForegroundOutput;
#[cfg(windows)]
use windows::ForegroundOutput;
#[cfg(windows)]
pub(super) mod windows;

/// Filled only after the binding verifies the invocation.
#[derive(Clone, Copy)]
pub(super) struct Call<'a> {
    #[cfg(unix)]
    #[cfg(unix)]
    pub(super) runtime_instance_id: &'a str,
    pub(super) request_id: &'a str,
    pub(super) subject: &'a str,
}

const LOG_LIMIT: usize = 8192;
const MAX_OFFSET: u64 = 9_007_199_254_740_991;
const MAX_WAIT_MS: u64 = 5000;

#[derive(Default)]
pub(super) struct Executions(Mutex<HashMap<Key, Active>>);

type Key = (String, String);

struct Active {
    fingerprint: Option<String>,
    can_background: bool,
    deadline: Option<Instant>,
    observation: Option<String>,
    output: Option<Arc<ForegroundOutput>>,
}

pub(super) struct Execution<'a> {
    registry: &'a Executions,
    key: Key,
    output: Option<Arc<ForegroundOutput>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Log {
    original_request_id: String,
    output_observation_key: String,
    offset: u64,
    max_bytes: usize,
    wait_ms: u64,
}

impl Log {
    fn unavailable(&self) -> Value {
        json!({"original_request_id":self.original_request_id, "status":"unavailable",
            "base_offset":self.offset, "next_offset":self.offset, "data_b64":""})
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Yield {
    original_request_id: String,
    request_fingerprint: String,
    yield_grace_ms: u64,
}

impl Executions {
    pub(super) fn register(
        &self,
        call: Call<'_>,
        fingerprint: Option<&str>,
        can_background: bool,
        observation: Option<String>,
    ) -> Result<Execution<'_>, Fault> {
        let key = (call.subject.to_owned(), call.request_id.to_owned());
        let output = observation.as_ref().map(|_| Arc::new(ForegroundOutput::default()));
        match self.0.lock().unwrap().entry(key.clone()) {
            Entry::Occupied(_) => return Err(conflict()),
            Entry::Vacant(entry) => entry.insert(Active {
                fingerprint: fingerprint.map(str::to_owned),
                can_background,
                deadline: None,
                observation,
                output: output.clone(),
            }),
        };
        Ok(Execution { registry: self, key, output })
    }

    pub(super) fn read_output(
        &self,
        call: Call<'_>,
        raw: &RawValue,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let request: Log = files::parse(raw)?;
        if !valid_id(&request.original_request_id)
            || !files::valid_digest(&request.output_observation_key)
            || request.offset > MAX_OFFSET
            || !(1..=LOG_LIMIT).contains(&request.max_bytes)
            || request.wait_ms > MAX_WAIT_MS
        {
            return Err(files::invalid("Invalid Device execution output observation"));
        }
        recheck()?;
        let key = (call.subject.to_owned(), request.original_request_id.clone());
        let output = self.0.lock().unwrap().get(&key)
            .filter(|active| active.observation.as_deref() == Some(request.output_observation_key.as_str()))
            .and_then(|active| active.output.clone());
        let Some(output) = output else { return Ok(request.unavailable()); };
        let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
        let chunk = output.read(request.offset, request.max_bytes, deadline, cancelled)?;
        recheck()?;
        Ok(match chunk {
            Some((base, bytes)) => json!({"original_request_id":request.original_request_id,
                "status":"active", "base_offset":base, "next_offset":base + bytes.len() as u64,
                "data_b64":STANDARD.encode(bytes)}),
            None => request.unavailable(),
        })
    }

    pub(super) fn request_yield(
        &self,
        call: Call<'_>,
        raw: &RawValue,
        recheck: &dyn Fn() -> Result<(), Fault>,
    ) -> Result<Value, Fault> {
        let request: Yield = files::parse(raw)?;
        if !valid_id(&request.original_request_id)
            || !files::valid_digest(&request.request_fingerprint)
            || request.yield_grace_ms > 5_000
        {
            return Err(files::invalid("Invalid Device execution yield target"));
        }
        let key = (call.subject.to_owned(), request.original_request_id);
        let mut executions = self.0.lock().unwrap();
        recheck()?;
        let status = match executions.get_mut(&key) {
            None => "not_found",
            Some(active) => {
                if active.fingerprint.as_deref() != Some(request.request_fingerprint.as_str()) {
                    return Err(conflict());
                }
                if !active.can_background {
                    return Err(files::unsupported("Device execution did not opt in to background handoff"));
                }
                active.deadline.get_or_insert_with(|| {
                    Instant::now() + Duration::from_millis(request.yield_grace_ms)
                });
                "yield_requested"
            }
        };
        Ok(json!({"original_request_id":key.1, "requested_reason":"inbox", "status":status}))
    }
}

impl Execution<'_> {
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.registry.0.lock().unwrap().get(&self.key).and_then(|entry| entry.deadline)
    }

    pub(super) fn output(&self) -> Option<&ForegroundOutput> {
        self.output.as_deref()
    }

    #[cfg(windows)]
    pub(super) fn shared_output(&self) -> Option<Arc<ForegroundOutput>> {
        self.output.clone()
    }
}

impl Drop for Execution<'_> {
    fn drop(&mut self) {
        if let Some(output) = &self.output {
            output.retire();
        }
        self.registry.0.lock().unwrap().remove(&self.key);
    }
}

fn conflict() -> Fault {
    Fault::rejected("REQUEST_CONFLICT", "The active Device execution has a conflicting identity")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreground_reads_require_current_authority_and_preserve_byte_positions() {
        let controls = Executions::default();
        let origin = origin();
        let other = Call { subject: "session-b", request_id: "observe", ..origin };
        let observer = Call { request_id: "observe", ..origin };
        let key = "1".repeat(64);
        let Ok(active) = controls.register(origin, None, true, Some(key.clone())) else {
            panic!("fixture execution was not admitted");
        };
        let read = |caller, key: &str, offset| {
            let raw = serde_json::value::to_raw_value(&json!({
                "original_request_id":"exec", "output_observation_key":key,
                "offset":offset, "max_bytes":3, "wait_ms":0,
            })).unwrap();
            let Ok(result) = controls.read_output(caller, &raw, &|| Ok(()), &|| false) else {
                panic!("fixture observation failed");
            };
            result
        };
        let output = active.output().unwrap();
        output.append(b"first").unwrap();
        assert_eq!(read(other, &key, 0)["status"], "unavailable");
        assert_eq!(read(observer, &"2".repeat(64), 0)["status"], "unavailable");
        let first = read(observer, &key, 0);
        assert_eq!(first["base_offset"], 0);
        assert_eq!(first["next_offset"], 3);
        assert_eq!(first["data_b64"], "Zmly");
        assert_eq!(read(observer, &key, 3)["data_b64"], "c3Q=");
        output.append(&vec![b'x'; 1024 * 1024 + 16]).unwrap();
        let clipped = read(observer, &key, 5);
        assert_eq!(clipped["base_offset"], 21);
        assert_eq!(clipped["next_offset"], 24);
        assert_eq!(clipped["data_b64"], "eHh4");
        drop(active);
        assert_eq!(read(observer, &key, 24)["status"], "unavailable");
    }

    #[test]
    fn yield_is_scoped_to_the_verified_caller_and_first_accepted_grace() {
        let controls = Executions::default();
        let origin = origin();
        let other = Call { subject: "session-b", request_id: "control", ..origin };
        let fingerprint = "1".repeat(64);
        let Ok(active) = controls.register(origin, Some(&fingerprint), true, None) else {
            panic!("fixture execution was not admitted");
        };
        let request = |grace| serde_json::value::to_raw_value(&json!({
            "original_request_id":"exec", "request_fingerprint":fingerprint, "yield_grace_ms":grace,
        })).unwrap();
        let Ok(hidden) = controls.request_yield(other, &request(0), &|| Ok(())) else {
            panic!("missing target should return a neutral receipt");
        };
        assert_eq!(hidden["status"], "not_found");
        assert!(active.deadline().is_none());
        assert!(controls.request_yield(origin, &request(0), &|| Err(conflict())).is_err());
        assert!(active.deadline().is_none());
        let Ok(first) = controls.request_yield(origin, &request(1000), &|| Ok(())) else {
            panic!("authorized control did not arrive");
        };
        assert_eq!(first["status"], "yield_requested");
        let deadline = active.deadline().unwrap();
        assert!(controls.request_yield(origin, &request(0), &|| Ok(())).is_ok());
        assert_eq!(active.deadline(), Some(deadline));
        drop(active);
        assert!(controls.register(origin, Some(&fingerprint), true, None).is_ok());
    }

    fn origin() -> Call<'static> {
        Call {
            #[cfg(unix)]
            #[cfg(unix)]
            runtime_instance_id: "runtime",
            subject: "session-a",
            request_id: "exec",
        }
    }
}
