//! Bind a product's process operation to the selected startup and current Device authority.

use std::{future::Future, sync::Arc, time::Duration};

use anywhere_engine_core::PortFuture;
use anywhere_engine_store::store::background_process::{
    BackgroundProcessConfig, BackgroundProcessIdentity, BackgroundProcessObservation,
    BackgroundProcessTiming,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::{
    DevicePrincipal, DeviceTools, MAX_SAFE_INTEGER,
    config::{DeviceConfig, workspace_in},
    http::{Connected, DeviceError, ProcessAdmission, ReadResult, Scope},
    local::{LocalDevice, LocalIdentity, LocalRuntimeSlot},
};
use crate::{device_endpoint::Certainty, maintenance::background_process::ProcessTransport, secrets::SecretCodec};

pub(crate) struct SessionProcess {
    binding: Binding,
    principal: DevicePrincipal,
    local_slot: Option<Arc<LocalRuntimeSlot>>,
}

enum Binding {
    Local(LocalDevice),
    Remote(Connected),
}

pub(crate) const LOG_BYTES: u64 = 64 * 1024;
pub(crate) const LOG_SAFE_OFFSET: u64 = MAX_SAFE_INTEGER;
pub(super) const LOG_SNAPSHOT_BYTES: u64 = 2 * 1024 * 1024;

pub(crate) struct ProcessChunk {
    pub(crate) base: u64,
    pub(crate) next: u64,
    pub(crate) bytes: Vec<u8>,
    pub(crate) exited: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProcessError {
    pub(crate) code: &'static str,
    pub(crate) verified_absence: bool,
}

impl ProcessError {
    pub(crate) fn new(code: &'static str) -> Self {
        Self {
            code,
            verified_absence: false,
        }
    }

    fn from_device(error: DeviceError, mutation: bool) -> Self {
        let verified_absence = error.code == "PROCESS_NOT_FOUND"
            && error.receipt_verified
            && error.result_certainty == Certainty::NotExecuted;
        let code = if mutation && error.uncertain() {
            "RESULT_UNKNOWN"
        } else {
            error.code
        };
        Self {
            code,
            verified_absence,
        }
    }

    fn protocol() -> Self {
        Self::new("DEVICE_PROTOCOL_VIOLATION")
    }
}

impl DeviceTools {
    pub(crate) async fn connect_session_process<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        workspace_id: Option<&str>,
        config: &BackgroundProcessConfig,
        secrets: &SecretCodec,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
    ) -> Result<SessionProcess, ProcessError> {
        let missing = || ProcessError::new("DEVICE_NOT_FOUND");
        let workspace = workspace_id.ok_or_else(missing)?;
        let (reference, _) = workspace_in(&config.value, workspace).map_err(|_| missing())?;
        if reference != identity.device_id {
            return Err(missing());
        }
        let declared = DeviceConfig::find_in(&config.value, &reference).map_err(|_| missing())?;
        let principal: DevicePrincipal = config.provenance.clone().into();
        let binding = match &declared {
            DeviceConfig::Local { root, .. } => {
                // The process is observed for the Run that owns the record.
                let local_scope = Scope {
                    principal: &principal,
                    session_id: &identity.key.session_id,
                    agent_id: &identity.key.agent_id,
                };
                let local_identity = LocalIdentity::for_run(&local_scope);
                Binding::Local(
                    self.local
                        .as_ref()
                        .and_then(|runtime| runtime.current().bind(root, local_identity))
                        .ok_or_else(|| ProcessError::new("DEVICE_UNAVAILABLE"))?,
                )
            }
            DeviceConfig::Http(_) | DeviceConfig::Ws(_) => {
                let scope = scope(&principal, identity);
                let check = || -> PortFuture<'_, bool> { current() };
                let remote = self
                    .http
                    .connect_process_access(
                        &declared,
                        self.reverse.clone(),
                        ProcessAdmission {
                            scope: &scope,
                            current: &check,
                        },
                        &request_id(),
                        secrets,
                        identity.stable_device_id.as_deref(),
                    )
                    .await
                    .map_err(|error| ProcessError::from_device(error, false))?;
                Binding::Remote(remote)
            }
        };
        let bound = SessionProcess { binding, principal, local_slot: self.local.clone() };
        if identity
            .stable_device_id
            .as_deref()
            .is_some_and(|stable| stable != bound.coordinates().0)
        {
            return Err(missing());
        }
        Ok(bound)
    }
}

impl SessionProcess {
    fn pinned_params(&self, id: &str, stable: &str, runtime: &str) -> Value {
        match self.binding {
            Binding::Local(_) => ProcessTransport::Local,
            Binding::Remote(_) => ProcessTransport::Network,
        }.pinned_params(id, stable, runtime)
    }

    fn coordinates(&self) -> (&str, &str) {
        match &self.binding {
            Binding::Local(device) => (device.device_id(), device.runtime_instance_id()),
            Binding::Remote(device) => device.process_identity(),
        }
    }

    pub(crate) fn original_runtime(&self, identity: &BackgroundProcessIdentity) -> bool {
        let (stable, runtime) = self.coordinates();
        identity.stable_device_id.as_deref() == Some(stable)
            && identity.runtime_instance_id.as_deref() == Some(runtime)
    }

    pub(crate) async fn status<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        deadline: Option<Instant>,
    ) -> Result<ProcessStatus, ProcessError> {
        let (Some(stable), Some(runtime)) =
            (&identity.stable_device_id, &identity.runtime_instance_id)
        else {
            return Err(ProcessError::new("PROCESS_NOT_FOUND"));
        };
        if let (Binding::Local(device), Some(slot)) = (&self.binding, &self.local_slot)
            && let Some(observed) = slot.retired_process(device, identity)
        {
            authorize(current()).await.map_err(|error| ProcessError::from_device(error, false))?;
            return Ok(ProcessStatus::RuntimeEnded(observed));
        }
        let params = self.pinned_params(&identity.key.process_id, stable, runtime);
        let result = self
            .call(identity, current, "process.status", params, deadline)
            .await?;
        if self.original_runtime(identity) {
            return CurrentStatus::read(result, &identity.key.process_id)
                .map(ProcessStatus::Current);
        }
        let fact: RuntimeEnded =
            serde_json::from_value(result).map_err(|_| ProcessError::new("PROCESS_NOT_FOUND"))?;
        if fact.process_id != identity.key.process_id
            || fact.device_id != *stable
            || fact.runtime_instance_id != *runtime
            || fact.reason != "runtime_ended"
            || fact.wake
        {
            return Err(ProcessError::new("PROCESS_NOT_FOUND"));
        }
        Ok(ProcessStatus::RuntimeEnded(BackgroundProcessObservation {
            process_id: fact.process_id,
            stable_device_id: fact.device_id,
            runtime_instance_id: fact.runtime_instance_id,
        }))
    }

    pub(crate) async fn terminate<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        deadline: Instant,
    ) -> Result<&'static str, ProcessError> {
        if !self.original_runtime(identity) {
            return Err(ProcessError::new("PROCESS_NOT_FOUND"));
        }
        let (stable, runtime) = self.coordinates();
        let params = self.pinned_params(&identity.key.process_id, stable, runtime);
        let result = self
            .call(
                identity,
                current,
                "process.terminate",
                params,
                Some(deadline),
            )
            .await;
        match result {
            Ok(value) => stop_result(value, &identity.key.process_id),
            Err(error) if error.verified_absence => Ok("already_ended"),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn log<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        offset: u64,
        wait_ms: u64,
    ) -> Result<ProcessChunk, ProcessError> {
        if !self.original_runtime(identity) {
            return Err(ProcessError::new("PROCESS_LOG_UNAVAILABLE"));
        }
        let params = json!({"process_id":identity.key.process_id, "offset":offset,
            "max_bytes":LOG_BYTES, "wait_ms":wait_ms, "follow":false});
        let result = self
            .call(identity, current, "process.log", params, None)
            .await?;
        let log: LogReceipt =
            serde_json::from_value(result).map_err(|_| ProcessError::protocol())?;
        let start = log.base_offset.max(offset);
        if log.mode != "snapshot"
            || log.process_id != identity.key.process_id
            || log.next_offset > MAX_SAFE_INTEGER
            || log.next_offset < start
            || log.next_offset - start > LOG_BYTES
            || log.data_b64.len() as u64 > LOG_BYTES.div_ceil(3) * 4
        {
            return Err(ProcessError::protocol());
        }
        let bytes = STANDARD
            .decode(log.data_b64)
            .map_err(|_| ProcessError::protocol())?;
        if bytes.len() as u64 != log.next_offset - start {
            return Err(ProcessError::protocol());
        }
        Ok(ProcessChunk {
            base: start,
            next: log.next_offset,
            bytes,
            exited: log.exited,
        })
    }

    pub(crate) async fn file_snapshot<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        path: &str,
    ) -> Result<Vec<u8>, ProcessError> {
        let unavailable = || ProcessError::new("PROCESS_LOG_UNAVAILABLE");
        let reply = self
            .file_read(identity, current, path, 0, LOG_SNAPSHOT_BYTES + 1)
            .await?;
        if !reply.eof || reply.size > LOG_SNAPSHOT_BYTES || reply.bytes.len() as u64 != reply.size {
            return Err(unavailable());
        }
        let after = self.file(identity, current, path, None).await?;
        if after["size"].as_u64() != Some(reply.size) {
            return Err(unavailable());
        }
        Ok(reply.bytes)
    }

    pub(crate) async fn authorize_snapshot<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        path: &str,
    ) -> Result<(), ProcessError> {
        // Exercise the existing read grant without using the newly read byte.
        self.file_read(identity, current, path, 0, 1).await?;
        self.file(identity, current, path, None).await?["size"]
            .as_u64()
            .ok_or_else(ProcessError::protocol)?;
        Ok(())
    }

    async fn file_read<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<super::http::InlineRead, ProcessError> {
        let reply: ReadResult = serde_json::from_value(
            self.file(identity, current, path, Some((offset, length)))
                .await?,
        )
        .map_err(|_| ProcessError::protocol())?;
        reply
            .into_inline(offset, length)
            .ok_or_else(ProcessError::protocol)
    }

    async fn file<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        path: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Value, ProcessError> {
        if identity.stable_device_id.as_deref() != Some(self.coordinates().0) {
            return Err(ProcessError::new("PROCESS_LOG_UNAVAILABLE"));
        }
        let os = match &self.binding {
            Binding::Local(device) => device.os(),
            Binding::Remote(device) => device.os(),
        };
        if os.absolute(path).is_none() {
            return Err(ProcessError::new("PROCESS_LOG_UNAVAILABLE"));
        }
        let result = match &self.binding {
            Binding::Local(device) => device
                .process_log_file(&request_id(), path, range, || authorize(current()))
                .await
                .map_err(|error| ProcessError::from_device(error, false)),
            Binding::Remote(device) => {
                let mut params = json!({"root":device.asset_root(), "path":path});
                let operation = if let Some((offset, length)) = range {
                    params["offset"] = json!(offset);
                    params["length"] = json!(length);
                    "file.read"
                } else {
                    "file.stat"
                };
                self.call(identity, current, operation, params, None)
                    .await
                    .and_then(|reply| {
                        if range.is_none()
                            && (reply["exists"].as_bool() != Some(true)
                                || reply["type"].as_str() != Some("file"))
                        {
                            return Err(ProcessError::new("PROCESS_LOG_UNAVAILABLE"));
                        }
                        Ok(reply)
                    })
            }
        };
        result.map_err(|error| {
            if error.code == "PATH_NOT_FOUND" {
                ProcessError::new("PROCESS_LOG_UNAVAILABLE")
            } else {
                error
            }
        })
    }

    async fn call<'a>(
        &self,
        identity: &BackgroundProcessIdentity,
        current: &(dyn Fn() -> PortFuture<'a, bool> + Sync),
        operation: &'static str,
        params: Value,
        deadline: Option<Instant>,
    ) -> Result<Value, ProcessError> {
        let id = request_id();
        let mutation = operation == "process.terminate";
        let result = match &self.binding {
            Binding::Local(device) if mutation => {
                device
                    .terminate_process(
                        &id,
                        params,
                        deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(10)),
                        || authorize(current()),
                    )
                    .await
            }
            Binding::Local(device) => {
                device
                    .process_observation(operation, &id, params, current(), None)
                    .await
            }
            Binding::Remote(device) => {
                let scope = scope(&self.principal, identity);
                let check = || -> PortFuture<'_, bool> { current() };
                device
                    .session_process_call(
                        ProcessAdmission {
                            scope: &scope,
                            current: &check,
                        },
                        &id,
                        operation,
                        params,
                        deadline,
                    )
                    .await
            }
        };
        result.map_err(|error| ProcessError::from_device(error, mutation))
    }
}

fn scope<'a>(principal: &'a DevicePrincipal, identity: &'a BackgroundProcessIdentity) -> Scope<'a> {
    Scope {
        principal,
        session_id: &identity.key.session_id,
        agent_id: &identity.key.agent_id,
    }
}

async fn authorize(current: impl Future<Output = bool>) -> Result<(), DeviceError> {
    if current.await {
        Ok(())
    } else {
        Err(DeviceError::before_send("AUTHORIZATION_REVOKED"))
    }
}

fn request_id() -> String {
    format!("process-{:032x}", rand::random::<u128>())
}



pub(crate) enum ProcessStatus {
    Current(CurrentStatus),
    RuntimeEnded(BackgroundProcessObservation),
}

pub(crate) struct CurrentStatus {
    pub(crate) running: bool,
    pub(crate) timing: BackgroundProcessTiming,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeEnded {
    process_id: String,
    device_id: String,
    runtime_instance_id: String,
    reason: String,
    wake: bool,
}

impl CurrentStatus {
    fn read(raw: Value, process: &str) -> Result<Self, ProcessError> {
        let malformed = ProcessError::protocol;
        if raw["process_id"] != process
            || raw.get("reason").is_some()
            || raw
                .get("exit_code")
                .is_none_or(|code| !code.is_null() && !code.is_i64())
            || raw["terminated"].as_bool().is_none()
            || raw["base_offset"]
                .as_u64()
                .zip(raw["next_offset"].as_u64())
                .is_none_or(|(base, next)| base > next || next > MAX_SAFE_INTEGER)
            || raw["log_complete"].as_bool().is_none()
            || raw["log_path"].as_str().is_none()
        {
            return Err(malformed());
        }
        let running = match raw["state"].as_str() {
            Some("running") => true,
            Some("exited" | "stopped") => false,
            Some("lost") => return Err(ProcessError::new("PROCESS_NOT_FOUND")),
            _ => return Err(malformed()),
        };
        let time = |key| match raw.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => value
                .as_f64()
                .filter(|time| time.is_finite() && *time >= 0.0)
                .map(Some)
                .ok_or_else(malformed),
        };
        let timing = BackgroundProcessTiming {
            started_at: time("started_at")?,
            finished_at: time("finished_at")?,
            duration_ms: time("duration_ms")?,
        };
        if (timing.finished_at.is_some() || timing.duration_ms.is_some())
            && (running
                || timing.started_at.is_none()
                || timing.finished_at.is_none()
                || timing.duration_ms.is_none())
        {
            return Err(malformed());
        }
        Ok(Self { running, timing })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogReceipt {
    mode: String,
    process_id: String,
    base_offset: u64,
    next_offset: u64,
    data_b64: String,
    exited: bool,
    #[serde(rename = "log_complete")]
    _log_complete: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopReceipt {
    process_id: String,
    status: String,
    exit_code: Value,
    terminated: bool,
}

fn stop_result(value: Value, process: &str) -> Result<&'static str, ProcessError> {
    let unknown = || ProcessError::new("RESULT_UNKNOWN");
    let receipt: StopReceipt = serde_json::from_value(value).map_err(|_| unknown())?;
    if receipt.process_id != process
        || (!receipt.exit_code.is_null() && !receipt.exit_code.is_i64())
    {
        return Err(unknown());
    }
    match receipt.status.as_str() {
        "stopped" if receipt.terminated => Ok("stopped"),
        "already_ended" => Ok("already_ended"),
        "not_found" if !receipt.terminated && receipt.exit_code.is_null() => Ok("already_ended"),
        _ => Err(unknown()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_requires_a_matched_receipt_with_a_confirmed_outcome() {
        let receipt = |id, status, terminated| json!({"process_id":id,"status":status,"exit_code":null,"terminated":terminated});
        for value in [
            receipt("original", "stopping", false),
            receipt("other", "stopped", true),
            receipt("original", "stopped", false),
        ] {
            assert_eq!(
                stop_result(value, "original").unwrap_err().code,
                "RESULT_UNKNOWN"
            );
        }
        assert_eq!(
            stop_result(receipt("original", "stopped", true), "original"),
            Ok("stopped")
        );
        assert_eq!(
            stop_result(receipt("original", "not_found", false), "original"),
            Ok("already_ended")
        );

        let lost = ProcessError::from_device(DeviceError::unconfirmed("DEVICE_UNREACHABLE"), true);
        assert_eq!(lost.code, "RESULT_UNKNOWN");
        assert!(!lost.verified_absence);
        let absent = ProcessError::from_device(
            DeviceError::verified_failure("PROCESS_NOT_FOUND", Certainty::NotExecuted),
            true,
        );
        assert!(absent.verified_absence);
    }
}
