//! BP-01..11. Active registrations belong to their original tool call and Device Runtime.

use std::{future::Future, num::NonZeroU64};

use serde_json::{Map, Value};

use super::{
    ConfigProvenance, LeaseToken, MessageAdmission, ProductSource, ReceiptVersions, RunWriteGuard,
    StoreError, WakeTarget,
    internal_inbox::{BackgroundProcessNotice, InternalInboxMessage, RuntimeEndedNotice},
    valid_identifier,
};

pub use super::internal_inbox::{BackgroundProcessOutcome, BackgroundProcessTiming};

pub const BACKGROUND_PROCESS_PAGE: usize = 100;

/// The registry primary key and the exclusive cursor used by the recovery scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackgroundProcessKey {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub process_id: String,
}

impl BackgroundProcessKey {
    pub(crate) fn valid(&self) -> bool {
        [
            &self.product_id,
            &self.session_id,
            &self.agent_id,
            &self.process_id,
        ]
        .into_iter()
        .all(|id| valid_identifier(id))
    }
}

/// The full starting identity. `device_id` is the device selected at dispatch.
/// The separate stable device and Runtime are supplied by the authenticated receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackgroundProcessIdentity {
    pub key: BackgroundProcessKey,
    pub call_id: String,
    pub device_id: String,
    /// Historical registrations may lack the original authority coordinates.
    pub stable_device_id: Option<String>,
    pub runtime_instance_id: Option<String>,
}

impl BackgroundProcessIdentity {
    pub(crate) fn valid(&self) -> bool {
        self.key.valid()
            && valid_identifier(&self.call_id)
            && !self.device_id.bytes().any(|byte| byte.is_ascii_control())
            && self
                .stable_device_id
                .as_deref()
                .is_none_or(valid_identifier)
            && self
                .runtime_instance_id
                .as_deref()
                .is_none_or(valid_identifier)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BackgroundProcess {
    pub identity: BackgroundProcessIdentity,
    /// The workspace selected at start. Missing only on historical rows.
    pub workspace_id: Option<String>,
    pub note: String,
    /// Command text from the launching tool call; empty on historical rows.
    pub command: String,
    /// Working directory of the launching tool call; empty on historical rows.
    pub cwd: String,
    pub registered_at: f64,
}

/// The original workspace, execution call and Device coordinates are declared
/// by the producer of `tool.ended`.
#[derive(Clone, Copy)]
pub(crate) struct BackgroundProcessDeclaration<'a> {
    process_id: &'a str,
    execution_call_id: &'a str,
    workspace: &'a str,
    device_id: &'a str,
    stable_device_id: &'a str,
    runtime_instance_id: &'a str,
    note: &'a str,
    command: &'a str,
    cwd: &'a str,
    log_path: &'a str,
    started_at: Option<f64>,
}

impl<'a> BackgroundProcessDeclaration<'a> {
    pub(crate) fn decode(process: &'a Value, outcome: &str) -> Result<Self, StoreError> {
        let fields = process.as_object().ok_or(StoreError::RequestConflict)?;
        let text = |name| {
            fields
                .get(name)
                .and_then(Value::as_str)
                .ok_or(StoreError::RequestConflict)
        };
        let optional_text = |name| match fields.get(name) {
            None | Some(Value::Null) => Ok(""),
            Some(value) => value.as_str().ok_or(StoreError::RequestConflict),
        };
        let identity = |name| {
            text(name)
                .ok()
                .filter(|id| valid_identifier(id))
                .ok_or(StoreError::RequestConflict)
        };
        if outcome != "completed"
            || !matches!(text("reason")?, "budget" | "inbox")
            || fields.get("started_at").is_some_and(|time| {
                !time.is_null() && !time.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0)
            })
            || fields.keys().any(|name| {
                !matches!(
                    name.as_str(),
                    "process_id"
                        | "execution_call_id"
                        | "workspace"
                        | "device_id"
                        | "stable_device_id"
                        | "runtime_instance_id"
                        | "note"
                        | "command"
                        | "cwd"
                        | "log_path"
                        | "log_uri"
                        | "reason"
                        | "started_at"
                )
            })
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(Self {
            process_id: identity("process_id")?,
            execution_call_id: identity("execution_call_id")?,
            workspace: identity("workspace")?,
            device_id: identity("device_id")?,
            stable_device_id: identity("stable_device_id")?,
            runtime_instance_id: identity("runtime_instance_id")?,
            note: text("note")?,
            command: optional_text("command")?,
            cwd: optional_text("cwd")?,
            log_path: text("log_path")?,
            started_at: fields.get("started_at").and_then(Value::as_f64),
        })
    }

    pub(crate) fn registration(
        self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> BackgroundProcessStart {
        BackgroundProcessStart {
            identity: BackgroundProcessIdentity {
                key: BackgroundProcessKey {
                    product_id: product_id.to_owned(),
                    session_id: session_id.to_owned(),
                    agent_id: agent_id.to_owned(),
                    process_id: self.process_id.to_owned(),
                },
                call_id: self.execution_call_id.to_owned(),
                device_id: self.device_id.to_owned(),
                stable_device_id: Some(self.stable_device_id.to_owned()),
                runtime_instance_id: Some(self.runtime_instance_id.to_owned()),
            },
            workspace_id: self.workspace.to_owned(),
            note: self.note.to_owned(),
            command: self.command.to_owned(),
            cwd: self.cwd.to_owned(),
            log_path: (!self.log_path.is_empty()).then(|| self.log_path.to_owned()),
            started_at: self.started_at,
        }
    }
}

pub(crate) struct BackgroundProcessStart {
    pub(crate) identity: BackgroundProcessIdentity,
    pub(crate) workspace_id: String,
    pub(crate) note: String,
    pub(crate) command: String,
    pub(crate) cwd: String,
    pub(crate) log_path: Option<String>,
    pub(crate) started_at: Option<f64>,
}

/// Coordinates authenticated by the protocol exchange. For `RuntimeEnded`, use
/// the original Runtime declared inside the lifecycle result.
pub struct BackgroundProcessObservation {
    pub process_id: String,
    pub stable_device_id: String,
    pub runtime_instance_id: String,
}

/// Authenticated, terminal Device protocol evidence. A timeout, authorization
/// failure or Runtime mismatch supplies no value of this type.
pub enum BackgroundProcessTerminal {
    Exited {
        observation: BackgroundProcessObservation,
        exit_code: Option<i64>,
        terminated: bool,
        timing: BackgroundProcessTiming,
    },
    NotFound(BackgroundProcessObservation),
    /// Use only a matching `process.status` receipt declaring the original
    /// Runtime with `reason=runtime_ended, wake=false`.
    RuntimeEnded(BackgroundProcessObservation),
}

impl BackgroundProcessTerminal {
    pub const fn outcome(&self) -> BackgroundProcessOutcome {
        match self {
            Self::Exited {
                terminated: true, ..
            } => BackgroundProcessOutcome::Stopped,
            Self::Exited {
                exit_code: Some(0), ..
            } => BackgroundProcessOutcome::Completed,
            Self::Exited {
                exit_code: Some(_), ..
            } => BackgroundProcessOutcome::Failed,
            _ => BackgroundProcessOutcome::Lost,
        }
    }

    fn matches(&self, original: &BackgroundProcessIdentity) -> bool {
        let observation = match self {
            Self::Exited { observation, .. }
            | Self::NotFound(observation)
            | Self::RuntimeEnded(observation) => observation,
        };
        let stable = original.stable_device_id.as_ref();
        let runtime = original.runtime_instance_id.as_ref();
        if observation.process_id != original.key.process_id
            || !valid_identifier(&observation.stable_device_id)
            || !valid_identifier(&observation.runtime_instance_id)
        {
            return false;
        }
        if matches!(self, Self::RuntimeEnded(_)) {
            return stable == Some(&observation.stable_device_id)
                && runtime == Some(&observation.runtime_instance_id);
        }
        // Historical registrations may still close on explicit exit/NOT_FOUND.
        stable.is_none_or(|id| id == &observation.stable_device_id)
            && runtime.is_none_or(|id| id == &observation.runtime_instance_id)
    }

    pub const fn wake(&self) -> bool {
        !matches!(self, Self::RuntimeEnded(_))
    }

    fn timing(&self) -> BackgroundProcessTiming {
        match self {
            Self::Exited { timing, .. } => *timing,
            _ => BackgroundProcessTiming::default(),
        }
    }
}

/// A trusted waiter or stop tool's receipt. Presentation may carry a bounded
/// log summary and the authenticated log path, with no effect on settlement.
pub struct BackgroundProcessSettlement {
    pub expected: BackgroundProcessIdentity,
    pub terminal: BackgroundProcessTerminal,
    pub body: String,
}

impl BackgroundProcessSettlement {
    pub(crate) fn notice(
        &self,
        registered: &BackgroundProcess,
    ) -> Result<Option<InternalInboxMessage>, StoreError> {
        let original = &registered.identity;
        if self.expected != *original || !self.terminal.matches(original) {
            return Ok(None);
        }
        let outcome = self.terminal.outcome();
        let title = if registered.note.is_empty() {
            match outcome {
                BackgroundProcessOutcome::Completed => "completed",
                BackgroundProcessOutcome::Failed => "failed",
                BackgroundProcessOutcome::Stopped => "stopped",
                BackgroundProcessOutcome::Lost => "lost",
            }
        } else {
            &registered.note
        };
        let runtime_ended = if matches!(self.terminal, BackgroundProcessTerminal::RuntimeEnded(_)) {
            Some(RuntimeEndedNotice {
                stable_device_id: original
                    .stable_device_id
                    .as_deref()
                    .ok_or(StoreError::InconsistentState)?,
                runtime_instance_id: original
                    .runtime_instance_id
                    .as_deref()
                    .ok_or(StoreError::InconsistentState)?,
            })
        } else {
            None
        };
        InternalInboxMessage::background_process(BackgroundProcessNotice {
            process_id: &original.key.process_id,
            device_id: &original.device_id,
            call_id: &original.call_id,
            outcome,
            title,
            body: &self.body,
            wake: self.terminal.wake(),
            timing: self.terminal.timing(),
            runtime_ended,
        })
        .map(Some)
    }
}

#[derive(Debug, PartialEq)]
pub enum BackgroundSettlementOutcome {
    /// The registration is gone or belongs to a different start.
    Ignored,
    Settled {
        product_id: String,
        admission: MessageAdmission,
        projection: ReceiptVersions,
        directory_revision: i64,
        wake: Option<WakeTarget>,
    },
}

#[derive(Debug, Default, PartialEq)]
pub struct BackgroundProcessPage {
    pub processes: Vec<BackgroundProcess>,
    /// Resume after this key. `None` wraps the next maintenance pass.
    pub next_cursor: Option<BackgroundProcessKey>,
}

impl BackgroundProcessPage {
    pub(crate) fn new(processes: Vec<BackgroundProcess>, limit: usize) -> Self {
        let next_cursor = processes
            .last()
            .filter(|_| processes.len() == limit)
            .map(|process| process.identity.key.clone());
        Self {
            processes,
            next_cursor,
        }
    }
}

#[derive(Clone, Copy)]
pub struct AbandonBackgroundProcesses<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    /// `(agent_id, process_id)` entries from the user or an archive refusal.
    pub processes: &'a [(&'a str, &'a str)],
}

#[derive(Debug, PartialEq, Eq)]
pub struct BackgroundProcessRevision {
    pub agent_id: String,
    pub versions: ReceiptVersions,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct BackgroundAbandonment {
    /// Cancel these exact local waiters after commit, including across replacement races.
    pub removed: Vec<BackgroundProcessIdentity>,
    pub projections: Vec<BackgroundProcessRevision>,
    pub directory_revision: Option<i64>,
}

/// Private sealed routing configuration for an exact, active registration.
/// This read grants no execution lease and is separate from a Run's configuration.
pub struct BackgroundProcessConfig {
    pub config_seq: NonZeroU64,
    pub value: Map<String, Value>,
    pub provenance: ConfigProvenance,
}

pub(crate) type ProcessConfigRow = (i64, String, String, String, i64, i64);

impl BackgroundProcessConfig {
    pub(crate) fn verified(row: Option<ProcessConfigRow>) -> Result<Option<Self>, StoreError> {
        let Some((sequence, config, product, source, auth, key)) = row else {
            return Ok(None);
        };
        let Some(provenance) = ConfigProvenance::verify(&product, &source, auth, key) else {
            return Ok(None);
        };
        let config_seq = u64::try_from(sequence)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(StoreError::InconsistentState)?;
        let mut value: Map<String, Value> =
            serde_json::from_str(&config).map_err(|_| StoreError::InconsistentState)?;
        value.retain(|key, _| matches!(key.as_str(), "devices" | "workspaces"));
        Ok(Some(Self {
            config_seq,
            value,
            provenance,
        }))
    }
}

pub trait BackgroundProcessStore: Send + Sync {
    fn background_process(
        &self,
        key: &BackgroundProcessKey,
    ) -> impl Future<Output = Result<Option<BackgroundProcess>, StoreError>> + Send;

    /// Read the still-current routing configuration and verified product source
    /// for the original registration, in one read snapshot.
    fn background_process_config(
        &self,
        expected: &BackgroundProcessIdentity,
    ) -> impl Future<Output = Result<Option<BackgroundProcessConfig>, StoreError>> + Send;

    fn background_processes(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        limit: usize,
        after_process_id: Option<&str>,
    ) -> impl Future<Output = Result<BackgroundProcessPage, StoreError>> + Send;

    fn background_process_page(
        &self,
        limit: usize,
        after: Option<&BackgroundProcessKey>,
    ) -> impl Future<Output = Result<BackgroundProcessPage, StoreError>> + Send;

    /// Verify the current product and session owner, then abandon all named
    /// entries in one transaction. Missing records are successful no-ops.
    fn abandon_background_processes(
        &self,
        request: AbandonBackgroundProcesses<'_>,
    ) -> impl Future<Output = Result<BackgroundAbandonment, StoreError>> + Send;

    /// A successful stop may remove only the captured original registration,
    /// under the caller's still-active execution lease. Never acquire a lease here.
    fn abandon_background_process_exact(
        &self,
        expected: &BackgroundProcessIdentity,
        lease: &LeaseToken,
    ) -> impl Future<Output = Result<BackgroundAbandonment, StoreError>> + Send;

    /// Settlement is a session write without a Run lease. Check the local
    /// waiter's cancellation guard after acquiring the transaction's lock.
    fn settle_background_process(
        &self,
        settlement: BackgroundProcessSettlement,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<BackgroundSettlementOutcome, StoreError>> + Send;
}
