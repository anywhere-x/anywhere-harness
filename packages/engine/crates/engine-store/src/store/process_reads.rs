//! DO-12/13. Product observations over committed process facts.

use std::future::Future;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::{
    StoreError,
    background_process::{
        BackgroundProcess, BackgroundProcessConfig, BackgroundProcessIdentity,
        BackgroundProcessKey, BackgroundProcessOutcome, BackgroundProcessTiming,
    },
    journal::checked_fields,
    observe::{ObserveAuthorization, ObserveError},
    valid_identifier,
};

pub trait ProcessReadStore: Send + Sync {
    fn process_directory(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
        read: ProcessDirectoryRead,
    ) -> impl Future<Output = Result<ProcessDirectoryResult, ObserveError>> + Send;

    /// Read a committed change set for the internal publication worker.
    fn process_directory_batch(
        &self,
        product_id: &str,
        session_id: &str,
        revision: i64,
    ) -> impl Future<Output = Result<Option<ProcessDirectoryBatch>, StoreError>> + Send;

    fn process_log_source(
        &self,
        auth: ObserveAuthorization<'_>,
        key: &BackgroundProcessKey,
        call_id: Option<&str>,
    ) -> impl Future<Output = Result<Option<ProcessLogSource>, ObserveError>> + Send;
}

pub const PROCESS_DIRECTORY_PAGE: i64 = 64;
pub const PROCESS_DIRECTORY_CATCHUP: i64 = 256;

#[derive(Clone, Copy)]
pub enum ProcessDirectoryRead {
    Open,
    Position,
    Page {
        generation: i64,
        registered: bool,
        before: i64,
    },
    Changes {
        generation: i64,
        after: i64,
    },
    Publish {
        revision: i64,
    },
}

impl ProcessDirectoryRead {
    pub(crate) fn validate(self, session: &str) -> Result<(), ObserveError> {
        let valid = match self {
            Self::Open | Self::Position => true,
            Self::Publish { .. } => false,
            Self::Page {
                generation, before, ..
            } => generation >= 0 && before > 0,
            Self::Changes { generation, after } => generation >= 0 && after >= generation,
        };
        if !valid_identifier(session) || !valid {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct ProcessDirectoryPosition {
    pub generation: i64,
    pub revision: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ProcessDirectoryBatch {
    pub generation: i64,
    pub revision: i64,
    pub entries: Vec<ProcessDirectoryChange>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ProcessDirectoryChange {
    #[serde(flatten)]
    pub record: ProcessRecord,
    pub revision: i64,
}

impl From<ProcessDirectoryEntry> for ProcessDirectoryChange {
    fn from(entry: ProcessDirectoryEntry) -> Self {
        Self {
            record: entry.record,
            revision: entry.revision,
        }
    }
}

pub enum ProcessDirectoryResult {
    Position(ProcessDirectoryPosition),
    Batch(Option<ProcessDirectoryBatch>),
    Open {
        position: ProcessDirectoryPosition,
        registered: ProcessDirectoryPage,
        history: ProcessDirectoryPage,
    },
    Page(ProcessDirectoryPage),
    Changes {
        position: ProcessDirectoryPosition,
        entries: Vec<ProcessDirectoryEntry>,
    },
    Reset,
}

pub(crate) fn publication_batch(
    result: Result<ProcessDirectoryResult, ObserveError>,
) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
    match result {
        Ok(ProcessDirectoryResult::Batch(batch)) => Ok(batch),
        Ok(ProcessDirectoryResult::Reset) | Err(ObserveError::Store(StoreError::AgentNotFound)) => {
            Ok(None)
        }
        Err(ObserveError::Store(error)) => Err(error),
        _ => Err(StoreError::InconsistentState),
    }
}

pub(crate) fn directory_batch(
    position: ProcessDirectoryPosition,
    entries: Vec<ProcessDirectoryEntry>,
) -> ProcessDirectoryResult {
    ProcessDirectoryResult::Batch(
        (!entries.is_empty() && entries.len() <= PROCESS_DIRECTORY_CATCHUP as usize).then(|| {
            ProcessDirectoryBatch {
                generation: position.generation,
                revision: position.revision,
                entries: entries
                    .into_iter()
                    .map(ProcessDirectoryChange::from)
                    .collect(),
            }
        }),
    )
}

pub struct ProcessDirectoryPage {
    pub entries: Vec<ProcessDirectoryEntry>,
    pub before: Option<i64>,
}

impl ProcessDirectoryPage {
    pub(crate) fn new(mut entries: Vec<ProcessDirectoryEntry>) -> Self {
        let before = if entries.len() > PROCESS_DIRECTORY_PAGE as usize {
            entries.pop();
            entries.last().map(|entry| entry.start_seq)
        } else {
            None
        };
        Self { entries, before }
    }
}

pub struct ProcessDirectoryEntry {
    pub start_seq: i64,
    pub revision: i64,
    pub record: ProcessRecord,
    pub registration: Option<BackgroundProcess>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ProcessRecord {
    #[serde(flatten)]
    pub entry: ProcessEntry,
    pub call_id: String,
    pub registered: bool,
    pub state: ProcessState,
    pub active: bool,
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub duration_ms: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ProcessEntry {
    pub agent_id: String,
    pub process_id: String,
    pub device: String,
    pub note: String,
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub cwd: String,
    pub registered_at: f64,
}

impl From<&BackgroundProcess> for ProcessEntry {
    fn from(row: &BackgroundProcess) -> Self {
        Self::new(
            &row.identity,
            row.note.clone(),
            row.command.clone(),
            row.cwd.clone(),
            row.registered_at,
        )
    }
}

impl ProcessEntry {
    fn new(
        identity: &BackgroundProcessIdentity,
        note: String,
        command: String,
        cwd: String,
        registered_at: f64,
    ) -> Self {
        Self {
            agent_id: identity.key.agent_id.clone(),
            process_id: identity.key.process_id.clone(),
            device: identity.device_id.clone(),
            note,
            command,
            cwd,
            registered_at,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessState {
    Running,
    Exited,
    Completed,
    Failed,
    Stopped,
    Lost,
    Unknown,
}

impl ProcessState {
    pub(crate) fn from_directory_outcome(value: Option<&str>) -> Result<Self, StoreError> {
        match value {
            None => Ok(Self::Unknown),
            Some("completed") => Ok(Self::Completed),
            Some("failed") => Ok(Self::Failed),
            Some("stopped") => Ok(Self::Stopped),
            Some("lost") => Ok(Self::Lost),
            Some(_) => Err(StoreError::InconsistentState),
        }
    }
}

impl From<BackgroundProcessOutcome> for ProcessState {
    fn from(value: BackgroundProcessOutcome) -> Self {
        match value {
            BackgroundProcessOutcome::Completed => Self::Completed,
            BackgroundProcessOutcome::Failed => Self::Failed,
            BackgroundProcessOutcome::Stopped => Self::Stopped,
            BackgroundProcessOutcome::Lost => Self::Lost,
        }
    }
}

impl ProcessRecord {
    pub fn apply_timing(&mut self, timing: BackgroundProcessTiming) {
        if let Some(started) = timing.started_at {
            self.started_at = Some(started);
        }
        if let (Some(started), Some(finished), Some(duration)) =
            (timing.started_at, timing.finished_at, timing.duration_ms)
        {
            self.started_at = Some(started);
            self.finished_at = Some(finished);
            self.duration_ms = Some(duration);
        }
    }
}

pub struct ProcessLogSource {
    pub identity: BackgroundProcessIdentity,
    pub workspace_id: Option<String>,
    pub log_path: Option<String>,
    pub handle_replaced: bool,
    pub config: Option<BackgroundProcessConfig>,
}

pub(crate) struct ProcessStart {
    pub(crate) identity: BackgroundProcessIdentity,
    pub(crate) seq: i64,
    pub(crate) workspace_id: Option<String>,
    pub(crate) log_path: Option<String>,
    pub(crate) note: String,
    pub(crate) command: String,
    pub(crate) cwd: String,
    pub(crate) occurred_at: f64,
    pub(crate) started_at: Option<f64>,
}

#[derive(Deserialize)]
struct Declaration {
    process_id: String,
    device_id: String,
    execution_call_id: Option<String>,
    stable_device_id: Option<String>,
    runtime_instance_id: Option<String>,
    workspace: Option<String>,
    log_path: Option<String>,
    #[serde(default)]
    note: String,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    cwd: Option<String>,
    started_at: Option<f64>,
}

impl ProcessStart {
    pub(crate) fn decode(
        product_id: &str,
        session: &str,
        fact: JournalFact,
    ) -> Result<Self, StoreError> {
        let fields = checked_fields(&fact.content, &fact.digest, fact.version)?;
        let field = |name| {
            fields
                .get(name)
                .copied()
                .ok_or(StoreError::InconsistentState)
        };
        let journal_call_id: String = decode(field("call_id")?)?;
        let declaration: Declaration = decode(field("background_process")?)?;
        let identity = BackgroundProcessIdentity {
            key: BackgroundProcessKey {
                product_id: product_id.to_owned(),
                session_id: session.to_owned(),
                agent_id: fact.agent,
                process_id: declaration.process_id,
            },
            device_id: declaration.device_id,
            call_id: declaration
                .execution_call_id
                .unwrap_or_else(|| journal_call_id.clone()),
            stable_device_id: declaration.stable_device_id,
            runtime_instance_id: declaration.runtime_instance_id,
        };
        if !identity.valid()
            || !valid_identifier(&journal_call_id)
            || !valid_identifier(&identity.device_id)
            || identity.stable_device_id.is_some() != identity.runtime_instance_id.is_some()
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self {
            identity,
            seq: fact.seq,
            occurred_at: fact.occurred_at,
            workspace_id: declaration.workspace,
            log_path: declaration.log_path.filter(|path| !path.is_empty()),
            note: declaration.note,
            command: declaration.command.unwrap_or_default(),
            cwd: declaration.cwd.unwrap_or_default(),
            started_at: declaration.started_at.filter(|time| *time >= 0.0),
        })
    }
}

pub(crate) struct JournalFact {
    pub(crate) agent: String,
    pub(crate) seq: i64,
    pub(crate) occurred_at: f64,
    pub(crate) version: i64,
    pub(crate) content: String,
    pub(crate) digest: String,
}

fn decode<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, StoreError> {
    serde_json::from_str(raw.get()).map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn select_log(
    registered: Option<&BackgroundProcess>,
    active: Option<&BackgroundProcess>,
    mut starts: Vec<ProcessStart>,
    newer_handle: bool,
    config: Option<BackgroundProcessConfig>,
) -> Option<ProcessLogSource> {
    if starts.len() > 1 {
        return None;
    }
    let declaration = starts.pop();
    let identity = match active {
        Some(row) => {
            if declaration.as_ref().is_some_and(|start| {
                start.identity.device_id != row.identity.device_id
                    || row
                        .identity
                        .stable_device_id
                        .as_ref()
                        .is_some_and(|actual| {
                            start.identity.stable_device_id.as_ref() != Some(actual)
                        })
                    || row
                        .identity
                        .runtime_instance_id
                        .as_ref()
                        .is_some_and(|actual| {
                            start.identity.runtime_instance_id.as_ref() != Some(actual)
                        })
            }) {
                return None;
            }
            row.identity.clone()
        }
        None => declaration.as_ref()?.identity.clone(),
    };
    let workspace_id = active.and_then(|row| row.workspace_id.clone()).or_else(|| {
        declaration
            .as_ref()
            .and_then(|start| start.workspace_id.clone())
    });
    let log_path = declaration.and_then(|start| start.log_path);
    let handle_replaced = newer_handle
        || registered.is_some_and(|row| {
            row.identity.call_id != identity.call_id
                && row.identity.stable_device_id == identity.stable_device_id
                && row.identity.runtime_instance_id == identity.runtime_instance_id
        });
    Some(ProcessLogSource {
        identity,
        workspace_id,
        log_path,
        handle_replaced,
        config,
    })
}

pub(crate) fn log_lookup(
    key: &BackgroundProcessKey,
    call_id: Option<&str>,
) -> Result<(), ObserveError> {
    if !key.valid() || call_id.is_some_and(|id| !valid_identifier(id)) {
        return Err(ObserveError::InvalidArgument);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{JournalFact, ProcessStart};
    use crate::store::journal::content_digest;
    use serde_json::json;

    #[test]
    fn historical_start_without_execution_call_id_uses_the_outer_call_id() {
        let content = json!({
            "call_id": "outer",
            "background_process": {
                "process_id": "p",
                "device_id": "device"
            }
        })
        .to_string();
        let start = ProcessStart::decode(
            "product",
            "session",
            JournalFact {
                agent: "agent".into(),
                seq: 1,
                occurred_at: 1.0,
                version: 1,
                digest: content_digest(&content),
                content,
            },
        )
        .unwrap();
        assert_eq!(start.identity.call_id, "outer");
        assert_eq!(start.command, "");
        assert_eq!(start.cwd, "");
    }

    #[test]
    fn start_declaration_preserves_command_and_cwd() {
        let content = json!({
            "call_id": "outer",
            "background_process": {
                "process_id": "p",
                "device_id": "device",
                "command": "npm run dev",
                "cwd": "/repo/app"
            }
        })
        .to_string();
        let start = ProcessStart::decode(
            "product",
            "session",
            JournalFact {
                agent: "agent".into(),
                seq: 1,
                occurred_at: 1.0,
                version: 1,
                digest: content_digest(&content),
                content,
            },
        )
        .unwrap();
        assert_eq!(start.command, "npm run dev");
        assert_eq!(start.cwd, "/repo/app");
    }
}
