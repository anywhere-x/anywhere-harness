use std::{error::Error, fmt};

#[derive(Debug)]
pub enum StoreError {
    AtCapacity,
    /// The provider identified a temporary failure of an uncommitted operation.
    Retryable(Box<dyn Error + Send + Sync>),
    /// Commit was issued, but the provider cannot determine its result.
    CommitUnknown(Box<dyn Error + Send + Sync>),
    /// The local producer stopped before it could start the write transaction.
    WriteCancelled,
    ConnectionLost,
    InvalidIdentity,
    UnverifiedProduct,
    Forbidden,
    AgentNotFound,
    TargetIsSubagent,
    TargetIsMainAgent,
    SessionArchived,
    LeaseDenied,
    /// At least one of the inputs offered to the Hook has left the inbox.
    BoundaryInputsChanged,
    /// A text-only final batch must first process an admitted compaction.
    PendingManualCompaction,
    RequestConflict,
    InconsistentState,
    UnsupportedJournalFormat,
    UnsupportedDatabase,
    SqliteSchemaVersionMismatch {
        found: i32,
        expected: i32,
    },
    /// The administration audit could not be committed; the whole product
    /// mutation rolled back with it (AM-05).
    AuditUnavailable,
    Backend(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AtCapacity => "storage admission capacity exhausted",
            Self::Retryable(_) => "temporary storage failure",
            Self::CommitUnknown(_) => "storage commit outcome is unknown",
            Self::WriteCancelled => "the producer cancelled the queued write",
            Self::ConnectionLost => "storage connection is no longer usable",
            Self::InvalidIdentity => "invalid admission identity",
            Self::UnverifiedProduct => "product authorization is no longer current",
            Self::Forbidden => "session belongs to another product",
            Self::AgentNotFound => "agent not found",
            Self::TargetIsSubagent => "product messages require a main agent",
            Self::TargetIsMainAgent => "single-subagent stop requires a subagent",
            Self::SessionArchived => "session is archived",
            Self::LeaseDenied => "the execution lease is no longer held",
            Self::BoundaryInputsChanged => "the frozen input batch has changed",
            Self::PendingManualCompaction => "an admitted manual compaction must be processed before the Run can complete",
            Self::RequestConflict => "request identifier already has a different fact",
            Self::InconsistentState => "stored session facts are inconsistent",
            Self::UnsupportedJournalFormat => "unsupported journal row format",
            Self::UnsupportedDatabase => "the database belongs to a different storage schema",
            Self::SqliteSchemaVersionMismatch { found, expected } => return write!(
                f,
                "SQLite schema version mismatch (found {found}, expected {expected}). Use a compatible engine or back up and upgrade the database."
            ),
            Self::AuditUnavailable => "the administration audit could not be written",
            Self::Backend(_) => "storage operation failed",
        })
    }
}

impl Error for StoreError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Backend(error) | Self::Retryable(error) | Self::CommitUnknown(error) => {
                Some(error.as_ref())
            }
            _ => None,
        }
    }
}

impl StoreError {
    pub(crate) fn backend(error: impl Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(error))
    }
}
