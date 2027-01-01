//! Database-independent contracts for engine facts.

pub mod admin;
pub(crate) mod admission;
pub mod ai_review;
pub(crate) mod archive;
pub mod background_process;
pub(crate) mod blocking;
pub(crate) mod catalog_config;
pub use catalog_config::{
    ModelReferenceError, SUBAGENT_MODEL_REFERENCE, SUBAGENT_MODEL_SELECTION, SelectedSubagentModel,
    SubagentModelError, SubagentModelPolicy, SubagentModelSelection,
    select_automatic_subagent_model, select_subagent_model, subagent_prompt_models,
    validate_shapes as validate_catalog_shapes,
};
pub(crate) mod commit;
pub(crate) mod model_metrics;
pub use model_metrics::average_output_rate;
pub mod compaction;
pub mod config_patch;
pub use config_patch::{ByteEqual, SecretEquivalence};
pub(crate) mod config_provenance;
/// The highest journal format version this build can read. Public so a test
/// can derive a future version from it (`READABLE_JOURNAL_FORMAT_VERSION + 1`)
/// instead of hard-coding a number that becomes legal at the next bump.
pub use journal::READABLE_JOURNAL_FORMAT_VERSION;
pub(crate) mod delivery;
pub mod device_endpoint;
mod error;
pub(crate) mod intake;
pub(crate) mod internal_inbox;
pub mod journal_registry;
pub mod notify;
pub(crate) mod journal;
pub(crate) mod lease;
pub mod observe;
pub mod process_reads;
pub(crate) mod read_batch;
pub(crate) mod start_queue;
pub(crate) mod product;
pub(crate) mod rewind_fork;
pub(crate) mod run;
mod run_observation;
pub mod session_gate;
pub(crate) mod stop;
pub mod step_mask;
pub(crate) mod tool_state;
pub(crate) mod tool_sources;
pub use tool_sources::{
    McpToolDeclaration, McpToolOperation, ToolCatalogue, ToolSourceBatch, ToolSourceMode,
    ToolSourceResolution, ToolSourceStatus, ToolSources, mcp_identifier,
};
pub use tool_state::{
    HOOK_STATE_PREFIX, ToolState, ToolStateChange, ToolStateEntry, anywhere_mcp_state,
    anywhere_mcp_state_change, hook_state, hook_state_change, hook_state_key,
    validate_hook_state_update,
};
pub mod subagent_directory;
pub mod subagent_status;
pub(crate) mod wake;
pub(crate) mod withdraw;

pub use admin::{
    AdminAccount, AdminAuditEvent, AdminLoginGate, AdminPasswordState, AdminProductFacts,
    AdminProductOutcome, AdminProductRow, AdminProductTarget, AdminReceipt, AdminSessionView, AdminStore,
    mutation_digest,
};
pub use admission::{
    CreateSessionWithBackground,
    CreationBackground, InboxReceipt, MAX_USER_IMAGE_BYTES, MAX_USER_IMAGE_COUNT,
    MAX_USER_IMAGE_TOTAL_BYTES, MessageAdmission, NewSession, NormalizedImage, PendingCompactionConfig,
    PendingMessagePreflight, PreDefaultContext,
    PreparedUserMessage, ProductSource, ReceiptVersions, ScheduledAdmission, ScheduledAdmissionStore,
    SessionAdmission, USER_IMAGE_MIME_TYPES,
};
pub use archive::{
    ArchiveError, ArchiveExpiryCursor, ArchivePurge, ArchiveSession,
    ArchiveStore, ArchiveTarget, ArchivedRun, ArchivedSession,
};
pub use blocking::{
    ApprovalAnswer, ApprovalConfig, ApprovalConfigScope, ApprovalEnd, ApprovalReviewer,
    ApprovedAction, BashExecution, BashSandboxPaths, BlockCheckpoint, BlockEnd,
    BlockInvalidArgument, BlockPatrolChange, BlockPatrolCursor, BlockPatrolKind, BlockPatrolPage,
    BlockResolution, BlockRun, BlockStart, BlockTarget, BlockingStore, ExternalWaitBlock,
    InboxWaitStatus, SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, SuspendOutcome, TIMEOUT_RESULT_MAX_CHARS, WaitAnswer, WaitEnd, WaitResult, WaitStart,
};
pub use commit::{
    ActiveToolCard, BOUNDARY_SOURCES, ENVIRONMENT_SOURCE, ModelCallOutcome, ReplayReceipt, RunCommit,
    RunCommitDelta, RunCommitOutcome, RunCommitRow, RunCommitStep, RunCommitStore, RunRowKind,
    boundary_source_key, environment_source_key,
};
pub use compaction::{
    ActiveContextEntry, CompactionArchive, CompactionHookNote,
    CompactionOperation, CompactionOutcome, CompactionProjection, CompactionReceipt,
    CompactionResult, CompactionScope, CompactionState, CompactionStore, CompactionTrigger,
    ContextCoordinate, ReactiveCompaction, RunPurpose, choose_compaction_cut,
};
pub use config_provenance::{
    ApprovalDispatchScope, ChildDispatchScope, ConfigProvenance, ConfigProvenanceScope,
    ConfigProvenanceStore,
};
pub use delivery::{
    ChildConfigUpdate, ChildDispatch, ChildPermission, ChildProgress, ChildResume,
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCommitStore, DeliveryCursor,
    DeliveryEffect, DeliveryFailure, DeliveryFault, DeliveryKind, DeliveryRoute, DeliveryScanBoundary, DeliveryStopScope,
    QueueSubagentStop, StopSubagentBy, StoppedDelivery, ToolDelivery, ToolDeliveryAction, WorkspaceFallback,
    child_agent_id_for, delivery_id_for, valid_agent_name, AGENT_NAME_MAX_BYTES, AGENT_NAME_MAX_CHARS,
};
pub use error::StoreError;
pub use internal_inbox::{
    AgentInboxOrigin, BackgroundProcessNotice, BackgroundProcessOrigin, BackgroundProcessOutcome,
    BackgroundProcessTiming, InboxOrigin, InternalInboxKind, InternalInboxMessage,
    InternalInboxReceipt, RuntimeEndedNotice,
};
pub use lease::{
    LeaseGrant, LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, PendingStop,
    current_lease_read_purpose, lease_read_scope,
};
pub use notify::NotifyConfigStore;
pub use product::{
    ProductAuthSnapshot, ProductRecord, ProductStatus, ProductStore, RotateExpected, RotateOutcome,
    RotationReceipt,
};
pub use rewind_fork::{
    ForkOutcome, RewindCommit, RewindForkError, RewindForkStore,
    RewindReceipt, RewindRejection, SessionFork, SessionRewind, TimelineReset,
};
pub use run::{
    BoundaryInjection, BoundaryIntake, BoundaryIntakeOutcome, BoundaryMessage, BoundaryProductInputKind, BoundarySnapshot, FailedStartReceipt, HookAppliedDraft, HookNotice, HookNoticeState, OpenRunMode, StartIntake,
    RunOpening, StartBoundary, has_step_boundary, has_stop_hook,
    ClaimedRun, ClosedStepSnapshot, CommittedTool, CommittedToolRewrite, CommittedToolState, LeaseClaim, OpenStepSnapshot, OpenedRun,
    OpenedRunKind, RunStartTransition, RunClaimStore, RunIntakeStore, RunSnapshot, RunVersion, RunWriteGuard, StepIntake,
    SubjectRow, SubjectSpan,
};
pub use run_observation::{RunObservationClosure, RunObservationStore, RunObservationTarget};
pub use session_gate::{SessionAdmissionGate, SessionAdmissionPermit};
pub use stop::{PARTIAL_SOURCE_LIVE_DISPLAY, PartialSource, StopAgent, StopInitiator, StopOutcome, StopPartialOutput, StopStore, tool_duration_ms};
pub use step_mask::OutputMaskFactory;
pub use wake::{RunnableCursor, RunnablePage, WakeLookup, WakeStore, WakeTarget};
pub use withdraw::{WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore};

pub(crate) fn valid_identifier(identifier: &str) -> bool {
    !identifier.is_empty() && !identifier.bytes().any(|byte| byte.is_ascii_control())
}

pub mod workspace;
