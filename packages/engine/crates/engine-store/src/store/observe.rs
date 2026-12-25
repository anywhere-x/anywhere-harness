//! Committed public observations (SK-09, V-20, SV-01/02/14).
//! The SQLite adapter and future catch-up readers use the same projections.

use std::collections::BTreeMap;

use serde_json::{Map, Value, value::RawValue};

use super::StoreError;

pub mod docs;
pub(crate) mod input_result;
pub(crate) mod projection;
mod subagents;
pub(crate) mod tool_source_manifest;

pub use input_result::InputReceiptStatus;
pub(crate) use subagents::{DirectoryPlan, DirectoryProbe, DirectoryRows};
pub use subagents::{
    DispatchRun, SubagentPage, SubagentPageCursor, SubagentRow, SubagentsSnapshot,
};
pub(crate) use subagents::{
    answer_card_preview, changed_subagent_labels, completed_run_id, result_preview, subagent_labels,
};

pub(crate) const MAX_DEBUG_JOURNAL_ROW_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_DEBUG_JOURNAL_PAGE_BYTES: usize = 4 * MAX_DEBUG_JOURNAL_ROW_BYTES;

pub const MAX_STATUS_SESSIONS: usize = 200;
pub const DEFAULT_TIMELINE_RUNS: usize = 20;
pub const MAX_TIMELINE_RUNS: usize = 100;
pub const DEFAULT_SUBAGENT_PAGE: usize = 64;
pub const MAX_SUBAGENT_PAGE: usize = 100;
pub const DEFAULT_JOURNAL_ROWS: u64 = 100;
pub const MAX_JOURNAL_ROWS: u64 = 500;
pub const MAX_TIMELINE_CHANGES: usize = 512;
const PREVIEW_BYTES: usize = 4096;
/// The compaction card's handoff summary (and its failure/skip reason) gets a larger bounded
/// preview than a tool result: a five-section Markdown summary routinely exceeds 4 KiB, so it is
/// allowed up to 40 KiB before the same character-boundary clip and ellipsis apply. Still bounded.
pub(crate) const COMPACTION_PREVIEW_BYTES: usize = 40960;
const PREVIEW_MEMBERS: usize = 64;

type Fields = Map<String, Value>;
pub(crate) type RawFields<'a> = BTreeMap<String, &'a RawValue>;
const WORK_CARD_FORMAT_VERSION: i64 = 1;

mod context;
pub mod output_mask;
mod projection_fields;
mod redaction;
mod session;
mod timeline;

/// CF-30. The model-output mask builder a deployment wires into the providers.
/// Defined in [`crate::store::step_mask`] (the Store's per-step freezing and
/// memo live there) and re-exported here, where the `OutputMask` it builds is
/// defined, so every caller imports the pair from one place.
pub use crate::store::step_mask::OutputMaskFactory;
pub use context::ContextSnapshot;
pub(crate) use context::{ContextEntry, ContextSourceCard, ContextWireInput};
pub use output_mask::{OutputMask, runtime_shape};
pub(crate) use projection_fields::inbox_title_preview;
pub(crate) use projection_fields::{
    PublicFields, TextMode, expanded_journal_fields, inbox_content_preview, journal_fields,
    oversized_journal_fields, preview, preview_with_limit, public_message, timeline_fields,
};
pub(crate) use redaction::{
    ToolEndFact, catalog_observation_config, decode_message_field, decode_public_metadata,
    decode_timeline_card, journal_source, raw_fields, require_tool_result, selected_fields,
    stored_card_source, timeline_fact_source, tool_card_digest, validate_tool_card,
    verified_tool_end,
};
pub(crate) mod external_waits;
pub use session::{
    Activity, AgentSnapshot, AgentStatus, AgentSummary, CompletedRun, ContextUsageEstimate,
    ContextUsageSummary, DebugJournalStore, JournalWindow, ModelSummary, ObservationSource,
    ObservationWatermark, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
    PermissionSummary, RevisionFloor, SessionHistoryCursor, SessionHistoryRead, SessionLifecycle,
    SessionObservationTarget, SessionStatusAttention, SessionStatusAttentionKind,
    SessionStatusItem, SessionStatusRead, SessionStatusSummary, SessionTimelineOpening,
    SessionTimelinePage, TimelineCoordinate, TimelineSelection, WorkspaceSummary,
    apply_session_agent,
};
pub use session::{TimelineKind, ToolSourceSummary};
pub(crate) use session::{
    WatermarkCheck, WatermarkRow, apply_session_status_summary, apply_subagent_upserts,
    authorized_watermark, session_update_snapshot, sync_subagent_directory_revision,
    validated_sessions,
};
pub use timeline::{
    InboxItem, InboxSnapshot, JournalPage, JournalRow, Timeline, TimelineChanges, TimelineEntry,
    TimelineGroup,
};
