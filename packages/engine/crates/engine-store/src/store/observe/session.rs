use std::{collections::HashSet, fmt, future::Future};

use serde_json::{Map, Value, json};

use crate::store::{ProductSource, StoreError, valid_identifier};

use super::SubagentPageCursor;
use super::context::{ContextSnapshot, ContextWireInput};
use super::external_waits;
use super::input_result::InputReceiptStatus;
use super::redaction::{RawFields, raw_fields, selected_fields};
use super::timeline::{
    InboxItem, InboxSnapshot, JournalPage, Timeline, TimelineChanges, TimelineEntry,
};
use super::{MAX_JOURNAL_ROWS, MAX_STATUS_SESSIONS, MAX_TIMELINE_RUNS};
type Fields = Map<String, Value>;
use super::subagents::{SubagentPage, SubagentRow, SubagentsSnapshot};

#[derive(Debug)]
pub enum ObserveError {
    InvalidArgument,
    RunNotFound,
    ChangeLimitExceeded,
    FrameTooLarge,
    ContextTooLarge,
    Store(StoreError),
}

impl From<StoreError> for ObserveError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl fmt::Display for ObserveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument => f.write_str("invalid observation arguments"),
            Self::RunNotFound => f.write_str("run not found"),
            Self::ChangeLimitExceeded => {
                f.write_str("observation changes exceed the bounded batch")
            }
            Self::FrameTooLarge => f.write_str("observation snapshot exceeds the bounded frame"),
            Self::ContextTooLarge => f.write_str("current context exceeds the read limit"),
            Self::Store(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ObserveError {}

#[derive(Clone, Copy)]
pub struct ObserveTarget<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
}

impl ObserveTarget<'_> {
    pub(crate) fn validate(self) -> Result<(), ObserveError> {
        if !valid_identifier(self.session_id) || !valid_identifier(self.agent_id) {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(())
    }
}

/// The public observation selects the main agent when no target is supplied.
#[derive(Clone, Copy)]
pub struct SessionObservationTarget<'a> {
    pub session_id: &'a str,
    pub agent_id: Option<&'a str>,
}

impl<'a> SessionObservationTarget<'a> {
    // The session-only read accepts any valid identifier, including spaces.
    // Explicit observation targets additionally reject blank identifiers.
    pub(crate) fn main(session_id: &'a str) -> Result<Self, ObserveError> {
        if !valid_identifier(session_id) {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(Self {
            session_id,
            agent_id: None,
        })
    }

    pub(crate) fn validate(self) -> Result<(), ObserveError> {
        let valid = |id: &str| valid_identifier(id) && !id.trim().is_empty();
        if !valid(self.session_id) || self.agent_id.is_some_and(|id| !valid(id)) {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimelineCoordinate {
    pub seq: i64,
    pub idx: i64,
}

impl TimelineCoordinate {
    /// SV-02 accepts synthetic coordinates, including those beyond the storage integer range.
    pub fn parse(raw: &str) -> Result<Option<Self>, ObserveError> {
        let (seq, idx) = raw.split_once(':').ok_or(ObserveError::InvalidArgument)?;
        fn decimal(raw: &str) -> Result<Option<i64>, ObserveError> {
            if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(ObserveError::InvalidArgument);
            }
            let digits = raw.trim_start_matches('0');
            Ok(if digits.is_empty() {
                Some(0)
            } else {
                digits.parse().ok()
            })
        }
        let (seq, idx) = (decimal(seq)?, decimal(idx)?);
        Ok(match (seq, idx) {
            (Some(seq), Some(idx)) => Some(Self { seq, idx }),
            (Some(seq), None) => seq.checked_add(1).map(|seq| Self { seq, idx: 0 }),
            (None, _) => None,
        })
    }
}

impl fmt::Display for TimelineCoordinate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.seq, self.idx)
    }
}

#[derive(Clone, Copy)]
pub enum TimelineSelection<'a> {
    Page {
        runs: usize,
        /// `Some(None)` denotes a supplied, valid cursor above the stored range.
        before: Option<Option<TimelineCoordinate>>,
        expand_recent: usize,
    },
    Run {
        run_id: &'a str,
    },
}

impl TimelineSelection<'_> {
    pub(crate) fn validate(self) -> Result<(), ObserveError> {
        match self {
            Self::Page { runs, before, .. }
                if (1..=MAX_TIMELINE_RUNS).contains(&runs)
                    && before
                        .flatten()
                        .is_none_or(|coord| coord.seq >= 0 && coord.idx >= 0) =>
            {
                Ok(())
            }
            Self::Run { run_id } if valid_identifier(run_id) => Ok(()),
            _ => Err(ObserveError::InvalidArgument),
        }
    }
}

#[derive(Clone, Copy)]
pub struct JournalWindow {
    pub limit: u64,
    pub before_seq: Option<i64>,
}

impl JournalWindow {
    pub(crate) fn bounded(self) -> Result<(usize, Option<i64>), ObserveError> {
        if self.limit == 0 || self.before_seq.is_some_and(|seq| seq <= 0) {
            return Err(ObserveError::InvalidArgument);
        }
        Ok((self.limit.min(MAX_JOURNAL_ROWS) as usize, self.before_seq))
    }
}

#[derive(Clone, Copy)]
pub enum RevisionFloor {
    After(i64),
    AtLeast(i64),
    /// Continue an observation whose directory baseline is already available.
    ResumeAfter(i64),
    /// Continue a client cursor on a new server feed and seed its active children.
    AttachAfter(i64),
}

impl RevisionFloor {
    // Timeline revisions are non-negative integers. One exclusive boundary
    // covers both kinds of interval; AtLeast(0) includes revision zero.
    pub(crate) fn cards_after(self) -> Result<i64, ObserveError> {
        match self {
            Self::After(rev) | Self::ResumeAfter(rev) | Self::AttachAfter(rev) if rev >= 0 => {
                Ok(rev)
            }
            Self::AtLeast(rev) if rev >= 0 => Ok(rev - 1),
            _ => Err(ObserveError::InvalidArgument),
        }
    }

    pub(crate) fn directory_after(self) -> Option<i64> {
        match self {
            Self::ResumeAfter(revision) | Self::AttachAfter(revision) => Some(revision),
            _ => None,
        }
    }
}

/// For opening or continuing an authenticated observation connection (SV-03).
#[derive(Clone, Copy)]
pub enum ObserveAuthorization<'a> {
    Request(ProductSource<'a>),
    Established(ObservationSource<'a>),
}

/// Immutable authorization claims of an established connection. Original token expiry is
/// checked at opening. Every subsequent Store read still checks enabled and both versions.
#[derive(Clone, Copy)]
pub struct ObservationSource<'a> {
    pub(crate) product_id: &'a str,
    pub(crate) auth_version: i64,
    pub(crate) key_version: i64,
}

impl<'a> ObservationSource<'a> {
    pub fn from_authenticated(product: ProductSource<'a>) -> Self {
        Self {
            product_id: product.product_id,
            auth_version: product.product_auth_version,
            key_version: product.product_key_version,
        }
    }
}

/// Revisions from the same authorized image of the target's agent row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservationWatermark {
    pub revision: i64,
    pub timeline_reset_rev: i64,
}

impl ObservationWatermark {
    pub(crate) fn checked(revision: i64, timeline_reset_rev: i64) -> Result<Self, ObserveError> {
        if !(0..=revision).contains(&timeline_reset_rev) {
            return Err(StoreError::InconsistentState.into());
        }
        Ok(Self {
            revision,
            timeline_reset_rev,
        })
    }
}

/// The committed state and its observation position, read together on the
/// opening page. History-only pages do not carry an opening.
pub struct SessionTimelineOpening {
    pub main_agent_id: String,
    /// The main agent's public creation metadata when observing a child.
    pub session_metadata: Option<Map<String, Value>>,
    pub agent: AgentSnapshot,
    pub subagents: SubagentsSnapshot,
    pub subagents_after: Option<SubagentPageCursor>,
    pub inbox: InboxSnapshot,
    pub pending_blocks: external_waits::ExternalWaits,
    pub watermark: ObservationWatermark,
}

pub struct SessionTimelinePage {
    pub complete_run_ids: Vec<String>,
    pub opening: Option<SessionTimelineOpening>,
    pub items: Vec<TimelineEntry>,
    pub before: Option<TimelineCoordinate>,
}

/// Decoded after checking the cursor's product, session and operation at the API boundary.
#[derive(Clone, Copy)]
pub struct SessionHistoryCursor<'a> {
    pub agent_id: &'a str,
    pub timeline_reset_rev: i64,
    pub before: TimelineCoordinate,
}

impl SessionHistoryCursor<'_> {
    pub(crate) fn validate(self) -> Result<(), ObserveError> {
        if !valid_identifier(self.agent_id)
            || self.agent_id.trim().is_empty()
            || self.timeline_reset_rev < 0
            || self.before.seq < 0
            || self.before.idx < 0
        {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(())
    }

    pub(crate) fn is_current(
        self,
        target_agent_id: &str,
        watermark: ObservationWatermark,
    ) -> Result<bool, ObserveError> {
        if self.agent_id != target_agent_id {
            return Err(ObserveError::InvalidArgument);
        }
        Ok(self.timeline_reset_rev == watermark.timeline_reset_rev)
    }
}

pub enum SessionHistoryRead {
    Page {
        page: SessionTimelinePage,
        target_agent_id: String,
        watermark: ObservationWatermark,
    },
    Reset,
}

impl SessionTimelineOpening {
    pub fn into_snapshot(self, session_id: &str) -> Value {
        let mut snapshot = json!({"session_id": session_id, "lifecycle": "active", "main_agent_id": self.main_agent_id});
        let target_agent_id = self.agent.agent_id.clone();
        let mut target = self.agent;
        let metadata = if target_agent_id == self.main_agent_id {
            target.summary.metadata.take()
        } else {
            self.session_metadata
        };
        let last_activity_at = target.last_activity_at;
        apply_session_agent(&mut snapshot, &target_agent_id, &target.into_json(false));
        snapshot["agent_id"] = json!(target_agent_id);
        snapshot["rev"] = json!(self.watermark.revision);
        if let Some(metadata) = metadata {
            snapshot["metadata"] = Value::Object(metadata);
        }
        snapshot["subagents_rev"] = json!(self.subagents.rev);
        snapshot["subagents"] = json!(
            self.subagents
                .items
                .into_iter()
                .map(SubagentRow::into_json)
                .collect::<Vec<_>>()
        );
        snapshot["queued_inputs"] = json!(
            self.inbox
                .items
                .into_iter()
                .map(InboxItem::into_json)
                .collect::<Vec<_>>()
        );
        snapshot["pending_blocks"] = json!(self.pending_blocks.items);
        apply_session_status_summary(
            &mut snapshot,
            json!(last_activity_at),
            Some(&self.pending_blocks),
        );
        snapshot
    }
}

/// Build the sidebar summary from the same committed documents as the observation.
/// A delta can reuse the unchanged attention list from the preceding snapshot.
pub(crate) fn apply_session_status_summary(
    snapshot: &mut Value,
    last_activity_at: Value,
    waits: Option<&external_waits::ExternalWaits>,
) {
    if snapshot["main_agent_id"].is_null() || snapshot["agent_id"] != snapshot["main_agent_id"] {
        return;
    }
    let agent = &snapshot["agents"][0];
    let working = session_has_work(snapshot);
    let attention = waits.map_or_else(
        || snapshot["status_summary"]["attention"].clone(),
        |waits| {
            json!(sorted_status_attention(
                waits.session_status_attention().collect()
            ))
        },
    );
    snapshot["status_summary"] = json!({
        "rev": snapshot["rev"],
        "working": working,
        "agent_rev": agent["rev"],
        "last_completed": agent["last_completed"],
        "last_outcome": agent["last_outcome"],
        "last_activity_at": last_activity_at,
        "attention": attention,
    });
}

pub(crate) fn session_has_work(snapshot: &Value) -> bool {
    snapshot["agents"][0]["status"] == "running"
        || snapshot["subagents"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| matches!(row["status"].as_str(), Some("running" | "dispatched")))
        })
}

pub(crate) fn apply_subagent_upserts<'a>(
    snapshot: &mut Value,
    upserts: impl IntoIterator<Item = &'a Value>,
) {
    let rows = snapshot["subagents"]
        .as_array_mut()
        .expect("session directory");
    for item in upserts {
        let id = item["agent_id"].as_str().expect("validated child identity");
        match rows.binary_search_by(|row| row["agent_id"].as_str().unwrap_or_default().cmp(id)) {
            Ok(index) => rows[index] = item.clone(),
            Err(index) => rows.insert(index, item.clone()),
        }
    }
}

pub(crate) fn sync_subagent_directory_revision(snapshot: &mut Value) {
    snapshot["subagents_rev"] = if snapshot["subagents"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty())
    {
        snapshot["rev"].clone()
    } else {
        json!(0)
    };
}

pub(crate) fn session_update_snapshot(snapshot: &Value, upserts: &[&Value]) -> Value {
    let main = snapshot["agent_id"].is_string() && snapshot["agent_id"] == snapshot["main_agent_id"];
    let mut update = if main {
        json!({"subagent_changes": {"upsert": upserts, "remove": []}})
    } else {
        json!({})
    };
    // The directory is local reconstruction state. Only its changed rows
    // belong on the wire; never clone it just to discard that copy.
    update["snapshot"] = if main {
        Value::Object(snapshot.as_object().expect("main session snapshot").iter()
            .map(|(key, value)| (key.clone(), if key == "subagents" { Value::Array(Vec::new()) } else { value.clone() }))
            .collect())
    } else {
        snapshot.clone()
    };
    update
}

/// The session snapshot and an incremental replacement expose the same fields.
/// `document` is the already-filtered public agent document.
pub fn apply_session_agent(snapshot: &mut Value, agent_id: &str, document: &Value) {
    let status = &document["status"];
    let running = status == "running";
    let mut agent = json!({
        "agent_id": agent_id,
        "rev": document["rev"],
        "status": status,
        "suspended": document["suspended"],
        "stage": document["stage"],
        "tool_sources": document["tool_sources"],
        "inherited_subagents": document["inherited_subagents"],
        "context_usage": document["context_usage"],
    });
    if running && let Some(run_id) = document["run_id"].as_str() {
        agent["run_id"] = json!(run_id);
    }
    for (key, value) in [
        ("model_id", &document["model"]["id"]),
        ("thinking_level", &document["model"]["thinking_level"]),
        ("config_request_id", &document["config_request_id"]),
        ("last_title", &document["last_title"]),
        ("last_outcome", &document["last_outcome"]),
    ] {
        if let Some(text) = value.as_str() {
            agent[key] = json!(text);
        }
    }
    for key in ["model", "permission", "workspace", "last_completed", "run_usage", "session_usage", "last_call"] {
        if let Some(value) = document.get(key).filter(|value| value.is_object()) {
            agent[key] = value.clone();
        }
    }
    snapshot["activity"] = json!(if running { "running" } else { "idle" });
    snapshot["agents"] = json!([agent]);
}

pub trait ObserveStore: Send + Sync {
    fn session_subagents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        after: Option<SubagentPageCursor>,
    ) -> impl Future<Output = Result<Option<SubagentPage>, ObserveError>> + Send;

    fn session_input_status(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> impl Future<Output = Result<InputReceiptStatus, ObserveError>> + Send;

    /// Resolve and authorize one observation target and read its committed position.
    fn session_observation_watermark(
        &self,
        _auth: ObserveAuthorization<'_>,
        _target: SessionObservationTarget<'_>,
    ) -> impl Future<Output = Result<(String, ObservationWatermark), ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Resolve the target, validate the history generation and read the page from one image.
    fn session_observation_history(
        &self,
        _product: ProductSource<'_>,
        _target: SessionObservationTarget<'_>,
        _limit: usize,
        _expand_recent: usize,
        _before: Option<SessionHistoryCursor<'_>>,
    ) -> impl Future<Output = Result<SessionHistoryRead, ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Only public conversation cards, newest first, in one authorized main-agent snapshot.
    fn search_messages(
        &self,
        _product: ProductSource<'_>,
        _session_id: &str,
        _before: TimelineCoordinate,
        _limit: u16,
    ) -> impl Future<Output = Result<(i64, Vec<TimelineEntry>), ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Resolve the target and read the complete owned Run in one authorized snapshot.
    fn session_observation_run(
        &self,
        _product: ProductSource<'_>,
        _target: SessionObservationTarget<'_>,
        _run_id: &str,
    ) -> impl Future<Output = Result<Timeline, ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Locate the session's observation target and read its position from the same authorized image.
    fn session_watermark(
        &self,
        _auth: ObserveAuthorization<'_>,
        _session_id: &str,
    ) -> impl Future<Output = Result<(String, ObservationWatermark), ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Read the main agent's timeline and opening in one authorized snapshot.
    /// `before` is present for a history-only page and can denote a coordinate
    /// above the stored range.
    fn session_timeline(
        &self,
        _product: ProductSource<'_>,
        _session_id: &str,
        _limit: usize,
        _before: Option<Option<TimelineCoordinate>>,
    ) -> impl Future<Output = Result<SessionTimelinePage, ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// The next-generation status read (`POST /sessions/status/read`): one
    /// item per requested session, in request order after de-duplication.
    /// Every item of one request is read from the same authorized snapshot.
    fn session_status_read(
        &self,
        _product: ProductSource<'_>,
        _session_ids: &[String],
    ) -> impl Future<Output = Result<Vec<SessionStatusItem>, ObserveError>> + Send {
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    fn agents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
    ) -> impl Future<Output = Result<Vec<AgentSnapshot>, ObserveError>> + Send;

    fn timeline(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        selection: TimelineSelection<'_>,
    ) -> impl Future<Output = Result<Timeline, ObserveError>> + Send;

    fn context(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> impl Future<Output = Result<ContextSnapshot, ObserveError>> + Send;

    /// Capture the body-building inputs together with the authenticated context and revision.
    fn context_with_wire(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> impl Future<Output = Result<ContextSnapshot, ObserveError>> + Send;

    /// Compatibility for callers that need only the current revision.
    fn observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> impl Future<Output = Result<i64, ObserveError>> + Send {
        async move {
            Ok(self
                .observation_watermark_with_reset(auth, target)
                .await?
                .revision)
        }
    }

    /// Check current authorization and read both revisions from one SQL statement.
    fn observation_watermark_with_reset(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> impl Future<Output = Result<ObservationWatermark, ObserveError>> + Send;

    /// Authorize and read the committed documents and optional timeline delta in one snapshot.
    /// A batch that cannot be returned in full fails without advancing the caller's safe revision.
    fn timeline_changes(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
        floor: Option<RevisionFloor>,
    ) -> impl Future<Output = Result<TimelineChanges, ObserveError>> + Send;
}

/// Authorized journal pagination for the dedicated Debug endpoint.
pub trait DebugJournalStore: Send + Sync {
    fn journal(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        window: JournalWindow,
    ) -> impl Future<Output = Result<JournalPage, ObserveError>> + Send;
}

/// A bounded check for an already authenticated stream. Opening requests
/// retain their own expiry and must use the provider's point query.
#[derive(serde::Serialize)]
pub(crate) struct WatermarkCheck {
    pub(crate) product: String,
    pub(crate) session: String,
    pub(crate) agent: String,
    pub(crate) auth_version: i64,
    pub(crate) key_version: i64,
}

pub(crate) type WatermarkRow = Option<(Option<i64>, Option<i64>)>;

impl WatermarkCheck {
    pub(crate) fn for_batch(
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> Option<Self> {
        let ObserveAuthorization::Established(source) = auth else {
            return None;
        };
        if [source.product_id, target.session_id, target.agent_id]
            .iter()
            .any(|id| id.len() > crate::store::read_batch::MAX_IDENTIFIER_BYTES)
        {
            return None;
        }
        Some(Self {
            product: source.product_id.into(),
            session: target.session_id.into(),
            agent: target.agent_id.into(),
            auth_version: source.auth_version,
            key_version: source.key_version,
        })
    }
}

/// The query returns no row for an invalid principal and null columns when a
/// current product has no access to the requested hot agent.
pub(crate) fn authorized_watermark(
    row: WatermarkRow,
) -> Result<ObservationWatermark, ObserveError> {
    match row.ok_or(StoreError::UnverifiedProduct)? {
        (Some(revision), Some(reset)) => ObservationWatermark::checked(revision, reset),
        (None, None) => Err(StoreError::AgentNotFound.into()),
        _ => Err(StoreError::InconsistentState.into()),
    }
}

pub(crate) fn validated_sessions(session_ids: &[String]) -> Result<Vec<String>, ObserveError> {
    if session_ids.len() > MAX_STATUS_SESSIONS || session_ids.iter().any(|id| !valid_identifier(id))
    {
        return Err(ObserveError::InvalidArgument);
    }
    let mut seen = HashSet::new();
    Ok(session_ids
        .iter()
        .filter(|id| seen.insert(id.as_str()))
        .cloned()
        .collect())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentStatus {
    Idle,
    Running,
    Dispatched,
}

impl AgentStatus {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Dispatched => "dispatched",
        }
    }
}

pub struct AgentSummary {
    pub rev: i64,
    pub status: AgentStatus,
    pub run_id: Option<String>,
    pub suspended: bool,
    pub last_title: Option<String>,
    pub last_outcome: Option<String>,
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub last_completed: Option<CompletedRun>,
    pub metadata: Option<Fields>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct CompletedRun {
    pub run_id: String,
    pub outcome: String,
    pub ended_at: f64,
}

impl AgentSummary {
    pub fn into_json(self) -> Value {
        json!({
            "rev": self.rev,
            "metadata": self.metadata,
            "status": self.status.name(),
            "run_id": self.run_id,
            "suspended": self.suspended,
            "last_title": self.last_title,
            "last_outcome": self.last_outcome,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "last_completed": self.last_completed.map(|run| json!({
                "run_id": run.run_id, "outcome": run.outcome, "ended_at": run.ended_at,
            })),
        })
    }
}

pub use crate::store::tool_sources::ToolSourceSummary;

pub struct AgentSnapshot {
    pub agent_id: String,
    pub summary: AgentSummary,
    pub(crate) last_activity_at: Option<f64>,
    pub step: i64,
    pub tool_call_ids: Vec<String>,
    pub tool_sources: Vec<ToolSourceSummary>,
    pub inherited_subagents: Vec<crate::store::rewind_fork::InheritedSubagent>,
    pub config_request_id: Option<String>,
    pub model: Option<ModelSummary>,
    pub permission: Option<PermissionSummary>,
    pub workspace: Option<WorkspaceSummary>,
    pub context_usage: Option<ContextUsageSummary>,
    pub(crate) model_metrics: crate::store::model_metrics::ModelMetrics,
}

#[derive(serde::Deserialize, serde::Serialize)]

pub struct ModelSummary {
    pub id: Option<String>,
    pub name: String,
    pub provider: String,
    pub thinking_level: Option<String>,
}

pub struct PermissionSummary {
    pub preset: Option<String>,
    pub name: Option<String>,
    pub presence: String,
    pub attitude: String,
}

#[derive(serde::Serialize)]
pub struct WorkspaceSummary {
    id: String,
    cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd_uri: Option<String>,
    list: Vec<WorkspaceEntry>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct WorkspaceEntry {
    id: String,
    #[serde(rename(deserialize = "path"))]
    cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    root_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cwd_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    device: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

impl WorkspaceSummary {
    pub(crate) fn from_config(config: &RawFields<'_>) -> Option<Self> {
        #[derive(serde::Deserialize)]
        struct Declaration {
            active: String,
            list: Vec<WorkspaceEntry>,
        }

        let Declaration { active, mut list } =
            serde_json::from_str(config.get("workspaces")?.get()).ok()?;
        let state = config
            .get(crate::store::workspace::STATE)
            .map(|raw| serde_json::from_str::<crate::store::workspace::WorkspaceState>(raw.get()))
            .transpose()
            .ok()?;
        for entry in &mut list {
            entry.root_uri = entry
                .device
                .as_deref()
                .and_then(|id| crate::resource_locator::device_file_uri(id, &entry.cwd));
            if let Some(cwd) = state.as_ref().and_then(|state| state.cwd(&entry.id)) {
                entry.cwd = cwd.to_owned();
            }
            entry.cwd_uri = entry
                .device
                .as_deref()
                .and_then(|id| crate::resource_locator::device_file_uri(id, &entry.cwd));
        }
        if active.is_empty() {
            return None;
        }
        let current = list.iter().find(|entry| entry.id == active)?;
        Some(Self {
            id: active,
            cwd: current.cwd.clone(),
            cwd_uri: current.cwd_uri.clone(),
            list,
        })
    }
}

pub struct ContextUsageSummary {
    pub window: u64,
    pub compact_at: u64,
    pub used: Option<u64>,
    pub(crate) projection: Option<Box<ContextSnapshot>>,
    estimate: Option<ContextUsageEstimate>,
}

/// Read-time measurement. Only `used` in `ContextUsageSummary` is a stored baseline.
#[derive(Clone, Copy)]
pub struct ContextUsageEstimate {
    pub used: u64,
    pub complete: bool,
}

impl ContextUsageSummary {
    pub(crate) fn new(window: u64, compact_at: u64, used: Option<u64>) -> Self {
        Self {
            window,
            compact_at,
            used,
            projection: None,
            estimate: None,
        }
    }

    pub(crate) fn from_config(
        config: &RawFields<'_>,
        catalog: Option<&Fields>,
        used: Option<u64>,
    ) -> Option<Self> {
        let (window, ratio) = if let Some(catalog) = catalog {
            let context = catalog.get("context").and_then(Value::as_object);
            crate::store::compaction::effective_context_budget(context)
        } else {
            let context = raw_fields(config.get("context")?.get()).ok()?;
            let context = selected_fields(&context, &["window", "trigger_ratio"]);
            (
                context.get("window")?.as_u64()?,
                context.get("trigger_ratio")?.as_f64()?,
            )
        };
        Some(Self::new(
            window,
            (window as f64 * ratio).floor() as u64,
            used,
        ))
    }
}

impl AgentSnapshot {
    pub(crate) fn context_projection_source(
        &self,
        raw_config: Option<&str>,
        config_seq: i64,
        is_main: bool,
        session_id: &str,
        agent_id: &str,
    ) -> Option<ContextWireInput> {
        self.context_usage
            .as_ref()
            .filter(|usage| usage.used.is_none())?;
        ContextWireInput::from_effective_config(
            raw_config, config_seq, is_main, None, session_id, agent_id,
        )
        .ok()
        .flatten()
    }

    pub fn take_context_projection(&mut self) -> Option<Box<ContextSnapshot>> {
        self.context_usage.as_mut()?.projection.take()
    }

    pub fn set_context_estimate(&mut self, estimate: ContextUsageEstimate) {
        if let Some(usage) = self
            .context_usage
            .as_mut()
            .filter(|usage| usage.used.is_none())
        {
            usage.estimate = Some(estimate);
        }
    }

    pub fn into_json(self, include_agent_id: bool) -> Value {
        let current = self.model_metrics.current(self.summary.run_id.as_deref());
        let mut body = self.summary.into_json();
        let fields = body.as_object_mut().expect("agent summary is an object");
        if include_agent_id {
            fields.insert("agent_id".into(), json!(self.agent_id));
        }
        let stage = (!self.tool_call_ids.is_empty())
            .then(|| json!({"kind": "tool", "call_ids": self.tool_call_ids}));
        let model = self.model.map(|model| {
            let mut view = json!({"id": model.id, "name": model.name, "provider": model.provider});
            if let Some(thinking) = model.thinking_level {
                view["thinking_level"] = json!(thinking);
            }
            view
        });
        fields.extend(json!({
            "inherited_subagents": self.inherited_subagents,
            "step": self.step,
            "stage": stage,
            "tool_sources": self.tool_sources,
            "config_request_id": self.config_request_id,
            "pending_config": null,
            "model": model,
            "permission": self.permission.map(|p| json!({
                "preset": p.preset, "name": p.name, "presence": p.presence, "attitude": p.attitude,
            })),
            "workspace": self.workspace,
            "context_usage": self.context_usage.map(|u| {
                let estimate = u.estimate;
                let used = u.used.or(estimate.map(|estimate| estimate.used));
                json!({
                    "used": used, "window": u.window, "compact_at": u.compact_at,
                    "basis": if u.used.is_some() { "usage" } else { "estimate" },
                    "complete": u.used.is_some() || estimate.is_some_and(|estimate| estimate.complete),
                    "reason": used.is_none().then_some("projection_unavailable"),
                })
            }),
            "last_call": self.model_metrics.last_call,
            "run_usage": current,
            "session_usage": self.model_metrics.session.public(),
        }).as_object().expect("agent fields are an object").clone());
        body
    }
}

/// The session-level lifecycle the next-generation status read publishes.
///
/// It is read from the archive gate, never stored apart from it (AR-03): a
/// session is `Archived` exactly while `archive_block` holds a row for it
/// whose content is still packed. A cleared row is a purge marker and the
/// session no longer exists for any reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionLifecycle {
    Active,
    Archived,
}

impl SessionLifecycle {
    pub fn name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Archived => "archived",
        }
    }
}

/// One session's answer on the next-generation status read
/// (`POST /sessions/status/read`). The activity follows the Session's own
/// execution facts only: `Running` while at least one Run of this session has
/// started and not committed its terminal, `Idle` otherwise. Inputs that are
/// still queued do not make it `Running`.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionStatusRead {
    pub session_id: String,
    pub lifecycle: SessionLifecycle,
    pub activity: Activity,
    pub main_agent_id: String,
    pub pending_block_count: usize,
    pub summary: Option<SessionStatusSummary>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SessionStatusSummary {
    pub rev: i64,
    pub working: bool,
    pub agent_rev: i64,
    pub last_completed: Option<CompletedRun>,
    pub last_outcome: Option<String>,
    pub last_activity_at: Option<f64>,
    pub attention: Vec<SessionStatusAttention>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SessionStatusAttention {
    pub agent_id: String,
    pub block_id: String,
    pub kind: SessionStatusAttentionKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatusAttentionKind {
    Approval,
    Question,
}

/// A Session-level activity value (`running` or `idle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity {
    Idle,
    Running,
}

impl Activity {
    pub fn name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
        }
    }
}

impl SessionStatusRead {
    pub(crate) fn active(
        session_id: String,
        main_agent_id: String,
        rev: i64,
        last_activity_at: Option<f64>,
        main: AgentSummary,
        waits: external_waits::ExternalWaits,
    ) -> Self {
        let mut summary = SessionStatusSummary {
            rev,
            working: false,
            agent_rev: main.rev,
            last_completed: main.last_completed,
            last_outcome: main.last_outcome,
            last_activity_at,
            attention: Vec::new(),
        };
        summary.include_agent(main.status, &waits);
        Self {
            session_id,
            lifecycle: SessionLifecycle::Active,
            activity: if main.status == AgentStatus::Running {
                Activity::Running
            } else {
                Activity::Idle
            },
            main_agent_id,
            pending_block_count: waits.len(),
            summary: Some(summary),
        }
    }

    pub(crate) fn archived(session_id: String, main_agent_id: String) -> Self {
        Self {
            session_id,
            lifecycle: SessionLifecycle::Archived,
            activity: Activity::Idle,
            main_agent_id,
            pending_block_count: 0,
            summary: None,
        }
    }

    pub(crate) fn include_child(
        &mut self,
        status: AgentStatus,
        waits: external_waits::ExternalWaits,
    ) {
        if status == AgentStatus::Running {
            self.activity = Activity::Running;
        }
        self.pending_block_count += waits.len();
        self.summary
            .as_mut()
            .expect("active session")
            .include_agent(status, &waits);
    }

    pub fn into_json(self) -> Value {
        let mut value = json!({
            "session_id": self.session_id,
            "result": "ok",
            "lifecycle": self.lifecycle.name(),
            "activity": self.activity.name(),
            "main_agent_id": self.main_agent_id,
            "pending_block_count": self.pending_block_count,
        });
        if let Some(summary) = self.summary {
            value["summary"] = summary.into_json();
        }
        value
    }
}

impl SessionStatusSummary {
    pub(crate) fn include_agent(
        &mut self,
        status: AgentStatus,
        waits: &external_waits::ExternalWaits,
    ) {
        self.working |= status != AgentStatus::Idle;
        self.attention.extend(waits.session_status_attention());
    }

    pub(crate) fn into_json(mut self) -> Value {
        self.attention = sorted_status_attention(self.attention);
        json!(self)
    }
}

fn sorted_status_attention(mut items: Vec<SessionStatusAttention>) -> Vec<SessionStatusAttention> {
    items.sort_unstable_by(|a, b| (&a.agent_id, &a.block_id).cmp(&(&b.agent_id, &b.block_id)));
    items
}

/// One item of the next-generation status read: the session's status, or
/// `NotFound` for a session the product cannot see. The contract has no third
/// outcome: an archived session is visible with `lifecycle: "archived"`, and
/// an unknown, foreign, or permanently deleted session is `not_found`.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionStatusItem {
    Found(SessionStatusRead),
    NotFound { session_id: String },
}

impl SessionStatusItem {
    pub fn into_json(self) -> Value {
        match self {
            Self::Found(status) => status.into_json(),
            Self::NotFound { session_id } => {
                json!({"session_id": session_id, "result": "not_found"})
            }
        }
    }
}

macro_rules! timeline_kinds {
    ($($kind:ident => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum TimelineKind { $($kind),+ }

        impl TimelineKind {
            pub fn name(self) -> &'static str {
                match self { $(Self::$kind => $name),+ }
            }

            pub(crate) fn parse(kind: &str) -> Result<Self, StoreError> {
                match kind {
                    $($name => Ok(Self::$kind),)+
                    _ => Err(StoreError::InconsistentState),
                }
            }
        }
    };
}

timeline_kinds! {
    Run => "run",
    UserInput => "input.received",
    InboxMessage => "inbox.message",
    InputRejected => "input.rejected",
    ModelContent => "model.call.content",
    ModelReasoning => "model.call.reasoning",
    ToolProposal => "model.call.tool_call",
    ToolDispatch => "tool.dispatched",
    ToolEnd => "tool.ended",
    ApprovalStart => "approval.started",
    ApprovalEnd => "approval.ended",
    WaitStart => "wait.started",
    WaitEnd => "wait.ended",
    Compaction => "context.compaction",
    McpSourceWarning => "tools.resolved",
    SessionFork => "session.forked",
}
