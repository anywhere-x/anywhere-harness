//! BL-23 and BL-27. Model-tool reads of a committed directory.

use std::{future::Future, sync::LazyLock};

use serde_json::Value;

use super::{
    ConfigProvenanceScope, LeaseToken, StoreError,
    blocking::projection::{PendingBlock, PendingKind},
    observe::{TimelineKind, decode_timeline_card, validate_tool_card},
    valid_identifier,
};

pub static SUBAGENT_PROGRESS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/03-tools/contracts/subagent-progress.json"
    )))
    .expect("valid subagent observation contract")
});

pub fn subagent_budget(key: &str) -> usize {
    SUBAGENT_PROGRESS["budgets"][key]
        .as_u64()
        .expect("declared subagent budget") as usize
}

#[derive(Clone, Default)]
pub struct DirectoryWindow {
    pub after: Option<String>,
    pub upper: Option<String>,
}

impl DirectoryWindow {
    pub(crate) fn validate(&self) -> Result<(), StoreError> {
        match (&self.after, &self.upper) {
            (None, None) => Ok(()),
            (Some(after), Some(upper))
                if valid_identifier(after) && valid_identifier(upper) && after <= upper =>
            {
                Ok(())
            }
            _ => Err(StoreError::InvalidIdentity),
        }
    }
}

pub struct DirectoryPage {
    pub agents: Vec<DirectoryAgent>,
    pub upper: Option<String>,
    pub total: i64,
}

pub struct DirectoryAgent {
    pub agent_id: String,
    pub definition_name: String,
    /// The child's own name, declared by the dispatch and fixed with it (BL-30).
    /// `None` on a row written before the name existed or before it was registered.
    pub agent_name: Option<String>,
    pub parent_call_id: String,
    pub state: &'static str,
    pub run_id: Option<String>,
    pub title: Option<String>,
    pub outcome: Option<String>,
    pub suspended: bool,
    pub awaiting: Vec<&'static str>,
    pub stop_reason: Option<Value>,
    pub work: Option<DirectoryWork>,
    /// The child's effective model identity from its committed configuration (BL-23, CF-23):
    /// product `id`, wire `name` and `thinking_level` only. `None` until the child exists.
    pub model: Option<Value>,
    /// Private inputs for text redaction. The model projection never serializes this field.
    pub redaction_sources: Vec<Value>,
}

pub struct DirectoryWork {
    pub item_id: String,
    pub kind: String,
    pub run_id: String,
    pub step: Option<i64>,
    pub seq: i64,
    pub idx: i64,
    pub rev: i64,
    pub last_seq: i64,
    pub occurred_at: f64,
    pub text: String,
}

pub trait SubagentDirectoryStore: Send + Sync {
    /// Freeze the child's refreshable template and permission source in the
    /// same snapshot, with the caller's current execution credential.
    fn child_resume_snapshot(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        child: &str,
    ) -> impl Future<Output = Result<ChildResumeSnapshot, StoreError>> + Send;

    /// Read a directory only after validating the caller and its dispatch
    /// credential in the same snapshot used for the page.
    fn subagent_directory(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        window: DirectoryWindow,
    ) -> impl Future<Output = Result<DirectoryPage, StoreError>> + Send;
}

pub struct ChildResumeSnapshot {
    pub definition_name: String,
    pub config: Option<serde_json::Map<String, Value>>,
    pub metadata: Option<serde_json::Map<String, Value>>,
}

pub(crate) type ChildResumeRow = (String, Option<String>, Option<String>, Option<String>);

// Before the first read the initial configuration is either in the inbox
// or still in the accepted creation delivery. The effective view wins once
// the child has read a configuration. Queued follow-ups never supply a template.
pub(crate) const CHILD_RESUME_SQL: &str = "SELECT a.definition_name,
    COALESCE(a.config, (SELECT i.config FROM inbox i
        WHERE i.session_id=a.session_id AND i.agent_id=a.agent_id AND i.kind='user_message'
        ORDER BY i.arrival LIMIT 1)),
    a.metadata, CASE WHEN a.creation_state='dispatched' THEN (SELECT d.content FROM delivery_outbox d
        WHERE d.session_id=a.session_id AND d.source_agent=a.parent_agent_id
        AND d.target_agent=a.agent_id AND d.kind='create_subagent' LIMIT 1) END
    FROM view_agent a WHERE a.session_id=$1 AND a.parent_agent_id=$2 AND a.product_id=$3
    AND a.agent_id=$4 AND a.creation_state IN ('dispatched','created')";

impl ChildResumeSnapshot {
    pub(crate) fn decode(row: ChildResumeRow) -> Result<Self, StoreError> {
        let (definition_name, config, metadata, pending_create) = row;
        let (config, metadata) = if let Some(raw) = pending_create {
            let super::delivery::AcceptedDelivery::CreateSubagent { dispatch, .. } =
                serde_json::from_str(&raw).map_err(|_| StoreError::InconsistentState)?
            else {
                return Err(StoreError::InconsistentState);
            };
            (Some(dispatch.config), Some(dispatch.permission.metadata()))
        } else {
            (
                config.as_deref().map(decode_object).transpose()?,
                metadata.as_deref().map(decode_object).transpose()?,
            )
        };
        Ok(Self {
            definition_name,
            config,
            metadata,
        })
    }
}

fn decode_object(raw: &str) -> Result<serde_json::Map<String, Value>, StoreError> {
    serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)
}

pub(crate) type AgentRow = (
    String,
    Option<String>,
    Option<String>,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
    Option<String>,
);

/// The extra row tells ListSubagents whether a continuation is needed.
pub(crate) struct DirectoryRead {
    pub sequence: i64,
    pub window: DirectoryWindow,
    pub limit: usize,
}

impl DirectoryRead {
    pub(crate) fn plan(
        caller: ConfigProvenanceScope<'_>,
        window: DirectoryWindow,
    ) -> Result<Self, StoreError> {
        window.validate()?;
        Ok(Self {
            sequence: caller.sequence().ok_or(StoreError::Forbidden)?,
            window,
            limit: subagent_budget("list_agents") + 1,
        })
    }
}

impl DirectoryPage {
    pub(crate) fn push_row(
        &mut self,
        row: AgentRow,
        run: Option<&str>,
        work: Option<WorkRow>,
    ) -> Result<(), StoreError> {
        let mut agent = DirectoryAgent::decode(row)?;
        if agent.run_id.is_some() {
            agent.set_run(run.ok_or(StoreError::InconsistentState)?)?;
            if let Some(work) = work {
                agent.set_work(work)?;
            }
        }
        self.agents.push(agent);
        Ok(())
    }

    pub(crate) fn authorized(
        product: &str, proof: (&str, i64, i64), window: DirectoryWindow, total: i64, highest: Option<String>,
    ) -> Result<Self, StoreError> {
        super::ConfigProvenance::verify(product, proof.0, proof.1, proof.2).ok_or(StoreError::Forbidden)?;
        Ok(Self { agents: Vec::new(), upper: window.upper.or(highest), total })
    }
}

pub(crate) const AGENT_FIELDS: &str = "a.agent_id, a.definition_name, a.parent_call_id, a.creation_state,
    a.status, a.run_id, a.last_title, a.task_title, a.last_outcome, a.blocks, a.config,
    a.blocks IS NOT NULL AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.product_id=a.product_id AND l.session_id=a.session_id AND l.agent_id=a.agent_id),
    a.agent_name";
pub(crate) const MYSQL_AGENT_FIELDS: &str = "a.agent_id COLLATE utf8mb4_0900_ai_ci,
    a.definition_name COLLATE utf8mb4_0900_ai_ci, a.parent_call_id COLLATE utf8mb4_0900_ai_ci,
    a.creation_state COLLATE utf8mb4_0900_ai_ci, a.status COLLATE utf8mb4_0900_ai_ci,
    a.run_id COLLATE utf8mb4_0900_ai_ci, a.last_title, a.task_title,
    a.last_outcome COLLATE utf8mb4_0900_ai_ci, a.blocks, a.config,
    a.blocks IS NOT NULL AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.product_id=a.product_id AND l.session_id=a.session_id AND l.agent_id=a.agent_id),
    a.agent_name";

impl DirectoryAgent {
    pub(crate) fn decode(row: AgentRow) -> Result<Self, StoreError> {
        let (
            agent_id,
            definition,
            parent_call,
            creation,
            status,
            run_id,
            title,
            task,
            outcome,
            blocks,
            config,
            suspended,
            agent_name,
        ) = row;
        let config = config.map(|raw| parse_object(&raw)).transpose()?;
        let model = config.as_ref().map(effective_model);
        let state = match (creation.as_str(), status.as_str()) {
            ("dispatched", "idle") if run_id.is_none() => "dispatched",
            ("created", "idle") => "idle",
            ("created", "running") if run_id.is_some() => "running",
            _ => return Err(StoreError::InconsistentState),
        };
        let mut awaiting = Vec::new();
        if let Some(blocks) = blocks {
            for block in serde_json::from_str::<Vec<PendingBlock>>(&blocks)
                .map_err(|_| StoreError::InconsistentState)?
            {
                awaiting.push(match block.kind {
                    PendingKind::Approval(_) => "approval",
                    PendingKind::ExternalWait => "wait",
                    PendingKind::InboxWait => "mailbox",
                });
            }
            awaiting.sort_unstable();
            awaiting.dedup();
        }
        Ok(Self {
            agent_id,
            definition_name: definition.ok_or(StoreError::InconsistentState)?,
            agent_name,
            parent_call_id: parent_call.ok_or(StoreError::InconsistentState)?,
            state,
            run_id,
            title: title.or(task),
            outcome,
            suspended,
            awaiting,
            stop_reason: None,
            work: None,
            model,
            redaction_sources: config.into_iter().collect(),
        })
    }

    pub(crate) fn set_run(&mut self, raw: &str) -> Result<(), StoreError> {
        let parsed = parse_object(raw)?;
        if let Some(reason) = parsed.get("stop_reason").filter(|reason| !reason.is_null()) {
            if !reason["kind"].is_string() || !reason["text"].is_string() {
                return Err(StoreError::InconsistentState);
            }
            self.stop_reason =
                Some(serde_json::json!({"kind":reason["kind"], "text":reason["text"]}));
        }
        Ok(())
    }

    pub(crate) fn set_work(&mut self, row: WorkRow) -> Result<(), StoreError> {
        let (item_id, kind, step, seq, idx, rev, last_seq, payload) = row;
        let run_id = self.run_id.clone().ok_or(StoreError::InconsistentState)?;
        if seq <= 0 || idx < 0 || last_seq < seq || rev < 0 {
            return Err(StoreError::InconsistentState);
        }
        let card_kind = TimelineKind::parse(&kind)?;
        let mut fields = decode_timeline_card(card_kind, Some(&run_id), &item_id, &payload)?;
        let occurred_at = fields
            .get("occurred_at")
            .and_then(Value::as_f64)
            .filter(|time| time.is_finite() && *time >= 0.0)
            .ok_or(StoreError::InconsistentState)?;
        if !fields.contains_key("work_format_version") {
            return Err(StoreError::InconsistentState);
        }
        let text = match card_kind {
            TimelineKind::ModelContent if !fields.contains_key("result_seq") => fields
                .get("content")
                .and_then(Value::as_str)
                .ok_or(StoreError::InconsistentState)?
                .to_owned(),
            TimelineKind::ToolProposal | TimelineKind::ToolDispatch
                if !fields.contains_key("result_seq") =>
            {
                tool_text(&fields, None)?
            }
            TimelineKind::ToolEnd
                if fields.get("result_seq").and_then(Value::as_i64) == Some(last_seq) =>
            {
                validate_tool_card(card_kind, Some(&run_id), &item_id, last_seq, &mut fields)?;
                tool_text(&fields, fields.get("outcome").and_then(Value::as_str))?
            }
            _ => return Err(StoreError::InconsistentState),
        };
        self.redaction_sources.push(Value::Object(fields));
        self.work = Some(DirectoryWork {
            item_id,
            kind,
            run_id,
            step,
            seq,
            idx,
            rev,
            last_seq,
            occurred_at,
            text,
        });
        Ok(())
    }
}

pub(crate) type WorkRow = (String, String, Option<i64>, i64, i64, i64, i64, String);
pub(crate) const WORK_KINDS: &str =
    "kind IN ('model.call.content','model.call.tool_call','tool.dispatched','tool.ended')";

fn parse_object(raw: &str) -> Result<Value, StoreError> {
    serde_json::from_str::<Value>(raw)
        .ok()
        .filter(Value::is_object)
        .ok_or(StoreError::InconsistentState)
}

/// The public model identity of a child's effective configuration (CF-23): the product's
/// `id` verbatim, the wire `name`, and the `thinking_level` in effect. No protocol, endpoint,
/// credential or request parameter is copied. A configuration without a model yields `null`.
fn effective_model(config: &Value) -> Value {
    let Some(model) = config.get("model").filter(|model| model.is_object()) else {
        return Value::Null;
    };
    let text = |key: &str| {
        model
            .get(key)
            .and_then(Value::as_str)
            .map(|value| Value::String(value.to_owned()))
            .unwrap_or(Value::Null)
    };
    serde_json::json!({
        "id": text("id"),
        "name": text("name"),
        "thinking_level": text("thinking_level"),
    })
}

fn tool_text(
    payload: &serde_json::Map<String, Value>,
    outcome: Option<&str>,
) -> Result<String, StoreError> {
    let name = payload
        .get("name")
        .and_then(Value::as_str)
        .ok_or(StoreError::InconsistentState)?;
    Ok(outcome.map_or_else(|| name.to_owned(), |outcome| format!("{name}: {outcome}")))
}
