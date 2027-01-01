//! The closed set of accepted cross-agent effects (O-01..O-11).

use std::{borrow::Cow, future::Future};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{
    CreationBackground, InternalInboxKind, InternalInboxMessage, InternalInboxReceipt,
    ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunRowKind, RunVersion,
    RunWriteGuard, SUBAGENT_MODEL_SELECTION, StoreError,
    commit::{PreparedRunCommit, projection::CommitPlan},
    internal_inbox::{AgentInboxOrigin, InboxOrigin},
    journal::{canonical_object, content_digest},
    valid_identifier,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryKind {
    CreateSubagent,
    Resume,
    SubagentMessage,
    ReturnResult,
    StopSubagent,
}

impl DeliveryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CreateSubagent => "create_subagent",
            Self::Resume => "resume",
            Self::SubagentMessage => "subagent_message",
            Self::ReturnResult => "return_result",
            Self::StopSubagent => "stop_subagent",
        }
    }
}

/// SA-14 hashes the exact session and call bytes separated by a single NUL.
pub fn child_agent_id_for(session_id: &str, call_id: &str) -> Result<String, StoreError> {
    if session_id.is_empty()
        || session_id.contains('\0')
        || call_id.is_empty()
        || call_id.contains('\0')
    {
        return Err(StoreError::InvalidIdentity);
    }
    let mut bytes = Sha256::new();
    bytes.update(session_id.as_bytes());
    bytes.update([0]);
    bytes.update(call_id.as_bytes());
    Ok(format!("c-{}", &format!("{:x}", bytes.finalize())[..12]))
}

pub fn delivery_id_for(
    session_id: &str,
    source_agent: &str,
    trigger_seq: u64,
    kind: DeliveryKind,
) -> String {
    format!(
        "d-{session_id}-{source_agent}-{trigger_seq}-{}",
        kind.as_str()
    )
}

pub(crate) fn product_stop_id(session_id: &str, parent: &str, child: &str, run_id: &str) -> String {
    format!("d-{session_id}-{parent}-stop-{child}-{run_id}")
}

pub(crate) fn declaration_digest(mut value: Value) -> String {
    value.sort_all_objects();
    format!("{:x}", Sha256::digest(value.to_string().as_bytes()))
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(
    tag = "permission_policy",
    content = "permission_fragment",
    rename_all = "snake_case"
)]
pub enum ChildPermission {
    Inherit,
    Custom(Map<String, Value>),
}

impl ChildPermission {
    pub(crate) fn metadata(&self) -> Map<String, Value> {
        match self {
            Self::Inherit => Map::from_iter([
                ("permission_policy".into(), json!("inherit")),
                ("permission_fragment".into(), Value::Null),
            ]),
            Self::Custom(fragment) => Map::from_iter([
                ("permission_policy".into(), json!("custom")),
                (
                    "permission_fragment".into(),
                    Value::Object(fragment.clone()),
                ),
            ]),
        }
    }
}

/// A complete configuration already derived and sealed by the trusted producer.
/// The Store still checks the declared definition against the parent's effective config.
#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChildDispatch {
    pub definition_name: String,
    /// The agent's own name, declared by the dispatch and stored verbatim (BL-30).
    /// `None` when the dispatch declared none and the template's display name is
    /// used. Display only: it takes no part in permission, model selection or
    /// template matching. A replay compares the same stored declaration, so the
    /// name can never differ between a delivery and its retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    /// `None` uses the first 50 characters of the task (SA-04).
    pub title: Option<String>,
    pub task: String,
    pub config: Map<String, Value>,
    pub permission: ChildPermission,
    /// Canonicalized before accepting the trigger. These start in `session.created`.
    pub background: Vec<Value>,
    pub workspaces: Option<Map<String, Value>>,
}

/// Serialized parts of the child's `session.created` fact. Providers resolve
/// the product and validate the target identity before materializing it.
pub(crate) struct ChildCreationFact {
    pub(crate) content: String,
    pub(crate) digest: String,
    metadata: Map<String, Value>,
}

impl ChildDispatch {
    pub(crate) fn creation_fact(
        &self,
        product_id: &str,
        parent_agent_id: &str,
        parent_call_id: &str,
        principal: Option<&Map<String, Value>>,
    ) -> Result<ChildCreationFact, StoreError> {
        let metadata = self.permission.metadata();
        let mut content = json!({
            "parent_agent_id": parent_agent_id,
            "parent_call_id": parent_call_id,
            "name": self.definition_name,
            "task_title": self.title,
            "product_id": product_id,
            "metadata": metadata,
        });
        if let Some(agent_name) = &self.agent_name {
            content["agent_name"] = json!(agent_name);
        }
        if let Some(principal) = principal {
            content["source_principal"] = json!(principal);
        }
        if let Some(workspaces) = &self.workspaces {
            content["workspaces"] = json!(workspaces);
        }
        if !self.background.is_empty() {
            content["messages"] = json!(self.background);
        }
        let content = canonical_object(content.as_object().ok_or(StoreError::InconsistentState)?);
        let digest = content_digest(&content);
        Ok(ChildCreationFact { content, digest, metadata })
    }
}

impl ChildCreationFact {
    pub(crate) fn metadata_json(&self) -> String {
        canonical_object(&self.metadata)
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFallback {
    pub workspaces: Map<String, Value>,
    pub state: Map<String, Value>,
}

/// CF-11 and SA-05. A named replacement model can be declared only in
/// `changed`. Workspace selection uses the separate conditional fallback.
#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChildConfigUpdate {
    pub changed: Map<String, Value>,
    pub removed: Vec<String>,
    pub workspace_fallback: Option<WorkspaceFallback>,
}

impl ChildConfigUpdate {
    pub(crate) fn validate(&mut self) -> Result<(), StoreError> {
        self.removed.sort_unstable();
        if self.removed.windows(2).any(|keys| keys[0] == keys[1])
            || self
                .removed
                .iter()
                .any(|key| self.changed.contains_key(key))
            || self
                .changed
                .iter()
                .any(|(key, value)| !valid_child_config_change(key, value))
            || self.removed.iter().any(|key| {
                matches!(
                    key.as_str(),
                    "model" | "workspaces" | "__delta__" | SUBAGENT_MODEL_SELECTION
                )
            })
        {
            return Err(StoreError::RequestConflict);
        }
        validate_config_secrets(&self.changed)
    }

    pub(crate) fn config(&self) -> Map<String, Value> {
        let mut result = Map::from_iter([
            ("__delta__".into(), Value::Bool(true)),
            ("changed".into(), Value::Object(self.changed.clone())),
            ("removed".into(), json!(self.removed)),
        ]);
        if let Some(fallback) = &self.workspace_fallback {
            result.insert("workspace_fallback".into(), json!(fallback));
        }
        result
    }
}

/// Apply a follow-up declaration to the target's latest configuration.
pub(crate) fn apply_child_config_delta(
    current: &Map<String, Value>,
    declaration: &Map<String, Value>,
) -> Result<Map<String, Value>, StoreError> {
    let changed = declaration
        .get("changed")
        .and_then(Value::as_object)
        .ok_or(StoreError::InconsistentState)?;
    let removed = declaration
        .get("removed")
        .and_then(Value::as_array)
        .ok_or(StoreError::InconsistentState)?;
    let mut full = current.clone();
    for key in removed {
        let key = key.as_str().ok_or(StoreError::InconsistentState)?;
        if matches!(key, "model" | "workspaces" | SUBAGENT_MODEL_SELECTION)
            || changed.contains_key(key)
        {
            return Err(StoreError::InconsistentState);
        }
        full.remove(key);
    }
    for (key, value) in changed {
        if !valid_child_config_change(key, value) {
            return Err(StoreError::InconsistentState);
        }
        full.insert(key.clone(), value.clone());
    }
    if !changed.contains_key("model") {
        let current_context = current.get("context").and_then(Value::as_object);
        let window = current_context.and_then(|context| context.get("window"));
        let sealed_context = current_context.filter(|context| context.contains_key("$secret"));
        if let Some(sealed_context) = sealed_context {
            full.insert("context".into(), Value::Object(sealed_context.clone()));
        } else if let Some(context) = full
            .get_mut("context")
            .and_then(Value::as_object_mut)
            .filter(|context| !context.contains_key("$secret"))
        {
            context.remove("window");
            if let Some(window) = window {
                context.insert("window".into(), window.clone());
            }
        } else if let Some(window) = window {
            full.insert("context".into(), json!({"window": window}));
        }
    }
    Ok(full)
}

fn valid_child_config_change(key: &str, value: &Value) -> bool {
    match key {
        "workspaces" | "__delta__" | SUBAGENT_MODEL_SELECTION => false,
        "model" => value
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|name| !name.trim().is_empty()),
        _ => true,
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChildResume {
    pub child_agent_id: String,
    pub title: String,
    pub body: String,
    pub update: ChildConfigUpdate,
    pub permission: ChildPermission,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChildProgress {
    pub title: String,
    pub body: String,
    pub wake: bool,
}

/// Only `tool.dispatched` may accept one of these declarations. The Store derives
/// both the source and the delivery identity from the committed Run and row.
#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum ToolDeliveryAction {
    CreateSubagent(ChildDispatch),
    Resume(ChildResume),
    SubagentMessage(ChildProgress),
    StopSubagent { child_agent_id: String },
}

impl ToolDeliveryAction {
    pub(crate) fn prepare(&self) -> Result<Self, StoreError> {
        let mut action = self.clone();
        match &mut action {
            Self::CreateSubagent(dispatch) => {
                if !valid_identifier(&dispatch.definition_name)
                    || dispatch.config.contains_key("__delta__")
                {
                    return Err(StoreError::RequestConflict);
                }
                validate_config_secrets(&dispatch.config)?;
                validate_config_secrets(&dispatch.permission.metadata())?;
                let background = CreationBackground::new(std::mem::take(&mut dispatch.background))?;
                dispatch.background = background
                    .messages()
                    .iter()
                    .map(|raw| {
                        serde_json::from_str(raw.get())
                            .expect("validated creation background is JSON")
                    })
                    .collect();
                if dispatch.title.as_deref().is_none_or(str::is_empty) {
                    dispatch.title = Some(dispatch.task.chars().take(50).collect());
                }
            }
            Self::Resume(resume) => {
                if !valid_identifier(&resume.child_agent_id) || resume.title.trim().is_empty() {
                    return Err(StoreError::RequestConflict);
                }
                resume.update.validate()?;
                validate_config_secrets(&resume.permission.metadata())?;
            }
            Self::SubagentMessage(message) if message.title.trim().is_empty() => {
                return Err(StoreError::RequestConflict);
            }
            Self::StopSubagent { child_agent_id } if !valid_identifier(child_agent_id) => {
                return Err(StoreError::InvalidIdentity);
            }
            _ => {}
        }
        Ok(action)
    }
}

/// BL-30, the single definition of a valid **declared** agent name: the name a
/// model passes to `DispatchSubagent`. The producer trims it and refuses it
/// before anything is dispatched. It does not govern the fallback: when no name
/// is declared the template's display name is used as is, because that name is
/// product configuration the admission already accepted, not model input.
pub fn valid_agent_name(name: &str) -> bool {
    let trimmed = name.trim();
    !trimmed.is_empty()
        && trimmed.chars().count() <= AGENT_NAME_MAX_CHARS
        && trimmed.len() <= AGENT_NAME_MAX_BYTES
        // Control characters, plus the Unicode line and paragraph separators
        // that break a line without being in the control class. A name is shown
        // to the model inside ListSubagents text, so neither may ride along.
        && !trimmed
            .chars()
            .any(|character| character.is_control() | is_unicode_line_break(character))
        && trimmed == name
}

fn is_unicode_line_break(character: char) -> bool {
    matches!(character, '\u{2028}' | '\u{2029}')
}

/// BL-30: at most 64 characters after trimming.
pub const AGENT_NAME_MAX_CHARS: usize = 64;
/// BL-30: at most 64 UTF-8 bytes after trimming.
pub const AGENT_NAME_MAX_BYTES: usize = 64;

/// Reject transport envelopes and cleartext at closed-list secret positions in
/// the producer's normalized config. This checks shape and never opens a secret.
fn validate_config_secrets(config: &Map<String, Value>) -> Result<(), StoreError> {
    fn check(value: &Value, path: &mut Vec<String>) -> bool {
        let path_keys = path.iter().map(String::as_str).collect::<Vec<_>>();
        let closed = matches!(
            path_keys.as_slice(),
            ["model", "api_key"]
                | ["subagents", "model", "api_key"]
                | ["permission", "reviewer", "model", "api_key"]
                | ["permission_fragment", "reviewer", "model", "api_key"]
                | ["devices", "list", "token"]
                | ["hooks", _, "hooks", "auth_secret"]
        );
        if let Some(fields) = value.as_object() {
            if let Some(envelope) = fields.get("$secret") {
                return fields.len() == 1
                    && envelope.as_object().is_some_and(|envelope| {
                        envelope.len() == 3
                            && ["kid", "nonce", "ct"].into_iter().all(|key| {
                                envelope
                                    .get(key)
                                    .and_then(Value::as_str)
                                    .is_some_and(|value| !value.is_empty())
                            })
                    });
            }
            if fields.contains_key("$enc") || closed {
                return false;
            }
            return fields.iter().all(|(key, value)| {
                path.push(key.clone());
                let safe = check(value, path);
                path.pop();
                safe
            });
        }
        if closed {
            return false;
        }
        value
            .as_array()
            .is_none_or(|items| items.iter().all(|item| check(item, path)))
    }
    if check(&Value::Object(config.clone()), &mut Vec::new()) {
        Ok(())
    } else {
        Err(StoreError::RequestConflict)
    }
}

#[derive(Clone, Copy)]
pub struct ToolDelivery<'a> {
    pub dispatch_source_key: &'a str,
    pub action: &'a ToolDeliveryAction,
}

pub(crate) struct PreparedToolDelivery {
    pub(crate) source_key: String,
    pub(crate) digest: String,
    pub(crate) action: ToolDeliveryAction,
    pub(crate) call_id: String,
    pub(crate) child_id: Option<String>,
}

impl PreparedToolDelivery {
    /// Creation needs the locked source's parent, principal and definitions,
    /// even when this commit cannot share a transaction with another delivery.
    pub(crate) fn needs_child_dispatch_source(&self) -> bool {
        matches!(&self.action, ToolDeliveryAction::CreateSubagent(_))
    }
}

/// Normalize the explicit action and bind it to its exact dispatch row.
/// Every provider writes the returned fact and declaration together.
pub(crate) fn prepare_tool_delivery(
    request: RunCommit<'_>,
    delivery: ToolDelivery<'_>,
) -> Result<(PreparedRunCommit, PreparedToolDelivery), StoreError> {
    let mut request = PreparedRunCommit::try_from(request)?;
    let row = request
        .rows
        .iter_mut()
        .find(|row| row.source_key == delivery.dispatch_source_key)
        .filter(|row| row.kind == RunRowKind::ToolDispatched)
        .ok_or(StoreError::RequestConflict)?;
    let call_id = row.content["call_id"]
        .as_str()
        .ok_or(StoreError::RequestConflict)?
        .to_owned();
    let action = delivery.action.prepare()?;
    let child_id = if matches!(action, ToolDeliveryAction::CreateSubagent(_)) {
        let child = child_agent_id_for(&request.session_id, &call_id)?;
        row.content["child_agent_id"] = json!(child);
        row.serialized = canonical_object(
            row.content
                .as_object()
                .ok_or(StoreError::InconsistentState)?,
        );
        row.digest = content_digest(&row.serialized);
        Some(child)
    } else {
        None
    };
    let delivery = PreparedToolDelivery {
        source_key: row.source_key.clone(),
        digest: declaration_digest(json!(action)),
        action,
        call_id,
        child_id,
    };
    Ok((request, delivery))
}

/// Persistent definition facts carried by the locked source row.
pub(crate) enum ChildDispatchConfig<'a> {
    Full(Option<&'a str>),
    Definitions(Option<&'a str>),
}

pub(crate) struct ChildDispatchSource<'a> {
    pub(crate) product_id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) parent_agent_id: Option<&'a str>,
    pub(crate) principal: Option<&'a str>,
    pub(crate) config: ChildDispatchConfig<'a>,
}

pub(crate) struct ChildDispatchPlan {
    pub(crate) child: ChildReservation,
    pub(crate) outbox: PlannedDelivery,
}

pub(crate) struct ChildReservation {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) parent_agent_id: String,
    pub(crate) parent_call_id: String,
    pub(crate) definition_name: String,
    /// BL-30. Fixed at dispatch so the reserved row already shows the name
    /// before `session.created` registers the child.
    pub(crate) agent_name: Option<String>,
    pub(crate) task_title: Option<String>,
    pub(crate) creation_state: &'static str,
    pub(crate) status: &'static str,
    pub(crate) subagent_change_rev: i64,
}

#[derive(PartialEq, Eq)]
pub(crate) struct PlannedDelivery {
    pub(crate) product_id: String,
    pub(crate) delivery_id: String,
    pub(crate) session_id: String,
    pub(crate) source_agent: String,
    pub(crate) target_agent: String,
    pub(crate) kind: String,
    pub(crate) content: String,
    pub(crate) source_principal: Option<String>,
}

impl PlannedDelivery {
    pub(crate) fn key(&self) -> (&str, &str) {
        (&self.product_id, &self.delivery_id)
    }

    pub(crate) fn check_existing(&self, actual: &Self) -> Result<(), StoreError> {
        if self == actual {
            Ok(())
        } else {
            Err(StoreError::RequestConflict)
        }
    }
}

pub(crate) fn validate_child_dispatch_group(plans: &[ChildDispatchPlan]) -> Result<(), StoreError> {
    let Some(first) = plans.first() else {
        return Ok(());
    };
    if plans.len() > super::commit::queue::MAX_CLOSES {
        return Err(StoreError::AtCapacity);
    }
    let mut sessions = std::collections::HashSet::with_capacity(plans.len());
    let mut keys = std::collections::HashSet::with_capacity(plans.len());
    for plan in plans {
        if plan.child.product_id != first.child.product_id
            || !sessions.insert(plan.child.session_id.as_str())
        {
            return Err(StoreError::InconsistentState);
        }
        if !keys.insert(plan.outbox.key()) {
            // The grouped attempt rolls back and callers retry in isolation.
            return Err(StoreError::RequestConflict);
        }
    }
    Ok(())
}

pub(crate) fn check_child_reservations(expected: usize, inserted: u64) -> Result<(), StoreError> {
    if inserted == expected as u64 {
        Ok(())
    } else {
        Err(StoreError::RequestConflict)
    }
}

/// Validate the locked source and plan both writes at the dispatch's committed
/// coordinates. The reservation becomes a created agent only on delivery apply.
pub(crate) fn plan_child_dispatch(
    source: ChildDispatchSource<'_>,
    seq: u64,
    revision: i64,
    dispatch: &PreparedToolDelivery,
) -> Result<ChildDispatchPlan, StoreError> {
    if let Some(raw) = source.principal {
        let _: Map<String, Value> =
            serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    }
    if source.parent_agent_id.is_some() {
        return Err(StoreError::Forbidden);
    }
    let ToolDeliveryAction::CreateSubagent(data) = &dispatch.action else {
        return Err(StoreError::InconsistentState);
    };
    let child_id = dispatch
        .child_id
        .as_deref()
        .ok_or(StoreError::InconsistentState)?;
    let definitions = match source.config {
        ChildDispatchConfig::Full(raw) => {
            let mut config: Map<String, Value> =
                serde_json::from_str(raw.ok_or(StoreError::InconsistentState)?)
                    .map_err(|_| StoreError::InconsistentState)?;
            config.remove("subagents").unwrap_or(Value::Null)
        }
        ChildDispatchConfig::Definitions(raw) => {
            serde_json::from_str(raw.ok_or(StoreError::RequestConflict)?)
                .map_err(|_| StoreError::InconsistentState)?
        }
    };
    let matches = |item: &Value| {
        item.get("name").and_then(Value::as_str) == Some(data.definition_name.as_str())
    };
    let known = match &definitions {
        Value::Array(items) => items.iter().any(matches),
        Value::Object(items) => items.values().any(matches),
        _ => false,
    };
    if !known {
        return Err(StoreError::RequestConflict);
    }
    let action = AcceptedDelivery::CreateSubagent {
        dispatch: Box::new(data.clone()),
        parent_call_id: dispatch.call_id.clone(),
    };
    let kind = action.kind();
    Ok(ChildDispatchPlan {
        child: ChildReservation {
            product_id: source.product_id.to_owned(),
            session_id: source.session_id.to_owned(),
            agent_id: child_id.to_owned(),
            parent_agent_id: source.agent_id.to_owned(),
            parent_call_id: dispatch.call_id.clone(),
            definition_name: data.definition_name.clone(),
            agent_name: data.agent_name.clone(),
            task_title: data.title.clone(),
            creation_state: "dispatched",
            status: "idle",
            subagent_change_rev: revision,
        },
        outbox: PlannedDelivery {
            product_id: source.product_id.to_owned(),
            delivery_id: delivery_id_for(source.session_id, source.agent_id, seq, kind),
            session_id: source.session_id.to_owned(),
            source_agent: source.agent_id.to_owned(),
            target_agent: child_id.to_owned(),
            kind: kind.as_str().to_owned(),
            content: serde_json::to_string(&action).map_err(|_| StoreError::InconsistentState)?,
            source_principal: source.principal.map(str::to_owned),
        },
    })
}

/// Extra Store port used only by the orchestration producers. The plain Run
/// commit port keeps its existing inputs and behavior for ordinary tools.
pub trait DeliveryCommitStore: Send + Sync {
    fn commit_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
        guard: RunWriteGuard,
    ) -> impl Future<Output = Result<RunCommitOutcome, StoreError>> + Send;

    fn confirm_run_with_delivery(
        &self,
        request: RunCommit<'_>,
        delivery: ToolDelivery<'_>,
    ) -> impl Future<Output = Result<Option<ReplayReceipt>, StoreError>> + Send;
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopSubagentBy {
    User,
    Parent,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub(crate) enum AcceptedDelivery {
    CreateSubagent {
        dispatch: Box<ChildDispatch>,
        parent_call_id: String,
    },
    Resume(ChildResume),
    SubagentMessage(ChildProgress),
    ReturnResult(ChildProgress),
    StopSubagent {
        stopped_by: StopSubagentBy,
        run_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        hint_run_id: Option<String>,
    },
}

/// Facts from the locked child. Only a close without an answer needs the
/// potentially large previous candidate.
pub(crate) struct ChildResultSource {
    pub(crate) title: String,
    pub(crate) principal: Option<String>,
    pub(crate) prior: (Option<String>, Option<i64>),
}

/// SA-04. A missing write preserves both columns. A write with no text or
/// locator clears them, independently of the private result sent to the parent.
pub(crate) struct ChildAnswerWrite<'a> {
    pub(crate) text: Option<Cow<'a, str>>,
    pub(crate) answer_seq: Option<i64>,
    pub(crate) delivery: Option<PlannedDelivery>,
}

impl CommitPlan<'_> {
    pub(crate) fn child_answer_write(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        parent: Option<&str>,
        source: Option<ChildResultSource>,
    ) -> Result<Option<ChildAnswerWrite<'_>>, StoreError> {
        let Some(parent) = parent else { return Ok(None) };
        let answer = self.subagent_answer();
        let Some(terminal) = &self.terminal else {
            let Some((seq, text)) = answer else { return Ok(None) };
            return Ok(Some(ChildAnswerWrite {
                text: Some(Cow::Borrowed(text)),
                answer_seq: Some(i64::try_from(seq).map_err(|_| StoreError::InconsistentState)?),
                delivery: None,
            }));
        };
        let source = source.ok_or(StoreError::InconsistentState)?;
        let result = plan_child_result(
            session_id, agent_id, self.version.journal_seq, source.title,
            terminal.outcome, answer, source.prior,
        )?;
        Ok(Some(ChildAnswerWrite {
            text: result.preview.map(Cow::Owned),
            answer_seq: result.answer_seq,
            delivery: Some(PlannedDelivery {
                product_id: product_id.to_owned(),
                delivery_id: result.id,
                session_id: session_id.to_owned(),
                source_agent: agent_id.to_owned(),
                target_agent: parent.to_owned(),
                kind: result.action.kind().as_str().to_owned(),
                content: serde_json::to_string(&result.action).map_err(|_| StoreError::InconsistentState)?,
                source_principal: source.principal,
            }),
        }))
    }
}

pub(crate) struct ChildResultPlan {
    pub(crate) id: String,
    pub(crate) action: AcceptedDelivery,
    /// Bounded private text for the source row. The public directory reads the
    /// masked card at `answer_seq`, never this copy.
    pub(crate) preview: Option<String>,
    pub(crate) answer_seq: Option<i64>,
}

/// SA-04: an answer in the closing batch supersedes the stored answer, even
/// when empty. Failed and interrupted runs still return private text, but have
/// no public answer locator.
pub(crate) fn plan_child_result(
    session_id: &str,
    source_agent: &str,
    terminal_seq: u64,
    title: String,
    outcome: &str,
    answer: Option<(u64, &str)>,
    (prior_body, prior_seq): (Option<String>, Option<i64>),
) -> Result<ChildResultPlan, StoreError> {
    let title = match outcome {
        "completed" => title,
        "failed" => format!("{title} (run failed)"),
        "interrupted" => format!("{title} (stopped)"),
        _ => return Err(StoreError::InconsistentState),
    };
    let completed = outcome == "completed";
    let (body, answer_seq) = match answer {
        Some((seq, text)) => (
            text.to_owned(),
            completed
                .then(|| i64::try_from(seq).map_err(|_| StoreError::InconsistentState))
                .transpose()?,
        ),
        None => (prior_body.unwrap_or_default(), prior_seq.filter(|_| completed)),
    };
    let preview = completed.then(|| super::observe::result_preview(&body).to_owned());
    let action = AcceptedDelivery::ReturnResult(ChildProgress { title, body, wake: true });
    let id = delivery_id_for(session_id, source_agent, terminal_seq, action.kind());
    Ok(ChildResultPlan { id, action, preview, answer_seq })
}

impl AcceptedDelivery {
    pub(crate) fn kind(&self) -> DeliveryKind {
        match self {
            Self::CreateSubagent { .. } => DeliveryKind::CreateSubagent,
            Self::Resume(_) => DeliveryKind::Resume,
            Self::SubagentMessage(_) => DeliveryKind::SubagentMessage,
            Self::ReturnResult(_) => DeliveryKind::ReturnResult,
            Self::StopSubagent { .. } => DeliveryKind::StopSubagent,
        }
    }

    pub(crate) fn message(
        &self,
        id: &str,
        source_agent: &str,
        source_principal: Option<Map<String, Value>>,
    ) -> Option<InternalInboxMessage> {
        let mut message = InternalInboxMessage {
            source_key: id.to_owned(),
            request_id: id.to_owned(),
            kind: InternalInboxKind::UserMessage,
            title: String::new(),
            body: String::new(),
            wake: true,
            origin: InboxOrigin::Agent(AgentInboxOrigin {
                agent_id: source_agent.to_owned(),
            }),
            config: None,
            metadata: None,
            source_principal,
        };
        match self {
            Self::CreateSubagent { dispatch, .. } => {
                message.source_key.push_str("-inbox");
                message.title = dispatch.title.clone().expect("normalized before dispatch");
                message.body.clone_from(&dispatch.task);
                message.config = Some(dispatch.config.clone());
                message.metadata = Some(dispatch.permission.metadata());
            }
            Self::Resume(resume) => {
                message.title.clone_from(&resume.title);
                message.body.clone_from(&resume.body);
                message.config = Some(resume.update.config());
                message.metadata = Some(resume.permission.metadata());
            }
            Self::SubagentMessage(progress) | Self::ReturnResult(progress) => {
                message.kind = if matches!(self, Self::SubagentMessage(_)) {
                    InternalInboxKind::SubagentMessage
                } else {
                    InternalInboxKind::SubagentResult
                };
                message.title.clone_from(&progress.title);
                message.body.clone_from(&progress.body);
                message.wake = progress.wake;
            }
            Self::StopSubagent { .. } => return None,
        }
        Some(message)
    }
}

/// SK-05/O-01's sole triggerless admission. The Store captures the child's
/// current Run under the write lock and checks the verified product.
#[derive(Clone, Copy)]
pub struct QueueSubagentStop<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub child_agent_id: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DeliveryScanBoundary {
    pub now: f64,
    /// Maximum committed position. Zero means no position has been issued.
    pub recorded_through: i64,
    /// An independent ceiling for each interleaved sequence, sampled together.
    pub(crate) counters: Option<[i64; 32]>,
    // Only evidence for the current scan. Explicit cursor reads retain the
    // public sequence boundary even if its original snapshot was empty.
    no_due_work: bool,
}

pub(crate) const MAX_DELIVERIES: usize = 100;

impl DeliveryScanBoundary {
    pub(crate) fn page_size(
        self,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<usize, StoreError> {
        if limit != 0
            && (!self.now.is_finite()
                || self.recorded_through < 0
                || after
                    .is_some_and(|key| !key.next_attempt_at.is_finite() || key.recorded_seq < 1))
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(limit.min(MAX_DELIVERIES))
    }

    pub fn single(now: f64, recorded_through: i64) -> Self {
        Self {
            now,
            recorded_through,
            counters: None,
            no_due_work: recorded_through == 0,
        }
    }

    /// O-05. A nonzero sequence survives drains and rollbacks. Only the
    /// earliest indexed deadline in this very snapshot can prove no page
    /// is due. A held head may precede other eligible deliveries, so the
    /// probe never uses the head's claim as proof of an empty queue.
    pub(crate) fn sampled(
        now: f64,
        recorded_through: i64,
        counters: Option<[i64; 32]>,
        earliest: Option<f64>,
    ) -> Result<Self, StoreError> {
        if !now.is_finite() || recorded_through < 0 || earliest.is_some_and(|at| !at.is_finite()) {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            now,
            recorded_through,
            counters,
            no_due_work: recorded_through == 0 || earliest.is_none_or(|at| at > now),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DeliveryCursor {
    pub next_attempt_at: f64,
    pub recorded_seq: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DeliveryCandidate {
    /// Durable session lock scope, supplied by the scan. Never parse the delivery ID.
    pub session_id: String,
    pub delivery_id: String,
    pub cursor: DeliveryCursor,
}

/// Where an outbox row lives, as the claiming database statement selected it:
/// the product and session that own the row and its scan sequence. A claim
/// carries it so application can fence the session and lock the row without
/// reading the row again first. It is the producer's declaration, not
/// authority: the applying transaction joins the locked row by all three
/// fields together with the token, so a replaced or forged route matches
/// nothing and is refused.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryRoute {
    pub product_id: String,
    pub session_id: String,
    pub recorded_seq: i64,
}

impl DeliveryCandidate {
    /// The pump receives the token belonging to this exact durable row. The
    /// provider returns the page only after its reservation transaction commits.
    pub(crate) fn reserved(
        self,
        token: String,
        route: DeliveryRoute,
        stop_scope: Option<DeliveryStopScope>,
    ) -> (Self, Option<DeliveryClaim>) {
        let claim = DeliveryClaim {
            delivery_id: self.delivery_id.clone(),
            token,
            route,
            stop_scope,
        };
        (self, Some(claim))
    }
}

/// The token is opaque and protects later apply and retry operations (O-06).
#[derive(Clone, Eq, PartialEq)]
pub struct DeliveryClaim {
    pub delivery_id: String,
    pub token: String,
    /// The route of the claimed row, selected by the same statement that
    /// issued the token.
    pub route: DeliveryRoute,
    pub stop_scope: Option<DeliveryStopScope>,
}

impl DeliveryClaim {
    // Stop needs its own evidence and holder. Large claims keep their ordinary
    // single-session path without occupying a shared queue slot.
    pub(crate) fn can_group(&self, partial: Option<&super::StopPartialOutput>) -> bool {
        partial.is_none()
            && self.stop_scope.is_none()
            && self.delivery_id.len() + self.token.len() <= 24 * 1024
    }
}

/// Best-effort observation scope supplied by the claimed outbox row. The Store
/// still verifies the claim and the active Run when applying the delivery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryStopScope {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    /// Product stops pin a Run. Parent stops resolve the Run at application.
    pub expected_run_id: Option<String>,
    pub hint_run_id: Option<String>,
}

impl DeliveryStopScope {
    pub(crate) fn from_row(
        kind: &str,
        content: &str,
        product_id: String,
        session_id: String,
        agent_id: String,
    ) -> Option<Self> {
        if kind != DeliveryKind::StopSubagent.as_str() {
            return None;
        }
        let AcceptedDelivery::StopSubagent {
            stopped_by,
            run_id,
            hint_run_id,
        } = serde_json::from_str(content).ok()?
        else {
            return None;
        };
        if stopped_by == StopSubagentBy::User && run_id.is_none() {
            return None;
        }
        Some(Self {
            product_id,
            session_id,
            agent_id,
            expected_run_id: run_id,
            hint_run_id,
        })
    }
}

impl std::fmt::Debug for DeliveryClaim {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeliveryClaim")
            .field("delivery_id", &self.delivery_id)
            .field("token", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeliveryFailure {
    DeliveryFailed,
    WaitingForPredecessor,
}

impl DeliveryFailure {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::DeliveryFailed => "DELIVERY_FAILED",
            Self::WaitingForPredecessor => "WAITING_FOR_PREDECESSOR",
        }
    }

    pub(crate) fn from_code(code: &str) -> Result<Self, StoreError> {
        match code {
            "DELIVERY_FAILED" => Ok(Self::DeliveryFailed),
            "WAITING_FOR_PREDECESSOR" => Ok(Self::WaitingForPredecessor),
            _ => Err(StoreError::InconsistentState),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DeliveryFault {
    pub delivery_id: String,
    pub kind: DeliveryKind,
    pub attempts: i64,
    pub last_failure: Option<DeliveryFailure>,
    pub waiting_seconds: f64,
}

/// The Run a delivered stop closed, with the product that owns the stopped
/// agent. The Store reads both from the target agent's own committed row inside
/// the applying transaction: the product is declared by the fact's owner, never
/// looked up afterwards and never defaulted. Consumers that broadcast a stop
/// hint key it by this product (MB-07).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoppedDelivery {
    pub run_id: String,
    pub product_id: String,
    /// Position of the terminal Journal row committed by this delivery.
    pub version: RunVersion,
    /// This stop ended the last active Run of its product and session.
    pub session_became_idle: bool,
}

#[derive(Debug, PartialEq)]
pub enum DeliveryEffect {
    NotClaimed,
    WaitingForPredecessor,
    Applied {
        session_id: String,
        agent_id: String,
        /// O-03 / A-06: admission commits independently of the observer's
        /// subsequent wait resolution. Delivery never owns a wait outcome.
        inbox: Option<InternalInboxReceipt>,
        /// `Some` only when this application closed a Run (`stop_subagent`).
        stopped_run: Option<StoppedDelivery>,
    },
}

pub trait CrossAgentDeliveryStore: Send + Sync {
    /// A single writer (SQLite) cannot overlap claims from different sessions.
    const PARALLEL_SESSIONS: bool = false;
    /// Maximum independent sessions the pump may drive within its reservation
    /// window. Keep eight prefetch slots in a 32-row reservation page even
    /// when the Store coalesces more members into a single checkout.
    const DELIVERY_PARALLELISM: usize = 24;

    fn enqueue_subagent_stop(
        &self,
        request: QueueSubagentStop<'_>,
    ) -> impl Future<Output = Result<Option<String>, StoreError>> + Send;
    fn delivery_scan_boundary(
        &self,
    ) -> impl Future<Output = Result<DeliveryScanBoundary, StoreError>> + Send;
    /// O-05: None closes only this round. A provider may prove the first
    /// page empty in the snapshot that fixes its clock and sequence ceiling.
    fn begin_delivery_scan(
        &self,
    ) -> impl Future<Output = Result<Option<DeliveryScanBoundary>, StoreError>> + Send {
        async move {
            let boundary = self.delivery_scan_boundary().await?;
            Ok((!boundary.no_due_work).then_some(boundary))
        }
    }
    fn due_deliveries(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<DeliveryCandidate>, StoreError>> + Send;
    /// O-05/O-06: the pump accepts either ordinary candidates or a page whose
    /// claims were committed by the provider as part of the scan. Application
    /// is separate from reservation. Independent sessions may share a commit
    /// with individual fences and receipts (O-03).
    fn delivery_page(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(DeliveryCandidate, Option<DeliveryClaim>)>, StoreError>> + Send
    {
        async move {
            let page = self.due_deliveries(boundary, after, limit).await?;
            Ok(page.into_iter().map(|row| (row, None)).collect())
        }
    }
    fn claim_delivery(
        &self,
        delivery_id: &str,
    ) -> impl Future<Output = Result<Option<DeliveryClaim>, StoreError>> + Send;
    /// Claim the exact durable row returned by a scan.
    fn claim_delivery_candidate(
        &self,
        candidate: &DeliveryCandidate,
    ) -> impl Future<Output = Result<Option<DeliveryClaim>, StoreError>> + Send {
        self.claim_delivery(&candidate.delivery_id)
    }
    fn apply_delivery(
        &self,
        claim: &DeliveryClaim,
        holder: &str,
    ) -> impl Future<Output = Result<DeliveryEffect, StoreError>> + Send {
        self.apply_delivery_with_partial(claim, holder, None)
    }
    /// Optional live evidence is captured after claim and checked at stop application.
    fn apply_delivery_with_partial(
        &self,
        claim: &DeliveryClaim,
        holder: &str,
        partial: Option<&super::StopPartialOutput>,
    ) -> impl Future<Output = Result<DeliveryEffect, StoreError>> + Send;
    /// Called after an uncommitted application error. Only a matching claim can defer the row.
    fn retry_delivery(
        &self,
        claim: &DeliveryClaim,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;
    fn delivery_faults(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<DeliveryFault>, StoreError>> + Send;
}

#[cfg(test)]
mod tests {
    use super::{
        ChildDispatch, ChildDispatchConfig, ChildDispatchSource, ChildPermission, DeliveryClaim,
        DeliveryRoute, PreparedToolDelivery, StoreError, ToolDeliveryAction, check_child_reservations,
        plan_child_dispatch,
    };

    #[test]
    fn child_creation_fact_preserves_canonical_bytes() {
        use serde_json::json;

        let mut dispatch = ChildDispatch {
            definition_name: "reader".into(),
            agent_name: None,
            title: None,
            task: "Task".into(),
            config: Default::default(),
            permission: ChildPermission::Inherit,
            background: Vec::new(),
            workspaces: None,
        };
        let minimal = dispatch.creation_fact("owner", "parent", "call", None).unwrap();
        assert_eq!(minimal.metadata_json(), r#"{"permission_fragment":null,"permission_policy":"inherit"}"#);
        assert_eq!(minimal.content, concat!(
            r#"{"metadata":{"permission_fragment":null,"permission_policy":"inherit"},"name":"reader","#,
            r#""parent_agent_id":"parent","parent_call_id":"call","product_id":"owner","task_title":null}"#,
        ));
        assert_eq!(minimal.digest, "757593aaa43a04d3");

        dispatch.title = Some("读".into());
        dispatch.permission = ChildPermission::Custom(
            json!({"preset":"readonly","name":"局部"}).as_object().unwrap().clone(),
        );
        dispatch.background = vec![
            json!({"role":"user","content":"你好"}),
            json!({"role":"assistant","content":"next"}),
        ];
        dispatch.workspaces = Some(Default::default());
        let principal = json!({"z":true,"a":{"last":2,"first":1}});
        let full = dispatch.creation_fact("owner", "parent", "call", principal.as_object()).unwrap();
        assert_eq!(full.metadata_json(), r#"{"permission_fragment":{"name":"局部","preset":"readonly"},"permission_policy":"custom"}"#);
        assert_eq!(full.content, concat!(
            r#"{"messages":[{"content":"你好","role":"user"},{"content":"next","role":"assistant"}],"#,
            r#""metadata":{"permission_fragment":{"name":"局部","preset":"readonly"},"permission_policy":"custom"},"#,
            r#""name":"reader","parent_agent_id":"parent","parent_call_id":"call","product_id":"owner","#,
            r#""source_principal":{"a":{"first":1,"last":2},"z":true},"task_title":"读","workspaces":{}}"#,
        ));
        assert_eq!(full.digest, "6b40b6595efd724b");
    }

    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30 SA-02
    #[test]
    fn child_creation_fact_carries_the_declared_agent_name_verbatim() {
        let dispatch = |agent_name: Option<&str>| ChildDispatch {
            definition_name: "explore".into(),
            agent_name: agent_name.map(str::to_owned),
            title: Some("查日志".into()),
            task: "Task".into(),
            config: Default::default(),
            permission: ChildPermission::Inherit,
            background: Vec::new(),
            workspaces: None,
        };
        // BL-30: the agent name is written exactly as declared, next to the
        // template name the dispatch selected. The two are different words.
        let named = dispatch(Some("🛠️ 修复-①")).creation_fact("owner", "parent", "call", None).unwrap();
        assert_eq!(named.content, concat!(
            r#"{"agent_name":"🛠️ 修复-①","metadata":{"permission_fragment":null,"permission_policy":"inherit"},"#,
            r#""name":"explore","parent_agent_id":"parent","parent_call_id":"call","product_id":"owner","task_title":"查日志"}"#,
        ));
        // SA-02: a dispatch that declared no name writes no field, so an old
        // reader sees the same shape a pre-BL-30 journal row has.
        let unnamed = dispatch(None).creation_fact("owner", "parent", "call", None).unwrap();
        assert_eq!(unnamed.content, concat!(
            r#"{"metadata":{"permission_fragment":null,"permission_policy":"inherit"},"#,
            r#""name":"explore","parent_agent_id":"parent","parent_call_id":"call","product_id":"owner","task_title":"查日志"}"#,
        ));
        // BL-30: the name takes no part in the delivery identity. A replay compares
        // the same stored declaration, so two dispatches of one template that
        // differ only in the name are two different, independently replayable facts.
        assert_ne!(named.digest, unnamed.digest);
    }

    #[test]
    fn child_result_empty_current_answer_replaces_prior_text_and_locator() {
        let result = super::plan_child_result(
            "session", "child", 20, "Task".into(), "completed",
            Some((19, "")), (Some("earlier answer".into()), Some(14)),
        ).unwrap();
        assert_eq!(result.id, "d-session-child-20-return_result");
        assert_eq!(result.preview.as_deref(), Some(""));
        assert_eq!(result.answer_seq, Some(19));
        let message = result.action.message(&result.id, "child", None).unwrap();
        assert_eq!(message.title, "Task");
        assert_eq!(message.body, "");
        assert!(message.wake);
    }

    #[test]
    fn child_result_keeps_private_text_and_clears_unsuccessful_locators() {
        let original = "原".repeat(401);
        for (outcome, title) in [
            ("completed", "Task"),
            ("failed", "Task (run failed)"),
            ("interrupted", "Task (stopped)"),
        ] {
            let result = super::plan_child_result(
                "session", "child", 20, "Task".into(), outcome,
                None, (Some(original.clone()), Some(14)),
            ).unwrap();
            let completed = outcome == "completed";
            assert_eq!(result.preview, completed.then(|| "原".repeat(400)));
            assert_eq!(result.answer_seq, completed.then_some(14));
            let message = result.action.message(&result.id, "child", None).unwrap();
            assert_eq!(message.title, title);
            assert_eq!(message.body, original);
            assert!(message.wake);
        }
    }

    #[test]
    fn child_dispatch_checks_locked_facts_in_order() {
        struct Case<'a> {
            label: &'a str,
            principal: Option<&'a str>,
            parent: Option<&'a str>,
            child: Option<&'a str>,
            config: ChildDispatchConfig<'a>,
            expected: StoreError,
        }
        let good = || ChildDispatchConfig::Full(Some(r#"{"subagents":[{"name":"reader"}]}"#));
        let cases = [
            Case {
                label: "malformed principal wins over forbidden parent",
                principal: Some("{"),
                parent: Some("ancestor"),
                child: None,
                config: ChildDispatchConfig::Full(None),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "non-object principal wins over forbidden parent",
                principal: Some("[]"),
                parent: Some("ancestor"),
                child: Some("child"),
                config: good(),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "forbidden parent wins over missing child and malformed config",
                principal: Some("{}"),
                parent: Some("ancestor"),
                child: None,
                config: ChildDispatchConfig::Full(Some("{")),
                expected: StoreError::Forbidden,
            },
            Case {
                label: "missing child wins over unknown definition",
                principal: None,
                parent: None,
                child: None,
                config: ChildDispatchConfig::Full(Some("{}")),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "missing full config",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Full(None),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "malformed full config",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Full(Some("{")),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "non-object full config",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Full(Some("[]")),
                expected: StoreError::InconsistentState,
            },
            Case {
                label: "definition renamed in the locked full config",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Full(Some(
                    r#"{"subagents":{"reader":{"name":"renamed"}}}"#,
                )),
                expected: StoreError::RequestConflict,
            },
            Case {
                label: "missing definitions payload",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Definitions(None),
                expected: StoreError::RequestConflict,
            },
            Case {
                label: "malformed definitions payload",
                principal: None,
                parent: None,
                child: Some("child"),
                config: ChildDispatchConfig::Definitions(Some("{")),
                expected: StoreError::InconsistentState,
            },
        ];
        for case in cases {
            let dispatch = PreparedToolDelivery {
                source_key: "dispatch".into(),
                digest: "fixture".into(),
                call_id: "call".into(),
                child_id: case.child.map(str::to_owned),
                action: ToolDeliveryAction::CreateSubagent(ChildDispatch {
                    definition_name: "reader".into(),
                    agent_name: Some("Reader".into()),
                    title: Some("Read".into()),
                    task: "Read the fixture".into(),
                    config: Default::default(),
                    permission: ChildPermission::Inherit,
                    background: Vec::new(),
                    workspaces: None,
                }),
            };
            let result = plan_child_dispatch(
                ChildDispatchSource {
                    product_id: "product",
                    session_id: "session",
                    agent_id: "parent",
                    parent_agent_id: case.parent,
                    principal: case.principal,
                    config: case.config,
                },
                8,
                3,
                &dispatch,
            );
            let Err(error) = result else {
                panic!("{} unexpectedly planned a child", case.label)
            };
            assert_eq!(
                std::mem::discriminant(&error),
                std::mem::discriminant(&case.expected),
                "{}: got {error:?}, expected {:?}",
                case.label,
                case.expected,
            );
        }
    }

    #[test]
    fn child_reservations_require_every_insert() {
        assert!(check_child_reservations(0, 0).is_ok());
        assert!(check_child_reservations(2, 2).is_ok());
        for inserted in [0, 1, 3] {
            assert!(matches!(
                check_child_reservations(2, inserted),
                Err(StoreError::RequestConflict)
            ));
        }
    }

    fn dispatch(agent_name: Option<&str>) -> PreparedToolDelivery {
        PreparedToolDelivery {
            source_key: "dispatch".into(),
            digest: "fixture".into(),
            call_id: "call".into(),
            child_id: Some("child".into()),
            action: ToolDeliveryAction::CreateSubagent(ChildDispatch {
                definition_name: "explore".into(),
                agent_name: agent_name.map(str::to_owned),
                title: Some("Read".into()),
                task: "Read the fixture".into(),
                config: Default::default(),
                permission: ChildPermission::Inherit,
                background: Vec::new(),
                workspaces: None,
            }),
        }
    }

    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30 SA-02
    #[test]
    fn a_planned_child_reservation_carries_the_declared_agent_name() {
        let source = |dispatch: &PreparedToolDelivery| {
            plan_child_dispatch(
                ChildDispatchSource {
                    product_id: "product",
                    session_id: "session",
                    agent_id: "parent",
                    parent_agent_id: None,
                    principal: None,
                    config: ChildDispatchConfig::Full(Some(r#"{"subagents":[{"name":"explore"}]}"#)),
                },
                8,
                3,
                dispatch,
            )
            .unwrap()
        };
        // SA-02: the reservation written with `tool.dispatched` already names the
        // child, so ListSubagents shows the name before `session.created` exists.
        let named = source(&dispatch(Some("日志侦探")));
        assert_eq!(named.child.agent_name.as_deref(), Some("日志侦探"));
        assert_eq!(named.child.definition_name, "explore");
        let unnamed = source(&dispatch(None));
        assert_eq!(unnamed.child.agent_name, None);
        // BL-30: the name is display only, so it changes neither the delivery
        // identity nor the accepted declaration the child will be created from.
        assert_eq!(named.outbox.delivery_id, unnamed.outbox.delivery_id);
    }

    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30
    #[test]
    fn the_agent_name_rule_governs_only_a_declared_name() {
        use super::{AGENT_NAME_MAX_BYTES, AGENT_NAME_MAX_CHARS, valid_agent_name};
        // Exactly at both limits is allowed.
        assert!(valid_agent_name(&"a".repeat(AGENT_NAME_MAX_CHARS)));
        assert!(valid_agent_name(&"字".repeat(AGENT_NAME_MAX_BYTES / 3)));
        // One character too many.
        assert!(!valid_agent_name(&"a".repeat(AGENT_NAME_MAX_CHARS + 1)));
        // 22 CJK characters are 66 bytes: within the character limit, over the byte one.
        assert!(!valid_agent_name(&"字".repeat(22)));
        // A control character anywhere, including a line break in the middle.
        for name in ["a\nb", "a\u{0}b", "\u{7f}", "a\u{85}b", "a\u{2028}b"] {
            assert!(!valid_agent_name(name), "{name:?}");
        }
        // Blank, and a name the producer forgot to trim.
        for name in ["", " ", "\t"] {
            assert!(!valid_agent_name(name), "{name:?}");
        }
        assert!(!valid_agent_name(" 排查员 "));
        assert!(valid_agent_name("🛠️ 修复-①"));

        // A declared name in rule and an undeclared one both pass the Store.
        assert!(dispatch(Some("合法")).action.prepare().is_ok());
        assert!(dispatch(None).action.prepare().is_ok());
        // The fallback is product configuration, not model input: the Store must
        // not refuse it, or "omitted takes the template's display name" would break.
        assert!(dispatch(Some(&"字".repeat(80))).action.prepare().is_ok());
    }

    #[test]
    fn delivery_claim_debug_preserves_identity_and_redacts_the_token() {
        let claim = DeliveryClaim {
            delivery_id: "delivery-fixture".into(),
            token: "synthetic-claim-token".into(),
            route: DeliveryRoute { product_id: "product".into(), session_id: "session".into(), recorded_seq: 1 },
            stop_scope: None,
        };
        let diagnostic = format!("{claim:?}");
        assert!(diagnostic.contains(&claim.delivery_id));
        assert!(!diagnostic.contains(&claim.token));
    }
}
