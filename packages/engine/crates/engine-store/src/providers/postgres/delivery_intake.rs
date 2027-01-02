//! D-07 and CF-11. Decode accepted inbox facts at the Run's intake boundary.

use serde_json::{Map, Value, json};

use crate::store::{
    InboxOrigin, InternalInboxKind, StoreError,
    delivery::{WorkspaceFallback, apply_child_config_delta},
    internal_inbox::{InboxDeclaration, machine_message},
    run::{config_delta, plain_user_message},
};

// The ready query for W-06 and A-06 and the DB-filtered intake for D-07 read
// the wake flag the same way (D-07, A-06, DV-18): a row without it neither
// starts a Run nor releases a wait; it is read in at a normal step boundary.
// Only the machine kinds take the last outcome into account for waking an
// idle agent. The predicate is two halves: the inbox row's own conditions,
// kept where a statement drives from `inbox_wake_user`, and the agent's
// last-outcome condition, kept where the same statement probes the agent.
// Every PostgreSQL wake statement, the two `.sql` templates included, is
// rendered from these texts alone.
macro_rules! idle_wake_row {
    () => { "i.wake AND i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')" };
}
pub(super) use idle_wake_row;

macro_rules! idle_wake_outcome {
    ($last_outcome:literal) => { concat!("(i.kind = 'user_message' OR COALESCE(", $last_outcome, " = 'completed', true))") };
}
pub(super) use idle_wake_outcome;

/// The whole idle-wake predicate, both halves joined, for a statement that
/// reads the inbox rows inside one predicate position.
macro_rules! idle_wake_input {
    ($last_outcome:literal) => { concat!(idle_wake_row!(), " AND ", idle_wake_outcome!($last_outcome)) };
}
pub(super) use idle_wake_input;

pub(super) fn decode_origin(
    kind: InternalInboxKind,
    wake: bool,
    raw: &str,
) -> Result<(InboxOrigin, Value), StoreError> {
    let origin = InboxOrigin::decode(kind, wake, raw)?;
    let payload = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    Ok((origin, payload))
}

pub(super) struct InternalInput<'a> {
    pub(super) inbox_arrival: i64,
    pub(super) kind: InternalInboxKind,
    pub(super) request_id: &'a str,
    pub(super) title: &'a str,
    pub(super) body: &'a str,
    pub(super) requested_wake: bool,
    pub(super) origin: &'a str,
    pub(super) config: &'a str,
    pub(super) principal: &'a str,
    pub(super) metadata: Option<&'a str>,
    pub(super) received_at: f64,
}

pub(super) struct InternalFact {
    pub(super) message: Value,
    pub(super) content: String,
    pub(super) fingerprint: String,
    pub(super) effective_config: Option<Map<String, Value>>,
    pub(super) permissions: Option<Map<String, Value>>,
    pub(super) tool_state_update: Map<String, Value>,
}

impl InternalInput<'_> {
    pub(super) fn prepare(
        self,
        parent: Option<&str>,
        current: Option<&Map<String, Value>>,
        mid_run: bool,
    ) -> Result<InternalFact, StoreError> {
        let user = self.kind == InternalInboxKind::UserMessage;
        let (origin, envelope) = decode_origin(self.kind, self.requested_wake, self.origin)?;
        if user && (parent.is_none() || parent != origin.agent_id()) {
            return Err(StoreError::InconsistentState);
        }
        let declaration = user.then(|| object(self.config)).transpose()?;
        let principal = object(self.principal)?;
        let principal = (!principal.is_empty()).then_some(Value::Object(principal));
        let metadata = self.metadata.map(object).transpose()?;
        let fingerprint = InboxDeclaration {
            kind: self.kind,
            request_id: self.request_id,
            title: self.title,
            body: self.body,
            wake: self.requested_wake,
            config: declaration.clone().map(Value::Object),
            principal: principal.clone(),
            metadata: metadata.clone().map(Value::Object),
            origin: &envelope,
        }
        .digest();
        let message = if user {
            let mut message = plain_user_message(self.body, self.received_at, None)?;
            // M-11. Stamped before the content encodes the message so the
            // journal fact and context view carry the same declaration.
            if mid_run {
                crate::store::run::mark_mid_run(&mut message);
            }
            message
        } else {
            machine_message(
                self.kind,
                self.title,
                self.body,
                Some(&envelope),
                self.received_at,
            )
        };
        let mut content = json!({ "kind": self.kind.as_str(), "source": "inbox", "title": self.title,
            "messages": [message], "request_id": self.request_id,
            "wake": self.requested_wake, "origin": envelope });
        if user {
            content["inbox_arrival"] = json!(self.inbox_arrival);
            if mid_run {
                content["mid_run"] = Value::Bool(true);
            }
        }
        let mut tool_state_update = Map::new();
        let effective_config = if let Some(declaration) = declaration {
            let (full, fact, tool_state) = child_configuration(current, declaration)?;
            content["compaction_intent"] = Value::Bool(false);
            content["into_model_input"] = Value::Bool(true);
            content["config"] = fact;
            tool_state_update = crate::store::tool_state::workspace_fallback_update(tool_state, self.request_id);
            if !tool_state_update.is_empty() {
                content["tool_state_update"] = json!(tool_state_update);
            }
            Some(full)
        } else {
            None
        };
        if let Some(principal) = principal {
            content["source_principal"] = principal;
        }
        if let Some(metadata) = &metadata {
            content["metadata"] = json!(metadata);
        }
        let permissions = metadata.filter(|fields| {
            user && matches!(
                fields.get("permission_policy").and_then(Value::as_str),
                Some("inherit" | "custom")
            ) && fields.contains_key("permission_fragment")
        });
        Ok(InternalFact {
            message,
            content: content.to_string(),
            fingerprint,
            effective_config,
            permissions,
            tool_state_update,
        })
    }
}

fn object(raw: &str) -> Result<Map<String, Value>, StoreError> {
    serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)
}

type ChildConfiguration = (Map<String, Value>, Value, Option<Value>);

fn child_configuration(
    current: Option<&Map<String, Value>>,
    declaration: Map<String, Value>,
) -> Result<ChildConfiguration, StoreError> {
    let Some(marker) = declaration.get("__delta__") else {
        let fact = config_delta(&declaration, current);
        return Ok((declaration, fact, None));
    };
    if marker != &Value::Bool(true) {
        return Err(StoreError::InconsistentState);
    }
    let current = current.ok_or(StoreError::InconsistentState)?;
    let mut full = apply_child_config_delta(current, &declaration)?;
    let workspace = if let Some(fallback) = declaration.get("workspace_fallback") {
        let fallback =
            serde_json::from_value(fallback.clone()).map_err(|_| StoreError::InconsistentState)?;
        resolve_workspaces(current, &mut full, &fallback)
    } else {
        None
    };
    crate::store::workspace::inherit(&mut full, Some(current))?;
    let mut fact = config_delta(&full, Some(current));
    if let Some((result, state)) = &workspace {
        fact["workspace_fallback_result"] = result.clone();
        if let Some(state) = state {
            crate::store::workspace::apply_fallback(&mut full, state)?;
            fact["workspace_state"] = state.clone();
        }
    }
    Ok((full, fact, workspace.map(|(result, _)| result)))
}

fn resolve_workspaces(
    current: &Map<String, Value>,
    full: &mut Map<String, Value>,
    fallback: &WorkspaceFallback,
) -> Option<(Value, Option<Value>)> {
    let section = current.get("workspaces").and_then(Value::as_object)?;
    let mut retained_section = section.clone();
    let items = list(section);
    let live_devices = full
        .get("devices")
        .and_then(Value::as_object)
        .map_or(&[][..], list);
    let available = |workspace: &Value| {
        workspace["device"].as_str().is_some_and(|device| {
            live_devices
                .iter()
                .any(|entry| entry["id"].as_str() == Some(device))
        })
    };
    let previous = active(section);
    let current_removed = find(items, previous).is_some_and(|entry| !available(entry));
    let mut retained: Vec<_> = items
        .iter()
        .filter(|entry| available(entry))
        .cloned()
        .collect();
    if !current_removed {
        if retained.len() != items.len() {
            retained_section.insert("list".into(), Value::Array(retained));
            full.insert("workspaces".into(), Value::Object(retained_section));
        }
        return None;
    }
    let candidate = active(&fallback.workspaces);
    let mut state = None;
    let applied = if let Some(workspace) =
        find(list(&fallback.workspaces), candidate).filter(|entry| {
            available(entry)
                && !candidate.is_empty()
                && fallback
                    .state
                    .get("current_workspace_id")
                    .and_then(Value::as_str)
                    == Some(candidate)
        }) {
        if let Some(existing) = find(&retained, candidate) {
            existing["device"] == workspace["device"] && existing["path"] == workspace["path"]
        } else {
            retained.push(workspace.clone());
            let directories: Vec<_> = list(&fallback.state)
                .iter()
                .filter(|entry| entry["id"] == candidate)
                .collect();
            state = Some(json!({"current_workspace_id": candidate, "list": directories}));
            true
        }
    } else {
        false
    };
    retained_section.insert("list".into(), Value::Array(retained));
    retained_section.insert("active".into(), json!(if applied { candidate } else { "" }));
    full.insert("workspaces".into(), Value::Object(retained_section));
    let result = json!({ "reason": "device_removed", "previous_workspace_id": previous,
        "workspace_id": if applied { candidate } else { previous }, "applied": applied });
    Some((result, state))
}

fn list(section: &Map<String, Value>) -> &[Value] {
    section
        .get("list")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn active(section: &Map<String, Value>) -> &str {
    section
        .get("active")
        .and_then(Value::as_str)
        .unwrap_or_default()
}

fn find<'a>(items: &'a [Value], id: &str) -> Option<&'a Value> {
    items.iter().find(|entry| entry["id"].as_str() == Some(id))
}
