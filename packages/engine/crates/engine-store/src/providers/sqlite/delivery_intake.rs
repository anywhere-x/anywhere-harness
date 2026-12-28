//! Internal inbox read projection and the shared decision SQL for D-07/A-06.

use serde_json::{Map, Value, json};

use crate::store::{
    InboxOrigin, InternalInboxKind, StoreError,
    delivery::{WorkspaceFallback, apply_child_config_delta},
    internal_inbox::machine_message,
    run::{config_delta, plain_user_message},
};

// The ready query for W-06 and A-06 and the DB-filtered intake for D-07 have
// different roles, but they read the wake flag the same way (D-07, A-06, DV-18):
// a row without it neither starts a Run nor releases a wait nor yields the
// foreground; it is read in at a normal step boundary. Only the machine kinds
// take the last outcome into account for waking an idle agent.
macro_rules! idle_wake_input {
    ($last_outcome:literal) => { concat!(
        "i.wake = 1 AND (i.kind = 'user_message' OR (i.kind IN ('subagent_message', 'subagent_result', 'background_process') AND coalesce(",
        $last_outcome, " = 'completed', 1)))",
    ) };
}
pub(super) use idle_wake_input;

macro_rules! inbox_content {
    ($hook:literal) => { concat!(
        "SELECT EXISTS (SELECT 1 FROM inbox AS i WHERE i.session_id = ?1 AND i.agent_id = ?2
          AND i.product_id = ?3
          AND (i.wake = 1
                AND i.kind IN ('user_message', 'subagent_message', 'subagent_result', 'background_process')",
        $hook, "))",
    ) };
}

pub(super) const INBOX_WAIT_CONTENT: &str = inbox_content!("");
// DV-18 includes notices the active Run can read at its subsequent boundary (HK-14).
pub(super) const INBOX_YIELD_CONTENT: &str = inbox_content!(" OR (i.kind = 'system_notice' AND i.hook_run_id = ?4)");

/// The inbox can carry CF-11's immutable send-time declaration. Only intake
/// applies it to the child's latest effective configuration.
pub(super) fn apply_child_configuration(
    current: Option<&Map<String, Value>>,
    declaration: Map<String, Value>,
) -> Result<ChildConfiguration, StoreError> {
    let Some(marker) = declaration.get("__delta__") else {
        let fact = config_delta(&declaration, current);
        return Ok(ChildConfiguration {
            full: declaration,
            fact,
            tool_state: None,
        });
    };
    if marker != &Value::Bool(true) {
        return Err(StoreError::InconsistentState);
    }
    let current = current.ok_or(StoreError::InconsistentState)?;
    let mut full = apply_child_config_delta(current, &declaration)?;
    let workspace = if let Some(fallback) = declaration.get("workspace_fallback") {
        let fallback =
            serde_json::from_value(fallback.clone()).map_err(|_| StoreError::InconsistentState)?;
        resolve_workspaces(current, &mut full, &fallback)?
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
    Ok(ChildConfiguration {
        full,
        fact,
        tool_state: workspace.map(|(result, _)| result),
    })
}

pub(super) struct ChildConfiguration {
    pub(super) full: Map<String, Value>,
    pub(super) fact: Value,
    pub(super) tool_state: Option<Value>,
}

fn resolve_workspaces(
    current: &Map<String, Value>,
    full: &mut Map<String, Value>,
    fallback: &WorkspaceFallback,
) -> Result<Option<(Value, Option<Value>)>, StoreError> {
    let Some(section) = current.get("workspaces").and_then(Value::as_object) else {
        return Ok(None);
    };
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
    let active_workspace = find(items, previous);
    let current_removed = active_workspace.is_some_and(|entry| !available(entry));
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
        return Ok(None);
    }

    let candidate = active(&fallback.workspaces);
    let declared_workspace = find(list(&fallback.workspaces), candidate);
    let mut state = None;
    let applied = if let Some(workspace) = declared_workspace.filter(|entry| {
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
            let directories = list(&fallback.state)
                .iter()
                .filter(|entry| entry["id"] == candidate)
                .collect::<Vec<_>>();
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
    Ok(Some((result, state)))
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

pub(super) struct InternalReceived<'a> {
    pub(super) inbox_arrival: i64,
    pub(super) kind: InternalInboxKind,
    pub(super) request_id: &'a str,
    pub(super) title: &'a str,
    pub(super) body: &'a str,
    pub(super) wake: bool,
    pub(super) origin: &'a Value,
    pub(super) metadata: Option<&'a Value>,
    pub(super) principal: Option<&'a Value>,
    pub(super) received_at: f64,
    /// M-11. True when a step boundary of an already-started Run reads this.
    pub(super) mid_run: bool,
}

impl InternalReceived<'_> {
    pub(super) fn encode(
        &self,
        configuration: Option<&ChildConfiguration>,
    ) -> Result<(Value, String, Map<String, Value>), StoreError> {
        let user = self.kind == InternalInboxKind::UserMessage;
        let message = if user {
            let mut message = plain_user_message(self.body, self.received_at, None)?;
            if self.mid_run {
                crate::store::run::mark_mid_run(&mut message);
            }
            message
        } else {
            machine_message(
                self.kind,
                self.title,
                self.body,
                Some(self.origin),
                self.received_at,
            )
        };
        let mut content = json!({ "kind": self.kind.as_str(), "source": "inbox", "title": self.title,
            "messages": [message], "request_id": self.request_id, "wake": self.wake, "origin": self.origin });
        if user {
            content["inbox_arrival"] = json!(self.inbox_arrival);
            if self.mid_run {
                content["mid_run"] = Value::Bool(true);
            }
        }
        let mut tool_state_update = Map::new();
        if let Some(config) = configuration {
            content["compaction_intent"] = Value::Bool(false);
            content["into_model_input"] = Value::Bool(true);
            content["config"] = config.fact.clone();
            tool_state_update = crate::store::tool_state::workspace_fallback_update(
                config.tool_state.clone(), self.request_id,
            );
            if !tool_state_update.is_empty() {
                content["tool_state_update"] = json!(tool_state_update);
            }
        } else if user {
            return Err(StoreError::InconsistentState);
        }
        if let Some(principal) = self.principal {
            content["source_principal"] = principal.clone();
        }
        if let Some(metadata) = self.metadata {
            content["metadata"] = metadata.clone();
        }
        Ok((message, content.to_string(), tool_state_update))
    }
}

pub(super) fn decode_origin(
    kind: InternalInboxKind,
    wake: bool,
    raw: &str,
) -> Result<(InboxOrigin, Value), StoreError> {
    let origin = InboxOrigin::decode(kind, wake, raw)?;
    // Keep the accepted JSON as declared, including explicit unknown device times.
    let envelope = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
    Ok((origin, envelope))
}
