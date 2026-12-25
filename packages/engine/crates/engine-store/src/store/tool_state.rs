//! The latest committed values declared by tool sources (TS-09, V-19).

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use super::{StoreError, mcp_identifier, valid_identifier};

const ANYWHERE_MCP_STATE_PREFIX: &str = "anywhere-mcp:";
/// HK-15: the flat view key prefix of a synchronous hook handler's state.
pub const HOOK_STATE_PREFIX: &str = "hook:";

pub type ToolState = BTreeMap<String, ToolStateEntry>;

#[derive(Clone, Debug, PartialEq)]
pub struct ToolStateEntry {
    pub value: Value,
    pub updated_run: String,
    pub updated_step: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolStateChange {
    pub key: String,
    pub entry: Option<ToolStateEntry>,
}

impl ToolStateChange {
    pub fn apply(self, state: &mut ToolState) {
        if let Some(entry) = self.entry {
            state.insert(self.key, entry);
        } else {
            state.remove(&self.key);
        }
    }
}

/// Read only state explicitly committed by the Anywhere MCP result protocol.
pub fn anywhere_mcp_state<'a>(
    state: &'a ToolState,
    tool_name: &str,
) -> Option<&'a Map<String, Value>> {
    state
        .get(&anywhere_mcp_state_key(tool_name))?
        .value
        .as_object()
}

/// HK-15: the view key of one synchronous hook handler's cross-round state.
/// Tools use their full names and the MCP protocol uses its own prefix, so a
/// hook and a tool with the same name each keep their own state.
pub fn hook_state_key(hook_id: &str) -> String {
    format!("{HOOK_STATE_PREFIX}{hook_id}")
}

/// HK-15: read one handler's committed state, if it declared any fields.
pub fn hook_state<'a>(
    state: &'a ToolState,
    hook_id: &str,
    reads: &[String],
) -> Option<Map<String, Value>> {
    let entry = state.get(&hook_state_key(hook_id))?.value.as_object()?;
    let mut projected = Map::new();
    for field in reads {
        if let Some(value) = entry.get(field) {
            projected.insert(field.clone(), value.clone());
        }
    }
    // `state_reads` with no matching committed field omits the whole `state`.
    (!projected.is_empty()).then_some(projected)
}

/// HK-15: project a hook answer's state replacement into its namespace key.
/// An object replaces the handler's whole state; `null` clears it.
pub fn hook_state_change(
    hook_id: &str,
    value: &Value,
    run: &str,
    step: u64,
) -> Result<ToolStateChange, StoreError> {
    if !value.is_object() && !value.is_null() {
        return Err(StoreError::RequestConflict);
    }
    Ok(ToolStateChange {
        key: hook_state_key(hook_id),
        entry: (!value.is_null()).then(|| ToolStateEntry {
            value: value.clone(),
            updated_run: run.to_owned(),
            updated_step: step,
        }),
    })
}

/// HK-15: validate an answer's state replacement against the handler's
/// `state_writes` declaration and the keys it would replace. Every key of the
/// returned object and every old key removed by the replacement must be
/// declared; otherwise the answer is invalid and the old state stands. The
/// validation depends only on the declaration and the previous value; the
/// caller keeps the handler id for `hook_state_change`.
pub fn validate_hook_state_update(
    declaration: Option<&[String]>,
    state: &Value,
    previous: Option<&Map<String, Value>>,
) -> Result<(), StoreError> {
    let Some(writes) = declaration else {
        return Err(StoreError::RequestConflict);
    };
    let declared = |key: &str| writes.iter().any(|field| field == key);
    match state {
        Value::Null => {
            // Clearing removes every old key: all of them must be declared.
            if let Some(previous) = previous {
                // The previous entry is this handler's own namespace; any key
                // outside the current declaration cannot be dropped silently.
                if previous.keys().any(|key| !declared(key)) {
                    return Err(StoreError::RequestConflict);
                }
            }
            Ok(())
        }
        Value::Object(fields) => {
            if fields.keys().any(|key| !declared(key)) {
                return Err(StoreError::RequestConflict);
            }
            if let Some(previous) = previous {
                if previous
                    .keys()
                    .any(|key| !fields.contains_key(key) && !declared(key))
                {
                    return Err(StoreError::RequestConflict);
                }
            }
            Ok(())
        }
        _ => Err(StoreError::RequestConflict),
    }
}

/// Project a replacement from a completed Anywhere MCP call.
pub fn anywhere_mcp_state_change(
    tool_name: &str,
    value: &Value,
    run: &str,
    step: u64,
) -> Result<ToolStateChange, StoreError> {
    validate_anywhere_mcp_state(tool_name, value)?;
    Ok(ToolStateChange {
        key: anywhere_mcp_state_key(tool_name),
        entry: (!value.is_null()).then(|| ToolStateEntry {
            value: value.clone(),
            updated_run: run.to_owned(),
            updated_step: step,
        }),
    })
}

fn anywhere_mcp_state_key(tool_name: &str) -> String {
    format!("{ANYWHERE_MCP_STATE_PREFIX}{tool_name}")
}

fn validate_anywhere_mcp_state(tool_name: &str, value: &Value) -> Result<(), StoreError> {
    let qualified = tool_name.match_indices('.').any(|(split, _)| {
        mcp_identifier(&tool_name[..split]) && mcp_identifier(&tool_name[split + 1..])
    });
    if !qualified || (!value.is_null() && !value.is_object()) {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

pub(crate) fn anywhere_mcp_end_state<'a>(
    value: &'a Value,
    outcome: &str,
    message: &'a Value,
    has_legacy_update: bool,
) -> Result<(&'a str, &'a Value), StoreError> {
    if outcome != "completed" || has_legacy_update {
        return Err(StoreError::RequestConflict);
    }
    let tool_name = message["tool_name"]
        .as_str()
        .ok_or(StoreError::RequestConflict)?;
    validate_anywhere_mcp_state(tool_name, value)?;
    Ok((tool_name, value))
}

pub(crate) fn tool_end_update<'a>(
    value: Option<&'a Value>,
    outcome: &str,
) -> Result<Option<&'a Map<String, Value>>, StoreError> {
    let Some(value) = value else { return Ok(None) };
    if !matches!(outcome, "completed" | "failed") {
        return Err(StoreError::RequestConflict);
    }
    declared_update(Some(value))
}

pub(crate) fn declared_update(
    value: Option<&Value>,
) -> Result<Option<&Map<String, Value>>, StoreError> {
    let Some(value) = value else { return Ok(None) };
    let fields = value.as_object().ok_or(StoreError::RequestConflict)?;
    // Keep indexed keys representable by every provider's shared schema.
    if fields.keys().any(|key| {
        key.starts_with(ANYWHERE_MCP_STATE_PREFIX)
            || !valid_identifier(key)
            || key.chars().count() > 380
    }) {
        return Err(StoreError::RequestConflict);
    }
    Ok(Some(fields))
}

pub(crate) fn workspace_fallback_update(
    result: Option<Value>,
    request_id: &str,
) -> Map<String, Value> {
    result.map_or_else(Map::new, |mut result| {
        result["request_id"] = Value::String(request_id.into());
        Map::from_iter([("workspace_fallback".into(), result)])
    })
}

pub(crate) fn tool_state_changes<'a>(
    fields: &'a Map<String, Value>,
    run: &'a str,
    step: u64,
) -> impl Iterator<Item = ToolStateChange> + 'a {
    fields.iter().map(move |(key, value)| {
        let empty = match value {
            Value::Null => true,
            Value::String(text) => text.is_empty(),
            Value::Object(fields) => fields.is_empty(),
            Value::Array(items) => items.is_empty(),
            _ => false,
        };
        ToolStateChange {
            key: key.clone(),
            entry: (!empty).then(|| ToolStateEntry {
                value: value.clone(),
                updated_run: run.to_owned(),
                updated_step: step,
            }),
        }
    })
}

pub(crate) fn decode_entry(
    value: &str,
    updated_run: String,
    updated_step: i64,
) -> Result<ToolStateEntry, StoreError> {
    let value = serde_json::from_str(value).map_err(|_| StoreError::InconsistentState)?;
    let updated_step = u64::try_from(updated_step).map_err(|_| StoreError::InconsistentState)?;
    // A boundary producer can write before the first numbered model step.
    if !valid_identifier(&updated_run) {
        return Err(StoreError::InconsistentState);
    }
    Ok(ToolStateEntry {
        value,
        updated_run,
        updated_step,
    })
}

/// HK-15: a hook handler's cross-round state lives under `hook:{id}` in the
/// tool-state view, is projected by its declared reads, and is replaced or
/// cleared as a whole only within its `state_writes` declaration.
#[cfg(test)]
mod hook_state_tests {
    use serde_json::json;

    use super::*;

    fn reads(fields: &[&str]) -> Vec<String> {
        fields.iter().map(|field| (*field).to_owned()).collect()
    }

    fn commit(state: &mut ToolState, hook_id: &str, value: &Value, run: &str, step: u64) {
        hook_state_change(hook_id, value, run, step)
            .unwrap()
            .apply(state);
    }

    #[test]
    fn hook_state_is_keyed_apart_from_a_same_named_tool_and_projected_by_reads() {
        assert_eq!(hook_state_key("tracker"), "hook:tracker");
        assert_eq!(
            hook_state_key("tracker"),
            format!("{HOOK_STATE_PREFIX}tracker")
        );
        // A tool named like the handler keeps its own key (HK-15): the two
        // producers never share one entry.
        assert_ne!(hook_state_key("tracker"), anywhere_mcp_state_key("tracker"));
    }

    #[test]
    fn hook_state_projects_only_the_declared_reads() {
        let mut state = ToolState::new();
        commit(
            &mut state,
            "tracker",
            &json!({"revision": "rev-12", "seen": 1}),
            "run",
            1,
        );
        let projected = hook_state(&state, "tracker", &reads(&["revision", "absent"])).unwrap();
        // A declared read with no committed field is omitted; the undeclared
        // `seen` never leaves the namespace.
        assert_eq!(
            projected,
            json!({"revision": "rev-12"}).as_object().unwrap().clone()
        );
    }

    #[test]
    fn hook_state_is_absent_when_no_read_matches() {
        let mut state = ToolState::new();
        commit(
            &mut state,
            "tracker",
            &json!({"revision": "rev-12"}),
            "run",
            1,
        );
        // Reads that match nothing omit the whole `state` (HK-02, HK-15).
        assert!(hook_state(&state, "tracker", &reads(&["absent"])).is_none());
        assert!(hook_state(&state, "tracker", &reads(&[])).is_none());
        // No committed state for this handler at all: another handler's entry
        // never answers for this one, whatever the reads name.
        assert!(hook_state(&state, "guard", &reads(&["revision"])).is_none());
    }

    #[test]
    fn an_object_replaces_the_whole_state_and_null_clears_it() {
        let mut state = ToolState::new();
        let change =
            hook_state_change("tracker", &json!({"a": 1, "b": 2}), "first-run", 3).unwrap();
        assert_eq!(change.key, "hook:tracker");
        let entry = change.entry.as_ref().unwrap();
        assert_eq!(entry.value, json!({"a": 1, "b": 2}));
        assert_eq!((&*entry.updated_run, entry.updated_step), ("first-run", 3));
        change.apply(&mut state);
        // A later object replaces the whole state: `b` is gone, not merged.
        commit(&mut state, "tracker", &json!({"a": 9}), "second-run", 1);
        assert_eq!(
            hook_state(&state, "tracker", &reads(&["a", "b"])).unwrap(),
            json!({"a": 9}).as_object().unwrap().clone()
        );
        assert_eq!(
            (
                &*state["hook:tracker"].updated_run,
                state["hook:tracker"].updated_step
            ),
            ("second-run", 1)
        );
        // `null` clears: the change carries no entry and the key is removed.
        let clear = hook_state_change("tracker", &Value::Null, "second-run", 2).unwrap();
        assert_eq!(clear.key, "hook:tracker");
        assert!(clear.entry.is_none());
        clear.apply(&mut state);
        assert!(!state.contains_key("hook:tracker"));
        assert!(hook_state(&state, "tracker", &reads(&["a"])).is_none());
    }

    #[test]
    fn a_hook_state_replacement_must_be_an_object_or_null() {
        for value in [json!("text"), json!(7), json!(["a"]), json!(true)] {
            assert!(matches!(
                hook_state_change("tracker", &value, "run", 1),
                Err(StoreError::RequestConflict)
            ));
        }
        assert!(hook_state_change("tracker", &json!({}), "run", 1).is_ok());
        assert!(hook_state_change("tracker", &Value::Null, "run", 1).is_ok());
    }

    #[test]
    fn a_state_update_requires_a_state_writes_declaration() {
        let previous = json!({"denied_count": 2}).as_object().unwrap().clone();
        // No declaration at all: every update, even a clear, is refused.
        for value in [json!({"denied_count": 3}), Value::Null] {
            assert!(matches!(
                validate_hook_state_update(None, &value, Some(&previous)),
                Err(StoreError::RequestConflict)
            ));
        }
        // A declaration with no fields only permits a clear of nothing.
        let empty: Vec<String> = Vec::new();
        assert!(validate_hook_state_update(Some(&empty), &Value::Null, None).is_ok());
        assert!(matches!(
            validate_hook_state_update(Some(&empty), &json!({"denied_count": 3}), None),
            Err(StoreError::RequestConflict)
        ));
    }

    #[test]
    fn a_returned_key_outside_the_declaration_is_refused() {
        let declaration = reads(&["project_revision", "seen_notes"]);
        // `rogue` is not declared: the answer is invalid and the old state stands.
        assert!(matches!(
            validate_hook_state_update(
                Some(&declaration),
                &json!({"project_revision": "rev-13", "rogue": true}),
                Some(
                    &json!({"project_revision": "rev-12"})
                        .as_object()
                        .unwrap()
                        .clone()
                ),
            ),
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            validate_hook_state_update(Some(&declaration), &json!({"rogue": true}), None),
            Err(StoreError::RequestConflict)
        ));
        // Every returned key declared is accepted, old state or none.
        assert!(
            validate_hook_state_update(
                Some(&declaration),
                &json!({"project_revision": "rev-13", "seen_notes": 2}),
                Some(
                    &json!({"project_revision": "rev-12", "seen_notes": 1})
                        .as_object()
                        .unwrap()
                        .clone()
                ),
            )
            .is_ok()
        );
        assert!(
            validate_hook_state_update(
                Some(&declaration),
                &json!({"project_revision": "rev-13"}),
                None,
            )
            .is_ok()
        );
    }

    #[test]
    fn a_null_clear_is_refused_when_an_old_key_is_undeclared() {
        let declaration = reads(&["project_revision"]);
        // Clearing would drop the undeclared `legacy`, so it is refused.
        let stale = json!({"project_revision": "rev-12", "legacy": true})
            .as_object()
            .unwrap()
            .clone();
        assert!(matches!(
            validate_hook_state_update(Some(&declaration), &Value::Null, Some(&stale)),
            Err(StoreError::RequestConflict)
        ));
        // Clearing state whose every key is declared is accepted, as is
        // clearing nothing.
        let own = json!({"project_revision": "rev-12"})
            .as_object()
            .unwrap()
            .clone();
        assert!(validate_hook_state_update(Some(&declaration), &Value::Null, Some(&own)).is_ok());
        assert!(validate_hook_state_update(Some(&declaration), &Value::Null, None).is_ok());
    }

    #[test]
    fn a_replacement_that_drops_an_undeclared_old_key_is_refused() {
        let declaration = reads(&["project_revision", "seen_notes"]);
        let stale = json!({"project_revision": "rev-12", "seen_notes": 1, "legacy": true})
            .as_object()
            .unwrap()
            .clone();
        // The returned keys are all declared, but the whole-state replacement
        // would silently remove the undeclared `legacy`.
        assert!(matches!(
            validate_hook_state_update(
                Some(&declaration),
                &json!({"project_revision": "rev-13", "seen_notes": 2}),
                Some(&stale),
            ),
            Err(StoreError::RequestConflict)
        ));
        // Dropping a declared old key (`seen_notes` goes away) is fine: the
        // handler owns every key it removes.
        let own = json!({"project_revision": "rev-12", "seen_notes": 1})
            .as_object()
            .unwrap()
            .clone();
        assert!(
            validate_hook_state_update(
                Some(&declaration),
                &json!({"project_revision": "rev-13"}),
                Some(&own),
            )
            .is_ok()
        );
    }

    #[test]
    fn validation_accepts_only_an_object_or_null() {
        let declaration = reads(&["project_revision"]);
        for value in [json!("text"), json!(7), json!(["project_revision"])] {
            assert!(matches!(
                validate_hook_state_update(Some(&declaration), &value, None),
                Err(StoreError::RequestConflict)
            ));
        }
    }

    #[test]
    fn a_committed_hook_state_reads_back_through_the_same_projection() {
        // The round trip the Runtime relies on: commit, read back by the
        // declared reads, replace, read back again.
        let mut state = ToolState::new();
        let declaration = reads(&["project_revision", "seen_notes"]);
        let first = json!({"project_revision": "rev-12", "seen_notes": 1});
        validate_hook_state_update(Some(&declaration), &first, None).unwrap();
        commit(&mut state, "tracker", &first, "first-run", 0);
        let read = reads(&["project_revision", "seen_notes"]);
        let previous = hook_state(&state, "tracker", &read).unwrap();
        let second = json!({"project_revision": "rev-13", "seen_notes": 2});
        validate_hook_state_update(Some(&declaration), &second, Some(&previous)).unwrap();
        commit(&mut state, "tracker", &second, "second-run", 1);
        assert_eq!(
            hook_state(&state, "tracker", &read).unwrap(),
            second.as_object().unwrap().clone()
        );
        validate_hook_state_update(Some(&declaration), &Value::Null, Some(&previous)).unwrap();
        commit(&mut state, "tracker", &Value::Null, "second-run", 2);
        assert!(hook_state(&state, "tracker", &read).is_none());
    }
}
