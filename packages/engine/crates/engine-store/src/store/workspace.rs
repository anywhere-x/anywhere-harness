//! DV-08: workspace declarations and their projection inside the committed config view.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::StoreError;

pub(crate) const STATE: &str = "__workspace_state";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceState {
    pub current_workspace_id: String,
    pub list: Vec<WorkspaceDirectory>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceDirectory {
    pub id: String,
    pub cwd: String,
}

fn entries(config: &Map<String, Value>) -> &[Value] {
    config
        .get("workspaces")
        .and_then(|section| section["list"].as_array())
        .map_or(&[], Vec::as_slice)
}

pub fn cwd<'a>(config: &'a Map<String, Value>, id: &str) -> Option<&'a str> {
    config
        .get(STATE)?
        .get("list")?
        .as_array()?
        .iter()
        .find(|entry| entry["id"] == id)?["cwd"]
        .as_str()
        .filter(|cwd| !cwd.is_empty())
}

fn active(config: &Map<String, Value>) -> &str {
    config
        .get("workspaces")
        .and_then(|section| section["active"].as_str())
        .unwrap_or_default()
}

impl WorkspaceState {
    pub fn from_config(config: &Map<String, Value>) -> Result<Self, StoreError> {
        if let Some(state) = config.get(STATE) {
            return Self::decode(state);
        }
        Ok(Self {
            current_workspace_id: active(config).to_owned(),
            list: entries(config)
                .iter()
                .map(|entry| {
                    Ok(WorkspaceDirectory {
                        id: entry["id"]
                            .as_str()
                            .ok_or(StoreError::InconsistentState)?
                            .to_owned(),
                        cwd: entry["path"]
                            .as_str()
                            .ok_or(StoreError::InconsistentState)?
                            .to_owned(),
                    })
                })
                .collect::<Result<_, StoreError>>()?,
        })
    }

    pub fn cwd(&self, id: &str) -> Option<&str> {
        self.list
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.cwd.as_str())
            .filter(|cwd| !cwd.is_empty())
    }

    /// The one decode-validate for a tool-declared workspace state. The commit
    /// gate and the Runtime's C-05 preview must read the same declaration the
    /// same way, so this is part of the store's public surface.
    pub fn decode(value: &Value) -> Result<Self, StoreError> {
        let state: Self =
            serde_json::from_value(value.clone()).map_err(|_| StoreError::RequestConflict)?;
        let mut seen = std::collections::HashSet::new();
        if state
            .list
            .iter()
            .any(|entry| entry.id.is_empty() || !seen.insert(&entry.id))
            || (!state.current_workspace_id.is_empty()
                && !seen.contains(&state.current_workspace_id))
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(state)
    }

    pub fn apply(&self, config: &mut Map<String, Value>) -> Result<(), StoreError> {
        if !entries(config)
            .iter()
            .map(|item| item["id"].as_str())
            .eq(self.list.iter().map(|entry| Some(entry.id.as_str())))
        {
            return Err(StoreError::RequestConflict);
        }
        let workspace = config
            .get_mut("workspaces")
            .and_then(Value::as_object_mut)
            .ok_or(StoreError::RequestConflict)?;
        workspace.insert("active".into(), self.current_workspace_id.clone().into());
        config.insert(
            STATE.into(),
            serde_json::to_value(self).map_err(|_| StoreError::InconsistentState)?,
        );
        Ok(())
    }

    pub(crate) fn apply_to_text(&self, raw: &str) -> Result<String, StoreError> {
        let mut config = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        self.apply(&mut config)?;
        Ok(super::journal::canonical_object(&config))
    }
}

/// The SA-05 intake declaration carries only the adopted workspace directory.
pub(crate) fn apply_fallback(
    config: &mut Map<String, Value>,
    value: &Value,
) -> Result<(), StoreError> {
    let fallback = WorkspaceState::decode(value)?;
    let [adopted] = fallback.list.as_slice() else {
        return Err(StoreError::InconsistentState);
    };
    let mut state = WorkspaceState::from_config(config)?;
    let entry = state
        .list
        .iter_mut()
        .find(|entry| entry.id == adopted.id)
        .ok_or(StoreError::InconsistentState)?;
    entry.cwd.clone_from(&adopted.cwd);
    state.apply(config)
}

/// An input replaces the active selection. A remembered cwd follows only
/// a workspace whose declared Device and path survive that input.
pub(crate) fn inherit(
    config: &mut Map<String, Value>,
    previous: Option<&Map<String, Value>>,
) -> Result<(), StoreError> {
    config.remove(STATE);
    let Some(previous) = previous.filter(|previous| previous.contains_key(STATE)) else {
        return Ok(());
    };
    let old = WorkspaceState::from_config(previous)?;
    let mut next = WorkspaceState::from_config(config)?;
    let mut changed = false;
    for (entry, declared) in next.list.iter_mut().zip(entries(config)) {
        if let Some(cwd) = old.cwd(&entry.id)
            && entries(previous).iter().any(|prior| {
                prior["id"] == declared["id"]
                    && prior["device"] == declared["device"]
                    && prior["path"] == declared["path"]
            })
            && entry.cwd != cwd
        {
            entry.cwd = cwd.to_owned();
            changed = true;
        }
    }
    if changed {
        config.insert(
            STATE.into(),
            serde_json::to_value(next).map_err(|_| StoreError::InconsistentState)?,
        );
    }
    Ok(())
}
