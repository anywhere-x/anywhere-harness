use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use super::{ActiveContextEntry, CompactionProjection, ContextCoordinate, StoreError};

pub(crate) const SUMMARY_ROLE: &str = "summary-info";

/// CP-03/04. Entries are in model order: the active summary first, then the
/// original entries by their real Journal coordinate. The estimator belongs
/// to the model request path and does not alter these persisted identities.
pub fn choose_compaction_cut(
    entries: &[ActiveContextEntry],
    reserve_tokens: u64,
    mut estimate_tokens: impl FnMut(&ActiveContextEntry) -> u64,
) -> Result<Option<ContextCoordinate>, StoreError> {
    let layout = entries
        .iter()
        .map(CutEntry::from_active)
        .collect::<Result<Vec<_>, _>>()?;
    let dependencies = dependencies(&layout)?;
    let Some(last) = entries
        .len()
        .checked_sub(1)
        .filter(|last| *last > 0 && !layout[*last].summary)
    else {
        return Ok(None);
    };
    let first_original = layout.partition_point(|entry| entry.summary).max(1);
    let mut spent = estimate_tokens(&entries[last]);
    let mut cut = last;
    for index in (first_original..last).rev() {
        let tokens = estimate_tokens(&entries[index]);
        let Some(total) = spent
            .checked_add(tokens)
            .filter(|total| *total <= reserve_tokens)
        else {
            break;
        };
        cut = index;
        spent = total;
    }
    let cut = safe_cut(cut, &dependencies);
    Ok((cut > 0).then(|| layout[cut].coordinate))
}

/// Enough of an active record to check a boundary, without bringing back its
/// body from SQL just to validate a cut selected by the warm Run.
pub(crate) struct CutEntry {
    pub(crate) coordinate: ContextCoordinate,
    pub(crate) summary: bool,
    pub(crate) calls: Vec<String>,
    pub(crate) result_of: Option<String>,
}

impl CutEntry {
    pub(crate) fn from_active(entry: &ActiveContextEntry) -> Result<Self, StoreError> {
        let message = &entry.message;
        let role = message["role"]
            .as_str()
            .ok_or(StoreError::InconsistentState)?;
        let calls = if role == "assistant" {
            message["tool_calls"]
                .as_array()
                .ok_or(StoreError::InconsistentState)?
                .iter()
                .map(|call| {
                    call["id"]
                        .as_str()
                        .map(str::to_owned)
                        .ok_or(StoreError::InconsistentState)
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        let result_of = (role == "tool")
            .then(|| {
                message["tool_call_id"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or(StoreError::InconsistentState)
            })
            .transpose()?;
        Ok(Self {
            coordinate: entry.coordinate,
            summary: role == SUMMARY_ROLE,
            calls,
            result_of,
        })
    }
}

pub(crate) fn retained_at(
    entries: &[CutEntry],
    cut: ContextCoordinate,
) -> Result<Vec<ContextCoordinate>, StoreError> {
    let dependencies = dependencies(entries)?;
    let index = entries
        .iter()
        .position(|entry| entry.coordinate == cut)
        .filter(|index| *index > 0 && !entries[*index].summary)
        .ok_or(StoreError::RequestConflict)?;
    if safe_cut(index, &dependencies) != index {
        return Err(StoreError::RequestConflict);
    }
    Ok(entries[index..]
        .iter()
        .map(|entry| entry.coordinate)
        .collect())
}

fn dependencies(entries: &[CutEntry]) -> Result<Vec<Option<usize>>, StoreError> {
    let mut calls = HashMap::<&str, usize>::new();
    let mut active = HashSet::new();
    let mut previous_original = None;
    entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let coordinate = entry.coordinate;
            if coordinate.seq == 0 || !active.insert(coordinate) {
                return Err(StoreError::InconsistentState);
            }
            if entry.summary {
                if previous_original.is_some()
                    || !entry.calls.is_empty()
                    || entry.result_of.is_some()
                {
                    return Err(StoreError::InconsistentState);
                }
            } else {
                if previous_original.is_some_and(|previous| previous >= coordinate) {
                    return Err(StoreError::InconsistentState);
                }
                previous_original = Some(coordinate);
            }
            for id in &entry.calls {
                calls.insert(id, index);
            }
            // A result whose parent is unavailable cannot remain in a shortened
            // request. Keep the whole context if the proposed tail contains it.
            Ok(entry
                .result_of
                .as_deref()
                .map(|id| calls.get(id).copied().unwrap_or(0)))
        })
        .collect()
}

fn safe_cut(mut cut: usize, dependencies: &[Option<usize>]) -> usize {
    for (i, dependency) in dependencies.iter().enumerate().rev() {
        if i < cut {
            break;
        }
        if let Some(call) = *dependency {
            cut = cut.min(call);
        }
    }
    cut
}

pub(crate) struct Publication {
    pub(crate) cut: ContextCoordinate,
    pub(crate) summary: String,
    pub(crate) reminder: Value,
}

impl Publication {
    /// Used by the incremental writer and by a verified Journal rebuild.
    pub(crate) fn from_fact(content: &Value) -> Result<Option<Self>, StoreError> {
        match content["outcome"].as_str() {
            Some("completed") => {
                let cut: ContextCoordinate = serde_json::from_value(content["cut"].clone())
                    .map_err(|_| StoreError::InconsistentState)?;
                let summary = content["summary"]
                    .as_str()
                    .ok_or(StoreError::InconsistentState)?;
                let reminder = &content["message"];
                if cut.seq == 0 || summary.trim().is_empty() || !is_compaction_reminder(reminder) {
                    return Err(StoreError::InconsistentState);
                }
                Ok(Some(Self {
                    cut,
                    summary: summary.to_owned(),
                    reminder: reminder.clone(),
                }))
            }
            Some("failed" | "interrupted" | "skipped") => {
                if ["cut", "summary", "message", "archive"]
                    .iter()
                    .any(|key| content.get(key).is_some())
                {
                    return Err(StoreError::InconsistentState);
                }
                Ok(None)
            }
            _ => Err(StoreError::InconsistentState),
        }
    }

    pub(crate) fn project(
        &self,
        seq: u64,
        occurred_at: f64,
        retained: Vec<ContextCoordinate>,
    ) -> Result<CompactionProjection, StoreError> {
        if self.cut.seq >= seq || !occurred_at.is_finite() || occurred_at < 0.0 {
            return Err(StoreError::InconsistentState);
        }
        let summary = ActiveContextEntry {
            coordinate: ContextCoordinate { seq, idx: 0 },
            message: json!({
                "role": SUMMARY_ROLE,
                "content": self.summary,
                "covered_until": self.cut.seq,
                "timestamp": occurred_at,
                "metadata": {},
            }),
        };
        let mut reminder = self.reminder.clone();
        reminder["timestamp"] = json!(occurred_at);
        Ok(CompactionProjection {
            summary,
            retained,
            reminder: ActiveContextEntry {
                coordinate: ContextCoordinate { seq, idx: 1 },
                message: reminder,
            },
        })
    }
}

pub(crate) fn is_compaction_reminder(message: &Value) -> bool {
    message["role"] == "system-reminder"
        && message["kind"] == "context_compacted"
        && message["title"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
        && message["content"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
}
