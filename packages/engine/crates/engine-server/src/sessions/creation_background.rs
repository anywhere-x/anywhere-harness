//! The create endpoint accepts the portable background returned by context reads.

use std::collections::{HashMap, HashSet};

use anywhere_engine_store::store::CreationBackground;
use serde::Serialize;
use serde_json::Value;

const PREFIX: &str = "/background_messages";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct BackgroundError {
    path: String,
    reason: &'static str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    missing_tool_call_ids: Vec<String>,
}

impl BackgroundError {
    fn at(path: String, reason: &'static str) -> Self {
        Self {
            path,
            reason,
            missing_tool_call_ids: Vec::new(),
        }
    }

    fn invalid(path: String) -> Self {
        Self::at(path, "invalid_message")
    }
}

type Result<T> = std::result::Result<T, BackgroundError>;

pub(super) fn normalize(messages: Value) -> Result<CreationBackground> {
    let messages = match messages {
        Value::Null => return Ok(CreationBackground::default()),
        Value::Array(messages) => messages,
        _ => return Err(BackgroundError::invalid(PREFIX.into())),
    };
    let order = declaration_order(&messages)?;
    let mut messages = messages.into_iter().map(Some).collect::<Vec<_>>();
    let ordered = order
        .iter()
        .map(|index| {
            messages[*index]
                .take()
                .expect("each background index occurs once")
        })
        .collect();

    CreationBackground::new_located(ordered)
        .map_err(|index| BackgroundError::invalid(format!("{PREFIX}/{}", order[index])))
}

/// Map each result to its declared position while keeping other entries in place.
fn declaration_order(messages: &[Value]) -> Result<Vec<usize>> {
    let mut order = Vec::with_capacity(messages.len());
    let mut declared = HashSet::new();
    let mut batch = None;
    for (index, message) in messages.iter().enumerate() {
        if message["role"] == "tool" {
            let path = format!("{PREFIX}/{index}/tool_call_id");
            let id = message["tool_call_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| BackgroundError::invalid(path.clone()))?;
            let Some(Batch { slots, results, .. }) = &mut batch else {
                return Err(BackgroundError::at(path, "unmatched_tool_result"));
            };
            let Some(&slot) = slots.get(id) else {
                return Err(BackgroundError::at(path, "unmatched_tool_result"));
            };
            if results[slot].replace(index).is_some() {
                return Err(BackgroundError::at(path, "duplicate_tool_result"));
            }
            continue;
        }

        finish_batch(batch.take(), &mut order)?;
        order.push(index);
        if message["role"] == "assistant" {
            let Some(calls) = message.get("tool_calls") else {
                continue;
            };
            let calls = calls
                .as_array()
                .ok_or_else(|| BackgroundError::invalid(format!("{PREFIX}/{index}/tool_calls")))?;
            if calls.is_empty() {
                continue;
            }
            let mut slots = HashMap::with_capacity(calls.len());
            for (slot, call) in calls.iter().enumerate() {
                let path = format!("{PREFIX}/{index}/tool_calls/{slot}/id");
                let id = call["id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| BackgroundError::invalid(path.clone()))?;
                if !declared.insert(id) {
                    return Err(BackgroundError::at(path, "duplicate_tool_call_id"));
                }
                slots.insert(id, slot);
            }
            batch = Some(Batch {
                index,
                calls,
                slots,
                results: vec![None; calls.len()],
            });
        }
    }
    finish_batch(batch, &mut order)?;
    Ok(order)
}

struct Batch<'a> {
    index: usize,
    calls: &'a [Value],
    slots: HashMap<&'a str, usize>,
    results: Vec<Option<usize>>,
}

fn finish_batch(batch: Option<Batch<'_>>, order: &mut Vec<usize>) -> Result<()> {
    let Some(batch) = batch else { return Ok(()) };
    if batch.results.iter().all(Option::is_some) {
        order.extend(batch.results.into_iter().flatten());
        return Ok(());
    }
    let missing_tool_call_ids = batch
        .calls
        .iter()
        .zip(batch.results)
        .filter(|(_, result)| result.is_none())
        .map(|(call, _)| {
            call["id"]
                .as_str()
                .expect("checked tool call id")
                .to_owned()
        })
        .collect();
    Err(BackgroundError {
        path: format!("{PREFIX}/{}/tool_calls", batch.index),
        reason: "unclosed_tool_calls",
        missing_tool_call_ids,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn preserves_messages_and_sorts_only_contiguous_tool_results() {
        let messages = [
            json!({"role":"summary-info", "content":"Earlier work"}),
            json!({"role":"assistant", "content":"", "tool_calls":[
                {"id":"a", "name":"Read"},
                {"id":"b", "name":"Read"},
            ]}),
            json!({"role":"tool", "tool_call_id":"b", "tool_name":"Read", "content":"missing"}),
            json!({"role":"tool", "tool_call_id":"a", "tool_name":"Read", "content":"found"}),
            json!({"role":"system-reminder", "content":"Historical fact"}),
        ];
        assert_eq!(declaration_order(&messages).unwrap(), [0, 1, 3, 2, 4]);
        assert!(normalize(json!(messages)).is_ok());
    }

    #[test]
    fn pairing_errors_report_request_positions() {
        let assistant = json!({"role":"assistant", "content":"", "tool_calls":[
            {"id":"a", "name":"Read"},
            {"id":"b", "name":"Read"},
        ]});
        let result =
            json!({"role":"tool", "tool_call_id":"a", "tool_name":"Read", "content":"found"});
        let unmatched =
            json!({"role":"tool", "tool_call_id":"other", "tool_name":"Read", "content":"found"});
        let repeated_call = json!({"role":"assistant", "content":"", "tool_calls":[
            {"id":"a", "name":"Read"},
            {"id":"a", "name":"Read"},
        ]});
        for (messages, expected) in [
            (
                json!([assistant, result]),
                json!({
                    "path":"/background_messages/0/tool_calls", "reason":"unclosed_tool_calls",
                    "missing_tool_call_ids":["b"]
                }),
            ),
            (
                json!([assistant, unmatched]),
                json!({
                    "path":"/background_messages/1/tool_call_id", "reason":"unmatched_tool_result"
                }),
            ),
            (
                json!([assistant, result, result]),
                json!({
                    "path":"/background_messages/2/tool_call_id", "reason":"duplicate_tool_result"
                }),
            ),
            (
                json!([repeated_call]),
                json!({
                    "path":"/background_messages/0/tool_calls/1/id", "reason":"duplicate_tool_call_id"
                }),
            ),
        ] {
            let error = normalize(messages)
                .err()
                .expect("background must be rejected");
            assert_eq!(serde_json::to_value(error).unwrap(), expected);
        }
    }

    #[test]
    fn private_and_display_fields_are_rejected_without_echoing_values() {
        for message in [
            json!({"role":"system", "content":"private value"}),
            json!({"role":"assistant", "content":"", "reasoning":"private value"}),
            json!({"role":"assistant", "content":"", "continuation":{"signature":"private value"}}),
            json!({"role":"summary-info", "content":"private value", "covered_until":3}),
            json!({"role":"user", "content":"private value", "id":"context:1"}),
            json!({"role":"user", "content":"", "metadata":{"$enc":"private value"}}),
        ] {
            let error = normalize(json!([message]))
                .err()
                .expect("background must be rejected");
            assert_eq!(
                serde_json::to_value(error).unwrap(),
                json!({
                    "path":"/background_messages/0", "reason":"invalid_message"
                })
            );
        }
        assert!(normalize(Value::Null).is_ok());
        assert!(normalize(json!([])).is_ok());
    }
}
