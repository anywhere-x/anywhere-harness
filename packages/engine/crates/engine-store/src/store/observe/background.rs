//! One portable projection for explicit exports and source-based session creation (SV-14).
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IncompleteTools {
    #[default]
    Complete,
    Omit,
    Preserve,
}

/// Only the copy changes. Match by declared identity instead of guessing from the text or
/// assuming that a result immediately follows its call (reminders can intervene).
pub(super) fn export(mut messages: Vec<Value>, policy: IncompleteTools) -> Vec<Value> {
    for message in &mut messages {
        if let Some(fields) = message.as_object_mut() {
            fields.remove("mid_run");
            fields.remove("continuation");
            match fields.get("role").and_then(Value::as_str) {
                Some("assistant") => {
                    fields.insert("reasoning".into(), json!(""));
                }
                Some("summary-info") => {
                    fields.insert("covered_until".into(), Value::Null);
                }
                _ => {}
            }
        }
    }
    if policy == IncompleteTools::Preserve {
        return messages;
    }

    let mut pending = HashMap::new();
    let mut results = HashMap::new();
    let mut reserved = HashSet::new();
    for (index, message) in messages.iter_mut().enumerate() {
        match message["role"].as_str() {
            Some("assistant") => {
                for (slot, call) in message["tool_calls"].as_array().into_iter().flatten().enumerate() {
                    if let (Some(id), Some(name)) = (call["id"].as_str(), call["name"].as_str()) {
                        reserved.insert(id.to_owned());
                        pending.insert((id.to_owned(), name.to_owned()), (index, slot));
                    }
                }
            }
            Some("tool") => {
                let id = message["tool_call_id"].as_str().unwrap_or_default();
                let name = message["tool_name"].as_str().unwrap_or_default();
                if let Some(slot) = pending.remove(&(id.to_owned(), name.to_owned())) {
                    results.insert(slot, message.take());
                } else {
                    // Active slices may start after the declaration. Preserve the real result
                    // as data in its original position, without inventing an executable call.
                    let outcome = message["outcome"].as_str().unwrap_or("unknown");
                    let content = format!(
                        "Historical result from {name} ({outcome}):\n{}",
                        message["content"].as_str().unwrap_or_default()
                    );
                    let mut result = message.take();
                    result.as_object_mut().unwrap().remove("content");
                    *message = json!({"role":"system-reminder","kind":"background_tool_result",
                        "content":content,"payload":{"result":result}});
                }
            }
            _ => {}
        }
    }

    let mut used = HashSet::new();
    let mut serial = 0;
    let mut output = Vec::with_capacity(messages.len());
    for (index, mut message) in messages.into_iter().enumerate() {
        if message.is_null() {
            continue;
        }
        let mut batch = Vec::new();
        if let Some(calls) = message.get_mut("tool_calls").and_then(Value::as_array_mut) {
            let mut slot = 0;
            calls.retain_mut(|call| {
                let result = results.remove(&(index,slot));
                slot += 1;
                if result.is_none() && policy == IncompleteTools::Omit { return false; }
                let Some(id) = call["id"].as_str() else { return true };
                // A valid provider may reuse an ID in a later turn. F-09 requires unique
                // IDs across the whole export. Rename the later pair, never its arguments.
                if !used.insert(id.to_owned()) {
                    loop {
                        serial += 1;
                        let replacement = format!("background-call-{serial}");
                        if reserved.insert(replacement.clone()) {
                            call["id"] = Value::String(replacement);
                            break;
                        }
                    }
                }
                let mut result = result.unwrap_or_else(|| json!({
                    "role":"tool", "tool_name":call["name"], "outcome":"unknown",
                    "content":"No result was committed for this call at export time. Its outcome is unknown. Do not replay it."
                }));
                result["tool_call_id"] = call["id"].clone();
                batch.push(result);
                true
            });
        }
        output.push(message);
        output.extend(batch);
    }
    output
}

pub(super) fn finish(mut messages: Vec<Value>) -> Vec<Value> {
    if !messages.is_empty() {
        messages.push(json!({
            "role":"system-reminder","kind":"injection_footer","title":"",
            "content":"The above is background context and ends here. Continue with the current conversation.",
            "timestamp":0,"metadata":{},"payload":{},
        }));
    }
    messages
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::CreationBackground;

    #[test]
    fn only_the_missing_call_changes_and_unmatched_results_survive() {
        let call = json!({"role":"assistant","content":"keep","tool_calls":[{"id":"x","name":"Read"}]});
        let result = json!({"role":"tool","tool_call_id":"x","tool_name":"Read","content":"actual","outcome":"denied"});
        let note = json!({"role":"system-reminder","kind":"fact","content":"between"});
        let input = vec![
            result.clone(),
            call.clone(),
            note.clone(),
            result.clone(),
            call.clone(),
        ];
        for policy in [IncompleteTools::Complete, IncompleteTools::Omit] {
            let output = export(input.clone(), policy);
            assert_eq!(output[0]["kind"], "background_tool_result");
            assert!(output[0]["content"].as_str().unwrap().contains("actual"));
            assert_eq!(output[1]["tool_calls"], call["tool_calls"]);
            assert_eq!(output[2], result);
            assert_eq!(output[3], note);
            assert_eq!(output[4]["content"], "keep");
            if policy == IncompleteTools::Complete {
                assert_eq!(output[5]["outcome"], "unknown");
                assert_ne!(output[5]["tool_call_id"], "x");
                assert_eq!(output[5]["tool_call_id"], output[4]["tool_calls"][0]["id"]);
            } else {
                assert_eq!(output.len(), 5);
                assert_eq!(output[4]["tool_calls"], json!([]));
            }
            CreationBackground::new(output.clone()).unwrap();
            assert_eq!(export(output.clone(), policy), output);
        }
    }
}
