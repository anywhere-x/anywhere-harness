//! Protocol-native reasoning is private to the outbound adapter (PV-08).

use super::ModelProtocol;
use super::request::{arguments_json, wire_name};
use anywhere_engine_core::{AssistantMessage, ToolCall};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub(crate) struct NativeExchange<'a> {
    pub(crate) collect: bool,
    // Addresses identify entries in the borrowed input slice for this request only.
    pub(crate) histories: BTreeMap<usize, &'a NativeReply>,
}

pub(crate) struct AttemptReply {
    pub(crate) message: AssistantMessage,
    pub(crate) continuation: Option<NativeReply>,
}

impl From<AssistantMessage> for AttemptReply {
    fn from(message: AssistantMessage) -> Self {
        Self {
            message,
            continuation: None,
        }
    }
}

pub(crate) struct NativeReply {
    protocol: ModelProtocol,
    content: String,
    entries: Vec<NativeEntry>,
}

pub(super) enum NativeEntry {
    Reasoning(Value),
    Text(Value),
    Tool {
        original_call_id: Option<String>,
        item_id: Option<String>,
    },
}

impl NativeReply {
    #[cfg(test)]
    pub(crate) fn test_marker(content: &str) -> Self {
        Self {
            protocol: ModelProtocol::OpenAiResponses,
            content: content.into(),
            entries: Vec::new(),
        }
    }

    pub(super) fn responses<'a>(
        output: impl IntoIterator<Item = &'a Value>,
        reply: &AssistantMessage,
    ) -> Option<Self> {
        let mut visible = String::new();
        let mut entries = Vec::new();
        for item in output {
            let kind = string(item, "type")?;
            let complete = item
                .get("status")
                .is_none_or(|status| status.is_null() || status.as_str() == Some("completed"));
            if kind == "reasoning" {
                if complete && let Some(reasoning) = responses_reasoning(item) {
                    entries.push(NativeEntry::Reasoning(reasoning));
                }
                continue;
            }
            if !complete {
                return None;
            }
            let entry = match kind {
                "message" => {
                    let parts = item
                        .get("content")?
                        .as_array()?
                        .iter()
                        .map(|part| match string(part, "type")? {
                            "output_text" => {
                                let text = string(part, "text")?;
                                visible.push_str(text);
                                let annotations = part.get("annotations").and_then(Value::as_array);
                                Some(json!({"type":"output_text","text":text,
                                    "annotations":annotations.map_or(&[][..], Vec::as_slice)}))
                            }
                            "refusal" => {
                                let text = string(part, "refusal")?;
                                visible.push_str(text);
                                Some(json!({"type":"refusal","refusal":text}))
                            }
                            _ => None,
                        })
                        .collect::<Option<Vec<_>>>()?;
                    let mut message = json!({"type":"message","role":"assistant","content":parts,"status":"completed"});
                    if let Some(id) = string(item, "id").filter(|value| !value.is_empty()) {
                        message["id"] = json!(id);
                    }
                    NativeEntry::Text(message)
                }
                "function_call" | "custom_tool_call" => NativeEntry::Tool {
                    original_call_id: Some(string(item, "call_id")?.into()),
                    item_id: string(item, "id")
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned),
                },
                _ => return None,
            };
            entries.push(entry);
        }
        Self::new(ModelProtocol::OpenAiResponses, entries, &visible, reply)
    }

    pub(super) fn anthropic(
        entries: Vec<NativeEntry>,
        visible: &str,
        reply: &AssistantMessage,
    ) -> Option<Self> {
        Self::new(ModelProtocol::AnthropicMessages, entries, visible, reply)
    }

    fn new(
        protocol: ModelProtocol,
        entries: Vec<NativeEntry>,
        visible: &str,
        reply: &AssistantMessage,
    ) -> Option<Self> {
        if visible != reply.content
            || !entries
                .iter()
                .any(|entry| matches!(entry, NativeEntry::Reasoning(_)))
        {
            return None;
        }
        let tools = entries.iter().filter_map(|entry| match entry {
            NativeEntry::Tool {
                original_call_id, ..
            } => Some(original_call_id),
            _ => None,
        });
        if tools.clone().count() != reply.tool_calls.len()
            || tools
                .zip(&reply.tool_calls)
                .any(|(id, call)| id.as_deref().is_some_and(|id| id != call.id))
        {
            return None;
        }
        Some(Self {
            protocol,
            content: reply.content.clone(),
            entries,
        })
    }

    pub(super) fn replay(
        &self,
        protocol: ModelProtocol,
        reply: &AssistantMessage,
        custom_enabled: bool,
    ) -> Option<Vec<Value>> {
        if self.protocol != protocol || self.content != reply.content {
            return None;
        }
        let mut tools = reply.tool_calls.iter();
        let mut items = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            items.push(match entry {
                NativeEntry::Reasoning(item) | NativeEntry::Text(item) => item.clone(),
                NativeEntry::Tool { original_call_id, item_id } => {
                    let call = tools.next()?;
                    if protocol == ModelProtocol::OpenAiResponses {
                        responses_call(call, original_call_id.as_deref(), item_id.as_deref(), custom_enabled)
                    } else {
                        json!({"type":"tool_use","id":call.id,"name":wire_name(&call.name),"input":arguments_json(call)})
                    }
                }
            });
        }
        tools.next().is_none().then_some(items)
    }
}

fn responses_reasoning(item: &Value) -> Option<Value> {
    let encrypted = string(item, "encrypted_content").filter(|value| !value.is_empty())?;
    let id = string(item, "id").filter(|value| !value.is_empty())?;
    let summary = item
        .get("summary")?
        .as_array()?
        .iter()
        .map(|part| {
            if string(part, "type") != Some("summary_text") {
                return None;
            }
            Some(json!({"type":"summary_text","text":string(part, "text")?}))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(json!({"type":"reasoning", "id":id, "summary":summary, "encrypted_content":encrypted}))
}

fn responses_call(call: &ToolCall, original: Option<&str>, item_id: Option<&str>, custom_enabled: bool) -> Value {
    let mut item = super::request::responses_call(call, custom_enabled);
    item["status"] = json!("completed");
    if (!call.custom || custom_enabled) && original == Some(call.id.as_str())
        && let Some(item_id) = item_id
    {
        item["id"] = json!(item_id);
    }
    item
}

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}
