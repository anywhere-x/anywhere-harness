//! F-03: freeze portable background without system instructions or incomplete call batches.

use std::collections::{HashMap, HashSet};

use anywhere_engine_core::{Message, PortError, SystemReminder};
use anywhere_engine_runtime::message_codec::encode_message;
use serde_json::Value;

const FOOTER: &str = "The above is the inherited main agent context and ends here";

pub(super) fn capture(context: &[Message]) -> Result<Vec<Value>, PortError> {
    let mut captured = Vec::new();
    let mut declared = HashSet::new();
    let mut rest = context;
    while let Some((message, next)) = rest.split_first() {
        rest = next;
        match message {
            Message::System(_) | Message::SystemReminder(_) | Message::Tool(_) => {}
            Message::Assistant(reply) if !reply.tool_calls.is_empty() => {
                let boundary = rest
                    .iter()
                    .take_while(|message| matches!(message, Message::Tool(_)))
                    .count();
                let (tools, next) = rest.split_at(boundary);
                rest = next;
                let mut pending: HashMap<_, _> = reply
                    .tool_calls
                    .iter()
                    .map(|call| (call.id.as_str(), call.name.as_str()))
                    .collect();
                if pending.len() != reply.tool_calls.len()
                    || pending.keys().any(|id| declared.contains(id))
                {
                    continue;
                }
                let accepted: Vec<_> = tools.iter().filter(|message| {
                    matches!(message, Message::Tool(result)
                        if pending.get(result.tool_call_id.as_str()) == Some(&result.tool_name.as_str())
                        && pending.remove(result.tool_call_id.as_str()).is_some())
                }).collect();
                if pending.is_empty() {
                    declared.extend(reply.tool_calls.iter().map(|call| call.id.as_str()));
                    captured.push(portable(message)?);
                    for result in accepted {
                        captured.push(portable(result)?);
                    }
                }
            }
            _ => captured.push(portable(message)?),
        }
    }
    captured.push(encode_message(&Message::SystemReminder(SystemReminder {
        title: "Inherited Context Boundary".into(),
        kind: "injection_footer".into(),
        content: FOOTER.into(),
        ..SystemReminder::default()
    }))?);
    Ok(captured)
}

fn portable(message: &Message) -> Result<Value, PortError> {
    let mut encoded = encode_message(message)?;
    match message {
        Message::Assistant(_) => {
            // Creation background carries visible content, never reasoning or provider state.
            encoded["reasoning"] = Value::String(String::new());
            if let Some(calls) = encoded["tool_calls"].as_array_mut() {
                for call in calls {
                    if let Some(fields) = call.as_object_mut() {
                        fields.remove("argument_error");
                    }
                }
            }
        }
        Message::SummaryInfo(_) => encoded["covered_until"] = Value::Null,
        _ => {}
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use anywhere_engine_core::{
        AssistantMessage, SystemMessage, ToolCall, ToolMessage, ToolStatus, UserMessage,
    };
    use anywhere_engine_store::store::CreationBackground;
    use serde_json::json;

    use super::*;

    // @scenario fork-session@e692c12877f4135b
    #[test]
    fn captures_complete_visible_batches_and_drops_private_or_unpaired_items() {
        let call = |id: &str| ToolCall {
            id: id.into(),
            name: "Read".into(),
            ..ToolCall::default()
        };
        let complete = call("old-call");
        let pending = call("unfinished");
        let orphan = call("orphan");
        let context = vec![
            Message::System(SystemMessage {
                content: "Private policy".into(),
                ..SystemMessage::default()
            }),
            Message::SystemReminder(SystemReminder {
                kind: "environment".into(),
                content: "Current environment".into(),
                ..SystemReminder::default()
            }),
            Message::User(UserMessage {
                content: "User input".into(),
                ..UserMessage::default()
            }),
            Message::Assistant(AssistantMessage {
                content: "Working".into(),
                reasoning: "Private reasoning".into(),
                tool_calls: vec![complete.clone()],
                ..AssistantMessage::default()
            }),
            Message::Tool(ToolMessage::new(
                &orphan,
                "Incomplete past batch",
                ToolStatus::Completed,
            )),
            Message::Tool(ToolMessage::new(&complete, "Result", ToolStatus::Completed)),
            Message::Assistant(AssistantMessage {
                content: "Current tool request".into(),
                tool_calls: vec![pending],
                ..AssistantMessage::default()
            }),
        ];
        let captured = capture(&context).unwrap();
        let roles: Vec<_> = captured
            .iter()
            .map(|msg| msg["role"].as_str().unwrap())
            .collect();
        assert_eq!(roles, ["user", "assistant", "tool", "system-reminder"]);
        assert_eq!(captured[1]["reasoning"], "");
        assert_eq!(captured[1]["tool_calls"][0]["id"], "old-call");
        assert_eq!(captured[2]["tool_call_id"], "old-call");
        assert_eq!(captured[3]["kind"], json!("injection_footer"));
        CreationBackground::new(captured).unwrap();
    }
}
