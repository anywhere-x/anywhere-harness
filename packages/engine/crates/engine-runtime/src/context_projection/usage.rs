use super::*;
use anywhere_engine_store::store::observe::ContextUsageEstimate;

/// Meter the same authorized request as the context detail without constructing
/// its display cards or serializing its response.
pub fn estimate_snapshot(
    snapshot: &ContextSnapshot,
    tools: &[ResponsesTool],
) -> Option<ContextUsageEstimate> {
    let input = snapshot.wire_source()?;
    let sources = snapshot.wire_entries();
    if sources.len() >= MAX_SOURCES || tools.len() > MAX_SOURCES {
        return None;
    }
    let mut budget = Budget::new(INPUT_BYTES);
    budget.measure(input.model_options()).ok()?;
    budget.measure(input.prompt_config()).ok()?;
    for tool in tools {
        budget.measure(&tool.parameters).ok()?;
        budget.consume(tool.name.len().saturating_add(tool.description.len())).ok()?;
    }
    let (session_id, agent_id) = input.identity();
    let mut messages = crate::prompts::system_messages(
        input.prompt_config(),
        input.is_main(),
        PromptIdentity { session_id, agent_id },
    );
    if messages.len() + sources.len() > MAX_SOURCES {
        return None;
    }
    let system_count = messages.len();
    for (_, fields) in sources {
        budget.measure(fields).ok()?;
        messages.push(decode_message(Value::Object(fields.clone())).ok()?);
    }
    let (context, directory) = crate::execution::compaction::with_archive_directory(
        &messages[system_count..], &input.compaction_archives,
    );
    if let Some(slot) = directory {
        let message = context[slot].clone();
        messages.insert(system_count + slot, message);
    }
    measure_request(input.model_options(), messages, tools)
}

pub(super) fn measure_request(
    model: &Value,
    mut messages: Vec<Message>,
    tools: &[ResponsesTool],
) -> Option<ContextUsageEstimate> {
    let (identity, config) = observation_request(model).ok()?;
    let mut complete = true;
    let mut used = 0_u64;
    for message in &mut messages {
        let attachments = match message {
            Message::User(user) => std::mem::take(&mut user.attachments),
            Message::Tool(tool) => std::mem::take(&mut tool.attachments),
            _ => continue,
        };
        for attachment in attachments {
            if supports_attachment(&attachment.mime_type, &config.input_types) {
                match attachment.tokens_estimated {
                    Some(tokens) => used = used.saturating_add(tokens),
                    None => complete = false,
                }
            }
        }
    }
    let (body, emissions) = request::project(identity.provider, &config, &messages, tools).ok()?;
    used = used.saturating_add(body.get("tools").map_or(0, tokens));
    for emission in emissions {
        let wire = native_value(&body, emission.path)?;
        let (estimate, opaque) = native_entry_tokens(identity.provider, emission.path, wire);
        used = used.saturating_add(estimate);
        complete &= !opaque;
    }
    Some(ContextUsageEstimate { used, complete })
}
