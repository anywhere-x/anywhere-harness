//! Authorized current-request preview (SV-01, SV-14). No transport or secret resolver is needed.

use std::{
    collections::BTreeMap,
    io::{self, Write},
};

use anywhere_engine_core::{Attachment, Message};
use anywhere_engine_store::store::observe::ContextSnapshot;
use serde_json::{Map, Value, json};

use crate::{
    message_codec::decode_message,
    prompts::PromptIdentity,
    model_http::{
        ModelProtocol, ResponsesTool,
        media::supports_attachment,
        request::{self, NativePath},
    },
    model_port::observation_request,
};

const INPUT_BYTES: usize = 8 * 1024 * 1024;
/// Inclusive upper bound on native request entries, system messages included.
/// Exactly `MAX_SOURCES` is accepted; one more is `TooLarge`.
const MAX_SOURCES: usize = 4096;
const MAX_NATIVE_ENTRIES: usize = 4096;
const TOKEN_NOTE: &str = "Estimated model input footprint. Provider-reported usage is separate.";
/// Stable id of the read-time synthesized compaction-archive-directory reminder. It is not a
/// committed context entry; its source record is delivered in `system_messages` under this id.
pub(crate) const DIRECTORY_SOURCE_ID: &str = "system:compaction-archive-directory:0";
const OPAQUE_REASONING_NOTE: &str =
    "Estimated visible model input. Encrypted reasoning occupancy is unknown.";
const OMITTED_MEDIA_NOTE: &str =
    "Estimated model input. This preview did not fetch attachment bytes from the Device.";
const TOOL_NOTE: &str =
    "Estimated from the final tool definitions: UTF-8 JSON bytes divided by four, rounded up.";
const PARTS: [&str; 5] = [
    "system_prompt",
    "builtin_tools",
    "mcp_tools",
    "skills",
    "context",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextProjectionError {
    InvalidInput,
    TooLarge,
}

#[derive(Clone, Copy)]
pub enum ToolOrigin {
    Builtin,
    Mcp,
}

/// Tool origins come from the same producer as the definitions, in the same order.
#[derive(Clone, Copy, Default)]
pub struct ProjectionTools<'a> {
    pub definitions: &'a [ResponsesTool],
    pub origins: &'a [Option<ToolOrigin>],
}

pub struct ContextProjection {
    pub system_messages: Value,
    pub wire: Value,
}

mod usage;
pub use usage::estimate_snapshot;

/// CP-02. Meter the same native request entries used by the public context
/// detail, without building previews, resolving secrets, or reading attachments.
pub(crate) fn estimate_request_tokens(
    model: &Value,
    config: &Map<String, Value>,
    is_main: bool,
    identity: PromptIdentity<'_>,
    context: &[Message],
    tools: &[ResponsesTool],
) -> Option<u64> {
    let mut messages = crate::prompts::system_messages(config, is_main, identity);
    messages.extend_from_slice(context);
    usage::measure_request(model, messages, tools).map(|estimate| estimate.used)
}

fn message_attachments(message: &Message) -> &[Attachment] {
    match message {
        Message::User(user) => &user.attachments,
        Message::Tool(tool) => &tool.attachments,
        _ => &[],
    }
}

fn estimate_attachments(messages: &[Message], input_types: &[String]) -> u64 {
    messages.iter().flat_map(message_attachments)
        .filter(|attachment| supports_attachment(&attachment.mime_type, input_types))
        .filter_map(|attachment| attachment.tokens_estimated)
        .fold(0, u64::saturating_add)
}

fn native_value(body: &Map<String, Value>, path: NativePath) -> Option<&Value> {
    match path {
        NativePath::System => body.get("system"),
        NativePath::Messages(index) => body.get("messages")?.get(index),
        NativePath::Input(index) => body.get("input")?.get(index),
    }
}

/// The Store captured the active entries, render inputs and V-19 usage baseline
/// at the same revision. The HTTP read limits the combined JSON response.
pub fn project(
    snapshot: &ContextSnapshot,
    tools: ProjectionTools<'_>,
) -> Result<Option<ContextProjection>, ContextProjectionError> {
    let Some(input) = snapshot.wire_source() else {
        return Ok(None);
    };
    let sources = snapshot.wire_entries();
    if sources.len() > MAX_SOURCES || tools.definitions.len() > MAX_SOURCES {
        return Err(ContextProjectionError::TooLarge);
    }
    let mut budget = Budget::new(INPUT_BYTES);
    budget.measure(input.model_options())?;
    budget.measure(input.prompt_config())?;
    let (identity, config) = observation_request(input.model_options())
        .map_err(|_| ContextProjectionError::InvalidInput)?;
    for tool in tools.definitions {
        budget.measure(&tool.parameters)?;
        budget.consume(tool.name.len().saturating_add(tool.description.len()))?;
    }
    let (session_id, agent_id) = input.identity();
    let mut messages = crate::prompts::system_messages(
        input.prompt_config(),
        input.is_main(),
        PromptIdentity { session_id, agent_id },
    );
    if sources.len() + messages.len() > MAX_SOURCES {
        return Err(ContextProjectionError::TooLarge);
    }
    let mut ids = Vec::with_capacity(sources.len() + messages.len());
    let mut source_counts = BTreeMap::new();
    for message in &messages {
        let Message::System(system) = message else {
            return Err(ContextProjectionError::InvalidInput);
        };
        let source = system_source(&system.source);
        let index = source_counts.entry(source).or_insert(0_usize);
        ids.push(format!("system:{source}:{index}"));
        *index += 1;
    }
    messages.reserve(sources.len());
    let system_count = messages.len();
    for (key, fields) in sources {
        budget.consume(key.len())?;
        serde_json::to_writer(&mut budget, fields).map_err(|_| ContextProjectionError::TooLarge)?;
        let message = decode_message(Value::Object(fields.clone()))
            .map_err(|_| ContextProjectionError::InvalidInput)?;
        ids.push(format!("context:{key}"));
        messages.push(message);
    }
    let (context, directory) = crate::execution::compaction::with_archive_directory(
        &messages[system_count..], &input.compaction_archives,
    );
    if let Some(slot) = directory {
        let message = context[slot].clone();
        // The synthesized directory reminder has no committed context entry, so the card's
        // source_ids would reference an id no catalog row carries. The producer declares the
        // source it generated: the same id gains its record in the system_messages catalog.
        ids.insert(system_count + slot, DIRECTORY_SOURCE_ID.into());
        messages.insert(system_count + slot, message);
    }
    build(
        identity.provider,
        &config,
        ids,
        messages,
        tools,
        input.usage_baseline(),
    )
    .map(Some)
}

fn build(
    protocol: ModelProtocol,
    config: &crate::model_http::ResponsesConfig,
    ids: Vec<String>,
    mut messages: Vec<Message>,
    tools: ProjectionTools<'_>,
    standard_usage: Option<u64>,
) -> Result<ContextProjection, ContextProjectionError> {
    let attachment_tokens = estimate_attachments(&messages, &config.input_types);
    let mut cards = Vec::with_capacity(messages.len());
    let mut system_sections = Vec::new();
    let mut system_sources = Vec::new();
    let mut omitted_media = false;
    for (index, (id, message)) in ids.iter().zip(&mut messages).enumerate() {
        if let Message::System(prompt) = message {
            let source = system_source(&prompt.source);
            // The source directory and chapter viewer use the complete system message.
            // Both are accounted for in the response budget below.
            system_sections.push(json!({
                "id": id, "source": source, "content": prompt.content,
                "chars": prompt.content.chars().count(), "estimated_tokens": text_tokens(&prompt.content),
            }));
            system_sources.push(json!({
                "id": id, "role": "system", "source": source, "content": prompt.content,
                "timestamp": prompt.timestamp, "metadata": {},
            }));
        } else if let Message::SystemReminder(reminder) = message
            && reminder.compaction_archive_directory
        {
            // Producer-declared source catalog record for the read-time synthesized directory
            // reminder: cards and entries reference this id, so it must be resolvable here.
            system_sources.push(json!({
                "id": id, "role": "system-reminder", "source": "compaction-archive-directory",
                "kind": reminder.kind, "title": reminder.title, "content": reminder.content,
                "timestamp": reminder.timestamp, "metadata": {},
            }));
        }
        let kind = message_role(message);
        // A preview receives only references. Keep omitted media out of the builder
        // so it cannot emit a failure message for a read that was never attempted.
        let attachments = match message {
            Message::User(user) => std::mem::take(&mut user.attachments),
            Message::Tool(tool) => std::mem::take(&mut tool.attachments),
            _ => Vec::new(),
        };
        let (media, media_omitted) = unread_media(id, attachments, &config.input_types);
        omitted_media |= media_omitted;
        cards.push(Some(Card {
            index,
            kind,
            sources: vec![index],
            entries: Vec::new(),
            media,
            media_omitted,
            preview: String::new(),
            tokens: 0,
            first_emission: usize::MAX,
        }));
    }
    let (body, emissions) = request::project(protocol, config, &messages, tools.definitions)
        .map_err(|_| ContextProjectionError::InvalidInput)?;
    if emissions.len() > MAX_NATIVE_ENTRIES {
        return Err(ContextProjectionError::TooLarge);
    }
    let request = public_request(protocol, &body);
    let native_tools = body.get("tools").and_then(Value::as_array);
    let tool_tokens = body.get("tools").map_or(0, tokens);
    let mut weights = [0; 6];
    if let Some(native_tools) = native_tools {
        let mut tool_weights = [0; 6];
        for (index, tool) in native_tools.iter().enumerate() {
            let kind = match tools.origins.get(index).copied().flatten() {
                Some(ToolOrigin::Builtin) => 1,
                Some(ToolOrigin::Mcp) => 2,
                None => 5,
            };
            tool_weights[kind] += encoded_bytes(tool);
        }
        weights = allocate(tool_tokens, tool_weights);
    }
    let mut system_tokens = 0_u64;
    let mut opaque_reasoning = false;
    for (order, emission) in emissions.into_iter().enumerate() {
        let Some((&head, tail)) = emission.sources.split_first() else {
            return Err(ContextProjectionError::InvalidInput);
        };
        for &other in tail {
            cards[other] = None;
        }
        let card = cards[head]
            .as_mut()
            .ok_or(ContextProjectionError::InvalidInput)?;
        card.sources = emission.sources;
        card.first_emission = card.first_emission.min(match emission.path {
            NativePath::System => 0,
            _ => order + 1,
        });
        let (path, exact) = at(&body, emission.path).ok_or(ContextProjectionError::InvalidInput)?;
        let (_, presented) =
            at(&request, emission.path).ok_or(ContextProjectionError::InvalidInput)?;
        let (estimate, opaque) = native_entry_tokens(protocol, emission.path, exact);
        opaque_reasoning |= opaque;
        let (kind, role) = if matches!(emission.path, NativePath::System) {
            ("system", Some("system"))
        } else {
            (
                exact.get("type").and_then(Value::as_str).unwrap_or("message"),
                exact.get("role").and_then(Value::as_str),
            )
        };
        let blocks = display_blocks(presented);
        let label = if blocks.iter().any(|block| block["kind"] == "tool_call") {
            "Tool call"
        } else if card.kind == "tool" {
            "Tool result"
        } else {
            "Message content"
        };
        let text = entry_preview(&messages[head], &blocks);
        if card.preview.is_empty() {
            card.preview = text.clone();
        }
        card.tokens = card.tokens.saturating_add(estimate);
        card.entries.push(json!({
            "id": format!("{}:{}", ids[head], card.entries.len()), "path": path,
            "source_ids": source_ids(&card.sources, &ids), "role": role, "kind": kind,
            "label": label, "preview": text, "blocks": blocks, "tokens_estimated": estimate,
            "tokens_note": token_note(opaque, card.media_omitted),
        }));
        if card.kind == "system" {
            system_tokens = system_tokens.saturating_add(estimate);
            let mut system_weights = [0; 6];
            for &source in &card.sources {
                if let Message::System(prompt) = &messages[source] {
                    let category = if prompt.source == "skills" { 3 } else { 0 };
                    system_weights[category] += prompt.content.len().max(1) as u64;
                }
            }
            let parts = allocate(estimate, system_weights);
            weights[0] += parts[0];
            weights[3] += parts[3];
        } else {
            weights[4] = weights[4].saturating_add(estimate);
        }
    }
    let mut cards: Vec<Card> = cards.into_iter().flatten().collect();
    cards.sort_by_key(|card| (card.first_emission, card.index));
    let cards: Vec<_> = cards.into_iter().map(|card| card.into_json(&ids)).collect();
    weights[4] = weights[4].saturating_add(attachment_tokens);
    let distribution = token_distribution(standard_usage, weights, omitted_media || opaque_reasoning);
    let wire = json!({
        "provider": protocol.as_str(), "model": clip(&config.model), "request": Value::Object(request),
        "cards": cards, "system_sections": system_sections, "system_tokens_estimated": system_tokens,
        "tool_tokens_estimated": tool_tokens, "tool_tokens_note": TOOL_NOTE, "token_distribution": distribution,
        "note": if omitted_media {
            "Current model request preview. This authorized read did not fetch attachment bytes from the Device."
        } else {
            "Current model request preview. Transport credentials are omitted; text fields are complete."
        },
    });
    Ok(ContextProjection {
        system_messages: Value::Array(system_sources),
        wire,
    })
}

struct Card {
    index: usize,
    kind: &'static str,
    sources: Vec<usize>,
    entries: Vec<Value>,
    media: Vec<Value>,
    media_omitted: bool,
    preview: String,
    tokens: u64,
    first_emission: usize,
}

impl Card {
    fn into_json(self, ids: &[String]) -> Value {
        let emitted = !self.entries.is_empty();
        json!({"id":ids[self.index], "kind":self.kind, "source_ids":source_ids(&self.sources, ids),
            "entries":self.entries, "media":self.media, "preview": self.preview,
            "tokens_estimated":self.tokens, "status":if emitted {"emitted"} else {"not_emitted"},
            "reason": if emitted {""} else {"This message produced no native request entry."}})
    }
}

fn system_source(source: &str) -> &str {
    match source {
        "engine" | "persona" | "skills" | "product" | "config" | "identity" => source,
        _ => "system",
    }
}

fn source_ids<'a>(sources: &[usize], ids: &'a [String]) -> Vec<&'a str> {
    sources.iter().map(|&index| ids[index].as_str()).collect()
}

fn message_role(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::SystemReminder(_) => "system-reminder",
        Message::SummaryInfo(_) => "summary-info",
        Message::Assistant(_) => "assistant",
        Message::Tool(_) => "tool",
    }
}

fn unread_media(
    source: &str,
    attachments: Vec<Attachment>,
    input_types: &[String],
) -> (Vec<Value>, bool) {
    let mut omitted = false;
    let media = attachments
        .into_iter()
        .map(|attachment| {
            let status = if supports_attachment(&attachment.mime_type, input_types) {
                omitted = true;
                "omitted"
            } else {
                "unsupported"
            };
            let mut result = json!({
                "source_id": source, "device_id": attachment.device_id,
                "path": clip(&attachment.path), "mime_type": clip(&attachment.mime_type),
                "filename": clip(&attachment.filename), "status": status, "size": null,
            });
            if let Some(uri) = attachment.uri {
                result["uri"] = json!(uri);
            }
            result
        })
        .collect();
    (media, omitted)
}

fn at(body: &Map<String, Value>, path: NativePath) -> Option<(Value, &Value)> {
    let value = native_value(body, path)?;
    let path = match path {
        NativePath::System => json!(["system"]),
        NativePath::Messages(index) => json!(["messages", index]),
        NativePath::Input(index) => json!(["input", index]),
    };
    Some((path, value))
}

fn public_request(protocol: ModelProtocol, body: &Map<String, Value>) -> Map<String, Value> {
    let mut result = Map::new();
    for (key, value) in body {
        let disclosed = match key.as_str() {
            "input" | "messages" => Value::Array(
                value
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .map(|(index, item)| {
                        let path = if key == "input" {
                            NativePath::Input(index)
                        } else {
                            NativePath::Messages(index)
                        };
                        match native_reasoning(protocol, path, item) {
                            Some(reasoning) => reasoning_preview(reasoning),
                            None => native_message(item),
                        }
                    })
                    .collect(),
            ),
            "tools" => extension_preview(value, 0),
            "system" | "model" => value.as_str().map(clip).map_or(Value::Null, Value::String),
            "stream" | "store" | "parallel_tool_calls" => {
                if value.is_boolean() {
                    value.clone()
                } else {
                    continue;
                }
            }
            "temperature"
            | "max_tokens"
            | "max_completion_tokens"
            | "max_output_tokens"
            | "top_p"
            | "top_k"
            | "presence_penalty"
            | "frequency_penalty"
            | "seed" => {
                if value.is_number() {
                    value.clone()
                } else {
                    continue;
                }
            }
            "stream_options" => config_object(value, &["include_usage"]),
            "reasoning" => config_object(value, &["effort", "summary", "generate_summary"]),
            "thinking" => config_object(value, &["type", "budget_tokens", "display"]),
            "include" => json!(
                value
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter(|item| {
                        matches!(
                            *item,
                            "reasoning.encrypted_content"
                                | "file_search_call.results"
                                | "web_search_call.action.sources"
                                | "message.input_image.image_url"
                                | "computer_call_output.output.image_url"
                                | "code_interpreter_call.outputs"
                                | "message.output_text.logprobs"
                        )
                    })
                    .collect::<Vec<_>>()
            ),
            _ => continue,
        };
        result.insert(key.clone(), disclosed);
    }
    result
}

fn native_reasoning(
    protocol: ModelProtocol,
    path: NativePath,
    item: &Value,
) -> Option<&Map<String, Value>> {
    if protocol != ModelProtocol::OpenAiResponses || !matches!(path, NativePath::Input(_)) {
        return None;
    }
    let fields = item.as_object()?;
    (fields.get("type").and_then(Value::as_str) == Some("reasoning")).then_some(fields)
}

fn native_entry_tokens(protocol: ModelProtocol, path: NativePath, item: &Value) -> (u64, bool) {
    if let Some(reasoning) = native_reasoning(protocol, path, item)
        && let Some(ciphertext) = reasoning.get("encrypted_content").and_then(Value::as_str)
        && !ciphertext.is_empty()
    {
        // Meter the visible fields without serializing or copying the opaque field.
        let known: BTreeMap<_, _> = reasoning
            .iter()
            .filter(|(key, _)| key.as_str() != "encrypted_content")
            .collect();
        (tokens(&known), true)
    } else {
        (tokens(item), false)
    }
}

fn reasoning_preview(fields: &Map<String, Value>) -> Value {
    let summary: Vec<_> = fields
        .get("summary")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|part| {
            (part["type"] == "summary_text")
                .then(|| part["text"].as_str())
                .flatten()
                .map(|text| json!({"type":"summary_text", "text":clip(text)}))
        })
        .collect();
    json!({"type":"reasoning", "summary":summary})
}

fn config_object(value: &Value, allowed: &[&str]) -> Value {
    Value::Object(
        allowed
            .iter()
            .filter_map(|&key| {
                let value = value.get(key)?;
                if value.is_array() || value.is_object() {
                    return None;
                }
                Some((key.to_owned(), extension_preview(value, 0)))
            })
            .collect(),
    )
}

fn native_message(value: &Value) -> Value {
    let Some(original) = value.as_object() else {
        return Value::Null;
    };
    let mut out = Map::new();
    for (key, value) in original {
        let disclosed = match key.as_str() {
            "role" | "type" | "id" | "name" | "call_id" | "tool_call_id" | "tool_use_id"
            | "text" | "reasoning_content" | "output" => extension_preview(value, 0),
            "content" => match value.as_array() {
                Some(parts) => Value::Array(parts.iter().map(native_message).collect()),
                None => extension_preview(value, 0),
            },
            "tool_calls" => Value::Array(
                value
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(native_message)
                    .collect(),
            ),
            "function" => native_message(value),
            "input" => extension_preview(value, 0),
            "arguments" => json!(
                serde_json::from_str::<Value>(value.as_str().unwrap_or("{}"))
                    .ok()
                    .map_or_else(
                        || "{}".to_owned(),
                        |arguments| extension_preview(&arguments, 0).to_string()
                    )
            ),
            _ => continue,
        };
        out.insert(key.clone(), disclosed);
    }
    Value::Object(out)
}

/// V-13 / SV-01: the credential boundary only. A `$secret` / `$enc` / `$encrypted` envelope and
/// any credential-shaped key is withheld at every depth; strings, arrays and nesting are
/// disclosed whole — the former 4096-byte clip, 64-member cap and depth-10 cap are gone.
fn extension_preview(value: &Value, depth: usize) -> Value {
    match value {
        Value::Object(fields)
            if fields
                .keys()
                .any(|key| matches!(key.as_str(), "$secret" | "$enc" | "$encrypted")) =>
        {
            json!({})
        }
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, _)| !private_key(key))
                .map(|(key, value)| (key.clone(), extension_preview(value, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|value| extension_preview(value, depth + 1))
                .collect(),
        ),
        _ => value.clone(),
    }
}

fn private_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "authorization"
            | "proxy-authorization"
            | "x-api-key"
            | "api_key"
            | "apikey"
            | "api-key"
            | "access_token"
            | "refresh_token"
            | "token"
            | "jwt"
            | "password"
            | "cookie"
            | "set-cookie"
            | "secret"
            | "client_secret"
            | "private_key"
            | "private_key_pem"
            | "encrypted_content"
            | "signature"
            | "continuation"
            | "base_url"
            | "extra_headers"
            | "config"
            | "$secret"
            | "$enc"
            | "$encrypted"
    )
}

fn display_blocks(wire: &Value) -> Vec<Value> {
    fn add_text(blocks: &mut Vec<Value>, kind: &str, value: &Value) {
        if let Some(text) = value.as_str().filter(|text| !text.is_empty()) {
            blocks.push(json!({"kind":kind,"text":text}));
        }
    }
    fn call(name: &Value, id: &Value, arguments: &Value) -> Value {
        let arguments = match arguments.as_str() {
            Some(text) => serde_json::from_str(text).unwrap_or(Value::Null),
            None => arguments.clone(),
        };
        json!({"kind":"tool_call","name":name,"call_id":id,"arguments":arguments})
    }
    let mut blocks = Vec::new();
    if wire.is_string() {
        add_text(&mut blocks, "text", wire);
        return blocks;
    }
    match wire["type"].as_str() {
        Some("reasoning") => {
            for part in wire["summary"].as_array().into_iter().flatten() {
                add_text(&mut blocks, "reasoning", &part["text"]);
            }
        }
        Some("function_call") => {
            blocks.push(call(&wire["name"], &wire["call_id"], &wire["arguments"]))
        }
        Some("function_call_output") => add_text(&mut blocks, "text", &wire["output"]),
        _ => {
            add_text(&mut blocks, "reasoning", &wire["reasoning_content"]);
            add_text(&mut blocks, "text", &wire["content"]);
            for part in wire["content"].as_array().into_iter().flatten() {
                match part["type"].as_str() {
                    Some("text") => add_text(&mut blocks, "text", &part["text"]),
                    Some("tool_result") => add_text(&mut blocks, "text", &part["content"]),
                    Some("tool_use") => {
                        blocks.push(call(&part["name"], &part["id"], &part["input"]))
                    }
                    _ => {}
                }
            }
            for tool in wire["tool_calls"].as_array().into_iter().flatten() {
                blocks.push(call(
                    &tool["function"]["name"],
                    &tool["id"],
                    &tool["function"]["arguments"],
                ));
            }
        }
    }
    blocks
}

/// V-13 / SV-01: the preview is the complete source text, however long — the engine shortens
/// nothing; fitting a list row on one line is the product's display decision. The former 60-word,
/// 180-character cut is gone.
fn entry_preview(message: &Message, blocks: &[Value]) -> String {
    let text = match message {
        Message::System(message) => &message.content,
        Message::User(message) => &message.content,
        Message::SystemReminder(message) => &message.content,
        Message::SummaryInfo(message) => &message.content,
        Message::Assistant(message) => &message.content,
        Message::Tool(message) => &message.content,
    };
    let mut pieces = Vec::new();
    if !text.is_empty() && blocks.iter().any(|block| block["kind"] == "text") {
        pieces.push(text.as_str());
    }
    pieces.extend(
        blocks
            .iter()
            .filter_map(|block| block.get("name").and_then(Value::as_str)),
    );
    if pieces.is_empty() {
        pieces.extend(
            blocks
                .iter()
                .filter_map(|block| block.get("text").and_then(Value::as_str)),
        );
    }
    // Keep the text exactly as committed (no whitespace folding): the product renders it.
    match pieces.into_iter().next() {
        Some(text) => text.to_owned(),
        None => String::new(),
    }
}

/// V-13 / SV-01: a request field is disclosed as it is sent. The former 4096-byte clip with its
/// ellipsis is gone; only credentials are withheld (see `extension_preview`).
fn clip(text: &str) -> String {
    text.to_owned()
}

fn token_note(opaque_reasoning: bool, omitted_media: bool) -> &'static str {
    match (opaque_reasoning, omitted_media) {
        (true, true) => "Estimated visible model input. Encrypted reasoning occupancy is unknown. This preview did not fetch attachment bytes from the Device.",
        (true, false) => OPAQUE_REASONING_NOTE,
        (false, true) => OMITTED_MEDIA_NOTE,
        (false, false) => TOKEN_NOTE,
    }
}

fn token_distribution(standard_usage: Option<u64>, mut weights: [u64; 6], partial: bool) -> Value {
    let unclassified = weights[5] != 0;
    let total = standard_usage
        .unwrap_or_else(|| weights.iter().copied().fold(0, u64::saturating_add));
    if total != 0 && weights.iter().all(|&weight| weight == 0) {
        weights[5] = 1;
    }
    let counts = allocate(total, weights);
    let parts: Vec<_> = PARTS
        .into_iter()
        .zip(counts)
        .map(|(kind, tokens)| json!({"kind":kind,"tokens_estimated":tokens}))
        .collect();
    json!({
        "basis": if standard_usage.is_some() { "usage" } else { "estimate" },
        "total_estimated": total,
        "parts": parts,
        "unattributed_tokens": counts[5],
        "complete": !unclassified && counts[5] == 0 && !partial,
    })
}

fn allocate(total: u64, weights: [u64; 6]) -> [u64; 6] {
    let sum = weights.map(u128::from).iter().sum::<u128>();
    if sum == 0 {
        return [0; 6];
    }
    let mut scaled = weights.map(|weight| (u128::from(total) * u128::from(weight) / sum) as u64);
    let remainder = total - scaled.iter().sum::<u64>();
    if let Some(first) = weights.iter().position(|weight| *weight != 0) {
        scaled[first] += remainder;
    }
    scaled
}

struct Budget {
    remaining: usize,
}

impl Budget {
    fn new(remaining: usize) -> Self {
        Self { remaining }
    }

    fn consume(&mut self, bytes: usize) -> Result<(), ContextProjectionError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or(ContextProjectionError::TooLarge)?;
        Ok(())
    }

    fn measure(&mut self, value: &impl serde::Serialize) -> Result<(), ContextProjectionError> {
        serde_json::to_writer(self, value).map_err(|_| ContextProjectionError::TooLarge)
    }
}

impl Write for Budget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.consume(bytes.len())
            .map_err(|_| io::Error::other("context preview exceeds budget"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encoded_bytes(value: &impl serde::Serialize) -> u64 {
    let mut budget = Budget::new(usize::MAX);
    budget.measure(value).expect("value is in-memory JSON");
    (usize::MAX - budget.remaining) as u64
}

fn tokens(value: &impl serde::Serialize) -> u64 {
    encoded_bytes(value).div_ceil(4)
}

fn text_tokens(value: &str) -> u64 {
    let mut budget = Budget::new(usize::MAX);
    serde_json::to_writer(&mut budget, value).expect("text is in-memory JSON");
    ((usize::MAX - budget.remaining) as u64).div_ceil(4)
}

#[cfg(test)]
#[path = "context_projection/native_loopback.rs"]
mod native_loopback;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::model_http::ResponsesConfig;
    use anywhere_engine_core::{
        AssistantMessage, SystemMessage, SystemReminder, ToolCall, ToolMessage, ToolStatus,
        UserMessage, Value as CoreValue,
    };

    use super::*;

    // @scenario context-request-meter@62a06b23ac9224f8
    // @proves CP-02 V-19
    #[test]
    fn predictive_meter_matches_the_public_native_estimate_with_persisted_media() {
        let effective_config = json!({
            "system_prompt": "Use the configured fixture instructions.",
            "skills": [{"name":"fixture-skill", "description":"Fixture skill"}],
            "subagents": [{"name":"fixture-delegate", "description":"Fixture definition"}],
        });
        let effective_config = effective_config.as_object().unwrap();
        let user = Message::User(UserMessage {
            content: "待处理的输入".into(),
            attachments: vec![Attachment {
                uri: None,
                device_id: "device".into(),
                path: "/fixture/image.png".into(),
                mime_type: "image/png".into(),
                filename: "image.png".into(),
                size: 256,
                tokens_estimated: Some(70),
            }],
            ..UserMessage::default()
        });
        let tools = [ResponsesTool {
            custom_grammar: None,
            name: "Fixture".into(),
            description: "Compute a result".into(),
            parameters: json!({"type":"object", "properties":{}}),
            side_effect: false,
            inbox_wait_only: false,
            title: None,
        }];
        for protocol in [ModelProtocol::OpenAiResponses, ModelProtocol::OpenAiChat, ModelProtocol::AnthropicMessages] {
            let model = json!({"provider":protocol.as_str(), "name":"fixture", "input_types":["image/png"]});
            let (_, config) = observation_request(&model).unwrap();
            let identity = PromptIdentity { session_id: "fixture-session", agent_id: "fixture-agent" };
            let mut messages = crate::prompts::system_messages(effective_config, true, identity);
            messages.push(user.clone());
            let detail = build(
                protocol, &config,
                ["engine", "persona", "skills", "product", "identity", "user"].map(str::to_owned).into(), messages,
                ProjectionTools { definitions: &tools, origins: &[Some(ToolOrigin::Builtin)] }, None,
            ).unwrap();
            let public = detail.wire["token_distribution"]["total_estimated"].as_u64().unwrap();
            assert_eq!(estimate_request_tokens(&model, effective_config, true, identity, std::slice::from_ref(&user), &tools), Some(public));
            let without_media = json!({"provider":protocol.as_str(), "name":"fixture"});
            assert_eq!(estimate_request_tokens(&without_media, effective_config, true, identity, std::slice::from_ref(&user), &tools), Some(public - 70));
        }
    }

    // @scenario compaction-archive-directory@6f498b67eb099e9d
    // @proves CP-20
    // The read-time synthesized directory reminder has no committed context entry, so the wire
    // projection must deliver its own source record: every card source_ids reference resolves in
    // entries ∪ system_messages.
    #[test]
    fn synthesized_directory_reminder_declares_its_own_source_record() {
        let model = json!({"provider": ModelProtocol::OpenAiResponses.as_str(), "name":"fixture"});
        let (_, config) = observation_request(&model).unwrap();
        let reminder = Message::SystemReminder(SystemReminder {
            compaction_archive_directory: true,
            kind: "compaction_archive_directory".into(),
            content: "<summary-contexts> fixture directory".into(),
            ..SystemReminder::default()
        });
        let system = Message::System(SystemMessage {
            content: "Fixture prompt".into(),
            source: "engine".into(),
            ..SystemMessage::default()
        });
        let detail = build(
            ModelProtocol::OpenAiResponses,
            &config,
            vec!["engine".to_owned(), DIRECTORY_SOURCE_ID.to_owned()],
            vec![system, reminder],
            ProjectionTools { definitions: &[], origins: &[] },
            None,
        ).unwrap();
        let sources = detail.system_messages.as_array().unwrap();
        let catalog: std::collections::BTreeSet<&str> = sources.iter().map(|s| s["id"].as_str().unwrap()).collect();
        let cards = detail.wire["cards"].as_array().unwrap();
        for card in cards {
            for id in card["source_ids"].as_array().unwrap() {
                let id = id.as_str().unwrap();
                assert!(catalog.contains(id) || id.starts_with("context:ctx"), "card source {id} resolves in no catalog");
            }
        }
        let record = sources.iter().find(|s| s["id"] == DIRECTORY_SOURCE_ID).expect("directory source record delivered");
        assert_eq!(record["role"], "system-reminder");
        assert_eq!(record["kind"], "compaction_archive_directory");
        assert_eq!(record["source"], "compaction-archive-directory");
        // The directory is not a system-prompt chapter: it must stay out of system_sections.
        assert!(detail.wire["system_sections"].as_array().unwrap().iter().all(|s| s["id"] != DIRECTORY_SOURCE_ID));
    }

    // @proves CF-22 CP-02 SV-01
    #[tokio::test]
    async fn authorized_preview_uses_the_committed_role_and_only_prompt_fields() {
        use std::num::NonZeroU16;

        use anywhere_engine_store::{
            providers::sqlite::SqliteProvider,
            store::{
                ProductSource, ProductStore, StoreError,
                observe::{ObserveError, ObserveStore, ObserveTarget},
            },
        };
        use rusqlite::{Connection, params};

        const OWNER: ProductSource<'static> = ProductSource {
            product_id: "fixture-owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        const OTHER: ProductSource<'static> = ProductSource { product_id: "fixture-other", ..OWNER };
        const KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("context.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        for principal in [OWNER, OTHER] {
            store.product_put(principal.product_id, "Fixture", KEY).await.unwrap();
        }
        // A persona far past the former 4096-byte display clip.
        let persona = format!("Fixture persona {}", "界".repeat(6000));
        let mut config = json!({
            "model": {"provider":"openai-responses", "name":"fixture", "token":"hidden-model-token"},
            "system_prompt": persona,
            "skills": [
                {"name":"fixture-skill", "description":"Skill description", "token":"hidden-skill-token"},
                {"description":"hidden-unnamed-skill"},
                {"name":"", "description":"hidden-empty-name"},
            ],
            "subagents": [
                {"name":"fixture-delegate", "label":"", "description":"Agent description", "token":"hidden-agent-token",
                 "model_policy":{"model_id":"fixture-model", "thinking_level":"high", "api_key":"hidden-policy-key"}},
                {"description":"hidden-unnamed-definition"},
            ],
            "devices": [{"token":"hidden-device-token"}],
        });
        // Seed committed view rows with an intentionally misleading child ID.
        {
            let mut db = Connection::open(path).unwrap();
            let tx = db.transaction().unwrap();
            for (id, parent) in [("worker", None), ("main", Some("worker"))] {
                tx.execute(
                    "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                        creation_state, status, config, config_seq, folded_through, rev, agent_rev, inbox_rev)
                     VALUES ('fixture-session', ?1, ?2, ?3, 'created', 'idle', ?4, 4, 7, 7, 7, 0)",
                    params![id, OWNER.product_id, parent, config.to_string()],
                ).unwrap();
                config.as_object_mut().unwrap().remove("system_prompt");
            }
            tx.commit().unwrap();
        }
        for (agent_id, is_main) in [("worker", true), ("main", false)] {
            let target = ObserveTarget { session_id: "fixture-session", agent_id };
            let snapshot = store.context_with_wire(OWNER, target).await.unwrap();
            assert_eq!(snapshot.rev, 7);
            let source = snapshot.wire_source().unwrap();
            assert_eq!(source.is_main(), is_main);
            assert_eq!(source.tool_declaration_input().0.get(), 4);
            assert_eq!(source.model_options(), &json!({"name":"fixture", "provider":"openai-responses"}));
            let mut safe = json!({"skills":[{"name":"fixture-skill", "description":"Skill description"}]});
            if is_main {
                safe["system_prompt"] = json!(persona);
                safe["subagents"] = json!([{"name":"fixture-delegate", "label":"", "description":"Agent description",
                    "model_policy":{"model_id":"fixture-model", "thinking_level":"high"}}]);
            }
            assert_eq!(source.prompt_config(), safe.as_object().unwrap());

            let preview = project(&snapshot, ProjectionTools::default()).unwrap().unwrap();
            let sections = preview.system_messages.as_array().unwrap();
            let mut expected = vec!["system:engine:0", "system:persona:0", "system:skills:0"];
            if is_main {
                expected.push("system:product:0");
            }
            // CF-22: the identity chapter closes the slot for the observed agent.
            expected.push("system:identity:0");
            assert_eq!(
                sections.iter().map(|section| section["id"].as_str().unwrap()).collect::<Vec<_>>(),
                expected,
            );
            assert_eq!(sections.last().unwrap()["source"], "identity");
            let identity = sections.last().unwrap()["content"].as_str().unwrap();
            assert!(identity.contains(r#"session "fixture-session""#), "{identity}");
            assert!(identity.contains(&format!(r#"agent "{agent_id}""#)), "{identity}");
            assert!(!identity.contains("fixture-skill") && !identity.contains("fixture-delegate"));
            assert_eq!(sections[1]["content"], format!(
                "<\\user-defined-system-prompt>\n{}\n<\\/user-defined-system-prompt>",
                if is_main { persona.as_str() } else { "" },
            ));
            assert!(sections[2]["content"].as_str().unwrap().contains("Skill description"));
            if is_main {
                assert!(sections[3]["content"].as_str().unwrap().contains("label=\"fixture-delegate\""));
            } else {
                assert!(!preview.wire.to_string().contains("fixture-delegate"));
            }
            let engine_rules = sections[0]["content"].as_str().unwrap();
            let audience_rules = if is_main {
                include_str!("prompts/sub_agent.md")
            } else {
                include_str!("prompts/sub_agent_work.md")
            };
            assert!(!engine_rules.contains('\r'), "built-in rules must be identical on LF and CRLF checkouts");
            assert!(engine_rules.ends_with(&audience_rules.trim().replace("\r\n", "\n")));
            let engine_section = &preview.wire["system_sections"][0];
            assert_eq!(engine_section["content"], engine_rules);
            assert_eq!(engine_section["chars"], engine_rules.chars().count());
            let request_preview = preview.wire["request"]["input"][1]["content"]
                .as_str().unwrap();
            // SV-01: the request preview carries the persona whole, exactly as the source section does.
            assert_eq!(request_preview, sections[1]["content"].as_str().unwrap());
            if is_main {
                assert!(!request_preview.ends_with('…') && request_preview.contains(&persona));
            }
            assert!(!preview.wire.to_string().contains("hidden-"));
            let estimated = preview.wire["token_distribution"]["total_estimated"].as_u64();
            assert_eq!(
                estimate_request_tokens(
                    source.model_options(), safe.as_object().unwrap(), is_main,
                    PromptIdentity { session_id: "fixture-session", agent_id },
                    &[], &[],
                ),
                estimated,
            );
            assert!(matches!(
                store.context_with_wire(OTHER, target).await,
                Err(ObserveError::Store(StoreError::AgentNotFound))
            ));
        }
    }

    // @proves PV-08 SV-01
    #[test]
    fn native_reasoning_reports_the_known_footprint_independently_of_ciphertext_length() {
        let protocol = ModelProtocol::OpenAiResponses;
        let path = NativePath::Input(0);
        let visible = json!({
            "type": "reasoning", "id": "private-reasoning-id",
            "summary": [{"type": "summary_text", "text": "visible summary"}],
        });
        let expected = tokens(&visible);
        assert_eq!(native_entry_tokens(protocol, path, &visible), (expected, false));
        assert!(expected > tokens(&json!({
            "type":"reasoning", "id":"private-reasoning-id", "summary":[],
        })));
        for cipher in ["synthetic-ciphertext".to_owned(), "z".repeat(65_536)] {
            let mut reasoning = visible.clone();
            reasoning["encrypted_content"] = json!(cipher);
            let (estimate, unknown) = native_entry_tokens(protocol, path, &reasoning);
            assert_eq!((estimate, unknown), (expected, true));
            assert_eq!(token_note(unknown, false), OPAQUE_REASONING_NOTE);
            let weights = [0, 0, 0, 0, estimate, 0];
            let estimate_only = token_distribution(None, weights, unknown);
            assert_eq!(estimate_only["total_estimated"], expected);
            assert_eq!(estimate_only["complete"], false);
            let authoritative = token_distribution(Some(73), weights, unknown);
            assert_eq!(authoritative["basis"], "usage");
            assert_eq!(authoritative["total_estimated"], 73);
            assert_eq!(authoritative["parts"][4]["tokens_estimated"], 73);
            assert_eq!(authoritative["complete"], false);

            let body = json!({"input": [reasoning]});
            let preview = public_request(protocol, body.as_object().unwrap());
            assert_eq!(preview["input"][0], json!({
                "type":"reasoning", "summary": [{"type":"summary_text", "text":"visible summary"}],
            }));
            assert_eq!(display_blocks(&preview["input"][0]), [
                json!({"kind":"reasoning", "text":"visible summary"}),
            ]);
        }
        let config = ResponsesConfig::new(
            "unused", "fixture", Duration::from_secs(1), Duration::from_secs(1),
        );
        let with_business_fields = |length: usize| {
            let call = ToolCall {
                id: "fixture-call".into(),
                name: "fixture-tool".into(),
                arguments: [("encrypted_content".into(), CoreValue::String("x".repeat(length)))].into(),
                ..ToolCall::default()
            };
            let output = format!("{{\"encrypted_content\":\"{}\"}}", "y".repeat(length));
            let messages = vec![
                Message::Assistant(AssistantMessage {
                    tool_calls: vec![call.clone()],
                    ..AssistantMessage::default()
                }),
                Message::Tool(ToolMessage::new(&call, &output, ToolStatus::Completed)),
            ];
            let report = build(protocol, &config, vec!["owner".into(), "result".into()],
                messages, ProjectionTools::default(), None).unwrap().wire;
            assert_eq!(report["token_distribution"]["complete"], true);
            let estimate = |index: usize| {
                let entry = &report["cards"][index]["entries"][0];
                assert_eq!(entry["tokens_note"], TOKEN_NOTE);
                entry["tokens_estimated"].as_u64().unwrap()
            };
            [estimate(0), estimate(1)]
        };
        let [short_arguments, short_output] = with_business_fields(8);
        let [long_arguments, long_output] = with_business_fields(256);
        assert!(long_arguments > short_arguments && long_output > short_output);
    }

    // @proves SV-01 SV-14
    // `MAX_SOURCES` is an inclusive bound on native request entries: a request
    // totalling exactly 4096 (system chapters + committed sources) is projected,
    // and one more is `TooLarge`. The public estimator (`estimate_snapshot`)
    // judges the same input identically so the two read paths never disagree.
    // The tool family is bounded by the per-family gate alone, which is pinned
    // by its verdict: 4096 tools pass that gate, 4097 are `TooLarge`.
    #[tokio::test]
    async fn source_limit_is_inclusive_for_both_the_preview_and_the_estimator() {
        use std::num::NonZeroU16;

        use anywhere_engine_store::{
            providers::sqlite::SqliteProvider,
            store::{
                ProductSource, ProductStore,
                observe::{ObserveStore, ObserveTarget},
            },
        };
        use rusqlite::{Connection, params};

        const OWNER: ProductSource<'static> = ProductSource {
            product_id: "fixture-boundary-owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        const KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("boundary.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        store.product_put(OWNER.product_id, "Fixture", KEY).await.unwrap();
        let config = json!({
            "model": {"provider":"openai-responses", "name":"fixture"},
            "system_prompt": "fixture",
        });
        {
            let db = Connection::open(&path).unwrap();
            db.execute(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                    creation_state, status, config, config_seq, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('fixture-boundary', 'm', ?1, NULL, 'created', 'idle', ?2, 4, 7, 7, 7, 0)",
                params![OWNER.product_id, config.to_string()],
            ).unwrap();
        }
        let target = ObserveTarget { session_id: "fixture-boundary", agent_id: "m" };
        let snapshot = |count: usize| {
            let store = &store;
            let path = &path;
            let target = target;
            async move {
                let db = Connection::open(path).unwrap();
                db.execute("DELETE FROM view_context WHERE session_id = 'fixture-boundary'", []).unwrap();
                let mut insert = db.prepare(
                    "INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message)
                     VALUES (?1, 'fixture-boundary', 'm', ?2, 0, ?3, ?2, ?4)",
                ).unwrap();
                for seq in 0..count {
                    let key = format!("boundary-{seq}");
                    insert.execute(params![OWNER.product_id, seq as i64 + 1, key,
                        json!({"role":"user","content":"entry","timestamp":0,"metadata":{},"attachments":[],"origin":"user"}).to_string()]).unwrap();
                }
                drop(insert);
                drop(db);
                store.context_with_wire(OWNER, target).await.unwrap()
            }
        };

        let assert_wire_count = |snapshot: &anywhere_engine_store::store::observe::ContextSnapshot, expected: usize| {
            assert_eq!(snapshot.wire_entries().len(), expected, "fixture must seed the intended source count");
        };

        // Empty: accepted by both paths.
        let empty = snapshot(0).await;
        assert_wire_count(&empty, 0);
        assert!(project(&empty, ProjectionTools::default()).unwrap().is_some());
        assert!(estimate_snapshot(&empty, &[]).is_some());

        // System chapters occupy the same MAX_SOURCES budget as committed sources
        // (the bound is on total native entries). Measure the chapter count rather
        // than hard-code it, then place the boundary on the combined total.
        let bare = snapshot(0).await;
        let system_count = project(&bare, ProjectionTools::default())
            .expect("no sources is accepted")
            .expect("the fixture declares a model, so a wire source exists")
            .wire["cards"].as_array().unwrap().iter()
            .filter(|card| card["id"].as_str().is_some_and(|id| id.starts_with("system:")))
            .count();
        assert!(system_count > 0, "fixture must emit at least one system chapter");
        let max_sources = MAX_SOURCES - system_count;

        // Exactly MAX_SOURCES total entries: accepted by both paths, and every
        // source is projected.
        let at_limit = snapshot(max_sources).await;
        assert_wire_count(&at_limit, max_sources);
        let preview = project(&at_limit, ProjectionTools::default())
            .expect("exactly MAX_SOURCES total entries must not be TooLarge")
            .expect("the fixture declares a model, so a wire source exists");
        let context_cards = preview.wire["cards"].as_array().unwrap().iter()
            .filter(|card| card["id"].as_str().is_some_and(|id| id.starts_with("context:")))
            .count();
        assert_eq!(context_cards, max_sources);
        let estimate = estimate_snapshot(&at_limit, &[])
            .expect("exactly MAX_SOURCES total entries must not be refused by the estimator");
        assert!(estimate.used > 0);

        // One over the total: refused by both paths.
        let over = snapshot(max_sources + 1).await;
        assert_wire_count(&over, max_sources + 1);
        assert!(matches!(
            project(&over, ProjectionTools::default()),
            Err(ContextProjectionError::TooLarge)
        ));
        assert!(estimate_snapshot(&over, &[]).is_none());

        // The tool family is bounded only by the per-family gate (tools add no
        // system chapters), so exactly MAX_SOURCES tools isolate that gate: the
        // old `>` here was already right, and this pins it against regression.
        let tool = || ResponsesTool {
            custom_grammar: None,
            name: "Fixture".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
            side_effect: false,
            inbox_wait_only: false,
            title: None,
        };
        // Isolate the per-family gate by its verdict, not by success: a request
        // with exactly MAX_SOURCES tools passes that gate (so the old `>` is
        // confirmed inclusive) and may still be refused downstream by the
        // native-entry budget, which reports `InvalidInput`, never `TooLarge`.
        let at_limit = snapshot(0).await;
        let tools: Vec<_> = (0..MAX_SOURCES).map(|_| tool()).collect();
        let origins = vec![None; MAX_SOURCES];
        let verdict = project(&at_limit, ProjectionTools {
            definitions: &tools,
            origins: &origins,
        }).map(|_| ());
        assert!(
            !matches!(verdict, Err(ContextProjectionError::TooLarge)),
            "exactly MAX_SOURCES tools must pass the per-family gate"
        );
        // One more tool is refused by that same gate.
        let origins = vec![None; MAX_SOURCES + 1];
        let tools: Vec<_> = (0..MAX_SOURCES + 1).map(|_| tool()).collect();
        assert!(matches!(
            project(&at_limit, ProjectionTools {
                definitions: &tools,
                origins: &origins,
            }),
            Err(ContextProjectionError::TooLarge)
        ));
    }

    // @proves M-06 SV-01
    #[test]
    fn attachment_preview_uses_the_configured_capability_without_counting_unread_bytes() {
        let mut config = ResponsesConfig::new(
            "unused", "fixture", Duration::from_secs(1), Duration::from_secs(1),
        );
        let attachment = |mime: &str| Attachment {
            uri: None,
            device_id: "fixture-device".into(),
            path: "fixture/ref".into(),
            mime_type: mime.into(),
            filename: "preview".into(),
            size: 53_000,
            tokens_estimated: Some(9_999),
        };
        let user = UserMessage { content: "visible user text".into(), ..UserMessage::default() };
        let project = |config: &ResponsesConfig, attachments| {
            build(ModelProtocol::OpenAiResponses, config, vec!["user".into()],
                vec![Message::User(UserMessage { attachments, ..user.clone() })],
                ProjectionTools::default(), None).unwrap().wire
        };
        let text_only = project(&config, vec![]);
        let unsupported = project(&config, vec![attachment("image/png")]);
        assert_eq!(unsupported["cards"][0]["media"][0]["status"], "unsupported");
        assert_eq!(unsupported["token_distribution"], text_only["token_distribution"]);
        config.input_types = vec!["image/p?g".into(), "application/*".into()];
        let projected = project(&config, vec![
            attachment("image/png"), attachment("image/jpeg"), attachment("application/pdf"),
        ]);
        let media = projected["cards"][0]["media"].as_array().unwrap();
        assert_eq!(media.iter().map(|item| item["status"].as_str().unwrap()).collect::<Vec<_>>(),
            ["omitted", "unsupported", "unsupported"]);
        assert!(media.iter().all(|item| item["size"].is_null()));
        assert_eq!(projected["request"], text_only["request"]);
        let estimate = &projected["token_distribution"]["total_estimated"];
        assert_eq!(estimate.as_u64().unwrap(),
            text_only["token_distribution"]["total_estimated"].as_u64().unwrap() + 9_999);
        let resized = project(&config, vec![Attachment { size: 170_000, ..attachment("image/png") }]);
        assert_eq!(resized["token_distribution"]["total_estimated"], *estimate);
        assert_eq!(projected["token_distribution"]["complete"], false);
        assert_eq!(projected["cards"][0]["entries"][0]["tokens_note"], OMITTED_MEDIA_NOTE);
        assert!(!projected.to_string().contains("could not be read"));
    }

    // @proves SV-01 M-04
    #[test]
    fn all_protocols_trace_tool_results_through_reordering_and_keep_the_usage_total() {
        let recent = ToolCall {
            id: "a".into(),
            name: "one".into(),
            ..ToolCall::default()
        };
        let older = ToolCall {
            id: "b".into(),
            name: "two".into(),
            arguments: [
                ("path".into(), CoreValue::String("sample.txt".into())),
                (
                    "api_key".into(),
                    CoreValue::String("private-fixture".into()),
                ),
            ]
            .into(),
            ..ToolCall::default()
        };
        let messages = vec![
            Message::System(anywhere_engine_core::SystemMessage {
                content: "Use available tools.".into(),
                source: "persona".into(),
                ..Default::default()
            }),
            Message::Assistant(AssistantMessage {
                content: "Checking".into(),
                tool_calls: vec![recent.clone(), older.clone()],
                ..AssistantMessage::default()
            }),
            Message::Tool(ToolMessage::new(
                &older,
                "two result",
                ToolStatus::Completed,
            )),
            Message::Tool(ToolMessage::new(
                &recent,
                "one result",
                ToolStatus::Completed,
            )),
        ];
        let definitions = [
            ResponsesTool {
                custom_grammar: None,
                name: "one".into(),
                description: "The first tool".into(),
                parameters: json!({"type":"object"}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            },
            ResponsesTool {
                custom_grammar: None,
                name: "two".into(),
                description: "The second tool".into(),
                parameters: json!({"type":"object"}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            },
        ];
        let tools = ProjectionTools {
            definitions: &definitions,
            origins: &[Some(ToolOrigin::Builtin), Some(ToolOrigin::Mcp)],
        };
        let config = ResponsesConfig::new(
            "unused",
            "fixture",
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        for protocol in [
            ModelProtocol::OpenAiResponses,
            ModelProtocol::OpenAiChat,
            ModelProtocol::AnthropicMessages,
        ] {
            let report = build(
                protocol,
                &config,
                ["sys", "assistant", "finished-b", "finished-a"]
                    .map(str::to_owned)
                    .into(),
                messages.clone(),
                tools,
                Some(101),
            )
            .unwrap()
            .wire;
            let cards = report["cards"].as_array().unwrap();
            assert_eq!(
                cards
                    .iter()
                    .map(|card| card["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["sys", "assistant", "finished-a", "finished-b"]
            );
            let assistant = &cards[1]["entries"].as_array().unwrap();
            assert_eq!(
                assistant.len(),
                if protocol == ModelProtocol::OpenAiResponses {
                    3
                } else {
                    1
                }
            );
            for card in cards {
                for entry in card["entries"].as_array().unwrap() {
                    let path = entry["path"].as_array().unwrap();
                    let mut resolved = &report["request"];
                    for component in path {
                        resolved = if let Some(key) = component.as_str() {
                            &resolved[key]
                        } else {
                            &resolved[component.as_u64().unwrap() as usize]
                        };
                    }
                    assert!(!resolved.is_null());
                    assert_eq!(entry["source_ids"], card["source_ids"]);
                }
            }
            assert_eq!(
                cards[2]["entries"][0]["blocks"][0]["text"],
                "<tool-result ended_at=\"unknown\" duration_ms=\"unknown\">one result</tool-result>"
            );
            assert!(!report.to_string().contains("private-fixture"));
            assert_eq!(
                report["tool_tokens_estimated"],
                tokens(&report["request"]["tools"])
            );
            let meter = &report["token_distribution"];
            assert_eq!(meter["basis"], "usage");
            assert_eq!(meter["total_estimated"], 101);
            assert_eq!(meter["complete"], true);
            assert_eq!(meter["unattributed_tokens"], 0);
            let parts = meter["parts"].as_array().unwrap();
            assert!(parts[1]["tokens_estimated"].as_u64().unwrap() > 0);
            assert!(parts[2]["tokens_estimated"].as_u64().unwrap() > 0);
            assert_eq!(
                parts
                    .iter()
                    .map(|part| part["tokens_estimated"].as_u64().unwrap())
                    .sum::<u64>(),
                101
            );
        }
    }
}
