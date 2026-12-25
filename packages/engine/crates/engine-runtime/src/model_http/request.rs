use super::media::{Media, Part};
use super::native::NativeExchange;
use super::{AttemptFailure, ModelProtocol, ResponsesConfig, ResponsesTool};
use anywhere_engine_core::{
    Message, ReminderSender, SummaryInfo, SystemReminder, ToolCall, ToolMessage, Value,
    reorder_tool_results,
};
use chrono::{Local, TimeZone};
use reqwest::Url;
use serde_json::{Map, Number, Value as Json, json};
use std::collections::HashMap;

pub(super) type ToolNames<'a> = HashMap<String, &'a ResponsesTool>;

/// Native locations emitted by the request builder. Input ownership follows the
/// original message through tool-result reordering and one-to-many conversion.
#[derive(Clone, Copy)]
pub(crate) enum NativePath {
    Input(usize),
    Messages(usize),
    System,
}

pub(crate) struct Emission {
    pub(crate) path: NativePath,
    pub(crate) sources: Vec<usize>,
}

struct Trace {
    by_message: HashMap<usize, usize>,
    entries: Vec<Emission>,
}

impl Trace {
    fn new(context: &[Message]) -> Self {
        Self {
            by_message: context
                .iter()
                .enumerate()
                .map(|(index, message)| (std::ptr::from_ref(message).addr(), index))
                .collect(),
            entries: Vec::new(),
        }
    }

    fn emit(&mut self, path: NativePath, messages: impl IntoIterator<Item = usize>) {
        let sources = messages
            .into_iter()
            .map(|message| self.by_message[&message])
            .collect();
        self.entries.push(Emission { path, sources });
    }
}

pub(crate) fn project(
    protocol: ModelProtocol,
    config: &ResponsesConfig,
    context: &[Message],
    tools: &[ResponsesTool],
) -> Result<(Map<String, Json>, Vec<Emission>), AttemptFailure> {
    let mut trace = Trace::new(context);
    // The authorized debug/read path has no private continuation state.
    let (body, _) = build(
        protocol,
        config,
        context,
        tools,
        Some(&mut trace),
        &NativeExchange::default(),
        &Media::new(&config.input_types),
    )?;
    Ok((body, trace.entries))
}

/// CF-26: only explicitly written HTTP(S) authorities may receive credentials.
/// Keep the caller's path and query intact. Errors must not echo the address.
pub fn parse_http_endpoint(raw: &str) -> Option<Url> {
    // A parser can repair inputs such as `http:///host` or interpret backslashes
    // as slashes. Reject that repair before choosing a credential destination.
    let (scheme, rest) = raw.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || authority.is_empty()
        || authority.contains('@')
        || raw.contains(['\\', '#'])
        || raw.chars().any(|character| character.is_whitespace() || character.is_control())
    {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    (url.has_host() && url.username().is_empty() && url.password().is_none()).then_some(url)
}

pub(super) fn endpoint(base_url: &str, suffix: &str) -> Result<Url, AttemptFailure> {
    let mut url = parse_http_endpoint(base_url)
        .ok_or_else(|| AttemptFailure::invalid_config("model.base_url"))?;
    url.set_path(&format!("{}/{suffix}", url.path().trim_end_matches('/')));
    Ok(url)
}

pub(super) fn body<'a>(
    protocol: ModelProtocol,
    config: &ResponsesConfig,
    context: &[Message],
    tools: &'a [ResponsesTool],
    native: &NativeExchange<'_>,
    media: &Media<'_>,
) -> Result<(Vec<u8>, ToolNames<'a>), AttemptFailure> {
    let (body, names) = build(protocol, config, context, tools, None, native, media)?;
    let body = serde_json::to_vec(&body)
        .map_err(|_| AttemptFailure::invalid_config("model.request_body"))?;
    Ok((body, names))
}

fn build<'a>(
    protocol: ModelProtocol,
    config: &ResponsesConfig,
    context: &[Message],
    tools: &'a [ResponsesTool],
    trace: Option<&mut Trace>,
    native: &NativeExchange<'_>,
    media: &Media<'_>,
) -> Result<(Map<String, Json>, ToolNames<'a>), AttemptFailure> {
    if config.model.trim().is_empty() {
        return Err(AttemptFailure::invalid_config("model.name"));
    }
    let mut body = config.extra_body.clone();
    if body.keys().any(|name| {
        matches!(
            name.as_str(),
            "model"
                | "messages"
                | "input"
                | "system"
                | "instructions"
                | "stream"
                | "stream_options"
                | "tools"
                | "temperature"
                | "max_tokens"
                | "max_completion_tokens"
                | "max_output_tokens"
                | "client_metadata"
                | "prompt_cache_key"
        )
    }) {
        return Err(AttemptFailure::invalid_config("model.extra_body"));
    }

    body.insert("model".into(), json!(config.model));
    body.insert("stream".into(), Json::Bool(true));
    if let Some(temperature) = config.temperature {
        let number = Number::from_f64(temperature)
            .ok_or_else(|| AttemptFailure::invalid_config("model.temperature"))?;
        body.insert("temperature".into(), Json::Number(number));
    }
    match protocol {
        ModelProtocol::OpenAiResponses => {
            responses_options(&mut body)?;
            body.insert(
                "input".into(),
                Json::Array(input_items(context, trace, native, media, config.supports_custom_tools)),
            );
            if let Some(limit) = config.max_output_tokens {
                body.insert("max_output_tokens".into(), json!(limit));
            }
        }
        ModelProtocol::OpenAiChat => {
            body.insert(
                "messages".into(),
                Json::Array(chat_history(context, trace, media)),
            );
            body.insert("stream_options".into(), json!({"include_usage":true}));
            if let Some(limit) = config.max_output_tokens {
                body.insert("max_tokens".into(), json!(limit));
                body.insert("max_completion_tokens".into(), json!(limit));
            }
        }
        ModelProtocol::AnthropicMessages => {
            let (system, messages) = anthropic_history(context, trace, native, media);
            if let Some(system) = system {
                body.insert("system".into(), Json::String(system));
            }
            body.insert("messages".into(), Json::Array(messages));
            body.insert(
                "max_tokens".into(),
                json!(config.max_output_tokens.unwrap_or(4096)),
            );
        }
    }
    let mut names = HashMap::with_capacity(tools.len());
    let mut definitions = Vec::with_capacity(tools.len());
    for tool in tools {
        let wire = wire_name(&tool.name);
        if wire.is_empty()
            || !tool.parameters.is_object()
            || names.insert(wire.clone(), tool).is_some()
        {
            return Err(AttemptFailure::invalid_config("tools"));
        }
        if let Some(grammar) = tool.custom_grammar {
            if protocol != ModelProtocol::OpenAiResponses || !config.supports_custom_tools {
                return Err(AttemptFailure::invalid_config("tools"));
            }
            definitions.push(json!({"type":"custom", "name":wire, "description":tool.description,
                "format":{"type":"grammar", "syntax":"lark", "definition":grammar}}));
            continue;
        }
        definitions.push(match protocol {
            ModelProtocol::OpenAiResponses => json!({
                "type":"function", "name":wire, "description":tool.description,
                "parameters":tool.parameters, "strict":false
            }),
            ModelProtocol::OpenAiChat => json!({"type":"function", "function":{
                "name":wire, "description":tool.description, "parameters":tool.parameters
            }}),
            ModelProtocol::AnthropicMessages => json!({
                "name":wire, "description":tool.description, "input_schema":tool.parameters
            }),
        });
    }
    if !definitions.is_empty() {
        body.insert("tools".into(), Json::Array(definitions));
    }
    Ok((body, names))
}

fn responses_options(body: &mut Map<String, Json>) -> Result<(), AttemptFailure> {
    let include = match body.remove("include") {
        None => Vec::new(),
        Some(Json::Array(items)) if items.iter().all(Json::is_string) => items,
        _ => return Err(AttemptFailure::invalid_config("model.extra_body.include")),
    };
    let mut includes = Vec::with_capacity(include.len() + 1);
    for item in include
        .into_iter()
        .chain([json!("reasoning.encrypted_content")])
    {
        if !includes.contains(&item) {
            includes.push(item);
        }
    }
    body.insert("include".into(), Json::Array(includes));
    body.insert("store".into(), Json::Bool(false));
    Ok(())
}

fn chat_history(
    context: &[Message],
    mut trace: Option<&mut Trace>,
    media: &Media<'_>,
) -> Vec<Json> {
    let protocol = ModelProtocol::OpenAiChat;
    let mut messages = Vec::with_capacity(context.len());
    let mut pending_images = Vec::new();
    for message in reorder_tool_results(context) {
        let owner = std::ptr::from_ref(message).addr();
        if !matches!(message, Message::Tool(_)) {
            emit_pending(
                &mut messages,
                &mut trace,
                NativePath::Messages,
                &mut pending_images,
            );
        }
        let wire = match message {
            Message::System(message) => json!({"role":"system", "content":message.content}),
            Message::User(message) => {
                json!({"role":"user", "content":user_content(protocol, message, media)})
            }
            Message::SystemReminder(message) => json!({"role":"user", "content":reminder(message)}),
            Message::SummaryInfo(message) => json!({"role":"user", "content":summary(message)}),
            Message::Assistant(message) => {
                let content = append_reminders(message.content.clone(), &message.system_reminders);
                let content = (!content.is_empty()).then_some(content);
                let mut wire = json!({"role":"assistant", "content":content});
                if !message.reasoning.is_empty() {
                    wire["reasoning_content"] = json!(message.reasoning);
                }
                if !message.tool_calls.is_empty() {
                    let calls = message.tool_calls.iter().map(|call| json!({
                        "id":call.id, "type":"function", "function":{
                            "name":wire_name(&call.name), "arguments":arguments_json(call).to_string()
                        }
                    })).collect();
                    wire["tool_calls"] = Json::Array(calls);
                }
                wire
            }
            Message::Tool(message) => {
                let (text, images) = openai_tool_content(protocol, message, media);
                if let Some(images) = images {
                    pending_images.push((owner, images));
                }
                json!({"role":"tool", "tool_call_id":message.tool_call_id, "content":text})
            }
        };
        emit(&mut messages, &mut trace, NativePath::Messages, owner, wire);
    }
    emit_pending(
        &mut messages,
        &mut trace,
        NativePath::Messages,
        &mut pending_images,
    );
    messages
}

fn anthropic_history(
    context: &[Message],
    mut trace: Option<&mut Trace>,
    native: &NativeExchange<'_>,
    media: &Media<'_>,
) -> (Option<String>, Vec<Json>) {
    let protocol = ModelProtocol::AnthropicMessages;
    let mut system = Vec::new();
    let mut system_sources = Vec::new();
    let mut messages = Vec::with_capacity(context.len());
    for message in reorder_tool_results(context) {
        let owner = std::ptr::from_ref(message).addr();
        let wire = match message {
            Message::System(prompt) => {
                system.push(prompt.content.as_str());
                if trace.is_some() {
                    system_sources.push(owner);
                }
                continue;
            }
            Message::User(message) => {
                json!({"role":"user", "content":user_content(protocol, message, media)})
            }
            Message::SystemReminder(message) => json!({"role":"user", "content":reminder(message)}),
            Message::SummaryInfo(message) => json!({"role":"user", "content":summary(message)}),
            Message::Assistant(reply) => {
                let blocks = if let Some(mut replay) = native
                    .histories
                    .get(&owner)
                    .and_then(|history| history.replay(protocol, reply, false))
                {
                    let reminders = append_reminders(String::new(), &reply.system_reminders);
                    if !reminders.is_empty() {
                        replay.push(json!({"type":"text","text":reminders}));
                    }
                    replay
                } else {
                    let mut blocks = Vec::with_capacity(1 + reply.tool_calls.len());
                    let content = append_reminders(reply.content.clone(), &reply.system_reminders);
                    if !content.is_empty() {
                        blocks.push(json!({"type":"text", "text":content}));
                    }
                    blocks.extend(reply.tool_calls.iter().map(|call| json!({
                        "type":"tool_use", "id":call.id, "name":wire_name(&call.name), "input":arguments_json(call)
                    })));
                    blocks
                };
                if blocks.is_empty() {
                    continue;
                }
                json!({"role":"assistant", "content":blocks})
            }
            Message::Tool(message) => {
                let content = if message.attachments.is_empty() {
                    Json::String(tool_text(message))
                } else {
                    let parts = std::iter::once(Part::Text(message.content.clone()))
                        .chain(media.parts(protocol, &message.attachments, true));
                    tool_media_blocks(protocol, message, parts, &message.system_reminders)
                };
                json!({"role":"user", "content":[{
                    "type":"tool_result", "tool_use_id":message.tool_call_id, "content":content
                }]})
            }
        };
        emit(&mut messages, &mut trace, NativePath::Messages, owner, wire);
    }
    if let Some(trace) = trace
        && !system_sources.is_empty()
    {
        trace.emit(NativePath::System, system_sources);
    }
    ((!system.is_empty()).then(|| system.join("\n\n")), messages)
}

fn user_content(
    protocol: ModelProtocol,
    message: &anywhere_engine_core::UserMessage,
    media: &Media<'_>,
) -> Json {
    let received_at = reminder_time(message.timestamp);
    // M-11. The producer-declared mid-run flag, not a positional guess.
    let mut attrs = vec![("received_at", received_at.as_str())];
    if message.mid_run {
        attrs.push(("mid_run", "true"));
    }
    if message.attachments.is_empty() {
        let mut text = opening_tag("user", &attrs);
        text.push_str(&message.content);
        text.push_str("</user>");
        return Json::String(text);
    }
    let parts = (!message.content.is_empty())
        .then(|| Part::Text(message.content.clone()))
        .into_iter()
        .chain(media.parts(protocol, &message.attachments, true));
    Json::Array(media_blocks(
        protocol,
        "user",
        opening_tag("user", &attrs),
        parts,
        &[],
    ))
}

fn tool_opening_tag(message: &ToolMessage) -> String {
    let ended_at = reminder_time(message.timestamp);
    let duration = duration_text(message.duration_ms);
    opening_tag("tool-result", &[("ended_at", &ended_at), ("duration_ms", &duration)])
}

fn tool_text(message: &ToolMessage) -> String {
    let mut text = tool_opening_tag(message);
    text.push_str(&message.content);
    text.push_str("</tool-result>");
    append_reminders(text, &message.system_reminders)
}

fn openai_tool_content(
    protocol: ModelProtocol,
    message: &ToolMessage,
    media: &Media<'_>,
) -> (String, Option<Json>) {
    if message.attachments.is_empty() {
        return (tool_text(message), None);
    }
    let chat = protocol == ModelProtocol::OpenAiChat;
    let parts = media.parts(protocol, &message.attachments, chat);
    let mut text = tool_opening_tag(message);
    if chat && !message.content.is_empty() {
        text.push('\n');
    }
    text.push_str(&message.content);
    let mut images = Vec::new();
    for part in parts {
        match part {
            Part::Text(fragment) => {
                text.push('\n');
                text.push_str(&fragment);
            }
            image @ Part::Image(_) => images.push(image),
        }
    }
    if chat {
        text.push('\n');
    }
    text.push_str("</tool-result>");
    let reminders = append_reminders(String::new(), &message.system_reminders);
    if !reminders.is_empty() {
        text.push_str(if chat { "\n" } else { "\n\n" });
        text.push_str(&reminders);
    }
    let images = (!images.is_empty()).then(|| {
        json!({
            "role":"user", "content":media_blocks(protocol, "tool-result", tool_opening_tag(message), images, &[])
        })
    });
    (text, images)
}

fn tool_media_blocks(
    protocol: ModelProtocol,
    message: &ToolMessage,
    parts: impl IntoIterator<Item = Part>,
    reminders: &[SystemReminder],
) -> Json {
    Json::Array(media_blocks(
        protocol,
        "tool-result",
        tool_opening_tag(message),
        parts,
        reminders,
    ))
}

fn media_blocks(
    protocol: ModelProtocol,
    role: &str,
    opening: String,
    parts: impl IntoIterator<Item = Part>,
    reminders: &[SystemReminder],
) -> Vec<Json> {
    let kind = if protocol == ModelProtocol::OpenAiResponses {
        "input_text"
    } else {
        "text"
    };
    let text = |text: String| json!({"type":kind,"text":text});
    let mut blocks = vec![text(opening)];
    blocks.extend(parts.into_iter().map(|part| match part {
        Part::Text(value) => text(value),
        Part::Image(value) => value,
    }));
    blocks.push(text(format!("</{role}>")));
    if !reminders.is_empty() {
        blocks.push(text(append_reminders(String::new(), reminders)));
    }
    blocks
}

fn emit(
    entries: &mut Vec<Json>,
    trace: &mut Option<&mut Trace>,
    path: fn(usize) -> NativePath,
    owner: usize,
    wire: Json,
) {
    if let Some(trace) = trace.as_deref_mut() {
        trace.emit(path(entries.len()), [owner]);
    }
    entries.push(wire);
}

fn emit_pending(
    entries: &mut Vec<Json>,
    trace: &mut Option<&mut Trace>,
    path: fn(usize) -> NativePath,
    pending_images: &mut Vec<(usize, Json)>,
) {
    for (owner, wire) in pending_images.drain(..) {
        emit(entries, trace, path, owner, wire);
    }
}

fn duration_text(duration: Option<f64>) -> String {
    match duration.filter(|value| value.is_finite() && *value >= 0.0) {
        Some(value) => format!("{value:.3}")
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned(),
        None => "unknown".to_owned(),
    }
}

fn summary(message: &SummaryInfo) -> String {
    let covered = message.covered_until.map(|value| value.to_string());
    let generated_at = reminder_time(message.timestamp);
    let mut fields = Vec::with_capacity(2);
    if let Some(covered) = covered.as_deref() {
        fields.push(("covered_until", covered));
    }
    fields.push(("generated_at", generated_at.as_str()));
    let content = format!(
        "These are memories of earlier events. Continue reading the later messages in order and use their updates to continue the work.\n\n{}",
        message.content
    );
    envelope("summary-info", &fields, &content)
}

pub(crate) fn arguments_json(call: &ToolCall) -> Json {
    Json::Object(
        call.arguments
            .iter()
            .map(|(key, value)| (key.clone(), json_value(value)))
            .collect(),
    )
}

fn input_items(
    context: &[Message],
    mut trace: Option<&mut Trace>,
    native: &NativeExchange<'_>,
    media: &Media<'_>,
    custom_enabled: bool,
) -> Vec<Json> {
    let protocol = ModelProtocol::OpenAiResponses;
    let mut items = Vec::with_capacity(context.len());
    let mut custom_calls = std::collections::HashSet::new();
    let mut pending_images = Vec::new();
    for message in reorder_tool_results(context) {
        if !matches!(message, Message::Tool(_)) {
            emit_pending(
                &mut items,
                &mut trace,
                NativePath::Input,
                &mut pending_images,
            );
        }
        let start = items.len();
        let owner = std::ptr::from_ref(message).addr();
        match message {
            Message::System(message) => {
                items.push(json!({"role":"system", "content":message.content}))
            }
            Message::User(message) => {
                items
                    .push(json!({"role":"user", "content":user_content(protocol, message, media)}));
            }
            Message::SystemReminder(message) => {
                items.push(json!({"role":"user", "content":reminder(message)}))
            }
            Message::SummaryInfo(message) => {
                items.push(json!({"role":"user", "content":summary(message)}));
            }
            Message::Assistant(reply) => {
                if custom_enabled {
                    custom_calls.extend(reply.tool_calls.iter().filter(|call| call.custom).map(|call| call.id.as_str()));
                }
                if let Some(replay) = native
                    .histories
                    .get(&owner)
                    .and_then(|history| history.replay(protocol, reply, custom_enabled))
                {
                    items.extend(replay);
                    let reminders = append_reminders(String::new(), &reply.system_reminders);
                    if !reminders.is_empty() {
                        items.push(
                            json!({"type":"message", "role":"assistant", "content":reminders}),
                        );
                    }
                } else {
                    let content = append_reminders(reply.content.clone(), &reply.system_reminders);
                    if !content.is_empty() {
                        items
                            .push(json!({"type":"message", "role":"assistant", "content":content}));
                    }
                    for call in &reply.tool_calls {
                        items.push(responses_call(call, custom_enabled));
                    }
                }
            }
            Message::Tool(message) => {
                let (text, images) = openai_tool_content(protocol, message, media);
                if let Some(images) = images {
                    pending_images.push((owner, images));
                }
                let kind = if custom_calls.remove(message.tool_call_id.as_str()) {
                    "custom_tool_call_output"
                } else { "function_call_output" };
                items.push(json!({"type":kind, "call_id":message.tool_call_id, "output":text}));
            }
        }
        if let Some(trace) = trace.as_deref_mut() {
            for index in start..items.len() {
                trace.emit(NativePath::Input(index), [owner]);
            }
        }
    }
    emit_pending(
        &mut items,
        &mut trace,
        NativePath::Input,
        &mut pending_images,
    );
    items
}

pub(super) fn responses_call(call: &ToolCall, custom_enabled: bool) -> Json {
    // Keep stored calls immutable when switching to a functions-only model.
    let name = if call.custom && call.name == "ApplyPatch" { "apply_patch" } else { &call.name };
    if call.custom && custom_enabled {
        json!({"type":"custom_tool_call", "call_id":call.id, "name":wire_name(name),
            "input":arguments_json(call)["input"]})
    } else {
        json!({"type":"function_call", "call_id":call.id, "name":wire_name(name),
            "arguments":arguments_json(call).to_string()})
    }
}

pub fn wire_name(name: &str) -> String {
    name.replace('.', "__")
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '_' | '-') {
                character
            } else {
                '_'
            }
        })
        .take(128)
        .collect()
}

fn json_value(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Bool(value) => Json::Bool(*value),
        Value::Integer(value) => json!(value),
        Value::Unsigned(value) => json!(value),
        Value::Float(value) => json!(value),
        Value::String(value) => json!(value),
        Value::Array(values) => Json::Array(values.iter().map(json_value).collect()),
        Value::Object(values) => Json::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), json_value(value)))
                .collect(),
        ),
    }
}

fn append_reminders(mut text: String, reminders: &[SystemReminder]) -> String {
    for note in reminders {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str(&reminder(note));
    }
    text
}

fn reminder(note: &SystemReminder) -> String {
    if note.compaction_archive_directory
        && let Some(directory) = archive_directory(note)
    {
        return directory;
    }
    let occurred_at = reminder_time(note.timestamp);
    let mut fields = Vec::with_capacity(4);
    if !note.kind.is_empty() {
        fields.push(("kind", note.kind.as_str()));
    }
    if !note.title.is_empty() {
        fields.push(("title", note.title.as_str()));
    }
    if let Some(sender) = note.by {
        fields.push((
            "by",
            match sender {
                ReminderSender::User => "user",
                ReminderSender::Parent => "parent",
            },
        ));
    }
    let origin_attributes: &[&str] = match note.kind.as_str() {
        "subagent_message" | "subagent_result" => &["agent_id"],
        "background_process" => &["process_id", "device_id", "call_id", "outcome"],
        _ => &[],
    };
    if let Some(Value::Object(origin)) = note.payload.get("origin") {
        for &name in origin_attributes {
            if let Some(Value::String(value)) = origin.get(name) {
                fields.push((name, value));
            }
        }
    }
    fields.push(("occurred_at", occurred_at.as_str()));
    envelope("system-reminder", &fields, &note.content)
}

fn archive_directory(note: &SystemReminder) -> Option<String> {
    let Value::Array(head) = note.payload.get("head")? else { return None };
    let Value::Array(tail) = note.payload.get("tail")? else { return None };
    let Value::Unsigned(omitted) = note.payload.get("omitted")? else { return None };
    let Value::Array(directories) = note.payload.get("directories")? else { return None };
    let mut text = String::from("<summary-contexts>\nHistorical reference. Use Read to open a retained archive when needed. Follow the active conversation for current state.\n");
    let entry = |text: &mut String, item: &Value| -> Option<()> {
        let Value::Object(item) = item else { return None };
        let Value::String(name) = item.get("name")? else { return None };
        let Value::Float(time) = item.get("time")? else { return None };
        let Value::String(path) = item.get("path")? else { return None };
        text.push_str("  <context>\n");
        for (tag, value) in [("name", name.as_str()), ("time", &reminder_time(*time)), ("path", path.as_str())] {
            text.push_str("    ");
            text.push_str(&envelope(tag, &[], value));
            text.push('\n');
        }
        text.push_str("  </context>\n");
        Some(())
    };
    for item in head {
        entry(&mut text, item)?;
    }
    if *omitted > 0 {
        let count = omitted.to_string();
        text.push_str("  ");
        text.push_str(&opening_tag("omitted", &[("count", &count)]));
        text.push_str("\n    Archives omitted from the middle are stored in these Device directories.\n");
        for directory in directories {
            let Value::String(path) = directory else { return None };
            text.push_str("    ");
            text.push_str(&envelope("directory", &[], path));
            text.push('\n');
        }
        if note.payload.get("more_directories") == Some(&Value::Bool(true)) {
            text.push_str("    Additional Device directories are omitted.\n");
        }
        text.push_str("  </omitted>\n");
    }
    for item in tail {
        entry(&mut text, item)?;
    }
    text.push_str("</summary-contexts>");
    Some(text)
}

pub(crate) fn reminder_time(timestamp: f64) -> String {
    if timestamp.is_finite()
        && timestamp > 0.0
        && let Some(time) = Local.timestamp_opt(timestamp.floor() as i64, 0).single()
    {
        return time.format("%Y-%m-%d %H:%M:%S").to_string();
    }
    "unknown".to_owned()
}

fn envelope(kind: &str, attributes: &[(&str, &str)], content: &str) -> String {
    let mut text = opening_tag(kind, attributes);
    escape(&mut text, content, false);
    text.push_str("</");
    text.push_str(kind);
    text.push('>');
    text
}

fn opening_tag(kind: &str, attributes: &[(&str, &str)]) -> String {
    let mut text = format!("<{kind}");
    for (name, value) in attributes {
        text.push(' ');
        text.push_str(name);
        text.push_str("=\"");
        escape(&mut text, value, true);
        text.push('"');
    }
    text.push('>');
    text
}

fn escape(text: &mut String, content: &str, attribute: bool) {
    for character in content.chars() {
        match character {
            '&' => text.push_str("&amp;"),
            '<' => text.push_str("&lt;"),
            '>' => text.push_str("&gt;"),
            '"' if attribute => text.push_str("&quot;"),
            _ => text.push(character),
        }
    }
}
