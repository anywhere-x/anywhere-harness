//! Compose the system slot from the committed configuration and agent role (CF-22).

use std::{fmt::Write, sync::OnceLock};

use anywhere_engine_core::{Message, SystemMessage};
use serde_json::{Map, Value};

const COMMON: &str = include_str!("system.md");

fn rules(is_main: bool) -> &'static str {
    static MAIN: OnceLock<String> = OnceLock::new();
    static CHILD: OnceLock<String> = OnceLock::new();
    let (cache, audience) = if is_main {
        (&MAIN, include_str!("sub_agent.md"))
    } else {
        (&CHILD, include_str!("sub_agent_work.md"))
    };
    cache.get_or_init(|| format!("{}\n\n{}", COMMON.trim(), audience.trim()).replace("\r\n", "\n"))
}

/// The agent the system slot addresses. Declared by the caller that owns the
/// Run identity; never derived from configuration or the conversation.
#[derive(Clone, Copy)]
pub(crate) struct PromptIdentity<'a> {
    pub session_id: &'a str,
    pub agent_id: &'a str,
}

pub(crate) fn system_messages(
    config: &Map<String, Value>,
    is_main: bool,
    identity: PromptIdentity<'_>,
) -> Vec<Message> {
    let persona = config
        .get("system_prompt")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut messages = vec![
        system("engine", rules(is_main).into()),
        system(
            "persona",
            format!("<\\user-defined-system-prompt>\n{persona}\n<\\/user-defined-system-prompt>"),
        ),
    ];
    if let Some(skills) = skill_index(entries(config, "skills")) {
        messages.push(system("skills", skills));
    }
    if is_main && let Some(definitions) = agent_definitions(entries(config, "subagents")) {
        messages.push(system("product", definitions));
    }
    // CF-22: the identity chapter closes the system slot, so every preceding
    // chapter stays byte-stable across sessions while each agent still reads
    // its own exact identifiers.
    messages.push(system(
        "identity",
        identity_chapter(identity.session_id, identity.agent_id),
    ));
    messages
}

fn identity_chapter(session_id: &str, agent_id: &str) -> String {
    let session = identity_literal(session_id);
    let agent = identity_literal(agent_id);
    let decoding = if session.contains('\\') || agent.contains('\\') {
        " Decode JSON string escapes before using either identifier."
    } else {
        ""
    };
    format!(
        "# Current identity\n\nThis run belongs to session {session} and agent {agent}. \
         Quote these exact identifiers when a tool, report or stored record asks for the session or agent ID.{decoding}\n",
    )
}

fn identity_literal(id: &str) -> String {
    // JSON keeps the identifiers reversible. Escape markup delimiters and
    // Unicode line breaks inside the string so they cannot start a prompt section.
    serde_json::to_string(id)
        .expect("a string always serializes to JSON")
        .replace('&', r"\u0026")
        .replace('<', r"\u003c")
        .replace('>', r"\u003e")
        .replace('\u{0085}', r"\u0085")
        .replace('\u{2028}', r"\u2028")
        .replace('\u{2029}', r"\u2029")
}

fn system(source: &str, content: String) -> Message {
    Message::System(SystemMessage {
        content,
        source: source.into(),
        ..SystemMessage::default()
    })
}

fn entries<'a>(config: &'a Map<String, Value>, kind: &str) -> &'a [Value] {
    config
        .get(kind)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn named(entries: &[Value]) -> impl Iterator<Item = (&str, &Value)> {
    entries.iter().filter_map(|entry| {
        entry
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .map(|name| (name, entry))
    })
}

fn skill_index(skills: &[Value]) -> Option<String> {
    let mut skills = named(skills).peekable();
    skills.peek()?;
    let mut text = String::from("<available-skills tool=\"Skill\">\n");
    for (name, skill) in skills {
        let description = skill
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default();
        writeln!(
            text,
            "  <skill name={}>{}</skill>",
            attribute(name),
            escape(description)
        )
        .unwrap();
    }
    text.push_str("</available-skills>");
    Some(text)
}

fn agent_definitions(definitions: &[Value]) -> Option<String> {
    let mut definitions = named(definitions).peekable();
    definitions.peek()?;
    // SA-12 / BL-30: the element is named after the argument it fills, so a
    // `<template name="worker">` element reads as `template: "worker"`. The
    // dispatch's `name` only names the child; say so once, above the list.
    let mut text = String::from(concat!(
        "<available-subagent-templates>\n",
        "Dispatch with template set to a template's name. Use name to give that child a short name of its own; omit it to use the label.\n",
    ));
    for (name, definition) in definitions {
        let label = definition
            .get("label")
            .and_then(Value::as_str)
            .filter(|label| !label.is_empty())
            .unwrap_or(name);
        let description = definition
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut model_attributes = String::new();
        let policy = &definition["model_policy"];
        match policy {
            Value::String(selection) if matches!(selection.as_str(), "automatic" | "inheritFixed") => {
                write!(model_attributes, " model-selection={}", attribute(selection)).unwrap();
            }
            Value::Object(fields) => {
                model_attributes.push_str(" model-selection=\"fixed\"");
                for (field, name) in [("model_id", "model-id"), ("thinking_level", "thinking-level")] {
                    if let Some(value) = fields.get(field).and_then(Value::as_str) {
                        write!(model_attributes, " {name}={}", attribute(value)).unwrap();
                    }
                }
            }
            _ => {}
        }
        writeln!(
            text,
            "  <template name={} label={}{model_attributes}>{}</template>",
            attribute(name),
            attribute(label),
            escape(description)
        )
        .unwrap();
    }
    text.push_str("</available-subagent-templates>");
    Some(text)
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn attribute(text: &str) -> String {
    let mut text = escape(text)
        .replace('\n', "&#10;")
        .replace('\r', "&#13;")
        .replace('\t', "&#9;");
    if text.contains('"') {
        if !text.contains('\'') {
            return format!("'{text}'");
        }
        text = text.replace('"', "&quot;");
    }
    format!("\"{text}\"")
}
