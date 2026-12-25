use std::{borrow::Cow, fmt::Write};

use anywhere_engine_core::{Attachment, Message, SystemReminder, Value as Field};
use anywhere_engine_store::{
    resource_locator::device_file_uri, store::compaction::CompactionArchiveDirectory,
};

pub(crate) const DIRECTORY_KIND: &str = "compaction_archive_directory";

pub(crate) fn with_archive_directory<'a>(
    context: &'a [Message],
    directory: &CompactionArchiveDirectory,
) -> (Cow<'a, [Message]>, Option<usize>) {
    if directory.entries.is_empty() {
        return (Cow::Borrowed(context), None);
    }
    let split = if directory.omitted == 0 { directory.entries.len() } else { directory.entries.len() / 5 };
    let (head, tail) = directory.entries.split_at(split);
    let encode = |entries: &[anywhere_engine_store::store::compaction::CompactionArchiveEntry]| {
        Field::Array(
            entries
                .iter()
                .map(|entry| {
                    Field::Object(
                        [
                            ("name".into(), Field::String(entry.archive_name.clone())),
                            ("time".into(), Field::Float(entry.occurred_at)),
                            ("path".into(), Field::String(entry.archive_uri.clone())),
                        ]
                        .into_iter()
                        .collect(),
                    )
                })
                .collect(),
        )
    };
    let message = Message::SystemReminder(SystemReminder {
        kind: DIRECTORY_KIND.into(),
        compaction_archive_directory: true,
        payload: [
            ("head".into(), encode(head)),
            ("tail".into(), encode(tail)),
            ("more_directories".into(), Field::Bool(directory.more_directories)),
            ("omitted".into(), Field::Unsigned(directory.omitted)),
            ("directories".into(), Field::Array(directory.directories.iter().cloned().map(Field::String).collect())),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    });
    let index = usize::from(matches!(context.first(), Some(Message::SummaryInfo(_))));
    let mut projected = Vec::with_capacity(context.len() + 1);
    projected.extend_from_slice(&context[..index]);
    projected.push(message);
    projected.extend_from_slice(&context[index..]);
    (Cow::Owned(projected), Some(index))
}

pub(super) fn markdown(messages: &[Message]) -> String {
    let mut out = String::from("# Compaction archive\n");
    for message in messages {
        match message {
            Message::User(message) => {
                section(&mut out, "User", message.timestamp, &message.content);
                attachments(&mut out, &message.attachments);
            }
            Message::Assistant(message) => {
                if !message.content.is_empty() {
                    section(&mut out, "Assistant", message.timestamp, &message.content);
                }
                for call in &message.tool_calls {
                    section(
                        &mut out,
                        &format!("Tool call · {}", call.name),
                        message.timestamp,
                        "",
                    );
                    for (name, value) in &call.arguments {
                        argument(&mut out, 0, Some(name), value);
                    }
                }
                for reminder in &message.system_reminders {
                    reminder_section(&mut out, reminder);
                }
            }
            Message::Tool(message) => {
                let title = format!(
                    "Tool result · {} · {}",
                    message.tool_name,
                    message.outcome.as_str()
                );
                section(&mut out, &title, message.timestamp, "");
                if !message.content.is_empty() {
                    let fence = "`".repeat(fence_width(&message.content) + 1);
                    let fence = if fence.len() >= 3 {
                        fence
                    } else {
                        "```".to_owned()
                    };
                    writeln!(out, "\n{fence}text\n{}\n{fence}", message.content).unwrap();
                }
                attachments(&mut out, &message.attachments);
                for reminder in &message.system_reminders {
                    reminder_section(&mut out, reminder);
                }
            }
            Message::SummaryInfo(message) => {
                section(
                    &mut out,
                    "Previous compaction summary",
                    message.timestamp,
                    &message.content,
                );
            }
            Message::SystemReminder(message) => reminder_section(&mut out, message),
            Message::System(_) => {}
        }
    }
    out
}

fn section(out: &mut String, title: &str, timestamp: f64, body: &str) {
    // The same archive can be confirmed on another node in a different time zone.
    let time = chrono::DateTime::from_timestamp(timestamp.floor() as i64, 0)
        .filter(|_| timestamp.is_finite() && timestamp > 0.0)
        .map_or_else(|| "unknown".into(), |time| time.format("%Y-%m-%d %H:%M:%S UTC").to_string());
    let title = title.lines().collect::<Vec<_>>().join(" ");
    writeln!(out, "\n## {title} · {time}").unwrap();
    if !body.is_empty() {
        writeln!(out, "\n{body}").unwrap();
    }
}

fn reminder_section(out: &mut String, reminder: &SystemReminder) {
    if reminder.compaction_archive_directory {
        return;
    }
    section(
        out,
        &format!("Reminder · {}", reminder.title),
        reminder.timestamp,
        &reminder.content,
    );
    if reminder.kind == "tool_result_offloaded"
        && let (Some(Field::String(device)), Some(Field::String(path))) = (
            reminder.payload.get("device_id"),
            reminder.payload.get("path"),
        )
        && let Some(uri) = device_file_uri(device, path)
    {
        writeln!(out, "\nFull tool output: {}", inline_code(&uri)).unwrap();
    }
}

fn attachments(out: &mut String, items: &[Attachment]) {
    for item in items {
        if let Some(uri) = item
            .uri
            .clone()
            .or_else(|| device_file_uri(&item.device_id, &item.path))
        {
            writeln!(
                out,
                "- Attachment {}: {}",
                inline_code(&item.filename),
                inline_code(&uri)
            )
            .unwrap();
        }
    }
}

fn argument(out: &mut String, depth: usize, label: Option<&str>, value: &Field) {
    let indent = "  ".repeat(depth);
    write!(out, "{indent}- ").unwrap();
    if let Some(label) = label {
        write!(out, "{}: ", inline_code(label)).unwrap();
    }
    match value {
        Field::Object(fields) if !fields.is_empty() => {
            out.push('\n');
            for (label, value) in fields {
                argument(out, depth + 1, Some(label), value);
            }
        }
        Field::Array(items) if !items.is_empty() => {
            out.push('\n');
            for value in items {
                argument(out, depth + 1, None, value);
            }
        }
        Field::String(text) if text.contains(['\r', '\n']) => {
            let fence = "`".repeat((fence_width(text) + 1).max(3));
            writeln!(out, "\n{indent}  {fence}text").unwrap();
            for line in text.split_inclusive('\n') {
                write!(out, "{indent}  {line}").unwrap();
            }
            if !text.ends_with('\n') {
                out.push('\n');
            }
            writeln!(out, "{indent}  {fence}").unwrap();
        }
        Field::String(text) => writeln!(out, "{}", inline_code(text)).unwrap(),
        Field::Object(_) => writeln!(out, "(empty object)").unwrap(),
        Field::Array(_) => writeln!(out, "(empty list)").unwrap(),
        Field::Null => writeln!(out, "null").unwrap(),
        Field::Bool(value) => writeln!(out, "{value}").unwrap(),
        Field::Integer(value) => writeln!(out, "{value}").unwrap(),
        Field::Unsigned(value) => writeln!(out, "{value}").unwrap(),
        Field::Float(value) => writeln!(out, "{value}").unwrap(),
    }
}

fn inline_code(text: &str) -> String {
    if text.is_empty() {
        return "(empty text)".into();
    }
    let text = text.replace(['\r', '\n'], " ");
    let ticks = "`".repeat(fence_width(&text) + 1);
    format!("{ticks} {text} {ticks}")
}

fn fence_width(text: &str) -> usize {
    text.as_bytes()
        .split(|byte| *byte != b'`')
        .map(<[u8]>::len)
        .max()
        .unwrap_or(0)
}
