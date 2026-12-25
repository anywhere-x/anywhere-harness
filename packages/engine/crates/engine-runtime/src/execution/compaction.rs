//! Shared maintenance policy for the Runtime's three compaction triggers.

use std::{fmt, fmt::Write, future::Future};

use anywhere_engine_core::{Message, PortError, SystemReminder, Usage};
use anywhere_engine_store::store::CompactionHookNote;

use crate::model_port::{ConfigError, ModelCallResult, ModelFailure};

use super::lease::RunControl;

mod archive;
mod runner;
pub(crate) use archive::with_archive_directory;
pub(super) use runner::Maintenance;

#[cfg(test)]
mod tests;

/// Character fallback for custom ports without a provider projection. Dedicated
/// attachment estimates are already persisted and do not require device reads.
pub(super) fn estimate_context(messages: &[Message]) -> u64 {
    messages
        .iter()
        .map(estimate_message)
        .fold(0, u64::saturating_add)
}

fn estimate_message(message: &Message) -> u64 {
    let content = message_content(message);
    let extra = match message {
        Message::User(message) => message
            .attachments
            .iter()
            .filter_map(|item| item.tokens_estimated)
            .fold(0, u64::saturating_add),
        Message::Assistant(message) => message
            .tool_calls
            .iter()
            .map(|call| {
                let arguments = crate::model_http::request::arguments_json(call).to_string();
                arguments.chars().count() as u64 / 4
            })
            .fold(0, u64::saturating_add),
        Message::Tool(message) => message
            .attachments
            .iter()
            .filter_map(|item| item.tokens_estimated)
            .fold(0, u64::saturating_add),
        _ => 0,
    };
    (content.chars().count() as u64 / 4).saturating_add(extra)
}

fn message_content(message: &Message) -> &str {
    match message {
        Message::System(message) => &message.content,
        Message::User(message) => &message.content,
        Message::SystemReminder(message) => &message.content,
        Message::SummaryInfo(message) => &message.content,
        Message::Assistant(message) => &message.content,
        Message::Tool(message) => &message.content,
    }
}

pub struct SummaryDraft {
    pub text: String,
    pub name: String,
    pub model: String,
    pub usage: Option<Usage>,
}

impl fmt::Debug for SummaryDraft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SummaryDraft")
            .field("model", &self.model)
            .field("usage", &self.usage)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum SummaryFailure {
    InvalidConfig(ConfigError),
    Model {
        model: String,
        failure: ModelFailure,
        usage: Option<Usage>,
    },
    Empty {
        model: String,
        usage: Option<Usage>,
    },
    Unavailable,
}

impl fmt::Display for SummaryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(error) => error.fmt(f),
            Self::Model { failure, .. } => failure.fmt(f),
            Self::Empty { .. } => f.write_str("summary is empty"),
            Self::Unavailable => f.write_str("summary model is unavailable"),
        }
    }
}

impl std::error::Error for SummaryFailure {}

#[derive(Debug)]
pub(super) enum AttemptResult<A> {
    Completed { summary: SummaryDraft, archive: A },
    Failed { reason: AttemptFailure },
}

#[derive(Debug)]
pub(super) enum AttemptFailure {
    Summary(SummaryFailure),
    Archive {
        summary: SummaryDraft,
        reason: &'static str,
    },
}

/// Prepare the conclusion outside any Store transaction. A local stop discards
/// all drafts; successful callers still need the Store's lease fence to commit.
pub(super) async fn guarded_attempt<A>(
    window: &RunControl,
    summary: impl Future<Output = Result<Result<SummaryDraft, SummaryFailure>, PortError>>,
    archive: impl Future<Output = Result<A, &'static str>>,
) -> Result<AttemptResult<A>, PortError> {
    let summary = window.external(summary).await??;
    window.check()?;
    let summary = match summary {
        Ok(summary) => summary,
        Err(reason) => {
            return Ok(AttemptResult::Failed {
                reason: AttemptFailure::Summary(reason),
            });
        }
    };
    let archive = window.external(archive).await?;
    window.check()?;
    Ok(match archive {
        Ok(archive) => AttemptResult::Completed { summary, archive },
        Err(reason) => AttemptResult::Failed {
            reason: AttemptFailure::Archive { summary, reason },
        },
    })
}

pub(super) fn summary_reminder(
    prompt: Option<&str>,
    instruction: Option<&str>,
    notes: &[CompactionHookNote],
) -> Message {
    let mut content = prompt.unwrap_or(SUMMARY_PROMPT).to_owned();
    if let Some(instruction) = instruction {
        content.push_str("\n\nAdditional instructions for this summary:\n");
        content.push_str(instruction);
    }
    if !notes.is_empty() {
        content
            .push_str("\nAdditionally, the product requires the summary to keep the following:\n");
        for note in notes {
            writeln!(content, "- {}: {}", note.id, note.text).expect("writing to a String");
        }
    }
    content.push_str(
        "\n\nRequired output format. Start with exactly this three-line YAML header, replacing the example title. The title must be one line, at most 120 characters, and contain no secrets.\n---\nname: \"A short, descriptive title\"\n---\n\nThen write exactly these five level-two Markdown sections in order. Every section must contain a body. Write None when it has no applicable facts. Use the headings verbatim and omit any preamble or outer code fence.",
    );
    for heading in SUMMARY_HEADINGS {
        write!(content, "\n- {heading}").expect("writing to a String");
    }
    Message::SystemReminder(SystemReminder {
        kind: "context_compaction_request".into(),
        title: "Create context handoff".into(),
        content,
        ..Default::default()
    })
}

pub(super) fn summary_result(result: ModelCallResult) -> Result<SummaryDraft, SummaryFailure> {
    let model = result.model.name;
    match result.outcome {
        // The summary port consumes only text and usage. Any tool calls are discarded.
        Ok(reply) => match parse_summary(&reply.content) {
            Some((name, text)) => Ok(SummaryDraft {
                name,
                text: text.to_owned(),
                model,
                usage: reply.usage,
            }),
            None => Err(SummaryFailure::Empty { model, usage: reply.usage }),
        },
        Err(failure) => Err(SummaryFailure::Model { model, failure, usage: result.invalid_summary_usage }),
    }
}

pub(crate) fn parse_summary(text: &str) -> Option<(String, &str)> {
    let (opening, rest) = text.trim_start().split_once('\n')?;
    let (title, rest) = rest.split_once('\n')?;
    let (closing, body) = rest.split_once('\n')?;
    if opening.trim_end() != "---" || closing.trim_end() != "---" {
        return None;
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FrontMatter {
        name: serde_json::Value,
    }
    // The producer contract is one physical title line. Limit parser input
    // before invoking YAML and leave model text out of diagnostics.
    if title.len() > 2_048 || !title.starts_with("name:") {
        return None;
    }
    let options = serde_saphyr::Options {
        with_snippet: false,
        ..Default::default()
    };
    let FrontMatter { name } = serde_saphyr::from_str_with_options(title, options).ok()?;
    let name = name.as_str()?;
    let body = body.trim();
    (anywhere_engine_store::store::compaction::valid_archive_name(name) && valid_summary_body(body))
        .then(|| (name.to_owned(), body))
}

const SUMMARY_HEADINGS: [&str; 5] = [
    "## Current Goal and Progress",
    "## Key Decisions and Constraints",
    "## Open Items and Next Steps",
    "## Key References",
    "## Current Environment",
];

fn valid_summary_body(body: &str) -> bool {
    let mut sections = 0;
    let mut has_content = false;
    let mut fence: Option<(u8, usize)> = None;
    for line in body.lines() {
        let line = line.trim_end();
        let trimmed = line.trim_start_matches(' ');
        if line.len() - trimmed.len() <= 3 {
            if let Some(marker @ (b'`' | b'~')) = trimmed.bytes().next() {
                let count = trimmed.bytes().take_while(|byte| *byte == marker).count();
                if let Some((opened, width)) = fence {
                    if marker == opened && count >= width && trimmed[count..].trim().is_empty() {
                        fence = None;
                    }
                } else if count >= 3 {
                    if sections == 0 {
                        return false;
                    }
                    fence = Some((marker, count));
                    has_content = true;
                }
            }
            if fence.is_none()
                && trimmed.strip_prefix("##").is_some_and(|rest| {
                    rest.is_empty() || rest.starts_with([' ', '\t'])
                })
            {
                if SUMMARY_HEADINGS.get(sections).copied() != Some(trimmed)
                    || (sections > 0 && !has_content)
                {
                    return false;
                }
                sections += 1;
                has_content = false;
                continue;
            }
        }
        if !line.trim().is_empty() {
            if sections == 0 {
                return false;
            }
            has_content = true;
        }
    }
    fence.is_none() && sections == SUMMARY_HEADINGS.len() && has_content
}

const SUMMARY_PROMPT: &str = "Create a concise Markdown handoff summary for the LLM resuming this task. \
Summarize only the conversation messages before this reminder, which are the folded segment. \
Do not continue the task or call tools. Use exactly these five level-two headings, in order:\n\
## Current Goal and Progress\n\
Keep goals, completion criteria, completed work, verification results and progress at the end of the segment.\n\
## Key Decisions and Constraints\n\
Keep decisions and their reasons, constraints, user preferences and explicit authorizations. \
Distinguish instructions from quoted material and tool output.\n\
## Open Items and Next Steps\n\
Keep open questions, blockers and next steps in execution order. Distinguish completed, planned and unconfirmed work.\n\
## Key References\n\
Keep paths, identifiers, commands and results necessary to continue. Do not reproduce secrets.\n\
## Current Environment\n\
Keep the last explicitly declared model, permissions, current device, working directory and available devices. \
Omit any environment item that was not explicitly declared in the folded segment. \
If the folded segment declares no environment facts, write only None in this section. \
Do not infer the historical model from the model producing this summary.\n\n\
Describe each section as of the end of the folded segment. The summary comes first, followed by retained original messages, \
then a compaction boundary reminder and any newer messages. Explicit changes in the retained messages apply in their original order. \
The boundary reminder marks compaction without resetting the model, permissions, device, directory or task status.\n\n\
After the YAML header, output the Markdown summary body without a surrounding code fence or preamble. Write None for an empty section.\n";
