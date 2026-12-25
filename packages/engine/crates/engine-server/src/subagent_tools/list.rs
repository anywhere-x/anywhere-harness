//! BL-18. Project a redacted, bounded directory from the committed Store page.

use anywhere_engine_core::{SystemReminder, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{execution::{ToolAuthorization, ToolCompletion}, model_http::ResponsesTool, run_state::EffectiveConfig};
use anywhere_engine_store::store::{StoreError, subagent_directory::{DirectoryAgent, DirectoryPage, DirectoryWindow, SUBAGENT_PROGRESS, subagent_budget}};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zeroize::Zeroizing;

pub(crate) const NAME: &str = "ListSubagents";
const TITLE: &str = "List Subagents";

pub(crate) fn declaration(config: &EffectiveConfig, main: bool) -> Option<ResponsesTool> {
    (main && enabled(config)).then(|| ResponsesTool {
        custom_grammar: None,
        name: NAME.into(), side_effect: false, inbox_wait_only: false,
        title: Some(TITLE.into()),
        description: format!("List your subagents and their latest work. {}", usage()),
        parameters: SUBAGENT_PROGRESS["inputs"]["list"].clone(),
    })
}

fn enabled(config: &EffectiveConfig) -> bool {
    crate::device_tools::tool_selected(config, NAME).unwrap_or(false)
}

pub(crate) fn prepare(config: &EffectiveConfig, call: &ToolCall, session: &str, parent: &str, main: bool) -> Result<(), ToolAuthorization> {
    if !main {
        return Err(super::invalid("invalid_params", "Only the main agent can list its subagents."));
    }
    if !enabled(config) {
        return Err(super::permission::deny("tool_registry", None, "This tool is unavailable in the configured tool catalogue."));
    }
    window(call, session, parent).map(|_| ()).map_err(|()| {
        super::invalid("invalid_params", usage())
    })
}

pub(crate) fn denied_authority() -> ToolAuthorization {
    super::permission::deny("permission", None, "The calling main agent's configuration authorization is no longer current.")
}

pub(crate) fn permission(config: &EffectiveConfig) -> ToolAuthorization {
    match super::permission::authorize_read_only(config, NAME) {
        Ok(basis) => ToolAuthorization::Allow { basis },
        Err(denied) => denied,
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    v: u8,
    scope: (String, String, String),
    after: String,
    upper: String,
}

pub(crate) fn window(call: &ToolCall, session: &str, parent: &str) -> Result<DirectoryWindow, ()> {
    if !call.argument_error.is_empty() {
        return Err(());
    }
    if call.arguments.is_empty() { return Ok(DirectoryWindow::default()); }
    let Some(Arg::String(token)) = call.arguments.get("cursor") else { return Err(()); };
    if call.arguments.len() != 1 || token.is_empty() || token.len() > subagent_budget("cursor_chars") {
        return Err(());
    }
    let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| ())?;
    let cursor: Cursor = serde_json::from_slice(&bytes).map_err(|_| ())?;
    if cursor.v != 1 || (cursor.scope.0.as_str(), cursor.scope.1.as_str(), cursor.scope.2.as_str()) != (session, parent, NAME)
        || [&cursor.after, &cursor.upper].iter().any(|id| id.is_empty() || id.bytes().any(|byte| byte.is_ascii_control()))
        || cursor.after >= cursor.upper
    {
        return Err(());
    }
    Ok(DirectoryWindow { after: Some(cursor.after), upper: Some(cursor.upper) })
}

fn usage() -> &'static str {
    SUBAGENT_PROGRESS["usage_hints"]["list"].as_str().expect("list usage")
}

pub(crate) fn failed(call: &ToolCall, error: StoreError) -> ToolCompletion {
    let (code, detail) = match error {
        StoreError::Forbidden | StoreError::AgentNotFound | StoreError::UnverifiedProduct => ("agent_not_found", "The calling main agent is unavailable."),
        StoreError::InvalidIdentity => ("invalid_params", usage()),
        StoreError::UnsupportedJournalFormat => ("history_format_unsupported", "This version cannot read the subagent’s history."),
        _ => ("storage_corrupted", "The subagent list could not be verified. Do not rely on this result."),
    };
    ToolCompletion::Result(ToolMessage::new(call, json!({"code":code,"detail":detail}).to_string(), ToolStatus::Failed))
}

pub(super) fn text_limit(
    config: &EffectiveConfig,
    cap: usize,
    batch: Option<(usize, usize)>,
) -> usize {
    cap.min(anywhere_engine_runtime::run_state::tool_result_char_limit(config, batch))
}

fn exhausted(call: &ToolCall) -> ToolCompletion {
    let mut message = ToolMessage::new(call, "", ToolStatus::Completed);
    message.system_reminders.push(SystemReminder {
        kind: "subagent_read_budget".into(),
        content: "Result budget exhausted. Retry the same arguments. No read position advanced.".into(),
        payload: [("retry_arguments".into(), Arg::Object(call.arguments.clone()))].into(),
        ..SystemReminder::default()
    });
    ToolCompletion::Result(message)
}

pub(crate) fn finish(
    config: &EffectiveConfig, call: &ToolCall, session: &str, parent: &str, page: DirectoryPage,
    batch: Option<(usize, usize)>,
    open: impl Fn(&Value) -> Option<Zeroizing<String>>,
) -> ToolCompletion {
    let limit = text_limit(config, subagent_budget("list_json_chars"), batch);
    let count = page.agents.len();
    let mut parent_secrets = Vec::new();
    for (key, value) in config.value.iter() {
        collect_secrets(value, credential_key(key), &mut parent_secrets, &open);
    }
    let mut agents = Vec::new();
    let mut result = json!({"agents":[],"total":page.total,"has_more":false,"truncated":false,"next_cursor":null}).to_string();
    if result.chars().count() > limit {
        return exhausted(call);
    }
    for (i, agent) in page.agents.into_iter().take(subagent_budget("list_agents")).enumerate() {
        let more = i + 1 < count;
        let next = if more {
            let Some(upper) = &page.upper else { return failed(call, StoreError::InconsistentState); };
            let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor {
                v: 1, scope: (session.into(), parent.into(), NAME.into()), after: agent.agent_id.clone(), upper: upper.clone(),
            }).expect("cursor fields are serializable"));
            if encoded.len() > subagent_budget("cursor_chars") { return failed(call, StoreError::InconsistentState); }
            Some(encoded)
        } else { None };
        agents.push(project(config, agent, &parent_secrets, &open));
        let candidate = json!({"agents":agents,"total":page.total,"has_more":more,"truncated":more,"next_cursor":next}).to_string();
        if candidate.chars().count() > limit {
            if i == 0 {
                return exhausted(call);
            }
            break;
        }
        result = candidate;
    }
    ToolCompletion::Result(ToolMessage::new(call, result, ToolStatus::Completed))
}

fn project(
    config: &EffectiveConfig,
    agent: DirectoryAgent,
    parent_secrets: &[Zeroizing<String>],
    open: &impl Fn(&Value) -> Option<Zeroizing<String>>,
) -> Value {
    let mut child_secrets = Vec::new();
    for source in &agent.redaction_sources {
        collect_secrets(source, false, &mut child_secrets, open);
    }
    let mut secrets: Vec<&str> = parent_secrets.iter().chain(&child_secrets).map(|secret| secret.as_str()).collect();
    secrets.sort_unstable_by_key(|secret| std::cmp::Reverse(secret.len()));
    let (name, name_cut) = clip(&agent.definition_name, subagent_budget("display_name_chars"), &secrets);
    let label = super::definitions(config).iter().find(|definition| definition["name"] == agent.definition_name)
        .and_then(|definition| definition["label"].as_str()).unwrap_or(&agent.definition_name);
    let (label, label_cut) = clip(label, subagent_budget("display_name_chars"), &secrets);
    // BL-30: the child's own name. Model-provided text shown back to the model,
    // so it is redacted and bounded like the label; `null` before a name exists.
    let (agent_name, agent_name_cut) = agent.agent_name.as_deref()
        .map(|name| clip(name, subagent_budget("display_name_chars"), &secrets))
        .map_or((Value::Null, false), |(name, cut)| (Value::String(name), cut));
    let (title, title_cut) = clip(agent.title.as_deref().unwrap_or_default(), subagent_budget("title_chars"), &secrets);
    let mut progress_truncated = label_cut || agent_name_cut;
    let reason = agent.stop_reason.map(|reason| {
        let (text, cut) = clip(reason["text"].as_str().unwrap_or_default(), subagent_budget("summary_chars"), &secrets);
        progress_truncated |= cut;
        json!({"kind":reason["kind"],"text":text})
    });
    let work = agent.work.map(|work| {
        let (summary, cut) = clip(&work.text, subagent_budget("history_preview_chars"), &secrets);
        progress_truncated |= cut;
        json!({"item_id":work.item_id,"kind":work.kind,"run_id":work.run_id,"step":work.step,
               "seq":work.seq,"idx":work.idx,"rev":work.rev,"last_seq":work.last_seq,
               "occurred_at":work.occurred_at,"summary":summary,"truncated":cut})
    });
    // The identity is product-provided text: redact and bound it like every other
    // model-visible string. The three keys are fixed, so no other field can ride along.
    let model = agent.model.map(|model| {
        let mut field = |key: &str| {
            let Some(text) = model[key].as_str() else { return Value::Null };
            let (text, cut) = clip(text, subagent_budget("display_name_chars"), &secrets);
            progress_truncated |= cut;
            Value::String(text)
        };
        json!({"id":field("id"),"name":field("name"),"thinking_level":field("thinking_level")})
    });
    json!({"agent_id":agent.agent_id,"name":name,"label":label,"agent_name":agent_name,"parent_call_id":agent.parent_call_id,
        "state":agent.state,"current_run_id":agent.run_id,"run_id":agent.run_id,
        "model":model.unwrap_or(Value::Null),
        "last_title":(!title.is_empty()).then_some(title),"last_outcome":agent.outcome,"suspended":agent.suspended,
        "awaiting":agent.awaiting,"state_truncated":name_cut || title_cut,"stop_reason":reason,
        "latest_work":work,"progress_truncated":progress_truncated})
}

pub(super) fn credential_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase().replace(['_', '-'], "");
    ["apikey", "accesskey", "token", "password", "passwd", "secret", "authorization", "cookie", "privatekey"]
        .iter().any(|marker| key.contains(marker))
}

pub(super) fn collect_secrets(value: &Value, sensitive: bool, out: &mut Vec<Zeroizing<String>>, open: &impl Fn(&Value) -> Option<Zeroizing<String>>) {
    if value.get("$secret").is_some() {
        if let Some(text) = open(value).filter(|text| !text.is_empty()) { out.push(text); }
        return;
    }
    match value {
        Value::String(text) if sensitive && !text.is_empty() => out.push(Zeroizing::new(text.clone())),
        Value::Array(items) => items.iter().for_each(|item| collect_secrets(item, sensitive, out, open)),
        Value::Object(object) => object.iter().for_each(|(key, item)| collect_secrets(item, sensitive || credential_key(key), out, open)),
        _ => {}
    }
}

/// How much larger than the limit the slice of a text `clip` reads first is. A word that
/// triggers a credential pattern becomes the ten-character `[redacted]` from as few as
/// three characters, and every other character shows as itself, so four times the limit
/// holds more than a limit of output unless the text spends itself on lines that show
/// nothing (a PEM block, a credential assignment): those fall back to the whole text.
const CLIP_SLICE_GROWTH: usize = 4;

/// The slice `clip` reads first: the growth bound, one character that proves there is
/// more, and the longest configured secret, so a secret the edge cuts is seen whole.
fn clip_first_slice(raw: &str, limit: usize, secrets: &[&str]) -> usize {
    let mut length = limit.saturating_mul(CLIP_SLICE_GROWTH)
        .saturating_add(1)
        .saturating_add(secrets.iter().map(|secret| secret.len()).max().unwrap_or(0))
        .min(raw.len());
    // A slice always ends between characters; backing up only makes it smaller.
    while !raw.is_char_boundary(length) {
        length -= 1;
    }
    length
}

/// V-13 keeps a model body whole, so the credential replacement and the line scan must not
/// cost more for a longer body. They run on a slice bounded by what `limit` can show, and
/// the slice settles the answer when the whole text was read, or when the scan produced
/// more than `limit` characters — exactly when the whole-text scan cuts. The visible prefix
/// is then decided by lines the slice holds whole, so the result is the one the whole text
/// gives.
///
/// Exactly `limit` characters is not yet a cut: one more word anywhere after the slice
/// makes it one. The text after the slice is then read only to learn whether such a word
/// exists, which for an ordinary body is the very next line. That is not possible when the
/// slice ends inside a PEM block (the block's remaining lines are skipped, and only the
/// scan that entered the block knows that), or when the slice produced less than `limit`
/// and the missing characters may lie anywhere after it: those texts are scanned whole, at
/// the cost the whole-text scan always had and no more. They are the texts whose lines
/// mostly show nothing, never the long ordinary body.
fn clip(raw: &str, limit: usize, secrets: &[&str]) -> (String, bool) {
    let length = clip_first_slice(raw, limit, secrets);
    if length < raw.len() {
        // Lines are the unit of the line rules, so the slice is read up to the end of a line:
        // the first line end at or after the slice, so no line the slice reaches is dropped.
        let complete = match raw[length..].find('\n') {
            Some(offset) => &raw[..length + offset + 1],
            // The slice is inside the last line, and that line never ends. Nothing whole can
            // be read of it: the line rules look anywhere in the line, so settling it would
            // cost a scan of the whole line. The lines before it are whole and are read as
            // they are; the endless line itself is read as a bounded window.
            None => {
                let line = raw[..length].rfind('\n').map_or(0, |end| end + 1);
                let (text, produced, in_block) = clip_scan_lines(&raw[..line], limit, secrets);
                if produced > limit || in_block {
                    // The window is never read: these words already overflow the limit, or
                    // the endless line lies inside a PEM block and shows nothing.
                    #[cfg(test)]
                    clip_settled(produced, limit, in_block, true);
                    return (cut_text(&text, limit), true);
                }
                let window = clip_one_line(&raw[line..], limit, secrets);
                return (cut_text(&join_words(&text, &window), limit), true);
            }
        };
        let (text, produced, in_block) = clip_scan_lines(complete, limit, secrets);
        // Either way the whole text cuts: the visible prefix is these words, with the last
        // character replaced by the cut mark. (For `limit` 0 that is the mark alone.)
        if produced > limit
            || produced == limit && !in_block && clip_has_output(&raw[complete.len()..])
        {
            #[cfg(test)]
            clip_settled(produced, limit, in_block, true);
            return (cut_text(&text, limit), true);
        }
        #[cfg(test)]
        clip_settled(produced, limit, in_block, false);
    }
    clip_scanned(raw, limit, secrets)
}

/// A deliberate trade (C5 review, ruling A): the preview of a line that never ends is read
/// from a bounded window. What the window cannot reach does not enter the preview — a line
/// rule that is only hit past the window (a PEM marker, a credential flag far down the
/// line) does not turn the line into `[redacted]`, and content past the window is never
/// shown. The product contract is the `limit`-character preview with every secret inside the
/// window replaced, and both hold: no character outside the window is ever emitted, so there
/// is no leak surface either way. A line inside the bound is byte-for-byte what the
/// whole-text scan gives.
///
/// The window is `clip_first_slice`'s bound, backed up out of every secret (a secret cut in
/// two would show its halves as separate words) and then to the start of the word it lands
/// in, so every word the preview does show is whole and is judged by its whole-word rule.
/// Backing up rather than forward keeps the read bounded. Whatever is past the window is only
/// known to exist, which is enough to mark the preview cut. Returns the window's words joined,
/// not yet cut.
///
/// The bound may land inside a word, and such a word is common, not exotic: prose in a script
/// that does not separate words with spaces is one long word. Its visible part is shown when
/// it holds none of the markers a word rule is triggered by (see `WORD_RULE_TRIGGERS`): every
/// one of those rules protects what lies at or after its marker, so a part without the marker
/// cannot show it. A visible part that does hold a marker is replaced whole, because the rule
/// that marker starts may need the word's end to fire.
fn clip_one_line(raw: &str, limit: usize, secrets: &[&str]) -> String {
    // A blank head shows nothing, so it is not part of what the window must hold. It is skipped
    // first, but only up to the window's own budget: a line that opens with more blank space
    // than that has no word inside its window, and the preview is empty. The skip therefore
    // never reads more than the window itself would. A secret that itself begins with
    // whitespace forbids the skip: the skip would cut into it and the remainder would no
    // longer match the whole secret.
    let length = clip_first_slice(raw, limit, secrets);
    // Where the window starts in the line: at its first word, when that word begins inside
    // the budget, and otherwise at the line's start.
    let start = if secrets.iter().any(|secret| secret.starts_with(char::is_whitespace)) { 0 } else {
        raw.char_indices()
            .take_while(|(at, _)| *at < length)
            .find(|(_, c)| !c.is_whitespace())
            .map_or(0, |(at, _)| at)
    };
    // Test-only: the blank head passed over is what lies before the window, and is read no
    // farther than the budget above.
    #[cfg(test)]
    let blank_skipped = start;
    let raw = &raw[start..];
    let length = clip_first_slice(raw, limit, secrets);
    let mut end = length.min(raw.len());
    let longest = secrets.iter().map(|secret| secret.len()).max().unwrap_or(0);
    // Test-only: the farthest byte the window looks at — the bound, plus a secret's length so
    // a secret the bound cuts is seen whole.
    #[cfg(test)]
    let reach = length.saturating_add(longest).min(raw.len());
    loop {
        let mut window_end = (end + longest).min(raw.len());
        // A slice always ends between characters; backing up only makes it smaller.
        while !raw.is_char_boundary(window_end) { window_end -= 1; }
        let straddle = secrets.iter().filter_map(|secret| {
            raw[..window_end].match_indices(secret)
                .find_map(|(start, _)| (start < end && end < start + secret.len()).then_some(start))
        }).min();
        match straddle { Some(start) => end = start, None => break }
    }
    // Test-only: prove from the inside that the read stayed bounded whatever the line's size.
    #[cfg(test)]
    settle::window(reach, blank_skipped);
    if end >= raw.len() || raw[end..].starts_with(char::is_whitespace) || !raw[..end].ends_with(|c: char| !c.is_whitespace()) {
        // The bound lands on whitespace: every word before it is whole.
        return clip_scan_lines(&raw[..end], limit, secrets).0;
    }
    // The bound lands inside a word. `rfind` yields where the whitespace before it starts;
    // step past that character's whole UTF-8 length.
    let word_start = raw[..end].rfind(char::is_whitespace)
        .map_or(0, |start| start + raw[start..].chars().next().unwrap().len_utf8());
    let shown = &raw[word_start..end];
    let mut head = String::with_capacity(end + "[redacted]".len());
    head.push_str(&raw[..word_start]);
    head.push_str(if WORD_RULE_TRIGGERS.iter().any(|marker| shown.contains(marker)) { "[redacted]" } else { shown });
    clip_scan_lines(&head, limit, secrets).0
}

/// Every sequence a word rule of `clip_scan_lines` is triggered by. See `clip_one_line`.
const WORD_RULE_TRIGGERS: [&str; 10] = [
    "sk-", "ghp_", "github_pat_", "xoxb-", "xoxa-", "xoxp-", "xoxr-", "xoxs-", "eyJ", "http",
];

/// Two already-joined word runs as the whole-text scan would have joined them: one run, or
/// the two separated by one space when both have words.
fn join_words(head: &str, tail: &str) -> String {
    if head.is_empty() { return tail.to_owned(); }
    if tail.is_empty() { return head.to_owned(); }
    let mut joined = String::with_capacity(head.len() + 1 + tail.len());
    joined.push_str(head);
    joined.push(' ');
    joined.push_str(tail);
    joined
}

/// Test-only: which settle branch each bounded scan took, so the tests can prove they
/// reached every one of them instead of passing on the easiest alone.
#[cfg(test)]
mod settle {
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(super) struct Reached {
        /// Settled on the slice because it showed more than the limit.
        pub(super) over: AtomicUsize,
        /// Settled on the slice at exactly the limit because a word follows it.
        pub(super) equal: AtomicUsize,
        /// At exactly the limit inside a PEM block: only the whole text can settle it.
        pub(super) equal_in_block: AtomicUsize,
        /// At exactly the limit, settled on the slice because a word follows it.
        pub(super) equal_settled: AtomicUsize,
        /// Under the limit: only the whole text can settle it.
        pub(super) under: AtomicUsize,
        /// Readings that had to fall back to the whole text.
        pub(super) whole: AtomicUsize,
    }

    pub(super) static REACHED: Reached = Reached {
        over: AtomicUsize::new(0),
        equal: AtomicUsize::new(0),
        equal_in_block: AtomicUsize::new(0),
        equal_settled: AtomicUsize::new(0),
        under: AtomicUsize::new(0),
        whole: AtomicUsize::new(0),
    };

    pub(super) fn record(produced: usize, limit: usize, in_block: bool, settled: bool) {
        match produced.cmp(&limit) {
            std::cmp::Ordering::Greater => REACHED.over.fetch_add(1, Ordering::Relaxed),
            std::cmp::Ordering::Equal if in_block => REACHED.equal_in_block.fetch_add(1, Ordering::Relaxed),
            std::cmp::Ordering::Equal => REACHED.equal.fetch_add(1, Ordering::Relaxed),
            std::cmp::Ordering::Less => REACHED.under.fetch_add(1, Ordering::Relaxed),
        };
        if !settled {
            REACHED.whole.fetch_add(1, Ordering::Relaxed);
        } else if produced == limit && !in_block {
            REACHED.equal_settled.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `(over, equal, equal_in_block, equal_settled, under, whole)`.
    pub(super) fn counts() -> (usize, usize, usize, usize, usize, usize) {
        (
            REACHED.over.load(Ordering::Relaxed),
            REACHED.equal.load(Ordering::Relaxed),
            REACHED.equal_in_block.load(Ordering::Relaxed),
            REACHED.equal_settled.load(Ordering::Relaxed),
            REACHED.under.load(Ordering::Relaxed),
            REACHED.whole.load(Ordering::Relaxed),
        )
    }

    /// How much of an endless line the bounded window read. `WINDOW_READ`/`BLANK_SKIPPED` are
    /// the largest values over every call so far; `LAST` is the latest call on the calling
    /// thread, so a test reads back what its own `clip` read and not another test's.
    pub(super) static WINDOW_READ: AtomicUsize = AtomicUsize::new(0);
    pub(super) static BLANK_SKIPPED: AtomicUsize = AtomicUsize::new(0);
    pub(super) static WINDOWS: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static LAST: std::cell::Cell<(usize, usize, u64)> = const { std::cell::Cell::new((0, 0, 0)) };
        static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn window(read: usize, skipped: usize) {
        WINDOW_READ.fetch_max(read, Ordering::Relaxed);
        BLANK_SKIPPED.fetch_max(skipped, Ordering::Relaxed);
        WINDOWS.fetch_add(1, Ordering::Relaxed);
        LAST.with(|last| {
            let calls = CALLS.with(|calls| {
                calls.set(calls.get() + 1);
                calls.get()
            });
            last.set((read, skipped, calls));
        });
    }

    /// How many times the calling thread has read a line as a window.
    pub(super) fn window_calls() -> u64 { CALLS.with(|calls| calls.get()) }

    /// `(windows so far, largest read, largest blank head skipped)` over every call.
    pub(super) fn window_counts() -> (usize, usize, usize) {
        (
            WINDOWS.load(Ordering::Relaxed),
            WINDOW_READ.load(Ordering::Relaxed),
            BLANK_SKIPPED.load(Ordering::Relaxed),
        )
    }

    /// `(read, blank head skipped, calls so far on this thread)` of the latest call on it.
    pub(super) fn window_last() -> (usize, usize, u64) { LAST.with(|last| last.get()) }
}

#[cfg(test)]
use settle::record as clip_settled;

/// Whether scanning `text` would show at least one word, stopping at the first one. `text`
/// starts on a line boundary and outside any PEM block. The secrets do not matter here: the
/// replacement can only change what a line says, never whether it says anything.
fn clip_has_output(text: &str) -> bool {
    let mut private = false;
    for line in text.lines() {
        let lower = line.to_ascii_lowercase();
        if lower.contains("-----begin ") && lower.contains("private key-----") {
            return true;
        }
        if private {
            if lower.contains("-----end ") && lower.contains("private key-----") { private = false; }
            continue;
        }
        let assignment = line.split([':', '=']).next().is_some_and(credential_key);
        let flag = lower.split_whitespace().any(|word| word.strip_prefix("--").is_some_and(credential_key))
            || lower.split_whitespace().any(|word| word == "-u") && lower.contains(':');
        if assignment || flag {
            return true;
        }
        if line.split_whitespace().next().is_some() {
            return true;
        }
    }
    false
}

/// The scan over whole lines: the line and word rules as they were before V-13. Returns the
/// joined text before any cut, how many characters it shows, and whether the last line read
/// was inside a PEM block.
fn clip_scan_lines(slice: &str, limit: usize, secrets: &[&str]) -> (String, usize, bool) {
    let mut safe = Zeroizing::new(slice.to_owned());
    for &secret in secrets {
        if safe.contains(secret) { *safe = safe.replace(secret, "[redacted]"); }
    }
    let mut words = Vec::new();
    let mut private = false;
    for line in safe.lines() {
        let lower = line.to_ascii_lowercase();
        if lower.contains("-----begin ") && lower.contains("private key-----") {
            words.push("[redacted]");
            private = true;
        }
        if private {
            if lower.contains("-----end ") && lower.contains("private key-----") { private = false; }
            continue;
        }
        let assignment = line.split([':', '=']).next().is_some_and(credential_key);
        let flag = lower.split_whitespace().any(|word| word.strip_prefix("--").is_some_and(credential_key))
            || lower.split_whitespace().any(|word| word == "-u") && lower.contains(':');
        if assignment || flag {
            words.push("[redacted]");
            continue;
        }
        words.extend(line.split_whitespace().map(|word| {
            if ["sk-", "ghp_", "github_pat_", "xoxb-", "xoxa-", "xoxp-", "xoxr-", "xoxs-"].iter().any(|prefix| word.contains(prefix))
                || word.contains("eyJ") && word.bytes().filter(|&byte| byte == b'.').count() >= 2
                || (word.contains("http://") || word.contains("https://")) && word.contains(['@','?','#'])
            { "[redacted]" } else { word }
        }));
    }
    let text = words.join(" ");
    // The count is only compared with `limit`: one past it is the most anyone needs to know.
    let produced = text.chars().take(limit.saturating_add(2)).count();
    (text, produced, private)
}

/// A text known to be longer than `limit`: its first characters with the cut mark at the
/// limit, as before V-13.
fn cut_text(text: &str, limit: usize) -> String {
    text.chars().take(limit.saturating_sub(1)).chain(['…']).collect()
}

/// The scan of a whole text, the whole-text result.
fn clip_scanned(raw: &str, limit: usize, secrets: &[&str]) -> (String, bool) {
    let (text, produced, _) = clip_scan_lines(raw, limit, secrets);
    if produced > limit { (cut_text(&text, limit), true) } else { (text, false) }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use anywhere_engine_store::store::subagent_directory::DirectoryWork;

    use super::*;

    fn config(value: Value) -> EffectiveConfig {
        EffectiveConfig {
            source_seq: NonZeroU64::MIN,
            value: value.as_object().unwrap().clone().into(),
        }
    }

    fn page() -> DirectoryPage {
        DirectoryPage {
            upper: Some("c-one".into()),
            total: 1,
            agents: vec![DirectoryAgent {
                agent_id: "c-one".into(),
                parent_call_id: "first".into(),
                definition_name: "worker".into(),
                agent_name: None,
                state: "idle",
                run_id: Some("run-1".into()),
                title: Some("Completed".into()),
                outcome: Some("completed".into()),
                suspended: false,
                awaiting: vec![],
                stop_reason: None,
                work: Some(DirectoryWork {
                    item_id: "model:2".into(), kind: "model.call.content".into(),
                    run_id: "run-1".into(), step: Some(1), seq: 2, idx: 0, rev: 2,
                    last_seq: 2, occurred_at: 4100.0,
                    text: "Work on synthetic-parent-only-value finished".into(),
                }),
                model: None,
                redaction_sources: vec![],
            }],
        }
    }

    #[test]
    fn list_reads_parent_secrets_only_for_redacting_the_page() {
        let config = config(json!({
            "model":{"api_key":{"$secret":{"fixture":true}}},
            "subagents":[{"name":"worker","label":"Work by synthetic-parent-only-value"}],
        }));
        let ToolCompletion::Result(message) = finish(&config, &ToolCall::default(), "s", "p", page(), None, |value| {
            assert_eq!(value["$secret"]["fixture"], true);
            Some(Zeroizing::new("synthetic-parent-only-value".into()))
        }) else { panic!("directory result"); };
        let result: Value = serde_json::from_str(&message.content).unwrap();
        assert_eq!(result["agents"][0]["label"], "Work by [redacted]");
        assert_eq!(result["agents"][0]["latest_work"]["summary"], "Work on [redacted] finished");
        assert!(!message.content.contains("synthetic-parent-only-value"));
    }

    #[test]
    fn list_projects_only_the_three_model_identity_fields() {
        let config = config(json!({"subagents":[{"name":"worker","label":"Worker"}]}));
        let mut page = page();
        page.agents[0].model = Some(json!({
            "id": "model-1", "name": "Worker Model", "thinking_level": "high",
            "provider": "openai-responses", "api_key": "never-listed",
            "base_url": "https://model.invalid/v1",
        }));
        let ToolCompletion::Result(message) = finish(&config, &ToolCall::default(), "s", "p", page, None, |_| None)
        else { panic!("directory result"); };
        let result: Value = serde_json::from_str(&message.content).unwrap();
        assert_eq!(result["agents"][0]["model"], json!({"id":"model-1","name":"Worker Model","thinking_level":"high"}));
        assert!(!message.content.contains("never-listed"));
        assert!(!message.content.contains("model.invalid"));
    }

    #[test]
    fn exhausted_result_budget_preserves_the_retry_cursor() {
        let config = config(json!({"context":{"window":1000,"tool_result_limit":16}}));
        let call = ToolCall {
            arguments: [("cursor".into(), Arg::String("original-next-cursor".into()))].into(),
            ..ToolCall::default()
        };
        let ToolCompletion::Result(message) = finish(&config, &call, "s", "p", page(), None, |_| None)
        else { panic!("directory result"); };
        assert!(message.content.is_empty());
        let [reminder] = message.system_reminders.as_slice() else { panic!("one retry reminder"); };
        assert_eq!(reminder.kind, "subagent_read_budget");
        assert_eq!(reminder.payload["retry_arguments"], Arg::Object(call.arguments));
    }

    /// The text `clip` showed before V-13 removed the body cap, kept verbatim as the
    /// reference: the bounded scan must give the same answer as this whole-text scan.
    fn legacy_clip(raw: &str, limit: usize, secrets: &[&str]) -> (String, bool) {
        let mut safe = Zeroizing::new(raw.to_owned());
        for &secret in secrets {
            if safe.contains(secret) { *safe = safe.replace(secret, "[redacted]"); }
        }
        let mut words = Vec::new();
        let mut private = false;
        for line in safe.lines() {
            let lower = line.to_ascii_lowercase();
            if lower.contains("-----begin ") && lower.contains("private key-----") {
                words.push("[redacted]");
                private = true;
            }
            if private {
                if lower.contains("-----end ") && lower.contains("private key-----") { private = false; }
                continue;
            }
            let assignment = line.split([':', '=']).next().is_some_and(credential_key);
            let flag = lower.split_whitespace().any(|word| word.strip_prefix("--").is_some_and(credential_key))
                || lower.split_whitespace().any(|word| word == "-u") && lower.contains(':');
            if assignment || flag {
                words.push("[redacted]");
                continue;
            }
            words.extend(line.split_whitespace().map(|word| {
                if ["sk-", "ghp_", "github_pat_", "xoxb-", "xoxa-", "xoxp-", "xoxr-", "xoxs-"].iter().any(|prefix| word.contains(prefix))
                    || word.contains("eyJ") && word.bytes().filter(|&byte| byte == b'.').count() >= 2
                    || (word.contains("http://") || word.contains("https://")) && word.contains(['@','?','#'])
                { "[redacted]" } else { word }
            }));
        }
        let text = words.join(" ");
        if text.chars().count() > limit {
            (text.chars().take(limit.saturating_sub(1)).chain(['…']).collect(), true)
        } else { (text, false) }
    }

    const SECRETS: [&str; 3] = ["s3cr3t-value-0123456789", "hunter2", "Ωmega-key"];

    /// Whether `clip` reads `raw` as a bounded window: the first slice leaves part of the text
    /// unread and no line end follows it, so the last line never ends. Every other text is
    /// read whole, line by line, exactly as the whole-text scan does.
    fn clip_windowed(raw: &str, limit: usize, secrets: &[&str]) -> bool {
        let length = clip_first_slice(raw, limit, secrets);
        length < raw.len() && !raw[length..].contains('\n')
    }

    /// The contract of a windowed preview (ruling A, see `clip_one_line`). It is cut, it
    /// never passes the limit, every word it shows is the text's own and stands in order, and
    /// nothing a word rule protects is in it.
    fn assert_the_window(raw: &str, secrets: &[&str], shown: (&str, bool)) {
        let (text, cut) = shown;
        assert!(cut, "a window is cut: whatever is past it is not shown: {text:?}");
        // Everything the preview shows is the text's own, in the text's order, or a piece of
        // `[redacted]` standing for a word the rules replaced. The cut mark is not text, and
        // the last piece may be the cut-off front of a word or of `[redacted]`.
        let shown_text = text.strip_suffix('…').unwrap_or(text);
        // Drop the whole marker wherever it stands, and a cut-off front of it at the very end.
        let without_markers = shown_text.replace("[redacted]", " ");
        let without_markers = match without_markers.rfind('[') {
            Some(at) if "[redacted]".starts_with(&without_markers[at..]) => &without_markers[..at],
            _ => without_markers.as_str(),
        };
        let mut rest = raw;
        for word in without_markers.split_whitespace() {
            let found = rest.find(word).unwrap_or_else(|| {
                panic!("a shown word must be the text's own: {word:?} in {raw:?}")
            });
            rest = &rest[found + word.len()..];
        }
        // The unconfigured credentials the word rules protect never show.
        for hidden in ["sk-live-abcdef", "ghp_", "xoxb-123", "eyJhbGciOi.eyJzdWIi.sig", "u:p@h"] {
            assert!(!text.contains(hidden), "a credential word reached the preview: {text:?}");
        }
        for secret in secrets { assert!(!text.contains(secret), "{text:?}"); }
    }

    /// A deterministic pseudo-random stream, so a failure reproduces from its seed.
    struct Stream(u64);
    impl Stream {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, bound: usize) -> usize { (self.next() % bound as u64) as usize }
    }

    fn random_text(stream: &mut Stream, parts: usize) -> String {
        const PIECES: [&str; 22] = [
            "plain", "word", "sk-live-abcdef", "ghp_", "xoxb-123", "token=abc", "api_key: xyz",
            "--password", "-u", "https://u:p@h/x?y#z", "eyJhbGciOi.eyJzdWIi.sig", "-----BEGIN RSA PRIVATE KEY-----",
            "MIIabc", "-----END RSA PRIVATE KEY-----", "s3cr3t-value-0123456789", "hunter2",
            "Ωmega-key", "\n", "\n\n", "  ", "\t", "中文词",
        ];
        let mut text = String::new();
        for _ in 0..parts { text.push_str(PIECES[stream.below(PIECES.len())]); }
        text
    }

    // V-13: a model body has no cap, so the bounded scan replaces the whole-text scan.
    // It must be indistinguishable from that scan on every text, including the ones whose
    // output only exists past a long skipped block or a secret cut by the slice edge.
    // @proves BL-18
    #[test]
    fn clip_matches_the_whole_text_scan_on_constructed_and_random_texts() {
        let secrets: Vec<&str> = SECRETS.iter().copied().collect();
        let mut checked = 0;
        let mut windowed_count = 0;
        let mut per_limit = Vec::new();
        for limit in [0usize, 1, 2, 5, 10, 160, 240] {
            let mut cases: Vec<String> = vec![
                String::new(), " ".into(), "\n".into(), "a".into(), "…".into(),
                "sk-".into(), "-".into(), "中文".repeat(300),
                // A secret the first slice edge cuts, at every offset around the edge.
                format!("{}s3cr3t-value-0123456789 tail", "x".repeat(limit * 4 + 5)),
                format!("{}Ωmega-key", "y".repeat(limit * 4 + 7)),
                // A PEM block longer than the first slice, with text after it that shows.
                format!("head {} {} tail words here", "-----BEGIN PRIVATE KEY-----", "M".repeat(limit * 4 + 400)),
                // A PEM block that never ends, and one whose END line is cut by the edge.
                format!("head -----BEGIN PRIVATE KEY----- {}", "M".repeat(limit * 4 + 40)),
                format!("-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\nafter", "M".repeat(limit * 4 + 40)),
                // Long lines that produce nothing (credential assignments) then real words.
                format!("{} then plain words", "password = x\n".repeat(limit / 2 + 3)),
                // One enormous word far past the limit.
                format!("{}z", "w".repeat(limit * 4 + 900)),
                // No newline at all past the first slice.
                format!("{} sk-tail", "v v".repeat(limit * 3 + 50)),
            ];
            // The bounded scan can differ from the whole-text scan only where the slice
            // ends, so these texts are built to land exactly on each settle branch.
            let edge = clip_first_slice(&"x".repeat(1 << 20), limit, &secrets);
            // One line that shows exactly `shown` characters: a single word of that length.
            let showing = |shown: usize| "a".repeat(shown);
            let block = |middle: usize| {
                format!("-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----", "M".repeat(middle))
            };
            for extra in 0..24usize {
                for shown in [limit, limit.saturating_sub(1), limit + 1, limit / 2, limit + 2] {
                    let head = showing(shown);
                    // The text reaches exactly the slice edge, give or take, then goes on.
                    let filler = "f".repeat(edge.saturating_sub(head.len() + 2).saturating_sub(extra));
                    let pad = |tail: String| {
                        if filler.is_empty() { format!("{head}\n{tail}") }
                        else {
                            // A credential-assignment line shows one `[redacted]`; keep the
                            // produced count exact by accounting for it in `tail` cases only
                            // where the head alone is the measured part.
                            format!("{head}\n{filler}\n{tail}")
                        }
                    };
                    cases.push(pad("after".to_owned()));
                    cases.push(pad(String::new()));
                    cases.push(pad("\n\n".to_owned()));
                    cases.push(pad(block(extra * 3)));
                    cases.push(pad(format!("{} then", block(extra))));
                    cases.push(pad(format!("{} then", "M".repeat(edge + extra))));
                    // A secret straddling the slice edge, at every offset.
                    let secret = SECRETS[0];
                    let lead = edge.saturating_sub(secret.len()).saturating_add(extra);
                    cases.push(format!("{}{secret} then words", "s".repeat(lead)));
                    cases.push(format!("{}{secret}", "s".repeat(lead)));
                }
                // The edge inside a PEM block that never closes, and one that closes far past it.
                cases.push(format!("lead {} more", block(edge + extra)));
                cases.push(format!("lead -----BEGIN PRIVATE KEY----- {}", "M".repeat(edge + extra)));
                // One line only, with the edge past every word.
                cases.push(format!("{} end", "w ".repeat(edge / 2 + extra)));
            }
            let mut stream = Stream(0x9E37_79B9_7F4A_7C15 ^ limit as u64);
            for _ in 0..400 {
                let parts = stream.below(40) + 1;
                cases.push(random_text(&mut stream, parts));
            }
            for raw in &cases {
                let bounded = clip(raw, limit, &secrets);
                let whole = legacy_clip(raw, limit, &secrets);
                // A text the first slice holds whole, or one whose last line ends: the scan
                // reads it as before and must be indistinguishable from the whole-text scan.
                // A last line that never ends past the slice is read as a bounded window
                // (ruling A, see `clip_one_line`): what lies past the window is not shown and
                // a line rule hit only there does not reach the preview.
                let windowed = clip_windowed(raw, limit, &secrets);
                if windowed {
                    assert_the_window(raw, &secrets, (&bounded.0, bounded.1));
                } else {
                    assert_eq!(bounded, whole, "limit {limit}, text {raw:?}");
                }
                let (text, cut) = bounded;
                if cut {
                    assert!(text.chars().count() <= limit.max(1), "a cut text never passes the limit: {text:?}");
                    assert!(text.ends_with('…'), "a cut text ends with the cut mark: {text:?}");
                } else {
                    assert!(text.chars().count() <= limit, "an uncut text never passes the limit: {text:?}");
                }
                for secret in SECRETS { assert!(!text.contains(secret), "{text:?}"); }
                checked += 1;
                windowed_count += usize::from(windowed);
            }
            per_limit.push(cases.len());
        }
        // The cases must reach every way a bounded scan can settle, or the equality above
        // would only prove the easiest branch.
        let counts @ (over, equal, _equal_in_block, equal_settled, under, whole) = settle::counts();
        for (branch, reached) in [
            ("past the limit", over), ("exactly the limit", equal),
            ("under the limit", under), ("by falling back to the whole text", whole),
        ] {
            assert!(reached > 0, "no case reached {branch}: {counts:?}");
        }
        // Exactly the limit is settled on the slice by the one word after it, not by reading
        // the whole text: that is the rule a long ordinary body depends on when its slice
        // happens to fill the limit exactly.
        assert!(equal_settled > 0, "no case settled at exactly the limit on the slice: {counts:?}");
        // Every limit ran, and each one compared at least its four hundred random texts.
        assert_eq!(checked, per_limit.iter().sum::<usize>(), "every case was compared against the whole-text scan");
        assert_eq!(per_limit.len(), 7, "seven limits: {per_limit:?}");
        assert!(per_limit.iter().all(|count| *count > 400), "each limit compared its random texts: {per_limit:?}");
        // The window is not a dead branch: these constructed texts reach it. Without this the
        // window contract above would pass on a checkout that never read a line as a window.
        assert!(windowed_count > 0, "no case was read as a bounded window");
        // And no window ever read past the bound, whatever limit it was read at.
        let (_, read, _) = settle::window_counts();
        assert!(read <= 240 * CLIP_SLICE_GROWTH + 1 + "s3cr3t-value-0123456789".len() * 2,
            "a window read {read} bytes, past the largest bound (limit 240, plus the look-ahead)");
    }

    // The body V-13 allows is unbounded, and so is one line of it. A single line that never
    // ends — a minified document, a base64 blob, prose in a script without spaces — is read
    // as a bounded window, so a million characters cost what a kilobyte does. The answer is
    // still the 240-character cut, with no secret and no credential word in it, and what the
    // read touches does not grow with the line.
    // @proves BL-18
    #[test]
    fn a_million_character_single_line_is_cut_boundedly_without_leaking() {
        let secrets: Vec<&str> = SECRETS.iter().copied().collect();
        // Each shape is one line that never ends, past a million characters.
        let shapes: Vec<(&str, String)> = vec![
            ("words", format!("{}last words of a very long line", "next word plain ".repeat(70_000))),
            ("one word", "w".repeat(1_000_000)),
            ("prose without spaces", "中文".repeat(500_000)),
            ("words then a blank tail", format!("{}{}", "word ".repeat(60), " ".repeat(1_000_000))),
            ("a blank head then words", format!("{}{}", " ".repeat(1_000_000), "word ".repeat(200))),
            ("a blank head as long as the window, then words", format!("{}{}", " ".repeat(900), "word ".repeat(200_000))),
            ("a secret in every few words", "s3cr3t-value-0123456789 plain ".repeat(34_000)),
            ("a credential word at the far end", format!("{} sk-live-abcdef", "word ".repeat(200_000))),
        ];
        // The bound is `clip_first_slice`'s — the growth bound, one character that proves there
        // is more, and the longest secret — plus one more longest secret, for the look-ahead
        // that sees a secret the bound cuts whole.
        let longest = secrets.iter().map(|secret| secret.len()).max().unwrap_or(0);
        let bound = clip_first_slice(&"x".repeat(1 << 12), 240, &secrets).saturating_add(longest);
        for (name, raw) in &shapes {
            assert!(raw.len() >= 1_000_000, "{name}: the fixture is at least a million characters: {}", raw.len());
            assert!(!raw.contains('\n'), "{name}: one line");
            assert!(clip_windowed(raw, 240, &secrets), "{name}: the line is read as a window");
            let calls = settle::window_calls();
            let started = std::time::Instant::now();
            let (text, cut) = clip(raw, 240, &secrets);
            let elapsed = started.elapsed();
            assert_eq!(settle::window_calls(), calls + 1, "{name}: this line was read through the window");
            assert!(cut, "{name}: a window is cut");
            assert!(text.ends_with('…'), "{name}");
            assert_the_window(raw, &secrets, (&text, cut));
            // What the read touched for this line, measured from the inside: the window, plus
            // the blank head it skipped. This is the claim itself, and it depends on neither the
            // machine nor the build. A wall-clock bound alone lets a whole-text scan of a
            // million characters through (about 300 ms here in a debug build), so the clock at
            // the end is only the backstop.
            let (read, blank, _) = settle::window_last();
            assert!(read <= bound, "{name}: the window read {read} bytes, past the bound {bound}");
            assert!(blank <= bound, "{name}: the window skipped {blank} bytes of blank, past the bound {bound}");
            assert!(read + blank < raw.len() / 100,
                "{name}: the read touched {read} bytes and skipped {blank} of a {}-byte line", raw.len());
            if *name == "a blank head then words" {
                // The blank head is longer than the window's whole budget, so no word lies
                // inside the window: the preview is the cut mark alone, and nothing beyond the
                // budget is read to look for a word.
                assert_eq!(text.as_str(), "…", "{name}: the window holds no word");
            } else {
                assert_eq!(text.chars().count(), 240, "{name}: cut exactly at the limit");
            }
            assert!(elapsed.as_secs() < 1, "{name}: the bounded read took {elapsed:?}");
        }
    }

    // A secret may itself begin with whitespace (a pass phrase, a mis-padded token). The
    // window skips a blank head to reach the first word; were that skip made regardless, it
    // would cut into such a secret and leave its remainder standing as an ordinary word that
    // no longer matches the whole secret. The skip steps aside for those secrets. Without the
    // guard six of these seven lines show the secret's text in the clear.
    // @proves BL-18
    #[test]
    fn a_secret_that_begins_with_whitespace_is_never_shown_from_a_blank_head() {
        let secrets: Vec<&str> = vec![" the-pass-phrase", "\tpwd", "　key"];
        let blank = " ".repeat(1_000_000);
        let lines = [
            format!("{blank} the-pass-phrase tail"),
            format!("{blank} the-pass-phrase"),
            format!("{blank}\tpwd tail"),
            format!("{blank}　key tail"),
            format!("{} the-pass-phrase {}", "word ".repeat(5_000), "z".repeat(2_000_000)),
            format!(" the-pass-phrase {}", "z".repeat(2_000_000)),
            format!("{blank}  the-pass-phrase tail"),
        ];
        for line in &lines {
            assert!(!line.contains('\n') && clip_windowed(line, 240, &secrets), "one line, read as a window");
            let (text, cut) = clip(line, 240, &secrets);
            assert!(cut, "a window is cut: {text:?}");
            for secret in &secrets {
                assert!(!text.contains(secret), "the secret reached the preview: {text:?}");
                // What a skip would leave behind: the secret without its leading whitespace.
                let bare = secret.trim_start();
                assert!(!text.contains(bare), "the secret's remainder reached the preview: {text:?}");
            }
        }
    }

    // The body V-13 allows is unbounded, so the scan must not touch text the visible
    // prefix cannot need: over a million characters of model body cost one slice, and the
    // answer is still the 240-character cut with no secret in it.
    // @proves BL-18
    #[test]
    fn a_long_body_is_cut_at_the_limit_without_leaking_and_without_scanning_it_all() {
        let secrets: Vec<&str> = SECRETS.iter().copied().collect();
        // One ordinary line per secret, so every line yields words: the visible prefix is
        // filled by the first lines and the rest of the body is never needed.
        let long = format!(
            "first words here\n{}last words of a very long body",
            "next s3cr3t-value-0123456789 plain\n".repeat(40_000),
        );
        assert!(long.len() > 1_000_000, "the fixture is a body past the former cap: {}", long.len());
        let started = std::time::Instant::now();
        let (text, cut) = clip(&long, 240, &secrets);
        let elapsed = started.elapsed();
        let (whole_text, whole_cut) = legacy_clip(&long, 240, &secrets);
        assert_eq!((text.clone(), cut), (whole_text, whole_cut), "same as the whole-text scan");
        assert!(cut, "a long body is cut");
        assert_eq!(text.chars().count(), 240, "cut exactly at the limit");
        assert!(text.ends_with('…'));
        assert!(text.starts_with("first words here next [redacted] plain next [redacted] plain"), "{text}");
        for secret in SECRETS {
            assert!(!text.contains(secret), "no secret reaches the summary: {secret}");
        }
        // No configured secret: the scan is still bounded by the visible prefix. Only the
        // bounded scan is timed; the whole-text comparison after it is not part of it.
        let bare = std::time::Instant::now();
        let (text, cut) = clip(&long, 240, &[]);
        let bare = bare.elapsed();
        assert_eq!((text.clone(), cut), legacy_clip(&long, 240, &[]));
        assert!(cut && text.chars().count() == 240);
        assert!(bare.as_millis() < 100, "the scan without secrets took {bare:?}");
        // The slice the scan reads is bounded by the limit and the longest secret, not by the
        // body: well under a thousandth of it.
        let first = clip_first_slice(&long, 240, &secrets);
        assert_eq!(first, 240 * CLIP_SLICE_GROWTH + 1 + "s3cr3t-value-0123456789".len());
        assert!(first < long.len() / 1_000, "the first slice is {first} of {}", long.len());
        // The bounded scan is a slice of about a kilobyte. A wall-clock bound is only a
        // backstop against regressing to the whole body (about 300 ms in a debug build),
        // so it is set far above the slice and far below that.
        assert!(elapsed.as_millis() < 100, "the bounded scan took {elapsed:?}");
    }

    // @proves TL-19 TL-20
    #[test]
    fn list_uses_the_effective_window_and_its_share_of_the_batch() {
        let percentage = config(json!({"context":{"tool_result_limit":"1%"}}));
        assert_eq!(text_limit(&percentage, usize::MAX, None), 5_120);

        // The percentage is floored, then raised to a minimum of one token.
        // Two inputs, two branches: 50% of 3 floors to 1 (not rounded to 2);
        // 1% of 3 floors to 0 and the minimum lifts it back to 1. Either
        // assertion alone would let the other rule regress unnoticed.
        let floored = config(json!({"context":{"window":3,"tool_result_limit":"50%"}}));
        assert_eq!(text_limit(&floored, usize::MAX, None), 4);
        let lifted = config(json!({"context":{"window":3,"tool_result_limit":"1%"}}));
        assert_eq!(text_limit(&lifted, usize::MAX, None), 4);

        let batch = config(json!({"context":{"tool_result_batch_limit":1}}));
        assert_eq!(text_limit(&batch, usize::MAX, Some((0, 2))), 4);
        let ToolCompletion::Result(message) = finish(
            &batch, &ToolCall::default(), "s", "p", page(), Some((1, 2)), |_| None,
        ) else { panic!("directory result"); };
        assert!(message.content.is_empty());
        assert_eq!(message.system_reminders[0].kind, "subagent_read_budget");
    }
}
