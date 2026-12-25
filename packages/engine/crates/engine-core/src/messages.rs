//! Provider-independent messages (M-01, M-02) and model-context ordering (M-04).

use std::collections::{BTreeMap, HashMap};

/// Structured fields supplied by the producing port. The kernel does not interpret them.
pub type Fields = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Integer(i64),
    Unsigned(u64),
    Float(f64),
    String(String),
    Array(Vec<Value>),
    Object(Fields),
}

/// A committed reference to media on a Device (M-06). Encoded bytes are never a message field.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attachment {
    pub uri: Option<String>,
    pub device_id: String,
    pub path: String,
    pub mime_type: String,
    pub filename: String,
    pub size: u64,
    pub tokens_estimated: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    /// Protocol kind recorded by the model adapter for lossless replay.
    pub custom: bool,
    pub id: String,
    pub name: String,
    pub arguments: Fields,
    /// DC-04. A producing model port sets this from the active tool declaration.
    pub side_effect: bool,
    /// The tool definition says this call only decides an inbox wait and has no
    /// external effect. The runtime keeps the dispatch row until that decision
    /// commits (BL-12, BL-22). It is not a journal field and not a model parameter.
    pub inbox_wait_only: bool,
    /// Display-only title copied by the model port from the active tool declaration.
    /// It never enters any provider request, and a provider cannot set it.
    pub title: Option<String>,
    /// Malformed provider arguments remain a declared error, not executable arguments.
    pub argument_error: String,
}

impl Default for ToolCall {
    fn default() -> Self {
        Self {
            custom: false,
            id: String::new(),
            name: String::new(),
            arguments: Fields::new(),
            side_effect: true,
            inbox_wait_only: false,
            title: None,
            argument_error: String::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cached_tokens: u64,
    pub cache_creation_tokens: u64,
}

impl Default for Usage {
    fn default() -> Self {
        Self {
            prompt_tokens: Some(0),
            completion_tokens: Some(0),
            total_tokens: Some(0),
            cached_tokens: 0,
            cache_creation_tokens: 0,
        }
    }
}

impl Usage {
    pub(crate) fn combined(self, other: Self) -> Self {
        fn known_sum(left: Option<u64>, right: Option<u64>) -> Option<u64> {
            Some(left?.saturating_add(right?))
        }
        Self {
            prompt_tokens: known_sum(self.prompt_tokens, other.prompt_tokens),
            completion_tokens: known_sum(self.completion_tokens, other.completion_tokens),
            total_tokens: known_sum(self.total_tokens, other.total_tokens),
            cached_tokens: self.cached_tokens.saturating_add(other.cached_tokens),
            cache_creation_tokens: self
                .cache_creation_tokens
                .saturating_add(other.cache_creation_tokens),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Message {
    System(SystemMessage),
    User(UserMessage),
    SystemReminder(SystemReminder),
    SummaryInfo(SummaryInfo),
    Assistant(AssistantMessage),
    Tool(ToolMessage),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SystemMessage {
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub source: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum UserOrigin {
    #[default]
    User,
    Product,
    Api,
    Agent {
        agent_id: String,
        kind: AgentMessageKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentMessageKind {
    Round,
    Result,
    Followup,
    Notice,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct UserMessage {
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub origin: UserOrigin,
    pub attachments: Vec<Attachment>,
    /// M-11. Declared by the intake producer: this message entered context at a
    /// step boundary after the run had already started, rather than in the
    /// run-opening batch. Absent means the run-opening intake (or a legacy
    /// record without the flag). Consumers read the field; they never infer it
    /// from position, timing, or the message body.
    pub mid_run: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderSender {
    User,
    Parent,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SystemReminder {
    /// Set only by Runtime while assembling a model request.
    pub compaction_archive_directory: bool,
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub title: String,
    pub kind: String,
    pub payload: Fields,
    pub by: Option<ReminderSender>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SummaryInfo {
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub covered_until: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AssistantMessage {
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub tool_calls: Vec<ToolCall>,
    pub reasoning: String,
    pub usage: Option<Usage>,
    pub model: String,
    pub finished_reason: String,
    pub latency_ms: f64,
    pub ttft_ms: f64,
    pub throughput_tps: f64,
    pub reasoning_ms: f64,
    pub content_ms: f64,
    pub tool_ms: f64,
    pub system_reminders: Vec<SystemReminder>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolStatus {
    #[default]
    Completed,
    Failed,
    Denied,
    Interrupted,
    InvalidParams,
    Unknown,
}

impl ToolStatus {
    /// The message-level outcome declared by the producer (M-03).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Denied => "denied",
            Self::Interrupted => "interrupted",
            Self::InvalidParams => "invalid_params",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolMessage {
    pub content: String,
    pub timestamp: f64,
    pub metadata: Fields,
    pub tool_call_id: String,
    pub tool_name: String,
    pub is_error: bool,
    pub execution_time_ms: f64,
    pub duration_ms: Option<f64>,
    pub attachments: Vec<Attachment>,
    pub outcome: ToolStatus,
    pub system_reminders: Vec<SystemReminder>,
}

impl ToolMessage {
    pub fn new(call: &ToolCall, content: impl Into<String>, outcome: ToolStatus) -> Self {
        Self {
            content: content.into(),
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            is_error: outcome != ToolStatus::Completed,
            outcome,
            ..Self::default()
        }
    }
}

/// Model port common-layer projection. Sort only the contiguous tool group after
/// each declaring assistant message. Unknown IDs keep their relative order at the
/// end of that group. The caller retains the original completion-order context.
pub fn reorder_tool_results(context: &[Message]) -> Vec<&Message> {
    let mut projected: Vec<_> = context.iter().collect();
    let mut index = 0;
    while index < context.len() {
        let Message::Assistant(reply) = &context[index] else {
            index += 1;
            continue;
        };
        index += 1;
        if reply.tool_calls.is_empty() {
            continue;
        }
        let start = index;
        while matches!(context.get(index), Some(Message::Tool(_))) {
            index += 1;
        }
        if index <= start + 1 {
            continue;
        }
        let position: HashMap<_, _> = reply
            .tool_calls
            .iter()
            .enumerate()
            .map(|(index, call)| (call.id.as_str(), index))
            .collect();
        projected[start..index].sort_by_key(|message| {
            let Message::Tool(tool) = message else {
                unreachable!("tool segment")
            };
            position
                .get(tool.tool_call_id.as_str())
                .copied()
                .unwrap_or(usize::MAX)
        });
    }
    projected
}
