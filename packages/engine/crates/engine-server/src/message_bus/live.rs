use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, atomic::{AtomicBool, AtomicU8, Ordering}},
};

use serde::{Deserialize, Serialize};

pub(crate) const MAX_LIVE_DOCUMENT_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_ITEMS: usize = 128;
const MAX_TOOL_OUTPUT_CHARS: usize = 65_536;
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
const TOOL_EVIDENCE_KEY_PREFIX: &str = "internal:model-tool-evidence:";

pub(crate) fn tool_evidence_key(run_id: &str, step: u64) -> String {
    format!("{TOOL_EVIDENCE_KEY_PREFIX}{run_id}:{step}")
}

fn is_tool_evidence_key(key: &str) -> bool {
    key.starts_with(TOOL_EVIDENCE_KEY_PREFIX)
}

/// The volatile revision is independent of the Store revision carried by docs.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct LiveSnapshot {
    pub(crate) rev: u64,
    pub(crate) items: BTreeMap<String, LiveItem>,
}

impl LiveSnapshot {
    pub(crate) fn model_identities(&self, run_id: &str, step: u64) -> Vec<LiveIdentity> {
        self.items.values()
            .filter(|item| item.run_id == run_id && item.step == step && item.is_model_progress())
            .map(LiveIdentity::from)
            .collect()
    }

    pub(crate) fn into_public(mut self) -> Self {
        self.items
            .retain(|key, item| !is_tool_evidence_key(key) && item.is_public());
        self
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct LiveEvent {
    pub(crate) rev: u64,
    #[serde(flatten)]
    pub(crate) operation: LiveOperation,
}

impl LiveEvent {
    pub(crate) fn into_public(mut self) -> Option<Self> {
        let visible = match &mut self.operation {
            LiveOperation::Put { item } => item.is_public(),
            LiveOperation::Append { key, .. } | LiveOperation::Patch { key, .. } => {
                !is_tool_evidence_key(key)
            }
            LiveOperation::Remove { keys } => {
                keys.retain(|key| !is_tool_evidence_key(key));
                !keys.is_empty()
            }
        };
        visible.then_some(self)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum LiveOperation {
    Put {
        item: LiveItem,
    },
    Append {
        key: String,
        field: AppendField,
        offset: u64,
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        stats: Option<LiveStats>,
    },
    Patch {
        key: String,
        set: LivePatch,
    },
    Remove {
        keys: Vec<String>,
    },
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AppendField {
    Text,
    Arguments,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LivePatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ended_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) remaining_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) percent: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) label: Option<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LiveStats {
    pub(crate) first_token_ms: Option<u64>,
    pub(crate) output_tokens: u64,
    pub(crate) tokens_per_s: Option<f64>,
    pub(crate) estimated: bool,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LiveItem {
    pub(crate) key: String,
    pub(crate) run_id: String,
    pub(crate) step: u64,
    pub(crate) started_at: f64,
    #[serde(flatten)]
    pub(crate) details: LiveKind,
}

impl LiveItem {
    pub(crate) fn is_model_progress(&self) -> bool {
        matches!(
            self.details,
            LiveKind::Text { .. }
                | LiveKind::Thinking { .. }
                | LiveKind::ToolCall { .. }
                | LiveKind::ModelAttempt { .. }
                | LiveKind::ModelToolEvidence { .. }
                | LiveKind::ModelRetryWait { .. }
        )
    }

    fn is_public(&self) -> bool {
        !matches!(self.details, LiveKind::ModelToolEvidence { .. })
            && !is_tool_evidence_key(&self.key)
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum LiveKind {
    Text {
        attempt: u64,
        text: String,
        stats: LiveStats,
    },
    Thinking {
        attempt: u64,
        text: String,
        stats: LiveStats,
        #[serde(skip_serializing_if = "Option::is_none")]
        ended_at: Option<f64>,
    },
    ToolCall {
        call_id: String,
        name: String,
        index: u64,
        arguments: String,
        /// TL-04 display title from the active declaration (SV-13). Absent when
        /// the declaration gave none; older entries without it still decode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },
    ToolOutput {
        call_id: String,
        text: String,
        dropped: u64,
    },
    ModelAttempt {
        attempt: u64,
    },
    /// A received tool fragment confirms partial model output for S-05.
    ModelToolEvidence {
        attempt: u64,
    },
    ModelRetryWait {
        attempt: u64,
        remaining_s: u64,
    },
    McpPrepare {
        name: String,
    },
    Compaction {
        label: String,
    },
    /// A foreground tool that can measure its own progress (SV-13). The tool
    /// computes the share; `percent` carries no unit and says nothing about
    /// what is measured. Never moves backwards: a lower value changes
    /// nothing. Retired when the call ends.
    ToolProgress {
        call_id: String,
        percent: u8,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
}

/// Internal writer identity. The provider checks it atomically with each mutation.
/// No serializable observation record carries it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LiveBinding {
    pub(crate) incarnation: String,
    pub(crate) version: String,
    pub(crate) owner: String,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LiveChallenge {
    /// This prepare created a new empty binding. The first writer must
    /// replace its version, invalidating this proof for all later writers.
    pub(crate) created_empty: bool,
    pub(crate) incarnation: String,
    pub(crate) version: String,
}

impl LiveBinding {
    pub(crate) fn matches(&self, challenge: &LiveChallenge) -> bool {
        self.incarnation == challenge.incarnation && self.version == challenge.version
    }

    pub(crate) fn challenge(&self) -> LiveChallenge {
        LiveChallenge {
            created_empty: false,
            incarnation: self.incarnation.clone(),
            version: self.version.clone(),
        }
    }
}

pub(crate) struct LiveMutation {
    pub(crate) binding: LiveBinding,
    pub(crate) run_id: String,
    pub(crate) step: Option<u64>,
    pub(crate) operation: LiveChange,
}

/// One source can authorize at most one commit. Finishing first closes the permit.
/// A commit admitted first stays in the writer's serialized lane until retirement.
pub(crate) struct McpPutPermit {
    state: AtomicU8,
    muted: Arc<AtomicBool>,
    stopping: tokio::sync::watch::Receiver<bool>,
}

impl McpPutPermit {
    const ADMITTED: u8 = 1;
    const FINISHED: u8 = 2;

    pub(crate) fn new(muted: Arc<AtomicBool>, stopping: tokio::sync::watch::Receiver<bool>) -> Self {
        Self { state: AtomicU8::new(0), muted, stopping }
    }

    pub(crate) fn finish(&self) {
        self.state.fetch_or(Self::FINISHED, Ordering::AcqRel);
    }

    pub(crate) fn try_admit(&self) -> bool {
        let stopping = self.stopping.borrow();
        !*stopping && !self.muted.load(Ordering::Acquire)
            && self.state.compare_exchange(0, Self::ADMITTED, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    pub(crate) fn admitted(&self) -> bool {
        self.state.load(Ordering::Acquire) & Self::ADMITTED != 0
    }
}

pub(crate) enum LiveChange {
    Apply(LiveOperation),
    McpPut { item: LiveItem, permit: Arc<McpPutPermit> },
    RetireRun {
        run_id: String,
    },
    /// Compare the captured item identity before removal, including when a key is reused.
    RetireItems {
        identities: Vec<LiveIdentity>,
    },
}

#[derive(PartialEq)]
pub(crate) struct LiveIdentity {
    pub(crate) key: String,
    pub(crate) run_id: String,
    pub(crate) step: u64,
    pub(crate) kind: &'static str,
    pub(crate) started_at: f64,
    pub(crate) attempt: Option<u64>,
    pub(crate) call_id: Option<String>,
}

impl From<&LiveItem> for LiveIdentity {
    fn from(item: &LiveItem) -> Self {
        let (kind, attempt, call_id) = match &item.details {
            LiveKind::Text { attempt, .. } => ("text", Some(*attempt), None),
            LiveKind::Thinking { attempt, .. } => ("thinking", Some(*attempt), None),
            LiveKind::ToolCall { call_id, .. } => ("tool_call", None, Some(call_id.clone())),
            LiveKind::ToolOutput { call_id, .. } => ("tool_output", None, Some(call_id.clone())),
            LiveKind::ModelAttempt { attempt } => ("model_attempt", Some(*attempt), None),
            LiveKind::ModelToolEvidence { attempt } => {
                ("model_tool_evidence", Some(*attempt), None)
            }
            LiveKind::ModelRetryWait { attempt, .. } => ("model_retry_wait", Some(*attempt), None),
            LiveKind::McpPrepare { .. } => ("mcp_prepare", None, None),
            LiveKind::Compaction { .. } => ("compaction", None, None),
            LiveKind::ToolProgress { call_id, .. } => {
                ("tool_progress", None, Some(call_id.clone()))
            }
        };
        Self {
            key: item.key.clone(),
            run_id: item.run_id.clone(),
            step: item.step,
            kind,
            started_at: item.started_at,
            attempt,
            call_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LiveError {
    StaleBinding,
    Invalid,
    AtCapacity,
}

/// A validated transition owns only the changed items. Neither a failed budget
/// check nor a denied publication can modify the existing document.
pub(crate) struct PreparedLive {
    pub(crate) event: LiveEvent,
    pub(crate) event_bytes: usize,
    pub(crate) item_bytes: usize,
    pub(crate) item_count: usize,
    pub(crate) items: BTreeMap<String, LiveItem>,
    pub(crate) removed: Vec<String>,
}

impl PreparedLive {
    pub(crate) fn commit(self, snapshot: &mut LiveSnapshot) -> LiveEvent {
        for key in self.removed {
            snapshot.items.remove(&key);
        }
        snapshot.items.extend(self.items);
        snapshot.rev = self.event.rev;
        self.event
    }
}

/// `items` may contain only the addressed item for Put/Append/Patch. Document
/// totals always describe the entire document, including the untouched items.
pub(crate) fn prepare(
    items: &BTreeMap<String, LiveItem>,
    rev: u64,
    item_count: usize,
    item_bytes: usize,
    current: &LiveBinding,
    mutation: LiveMutation,
) -> Result<Option<PreparedLive>, LiveError> {
    if current != &mutation.binding || current.owner.is_empty() {
        return Err(LiveError::StaleBinding);
    }
    if mutation.run_id.is_empty() || mutation.step.is_some_and(|step| step > MAX_SAFE_INTEGER) {
        return Err(LiveError::Invalid);
    }
    let scope = |item: &LiveItem| {
        item.run_id == mutation.run_id && mutation.step.is_none_or(|step| step == item.step)
    };
    let operation = match mutation.operation {
        LiveChange::Apply(operation) if mutation.step.is_some() => operation,
        LiveChange::McpPut { item, .. }
            if mutation.step.is_some() && matches!(item.details, LiveKind::McpPrepare { .. }) =>
        {
            LiveOperation::Put { item }
        }
        LiveChange::RetireRun { run_id } if mutation.step.is_none() && run_id == mutation.run_id => {
            LiveOperation::Remove { keys: items.values().filter(|item| scope(item))
                .map(|item| item.key.clone()).collect() }
        }
        LiveChange::RetireItems { identities } => {
            if identities.len() > MAX_ITEMS {
                return Err(LiveError::AtCapacity);
            }
            LiveOperation::Remove { keys: identities.iter().filter_map(|identity| {
                items.get(&identity.key)
                    .filter(|item| scope(item) && LiveIdentity::from(*item) == *identity)
                    .map(|item| item.key.clone())
            }).collect() }
        }
        _ => return Err(LiveError::Invalid),
    };
    let mut changed = BTreeMap::new();
    let operation = if let LiveOperation::Remove { mut keys } = operation {
        if keys.len() > MAX_ITEMS {
            return Err(LiveError::AtCapacity);
        }
        let mut unique = std::collections::BTreeSet::new();
        let mut invalid = false;
        keys.retain(|key| {
            items.get(key).is_some_and(|item| {
                invalid |= !scope(item);
                unique.insert(key.clone())
            })
        });
        if invalid {
            return Err(LiveError::Invalid);
        }
        if keys.is_empty() {
            return Ok(None);
        }
        LiveOperation::Remove { keys }
    } else {
        let key = match &operation {
            LiveOperation::Put { item } => &item.key,
            LiveOperation::Append { key, .. } | LiveOperation::Patch { key, .. } => key,
            LiveOperation::Remove { .. } => unreachable!(),
        };
        if let Some(item) = items.get(key) {
            changed.insert(key.clone(), item.clone());
        }
        let Some(operation) = apply_operation(&mut changed, scope, operation)? else {
            return Ok(None);
        };
        operation
    };
    let removed = match &operation {
        LiveOperation::Remove { keys } => keys.clone(),
        _ => Vec::new(),
    };
    let mut item_bytes = item_bytes;
    let mut item_count = item_count;
    for key in removed.iter().chain(changed.keys()) {
        if let Some(item) = items.get(key) {
            item_bytes = item_bytes.checked_sub(entry_bytes(item)?).ok_or(LiveError::Invalid)?;
            item_count = item_count.checked_sub(1).ok_or(LiveError::Invalid)?;
        }
    }
    for item in changed.values() {
        item_bytes += entry_bytes(item)?;
        item_count += 1;
    }
    let rev = next_revision(rev)?;
    if item_count > MAX_ITEMS || document_bytes(rev, item_count, item_bytes) > MAX_LIVE_DOCUMENT_BYTES {
        return Err(LiveError::AtCapacity);
    }
    let event = LiveEvent { rev, operation };
    let event_bytes = encoded_size(&event)?;
    Ok(Some(PreparedLive { event, event_bytes, item_count, item_bytes, items: changed, removed }))
}

pub(crate) fn entry_bytes(item: &LiveItem) -> Result<usize, LiveError> {
    let entries = encoded_size(&(&item.key, item))?;
    Ok(entries - 2) // The tuple has two brackets; the comma stands in for the colon.
}

pub(crate) fn document_bytes(rev: u64, item_count: usize, item_bytes: usize) -> usize {
    // {"rev":0,"items":{}} plus encoded map entries and their delimiters.
    19 + (rev.checked_ilog10().unwrap_or(0) as usize + 1) + item_bytes + item_count.saturating_sub(1)
}

/// Exercise the same transition against complete documents in unit tests.
#[cfg(test)]
fn apply(
    snapshot: &mut LiveSnapshot,
    current: &LiveBinding,
    mutation: LiveMutation,
) -> Result<Option<LiveEvent>, LiveError> {
    let bytes = snapshot.items.values().try_fold(0, |sum, item| Ok(sum + entry_bytes(item)?))?;
    Ok(prepare(&snapshot.items, snapshot.rev, snapshot.items.len(), bytes, current, mutation)?
        .map(|prepared| prepared.commit(snapshot)))
}

/// A successful binding replacement removes prior progress while preserving the live revision.
pub(crate) fn reset(snapshot: &mut LiveSnapshot) -> Result<Option<LiveEvent>, LiveError> {
    if snapshot.items.is_empty() {
        return Ok(None);
    }
    let rev = next_revision(snapshot.rev)?;
    let keys = std::mem::take(&mut snapshot.items).into_keys().collect();
    snapshot.rev = rev;
    Ok(Some(LiveEvent {
        rev,
        operation: LiveOperation::Remove { keys },
    }))
}

fn next_revision(rev: u64) -> Result<u64, LiveError> {
    if rev >= MAX_SAFE_INTEGER {
        return Err(LiveError::AtCapacity);
    }
    Ok(rev + 1)
}

pub(crate) fn apply_operation(
    items: &mut BTreeMap<String, LiveItem>,
    scope: impl Fn(&LiveItem) -> bool,
    operation: LiveOperation,
) -> Result<Option<LiveOperation>, LiveError> {
    match operation {
        LiveOperation::Put { mut item } => {
            let internal = matches!(item.details, LiveKind::ModelToolEvidence { .. });
            if !scope(&item)
                || item.key.is_empty()
                || item.key.len() > 512
                || !item.started_at.is_finite()
                || (internal && item.key != tool_evidence_key(&item.run_id, item.step))
                || (is_tool_evidence_key(&item.key) != internal)
            {
                return Err(LiveError::Invalid);
            }
            if let Some(prior) = items.get(&item.key) {
                if !scope(prior) {
                    return Err(LiveError::Invalid);
                }
            }
            if let LiveKind::ToolOutput { text, dropped, .. } = &mut item.details {
                trim_tool_output(text, dropped)?;
            }
            if items.get(&item.key) == Some(&item) {
                return Ok(None);
            }
            items.insert(item.key.clone(), item.clone());
            Ok(Some(LiveOperation::Put { item }))
        }
        LiveOperation::Append {
            key,
            field,
            offset,
            text,
            stats,
        } => {
            let item = items
                .get_mut(&key)
                .filter(|item| scope(item))
                .ok_or(LiveError::Invalid)?;
            let changed = append(item, field, offset, &text, &stats)?;
            Ok(changed.then_some(LiveOperation::Append {
                key,
                field,
                offset,
                text,
                stats,
            }))
        }
        LiveOperation::Patch { key, set } => {
            let Some(item) = items.get_mut(&key) else {
                // A missing entry has no `kind` to read: this transition routes
                // a patch by its field set and never parses the key. So the
                // forgiveness for an absent `tool_progress` entry is spelled by
                // fields, not by kind. `percent` and `label` are the progress
                // entry's scalars, and a progress patch is the one patch a
                // producer may send after its entry is already gone: a tool
                // moves into `Progress` with its first report, so every later
                // share is a patch, while the first `put` may be retired with
                // its step or closed with its call first. Such a patch has
                // nothing to change and is not a failed publication — an
                // invalid one silences the Run's writer for the rest of the run
                // (SV-13). The spread of this branch is exact: it can only
                // swallow a patch to a key that is NOT there, and `{label}`
                // alone reaches no other kind (only the progress branch
                // consumes it), so no present-but-misaddressed write is ever
                // hidden — see the fence test in `live/tests.rs`. Any other
                // field (`ended_at`, `remaining_s`) belongs to a producer that
                // owns its entry, so its absence stays a protocol fault.
                // Today `RunLive::progress()` gives a progress `put` and its
                // patches the same guard, so a dropped `put` drops the patches
                // too and this branch is defensive; it is what keeps a future
                // guard change from muting a whole run.
                return match (set.ended_at, set.remaining_s) {
                    (None, None) => Ok(None),
                    _ => Err(LiveError::Invalid),
                };
            };
            // An entry outside this mutation's step is not this producer's to
            // change; that is a fault, not a missing entry.
            if !scope(item) {
                return Err(LiveError::Invalid);
            }
            let changed = match (&mut item.details, set.ended_at, set.remaining_s) {
                (LiveKind::Thinking { ended_at, .. }, Some(end), None) if end.is_finite() => {
                    ended_at.replace(end) != Some(end)
                }
                (LiveKind::ModelRetryWait { remaining_s, .. }, None, Some(remaining))
                    if remaining <= MAX_SAFE_INTEGER =>
                {
                    std::mem::replace(remaining_s, remaining) != remaining
                }
                (
                    LiveKind::ToolProgress {
                        percent: current,
                        label: current_label,
                        ..
                    },
                    None,
                    None,
                ) => {
                    let mut changed = false;
                    if let Some(next) = set.percent {
                        // Progress never moves backwards: a lower or equal
                        // share leaves the entry alone (SV-13).
                        if next > *current {
                            *current = next;
                            changed = true;
                        }
                    }
                    if let Some(next) = set.label.as_deref() {
                        changed |= current_label.as_deref() != Some(next);
                        *current_label = Some(next.to_owned());
                    }
                    changed
                }
                _ => return Err(LiveError::Invalid),
            };
            Ok(changed.then_some(LiveOperation::Patch { key, set }))
        }
        LiveOperation::Remove { keys } => {
            if keys.len() > MAX_ITEMS {
                return Err(LiveError::AtCapacity);
            }
            if keys
                .iter()
                .any(|key| items.get(key).is_some_and(|item| !scope(item)))
            {
                return Err(LiveError::Invalid);
            }
            Ok(remove(items, keys))
        }
    }
}

fn remove(items: &mut BTreeMap<String, LiveItem>, mut keys: Vec<String>) -> Option<LiveOperation> {
    keys.retain(|key| items.remove(key).is_some());
    (!keys.is_empty()).then_some(LiveOperation::Remove { keys })
}

fn append(
    item: &mut LiveItem,
    field: AppendField,
    offset: u64,
    text: &str,
    stats: &Option<LiveStats>,
) -> Result<bool, LiveError> {
    if text.len() > MAX_LIVE_DOCUMENT_BYTES || offset > MAX_SAFE_INTEGER {
        return Err(LiveError::AtCapacity);
    }
    let (value, dropped, current_stats) = match (&mut item.details, field) {
        (
            LiveKind::Text { text, stats, .. } | LiveKind::Thinking { text, stats, .. },
            AppendField::Text,
        ) => (text, None, Some(stats)),
        (LiveKind::ToolCall { arguments, .. }, AppendField::Arguments) => (arguments, None, None),
        (LiveKind::ToolOutput { text, dropped, .. }, AppendField::Text) => {
            (text, Some(dropped), None)
        }
        _ => return Err(LiveError::Invalid),
    };
    let discarded = dropped.as_ref().map_or(0, |dropped| **dropped);
    if discarded.checked_add(value.chars().count() as u64) != Some(offset) {
        return Err(LiveError::Invalid);
    }
    let mut changed = !text.is_empty();
    if let Some(stats) = stats {
        let current_stats = current_stats.ok_or(LiveError::Invalid)?;
        changed |= *current_stats != *stats;
        *current_stats = stats.clone();
    }
    value.push_str(text);
    if let Some(dropped) = dropped {
        trim_tool_output(value, dropped)?;
    }
    Ok(changed)
}

fn trim_tool_output(text: &mut String, dropped: &mut u64) -> Result<(), LiveError> {
    let discard = text.chars().count().saturating_sub(MAX_TOOL_OUTPUT_CHARS);
    if discard != 0 {
        let boundary = text
            .char_indices()
            .nth(discard)
            .expect("kept tool output")
            .0;
        text.drain(..boundary);
    }
    *dropped = dropped
        .checked_add(discard as u64)
        .filter(|value| *value <= MAX_SAFE_INTEGER)
        .ok_or(LiveError::AtCapacity)?;
    Ok(())
}

pub(crate) fn encoded_size(value: &impl Serialize) -> Result<usize, LiveError> {
    struct Count(usize);
    impl io::Write for Count {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            self.0 += input.len();
            if self.0 > MAX_LIVE_DOCUMENT_BYTES {
                return Err(io::Error::other("live state exceeds its budget"));
            }
            Ok(input.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_err(|error| {
        if error.is_io() {
            LiveError::AtCapacity
        } else {
            LiveError::Invalid
        }
    })?;
    Ok(count.0)
}

#[cfg(test)]
mod tests;
