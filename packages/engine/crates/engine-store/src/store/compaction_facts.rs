use std::borrow::Cow;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::store::{
    LeaseToken, RunRowKind, RunVersion, StoreError,
    commit::PreparedRow,
    journal::{checked_fields, content_digest},
    valid_identifier,
};

use super::{
    CompactionHookAction, CompactionHookState, CompactionOperation, CompactionOutcome,
    CompactionResult, CompactionScope, CompactionState, CompactionTrigger, ReactiveCompaction,
    RunPurpose, projection::is_compaction_reminder,
};

pub(crate) const COMPACTION_KIND: &str = "context.compaction";

/// The declared manual intent in the `input.received` selected by the Store.
#[derive(Debug, PartialEq, Eq)]
pub enum CompactionInput {
    Explicit {
        request_id: String,
        instruction: Option<String>,
    },
}

impl CompactionInput {
    pub(crate) fn decode(content: &str, digest: &str, version: i64) -> Result<Self, StoreError> {
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum Input {
            Compact {
                // Omission is allowed, while an explicit value must be a string.
                #[serde(default, deserialize_with = "present_instruction")]
                instruction: Option<String>,
            },
        }

        fn present_instruction<'a, D: serde::Deserializer<'a>>(
            deserializer: D,
        ) -> Result<Option<String>, D::Error> {
            String::deserialize(deserializer).map(Some)
        }

        let fields = checked_fields(content, digest, version)?;
        let request_id = fields
            .get("request_id")
            .and_then(|value| serde_json::from_str(value.get()).ok())
            .filter(|id: &String| !id.trim().is_empty() && !id.contains('\0'));
        if let Some(input) = fields.get("input") {
            let Input::Compact { instruction } =
                serde_json::from_str(input.get()).map_err(|_| StoreError::InconsistentState)?;
            let request_id = request_id.ok_or(StoreError::InconsistentState)?;
            return Ok(Self::Explicit {
                request_id,
                instruction,
            });
        }
        Err(StoreError::InconsistentState)
    }
}

pub(crate) struct OwnedScope {
    pub(crate) product_id: String,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) lease: LeaseToken,
    pub(crate) expected: RunVersion,
    pub(crate) step: u64,
}

impl TryFrom<CompactionScope<'_>> for OwnedScope {
    type Error = StoreError;

    fn try_from(scope: CompactionScope<'_>) -> Result<Self, StoreError> {
        if ![
            scope.product_id,
            scope.session_id,
            scope.agent_id,
            scope.run_id,
        ]
        .into_iter()
        .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        if scope.expected.journal_seq == 0 {
            return Err(StoreError::RequestConflict);
        }
        Ok(Self {
            product_id: scope.product_id.to_owned(),
            session_id: scope.session_id.to_owned(),
            agent_id: scope.agent_id.to_owned(),
            run_id: scope.run_id.to_owned(),
            lease: scope.lease.clone(),
            expected: scope.expected,
            step: scope.step,
        })
    }
}

/// Internal lease metadata. Its producer fingerprint identifies who registered
/// the operation across a token replacement; the fingerprint is never authority.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Registration {
    pub(crate) run_id: String,
    pub(crate) step: u64,
    pub(crate) journal_seq: u64,
    pub(crate) producer_token: String,
    pub(crate) operation: CompactionOperation,
}

impl Registration {
    pub(crate) fn prepare(
        scope: &OwnedScope,
        operation: &CompactionOperation,
    ) -> Result<Self, StoreError> {
        validate_operation(
            operation,
            &scope.run_id,
            scope.step,
            scope.expected.journal_seq,
        )?;
        Ok(Self {
            run_id: scope.run_id.clone(),
            step: scope.step,
            journal_seq: scope.expected.journal_seq,
            producer_token: scope.lease.observation_owner(),
            operation: operation.clone(),
        })
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.step == other.step
            && self.journal_seq == other.journal_seq
            && self.producer_token == other.producer_token
            && self.operation == other.operation
    }

    pub(crate) fn encode(&self) -> Result<String, StoreError> {
        serde_json::to_string(self).map_err(|_| StoreError::InconsistentState)
    }

    pub(crate) fn decode(value: &str, high_water: u64) -> Result<Self, StoreError> {
        let row: Self = serde_json::from_str(value).map_err(|_| StoreError::InconsistentState)?;
        if !valid_identifier(&row.run_id)
            || row.producer_token.is_empty()
            || row.journal_seq == 0
            || row.journal_seq > high_water
        {
            return Err(StoreError::InconsistentState);
        }
        validate_operation(&row.operation, &row.run_id, row.step, row.journal_seq)
            .map_err(|_| StoreError::InconsistentState)?;
        Ok(row)
    }
}

fn validate_operation(
    operation: &CompactionOperation,
    run_id: &str,
    step: u64,
    high_water: u64,
) -> Result<(), StoreError> {
    let mut key = operation.operation_id.rsplitn(3, ':');
    let ordinal = key.next().and_then(canonical_integer);
    let operation_step = key.next().and_then(canonical_integer);
    if !ordinal.is_some_and(|ordinal| ordinal > 0)
        || operation_step != Some(step)
        || key.next() != Some(run_id)
        || match (operation.trigger, operation.intent_through) {
            (CompactionTrigger::Manual, Some(seq)) => seq == 0 || seq > high_water,
            (CompactionTrigger::Predictive | CompactionTrigger::Reactive, None) => false,
            _ => true,
        }
        || operation
            .hook_notes
            .iter()
            .any(|note| !valid_identifier(&note.id))
    {
        return Err(StoreError::RequestConflict);
    }
    Ok(())
}

fn canonical_integer(value: &str) -> Option<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|integer| integer.to_string() == value)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepBoundary {
    Between,
    OpenSettled,
    OpenUnsettled,
}

pub(crate) fn validate_start(
    state: CompactionState,
    run_id: &str,
    step: u64,
    boundary: StepBoundary,
    operation: &CompactionOperation,
) -> Result<(), StoreError> {
    if operation.operation_id != state.operation_id(run_id, step)? {
        return Err(StoreError::RequestConflict);
    }
    match operation.trigger {
        CompactionTrigger::Manual
            if operation.intent_through.is_some()
                && operation.intent_through == state.intent_through
                && boundary != StepBoundary::OpenUnsettled
                && (state.purpose == RunPurpose::Normal || (step == 0 && state.count == 0)) =>
        {
            Ok(())
        }
        CompactionTrigger::Predictive
            if boundary == StepBoundary::Between
                && state.purpose == RunPurpose::Normal
                && state.intent_through.is_none()
                && !matches!(state.reactive, ReactiveCompaction::Pending { .. }) =>
        {
            Ok(())
        }
        CompactionTrigger::Reactive
            if boundary == StepBoundary::Between
                && state.purpose == RunPurpose::Normal
                && state.reactive == (ReactiveCompaction::Pending { step }) =>
        {
            Ok(())
        }
        _ => Err(StoreError::RequestConflict),
    }
}

pub(crate) fn apply_outcome(
    mut state: CompactionState,
    operation: &CompactionOperation,
    step: u64,
    outcome: CompactionOutcome,
) -> Result<CompactionState, StoreError> {
    state.count = state
        .count
        .checked_add(1)
        .ok_or(StoreError::InconsistentState)?;
    if outcome == CompactionOutcome::Completed {
        state.context_used = None;
    }
    match operation.trigger {
        CompactionTrigger::Manual if operation.intent_through == state.intent_through => {
            state.intent_through = None;
        }
        CompactionTrigger::Reactive if state.reactive == (ReactiveCompaction::Pending { step }) => {
            state.reactive = ReactiveCompaction::Finished { step, outcome };
        }
        CompactionTrigger::Predictive => {}
        _ => return Err(StoreError::RequestConflict),
    }
    Ok(state)
}

/// R-05. This is the one explicitly classified nonterminal overflow batch.
/// Its producer seals the failed model call and failed step together.
pub(crate) fn reactive_checkpoint(
    rows: &[PreparedRow],
    previous: ReactiveCompaction,
) -> Result<bool, StoreError> {
    let [start, model, end] = rows else {
        return Ok(false);
    };
    if start.kind != RunRowKind::StepStarted
        || model.kind != RunRowKind::ModelCall
        || model.content["outcome"] != "failed"
        || model.content["failure_kind"] != "context_overflow"
        || end.kind != RunRowKind::StepEnded
        || end.content["outcome"] != "failed"
    {
        return Ok(false);
    }
    if previous != ReactiveCompaction::None {
        return Err(StoreError::RequestConflict);
    }
    Ok(true)
}

#[derive(Clone)]
pub(crate) struct CompactionFact {
    pub(crate) outcome: CompactionOutcome,
    pub(crate) intent_through: Option<u64>,
    pub(crate) source_key: String,
    pub(crate) content: Value,
    pub(crate) serialized: String,
    pub(crate) digest: String,
    pub(crate) applied: Vec<CompactionHookState>,
}

impl super::CompactionArchiveEntry {
    pub(crate) fn from_fact(content: &Value, occurred_at: f64) -> Option<Self> {
        let archive = content.get("archive")?;
        Some(Self {
            archive_name: archive["name"].as_str()?.to_owned(),
            archive_uri: archive["uri"].as_str()?.to_owned(),
            occurred_at,
        })
    }
}

impl CompactionFact {
    pub(crate) fn archive_entry(&self, occurred_at: f64) -> Option<super::CompactionArchiveEntry> {
        super::CompactionArchiveEntry::from_fact(&self.content, occurred_at)
    }

    /// `None` is reserved for the Stop transaction, which already replaced the lease.
    pub(crate) fn prepare(
        operation: &CompactionOperation,
        result: Option<&CompactionResult>,
    ) -> Result<Self, StoreError> {
        let outcome = match result {
            Some(CompactionResult::Completed { .. }) => CompactionOutcome::Completed,
            Some(CompactionResult::Failed { .. }) => CompactionOutcome::Failed,
            Some(CompactionResult::FitsReserve)
                if operation.trigger == CompactionTrigger::Manual
                    && operation.hook_notes.is_empty()
                    && operation.hook_applied.is_empty() =>
            {
                CompactionOutcome::Skipped
            }
            Some(CompactionResult::FitsReserve) => return Err(StoreError::RequestConflict),
            None => CompactionOutcome::Interrupted,
        };
        let mut content = json!({
            "outcome": outcome,
            "trigger": operation.trigger,
            "operation_id": operation.operation_id,
        });
        if let Some(intent) = operation.intent_through {
            content["intent_through"] = json!(intent);
        }
        if !operation.hook_notes.is_empty() {
            content["hook_notes"] = json!(operation.hook_notes);
        }
        let (model, usage) = match result {
            Some(CompactionResult::Completed {
                cut,
                summary,
                name,
                description,
                message,
                archive,
                model,
                usage,
            }) => {
                if cut.seq == 0
                    || summary.trim().is_empty()
                    || !super::valid_archive_name(name)
                    || !is_compaction_reminder(message)
                    || !valid_identifier(&archive.device_id)
                    || !absolute_archive_path(&archive.path)
                {
                    return Err(StoreError::RequestConflict);
                }
                content["cut"] = json!(cut);
                content["summary"] = json!(summary);
                content["message"] = message.clone();
                content["archive"] = json!(archive);
                let uri =
                    crate::resource_locator::device_file_uri(&archive.device_id, &archive.path)
                        .ok_or(StoreError::RequestConflict)?;
                content["archive"]["name"] = json!(name);
                if let Some(description) = description {
                    content["archive"]["description"] = json!(description);
                }
                content["archive"]["uri"] = json!(uri);
                (model, usage)
            }
            Some(CompactionResult::Failed {
                reason,
                model,
                usage,
            }) => {
                if reason.trim().is_empty() {
                    return Err(StoreError::RequestConflict);
                }
                content["reason"] = json!(reason);
                (model, usage)
            }
            Some(CompactionResult::FitsReserve) => {
                content["reason"] =
                    json!("Context fits within the reserve budget. Compaction was skipped.");
                (&None, &None)
            }
            None => (&None, &None),
        };
        if let Some(model) = model {
            if !valid_identifier(model) {
                return Err(StoreError::RequestConflict);
            }
            content["model"] = json!(model);
        }
        if let Some(usage) = usage {
            if !usage.is_object() {
                return Err(StoreError::RequestConflict);
            }
            content["usage"] = usage.clone();
        }
        Ok(Self::new(
            outcome,
            operation.intent_through,
            format!("compact:{}", operation.operation_id),
            content,
            if result.is_some() {
                operation.hook_applied.clone()
            } else {
                Vec::new()
            },
        ))
    }

    /// The receipt binds the outcome and the adopted updates as one batch.
    pub(crate) fn receipt_content(&self) -> Cow<'_, str> {
        if self.applied.is_empty() {
            return Cow::Borrowed(&self.serialized);
        }
        let mut value = json!([self.content, self.applied]);
        value.sort_all_objects();
        Cow::Owned(value.to_string())
    }

    pub(crate) fn hook_rows(
        &self,
        scope: &OwnedScope,
    ) -> Result<Vec<(PreparedRow, crate::store::ToolStateChange)>, StoreError> {
        let mut seen = std::collections::HashSet::new();
        self.applied
            .iter()
            .map(|answer| {
                if !seen.insert(&answer.hook_id) {
                    return Err(StoreError::RequestConflict);
                }
                let action = match &answer.action {
                    CompactionHookAction::Pass => "pass",
                    CompactionHookAction::Inject { .. } => "inject",
                };
                let mut content = json!({
                    "hook_event": "pre_compact", "hook_id": answer.hook_id,
                    "event_id": answer.event_id, "action": action,
                    "operation_id": self.content["operation_id"], "state": answer.state,
                });
                if let CompactionHookAction::Inject { text } = &answer.action {
                    content["text"] = json!(text);
                }
                let row = crate::store::RunCommitRow {
                    kind: RunRowKind::HookApplied,
                    source_key: format!("{}:applied:{}", self.source_key, answer.hook_id),
                    content: content.as_object().expect("declared object").clone(),
                };
                Ok((
                    PreparedRow::try_from(&row)?,
                    crate::store::hook_state_change(
                        &answer.hook_id,
                        &answer.state,
                        &scope.run_id,
                        scope.step,
                    )?,
                ))
            })
            .collect()
    }

    pub(crate) fn associate_input(&self, input: CompactionInput) -> Cow<'_, Self> {
        let CompactionInput::Explicit { request_id, .. } = input;
        let mut content = self.content.clone();
        content["request_id"] = json!(request_id);
        Cow::Owned(Self::new(
            self.outcome,
            self.intent_through,
            self.source_key.clone(),
            content,
            self.applied.clone(),
        ))
    }

    fn new(
        outcome: CompactionOutcome,
        intent_through: Option<u64>,
        source_key: String,
        mut content: Value,
        applied: Vec<CompactionHookState>,
    ) -> Self {
        content.sort_all_objects();
        let serialized = content.to_string();
        Self {
            outcome,
            intent_through,
            source_key,
            digest: content_digest(&serialized),
            serialized,
            content,
            applied,
        }
    }
}

fn absolute_archive_path(path: &str) -> bool {
    if !valid_identifier(path) {
        return false;
    }
    let bytes = path.as_bytes();
    let posix = path.starts_with('/');
    let drive = matches!(bytes, [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic());
    let unc = path.strip_prefix("\\\\").is_some_and(|suffix| {
        suffix
            .split(['\\', '/'])
            .take(2)
            .filter(|part| !part.is_empty())
            .count()
            == 2
    });
    (posix || drive || unc)
        && path.ends_with(".md")
        && path.rsplit(['/', '\\']).nth(1) == Some("compaction")
}
