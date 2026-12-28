//! Durable history changes shared by the Store providers (RW-01..12, F-01..08).

use std::{collections::HashMap, fmt, future::Future};

use serde::{Deserialize, Serialize, ser::SerializeStruct};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    ProductSource, StoreError,
    admission::VerifiedProduct,
    archive::ArchiveFact,
    journal::{JOURNAL_FORMAT_VERSION, checked_fields, content_digest},
    valid_identifier,
};

#[derive(Clone, Copy)]
pub struct SessionRewind<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub request_id: &'a str,
    pub checkpoint_id: &'a str,
}

#[derive(Clone, Copy)]
pub struct SessionFork<'a> {
    pub product: ProductSource<'a>,
    pub source_session_id: &'a str,
    pub request_id: &'a str,
    pub checkpoint_id: &'a str,
}

pub(crate) struct SessionForkRequest {
    pub(crate) product: VerifiedProduct,
    pub(crate) source_session_id: String,
    pub(crate) request_id: String,
    pub(crate) checkpoint_id: String,
    pub(crate) through: i64,
}

impl TryFrom<SessionFork<'_>> for SessionForkRequest {
    type Error = RewindForkError;

    fn try_from(request: SessionFork<'_>) -> Result<Self, Self::Error> {
        validate_request(
            request.source_session_id,
            request.checkpoint_id,
            request.request_id,
        )?;
        let through = request
            .checkpoint_id
            .strip_prefix("cp-")
            .and_then(|seq| seq.parse::<i64>().ok())
            .filter(|seq| *seq > 0 && checkpoint_id(*seq as u64) == request.checkpoint_id)
            .ok_or(RewindForkError::NotABoundary)?;
        Ok(Self {
            product: verified_product(request.product)?,
            source_session_id: request.source_session_id.to_owned(),
            request_id: request.request_id.to_owned(),
            checkpoint_id: request.checkpoint_id.to_owned(),
            through,
        })
    }
}

impl SessionForkRequest {
    pub(crate) fn marker(
        &self,
        session: &str,
        agent: &str,
        seq: i64,
        now: f64,
        inherited: Vec<InheritedSubagent>,
    ) -> ArchiveFact {
        marker(
            session,
            agent,
            seq,
            "session.forked",
            &session_fork_source_key(session),
            now,
            json!({
                "source_session_id": self.source_session_id,
                "checkpoint_id": self.checkpoint_id,
                "copied_through_seq": self.through,
                "request_id": self.request_id,
                "inherited_subagents": inherited,
                "source_principal": self.product.provenance(),
                "message": {
                    "role": "system-reminder",
                    "kind": "agent_fork",
                    "title": "Forked Session Boundary",
                    "content": FORK_REMINDER,
                    "timestamp": now,
                    "metadata": {},
                    "payload": {
                        "source_session_id": self.source_session_id,
                        "copied_through_seq": self.through,
                        "session_id": session,
                        "agent_id": agent,
                    },
                },
            }),
        )
    }

    pub(crate) fn replay(&self, fact: &ArchiveFact) -> Result<ForkOutcome, StoreError> {
        let content = verified_content(fact)?;
        if fact.kind != "session.forked"
            || fact.source_key.as_deref() != Some(&session_fork_source_key(&fact.session_id))
            || content["request_id"].as_str() != Some(self.request_id.as_str())
        {
            return Err(StoreError::InconsistentState);
        }
        if content["source_session_id"].as_str() != Some(self.source_session_id.as_str())
            || content["checkpoint_id"].as_str() != Some(self.checkpoint_id.as_str())
        {
            return Err(StoreError::RequestConflict);
        }
        if content["copied_through_seq"].as_i64() != Some(self.through)
            || self.through.checked_add(1) != Some(fact.seq)
        {
            return Err(StoreError::InconsistentState);
        }
        Ok(ForkOutcome::AlreadyExists {
            session_id: fact.session_id.clone(),
            agent_id: fact.agent_id.clone(),
        })
    }
}

pub(crate) fn checkpoint_id(seq: u64) -> String {
    format!("cp-{seq}")
}

pub(crate) fn is_rewind_marker(kind: &str) -> bool {
    kind == "session.rewound"
}

pub(crate) fn session_fork_source_key(session: &str) -> String {
    format!("session-fork:{session}")
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RewindReceipt {
    pub request_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub to_seq: u64,
    pub seq: u64,
}

impl Serialize for RewindReceipt {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut record = serializer.serialize_struct("RewindReceipt", 7)?;
        record.serialize_field("kind", "rewind")?;
        record.serialize_field("outcome", "completed")?;
        record.serialize_field("request_id", &self.request_id)?;
        record.serialize_field("session_id", &self.session_id)?;
        record.serialize_field("agent_id", &self.agent_id)?;
        record.serialize_field("to_seq", &self.to_seq)?;
        record.serialize_field("seq", &self.seq)?;
        record.end()
    }
}

/// A rebuilt timeline supersedes every previously observed entry at this scope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimelineReset {
    pub revision: i64,
}

/// Returned after a new rewind and its replacement timeline commit together.
#[derive(Debug, Eq, PartialEq)]
pub struct RewindCommit {
    pub receipt: RewindReceipt,
    /// The scope is the session and agent identified by `receipt`.
    pub timeline_reset: TimelineReset,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ForkOutcome {
    Forked {
        session_id: String,
        agent_id: String,
        copied_rows: u64,
        up_to_seq: u64,
    },
    AlreadyExists {
        session_id: String,
        agent_id: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RewindRejection {
    Subagent,
    Duplicate,
    NotABoundary,
    DeadZone,
}

#[derive(Debug)]
pub enum RewindForkError {
    Store(StoreError),
    SessionNotFound,
    AgentBusy,
    RewindRejected {
        reason: RewindRejection,
        receipt: Option<RewindReceipt>,
    },
    CannotForkSubagent,
    NotABoundary,
    IncompleteForkOrigin,
}

impl From<StoreError> for RewindForkError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl fmt::Display for RewindForkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Store(error) => return error.fmt(f),
            Self::SessionNotFound => "session is unavailable",
            Self::AgentBusy => "rewind requires an idle main agent without an active lease",
            Self::RewindRejected { reason, .. } => match reason {
                RewindRejection::Subagent => "cannot rewind a subagent",
                RewindRejection::Duplicate => "duplicate rewind request identifier",
                RewindRejection::NotABoundary => "rewind target is not an execution boundary",
                RewindRejection::DeadZone => "rewind target is inside a dead zone",
            },
            Self::CannotForkSubagent => "cannot fork a subagent",
            Self::NotABoundary => "fork target is not an execution boundary",
            Self::IncompleteForkOrigin => "inherited subagent origin is incomplete",
        })
    }
}

impl std::error::Error for RewindForkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

pub trait RewindForkStore: Send + Sync {
    /// A fresh success carries a committed reset. Replayed requests return their
    /// original completion receipt in `RewindRejected` without another reset.
    fn rewind_session(
        &self,
        request: SessionRewind<'_>,
    ) -> impl Future<Output = Result<RewindCommit, RewindForkError>> + Send;

    fn fork_session(
        &self,
        request: SessionFork<'_>,
    ) -> impl Future<Output = Result<ForkOutcome, RewindForkError>> + Send;
}

pub(crate) struct RewindRequest {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) request_id: String,
    pub(crate) source_key: String,
    pub(crate) to_seq: u64,
    pub(crate) checkpoint_id: String,
}

impl RewindRequest {
    pub(crate) fn from_checkpoint(request: SessionRewind<'_>) -> Result<Self, RewindForkError> {
        validate_request(
            request.session_id,
            request.checkpoint_id,
            request.request_id,
        )?;
        if request.request_id.trim().is_empty() {
            return Err(StoreError::InvalidIdentity.into());
        }
        let to_seq = request
            .checkpoint_id
            .strip_prefix("cp-")
            .and_then(|seq| seq.parse::<i64>().ok())
            .filter(|seq| *seq >= 0 && checkpoint_id(*seq as u64) == request.checkpoint_id)
            .ok_or(RewindForkError::NotABoundary)? as u64;
        let identity = serde_json::to_string(&[request.product.product_id, request.request_id])
            .map_err(|_| StoreError::InvalidIdentity)?;
        Ok(Self {
            product: verified_product(request.product)?,
            session_id: request.session_id.to_owned(),
            agent_id: String::new(),
            request_id: request.request_id.to_owned(),
            source_key: format!("rewind-{:x}", Sha256::digest(identity.as_bytes())),
            to_seq,
            checkpoint_id: request.checkpoint_id.to_owned(),
        })
    }

    pub(crate) fn replayed_receipt(
        &self,
        fact: &ArchiveFact,
    ) -> Result<Option<RewindReceipt>, StoreError> {
        let fields = verified_content(fact)?;
        let matches_kind = fact.kind == "session.rewound"
            && fields["checkpoint_id"].as_str() == Some(&self.checkpoint_id)
            && fields["request_id"].as_str() == Some(&self.request_id);
        if matches_kind && u64::try_from(rewind_target(fact)?).ok() == Some(self.to_seq) {
            return self.receipt(fact.seq).map(Some);
        }
        Ok(None)
    }

    pub(crate) fn receipt(&self, seq: i64) -> Result<RewindReceipt, StoreError> {
        Ok(RewindReceipt {
            request_id: self.request_id.clone(),
            session_id: self.session_id.clone(),
            agent_id: self.agent_id.clone(),
            to_seq: self.to_seq,
            seq: u64::try_from(seq).map_err(|_| StoreError::InconsistentState)?,
        })
    }

    pub(crate) fn marker(&self, seq: i64, now: f64) -> ArchiveFact {
        marker(
            &self.session_id,
            &self.agent_id,
            seq,
            "session.rewound",
            &self.source_key,
            now,
            json!({"to_seq": self.to_seq, "checkpoint_id": self.checkpoint_id,
                "request_id": self.request_id}),
        )
    }
}

const FORK_REMINDER: &str = concat!(
    "At this boundary, a new forked session begins. Everything above is copied reference history. ",
    "Subagents mentioned in that history belong to the source sessions and cannot be messaged, resumed, ",
    "or reused here. Dispatch new subagents if their work is needed. Historical tool receipts, reminders, ",
    "and reported execution states do not establish live agents or running work in this session.",
);

fn validate_request(session: &str, agent: &str, request_id: &str) -> Result<(), StoreError> {
    if !valid_identifier(session)
        || !valid_identifier(agent)
        || request_id.is_empty()
        || request_id.contains('\0')
    {
        return Err(StoreError::InvalidIdentity);
    }
    Ok(())
}

fn verified_product(product: ProductSource<'_>) -> Result<VerifiedProduct, StoreError> {
    if !valid_identifier(product.product_id)
        || product.product_auth_version <= 0
        || product.product_key_version <= 0
        || !product.expires_at.is_finite()
    {
        return Err(StoreError::InvalidIdentity);
    }
    Ok(VerifiedProduct {
        id: product.product_id.to_owned(),
        auth_version: product.product_auth_version,
        key_version: product.product_key_version,
        expires_at: product.expires_at,
    })
}

fn marker(
    session: &str,
    agent: &str,
    seq: i64,
    kind: &str,
    key: &str,
    now: f64,
    value: Value,
) -> ArchiveFact {
    let content = value.to_string();
    ArchiveFact {
        session_id: session.to_owned(),
        agent_id: agent.to_owned(),
        seq,
        kind: kind.to_owned(),
        run_id: None,
        step: None,
        source_key: Some(key.to_owned()),
        occurred_at: now,
        format_version: JOURNAL_FORMAT_VERSION,
        content_digest: content_digest(&content),
        content,
        call_id: None,
        commit_first_seq: None,
        commit_revision: None,
        delivery_digest: None,
        imported: false,
    }
}

/// Verify the stored bytes before parsing a lifecycle witness. Unrelated facts
/// never need to be read to match a retry.
pub(crate) fn verified_content(fact: &ArchiveFact) -> Result<Value, StoreError> {
    checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
    serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn rewind_target(fact: &ArchiveFact) -> Result<i64, StoreError> {
    let content = verified_content(fact)?;
    content["to_seq"]
        .as_i64()
        .filter(|target| *target >= 0 && *target < fact.seq)
        .ok_or(StoreError::InconsistentState)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InheritedSubagent {
    source_session_id: String,
    agent_id: String,
    name: String,
    task_title: String,
}

impl InheritedSubagent {
    fn valid(&self) -> bool {
        valid_identifier(&self.source_session_id)
            && valid_identifier(&self.agent_id)
            && !self.name.is_empty()
    }

    pub(crate) fn decode(raw: Option<&str>) -> Result<Vec<Self>, StoreError> {
        let Some(raw) = raw else {
            return Ok(Vec::new());
        };
        let refs: Vec<Self> =
            serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        if !refs.iter().all(Self::valid) {
            return Err(StoreError::InconsistentState);
        }
        Ok(refs)
    }

    pub(crate) fn valid_list(value: &Value) -> bool {
        value.as_array().is_some_and(|refs| {
            refs.iter()
                .all(|entry| Self::deserialize(entry).is_ok_and(|entry| entry.valid()))
        })
    }
}

/// The source's own fork marker can be outside the copied prefix or in a dead
/// zone. Its identity and immutable provenance stay useful in either case.
pub(crate) struct ForkOrigin {
    pub(crate) copied_to_seq: i64,
    pub(crate) inherited: Vec<InheritedSubagent>,
}

impl ForkOrigin {
    /// Find the journal's own marker, including when a rewind hides it.
    pub(crate) fn from_journal(rows: &[ArchiveFact]) -> Result<Option<Self>, StoreError> {
        let creation = rows.first().ok_or(StoreError::InconsistentState)?;
        let session_key = session_fork_source_key(&creation.session_id);
        let Some((boundary, marker)) = rows.iter().zip(&rows[1..]).find(|(_, fact)| {
            fact.kind == "session.forked"
                && !fact.imported
                && fact.source_key.as_deref() == Some(session_key.as_str())
        }) else {
            return Ok(None);
        };
        let origin = Self::read(marker)?;
        if boundary.kind != "run.ended" || boundary.seq != origin.copied_to_seq {
            return Err(StoreError::InconsistentState);
        }
        Ok(Some(origin))
    }

    pub(crate) fn read(fact: &ArchiveFact) -> Result<Self, StoreError> {
        let content = verified_content(fact)?;
        // The marker's source is validated, not kept: nothing downstream reads
        // it back, the copied prefix and the inherited subagents carry what the
        // fork needs. An invalid identifier still refuses the fact.
        if !content["source_session_id"]
            .as_str()
            .is_some_and(valid_identifier)
        {
            return Err(StoreError::InconsistentState);
        }
        if fact.kind != "session.forked" {
            return Err(StoreError::InconsistentState);
        }
        let copied_to_seq = content["copied_through_seq"]
            .as_i64()
            .filter(|n| *n > 0 && n.checked_add(1) == Some(fact.seq))
            .ok_or(StoreError::InconsistentState)?;
        let inherited = InheritedSubagent::decode(
            content
                .get("inherited_subagents")
                .map(Value::to_string)
                .as_deref(),
        )?;
        Ok(Self {
            copied_to_seq,
            inherited,
        })
    }
}

struct Dispatch {
    seq: i64,
    name: String,
    title: String,
}

impl Dispatch {
    fn read(fact: &ArchiveFact, call: &Value) -> Option<Self> {
        if call["name"].as_str() != Some("DispatchSubagent") {
            return None;
        }
        let args = &call["arguments"];
        // BL-01 / BL-30: `template` names the definition. Before the agent name
        // existed the dispatch passed the template as `name`, so an older journal
        // still reads. The new `name` is the child's own display name and never a
        // template; an inherited reference keeps the template name either way.
        let template = args
            .get("template")
            .or_else(|| args.get("name"))
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())?;
        let title = args["task_title"]
            .as_str()
            .filter(|title| !title.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                args["task"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .take(50)
                    .collect()
            });
        Some(Self {
            seq: fact.seq,
            name: template.to_owned(),
            title,
        })
    }
}

pub(crate) fn inherited_subagents(
    source: &str,
    rows: &[ArchiveFact],
    origin: Option<&ForkOrigin>,
) -> Result<Vec<InheritedSubagent>, RewindForkError> {
    let mut calls = HashMap::new();
    let mut refs: Vec<InheritedSubagent> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for fact in rows {
        if !matches!(
            fact.kind.as_str(),
            "model.call" | "tool.dispatched" | "tool.ended"
        ) {
            continue;
        }
        // The prefix was verified by the provider before it is passed here.
        let content: Value =
            serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
        if fact.kind == "model.call" {
            if let Some(proposals) = content["message"]["tool_calls"].as_array() {
                for call in proposals {
                    if let (Some(id), Some(dispatch)) =
                        (call["id"].as_str(), Dispatch::read(fact, call))
                    {
                        calls.entry(id.to_owned()).or_insert(dispatch);
                    }
                }
            }
            continue;
        }
        let Some(call_id) = content["call_id"].as_str() else {
            continue;
        };
        if let Some(dispatch) = Dispatch::read(fact, &content) {
            if fact.kind == "tool.dispatched" {
                // The authorized arguments supersede the model proposal.
                calls.insert(call_id.to_owned(), dispatch);
            } else {
                calls.entry(call_id.to_owned()).or_insert(dispatch);
            }
        }
        let Some(dispatch) = calls.get(call_id) else {
            continue;
        };
        let Some(child) = child_receipt(&content, &fact.kind) else {
            continue;
        };
        let reference = match origin.filter(|origin| dispatch.seq <= origin.copied_to_seq) {
            Some(origin) => {
                let mut matches = origin
                    .inherited
                    .iter()
                    .filter(|candidate| candidate.agent_id == child);
                let candidate = matches
                    .next()
                    .ok_or(RewindForkError::IncompleteForkOrigin)?;
                if matches.next().is_some() {
                    return Err(RewindForkError::IncompleteForkOrigin);
                }
                candidate.clone()
            }
            None => InheritedSubagent {
                source_session_id: source.to_owned(),
                agent_id: child,
                name: dispatch.name.clone(),
                task_title: dispatch.title.clone(),
            },
        };
        if seen.insert((
            reference.source_session_id.clone(),
            reference.agent_id.clone(),
        )) {
            refs.push(reference);
        }
    }
    Ok(refs)
}

fn child_receipt(content: &Value, kind: &str) -> Option<String> {
    fn child(value: &Value) -> Option<&str> {
        value.as_str().filter(|id| valid_identifier(id))
    }
    if let Some(id) = child(&content["child_agent_id"]) {
        return Some(id.to_owned());
    }
    if kind != "tool.ended" {
        return None;
    }
    // Older DispatchSubagent tool-result receipts were encoded as JSON text.
    let stored = &content["message"]["content"];
    let parsed: Value;
    let receipt = if let Some(text) = stored.as_str() {
        parsed = serde_json::from_str(text).ok()?;
        &parsed
    } else {
        stored
    };
    child(&receipt["agent_id"])
        .or_else(|| child(&receipt["child_agent_id"]))
        .map(str::to_owned)
}

#[cfg(test)]
mod inherited_subagent_tests {
    use super::*;
    use serde_json::json;

    fn fact(kind: &str, seq: i64, content: Value) -> ArchiveFact {
        serde_json::from_value(json!({
            "session_id": "source", "agent_id": "parent", "seq": seq, "type": kind,
            "run_id": null, "step": null, "source_key": null, "occurred_at": 1.0,
            "format_version": 1, "content": content.to_string(), "content_digest": "0".repeat(16),
            "call_id": null, "commit_first_seq": null, "commit_revision": null,
        }))
        .expect("a well-formed archive fact")
    }

    fn journal(proposal: Value, dispatched: Value) -> Vec<ArchiveFact> {
        vec![
            fact(
                "model.call",
                1,
                json!({"message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "call-77", "name": "DispatchSubagent", "arguments": proposal}
                ]}}),
            ),
            // The authorized arguments supersede the model proposal (F-07).
            fact(
                "tool.dispatched",
                2,
                json!({"call_id": "call-77", "name": "DispatchSubagent",
                    "arguments": dispatched, "child_agent_id": "c-child"}),
            ),
            fact(
                "tool.ended",
                3,
                json!({"call_id": "call-77", "name": "DispatchSubagent", "child_agent_id": "c-child"}),
            ),
        ]
    }

    const CHILD_TASK: &str = "Read the fixture";

    // @scenario subagent-agent-name@a589833aba8352e3
    // @scenario fork-session@e692c12877f4135b
    // @proves F-07 BL-01 BL-30
    #[test]
    fn a_fork_reference_keeps_the_template_name_from_either_journal_shape() {
        // Before the agent name existed, the dispatch named the template as `name`.
        let legacy_args = json!({"name": "worker", "task": CHILD_TASK});
        let legacy = inherited_subagents("source", &journal(legacy_args.clone(), legacy_args), None).unwrap();
        // Now `template` names the definition and `name` is the child's own display name.
        let current_args = json!({"template": "worker", "name": "日志侦探", "task": CHILD_TASK});
        let current = inherited_subagents("source", &journal(current_args.clone(), current_args), None).unwrap();
        assert_eq!(legacy.len(), 1);
        assert_eq!(current.len(), 1);
        for reference in [&legacy[0], &current[0]] {
            // The inherited reference names the template, never the display name.
            assert_eq!(reference.agent_id, "c-child");
            assert_eq!(reference.name, "worker");
            assert_eq!(reference.task_title, CHILD_TASK);
            assert_eq!(reference.source_session_id, "source");
        }
        // A dispatch that names no template anywhere leaves no reference.
        let nameless = json!({"task": CHILD_TASK, "task_title": "No template"});
        assert!(inherited_subagents("source", &journal(nameless.clone(), nameless), None)
            .unwrap()
            .is_empty());
    }
}
