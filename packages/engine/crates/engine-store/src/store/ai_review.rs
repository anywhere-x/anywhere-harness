//! RV-03..RV-07. An independent verdict may close one committed AI approval.

use std::{future::Future, time::Duration};

use serde::Deserialize;
use serde_json::{Map, Value, json, value::RawValue};

use super::{
    ApprovalEnd, ApprovalReviewer, ApprovedAction, BlockEnd, BlockResolution, BlockStart,
    ConfigProvenance, RunRowKind, StoreError,
    blocking::approval_config::read_frozen_config,
    blocking::{
        facts::{decode_start, start_key},
        projection::PendingBlock,
        valid_block_id,
    },
    journal::{checked_fields, content_digest},
    observe::projection::TimelineFact,
    valid_identifier,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct AiReviewTarget {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub run_id: String,
    pub block_id: String,
    pub call_id: String,
    pub started_seq: u64,
}

pub struct AiReviewInput {
    pub provenance: ConfigProvenance,
    pub reviewer: Option<Value>,
    pub user_messages: Vec<String>,
    pub agent_label: String,
    pub tool_name: String,
    pub arguments: Map<String, Value>,
    pub verdict: String,
    pub reason: String,
    pub in_sandbox: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AiReviewStatus {
    Pending(Duration),
    Closed,
    Revoked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AiReviewDecision {
    Allow,
    Deny,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AiReviewRisk {
    Low,
    Medium,
    High,
}

#[derive(Default)]
pub struct AiReviewUsage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cached_tokens: u64,
    pub cache_creation_tokens: u64,
}

pub const MAX_REVIEW_REASON_BYTES: usize = 8_000;

/// Why an AI review ended `unavailable` (RV-06). The distinction is for the person reading the journal:
/// a `ModelInvalid` reviewer never made a model call, while a `ModelCallFailed` reviewer was called and the
/// call itself failed — the two need completely different fixes.
#[derive(Clone, Copy)]
pub enum AiReviewFailure {
    InvalidHistory,
    /// The reviewer model failed configuration parsing, so no review call was attempted.
    /// `field` is the closed configuration path (`ConfigError::field`, e.g. `model.extra_body`): a
    /// static identifier that names what to fix without exposing any configured value.
    ModelInvalid {
        field: &'static str,
    },
    /// The review model was called and the call failed (transport, stream, retry budget exhausted).
    ModelCallFailed,
    InvalidVerdict,
    AuthorizationRevoked,
}

pub enum AiReviewConclusion {
    Verdict {
        provenance: ConfigProvenance,
        decision: AiReviewDecision,
        risk: AiReviewRisk,
        reason: String,
        model: String,
        usage: AiReviewUsage,
    },
    Unavailable(AiReviewFailure),
}

pub trait AiReviewStore: Send + Sync {
    /// Derive the sealed reviewer and original user input from a single snapshot.
    /// This port is only called for a newly confirmed approval on this node.
    fn read_ai_review(
        &self,
        target: &AiReviewTarget,
    ) -> impl Future<Output = Result<Option<AiReviewInput>, StoreError>> + Send;

    /// Verify the current authority and deadline without loading any history.
    fn ai_review_status(
        &self,
        target: &AiReviewTarget,
        provenance: &ConfigProvenance,
    ) -> impl Future<Output = Result<AiReviewStatus, StoreError>> + Send;

    /// Write only the still-pending AI approval's independent end fact. The
    /// deadline patrol and Stop share the same serialization domain.
    fn finish_ai_review(
        &self,
        target: &AiReviewTarget,
        conclusion: AiReviewConclusion,
    ) -> impl Future<Output = Result<BlockResolution, StoreError>> + Send;
}

impl AiReviewTarget {
    pub(crate) fn sequence(&self) -> Result<i64, StoreError> {
        if ![
            &self.product_id,
            &self.session_id,
            &self.agent_id,
            &self.run_id,
            &self.call_id,
        ]
        .into_iter()
        .all(|id| valid_identifier(id))
            || !valid_block_id(&self.block_id)
        {
            return Err(StoreError::InvalidIdentity);
        }
        i64::try_from(self.started_seq)
            .ok()
            .filter(|&seq| seq > 0)
            .ok_or(StoreError::InvalidIdentity)
    }

    pub(crate) fn start_key(&self) -> String {
        start_key(&self.block_id)
    }
}

impl AiReviewConclusion {
    pub(crate) fn product_to_lock(&self) -> Option<&str> {
        match self {
            Self::Verdict { provenance, .. } => Some(&provenance.product_id),
            Self::Unavailable(_) => None,
        }
    }

    pub(crate) fn into_end(self, anchor: &AiReviewAnchor) -> Result<BlockEnd, StoreError> {
        let end = match self {
            Self::Unavailable(failure) => failure.end(),
            Self::Verdict {
                provenance,
                decision,
                risk,
                reason,
                model,
                usage,
            } => {
                if !anchor.authorized(&provenance) {
                    return Ok(BlockEnd::Approval(
                        AiReviewFailure::AuthorizationRevoked.end(),
                    ));
                }
                if reason.trim().is_empty()
                    || reason.len() > MAX_REVIEW_REASON_BYTES
                    || model.trim().is_empty()
                    || model.len() > 1_024
                {
                    return Err(StoreError::RequestConflict);
                }
                let risk = match risk {
                    AiReviewRisk::Low => "low",
                    AiReviewRisk::Medium => "medium",
                    AiReviewRisk::High => "high",
                };
                let review = Some(Map::from_iter([
                    ("model".into(), json!(model)),
                    ("risk".into(), json!(risk)),
                    (
                        "usage".into(),
                        json!({
                            "prompt_tokens": usage.prompt_tokens,
                            "completion_tokens": usage.completion_tokens,
                            "total_tokens": usage.total_tokens,
                            "cached_tokens": usage.cached_tokens,
                            "cache_creation_tokens": usage.cache_creation_tokens,
                        }),
                    ),
                ]));
                let reason = Some(reason);
                match decision {
                    AiReviewDecision::Allow => ApprovalEnd::Approved { reason, review },
                    AiReviewDecision::Deny => ApprovalEnd::Rejected { reason, review },
                }
            }
        };
        Ok(BlockEnd::Approval(end))
    }
}

impl AiReviewFailure {
    fn end(self) -> ApprovalEnd {
        let reason = match self {
            Self::InvalidHistory => "Could not verify the original approval history.".into(),
            // Only the static field path is exposed (RV-06: diagnosis carries the stage and category, never a configured value).
            Self::ModelInvalid { field } => {
                format!("Invalid review model configuration: {field} is not allowed.")
            }
            Self::ModelCallFailed => "The review model call failed.".into(),
            Self::InvalidVerdict => "The review result does not match the required format.".into(),
            Self::AuthorizationRevoked => "Current product authorization has been revoked.".into(),
        };
        ApprovalEnd::Unavailable { reason }
    }
}

/// The provider scopes this row to the current open step and the exact start.
/// A corresponding end, an archived session, or a stale Run yields no row.
pub(crate) type AnchorRow = (
    String,
    i64,
    i64,
    String,
    String,
    i64,
    Option<String>,
    Option<String>,
    f64,
);

pub(crate) struct AiReviewAnchor {
    pub(crate) block: PendingBlock,
    frozen_config: Option<String>,
    frozen_digest: Option<String>,
    product: String,
    auth_version: i64,
    key_version: i64,
    action: ApprovedAction,
    basis: Map<String, Value>,
}

impl AiReviewAnchor {
    pub(crate) fn product_id(&self) -> &str {
        &self.product
    }

    pub(crate) fn decode(
        target: &AiReviewTarget,
        row: AnchorRow,
    ) -> Result<Option<Self>, StoreError> {
        let (
            product,
            auth_version,
            key_version,
            content,
            digest,
            format,
            frozen_config,
            frozen_digest,
            now,
        ) = row;
        checked_fields(&content, &digest, format)?;
        let content = serde_json::from_str(&content).map_err(|_| StoreError::InconsistentState)?;
        let (block_id, call_id, start) = decode_start(RunRowKind::ApprovalStarted, &content)
            .map_err(|_| StoreError::InconsistentState)?;
        if block_id != target.block_id || call_id != target.call_id || !now.is_finite() || now < 0.0
        {
            return Err(StoreError::InconsistentState);
        }
        let block = PendingBlock::new(block_id, call_id, &start);
        let BlockStart::Approval {
            action,
            reason: basis,
            reviewer: ApprovalReviewer::Ai,
            deadline,
        } = start
        else {
            return Ok(None);
        };
        if deadline <= now {
            return Ok(None);
        }
        Ok(Some(Self {
            block,
            frozen_config,
            frozen_digest,
            product,
            auth_version,
            key_version,
            action,
            basis,
        }))
    }

    fn authorized(&self, source: &ConfigProvenance) -> bool {
        source.product_id == self.product
            && self.auth_version > 0
            && self.key_version > 0
            && source.product_auth_version == self.auth_version
            && source.product_key_version == self.key_version
    }

    pub(crate) fn input(
        self,
        target: &AiReviewTarget,
        messages: Vec<String>,
    ) -> Result<AiReviewInput, StoreError> {
        let config = read_frozen_config(
            target.started_seq,
            &self.product,
            self.auth_version,
            self.key_version,
            self.frozen_config.as_deref(),
            self.frozen_digest.as_deref(),
        )?;
        let permission = config
            .value
            .get("permission")
            .ok_or(StoreError::InconsistentState)?;
        if permission.get("attitude").and_then(Value::as_str) != Some("ai_review") {
            return Err(StoreError::InconsistentState);
        }
        let agent_label = config
            .value
            .get("agent_label")
            .and_then(Value::as_str)
            .filter(|label| !label.is_empty())
            .unwrap_or(&target.agent_id)
            .to_owned();
        // `verdict` is the reviewable-decision key. Older sandbox-escape approvals were written with only
        // `decision` (no `verdict`), so a still-pending one would otherwise be rejected as unverifiable history and
        // time out; `decision` is accepted as the same closed vocabulary when `verdict` is absent.
        // `verdict` is the reviewable-decision key. Older sandbox-escape approvals were written with only
        // `decision` (no `verdict`), so a still-pending one would otherwise be rejected as unverifiable history and
        // time out; `decision` is accepted as the same closed vocabulary when `verdict` is absent.
        let verdict = self
            .basis
            .get("verdict")
            .or_else(|| self.basis.get("decision"))
            .and_then(Value::as_str)
            .filter(|verdict| matches!(*verdict, "ask" | "undecided"))
            .ok_or(StoreError::InconsistentState)?
            .to_owned();
        let reason = self
            .basis
            .get("reason")
            .and_then(Value::as_str)
            .ok_or(StoreError::InconsistentState)?
            .to_owned();
        let in_sandbox = self
            .basis
            .get("in_sandbox")
            .and_then(Value::as_bool)
            .ok_or(StoreError::InconsistentState)?;
        Ok(AiReviewInput {
            provenance: config.provenance,
            reviewer: permission.get("reviewer").cloned(),
            user_messages: messages,
            agent_label,
            tool_name: self.action.name,
            arguments: self.action.arguments,
            verdict,
            reason,
            in_sandbox,
        })
    }
}

pub(crate) type StatusRow = (String, i64, i64, String, f64);

pub(crate) fn pending_status(
    target: &AiReviewTarget,
    source: &ConfigProvenance,
    row: Option<StatusRow>,
) -> Result<AiReviewStatus, StoreError> {
    let Some((owner, auth, key, blocks, now)) = row else {
        return Ok(AiReviewStatus::Closed);
    };
    let blocks: Vec<PendingBlock> =
        serde_json::from_str(&blocks).map_err(|_| StoreError::InconsistentState)?;
    let Some(block) = blocks
        .iter()
        .find(|block| block.block_id == target.block_id)
    else {
        return Ok(AiReviewStatus::Closed);
    };
    if !block.valid() || block.call_id != target.call_id || !now.is_finite() || now < 0.0 {
        return Err(StoreError::InconsistentState);
    }
    if block.kind != super::blocking::projection::PendingKind::Approval(ApprovalReviewer::Ai) {
        return Ok(AiReviewStatus::Closed);
    }
    let deadline = block.deadline.ok_or(StoreError::InconsistentState)?;
    if deadline <= now {
        return Ok(AiReviewStatus::Closed);
    }
    if owner != source.product_id
        || auth <= 0
        || key <= 0
        || auth != source.product_auth_version
        || key != source.product_key_version
    {
        return Ok(AiReviewStatus::Revoked);
    }
    let remaining =
        Duration::try_from_secs_f64(deadline - now).map_err(|_| StoreError::InconsistentState)?;
    Ok(AiReviewStatus::Pending(remaining))
}

pub(crate) type UserRow = (String, String);
// Reading beyond the model input bound would never yield an admissible review.
pub(crate) const USER_ROW_LIMIT: i64 = 1_025;
const USER_BYTES_LIMIT: usize = 2 * 1024 * 1024;

/// The private review input prepared for a provider to bind to storage.
pub(crate) struct ReviewInputRow {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) seq: i64,
    pub(crate) content: String,
    pub(crate) digest: String,
}

impl ReviewInputRow {
    pub(crate) fn project(fact: TimelineFact<'_>) -> Result<Option<Self>, StoreError> {
        let Some(run_id) = fact.run_id.filter(|_| fact.kind == "input.received") else {
            return Ok(None);
        };
        let Some(content) = project_review_input(fact.content)? else {
            return Ok(None);
        };
        let (seq, _, _) = fact.storage_coords()?;
        let digest = content_digest(&content);
        Ok(Some(Self {
            session_id: fact.session_id.to_owned(),
            agent_id: fact.agent_id.to_owned(),
            run_id: run_id.to_owned(),
            seq,
            content,
            digest,
        }))
    }

    pub(crate) fn bytes(&self, product_id: &str) -> usize {
        // Allow 8 bytes for seq, up to 9 length bytes per string, and
        // 18 bytes for parameter types and null flags.
        const BIND_OVERHEAD: usize = 8 + 6 * 9 + 18;
        product_id
            .len()
            .saturating_add(self.session_id.len())
            .saturating_add(self.agent_id.len())
            .saturating_add(self.run_id.len())
            .saturating_add(self.content.len())
            .saturating_add(self.digest.len())
            .saturating_add(BIND_OVERHEAD)
    }
}

/// Keep the original user text and its declared identity in the private
/// approval view. Public timeline previews can truncate the same message.
pub(crate) fn project_review_input(raw: &str) -> Result<Option<String>, StoreError> {
    let fields = super::observe::raw_fields(raw)?;
    if fields
        .get("kind")
        .and_then(|value| serde_json::from_str::<&str>(value.get()).ok())
        != Some("user_message")
    {
        return Ok(None);
    }
    let Some(raw_messages) = fields.get("messages") else {
        return Ok(None);
    };
    let messages = serde_json::from_str::<Vec<&RawValue>>(raw_messages.get())
        .map_err(|_| StoreError::InconsistentState)?;
    let messages: Vec<_> = messages
        .into_iter()
        .filter_map(|raw| {
            let message = serde_json::from_str::<UserText>(raw.get()).ok()?;
            if message.role != "user"
                || message.origin != "user"
                || !message.timestamp.is_finite()
                || message.timestamp < 0.0
            {
                return None;
            }
            Some(json!({"role": message.role, "origin": message.origin,
            "content": message.content, "timestamp": message.timestamp}))
        })
        .collect();
    Ok((!messages.is_empty()).then(|| {
        json!({
            "kind": "user_message",
            "messages": messages,
        })
        .to_string()
    }))
}

pub(crate) struct ReviewWindow(Vec<String>);

impl ReviewWindow {
    // Rewind and archive restore rebuild both the Run cards and the original
    // input projection from the same visible facts.
    pub(crate) fn new(target: &AiReviewTarget, mut runs: Vec<String>) -> Self {
        if runs.first() != Some(&target.run_id) {
            runs.clear();
        }
        Self(runs)
    }

    pub(crate) fn ids(&self) -> [Option<&str>; 3] {
        std::array::from_fn(|i| self.0.get(i).map(String::as_str))
    }

    pub(crate) fn messages(rows: Vec<UserRow>) -> Result<Vec<String>, StoreError> {
        if rows.len() >= USER_ROW_LIMIT as usize {
            return Err(StoreError::InconsistentState);
        }
        let mut messages = Vec::new();
        let mut size = 0_usize;
        for (raw, digest) in rows {
            if content_digest(&raw) != digest {
                return Err(StoreError::InconsistentState);
            }
            let content = super::observe::raw_fields(&raw)?;
            if content
                .get("kind")
                .and_then(|value| serde_json::from_str::<String>(value.get()).ok())
                .as_deref()
                != Some("user_message")
            {
                continue;
            }
            let Some(raw_messages) = content.get("messages") else {
                continue;
            };
            let raw_messages = serde_json::from_str::<Vec<&RawValue>>(raw_messages.get())
                .map_err(|_| StoreError::InconsistentState)?;
            for raw_message in raw_messages {
                let Ok(message) = serde_json::from_str::<UserText>(raw_message.get()) else {
                    continue;
                };
                if message.role != "user"
                    || message.origin != "user"
                    || !message.timestamp.is_finite()
                    || message.timestamp < 0.0
                {
                    continue;
                }
                size = size.saturating_add(message.content.len());
                if size > USER_BYTES_LIMIT {
                    return Err(StoreError::InconsistentState);
                }
                messages.push(message.content);
            }
        }
        Ok(messages)
    }
}

#[derive(Deserialize)]
struct UserText {
    role: String,
    origin: String,
    content: String,
    #[serde(default)]
    timestamp: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn received(content: &str) -> TimelineFact<'_> {
        TimelineFact {
            session_id: "session",
            agent_id: "agent",
            run_id: Some("run"),
            seq: 27,
            rev: 9,
            step: Some(0),
            kind: "input.received",
            content,
            occurred_at: 90.0,
        }
    }

    #[test]
    fn review_input_row_owns_coordinates_and_unmasked_user_content() {
        let text = "青竹\0\"\\\n";
        let row = {
            let session_id = String::from("session");
            let agent_id = String::from("agent");
            let run_id = String::from("run");
            let raw = json!({
                "kind": "user_message",
                "request_id": "request",
                "messages": [
                    {"role": "user", "origin": "user", "content": text, "timestamp": 1.25, "extra": true},
                    {"role": "assistant", "origin": "user", "content": "ignored", "timestamp": 2.0},
                    {"role": "user", "origin": "tool", "content": "ignored", "timestamp": 3.0}
                ]
            }).to_string();
            ReviewInputRow::project(TimelineFact {
                session_id: &session_id,
                agent_id: &agent_id,
                run_id: Some(&run_id),
                ..received(&raw)
            })
            .unwrap()
            .unwrap()
        };

        assert_eq!(row.session_id, "session");
        assert_eq!(row.agent_id, "agent");
        assert_eq!(row.run_id, "run");
        assert_eq!(row.seq, 27);
        let expected = json!({
            "kind": "user_message",
            "messages": [{"role": "user", "origin": "user", "content": text, "timestamp": 1.25}]
        })
        .to_string();
        assert_eq!(row.content, expected);
        assert_eq!(row.digest, content_digest(&expected));
    }

    #[test]
    fn review_input_row_requires_received_user_content_and_explicit_run() {
        let raw = r#"{"kind":"user_message","messages":[
            {"role":"user","origin":"user","content":"text","timestamp":0.0}
        ]}"#;
        let fact = received(raw);
        assert!(
            ReviewInputRow::project(TimelineFact {
                run_id: None,
                ..fact
            })
            .unwrap()
            .is_none()
        );
        assert!(
            ReviewInputRow::project(TimelineFact {
                kind: "model.call",
                ..fact
            })
            .unwrap()
            .is_none()
        );

        for other in [
            raw.replace("user_message", "subagent_message"),
            raw.replace("\"role\":\"user\"", "\"role\":\"assistant\""),
            raw.replace("\"origin\":\"user\"", "\"origin\":\"tool\""),
        ] {
            assert!(ReviewInputRow::project(received(&other)).unwrap().is_none());
        }
    }

    #[test]
    fn review_input_row_filters_invalid_original_times_before_storage_coordinates() {
        let raw = r#"{"kind":"user_message","messages":[
            {"role":"user","origin":"user","content":"text","timestamp":0.0}
        ]}"#;
        for timestamp in ["-1.0", "1e400", "null"] {
            let invalid = raw.replace("0.0", timestamp);
            assert!(
                ReviewInputRow::project(TimelineFact {
                    seq: u64::MAX,
                    ..received(&invalid)
                })
                .unwrap()
                .is_none()
            );
        }
        assert!(matches!(
            ReviewInputRow::project(TimelineFact {
                seq: u64::MAX,
                ..received(raw)
            }),
            Err(StoreError::InconsistentState)
        ));
    }
}
