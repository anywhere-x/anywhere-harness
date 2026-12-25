//! Whole-session archive admission and the AR-14 durable payload format.

pub(crate) mod restore;

use std::{
    fmt,
    future::Future,
    io::{Read, Write},
};

use flate2::{Compression, bufread::GzDecoder, write::GzEncoder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ProductSource, StoreError,
    admission::VerifiedProduct,
    internal_inbox::{InboxOrigin, InternalInboxKind},
    journal::{JOURNAL_FORMAT_VERSION, checked_fields, content_digest},
    run::USER_MESSAGE,
    valid_identifier,
};

#[derive(Clone, Copy)]
pub struct ArchiveTarget<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
}

#[derive(Clone, Copy)]
pub struct ArchiveSession<'a> {
    pub target: ArchiveTarget<'a>,
    pub retention_seconds: f64,
    pub close_active: bool,
    /// The serving node's identity, supplied by the trusted deployment boundary.
    pub holder: &'a str,
}

#[derive(Debug, PartialEq)]
pub struct ArchivedSession {
    pub agents: Vec<String>,
    pub rows_packed: usize,
    pub retention_until: Option<f64>,
    /// Terminals committed by this request. The host can retire these exact Runs after commit.
    pub stopped: Vec<ArchivedRun>,
    /// Internal receipt for cancelling local observers after the archive commits.
    pub abandoned_processes: Vec<super::background_process::BackgroundProcessIdentity>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ArchivedRun {
    pub agent_id: String,
    pub run_id: String,
}

#[derive(Debug)]
pub enum ArchiveError {
    Store(StoreError),
    SessionNotFound,
    SessionNotArchived,
    DeleteDisabled,
    InvalidRetention,
    CurrentBlocked {
        activity: &'static str,
        pending_block_count: u64,
        queued_input_count: u64,
    },
}

impl From<StoreError> for ArchiveError {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => error.fmt(f),
            Self::SessionNotFound => f.write_str("session is unavailable"),
            Self::SessionNotArchived => f.write_str("session has not been archived"),
            Self::DeleteDisabled => f.write_str("deployment forbids deleting archived content"),
            Self::InvalidRetention => f.write_str("retention_s must be positive finite seconds"),
            Self::CurrentBlocked { .. } => f.write_str("archive blocked"),
        }
    }
}

impl std::error::Error for ArchiveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ArchiveExpiryCursor {
    pub(crate) retention_until: f64,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) product_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct ArchivePurge {
    pub blocks_cleared: usize,
    pub failed_sessions: usize,
    pub next_cursor: Option<ArchiveExpiryCursor>,
}

pub trait ArchiveStore: Send + Sync {
    fn archive_current(
        &self,
        request: ArchiveSession<'_>,
        request_id: &str,
    ) -> impl Future<Output = Result<ArchivedSession, ArchiveError>> + Send {
        let _ = (request, request_id);
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    fn restore_current(
        &self,
        target: ArchiveTarget<'_>,
        request_id: &str,
    ) -> impl Future<Output = Result<Vec<String>, ArchiveError>> + Send {
        let _ = (target, request_id);
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    fn delete_current(
        &self,
        target: ArchiveTarget<'_>,
        allow_delete: bool,
    ) -> impl Future<Output = Result<Vec<String>, ArchiveError>> + Send {
        let _ = (target, allow_delete);
        async { Err(StoreError::UnsupportedDatabase.into()) }
    }

    /// Scan a bounded candidate page. Recheck expiry under each session's write lock.
    fn purge_expired_archives(
        &self,
        after: Option<&ArchiveExpiryCursor>,
    ) -> impl Future<Output = Result<ArchivePurge, StoreError>> + Send;

    /// Reclaim one batch of free pages. Providers with native background
    /// maintenance do not need to acquire a connection for this operation.
    fn reclaim_storage(&self) -> impl Future<Output = Result<(u32, u32), StoreError>> + Send {
        async { Ok((0, 0)) }
    }
}

pub(crate) const ARCHIVE_EXPIRY_PAGE: usize = 100;

pub(crate) struct ArchiveScope {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) request_id: Option<String>,
}

impl ArchiveScope {
    pub(crate) fn with_request_id(mut self, request_id: &str) -> Result<Self, StoreError> {
        if request_id.trim().is_empty() || request_id.contains('\0') {
            return Err(StoreError::InvalidIdentity);
        }
        self.request_id = Some(request_id.to_owned());
        Ok(self)
    }
}

impl TryFrom<ArchiveTarget<'_>> for ArchiveScope {
    type Error = StoreError;

    fn try_from(target: ArchiveTarget<'_>) -> Result<Self, StoreError> {
        let product = target.product;
        if !valid_identifier(target.session_id)
            || !valid_identifier(product.product_id)
            || product.product_auth_version <= 0
            || product.product_key_version <= 0
            || !product.expires_at.is_finite()
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(Self {
            product: VerifiedProduct {
                id: product.product_id.to_owned(),
                auth_version: product.product_auth_version,
                key_version: product.product_key_version,
                expires_at: product.expires_at,
            },
            session_id: target.session_id.to_owned(),
            request_id: None,
        })
    }
}

pub(crate) struct ArchiveRequest {
    pub(crate) target: ArchiveScope,
    pub(crate) retention_seconds: f64,
    pub(crate) close_active: bool,
    pub(crate) holder: String,
}

impl TryFrom<ArchiveSession<'_>> for ArchiveRequest {
    type Error = ArchiveError;

    fn try_from(request: ArchiveSession<'_>) -> Result<Self, ArchiveError> {
        if !request.retention_seconds.is_finite() || request.retention_seconds <= 0.0 {
            return Err(ArchiveError::InvalidRetention);
        }
        if !valid_identifier(request.holder) {
            return Err(StoreError::InvalidIdentity.into());
        }
        Ok(Self {
            target: ArchiveScope::try_from(request.target)?,
            retention_seconds: request.retention_seconds,
            close_active: request.close_active,
            holder: request.holder.to_owned(),
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ArchivePayload {
    pub(crate) rows: Vec<ArchiveFact>,
    pub(crate) inbox: Vec<ArchiveInbox>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_input_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) historical_rows: Vec<ArchiveFact>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ArchiveFact {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) seq: i64,
    #[serde(rename = "type")]
    pub(crate) kind: String,
    pub(crate) run_id: Option<String>,
    pub(crate) step: Option<i64>,
    pub(crate) source_key: Option<String>,
    pub(crate) occurred_at: f64,
    pub(crate) format_version: i64,
    pub(crate) content: String,
    pub(crate) content_digest: String,
    pub(crate) call_id: Option<String>,
    pub(crate) commit_first_seq: Option<i64>,
    pub(crate) commit_revision: Option<i64>,
    /// Fingerprint of the accepted delivery declaration before Journal projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) delivery_digest: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) imported: bool,
}

impl ArchiveFact {
    pub(crate) fn archive(
        session: &str,
        agent: &str,
        seq: i64,
        now: f64,
        until: f64,
        request_id: Option<&str>,
        close_active: bool,
    ) -> Self {
        let mut content = json!({"cleanup_after": until, "close_active": close_active});
        if let Some(id) = request_id {
            content["request_id"] = json!(id);
        }
        Self::marker(
            session,
            agent,
            seq,
            now,
            "session.archived",
            "archive",
            content,
        )
    }

    pub(crate) fn restore(
        session: &str,
        agent: &str,
        archived_seq: i64,
        seq: i64,
        now: f64,
        request_id: Option<&str>,
    ) -> Result<Self, StoreError> {
        if archived_seq <= 0 || seq <= archived_seq {
            return Err(StoreError::InconsistentState);
        }
        let mut content = json!({"archived_seq": archived_seq});
        if let Some(id) = request_id {
            content["request_id"] = json!(id);
        }
        Ok(Self::marker(
            session,
            agent,
            seq,
            now,
            "session.restored",
            "unarchive",
            content,
        ))
    }

    fn marker(
        session: &str,
        agent: &str,
        seq: i64,
        now: f64,
        kind: &str,
        key: &str,
        content: Value,
    ) -> Self {
        let content = content.to_string();
        Self {
            session_id: session.to_owned(),
            agent_id: agent.to_owned(),
            seq,
            kind: kind.to_owned(),
            run_id: None,
            step: None,
            source_key: Some(format!("{key}:{seq}")),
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
}

pub(crate) fn archive_replay_retention(
    witness: &Value,
    close_active: bool,
) -> Result<Option<f64>, StoreError> {
    // Early current-generation archive facts were written in check mode only.
    let committed_mode = match witness.get("close_active") {
        Some(Value::Bool(mode)) => *mode,
        None => false,
        Some(_) => return Err(StoreError::InconsistentState),
    };
    if committed_mode != close_active {
        return Err(StoreError::RequestConflict);
    }
    Ok(witness.get("cleanup_after").and_then(Value::as_f64))
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ArchiveInbox {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) arrival: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) input_format: Option<i64>,
    pub(crate) source_key: String,
    pub(crate) kind: String,
    pub(crate) title: String,
    pub(crate) body: String,
    #[serde(deserialize_with = "decode_inbox_flag")]
    pub(crate) wake: bool,
    /// Original wake declaration when it must be kept separately from eligibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_wake: Option<bool>,
    pub(crate) config: String,
    pub(crate) request_id: String,
    pub(crate) source_principal: String,
    pub(crate) metadata: Option<String>,
    /// Stored JSON text, as in historical SQLite, PostgreSQL and MySQL bundles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) origin: Option<String>,
    pub(crate) received_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) attachments: Option<String>,
    // A bundle predating compaction interprets omitted flags as ordinary input.
    #[serde(default, deserialize_with = "decode_inbox_flag")]
    pub(crate) compaction_intent: bool,
    #[serde(
        default = "ordinary_into_model_input",
        deserialize_with = "decode_inbox_flag"
    )]
    pub(crate) into_model_input: bool,
}

fn ordinary_into_model_input() -> bool {
    true
}

fn decode_inbox_flag<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Flag {
        Boolean(bool),
        LegacyInteger(i64),
    }
    // Older bundles can carry raw SQL integer flags.
    match Flag::deserialize(deserializer)? {
        Flag::Boolean(flag) => Ok(flag),
        Flag::LegacyInteger(0) => Ok(false),
        Flag::LegacyInteger(1) => Ok(true),
        Flag::LegacyInteger(_) => Err(serde::de::Error::custom("invalid archived inbox flag")),
    }
}

const MAGIC: &[u8; 4] = b"ACZ1";

impl ArchivePayload {
    pub(crate) fn validate(
        &self,
        session: &str,
        agent: &str,
        deadline: f64,
    ) -> Result<(), StoreError> {
        if self
            .last_input_at
            .is_some_and(|at| !at.is_finite() || at < 0.0)
        {
            return Err(StoreError::InconsistentState);
        }
        let first = self.rows.first().ok_or(StoreError::InconsistentState)?;
        let last = self.rows.last().ok_or(StoreError::InconsistentState)?;
        if first.kind != "session.created" || last.kind != "session.archived" {
            return Err(StoreError::InconsistentState);
        }
        // An archive block holds one subject's facts. Other subjects can own
        // the intervening positions in the session sequence.
        let mut previous = 0;
        for fact in &self.rows {
            if fact.session_id != session
                || fact.agent_id != agent
                || fact.seq <= previous
                || !fact.occurred_at.is_finite()
                || fact.occurred_at < 0.0
                || fact.delivery_digest.as_deref().is_some_and(|digest| {
                    digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                })
            {
                return Err(StoreError::InconsistentState);
            }
            let fields = checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
            if previous == 0 && fact.seq != 1 {
                let parent = fields
                    .get("parent_agent_id")
                    .and_then(|field| serde_json::from_str::<String>(field.get()).ok());
                if !parent.as_deref().is_some_and(valid_identifier) {
                    return Err(StoreError::InconsistentState);
                }
            }
            previous = fact.seq;
        }
        let mut previous = 0;
        for fact in &self.historical_rows {
            if fact.session_id != session
                || fact.agent_id == agent
                || fact.seq <= previous
                || fact.seq >= last.seq
                || !fact.occurred_at.is_finite()
                || fact.occurred_at < 0.0
                || self
                    .rows
                    .binary_search_by_key(&fact.seq, |row| row.seq)
                    .is_ok()
            {
                return Err(StoreError::InconsistentState);
            }
            checked_fields(&fact.content, &fact.content_digest, fact.format_version)?;
            previous = fact.seq;
        }
        let content: Value =
            serde_json::from_str(&last.content).map_err(|_| StoreError::InconsistentState)?;
        if content["cleanup_after"].as_f64() != Some(deadline) {
            return Err(StoreError::InconsistentState);
        }
        let mut previous = 0;
        for item in &self.inbox {
            if item.session_id != session
                || item.agent_id != agent
                || item.arrival <= previous
                || (item.compaction_intent && item.kind != USER_MESSAGE)
                || (!item.compaction_intent && !item.into_model_input)
                || item
                    .received_at
                    .is_some_and(|at| !at.is_finite() || at < 0.0)
            {
                return Err(StoreError::InconsistentState);
            }
            super::admission::images::decode_images(item.attachments.as_deref())?;
            if let Some(origin) = item.origin.as_deref() {
                InboxOrigin::decode(
                    InternalInboxKind::from_stored(&item.kind)?,
                    item.requested_wake.unwrap_or(item.wake),
                    origin,
                )?;
            }
            previous = item.arrival;
        }
        Ok(())
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StoreError> {
        let raw = serde_json::to_vec(self).map_err(|_| StoreError::InconsistentState)?;
        let size = u32::try_from(raw.len()).map_err(|_| StoreError::InconsistentState)?;
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&size.to_be_bytes());
        let mut encoder = GzEncoder::new(bytes, Compression::new(6));
        encoder.write_all(&raw).map_err(StoreError::backend)?;
        encoder.finish().map_err(StoreError::backend)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let raw;
        let json = if let Some(bytes) = bytes.strip_prefix(MAGIC) {
            let (size, compressed) = bytes
                .split_first_chunk::<4>()
                .ok_or(StoreError::InconsistentState)?;
            let expected = u32::from_be_bytes(*size);
            let mut decoder = GzDecoder::new(compressed);
            let mut decoded = Vec::new();
            decoder
                .by_ref()
                .take(u64::from(expected) + 1)
                .read_to_end(&mut decoded)
                .map_err(|_| StoreError::InconsistentState)?;
            if decoded.len() != expected as usize || !decoder.get_ref().is_empty() {
                return Err(StoreError::InconsistentState);
            }
            raw = decoded;
            &raw
        } else {
            bytes
        };
        serde_json::from_slice(json).map_err(|_| StoreError::InconsistentState)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_keeps_subject_coordinates_in_a_shared_session_sequence() {
        let archive = |agent, parent, first_seq, archived_seq| ArchivePayload {
            rows: vec![
                ArchiveFact::marker(
                    "s",
                    agent,
                    first_seq,
                    1.0,
                    "session.created",
                    "create",
                    json!({"product_id": "owner", "parent_agent_id": parent}),
                ),
                ArchiveFact::archive("s", agent, archived_seq, 2.0, 3.0, None, false),
            ],
            inbox: Vec::new(),
            historical_rows: Vec::new(),
            last_input_at: None,
        };
        let main = archive("main", None::<&str>, 1, 8);
        let child = archive("child", Some("main"), 3, 9);
        for (agent, payload, expected) in [("main", main, [1, 8]), ("child", child, [3, 9])] {
            let packed = ArchivePayload::decode(&payload.encode().unwrap()).unwrap();
            packed.validate("s", agent, 3.0).unwrap();
            assert_eq!(
                packed.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
                expected
            );
        }
        for (agent, parent, first, last) in [
            ("main", None, 2, 8),
            ("child", Some(""), 3, 9),
            ("child", Some("main"), 0, 9),
            ("child", Some("main"), 3, 3),
            ("child", Some("main"), 3, 2),
        ] {
            assert!(matches!(
                archive(agent, parent, first, last).validate("s", agent, 3.0),
                Err(StoreError::InconsistentState)
            ));
        }
    }
}
