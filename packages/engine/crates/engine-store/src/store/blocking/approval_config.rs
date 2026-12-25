//! D-06 / T-23. Keep the configuration and its product source with the open step.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::store::{
    ApprovalEnd, ApprovedAction, BlockEnd, BlockStart, ConfigProvenance, LeaseToken, RunRowKind,
    StoreError,
    admission::{CONFIG_INPUT_FORMAT, PENDING_INPUT_FORMAT},
    commit::{RowDeclaration, projection::CommitPlan},
    journal::{READABLE_JOURNAL_FORMAT_VERSION, checked_fields, content_digest},
    valid_identifier,
};

use super::{
    BlockRun,
    facts::{decode_end, decode_start, start_key},
    valid_block_id,
};

#[derive(Clone, Copy)]
pub struct ApprovalConfigScope<'a> {
    pub run: BlockRun<'a>,
    pub block_id: &'a str,
    pub call_id: &'a str,
    pub started_seq: u64,
    pub format_version: i64,
    pub action: &'a ApprovedAction,
}

pub struct ApprovalConfig {
    pub source_seq: NonZeroU64,
    pub value: Map<String, Value>,
    /// The historical input's product generation, verified against the same
    /// snapshot's enabled product. Adapters recheck it at external dispatch.
    pub provenance: ConfigProvenance,
}

pub(crate) struct ApprovalConfigRead {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) run_id: String,
    pub(crate) lease: LeaseToken,
    pub(crate) block_id: String,
    pub(crate) call_id: String,
    pub(crate) started_seq: i64,
    format_version: i64,
    action: ApprovedAction,
}

impl TryFrom<ApprovalConfigScope<'_>> for ApprovalConfigRead {
    type Error = StoreError;

    fn try_from(scope: ApprovalConfigScope<'_>) -> Result<Self, StoreError> {
        let run = scope.run;
        if ![run.session_id, run.agent_id, run.run_id, scope.call_id]
            .into_iter()
            .all(valid_identifier)
            || !valid_block_id(scope.block_id)
        {
            return Err(StoreError::InvalidIdentity);
        }
        if !(1..=READABLE_JOURNAL_FORMAT_VERSION).contains(&scope.format_version) {
            return Err(StoreError::UnsupportedJournalFormat);
        }
        let started_seq = i64::try_from(scope.started_seq)
            .ok()
            .filter(|&seq| seq > 0)
            .ok_or(StoreError::InconsistentState)?;
        Ok(Self {
            session_id: run.session_id.into(),
            agent_id: run.agent_id.into(),
            run_id: run.run_id.into(),
            lease: run.lease.clone(),
            block_id: scope.block_id.into(),
            call_id: scope.call_id.into(),
            started_seq,
            format_version: scope.format_version,
            action: scope.action.clone(),
        })
    }
}

/// The provider has scoped both retained approval facts to the current open
/// step, matched the undispatched tool's coordinates, and read the product row.
pub(crate) type AnchorRows = (
    String,
    i64,
    i64, // enabled product ID and generation
    String,
    String,
    i64, // start content, digest and format
    String,
    String,
    i64, // end content, digest and format
    Option<String>,
    Option<String>, // frozen configuration and digest
);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FrozenConfig {
    source_seq: NonZeroU64,
    source_principal: Option<String>,
    declaration: Map<String, Value>,
}

pub(crate) type FrozenConfigRows = std::collections::BTreeMap<u64, (String, String)>;

pub(crate) fn freeze_approvals(
    plan: &CommitPlan<'_>,
    retained: impl Fn(u64) -> bool,
    source: (i64, Option<String>, Option<String>),
) -> Result<FrozenConfigRows, StoreError> {
    let (source_seq, raw, source_principal) = source;
    let source_seq = u64::try_from(source_seq)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or(StoreError::InconsistentState)?;
    let mut declaration =
        serde_json::from_str(raw.as_deref().ok_or(StoreError::InconsistentState)?)
            .map_err(|_| StoreError::InconsistentState)?;
    let mut snapshots = FrozenConfigRows::new();
    for row in &plan.rows {
        match row.draft.kind {
            RunRowKind::ToolEnded if row.draft.content.get("workspaces").is_some() => {
                let RowDeclaration::ToolEnded {
                    workspaces: Some(workspaces),
                    ..
                } = RowDeclaration::decode(row.draft.kind, &row.draft.content)?
                else {
                    return Err(StoreError::InconsistentState);
                };
                workspaces.apply(&mut declaration)?;
            }
            RunRowKind::ApprovalStarted if retained(row.seq) => {
                if source_seq.get() >= row.seq {
                    return Err(StoreError::InconsistentState);
                }
                let frozen = FrozenConfig {
                    source_seq,
                    source_principal: source_principal.clone(),
                    declaration: declaration.clone(),
                };
                let content =
                    serde_json::to_string(&frozen).map_err(|_| StoreError::InconsistentState)?;
                snapshots.insert(row.seq, (content.clone(), content_digest(&content)));
            }
            _ => {}
        }
    }
    Ok(snapshots)
}

pub(crate) fn read_frozen_config(
    started: u64,
    product: &str,
    auth: i64,
    key: i64,
    content: Option<&str>,
    digest: Option<&str>,
) -> Result<ApprovalConfig, StoreError> {
    let content = content.ok_or(StoreError::InconsistentState)?;
    if digest != Some(content_digest(content).as_str()) {
        return Err(StoreError::InconsistentState);
    }
    let FrozenConfig {
        source_seq,
        source_principal,
        mut declaration,
    } = serde_json::from_str(content).map_err(|_| StoreError::InconsistentState)?;
    if source_seq.get() >= started {
        return Err(StoreError::InconsistentState);
    }
    let provenance = source_principal
        .as_deref()
        .and_then(|source| ConfigProvenance::verify(product, source, auth, key))
        .ok_or(StoreError::UnverifiedProduct)?;
    let value = match declaration.remove(CONFIG_INPUT_FORMAT) {
        None => declaration,
        Some(format) if format.as_i64() == Some(PENDING_INPUT_FORMAT) => {
            crate::store::catalog_config::resolve(&declaration)
                .map_err(|_| StoreError::InconsistentState)?
        }
        Some(_) => return Err(StoreError::InconsistentState),
    };
    Ok(ApprovalConfig {
        source_seq,
        value,
        provenance,
    })
}

impl ApprovalConfigRead {
    pub(crate) fn start_key(&self) -> String {
        start_key(&self.block_id)
    }

    pub(crate) fn validate_anchor(&self, row: &AnchorRows) -> Result<(), StoreError> {
        if row.5 != self.format_version {
            return Err(StoreError::InconsistentState);
        }
        checked_fields(&row.3, &row.4, row.5)?;
        checked_fields(&row.6, &row.7, row.8)?;
        let read = |content: &str| {
            serde_json::from_str::<Value>(content).map_err(|_| StoreError::InconsistentState)
        };
        let start = read(&row.3)?;
        let end = read(&row.6)?;
        let (block, call, start) = decode_start(RunRowKind::ApprovalStarted, &start)
            .map_err(|_| StoreError::InconsistentState)?;
        let (end_block, end_call, decision) = decode_end(RunRowKind::ApprovalEnded, &end)
            .map_err(|_| StoreError::InconsistentState)?;
        if block != self.block_id || call != self.call_id || end_block != block || end_call != call
        {
            return Err(StoreError::InconsistentState);
        }
        let BlockStart::Approval {
            action, reviewer, ..
        } = start
        else {
            return Err(StoreError::InconsistentState);
        };
        let BlockEnd::Approval(ApprovalEnd::Approved { review, .. }) = decision else {
            return Err(StoreError::RequestConflict);
        };
        if action != self.action || review.is_some() != (reviewer == super::ApprovalReviewer::Ai) {
            return Err(StoreError::InconsistentState);
        }
        Ok(())
    }

    pub(crate) fn restore(&self, row: AnchorRows) -> Result<ApprovalConfig, StoreError> {
        self.validate_anchor(&row)?;
        read_frozen_config(
            self.started_seq as u64,
            &row.0,
            row.1,
            row.2,
            row.9.as_deref(),
            row.10.as_deref(),
        )
    }
}
