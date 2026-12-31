//! Durable rows derived from a validated commit. Database adapters choose
//! the statement format and clock, not which facts belong in a projection.
use super::{
    PreparedRunCommit, RunRowKind, RunVersion,
    facts::visit_snapshot_facts,
    projection::{CommitPlan, FoldedRow},
};
use crate::store::{
    ContextCoordinate, ENVIRONMENT_SOURCE, StoreError,
    tool_sources::{CatalogueCommit, CatalogueConfig, ToolSourceSummaries},
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU64,
};

/// SV-10, V-20. Multiple writes to a child in one transaction share one
/// parent revision, including a failed start after the initial projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParentAdvance {
    First,
    AlreadyAdvanced,
}

impl ParentAdvance {
    pub(crate) fn should_raise(self, previous: RunVersion, next: RunVersion) -> bool {
        self == Self::First && previous.revision != next.revision
    }
}

#[derive(Clone, Copy)]
pub(crate) struct FactWrite<'a> {
    pub(crate) kind: &'a str,
    pub(crate) step: Option<u64>,
    pub(crate) source_key: Option<&'a str>,
    pub(crate) content: &'a str,
    pub(crate) digest: &'a str,
    pub(crate) call_id: Option<&'a str>,
    pub(crate) batch: Option<(u64, u64)>,
    pub(crate) delivery_digest: Option<&'a str>,
}

pub(crate) struct ToolStateWrite<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) key: &'a str,
    pub(crate) value: String,
    pub(crate) updated_run: &'a str,
    pub(crate) updated_step: i64,
}

pub(crate) struct ContextWrite<'a> {
    pub(crate) coordinate: ContextCoordinate,
    pub(crate) key: String,
    pub(crate) message: &'a Value,
}

impl<'r> FoldedRow<'r> {
    // Catalogue compaction is a journal-only replacement. Body and digest
    // must travel together. Only the last fact carries the replay anchor.
    pub(crate) fn journal_fact<'a>(
        &'a self,
        first_seq: u64,
        version: RunVersion,
        catalogue: &'a BTreeMap<u64, (String, String)>,
    ) -> FactWrite<'a>
    where
        'r: 'a,
    {
        let (content, digest) = catalogue
            .get(&self.seq)
            .or(self.terminal_content.as_ref())
            .map(|(body, digest)| (body.as_str(), digest.as_str()))
            .unwrap_or((&self.draft.serialized, &self.draft.digest));
        FactWrite {
            kind: self.draft.kind.name(),
            step: self.step,
            source_key: Some(&self.draft.source_key),
            content,
            digest,
            call_id: self.call_id,
            batch: (self.seq == version.journal_seq).then_some((first_seq, version.revision)),
            delivery_digest: None,
        }
    }

    pub(crate) fn context_writes(&self) -> impl Iterator<Item = ContextWrite<'r>> {
        self.context_entries()
            .map(|(coordinate, message)| ContextWrite {
                key: self.context_key(coordinate.idx),
                coordinate,
                message,
            })
    }
}

pub(crate) struct RecoveryWrites<'a, 'r> {
    pub(crate) replace: bool,
    pub(crate) retire_previous: bool,
    pub(crate) retained: HashMap<u64, RunRowKind>,
    pub(crate) new_rows: Vec<&'a FoldedRow<'r>>,
    pub(crate) freeze_approvals: bool,
}

impl PreparedRunCommit {
    pub(crate) fn resolves_tools(&self) -> bool {
        self.rows
            .iter()
            .any(|row| row.kind == RunRowKind::ToolsResolved)
    }
}

impl<'r> CommitPlan<'r> {
    // A checkpoint group only admits puts. The delta keeps every change for
    // replay, but a multi-row upsert must visit each durable key just once.
    pub(crate) fn collect_tool_puts<'a>(
        &'a self,
        session_id: &'a str,
        agent_id: &'a str,
        out: &mut Vec<ToolStateWrite<'a>>,
    ) -> Result<(), StoreError> {
        let changes = &self.delta.tool_state;
        let mut seen = std::collections::HashSet::new();
        for change in changes.iter().rev() {
            let entry = change.entry.as_ref().ok_or(StoreError::InconsistentState)?;
            if changes.len() > 1 && !seen.insert(change.key.as_str()) {
                continue;
            }
            out.push(ToolStateWrite {
                session_id,
                agent_id,
                key: &change.key,
                value: entry.value.to_string(),
                updated_run: &entry.updated_run,
                updated_step: i64::try_from(entry.updated_step)
                    .map_err(|_| StoreError::InconsistentState)?,
            });
        }
        Ok(())
    }

    // The locked source reference and configuration must come from the same
    // snapshot as the summaries. Ordinary steps do not need either document.
    pub(crate) fn catalogue(
        &self,
        raw: Option<&str>,
        config: Option<&str>,
        mcp_source: Option<NonZeroU64>,
    ) -> Result<CatalogueCommit, StoreError> {
        if self.delta.tool_sources.is_empty() {
            return Ok(CatalogueCommit::default());
        }
        let source = mcp_source
            .map(|seq| {
                CatalogueConfig::from_projection(seq, config.ok_or(StoreError::InconsistentState)?)
            })
            .transpose()?;
        ToolSourceSummaries::plan(raw, &self.rows, source.as_ref())
    }

    // Only a positive, transaction-local probe for the complete set can
    // replace the ordinary call-identity lookup. Never reuse across commits.
    pub(crate) fn unchecked_calls(&self, confirmed_unused: Option<&str>) -> &[&'r str] {
        if matches!(self.model_call_ids.as_slice(), [call] if Some(*call) == confirmed_unused) {
            &[]
        } else {
            &self.model_call_ids
        }
    }

    // A terminal clears recovery, a step change replaces it. Within the
    // same step the old model/dispatch survives but must not be reinserted.
    pub(crate) fn recovery_writes(
        &self,
        had_open: bool,
        previous_end: Option<u64>,
    ) -> RecoveryWrites<'_, 'r> {
        let replace = self.terminal.is_some() || self.last_step_end != previous_end;
        let mut retained = HashMap::new();
        if self.terminal.is_none() {
            visit_snapshot_facts(self.open.as_ref(), self.last_step_end, |seq, kind| {
                retained.insert(seq, kind);
            });
        }
        let new_rows: Vec<_> = self
            .rows
            .iter()
            .filter(|row| retained.contains_key(&row.seq))
            .collect();
        let freeze_approvals = new_rows
            .iter()
            .any(|row| row.draft.kind == RunRowKind::ApprovalStarted);
        RecoveryWrites {
            replace,
            retire_previous: replace && (had_open || previous_end.is_some()),
            retained,
            new_rows,
            freeze_approvals,
        }
    }

    pub(crate) fn environment_notice_step(
        &self,
        previous_step: u64,
        previous_notice: Option<u64>,
    ) -> Option<u64> {
        if self.terminal.is_some() || self.step != previous_step {
            None
        } else if self.rows.iter().any(|row| {
            row.draft.kind == RunRowKind::BoundaryNotice
                && row.draft.content["source"] == ENVIRONMENT_SOURCE
        }) {
            Some(self.step)
        } else {
            previous_notice
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ParentAdvance, RunVersion};

    #[test]
    fn only_the_first_child_revision_change_raises_the_parent() {
        let previous = RunVersion {
            revision: 4,
            journal_seq: 10,
        };
        let journal_only = RunVersion {
            revision: 4,
            journal_seq: 11,
        };
        let changed = RunVersion {
            revision: 5,
            journal_seq: 12,
        };

        assert!(!ParentAdvance::First.should_raise(previous, journal_only));
        assert!(ParentAdvance::First.should_raise(journal_only, changed));
        assert!(!ParentAdvance::AlreadyAdvanced.should_raise(journal_only, changed));
        assert!(!ParentAdvance::AlreadyAdvanced.should_raise(previous, journal_only));
    }
}
