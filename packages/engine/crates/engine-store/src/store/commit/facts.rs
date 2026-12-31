use std::{collections::BTreeMap, num::NonZeroU64, ops::RangeInclusive};

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::store::{
    BlockCheckpoint, ClosedStepSnapshot, CommittedTool, CommittedToolState, OpenStepSnapshot,
    ReplayReceipt, RunVersion, StoreError,
    archive::ArchiveFact,
    blocking::facts::{decode_end, decode_start, start_key},
    delivery::PreparedToolDelivery,
    journal::{READABLE_JOURNAL_FORMAT_VERSION, content_digest},
};

use super::{
    PreparedRow, PreparedRunCommit, RowDeclaration, RunRowKind,
    projection::{OpenPointers, valid_tool_end},
};

pub(crate) struct StoredFact {
    pub(crate) seq: u64,
    pub(crate) run_id: Option<String>,
    pub(crate) kind: String,
    pub(crate) step: Option<u64>,
    pub(crate) source_key: Option<String>,
    pub(crate) format: i64,
    pub(crate) content: String,
    pub(crate) digest: String,
    pub(crate) occurred_at: f64,
}

impl StoredFact {
    pub(crate) fn verify(&self) -> Result<(), StoreError> {
        if !(1..=READABLE_JOURNAL_FORMAT_VERSION).contains(&self.format) {
            return Err(StoreError::UnsupportedJournalFormat);
        }
        if content_digest(&self.content) != self.digest {
            return Err(StoreError::InconsistentState);
        }
        Ok(())
    }
}

pub(crate) struct ReplayAnchor {
    pub(crate) run_id: Option<String>,
    pub(crate) seq: u64,
    pub(crate) first_seq: Option<u64>,
    pub(crate) revision: Option<u64>,
}

impl ReplayAnchor {
    pub(crate) fn batch_range(
        &self,
        run_id: &str,
        count: usize,
    ) -> Result<RangeInclusive<u64>, StoreError> {
        let (Some(first), Some(_)) = (self.first_seq, self.revision) else {
            return Err(StoreError::RequestConflict);
        };
        let length = u64::try_from(count).map_err(|_| StoreError::InconsistentState)?;
        if self.run_id.as_deref() != Some(run_id)
            || first == 0
            || length == 0
            || self.seq.checked_sub(length - 1) != Some(first)
        {
            return Err(StoreError::RequestConflict);
        }
        Ok(first..=self.seq)
    }

    fn receipt(&self, first: u64, preceding: Option<u64>) -> Result<ReplayReceipt, StoreError> {
        let first_seq = NonZeroU64::new(first).ok_or(StoreError::InconsistentState)?;
        let preceding = match preceding {
            None => None,
            Some(seq) if seq < first => NonZeroU64::new(seq),
            Some(_) => return Err(StoreError::InconsistentState),
        };
        Ok(ReplayReceipt {
            version: RunVersion {
                revision: self.revision.ok_or(StoreError::InconsistentState)?,
                journal_seq: self.seq,
            },
            first_seq,
            preceding,
        })
    }
}

pub(crate) struct ArchivedRunBatch<'a> {
    pub(crate) rows: &'a [ArchiveFact],
    pub(crate) source_key: &'a str,
    pub(crate) version: RunVersion,
    pub(crate) first_seq: u64,
    pub(crate) preceding: Option<u64>,
}

pub(crate) fn archived_run_batches(
    facts: &[ArchiveFact],
) -> Result<Vec<ArchivedRunBatch<'_>>, StoreError> {
    let unsigned = |value| u64::try_from(value).map_err(|_| StoreError::InconsistentState);
    let is_run_row = |kind: &str| RunRowKind::ALL.iter().any(|value| value.name() == kind);
    let mut batches = Vec::new();
    let mut previous_end = None;
    for (index, last) in facts.iter().enumerate() {
        if last.imported || !is_run_row(&last.kind) {
            continue;
        }
        let (first_seq, revision) = match (last.commit_first_seq, last.commit_revision) {
            (None, None) => continue,
            (Some(first), Some(revision)) => (unsigned(first)?, unsigned(revision)?),
            _ => return Err(StoreError::InconsistentState),
        };
        let last_seq = unsigned(last.seq)?;
        let count = last_seq
            .checked_sub(first_seq)
            .and_then(|distance| distance.checked_add(1))
            .and_then(|count| usize::try_from(count).ok())
            .filter(|_| first_seq > 0)
            .ok_or(StoreError::InconsistentState)?;
        let first_index = (index + 1)
            .checked_sub(count)
            .ok_or(StoreError::InconsistentState)?;
        if previous_end.is_some_and(|end| first_index <= end) {
            return Err(StoreError::InconsistentState);
        }
        let run_id = last
            .run_id
            .as_deref()
            .ok_or(StoreError::InconsistentState)?;
        let rows = &facts[first_index..=index];
        for (seq, fact) in (first_seq..=last_seq).zip(rows) {
            if fact.imported
                || unsigned(fact.seq)? != seq
                || fact.run_id.as_deref() != Some(run_id)
                || !is_run_row(&fact.kind)
                || fact.source_key.is_none()
            {
                return Err(StoreError::InconsistentState);
            }
        }
        batches.push(ArchivedRunBatch {
            rows,
            source_key: last
                .source_key
                .as_deref()
                .ok_or(StoreError::InconsistentState)?,
            version: RunVersion {
                revision,
                journal_seq: last_seq,
            },
            first_seq,
            preceding: first_index
                .checked_sub(1)
                .map(|i| unsigned(facts[i].seq))
                .transpose()?,
        });
        previous_end = Some(index);
    }
    Ok(batches)
}

pub(crate) fn prepared_run_batch_digest<'a>(
    rows: impl IntoIterator<Item = &'a PreparedRow>,
    delivery: Option<&PreparedToolDelivery>,
) -> [u8; 32] {
    run_batch_digest(rows.into_iter().map(|row| {
        let declaration = delivery
            .filter(|delivery| {
                row.kind == RunRowKind::ToolDispatched && row.source_key == delivery.source_key
            })
            .map(|delivery| delivery.digest.as_str());
        (
            row.kind.name(),
            row.source_key.as_str(),
            row.serialized.as_str(),
            declaration,
        )
    }))
}

/// Compute the same digest for a prepared write or for canonical facts at
/// their original positions during archive restoration.
pub(crate) fn run_batch_digest<'a>(
    rows: impl IntoIterator<Item = (&'a str, &'a str, &'a str, Option<&'a str>)>,
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"anywhere:run-batch:v1\0");
    for (kind, source_key, canonical_content, delivery_digest) in rows {
        // Run totals are derived at commit, not part of the original request identity.
        let original = (kind == "run.ended").then(|| {
            let mut body = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(canonical_content).ok()?;
            body.remove("usage")?;
            Some(crate::store::journal::canonical_object(&body))
        }).flatten();
        for field in [kind, source_key, original.as_deref().unwrap_or(canonical_content)] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        digest.update([u8::from(delivery_digest.is_some())]);
        if let Some(declaration) = delivery_digest {
            digest.update((declaration.len() as u64).to_be_bytes());
            digest.update(declaration.as_bytes());
        }
    }
    digest.finalize().into()
}

pub(crate) fn verify_projected_replay(
    run_id: &str,
    row_count: usize,
    anchor: &ReplayAnchor,
    preceding: Option<u64>,
    stored_digest: &[u8; 32],
    expected_digest: &[u8; 32],
) -> Result<ReplayReceipt, StoreError> {
    let range = anchor.batch_range(run_id, row_count)?;
    if stored_digest != expected_digest {
        return Err(StoreError::RequestConflict);
    }
    anchor.receipt(*range.start(), preceding)
}

/// Verify the persisted digest, including the deterministic step end that a
/// terminal-only failure can add. No extra read or lease is needed on replay.
pub(crate) fn verify_prepared_replay(
    request: &PreparedRunCommit,
    anchor: &ReplayAnchor,
    preceding: Option<u64>,
    digest: &[u8; 32],
    delivery: Option<&PreparedToolDelivery>,
) -> Result<ReplayReceipt, StoreError> {
    let result = verify_projected_replay(
        &request.run_id,
        request.rows.len(),
        anchor,
        preceding,
        digest,
        &prepared_run_batch_digest(&request.rows, delivery),
    );
    if matches!(result, Err(StoreError::RequestConflict))
        && let Some(step_end) = request.failed_step_end(delivery)?
    {
        return verify_projected_replay(
            &request.run_id,
            2,
            anchor,
            preceding,
            digest,
            &prepared_run_batch_digest([&step_end, &request.rows[0]], None),
        );
    }
    result
}

#[cfg(test)]
mod projected_replay_tests {
    use super::*;
    use crate::store::{
        LeaseToken, RunCommit, RunCommitRow, RunVersion, commit::SYNTHETIC_ROW_SOURCE,
        delivery::ToolDeliveryAction,
    };

    fn prepared_row(kind: RunRowKind, source_key: &str, content: &str) -> PreparedRow {
        PreparedRow::try_from(&RunCommitRow {
            kind,
            source_key: source_key.to_owned(),
            content: serde_json::from_str(content).unwrap(),
        })
        .unwrap()
    }

    #[test]
    fn projected_replay_digest_uses_the_prepared_rows_in_order() {
        let canonical = r#"{"outer":{"a":1,"z":2}}"#;
        let begin = RunRowKind::StepStarted;
        let end = RunRowKind::StepEnded;
        let digest = |first, last| prepared_run_batch_digest(&[first, last], None);
        let original = digest(
            prepared_row(begin, "a", canonical),
            prepared_row(end, "b", "{}"),
        );
        assert_eq!(
            original,
            digest(
                prepared_row(begin, "a", r#"{"outer":{"z":2,"a":1}}"#),
                prepared_row(end, "b", "{}"),
            ),
        );
        for different in [
            digest(
                prepared_row(end, "b", "{}"),
                prepared_row(begin, "a", canonical),
            ),
            digest(
                prepared_row(end, "a", canonical),
                prepared_row(end, "b", "{}"),
            ),
            digest(
                prepared_row(begin, "a ", canonical),
                prepared_row(end, "b", "{}"),
            ),
            digest(
                prepared_row(begin, "a", r#"{"outer":{"a":2,"z":2}}"#),
                prepared_row(end, "b", "{}"),
            ),
        ] {
            assert_ne!(original, different);
        }
    }

    #[test]
    fn projected_replay_digest_binds_the_delivery_to_its_dispatch() {
        let rows = [
            prepared_row(RunRowKind::ToolDispatched, "one", r#"{"call_id":"one"}"#),
            prepared_row(RunRowKind::ToolDispatched, "two", r#"{"call_id":"two"}"#),
        ];
        let delivery = |source_key: &str, digest: &str| PreparedToolDelivery {
            source_key: source_key.to_owned(),
            digest: digest.to_owned(),
            action: ToolDeliveryAction::StopSubagent {
                child_agent_id: "child".to_owned(),
            },
            call_id: source_key.to_owned(),
            child_id: None,
        };
        let original = prepared_run_batch_digest(&rows, Some(&delivery("one", "action-digest")));
        assert_eq!(
            original,
            run_batch_digest([
                (
                    "tool.dispatched",
                    "one",
                    rows[0].serialized.as_str(),
                    Some("action-digest")
                ),
                ("tool.dispatched", "two", rows[1].serialized.as_str(), None),
            ]),
        );
        for different in [
            prepared_run_batch_digest(&rows, None),
            prepared_run_batch_digest(&rows, Some(&delivery("two", "action-digest"))),
            prepared_run_batch_digest(&rows, Some(&delivery("one", "different-action"))),
        ] {
            assert_ne!(original, different);
        }
    }

    #[test]
    fn projected_replay_returns_the_original_receipt_and_checks_batch_identity() {
        let anchor = ReplayAnchor {
            run_id: Some("run".to_owned()),
            seq: 13,
            first_seq: Some(12),
            revision: Some(4),
        };
        let digest = [1; 32];
        let changed = [2; 32];
        let occupied_by_non_batch = ReplayAnchor {
            run_id: Some("run".to_owned()),
            first_seq: None,
            ..anchor
        };
        let receipt = verify_projected_replay("run", 2, &anchor, Some(7), &digest, &digest)
            .expect("the exact batch returns its committed position");
        assert_eq!(
            receipt,
            ReplayReceipt {
                version: RunVersion {
                    revision: 4,
                    journal_seq: 13
                },
                first_seq: NonZeroU64::new(12).unwrap(),
                preceding: NonZeroU64::new(7),
            },
        );
        for result in [
            verify_projected_replay("other-run", 2, &anchor, Some(7), &digest, &digest),
            verify_projected_replay("run", 1, &anchor, Some(7), &digest, &digest),
            verify_projected_replay("run", 2, &anchor, Some(7), &digest, &changed),
            verify_projected_replay("run", 2, &occupied_by_non_batch, Some(7), &digest, &digest),
        ] {
            assert!(matches!(result, Err(StoreError::RequestConflict)));
        }
        assert!(matches!(
            verify_projected_replay("run", 2, &anchor, Some(12), &digest, &digest),
            Err(StoreError::InconsistentState),
        ));
    }

    // A caller's explicit `[StepEnded, RunEnded]` batch and the step end the
    // Store derives for a terminal-only failure must stay two distinguishable
    // things even when both end in the same terminal key. The derived row's
    // key is minted in the Store-owned namespace, which a caller cannot submit
    // under, so neither can be mistaken for an exact replay of the other.

    fn terminal_only(run_id: &str, terminal_key: &str) -> PreparedRunCommit {
        let rows = [RunCommitRow {
            kind: RunRowKind::RunEnded,
            source_key: terminal_key.to_owned(),
            content: serde_json::from_str(r#"{"outcome":"failed"}"#).unwrap(),
        }];
        PreparedRunCommit::with_block_ends(RunCommit {
            product_id: "product",
            session_id: "session",
            agent_id: "agent",
            run_id,
            lease: &LeaseToken("lease".to_owned()),
            expected: RunVersion {
                revision: 1,
                journal_seq: 1,
            },
            rows: &rows,
        })
        .unwrap()
    }

    /// Everything the Store records for one committed batch: its anchor on the
    /// last row and the digest of the rows it actually wrote.
    fn committed(
        request: &PreparedRunCommit,
        rows: Option<&[PreparedRow]>,
    ) -> (ReplayAnchor, [u8; 32]) {
        let written = rows.unwrap_or(&request.rows);
        let count = written.len() as u64;
        (
            ReplayAnchor {
                run_id: Some(request.run_id.clone()),
                seq: 10,
                first_seq: Some(10 - count + 1),
                revision: Some(1),
            },
            prepared_run_batch_digest(written, None),
        )
    }

    /// Negative: the caller explicitly committed two rows whose step end carries
    /// the bare `failure-step-end:<digest>` key, the shape the Store's own
    /// derivation used to produce. A later terminal-only request with the same
    /// terminal key is not that batch and must not replay it.
    #[test]
    fn terminal_only_replay_does_not_match_a_callers_explicit_two_row_batch() {
        let terminal_key = "terminal";
        let bare = format!(
            "failure-step-end:{:x}",
            Sha256::digest(terminal_key.as_bytes())
        );
        let explicit = [
            RunCommitRow {
                kind: RunRowKind::StepEnded,
                source_key: bare,
                content: serde_json::from_str(r#"{"outcome":"failed"}"#).unwrap(),
            },
            RunCommitRow {
                kind: RunRowKind::RunEnded,
                source_key: terminal_key.to_owned(),
                content: serde_json::from_str(r#"{"outcome":"failed"}"#).unwrap(),
            },
        ];
        let request = PreparedRunCommit::with_block_ends(RunCommit {
            product_id: "product",
            session_id: "session",
            agent_id: "agent",
            run_id: "run",
            lease: &LeaseToken("lease".to_owned()),
            expected: RunVersion {
                revision: 1,
                journal_seq: 1,
            },
            rows: &explicit,
        })
        .expect("a caller's explicit two-row batch is a valid draft");
        let (anchor, stored) = committed(&request, None);
        // Its own exact replay still confirms.
        verify_prepared_replay(&request, &anchor, None, &stored, None)
            .expect("the caller's own batch replays exactly");

        let later = terminal_only("run", terminal_key);
        let replayed = verify_prepared_replay(&later, &anchor, None, &stored, None);
        assert!(
            matches!(replayed, Err(StoreError::RequestConflict)),
            "a terminal-only request is not an exact replay of the caller's two-row batch: {replayed:?}",
        );
    }

    /// The control for the negative above: the same terminal-only request does
    /// replay a batch the Store itself synthesized the step end for. If this
    /// ever failed, the negative would pass for the wrong reason (a derivation
    /// that matches nothing at all) rather than because the shapes are apart.
    #[test]
    fn terminal_only_replay_still_confirms_the_store_synthesized_batch() {
        let request = terminal_only("run", "terminal");
        let step_end = request
            .fresh_step_end(Some(8), None)
            .unwrap()
            .expect("a failed terminal derives a step end");
        assert_eq!(step_end.kind, RunRowKind::StepEnded);
        assert_eq!(step_end.content["outcome"], "failed");
        assert_eq!(request.rows.len(), 1);
        assert!(step_end.source_key.starts_with(SYNTHETIC_ROW_SOURCE));
        let (anchor, stored) = committed(&request, Some(&[step_end, request.rows[0].clone()]));
        let receipt = verify_prepared_replay(&request, &anchor, None, &stored, None)
            .expect("the terminal-only request replays the synthesized batch");
        assert_eq!(
            receipt.first_seq.get(),
            9,
            "the stored batch is the two derived rows"
        );
    }

    #[test]
    fn only_a_failed_terminal_alone_can_supply_a_missing_open_step_end() {
        let mut request = terminal_only("run", "terminal");
        assert!(request.fresh_step_end(None, None).unwrap().is_none());
        let delivery = PreparedToolDelivery {
            source_key: "dispatch".into(),
            digest: "action".into(),
            action: ToolDeliveryAction::StopSubagent {
                child_agent_id: "child".into(),
            },
            call_id: "call".into(),
            child_id: None,
        };
        assert!(
            request
                .fresh_step_end(Some(8), Some(&delivery))
                .unwrap()
                .is_none()
        );
        for outcome in ["completed", "interrupted"] {
            let content = format!(r#"{{"outcome":"{outcome}"}}"#);
            request.rows[0] = prepared_row(RunRowKind::RunEnded, "terminal", &content);
            assert!(request.fresh_step_end(Some(8), None).unwrap().is_none());
        }
        let mut explicit = terminal_only("run", "terminal");
        explicit.rows.insert(
            0,
            prepared_row(RunRowKind::StepEnded, "step", r#"{"outcome":"failed"}"#),
        );
        assert!(explicit.fresh_step_end(Some(8), None).unwrap().is_none());
    }

    /// Negative: a caller cannot submit a row keyed in the Store-owned
    /// namespace at all, so a batch shaped exactly like the synthesized one is
    /// refused at the draft gate instead of colliding with a stored synthesis.
    #[test]
    fn a_caller_cannot_submit_the_store_owned_source_namespace() {
        let synthesized = terminal_only("run", "terminal")
            .fresh_step_end(Some(8), None)
            .unwrap()
            .unwrap();
        let key = synthesized.source_key.clone();
        assert_ne!(
            key,
            format!("failure-step-end:{:x}", Sha256::digest(b"terminal"))
        );
        for kind in [RunRowKind::StepEnded, RunRowKind::RunEnded] {
            let rows = [RunCommitRow {
                kind,
                source_key: key.clone(),
                content: serde_json::from_str(r#"{"outcome":"failed"}"#).unwrap(),
            }];
            let result = PreparedRunCommit::with_block_ends(RunCommit {
                product_id: "product",
                session_id: "session",
                agent_id: "agent",
                run_id: "run",
                lease: &LeaseToken("lease".to_owned()),
                expected: RunVersion {
                    revision: 1,
                    journal_seq: 1,
                },
                rows: &rows,
            });
            assert!(
                matches!(result, Err(StoreError::InvalidIdentity)),
                "{kind:?} under the reserved prefix must be refused"
            );
        }
        // The refusal is about the prefix, not the character set: the same key
        // with the prefix removed is an ordinary, acceptable identifier.
        assert!(crate::store::valid_identifier(&key));
        assert!(crate::store::valid_identifier(
            &key[SYNTHETIC_ROW_SOURCE.len()..]
        ));
    }
}

pub(crate) fn snapshot_sequences(
    open: Option<&OpenPointers>,
    last_step_end: Option<u64>,
) -> Vec<u64> {
    let mut seqs = Vec::new();
    visit_snapshot_facts(open, last_step_end, |seq, _| seqs.push(seq));
    seqs
}

/// Readers and writers must agree on the exact fact behind each pointer.
pub(crate) fn visit_snapshot_facts(
    open: Option<&OpenPointers>,
    last_step_end: Option<u64>,
    mut visit: impl FnMut(u64, RunRowKind),
) {
    if let Some(seq) = last_step_end {
        visit(seq, RunRowKind::StepEnded);
    }
    let Some(open) = open else { return };
    visit(open.model_seq, RunRowKind::ModelCall);
    for tool in &open.tools {
        if let Some(seq) = tool.ended {
            visit(seq, RunRowKind::ToolEnded);
            continue;
        }
        if let Some(seq) = tool.dispatched {
            visit(seq, RunRowKind::ToolDispatched);
        }
        if let Some(block) = &tool.block {
            let (start, end) = if block.block.kind.is_approval() {
                if tool.dispatched.is_some() {
                    continue;
                }
                (RunRowKind::ApprovalStarted, RunRowKind::ApprovalEnded)
            } else {
                (RunRowKind::WaitStarted, RunRowKind::WaitEnded)
            };
            visit(block.started, start);
            if let Some(answer) = &block.ended {
                visit(answer.seq, end);
            }
        }
    }
}

pub(crate) fn step_snapshot(
    run_id: &str,
    step: u64,
    open: Option<OpenPointers>,
    last_step_end: Option<u64>,
    facts: impl IntoIterator<Item = StoredFact>,
) -> Result<(Option<OpenStepSnapshot>, Option<ClosedStepSnapshot>), StoreError> {
    let mut facts = facts
        .into_iter()
        .map(|fact| (fact.seq, fact))
        .collect::<BTreeMap<_, _>>();
    let mut read = |seq, number, kind: RunRowKind| {
        let fact = facts.remove(&seq).ok_or(StoreError::InconsistentState)?;
        if fact.run_id.as_deref() != Some(run_id)
            || fact.step != Some(number)
            || fact.kind != kind.name()
        {
            return Err(StoreError::InconsistentState);
        }
        fact.verify()?;
        let content = serde_json::from_str::<Value>(&fact.content)
            .map_err(|_| StoreError::InconsistentState)?;
        Ok((content, fact.format, fact.source_key, fact.occurred_at))
    };
    let closed_number = step
        .checked_sub(u64::from(open.is_some()))
        .ok_or(StoreError::InconsistentState)?;
    let closed = match (last_step_end, NonZeroU64::new(closed_number)) {
        (None, None) => None,
        (Some(seq), Some(number)) => {
            let (content, _, _, _) = read(seq, number.get(), RunRowKind::StepEnded)?;
            RowDeclaration::decode(RunRowKind::StepEnded, &content)
                .map_err(|_| StoreError::InconsistentState)?;
            let Value::Object(content) = content else {
                return Err(StoreError::InconsistentState);
            };
            Some(ClosedStepSnapshot { number, content })
        }
        _ => return Err(StoreError::InconsistentState),
    };
    let Some(open) = open else {
        return Ok((None, closed));
    };
    let (model, _, _, model_occurred_at) = read(open.model_seq, step, RunRowKind::ModelCall)?;
    let RowDeclaration::ModelCall {
        outcome,
        reply,
        calls,
    } = RowDeclaration::decode(RunRowKind::ModelCall, &model)
        .map_err(|_| StoreError::InconsistentState)?
    else {
        return Err(StoreError::InconsistentState);
    };
    if outcome != open.outcome
        || !calls
            .iter()
            .copied()
            .eq(open.tools.iter().map(|tool| tool.call_id.as_str()))
    {
        return Err(StoreError::InconsistentState);
    }
    let mut tools = Vec::with_capacity(open.tools.len());
    let mut completed = Vec::new();
    for tool in open.tools {
        let dispatch = tool
            .dispatched
            .filter(|_| tool.ended.is_none())
            .map(|seq| {
                let (content, _, _, occurred_at) = read(seq, step, RunRowKind::ToolDispatched)?;
                let RowDeclaration::ToolDispatched { call_id } =
                    RowDeclaration::decode(RunRowKind::ToolDispatched, &content)
                        .map_err(|_| StoreError::InconsistentState)?
                else {
                    return Err(StoreError::InconsistentState);
                };
                if call_id != tool.call_id {
                    return Err(StoreError::InconsistentState);
                }
                Ok((content, occurred_at))
            })
            .transpose()?;
        let dispatch_timing =
            dispatch.as_ref().map(
                |(_, occurred_at)| super::super::run::CommittedToolDispatch {
                    started_at: (occurred_at.is_finite() && *occurred_at > 0.0)
                        .then_some(*occurred_at),
                },
            );
        let state = if let Some(seq) = tool.ended {
            let (result, _, _, occurred_at) = read(seq, step, RunRowKind::ToolEnded)?;
            let RowDeclaration::ToolEnded {
                call_id,
                outcome,
                interruption,
                message,
                ..
            } = RowDeclaration::decode(RunRowKind::ToolEnded, &result)
                .map_err(|_| StoreError::InconsistentState)?
            else {
                return Err(StoreError::InconsistentState);
            };
            if call_id != tool.call_id
                || !valid_tool_end(outcome, interruption, tool.dispatched.is_some())
            {
                return Err(StoreError::InconsistentState);
            }
            let mut message = message.clone();
            super::projection::stamp_context_message(&mut message, occurred_at);
            completed.push((seq, message.clone()));
            CommittedToolState::Ended { message }
        } else if let Some(block) = tool
            .block
            .as_ref()
            .filter(|block| !block.block.kind.is_approval() || tool.dispatched.is_none())
        {
            let (start_kind, end_kind) = if block.block.kind.is_approval() {
                (RunRowKind::ApprovalStarted, RunRowKind::ApprovalEnded)
            } else {
                (RunRowKind::WaitStarted, RunRowKind::WaitEnded)
            };
            let (content, format_version, source, _) = read(block.started, step, start_kind)?;
            let (block_id, call_id, start) =
                decode_start(start_kind, &content).map_err(|_| StoreError::InconsistentState)?;
            if source.as_deref() != Some(&start_key(block_id))
                || !block.matches_start(block_id, call_id, &start)
                || call_id != tool.call_id
            {
                return Err(StoreError::InconsistentState);
            }
            let end = block
                .ended
                .as_ref()
                .map(|end| {
                    let (content, _, source, _) = read(end.seq, step, end_kind)?;
                    let (ended_id, ended_call, end) = decode_end(end_kind, &content)
                        .map_err(|_| StoreError::InconsistentState)?;
                    if source.as_deref() != Some(block_id)
                        || !block.matches_end(ended_id, ended_call, &end)
                    {
                        return Err(StoreError::InconsistentState);
                    }
                    Ok(end)
                })
                .transpose()?;
            CommittedToolState::Blocked {
                block: Box::new(BlockCheckpoint {
                    block_id: block_id.to_owned(),
                    started_seq: block.started,
                    format_version,
                    start,
                    end,
                }),
            }
        } else if let Some((content, _)) = dispatch {
            CommittedToolState::Dispatched { content }
        } else {
            CommittedToolState::Pending
        };
        tools.push(CommittedTool {
            call_id: tool.call_id,
            rewrite: tool.rewrite,
            dispatch: dispatch_timing,
            state,
        });
    }
    completed.sort_unstable_by_key(|(seq, _)| *seq);
    let mut reply = reply.cloned();
    if let Some(reply) = &mut reply {
        super::projection::stamp_context_message(reply, model_occurred_at);
    }
    Ok((
        Some(OpenStepSnapshot {
            model_outcome: outcome,
            reply,
            tools,
            completed_tools: completed.into_iter().map(|(_, message)| message).collect(),
        }),
        closed,
    ))
}
