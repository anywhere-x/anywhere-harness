use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::Value;

use crate::store::{
    ReplayReceipt, RunRowKind, RunVersion, StoreError,
    archive::ArchiveFact,
    commit::{
        PreparedRow, PreparedRunCommit,
        facts::{ReplayAnchor, archived_run_batches, prepared_run_batch_digest, run_batch_digest, verify_prepared_replay},
    },
    delivery::PreparedToolDelivery,
};

use super::{optional_sequence, required_sequence, sql_sequence};

pub(super) fn confirm(
    tx: &Transaction<'_>,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Result<Option<ReplayReceipt>, StoreError> {
    let last = request.rows.last().ok_or(StoreError::RequestConflict)?;
    let identity = tx.prepare_cached(
        "SELECT run_id, seq, first_seq, revision, preceding_seq, batch_digest
         FROM run_source_identity
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND source_key = ?4
           AND EXISTS (SELECT 1 FROM view_agent
                       WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3)",
    )?.query_row(
        params![request.product_id, request.session_id, request.agent_id, last.source_key],
        |row| Ok((
            ReplayAnchor {
                run_id: row.get(0)?,
                seq: required_sequence(row, 1)?,
                first_seq: optional_sequence(row, 2)?,
                revision: optional_sequence(row, 3)?,
            },
            optional_sequence(row, 4)?,
            row.get::<_, Option<Vec<u8>>>(5)?,
        )),
    ).optional()?;
    let Some((anchor, preceding, stored)) = identity else {
        return Ok(None);
    };
    let digest: [u8; 32] = stored.ok_or(StoreError::RequestConflict)?
        .try_into().map_err(|_| StoreError::InconsistentState)?;
    verify_prepared_replay(request, &anchor, preceding, &digest, delivery).map(Some)
}

pub(super) fn record(
    tx: &Transaction<'_>,
    product_id: &str,
    target: super::Target<'_>,
    rows: &[PreparedRow],
    delivery: Option<&PreparedToolDelivery>,
    version: RunVersion,
    first_seq: u64,
    preceding: u64,
) -> Result<(), StoreError> {
    let last = rows.last().ok_or(StoreError::InconsistentState)?;
    write_receipt(
        tx, product_id, target, &last.source_key, version, first_seq,
        (preceding != 0).then_some(preceding), &prepared_run_batch_digest(rows, delivery),
    )
}

fn write_receipt(
    tx: &Transaction<'_>,
    product_id: &str,
    target: super::Target<'_>,
    source_key: &str,
    version: RunVersion,
    first_seq: u64,
    preceding: Option<u64>,
    digest: &[u8; 32],
) -> Result<(), StoreError> {
    let updated = tx.prepare_cached(
        "UPDATE run_source_identity
         SET first_seq = ?6, revision = ?7, preceding_seq = ?8, batch_digest = ?9
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND source_key = ?4
           AND seq = ?5 AND batch_digest IS NULL",
    )?.execute(params![
        product_id, target.session_id, target.agent_id, source_key,
        sql_sequence(version.journal_seq)?, sql_sequence(first_seq)?, sql_sequence(version.revision)?,
        preceding.map(sql_sequence).transpose()?, digest.as_slice(),
    ])?;
    if updated == 1 { Ok(()) } else { Err(StoreError::InconsistentState) }
}

pub(in crate::providers::sqlite) fn restore(
    tx: &Transaction<'_>,
    product_id: &str,
    target: super::Target<'_>,
    facts: &[ArchiveFact],
) -> Result<(), StoreError> {
    for batch in archived_run_batches(facts)? {
        let mut rows = Vec::with_capacity(batch.rows.len());
        for (seq, fact) in (batch.first_seq..).zip(batch.rows) {
            let source_key = fact.source_key.as_deref().ok_or(StoreError::InconsistentState)?;
            let content = restored_content(tx, product_id, target, seq, fact)?;
            rows.push((fact.kind.as_str(), source_key, content, fact.delivery_digest.as_deref()));
        }
        let digest = run_batch_digest(rows.iter().map(|(kind, source, content, delivery)| {
            (*kind, *source, content.as_ref(), *delivery)
        }));
        write_receipt(
            tx, product_id, target, batch.source_key, batch.version, batch.first_seq,
            batch.preceding, &digest,
        )?;
    }
    Ok(())
}

fn restored_content<'a>(
    tx: &Transaction<'_>,
    product_id: &str,
    target: super::Target<'_>,
    seq: u64,
    fact: &'a ArchiveFact,
) -> Result<std::borrow::Cow<'a, str>, StoreError> {
    if fact.kind != RunRowKind::ToolsResolved.name() {
        return Ok(std::borrow::Cow::Borrowed(&fact.content));
    }
    let value: Value = serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
    let mut expanded = super::super::run::expand_tool_sources(tx, target, product_id, seq, value)?;
    expanded.sort_all_objects();
    Ok(std::borrow::Cow::Owned(expanded.to_string()))
}
