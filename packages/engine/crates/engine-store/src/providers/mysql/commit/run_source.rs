use sqlx_core::{query::query, query_as::query_as};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    LeaseToken, ReplayReceipt, RunRowKind, RunVersion, StoreError,
    archive::ArchiveFact,
    commit::{
        PreparedRow, PreparedRunCommit,
        facts::{ReplayAnchor, archived_run_batches, prepared_run_batch_digest, run_batch_digest, verify_prepared_replay},
    },
    delivery::PreparedToolDelivery,
};

use super::super::{
    database::{backend, comparison_now},
    lease::classify_seal_miss,
    run_facts::journal_source_matches,
    run_state::{Target, optional_unsigned, sql_sequence, unsigned},
};

/// Columns the archive and exact-replay probe shares with the commit guard.
pub(super) struct SourceReplay {
    pub archived: bool,
    pub run_id: Option<String>,
    pub seq: Option<i64>,
    pub first_seq: Option<i64>,
    pub revision: Option<i64>,
    pub preceding: Option<i64>,
    pub digest: Option<Vec<u8>>,
}

/// `Err(SessionArchived)` when the session is archived, `Ok(Some)` on an exact
/// replay, `Ok(None)` when this source key has not been committed.
pub(super) fn replay_decision(
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
    found: SourceReplay,
) -> Result<Option<ReplayReceipt>, StoreError> {
    if found.archived {
        return Err(StoreError::SessionArchived);
    }
    let Some(seq) = found.seq else { return Ok(None) };
    let stored: [u8; 32] = found.digest.ok_or(StoreError::RequestConflict)?
        .try_into().map_err(|_| StoreError::InconsistentState)?;
    let anchor = ReplayAnchor {
        run_id: found.run_id,
        seq: unsigned(seq)?,
        first_seq: optional_unsigned(found.first_seq)?,
        revision: optional_unsigned(found.revision)?,
    };
    verify_prepared_replay(request, &anchor, optional_unsigned(found.preceding)?, &stored, delivery).map(Some)
}

pub(super) async fn confirm(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Result<Option<ReplayReceipt>, StoreError> {
    let last = request.rows.last().ok_or(StoreError::RequestConflict)?;
    type Identity = (bool, Option<String>, Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<Vec<u8>>);
    let (archived, run_id, seq, first_seq, revision, preceding, digest): Identity = query_as(concat!(
        "SELECT a.archived, j.run_id COLLATE utf8mb4_0900_ai_ci,
                j.seq, j.first_seq, j.revision, j.preceding_seq, j.batch_digest
         FROM (SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = ? AND session_id = ?) AS archived) AS a
         LEFT JOIN run_source_identity AS j ON NOT a.archived
           AND j.product_id = ? AND j.session_id = ? AND j.agent_id = ?
           AND EXISTS (SELECT 1 FROM view_agent v
                       WHERE v.product_id = j.product_id AND v.session_id = j.session_id AND v.agent_id = j.agent_id)
           AND ",
        journal_source_matches!(j, "?"),
    ))
    .bind(&request.product_id)
    .bind(target.session_id)
    .bind(&request.product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&last.source_key)
    .bind(&last.source_key)
    .fetch_one(conn)
    .await
    .map_err(backend)?;
    replay_decision(request, delivery, SourceReplay {
        archived, run_id, seq, first_seq, revision, preceding, digest,
    })
}

pub(in crate::providers::mysql) async fn restore(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
    facts: &[ArchiveFact],
) -> Result<(), StoreError> {
    use std::borrow::Cow;

    for batch in archived_run_batches(facts)? {
        let mut rows = Vec::with_capacity(batch.rows.len());
        for (seq, fact) in (batch.first_seq..).zip(batch.rows) {
            let source = fact.source_key.as_deref().ok_or(StoreError::InconsistentState)?;
            let content = if fact.kind == RunRowKind::ToolsResolved.name() {
                let value = serde_json::from_str(&fact.content).map_err(|_| StoreError::InconsistentState)?;
                let mut expanded = super::super::run::expand_tool_sources(conn, target, product_id, seq, value).await?;
                expanded.sort_all_objects();
                Cow::Owned(expanded.to_string())
            } else {
                Cow::Borrowed(fact.content.as_str())
            };
            rows.push((fact.kind.as_str(), source, content, fact.delivery_digest.as_deref()));
        }
        let digest = run_batch_digest(rows.iter().map(|(kind, source, content, delivery)| {
            (*kind, *source, content.as_ref(), *delivery)
        }));
        write_receipt(
            conn, product_id, target, batch.source_key, batch.version, batch.first_seq,
            batch.preceding, &digest,
        ).await?;
    }
    Ok(())
}

pub(super) struct ReceiptFields<'a> {
    pub(super) source_key: &'a str,
    pub(super) digest: [u8; 32],
}

impl<'a> ReceiptFields<'a> {
    pub(super) fn new(
        rows: &'a [PreparedRow],
        delivery: Option<&PreparedToolDelivery>,
    ) -> Result<Self, StoreError> {
        let last = rows.last().ok_or(StoreError::InconsistentState)?;
        Ok(Self { source_key: &last.source_key, digest: prepared_run_batch_digest(rows, delivery) })
    }
}

pub(super) async fn record(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
    rows: &[PreparedRow],
    delivery: Option<&PreparedToolDelivery>,
    version: RunVersion,
    first_seq: u64,
    preceding: u64,
) -> Result<(), StoreError> {
    let receipt = ReceiptFields::new(rows, delivery)?;
    write_receipt(
        conn, product_id, target, receipt.source_key, version, first_seq,
        (preceding != 0).then_some(preceding), &receipt.digest,
    ).await
}

/// Write the batch receipt and, in the same statement, require the live
/// credential. Zero rows is the failure path: one diagnostic read separates a
/// lost lease from a receipt row that was not where this transaction left it.
/// The caller still owns the transaction and rolls the batch back on the error.
///
/// The read stays inside the transaction. Rolling back first would drop a lease
/// this same transaction just installed (a stop replaces the credential, then
/// commits) and would report that as `LeaseDenied`.
pub(super) async fn seal(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
    rows: &[PreparedRow],
    delivery: Option<&PreparedToolDelivery>,
    version: RunVersion,
    first_seq: u64,
    preceding: u64,
    token: &LeaseToken,
) -> Result<(), StoreError> {
    let last = rows.last().ok_or(StoreError::InconsistentState)?;
    let digest = prepared_run_batch_digest(rows, delivery);
    let updated = query(concat!(
        "UPDATE run_source_identity AS j
         JOIN lease AS l
           ON l.product_id = j.product_id AND l.session_id = j.session_id AND l.agent_id = j.agent_id
          AND l.token = ? AND l.expires_at > ",
        comparison_now!(),
        " SET j.first_seq = ?, j.revision = ?, j.preceding_seq = ?, j.batch_digest = ?
         WHERE j.product_id = ? AND j.session_id = ? AND j.agent_id = ? AND j.seq = ?
           AND j.batch_digest IS NULL AND ",
        journal_source_matches!(j, "?"),
    ))
    .bind(&token.0)
    .bind(sql_sequence(first_seq)?)
    .bind(sql_sequence(version.revision)?)
    .bind((preceding != 0).then_some(preceding).map(sql_sequence).transpose()?)
    .bind(digest.as_slice())
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(version.journal_seq)?)
    .bind(&last.source_key)
    .bind(&last.source_key)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() == 1 {
        return Ok(());
    }
    if updated.rows_affected() != 0 {
        return Err(StoreError::InconsistentState);
    }
    Err(classify_seal_miss(conn, product_id, target.session_id, target.agent_id, token).await)
}

async fn write_receipt(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: Target<'_>,
    source_key: &str,
    version: RunVersion,
    first_seq: u64,
    preceding: Option<u64>,
    digest: &[u8; 32],
) -> Result<(), StoreError> {
    let updated = query(concat!(
        "UPDATE run_source_identity AS j
         SET first_seq = ?, revision = ?, preceding_seq = ?, batch_digest = ?
         WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq = ? AND batch_digest IS NULL AND ",
        journal_source_matches!(j, "?"),
    ))
    .bind(sql_sequence(first_seq)?)
    .bind(sql_sequence(version.revision)?)
    .bind(preceding.map(sql_sequence).transpose()?)
    .bind(digest.as_slice())
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(version.journal_seq)?)
    .bind(source_key)
    .bind(source_key)
    .execute(conn)
    .await
    .map_err(backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}
