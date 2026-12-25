use std::borrow::Cow;

use serde_json::Value;
use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::bench_sql::{Phase, measure};
use crate::store::{
    LeaseToken, ReplayReceipt, RunRowKind, RunVersion, StoreError,
    archive::ArchiveFact,
    commit::{
        PreparedRunCommit,
        facts::{ReplayAnchor, run_batch_digest, verify_prepared_replay},
    },
    delivery::PreparedToolDelivery,
};

use super::super::{
    database::comparison_now,
    run::{Target, expand_tool_sources, optional_unsigned, signed, unsigned},
};

pub(super) async fn confirm(
    connection: &mut PgConnection,
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
) -> Result<Option<ReplayReceipt>, StoreError> {
    let last = request.rows.last().ok_or(StoreError::RequestConflict)?;
    type Identity = (
        bool,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<Vec<u8>>,
    );
    let statement = query_as::<Postgres, Identity>(
        "WITH archive AS (
             SELECT EXISTS (SELECT 1 FROM archive_block WHERE product_id = $1 AND session_id = $2) AS archived
         )
         SELECT a.archived, i.run_id, i.seq, i.first_seq, i.revision, i.preceding_seq, i.batch_digest
         FROM archive a LEFT JOIN run_source_identity i ON NOT a.archived
           AND i.product_id = $1 AND i.session_id = $2 AND i.agent_id = $3 AND i.source_key = $4
           AND EXISTS (SELECT 1 FROM view_agent a
                       WHERE a.product_id = $1 AND a.session_id = $2 AND a.agent_id = $3)",
    )
    .bind(&request.product_id)
    .bind(&request.session_id)
    .bind(&request.agent_id)
    .bind(&last.source_key);
    let (archived, run_id, seq, first_seq, revision, preceding, stored) =
        measure(Phase::ReplayAnchor, statement.fetch_one(connection))
            .await
            .map_err(StoreError::backend)?;
    replay_decision(
        request, delivery, archived, run_id, seq, first_seq, revision, preceding, stored,
    )
}

/// C-02. An archived session is refused before a replay is considered. A missing
/// anchor is a fresh batch. A stored anchor must match this request exactly.
pub(super) fn replay_decision(
    request: &PreparedRunCommit,
    delivery: Option<&PreparedToolDelivery>,
    archived: bool,
    run_id: Option<String>,
    seq: Option<i64>,
    first_seq: Option<i64>,
    revision: Option<i64>,
    preceding: Option<i64>,
    stored: Option<Vec<u8>>,
) -> Result<Option<ReplayReceipt>, StoreError> {
    if archived {
        return Err(StoreError::SessionArchived);
    }
    let Some(seq) = seq else {
        return Ok(None);
    };
    let digest: [u8; 32] = stored
        .ok_or(StoreError::RequestConflict)?
        .try_into()
        .map_err(|_| StoreError::InconsistentState)?;
    let anchor = ReplayAnchor {
        run_id,
        seq: unsigned(seq)?,
        first_seq: optional_unsigned(first_seq)?,
        revision: optional_unsigned(revision)?,
    };
    verify_prepared_replay(
        request,
        &anchor,
        optional_unsigned(preceding)?,
        &digest,
        delivery,
    )
    .map(Some)
}

pub(in crate::providers::postgres) async fn record(
    connection: &mut PgConnection,
    product_id: &str,
    target: Target<'_>,
    source_key: &str,
    version: RunVersion,
    first_seq: u64,
    preceding: Option<u64>,
    digest: &[u8; 32],
) -> Result<(), StoreError> {
    let updated = query(
        "UPDATE run_source_identity
         SET first_seq = $6, revision = $7, preceding_seq = $8, batch_digest = $9
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND source_key = $4
           AND seq = $5 AND batch_digest IS NULL",
    )
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(source_key)
    .bind(signed(version.journal_seq)?)
    .bind(signed(first_seq)?)
    .bind(signed(version.revision)?)
    .bind(preceding.map(signed).transpose()?)
    .bind(digest.as_slice())
    .execute(connection)
    .await
    .map_err(StoreError::backend)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// Write the batch receipt and, in the same statement, require the live
/// credential. Returns the credential's remaining seconds at that clock.
/// Zero rows is the failure path: one diagnostic read, still inside this
/// transaction, separates a lost lease from a receipt row that was not where
/// this transaction left it. The caller rolls the batch back on the error.
///
/// The read stays inside the transaction. Rolling back first would release the
/// session lock, and a lease this same transaction replaced would no longer be
/// the one the check has to classify.
pub(in crate::providers::postgres) async fn seal(
    connection: &mut PgConnection,
    product_id: &str,
    target: Target<'_>,
    source_key: &str,
    version: RunVersion,
    first_seq: u64,
    preceding: Option<u64>,
    digest: &[u8; 32],
    token: &LeaseToken,
) -> Result<f64, StoreError> {
    // Same shape as the commit guard: lock the row in one materialized CTE,
    // then read the clock in a CTE that depends on it. The clock therefore
    // runs after the lock is held, including when this transaction already
    // held the row and the lock statement does not wait (L-04).
    let remaining: Option<f64> = query_scalar(concat!(
        "WITH held AS MATERIALIZED (
            SELECT expires_at FROM lease
            WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND token = $10
            FOR NO KEY UPDATE
         ), clock AS MATERIALIZED (
            SELECT ", comparison_now!(), " AS now
            FROM (SELECT 1) AS tick
            LEFT JOIN held ON true
            LIMIT 1
         ), live AS MATERIALIZED (
            SELECT GREATEST(held.expires_at - clock.now, 0) AS remaining
            FROM held CROSS JOIN clock
            WHERE held.expires_at > clock.now
         ), updated AS (
            UPDATE run_source_identity AS j
            SET first_seq = $6, revision = $7, preceding_seq = $8, batch_digest = $9
            FROM live
            WHERE j.product_id = $1 AND j.session_id = $2 AND j.agent_id = $3 AND j.source_key = $4
              AND j.seq = $5 AND j.batch_digest IS NULL
            RETURNING live.remaining
         )
         SELECT remaining FROM updated",
    ))
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(source_key)
    .bind(signed(version.journal_seq)?)
    .bind(signed(first_seq)?)
    .bind(signed(version.revision)?)
    .bind(preceding.map(signed).transpose()?)
    .bind(digest.as_slice())
    .bind(&token.0)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::backend)?;
    match remaining {
        Some(remaining) if remaining.is_finite() && remaining >= 0.0 => Ok(remaining),
        Some(_) => Err(StoreError::InconsistentState),
        None => Err(classify_seal_miss(connection, product_id, target, token).await),
    }
}

async fn classify_seal_miss(
    connection: &mut PgConnection,
    product_id: &str,
    target: Target<'_>,
    token: &LeaseToken,
) -> StoreError {
    match query_scalar::<_, bool>(concat!(
        "SELECT EXISTS (SELECT 1 FROM lease WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
          AND token = $4 AND expires_at > ",
        comparison_now!(),
        ")",
    ))
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(&token.0)
    .fetch_one(&mut *connection)
    .await
    {
        Ok(true) => StoreError::InconsistentState,
        Ok(false) => StoreError::LeaseDenied,
        Err(error) => StoreError::backend(error),
    }
}

pub(in crate::providers::postgres) async fn restore(
    connection: &mut PgConnection,
    product_id: &str,
    target: Target<'_>,
    facts: &[ArchiveFact],
) -> Result<(), StoreError> {
    let is_run_row = |kind: &str| RunRowKind::ALL.iter().any(|row| row.name() == kind);
    let mut previous_batch_end = None;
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
        if previous_batch_end.is_some_and(|end| first_index <= end) {
            return Err(StoreError::InconsistentState);
        }
        let run_id = last
            .run_id
            .as_deref()
            .ok_or(StoreError::InconsistentState)?;
        let mut rows = Vec::with_capacity(count);
        for (seq, fact) in (first_seq..=last_seq).zip(&facts[first_index..=index]) {
            if fact.imported
                || unsigned(fact.seq)? != seq
                || fact.run_id.as_deref() != Some(run_id)
                || !is_run_row(&fact.kind)
            {
                return Err(StoreError::InconsistentState);
            }
            let source_key = fact
                .source_key
                .as_deref()
                .ok_or(StoreError::InconsistentState)?;
            let content = if fact.kind == RunRowKind::ToolsResolved.name() {
                let value: Value = serde_json::from_str(&fact.content)
                    .map_err(|_| StoreError::InconsistentState)?;
                let mut expanded =
                    expand_tool_sources(connection, target, product_id, seq, value).await?;
                expanded.sort_all_objects();
                Cow::Owned(expanded.to_string())
            } else {
                Cow::Borrowed(fact.content.as_str())
            };
            rows.push((
                fact.kind.as_str(),
                source_key,
                content,
                fact.delivery_digest.as_deref(),
            ));
        }
        let digest = run_batch_digest(rows.iter().map(|(kind, source, content, delivery)| {
            (*kind, *source, content.as_ref(), *delivery)
        }));
        let preceding = first_index
            .checked_sub(1)
            .map(|index| unsigned(facts[index].seq))
            .transpose()?;
        record(
            connection,
            product_id,
            target,
            last.source_key
                .as_deref()
                .ok_or(StoreError::InconsistentState)?,
            RunVersion {
                revision,
                journal_seq: last_seq,
            },
            first_seq,
            preceding,
            &digest,
        )
        .await?;
        previous_batch_end = Some(index);
    }
    Ok(())
}
