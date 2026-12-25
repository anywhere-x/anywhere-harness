use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    ClosedStepSnapshot, OpenStepSnapshot, StoreError,
    commit::{
        facts::{StoredFact, snapshot_sequences, step_snapshot},
        projection::OpenPointers,
    },
    journal::JOURNAL_FORMAT_VERSION,
};

use super::{
    database::backend,
    run_state::{AgentState, Target, optional_unsigned, sql_sequence, unsigned},
};

// The digest selects an indexed candidate. The original UTF-8 bytes decide
// equality, including trailing spaces and any digest collision.
macro_rules! journal_source_matches {
    ($journal:ident, $key:literal) => {
        concat!(
            stringify!($journal),
            ".source_key_digest = UNHEX(SHA2(CAST(",
            $key,
            " AS BINARY), 256))",
            " AND CAST(",
            stringify!($journal),
            ".source_key AS BINARY) = CAST(",
            $key,
            " AS BINARY)"
        )
    };
}
pub(super) use journal_source_matches;

/// Bounds each statement, not the transaction. Leave room for SQL text and
/// protocol overhead; a pre-existing single-row write can still carry a large fact.
#[derive(Clone, Copy)]
pub(super) struct WriteLimits {
    bytes: usize,
}

impl WriteLimits {
    pub(super) fn for_packet(packet: i64) -> Result<Self, StoreError> {
        let bytes = usize::try_from(packet).map_err(|_| StoreError::InconsistentState)?;
        Ok(Self { bytes: bytes.min(256 * 1024).saturating_sub(256) })
    }

    pub(super) fn inline_budget(&self) -> usize {
        INLINE_STEP_BYTES.min(self.bytes / 4)
    }

    pub(super) fn reserve(self, bytes: usize) -> Self {
        Self { bytes: self.bytes.saturating_sub(bytes) }
    }

    pub(super) fn half(self) -> Self {
        Self { bytes: self.bytes / 2 }
    }

    pub(super) fn chunks<'a, T>(
        self,
        mut rows: &'a [T],
        row_bytes: impl Fn(&T) -> usize,
    ) -> impl Iterator<Item = &'a [T]> {
        const MAX_ROWS: usize = 128;
        std::iter::from_fn(move || {
            if rows.is_empty() {
                return None;
            }
            let mut bytes = 0_usize;
            let mut count = 0;
            for row in rows.iter().take(MAX_ROWS) {
                bytes = bytes.saturating_add(row_bytes(row));
                if count != 0 && bytes > self.bytes {
                    break;
                }
                count += 1;
            }
            let (chunk, rest) = rows.split_at(count);
            rows = rest;
            Some(chunk)
        })
    }
}

/// Serialized JSON strings can expand by up to six bytes per input byte.
pub(super) fn json_key_bytes(key: &str) -> usize {
    key.len() * 6 + 3
}

pub(super) use crate::store::commit::writes::FactWrite;

pub(super) async fn append_fact(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
    occurred_at: f64,
    mut fact: FactWrite<'_>,
) -> Result<(), StoreError> {
    fact.delivery_digest = None;
    append_fact_with_delivery(conn, target, product_id, run_id, seq, occurred_at, fact).await
}

/// Append one fact; `fact.delivery_digest` is the inbox-replay fence for a delivered input.
pub(super) async fn append_fact_with_delivery(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    seq: u64,
    occurred_at: f64,
    fact: FactWrite<'_>,
) -> Result<(), StoreError> {
    let (first, rev) = fact.batch.unzip();
    let delivery_digest = fact.delivery_digest;
    macro_rules! insert_sql {
        ($column:literal, $param:literal) => { concat!(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key,
                                  occurred_at, format_version, content, content_digest, call_id,
                                  commit_first_seq, commit_revision", $column,
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?", $param, ")"
        ) };
    }
    let mut statement = query(if delivery_digest.is_some() {
        insert_sql!(", delivery_digest", ", ?")
    } else {
        insert_sql!("", "")
    })
    .bind(product_id)
    .bind(target.session_id)
    .bind(target.agent_id)
    .bind(sql_sequence(seq)?)
    .bind(fact.kind)
    .bind(run_id)
    .bind(fact.step.map(sql_sequence).transpose()?)
    .bind(fact.source_key)
    .bind(occurred_at)
    .bind(JOURNAL_FORMAT_VERSION)
    .bind(fact.content)
    .bind(fact.digest)
    .bind(fact.call_id)
    .bind(first.map(sql_sequence).transpose()?)
    .bind(rev.map(sql_sequence).transpose()?);
    if let Some(digest) = delivery_digest {
        statement = statement.bind(digest);
    }
    let inserted = statement.execute(conn).await.map_err(if delivery_digest.is_some() {
        super::internal_inbox::identity_insert_error
    } else {
        backend
    })?;
    if inserted.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct FactBatch {
    pub(super) first_seq: u64,
    pub(super) version: crate::store::RunVersion,
    pub(super) occurred_at: f64,
}

/// Append ordered facts for one Run and timestamp in the caller's transaction.
/// Linked deliveries use `append_fact_with_delivery` at their dependency boundary.
pub(super) async fn append_facts(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    occurred_at: f64,
    rows: &[(u64, FactWrite<'_>)],
    limits: WriteLimits,
) -> Result<(), StoreError> {
    for chunk in limits.chunks(rows, |(_, fact)| {
        product_id.len() + target.session_id.len() + target.agent_id.len() + run_id.len()
            + fact.content.len() + fact.source_key.map_or(0, str::len) + fact.digest.len()
            + fact.call_id.map_or(0, str::len) + fact.kind.len() + 160
    }) {
        if let [(seq, fact)] = chunk {
            append_fact(conn, target, product_id, run_id, *seq, occurred_at, *fact).await?;
            continue;
        }
        let values = chunk.iter().map(|(seq, fact)| {
            let (first, rev) = fact.batch.unzip();
            Ok((
                fact,
                sql_sequence(*seq)?,
                first.map(sql_sequence).transpose()?,
                rev.map(sql_sequence).transpose()?,
                fact.step.map(sql_sequence).transpose()?,
            ))
        }).collect::<Result<Vec<_>, StoreError>>()?;
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key,
                occurred_at, format_version, content, content_digest, call_id, commit_first_seq, commit_revision) ",
        );
        statement.push_values(values, |mut out, (fact, seq, first, rev, step)| {
            out.push_bind(product_id).push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(seq)
                .push_bind(fact.kind)
                .push_bind(run_id)
                .push_bind(step)
                .push_bind(fact.source_key)
                .push_bind(occurred_at)
                .push_bind(JOURNAL_FORMAT_VERSION)
                .push_bind(fact.content)
                .push_bind(fact.digest)
                .push_bind(fact.call_id)
                .push_bind(first)
                .push_bind(rev);
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(backend)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

/// One intake writes its facts in one statement. Every row shares the Run, the timestamp and the
/// revision; `seq` is explicit, so row identity does not depend on statement order. The delivery
/// digest column is the inbox-replay fence: a duplicate anywhere in the batch is the same
/// `RequestConflict` it would be row by row, and the whole transaction rolls back either way.
pub(super) async fn append_intake_facts(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    product_id: &str,
    run_id: &str,
    occurred_at: f64,
    rows: &[(u64, i64, FactWrite<'_>)],
    limits: WriteLimits,
) -> Result<(), StoreError> {
    for chunk in limits.chunks(rows, |(_, _, fact)| {
        product_id.len() + target.session_id.len() + target.agent_id.len() + run_id.len()
            + fact.content.len() + fact.source_key.map_or(0, str::len) + fact.digest.len()
            + fact.call_id.map_or(0, str::len) + fact.kind.len() + 160
    }) {
        // Resolve every sequence before the statement so a bind is always a plain value.
        let values = chunk.iter().map(|(seq, version, fact)| {
            Ok((fact, *version, sql_sequence(*seq)?, fact.step.map(sql_sequence).transpose()?))
        }).collect::<Result<Vec<_>, StoreError>>()?;
        let mut statement = QueryBuilder::<MySql>::new(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, run_id, step, source_key,
                occurred_at, format_version, content, content_digest, call_id, commit_first_seq,
                commit_revision, delivery_digest) ",
        );
        statement.push_values(values, |mut out, (fact, version, seq, step)| {
            out.push_bind(product_id).push_bind(target.session_id)
                .push_bind(target.agent_id)
                .push_bind(seq)
                .push_bind(fact.kind)
                .push_bind(run_id)
                .push_bind(step)
                .push_bind(fact.source_key)
                .push_bind(occurred_at)
                .push_bind(version)
                .push_bind(fact.content)
                .push_bind(fact.digest)
                .push_bind(fact.call_id)
                // Intake facts are never the last row of a commit batch, so they carry no
                // commit marker; `commit.rs` reads those to confirm an exact replay.
                .push_bind(Option::<i64>::None)
                .push_bind(Option::<i64>::None)
                .push_bind(fact.delivery_digest);
        });
        let inserted = statement.build().execute(&mut *conn).await.map_err(super::internal_inbox::identity_insert_error)?;
        if inserted.rows_affected() != chunk.len() as u64 {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(())
}

pub(super) type FactRow<S = String> = (
    i64,
    Option<S>,
    S,
    Option<i64>,
    Option<S>,
    i64,
    S,
    S,
    f64,
);

pub(super) fn stored_fact(row: FactRow) -> Result<StoredFact, StoreError> {
    let (seq, run_id, kind, step, source_key, format, content, digest, occurred_at) = row;
    Ok(StoredFact {
        seq: unsigned(seq)?,
        run_id,
        kind,
        step: optional_unsigned(step)?,
        source_key,
        format,
        content,
        digest,
        occurred_at,
    })
}

// Keep a single complete set with the agent when small. A null column
// selects the indexed rows, never a second source to try on decode failure.
pub(super) const INLINE_STEP_BYTES: usize = 32 * 1024;

pub(super) fn inline_facts(encoded: &str, run_id: &str) -> Result<Vec<StoredFact>, StoreError> {
    if encoded.len() > INLINE_STEP_BYTES {
        return Err(StoreError::InconsistentState);
    }
    let rows: Vec<FactRow> = serde_json::from_str(encoded).map_err(|_| StoreError::InconsistentState)?;
    if rows.is_empty() {
        return Err(StoreError::InconsistentState);
    }
    let mut seen = std::collections::HashSet::new();
    rows.into_iter().map(|row| {
        let fact = stored_fact(row)?;
        if fact.run_id.as_deref() != Some(run_id) || !seen.insert(fact.seq)
            || fact.seq == 0 || fact.step.is_none_or(|step| step == 0) || fact.source_key.is_none()
        {
            return Err(StoreError::InconsistentState);
        }
        fact.verify()?;
        Ok(fact)
    }).collect()
}

pub(super) async fn read_step_snapshot(
    conn: &mut MySqlConnection,
    target: Target<'_>,
    state: &AgentState,
    run_id: &str,
    open: Option<OpenPointers>,
) -> Result<(Option<OpenStepSnapshot>, Option<ClosedStepSnapshot>), StoreError> {
    let sequences = snapshot_sequences(open.as_ref(), state.last_step_end_seq);
    let facts = if let Some(encoded) = &state.step_recovery {
        let rows = inline_facts(encoded, run_id)?;
        if rows.len() != sequences.len() {
            return Err(StoreError::InconsistentState);
        }
        rows
    } else if sequences.is_empty() {
        Vec::new()
    } else {
        let sequences =
            serde_json::to_string(&sequences).map_err(|_| StoreError::InconsistentState)?;
        query_as::<_, FactRow>(
            "SELECT j.seq, j.run_id COLLATE utf8mb4_0900_ai_ci, j.type COLLATE utf8mb4_0900_ai_ci,
                    j.step, j.source_key COLLATE utf8mb4_0900_ai_ci, j.format_version, j.content, j.content_digest, j.occurred_at
             FROM JSON_TABLE(?, '$[*]' COLUMNS (seq BIGINT PATH '$' ERROR ON ERROR)) AS ids
             STRAIGHT_JOIN view_run_step AS j
               ON j.product_id = ? AND j.session_id = ? AND j.agent_id = ? AND j.seq = ids.seq",
        )
        .bind(sequences)
        .bind(&state.product_id)
        .bind(target.session_id)
        .bind(target.agent_id)
        .fetch_all(conn)
        .await
        .map_err(backend)?
        .into_iter()
        .map(stored_fact)
        .collect::<Result<_, _>>()?
    };
    step_snapshot(run_id, state.step, open, state.last_step_end_seq, facts)
}
