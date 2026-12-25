use rusqlite::{Row, Transaction, params, types::FromSql};

use crate::store::{
    MessageAdmission, StoreError,
    admission::{
        AdmitMessage,
        replay::{ConfigFact, verify_consumed},
    },
};

pub(super) fn consumed_retry(
    transaction: &Transaction<'_>,
    request: &AdmitMessage,
    consumed: ConfigFact,
) -> Result<MessageAdmission, StoreError> {
    let received_at = verify_consumed(request, &consumed, || {
        config_history(
            transaction,
            &request.product.id,
            &request.session_id,
            &request.agent_id,
            consumed.seq,
        )
    })?;
    Ok(MessageAdmission::AlreadyConsumed { received_at })
}

pub(super) fn config_history(
    transaction: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    before: u64,
) -> Result<Vec<ConfigFact>, StoreError> {
    let before = i64::try_from(before).map_err(|_| StoreError::InconsistentState)?;
    let mut query = transaction.prepare_cached(
        "SELECT seq, type, content, content_digest, format_version FROM journal
         WHERE session_id = ?1 AND agent_id = ?2 AND seq < ?3 AND product_id = ?4
           AND type IN ('session.created', 'input.received', 'tool.ended', 'session.rewound')
         ORDER BY seq",
    )?;
    let mut rows = query.query(params![session_id, agent_id, before, product_id])?;
    let mut prior = Vec::new();
    while let Some(row) = rows.next()? {
        prior.push(read_fact(row, 0)?.ok_or(StoreError::InconsistentState)?);
    }
    Ok(prior)
}

pub(super) fn read_fact(
    row: &Row<'_>,
    first_column: usize,
) -> Result<Option<ConfigFact>, StoreError> {
    let Some(seq) = fact_column::<Option<i64>>(row, first_column)? else {
        return Ok(None);
    };
    let seq = u64::try_from(seq).map_err(|_| StoreError::InconsistentState)?;
    if seq == 0 {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some(ConfigFact {
        seq,
        kind: fact_column(row, first_column + 1)?,
        content: fact_column(row, first_column + 2)?,
        digest: fact_column(row, first_column + 3)?,
        format: fact_column(row, first_column + 4)?,
    }))
}

fn fact_column<T: FromSql>(row: &Row<'_>, column: usize) -> Result<T, StoreError> {
    row.get(column).map_err(|_| StoreError::InconsistentState)
}
