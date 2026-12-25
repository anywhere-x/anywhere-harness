use sqlx_core::{query_as::query_as, row::Row};
use sqlx_mysql::{MySqlConnection, MySqlRow};

use crate::store::{
    MessageAdmission, StoreError,
    admission::{
        AdmitMessage,
        replay::{ConfigFact, verify_consumed},
    },
};

use super::{
    database::{MysqlProvider, ReadSnapshot, backend},
    run_state::{sql_sequence, unsigned},
};

pub(super) async fn begin_read_snapshot(
    provider: &MysqlProvider,
) -> Result<ReadSnapshot, StoreError> {
    provider.checkout().await?.begin_read_snapshot().await
}

pub(super) fn read_fact(row: &MySqlRow) -> Result<Option<ConfigFact>, StoreError> {
    let Some(seq) = row.try_get::<Option<i64>, _>("seq").map_err(backend)? else {
        return Ok(None);
    };
    let seq = unsigned(seq)?;
    if seq == 0 {
        return Err(StoreError::InconsistentState);
    }
    Ok(Some(ConfigFact {
        seq,
        kind: row.try_get("journal_kind").map_err(backend)?,
        content: row.try_get("content").map_err(backend)?,
        digest: row.try_get("content_digest").map_err(backend)?,
        format: row.try_get("format_version").map_err(backend)?,
    }))
}

pub(super) async fn consumed_retry(
    conn: &mut MySqlConnection,
    request: &AdmitMessage,
    fact: ConfigFact,
) -> Result<MessageAdmission, StoreError> {
    let received_at = with_history(
        conn,
        &request.product.id,
        &request.session_id,
        &request.agent_id,
        &fact,
        |prior| verify_consumed(request, &fact, prior),
    )
    .await?;
    Ok(MessageAdmission::AlreadyConsumed { received_at })
}

type Prior<'a> = &'a mut dyn FnMut() -> Result<Vec<ConfigFact>, StoreError>;

async fn with_history<T>(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    fact: &ConfigFact,
    check: impl Fn(Prior<'_>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    // The shared verifier is synchronous and requests history only for a
    // valid delta or a legacy missing config. Stop there before the cold read.
    let mut needs_history = false;
    let result = check(&mut || {
        needs_history = true;
        Err(StoreError::InconsistentState)
    });
    if !needs_history {
        return result;
    }
    let mut history = Some(read_history(conn, product_id, session_id, agent_id, fact.seq).await?);
    check(&mut || history.take().ok_or(StoreError::InconsistentState))
}

pub(super) async fn read_history(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    before: u64,
) -> Result<Vec<ConfigFact>, StoreError> {
    type FactRow = (i64, String, String, String, i64);
    query_as::<_, FactRow>(
        "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, content, content_digest, format_version
         FROM journal WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq < ?
           AND type IN ('session.created', 'input.received', 'tool.ended', 'session.rewound')
         ORDER BY seq",
    )
    .bind(product_id)
    .bind(session_id)
    .bind(agent_id)
    .bind(sql_sequence(before)?)
    .fetch_all(conn)
    .await
    .map_err(backend)?
    .into_iter()
    .map(|(seq, kind, content, digest, format)| {
        Ok(ConfigFact {
            seq: unsigned(seq)?,
            kind,
            content,
            digest,
            format,
        })
    })
    .collect()
}
