//! `POST /sessions/status/read` over the PostgreSQL image: the next-generation
//! session status read (`observation.md` § 查状态). One item per requested
//! session, every item of one request from the same authorized snapshot.
//!
//! An archived session uses the main identity saved on its archive block.
//! Cleared blocks still shadow hot rows and have no public session.

use std::collections::HashMap;

use sqlx_core::{query::query, query_as::query_as};
use sqlx_postgres::PgConnection;

use crate::store::{
    StoreError,
    observe::{ObserveError, SessionStatusItem, SessionStatusRead},
};

use super::{COMPLETED_ID, DIRECTORY, backend, external_waits, field, summary};

pub(super) async fn status_batch(
    conn: &mut PgConnection,
    product: &str,
    ids: Vec<String>,
) -> Result<Vec<SessionStatusItem>, ObserveError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut found = hot_sessions(&mut *conn, product, &ids).await?;
    let mut archived = archive_projection(conn, &ids, product).await?;
    let mut result = Vec::with_capacity(ids.len());
    for session_id in ids {
        let hot = found.remove(&session_id);
        let item = match archived.remove(&session_id) {
            None => match hot {
                Some(status) => SessionStatusItem::Found(status),
                None => SessionStatusItem::NotFound { session_id },
            },
            Some((false, _)) => SessionStatusItem::NotFound { session_id },
            Some((true, main)) => {
                let main = main.or_else(|| hot.map(|status| status.main_agent_id))
                    .ok_or(StoreError::InconsistentState)?;
                SessionStatusItem::Found(SessionStatusRead::archived(session_id, main))
            }
        };
        result.push(item);
    }
    Ok(result)
}

/// Every hot row of the requested sessions this product may read, grouped per
/// session. The statement is the legacy batch read's directory join (`DIRECTORY`):
/// it finds a session only through its main row, so a foreign session has no
/// rows and an orphaned child (no main row) is invisible — the same gate the
/// legacy read applies.
async fn hot_sessions(
    conn: &mut PgConnection,
    product: &str,
    ids: &[String],
) -> Result<HashMap<String, SessionStatusRead>, ObserveError> {
    let sql = format!(
        "SELECT a.session_id, a.agent_id, a.parent_agent_id, a.creation_state, a.status,
                a.rev, a.agent_rev, a.run_id, a.last_title, a.last_outcome, a.started_at,
                a.finished_at, a.last_completed, a.metadata, a.blocks IS NOT NULL AS suspended,
                {COMPLETED_ID}, greatest(a.started_at, a.last_input_at) AS activity
        {DIRECTORY} WHERE a.session_id = ANY($1) ORDER BY a.session_id, a.parent_agent_id IS NOT NULL, a.agent_id"
    );
    let rows = query(&sql)
        .bind(ids)
        .bind(product)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    let mut sessions: HashMap<String, SessionStatusRead> = HashMap::new();
    for row in rows {
        let session_id: String = field(&row, "session_id")?;
        let agent_id: String = field(&row, "agent_id")?;
        let state = summary(&row)?;
        let target = super::Target { product: product.to_owned(), session: session_id.clone(), agent: agent_id.clone() };
        let waits = external_waits(conn, &target, state.rev, state.run_id.as_deref(),
            super::PendingRead::without_projection(state.suspended)).await?;
        if field::<Option<&str>>(&row, "parent_agent_id")?.is_none() {
            sessions.insert(session_id.clone(), SessionStatusRead::active(
                session_id, agent_id, field(&row, "rev")?, field(&row, "activity")?, state, waits,
            ));
        } else {
            sessions.get_mut(&session_id).ok_or(StoreError::InconsistentState)?
                .include_child(state.status, waits);
        }
    }
    Ok(sessions)
}

/// Read archive membership and the main identity without opening any payload.
async fn archive_projection(
    conn: &mut PgConnection,
    ids: &[String],
    product: &str,
) -> Result<HashMap<String, (bool, Option<String>)>, ObserveError> {
    let rows: Vec<(String, bool, Option<String>, i64)> = query_as(
        "SELECT session_id, bool_or(payload IS NOT NULL),
                max(agent_id) FILTER (WHERE is_main AND payload IS NOT NULL),
                count(*) FILTER (WHERE is_main AND payload IS NOT NULL)
         FROM archive_block WHERE session_id = ANY($1) AND product_id = $2
         GROUP BY session_id",
    )
    .bind(ids)
    .bind(product)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    rows.into_iter().map(|(session, packed, main, main_count)| {
        if main_count > 1 {
            return Err(StoreError::InconsistentState.into());
        }
        Ok((session, (packed, main)))
    }).collect()
}
