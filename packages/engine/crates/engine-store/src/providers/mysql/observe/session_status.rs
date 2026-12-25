//! The next-generation session status read (`POST /sessions/status/read`,
//! `observation.md` § 查状态) for MySQL: one item per requested session, in
//! request order, every item from the same authorized InnoDB snapshot.
//!
//! An archived session uses the main identity saved on its archive block.
//! Cleared blocks still shadow hot rows and have no public session.

use std::collections::BTreeMap;

use sqlx_core::{query::query, query_as::query_as};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    StoreError,
    observe::{ObserveError, SessionStatusItem, SessionStatusRead},
};

use super::{AGENT_SUMMARY, COMPLETED_ID, DIRECTORY, Target, backend, external_waits, field, json_param, summary};

/// The next-generation status read over one authorized snapshot.
pub(super) async fn status_batch(
    conn: &mut MySqlConnection,
    product: &str,
    ids: Vec<String>,
) -> Result<Vec<SessionStatusItem>, ObserveError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut found = hot_sessions(conn, product, &ids).await?;
    let mut archived = archive_projection(conn, product, &ids).await?;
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
/// session. The statement is the legacy batch read's directory join (`DIRECTORY`)
/// over `JSON_TABLE` of the requested ids: it finds a session only through its
/// main row, so a foreign session has no rows and an orphaned child (no main
/// row) is invisible — the same gate the legacy read applies.
async fn hot_sessions(
    conn: &mut MySqlConnection,
    product: &str,
    ids: &[String],
) -> Result<BTreeMap<String, SessionStatusRead>, ObserveError> {
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let sql = format!(
        "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci AS session_id,
                a.parent_agent_id IS NULL AS is_main, {AGENT_SUMMARY}, {COMPLETED_ID}, a.last_input_at
         FROM JSON_TABLE(?, '$[*]' COLUMNS (id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                 PATH '$' ERROR ON ERROR)) AS wanted
         STRAIGHT_JOIN view_agent a ON a.session_id = wanted.id
         {DIRECTORY} ORDER BY a.session_id, a.parent_agent_id IS NOT NULL, a.agent_id"
    );
    let rows = query(&sql)
        .bind(json_param(&wanted)?)
        .bind(product)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    let mut sessions: BTreeMap<String, SessionStatusRead> = BTreeMap::new();
    for row in rows {
        let session_id: String = field(&row, "session_id")?;
        let agent_id: String = field(&row, "agent_id")?;
        let state = summary(&row)?;
        let target = Target { session: session_id.clone(), agent: agent_id.clone() };
        let waits = external_waits(conn, product, &target, state.rev, state.run_id.as_deref(),
            super::PendingRead::without_projection(state.suspended)).await?;
        if field::<bool>(&row, "is_main")? {
            let activity = state.started_at.into_iter()
                .chain(field::<Option<f64>>(&row, "last_input_at")?).reduce(f64::max);
            sessions.insert(session_id.clone(), SessionStatusRead::active(
                session_id, agent_id, field(&row, "rev")?, activity, state, waits,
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
    conn: &mut MySqlConnection,
    product: &str,
    ids: &[String],
) -> Result<BTreeMap<String, (bool, Option<String>)>, ObserveError> {
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let rows: Vec<(String, bool, Option<String>, i64)> = query_as(
        "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci,
                MAX(a.payload IS NOT NULL),
                MAX(CASE WHEN a.is_main AND a.payload IS NOT NULL
                    THEN a.agent_id END) COLLATE utf8mb4_0900_ai_ci,
                CAST(COUNT(CASE WHEN a.is_main AND a.payload IS NOT NULL THEN 1 END) AS SIGNED)
         FROM JSON_TABLE(?, '$[*]' COLUMNS (id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                 PATH '$' ERROR ON ERROR)) AS wanted
         STRAIGHT_JOIN archive_block a ON a.session_id = wanted.id
         WHERE a.product_id = ? GROUP BY a.session_id",
    )
    .bind(json_param(&wanted)?)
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
