use sqlx_core::query_as::query_as;
use sqlx_mysql::MySqlConnection;

use crate::store::{
    RunnableCursor, RunnablePage, StoreError, WakeLookup, WakeStore, WakeTarget, valid_identifier,
    wake::{MAX_RUNNABLE_AGENTS, RunnableScan, RunnableSeek, RunnableRow, wake_keys},
};

use super::{
    database::{MysqlProvider, backend, comparison_now},
    delivery_intake::idle_wake_input,
};

macro_rules! available {
    () => {
        concat!(
            "a.creation_state = 'created' AND a.blocks IS NULL
             AND (SELECT 1 FROM archive_block AS b WHERE b.product_id = a.product_id
                   AND b.session_id = a.session_id LIMIT 1) IS NULL
             AND (SELECT 1 FROM lease AS l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
                   AND l.product_id = a.product_id AND l.expires_at > ",
            $crate::providers::mysql::database::comparison_now!(),
            " LIMIT 1) IS NULL"
        )
    };
}

macro_rules! runnable_agent {
    () => {
        concat!(
            super::wake::available!(),
            " AND (a.status = 'running' OR (a.status = 'idle' AND EXISTS (
                 SELECT 1 FROM inbox AS i FORCE INDEX (inbox_wake_user)
                 WHERE i.session_id = a.session_id AND i.agent_id = a.agent_id
                   AND i.product_id = a.product_id AND ",
            super::delivery_intake::idle_wake_input!("a.last_outcome"), ")))",
        )
    };
}
pub(super) use {available, runnable_agent};

macro_rules! wake_target_sql {
    ($source:literal $(, $column:literal, $order:literal)?) => {
        concat!(
            "SELECT a.session_id COLLATE utf8mb4_0900_ai_ci, a.agent_id COLLATE utf8mb4_0900_ai_ci,
                    a.product_id COLLATE utf8mb4_0900_ai_ci ", $($column,)? " FROM ",
            $source, " AND ", runnable_agent!() $(, $order)?
        )
    };
}

const LEGACY_WAKE_TARGET: &str = concat!(
    "SELECT a.product_id COLLATE utf8mb4_0900_ai_ci, (",
    runnable_agent!(),
    ") FROM view_agent AS a WHERE a.session_id = ? AND a.agent_id = ?
       AND a.creation_state = 'created' LIMIT 2"
);

const PRODUCT_WAKE_TARGET: &str =
    wake_target_sql!("view_agent AS a WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ?");

// The JSON keys use the indexed columns' binary collation without truncation.
const WAKE_TARGETS: &str = wake_target_sql!(
    "JSON_TABLE(?, '$[*]' COLUMNS (
         ordinal FOR ORDINALITY,
         product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
         session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
         agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR
     )) AS requested
     STRAIGHT_JOIN view_agent AS a FORCE INDEX (PRIMARY)
       ON a.session_id = requested.session_id AND a.agent_id = requested.agent_id
      AND a.product_id = requested.product_id
     WHERE TRUE",
    ", (a.status='idle' AND a.config_seq=0 AND (
         (a.parent_agent_id IS NULL AND a.journal_head=1)
         OR (a.parent_agent_id IS NOT NULL AND a.first_round_started_at IS NULL AND a.dispatch_run IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM view_context c WHERE c.product_id = a.product_id
                              AND c.session_id = a.session_id AND c.agent_id = a.agent_id))
       )) IS TRUE, a.parent_agent_id IS NOT NULL",
    " ORDER BY requested.ordinal"
);

// Index order gives the two disjoint streams. Cap each before merging, and
// deduplicate the idle stream before its cap so one inbox cannot fill a page.
const RUNNABLE_AGENTS: &str = concat!(
    "WITH candidates AS (
      (SELECT a.session_id, a.agent_id, a.product_id
       FROM view_agent AS a FORCE INDEX (view_agent_wake_running)
       WHERE a.status = 'running' AND ",
    available!(),
    "  ORDER BY a.session_id, a.agent_id, a.product_id LIMIT ?)
      UNION ALL
      (SELECT DISTINCT i.session_id, i.agent_id, i.product_id
       FROM inbox AS i FORCE INDEX (inbox_wake_user)
       STRAIGHT_JOIN view_agent AS a ON a.product_id = i.product_id
          AND a.session_id = i.session_id AND a.agent_id = i.agent_id
       WHERE a.status = 'idle' AND ", idle_wake_input!("a.last_outcome"), " AND ",
    available!(),
    "  ORDER BY i.session_id, i.agent_id, i.product_id LIMIT ?)
     )
     SELECT c.session_id COLLATE utf8mb4_0900_ai_ci, c.agent_id COLLATE utf8mb4_0900_ai_ci,
            c.product_id COLLATE utf8mb4_0900_ai_ci FROM candidates AS c
     ORDER BY c.session_id, c.agent_id, c.product_id LIMIT ?"
);

macro_rules! expired_page_sql {
    ($seek:literal) => {
        concat!(
            "SELECT l.session_id, l.agent_id, l.product_id, l.expires_at
             FROM lease AS l FORCE INDEX (lease_wake_expiry)
             STRAIGHT_JOIN view_agent AS a ON a.product_id = l.product_id
                 AND a.session_id = l.session_id AND a.agent_id = l.agent_id
             WHERE l.expires_at <= ",
            comparison_now!(),
            " ",
            $seek,
            " AND a.creation_state = 'created' AND a.blocks IS NULL
              AND (SELECT 1 FROM archive_block b WHERE b.product_id = a.product_id
                    AND b.session_id = a.session_id LIMIT 1) IS NULL
              AND (a.status = 'running' OR (a.status = 'idle' AND EXISTS (
                  SELECT 1 FROM inbox i WHERE i.product_id = a.product_id
                    AND i.session_id = a.session_id AND i.agent_id = a.agent_id AND ",
            idle_wake_input!("a.last_outcome"), "
              )))
             ORDER BY l.expires_at, l.session_id, l.agent_id, l.product_id LIMIT ?"
        )
    };
}

macro_rules! unleased_page_sql {
    ($running_seek:literal, $idle_seek:literal) => {
        concat!(
            "WITH candidates AS (
              (SELECT a.session_id, a.agent_id, a.product_id
               FROM view_agent AS a FORCE INDEX (view_agent_wake_running)
               WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL ",
            $running_seek,
            " AND (SELECT 1 FROM archive_block b WHERE b.product_id = a.product_id
                     AND b.session_id = a.session_id LIMIT 1) IS NULL
               AND (SELECT 1 FROM lease l WHERE l.product_id = a.product_id
                     AND l.session_id = a.session_id AND l.agent_id = a.agent_id LIMIT 1) IS NULL
               ORDER BY a.session_id, a.agent_id, a.product_id LIMIT ?)
              UNION ALL
              (SELECT DISTINCT i.session_id, i.agent_id, i.product_id
               FROM inbox AS i FORCE INDEX (inbox_wake_user)
               STRAIGHT_JOIN view_agent AS a ON a.product_id = i.product_id
                   AND a.session_id = i.session_id AND a.agent_id = i.agent_id
               WHERE a.creation_state = 'created' AND a.status = 'idle' AND a.blocks IS NULL AND ",
            idle_wake_input!("a.last_outcome"), " ", $idle_seek,
            " AND (SELECT 1 FROM archive_block b WHERE b.product_id = i.product_id
                     AND b.session_id = i.session_id LIMIT 1) IS NULL
               AND (SELECT 1 FROM lease l WHERE l.product_id = i.product_id
                     AND l.session_id = i.session_id AND l.agent_id = i.agent_id LIMIT 1) IS NULL
               ORDER BY i.session_id, i.agent_id, i.product_id LIMIT ?)
             )
             SELECT c.session_id, c.agent_id, c.product_id FROM candidates AS c
             ORDER BY c.session_id, c.agent_id, c.product_id LIMIT ?"
        )
    };
}

// Preserve the indexed binary ordering until the outermost projection.
// MySQL requires a constant LIMIT. When the expired page fills the request,
// the scalar guards skip both unleased ranges. Otherwise each range and the
// final merge are bounded, even if the database contains many active runs.
macro_rules! mixed_page_sql {
    ($expired_seek:literal) => {
        concat!(
            "WITH expired AS (", expired_page_sql!($expired_seek), "),
                  unleased AS (",
                unleased_page_sql!(
                    "AND (SELECT COUNT(*) FROM expired) < ?",
                    "AND (SELECT COUNT(*) FROM expired) < ?"
                ),
            ")
             SELECT p.session_id COLLATE utf8mb4_0900_ai_ci, p.agent_id COLLATE utf8mb4_0900_ai_ci,
                    p.product_id COLLATE utf8mb4_0900_ai_ci, p.expires_at
             FROM (
                SELECT session_id, agent_id, product_id, expires_at FROM expired
                UNION ALL
                SELECT session_id, agent_id, product_id, NULL FROM unleased
             ) AS p
             ORDER BY p.expires_at IS NULL, p.expires_at, p.session_id, p.agent_id, p.product_id LIMIT ?"
        )
    };
}

// MySQL needs expanded comparisons for a multi-column B-tree range seek.
const RUNNABLE_FIRST: &str = mixed_page_sql!("");
const RUNNABLE_AFTER_EXPIRED: &str = mixed_page_sql!(
    "AND (l.expires_at > ? OR (l.expires_at = ? AND l.session_id > ?)
         OR (l.expires_at = ? AND l.session_id = ? AND l.agent_id > ?)
         OR (l.expires_at = ? AND l.session_id = ? AND l.agent_id = ? AND l.product_id > ?))"
);
const UNLEASED_AFTER: &str = concat!(
    "SELECT p.session_id COLLATE utf8mb4_0900_ai_ci, p.agent_id COLLATE utf8mb4_0900_ai_ci,
            p.product_id COLLATE utf8mb4_0900_ai_ci, NULL AS expires_at FROM (",
    unleased_page_sql!(
        "AND (a.session_id > ? OR (a.session_id = ? AND a.agent_id > ?)
         OR (a.session_id = ? AND a.agent_id = ? AND a.product_id > ?))",
        "AND (i.session_id > ? OR (i.session_id = ? AND i.agent_id > ?)
         OR (i.session_id = ? AND i.agent_id = ? AND i.product_id > ?))"
    ),
    ") AS p ORDER BY p.session_id, p.agent_id, p.product_id"
);

// Transactional callers only read eligibility. Publishing a start hint
// before the enclosing delivery commits would expose an uncommitted result.
pub(super) async fn query_targets(
    conn: &mut MySqlConnection, keys: &[WakeLookup<'_>],
) -> Result<Vec<(WakeTarget, bool, bool)>, StoreError> {
    // Each lookup is one `[product, session, agent]` triple in request order.
    let keys: Vec<(&str, &str, &str)> = keys
        .iter()
        .map(|lookup| (lookup.product_id, lookup.session_id, lookup.agent_id))
        .collect();
    let keys = serde_json::to_string(&keys).map_err(StoreError::backend)?;
    let rows = query_as::<_, (String, String, String, bool, bool)>(WAKE_TARGETS)
        .bind(keys).fetch_all(conn).await.map_err(backend)?;
    Ok(rows.into_iter().map(|(session, agent, product, first, child)| {
        (read_target((session, agent, product)), first, child)
    }).collect())
}

impl WakeStore for MysqlProvider {
    async fn wake_targets(&self, targets: &[WakeLookup<'_>]) -> Result<Vec<WakeTarget>, StoreError> {
        let keys = wake_keys(targets)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows = query_targets(&mut conn, &keys).await?;
            conn.finish_autocommit_read().await?;
            Ok(rows.into_iter().map(|(target, first, child)| {
                self.starts.note_wake(&target, first, child);
                target
            }).collect())
        })
        .await
    }

    async fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        let Some(RunnableScan { limit, seek }) = RunnableScan::plan(limit, after) else {
            return Ok(RunnablePage::default());
        };
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows = read_page(&mut conn, limit as u32, seek).await?;
            conn.finish_autocommit_read().await?;
            Ok(RunnablePage::from_rows(limit, rows))
        })
        .await
    }

    async fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        if !valid_identifier(session_id) || !valid_identifier(agent_id) {
            return Err(StoreError::InvalidIdentity);
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let target = find_target(&mut conn, session_id, agent_id).await?;
            conn.finish_autocommit_read().await?;
            Ok(target)
        })
        .await
    }

    async fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(MAX_RUNNABLE_AGENTS) as u32;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let targets = query_as::<_, (String, String, String)>(RUNNABLE_AGENTS)
                .bind(limit)
                .bind(limit)
                .bind(limit)
                .fetch_all(&mut *conn)
                .await
                .map_err(backend)?;
            conn.finish_autocommit_read().await?;
            Ok(targets.into_iter().map(read_target).collect())
        })
        .await
    }
}

async fn read_page(
    connection: &mut MySqlConnection,
    limit: u32,
    seek: RunnableSeek,
) -> Result<Vec<RunnableRow>, StoreError> {
    let query = match &seek {
        RunnableSeek::Unleased(cursor) => {
            let mut query = query_as::<_, RunnableRow>(UNLEASED_AFTER);
            for _ in 0..2 {
                query = query
                    .bind(&cursor.session_id)
                    .bind(&cursor.session_id)
                    .bind(&cursor.agent_id)
                    .bind(&cursor.session_id)
                    .bind(&cursor.agent_id)
                    .bind(&cursor.product_id)
                    .bind(limit);
            }
            query.bind(limit)
        }
        range => {
            let mut query = query_as::<_, RunnableRow>(if matches!(range, RunnableSeek::Expired(..)) {
                RUNNABLE_AFTER_EXPIRED
            } else {
                RUNNABLE_FIRST
            });
            if let RunnableSeek::Expired(cursor, expiry) = range {
                query = query
                    .bind(expiry)
                    .bind(expiry)
                    .bind(&cursor.session_id)
                    .bind(expiry)
                    .bind(&cursor.session_id)
                    .bind(&cursor.agent_id)
                    .bind(expiry)
                    .bind(&cursor.session_id)
                    .bind(&cursor.agent_id)
                    .bind(&cursor.product_id);
            }
            // One bound on expired, two guards, two unleased ranges,
            // the sorted unleased page and the final merge.
            for _ in 0..7 {
                query = query.bind(limit);
            }
            query
        }
    };
    query.fetch_all(connection).await.map_err(backend)
}

pub(super) async fn find_target(
    conn: &mut MySqlConnection,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let rows = query_as::<_, (String, bool)>(LEGACY_WAKE_TARGET)
        .bind(session_id)
        .bind(agent_id)
        .fetch_all(conn)
        .await
        .map_err(backend)?;
    match rows.as_slice() {
        [(product_id, true)] => Ok(Some(WakeTarget {
            session_id: session_id.to_owned(),
            agent_id: agent_id.to_owned(),
            product_id: product_id.clone(),
        })),
        [] | [(_, false)] => Ok(None),
        _ => Err(StoreError::InvalidIdentity),
    }
}

pub(super) async fn find_product_target(
    conn: &mut MySqlConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<WakeTarget>, StoreError> {
    let target = query_as(PRODUCT_WAKE_TARGET)
        .bind(product_id)
        .bind(session_id)
        .bind(agent_id)
        .fetch_optional(conn)
        .await
        .map_err(backend)?;
    Ok(target.map(read_target))
}

fn read_target((session_id, agent_id, product_id): (String, String, String)) -> WakeTarget {
    WakeTarget {
        session_id,
        agent_id,
        product_id,
    }
}
