use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::store::{
    RunnableCursor, RunnablePage, StoreError, WakeLookup, WakeStore, WakeTarget, valid_identifier,
    wake::{MAX_RUNNABLE_AGENTS, RunnableScan, RunnableSeek, wake_keys},
};

use super::{SqliteProvider, SqliteStore, delivery_intake::idle_wake_input};

// Used by the point lookup and admission's UPDATE ... RETURNING. Both have
// view_agent in scope. Running agents need no inbox input to be taken over.
macro_rules! wake_target_predicate {
    () => { concat!(
        "view_agent.creation_state = 'created'
         AND NOT EXISTS (SELECT 1 FROM archive_block AS b WHERE b.session_id = view_agent.session_id AND b.product_id = view_agent.product_id)
         AND NOT EXISTS (
             SELECT 1 FROM lease AS l WHERE l.session_id = view_agent.session_id
               AND l.agent_id = view_agent.agent_id AND l.product_id = view_agent.product_id
               AND l.expires_at > ", $crate::providers::sqlite::database::comparison_now!(), "
         )
         AND ((view_agent.status = 'running' AND view_agent.blocks IS NULL)
             OR (view_agent.status = 'idle' AND EXISTS (
             SELECT 1 FROM inbox AS i WHERE i.session_id = view_agent.session_id
               AND i.agent_id = view_agent.agent_id AND i.product_id = view_agent.product_id AND ",
        $crate::providers::sqlite::delivery_intake::idle_wake_input!("view_agent.last_outcome"),
        ")))"
    ) };
}
pub(super) use wake_target_predicate;

const WAKE_TARGET_SQL: &str = concat!(
    "SELECT session_id, agent_id, product_id FROM view_agent
     WHERE session_id = ?1 AND agent_id = ?2 AND ",
    wake_target_predicate!()
);

const WAKE_TARGETS_SQL: &str = concat!(
    "SELECT view_agent.session_id, view_agent.agent_id, view_agent.product_id
     FROM json_each(?1) AS requested
     CROSS JOIN view_agent ON view_agent.session_id = json_extract(requested.value, '$[1]')
                         AND view_agent.agent_id = json_extract(requested.value, '$[2]')
                         AND view_agent.product_id = json_extract(requested.value, '$[0]')
     WHERE ",
    wake_target_predicate!(),
    " ORDER BY requested.key"
);

// Merge the two ordered partial indexes and deduplicate on agent identity before
// applying the common batch limit. The idle arm is driven by wakeable inbox rows.
const RUNNABLE_AGENTS_SQL: &str = concat!(
    "WITH candidates AS (
       SELECT a.session_id, a.agent_id, a.product_id FROM view_agent AS a
       WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL
         AND NOT EXISTS (SELECT 1 FROM archive_block AS b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
         AND NOT EXISTS (
             SELECT 1 FROM lease AS l WHERE l.session_id = a.session_id AND l.agent_id = a.agent_id
               AND l.product_id = a.product_id AND l.expires_at > ", crate::providers::sqlite::database::comparison_now!(), "
         )
       UNION
       SELECT i.session_id, i.agent_id, i.product_id FROM inbox AS i
       CROSS JOIN view_agent AS a ON a.session_id = i.session_id AND a.agent_id = i.agent_id
                                 AND a.product_id = i.product_id
       WHERE a.creation_state = 'created' AND a.status = 'idle' AND ", idle_wake_input!("a.last_outcome"),
       " AND NOT EXISTS (SELECT 1 FROM archive_block AS b WHERE b.session_id = i.session_id AND b.product_id = i.product_id)
         AND NOT EXISTS (
             SELECT 1 FROM lease AS l WHERE l.session_id = i.session_id AND l.agent_id = i.agent_id
               AND l.product_id = a.product_id AND l.expires_at > ", crate::providers::sqlite::database::comparison_now!(), "
         )
       ORDER BY session_id, agent_id, product_id
       LIMIT ?1
    )
    SELECT session_id, agent_id, product_id FROM candidates
    ORDER BY session_id, agent_id, product_id",
);

macro_rules! expired_page_sql {
    ($seek:literal) => {
        concat!(
            "SELECT l.session_id, l.agent_id, view_agent.product_id, l.expires_at
             FROM lease AS l INDEXED BY lease_wake_expiry
             CROSS JOIN view_agent ON view_agent.session_id = l.session_id
                                  AND view_agent.agent_id = l.agent_id
                                  AND view_agent.product_id = l.product_id
             WHERE l.expires_at <= ", $crate::providers::sqlite::database::comparison_now!(), " ",
            $seek,
            " AND ",
            wake_target_predicate!(),
            " ORDER BY l.expires_at, l.session_id, l.agent_id, l.product_id LIMIT ?1"
        )
    };
}

macro_rules! unleased_page_sql {
    ($running_seek:literal, $idle_seek:literal) => {
        concat!(
            "WITH candidates AS (
              SELECT a.session_id, a.agent_id, a.product_id FROM view_agent AS a INDEXED BY view_agent_wake_running
              WHERE a.creation_state = 'created' AND a.status = 'running' AND a.blocks IS NULL ",
            $running_seek,
            " AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
              AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.session_id = a.session_id
                                AND l.agent_id = a.agent_id AND l.product_id = a.product_id)
              UNION
              SELECT i.session_id, i.agent_id, i.product_id FROM inbox AS i INDEXED BY inbox_wake_user
              CROSS JOIN view_agent AS a ON a.session_id = i.session_id AND a.agent_id = i.agent_id
                                        AND a.product_id = i.product_id
              WHERE a.creation_state = 'created' AND a.status = 'idle' AND ",
            idle_wake_input!("a.last_outcome"), " ", $idle_seek,
            " AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = i.session_id AND b.product_id = i.product_id)
              AND NOT EXISTS (SELECT 1 FROM lease l WHERE l.session_id = i.session_id
                                AND l.agent_id = i.agent_id AND l.product_id = a.product_id)
              ORDER BY session_id, agent_id, product_id LIMIT ?1
             )
             SELECT session_id, agent_id, product_id FROM candidates
             ORDER BY session_id, agent_id, product_id"
        )
    };
}

const EXPIRED_FIRST: &str = expired_page_sql!("");
const EXPIRED_AFTER: &str =
    expired_page_sql!("AND (l.expires_at, l.session_id, l.agent_id, l.product_id) > (?2, ?3, ?4, ?5)");
const UNLEASED_FIRST: &str = unleased_page_sql!("", "");
const UNLEASED_AFTER: &str = unleased_page_sql!(
    "AND (a.session_id, a.agent_id, a.product_id) > (?2, ?3, ?4)",
    "AND (i.session_id, i.agent_id, i.product_id) > (?2, ?3, ?4)"
);

impl WakeStore for SqliteProvider {
    async fn wake_targets(&self, targets: &[WakeLookup<'_>]) -> Result<Vec<WakeTarget>, StoreError> {
        let keys = wake_keys(targets)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let reservation = self.admissions.reserve()?;
        // Each lookup is one `[product, session, agent]` triple in request order.
        let keys: Vec<(&str, &str, &str)> = keys
            .iter()
            .map(|lookup| (lookup.product_id, lookup.session_id, lookup.agent_id))
            .collect();
        let keys = serde_json::to_string(&keys).map_err(StoreError::backend)?;
        self.admissions
            .run(reservation, move |store| {
                read_wake_targets(store.connection()?, &keys)
            })
            .await
    }

    async fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        if limit == 0 {
            return Ok(RunnablePage::default());
        }
        let reservation = self.admissions.reserve()?;
        let after = after.cloned();
        self.admissions
            .run(reservation, move |store| {
                store.runnable_page(limit, after.as_ref())
            })
            .await
    }

    async fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        let reservation = self.admissions.reserve()?;
        let (session_id, agent_id) = (session_id.to_owned(), agent_id.to_owned());
        self.admissions
            .run(reservation, move |store| {
                store.wake_target(&session_id, &agent_id)
            })
            .await
    }

    async fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| store.runnable_agents(limit))
            .await
    }
}

impl SqliteStore {
    pub fn wake_target(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<WakeTarget>, StoreError> {
        if !valid_identifier(session_id) || !valid_identifier(agent_id) {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(self
            .connection()?
            .prepare_cached(WAKE_TARGET_SQL)?
            .query_row(params![session_id, agent_id], read_target)
            .optional()?)
    }

    pub fn runnable_agents(&self, limit: usize) -> Result<Vec<WakeTarget>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = limit.min(MAX_RUNNABLE_AGENTS) as i64;
        Ok(self
            .connection()?
            .prepare_cached(RUNNABLE_AGENTS_SQL)?
            .query_map([limit], read_target)?
            .collect::<Result<_, _>>()?)
    }
}

impl SqliteStore {
    pub fn runnable_page(
        &self,
        limit: usize,
        after: Option<&RunnableCursor>,
    ) -> Result<RunnablePage, StoreError> {
        let Some(RunnableScan { limit, seek }) = RunnableScan::plan(limit, after) else {
            return Ok(RunnablePage::default());
        };
        let transaction = self.connection()?.unchecked_transaction()?;
        let (expired, unleased_after) = match &seek {
            RunnableSeek::Unleased(cursor) => (Vec::new(), Some(cursor)),
            RunnableSeek::Expired(cursor, _) => {
                (expired_page(&transaction, limit as i64, Some(cursor))?, None)
            }
            RunnableSeek::First => (expired_page(&transaction, limit as i64, None)?, None),
        };
        let remaining = limit - expired.len();
        let unleased = if remaining == 0 {
            Vec::new()
        } else {
            unleased_page(
                &transaction,
                remaining as i64,
                unleased_after,
            )?
        };
        transaction.commit()?;
        Ok(RunnablePage::from_targets(limit, expired, unleased))
    }
}

fn expired_page(
    connection: &Connection,
    limit: i64,
    after: Option<&RunnableCursor>,
) -> rusqlite::Result<Vec<(WakeTarget, f64)>> {
    let read = |row: &Row<'_>| Ok((read_target(row)?, row.get(3)?));
    if let Some(cursor) = after {
        connection
            .prepare_cached(EXPIRED_AFTER)?
            .query_map(
                params![limit, cursor.expires_at, cursor.session_id, cursor.agent_id, cursor.product_id],
                read,
            )?
            .collect()
    } else {
        connection
            .prepare_cached(EXPIRED_FIRST)?
            .query_map([limit], read)?
            .collect()
    }
}

fn unleased_page(
    connection: &Connection,
    limit: i64,
    after: Option<&RunnableCursor>,
) -> rusqlite::Result<Vec<WakeTarget>> {
    if let Some(cursor) = after {
        connection
            .prepare_cached(UNLEASED_AFTER)?
            .query_map(
                params![limit, cursor.session_id, cursor.agent_id, cursor.product_id],
                read_target,
            )?
            .collect()
    } else {
        connection
            .prepare_cached(UNLEASED_FIRST)?
            .query_map([limit], read_target)?
            .collect()
    }
}

fn read_wake_targets(connection: &Connection, keys: &str) -> Result<Vec<WakeTarget>, StoreError> {
    Ok(connection
        .prepare_cached(WAKE_TARGETS_SQL)?
        .query_map([keys], read_target)?
        .collect::<Result<_, _>>()?)
}

fn read_target(row: &Row<'_>) -> rusqlite::Result<WakeTarget> {
    Ok(WakeTarget {
        session_id: row.get(0)?,
        agent_id: row.get(1)?,
        product_id: row.get(2)?,
    })
}

#[cfg(test)]
mod tests {
    use rusqlite::{
        Connection, Params,
        hooks::{AuthAction, AuthContext, Authorization},
    };

    use super::{RUNNABLE_AGENTS_SQL, SqliteStore, WAKE_TARGET_SQL, WAKE_TARGETS_SQL};

    #[test]
    fn wake_batch_uses_indexed_point_lookups() {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&directory.path().join("batch.db")).unwrap();
        let plan = query_plan(
            store.connection().unwrap(),
            WAKE_TARGETS_SQL,
            [r#"[["p","one","m"],["p","two","m"]]"#],
        );
        for search in [
            "SEARCH view_agent USING INDEX sqlite_autoindex_view_agent_1 (product_id=? AND session_id=? AND agent_id=?)",
            "SEARCH b USING COVERING INDEX sqlite_autoindex_archive_block_1 (product_id=? AND session_id=?)",
            "SEARCH l USING INDEX sqlite_autoindex_lease_1 (product_id=? AND session_id=? AND agent_id=?)",
            "SEARCH i USING COVERING INDEX inbox_wake_user (session_id=? AND agent_id=? AND product_id=?)",
        ] {
            assert!(plan.iter().any(|step| step.contains(search)), "{plan:?}");
        }
        assert!(
            plan.iter()
                .filter(|step| step.starts_with("SCAN "))
                .all(|step| step.starts_with("SCAN requested ")),
            "{plan:?}"
        );
    }

    #[test]
    fn wake_reads_only_scheduling_columns_and_scans_the_partial_indexes_in_order() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("wake.db")).unwrap();
        let connection = store.connection_mut();
        connection
            .execute_batch(
                "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                         folded_through, rev, agent_rev, inbox_rev, config)
                 VALUES ('idle', 'm', 'p', 'created', 'idle', 1, 1, 1, 0, 'not needed'),
                        ('running', 'm', 'p', 'created', 'running', 1, 1, 1, 0, 'not needed');
                 INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                                    config, request_id, source_principal)
                 VALUES ('p', 'idle', 'm', 'rq-fixture', 'user_message', 'not needed', 'not needed', 1,
                         'not needed', 'fixture', '{}');",
            )
            .unwrap();
        let point_plan = query_plan(connection, WAKE_TARGET_SQL, ["idle", "m"]);
        assert!(
            point_plan
                .iter()
                .any(|step| step.contains("SEARCH") && step.contains("inbox_wake_user")),
            "{point_plan:?}"
        );
        let patrol_plan = query_plan(connection, RUNNABLE_AGENTS_SQL, [8]);
        for index in ["view_agent_wake_running", "inbox_wake_user"] {
            assert!(
                patrol_plan.iter().any(|step| step.contains(index)),
                "{patrol_plan:?}"
            );
        }
        assert!(
            patrol_plan.iter().all(|step| !step.contains("TEMP B-TREE")),
            "{patrol_plan:?}"
        );

        connection
            .authorizer(Some(authorize_scheduling_only))
            .unwrap();
        assert!(store.wake_target("idle", "m").unwrap().is_some());
        assert_eq!(store.runnable_agents(8).unwrap().len(), 2);
    }

    fn authorize_scheduling_only(context: AuthContext<'_>) -> Authorization {
        match context.action {
            AuthAction::Read {
                table_name,
                column_name,
            } => {
                let columns: &[&str] = match table_name {
                    "view_agent" => &[
                        "session_id",
                        "agent_id",
                        "product_id",
                        "creation_state",
                        "status",
                        "last_outcome",
                        "blocks",
                    ],
                    "inbox" => &["product_id", "session_id", "agent_id", "kind", "wake"],
                    "lease" => &["product_id", "session_id", "agent_id", "expires_at"],
                    "archive_block" => &["product_id", "session_id"],
                    _ => &[],
                };
                if columns.contains(&column_name) {
                    Authorization::Allow
                } else {
                    Authorization::Deny
                }
            }
            AuthAction::Select | AuthAction::Function { .. } => Authorization::Allow,
            _ => Authorization::Deny,
        }
    }

    fn query_plan(connection: &Connection, sql: &str, params: impl Params) -> Vec<String> {
        connection
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(params, |row| row.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}
