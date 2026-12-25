use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::store::{ConfigProvenanceScope, LeaseToken, StoreError, subagent_directory::{
    MYSQL_AGENT_FIELDS, AgentRow, DirectoryAgent, DirectoryPage, DirectoryWindow,
    CHILD_RESUME_SQL, ChildResumeRow, ChildResumeSnapshot, SubagentDirectoryStore, WORK_KINDS, subagent_budget,
}};

use super::{MysqlProvider, backend, begin_read_snapshot, super::config_provenance::config_provenance_at};

impl SubagentDirectoryStore for MysqlProvider {
    async fn child_resume_snapshot(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        child: &str,
    ) -> Result<ChildResumeSnapshot, StoreError> {
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            if config_provenance_at(&mut conn, caller, Some(token)).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            // MySQL returns a LONGTEXT column with a binary collation (the table
            // default `utf8mb4_0900_bin`, used by `definition_name`) as BLOB on the
            // wire, which does not decode into `String`. Force the text collation
            // on that one column, matching MYSQL_AGENT_FIELDS; the remaining
            // columns already use `utf8mb4_0900_ai_ci`.
            let sql = CHILD_RESUME_SQL.replacen(
                "SELECT a.definition_name,",
                "SELECT a.definition_name COLLATE utf8mb4_0900_ai_ci,",
                1,
            );
            let sql = ["$1", "$2", "$3", "$4"].into_iter().fold(sql, |sql, parameter| sql.replace(parameter, "?"));
            let row: ChildResumeRow = query_as(&sql)
                .bind(caller.session_id).bind(caller.agent_id).bind(caller.product_id).bind(child)
                .fetch_optional(&mut *conn).await.map_err(backend)?
                .ok_or(StoreError::AgentNotFound)?;
            conn.commit().await?;
            ChildResumeSnapshot::decode(row)
        }).await
    }

    async fn subagent_directory(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        window: DirectoryWindow,
    ) -> Result<DirectoryPage, StoreError> {
        window.validate()?;
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            if config_provenance_at(&mut conn, caller, Some(token)).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            let page = page(&mut conn, (caller.session_id, caller.agent_id, caller.product_id), window).await?;
            conn.commit().await?;
            Ok(page)
        }).await
    }
}

const CHILDREN: &str = "a.session_id=? AND a.parent_agent_id=? AND a.product_id=?
    AND a.creation_state IN ('dispatched','created')";

async fn page(db: &mut MySqlConnection, (session, parent, product): (&str, &str, &str), window: DirectoryWindow) -> Result<DirectoryPage, StoreError> {
    let (total, max): (i64, Option<String>) = query_as(&format!(
        "SELECT count(*), max(a.agent_id) COLLATE utf8mb4_0900_ai_ci FROM view_agent a WHERE {CHILDREN}
         AND (? IS NULL OR a.agent_id<=?)"
    )).bind(session).bind(parent).bind(product).bind(&window.upper).bind(&window.upper)
        .fetch_one(&mut *db).await.map_err(backend)?;
    let upper = window.upper.or(max);
    let mut agents = Vec::new();
    if let Some(upper) = &upper {
        // Materialize the bounded agent window before probing its Run and latest work cards.
        let sql = format!(
            "SELECT {MYSQL_AGENT_FIELDS}, run.payload, latest.entry_key COLLATE utf8mb4_0900_ai_ci, latest.kind COLLATE utf8mb4_0900_ai_ci,
                    latest.step, latest.seq, latest.idx, latest.rev, latest.last_seq, latest.payload
             FROM (
                 SELECT a.* FROM view_agent a WHERE {CHILDREN}
                   AND a.agent_id > ? AND a.agent_id <= ?
                 ORDER BY a.agent_id LIMIT ?
             ) a
             LEFT JOIN view_timeline run ON run.product_id = a.product_id AND run.session_id = a.session_id
              AND run.agent_id = a.agent_id AND run.entry_key = a.run_id AND run.run_id = a.run_id
              AND run.entry_key_digest = UNHEX(SHA2(CAST(a.run_id AS BINARY), 256))
              AND run.kind = 'run'
             LEFT JOIN LATERAL (
                 SELECT entry_key, kind, step, seq, idx, rev, last_seq, payload FROM view_timeline
                 WHERE product_id = a.product_id AND session_id = a.session_id AND agent_id = a.agent_id
                   AND run_id = a.run_id AND {WORK_KINDS}
                 ORDER BY last_seq DESC, seq DESC, idx DESC LIMIT 1
             ) latest ON true
             ORDER BY a.agent_id"
        );
        let rows = query(&sql).bind(session).bind(parent).bind(product)
            .bind(window.after.as_deref().unwrap_or_default()).bind(upper)
            .bind(subagent_budget("list_agents") as u32 + 1).fetch_all(&mut *db).await.map_err(backend)?;
        for row in rows {
            let mut agent = DirectoryAgent::decode(AgentRow::from_row(&row).map_err(backend)?)?;
            if agent.run_id.is_some() {
                let run: Option<&str> = row.try_get(13).map_err(backend)?;
                agent.set_run(run.ok_or(StoreError::InconsistentState)?)?;
                if let Some(key) = row.try_get::<Option<String>, _>(14).map_err(backend)? {
                    agent.set_work((key, row.try_get(15).map_err(backend)?, row.try_get(16).map_err(backend)?,
                        row.try_get(17).map_err(backend)?, row.try_get(18).map_err(backend)?, row.try_get(19).map_err(backend)?,
                        row.try_get(20).map_err(backend)?, row.try_get(21).map_err(backend)?))?;
                }
            }
            agents.push(agent);
        }
    }
    Ok(DirectoryPage { agents, upper, total })
}
