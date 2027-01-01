use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::providers::directory_sql::DirectorySql;
use crate::store::{ConfigProvenanceScope, LeaseToken, StoreError, subagent_directory::{
    MYSQL_AGENT_FIELDS, AgentRow, DirectoryRead, DirectoryPage, DirectoryWindow,
    CHILD_RESUME_SQL, ChildResumeRow, ChildResumeSnapshot, SubagentDirectoryStore,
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
        let read = DirectoryRead::plan(caller, window)?;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let page = page(&mut conn, (caller.session_id, caller.agent_id, caller.product_id), read, token).await?;
            conn.finish_autocommit_read().await?;
            Ok(page)
        }).await
    }
}

async fn page(
    db: &mut MySqlConnection,
    (session, parent, product): (&str, &str, &str),
    read: DirectoryRead,
    token: &LeaseToken,
) -> Result<DirectoryPage, StoreError> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| DirectorySql {
        now: super::super::database::comparison_now!(),
        fields: MYSQL_AGENT_FIELDS,
        id: "a.agent_id",
        upper: "b.highest COLLATE utf8mb4_0900_ai_ci",
        latest: "latest.entry_key COLLATE utf8mb4_0900_ai_ci, latest.kind COLLATE utf8mb4_0900_ai_ci",
        run_key: "AND run.entry_key_digest = UNHEX(SHA2(CAST(a.run_id AS BINARY), 256))",
        args: ["?"; 9],
    }.statement());
    let DirectoryRead { sequence, window, limit } = read;
    let rows = query(&SQL).bind(session).bind(parent).bind(product).bind(sequence).bind(&token.0)
        .bind(&window.upper).bind(&window.upper).bind(&window.upper).bind(&window.upper)
        .bind(window.after.as_deref().unwrap_or_default())
        .bind(limit as u32)
        .fetch_all(db).await.map_err(backend)?;
    let first = rows.first().ok_or(StoreError::Forbidden)?;
    let proof = (first.try_get(22).map_err(backend)?, first.try_get(23).map_err(backend)?,
        first.try_get(24).map_err(backend)?);
    let mut page = DirectoryPage::authorized(product, proof, window,
        first.try_get(25).map_err(backend)?, first.try_get(26).map_err(backend)?)?;
    for row in rows {
        if row.try_get::<Option<&str>, _>(0).map_err(backend)?.is_none() {
            continue;
        }
        let agent = AgentRow::from_row(&row).map_err(backend)?;
        let run = row.try_get(13).map_err(backend)?;
        let work = match row.try_get::<Option<String>, _>(14).map_err(backend)? {
            None => None,
            Some(key) => Some((
                key,
                row.try_get(15).map_err(backend)?,
                row.try_get(16).map_err(backend)?,
                row.try_get(17).map_err(backend)?,
                row.try_get(18).map_err(backend)?,
                row.try_get(19).map_err(backend)?,
                row.try_get(20).map_err(backend)?,
                row.try_get(21).map_err(backend)?,
            )),
        };
        page.push_row(agent, run, work)?;
    }
    Ok(page)
}
