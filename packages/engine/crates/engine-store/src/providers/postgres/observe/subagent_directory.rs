use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, row::Row};
use sqlx_postgres::PgConnection;

use crate::providers::directory_sql::{ChildResumeSql, DirectoryDialect, DirectorySql, agent_fields};
use crate::store::{ConfigProvenanceScope, LeaseToken, StoreError, subagent_directory::{
    AgentRow, DirectoryRead, DirectoryPage, DirectoryWindow,
    ChildResumeRow, ChildResumeSnapshot, SubagentDirectoryStore,
}};

use super::{PostgresProvider, super::config_provenance::config_provenance_at};

impl SubagentDirectoryStore for PostgresProvider {
    async fn child_resume_snapshot(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        child: &str,
    ) -> Result<ChildResumeSnapshot, StoreError> {
        let (session, parent, product, child) = (caller.session_id.to_owned(), caller.agent_id.to_owned(),
            caller.product_id.to_owned(), child.to_owned());
        let config_seq = caller.config_seq;
        let token = token.clone();
        self.read_snapshot(move |conn| Box::pin(async move {
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(conn, caller, Some(&token)).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            static SQL: std::sync::LazyLock<String> =
                std::sync::LazyLock::new(|| ChildResumeSql::new(DirectoryDialect::Postgres).statement());
            let row: ChildResumeRow = query_as(&SQL)
                .bind(&session).bind(&parent).bind(&product).bind(&child)
                .fetch_optional(conn).await.map_err(super::backend)?
                .ok_or(StoreError::AgentNotFound)?;
            ChildResumeSnapshot::decode(row)
        })).await
    }

    async fn subagent_directory(
        &self,
        caller: ConfigProvenanceScope<'_>,
        token: &LeaseToken,
        window: DirectoryWindow,
    ) -> Result<DirectoryPage, StoreError> {
        let read = DirectoryRead::plan(caller, window)?;
        let session = caller.session_id.to_owned();
        let parent = caller.agent_id.to_owned();
        let product = caller.product_id.to_owned();
        let token = token.clone();
        self.read(move |conn| Box::pin(async move {
            page(conn, (&session, &parent, &product), read, &token).await
        })).await
    }
}

type PgAgentRow = (
    String, Option<String>, Option<String>, String, String, Option<String>,
    Option<Vec<u8>>, Option<Vec<u8>>, Option<String>, Option<String>, Option<String>, bool,
    Option<String>,
);

pub(super) fn agent_row(row: PgAgentRow) -> Result<AgentRow, StoreError> {
    let (id, definition, call, creation, state, run, title, task, outcome, blocks, config, suspended, agent_name) = row;
    let text = |raw: Option<Vec<u8>>| {
        raw.map(String::from_utf8).transpose().map_err(|_| StoreError::InconsistentState)
    };
    Ok((id, definition, call, creation, state, run, text(title)?, text(task)?, outcome, blocks, config, suspended, agent_name))
}

async fn page(
    db: &mut PgConnection,
    (session, parent, product): (&str, &str, &str),
    read: DirectoryRead,
    token: &LeaseToken,
) -> Result<DirectoryPage, StoreError> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| DirectorySql {
        now: super::super::database::comparison_now!(),
        fields: agent_fields(DirectoryDialect::Postgres),
        id: r#"a.agent_id COLLATE "C""#,
        upper: "b.highest",
        latest: "latest.entry_key, latest.kind",
        run_key: "",
        args: ["$1", "$2", "$3", "$4", "$5", "$6::text", "$6", "$7", "$8"],
    }.statement());
    let DirectoryRead { sequence, window, limit } = read;
    let rows = query(&SQL).bind(session).bind(parent).bind(product).bind(sequence).bind(&token.0)
        .bind(&window.upper)
        .bind(window.after.as_deref().unwrap_or_default())
        .bind(limit as i64)
        .fetch_all(db).await.map_err(StoreError::backend)?;
    let first = rows.first().ok_or(StoreError::Forbidden)?;
    let proof = (first.try_get(22).map_err(StoreError::backend)?, first.try_get(23).map_err(StoreError::backend)?,
        first.try_get(24).map_err(StoreError::backend)?);
    let mut page = DirectoryPage::authorized(product, proof, window,
        first.try_get(25).map_err(StoreError::backend)?, first.try_get(26).map_err(StoreError::backend)?)?;
    for row in rows {
        if row.try_get::<Option<&str>, _>(0).map_err(StoreError::backend)?.is_none() {
            continue;
        }
        let agent = agent_row(PgAgentRow::from_row(&row).map_err(StoreError::backend)?)?;
        let run = row.try_get(13).map_err(StoreError::backend)?;
        let work = match row.try_get::<Option<String>, _>(14).map_err(StoreError::backend)? {
            None => None,
            Some(key) => Some((
                key,
                row.try_get(15).map_err(StoreError::backend)?,
                row.try_get(16).map_err(StoreError::backend)?,
                row.try_get(17).map_err(StoreError::backend)?,
                row.try_get(18).map_err(StoreError::backend)?,
                row.try_get(19).map_err(StoreError::backend)?,
                row.try_get(20).map_err(StoreError::backend)?,
                row.try_get(21).map_err(StoreError::backend)?,
            )),
        };
        page.push_row(agent, run, work)?;
    }
    Ok(page)
}
