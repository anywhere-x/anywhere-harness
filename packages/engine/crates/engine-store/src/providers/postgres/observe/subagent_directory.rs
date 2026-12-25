use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, row::Row};
use sqlx_postgres::PgConnection;

use crate::store::{ConfigProvenanceScope, LeaseToken, StoreError, subagent_directory::{
    AGENT_FIELDS, AgentRow, DirectoryAgent, DirectoryPage, DirectoryWindow,
    CHILD_RESUME_SQL, ChildResumeRow, ChildResumeSnapshot, SubagentDirectoryStore, WORK_KINDS, subagent_budget,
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
            let row: ChildResumeRow = query_as(CHILD_RESUME_SQL)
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
        window.validate()?;
        let session = caller.session_id.to_owned();
        let parent = caller.agent_id.to_owned();
        let product = caller.product_id.to_owned();
        let config_seq = caller.config_seq;
        let token = token.clone();
        self.read_snapshot(move |conn| Box::pin(async move {
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(conn, caller, Some(&token)).await?.is_none() {
                return Err(StoreError::Forbidden);
            }
            page(conn, (&session, &parent, &product), window).await
        })).await
    }
}

const CHILDREN: &str = "a.session_id=$1 AND a.parent_agent_id=$2 AND a.product_id=$3
    AND a.creation_state IN ('dispatched','created')";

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

async fn page(db: &mut PgConnection, (session, parent, product): (&str, &str, &str), window: DirectoryWindow) -> Result<DirectoryPage, StoreError> {
    let (total, max): (i64, Option<String>) = query_as(&format!(
        "SELECT count(*), max(a.agent_id COLLATE \"C\") FROM view_agent a WHERE {CHILDREN}
         AND ($4::text IS NULL OR a.agent_id COLLATE \"C\" <= $4)"
    )).bind(session).bind(parent).bind(product).bind(&window.upper)
        .fetch_one(&mut *db).await.map_err(StoreError::backend)?;
    let upper = window.upper.or(max);
    let mut agents = Vec::new();
    if let Some(upper) = &upper {
        // Materialize the bounded agent window before probing its Run and latest work cards.
        let sql = format!(
            "SELECT {AGENT_FIELDS}, run.payload, latest.entry_key, latest.kind,
                    latest.step, latest.seq, latest.idx, latest.rev, latest.last_seq, latest.payload
             FROM (
                 SELECT a.* FROM view_agent a WHERE {CHILDREN}
                   AND a.agent_id COLLATE \"C\" > $4 AND a.agent_id COLLATE \"C\" <= $5
                 ORDER BY a.agent_id COLLATE \"C\" LIMIT $6
             ) a
             LEFT JOIN view_timeline run ON run.product_id = a.product_id AND run.session_id = a.session_id
              AND run.agent_id = a.agent_id AND run.entry_key = a.run_id AND run.run_id = a.run_id
              AND run.kind = 'run'
             LEFT JOIN LATERAL (
                 SELECT entry_key, kind, step, seq, idx, rev, last_seq, payload FROM view_timeline
                 WHERE product_id = a.product_id AND session_id = a.session_id AND agent_id = a.agent_id
                   AND run_id = a.run_id AND {WORK_KINDS}
                 ORDER BY last_seq DESC, seq DESC, idx DESC LIMIT 1
             ) latest ON true
             ORDER BY a.agent_id COLLATE \"C\""
        );
        let rows = query(&sql).bind(session).bind(parent).bind(product)
            .bind(window.after.as_deref().unwrap_or_default()).bind(upper)
            .bind(subagent_budget("list_agents") as i64 + 1).fetch_all(&mut *db).await.map_err(StoreError::backend)?;
        for row in rows {
            let mut agent = DirectoryAgent::decode(agent_row(PgAgentRow::from_row(&row).map_err(StoreError::backend)?)?)?;
            if agent.run_id.is_some() {
                let run: Option<&str> = row.try_get(13).map_err(StoreError::backend)?;
                agent.set_run(run.ok_or(StoreError::InconsistentState)?)?;
                if let Some(key) = row.try_get::<Option<String>, _>(14).map_err(StoreError::backend)? {
                    agent.set_work((key, row.try_get(15).map_err(StoreError::backend)?, row.try_get(16).map_err(StoreError::backend)?,
                        row.try_get(17).map_err(StoreError::backend)?, row.try_get(18).map_err(StoreError::backend)?, row.try_get(19).map_err(StoreError::backend)?,
                        row.try_get(20).map_err(StoreError::backend)?, row.try_get(21).map_err(StoreError::backend)?))?;
                }
            }
            agents.push(agent);
        }
    }
    Ok(DirectoryPage { agents, upper, total })
}
