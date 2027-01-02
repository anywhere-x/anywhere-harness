use rusqlite::{OptionalExtension, Transaction, params};

use crate::providers::directory_sql::{ChildResumeSql, DirectoryDialect, agent_fields};
use crate::store::{ConfigProvenanceScope, LeaseToken, StoreError, subagent_directory::{
    DirectoryAgent, DirectoryPage, DirectoryWindow,
    ChildResumeRow, ChildResumeSnapshot, SubagentDirectoryStore, WORK_KINDS, WorkRow, DirectoryRead,
}};

use super::{SqliteProvider, super::config_provenance::config_provenance_at};

impl SubagentDirectoryStore for SqliteProvider {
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
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(&tx, caller, Some(&token))?.is_none() {
                return Err(StoreError::Forbidden);
            }
            static SQL: std::sync::LazyLock<String> =
                std::sync::LazyLock::new(|| ChildResumeSql::new(DirectoryDialect::Sqlite).statement());
            let row: ChildResumeRow = tx.prepare_cached(&SQL)?
                .query_row(params![session, parent, product, child],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
                .optional()?.ok_or(StoreError::AgentNotFound)?;
            tx.commit()?;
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
        let session = caller.session_id.to_owned();
        let parent = caller.agent_id.to_owned();
        let product = caller.product_id.to_owned();
        let config_seq = caller.config_seq;
        let token = token.clone();
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let caller = ConfigProvenanceScope {
                session_id: &session, agent_id: &parent, product_id: &product, config_seq,
            };
            if config_provenance_at(&tx, caller, Some(&token))?.is_none() {
                return Err(StoreError::Forbidden);
            }
            let page = page(&tx, (&session, &parent, &product), read)?;
            tx.commit()?;
            Ok(page)
        }).await
    }
}

const CHILDREN: &str = "a.session_id=?1 AND a.parent_agent_id=?2 AND a.product_id=?3
    AND a.creation_state IN ('dispatched','created')";

fn page(tx: &Transaction<'_>, (session, parent, product): (&str, &str, &str), read: DirectoryRead) -> Result<DirectoryPage, StoreError> {
    let DirectoryRead { window, limit, .. } = read;
    let (count, max): (i64, Option<String>) = tx.prepare_cached(&format!(
        "SELECT count(*), max(a.agent_id) FROM view_agent a WHERE {CHILDREN} AND (?4 IS NULL OR a.agent_id<=?4)"
    ))?.query_row(params![session, parent, product, window.upper], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let upper = window.upper.or(max);
    let mut agents = Vec::new();
    if let Some(upper) = &upper {
        let mut query = tx.prepare_cached(&format!(
            "SELECT {} FROM view_agent a WHERE {CHILDREN}
             AND a.agent_id>?4 AND a.agent_id<=?5 ORDER BY a.agent_id LIMIT ?6",
            agent_fields(DirectoryDialect::Sqlite),
        ))?;
        let rows = query.query_map(params![session, parent, product,
            window.after.as_deref().unwrap_or_default(), upper, limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?,
                row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?, row.get(11)?, row.get(12)?))
        })?;
        for row in rows {
            let mut agent = DirectoryAgent::decode(row?)?;
            work(tx, product, session, &mut agent)?;
            agents.push(agent);
        }
    }
    Ok(DirectoryPage { agents, upper, total: count })
}

fn work(tx: &Transaction<'_>, product: &str, session: &str, agent: &mut DirectoryAgent) -> Result<(), StoreError> {
    let Some(run) = &agent.run_id else { return Ok(()); };
    let scope = params![session, agent.agent_id, run, product];
    let card: String = tx.prepare_cached(
        "SELECT payload FROM view_timeline WHERE session_id=?1 AND agent_id=?2 AND entry_key=?3
         AND run_id=?3 AND product_id=?4 AND kind='run'",
    )?.query_row(scope, |row| row.get(0)).optional()?.ok_or(StoreError::InconsistentState)?;
    let row: Option<WorkRow> = tx.prepare_cached(&format!(
        "SELECT entry_key, kind, step, seq, idx, rev, last_seq, payload FROM view_timeline
         WHERE session_id=?1 AND agent_id=?2 AND run_id=?3 AND product_id=?4 AND {WORK_KINDS}
         ORDER BY last_seq DESC, seq DESC, idx DESC LIMIT 1",
    ))?.query_row(scope, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?))).optional()?;
    agent.set_run(&card)?;
    if let Some(row) = row {
        agent.set_work(row)?;
    }
    Ok(())
}
