use sqlx_core::query_as::query_as;

use super::{MysqlProvider, StoreError, backend};
use crate::{
    providers::mysql::database::{
        Checkout,
        read_batch::BatchRead,
    },
    store::observe::docs::ParentRevision,
};

pub(in crate::providers::mysql) use crate::store::observe::docs::ParentCheck;

impl BatchRead for ParentCheck {
    type Output = Option<ParentRevision>;
    const SQL: &'static str = BATCH_SQL;

    async fn read_one(self, conn: Checkout) -> Result<Self::Output, StoreError> {
        let Self(product, session, agent) = self;
        read_point(conn, &product, &session, &agent).await
    }

    async fn read_batch(mut conn: Checkout, json: String) -> Result<Vec<Self::Output>, StoreError> {
        let rows: Vec<(Option<String>, Option<i64>)> = query_as(BATCH_SQL)
            .bind(json)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
        conn.finish_autocommit_read().await?;
        Ok(rows.into_iter().map(ParentCheck::result).collect())
    }
}

pub(super) async fn read(
    provider: &MysqlProvider,
    product: &str,
    session: &str,
    agent: &str,
) -> Result<Option<ParentRevision>, StoreError> {
    let Some(check) = ParentCheck::bounded(product, session, agent) else {
        return read_point(provider.checkout().await?, product, session, agent).await;
    };
    provider.parent_batcher.read(provider, check).await
}

async fn read_point(
    mut conn: Checkout,
    product: &str,
    session: &str,
    agent: &str,
) -> Result<Option<ParentRevision>, StoreError> {
    let parent: Option<(String, i64)> = query_as(
        "SELECT parent.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, parent.rev
         FROM view_agent AS child
         JOIN view_agent AS parent ON parent.session_id = child.session_id
             AND parent.product_id = child.product_id
             AND parent.agent_id = child.parent_agent_id AND parent.creation_state = 'created'
         WHERE child.session_id = ? AND child.agent_id = ? AND child.product_id = ?
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = child.session_id AND b.product_id = child.product_id)",
    )
    .bind(session)
    .bind(agent)
    .bind(product)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    conn.finish_autocommit_read().await?;
    Ok(parent.map(|(agent_id, revision)| ParentRevision { agent_id, revision }))
}

// A miss must keep its slot so the batcher can pair replies with callers.
const BATCH_SQL: &str = "SELECT parent.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, parent.rev
    FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ordinal FOR ORDINALITY,
        product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR
    )) AS requested
    LEFT JOIN view_agent AS child ON child.product_id = requested.product_id
        AND child.session_id = requested.session_id AND child.agent_id = requested.agent_id
    LEFT JOIN view_agent AS parent ON parent.product_id = child.product_id
        AND parent.session_id = child.session_id AND parent.agent_id = child.parent_agent_id
        AND parent.creation_state = 'created'
        AND NOT EXISTS (SELECT 1 FROM archive_block b
                        WHERE b.session_id = child.session_id AND b.product_id = child.product_id)
    ORDER BY requested.ordinal";

use super::{CHILD_FIELDS, MySqlConnection, Target, decode_subagents, field, query};
pub(in crate::providers::mysql) use crate::store::observe::docs::DirectoryRead;
use crate::store::observe::docs::{DirectoryAnswer, PublicationRead, PublicationWindow};
use std::sync::LazyLock;

pub(super) async fn directory(
    provider: &MysqlProvider, product: &str, target: &Target, from: i64, min: i64,
) -> Result<DirectoryAnswer, StoreError> {
    let Some(read) = DirectoryRead::bounded(product, &target.session, &target.agent, from, min) else {
        return Ok(None);
    };
    provider.directory_batcher.read(provider, read).await
}

// Authorize and prove the entire interval in one statement. Inspect at most two
// changed keys before fetching any payload. A second child forces a fresh read,
// including when only one of its siblings would fit the byte budget.
static DIRECTORY_SQL: LazyLock<String> = LazyLock::new(|| format!(
    "SELECT CAST(r.ordinal AS SIGNED) AS slot, {CHILD_FIELDS},
            m.config AS parent_config, m.blocks AS parent_blocks, m.rev AS parent_rev,
            m.agent_rev AS parent_agent_rev, m.inbox_rev AS parent_inbox_rev
     FROM JSON_TABLE(?, '$[*]' COLUMNS (
         ordinal FOR ORDINALITY,
         product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
         session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
         agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
         floor_rev BIGINT PATH '$[3]' ERROR ON ERROR,
         min_rev BIGINT PATH '$[4]' ERROR ON ERROR
     )) AS r
     STRAIGHT_JOIN view_agent m FORCE INDEX (view_agent_main)
       ON m.product_id = r.product_id AND m.main_session_id = r.session_id AND m.agent_id = r.agent_id
     JOIN products p ON p.id = m.product_id AND p.status = 'enabled'
     JOIN LATERAL (
         SELECT MIN(keys_in_interval.agent_id) AS agent_id FROM LATERAL (
             SELECT c.agent_id FROM view_agent c FORCE INDEX (view_agent_subagent_changes)
             WHERE c.product_id = m.product_id AND c.session_id = m.session_id
               AND c.parent_agent_id = m.agent_id AND c.creation_state IN ('dispatched', 'created')
               AND c.subagent_change_rev > r.floor_rev LIMIT 2
         ) AS keys_in_interval HAVING COUNT(*) = 1
     ) AS changed ON TRUE
     STRAIGHT_JOIN view_agent a FORCE INDEX (PRIMARY)
       ON a.product_id = m.product_id AND a.session_id = m.session_id
      AND a.parent_agent_id = m.agent_id AND a.agent_id = changed.agent_id
     WHERE m.creation_state = 'created' AND m.rev >= r.min_rev
       AND m.agent_rev BETWEEN 0 AND r.floor_rev AND m.inbox_rev BETWEEN 0 AND r.floor_rev
       AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id = m.product_id AND b.session_id = m.session_id)
       AND NOT EXISTS (SELECT 1 FROM view_timeline t FORCE INDEX (view_timeline_revision)
           WHERE t.product_id = m.product_id AND t.session_id = m.session_id AND t.agent_id = m.agent_id AND t.rev > r.floor_rev)
       AND NOT EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_child_pending)
           WHERE c.product_id = m.product_id AND c.session_id = m.session_id
             AND c.parent_agent_id = m.agent_id AND c.child_directory_pending = TRUE)
       AND COALESCE(OCTET_LENGTH(m.config), 0) + COALESCE(OCTET_LENGTH(m.blocks), 0)
           + COALESCE(OCTET_LENGTH(a.parent_call_id), 0) + COALESCE(OCTET_LENGTH(a.last_title), 0)
           + COALESCE(OCTET_LENGTH(a.last_reason), 0) + COALESCE(OCTET_LENGTH(a.dispatch_run), 0) <= ?"
));

impl BatchRead for DirectoryRead {
    const GATHER_DOCUMENTS: bool = true;
    type Output = DirectoryAnswer;
    const SQL: &'static str = "";
    const MAX_REQUESTS: usize = PublicationRead::GROUP_LIMIT;

    fn statement_bytes() -> usize { DIRECTORY_SQL.len() }

    async fn read_one(self, mut conn: Checkout) -> Result<DirectoryAnswer, StoreError> {
        let json = serde_json::to_string(&[&self]).map_err(StoreError::backend)?;
        let answer = read_changes(&mut conn, &json, std::slice::from_ref(&self)).await?
            .pop().ok_or(StoreError::InconsistentState)?;
        if answer.is_some() {
            conn.finish_autocommit_read().await?;
            return Ok(answer);
        }
        // Only the connection is reused. The snapshot must repeat authorization
        // and include every change, even one committed after the directory probe.
        let PublicationRead(product, session, agent, from, min) = self.0;
        let window = PublicationWindow::new(from, min).map_err(|_| StoreError::InconsistentState)?;
        let mut conn = conn.begin_read_snapshot().await?;
        let result = super::project_committed_docs(&mut conn, &product, &Target { session, agent }, window).await;
        conn.commit().await?;
        Ok(Some(result))
    }

    async fn read_batch(mut conn: Checkout, json: String) -> Result<Vec<DirectoryAnswer>, StoreError> {
        let requests: Vec<Self> = serde_json::from_str(&json).map_err(StoreError::backend)?;
        let answers = read_changes(&mut conn, &json, &requests).await?;
        conn.finish_autocommit_read().await?;
        Ok(answers)
    }
}

async fn read_changes(
    conn: &mut MySqlConnection, json: &str, requests: &[DirectoryRead],
) -> Result<Vec<DirectoryAnswer>, StoreError> {
    let budget = crate::store::observe::docs::MAX_DOCS_BATCH_BYTES / requests.len();
    let rows = query(&DIRECTORY_SQL).bind(json).bind(budget as i64)
        .fetch_all(conn).await.map_err(backend)?;
    DirectoryRead::answers(requests, rows, |row| field(row, "slot"), |request, row| {
        request.project(field(row, "parent_rev")?, field(row, "parent_agent_rev")?,
            field(row, "parent_inbox_rev")?, field(row, "parent_blocks")?, field(row, "parent_config")?,
            |agent, config, rev| decode_subagents(std::slice::from_ref(row), agent, config, rev))
    })
}
