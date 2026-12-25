use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_mysql::{MySql, MySqlConnection, MySqlRow};

use crate::{
    store::{
        BlockResolution, ConfigProvenance, StoreError,
        ai_review::{
            AiReviewAnchor, AiReviewConclusion, AiReviewFailure, AiReviewInput, AiReviewStatus,
            AiReviewStore, AiReviewTarget, AnchorRow, ReviewWindow, StatusRow,
            USER_ROW_LIMIT, UserRow, pending_status,
        },
    },
};

use super::{
    MysqlProvider, Target, WriteStage, backend, begin_read_snapshot, db_now, end_pending,
    read_product_pending,
};

impl AiReviewStore for MysqlProvider {
    async fn read_ai_review(&self, target: &AiReviewTarget) -> Result<Option<AiReviewInput>, StoreError> {
        let seq = target.sequence()?;
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            let input = read_input(&mut conn, target, seq).await?;
            conn.commit().await?;
            Ok(input)
        }).await
    }

    async fn ai_review_status(&self, target: &AiReviewTarget, source: &ConfigProvenance) -> Result<AiReviewStatus, StoreError> {
        let seq = target.sequence()?;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let row = scoped_row::<StatusRow>(&mut conn, STATUS, target, seq).await?;
            conn.finish_autocommit_read().await?;
            pending_status(target, source, row)
        }).await
    }

    async fn finish_ai_review(
        &self,
        target: &AiReviewTarget,
        mut conclusion: AiReviewConclusion,
    ) -> Result<BlockResolution, StoreError> {
        let seq = target.sequence()?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(&target.session_id).await?;
            if let Some(product) = conclusion.product_to_lock()
                && query("SELECT 1 FROM products WHERE id = ? FOR SHARE NOWAIT")
                    .bind(product).fetch_optional(&mut *conn).await.map_err(backend)?.is_none()
            {
                conclusion = AiReviewConclusion::Unavailable(AiReviewFailure::AuthorizationRevoked);
            }
            let resolved = if let Some(anchor) = read_anchor(&mut conn, target, seq).await? {
                let scope = scope(target);
                if !read_product_pending(&mut conn, scope, anchor.product_id()).await?.contains(&anchor.block) {
                    return Err(StoreError::InconsistentState);
                }
                let end = conclusion.into_end(&anchor)?;
                let (version, wake) = end_pending(&mut conn, scope, anchor.product_id(), &anchor.block, &end).await?;
                BlockResolution::Resolved { version, wake }
            } else {
                BlockResolution::NotFound
            };
            stage.commit(conn, matches!(resolved, BlockResolution::Resolved { .. })).await?;
            Ok(resolved)
        }).await;
        stage.classify(result)
    }
}

fn scope(target: &AiReviewTarget) -> Target<'_> {
    Target { session_id: &target.session_id, agent_id: &target.agent_id }
}

async fn read_input(conn: &mut MySqlConnection, target: &AiReviewTarget, seq: i64) -> Result<Option<AiReviewInput>, StoreError> {
    let Some(anchor) = read_anchor(conn, target, seq).await? else { return Ok(None); };
    if !read_product_pending(conn, scope(target), &target.product_id).await?.contains(&anchor.block) {
        return Err(StoreError::InconsistentState);
    }
    let runs = query_scalar(RUNS)
        .bind(&target.product_id).bind(&target.session_id).bind(&target.agent_id)
        .bind(&target.run_id).bind(&target.run_id).bind(seq)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    let window = ReviewWindow::new(target, runs);
    let [first, second, third] = window.ids();
    let messages = query_as::<MySql, UserRow>(INPUTS).bind(&target.product_id).bind(&target.session_id).bind(&target.agent_id)
        .bind(seq).bind(first).bind(second).bind(third).bind(USER_ROW_LIMIT)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    anchor.input(target, ReviewWindow::messages(messages)?).map(Some)
}

async fn read_anchor(conn: &mut MySqlConnection, target: &AiReviewTarget, seq: i64) -> Result<Option<AiReviewAnchor>, StoreError> {
    let row = scoped_row::<AnchorRow>(conn, ANCHOR, target, seq).await?;
    row.map(|row| AiReviewAnchor::decode(target, row)).transpose().map(Option::flatten)
}

async fn scoped_row<R: Send + Unpin + for<'r> FromRow<'r, MySqlRow>>(
    conn: &mut MySqlConnection, sql: &str, target: &AiReviewTarget, seq: i64,
) -> Result<Option<R>, StoreError> {
    query_as::<MySql, R>(sql).bind(seq).bind(target.start_key())
        .bind(&target.product_id).bind(&target.session_id).bind(&target.agent_id).bind(&target.run_id)
        .bind(&target.block_id).bind(&target.call_id).fetch_optional(conn).await.map_err(backend)
}

macro_rules! scoped_query {
    ($columns:literal) => {
        concat!("SELECT a.product_id COLLATE utf8mb4_0900_ai_ci,
           CASE WHEN p.status = 'enabled' THEN p.product_auth_version ELSE 0 END,
           CASE WHEN p.status = 'enabled' THEN p.product_key_version ELSE 0 END, ", $columns, ", ", db_now!(), "
         FROM view_agent a LEFT JOIN products p ON p.id = a.product_id
         JOIN view_run_step s ON s.product_id = a.product_id AND s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.seq = ?
           AND s.type = 'approval.started' AND s.run_id = a.run_id AND s.step = a.step
           AND CAST(s.source_key AS BINARY) = CAST(? AS BINARY)
           AND s.seq > a.open_model_seq AND s.seq <= a.folded_through
         WHERE a.product_id = ? AND a.session_id = ? AND a.agent_id = ? AND a.run_id = ? AND a.blocks IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND EXISTS (SELECT 1 FROM JSON_TABLE(a.blocks, '$[*]' COLUMNS (
                          block_id VARCHAR(255) PATH '$.block_id' ERROR ON ERROR,
                          call_id LONGTEXT PATH '$.call_id' ERROR ON ERROR
                        )) AS pending
                        WHERE CAST(pending.block_id AS BINARY) = CAST(? AS BINARY)
                          AND CAST(pending.call_id AS BINARY) = CAST(? AS BINARY))")
    };
}
const ANCHOR: &str = scoped_query!("s.content, s.content_digest, s.format_version, s.approval_config, s.approval_config_digest");
const STATUS: &str = scoped_query!("a.blocks");
const RUNS: &str = "SELECT r.entry_key COLLATE utf8mb4_0900_ai_ci
    FROM view_timeline r
    WHERE r.product_id = ? AND r.session_id = ? AND r.agent_id = ? AND r.kind = 'run'
      AND JSON_TYPE(JSON_EXTRACT(r.payload, '$.started_at')) IN ('INTEGER', 'DOUBLE')
      AND r.seq <= (SELECT current_run.seq FROM view_timeline current_run
                     WHERE current_run.product_id = r.product_id
                       AND current_run.session_id = r.session_id AND current_run.agent_id = r.agent_id
                       AND current_run.entry_key_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                       AND CAST(current_run.entry_key AS BINARY) = CAST(? AS BINARY)
                       AND current_run.kind = 'run' AND current_run.seq < ?)
    ORDER BY r.seq DESC, r.idx DESC LIMIT 3";
const INPUTS: &str = "SELECT content, content_digest FROM view_review_input
                       WHERE product_id = ? AND session_id = ? AND agent_id = ? AND seq < ?
                         AND run_id IN (?, ?, ?) ORDER BY seq LIMIT ?";
