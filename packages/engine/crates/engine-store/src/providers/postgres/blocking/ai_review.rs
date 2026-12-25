use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::{
    store::{
        BlockResolution, ConfigProvenance, StoreError,
        ai_review::{
            AiReviewAnchor, AiReviewConclusion, AiReviewInput, AiReviewStatus, AiReviewStore,
            AiReviewTarget, AnchorRow, ReviewWindow, StatusRow, USER_ROW_LIMIT, UserRow,
            pending_status,
        },
    },
};

use super::{PostgresProvider, Target, end_pending, lock_blocked_agent, read_pending};

impl AiReviewStore for PostgresProvider {
    async fn read_ai_review(&self, target: &AiReviewTarget) -> Result<Option<AiReviewInput>, StoreError> {
        let seq = target.sequence()?;
        let target = target.clone();
        self.read_snapshot(move |connection| Box::pin(async move {
            let Some(anchor) = read_anchor(connection, &target, seq).await? else { return Ok(None); };
            if !read_pending(connection, scope(&target), &target.product_id).await?.contains(&anchor.block) {
                return Err(StoreError::InconsistentState);
            }
            let runs = query_scalar(RUNS).bind(&target.session_id).bind(&target.agent_id)
                .bind(seq).bind(&target.product_id).bind(&target.run_id)
                .fetch_all(&mut *connection).await.map_err(StoreError::backend)?;
            let window = ReviewWindow::new(&target, runs);
            let [first, second, third] = window.ids();
            let messages = query_as::<Postgres, UserRow>(INPUTS).bind(&target.session_id)
                .bind(&target.agent_id).bind(seq).bind(first).bind(second).bind(third).bind(USER_ROW_LIMIT).bind(&target.product_id)
                .fetch_all(&mut *connection).await.map_err(StoreError::backend)?;
            anchor.input(&target, ReviewWindow::messages(messages)?).map(Some)
        })).await
    }

    async fn ai_review_status(&self, target: &AiReviewTarget, source: &ConfigProvenance) -> Result<AiReviewStatus, StoreError> {
        let seq = target.sequence()?;
        let row = read_row::<StatusRow>(self, STATUS, target, seq).await?;
        pending_status(target, source, row)
    }

    async fn finish_ai_review(
        &self,
        target: &AiReviewTarget,
        mut conclusion: AiReviewConclusion,
    ) -> Result<BlockResolution, StoreError> {
        let seq = target.sequence()?;
        let target = target.clone();
        let session_id = target.session_id.clone();
        self.write(Some(&session_id), move |connection| Box::pin(async move {
            if let Some(product) = conclusion.product_to_lock()
                && query("SELECT 1 FROM products WHERE id = $1 FOR SHARE")
                    .bind(product).fetch_optional(&mut *connection).await.map_err(StoreError::backend)?.is_none()
            {
                conclusion = AiReviewConclusion::Unavailable(crate::store::ai_review::AiReviewFailure::AuthorizationRevoked);
            }
            let scope = scope(&target);
            let Some(anchor) = read_anchor(connection, &target, seq).await? else {
                return Ok(BlockResolution::NotFound);
            };
            let Some(agent) = lock_blocked_agent(connection, scope, anchor.product_id()).await? else {
                return Ok(BlockResolution::NotFound);
            };
            if !agent.pending.contains(&anchor.block) {
                return Err(StoreError::InconsistentState);
            }
            let end = conclusion.into_end(&anchor)?;
            let (version, wake) = end_pending(connection, scope, &agent.state, &anchor.block, &end).await?;
            Ok(BlockResolution::Resolved { version, wake })
        })).await
    }
}

fn scope(target: &AiReviewTarget) -> Target<'_> {
    Target { session_id: &target.session_id, agent_id: &target.agent_id }
}

async fn read_anchor(connection: &mut PgConnection, target: &AiReviewTarget, seq: i64) -> Result<Option<AiReviewAnchor>, StoreError> {
    let row = scoped_row::<AnchorRow>(connection, ANCHOR, target, seq).await?;
    row.map(|row| AiReviewAnchor::decode(target, row)).transpose().map(Option::flatten)
}

async fn read_row<R: Send + Unpin + for<'r> sqlx_core::from_row::FromRow<'r, sqlx_postgres::PgRow> + 'static>(
    provider: &PostgresProvider, sql: &'static str, target: &AiReviewTarget, seq: i64,
) -> Result<Option<R>, StoreError> {
    let target = target.clone();
    provider.read(move |connection| Box::pin(async move {
        scoped_row(connection, sql, &target, seq).await
    })).await
}

async fn scoped_row<R: Send + Unpin + for<'r> sqlx_core::from_row::FromRow<'r, sqlx_postgres::PgRow>>(
    conn: &mut PgConnection, sql: &str, target: &AiReviewTarget, seq: i64,
) -> Result<Option<R>, StoreError> {
    query_as::<Postgres, R>(sql).bind(&target.session_id).bind(&target.agent_id)
        .bind(&target.run_id).bind(seq).bind(&target.call_id).bind(target.start_key())
        .bind(&target.block_id).bind(&target.product_id).fetch_optional(conn).await.map_err(StoreError::backend)
}

macro_rules! scoped_query {
    ($columns:literal) => {
        concat!("SELECT a.product_id,
           CASE WHEN p.status = 'enabled' THEN p.product_auth_version ELSE 0 END,
           CASE WHEN p.status = 'enabled' THEN p.product_key_version ELSE 0 END, ", $columns, "
         FROM view_agent a LEFT JOIN products p ON p.id = a.product_id
         JOIN view_run_step s ON s.product_id = a.product_id AND s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.seq = $4
           AND s.type = 'approval.started' AND s.run_id = a.run_id AND s.step = a.step
           AND s.source_key = $6 AND s.seq > a.open_model_seq AND s.seq <= a.folded_through
         WHERE a.session_id = $1 AND a.agent_id = $2 AND a.run_id = $3 AND a.product_id = $8 AND a.blocks IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND EXISTS (SELECT 1 FROM json_array_elements(a.blocks::json) pending
                        WHERE pending->>'block_id' = $7 AND pending->>'call_id' = $5)")
    };
}
const ANCHOR: &str = scoped_query!("s.content, s.content_digest, s.format_version, s.approval_config, s.approval_config_digest, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision");
const STATUS: &str = scoped_query!("a.blocks, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision");
const RUNS: &str = "SELECT entry_key FROM view_timeline
    WHERE product_id = $4 AND session_id = $1 AND agent_id = $2 AND kind = 'run'
      AND jsonb_typeof(payload::jsonb->'started_at') = 'number'
      AND seq <= (SELECT seq FROM view_timeline
                   WHERE product_id = $4 AND session_id = $1 AND agent_id = $2
                     AND entry_key = $5 AND kind = 'run' AND seq < $3)
    ORDER BY seq DESC, idx DESC LIMIT 3";
const INPUTS: &str = "SELECT content, content_digest FROM view_review_input
                       WHERE session_id = $1 AND agent_id = $2 AND seq < $3
                         AND run_id IN ($4, $5, $6) AND product_id = $8 ORDER BY seq LIMIT $7";
