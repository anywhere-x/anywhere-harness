use sqlx_core::query_as::query_as;

use crate::store::{
    RunObservationClosure, RunObservationStore, RunObservationTarget, StoreError,
};

use super::database::{MysqlProvider, backend};

impl RunObservationStore for MysqlProvider {
    async fn run_observation_closure(
        &self,
        target: RunObservationTarget<'_>,
    ) -> Result<Option<RunObservationClosure>, StoreError> {
        target.validate()?;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let (terminal, archived, active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through) = query_as(
                "SELECT (SELECT rev FROM view_timeline
                         WHERE session_id = ? AND agent_id = ? AND product_id = ? AND entry_key = ?
                           AND kind = 'run' AND run_id = ? AND ended_at IS NOT NULL),
                        EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND agent_id = ? AND product_id = ?),
                        a.rev, a.step, a.open_model_seq, a.open_model_outcome COLLATE utf8mb4_0900_ai_ci,
                        a.last_step_end_seq, a.folded_through
                 FROM (SELECT 1) AS scope
                 LEFT JOIN view_agent a ON a.session_id = ? AND a.agent_id = ?
                   AND a.product_id = ?
                   AND a.run_id = ? AND a.status = 'running'"
            )
            .bind(target.session_id).bind(target.agent_id).bind(target.product_id).bind(target.run_id).bind(target.run_id)
            .bind(target.session_id).bind(target.agent_id).bind(target.product_id)
            .bind(target.session_id).bind(target.agent_id).bind(target.product_id).bind(target.run_id)
            .fetch_one(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            RunObservationClosure::from_row(
                terminal, archived, (active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through),
            )
        }).await
    }
}
