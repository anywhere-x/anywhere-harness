use sqlx_core::query_as::query_as;

use crate::store::{
    RunObservationClosure, RunObservationStore, RunObservationTarget, StoreError,
};

use super::{PostgresProvider, database::query_error};

impl RunObservationStore for PostgresProvider {
    async fn run_observation_closure(
        &self,
        target: RunObservationTarget<'_>,
    ) -> Result<Option<RunObservationClosure>, StoreError> {
        target.validate()?;
        let (session, agent, run, product) = (
            target.session_id.to_owned(),
            target.agent_id.to_owned(),
            target.run_id.to_owned(),
            target.product_id.to_owned(),
        );
        self.read(move |conn| Box::pin(async move {
            let (terminal, archived, active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through) = query_as(
                "SELECT (SELECT rev FROM view_timeline
                         WHERE session_id = $1 AND agent_id = $2
                           AND product_id = $4 AND entry_key = $3
                           AND kind = 'run' AND run_id = $3 AND ended_at IS NOT NULL),
                        EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND agent_id = $2 AND product_id = $4),
                        a.rev, a.step, a.open_model_seq, a.open_model_outcome,
                        a.last_step_end_seq, a.folded_through
                 FROM (SELECT 1) AS scope
                 LEFT JOIN view_agent a ON a.session_id = $1 AND a.agent_id = $2
                   AND a.product_id = $4
                   AND a.run_id = $3 AND a.status = 'running'"
            )
            .bind(session).bind(agent).bind(run).bind(product)
            .fetch_one(conn).await.map_err(query_error)?;
            RunObservationClosure::from_row(
                terminal, archived, (active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through),
            )
        })).await
    }
}
