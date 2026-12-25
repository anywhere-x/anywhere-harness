use rusqlite::params;

use crate::store::{
    RunObservationClosure, RunObservationStore, RunObservationTarget, StoreError,
};

use super::SqliteProvider;

impl RunObservationStore for SqliteProvider {
    async fn run_observation_closure(
        &self,
        target: RunObservationTarget<'_>,
    ) -> Result<Option<RunObservationClosure>, StoreError> {
        target.validate()?;
        let reservation = self.observations.reserve()?;
        let (session, agent, run, product) = (
            target.session_id.to_owned(),
            target.agent_id.to_owned(),
            target.run_id.to_owned(),
            target.product_id.to_owned(),
        );
        self.observations.run(reservation, move |store| {
            let (terminal, archived, active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through) = store.connection()?.prepare_cached(
                "SELECT (SELECT rev FROM view_timeline
                         WHERE session_id = ?1 AND agent_id = ?2
                           AND product_id = ?4 AND entry_key = ?3
                           AND kind = 'run' AND run_id = ?3
                           AND json_extract(payload, '$.ended_at') IS NOT NULL),
                        EXISTS (SELECT 1 FROM archive_block WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4),
                        a.rev, a.step, a.open_model_seq, a.open_model_outcome,
                        a.last_step_end_seq, a.folded_through
                 FROM (SELECT 1) AS scope
                 LEFT JOIN view_agent a ON a.session_id = ?1 AND a.agent_id = ?2
                   AND a.product_id = ?4
                   AND a.run_id = ?3 AND a.status = 'running'"
            )?.query_row(params![session, agent, run, product], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?))
            })?;
            RunObservationClosure::from_row(
                terminal, archived, (active_revision, active_step, open_seq, open_outcome, closed_seq, folded_through),
            )
        }).await
    }
}
