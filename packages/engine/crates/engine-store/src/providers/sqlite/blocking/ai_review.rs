use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::{
    store::{
        BlockResolution, ConfigProvenance, StoreError,
        ai_review::{
            AiReviewAnchor, AiReviewConclusion, AiReviewInput, AiReviewStatus, AiReviewStore,
            AiReviewTarget, AnchorRow, ReviewWindow, StatusRow, USER_ROW_LIMIT, pending_status,
        },
    },
};

use super::{SqliteProvider, Target, end_pending, read_pending};

impl AiReviewStore for SqliteProvider {
    async fn read_ai_review(&self, target: &AiReviewTarget) -> Result<Option<AiReviewInput>, StoreError> {
        let seq = target.sequence()?;
        let target = target.clone();
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let result = read_input(&tx, &target, seq)?;
            tx.commit()?;
            Ok(result)
        }).await
    }

    async fn ai_review_status(
        &self,
        target: &AiReviewTarget,
        provenance: &ConfigProvenance,
    ) -> Result<AiReviewStatus, StoreError> {
        let seq = target.sequence()?;
        let (target, source) = (target.clone(), provenance.clone());
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let row: Option<StatusRow> = store.connection()?.prepare_cached(STATUS)?.query_row(
                coordinates(&target, seq),
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            ).optional()?;
            pending_status(&target, &source, row)
        }).await
    }

    async fn finish_ai_review(
        &self,
        target: &AiReviewTarget,
        conclusion: AiReviewConclusion,
    ) -> Result<BlockResolution, StoreError> {
        let seq = target.sequence()?;
        let target = target.clone();
        let reservation = self.admissions.reserve()?;
        self.admissions.run(reservation, move |store| {
            store.write(|tx| {
                let Some(anchor) = read_anchor(tx, &target, seq)? else {
                    return Ok(BlockResolution::NotFound);
                };
                let scope = Target { session_id: &target.session_id, agent_id: &target.agent_id };
                if !read_pending(tx, scope, anchor.product_id())?.contains(&anchor.block) {
                    return Err(StoreError::InconsistentState);
                }
                let end = conclusion.into_end(&anchor)?;
                let (version, wake) = end_pending(tx, scope, anchor.product_id(), &anchor.block, &end)?;
                Ok(BlockResolution::Resolved { version, wake })
            })
        }).await
    }
}

fn read_input(tx: &Transaction<'_>, target: &AiReviewTarget, seq: i64) -> Result<Option<AiReviewInput>, StoreError> {
    let Some(anchor) = read_anchor(tx, target, seq)? else { return Ok(None); };
    let scope = Target { session_id: &target.session_id, agent_id: &target.agent_id };
    if !read_pending(tx, scope, anchor.product_id())?.contains(&anchor.block) {
        return Err(StoreError::InconsistentState);
    }
    let runs = tx.prepare_cached(RUNS)?.query_map(
        params![target.session_id, target.agent_id, seq, anchor.product_id(), target.run_id],
        |row| row.get(0),
    )?.collect::<rusqlite::Result<_>>()?;
    let window = ReviewWindow::new(target, runs);
    let [first, second, third] = window.ids();
    let messages = tx.prepare_cached(INPUTS)?.query_map(
        params![target.session_id, target.agent_id, seq, first, second, third, USER_ROW_LIMIT, anchor.product_id()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?.collect::<rusqlite::Result<_>>()?;
    anchor.input(target, ReviewWindow::messages(messages)?).map(Some)
}

fn read_anchor(conn: &Connection, target: &AiReviewTarget, seq: i64) -> Result<Option<AiReviewAnchor>, StoreError> {
    let row: Option<AnchorRow> = conn.prepare_cached(ANCHOR)?.query_row(coordinates(target, seq), |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?))
    }).optional()?;
    row.map(|row| AiReviewAnchor::decode(target, row)).transpose().map(Option::flatten)
}

fn coordinates(target: &AiReviewTarget, seq: i64) -> impl rusqlite::Params {
    (target.session_id.as_str(), target.agent_id.as_str(), target.run_id.as_str(), seq,
        target.call_id.as_str(), target.start_key(), target.block_id.as_str(), target.product_id.as_str())
}

macro_rules! scoped_query {
    ($columns:literal) => {
        concat!("SELECT a.product_id,
           CASE WHEN p.status = 'enabled' THEN p.product_auth_version ELSE 0 END,
           CASE WHEN p.status = 'enabled' THEN p.product_key_version ELSE 0 END, ", $columns, "
         FROM view_agent a LEFT JOIN products p ON p.id = a.product_id
         JOIN view_run_step s ON s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.seq = ?4
           AND s.product_id = a.product_id
           AND s.type = 'approval.started' AND s.run_id = a.run_id AND s.step = a.step
           AND s.source_key = ?6 AND s.seq > a.open_model_seq AND s.seq <= a.folded_through
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.run_id = ?3 AND a.product_id = ?8 AND a.blocks IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND EXISTS (SELECT 1 FROM json_each(a.blocks) pending
                        WHERE json_extract(pending.value, '$.block_id') = ?7
                          AND json_extract(pending.value, '$.call_id') = ?5)")
    };
}
const ANCHOR: &str = scoped_query!("s.content, s.content_digest, s.format_version, s.approval_config, s.approval_config_digest, unixepoch('subsec')");
const STATUS: &str = scoped_query!("a.blocks, unixepoch('subsec')");
const RUNS: &str = "SELECT entry_key FROM view_timeline
    WHERE product_id = ?4 AND session_id = ?1 AND agent_id = ?2 AND kind = 'run'
      AND json_type(payload, '$.started_at') IN ('integer', 'real')
      AND seq <= (SELECT seq FROM view_timeline
                   WHERE product_id = ?4 AND session_id = ?1 AND agent_id = ?2
                     AND entry_key = ?5 AND kind = 'run' AND seq < ?3)
    ORDER BY seq DESC, idx DESC LIMIT 3";
const INPUTS: &str = "SELECT content, content_digest FROM view_review_input
                       WHERE session_id = ?1 AND agent_id = ?2 AND seq < ?3
                         AND run_id IN (?4, ?5, ?6) AND product_id = ?8 ORDER BY seq LIMIT ?7";
