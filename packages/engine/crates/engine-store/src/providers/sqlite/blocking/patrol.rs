use std::sync::LazyLock;

use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::store::{
    BlockPatrolChange, BlockPatrolCursor, BlockPatrolKind, BlockPatrolPage, StoreError,
    blocking::projection::{InboxWaitAttempt, InboxWaitCandidate, InboxWaitPointers, InboxWaitStep},
    valid_identifier,
};

use super::{SqliteStore, Target, comparison_clock, end_pending, read_pending};
use super::super::delivery_intake::INBOX_WAIT_CONTENT;

const MAX_BLOCK_PATROL: usize = 32;

macro_rules! deadline_query {
    ($seek:literal) => {
        concat!(
            "SELECT session_id, agent_id, product_id, block_deadline
             FROM view_agent INDEXED BY view_agent_block_deadline
             WHERE block_deadline IS NOT NULL AND block_deadline <= ", super::super::database::comparison_now!(), " ",
            $seek,
            " ORDER BY block_deadline, session_id, agent_id, product_id LIMIT ?1"
        )
    };
}

macro_rules! inbox_query {
    ($seek:literal) => {
        concat!(
            "SELECT session_id, agent_id, product_id, NULL
             FROM view_agent INDEXED BY view_agent_block_inbox_wait
             WHERE block_inbox_wait IS NOT NULL ",
            $seek,
            " ORDER BY session_id, agent_id, product_id LIMIT ?1"
        )
    };
}

struct Candidate {
    cursor: BlockPatrolCursor,
    product_id: String,
}

impl SqliteStore {
    pub fn patrol_blocks(
        &mut self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        if limit == 0 {
            return Ok(BlockPatrolPage::default());
        }
        let limit = limit.min(MAX_BLOCK_PATROL);
        let candidates = candidates(self.connection()?, kind, limit, after)?;
        let next = (candidates.len() == limit).then(|| {
            candidates.last().expect("full nonempty page").cursor.clone()
        });
        let mut page = BlockPatrolPage { changes: Vec::new(), next };
        for candidate in candidates {
            let target = Target {
                session_id: &candidate.cursor.session_id,
                agent_id: &candidate.cursor.agent_id,
            };
            if kind == BlockPatrolKind::Inbox {
                let result = self.observe_inbox_wait_attempt(target, &candidate.product_id, None).and_then(|outcome| match outcome {
                    InboxWaitAttempt::Expired(step) => self.observe_inbox_wait_attempt(target, &candidate.product_id, Some(&step)),
                    outcome => Ok(outcome),
                });
                page.record(kind, result.map(InboxWaitAttempt::into_change));
                continue;
            }
            // One deadline resolution per candidate and transaction (D-05).
            // Discovery advances even if the candidate has since been resolved.
            let settled = self.write(|tx| {
                let scoped: bool = tx.prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM view_agent AS a
                       WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.blocks IS NOT NULL
                         AND a.creation_state = 'created' AND a.status = 'running'
                         AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id))",
                )?.query_row(params![target.session_id, target.agent_id, candidate.product_id], |row| row.get(0))?;
                if !scoped {
                    return Ok(None);
                }
                let now = comparison_clock(tx)?;
                let next = read_pending(tx, target, &candidate.product_id)?.into_iter()
                    .filter_map(|block| block.deadline.filter(|at| *at <= now).map(|at| (at, block)))
                    .min_by(|(left, _), (right, _)| left.total_cmp(right));
                next.map(|(_, block)| {
                    end_pending(tx, target, &candidate.product_id, &block, &block.kind.timed_out())
                }).transpose()
            }).map(|settled| settled.map(|(version, wake)| BlockPatrolChange {
                session_id: candidate.cursor.session_id,
                agent_id: candidate.cursor.agent_id,
                product_id: candidate.product_id,
                version,
                wake,
            }));
            page.record(kind, settled);
        }
        Ok(page)
    }

    fn observe_inbox_wait_attempt(
        &mut self,
        target: Target<'_>,
        product_id: &str,
        expected_step: Option<&InboxWaitStep>,
    ) -> Result<InboxWaitAttempt, StoreError> {
        let ready = probe_inbox_wait(self.connection()?, target, product_id)?;
        let Some(ready) = ready.filter(|ready| ready.matches_step(expected_step)) else {
            return Ok(InboxWaitAttempt::NoChange);
        };
        self.resolve_inbox_wait_candidate(target, product_id, &ready)
    }

    pub(super) fn resolve_inbox_wait_candidate(
        &mut self,
        target: Target<'_>,
        product_id: &str,
        ready: &InboxWaitCandidate,
    ) -> Result<InboxWaitAttempt, StoreError> {
        self.write(|tx| {
            let current: Option<(String, String, InboxWaitPointers)> = tx.prepare_cached(
                "SELECT product_id, run_id, open_model_seq, open_model_outcome,
                        open_tools, step, folded_through FROM view_agent AS a
                 WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.run_id IS NOT NULL
                   AND a.creation_state = 'created' AND a.status = 'running'
                   AND a.block_inbox_wait IS NOT NULL AND a.blocks IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)",
            )?.query_row(params![target.session_id, target.agent_id, product_id], |row| {
                Ok((row.get(0)?, row.get(1)?, read_wait_pointers(row, 2)?))
            }).optional()?;
            let Some((product_id, run_id, pointers)) = current else {
                return Ok(InboxWaitAttempt::NoChange);
            };
            if !ready.is_current(Some(&run_id), pointers.decode()?.as_ref())
                || !inbox_has_content(tx, target, &product_id)?
            {
                return Ok(InboxWaitAttempt::NoChange);
            }
            let Some(end) = ready.block.inbox_resolution(comparison_clock(tx)?) else {
                return Ok(ready.expired());
            };
            let (version, wake) = end_pending(tx, target, &product_id, &ready.block, &end)?;
            Ok(InboxWaitAttempt::Resolved(BlockPatrolChange {
                session_id: target.session_id.to_owned(),
                agent_id: target.agent_id.to_owned(),
                product_id,
                version,
                wake,
            }))
        })
    }
}

pub(super) fn probe_inbox_wait(
    connection: &Connection,
    target: Target<'_>,
    product_id: &str,
) -> Result<Option<InboxWaitCandidate>, StoreError> {
    // One committed statement captures current blocks, qualifying input and time.
    static PROBE: LazyLock<String> = LazyLock::new(|| format!(
        concat!("SELECT run_id, ", super::super::database::comparison_now!(), ", open_model_seq, open_model_outcome,
                open_tools, step, folded_through FROM view_agent AS a
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.run_id IS NOT NULL
           AND a.creation_state = 'created' AND a.status = 'running'
           AND a.block_inbox_wait IS NOT NULL AND a.blocks IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)
           AND ({content})"),
        content = INBOX_WAIT_CONTENT,
    ));
    let row: Option<(String, f64, InboxWaitPointers)> = connection.prepare_cached(PROBE.as_str())?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| {
            Ok((row.get(0)?, row.get(1)?, read_wait_pointers(row, 2)?))
        }).optional()?;
    let Some((run_id, now, pointers)) = row else { return Ok(None) };
    let open = pointers.decode()?.ok_or(StoreError::InconsistentState)?;
    InboxWaitCandidate::from_open(run_id, &open, now)
}

fn read_wait_pointers(row: &Row<'_>, first: usize) -> rusqlite::Result<InboxWaitPointers> {
    Ok(InboxWaitPointers {
        model_seq: row.get(first)?,
        outcome: row.get(first + 1)?,
        tools: row.get(first + 2)?,
        step: row.get(first + 3)?,
        through: row.get(first + 4)?,
    })
}

pub(super) fn inbox_has_content(
    connection: &Connection, target: Target<'_>, product_id: &str,
) -> Result<bool, StoreError> {
    // A-06/W-06: preflight and the observer use the same content predicate.
    Ok(connection.prepare_cached(INBOX_WAIT_CONTENT)?
        .query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?)
}

fn candidates(
    connection: &Connection,
    kind: BlockPatrolKind,
    limit: usize,
    after: Option<&BlockPatrolCursor>,
) -> Result<Vec<Candidate>, StoreError> {
    if after.is_some_and(|cursor| ![cursor.session_id.as_str(), cursor.agent_id.as_str(), cursor.product_id.as_str()]
        .into_iter().all(valid_identifier))
    {
        return Err(StoreError::InvalidIdentity);
    }
    let limit = limit as i64;
    let rows = match (kind, after) {
        (BlockPatrolKind::Deadline, None) => connection.prepare_cached(deadline_query!(""))?
            .query_map([limit], candidate)?.collect::<rusqlite::Result<_>>()?,
        (BlockPatrolKind::Deadline, Some(cursor)) => {
            let deadline = cursor.deadline.filter(|deadline| deadline.is_finite() && *deadline >= 0.0)
                .ok_or(StoreError::InvalidIdentity)?;
            connection.prepare_cached(deadline_query!("AND (block_deadline, session_id, agent_id, product_id) > (?2, ?3, ?4, ?5)"))?
                .query_map(params![limit, deadline, cursor.session_id, cursor.agent_id, cursor.product_id], candidate)?
                .collect::<rusqlite::Result<_>>()?
        }
        (BlockPatrolKind::Inbox, None) => connection.prepare_cached(inbox_query!(""))?
            .query_map([limit], candidate)?.collect::<rusqlite::Result<_>>()?,
        (BlockPatrolKind::Inbox, Some(cursor)) if cursor.deadline.is_none() => connection
            .prepare_cached(inbox_query!("AND (session_id, agent_id, product_id) > (?2, ?3, ?4)"))?
            .query_map(params![limit, cursor.session_id, cursor.agent_id, cursor.product_id], candidate)?
            .collect::<rusqlite::Result<_>>()?,
        _ => return Err(StoreError::InvalidIdentity),
    };
    Ok(rows)
}

fn candidate(row: &Row<'_>) -> rusqlite::Result<Candidate> {
    Ok(Candidate {
        cursor: BlockPatrolCursor {
            session_id: row.get(0)?,
            agent_id: row.get(1)?,
            product_id: row.get(2)?,
            deadline: row.get(3)?,
        },
        product_id: row.get(2)?,
    })
}
