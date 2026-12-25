use sqlx_core::query_as::query_as;
use sqlx_postgres::PgConnection;

use crate::store::{
    BlockPatrolChange, BlockPatrolCursor, BlockPatrolKind, BlockPatrolPage, StoreError,
    valid_identifier,
};

use super::{PostgresProvider, Target, comparison_clock, end_pending, inbox::{self, inbox_has_content}, lock_blocked_agent};

const MAX_BLOCK_PATROL: usize = 32;

macro_rules! deadline_query {
    ($seek:literal) => {
        concat!(
            "SELECT session_id, agent_id, block_deadline, TRUE, product_id FROM view_agent
             WHERE block_deadline IS NOT NULL
               AND block_deadline <= ", super::comparison_now!("statement_timestamp"), " ",
            $seek,
            " ORDER BY block_deadline, session_id, agent_id, product_id LIMIT $1"
        )
    };
}

macro_rules! inbox_query {
    ($seek:literal) => {
        concat!(
            "SELECT a.session_id, a.agent_id, NULL::double precision, ",
            inbox_has_content!("a.session_id", "a.agent_id", "a.product_id"),
            ", a.product_id FROM view_agent AS a WHERE a.block_inbox_wait IS NOT NULL ",
            $seek,
            " ORDER BY a.product_id, a.session_id, a.agent_id LIMIT $1"
        )
    };
}

// Discover only one page. If any deadline is due, resolving it may change
// the pending Inbox set. In that case the caller must scan Inbox afterwards.
// The outer sort covers at most MAX_BLOCK_PATROL candidates, in the selected
// index's order. No order or page type is inferred from nullable fields.
const HEAD: &str = concat!(
    "WITH due AS MATERIALIZED (", deadline_query!(""), "),
     page(is_due, sid, aid, deadline, ready, pid) AS (
         SELECT true, d.* FROM due d
         UNION ALL
         SELECT false, i.* FROM (", inbox_query!("AND NOT EXISTS (SELECT 1 FROM due)"), ") i
     )
     SELECT is_due, sid, aid, deadline, ready, pid FROM page
     ORDER BY deadline, CASE WHEN NOT is_due THEN pid END, sid, aid, pid"
);

pub(super) async fn head(
    provider: &PostgresProvider,
    limit: usize,
) -> Result<(BlockPatrolKind, BlockPatrolPage), StoreError> {
    let limit = limit.min(MAX_BLOCK_PATROL);
    if limit == 0 {
        return Ok((BlockPatrolKind::Inbox, BlockPatrolPage::default()));
    }
    type Row = (bool, String, String, Option<f64>, bool, String);
    let rows = provider.read(move |conn| Box::pin(async move {
        query_as::<_, Row>(HEAD).bind(limit as i64).fetch_all(conn).await.map_err(StoreError::backend)
    })).await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) => {
            // A failed Inbox read must not prevent deadline discovery. Nothing
            // has been resolved yet, so retry only the independent read.
            eprintln!("[engine-store] joint block discovery failed ({error}); scanning separately");
            let page = run(provider, BlockPatrolKind::Deadline, limit, None).await?;
            return Ok((BlockPatrolKind::Deadline, page));
        }
    };
    let due = rows.first().is_some_and(|row| row.0);
    if rows.iter().any(|row| row.0 != due) {
        return Err(StoreError::InconsistentState);
    }
    let kind = if due { BlockPatrolKind::Deadline } else { BlockPatrolKind::Inbox };
    let candidates = rows.into_iter().map(|(_, s, a, at, ready, p)| (s, a, at, ready, p)).collect();
    Ok((kind, resolve_page(provider, kind, limit, candidates).await))
}

pub(super) async fn run(
    provider: &PostgresProvider,
    kind: BlockPatrolKind,
    limit: usize,
    after: Option<&BlockPatrolCursor>,
) -> Result<BlockPatrolPage, StoreError> {
    if limit == 0 {
        return Ok(BlockPatrolPage::default());
    }
    if let Some(cursor) = after {
        let valid_deadline = match (kind, cursor.deadline) {
            (BlockPatrolKind::Deadline, Some(at)) => at.is_finite() && at >= 0.0,
            (BlockPatrolKind::Inbox, None) => true,
            _ => false,
        };
        if !valid_deadline
            || ![cursor.session_id.as_str(), cursor.agent_id.as_str(), cursor.product_id.as_str()]
                .into_iter()
                .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
    }
    let limit = limit.min(MAX_BLOCK_PATROL);
    let after = after.cloned();
    let candidates = provider
        .read(move |connection| {
            Box::pin(async move { candidates(connection, kind, limit, after.as_ref()).await })
        })
        .await?;
    Ok(resolve_page(provider, kind, limit, candidates).await)
}

async fn resolve_page(
    provider: &PostgresProvider,
    kind: BlockPatrolKind,
    limit: usize,
    candidates: Vec<Candidate>,
) -> BlockPatrolPage {
    let next = (candidates.len() == limit).then(|| {
        let (session_id, agent_id, deadline, _, product_id) = candidates.last().expect("full nonempty page");
        BlockPatrolCursor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            product_id: product_id.clone(),
            deadline: *deadline,
        }
    });
    let mut page = BlockPatrolPage { changes: Vec::new(), next };
    for (session_id, agent_id, _, ready, product_id) in candidates {
        if kind == BlockPatrolKind::Inbox {
            if ready {
                page.record(kind, inbox::resolve(provider, &product_id, &session_id, &agent_id).await);
            }
            continue;
        }
        let scope = session_id.clone();
        // D-05: each resolution is a separate commit. Another node may have
        // answered, stopped, or advanced this candidate since discoverability.
        let change = provider
            .write(Some(&scope), move |connection| {
                Box::pin(async move {
                    let target = Target {
                        session_id: &session_id,
                        agent_id: &agent_id,
                    };
                    let Some(agent) = lock_blocked_agent(connection, target, &product_id).await? else {
                        return Ok(None);
                    };
                    let now = comparison_clock(connection).await?;
                    let eligible = agent.pending.iter()
                        .filter_map(|block| block.deadline.filter(|at| *at <= now).map(|at| (at, block)))
                        .min_by(|(left, _), (right, _)| left.total_cmp(right));
                    let Some((_, block)) = eligible else { return Ok(None) };
                    let end = block.kind.timed_out();
                    let (version, wake) =
                        end_pending(connection, target, &agent.state, block, &end).await?;
                    Ok(Some(BlockPatrolChange {
                        session_id,
                        agent_id,
                        product_id: agent.product_id,
                        version,
                        wake,
                    }))
                })
            })
            .await;
        page.record(kind, change);
    }
    page
}

type Candidate = (String, String, Option<f64>, bool, String);

async fn candidates(
    connection: &mut PgConnection,
    kind: BlockPatrolKind,
    limit: usize,
    after: Option<&BlockPatrolCursor>,
) -> Result<Vec<Candidate>, StoreError> {
    let limit = limit as i64;
    let statement = match (kind, after) {
        (BlockPatrolKind::Deadline, None) => query_as(deadline_query!("")).bind(limit),
        (BlockPatrolKind::Deadline, Some(cursor)) => query_as(deadline_query!(
            "AND (block_deadline, session_id, agent_id, product_id) > ($2, $3, $4, $5)"
        ))
        .bind(limit)
        .bind(cursor.deadline)
        .bind(&cursor.session_id)
        .bind(&cursor.agent_id)
        .bind(&cursor.product_id),
        (BlockPatrolKind::Inbox, None) => query_as(inbox_query!("")).bind(limit),
        (BlockPatrolKind::Inbox, Some(cursor)) => {
            query_as(inbox_query!("AND (a.product_id, a.session_id, a.agent_id) > ($2, $3, $4)"))
                .bind(limit)
                .bind(&cursor.product_id)
                .bind(&cursor.session_id)
                .bind(&cursor.agent_id)
        }
    };
    statement
        .fetch_all(connection)
        .await
        .map_err(StoreError::backend)
}
