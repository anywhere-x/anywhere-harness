//! Target-scoped timeline reads from a single authorized PostgreSQL snapshot.

use sqlx_core::{query::query, query_as::query_as};
use sqlx_postgres::PgConnection;

use crate::store::{
    StoreError,
    observe::{
        ObservationWatermark, ObserveError, SessionHistoryCursor, SessionHistoryRead,
        SessionTimelineOpening, SessionTimelinePage, SubagentsSnapshot, TimelineCoordinate,
        decode_public_metadata,
    },
};

use super::{
    AGENT_DETAILS, CARD_FIELDS, COMPLETED_ID, PENDING_CHILDREN, Target, WaitReads, backend, decode_cards,
    observation_waits, field, inbox_snapshot, public_entries, snapshot, timeline_page,
};

/// The main row of a hot session the product owns. No row when the session is
/// unknown, foreign, still only dispatched, or shadowed by any `archive_block`
/// row (packed or cleared: the rule every other reader applies, see
/// `observation_watermark.sql`).
const SESSION_MAIN: &str = "FROM view_agent a
    WHERE a.session_id = $1 AND a.product_id = $2
      AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
      AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)";

const SESSION_TARGET: &str = "FROM view_agent main JOIN view_agent a
      ON a.session_id = main.session_id AND a.product_id = main.product_id
      AND a.agent_id = coalesce($3, main.agent_id) AND a.creation_state = 'created'
      AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
    WHERE main.session_id = $1 AND main.product_id = $2
      AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
      AND NOT EXISTS (SELECT 1 FROM archive_block b
          WHERE b.session_id = main.session_id AND b.product_id = main.product_id)";

pub(super) async fn target_watermark(
    conn: &mut PgConnection,
    product: &str,
    session: &str,
    agent_id: Option<&str>,
) -> Result<(String, ObservationWatermark), ObserveError> {
    let row: Option<(String, i64, i64)> = query_as(&format!(
        "SELECT a.agent_id, a.rev, a.timeline_reset_rev {SESSION_TARGET}"
    ))
    .bind(session)
    .bind(product)
    .bind(agent_id)
    .fetch_optional(conn)
    .await
    .map_err(backend)?;
    let (agent_id, revision, reset) = row.ok_or(StoreError::AgentNotFound)?;
    Ok((agent_id, ObservationWatermark::checked(revision, reset)?))
}

pub(super) async fn target_history(
    conn: &mut PgConnection,
    product: &str,
    session: String,
    agent_id: Option<&str>,
    limit: usize,
    expand_recent: usize,
    before: Option<SessionHistoryCursor<'_>>,
) -> Result<SessionHistoryRead, ObserveError> {
    let (target_agent_id, watermark, opening_row) = if let Some(cursor) = before {
        let (target_agent_id, watermark) = target_watermark(conn, product, &session, agent_id).await?;
        if !cursor.is_current(&target_agent_id, watermark)? {
            return Ok(SessionHistoryRead::Reset);
        }
        (target_agent_id, watermark, None)
    } else {
        let row = query(&format!(
            "SELECT {AGENT_DETAILS}, {COMPLETED_ID}, main.agent_id AS main_agent_id,
                    main.metadata AS session_metadata, {PENDING_CHILDREN} AS pending_children {SESSION_TARGET}"
        ))
        .bind(&session)
        .bind(product)
        .bind(agent_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
        let watermark = ObservationWatermark::checked(field(&row, "rev")?, field(&row, "timeline_reset_rev")?)?;
        (field(&row, "agent_id")?, watermark, Some(row))
    };
    let target = Target { product: product.to_owned(), session, agent: target_agent_id.clone() };
    let mut page = timeline_page(conn, &target, watermark.revision, limit, before.map(|cursor| Some(cursor.before)), expand_recent.min(limit)).await?.into_session_page()?;
    if let Some(row) = opening_row {
        let main_agent_id = field(&row, "main_agent_id")?;
        let session_metadata = field::<Option<&str>>(&row, "session_metadata")?
            .map(decode_public_metadata).transpose()?.flatten();
        page.opening = Some(opening(conn, &target, row, main_agent_id, session_metadata, watermark).await?);
    }
    Ok(SessionHistoryRead::Page { page, target_agent_id, watermark })
}

/// The main agent's timeline page. `before` is `None` for the opening page,
/// `Some(None)` for a cursor above the stored range and `Some(Some(c))` to
/// continue strictly below `c`. Cards are read newest-first with one extra row
/// to learn whether more remain, then returned oldest-first.
pub(super) async fn session_timeline(
    conn: &mut PgConnection,
    product: &str,
    session_id: String,
    limit: usize,
    before: Option<Option<TimelineCoordinate>>,
) -> Result<SessionTimelinePage, ObserveError> {
    let sql = if before.is_none() {
        format!("SELECT {AGENT_DETAILS}, {COMPLETED_ID}, {PENDING_CHILDREN} AS pending_children {SESSION_MAIN}")
    } else {
        format!("SELECT {AGENT_DETAILS}, {COMPLETED_ID} {SESSION_MAIN}")
    };
    let agent = query(&sql)
        .bind(&session_id)
        .bind(product)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    let target = Target { product: product.to_owned(), session: session_id, agent: field(&agent, "agent_id")? };
    let watermark = ObservationWatermark::checked(field(&agent, "rev")?, field(&agent, "timeline_reset_rev")?)?;
    let mut page = page(conn, &target, watermark.revision, limit, before.flatten()).await?;
    if before.is_none() {
        page.opening = Some(opening(conn, &target, agent, target.agent.clone(), None, watermark).await?);
    }
    Ok(page)
}

async fn page(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
    limit: usize,
    before: Option<TimelineCoordinate>,
) -> Result<SessionTimelinePage, ObserveError> {
    let row_limit = i64::try_from(limit + 1).map_err(|_| ObserveError::InvalidArgument)?;
    let mut cards = match before {
        Some(coordinate) => {
            let sql = format!(
                "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2
                 AND product_id = $4 AND (seq, idx) < ($5, $6) ORDER BY seq DESC, idx DESC LIMIT $3"
            );
            decode_cards(
                query(&sql)
                    .bind(&target.session)
                    .bind(&target.agent)
                    .bind(row_limit)
                    .bind(&target.product)
                    .bind(coordinate.seq)
                    .bind(coordinate.idx)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(backend)?,
            )?
        }
        None => {
            let sql = format!(
                "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2
                 AND product_id = $4 ORDER BY seq DESC, idx DESC LIMIT $3"
            );
            decode_cards(
                query(&sql)
                    .bind(&target.session)
                    .bind(&target.agent)
                    .bind(row_limit)
                    .bind(&target.product)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(backend)?,
            )?
        }
    };
    let has_more = cards.len() > limit;
    cards.truncate(limit);
    cards.reverse();
    let next = has_more.then(|| cards[0].coordinate);
    let items = public_entries(target, cards, rev)?;
    Ok(SessionTimelinePage { opening: None, items, before: next, complete_run_ids: Vec::new() })
}

async fn opening(
    conn: &mut PgConnection,
    target: &Target,
    row: sqlx_postgres::PgRow,
    main_agent_id: String,
    session_metadata: Option<serde_json::Map<String, serde_json::Value>>,
    watermark: ObservationWatermark,
) -> Result<SessionTimelineOpening, ObserveError> {
    let rev = watermark.revision;
    let inbox = inbox_snapshot(conn, target, field(&row, "inbox_rev")?).await?;
    let (subagents, subagents_after) = if target.agent == main_agent_id {
        let config = field::<Option<&str>>(&row, "config")?;
        super::subagent_snapshot_with_config(conn, &target.product, &target.session, &target.agent, watermark, config).await?
    } else {
        (SubagentsSnapshot { rev: 0, items: Vec::new() }, None)
    };
    let pending_children = field(&row, "pending_children")?;
    let agent = snapshot(conn, &target.session, row).await?;
    let pending_blocks = observation_waits(conn, target, rev, agent.summary.run_id.as_deref(),
        WaitReads { agent: super::PendingRead::without_projection(agent.summary.suspended), children: pending_children }).await?;
    Ok(SessionTimelineOpening { main_agent_id, session_metadata, subagents, subagents_after, agent, inbox, pending_blocks, watermark })
}
