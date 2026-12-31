//! PostgreSQL implementation of the committed public observation port.

mod process_reads;
mod session_status;
mod session_timeline;
mod subagent_directory;
mod subagent_status;

use std::{
    collections::BTreeMap,
    future::Future,
    io,
    pin::Pin,
};

use serde_json::Value;
use sqlx_core::{error::Error, query::query, query_as::query_as, row::Row};
use sqlx_postgres::{PgConnection, PgRow, Postgres};

use crate::store::read_batch::{ReadPolicy, ReadQueue};
use crate::store::observe::external_waits::{INLINE_BLOCK_BYTES, PendingRead, WaitHead, WaitReads};
use crate::store::observe::{WatermarkCheck, WatermarkRow, docs::{DirectoryAnswer, DirectoryRead, DocsBatch, PublicationHead, PublicationPage, PublicationRead, PublicationWindow, PUBLICATION_CONTEXT_ROWS, PUBLICATION_CONTEXT_MESSAGE_BYTES}};

use super::{PostgresProvider, database::query_error};
use crate::store::{
    ActiveToolCard, ProductSource, StoreError, commit::PreparedRunCommit,
    journal::checked_fields,
    observe::{
        SubagentPage, SubagentPageCursor, AgentSnapshot, AgentStatus, AgentSummary, CompletedRun, ContextEntry, ContextSnapshot, ContextSourceCard,
        ContextUsageSummary, DebugJournalStore, InboxItem, InboxSnapshot, JournalPage, JournalRow,
        JournalWindow, MAX_TIMELINE_CHANGES, ModelSummary, ObserveAuthorization, ObserveError,
        ObserveStore, ObserveTarget, PermissionSummary, RevisionFloor, SessionStatusItem,
        SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget, ObservationWatermark,
        Timeline, TimelineChanges, TimelineCoordinate, TimelineEntry, TimelineGroup, TimelineKind,
        TimelineSelection, completed_run_id, decode_public_metadata, journal_fields,
        inbox_content_preview, inbox_title_preview, journal_source, preview,
        projection::{CardWrite, PriorCard, TerminalCoordinates, TextTerminal, timeline_patches, tool_group::MemberWrites},
        decode_timeline_card, raw_fields, selected_fields, timeline_fields, validate_tool_card,
        validated_sessions,
    },
    rewind_fork::InheritedSubagent,
    valid_identifier,
};

pub(super) use crate::store::observe::projection::TimelineFact;
use crate::store::observe::projection::FactMask;
pub(super) use crate::store::subagent_status::sql::SubagentDetail;
use crate::store::ai_review::ReviewInputRow;

/// The caller holds the session write transaction used to publish the journal fact.
pub(super) async fn project_timeline_fact(
    conn: &mut PgConnection,
    product_id: &str,
    fact: TimelineFact<'_>,
    declared_main: bool,
    mask: FactMask<'_>,
) -> Result<(), StoreError> {
    record_sources(conn, product_id, fact, declared_main, mask, None, None).await?;
    project_cards(conn, product_id, fact, mask).await
}

pub(super) async fn project_intake_fact(
    conn: &mut PgConnection, product_id: &str, fact: TimelineFact<'_>, declared_main: bool,
    cards: Option<&mut Vec<crate::store::observe::projection::CardWrite>>,
    detail_group: Option<&mut Vec<SubagentDetail>>,
    review_group: Option<&mut Vec<ReviewInputRow>>,
) -> Result<(), StoreError> {
    record_sources(conn, product_id, fact, declared_main, None, detail_group, review_group).await?;
    if let Some(cards) = cards {
        crate::store::observe::projection::intake_cards(fact, cards)
    } else {
        project_cards(conn, product_id, fact, None).await
    }
}

/// One agent's intake projections, collected fact by fact and written with
/// one statement per table.
///
/// Both intake paths collect into this: the single-session `write_intake` and
/// the grouped `start_batch::persist`. The cards are the same insert-only
/// cards `project_cards` writes one at a time (`intake_cards` builds each from
/// the shared `timeline_patches`, and refuses a merge or a terminal), so the
/// rows the two shapes store are the same; only the number of statements
/// differs.
#[derive(Default)]
pub struct IntakeProjection {
    /// `(session_id, agent_id, cards)` per agent the facts belong to.
    pub(super) members: Vec<crate::store::observe::projection::tool_group::MemberWrites>,
    details: Vec<SubagentDetail>,
    reviews: Vec<ReviewInputRow>,
}

impl IntakeProjection {
    pub async fn push(
        &mut self,
        conn: &mut PgConnection, product_id: &str, fact: TimelineFact<'_>, declared_main: bool,
    ) -> Result<(), StoreError> {
        let same_agent = self.members.last().is_some_and(|member| {
            member.session_id == fact.session_id && member.agent_id == fact.agent_id
        });
        if !same_agent {
            self.members.push(crate::store::observe::projection::tool_group::MemberWrites {
                session_id: fact.session_id.to_owned(), agent_id: fact.agent_id.to_owned(),
                cards: crate::store::observe::projection::CardWrites {
                    inserts: Vec::new(), updates: Vec::new(),
                },
            });
        }
        let member = self.members.last_mut().ok_or(StoreError::InconsistentState)?;
        project_intake_fact(
            conn, product_id, fact, declared_main,
            Some(&mut member.cards.inserts), Some(&mut self.details), Some(&mut self.reviews),
        ).await
    }

    /// The order the grouped path already writes in: review inputs, detail
    /// sources, then the cards.
    pub async fn write(self, conn: &mut PgConnection, product_id: &str) -> Result<(), StoreError> {
        insert_review_inputs(conn, product_id, &self.reviews).await?;
        insert_subagent_details(conn, product_id, &self.details).await?;
        write_cards(conn, product_id, self.members).await
    }
}

async fn record_sources(
    conn: &mut PgConnection, product_id: &str, fact: TimelineFact<'_>, declared_main: bool, mask: FactMask<'_>,
    detail_group: Option<&mut Vec<SubagentDetail>>,
    review_group: Option<&mut Vec<ReviewInputRow>>,
) -> Result<(), StoreError> {
    if let Some(row) = ReviewInputRow::project(fact)? {
        if let Some(pending) = review_group { pending.push(row); }
        else { insert_review_inputs(conn, product_id, std::slice::from_ref(&row)).await?; }
    }
    if !declared_main && let Some(detail) = SubagentDetail::project(fact, mask)? {
        if let Some(pending) = detail_group { pending.push(detail); }
        else { insert_subagent_details(conn, product_id, std::slice::from_ref(&detail)).await?; }
    }
    Ok(())
}

const REVIEW_BATCH_BYTES: usize = 4 * 1024 * 1024;
// Six array headers, parameter lengths/types and the fixed Bind frame.
// Per-element bytes are included by the shared Row's conservative estimate.
const REVIEW_STATEMENT_BYTES: usize = 256;

fn review_batch_len(product_id: &str, rows: &[ReviewInputRow]) -> usize {
    let Some((first, rest)) = rows.split_first() else { return 0; };
    let mut bytes = REVIEW_STATEMENT_BYTES.saturating_add(first.bytes(product_id));
    // As on the existing detail writer, one large row is sent intact alone.
    1 + rest.iter().take_while(|row| {
        bytes = bytes.saturating_add(row.bytes(product_id));
        bytes <= REVIEW_BATCH_BYTES
    }).count()
}

/// Same scoped prepared row for immediate input and a bounded group. Each
/// projection keeps the original user content/time; SQL only packs the rows.
pub(super) async fn insert_review_inputs(
    conn: &mut PgConnection, product_id: &str, mut reviews: &[ReviewInputRow],
) -> Result<(), StoreError> {
    while !reviews.is_empty() {
        let count = review_batch_len(product_id, reviews);
        let (batch, remaining) = reviews.split_at(count);
        query("INSERT INTO view_review_input
                (product_id, session_id, agent_id, run_id, seq, content, content_digest)
               SELECT $1, r.sid, r.aid, r.rid, r.seq, r.content, r.digest
               FROM unnest($2::text[], $3::text[], $4::text[], $5::bigint[], $6::text[], $7::text[])
                 AS r(sid, aid, rid, seq, content, digest)
               ORDER BY r.sid, r.aid, r.seq")
            .bind(product_id)
            .bind(batch.iter().map(|row| row.session_id.as_str()).collect::<Vec<_>>())
            .bind(batch.iter().map(|row| row.agent_id.as_str()).collect::<Vec<_>>())
            .bind(batch.iter().map(|row| row.run_id.as_str()).collect::<Vec<_>>())
            .bind(batch.iter().map(|row| row.seq).collect::<Vec<_>>())
            .bind(batch.iter().map(|row| row.content.as_str()).collect::<Vec<_>>())
            .bind(batch.iter().map(|row| row.digest.as_str()).collect::<Vec<_>>())
            .execute(&mut *conn).await.map_err(query_error)?;
        reviews = remaining;
    }
    Ok(())
}

pub(super) async fn insert_subagent_details(
    conn: &mut PgConnection,
    product_id: &str,
    mut details: &[SubagentDetail],
) -> Result<(), StoreError> {
    // Bound the combined bind payload. A large individual detail still goes
    // through in full as its own statement.
    const BATCH_BYTES: usize = 4 * 1024 * 1024;
    while let Some((first, rest)) = details.split_first() {
        let mut bytes = first.bytes(product_id);
        let count = 1 + rest.iter().take_while(|detail| {
            bytes = bytes.saturating_add(detail.bytes(product_id));
            bytes <= BATCH_BYTES
        }).count();
        let (batch, remaining) = details.split_at(count);
        query(
            "INSERT INTO view_subagent_detail_source
                (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
                 format_version, content, content_digest, occurred_at)
             SELECT $1, d.session_id, d.agent_id, d.seq, d.run_id, d.kind, d.call_id, d.step,
                    d.format_version, d.content, d.content_digest, d.occurred_at
             FROM unnest($2::text[], $3::text[], $4::bigint[], $5::text[], $6::text[],
                         $7::text[], $8::bigint[], $9::bigint[], $10::text[], $11::text[],
                         $12::double precision[])
                  AS d(session_id, agent_id, seq, run_id, kind, call_id, step, format_version,
                       content, content_digest, occurred_at)
             WHERE EXISTS (SELECT 1 FROM view_agent a
                           WHERE a.product_id = $1 AND a.session_id = d.session_id
                             AND a.agent_id = d.agent_id AND a.parent_agent_id IS NOT NULL)
             ORDER BY d.session_id, d.agent_id, d.seq",
        )
        .bind(product_id)
        .bind(batch.iter().map(|row| row.target.session_id.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.target.agent_id.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.seq).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.source.run.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.kind.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.source.call.as_deref()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.step).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.source.format).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.source.content.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.digest.as_str()).collect::<Vec<_>>())
        .bind(batch.iter().map(|row| row.occurred_at).collect::<Vec<_>>())
        .execute(&mut *conn).await.map_err(query_error)?;
        details = remaining;
    }
    Ok(())
}

/// What one projected fact left in `view_timeline`: every card it inserted or
/// merged, in the shape the reader's `decode_cards` would later select.
///
/// `direct` marks a row of a main agent's text-only final batch (C-03), whose
/// commit hands the public documents it changed to the publisher. For such a
/// row the cards are kept. Its `run.ended` already reads the Run card from
/// `view_agent JOIN view_timeline`; that same statement then also carries what
/// the committed public documents need from the agent row as the batch leaves
/// it, so the commit projects them without another statement. Any other fact,
/// and any caller passing `false`, sends the statement it always sent and
/// keeps nothing.
#[derive(Default)]
pub(super) struct Projected {
    pub(super) active_tool: Option<std::sync::Arc<ActiveToolCard>>,
    /// Every card in the direct publication candidate.
    cards: Vec<Card>,
    /// The agent row as the batch left it, and its explicit config source.
    agent: Option<(PgRow, DirectConfig)>,
}

#[derive(Clone, Copy)]
pub(super) enum DirectConfig {
    Returned,
    Locked,
}

/// Only self-contained inserts or a single, checked amendment can be
/// projected before writing. All other shapes still read their own basis.
pub(super) enum InlineChange {
    Insert,
    Amend { expected: String },
}

pub(super) struct InlineCards {
    pub(super) change: InlineChange,
    pub(super) occurred_at: f64,
    pub(super) encoded: String,
    projected: Projected,
}

impl InlineCards {
    pub(super) fn plan(
        request: &PreparedRunCommit,
        plan: &crate::store::commit::projection::CommitPlan<'_>,
        occurred_at: f64,
        mut masking: crate::store::step_mask::CommitMask<'_>,
        prior: Option<&ActiveToolCard>,
    ) -> Result<Option<Self>, StoreError> {
        let mut facts = Vec::with_capacity(plan.rows.len());
        for row in &plan.rows {
            let fact = TimelineFact {
                session_id: &request.session_id, agent_id: &request.agent_id,
                seq: row.seq, rev: plan.version.revision, run_id: Some(&request.run_id),
                step: row.step, kind: row.draft.kind.name(), content: row.projected_content(),
                occurred_at,
            };
            facts.push((fact, masking.for_fact(fact.kind)?));
        }
        let batch = crate::store::observe::projection::CardBatch::plan(&facts)?;
        let mut stored = std::collections::HashMap::new();
        let change = if let Some(card) = prior {
            let Some((base, expected)) = card.prior(&batch.prior_keys) else { return Ok(None) };
            stored.insert(batch.prior_keys[0].clone(), base);
            InlineChange::Amend { expected: expected.to_owned() }
        } else if batch.prior_keys.is_empty() {
            InlineChange::Insert
        } else {
            return Ok(None);
        };
        let cards = batch.resolve(stored)?;
        let writes = match (&change, cards.inserts.as_slice(), cards.updates.as_slice()) {
            (InlineChange::Insert, inserts, []) if !inserts.is_empty() => inserts,
            (InlineChange::Amend { .. }, [], [update]) => std::slice::from_ref(update),
            _ => return Err(StoreError::InconsistentState),
        };
        Ok(Some(Self {
            change,
            occurred_at,
            encoded: serde_json::to_string(writes).map_err(StoreError::backend)?,
            projected: Projected {
                active_tool: ActiveToolCard::capture(request, &cards),
                cards: writes.iter().map(card_from_write).collect::<Result<_, _>>()?,
                agent: None,
            },
        }))
    }

    pub(super) fn confirm(mut self, row: PgRow, config: DirectConfig) -> Result<Projected, StoreError> {
        if field::<i64>(&row, "card_count")? != self.projected.cards.len() as i64 {
            return Err(StoreError::InconsistentState);
        }
        self.projected.agent = Some((row, config));
        Ok(self.projected)
    }
}

pub(super) fn direct_agent_fields(config: DirectConfig) -> String {
    let details = match config {
        DirectConfig::Returned => AGENT_DETAILS,
        DirectConfig::Locked => AGENT_DETAILS_WITHOUT_CONFIG,
    };
    format!("{details}, {COMPLETED_ID},
        EXISTS (SELECT 1 FROM products p WHERE p.id = a.product_id AND p.status = 'enabled') AS owner_enabled,
        EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id = a.product_id
            AND c.session_id = a.session_id AND c.parent_agent_id = a.agent_id
            AND c.creation_state IN ('dispatched', 'created')) AS has_children")
}

/// Project a non-terminal commit's timeline facts in one prior-card read and
/// one INSERT/UPDATE per operation shape. The caller holds the session fence,
/// so the cards cannot change between the read and the writes.
pub(super) async fn project_cards_batch(
    conn: &mut PgConnection,
    product_id: &str,
    facts: &[(TimelineFact<'_>, Option<crate::store::observe::OutputMask>)],
    return_agent: bool,
    request: Option<&PreparedRunCommit>,
    active: Option<&ActiveToolCard>,
) -> Result<Projected, StoreError> {
    use crate::store::observe::projection::CardBatch;
    let Some((first, _)) = facts.first() else { return Ok(Projected::default()) };
    let (scope_session, scope_agent) = (first.session_id, first.agent_id);
    let batch = CardBatch::plan(facts)?;
    let merge_keys = &batch.prior_keys;
    let mut prior = std::collections::HashMap::new();
    let mut expected = None;
    if let Some((card, payload)) = active.and_then(|card| card.prior(merge_keys)) {
        prior.insert(merge_keys[0].clone(), card);
        expected = Some(payload);
    } else if !merge_keys.is_empty() {
        type Stored = (String, Option<String>, i64, String, i64, i64, String);
        let rows: Vec<Stored> = query_as(
            "SELECT entry_key, run_id, last_seq, payload, seq, idx, kind FROM view_timeline
             WHERE session_id = $1 AND agent_id = $2 AND product_id = $3
               AND entry_key = ANY($4)",
        )
        .bind(scope_session)
        .bind(scope_agent)
        .bind(product_id)
        .bind(merge_keys)
        .fetch_all(&mut *conn)
        .await
        .map_err(query_error)?;
        prior.extend(rows.into_iter().map(|(key, run_id, last_seq, payload, seq, idx, kind)| (key,
            PriorCard { seq, idx, run_id, last_seq, payload, kind, rewind_to_seq: None })));
    }

    let cards = batch.resolve(prior)?;
    let mut projected = Projected::default();
    projected.active_tool = request.and_then(|request| ActiveToolCard::capture(request, &cards));
    projected.cards.extend(cards.inserts.iter().chain(cards.updates.iter())
        .map(card_from_write).collect::<Result<Vec<_>, _>>()?);
    projected.agent = write_cards_returning(
        conn,
        product_id,
        vec![MemberWrites { session_id: scope_session.to_owned(), agent_id: scope_agent.to_owned(), cards }],
        return_agent.then_some((scope_session, scope_agent)),
        expected,
    ).await?.map(|row| (row, DirectConfig::Returned));
    Ok(projected)
}

pub(super) async fn project_tool_group(
    conn: &mut PgConnection,
    product_id: &str,
    group: crate::store::observe::projection::tool_group::ToolCardGroup,
) -> Result<(), StoreError> {
    let keys = group.keys();
    let prior = if keys.is_empty() {
        Vec::new()
    } else {
        type Row = (i64, i64, i64, Option<String>, i64, String, String);
        let rows: Vec<Row> = query_as(
            "SELECT k.pos, t.seq, t.idx, t.run_id, t.last_seq, t.kind, t.payload
             FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY
                  AS k(session_id, agent_id, entry_key, pos)
             JOIN view_timeline t ON t.product_id = $1 AND t.session_id = k.session_id
                 AND t.agent_id = k.agent_id AND t.entry_key = k.entry_key
             ORDER BY k.pos",
        ).bind(product_id)
            .bind(keys.iter().map(|k| k.session_id).collect::<Vec<_>>())
            .bind(keys.iter().map(|k| k.agent_id).collect::<Vec<_>>())
            .bind(keys.iter().map(|k| k.entry_key).collect::<Vec<_>>())
            .fetch_all(&mut *conn).await.map_err(query_error)?;
        rows.into_iter().map(|(ordinal, seq, idx, run_id, last_seq, kind, payload)| (
            ordinal, PriorCard { seq, idx, run_id, last_seq, kind, payload, rewind_to_seq: None },
        )).collect()
    };
    write_cards(conn, product_id, group.resolve(product_id, prior)?).await
}

pub(super) async fn write_cards(
    conn: &mut PgConnection,
    product_id: &str,
    members: Vec<MemberWrites>,
) -> Result<(), StoreError> {
    write_cards_returning(conn, product_id, members, None, None).await.map(|_| ())
}

async fn write_cards_returning(
    conn: &mut PgConnection,
    product_id: &str,
    members: Vec<MemberWrites>,
    agent: Option<(&str, &str)>,
    expected_payload: Option<&str>,
) -> Result<Option<PgRow>, StoreError> {
    #[derive(serde::Serialize)]
    struct Scoped<'a> {
        session_id: &'a str,
        agent_id: &'a str,
        #[serde(flatten)]
        card: &'a CardWrite,
        #[serde(skip_serializing_if = "Option::is_none")]
        ended_at: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        completed: Option<bool>,
    }
    let mut cards = Vec::new();
    let mut updates = 0;
    for member in &members {
        updates += member.cards.updates.len();
        for card in member.cards.inserts.iter().chain(&member.cards.updates) {
            cards.push(Scoped {
                session_id: &member.session_id, agent_id: &member.agent_id,
                card, ended_at: card.ended_at, completed: card.ended_at.map(|_| card.completed),
            });
        }
    }
    if cards.is_empty() {
        return Ok(None);
    }
    // Each key occurs once in the resolved plan. Insert and update sets are
    // disjoint, so neither CTE needs to see the other one's changes. Keep
    // the session bound to prevent a product-wide hash join before ANALYZE.
    let inserts = cards.len() - updates;
    let mut sql = String::from(
        "WITH patch AS (
            SELECT * FROM json_to_recordset($2::json) AS p(
                session_id text, agent_id text, seq bigint, idx bigint, entry_key text,
                last_seq bigint, rev bigint, run_id text, step bigint, kind text, request_id text,
                payload text, previous_last_seq bigint, ended_at double precision, completed boolean)
         )"
    );
    if inserts != 0 {
        sql.push_str(", added AS (
            INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key,
                last_seq, rev, run_id, step, kind, request_id, payload, ended_at, completed)
            SELECT $1, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step,
                kind, request_id, payload, ended_at, COALESCE(completed, false)
            FROM patch WHERE previous_last_seq IS NULL RETURNING 1
         )");
    }
    if updates != 0 {
        sql.push_str(", changed AS (
            UPDATE view_timeline AS t SET last_seq = p.last_seq, rev = p.rev, kind = p.kind,
                payload = p.payload, ended_at = COALESCE(p.ended_at, t.ended_at),
                completed = t.completed OR COALESCE(p.completed, false)
            FROM patch p WHERE p.previous_last_seq IS NOT NULL AND t.product_id = $1
              AND t.session_id = ANY(ARRAY(SELECT session_id FROM patch))
              AND t.session_id = p.session_id AND t.agent_id = p.agent_id
              AND t.entry_key = p.entry_key AND t.run_id IS NOT DISTINCT FROM p.run_id
              AND t.last_seq = p.previous_last_seq");
        // Never repair a missing or altered card from memory. An exact
        // payload check protects even a corrupt row at the same coordinate.
        if expected_payload.is_some() {
            sql.push_str(" AND t.seq = p.seq AND t.idx = p.idx");
            sql.push_str(if agent.is_some() { " AND t.payload = $5" } else { " AND t.payload = $3" });
        }
        sql.push_str(" RETURNING 1)");
    }
    let added = if inserts == 0 { "0::bigint" } else { "(SELECT count(*) FROM added)" };
    let changed = if updates == 0 { "0::bigint" } else { "(SELECT count(*) FROM changed)" };
    sql.push_str(&format!(" SELECT {added} AS added_count, {changed} AS changed_count"));
    // Only non-terminal writes request an agent here. Terminals obtain it
    // with the prior Run read and supply the new completed id from the plan.
    let payload = serde_json::to_string(&cards).map_err(|_| StoreError::InconsistentState)?;
    if agent.is_some() {
        sql.push_str(&format!(", {} FROM view_agent a
             WHERE a.product_id = $1 AND a.session_id = $3 AND a.agent_id = $4",
            direct_agent_fields(DirectConfig::Returned)));
    }
    let mut write = query(&sql).bind(product_id).bind(payload);
    if let Some((session, agent)) = agent {
        write = write.bind(session).bind(agent);
    }
    if let Some(expected) = expected_payload {
        write = write.bind(expected);
    }
    let row = write.fetch_one(conn).await.map_err(query_error)?;
    if field::<i64>(&row, "added_count")? != inserts as i64
        || field::<i64>(&row, "changed_count")? != updates as i64
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(agent.map(|_| row))
}

/// Each terminal touches one existing Run and disjoint new cards. The read
/// follows the journal/agent write, so a single direct receipt can carry the
/// same agent snapshot as before. Groups publish via the authorized reader.
pub(super) async fn project_text_terminals(
    conn: &mut PgConnection,
    product_id: &str,
    members: Vec<TextTerminal>,
    direct: bool,
) -> Result<Projected, StoreError> {
    if members.is_empty() || (direct && members.len() != 1) {
        return Err(StoreError::InconsistentState);
    }
    let extra = if direct {
        format!(", card.step AS card_step, {AGENT_DETAILS},
            EXISTS (SELECT 1 FROM products p WHERE p.id = a.product_id AND p.status = 'enabled') AS owner_enabled,
            EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id = a.product_id
                    AND c.session_id = a.session_id AND c.parent_agent_id = a.agent_id
                    AND c.creation_state IN ('dispatched', 'created')) AS has_children")
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT k.pos, card.seq AS card_seq, card.idx AS card_idx, card.run_id AS card_run_id,
                card.last_seq AS card_last_seq, card.kind AS card_kind, card.payload AS card_payload,
                CASE WHEN a.parent_agent_id IS NULL THEN (
                     SELECT older.last_seq FROM view_timeline older
                     WHERE older.product_id = card.product_id
                       AND older.session_id = card.session_id AND older.agent_id = card.agent_id
                       AND older.kind = 'run' AND older.seq < card.seq AND older.ended_at IS NOT NULL
                     ORDER BY older.seq DESC, older.idx DESC LIMIT 1) END AS rewind_to_seq
                {extra}
         FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY
              AS k(session_id, agent_id, entry_key, pos)
         JOIN view_timeline card ON card.product_id = $1 AND card.session_id = k.session_id
             AND card.agent_id = k.agent_id AND card.entry_key = k.entry_key
         JOIN view_agent a ON a.product_id = $1 AND a.session_id = k.session_id AND a.agent_id = k.agent_id
         ORDER BY k.pos"
    );
    let rows = query(&sql).bind(product_id)
        .bind(members.iter().map(|m| m.session_id.as_str()).collect::<Vec<_>>())
        .bind(members.iter().map(|m| m.agent_id.as_str()).collect::<Vec<_>>())
        .bind(members.iter().map(|m| m.run_id.as_str()).collect::<Vec<_>>())
        .fetch_all(&mut *conn).await.map_err(query_error)?;
    if rows.len() != members.len() {
        return Err(StoreError::InconsistentState);
    }

    let mut projected = Projected::default();
    let mut resolved = Vec::with_capacity(members.len());
    for (i, (member, row)) in members.into_iter().zip(rows).enumerate() {
        if field::<i64>(&row, "pos")? != i as i64 + 1 {
            return Err(StoreError::InconsistentState);
        }
        let mut writes = member.resolve(PriorCard {
            seq: field(&row, "card_seq")?,
            idx: field(&row, "card_idx")?,
            run_id: field(&row, "card_run_id")?,
            last_seq: field(&row, "card_last_seq")?,
            kind: field(&row, "card_kind")?,
            payload: field(&row, "card_payload")?,
            rewind_to_seq: field(&row, "rewind_to_seq")?,
        })?;
        if direct {
            // Updates preserve the original step, including a NULL step.
            for card in &mut writes.cards.updates {
                card.step = field(&row, "card_step")?;
            }
            projected.cards = writes.cards.inserts.iter().chain(&writes.cards.updates)
                .map(card_from_write).collect::<Result<_, _>>()?;
            projected.agent = Some((row, DirectConfig::Returned));
        }
        resolved.push(writes);
    }
    write_cards(conn, product_id, resolved).await?;
    Ok(projected)
}

pub(super) async fn project_cards(
    conn: &mut PgConnection,
    product_id: &str,
    fact: TimelineFact<'_>,
    mask: FactMask<'_>,
) -> Result<(), StoreError> {
    type PriorPayload = (Option<String>, i64, String);
    let mut terminal_card: Option<PriorPayload> = None;
    let terminal = if fact.kind == "run.ended" {
        let run_id = fact.run_id.ok_or(StoreError::InconsistentState)?;
        let (is_main, rewind, prior_run, prior_seq, payload): (bool, Option<i64>, Option<String>, i64, String) = query_as(
                "SELECT a.parent_agent_id IS NULL, (
                     SELECT older.last_seq FROM view_timeline older
                     WHERE older.product_id = a.product_id
                       AND older.session_id = a.session_id AND older.agent_id = a.agent_id
                       AND older.kind = 'run' AND older.seq < card.seq AND older.ended_at IS NOT NULL
                     ORDER BY older.seq DESC, older.idx DESC LIMIT 1),
                     card.run_id, card.last_seq, card.payload
                 FROM view_agent a JOIN view_timeline card USING (product_id, session_id, agent_id)
                 WHERE a.session_id = $1 AND a.agent_id = $2 AND card.entry_key = $3
                   AND card.kind = 'run' AND a.product_id = $4",
            ).bind(fact.session_id).bind(fact.agent_id).bind(run_id).bind(product_id)
                .fetch_optional(&mut *conn).await.map_err(query_error)?.ok_or(StoreError::InconsistentState)?;
        terminal_card = Some((prior_run, prior_seq, payload));
        Some(TerminalCoordinates {
            rewind_to_seq: is_main.then_some(rewind.unwrap_or(0)),
            fork_to_seq: is_main.then_some(fact.seq),
        })
    } else {
        None
    };
    let patches = timeline_patches(fact, terminal, mask)?;
    let (seq, rev, step) = fact.storage_coords()?;
    let mut idx = 0_i64;
    for patch in patches {
        let (ended_at, completed) = patch
            .terminal()
            .map_or((None, false), |(at, complete)| (Some(at), complete));
        if patch.merge {
            let previous = match terminal_card.take() {
                Some(card) => Some(card),
                None => query_as::<_, PriorPayload>(
                    "SELECT run_id, last_seq, payload FROM view_timeline
                     WHERE session_id = $1 AND agent_id = $2 AND entry_key = $3 AND product_id = $4",
                )
                .bind(fact.session_id)
                .bind(fact.agent_id)
                .bind(&patch.key)
                .bind(product_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(query_error)?,
            };
            if let Some((run, previous_seq, raw)) = previous {
                let payload = patch.merged_payload(fact, run.as_deref(), previous_seq, &raw)?;
                query(
                    "UPDATE view_timeline SET last_seq = $4, rev = $5, kind = $6, payload = $7,
                           ended_at = COALESCE($8, ended_at), completed = completed OR $9
                       WHERE session_id = $1 AND agent_id = $2 AND entry_key = $3 AND product_id = $10",
                )
                .bind(fact.session_id)
                .bind(fact.agent_id)
                .bind(&patch.key)
                .bind(seq)
                .bind(rev)
                .bind(patch.kind.name())
                .bind(&payload)
                .bind(ended_at)
                .bind(completed)
                .bind(product_id)
                .execute(&mut *conn)
                .await
                .map_err(query_error)?;
                continue;
            }
        }
        query(
            "INSERT INTO view_timeline (session_id, agent_id, seq, idx, entry_key, last_seq,
                    rev, run_id, step, kind, request_id, payload, ended_at, completed, product_id)
               VALUES ($1, $2, $3, $4, $5, $3, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
        )
        .bind(fact.session_id)
        .bind(fact.agent_id)
        .bind(seq)
        .bind(idx)
        .bind(&patch.key)
        .bind(rev)
        .bind(fact.run_id)
        .bind(step)
        .bind(patch.kind.name())
        .bind(&patch.request_id)
        .bind(patch.payload())
        .bind(ended_at)
        .bind(completed)
        .bind(product_id)
        .execute(&mut *conn)
        .await
        .map_err(query_error)?;
        idx += 1;
    }
    Ok(())
}

fn backend(error: Error) -> StoreError {
    match error {
        Error::Database(error) => StoreError::backend(io::Error::other(format!(
            "PostgreSQL SQLSTATE {}",
            error.code().unwrap_or_else(|| "unknown".into())
        ))),
        error => StoreError::backend(error),
    }
}

struct Principal {
    product: String,
    auth_version: i64,
    key_version: i64,
    expiry: Option<f64>,
}

impl Principal {
    fn product_id(auth: ObserveAuthorization<'_>) -> &str {
        match auth {
            ObserveAuthorization::Request(product) => product.product_id,
            ObserveAuthorization::Established(source) => source.product_id,
        }
    }

    fn new(auth: ObserveAuthorization<'_>) -> Result<Self, StoreError> {
        let (id, auth_version, key_version, expiry) = match auth {
            ObserveAuthorization::Request(product) if product.expires_at.is_finite() => (
                product.product_id,
                product.product_auth_version,
                product.product_key_version,
                Some(product.expires_at),
            ),
            ObserveAuthorization::Established(source) => (
                source.product_id,
                source.auth_version,
                source.key_version,
                None,
            ),
            _ => return Err(StoreError::UnverifiedProduct),
        };
        Ok(Self {
            product: id.to_owned(),
            auth_version,
            key_version,
            expiry,
        })
    }

    async fn authorize(&self, conn: &mut PgConnection) -> Result<(), ObserveError> {
        let (current,): (bool,) = query_as(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = $1 AND status = 'enabled'
                 AND product_auth_version = $2 AND product_key_version = $3
                 AND ($4::double precision IS NULL OR EXTRACT(EPOCH FROM clock_timestamp()) < $4))",
        )
        .bind(&self.product)
        .bind(self.auth_version)
        .bind(self.key_version)
        .bind(self.expiry)
        .fetch_one(conn)
        .await
        .map_err(backend)?;
        if !current {
            return Err(StoreError::UnverifiedProduct.into());
        }
        Ok(())
    }
}

struct Target {
    product: String,
    session: String,
    agent: String,
}

impl Target {
    fn new(product: &str, target: ObserveTarget<'_>) -> Result<Self, ObserveError> {
        target.validate()?;
        Ok(Self {
            product: product.to_owned(),
            session: target.session_id.to_owned(),
            agent: target.agent_id.to_owned(),
        })
    }
}

type Read<'a, T> = Pin<Box<dyn Future<Output = Result<T, ObserveError>> + Send + 'a>>;

pub(super) type WatermarkReads = ReadQueue<WatermarkCheck, WatermarkRow>;

// One statement snapshot, with separate scope and credentials for every row.
async fn read_watermark_batch(
    conn: &mut PgConnection,
    checks: Vec<WatermarkCheck>,
) -> Result<Vec<WatermarkRow>, StoreError> {
    // Look up the exact target first. A created main agent satisfies the parent
    // condition in its own row; only a child needs a second keyed lookup.
    // The scalar subquery keeps that lookup bounded under generic plans.
    let rows: Vec<(i64, bool, Option<i64>, Option<i64>)> = query_as(
        "SELECT request.ordinal, product.id IS NOT NULL, position.rev, position.timeline_reset_rev
         FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::bigint[])
             WITH ORDINALITY AS request(product, session, agent, auth_version, key_version, ordinal)
         LEFT JOIN products AS product ON product.id = request.product AND product.status = 'enabled'
             AND product.product_auth_version = request.auth_version
             AND product.product_key_version = request.key_version
         LEFT JOIN LATERAL (
             SELECT target.rev, target.timeline_reset_rev
             FROM view_agent AS target
             WHERE target.product_id = product.id AND target.session_id = request.session
                 AND target.agent_id = request.agent AND target.creation_state = 'created'
                 AND CASE WHEN target.parent_agent_id IS NULL THEN true ELSE (
                     SELECT true FROM view_agent AS main
                     WHERE main.product_id = target.product_id AND main.session_id = target.session_id
                         AND main.agent_id = target.parent_agent_id AND main.parent_agent_id IS NULL
                         AND main.creation_state = 'created'
                 ) IS TRUE END
                 AND NOT EXISTS (SELECT 1 FROM archive_block b
                     WHERE b.session_id = target.session_id AND b.product_id = product.id)
             LIMIT 1
         ) AS position ON true
         ORDER BY request.ordinal",
    )
    .bind(checks.iter().map(|c| c.product.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.session.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.agent.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.auth_version).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.key_version).collect::<Vec<_>>())
    .fetch_all(conn)
    .await
    .map_err(backend)?;
    if rows.len() != checks.len() {
        return Err(StoreError::InconsistentState);
    }
    rows.into_iter().enumerate().map(|(index, (ordinal, authorized, revision, reset))| {
        if ordinal != index as i64 + 1 {
            return Err(StoreError::InconsistentState);
        }
        Ok(authorized.then_some((revision, reset)))
    }).collect()
}

impl PostgresProvider {
    // Authorization, target resolution and watermark come from one statement.
    // SSE admission and periodic checks do not need an explicit read transaction.
    async fn read_observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        use crate::store::observe::authorized_watermark;

        let principal = Principal::new(auth)?;
        let session = target.session_id.to_owned();
        let agent = target.agent_id.map(str::to_owned);
        let row: Option<(Option<String>, Option<i64>, Option<i64>)> = self
            .read(move |conn| {
                Box::pin(async move {
                    query_as(include_str!("observation_watermark.sql"))
                        .bind(principal.product)
                        .bind(principal.auth_version)
                        .bind(principal.key_version)
                        .bind(principal.expiry)
                        .bind(session)
                        .bind(agent)
                        .fetch_optional(conn)
                        .await
                        .map_err(backend)
                })
            })
            .await?;
        let (agent, revision, reset) = row.ok_or(StoreError::UnverifiedProduct)?;
        let watermark = authorized_watermark(Some((revision, reset)))?;
        Ok((agent.ok_or(StoreError::InconsistentState)?, watermark))
    }

    async fn observe<T: Send + 'static>(
        &self,
        auth: ObserveAuthorization<'_>,
        read: impl for<'a> FnOnce(&'a mut PgConnection, String) -> Read<'a, T> + Send + 'static,
    ) -> Result<T, ObserveError> {
        let principal = Principal::new(auth)?;
        self.read_snapshot(move |conn| {
            Box::pin(async move {
                if let Err(error) = principal.authorize(conn).await {
                    return Ok(Err(error));
                }
                Ok(read(conn, principal.product).await)
            })
        })
        .await?
    }
}

impl ObserveStore for PostgresProvider {
    async fn session_subagents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        after: Option<SubagentPageCursor>,
    ) -> Result<Option<SubagentPage>, ObserveError> {
        SubagentPageCursor::validate_page(after.as_ref(), limit)?;
        let requested = SessionObservationTarget { session_id, agent_id: None };
        requested.validate()?;
        let session = session_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                let (parent, watermark) = session_timeline::target_watermark(conn, &product, &session, None).await?;
                if after.as_ref().is_some_and(|cursor| !cursor.is_current(&parent, watermark)) {
                    return Ok(None);
                }
                let target = Target { product: product.clone(), session, agent: parent.clone() };
                let row = agent_row(conn, &product, &target).await?;
                let after_id = after.as_ref().map_or("", |cursor| cursor.after_agent_id.as_str());
                let items = subagent_rows(conn, &product, &target.session, &parent,
                    watermark.revision, field(&row, "config")?, limit as i64 + 1, DirectoryRows::PageAfter(after_id)).await?.items;
                Ok(Some(SubagentPage::new(items, limit, parent, watermark)))
            })
        }).await
    }

    async fn session_input_status(
        &self, product: ProductSource<'_>, session_id: &str, request_id: &str,
    ) -> Result<crate::store::observe::InputReceiptStatus, ObserveError> {
        crate::store::observe::input_result::validate(session_id, request_id)?;
        let request_id = request_id.to_owned();
        let session = session_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                let (agent, _) = session_timeline::target_watermark(conn, &product, &session, None).await?;
                super::input_result::read(conn, &product, &session, &agent, &request_id).await
            })
        }).await
    }

    async fn session_observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        target.validate()?;
        self.read_observation_watermark(auth, target).await
    }

    async fn session_observation_history(
        &self,
        product: ProductSource<'_>,
        target: SessionObservationTarget<'_>,
        limit: usize,
        expand_recent: usize,
        before: Option<SessionHistoryCursor<'_>>,
    ) -> Result<SessionHistoryRead, ObserveError> {
        target.validate()?;
        if !(1..=crate::store::observe::MAX_TIMELINE_RUNS).contains(&limit) {
            return Err(ObserveError::InvalidArgument);
        }
        let before = before.map(|cursor| {
            cursor.validate()?;
            Ok::<_, ObserveError>((cursor.agent_id.to_owned(), cursor.timeline_reset_rev, cursor.before))
        }).transpose()?;
        let session = target.session_id.to_owned();
        let agent = target.agent_id.map(str::to_owned);
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                let cursor = before.as_ref().map(|(agent_id, reset, before)| SessionHistoryCursor {
                    agent_id, timeline_reset_rev: *reset, before: *before,
                });
                session_timeline::target_history(conn, &product, session, agent.as_deref(), limit, expand_recent, cursor).await
            })
        }).await
    }

    async fn search_messages(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        before: TimelineCoordinate,
        limit: u16,
    ) -> Result<(i64, Vec<TimelineEntry>), ObserveError> {
        let session = session_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                let (agent, watermark) = session_timeline::target_watermark(conn, &product, &session, None).await?;
                let target = &Target { product, session, agent };
                let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline t
                    WHERE t.product_id = $1 AND t.session_id = $2 AND t.agent_id = $3
                      AND t.kind IN ('input.received', 'model.call.content') AND t.run_id IS NOT NULL
                      AND (t.seq, t.idx) < ($4, $5) ORDER BY t.seq DESC, t.idx DESC LIMIT $6");
                let rows = query(&sql).bind(&target.product).bind(&target.session).bind(&target.agent)
                    .bind(before.seq).bind(before.idx).bind(i64::from(limit))
                    .fetch_all(&mut *conn).await.map_err(backend)?;
                Ok((watermark.timeline_reset_rev, public_entries(target, decode_cards(rows)?, watermark.revision)?))
            })
        }).await
    }

    async fn session_observation_run(
        &self,
        product: ProductSource<'_>,
        target: SessionObservationTarget<'_>,
        run_id: &str,
    ) -> Result<Timeline, ObserveError> {
        target.validate()?;
        TimelineSelection::Run { run_id }.validate()?;
        if run_id.trim().is_empty() {
            return Err(ObserveError::InvalidArgument);
        }
        let session = target.session_id.to_owned();
        let agent = target.agent_id.map(str::to_owned);
        let run_id = run_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                let (agent, watermark) = session_timeline::target_watermark(conn, &product, &session, agent.as_deref()).await?;
                let target = Target { product, session, agent };
                timeline_run(conn, &target, watermark.revision, &run_id).await
            })
        }).await
    }

    /// Locate the session's main agent and read its observation position from
    /// the same authorized snapshot. The session is addressed by `session_id`
    /// alone; an unknown, foreign or archived session is `AgentNotFound`.
    async fn session_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
    ) -> Result<(String, crate::store::observe::ObservationWatermark), ObserveError> {
        self.read_observation_watermark(auth, SessionObservationTarget::main(session_id)?).await
    }

    /// The next-generation timeline read (`POST /sessions/timeline/read`): the
    /// opening page carries the session snapshot, the items and the cursor from
    /// one snapshot; a history page carries items and the next cursor only.
    async fn session_timeline(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        before: Option<Option<TimelineCoordinate>>,
    ) -> Result<crate::store::observe::SessionTimelinePage, ObserveError> {
        if !valid_identifier(session_id) || !(1..=crate::store::observe::MAX_TIMELINE_RUNS).contains(&limit) {
            return Err(ObserveError::InvalidArgument);
        }
        let session_id = session_id.to_owned();
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move { session_timeline::session_timeline(conn, &product, session_id, limit, before).await })
            },
        )
        .await
    }

    async fn session_status_read(
        &self,
        product: ProductSource<'_>,
        session_ids: &[String],
    ) -> Result<Vec<SessionStatusItem>, ObserveError> {
        let ids = validated_sessions(session_ids)?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| Box::pin(async move { session_status::status_batch(conn, &product, ids).await }),
        )
        .await
    }

    async fn agents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
    ) -> Result<Vec<AgentSnapshot>, ObserveError> {
        if !valid_identifier(session_id) {
            return Err(ObserveError::InvalidArgument);
        }
        let session_id = session_id.to_owned();
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    let sql = format!(
                        "SELECT {AGENT_DETAILS}, {COMPLETED_ID} {DIRECTORY}
                WHERE a.session_id = $1 ORDER BY a.parent_agent_id IS NOT NULL, a.agent_id"
                    );
                    let rows = query(&sql)
                        .bind(&session_id)
                        .bind(product)
                        .fetch_all(&mut *conn)
                        .await
                        .map_err(backend)?;
                    if rows.is_empty() {
                        return Err(StoreError::AgentNotFound.into());
                    }
                    let mut agents = Vec::with_capacity(rows.len());
                    for row in rows {
                        agents.push(snapshot(conn, &session_id, row).await?);
                    }
                    Ok(agents)
                })
            },
        )
        .await
    }

    async fn timeline(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        selection: TimelineSelection<'_>,
    ) -> Result<Timeline, ObserveError> {
        let target = Target::new(product.product_id, target)?;
        selection.validate()?;
        let auth = ObserveAuthorization::Request(product);
        match selection {
            TimelineSelection::Page {
                runs,
                before,
                expand_recent,
            } => {
                self.observe(auth, move |conn, product| {
                    Box::pin(async move {
                        let rev = watermark(conn, &product, &target).await?;
                        let mut page = timeline_page(conn, &target, rev, runs, before, expand_recent.min(runs)).await?;
                        if let Timeline::Page { before: None, agent, .. } = &mut page {
                            let row = agent_row(conn, &product, &target).await?;
                            *agent = Some(Box::new(snapshot(conn, &target.session, row).await?));
                        }
                        Ok(page)
                    })
                })
                .await
            }
            TimelineSelection::Run { run_id } => {
                let run_id = run_id.to_owned();
                self.observe(auth, move |conn, product| {
                    Box::pin(async move {
                        let rev = watermark(conn, &product, &target).await?;
                        timeline_run(conn, &target, rev, &run_id).await
                    })
                })
                .await
            }
        }
    }

    async fn context(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ContextSnapshot, ObserveError> {
        let target = Target::new(product.product_id, target)?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    let rev = watermark(conn, &product, &target).await?;
                    let mut snapshot = context_snapshot(conn, &target, rev).await?;
                    if !snapshot.entries.is_empty() {
                        snapshot.set_source_cards(context_source_cards(conn, &target).await?);
                    }
                    Ok(snapshot)
                })
            },
        )
        .await
    }

    async fn context_with_wire(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ContextSnapshot, ObserveError> {
        let target = Target::new(product.product_id, target)?;
        self.observe(ObserveAuthorization::Request(product), move |conn, product| Box::pin(async move {
            let row = agent_row(conn, &product, &target).await?;
            let mut snapshot = context_snapshot(conn, &target, field(&row, "rev")?).await?;
            if let Some(mut wire) = crate::store::observe::ContextWireInput::from_effective_config(
                field(&row, "config")?, field(&row, "config_seq")?, field(&row, "is_main")?, field(&row, "context_used")?,
                &target.session, &target.agent,
            )? {
                let available = wire.bind_resolved_tools(field(&row, "tool_sources")?).is_some();
                if available {
                    let run_id = if field::<&str>(&row, "status")? == "running" {
                        field::<Option<&str>>(&row, "run_id")?
                    } else {
                        None
                    };
                    wire.compaction_archives = super::compaction::compaction_archives(conn, &target.product, &target.session, &target.agent, run_id, crate::store::compaction::archive_limit(wire.prompt_config())).await?;
                }
                snapshot.set_wire_result(available.then_some(wire));
            }
            Ok(snapshot)
        })).await
    }

    async fn observation_watermark_with_reset(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<crate::store::observe::ObservationWatermark, ObserveError> {
        target.validate()?;
        if let Some(check) = WatermarkCheck::for_batch(auth, target) {
            let provider = self.clone();
            let row = self.bounded_read(self.watermark_reads.read(check, ReadPolicy::watermark(), move |checks| async move {
                provider.read_watermarks(move |conn| Box::pin(read_watermark_batch(conn, checks))).await
            })).await?;
            return crate::store::observe::authorized_watermark(row);
        }
        self.read_observation_watermark(auth, SessionObservationTarget {
            session_id: target.session_id,
            agent_id: Some(target.agent_id),
        }).await.map(|(_, watermark)| watermark)
    }

    async fn timeline_changes(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
        floor: Option<RevisionFloor>,
    ) -> Result<TimelineChanges, ObserveError> {
        let target = Target::new(Principal::product_id(auth), target)?;
        let lower = floor.map(RevisionFloor::cards_after).transpose()?;
        let directory_after = floor.and_then(RevisionFloor::directory_after);
        let principal = Principal::new(auth)?;
        let product = principal.product.clone();
        self.read_snapshot(move |conn| {
            Box::pin(async move {
                let result: Result<TimelineChanges, ObserveError> = async {
                    let attach = matches!(floor, Some(RevisionFloor::AttachAfter(_)));
                    let row = authorized_agent_row(conn, &principal, &target, directory_after, attach).await?;
                    let main_agent_id: String = field(&row, "main_agent_id")?;
                    let session_metadata = field::<Option<&str>>(&row, "session_metadata")?
                        .map(decode_public_metadata).transpose()?.flatten();
                    let watermark = crate::store::observe::ObservationWatermark::checked(
                        field(&row, "rev")?, field(&row, "timeline_reset_rev")?,
                    )?;
                    let rev = watermark.revision;
                    let inbox_rev = field(&row, "inbox_rev")?;
                    let resume_inbox_unchanged = matches!(floor, Some(RevisionFloor::ResumeAfter(safe)) if inbox_rev <= safe);
                    let inbox = if resume_inbox_unchanged || !field(&row, "has_inbox")? {
                        InboxSnapshot { rev: inbox_rev, items: Vec::new() }
                    } else {
                        inbox_snapshot(conn, &target, inbox_rev).await?
                    };
                    let directory = field::<bool>(&row, "directory_rows")?;
                    let active_at_floor = field::<bool>(&row, "active_at_floor")?;
                    let waits = wait_head(&row)?.plan()?;
                    let no_archives = field(&row, "no_archives")?;
                    let config: Option<String> = if directory || active_at_floor { field(&row, "config")? } else { None };
                    let agent = snapshot_with_archive_check(conn, &target.session, row, no_archives).await?;
                    let mut cards = Vec::new();
                    if let Some(lower) = lower.filter(|&after| after < rev) {
                        let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline
                             WHERE session_id = $1 AND agent_id = $2 AND rev > $3 AND product_id = $5
                             ORDER BY rev LIMIT $4");
                        let rows = query(&sql).bind(&target.session).bind(&target.agent).bind(lower)
                            .bind(MAX_TIMELINE_CHANGES as i64 + 1).bind(&target.product)
                            .fetch_all(&mut *conn).await.map_err(backend)?;
                        if rows.len() > MAX_TIMELINE_CHANGES { return Err(ObserveError::ChangeLimitExceeded); }
                        cards = decode_cards(rows)?;
                        cards.sort_unstable_by_key(|card| card.coordinate);
                    }
                    let mut plan = DirectoryPlan::new(target.agent == main_agent_id, floor, DirectoryProbe {
                        in_window: Some(directory), active_at_floor: Some(active_at_floor), any_active: None,
                    }, None);
                    while let Some((limit, selection)) = plan.next_read() {
                        plan.accept(subagent_rows(conn, &product, &target.session, &target.agent, rev,
                            config.as_deref(), limit, selection).await?)?;
                    }
                    let subagents = plan.finish()?.ok_or(StoreError::InconsistentState)?;
                    let entries = public_entries(&target, cards, rev)?;
                    let external_waits = observation_waits(
                        conn, &target, rev, agent.summary.run_id.as_deref(), waits,
                    ).await?;
                    Ok(TimelineChanges { main_agent_id, session_metadata, rev,
                        timeline_reset_rev: watermark.timeline_reset_rev, agent, inbox, subagents,
                        external_waits, entries })
                }.await;
                Ok::<_, StoreError>(result)
            })
        }).await?
    }
}

impl DebugJournalStore for PostgresProvider {
    async fn journal(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        window: JournalWindow,
    ) -> Result<JournalPage, ObserveError> {
        let target = Target::new(product.product_id, target)?;
        let (limit, before) = window.bounded()?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    watermark(conn, &product, &target).await?;
                    journal_page(conn, &target, limit, before).await
                })
            },
        )
        .await
    }
}

use crate::store::observe::docs::{ParentCheck, ParentRevision};

pub(super) type ParentReads = ReadQueue<ParentCheck, Option<ParentRevision>>;

async fn read_parents(
    connection: &mut PgConnection, checks: Vec<ParentCheck>,
) -> Result<Vec<Option<ParentRevision>>, StoreError> {
    let rows: Vec<(Option<String>, Option<i64>)> = query_as(
        "SELECT parent.agent_id, parent.rev
         FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS r(product_id,session_id,agent_id,ord)
         LEFT JOIN view_agent child ON child.product_id=r.product_id
             AND child.session_id=r.session_id AND child.agent_id=r.agent_id
         LEFT JOIN view_agent parent ON parent.product_id=child.product_id
             AND parent.session_id=child.session_id AND parent.agent_id=child.parent_agent_id
             AND parent.creation_state='created'
             AND NOT EXISTS (SELECT 1 FROM archive_block b
                 WHERE b.session_id=child.session_id AND b.product_id=child.product_id)
         ORDER BY r.ord",
    )
    .bind(checks.iter().map(|c| c.0.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.1.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.2.as_str()).collect::<Vec<_>>())
    .fetch_all(connection).await.map_err(query_error)?;
    Ok(rows.into_iter().map(ParentCheck::result).collect())
}

impl crate::store::observe::docs::CommittedDocsStore for PostgresProvider {
    async fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> Result<crate::store::observe::docs::DocsBatch, ObserveError> {
        if !crate::store::valid_identifier(product_id) {
            return Err(ObserveError::InvalidArgument);
        }

        target.validate()?;
        PublicationWindow::new(from_rev, min_committed_rev)?;
        let request = PublicationRead(product_id.into(), target.session_id.into(), target.agent_id.into(),
            from_rev, min_committed_rev);
        let provider = self.clone();
        let execute = move |requests| async move {
            provider.read_inline_publications(requests).await
        };
        if !request.bounded() {
            return execute(vec![request]).await?.pop().ok_or(StoreError::InconsistentState)?;
        }
        let policy = ReadPolicy { limit: PublicationRead::GROUP_LIMIT, ..ReadPolicy::documents() };
        self.bounded_read(self.publication_reads.read(request, policy, execute)).await?
    }

    async fn committed_parent_docs(
        &self, product_id: &str, target: ObserveTarget<'_>, from_rev: i64, min_committed_rev: i64,
    ) -> Result<DocsBatch, ObserveError> {
        PublicationWindow::new(from_rev, min_committed_rev)?;
        if !valid_identifier(product_id) { return Err(ObserveError::InvalidArgument); }
        target.validate()?;
        self.bounded_read(async {
            if let Some(request) = DirectoryRead::bounded(
                product_id, target.session_id, target.agent_id, from_rev, min_committed_rev,
            ) {
                let provider = self.clone();
                let policy = ReadPolicy { limit: PublicationRead::GROUP_LIMIT, ..ReadPolicy::documents() };
                let result = self.directory_reads.read(request, policy, move |requests| async move {
                    provider.read(move |conn| Box::pin(read_directories(conn, requests))).await
                }).await?;
                if let Some(answer) = result { return Ok(answer); }
            }
            // Never carry rows across snapshots. A new parent update, multiple
            // children, or an unproven scope needs the complete authorized read.
            Ok(self.committed_docs(product_id, target, from_rev, min_committed_rev).await)
        }).await?
    }

    async fn parent_revision(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<crate::store::observe::docs::ParentRevision>, StoreError> {
        use crate::store::valid_identifier;

        if ![product_id, session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        // One SQL statement already owns a consistent snapshot. No explicit
        // transaction is needed even for the oversized point-read fallback.
        if let Some(check) = ParentCheck::bounded(product_id, session_id, agent_id) {
            let provider = self.clone();
            return self.bounded_read(self.parent_reads.read(check, ReadPolicy::documents(), move |checks| async move {
                provider.read(move |conn| Box::pin(read_parents(conn, checks))).await
            })).await;
        }
        let product_id = product_id.to_owned();
        let (session_id, agent_id) = (session_id.to_owned(), agent_id.to_owned());
        self.read(move |conn| {
            Box::pin(async move {
                Ok(query_as::<Postgres, (String, i64)>(
                    "SELECT parent.agent_id, parent.rev FROM view_agent AS child
                     JOIN view_agent AS parent ON parent.session_id = child.session_id
                         AND parent.product_id = child.product_id
                         AND parent.agent_id = child.parent_agent_id AND parent.creation_state = 'created'
                     WHERE child.session_id = $1 AND child.agent_id = $2 AND child.product_id = $3
                       AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = child.session_id AND b.product_id = child.product_id)",
                )
                .bind(session_id)
                .bind(agent_id)
                .bind(product_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(query_error)?
                .map(|(agent_id, revision)| crate::store::observe::docs::ParentRevision { agent_id, revision }))
            })
        })
        .await
    }

}

type PublicationAnswer = Result<DocsBatch, ObserveError>;
pub(super) type PublicationReads = ReadQueue<PublicationRead, PublicationAnswer>;

enum PublicationPhase {
    Probe,
    Snapshot,
}

// One authorized statement for the probe. Only the second pass can fill
// missing documents from further queries in its repeatable-read snapshot.
// The ordinal preserves repeated targets and leaves refused slots empty.
async fn publication_heads(
    conn: &mut PgConnection,
    requests: &[PublicationRead],
    phase: PublicationPhase,
) -> Result<Vec<Option<PgRow>>, StoreError> {
    if requests.is_empty() || requests.len() > PublicationRead::GROUP_LIMIT {
        return Err(StoreError::InconsistentState);
    }
    // Read the entire bounded interval as native records. Repeating the agent
    // head per card would multiply configuration bytes. Never aggregate the
    // sentinel row or transfer a partial interval when the slot budget is full.
    // Reserve 160 bytes per record for five BIGINTs, nine typed field headers
    // and the array envelope; the variable-width fields are counted separately.
    let limit = MAX_TIMELINE_CHANGES as i64 + 1;
    let context_rows = PUBLICATION_CONTEXT_ROWS + 1;
    let sql = format!(
        "SELECT r.slot, a.session_id AS subject_session, {AGENT_DETAILS}, {COMPLETED_ID}, bounded.n, bounded.bytes,
                CASE WHEN bounded.n > 0 AND bounded.n < $5 AND bounded.transfer_bytes <= $6
                       AND ($7 OR NOT (bounded.has_inbox OR bounded.children_changed)) THEN ARRAY(
                    SELECT ROW({CARD_FIELDS}) FROM view_timeline
                    WHERE product_id=a.product_id AND session_id=a.session_id AND agent_id=a.agent_id
                      AND rev > r.floor_rev ORDER BY rev LIMIT $5
                ) END AS interval_cards,
                bounded.has_inbox, bounded.children_changed,
                {PENDING_CHILDREN} AS pending_children,
                CASE WHEN octet_length(a.blocks) <= {INLINE_BLOCK_BYTES} THEN a.blocks END AS inline_blocks,
                estimate.entries::text AS context_entries,
                a.context_archive_seq = 0 AND NOT EXISTS (
                    SELECT 1 FROM view_timeline c WHERE c.product_id=a.product_id
                    AND c.session_id=a.session_id AND c.kind='context.compaction') AS no_archives
         FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY
              AS r(sid, aid, owner, floor_rev, slot)
         JOIN view_agent a ON a.session_id=r.sid AND a.agent_id=r.aid AND a.product_id=r.owner
         JOIN view_agent main ON main.session_id = a.session_id
             AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
             AND main.product_id = a.product_id
             AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
         JOIN products p ON p.id = main.product_id AND p.status = 'enabled'
         CROSS JOIN LATERAL (
            SELECT count(*) AS n, coalesce(sum(size),0) AS bytes,
                sum(size::bigint + metadata_bytes) AS transfer_bytes,
                a.inbox_rev > r.floor_rev AND EXISTS (SELECT 1 FROM inbox i
                    WHERE i.product_id=a.product_id AND i.session_id=a.session_id AND i.agent_id=a.agent_id) AS has_inbox,
                EXISTS (SELECT 1 FROM view_agent child WHERE child.product_id=a.product_id
                    AND child.session_id=a.session_id AND child.parent_agent_id=a.agent_id
                    AND child.creation_state IN ('dispatched','created') AND child.subagent_change_rev > r.floor_rev) AS children_changed
            FROM (
                SELECT octet_length(t.payload) AS size,
                       160::bigint + octet_length(t.entry_key) + octet_length(t.kind)
                         + coalesce(octet_length(t.run_id),0) AS metadata_bytes
                FROM view_timeline t WHERE t.product_id=a.product_id
                  AND t.session_id=a.session_id AND t.agent_id=a.agent_id AND t.rev > r.floor_rev ORDER BY t.rev LIMIT $5
            ) sizes
         ) bounded
         LEFT JOIN LATERAL (
             SELECT jsonb_agg(jsonb_build_array(c.entry_key,c.seq,c.message) ORDER BY c.seq,c.idx) AS entries FROM (
                 SELECT entry_key,seq,idx,CASE WHEN octet_length(message)<={PUBLICATION_CONTEXT_MESSAGE_BYTES} THEN message END AS message
                 FROM view_context WHERE product_id=a.product_id AND session_id=a.session_id AND agent_id=a.agent_id
                   AND state='active' AND a.context_used IS NULL AND a.agent_rev > r.floor_rev
                   AND NOT $7 AND NOT bounded.has_inbox AND NOT bounded.children_changed
                 ORDER BY seq,idx LIMIT {context_rows}
             ) c
         ) estimate ON true
         WHERE a.creation_state = 'created'
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)"
    );
    let inline_limit = crate::store::observe::docs::MAX_DOCS_BATCH_BYTES / requests.len();
    let rows = query(&sql)
        .bind(requests.iter().map(|r| r.1.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.2.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.0.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.3).collect::<Vec<_>>())
        .bind(limit).bind(inline_limit as i64)
        .bind(matches!(phase, PublicationPhase::Snapshot))
        .fetch_all(&mut *conn).await.map_err(backend)?;
    let mut heads: Vec<Option<PgRow>> = requests.iter().map(|_| None).collect();
    for row in rows {
        let slot = usize::try_from(field::<i64>(&row, "slot")?).ok().and_then(|n| n.checked_sub(1))
            .filter(|&i| i < requests.len()).ok_or(StoreError::InconsistentState)?;
        let request = &requests[slot];
        if heads[slot].is_some() || field::<&str>(&row, "product_id")? != request.0
            || field::<&str>(&row, "subject_session")? != request.1
            || field::<&str>(&row, "agent_id")? != request.2
        {
            return Err(StoreError::InconsistentState);
        }
        heads[slot] = Some(row);
    }
    Ok(heads)
}

impl PostgresProvider {
    async fn read_inline_publications(
        &self, requests: Vec<PublicationRead>,
    ) -> Result<Vec<PublicationAnswer>, StoreError> {
        let probe = requests.clone();
        let mut answers = self.read(move |conn| Box::pin(async move {
            let heads = publication_heads(conn, &probe, PublicationPhase::Probe).await?;
            let mut budget = crate::store::observe::docs::MAX_DOCS_BATCH_BYTES;
            Ok(probe.iter().zip(heads).map(|(request, head)| match head {
                None => Some(Err(StoreError::AgentNotFound.into())),
                Some(row) => match inline_publication(request, &row, &mut budget) {
                    Ok(answer) => answer.map(Ok),
                    Err(error) => Some(Err(error)),
                },
            }).collect::<Vec<_>>())
        })).await?;
        let mut slots = Vec::new();
        let pending: Vec<_> = requests.into_iter().enumerate().filter_map(|(i, request)| {
            if answers[i].is_some() { return None; }
            slots.push(i);
            Some(request)
        }).collect();
        if !pending.is_empty() {
            let fresh = self.read_snapshot(move |conn| Box::pin(read_publications(conn, pending))).await?;
            if fresh.len() != slots.len() { return Err(StoreError::InconsistentState); }
            for (index, answer) in slots.into_iter().zip(fresh) { answers[index] = Some(answer); }
        }
        answers.into_iter().map(|r| r.ok_or(StoreError::InconsistentState)).collect()
    }
}


fn decode_inline_context(
    raw: Option<&str>,
) -> Result<Option<Vec<ContextEntry>>, ObserveError> {
    let rows: Vec<(String, i64, Option<String>)> = raw.map(serde_json::from_str)
        .transpose().map_err(|_| StoreError::InconsistentState)?.unwrap_or_default();
    if rows.len() > PUBLICATION_CONTEXT_ROWS || rows.iter().any(|(_, _, message)| message.is_none()) {
        return Ok(None);
    }
    let mut summaries = Vec::new();
    let mut messages = Vec::new();
    for (key, seq, message) in rows {
        match ContextEntry::from_stored(key, seq, message.as_deref()) {
            Ok(Some(entry)) if str_field(&entry.message, "role") == Some("summary-info") => summaries.push(entry),
            Ok(Some(entry)) => messages.push(entry),
            Ok(None) => {}
            Err(_) => return Ok(None),
        }
    }
    summaries.extend(messages);
    Ok(Some(summaries))
}

fn inline_publication(
    request: &PublicationRead, row: &PgRow, budget: &mut usize,
) -> Result<Option<DocsBatch>, ObserveError> {
    let head = PublicationHead {
        rev: field(row, "rev")?, agent_rev: field(row, "agent_rev")?, inbox_rev: field(row, "inbox_rev")?,
        children_changed: field(row, "children_changed")?, inbox_count: i64::from(field::<bool>(row, "has_inbox")?),
        card_count: field(row, "n")?, card_bytes: field(row, "bytes")?,
        needs_archive_directory: !field::<bool>(row, "no_archives")?,
        pending: wait_head(row)?,
    };
    // A refused slot will be read in a fresh snapshot, so it must not consume
    // the remaining budget for an otherwise complete sibling on this pass.
    let mut remaining = *budget;
    let Some(page) = PublicationPage::prepare(request, head, &mut remaining, field(row, "tool_sources")?,
        || snapshot_head(&request.1, row))? else { return Ok(None); };
    let context = if page.estimate.is_some() {
        decode_inline_context(field(row, "context_entries")?)?
            .map(|entries| ContextSnapshot::new(page.coverage.to_rev, entries))
    } else { None };
    let Some(cards) = interval_cards(row, page.count)? else { return Ok(None); };
    let target = Target { product: request.0.clone(), session: request.1.clone(), agent: request.2.clone() };
    let entries = public_entries(&target, cards, page.coverage.to_rev)?;
    let answer = page.finish(entries, context)?;
    if answer.is_some() { *budget = remaining; }
    Ok(answer)
}

async fn read_publications(
    conn: &mut PgConnection, requests: Vec<PublicationRead>,
) -> Result<Vec<PublicationAnswer>, StoreError> {
    let heads = publication_heads(conn, &requests, PublicationPhase::Snapshot).await?;
    let mut answers = Vec::with_capacity(requests.len());
    for (request, head) in requests.into_iter().zip(heads) {
        answers.push(match head {
            None => Err(StoreError::AgentNotFound.into()),
            Some(row) => Box::pin(project_committed_docs(conn, request, row)).await,
        });
    }
    Ok(answers)
}

async fn project_committed_docs(
    conn: &mut PgConnection, request: PublicationRead, row: PgRow,
) -> PublicationAnswer {
    use crate::store::observe::docs::DocsScope;
    let PublicationRead(product, session, agent, from, min) = request;
    let target = &Target { product, session, agent };
    let window = PublicationWindow::new(from, min)?;
    let limit = MAX_TIMELINE_CHANGES as i64 + 1;
    let owner: String = field(&row, "product_id")?;
    let rev = field(&row, "rev")?;
    let agent_rev = field(&row, "agent_rev")?;
    let inbox_rev = field(&row, "inbox_rev")?;
    let run_id: Option<String> = field(&row, "run_id")?;
    let pending = wait_head(&row)?;
    let plan = window.plan(rev, agent_rev, inbox_rev, field(&row, "children_changed")?)?;
    let has_inbox = field::<bool>(&row, "has_inbox")?;
    let count = field(&row, "n")?;
    window.check_timeline_budget(count, field(&row, "bytes")?)?;
    let cards = match interval_cards(&row, count)? {
        Some(cards) => cards,
        None => {
            let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline
                WHERE session_id = $1 AND agent_id = $2 AND rev > $3 AND product_id = $5 ORDER BY rev LIMIT $4");
            let rows = query(&sql).bind(&target.session).bind(&target.agent).bind(window.from_rev).bind(limit).bind(&target.product)
                .fetch_all(&mut *conn).await.map_err(backend)?;
            if usize::try_from(count) != Ok(rows.len()) {
                return Err(StoreError::InconsistentState.into());
            }
            decode_cards(rows)?
        }
    };
    let entries = public_entries(target, cards, rev)?;
    let subagents = if plan.children {
        subagent_rows(conn, &owner, &target.session, &target.agent, rev,
            field(&row, "config")?, MAX_SUBAGENT_CHANGES as i64 + 1, DirectoryRows::ChangedAfter(window.from_rev)).await?.items
    } else { Vec::new() };
    if subagents.len() > MAX_SUBAGENT_CHANGES {
        return Err(ObserveError::ChangeLimitExceeded);
    }
    let agent = if plan.agent {
        let no_archives = field(&row, "no_archives")?;
        Some(snapshot_with_archive_check(conn, &target.session, row, no_archives).await?)
    } else { None };
    let inbox = if !plan.inbox {
        None
    } else if has_inbox {
        Some(inbox_snapshot(conn, target, inbox_rev).await?)
    } else {
        Some(InboxSnapshot { rev: inbox_rev, items: Vec::new() })
    };
    let waits = if !subagents.is_empty() || crate::store::observe::external_waits::changed(&entries) {
        Some(observation_waits(conn, target, rev, run_id.as_deref(), pending.plan()?).await?)
    } else {
        None
    };
    let scope = DocsScope::new(ObserveTarget { session_id: &target.session, agent_id: &target.agent }, &owner);
    Ok(DocsBatch::from_changes(scope, plan.coverage, agent, inbox, subagents, waits, entries)?)
}

async fn subagent_snapshot_with_config(
    conn: &mut PgConnection,
    product: &str,
    session: &str,
    agent: &str,
    watermark: ObservationWatermark,
    parent_config: Option<&str>,
) -> Result<(crate::store::observe::SubagentsSnapshot, Option<SubagentPageCursor>), ObserveError> {
    let rev = watermark.revision;
    let mut first_page = subagent_rows(conn, product, session, agent, rev, parent_config,
        crate::store::observe::DEFAULT_SUBAGENT_PAGE as i64 + 1, DirectoryRows::PageAfter("")).await?;
    let after = first_page.take_opening_cursor(agent, watermark);
    let active = subagent_rows(conn, product, session, agent, rev, parent_config, i64::MAX, DirectoryRows::ActiveAfter("")).await?;
    first_page.include_active(active);
    Ok((first_page, after))
}

use crate::store::observe::{DirectoryPlan, DirectoryProbe, DirectoryRows, docs::MAX_SUBAGENT_CHANGES};

const CHILD_FIELDS: &str = "a.agent_id, a.definition_name, a.parent_call_id, a.creation_state, a.status,
                a.run_id, a.last_title, a.last_outcome, a.started_at, a.finished_at, a.last_reason,
                a.blocks IS NOT NULL AS suspended, a.agent_rev, a.subagent_change_rev,
                a.dispatch_run::text AS dispatch_run, a.first_round_started_at, a.first_round_finished_at,
                a.answer_seq AS answer_seq,
                CASE WHEN a.creation_state = 'created' AND a.status = 'idle' AND a.last_outcome = 'completed'
                     THEN (SELECT ans.payload FROM view_timeline ans
                  WHERE ans.product_id = a.product_id AND ans.session_id = a.session_id
                    AND ans.agent_id = a.agent_id AND ans.entry_key = 'card:' || a.answer_seq::text
                    AND ans.kind = 'model.call.content' AND ans.run_id = a.run_id) END AS answer_card,
                a.agent_name AS agent_name";

pub(super) type DirectoryReads = ReadQueue<DirectoryRead, DirectoryAnswer>;

// Read at most two changed keys per subject, before loading the child payload.
// Only the single-key case with a complete parent interval can return a row.
async fn read_directories(
    conn: &mut PgConnection, requests: Vec<DirectoryRead>,
) -> Result<Vec<DirectoryAnswer>, StoreError> {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!(
        "SELECT r.slot, {CHILD_FIELDS}, m.config AS parent_config, m.blocks AS parent_blocks,
                m.rev AS parent_rev, m.agent_rev AS parent_agent_rev, m.inbox_rev AS parent_inbox_rev
         FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::bigint[])
              WITH ORDINALITY AS r(product, session, agent, floor_rev, min_rev, slot)
         JOIN products p ON p.id=r.product AND p.status='enabled'
         JOIN view_agent m ON m.product_id=p.id AND m.session_id=r.session AND m.agent_id=r.agent
              AND m.parent_agent_id IS NULL AND m.creation_state='created'
         JOIN LATERAL (
            SELECT min(changed.agent_id) AS agent_id FROM (
                SELECT c.agent_id FROM view_agent c
                WHERE c.product_id=m.product_id AND c.session_id=m.session_id
                  AND c.parent_agent_id=m.agent_id AND c.creation_state IN ('dispatched','created')
                  AND c.subagent_change_rev > r.floor_rev LIMIT 2
            ) AS changed HAVING count(*) = 1
         ) AS one ON true
         JOIN view_agent a ON a.product_id=m.product_id AND a.session_id=m.session_id
              AND a.parent_agent_id=m.agent_id AND a.agent_id=one.agent_id
         WHERE m.rev >= r.min_rev AND m.agent_rev BETWEEN 0 AND r.floor_rev
           AND m.inbox_rev BETWEEN 0 AND r.floor_rev
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id=m.product_id AND b.session_id=m.session_id)
           AND NOT EXISTS (SELECT 1 FROM view_timeline t WHERE t.product_id=m.product_id
               AND t.session_id=m.session_id AND t.agent_id=m.agent_id AND t.rev > r.floor_rev)
           AND NOT EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id=m.product_id AND c.session_id=m.session_id
               AND c.parent_agent_id=m.agent_id AND c.creation_state='created' AND c.blocks IS NOT NULL)
           AND coalesce(octet_length(m.config),0)::bigint + coalesce(octet_length(m.blocks),0)
             + coalesce(octet_length(a.parent_call_id),0) + coalesce(octet_length(a.last_title),0)
             + coalesce(octet_length(a.last_reason),0) + coalesce(octet_length(a.dispatch_run::text),0) <= $6"
    ));
    if requests.is_empty() || requests.len() > PublicationRead::GROUP_LIMIT {
        return Err(StoreError::InconsistentState);
    }
    let rows = query(&SQL)
        .bind(requests.iter().map(|DirectoryRead(r)| r.0.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|DirectoryRead(r)| r.1.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|DirectoryRead(r)| r.2.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|DirectoryRead(r)| r.3).collect::<Vec<_>>())
        .bind(requests.iter().map(|DirectoryRead(r)| r.4).collect::<Vec<_>>())
        .bind((crate::store::observe::docs::MAX_DOCS_BATCH_BYTES / requests.len()) as i64)
        .fetch_all(conn).await.map_err(backend)?;
    DirectoryRead::answers(&requests, rows, |row| field(row, "slot"), |request, row| {
        request.project(field(row, "parent_rev")?, field(row, "parent_agent_rev")?,
            field(row, "parent_inbox_rev")?, field(row, "parent_blocks")?, field(row, "parent_config")?,
            |agent, config, rev| decode_subagents(std::slice::from_ref(row), agent, config, rev))
    })
}

async fn subagent_rows(
    conn: &mut PgConnection,
    product: &str,
    session: &str,
    agent: &str,
    rev: i64,
    parent_config: Option<&str>,
    limit: i64,
    selection: DirectoryRows<'_>,
) -> Result<crate::store::observe::SubagentsSnapshot, ObserveError> {
    let parent_config = parent_config.map(raw_fields).transpose()?;
    let (filter, order) = match selection {
        DirectoryRows::PageAfter(_) | DirectoryRows::ActiveAfter(_) => ("a.agent_id COLLATE \"C\" > $4", "a.agent_id COLLATE \"C\""),
        DirectoryRows::ChangedAfter(_) => ("a.subagent_change_rev > $4", "a.subagent_change_rev, a.agent_id COLLATE \"C\""),
        DirectoryRows::ActiveThrough(_) => ("a.subagent_change_rev <= $4", "a.agent_id COLLATE \"C\""),
    };
    let active = if matches!(selection, DirectoryRows::ActiveAfter(_) | DirectoryRows::ActiveThrough(_)) {
        "AND a.parent_agent_id IS NOT NULL AND (a.creation_state = 'dispatched' OR a.status = 'running' OR a.last_outcome IS NULL)"
    } else {
        ""
    };
    let sql = format!(
        "SELECT {CHILD_FIELDS}
         FROM view_agent a
         WHERE a.session_id = $1 AND a.parent_agent_id = $2 AND a.product_id = $3
           AND a.creation_state IN ('dispatched', 'created')
           AND {filter} {active}
         ORDER BY {order} LIMIT $5",
    );
    let children = query(&sql)
    .bind(session)
    .bind(agent)
    .bind(product);
    let children = match selection {
        DirectoryRows::ChangedAfter(rev) | DirectoryRows::ActiveThrough(rev) => children.bind(rev),
        DirectoryRows::PageAfter(id) | DirectoryRows::ActiveAfter(id) => children.bind(id),
    };
    let rows = children.bind(limit)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    decode_subagents(&rows, agent, parent_config.as_ref(), rev)
}

fn decode_subagents(
    rows: &[PgRow], agent: &str, parent_config: Option<&crate::store::observe::RawFields<'_>>, rev: i64,
) -> Result<crate::store::observe::SubagentsSnapshot, ObserveError> {
    let mut children = Vec::with_capacity(rows.len());
    for row in rows {
        // The same state machine as the parent's own row: only an unregistered
        // dispatch reports `dispatched` (V-20).
        let status = match (
            field::<&str>(row, "creation_state")?,
            field::<&str>(row, "status")?,
        ) {
            ("dispatched", _) => AgentStatus::Dispatched,
            ("created", "idle") => AgentStatus::Idle,
            ("created", "running") => AgentStatus::Running,
            _ => return Err(StoreError::InconsistentState.into()),
        };
        let agent_id: String = field(row, "agent_id")?;
        let run_id: Option<String> = field(row, "run_id")?;
        let last_outcome: Option<String> = field(row, "last_outcome")?;
        // SA-04: the finished Run's answer is the masked card its pointer names.
        // A completed Run without a pointer answered nothing (every model call
        // carried tool calls): an empty preview, never a private value.
        let answer_seq: Option<i64> = field(row, "answer_seq")?;
        let answer_card: Option<&str> = field(row, "answer_card")?;
        let result_preview = match (completed_run_id(status, last_outcome.as_deref(), run_id.as_deref()), answer_seq, answer_card) {
            (Some(completed), Some(seq), Some(card)) => crate::store::observe::answer_card_preview(card, completed, seq)?,
            // An empty answer has a sequence but produces no content card.
            _ => String::new(),
        };
        children.push(crate::store::observe::SubagentRow {
            agent_id,
            definition_name: field(row, "definition_name")?,
            agent_name: field(row, "agent_name")?,
            label: None,
            parent_call_id: field(row, "parent_call_id")?,
            status,
            run_id,
            last_title: field::<Option<Vec<u8>>>(row, "last_title")?
                .map(utf8)
                .transpose()?
                .as_deref()
                .map(preview),
            last_outcome,
            started_at: field(row, "started_at")?,
            finished_at: field(row, "finished_at")?,
            dispatch_run: field::<Option<&str>>(row, "dispatch_run")?.map(serde_json::from_str)
                .transpose().map_err(|_| StoreError::InconsistentState)?,
            first_round_started_at: field(row, "first_round_started_at")?,
            first_round_finished_at: field(row, "first_round_finished_at")?,
            last_reason: field(row, "last_reason")?,
            result_preview,
            suspended: field(row, "suspended")?,
            agent_rev: field(row, "agent_rev")?,
            change_rev: field(row, "subagent_change_rev")?,
        });
    }
    Ok(crate::store::observe::SubagentsSnapshot::fold(
        agent,
        children,
        parent_config,
        rev,
    )?)
}

/// C-03 / R-06. The public documents a main agent's text-only final batch
/// changed, built only from what the commit already read and wrote: the cards
/// `project_cards` just stored and the agent row its extended `run.ended` read
/// carried after the batch was written. The result is the batch the authorized
/// reader would select for `(previous, version]`.
///
/// `None` means "the reader is the source", never a failed commit: any document
/// that needs a read of its own (a context estimate, the inbox, the pending
/// blocks, the subagent directory, a tool end's fact) or any shape this does
/// not rebuild exactly is left to `project_committed_docs`.
pub(super) fn direct_commit_docs(
    session: &str,
    agent: &str,
    previous: i64,
    version: i64,
    projected: &Projected,
    locked_config: Option<&str>,
) -> Option<std::sync::Arc<crate::store::observe::docs::DocsBatch>> {
    use crate::store::observe::docs::{CommitDocs, DocsScope};
    macro_rules! reject { ($reason:literal) => {{ let _ = $reason; return None; }} }
    let (row, config_source) = match projected.agent.as_ref() { Some(agent) => agent, None => { reject!("agent_missing") } };
    let owner: String = match field(row, "product_id") { Ok(value) => value, Err(_) => { reject!("owner_field") } };
    // The reader only finds an agent whose product is enabled.
    if !field::<bool>(row, "owner_enabled").unwrap_or(false) {
        reject!("owner_disabled");
    }
    // A non-empty subagent directory is versioned by the parent revision.
    // Keep it on the authorized reader path rather than publishing a partial
    // directory from this transaction.
    if field::<bool>(row, "has_children").unwrap_or(true) {
        reject!("children");
    }
    let (rev, agent_rev, inbox_rev): (i64, i64, i64) = match (
        field(row, "rev"), field(row, "agent_rev"), field(row, "inbox_rev"),
    ) {
        (Ok(rev), Ok(agent_rev), Ok(inbox_rev)) => (rev, agent_rev, inbox_rev),
        _ => { reject!("revision_fields") }
    };
    if rev != version || ![agent_rev, inbox_rev].into_iter().all(|doc_rev| (0..=rev).contains(&doc_rev)) {
        reject!("revision_range");
    }
    // The mailbox moved inside the interval: only the reader has its rows.
    if inbox_rev > previous {
        reject!("inbox_changed");
    }

    if field::<i64>(row, "context_archive_seq").ok()? != 0 {
        reject!("archive");
    }
    let scope = DocsScope::new(ObserveTarget { session_id: session, agent_id: agent }, &owner);
    let docs = CommitDocs::capture(scope, previous, version, projected.cards.len(), || {
        let target = Target { product: owner, session: session.to_owned(), agent: agent.to_owned() };
        projected.cards.iter().map(|card| {
            if card.rev != version { return None; }
            public_entry(&target, card.clone(), version).ok()
        }).collect()
    })?;

    // The completed Run the reader's `COMPLETED_ID` names is the Run this batch
    // ended: its card's end is the `last_completed` this batch wrote.
    let completed = projected.cards.iter().find(|card| card.kind == TimelineKind::Run)
        .and_then(|card| (card.payload.get("outcome").and_then(Value::as_str) == Some("completed"))
            .then(|| card.run_id.clone()).flatten())
        .or_else(|| field::<Option<String>>(row, "completed_id").ok().flatten());
    let document = if agent_rev > previous {
        let config = match config_source {
            DirectConfig::Returned => field::<Option<&str>>(row, "config").ok()?,
            DirectConfig::Locked => Some(locked_config?),
        };
        let summary = match summary_at(row, completed) { Ok(summary) => summary, Err(_) => { reject!("summary") } };
        let snapshot = match agent_document(row, summary, config) { Ok(snapshot) => snapshot, Err(_) => { reject!("agent_document") } };
        // The meter is an estimate of the context, which is read from `view_context`.
        if snapshot
            .context_projection_source(
                config,
                field::<i64>(row, "config_seq").ok()?,
                field::<bool>(row, "is_main").ok()?,
                session, agent,
            )
            .is_some()
        {
            reject!("context_estimate");
        }
        Some(snapshot)
    } else {
        None
    };
    docs.finish(document)
}

fn field<'r, T>(row: &'r PgRow, name: &str) -> Result<T, StoreError>
where
    T: sqlx_core::decode::Decode<'r, Postgres> + sqlx_core::types::Type<Postgres>,
{
    row.try_get(name).map_err(backend)
}

const DIRECTORY: &str = "FROM view_agent a JOIN view_agent main ON main.session_id = a.session_id
    AND main.parent_agent_id IS NULL AND main.creation_state = 'created' AND main.product_id = $2
    AND a.product_id = main.product_id AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)";

const PENDING_CHILDREN: &str = "EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id=a.product_id
    AND c.session_id=a.session_id AND c.parent_agent_id=a.agent_id
    AND c.creation_state='created' AND c.blocks IS NOT NULL)";
macro_rules! agent_details {
    ($config:literal) => { concat!("a.product_id, a.agent_id, a.creation_state, a.status, a.rev, a.agent_rev, a.inbox_rev,
    a.run_id, a.last_title, a.last_outcome, a.started_at, a.finished_at, a.last_completed, a.metadata,
    a.step, a.open_tools, a.config_request_id, ", $config, "a.timeline_reset_rev, a.context_used, a.model_metrics,
    a.blocks IS NOT NULL AS suspended, a.tool_sources, a.config_seq, a.context_archive_seq,
    a.parent_agent_id IS NULL AS is_main, a.folded_through,
    a.inherited_subagents, greatest(a.started_at, a.last_input_at) AS last_activity_at
") };
}
const AGENT_DETAILS: &str = agent_details!("a.config, ");
const AGENT_DETAILS_WITHOUT_CONFIG: &str = agent_details!("");
const COMPLETED_ID: &str =
    "(SELECT t.entry_key FROM view_timeline t WHERE t.session_id = a.session_id
    AND t.agent_id = a.agent_id AND t.product_id = a.product_id AND t.kind = 'run' AND t.completed AND t.ended_at = a.last_completed
    ORDER BY t.last_seq DESC LIMIT 1) AS completed_id";

async fn watermark(
    conn: &mut PgConnection,
    product: &str,
    target: &Target,
) -> Result<i64, ObserveError> {
    let sql = format!(
        "SELECT a.rev {DIRECTORY} WHERE a.session_id = $1 AND a.agent_id = $3 AND a.creation_state = 'created'"
    );
    let (rev,): (i64,) = query_as(&sql)
        .bind(&target.session)
        .bind(product)
        .bind(&target.agent)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    if rev < 0 {
        return Err(StoreError::InconsistentState.into());
    }
    Ok(rev)
}

async fn authorized_agent_row(
    conn: &mut PgConnection,
    principal: &Principal,
    target: &Target,
    directory_after: Option<i64>,
    attach: bool,
) -> Result<PgRow, ObserveError> {
    let sql = format!(
        "WITH authorized_product AS (
             SELECT EXISTS (
                 SELECT 1 FROM products
                 WHERE id = $2 AND status = 'enabled'
                   AND product_auth_version = $4
                   AND product_key_version = $5
                   AND ($6::double precision IS NULL
                        OR EXTRACT(EPOCH FROM clock_timestamp()) < $6)
             ) AS authorized
         )
         SELECT authorized_product.authorized,
                a.agent_id IS NOT NULL AS target_exists,
                {AGENT_DETAILS}, {COMPLETED_ID}, main.agent_id AS main_agent_id,
                main.metadata AS session_metadata,
                EXISTS (SELECT 1 FROM inbox i WHERE i.product_id=a.product_id
                    AND i.session_id=a.session_id AND i.agent_id=a.agent_id) AS has_inbox,
                EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id=a.product_id
                    AND c.session_id=a.session_id AND c.parent_agent_id=a.agent_id
                    AND c.creation_state IN ('dispatched','created')
                    AND ($7::bigint IS NULL OR c.subagent_change_rev > $7)) AS directory_rows,
                $8::boolean AND EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id=a.product_id
                    AND c.session_id=a.session_id AND c.parent_agent_id=a.agent_id
                    AND c.subagent_change_rev <= $7
                    AND (c.creation_state='dispatched' OR c.status='running' OR c.last_outcome IS NULL)) AS active_at_floor,
                {PENDING_CHILDREN} AS pending_children,
                CASE WHEN octet_length(a.blocks) <= {INLINE_BLOCK_BYTES} THEN a.blocks END AS inline_blocks,
                a.context_archive_seq = 0 AND NOT EXISTS (SELECT 1 FROM view_timeline t
                    WHERE t.product_id=a.product_id AND t.session_id=a.session_id
                      AND t.kind='context.compaction') AS no_archives
         FROM authorized_product
         LEFT JOIN view_agent main ON authorized_product.authorized
            AND main.session_id = $1
            AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
            AND main.product_id = $2
         LEFT JOIN view_agent a ON main.agent_id IS NOT NULL
            AND a.session_id = main.session_id AND a.agent_id = $3
            AND a.creation_state = 'created' AND a.product_id = $2
            AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
            AND NOT EXISTS (
                SELECT 1 FROM archive_block
                WHERE session_id = $1 AND product_id = $2
            )",
    );
    let row = query(&sql)
        .bind(&target.session).bind(&target.product).bind(&target.agent)
        .bind(principal.auth_version).bind(principal.key_version).bind(principal.expiry)
        .bind(directory_after).bind(attach)
        .fetch_one(conn).await.map_err(backend)?;
    if !field::<bool>(&row, "authorized")? {
        return Err(StoreError::UnverifiedProduct.into());
    }
    if !field::<bool>(&row, "target_exists")? {
        return Err(StoreError::AgentNotFound.into());
    }
    Ok(row)
}

async fn agent_row(
    conn: &mut PgConnection,
    product: &str,
    target: &Target,
) -> Result<PgRow, ObserveError> {
    let sql = format!(
        "SELECT {AGENT_DETAILS}, {COMPLETED_ID}, main.agent_id AS main_agent_id,
                main.metadata AS session_metadata {DIRECTORY}
        WHERE a.session_id = $1 AND a.agent_id = $3 AND a.creation_state = 'created'"
    );
    Ok(query(&sql)
        .bind(&target.session)
        .bind(product)
        .bind(&target.agent)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?)
}

fn summary(row: &PgRow) -> Result<AgentSummary, ObserveError> {
    summary_at(row, field::<Option<String>>(row, "completed_id")?)
}

/// `completed_id` is the Run card the reader's `COMPLETED_ID` selects: the
/// completed Run whose end is the agent's `last_completed`. A caller that holds
/// that Run already may name it instead of selecting it again.
fn summary_at(row: &PgRow, completed_id: Option<String>) -> Result<AgentSummary, ObserveError> {
    let status = match (
        field::<&str>(row, "creation_state")?,
        field::<&str>(row, "status")?,
    ) {
        ("dispatched", _) => AgentStatus::Dispatched,
        ("created", "idle") => AgentStatus::Idle,
        ("created", "running") => AgentStatus::Running,
        _ => return Err(StoreError::InconsistentState.into()),
    };
    let meta = field::<Option<&str>>(row, "metadata")?
        .map(decode_public_metadata)
        .transpose()?
        .flatten();
    let last_completed = if let Some(ended_at) = field::<Option<f64>>(row, "last_completed")? {
        let run_id = completed_id.ok_or(StoreError::InconsistentState)?;
        Some(CompletedRun {
            run_id,
            outcome: "completed".into(),
            ended_at,
        })
    } else {
        None
    };
    let rev = field::<i64>(row, "agent_rev")?;
    if !(0..=field::<i64>(row, "rev")?).contains(&rev) {
        return Err(StoreError::InconsistentState.into());
    }
    Ok(AgentSummary {
        rev,
        status,
        run_id: field(row, "run_id")?,
        suspended: field(row, "suspended")?,
        last_title: field::<Option<Vec<u8>>>(row, "last_title")?
            .map(utf8)
            .transpose()?
            .as_deref()
            .map(preview),
        last_outcome: field(row, "last_outcome")?,
        started_at: field(row, "started_at")?,
        finished_at: field(row, "finished_at")?,
        last_completed,
        metadata: meta,
    })
}

fn utf8(bytes: Vec<u8>) -> Result<String, StoreError> {
    String::from_utf8(bytes).map_err(|_| StoreError::InconsistentState)
}

/// The public agent document from one `AGENT_DETAILS` row, without the context
/// estimate. Pure: it issues no statement, so a commit can build the same
/// document from the row it already holds.
fn agent_document(
    row: &PgRow,
    summary: AgentSummary,
    effective_config: Option<&str>,
) -> Result<AgentSnapshot, ObserveError> {
    let config = effective_config
        .map(raw_fields)
        .transpose()?
        .unwrap_or_default();
    let config_section = |key, keys: &[&str]| {
        config
            .get(key)
            .and_then(|value| raw_fields(value.get()).ok())
            .map(|fields| selected_fields(&fields, keys))
    };
    let catalog = crate::store::observe::catalog_observation_config(&config)?;
    let model = match catalog.as_ref() {
        Some(config) => config.get("model").and_then(Value::as_object).and_then(model_summary),
        None => config_section("model", &["id", "name", "provider", "thinking_level"]).and_then(|model| {
            model_summary(&model)
        }),
    };
    let permission = config_section("permission", &["preset", "name", "presence", "attitude"])
        .and_then(|p| {
            Some(PermissionSummary {
                preset: str_field(&p, "preset").map(preview),
                name: str_field(&p, "name").map(preview),
                presence: preview(str_field(&p, "presence")?),
                attitude: preview(str_field(&p, "attitude")?),
            })
        });
    let used = field::<Option<i64>>(row, "context_used")?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| StoreError::InconsistentState)?;
    let context_usage = ContextUsageSummary::from_config(&config, catalog.as_ref(), used);
    let mut dispatched = Vec::new();
    if let Some(open_tools) = field::<Option<&str>>(row, "open_tools")? {
        let tools: Vec<Value> =
            serde_json::from_str(open_tools).map_err(|_| StoreError::InconsistentState)?;
        for tool in tools {
            if let Some(seq) = tool.get("dispatched").and_then(Value::as_u64)
                && tool.get("ended").is_some_and(Value::is_null)
            {
                let call = tool
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or(StoreError::InconsistentState)?;
                dispatched.push((seq, call.to_owned()));
            }
        }
    }
    dispatched.sort_unstable_by_key(|(seq, _)| *seq);
    Ok(AgentSnapshot {
        model_metrics: crate::store::model_metrics::ModelMetrics::read(field(row, "model_metrics")?)?,
        agent_id: field(row, "agent_id")?,
        last_activity_at: field(row, "last_activity_at")?,
        summary,
        step: field(row, "step")?,
        tool_call_ids: dispatched.into_iter().map(|(_, id)| id).collect(),
        tool_sources: crate::store::tool_sources::ToolSourceSummaries::decode(field(row, "tool_sources")?)?.into_list(),
        inherited_subagents: InheritedSubagent::decode(field(row, "inherited_subagents")?)?,
        config_request_id: field(row, "config_request_id")?,
        model,
        permission,
        workspace: crate::store::observe::WorkspaceSummary::from_config(&config),
        context_usage,
    })
}

fn snapshot_head(
    session: &str, row: &PgRow,
) -> Result<(AgentSnapshot, Option<crate::store::observe::ContextWireInput>), ObserveError> {
    let summary = summary(row)?;
    let config = field::<Option<&str>>(row, "config")?;
    let agent = agent_document(row, summary, config)?;
    let wire = if agent.context_usage.is_some() {
        crate::store::observe::ContextWireInput::from_effective_config(
            config, field(row, "config_seq")?, field(row, "is_main")?, field(row, "context_used")?,
            session, &agent.agent_id,
        ).ok().flatten()
    } else { None };
    Ok((agent, wire))
}

async fn snapshot(conn: &mut PgConnection, session: &str, row: PgRow) -> Result<AgentSnapshot, ObserveError> {
    snapshot_with_archive_check(conn, session, row, false).await
}

async fn snapshot_with_archive_check(
    conn: &mut PgConnection, session: &str, row: PgRow, no_archives: bool,
) -> Result<AgentSnapshot, ObserveError> {
    let (mut agent, wire) = snapshot_head(session, &row)?;
    if let Some(mut wire) = wire {
        let target = Target { product: field(&row, "product_id")?, session: session.to_owned(), agent: agent.agent_id.clone() };
        let run_id = (agent.summary.status == AgentStatus::Running)
            .then_some(agent.summary.run_id.as_deref()).flatten();
        if !no_archives {
            wire.compaction_archives = super::compaction::compaction_archives(
                conn, &target.product, session, &agent.agent_id, run_id,
                crate::store::compaction::archive_limit(wire.prompt_config()),
            ).await?;
        }
        if let Some(usage) = agent.context_usage.as_mut() {
            usage.used = wire.usage_baseline();
        }
        if wire.usage_baseline().is_some() || agent.context_usage.is_none() {
            return Ok(agent);
        }
        if wire.bind_resolved_tools(field(&row, "tool_sources")?).is_some() {
            let inline = row.try_get::<Option<&str>, _>("context_entries").ok().flatten();
            if let Some(entries) = decode_inline_context(inline)? {
                let mut context = ContextSnapshot::new(field(&row, "rev")?, entries);
                context.wire = Some(wire);
                agent.context_usage.as_mut().expect("projection requires usage").projection = Some(Box::new(context));
            } else if let Ok(Some(mut context)) = bounded_context(conn, &target, field(&row, "rev")?).await {
                context.wire = Some(wire);
                agent.context_usage.as_mut().expect("projection requires usage").projection = Some(Box::new(context));
            }
        }
    }
    Ok(agent)
}


const INBOX_ROWS: i64 = 512;
const INBOX_RAW_BYTES: i64 = 2 * 1024 * 1024;

async fn inbox_snapshot(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
) -> Result<InboxSnapshot, ObserveError> {
    let (count, bytes): (i64, i64) = query_as(
        "SELECT count(*), COALESCE(sum(bytes), 0)::bigint FROM (
                SELECT octet_length(kind)::bigint + octet_length(title) + octet_length(body)
                    + octet_length(request_id) + COALESCE(octet_length(metadata), 0)
                    + COALESCE(octet_length(origin), 0) AS bytes
                FROM inbox WHERE session_id = $1 AND agent_id = $2 AND product_id = $4 LIMIT $3
            ) bounded",
    )
    .bind(&target.session)
    .bind(&target.agent)
    .bind(INBOX_ROWS + 1)
    .bind(&target.product)
    .fetch_one(&mut *conn)
    .await
    .map_err(backend)?;
    if count > INBOX_ROWS || bytes > INBOX_RAW_BYTES {
        return Err(ObserveError::FrameTooLarge);
    }
    let rows = query("SELECT i.arrival, r.received_at, i.kind, i.title, i.body, i.request_id, i.metadata, i.attachments,
               i.origin, COALESCE(i.requested_wake, i.wake) AS requested_wake, i.compaction_intent,
               i.input_format::bigint AS input_format
        FROM inbox i LEFT JOIN inbox_receipt r USING (arrival) WHERE i.session_id = $1 AND i.agent_id = $2
          AND i.product_id = $4 AND i.kind <> 'system_notice' ORDER BY i.arrival LIMIT $3")
        .bind(&target.session).bind(&target.agent).bind(count).bind(&target.product).fetch_all(conn).await.map_err(backend)?;
    let items = rows
        .iter()
        .map(|row| {
            let kind: String = field(row, "kind")?;
            let origin = if let Some(raw) = field::<Option<&str>>(row, "origin")? {
                let category = crate::store::InternalInboxKind::from_stored(&kind)?;
                let (_, origin) = super::delivery_intake::decode_origin(category, field(row, "requested_wake")?, raw)?;
                Some(origin)
            } else {
                None
            };
            let compaction_intent = field(row, "compaction_intent")?;
            let compact = crate::store::admission::is_pending_compaction(field(row, "input_format")?, compaction_intent);
            let public_title = inbox_title_preview(&kind, &utf8(field(row, "title")?)?);
            let public_content = inbox_content_preview(&utf8(field(row, "body")?)?, &kind, compact);
            Ok(InboxItem {
                arrival: field(row, "arrival")?,
                received_at: field(row, "received_at")?,
                kind: if compact { "compact".into() } else { kind },
                title: public_title,
                content: public_content,
                request_id: field(row, "request_id")?,
                compaction_intent,
                origin,
                metadata: field::<Option<&str>>(row, "metadata")?
                    .map(decode_public_metadata)
                    .transpose()?
                    .flatten(),
                attachments: crate::store::admission::images::decode_images(field(row, "attachments")?)?,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(InboxSnapshot { rev, items })
}

const CARD_FIELDS: &str = "seq, idx, entry_key, last_seq, rev, run_id, step, kind, payload";

#[derive(Clone)]
struct Card {
    coordinate: TimelineCoordinate,
    key: String,
    last_seq: i64,
    rev: i64,
    run_id: Option<String>,
    step: Option<i64>,
    kind: TimelineKind,
    payload: serde_json::Map<String, Value>,
}

fn card_from_write(write: &crate::store::observe::projection::CardWrite) -> Result<Card, StoreError> {
    Ok(Card {
        coordinate: TimelineCoordinate { seq: write.seq, idx: write.idx },
        key: write.entry_key.clone(),
        last_seq: write.last_seq,
        rev: write.rev,
        run_id: write.run_id.clone(),
        step: write.step,
        kind: write.kind,
        payload: decode_timeline_card(write.kind, write.run_id.as_deref(), &write.entry_key, &write.payload)?,
    })
}

// Same order as CARD_FIELDS. Payloads stay text all the way to Store's
// decoder: PostgreSQL JSON conversion must not rewrite escaped zeroes or numbers.
type CardFields<S> = (i64, i64, String, i64, i64, Option<String>, Option<i64>, S, S);

fn interval_cards(row: &PgRow, count: i64) -> Result<Option<Vec<Card>>, ObserveError> {
    if count == 0 { return Ok(Some(Vec::new())); }
    let Some(records) = field::<Option<Vec<CardFields<String>>>>(row, "interval_cards")? else {
        return Ok(None);
    };
    if usize::try_from(count) != Ok(records.len()) {
        return Err(StoreError::InconsistentState.into());
    }
    records.into_iter().map(decode_card).collect::<Result<_, _>>().map(Some)
}

fn decode_cards(rows: Vec<PgRow>) -> Result<Vec<Card>, ObserveError> {
    rows.iter().map(|row| decode_card((
        field(row, "seq")?, field(row, "idx")?, field(row, "entry_key")?, field(row, "last_seq")?,
        field(row, "rev")?, field(row, "run_id")?, field(row, "step")?,
        field::<&str>(row, "kind")?, field::<&str>(row, "payload")?,
    ))).collect()
}

fn decode_card(fields: CardFields<impl AsRef<str>>) -> Result<Card, ObserveError> {
    let (seq, idx, key, last_seq, rev, run_id, step, kind, raw) = fields;
    let kind = TimelineKind::parse(kind.as_ref())?;
    let payload = decode_timeline_card(kind, run_id.as_deref(), &key, raw.as_ref())?;
    Ok(Card { coordinate: TimelineCoordinate { seq, idx }, key, last_seq, rev, run_id, step, kind, payload })
}

async fn timeline_page(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
    runs: usize,
    input_before: Option<Option<TimelineCoordinate>>,
    expanded: usize,
) -> Result<Timeline, ObserveError> {
    let before = input_before.flatten();
    let cursor = if before.is_some() {
        "AND (seq, idx) < ($5, $6)"
    } else {
        ""
    };
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2
        AND kind = 'run' AND product_id = $4 {cursor} ORDER BY seq DESC, idx DESC LIMIT $3"
    );
    let mut statement = query(&sql)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(runs as i64 + 1)
        .bind(&target.product);
    if let Some(before) = before {
        statement = statement.bind(before.seq).bind(before.idx);
    }
    let mut cards = decode_cards(statement.fetch_all(&mut *conn).await.map_err(backend)?)?;
    let has_more = cards.len() > runs;
    cards.truncate(runs);
    cards.reverse();
    let next = has_more.then(|| cards[0].coordinate);
    let mut full = Vec::new();
    let mut collapsed = Vec::new();
    let mut trigger_sequences = Vec::new();
    let mut legacy_requests = Vec::new();
    for (position, card) in cards.iter().enumerate() {
        if position >= cards.len().saturating_sub(expanded)
            || card.payload.get("outcome").is_none_or(Value::is_null)
        {
            full.push(card.key.as_str());
        } else {
            collapsed.push(card.key.as_str());
            trigger_sequences.push(card.payload.get("trigger_input_seq").and_then(Value::as_i64));
            legacy_requests.push(
                card.payload
                    .get("trigger")
                    .and_then(|trigger| trigger.get("request_id"))
                    .and_then(Value::as_str),
            );
        }
    }
    let mut process = run_items(conn, target, &full).await?;
    process.extend(collapsed_items(conn, target, collapsed, trigger_sequences, legacy_requests).await?);
    let mut by_run: BTreeMap<String, Vec<TimelineEntry>> = BTreeMap::new();
    for item in public_entries(target, process, rev)? {
        let run = item.run_id.clone().ok_or(StoreError::InconsistentState)?;
        by_run.entry(run).or_default().push(item);
    }
    let mut groups = Vec::with_capacity(cards.len() + 1);
    if !cards.is_empty() || input_before.is_none() {
        let loose = loose_items(conn, target, next, before).await?;
        if !loose.is_empty() {
            groups.push(TimelineGroup {
                run: None,
                items: public_entries(target, loose, rev)?,
            });
        }
    }
    for card in cards {
        let items = by_run.remove(&card.key).unwrap_or_default();
        groups.push(TimelineGroup {
            run: Some(public_entry(target, card, rev)?),
            items,
        });
    }
    groups.sort_by_key(|group| {
        group
            .run
            .as_ref()
            .unwrap_or_else(|| &group.items[0])
            .coordinate
    });
    Ok(Timeline::Page {
        rev,
        runs: groups,
        before: next,
        expanded,
        agent: None,
    })
}

async fn timeline_run(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
    run_id: &str,
) -> Result<Timeline, ObserveError> {
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2 AND entry_key = $3 AND kind = 'run' AND product_id = $4"
    );
    let rows = query(&sql)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(run_id)
        .bind(&target.product)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    let card = decode_cards(rows)?.pop().ok_or(ObserveError::RunNotFound)?;
    let run = public_entry(target, card, rev)?;
    let rows = run_items(conn, target, &[run_id]).await?;
    Ok(Timeline::Run {
        rev,
        run,
        items: public_entries(target, rows, rev)?,
    })
}

async fn run_items(
    conn: &mut PgConnection,
    target: &Target,
    runs: &[&str],
) -> Result<Vec<Card>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2
        AND run_id = ANY($3) AND kind <> 'run' AND product_id = $4 ORDER BY seq, idx"
    );
    decode_cards(
        query(&sql)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(runs)
            .bind(&target.product)
            .fetch_all(conn)
            .await
            .map_err(backend)?,
    )
}

// Old Run cards lack the coordinate. Their opening input is the earliest matching card.
// New cards use the stored coordinate, which is independent of the product request number.
async fn collapsed_items(
    conn: &mut PgConnection,
    target: &Target,
    runs: Vec<&str>,
    trigger_sequences: Vec<Option<i64>>,
    legacy_requests: Vec<Option<&str>>,
) -> Result<Vec<Card>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("WITH selected AS (SELECT * FROM unnest($3::text[], $4::bigint[], $6::text[]) AS input(run, trigger_seq, request)),
       coordinates AS (
           SELECT item.seq, item.idx FROM selected s JOIN view_timeline item ON item.session_id = $1 AND item.agent_id = $2 AND item.product_id = $5
              AND item.run_id = s.run AND item.idx = 0 AND item.kind IN ('input.received', 'inbox.message')
              AND item.seq = COALESCE(s.trigger_seq, (
                  SELECT old.seq FROM view_timeline old
                  WHERE old.session_id = $1 AND old.agent_id = $2 AND old.product_id = $5
                    AND old.run_id = s.run AND old.request_id = s.request
                    AND old.kind IN ('input.received', 'inbox.message') ORDER BY old.seq, old.idx LIMIT 1
              ))
           UNION
           SELECT item.seq, item.idx FROM selected s CROSS JOIN LATERAL (
               SELECT t.seq,t.idx FROM view_timeline t WHERE t.session_id = $1 AND t.agent_id = $2 AND t.product_id = $5
                   AND t.run_id = s.run AND t.kind <> 'run' AND t.kind = 'tools.resolved' OFFSET 0
           ) item
           UNION
           SELECT tail.seq, tail.idx FROM selected s JOIN LATERAL (
               SELECT t.seq,t.idx,t.kind FROM view_timeline t WHERE t.session_id = $1 AND t.agent_id = $2 AND t.product_id = $5
                   AND t.run_id = s.run AND t.kind <> 'run' ORDER BY t.seq DESC,t.idx DESC LIMIT 1
           ) tail ON tail.kind = 'model.call.content'
       ) SELECT {CARD_FIELDS} FROM coordinates JOIN view_timeline USING (seq, idx)
         WHERE session_id = $1 AND agent_id = $2 AND product_id = $5 ORDER BY seq,idx");
    decode_cards(
        query(&sql)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(runs)
            .bind(trigger_sequences)
            .bind(&target.product)
            .bind(legacy_requests)
            .fetch_all(conn)
            .await
            .map_err(backend)?,
    )
}

async fn loose_items(
    conn: &mut PgConnection,
    target: &Target,
    start: Option<TimelineCoordinate>,
    end: Option<TimelineCoordinate>,
) -> Result<Vec<Card>, ObserveError> {
    let start = start.unwrap_or(TimelineCoordinate { seq: 0, idx: 0 });
    let upper = if end.is_some() {
        "AND (seq,idx) < ($6,$7)"
    } else {
        ""
    };
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id = $1 AND agent_id = $2
        AND run_id IS NULL AND kind <> 'run' AND (seq,idx) >= ($3,$4) AND product_id = $5 {upper} ORDER BY seq,idx"
    );
    let mut statement = query(&sql)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(start.seq)
        .bind(start.idx)
        .bind(&target.product);
    if let Some(end) = end {
        statement = statement.bind(end.seq).bind(end.idx);
    }
    decode_cards(statement.fetch_all(conn).await.map_err(backend)?)
}

fn wait_head(row: &PgRow) -> Result<WaitHead, StoreError> {
    Ok(WaitHead {
        suspended: field(row, "suspended")?,
        blocks: field(row, "inline_blocks")?,
        pending_children: field(row, "pending_children")?,
    })
}

async fn observation_waits(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
    run_id: Option<&str>,
    reads: WaitReads,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    let mut waits = external_waits(conn, target, rev, run_id, reads.agent).await?;
    if !reads.children {
        return Ok(waits);
    }
    let children: Vec<(String, Option<String>)> = query_as(
        "SELECT agent_id, run_id FROM view_agent
         WHERE product_id=$1 AND session_id=$2 AND parent_agent_id=$3
           AND parent_agent_id IS NOT NULL AND creation_state='created' AND blocks IS NOT NULL ORDER BY agent_id COLLATE \"C\"",
    ).bind(&target.product).bind(&target.session).bind(&target.agent)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    for (agent, run_id) in children {
        let child = Target { product: target.product.clone(), session: target.session.clone(), agent };
        waits.add(external_waits(conn, &child, rev, run_id.as_deref(), PendingRead::Fetch).await?);
    }
    Ok(waits)
}

async fn external_waits(
    conn: &mut PgConnection, target: &Target, rev: i64, run_id: Option<&str>, source: PendingRead,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    use crate::store::observe::external_waits::{ExternalWaits, external_keys};
    let blocks = match source {
        PendingRead::Empty => return Ok(ExternalWaits::new(rev)),
        PendingRead::Inline(blocks) => blocks,
        PendingRead::Fetch => super::blocking::read_pending(conn, super::run::Target {
            session_id: &target.session, agent_id: &target.agent,
        }, &target.product).await?,
    };
    let mut found = Vec::new();
    for key in external_keys(&blocks) {
        let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline WHERE session_id=$1 AND agent_id=$2 AND entry_key=$3 AND product_id=$4");
        let rows = query(&sql).bind(&target.session).bind(&target.agent).bind(key).bind(&target.product)
            .fetch_all(&mut *conn).await.map_err(backend)?;
        found.extend(decode_cards(rows)?.into_iter().map(|card| (card.last_seq, card.run_id, card.payload)));
    }
    Ok(ExternalWaits::from_cards(rev, &target.agent, run_id, blocks, found)?)
}

fn public_entries(
    target: &Target,
    cards: Vec<Card>,
    rev: i64,
) -> Result<Vec<TimelineEntry>, ObserveError> {
    cards.into_iter().map(|card| public_entry(target, card, rev)).collect()
}

fn public_entry(
    target: &Target,
    mut card: Card,
    rev: i64,
) -> Result<TimelineEntry, ObserveError> {
    if card.rev < 0
        || card.rev > rev
        || (card.kind == TimelineKind::Run && card.run_id.as_deref() != Some(&card.key))
    {
        return Err(StoreError::InconsistentState.into());
    }
    let replaces = card
        .payload
        .remove("replaces")
        .map(|value| serde_json::from_value(value).map_err(|_| StoreError::InconsistentState))
        .transpose()?
        .unwrap_or_default();
    validate_tool_card(card.kind, card.run_id.as_deref(), &card.key, card.last_seq, &mut card.payload)?;
    Ok(TimelineEntry {
        agent_id: target.agent.clone(),
        coordinate: card.coordinate,
        entry_key: card.key,
        last_seq: card.last_seq,
        rev: card.rev,
        run_id: card.run_id,
        step: card.step,
        kind: card.kind,
        replaces,
        payload: timeline_fields(card.kind, &card.payload),
    })
}

async fn journal_page(
    conn: &mut PgConnection,
    target: &Target,
    limit: usize,
    before: Option<i64>,
) -> Result<JournalPage, ObserveError> {
    use crate::store::observe::{
        MAX_DEBUG_JOURNAL_PAGE_BYTES, MAX_DEBUG_JOURNAL_ROW_BYTES, expanded_journal_fields, oversized_journal_fields,
    };

    // The read budget is enforced in SQL so neither the transport nor this process carries
    // more than the page allows for fact bodies:
    //  * `candidate` selects at most `limit + 1` rows by `seq DESC`. For each it computes the
    //    bytes its committed body would add to the page; a body over the row budget
    //    contributes 0 and is returned as the `too_large` placeholder, not as its bytes.
    //  * `running_bytes` accumulates that contribution from the top of the page (window, not
    //    GROUP BY, so every row keeps its own value). `over_page` is set on the first row that
    //    would push the page past the byte budget and on every row after it; the reader stops
    //    there and continues from the previous row, so that row opens the next page unchanged.
    //  * Only the outer SELECT touches `content`, and only for rows inside both budgets.
    //    PostgreSQL stores `text` as UTF-8, so `octet_length` is the wire and memory size.
    let cursor = if before.is_some() { "AND seq < $7" } else { "" };
    let sql = format!(
        "WITH candidate AS (
            SELECT seq, type, run_id, step, source_key, occurred_at, format_version, content_digest,
                   octet_length(content) AS body_bytes
            FROM journal WHERE session_id = $1 AND agent_id = $2 AND product_id = $6 {cursor}
            ORDER BY seq DESC LIMIT $3
        ), budgeted AS (
            SELECT *, SUM(CASE WHEN body_bytes <= $4::bigint THEN body_bytes ELSE 0 END)
                       OVER (ORDER BY seq DESC ROWS UNBOUNDED PRECEDING) AS running_bytes
            FROM candidate
        )
        SELECT b.seq, b.type, b.run_id, b.step, b.source_key, b.occurred_at,
               b.format_version, b.content_digest, j.content, b.running_bytes > $5::bigint AS over_page
        FROM budgeted b LEFT JOIN journal j
          ON j.session_id = $1 AND j.agent_id = $2 AND j.seq = b.seq AND j.product_id = $6
         AND b.running_bytes <= $5::bigint AND b.body_bytes <= $4::bigint
        ORDER BY b.seq DESC"
    );
    let mut statement = query(&sql)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(limit as i64 + 1)
        .bind(MAX_DEBUG_JOURNAL_ROW_BYTES as i64)
        .bind(MAX_DEBUG_JOURNAL_PAGE_BYTES as i64)
        .bind(&target.product);
    if let Some(before) = before {
        statement = statement.bind(before);
    }
    let rows = statement.fetch_all(&mut *conn).await.map_err(backend)?;
    let mut body_bytes = 0;
    let mut items = Vec::with_capacity(rows.len().min(limit));
    for row in &rows {
        // The row limit and the byte budget both end the page before this row. The cursor is
        // the last returned row, so this row opens the next page unchanged. SQL guarantees a
        // budgeted row can never be the first of a page (its own bytes are within the budget),
        // hence `last()` is Some here; `limit` is positive by `JournalWindow::bounded`.
        if items.len() == limit || field::<bool>(row, "over_page")? {
            let next_before_seq = items.last().map(|row: &JournalRow| row.seq);
            return Ok(JournalPage { items, next_before_seq });
        }
        let kind = field::<&str>(row, "type")?;
        let (row_bytes, (kind, payload)) = match field::<Option<&str>>(row, "content")? {
            Some(raw) => {
                let verified = checked_fields(
                    raw,
                    field(row, "content_digest")?,
                    field(row, "format_version")?,
                )?;
                let source = journal_source(kind, &verified);
                if kind == "tools.resolved" {
                    let expanded = super::run::expand_tool_sources(conn, super::run::Target {
                        session_id: &target.session, agent_id: &target.agent,
                    }, &target.product, super::run::unsigned(field(row, "seq")?)?, Value::Object(source)).await?;
                    expanded_journal_fields(kind, expanded)?
                } else {
                    (raw.len(), journal_fields(kind, source)?)
                }
            }
            // NULL with `over_page` false is an oversized body withheld by SQL. Its type is kept.
            None => (0, oversized_journal_fields(kind)?),
        };
        if body_bytes + row_bytes > MAX_DEBUG_JOURNAL_PAGE_BYTES {
            let next_before_seq = items.last().map(|row: &JournalRow| row.seq);
            return Ok(JournalPage { items, next_before_seq });
        }
        body_bytes += row_bytes;
        items.push(JournalRow {
            seq: field(row, "seq")?,
            kind,
            run_id: field(row, "run_id")?,
            step: field(row, "step")?,
            source_key: field(row, "source_key")?,
            occurred_at: field(row, "occurred_at")?,
            payload,
        });
    }
    Ok(JournalPage { items, next_before_seq: None })
}

async fn context_source_cards(
    conn: &mut PgConnection,
    target: &Target,
) -> Result<Vec<ContextSourceCard>, ObserveError> {
    let rows = query(
        "WITH newest AS (
             SELECT seq, idx, entry_key FROM view_timeline
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND kind = 'run'
             ORDER BY seq DESC, idx DESC LIMIT 4
         ), recent AS (
             SELECT seq, idx, entry_key FROM newest ORDER BY seq DESC, idx DESC LIMIT 3
         )
         SELECT seq, idx, entry_key, run_id, last_seq, kind,
                CASE WHEN kind IN ('model.call.tool_call', 'tool.dispatched', 'tool.ended')
                     THEN payload::json ->> 'call_id' END AS call_id
         FROM view_timeline
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
           AND kind IN ('input.received', 'inbox.message', 'model.call.content',
                        'model.call.tool_call', 'tool.dispatched', 'tool.ended')
           AND (run_id IN (SELECT entry_key FROM recent) OR
                (run_id IS NULL AND ((SELECT count(*) FROM newest) < 4 OR
                 (seq, idx) >= (SELECT seq, idx FROM recent ORDER BY seq, idx LIMIT 1))))
         ORDER BY seq, idx",
    )
    .bind(&target.product).bind(&target.session).bind(&target.agent)
    .fetch_all(conn).await.map_err(backend)?;
    rows.iter().map(|row| {
        Ok(ContextSourceCard {
            coordinate: TimelineCoordinate { seq: field(row, "seq")?, idx: field(row, "idx")? },
            entry_key: field(row, "entry_key")?,
            run_id: field(row, "run_id")?,
            last_seq: field(row, "last_seq")?,
            kind: TimelineKind::parse(field(row, "kind")?)?,
            call_id: field(row, "call_id")?,
        })
    }).collect()
}

async fn context_snapshot(
    conn: &mut PgConnection,
    target: &Target,
    rev: i64,
) -> Result<ContextSnapshot, ObserveError> {
    let rows = query("SELECT entry_key,message,seq FROM view_context WHERE session_id = $1 AND agent_id = $2 AND product_id = $3 AND state = 'active' ORDER BY seq,idx")
        .bind(&target.session).bind(&target.agent).bind(&target.product).fetch_all(conn).await.map_err(backend)?;
    decode_context(rows, rev)
}

async fn bounded_context(
    conn: &mut PgConnection, target: &Target, rev: i64,
) -> Result<Option<ContextSnapshot>, ObserveError> {
    // An over-budget estimate returns one marker, distinct from an empty context.
    let rows = query(
        "WITH bounded AS MATERIALIZED (
             SELECT entry_key,message,seq,idx FROM view_context WHERE session_id=$1 AND agent_id=$2
               AND product_id=$3 AND state='active' LIMIT 4096
         ), budget AS (
             SELECT count(*) < 4096 AND coalesce(sum(octet_length(message)),0) <= 8388608 AS fits FROM bounded
         ) SELECT fits,entry_key,message,seq FROM budget LEFT JOIN bounded ON fits
           WHERE NOT fits OR seq IS NOT NULL ORDER BY seq,idx",
    ).bind(&target.session).bind(&target.agent).bind(&target.product).fetch_all(conn).await.map_err(backend)?;
    if let Some(row) = rows.first() && !field::<bool>(row, "fits")? {
        return Ok(None);
    }
    decode_context(rows, rev).map(Some)
}

fn decode_context(rows: Vec<PgRow>, rev: i64) -> Result<ContextSnapshot, ObserveError> {
    let mut summaries = Vec::new();
    let mut messages = Vec::new();
    for row in rows {
        let Some(entry) = ContextEntry::from_stored(
            field(&row, "entry_key")?,
            field(&row, "seq")?,
            field::<Option<&str>>(&row, "message")?,
        )? else {
            continue;
        };
        match str_field(&entry.message, "role") {
            Some("summary-info") => summaries.push(entry),
            _ => messages.push(entry),
        }
    }
    summaries.extend(messages);
    Ok(ContextSnapshot::new(rev, summaries))
}

fn str_field<'a>(fields: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a str> {
    fields.get(name).and_then(Value::as_str)
}

/// The public model summary of one catalogue entry (or a legacy flat `model`):
/// identity, display name and protocol only. Nothing else of the entry — and
/// in particular no credential — travels.
fn model_summary(model: &serde_json::Map<String, Value>) -> Option<ModelSummary> {
    Some(ModelSummary {
        id: str_field(model, "id").map(str::to_owned),
        name: preview(str_field(model, "name")?),
        provider: preview(str_field(model, "provider")?),
        thinking_level: str_field(model, "thinking_level").map(preview),
    })
}

#[cfg(all(test, feature = "database-contract-tests"))]
mod tests;
