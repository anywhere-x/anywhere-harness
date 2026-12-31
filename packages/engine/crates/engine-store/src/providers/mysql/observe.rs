//! MySQL implementation of the committed public observation port.

pub(super) mod parents;
pub(super) mod publications;
pub(super) mod resume;
mod process_reads;
mod session_status;
mod subagent_directory;
mod subagent_status;
pub(super) mod watermarks;

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
};

use serde_json::{Map, Value};
use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar, row::Row};
use sqlx_mysql::{MySql, MySqlConnection, MySqlRow};

use super::{
    database::{MysqlProvider, backend, db_now},
    replay::begin_read_snapshot,
    run_facts::WriteLimits,
    run_state::Target as WriteTarget,
};
use crate::store::observe::external_waits::{INLINE_BLOCK_BYTES, PendingRead, WaitHead, WaitReads};
use crate::store::observe::completed_run_id;
use crate::store::{
    ProductSource, StoreError,
    ai_review::ReviewInputRow,
    journal::checked_fields,
    observe::{
        SubagentPage, SubagentPageCursor, AgentSnapshot, AgentStatus, AgentSummary, CompletedRun, ContextEntry, ContextSnapshot, ContextSourceCard,
        ContextUsageSummary, ContextWireInput, DebugJournalStore, InboxItem, InboxSnapshot,
        JournalPage, JournalRow, JournalWindow, MAX_TIMELINE_CHANGES, MAX_TIMELINE_RUNS, ModelSummary,
        ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget, ObservationWatermark,
        PermissionSummary,
        RevisionFloor, SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget,
        SessionStatusItem, SessionTimelineOpening, SessionTimelinePage, SubagentsSnapshot,
        Timeline, TimelineChanges, TimelineCoordinate,
        TimelineEntry, TimelineGroup, TimelineKind, TimelineSelection,
        authorized_watermark, decode_public_metadata, inbox_content_preview, inbox_title_preview, journal_fields, journal_source, preview,
        projection::{TerminalCoordinates, timeline_patches},
        decode_timeline_card, raw_fields, selected_fields, timeline_fields, validate_tool_card,
        validated_sessions,
    },
    valid_identifier,
};

pub(super) use crate::store::observe::projection::TimelineFact;
pub(super) use crate::store::subagent_status::sql::SubagentDetail;

pub(super) async fn record_review_input(
    conn: &mut MySqlConnection, product_id: &str, fact: TimelineFact<'_>,
) -> Result<(), StoreError> {
    if let Some(row) = ReviewInputRow::project(fact)? {
        query("INSERT INTO view_review_input (product_id, session_id, agent_id, run_id, seq, content, content_digest)
               VALUES (?, ?, ?, ?, ?, ?, ?)")
            .bind(product_id).bind(row.session_id).bind(row.agent_id).bind(row.run_id)
            .bind(row.seq).bind(row.content).bind(row.digest).execute(conn).await.map_err(backend)?;
    }
    Ok(())
}

pub(super) async fn record_subagent_details(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: WriteTarget<'_>,
    details: &[SubagentDetail],
    limits: WriteLimits,
) -> Result<(), StoreError> {
    for chunk in limits.chunks(details, |detail| detail.bytes(product_id)) {
        if let [detail] = chunk {
            insert_subagent_detail(conn, product_id, target, detail).await?;
        } else {
            insert_subagent_detail_rows(conn, product_id, chunk).await?;
        }
    }
    Ok(())
}

/// The checkpoint guards hold the session fences and declare these agents as children.
pub(super) async fn insert_subagent_detail_rows(
    conn: &mut MySqlConnection,
    product_id: &str,
    details: &[SubagentDetail],
) -> Result<(), StoreError> {
    if details.is_empty() {
        return Ok(());
    }
    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO view_subagent_detail_source
            (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
             format_version, content, content_digest, occurred_at) ",
    );
    statement.push_values(details, |mut row, detail| {
        row.push_bind(product_id)
            .push_bind(&detail.target.session_id)
            .push_bind(&detail.target.agent_id)
            .push_bind(detail.seq)
            .push_bind(&detail.source.run)
            .push_bind(&detail.kind)
            .push_bind(detail.source.call.as_deref())
            .push_bind(detail.step)
            .push_bind(detail.source.format)
            .push_bind(&detail.source.content)
            .push_bind(&detail.digest)
            .push_bind(detail.occurred_at);
    });
    if statement.build().execute(conn).await.map_err(backend)?.rows_affected() != details.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

pub(super) async fn record_subagent_detail(
    conn: &mut MySqlConnection,
    product_id: &str,
    fact: TimelineFact<'_>,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<(), StoreError> {
    if let Some(detail) = SubagentDetail::project(fact, mask)? {
        let target = WriteTarget { session_id: fact.session_id, agent_id: fact.agent_id };
        insert_subagent_detail(conn, product_id, target, &detail).await?;
    }
    Ok(())
}

async fn insert_subagent_detail(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: WriteTarget<'_>,
    detail: &SubagentDetail,
) -> Result<(), StoreError> {
    query(
        "INSERT INTO view_subagent_detail_source
            (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
             format_version, content, content_digest, occurred_at)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         WHERE EXISTS (SELECT 1 FROM view_agent
                       WHERE product_id = ? AND session_id = ? AND agent_id = ?
                         AND parent_agent_id IS NOT NULL)",
    )
    .bind(product_id).bind(target.session_id).bind(target.agent_id).bind(detail.seq)
    .bind(&detail.source.run).bind(&detail.kind).bind(detail.source.call.as_deref())
    .bind(detail.step).bind(detail.source.format).bind(&detail.source.content).bind(&detail.digest)
    .bind(detail.occurred_at).bind(product_id).bind(target.session_id).bind(target.agent_id)
    .execute(conn).await.map_err(backend)?;
    Ok(())
}

/// Project a journal fact in the caller's session write transaction, at its committed revision.
pub(super) async fn project_timeline_fact(
    conn: &mut MySqlConnection,
    product_id: &str,
    fact: TimelineFact<'_>,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<(), StoreError> {
    record_review_input(conn, product_id, fact).await?;
    record_subagent_detail(conn, product_id, fact, mask).await?;
    let terminal = if fact.kind == "run.ended" {
        let run_id = fact.run_id.ok_or(StoreError::InconsistentState)?;
        let (is_main, rewind): (bool, Option<i64>) = query_as(
            "SELECT a.parent_agent_id IS NULL, (
                 SELECT older.last_seq FROM view_timeline AS older
                 WHERE older.session_id = a.session_id AND older.agent_id = a.agent_id AND older.product_id = a.product_id
                   AND older.kind = 'run' AND older.seq < card.seq AND older.ended_at IS NOT NULL
                 ORDER BY older.seq DESC, older.idx DESC LIMIT 1)
             FROM view_agent AS a JOIN view_timeline AS card USING (product_id, session_id, agent_id)
             WHERE a.session_id = ? AND a.agent_id = ? AND card.entry_key = ? AND card.kind = 'run' AND a.product_id = ?",
        )
        .bind(fact.session_id).bind(fact.agent_id).bind(run_id).bind(product_id)
        .fetch_optional(&mut *conn).await.map_err(backend)?.ok_or(StoreError::InconsistentState)?;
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
            let previous: Option<(Option<String>, i64, String)> = query_as(
                "SELECT run_id COLLATE utf8mb4_0900_ai_ci, last_seq, payload
                 FROM view_timeline WHERE session_id = ? AND agent_id = ? AND entry_key = ? AND product_id = ?",
            )
            .bind(fact.session_id)
            .bind(fact.agent_id)
            .bind(&patch.key)
            .bind(product_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend)?;
            if let Some((run, previous_seq, raw)) = previous {
                let payload = patch.merged_payload(fact, run.as_deref(), previous_seq, &raw)?;
                query(
                    "UPDATE view_timeline SET last_seq = ?, rev = ?, kind = ?, payload = ?,
                         ended_at = COALESCE(?, ended_at), completed = completed OR ?
                     WHERE session_id = ? AND agent_id = ? AND entry_key = ? AND product_id = ?",
                )
                .bind(seq)
                .bind(rev)
                .bind(patch.kind.name())
                .bind(payload)
                .bind(ended_at)
                .bind(completed)
                .bind(fact.session_id)
                .bind(fact.agent_id)
                .bind(&patch.key)
                .bind(product_id)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                continue;
            }
        }
        query(
            "INSERT INTO view_timeline (session_id, agent_id, seq, idx, entry_key, last_seq,
                 rev, run_id, step, kind, request_id, payload, ended_at, completed, product_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(fact.session_id)
        .bind(fact.agent_id)
        .bind(seq)
        .bind(idx)
        .bind(&patch.key)
        .bind(seq)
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
        .map_err(backend)?;
        idx += 1;
    }
    Ok(())
}

struct Principal<'a> {
    product: &'a str,
    auth_version: i64,
    key_version: i64,
    expiry: Option<f64>,
}

impl<'a> Principal<'a> {
    fn new(auth: ObserveAuthorization<'a>) -> Result<Self, StoreError> {
        let (product, auth_version, key_version, expiry) = match auth {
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
            product,
            auth_version,
            key_version,
            expiry,
        })
    }

    async fn authorize(&self, conn: &mut MySqlConnection) -> Result<(), StoreError> {
        let current: bool = query_scalar(concat!(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ? AND status = 'enabled'
             AND product_auth_version = ? AND product_key_version = ?
             AND (? IS NULL OR ",
            db_now!(),
            " < ?))",
        ))
        .bind(self.product)
        .bind(self.auth_version)
        .bind(self.key_version)
        .bind(self.expiry)
        .bind(self.expiry)
        .fetch_one(conn)
        .await
        .map_err(backend)?;
        if !current {
            return Err(StoreError::UnverifiedProduct);
        }
        Ok(())
    }
}

struct Target {
    session: String,
    agent: String,
}

impl Target {
    fn new(target: ObserveTarget<'_>) -> Result<Self, ObserveError> {
        target.validate()?;
        Ok(Self {
            session: target.session_id.to_owned(),
            agent: target.agent_id.to_owned(),
        })
    }
}

type Read<'a, T> = Pin<Box<dyn Future<Output = Result<T, ObserveError>> + Send + 'a>>;

struct SessionObservationScope {
    main_agent_id: String,
    target: Target,
    watermark: ObservationWatermark,
}

async fn session_observation_scope(
    conn: &mut MySqlConnection,
    principal: &Principal<'_>,
    session_id: &str,
    agent_id: Option<&str>,
    opening: bool,
) -> Result<(SessionObservationScope, MySqlRow), ObserveError> {
    // The first history page needs the authorized agent anyway. Prove the
    // absence of cards and children at that same revision, without loading
    // history or configuration on ordinary watermark checks.
    static OPENING: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!(
        "{AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID}, {HAS_INBOX} AS has_inbox,
         main.metadata AS session_metadata,
         EXISTS (SELECT 1 FROM view_timeline t WHERE t.product_id = a.product_id
                 AND t.session_id = a.session_id AND t.agent_id = a.agent_id) AS has_cards,
         EXISTS (SELECT 1 FROM view_agent c WHERE c.product_id = a.product_id
                 AND c.session_id = a.session_id AND c.parent_agent_id = a.agent_id) AS has_children"
    ));
    let columns = if opening { OPENING.as_str() } else {
        "a.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, a.rev, a.timeline_reset_rev"
    };
    let sql = format!(
        "SELECT main.agent_id COLLATE utf8mb4_0900_ai_ci AS main_agent_id, {columns}
         FROM products AS product
         LEFT JOIN view_agent AS main ON main.product_id = product.id
           AND main.main_session_id = ? AND main.creation_state = 'created'
         LEFT JOIN view_agent AS a ON a.product_id = product.id
           AND a.session_id = main.main_session_id
           AND a.agent_id = COALESCE(?, main.agent_id)
           AND a.creation_state = 'created'
           AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
           AND NOT EXISTS (
               SELECT 1 FROM archive_block WHERE product_id = product.id AND session_id = ?
           )
         WHERE product.id = ? AND product.status = 'enabled'
           AND product.product_auth_version = ? AND product.product_key_version = ?
           AND (? IS NULL OR {} < ?)", db_now!(),
    );
    let row = query(&sql)
    .bind(session_id)
    .bind(agent_id)
    .bind(session_id)
    .bind(principal.product)
    .bind(principal.auth_version)
    .bind(principal.key_version)
    .bind(principal.expiry)
    .bind(principal.expiry)
    .fetch_optional(conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    let watermark = authorized_watermark(Some((field(&row, "rev")?, field(&row, "timeline_reset_rev")?)))?;
    Ok((SessionObservationScope {
        main_agent_id: field(&row, "main_agent_id")?,
        target: Target { session: session_id.to_owned(), agent: field(&row, "agent_id")? },
        watermark,
    }, row))
}

impl MysqlProvider {
    async fn read_observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        let principal = Principal::new(auth)?;
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let result = session_observation_scope(&mut conn, &principal, target.session_id, target.agent_id, false).await;
            conn.finish_autocommit_read().await?;
            Ok(result.map(|(scope, _)| (scope.target.agent, scope.watermark)))
        }).await?
    }

    async fn observe<T: Send>(
        &self,
        auth: ObserveAuthorization<'_>,
        read: impl for<'a> FnOnce(&'a mut MySqlConnection, String) -> Read<'a, T> + Send,
    ) -> Result<T, ObserveError> {
        let principal = Principal::new(auth)?;
        self.bounded(async {
            // The same InnoDB snapshot covers live authorization, ownership, revision, and returned rows.
            let mut conn = begin_read_snapshot(self).await?;
            principal.authorize(&mut conn).await?;
            let result = read(&mut conn, principal.product.to_owned()).await;
            conn.commit().await?;
            Ok(result)
        })
        .await?
    }

    async fn observe_session<T: Send>(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
        read: impl for<'a> FnOnce(&'a mut MySqlConnection, &'a str, SessionObservationScope) -> Read<'a, T> + Send,
    ) -> Result<T, ObserveError> {
        target.validate()?;
        let principal = Principal::new(auth)?;
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            let result = match session_observation_scope(&mut conn, &principal, target.session_id, target.agent_id, false).await {
                Ok((scope, _)) => read(&mut conn, principal.product, scope).await,
                Err(error) => Err(error),
            };
            conn.commit().await?;
            Ok(result)
        }).await?
    }
}

impl ObserveStore for MysqlProvider {
    async fn session_subagents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        after: Option<SubagentPageCursor>,
    ) -> Result<Option<SubagentPage>, ObserveError> {
        SubagentPageCursor::validate_page(after.as_ref(), limit)?;
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |conn, product, scope| {
            Box::pin(async move {
                let SessionObservationScope { main_agent_id, target, watermark } = scope;
                if after.as_ref().is_some_and(|cursor| !cursor.is_current(&main_agent_id, watermark)) {
                    return Ok(None);
                }
                let row = agent_row(conn, product, &target).await?;
                let after_id = after.as_ref().map_or("", |cursor| cursor.after_agent_id.as_str());
                let items = subagent_rows(conn, product, &target.session, &main_agent_id,
                    watermark.revision, field(&row, "config")?, limit as i64 + 1, DirectoryRows::PageAfter(after_id)).await?.items;
                Ok(Some(SubagentPage::new(items, limit, main_agent_id, watermark)))
            })
        }).await
    }

    async fn session_input_status(
        &self, product: ProductSource<'_>, session_id: &str, request_id: &str,
    ) -> Result<crate::store::observe::InputReceiptStatus, ObserveError> {
        crate::store::observe::input_result::validate(session_id, request_id)?;
        let request_id = request_id.to_owned();
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |conn, product, scope| {
            Box::pin(async move {
                super::input_result::read(conn, product, &scope.target.session, &scope.target.agent, &request_id).await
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
        if !(1..=MAX_TIMELINE_RUNS).contains(&limit) {
            return Err(ObserveError::InvalidArgument);
        }
        let before = before.map(|cursor| {
            cursor.validate()?;
            Ok::<_, ObserveError>((cursor.agent_id.to_owned(), cursor.timeline_reset_rev, cursor.before))
        }).transpose()?;
        target.validate()?;
        let principal = Principal::new(ObserveAuthorization::Request(product))?;
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            let result = match session_observation_scope(
                &mut conn, &principal, target.session_id, target.agent_id, before.is_none(),
            ).await {
                Ok((scope, row)) => read_agent_history(
                    &mut conn, principal.product, scope, row, limit, expand_recent, before,
                ).await,
                Err(error) => Err(error),
            };
            conn.commit().await?;
            Ok(result)
        }).await?
    }

    async fn search_messages(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        before: TimelineCoordinate,
        limit: u16,
    ) -> Result<(i64, Vec<TimelineEntry>), ObserveError> {
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |conn, product, scope| {
            Box::pin(async move {
                let target = &scope.target;
                let watermark = scope.watermark;
                let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline t
                    WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
                      AND t.kind IN ('input.received', 'model.call.content') AND t.run_id IS NOT NULL
                      AND (t.seq, t.idx) < (?, ?) ORDER BY t.seq DESC, t.idx DESC LIMIT ?");
                let rows = query(&sql).bind(product).bind(&target.session).bind(&target.agent)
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
        TimelineSelection::Run { run_id }.validate()?;
        if run_id.trim().is_empty() {
            return Err(ObserveError::InvalidArgument);
        }
        let run_id = run_id.to_owned();
        self.observe_session(ObserveAuthorization::Request(product), target, move |conn, product, scope| {
            Box::pin(async move {
                timeline_run(conn, product, &scope.target, scope.watermark.revision, &run_id).await
            })
        }).await
    }

    async fn session_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        self.read_observation_watermark(auth, SessionObservationTarget::main(session_id)?).await
    }

    /// The next-generation timeline read (`POST /sessions/timeline/read`): the
    /// main agent's committed state, its position and the newest formal items
    /// in one authorized snapshot (`read_session_timeline`). A history-only page
    /// carries no opening.
    async fn session_timeline(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        before: Option<Option<TimelineCoordinate>>,
    ) -> Result<SessionTimelinePage, ObserveError> {
        if !valid_identifier(session_id) || !(1..=MAX_TIMELINE_RUNS).contains(&limit) {
            return Err(ObserveError::InvalidArgument);
        }
        let session_id = session_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |conn, product| {
            Box::pin(async move {
                read_session_timeline(conn, &product, &session_id, limit, before).await
            })
        })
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
                        "SELECT {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID} FROM view_agent a {DIRECTORY}
                     WHERE a.session_id = ? ORDER BY a.parent_agent_id IS NOT NULL, a.agent_id"
                    );
                    let rows = query(&sql)
                        .bind(product)
                        .bind(&session_id)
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
        let target = Target::new(target)?;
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
                        let mut page = timeline_page(conn, &product, &target, rev, runs, before, expand_recent.min(runs)).await?;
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
                        timeline_run(conn, &product, &target, rev, &run_id).await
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
        let target = Target::new(target)?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    let rev = watermark(conn, &product, &target).await?;
                    let mut snapshot = context_snapshot(conn, &product, &target, rev).await?;
                    if !snapshot.entries.is_empty() {
                        snapshot.set_source_cards(context_source_cards(conn, &product, &target).await?);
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
        let target = Target::new(target)?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    let row = agent_row(conn, &product, &target).await?;
                    let rev = field(&row, "rev")?;
                    if rev < 0 {
                        return Err(StoreError::InconsistentState.into());
                    }
                    let mut snapshot = context_snapshot(conn, &product, &target, rev).await?;
                    if let Some(mut wire) = ContextWireInput::from_effective_config(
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
                            wire.compaction_archives = super::compaction::compaction_archives(conn, &product, &target.session, &target.agent, run_id, crate::store::compaction::archive_limit(wire.prompt_config())).await?;
                        }
                        snapshot.set_wire_result(available.then_some(wire));
                    }
                    Ok(snapshot)
                })
            },
        )
        .await
    }

    async fn observation_watermark_with_reset(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ObservationWatermark, ObserveError> {
        target.validate()?;
        let row = self.bounded(watermarks::read(self, auth, target)).await?;
        authorized_watermark(row)
    }

    async fn timeline_changes(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
        floor: Option<RevisionFloor>,
    ) -> Result<TimelineChanges, ObserveError> {
        let target = Target::new(target)?;
        let lower = floor.map(RevisionFloor::cards_after).transpose()?;
        let directory_after = floor.and_then(RevisionFloor::directory_after);
        let principal = Principal::new(auth)?;
        self.bounded(async {
            if let Some(RevisionFloor::ResumeAfter(revision) | RevisionFloor::AttachAfter(revision)) = floor
                && principal.expiry.is_none()
                && resume::accepts(&principal, &target)
            {
                let attach = matches!(floor, Some(RevisionFloor::AttachAfter(_)));
                let request = resume::ResumeRead::new(&principal, &target, revision, attach);
                if let Some(answer) = self.resume_batcher.read(self, request).await? {
                    return Ok(answer);
                }
                // A large active directory outgrew the shared snapshot. Start
                // over with full authorization and no rows from that snapshot.
            }
            let conn = self.checkout().await?;
            read_timeline_changes(conn, &principal, &target, floor, directory_after, lower).await
        }).await?
    }
}

impl DebugJournalStore for MysqlProvider {
    async fn journal(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        window: JournalWindow,
    ) -> Result<JournalPage, ObserveError> {
        let target = Target::new(target)?;
        let (limit, before) = window.bounded()?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |conn, product| {
                Box::pin(async move {
                    watermark(conn, &product, &target).await?;
                    journal_page(conn, &product, &target, limit, before).await
                })
            },
        )
        .await
    }
}

impl crate::store::observe::docs::CommittedDocsStore for MysqlProvider {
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

        let target = Target::new(target)?;
        use crate::store::observe::docs::PublicationWindow;
        let window = PublicationWindow::new(from_rev, min_committed_rev)?;
        self.bounded(async {
            if let Some(result) = publications::read(self, product_id, &target, from_rev, min_committed_rev).await? {
                return Ok(result);
            }
            let mut conn = begin_read_snapshot(self).await?;
            let result = project_committed_docs(&mut conn, product_id, &target, window).await;
            conn.commit().await?;
            Ok(result)
        }).await?
    }

    async fn committed_parent_docs(
        &self, product_id: &str, target: ObserveTarget<'_>, from_rev: i64, min_committed_rev: i64,
    ) -> Result<crate::store::observe::docs::DocsBatch, ObserveError> {
        use crate::store::observe::docs::PublicationWindow;
        let window = PublicationWindow::new(from_rev, min_committed_rev)?;
        if !crate::store::valid_identifier(product_id) {
            return Err(ObserveError::InvalidArgument);
        }
        let scope = Target::new(target)?;
        self.bounded(async {
            if let Some(result) = parents::directory(self, product_id, &scope, from_rev, min_committed_rev).await? {
                return Ok(result);
            }
            // A changed parent, more than one changed child, an external wait,
            // or a missed probe requires a new, independently authorized snapshot.
            let mut conn = begin_read_snapshot(self).await?;
            let result = project_committed_docs(&mut conn, product_id, &scope, window).await;
            conn.commit().await?;
            Ok(result)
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
        self.bounded(parents::read(self, product_id, session_id, agent_id)).await
    }

}

async fn project_committed_docs(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
    window: crate::store::observe::docs::PublicationWindow,
) -> Result<crate::store::observe::docs::DocsBatch, ObserveError> {
    use crate::store::observe::docs::{DocsBatch, DocsScope};

    let limit = MAX_TIMELINE_CHANGES as i64 + 1;
    // The dependent aggregate keeps the bounded range scan behind authorization.
    // Fetch the cards only after the row and byte budgets pass in this snapshot.
    let inbox_budget = inbox_budget_sql(OBSERVED_INBOX);
    let sql = format!(
        "SELECT /*+ NO_BNL(budget) */ target_head.*, budget.card_count, budget.payload_bytes
         FROM (
             SELECT {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID},
                    CASE WHEN a.inbox_rev > ? THEN ({inbox_budget}) ELSE 0 END AS inbox_count,
                    CASE WHEN OCTET_LENGTH(a.blocks) <= {INLINE_BLOCK_BYTES} THEN a.blocks END AS inline_blocks,
                    {CHANGED_CHILDREN} AS changed_children, {PENDING_CHILDREN} AS pending_children
             FROM view_agent a JOIN view_agent main ON main.main_session_id = a.session_id
                 AND main.creation_state = 'created' AND main.product_id = a.product_id
                 AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
             JOIN products p ON p.id = main.product_id AND p.status = 'enabled'
             WHERE a.session_id = ? AND a.agent_id = ? AND a.product_id = ? AND a.creation_state = 'created'
               AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
             LIMIT 1
         ) AS target_head
         STRAIGHT_JOIN LATERAL (
             SELECT CAST(COUNT(*) AS SIGNED) AS card_count,
                    CAST(COALESCE(SUM(bytes), 0) AS SIGNED) AS payload_bytes
             FROM (
                 SELECT OCTET_LENGTH(payload) AS bytes
                 FROM view_timeline FORCE INDEX (view_timeline_revision)
                 WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev > ?
                   AND target_head.catalogue_product IS NOT NULL
                 ORDER BY rev LIMIT ?
             ) AS bounded
         ) AS budget",
    );
    let row = query(&sql)
    .bind(window.from_rev)
    .bind(window.from_rev)
    .bind(&target.session)
    .bind(&target.agent)
    .bind(product_id)
    .bind(product_id)
    .bind(&target.session)
    .bind(&target.agent)
    .bind(window.from_rev)
    .bind(limit)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::AgentNotFound)?;
    let owner: String = field(&row, "catalogue_product")?;
    let rev = field(&row, "rev")?;
    let agent_rev = field(&row, "agent_rev")?;
    let inbox_rev = field(&row, "inbox_rev")?;
    let run_id: Option<String> = field(&row, "run_id")?;
    let pending = wait_head(&row)?;
    let count = field(&row, "card_count")?;
    let inbox_count = field(&row, "inbox_count")?;
    let changed_children = field::<bool>(&row, "changed_children")?;
    let config: Option<String> = if changed_children { field(&row, "config")? } else { None };
    let plan = window.plan(rev, agent_rev, inbox_rev, changed_children)?;
    window.check_timeline_budget(count, field(&row, "payload_bytes")?)?;
    let cards = if count == 0 {
        Vec::new()
    } else {
        let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline t
            WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ? AND t.rev > ? ORDER BY t.rev LIMIT ?");
        let rows = query(&sql).bind(&owner).bind(&target.session).bind(&target.agent).bind(window.from_rev).bind(limit)
            .fetch_all(&mut *conn).await.map_err(backend)?;
        if usize::try_from(count) != Ok(rows.len()) {
            return Err(StoreError::InconsistentState.into());
        }
        decode_cards(rows)?
    };
    let agent = if plan.agent {
        Some(snapshot(conn, &target.session, row).await?)
    } else { None };
    let inbox = if plan.inbox {
        Some(inbox_payload(conn, &owner, target, inbox_rev, inbox_count).await?)
    } else { None };
    let entries = public_entries(target, cards, rev)?;
    // The indexed change probe and the directory rows share the same snapshot.
    // A changed directory can legitimately have no parent configuration.
    let subagents = if plan.children {
        subagent_rows(conn, &owner, &target.session, &target.agent, rev,
            config.as_deref(), MAX_SUBAGENT_CHANGES as i64 + 1, DirectoryRows::ChangedAfter(window.from_rev)).await?.items
    } else {
        Vec::new()
    };
    if subagents.len() > MAX_SUBAGENT_CHANGES {
        return Err(ObserveError::ChangeLimitExceeded);
    }
    let waits = if !subagents.is_empty() || crate::store::observe::external_waits::changed(&entries) {
        Some(observation_waits(conn, &owner, target, rev, run_id.as_deref(), pending.plan()?).await?)
    } else {
        None
    };
    let scope = DocsScope::new(ObserveTarget { session_id: &target.session, agent_id: &target.agent }, &owner);
    Ok(DocsBatch::from_changes(scope, plan.coverage, agent, inbox, subagents, waits, entries)?)
}

async fn subagent_snapshot_with_config(
    conn: &mut MySqlConnection,
    product: &str,
    session: &str,
    agent: &str,
    watermark: ObservationWatermark,
    parent_config: Option<&str>,
) -> Result<(SubagentsSnapshot, Option<SubagentPageCursor>), ObserveError> {
    let rev = watermark.revision;
    let mut first_page = subagent_rows(conn, product, session, agent, rev, parent_config,
        crate::store::observe::DEFAULT_SUBAGENT_PAGE as i64 + 1, DirectoryRows::PageAfter("")).await?;
    let after = first_page.take_opening_cursor(agent, watermark);
    if let Some(cursor) = &after {
        let active = subagent_rows(conn, product, session, agent, rev, parent_config,
            i64::MAX, DirectoryRows::ActiveAfter(&cursor.after_agent_id)).await?;
        first_page.include_active(active);
    }
    Ok((first_page, after))
}

use crate::store::observe::{DirectoryPlan, DirectoryProbe, DirectoryRows, docs::MAX_SUBAGENT_CHANGES};

const CHILD_FIELDS: &str = "a.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id,
                a.definition_name COLLATE utf8mb4_0900_ai_ci AS definition_name,
                a.parent_call_id COLLATE utf8mb4_0900_ai_ci AS parent_call_id,
                a.creation_state COLLATE utf8mb4_0900_ai_ci AS creation_state,
                a.status COLLATE utf8mb4_0900_ai_ci AS status,
                a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id, a.last_title,
                a.last_outcome COLLATE utf8mb4_0900_ai_ci AS last_outcome,
                a.started_at, a.finished_at, a.last_reason, a.blocks IS NOT NULL AS suspended, a.agent_rev, a.subagent_change_rev,
                CAST(a.dispatch_run AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci AS dispatch_run,
                a.first_round_started_at, a.first_round_finished_at,
                a.answer_seq AS answer_seq,
                CASE WHEN a.creation_state = 'created' AND a.status = 'idle' AND a.last_outcome = 'completed'
                     THEN (SELECT CAST(ans.payload AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci FROM view_timeline ans
                  WHERE ans.product_id = a.product_id AND ans.session_id = a.session_id
                    AND ans.agent_id = a.agent_id AND ans.entry_key_digest = UNHEX(SHA2(CAST(CONCAT('card:', a.answer_seq) AS BINARY), 256))
                    AND ans.entry_key = CONCAT('card:', a.answer_seq) COLLATE utf8mb4_0900_bin
                    AND ans.kind = 'model.call.content' AND ans.run_id = a.run_id) END AS answer_card,
                a.agent_name AS agent_name";

async fn subagent_rows(
    conn: &mut MySqlConnection,
    product: &str,
    session: &str,
    agent: &str,
    rev: i64,
    parent_config: Option<&str>,
    limit: i64,
    selection: DirectoryRows<'_>,
) -> Result<SubagentsSnapshot, ObserveError> {
    let parent_config = parent_config.map(raw_fields).transpose()?;
    // Text columns are selected with the connection collation so SQLx decodes checked
    // UTF-8 instead of BINARY; the indexed comparisons keep the binary NO PAD collation.
    let (filter, order) = match selection {
        DirectoryRows::PageAfter(_) => ("a.agent_id > ?", "a.agent_id"),
        DirectoryRows::ChangedAfter(_) => ("a.subagent_change_rev > ?", "a.subagent_change_rev, a.agent_id"),
        DirectoryRows::ActiveAfter(_) => ("a.child_directory_active = TRUE AND a.agent_id > ?", "a.agent_id"),
        DirectoryRows::ActiveThrough(_) => ("a.child_directory_active = TRUE AND a.subagent_change_rev <= ?", "a.agent_id"),
    };
    let sql = format!(
        "SELECT {CHILD_FIELDS}
         FROM view_agent a
         WHERE a.session_id = ? AND a.parent_agent_id = ? AND a.product_id = ?
           AND a.creation_state IN ('dispatched', 'created')
           AND {filter}
         ORDER BY {order} LIMIT ?",
    );
    let children = query(&sql)
    .bind(session)
    .bind(agent)
    .bind(product);
    let children = match selection {
        DirectoryRows::ChangedAfter(revision) | DirectoryRows::ActiveThrough(revision) => children.bind(revision),
        DirectoryRows::PageAfter(after) | DirectoryRows::ActiveAfter(after) => children.bind(after),
    };
    let rows = children.bind(limit)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?;
    decode_subagents(&rows, agent, parent_config.as_ref(), rev)
}

fn decode_subagents(
    rows: &[MySqlRow], agent: &str, parent_config: Option<&crate::store::observe::RawFields<'_>>, rev: i64,
) -> Result<SubagentsSnapshot, ObserveError> {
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
            last_title: field::<Option<&str>>(row, "last_title")?.map(preview),
            last_outcome,
            started_at: field(row, "started_at")?,
            finished_at: field(row, "finished_at")?,
            dispatch_run: field::<Option<&str>>(row, "dispatch_run")?
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| StoreError::InconsistentState)?,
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

// The binary/NO PAD collation stays on the indexed joins and comparisons. Select text
// with the connection collation so SQLx decodes bytes as checked UTF-8 instead of BINARY.
const DIRECTORY: &str = "JOIN view_agent main ON main.main_session_id = a.session_id
    AND main.creation_state = 'created' AND main.product_id = ?
    AND a.product_id = main.product_id AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)";
const CREATED_TARGET: &str =
    "WHERE a.session_id = ? AND a.agent_id = ? AND a.creation_state = 'created'";
const HAS_INBOX: &str = "EXISTS (SELECT 1 FROM inbox i WHERE i.product_id = a.product_id
    AND i.session_id = a.session_id AND i.agent_id = a.agent_id)";
const CHANGED_CHILDREN: &str = "EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_subagent_changes)
    WHERE c.product_id = a.product_id AND c.session_id = a.session_id
      AND c.parent_agent_id = a.agent_id AND c.subagent_change_rev > ?)";
const ACTIVE_CHILDREN: &str = "SELECT 1 FROM view_agent c FORCE INDEX (view_agent_child_active)
    WHERE c.product_id = a.product_id AND c.session_id = a.session_id
      AND c.parent_agent_id = a.agent_id AND c.child_directory_active = TRUE";
const PENDING_CHILDREN: &str = "EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_child_pending)
    WHERE c.product_id = a.product_id AND c.session_id = a.session_id
      AND c.parent_agent_id = a.agent_id AND c.child_directory_pending = TRUE)";
const AGENT_SUMMARY: &str = "a.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id,
    a.creation_state COLLATE utf8mb4_0900_ai_ci AS creation_state, a.status COLLATE utf8mb4_0900_ai_ci AS status,
    a.rev, a.agent_rev, a.run_id COLLATE utf8mb4_0900_ai_ci AS run_id, a.last_title,
    a.last_outcome COLLATE utf8mb4_0900_ai_ci AS last_outcome,
    a.started_at, a.finished_at, a.last_completed, a.metadata, a.blocks IS NOT NULL AS suspended";
const AGENT_EXTRA: &str = "a.product_id COLLATE utf8mb4_0900_ai_ci AS catalogue_product,
    a.inbox_rev, a.step, a.open_tools, a.timeline_reset_rev, a.context_used, a.model_metrics,
    (a.context_archive_seq <> 0 OR EXISTS (
        SELECT 1 FROM view_timeline c FORCE INDEX (view_timeline_compaction)
        WHERE c.product_id = a.product_id AND c.session_id = a.session_id
          AND c.kind = 'context.compaction'
    )) AS needs_archive_directory,
    a.config_request_id COLLATE utf8mb4_0900_ai_ci AS config_request_id, a.config, a.tool_sources,
    a.config_seq, a.parent_agent_id IS NULL AS is_main, a.folded_through, a.inherited_subagents, a.last_input_at";
const COMPLETED_ID: &str = "(SELECT t.entry_key COLLATE utf8mb4_0900_ai_ci
    FROM view_timeline t FORCE INDEX (view_timeline_completed)
    WHERE t.product_id = a.product_id AND t.session_id = a.session_id AND t.agent_id = a.agent_id AND t.kind = 'run'
      AND t.completed = TRUE AND t.ended_at = a.last_completed
    ORDER BY t.last_seq DESC LIMIT 1) AS completed_id";

fn field<'r, T>(row: &'r MySqlRow, name: &str) -> Result<T, StoreError>
where
    T: sqlx_core::decode::Decode<'r, MySql> + sqlx_core::types::Type<MySql>,
{
    row.try_get(name).map_err(backend)
}

async fn watermark(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
) -> Result<i64, ObserveError> {
    let sql = format!("SELECT a.rev FROM view_agent a {DIRECTORY} {CREATED_TARGET}");
    let rev: i64 = query_scalar(&sql)
        .bind(product)
        .bind(&target.session)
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

async fn agent_row(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
) -> Result<MySqlRow, ObserveError> {
    let sql = format!(
        "SELECT {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID}, {HAS_INBOX} AS has_inbox,
                main.agent_id COLLATE utf8mb4_0900_ai_ci AS main_agent_id, main.metadata AS session_metadata
        FROM view_agent a {DIRECTORY} {CREATED_TARGET}"
    );
    Ok(query(&sql)
        .bind(product)
        .bind(&target.session)
        .bind(&target.agent)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?)
}

struct TimelineChangeHead {
    row: MySqlRow,
    watermark: ObservationWatermark,
    card_count: i64,
    card_bytes: i64,
}

impl TimelineChangeHead {
    fn decode(row: MySqlRow) -> Result<Self, ObserveError> {
        if field::<Option<&str>>(&row, "catalogue_product")?.is_none() {
            return Err(StoreError::AgentNotFound.into());
        }
        let watermark = ObservationWatermark::checked(
            field(&row, "rev")?, field(&row, "timeline_reset_rev")?,
        )?;
        let card_count: i64 = field(&row, "card_count")?;
        let card_bytes: i64 = field(&row, "payload_bytes")?;
        if card_count > MAX_TIMELINE_CHANGES as i64 {
            return Err(ObserveError::ChangeLimitExceeded);
        }
        if !(0..=crate::store::observe::docs::MAX_DOCS_BATCH_BYTES as i64).contains(&card_bytes) {
            return Err(ObserveError::FrameTooLarge);
        }
        Ok(Self { row, watermark, card_count, card_bytes })
    }
}

async fn read_timeline_changes(
    conn: super::database::Checkout,
    principal: &Principal<'_>,
    target: &Target,
    floor: Option<RevisionFloor>,
    directory_after: Option<i64>,
    lower: Option<i64>,
) -> Result<Result<TimelineChanges, ObserveError>, StoreError> {
    let mut snapshot = conn.begin_read_snapshot().await?;
    let row = timeline_change_head(
        &mut snapshot, principal, target, directory_after, lower,
        matches!(floor, Some(RevisionFloor::AttachAfter(_))),
    ).await?;
    let result = match TimelineChangeHead::decode(row) {
        Ok(head) => finish_timeline_changes(
            &mut snapshot, principal.product, target, floor, directory_after, lower, head, None, None,
        ).await.and_then(|changes| changes.ok_or_else(|| StoreError::InconsistentState.into())),
        Err(error) => Err(error),
    };
    snapshot.commit().await?;
    Ok(result)
}

async fn finish_timeline_changes(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    floor: Option<RevisionFloor>,
    directory_after: Option<i64>,
    lower: Option<i64>,
    head: TimelineChangeHead,
    card_rows: Option<Vec<MySqlRow>>,
    active_limit: Option<usize>,
) -> Result<Option<TimelineChanges>, ObserveError> {
    let TimelineChangeHead { row, watermark, card_count: count, .. } = head;
    let rev = watermark.revision;
    let active_children = field::<bool>(&row, "active_children")?;
    let active_children_at_floor = field::<bool>(&row, "active_children_at_floor")?;
    let inbox = inbox_payload(conn, product, target, field(&row, "inbox_rev")?, field(&row, "inbox_count")?).await?;
    let main_agent_id: String = field(&row, "main_agent_id")?;
    let session_metadata = field::<Option<&str>>(&row, "session_metadata")?
        .map(decode_public_metadata)
        .transpose()?
        .flatten();
    let config: Option<String> = field(&row, "config")?;
    let mut plan = DirectoryPlan::new(target.agent == main_agent_id, floor, DirectoryProbe {
        in_window: directory_after.map(|_| field(&row, "changed_children")).transpose()?,
        active_at_floor: Some(active_children_at_floor),
        any_active: Some(active_children),
    }, active_limit);
    let reads = wait_head(&row)?.plan()?;
    let agent = snapshot(conn, &target.session, row).await?;
    let rows = match (card_rows, lower) {
        (Some(rows), _) => rows,
        (None, Some(floor)) if count > 0 => {
            let sql = format!(
                "SELECT {CARD_FIELDS} FROM view_timeline t
                 WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ? AND t.rev > ?
                 ORDER BY t.rev LIMIT ?"
            );
            query(&sql)
                .bind(product)
                .bind(&target.session)
                .bind(&target.agent)
                .bind(floor)
                .bind(MAX_TIMELINE_CHANGES as i64 + 1)
                .fetch_all(&mut *conn)
                .await
                .map_err(backend)?
        }
        _ => Vec::new(),
    };
    if usize::try_from(count) != Ok(rows.len()) {
        return Err(StoreError::InconsistentState.into());
    }
    let mut cards = decode_cards(rows)?;
    cards.sort_unstable_by_key(|card| card.coordinate);
    while let Some((limit, selection)) = plan.next_read() {
        plan.accept(subagent_rows(conn, product, &target.session, &target.agent, rev,
            config.as_deref(), limit, selection).await?)?;
    }
    let Some(subagents) = plan.finish()? else { return Ok(None); };
    let external_waits = observation_waits(conn, product, target, rev,
        agent.summary.run_id.as_deref(), reads).await?;
    Ok(Some(TimelineChanges {
        main_agent_id,
        session_metadata,
        rev,
        timeline_reset_rev: watermark.timeline_reset_rev,
        agent,
        inbox,
        subagents,
        external_waits,
        entries: public_entries(target, cards, rev)?,
    }))
}

async fn timeline_change_head(
    conn: &mut MySqlConnection,
    principal: &Principal<'_>,
    target: &Target,
    directory_after: Option<i64>,
    lower: Option<i64>,
    attach: bool,
) -> Result<MySqlRow, StoreError> {
    let sql = timeline_change_head_sql(false);
    bind_timeline_change_head(query(&sql), principal, (&target.session, &target.agent), directory_after, lower, attach, None)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::UnverifiedProduct)
}

fn timeline_change_head_sql(batched: bool) -> String {
    let (slot, product, filter) = if batched {
        (
            "CAST(? AS SIGNED) AS slot, ",
            "FROM (SELECT CAST(? AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_bin AS product_id,
                         CAST(? AS SIGNED) AS auth_version, CAST(? AS SIGNED) AS key_version) AS request
             INNER JOIN products p ON p.id = request.product_id AND p.status = 'enabled'
               AND p.product_auth_version = request.auth_version AND p.product_key_version = request.key_version",
            "",
        )
    } else {
        (
            "",
            "FROM products p",
            concat!(
                "WHERE p.id = ? AND p.status = 'enabled' AND p.product_auth_version = ? AND p.product_key_version = ?
                   AND (? IS NULL OR ", db_now!(), " < ?)",
            ),
        )
    };
    let inbox_budget = inbox_budget_sql(OBSERVED_INBOX);
    format!(
        "SELECT /*+ NO_BNL(budget) */ {slot}subject.*, budget.card_count, budget.payload_bytes
         FROM (
         SELECT {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID}, ({inbox_budget}) AS inbox_count,
                main.agent_id COLLATE utf8mb4_0900_ai_ci AS main_agent_id, main.metadata AS session_metadata,
                {CHANGED_CHILDREN} AS changed_children,
                (? AND EXISTS ({ACTIVE_CHILDREN})) AS active_children,
                (? AND EXISTS ({ACTIVE_CHILDREN} AND c.subagent_change_rev <= ?)) AS active_children_at_floor,
                CASE WHEN OCTET_LENGTH(a.blocks) <= {INLINE_BLOCK_BYTES} THEN a.blocks END AS inline_blocks,
                {PENDING_CHILDREN} AS pending_children
         {product}
         LEFT JOIN view_agent main ON main.product_id = p.id AND main.main_session_id = ?
           AND main.creation_state = 'created'
         LEFT JOIN view_agent a ON a.product_id = p.id AND a.session_id = main.main_session_id AND a.agent_id = ?
           AND a.creation_state = 'created' AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
         {filter}
         LIMIT 1
         ) AS subject
         STRAIGHT_JOIN LATERAL (
             SELECT CAST(COUNT(*) AS SIGNED) AS card_count,
                    CAST(COALESCE(SUM(bytes), 0) AS SIGNED) AS payload_bytes
             FROM (
                 SELECT OCTET_LENGTH(payload) AS bytes
                 FROM view_timeline FORCE INDEX (view_timeline_revision)
                 WHERE product_id = ? AND session_id = ? AND agent_id = ? AND rev > ?
                   AND subject.catalogue_product IS NOT NULL
                 ORDER BY rev LIMIT ?
             ) AS bounded
         ) AS budget",
    )
}

fn bind_timeline_change_head<'q>(
    mut statement: sqlx_core::query::Query<'q, MySql, sqlx_mysql::MySqlArguments>,
    principal: &Principal<'q>,
    (session, agent): (&'q str, &'q str),
    directory_after: Option<i64>,
    lower: Option<i64>,
    attach: bool,
    slot: Option<i64>,
) -> sqlx_core::query::Query<'q, MySql, sqlx_mysql::MySqlArguments> {
    if let Some(slot) = slot {
        statement = statement.bind(slot);
    }
    statement = statement.bind(directory_after).bind(attach).bind(attach).bind(directory_after);
    if slot.is_some() {
        statement = statement.bind(principal.product).bind(principal.auth_version).bind(principal.key_version);
    }
    statement = statement.bind(session).bind(agent);
    if slot.is_none() {
        statement = statement.bind(principal.product).bind(principal.auth_version).bind(principal.key_version)
            .bind(principal.expiry).bind(principal.expiry);
    }
    statement.bind(principal.product).bind(session).bind(agent)
        .bind(lower).bind(MAX_TIMELINE_CHANGES as i64 + 1)
}

fn summary(row: &MySqlRow) -> Result<AgentSummary, ObserveError> {
    let status = match (
        field::<&str>(row, "creation_state")?,
        field::<&str>(row, "status")?,
    ) {
        ("dispatched", _) => AgentStatus::Dispatched,
        ("created", "idle") => AgentStatus::Idle,
        ("created", "running") => AgentStatus::Running,
        _ => return Err(StoreError::InconsistentState.into()),
    };
    let metadata = field::<Option<&str>>(row, "metadata")?
        .map(decode_public_metadata)
        .transpose()?
        .flatten();
    let last_completed = if let Some(ended_at) = field::<Option<f64>>(row, "last_completed")? {
        let run_id =
            field::<Option<String>>(row, "completed_id")?.ok_or(StoreError::InconsistentState)?;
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
        last_title: field::<Option<&str>>(row, "last_title")?.map(preview),
        last_outcome: field(row, "last_outcome")?,
        started_at: field(row, "started_at")?,
        finished_at: field(row, "finished_at")?,
        last_completed,
        metadata,
    })
}

/// Everything the agent document is built from, already decoded. The committed
/// read fills it from one authorized row; a committing transaction fills it from
/// the fence and its own plan, so both produce the document the same way.
pub(super) struct AgentParts<'a> {
    pub(super) model_metrics: Option<&'a str>,
    pub(super) agent_id: &'a str,
    pub(super) summary: AgentSummary,
    pub(super) last_input_at: Option<f64>,
    pub(super) step: i64,
    pub(super) tool_call_ids: Vec<String>,
    pub(super) tool_sources: Option<&'a str>,
    pub(super) inherited_subagents: Option<&'a str>,
    pub(super) config_request_id: Option<&'a str>,
    pub(super) config: Option<&'a str>,
    pub(super) context_used: Option<u64>,
}

/// The agent document without its context projection. Pure: nothing here reads.
pub(super) fn agent_document(parts: AgentParts<'_>) -> Result<AgentSnapshot, ObserveError> {
    let config = parts
        .config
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
        None => config_section("model", &["id", "name", "provider", "thinking_level"])
            .and_then(|model| model_summary(&model)),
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
    let context_usage = ContextUsageSummary::from_config(&config, catalog.as_ref(), parts.context_used);
    Ok(AgentSnapshot {
        model_metrics: crate::store::model_metrics::ModelMetrics::read(parts.model_metrics)?,
        agent_id: parts.agent_id.to_owned(),
        last_activity_at: parts.summary.started_at.into_iter().chain(parts.last_input_at).reduce(f64::max),
        summary: parts.summary,
        step: parts.step,
        tool_call_ids: parts.tool_call_ids,
        tool_sources: crate::store::tool_sources::ToolSourceSummaries::decode(parts.tool_sources)?.into_list(),
        inherited_subagents: crate::store::rewind_fork::InheritedSubagent::decode(parts.inherited_subagents)?,
        config_request_id: parts.config_request_id.map(str::to_owned),
        model,
        permission,
        workspace: crate::store::observe::WorkspaceSummary::from_config(&config),
        context_usage,
    })
}

fn snapshot_head(session: &str, row: &MySqlRow) -> Result<(AgentSnapshot, Option<ContextWireInput>), ObserveError> {
    let agent = agent_document(AgentParts {
        model_metrics: field(row, "model_metrics")?,
        agent_id: field(row, "agent_id")?,
        summary: summary(row)?,
        last_input_at: field(row, "last_input_at")?,
        step: field(row, "step")?,
        tool_call_ids: open_tool_ids(row)?,
        tool_sources: field(row, "tool_sources")?,
        inherited_subagents: field(row, "inherited_subagents")?,
        config_request_id: field(row, "config_request_id")?,
        config: field(row, "config")?,
        context_used: super::run_state::optional_unsigned(field(row, "context_used")?)?,
    })?;
    let wire = if agent.context_usage.is_some() {
        ContextWireInput::from_effective_config(
            field(row, "config")?, field(row, "config_seq")?, field(row, "is_main")?, field(row, "context_used")?,
            session, &agent.agent_id,
        ).ok().flatten()
    } else { None };
    Ok((agent, wire))
}

async fn snapshot(conn: &mut MySqlConnection, session: &str, row: MySqlRow) -> Result<AgentSnapshot, ObserveError> {
    let (mut agent, wire) = snapshot_head(session, &row)?;
    if let Some(mut wire) = wire {
        let product_id: &str = field(&row, "catalogue_product")?;
        let target = Target { session: session.to_owned(), agent: agent.agent_id.clone() };
        let run_id = (agent.summary.status == AgentStatus::Running)
            .then_some(agent.summary.run_id.as_deref()).flatten();
        // The directory spans all agents in the session. Only a zero usage
        // watermark AND no compaction cards prove that its default is exact.
        if field::<bool>(&row, "needs_archive_directory")? {
            wire.compaction_archives = super::compaction::compaction_archives(
                conn, product_id, session, &agent.agent_id, run_id,
                crate::store::compaction::archive_limit(wire.prompt_config()),
            ).await?;
        }
        if let Some(usage) = agent.context_usage.as_mut() {
            usage.used = wire.usage_baseline();
        }
        if wire.usage_baseline().is_some() || agent.context_usage.is_none() {
            return Ok(agent);
        }
        let fits: Result<(bool,), _> = query_as(
            "SELECT count(*) < 4096 AND coalesce(sum(bytes), 0) <= 8388608 FROM (
                SELECT octet_length(message) AS bytes FROM view_context
                WHERE product_id = ? AND session_id = ? AND agent_id = ? AND state = 'active' LIMIT 4096
             ) AS bounded",
        ).bind(product_id).bind(&target.session).bind(&target.agent).fetch_one(&mut *conn).await;
        if matches!(fits, Ok((true,)))
            && wire.bind_resolved_tools(field(&row, "tool_sources")?).is_some()
            && let Ok(mut context) = context_snapshot(conn, product_id, &target, field(&row, "rev")?).await
        {
            context.wire = Some(wire);
            agent.context_usage.as_mut().expect("projection requires usage").projection = Some(Box::new(context));
        }
    }
    Ok(agent)
}


const INBOX_ROWS: i64 = 512;
const INBOX_RAW_BYTES: i64 = 2 * 1024 * 1024;
const OBSERVED_INBOX: &str = "i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id";

fn inbox_budget_sql(scope: &str) -> String {
    let probe_rows = INBOX_ROWS + 1;
    // SQL returns the row count or -1 if either budget is exceeded. The
    // payload query uses the same snapshot after both budgets pass.
    format!("SELECT CASE WHEN COUNT(*) > {INBOX_ROWS} OR COALESCE(SUM(bytes), 0) > {INBOX_RAW_BYTES}
                 THEN -1 ELSE CAST(COUNT(*) AS SIGNED) END
             FROM (SELECT OCTET_LENGTH(kind) + OCTET_LENGTH(title) + OCTET_LENGTH(body)
                         + OCTET_LENGTH(request_id) + COALESCE(OCTET_LENGTH(metadata), 0)
                         + COALESCE(OCTET_LENGTH(origin), 0) AS bytes
                   FROM inbox i WHERE {scope} LIMIT {probe_rows}) AS bounded_inbox")
}

async fn inbox_snapshot(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
    rev: i64,
    has_inbox: bool,
) -> Result<InboxSnapshot, ObserveError> {
    // The agent and the existence probe share the same read snapshot. A
    // cleared inbox must still replace the subscriber's old list at `rev`.
    if !has_inbox {
        return Ok(InboxSnapshot { rev, items: Vec::new() });
    }
    let sql = inbox_budget_sql("i.product_id = ? AND i.session_id = ? AND i.agent_id = ?");
    let count = query_scalar(&sql)
        .bind(product_id)
        .bind(&target.session)
        .bind(&target.agent)
        .fetch_one(&mut *conn)
        .await
        .map_err(backend)?;
    inbox_payload(conn, product_id, target, rev, count).await
}

async fn inbox_payload(
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
    rev: i64,
    count: i64,
) -> Result<InboxSnapshot, ObserveError> {
    if !(0..=INBOX_ROWS).contains(&count) {
        return Err(ObserveError::FrameTooLarge);
    }
    if count == 0 {
        return Ok(InboxSnapshot { rev, items: Vec::new() });
    }
    let rows = query(
        "SELECT i.arrival, r.received_at, i.kind COLLATE utf8mb4_0900_ai_ci AS kind, i.title, i.body,
                i.request_id COLLATE utf8mb4_0900_ai_ci AS request_id, i.metadata, i.attachments,
                i.origin, COALESCE(i.requested_wake, i.wake) AS requested_wake, i.compaction_intent, i.input_format
         FROM inbox i LEFT JOIN inbox_receipt r USING (arrival) WHERE i.session_id = ? AND i.agent_id = ?
           AND i.product_id = ? AND i.kind <> 'system_notice' ORDER BY i.arrival LIMIT ?",
    ).bind(&target.session).bind(&target.agent).bind(product_id).bind(count).fetch_all(conn).await.map_err(backend)?;
    let items = rows
        .iter()
        .map(|row| {
            let kind: String = field(row, "kind")?;
            let origin = field::<Option<&str>>(row, "origin")?
                .map(|raw| {
                    let category = crate::store::InternalInboxKind::from_stored(&kind)?;
                    let (_, origin) = super::delivery_intake::decode_origin(category, field(row, "requested_wake")?, raw)?;
                    Ok::<_, StoreError>(origin)
                }).transpose()?;
            let compaction_intent = field(row, "compaction_intent")?;
            let compact = crate::store::admission::is_pending_compaction(field(row, "input_format")?, compaction_intent);
            let public_title = inbox_title_preview(&kind, field(row, "title")?);
            let public_content = inbox_content_preview(field(row, "body")?, &kind, compact);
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

const CARD_FIELDS: &str = "t.seq, t.idx, t.entry_key COLLATE utf8mb4_0900_ai_ci AS entry_key,
    t.last_seq, t.rev, t.run_id COLLATE utf8mb4_0900_ai_ci AS run_id, t.step,
    t.kind COLLATE utf8mb4_0900_ai_ci AS kind, t.payload";

struct Card {
    coordinate: TimelineCoordinate,
    key: String,
    last_seq: i64,
    rev: i64,
    run_id: Option<String>,
    step: Option<i64>,
    kind: TimelineKind,
    payload: Map<String, Value>,
}

fn decode_cards(rows: Vec<MySqlRow>) -> Result<Vec<Card>, ObserveError> {
    rows.into_iter()
        .map(|row| {
            let kind = TimelineKind::parse(field(&row, "kind")?)?;
            let key: String = field(&row, "entry_key")?;
            let run_id: Option<String> = field(&row, "run_id")?;
            let payload = decode_timeline_card(kind, run_id.as_deref(), &key, field(&row, "payload")?)?;
            Ok(Card {
                coordinate: TimelineCoordinate {
                    seq: field(&row, "seq")?,
                    idx: field(&row, "idx")?,
                },
                key,
                last_seq: field(&row, "last_seq")?,
                rev: field(&row, "rev")?,
                run_id,
                step: field(&row, "step")?,
                kind,
                payload,
            })
        })
        .collect()
}

/// The next-generation timeline read over one authorized snapshot
/// (`POST /sessions/timeline/read`, `observation.md` § 时间线).
///
/// The session is located by its own main row (the parentless, created row
/// this product owns, through the `view_agent_main` unique index), and an
/// archive marker of any state shadows that row — the same gate the watermark
/// and every other reader apply. The formal items are the main agent's cards
/// in `(seq, idx)` order, newest first, as a flat list: no Run grouping, no
/// collapsing; each item's public `rev` is the last fact sequence that changed
/// it (the shared `into_session_item` projection).
///
/// `before` absent reads the opening page: committed state (`agent`), the
/// queue (`inbox`), the open waits (`pending_blocks`) and the observation
/// position (`watermark`), all from the same row and the same snapshot as the
/// items. `before` present reads a history-only page: items and the next
/// cursor only. A supplied cursor above the stored range yields the newest
/// page unchanged.
async fn read_session_timeline(
    conn: &mut MySqlConnection,
    product: &str,
    session_id: &str,
    limit: usize,
    before: Option<Option<TimelineCoordinate>>,
) -> Result<SessionTimelinePage, ObserveError> {
    let sql = format!(
        "SELECT {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID}, {HAS_INBOX} AS has_inbox FROM view_agent a
         WHERE a.main_session_id = ? AND a.creation_state = 'created' AND a.product_id = ?
           AND NOT EXISTS (
               SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id
           )"
    );
    let row = query(&sql)
        .bind(session_id)
        .bind(product)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    let watermark = ObservationWatermark::checked(field(&row, "rev")?, field(&row, "timeline_reset_rev")?)?;
    let target = Target { session: session_id.to_owned(), agent: field(&row, "agent_id")? };
    let mut page = session_timeline_cards(conn, product, &target, watermark.revision, limit, before.flatten()).await?;
    if before.is_none() {
        page.opening = Some(
            session_timeline_opening(conn, product, &target, target.agent.clone(), row, watermark, true).await?,
        );
    }
    Ok(page)
}

async fn read_agent_history(
    conn: &mut MySqlConnection,
    product: &str,
    scope: SessionObservationScope,
    row: MySqlRow,
    limit: usize,
    expand_recent: usize,
    before: Option<(String, i64, TimelineCoordinate)>,
) -> Result<SessionHistoryRead, ObserveError> {
    let SessionObservationScope { main_agent_id, target, watermark } = scope;
    let coordinate = if let Some((agent_id, timeline_reset_rev, before)) = &before {
        let cursor = SessionHistoryCursor {
            agent_id,
            timeline_reset_rev: *timeline_reset_rev,
            before: *before,
        };
        if !cursor.is_current(&target.agent, watermark)? {
            return Ok(SessionHistoryRead::Reset);
        }
        Some(*before)
    } else {
        None
    };
    let mut page = if before.is_none() && !field::<bool>(&row, "has_cards")? {
        SessionTimelinePage { opening: None, items: Vec::new(), before: None, complete_run_ids: Vec::new() }
    } else {
        timeline_page(conn, product, &target, watermark.revision, limit, coordinate.map(Some), expand_recent.min(limit)).await?.into_session_page()?
    };
    if before.is_none() {
        let children = field(&row, "has_children")?;
        page.opening = Some(
            session_timeline_opening(conn, product, &target, main_agent_id, row, watermark, children).await?,
        );
    }
    Ok(SessionHistoryRead::Page { page, target_agent_id: target.agent, watermark })
}

async fn session_timeline_opening(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    main_agent_id: String,
    row: MySqlRow,
    watermark: ObservationWatermark,
    may_have_children: bool,
) -> Result<SessionTimelineOpening, ObserveError> {
    let rev = watermark.revision;
    let inbox = inbox_snapshot(conn, product, target, field(&row, "inbox_rev")?, field(&row, "has_inbox")?).await?;
    let (session_metadata, (subagents, subagents_after)) = if target.agent == main_agent_id {
        let config = field::<Option<&str>>(&row, "config")?;
        let directory = if may_have_children {
            subagent_snapshot_with_config(conn, product, &target.session, &target.agent, watermark, config).await?
        } else {
            let config = config.map(raw_fields).transpose()?;
            (decode_subagents(&[], &target.agent, config.as_ref(), rev)?, None)
        };
        (None, directory)
    } else {
        let metadata = field::<Option<&str>>(&row, "session_metadata")?
            .map(decode_public_metadata)
            .transpose()?
            .flatten();
        (metadata, (SubagentsSnapshot { rev: 0, items: Vec::new() }, None))
    };
    let agent = snapshot(conn, &target.session, row).await?;
    let pending_blocks = observation_waits(conn, product, target, rev, agent.summary.run_id.as_deref(),
        WaitReads { agent: PendingRead::without_projection(agent.summary.suspended), children: may_have_children }).await?;
    Ok(SessionTimelineOpening {
        session_metadata, main_agent_id, subagents, subagents_after, agent, inbox, pending_blocks, watermark,
    })
}

async fn session_timeline_cards(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    rev: i64,
    limit: usize,
    before: Option<TimelineCoordinate>,
) -> Result<SessionTimelinePage, ObserveError> {
    let row_limit = i64::try_from(limit + 1).map_err(|_| ObserveError::InvalidArgument)?;
    let cursor = if before.is_some() {
        "AND (t.seq < ? OR (t.seq = ? AND t.idx < ?))"
    } else {
        ""
    };
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline t
         WHERE t.session_id = ? AND t.agent_id = ? AND t.product_id = ? {cursor}
         ORDER BY t.seq DESC, t.idx DESC LIMIT ?"
    );
    let mut statement = query(&sql).bind(&target.session).bind(&target.agent).bind(product);
    if let Some(before) = before {
        statement = statement.bind(before.seq).bind(before.seq).bind(before.idx);
    }
    let mut cards = decode_cards(
        statement
            .bind(row_limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?,
    )?;
    let has_more = cards.len() > limit;
    cards.truncate(limit);
    cards.reverse();
    let next = has_more.then(|| cards[0].coordinate);
    let items = public_entries(target, cards, rev)?;
    Ok(SessionTimelinePage { opening: None, items, before: next, complete_run_ids: Vec::new() })
}

/// The dispatched tool call ids of an agent row, oldest first: the calls whose
/// dispatch is open (no end recorded). Shared by `snapshot` and the opening.
fn open_tool_ids(row: &MySqlRow) -> Result<Vec<String>, ObserveError> {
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
    Ok(dispatched.into_iter().map(|(_, id)| id).collect())
}

async fn timeline_page(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    rev: i64,
    runs: usize,
    input_before: Option<Option<TimelineCoordinate>>,
    expanded: usize,
) -> Result<Timeline, ObserveError> {
    let before = input_before.flatten();
    let cursor = if before.is_some() {
        "AND (t.seq < ? OR (t.seq = ? AND t.idx < ?))"
    } else {
        ""
    };
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline t WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
         AND t.kind = 'run' {cursor} ORDER BY t.seq DESC, t.idx DESC LIMIT ?"
    );
    let mut statement = query(&sql).bind(product).bind(&target.session).bind(&target.agent);
    if let Some(before) = before {
        statement = statement.bind(before.seq).bind(before.seq).bind(before.idx);
    }
    let mut cards = decode_cards(
        statement
            .bind(runs as i64 + 1)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?,
    )?;
    let has_more = cards.len() > runs;
    cards.truncate(runs);
    cards.reverse();
    let next = has_more.then(|| cards[0].coordinate);
    let mut full = Vec::new();
    let mut collapsed = Vec::new();
    for (position, card) in cards.iter().enumerate() {
        if position >= cards.len().saturating_sub(expanded)
            || card.payload.get("outcome").is_none_or(Value::is_null)
        {
            full.push(card.key.as_str());
        } else {
            let trigger = card
                .payload
                .get("trigger")
                .and_then(|value| value.get("request_id"))
                .and_then(Value::as_str);
            let trigger_seq = card.payload.get("trigger_input_seq").and_then(Value::as_i64);
            collapsed.push((card.key.as_str(), trigger_seq, trigger));
        }
    }
    let mut process = run_items(conn, product, target, &full).await?;
    process.extend(collapsed_items(conn, product, target, &collapsed).await?);
    let mut by_run: BTreeMap<String, Vec<TimelineEntry>> = BTreeMap::new();
    for item in public_entries(target, process, rev)? {
        let run = item.run_id.clone().ok_or(StoreError::InconsistentState)?;
        by_run.entry(run).or_default().push(item);
    }
    let mut groups = Vec::with_capacity(cards.len() + 1);
    if !cards.is_empty() || input_before.is_none() {
        let loose = loose_items(conn, product, target, next, before).await?;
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
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    rev: i64,
    run_id: &str,
) -> Result<Timeline, ObserveError> {
    let sql = format!(
        "SELECT {CARD_FIELDS} FROM view_timeline t
        WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
          AND t.entry_key_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
          AND t.entry_key = ? AND t.kind = 'run'"
    );
    let rows = query(&sql)
        .bind(product)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(run_id)
        .bind(run_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
    let card = decode_cards(rows)?.pop().ok_or(ObserveError::RunNotFound)?;
    let run = public_entry(target, card, rev)?;
    let rows = run_items(conn, product, target, &[run_id]).await?;
    Ok(Timeline::Run {
        rev,
        run,
        items: public_entries(target, rows, rev)?,
    })
}

async fn run_items(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    runs: &[&str],
) -> Result<Vec<Card>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT {CARD_FIELDS}
        FROM JSON_TABLE(?, '$[*]' COLUMNS (run_id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
            PATH '$' ERROR ON ERROR)) AS selected
        STRAIGHT_JOIN view_timeline t ON t.product_id = ? AND t.session_id = ? AND t.agent_id = ? AND t.run_id = selected.run_id
        WHERE t.kind <> 'run' ORDER BY t.seq, t.idx");
    decode_cards(
        query(&sql)
            .bind(json_param(runs)?)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .fetch_all(conn)
            .await
            .map_err(backend)?,
    )
}

// Old Run cards lack the coordinate. Their opening input is the earliest matching card.
// New cards use the stored coordinate, which is independent of the product request number.
async fn collapsed_items(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    runs: &[(&str, Option<i64>, Option<&str>)],
) -> Result<Vec<Card>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!(
        "WITH selected AS (
             SELECT * FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 run_id TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
                 trigger_seq BIGINT PATH '$[1]' ERROR ON ERROR,
                 request_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR
             )) AS selected_runs
         ), coordinates AS (
             SELECT item.seq, item.idx FROM selected s STRAIGHT_JOIN view_timeline item FORCE INDEX (PRIMARY)
                ON item.product_id = ? AND item.session_id = ? AND item.agent_id = ? AND item.run_id = s.run_id
                   AND item.idx = 0 AND item.kind IN ('input.received', 'inbox.message')
                   AND item.seq = COALESCE(s.trigger_seq, (
                       SELECT old.seq FROM view_timeline old FORCE INDEX (view_timeline_run_input)
                       WHERE old.product_id = ? AND old.session_id = ? AND old.agent_id = ? AND old.run_id = s.run_id
                         AND old.request_id_digest = UNHEX(SHA2(CAST(s.request_id AS BINARY), 256))
                         AND CAST(old.request_id AS BINARY) = CAST(s.request_id AS BINARY)
                         AND old.kind IN ('input.received', 'inbox.message') ORDER BY old.seq, old.idx LIMIT 1
                   ))
             UNION DISTINCT
             SELECT item.seq, item.idx FROM selected s STRAIGHT_JOIN view_timeline item
                ON item.product_id = ? AND item.session_id = ? AND item.agent_id = ? AND item.run_id = s.run_id
                   AND item.kind = 'tools.resolved'
             UNION DISTINCT
             SELECT tail.seq, tail.idx FROM selected s JOIN LATERAL (
                 SELECT entry.seq, entry.idx, entry.kind FROM view_timeline entry
                 WHERE entry.product_id = ? AND entry.session_id = ? AND entry.agent_id = ? AND entry.run_id = s.run_id
                    AND entry.kind <> 'run' ORDER BY entry.seq DESC, entry.idx DESC LIMIT 1
             ) AS tail ON tail.kind = 'model.call.content'
         ) SELECT {CARD_FIELDS} FROM coordinates c STRAIGHT_JOIN view_timeline t
                ON t.product_id = ? AND t.session_id = ? AND t.agent_id = ? AND t.seq = c.seq AND t.idx = c.idx
            ORDER BY t.seq, t.idx"
    );
    decode_cards(
        query(&sql)
            .bind(json_param(runs)?)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .bind(product)
            .bind(&target.session)
            .bind(&target.agent)
            .fetch_all(conn)
            .await
            .map_err(backend)?,
    )
}

async fn loose_items(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    start: Option<TimelineCoordinate>,
    end: Option<TimelineCoordinate>,
) -> Result<Vec<Card>, ObserveError> {
    let start = start.unwrap_or(TimelineCoordinate { seq: 0, idx: 0 });
    let upper = if end.is_some() {
        "AND (t.seq < ? OR (t.seq = ? AND t.idx < ?))"
    } else {
        ""
    };
    let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline t WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
        AND t.run_id IS NULL AND t.kind <> 'run' AND (t.seq > ? OR (t.seq = ? AND t.idx >= ?)) {upper}
        ORDER BY t.seq, t.idx");
    let mut statement = query(&sql)
        .bind(product)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(start.seq)
        .bind(start.seq)
        .bind(start.idx);
    if let Some(end) = end {
        statement = statement.bind(end.seq).bind(end.seq).bind(end.idx);
    }
    decode_cards(statement.fetch_all(conn).await.map_err(backend)?)
}

fn wait_head(row: &MySqlRow) -> Result<WaitHead, StoreError> {
    Ok(WaitHead {
        suspended: field(row, "suspended")?,
        blocks: field(row, "inline_blocks")?,
        pending_children: field(row, "pending_children")?,
    })
}

async fn observation_waits(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    rev: i64,
    run_id: Option<&str>,
    reads: WaitReads,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    let mut waits = external_waits(conn, product, target, rev, run_id, reads.agent).await?;
    if !reads.children {
        return Ok(waits);
    }
    let children: Vec<(String, Option<String>)> = query_as(
        "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci FROM view_agent FORCE INDEX (view_agent_child_pending)
         WHERE product_id=? AND session_id=? AND parent_agent_id=?
           AND child_directory_pending = TRUE ORDER BY agent_id",
    ).bind(product).bind(&target.session).bind(&target.agent)
        .fetch_all(&mut *conn).await.map_err(backend)?;
    for (agent, run_id) in children {
        let child = Target { session: target.session.clone(), agent };
        waits.add(external_waits(conn, product, &child, rev, run_id.as_deref(), PendingRead::Fetch).await?);
    }
    Ok(waits)
}

async fn external_waits(
    conn: &mut MySqlConnection,
    product: &str,
    target: &Target,
    rev: i64,
    run_id: Option<&str>, source: PendingRead,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    use crate::store::observe::external_waits::{ExternalWaits, external_keys};
    let blocks = match source {
        PendingRead::Empty => return Ok(ExternalWaits::new(rev)),
        PendingRead::Inline(blocks) => blocks,
        PendingRead::Fetch => super::blocking::read_product_pending(conn, super::run_state::Target {
            session_id: &target.session, agent_id: &target.agent,
        }, product).await?,
    };
    let mut found = Vec::new();
    for key in external_keys(&blocks) {
        let sql = format!("SELECT {CARD_FIELDS} FROM view_timeline t WHERE t.session_id=? AND t.agent_id=? AND t.entry_key=? AND t.product_id=?");
        let rows = query(&sql).bind(&target.session).bind(&target.agent).bind(key).bind(product)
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
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
    limit: usize,
    before: Option<i64>,
) -> Result<JournalPage, ObserveError> {
    use crate::store::observe::{
        MAX_DEBUG_JOURNAL_PAGE_BYTES, MAX_DEBUG_JOURNAL_ROW_BYTES, expanded_journal_fields, oversized_journal_fields,
    };

    // Keep bodies out of the window and fetch them by primary key only within both budgets.
    // Every committed type counts: `body_bytes` is the stored body's byte length for all rows,
    // and a body over the row budget contributes 0 and comes back as the `too_large` placeholder.
    let cursor = if before.is_some() { "AND seq < ?" } else { "" };
    let sql = format!(
        "WITH candidate AS (
            SELECT seq, type, run_id, step, source_key, occurred_at, format_version, content_digest,
                   OCTET_LENGTH(content) AS body_bytes
            FROM journal WHERE session_id = ? AND agent_id = ? AND product_id = ? {cursor}
            ORDER BY seq DESC LIMIT ?
        ), budgeted AS (
            SELECT *, SUM(CASE WHEN body_bytes <= ? THEN body_bytes ELSE 0 END)
                       OVER (ORDER BY seq DESC ROWS UNBOUNDED PRECEDING) AS running_bytes
            FROM candidate
        )
        SELECT b.seq, b.type COLLATE utf8mb4_0900_ai_ci AS type,
               b.run_id COLLATE utf8mb4_0900_ai_ci AS run_id, b.step,
               b.source_key COLLATE utf8mb4_0900_ai_ci AS source_key, b.occurred_at, b.format_version,
               b.content_digest COLLATE utf8mb4_0900_ai_ci AS content_digest,
               j.content, b.running_bytes > ? AS over_page
        FROM budgeted b LEFT JOIN journal j
          ON j.session_id = ? AND j.agent_id = ? AND j.product_id = ? AND j.seq = b.seq
         AND b.running_bytes <= ? AND b.body_bytes <= ?
        ORDER BY b.seq DESC"
    );
    let mut statement = query(&sql).bind(&target.session).bind(&target.agent).bind(product_id);
    if let Some(before) = before {
        statement = statement.bind(before);
    }
    let rows = statement
        .bind(limit as i64 + 1)
        .bind(MAX_DEBUG_JOURNAL_ROW_BYTES as i64)
        .bind(MAX_DEBUG_JOURNAL_PAGE_BYTES as i64)
        .bind(&target.session)
        .bind(&target.agent)
        .bind(product_id)
        .bind(MAX_DEBUG_JOURNAL_PAGE_BYTES as i64)
        .bind(MAX_DEBUG_JOURNAL_ROW_BYTES as i64)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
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
                    let expanded = super::run::expand_tool_sources(conn, super::run_state::Target {
                        session_id: &target.session, agent_id: &target.agent,
                    }, product_id, super::run_state::unsigned(field(row, "seq")?)?, Value::Object(source)).await?;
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
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
) -> Result<Vec<ContextSourceCard>, ObserveError> {
    let rows = query(
        "WITH newest AS (
             SELECT seq, idx, entry_key FROM view_timeline
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND kind = 'run'
             ORDER BY seq DESC, idx DESC LIMIT 4
         ), recent AS (
             SELECT seq, idx, entry_key FROM newest ORDER BY seq DESC, idx DESC LIMIT 3
         ), floor AS (
             SELECT seq, idx FROM recent WHERE (SELECT count(*) FROM newest) = 4
             ORDER BY seq, idx LIMIT 1
         )
         SELECT t.seq, t.idx, t.entry_key COLLATE utf8mb4_0900_ai_ci AS entry_key,
                t.run_id COLLATE utf8mb4_0900_ai_ci AS run_id, t.last_seq,
                t.kind COLLATE utf8mb4_0900_ai_ci AS kind,
                CASE WHEN t.kind IN ('model.call.tool_call', 'tool.dispatched', 'tool.ended')
                     THEN JSON_UNQUOTE(JSON_EXTRACT(t.payload, '$.call_id'))
                END COLLATE utf8mb4_0900_ai_ci AS call_id
         FROM view_timeline t LEFT JOIN floor ON TRUE
         WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
           AND t.kind IN ('input.received', 'inbox.message', 'model.call.content',
                          'model.call.tool_call', 'tool.dispatched', 'tool.ended')
           AND (t.run_id IN (SELECT entry_key FROM recent) OR
                (t.run_id IS NULL AND (floor.seq IS NULL OR (t.seq, t.idx) >= (floor.seq, floor.idx))))
         ORDER BY t.seq, t.idx",
    )
    .bind(product_id).bind(&target.session).bind(&target.agent)
    .bind(product_id).bind(&target.session).bind(&target.agent)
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
    conn: &mut MySqlConnection,
    product_id: &str,
    target: &Target,
    rev: i64,
) -> Result<ContextSnapshot, ObserveError> {
    let rows = query("SELECT entry_key COLLATE utf8mb4_0900_ai_ci AS entry_key, message, seq
        FROM view_context WHERE product_id = ? AND session_id = ? AND agent_id = ? AND state = 'active' ORDER BY seq, idx")
        .bind(product_id).bind(&target.session).bind(&target.agent).fetch_all(conn).await.map_err(backend)?;
    decode_context_snapshot(rows, rev)
}

fn decode_context_snapshot(rows: Vec<MySqlRow>, rev: i64) -> Result<ContextSnapshot, ObserveError> {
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

fn str_field<'a>(fields: &'a Map<String, Value>, name: &str) -> Option<&'a str> {
    fields.get(name).and_then(Value::as_str)
}

/// The public model summary of a catalogue entry, from its Runtime-facing fields.
fn model_summary(model: &Map<String, Value>) -> Option<ModelSummary> {
    Some(ModelSummary {
        id: str_field(model, "id").map(str::to_owned),
        name: preview(str_field(model, "name")?),
        provider: preview(str_field(model, "provider")?),
        thinking_level: str_field(model, "thinking_level").map(preview),
    })
}

fn json_param(values: &(impl serde::Serialize + ?Sized)) -> Result<String, StoreError> {
    serde_json::to_string(values).map_err(|_| StoreError::InconsistentState)
}
