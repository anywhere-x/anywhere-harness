mod process_reads;
mod subagent_directory;
mod subagent_status;

use std::collections::BTreeMap;

use rusqlite::{OptionalExtension, Row, Transaction, params, params_from_iter, types::Value as SqlValue};
use serde_json::{Map, Value, json};

use super::{
    SqliteProvider, SqliteStore,
    run::{AgentDocumentSource},
};
use crate::store::{
    ProductSource, RunVersion, StoreError,
    ai_review::ReviewInputRow,
    journal::checked_fields,
    observe::{
        SubagentPage, SubagentPageCursor, AgentSnapshot, AgentStatus, AgentSummary, CompletedRun, ContextEntry, ContextSnapshot, ContextSourceCard,
        ContextUsageSummary, DebugJournalStore, InboxItem, InboxSnapshot, JournalPage, JournalRow,
        JournalWindow, MAX_TIMELINE_CHANGES, ModelSummary, ObservationWatermark,
        ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget, PermissionSummary,
        RevisionFloor, SessionStatusItem, SessionStatusRead,
        SessionHistoryCursor, SessionHistoryRead, SessionObservationTarget, SessionTimelineOpening,
        SessionTimelinePage, Timeline, TimelineChanges,
        TimelineCoordinate, TimelineEntry, TimelineGroup, TimelineKind,
        TimelineSelection, decode_public_metadata, docs::DocsBatch,
        completed_run_id, inbox_content, journal_fields, journal_source, raw_fields, selected_fields,
        decode_timeline_card, stored_card_source, timeline_fields, validate_tool_card, validated_sessions,
    },
    rewind_fork::InheritedSubagent,
    subagent_status::sql::SubagentDetail,
    valid_identifier,
};

type Fields = Map<String, Value>;

pub(super) use crate::store::observe::projection::TimelineFact;
use crate::store::observe::projection::{TerminalCoordinates, TimelinePatch, timeline_patches};

/// Publish the provider-neutral patch within the fact's transaction (V-13/20).
pub(super) fn project_timeline_fact(
    tx: &Transaction<'_>,
    product_id: &str,
    fact: TimelineFact<'_>,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<(), StoreError> {
    if let Some(row) = ReviewInputRow::project(fact)? {
        tx.prepare_cached(
            "INSERT INTO view_review_input (product_id, session_id, agent_id, run_id, seq, content, content_digest)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?.execute(params![
            product_id, row.session_id, row.agent_id, row.run_id, row.seq, row.content, row.digest,
        ])?;
    }
    project_cards(tx, product_id, fact, false, mask).map(|_| ())
}

/// What one projected fact left in `view_timeline`: every card it inserted or
/// merged, in the shape the reader's `timeline_rows` would later select.
///
/// `direct` marks a fact of a main agent's text-only final batch (C-03), whose
/// commit hands the public documents it changed to the publisher. For such a
/// fact the cards are kept. Every other fact, and any caller passing `false`,
/// stores exactly the statements it always stored and keeps nothing.
pub(super) struct Projected {
    /// Every card this fact inserted or merged; empty unless `direct`.
    cards: Vec<CardRow>,
    /// A card of this fact could not be rebuilt from what the commit knows
    /// (a merge into a card whose stored coordinate the commit did not read).
    /// The stored write is exactly as before; only the publication falls back
    /// to the reader for the whole batch. Never a failed commit.
    withheld: bool,
}

impl Default for Projected {
    /// Nothing stored yet: what a commit starts its batch with.
    fn default() -> Self {
        Self { cards: Vec::new(), withheld: false }
    }
}

impl Projected {
    /// Fold what a later fact of the same batch stored into what the batch
    /// stored so far. One withheld fact withholds the batch.
    pub(super) fn extend(&mut self, later: Self) {
        self.cards.extend(later.cards);
        self.withheld |= later.withheld;
    }
}

/// The coordinate a merged Run card was stored with. Its `seq` is the one
/// `terminal_coordinates` already read (the Run's start); a Run card is the one
/// card its `run.started` stored, so its `idx` is zero.
struct StoredCoordinate(i64);

/// Batch the non-terminal timeline projection inside the same SQLite
/// transaction. SQLite has no network hop, but avoiding one statement per card
/// keeps the single-node path structurally aligned with PostgreSQL.
pub(super) fn project_cards_batch(
    tx: &Transaction<'_>,
    product_id: &str,
    facts: &[(TimelineFact<'_>, Option<crate::store::observe::OutputMask>)],
) -> Result<Projected, StoreError> {
    use crate::store::observe::projection::{CardBatch, CardWrites, PriorCard};
    let Some((first, _)) = facts.first() else { return Ok(Projected::default()) };
    let (session_id, agent_id) = (first.session_id, first.agent_id);
    let batch = CardBatch::plan(facts)?;
    // Even the widest shape uses only 64 × 13 bindings per statement.
    const PAGE: usize = 64;
    let mut prior = std::collections::HashMap::new();
    for merge_keys in batch.prior_keys.chunks(PAGE) {
        let placeholders = std::iter::repeat_n("?", merge_keys.len()).collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT entry_key, run_id, last_seq, payload, seq, idx, kind FROM view_timeline
             WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3
               AND entry_key IN ({placeholders})"
        );
        let mut values = vec![
            SqlValue::Text(session_id.to_owned()),
            SqlValue::Text(agent_id.to_owned()),
            SqlValue::Text(product_id.to_owned()),
        ];
        values.extend(merge_keys.iter().cloned().map(SqlValue::Text));
        let mut statement = tx.prepare_cached(&sql)?;
        let rows = statement.query_map(params_from_iter(values), |row| {
            Ok((row.get::<_, String>(0)?, PriorCard {
                run_id: row.get(1)?, last_seq: row.get(2)?, payload: row.get(3)?,
                seq: row.get(4)?, idx: row.get(5)?, kind: row.get(6)?, rewind_to_seq: None,
            }))
        })?;
        for row in rows {
            let (key, card) = row?;
            prior.insert(key, card);
        }
    }

    let CardWrites { updates, inserts } = batch.resolve(prior)?;
    for updates in updates.chunks(PAGE) {
        let case = |column: &str| {
            let arms = std::iter::repeat_n("WHEN ? THEN ?", updates.len()).collect::<Vec<_>>().join(" ");
            format!("{column} = CASE entry_key {arms} ELSE {column} END")
        };
        let placeholders = std::iter::repeat_n("?", updates.len()).collect::<Vec<_>>().join(",");
        let sql = format!(
            "UPDATE view_timeline SET {}, {}, {}, {}
             WHERE product_id = ? AND session_id = ? AND agent_id = ? AND entry_key IN ({placeholders})",
            case("last_seq"), case("rev"), case("kind"), case("payload")
        );
        let mut values = Vec::with_capacity(updates.len() * 9 + 3);
        for getter in [0_u8, 1, 2, 3] {
            for row in updates {
                values.push(SqlValue::Text(row.entry_key.clone()));
                values.push(match getter {
                    0 => SqlValue::Integer(row.last_seq),
                    1 => SqlValue::Integer(row.rev),
                    2 => SqlValue::Text(row.kind.name().to_owned()),
                    _ => SqlValue::Text(row.payload.clone()),
                });
            }
        }
        values.extend([
            SqlValue::Text(product_id.to_owned()),
            SqlValue::Text(session_id.to_owned()),
            SqlValue::Text(agent_id.to_owned()),
        ]);
        values.extend(updates.iter().map(|row| SqlValue::Text(row.entry_key.clone())));
        let changed = tx.prepare_cached(&sql)?.execute(params_from_iter(values))?;
        if changed != updates.len() {
            return Err(StoreError::InconsistentState);
        }
    }
    for inserts in inserts.chunks(PAGE) {
        let row_sql = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        let values_sql = std::iter::repeat_n(row_sql, inserts.len()).collect::<Vec<_>>().join(",");
        let sql = format!(
            "INSERT INTO view_timeline
             (session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step, kind, request_id, payload, product_id)
             VALUES {values_sql}"
        );
        let mut values = Vec::with_capacity(inserts.len() * 13);
        for row in inserts {
            values.extend([
                SqlValue::Text(session_id.to_owned()), SqlValue::Text(agent_id.to_owned()),
                SqlValue::Integer(row.seq), SqlValue::Integer(row.idx), SqlValue::Text(row.entry_key.clone()),
                SqlValue::Integer(row.last_seq), SqlValue::Integer(row.rev),
                row.run_id.clone().map_or(SqlValue::Null, SqlValue::Text),
                row.step.map_or(SqlValue::Null, SqlValue::Integer), SqlValue::Text(row.kind.name().to_owned()),
                row.request_id.clone().map_or(SqlValue::Null, SqlValue::Text), SqlValue::Text(row.payload.clone()),
                SqlValue::Text(product_id.to_owned()),
            ]);
        }
        let inserted = tx.prepare_cached(&sql)?.execute(params_from_iter(values))?;
        if inserted != inserts.len() {
            return Err(StoreError::InconsistentState);
        }
    }
    Ok(Projected::default())
}

pub(super) fn project_cards(
    tx: &Transaction<'_>,
    product_id: &str,
    fact: TimelineFact<'_>,
    direct: bool,
    mask: crate::store::observe::projection::FactMask<'_>,
) -> Result<Projected, StoreError> {
    if let Some(detail) = SubagentDetail::project(fact, mask)? {
        tx.prepare_cached(
            "INSERT INTO view_subagent_detail_source
                 (product_id, session_id, agent_id, seq, run_id, type, call_id, step,
                  format_version, content, content_digest, occurred_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12
             WHERE EXISTS (SELECT 1 FROM view_agent
                           WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3
                             AND parent_agent_id IS NOT NULL)",
        )?.execute(params![
            product_id, detail.target.session_id, detail.target.agent_id, detail.seq, detail.source.run,
            detail.kind, detail.source.call, detail.step, detail.source.format, detail.source.content,
            detail.digest, detail.occurred_at,
        ])?;
    }
    let terminal = if fact.kind == "run.ended" {
        Some(terminal_coordinates(tx, product_id, fact)?)
    } else {
        None
    };
    let (coordinates, stored) = match terminal {
        Some(Terminal { coordinates, stored }) => (Some(coordinates), Some(stored)),
        None => (None, None),
    };
    let patches = timeline_patches(fact, coordinates, mask)?;
    let mut writer = CardWriter {
        tx,
        product_id,
        fact,
        next_idx: 0,
        stored,
        direct,
        cards: Vec::new(),
        withheld: false,
    };
    for patch in patches {
        writer.card(patch)?;
    }
    Ok(Projected { cards: writer.cards, withheld: writer.withheld })
}

struct Terminal {
    coordinates: TerminalCoordinates,
    /// The stored coordinate of the Run card the terminal fact merges into.
    stored: StoredCoordinate,
}

fn terminal_coordinates(
    tx: &Transaction<'_>,
    product_id: &str,
    fact: TimelineFact<'_>,
) -> Result<Terminal, StoreError> {
    let run_id = fact.run_id.ok_or(StoreError::InconsistentState)?;
    let (main, started_seq): (bool, i64) = tx
        .prepare_cached(
            "SELECT a.parent_agent_id IS NULL, t.seq FROM view_agent a JOIN view_timeline t
           USING (session_id, agent_id, product_id)
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND t.entry_key = ?3
           AND a.product_id = ?4 AND t.kind = 'run'",
        )?
        .query_row(params![fact.session_id, fact.agent_id, run_id, product_id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?
        .ok_or(StoreError::InconsistentState)?;
    let rewind_to_seq = if main {
        Some(
            tx.prepare_cached(
                "SELECT last_seq FROM view_timeline
             WHERE session_id = ?1 AND agent_id = ?2 AND kind = 'run' AND seq < ?3 AND product_id = ?4
               AND json_extract(payload, '$.ended_at') IS NOT NULL
             ORDER BY seq DESC, idx DESC LIMIT 1",
            )?
            .query_row(
                params![fact.session_id, fact.agent_id, started_seq, product_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0),
        )
    } else {
        None
    };
    Ok(Terminal {
        coordinates: TerminalCoordinates {
            rewind_to_seq,
            fork_to_seq: main.then_some(fact.seq),
        },
        stored: StoredCoordinate(started_seq),
    })
}

struct CardWriter<'a> {
    tx: &'a Transaction<'a>,
    product_id: &'a str,
    fact: TimelineFact<'a>,
    next_idx: i64,
    /// The stored coordinate of a merged Run card, read by `terminal_coordinates`.
    stored: Option<StoredCoordinate>,
    direct: bool,
    cards: Vec<CardRow>,
    withheld: bool,
}
impl CardWriter<'_> {
    fn card(&mut self, patch: TimelinePatch) -> Result<(), StoreError> {
        let fact = self.fact;
        let (seq, rev, step) = fact.storage_coords()?;
        if patch.merge {
            let prior: Option<(Option<String>, i64, String)> = self
                .tx
                .prepare_cached(
                    "SELECT run_id, last_seq, payload FROM view_timeline
                 WHERE session_id = ?1 AND agent_id = ?2 AND entry_key = ?3 AND product_id = ?4",
                )?
                .query_row(params![fact.session_id, fact.agent_id, patch.key, self.product_id], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .optional()?;
            if let Some((run_id, last_seq, payload)) = prior {
                let payload = patch.merged_payload(fact, run_id.as_deref(), last_seq, &payload)?;
                self.tx
                    .prepare_cached(
                        "UPDATE view_timeline SET last_seq = ?4, rev = ?5, kind = ?6, payload = ?7
                     WHERE session_id = ?1 AND agent_id = ?2 AND entry_key = ?3 AND product_id = ?8",
                    )?
                    .execute(params![
                        fact.session_id,
                        fact.agent_id,
                        patch.key,
                        seq,
                        rev,
                        patch.kind.name(),
                        payload,
                        self.product_id,
                    ])?;
                if self.direct {
                    // A merged card keeps the coordinate, run and step it was stored
                    // with; only its body, last sequence and revision move. The
                    // commit knows the Run card's coordinate without another read;
                    // any other merged card it does not, and says so.
                    match self.stored.take() {
                        Some(stored) => self.cards.push(CardRow {
                            coordinate: TimelineCoordinate { seq: stored.0, idx: 0 },
                            entry_key: patch.key,
                            last_seq: seq,
                            rev,
                            run_id,
                            step: None,
                            kind: patch.kind,
                            fields: stored_card_source(patch.kind, &raw_fields(&payload)?),
                        }),
                        None => self.withheld = true,
                    }
                }
                return Ok(());
            }
        }
        let payload = patch.payload();
        self.tx
            .prepare_cached(
                "INSERT INTO view_timeline (session_id, agent_id, seq, idx, entry_key, last_seq,
                                        rev, run_id, step, kind, request_id, payload, product_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?3, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            )?
            .execute(params![
                fact.session_id,
                fact.agent_id,
                seq,
                self.next_idx,
                patch.key,
                rev,
                fact.run_id,
                step,
                patch.kind.name(),
                patch.request_id,
                payload,
                self.product_id,
            ])?;
        if self.direct {
            self.cards.push(CardRow {
                coordinate: TimelineCoordinate { seq, idx: self.next_idx },
                entry_key: patch.key,
                last_seq: seq,
                rev,
                run_id: fact.run_id.map(str::to_owned),
                step,
                kind: patch.kind,
                fields: stored_card_source(patch.kind, &raw_fields(&payload)?),
            });
        }
        self.next_idx += 1;
        Ok(())
    }
}

struct ReadIdentity {
    product_id: String,
    auth_version: i64,
    key_version: i64,
    expires_at: Option<f64>,
}

impl TryFrom<ObserveAuthorization<'_>> for ReadIdentity {
    type Error = StoreError;

    fn try_from(auth: ObserveAuthorization<'_>) -> Result<Self, Self::Error> {
        let (product_id, auth_version, key_version, expires_at) = match auth {
            ObserveAuthorization::Request(product) => {
                if !product.expires_at.is_finite() {
                    return Err(StoreError::UnverifiedProduct);
                }
                (
                    product.product_id,
                    product.product_auth_version,
                    product.product_key_version,
                    Some(product.expires_at),
                )
            }
            ObserveAuthorization::Established(product) => (
                product.product_id,
                product.auth_version,
                product.key_version,
                None,
            ),
        };
        Ok(Self {
            product_id: product_id.to_owned(),
            auth_version,
            key_version,
            expires_at,
        })
    }
}

impl SqliteProvider {
    async fn read_observation_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        let principal = ReadIdentity::try_from(auth)?;
        let session_id = target.session_id.to_owned();
        let agent_id = target.agent_id.map(str::to_owned);
        let reservation = self.observations.reserve()?;
        let scope = self.observations.run(reservation, move |store| {
            Ok(session_observation_scope(store.connection()?, &principal, session_id, agent_id.as_deref()))
        }).await??;
        Ok((scope.target.agent_id, scope.watermark))
    }

    async fn observe<T: Send + 'static>(
        &self,
        auth: ObserveAuthorization<'_>,
        read: impl FnOnce(&Transaction<'_>, &str) -> Result<T, ObserveError> + Send + 'static,
    ) -> Result<T, ObserveError> {
        let principal = ReadIdentity::try_from(auth)?;
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                Ok(read_snapshot(store, principal, read))
            })
            .await?
    }

    async fn observe_session<T: Send + 'static>(
        &self,
        auth: ObserveAuthorization<'_>,
        target: SessionObservationTarget<'_>,
        read: impl FnOnce(&Transaction<'_>, &str, SessionObservationScope) -> Result<T, ObserveError>
            + Send + 'static,
    ) -> Result<T, ObserveError> {
        target.validate()?;
        let principal = ReadIdentity::try_from(auth)?;
        let session_id = target.session_id.to_owned();
        let agent_id = target.agent_id.map(str::to_owned);
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let result = (|| -> Result<T, ObserveError> {
                let tx = store.connection()?.unchecked_transaction()?;
                let scope = session_observation_scope(&tx, &principal, session_id, agent_id.as_deref())?;
                let result = read(&tx, &principal.product_id, scope)?;
                tx.commit()?;
                Ok(result)
            })();
            Ok(result)
        }).await?
    }
}

fn read_snapshot<T>(
    store: &SqliteStore,
    principal: ReadIdentity,
    read: impl FnOnce(&Transaction<'_>, &str) -> Result<T, ObserveError>,
) -> Result<T, ObserveError> {
    // Deferred, read-only transaction. Its first SELECT establishes the same database image
    // for authorization, owner, revision, and all bytes returned by one operation.
    let tx = store.connection()?.unchecked_transaction()?;
    let allowed: bool = tx
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?1 AND status = 'enabled'
             AND product_auth_version = ?2 AND product_key_version = ?3
             AND (?4 IS NULL OR unixepoch('subsec') < ?4))",
        )?
        .query_row(
            params![
                principal.product_id,
                principal.auth_version,
                principal.key_version,
                principal.expires_at
            ],
            |row| row.get(0),
        )?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct.into());
    }
    let result = read(&tx, &principal.product_id)?;
    tx.commit()?;
    Ok(result)
}

impl From<rusqlite::Error> for ObserveError {
    fn from(error: rusqlite::Error) -> Self {
        StoreError::from(error).into()
    }
}

#[derive(Clone)]
struct Target {
    session_id: String,
    agent_id: String,
}

impl From<ObserveTarget<'_>> for Target {
    fn from(target: ObserveTarget<'_>) -> Self {
        Self {
            session_id: target.session_id.to_owned(),
            agent_id: target.agent_id.to_owned(),
        }
    }
}

struct SessionObservationScope {
    main_agent_id: String,
    target: Target,
    watermark: ObservationWatermark,
}

fn session_observation_scope(
    conn: &rusqlite::Connection,
    principal: &ReadIdentity,
    session_id: String,
    agent_id: Option<&str>,
) -> Result<SessionObservationScope, ObserveError> {
    let (main, agent, revision, reset) = conn.prepare_cached(
        "SELECT main.agent_id, target.agent_id, target.rev, target.timeline_reset_rev
         FROM products AS product
         LEFT JOIN view_agent AS main ON main.product_id = product.id AND main.session_id = ?5
           AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
         LEFT JOIN view_agent AS target ON target.product_id = product.id AND target.session_id = main.session_id
           AND target.agent_id = coalesce(?6, main.agent_id) AND target.creation_state = 'created'
           AND (target.agent_id = main.agent_id OR target.parent_agent_id = main.agent_id)
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE product_id = product.id AND session_id = ?5)
         WHERE product.id = ?1 AND product.status = 'enabled'
           AND product.product_auth_version = ?2 AND product.product_key_version = ?3
           AND (?4 IS NULL OR unixepoch('subsec') < ?4)",
    )?.query_row(
        params![principal.product_id, principal.auth_version, principal.key_version, principal.expires_at, session_id, agent_id],
        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?, row.get(2)?, row.get(3)?)),
    ).optional()?.ok_or(StoreError::UnverifiedProduct)?;
    let watermark = crate::store::observe::authorized_watermark(Some((revision, reset)))?;
    let target = Target { session_id, agent_id: agent.ok_or(StoreError::InconsistentState)? };
    Ok(SessionObservationScope {
        main_agent_id: main.ok_or(StoreError::InconsistentState)?,
        target,
        watermark,
    })
}

impl ObserveStore for SqliteProvider {
    async fn session_subagents(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        after: Option<SubagentPageCursor>,
    ) -> Result<Option<SubagentPage>, ObserveError> {
        SubagentPageCursor::validate_page(after.as_ref(), limit)?;
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |tx, product, scope| {
            let SessionObservationScope { main_agent_id, target, watermark } = scope;
            if after.as_ref().is_some_and(|cursor| !cursor.is_current(&main_agent_id, watermark)) {
                return Ok(None);
            }
            let parent = agent_row(tx, product, &target)?;
            let after_id = after.as_ref().map_or("", |cursor| cursor.after_agent_id.as_str());
            let items = subagent_rows(tx, product, &target.session_id, &main_agent_id,
                watermark.revision, parent.config.as_deref(), limit as i64 + 1, DirectoryRows::PageAfter(after_id))?.items;
            Ok(Some(SubagentPage::new(items, limit, main_agent_id, watermark)))
        }).await
    }

    async fn session_input_status(
        &self, product: ProductSource<'_>, session_id: &str, request_id: &str,
    ) -> Result<crate::store::observe::InputReceiptStatus, ObserveError> {
        crate::store::observe::input_result::validate(session_id, request_id)?;
        let request_id = request_id.to_owned();
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |tx, product, scope| {
            super::input_result::read(tx, product, &scope.target.session_id, &scope.target.agent_id, &request_id)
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
        if !(1..=crate::store::observe::MAX_TIMELINE_RUNS).contains(&limit) {
            return Err(ObserveError::InvalidArgument);
        }
        let before = before.map(|cursor| {
            cursor.validate()?;
            Ok::<_, ObserveError>((cursor.agent_id.to_owned(), cursor.timeline_reset_rev, cursor.before))
        }).transpose()?;
        self.observe_session(ObserveAuthorization::Request(product), target, move |tx, product, scope| {
            let SessionObservationScope { main_agent_id, target, watermark } = scope;
            let coordinate = if let Some((agent_id, timeline_reset_rev, before)) = &before {
                let cursor = SessionHistoryCursor { agent_id, timeline_reset_rev: *timeline_reset_rev, before: *before };
                if !cursor.is_current(&target.agent_id, watermark)? {
                    return Ok(SessionHistoryRead::Reset);
                }
                Some(*before)
            } else {
                None
            };
            let mut page = timeline_page(tx, product, &target, watermark.revision, limit, coordinate.map(Some), expand_recent.min(limit))?.into_session_page()?;
            if before.is_none() {
                let (agent, session_metadata) = session_observation_agent(tx, product, &target, &main_agent_id)?;
                page.opening = Some(session_timeline_opening(tx, product, &target, main_agent_id, session_metadata, agent, watermark)?);
            }
            Ok(SessionHistoryRead::Page { page, target_agent_id: target.agent_id, watermark })
        }).await
    }

    async fn search_messages(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        before: TimelineCoordinate,
        limit: u16,
    ) -> Result<(i64, Vec<TimelineEntry>), ObserveError> {
        let target = SessionObservationTarget { session_id, agent_id: None };
        self.observe_session(ObserveAuthorization::Request(product), target, move |tx, product, scope| {
            let target = &scope.target;
            let sql = format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline t
                    WHERE t.product_id = ? AND t.session_id = ? AND t.agent_id = ?
                      AND t.kind IN ('input.received', 'model.call.content') AND t.run_id IS NOT NULL
                      AND (t.seq, t.idx) < (?, ?) ORDER BY t.seq DESC, t.idx DESC LIMIT ?");
            let rows = timeline_rows(tx, &sql, params![product, target.session_id, target.agent_id, before.seq, before.idx, limit])?;
            Ok((scope.watermark.timeline_reset_rev, public_entries(target, rows, scope.watermark.revision)?))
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
        self.observe_session(ObserveAuthorization::Request(product), target, move |tx, product, scope| {
            timeline_run(tx, product, &scope.target, &run_id, scope.watermark.revision)
        }).await
    }

    async fn session_watermark(
        &self,
        auth: ObserveAuthorization<'_>,
        session_id: &str,
    ) -> Result<(String, ObservationWatermark), ObserveError> {
        self.read_observation_watermark(auth, SessionObservationTarget::main(session_id)?).await
    }

    async fn session_timeline(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        limit: usize,
        before: Option<Option<TimelineCoordinate>>,
    ) -> Result<SessionTimelinePage, ObserveError> {
        if !valid_identifier(session_id)
            || !(1..=crate::store::observe::MAX_TIMELINE_RUNS).contains(&limit)
        {
            return Err(ObserveError::InvalidArgument);
        }
        let session_id = session_id.to_owned();
        self.observe(ObserveAuthorization::Request(product), move |tx, product| {
            read_session_timeline(tx, product, session_id, limit, before)
        }).await
    }

    async fn session_status_read(
        &self,
        product: ProductSource<'_>,
        session_ids: &[String],
    ) -> Result<Vec<crate::store::observe::SessionStatusItem>, ObserveError> {
        let ids = validated_sessions(session_ids)?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |tx, product| session_status_read(tx, product, ids),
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
        let session = session_id.to_owned();
        self.observe(
            ObserveAuthorization::Request(product),
            move |tx, product| {
                let rows = agent_rows(tx, product, &session)?;
                rows.into_iter()
                    .map(|row| snapshot(tx, product, &session, row))
                    .collect()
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
        target.validate()?;
        selection.validate()?;
        let target = Target::from(target);
        let auth = ObserveAuthorization::Request(product);
        match selection {
            TimelineSelection::Page {
                runs,
                before,
                expand_recent,
            } => {
                self.observe(auth, move |tx, product| {
                    let agent = agent_row(tx, product, &target)?;
                    let mut page = timeline_page(tx, product, &target, agent.rev, runs, before, expand_recent.min(runs))?;
                    if let Timeline::Page { before: None, agent: view, .. } = &mut page {
                        *view = Some(Box::new(snapshot(tx, product, &target.session_id, agent)?));
                    }
                    Ok(page)
                })
                .await
            }
            TimelineSelection::Run { run_id } => {
                let run_id = run_id.to_owned();
                self.observe(auth, move |tx, product| {
                    let (_, rev) = scope(tx, product, &target)?;
                    timeline_run(tx, product, &target, &run_id, rev)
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
        target.validate()?;
        let target = Target::from(target);
        self.observe(
            ObserveAuthorization::Request(product),
            move |tx, product| {
                let (_, rev) = scope(tx, product, &target)?;
                let mut snapshot = context_snapshot(tx, product, &target, rev)?;
                if !snapshot.entries.is_empty() {
                    snapshot.set_source_cards(context_source_cards(tx, product, &target)?);
                }
                Ok(snapshot)
            },
        )
        .await
    }

    async fn context_with_wire(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<ContextSnapshot, ObserveError> {
        target.validate()?;
        let target = Target::from(target);
        self.observe(
            ObserveAuthorization::Request(product),
            move |tx, product| {
                let row = agent_row(tx, product, &target)?;
                let mut snapshot = context_snapshot(tx, product, &target, row.rev)?;
                if let Some(mut wire) = crate::store::observe::ContextWireInput::from_effective_config(
                    row.config.as_deref(), row.config_seq, row.is_main, row.context_used,
                    &target.session_id, &target.agent_id,
                )? {
                    let available = wire.bind_resolved_tools(row.tool_sources.as_deref()).is_some();
                    if available {
                        let run_id = if row.status == "running" {
                            row.run_id.as_deref()
                        } else {
                            None
                        };
                        wire.compaction_archives = super::compaction::compaction_archives(tx, product, &target.session_id, &target.agent_id, run_id, crate::store::compaction::archive_limit(wire.prompt_config()))?;
                    }
                    snapshot.set_wire_result(available.then_some(wire));
                }
                Ok(snapshot)
            },
        )
        .await
    }

    async fn observation_watermark_with_reset(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
    ) -> Result<crate::store::observe::ObservationWatermark, ObserveError> {
        use crate::store::{observe::{WatermarkCheck, authorized_watermark}, read_batch::ReadPolicy};

        target.validate()?;
        if let Some(check) = WatermarkCheck::for_batch(auth, target) {
            let reservation = self.observations.reserve()?;
            let observations = self.observations.clone();
            let row = self.watermark_reads.read(check, ReadPolicy::watermark(), move |checks| async move {
                observations.run(reservation, move |store| {
                    let payload = serde_json::to_string(&checks).map_err(StoreError::backend)?;
                    let mut query = store.connection()?.prepare_cached(include_str!("observation_watermarks.sql"))?;
                    let rows = query.query_map([payload], |row| {
                        let index: i64 = row.get(0)?;
                        let authorized: bool = row.get(1)?;
                        Ok((index, authorized.then_some((row.get(2)?, row.get(3)?))))
                    })?.collect::<rusqlite::Result<Vec<_>>>()?;
                    rows.into_iter().enumerate().map(|(index, (ordinal, row))| {
                        (index as i64 == ordinal).then_some(row).ok_or(StoreError::InconsistentState)
                    }).collect()
                }).await
            }).await?;
            return authorized_watermark(row);
        }
        let principal = ReadIdentity::try_from(auth)?;
        let target = Target::from(target);
        let reservation = self.observations.reserve()?;
        let row = self
            .observations
            .run(reservation, move |store| {
                Ok(store
                    .connection()?
                    .prepare_cached(include_str!("observation_watermark.sql"))?
                    .query_row(
                        params![
                            principal.product_id,
                            principal.auth_version,
                            principal.key_version,
                            principal.expires_at,
                            target.session_id,
                            target.agent_id,
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?)
            })
            .await?;
        authorized_watermark(row)
    }

    async fn timeline_changes(
        &self,
        auth: ObserveAuthorization<'_>,
        target: ObserveTarget<'_>,
        floor: Option<RevisionFloor>,
    ) -> Result<TimelineChanges, ObserveError> {
        target.validate()?;
        let lower = floor.map(RevisionFloor::cards_after).transpose()?;
        let target = Target::from(target);
        self.observe(auth, move |tx, product| {
            let (row, main_agent_id, metadata): (AgentRow, String, Option<String>) = tx
                .prepare_cached(&format!("SELECT m.agent_id, m.metadata, {AGENT_COLUMNS} {SCOPE}"))?
                .query_row(params![target.session_id, target.agent_id, product], |row| {
                    Ok((AgentRow::read_at(row, 2)?, row.get(0)?, row.get(1)?))
                })
                .optional()?
                .ok_or(StoreError::AgentNotFound)?;
            let session_metadata = metadata.as_deref().map(decode_public_metadata).transpose()?.flatten();
            let watermark = crate::store::observe::ObservationWatermark::checked(
                row.rev,
                row.timeline_reset_rev,
            )?;
            let rev = watermark.revision;
            let mut entries = Vec::new();
            if let Some(lower) = lower.filter(|&after| after < rev) {
                let sql = format!(
                    "SELECT {TIMELINE_COLUMNS} FROM view_timeline
                    WHERE session_id = ?1 AND agent_id = ?2 AND rev > ?3 AND product_id = ?5
                    ORDER BY rev LIMIT ?4"
                );
                entries = timeline_rows(
                    tx,
                    &sql,
                    params![
                        target.session_id,
                        target.agent_id,
                        lower,
                        MAX_TIMELINE_CHANGES as i64 + 1,
                        product,
                    ],
                )?;
                if entries.len() > MAX_TIMELINE_CHANGES {
                    return Err(ObserveError::ChangeLimitExceeded);
                }
                entries.sort_unstable_by_key(|entry| entry.coordinate);
            }
            let mut plan = DirectoryPlan::new(row.is_main, floor, DirectoryProbe::default(), None);
            while let Some((limit, selection)) = plan.next_read() {
                plan.accept(subagent_rows(tx, product, &target.session_id, &target.agent_id,
                    rev, row.config.as_deref(), limit, selection)?)?;
            }
            let subagents = plan.finish()?.ok_or(StoreError::InconsistentState)?;
            let external_waits = observation_waits(tx, product, &target, rev, row.run_id.as_deref(), row.suspended)?;
            Ok(TimelineChanges {
                main_agent_id,
                session_metadata,
                rev,
                timeline_reset_rev: watermark.timeline_reset_rev,
                inbox: inbox_snapshot(tx, product, &target, row.inbox_rev)?,
                subagents,
                external_waits,
                agent: snapshot(tx, product, &target.session_id, row)?,
                entries: public_entries(&target, entries, rev)?,
            })
        })
        .await
    }
}

impl DebugJournalStore for SqliteProvider {
    async fn journal(
        &self,
        product: ProductSource<'_>,
        target: ObserveTarget<'_>,
        window: JournalWindow,
    ) -> Result<JournalPage, ObserveError> {
        target.validate()?;
        let target = Target::from(target);
        let (limit, before) = window.bounded()?;
        self.observe(
            ObserveAuthorization::Request(product),
            move |tx, product| {
                scope(tx, product, &target)?;
                journal_page(tx, product, &target, limit, before)
            },
        )
        .await
    }
}

impl crate::store::observe::docs::CommittedDocsStore for SqliteProvider {
    async fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> Result<crate::store::observe::docs::DocsBatch, ObserveError> {
        use crate::store::observe::docs::PublicationWindow;

        if !crate::store::valid_identifier(product_id) {
            return Err(ObserveError::InvalidArgument);
        }

        target.validate()?;
        let product_id = product_id.to_owned();
        let target = Target::from(target);
        let window = PublicationWindow::new(from_rev, min_committed_rev)?;
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let result = project_committed_docs(&tx, &product_id, &target, window);
            tx.commit()?;
            Ok(result)
        }).await?
    }

    async fn parent_revision(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
    ) -> Result<Option<crate::store::observe::docs::ParentRevision>, StoreError> {
        if ![product_id, session_id, agent_id].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.observations.reserve()?;
        let product_id = product_id.to_owned();
        let (session_id, agent_id) = (session_id.to_owned(), agent_id.to_owned());
        self.observations.run(reservation, move |store| {
            Ok(store.connection()?.prepare_cached(
                "SELECT parent.agent_id, parent.rev FROM view_agent AS child
                 JOIN view_agent AS parent ON parent.session_id = child.session_id
                     AND parent.product_id = child.product_id
                         AND parent.agent_id = child.parent_agent_id AND parent.creation_state = 'created'
                 WHERE child.session_id = ?1 AND child.agent_id = ?2 AND child.product_id = ?3
                   AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = child.session_id AND b.product_id = child.product_id)",
            )?.query_row(params![session_id, agent_id, product_id], |row| {
                Ok(crate::store::observe::docs::ParentRevision {
                    agent_id: row.get(0)?,
                    revision: row.get(1)?,
                })
            }).optional()?)
        }).await
    }
}

fn project_committed_docs(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    window: crate::store::observe::docs::PublicationWindow,
) -> Result<crate::store::observe::docs::DocsBatch, ObserveError> {
    use crate::store::observe::docs::{DocsBatch, DocsScope};

    let (owner, rev, agent_rev, inbox_rev, run_id, suspended, children_changed): (String, i64, i64, i64, Option<String>, bool, bool) = tx.prepare_cached(
        "SELECT main.product_id, a.rev, a.agent_rev, a.inbox_rev, a.run_id, a.blocks IS NOT NULL,
                EXISTS (SELECT 1 FROM view_agent child WHERE child.product_id=a.product_id
                    AND child.session_id=a.session_id AND child.parent_agent_id=a.agent_id
                    AND child.creation_state IN ('dispatched','created') AND child.subagent_change_rev > ?4)
         FROM view_agent a JOIN view_agent main ON main.session_id = a.session_id
             AND main.parent_agent_id IS NULL AND main.creation_state = 'created'
             AND main.product_id = a.product_id
             AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
         JOIN products p ON p.id = main.product_id AND p.status = 'enabled'
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3 AND a.creation_state = 'created'
           AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)",
    )?.query_row(params![target.session_id, target.agent_id, product_id, window.from_rev], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?))
    }).optional()?.ok_or(StoreError::AgentNotFound)?;
    let plan = window.plan(rev, agent_rev, inbox_rev, children_changed)?;
    let limit = MAX_TIMELINE_CHANGES as i64 + 1;
    let (count, bytes): (i64, i64) = tx.prepare_cached(
        "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM (
             SELECT octet_length(payload) AS bytes FROM view_timeline
             WHERE session_id = ?1 AND agent_id = ?2 AND rev > ?3 AND product_id = ?5 ORDER BY rev LIMIT ?4
         ) AS bounded",
    )?.query_row(params![target.session_id, target.agent_id, window.from_rev, limit, owner], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    window.check_timeline_budget(count, bytes)?;
    let agent = plan.agent.then(|| {
        snapshot(tx, &owner, &target.session_id, agent_row(tx, &owner, target)?)
    }).transpose()?;
    let inbox = plan.inbox.then(|| inbox_snapshot(tx, &owner, target, inbox_rev)).transpose()?;
    let cards = if count == 0 {
        Vec::new()
    } else {
        let sql = format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline
            WHERE session_id = ?1 AND agent_id = ?2 AND rev > ?3 AND product_id = ?5 ORDER BY rev LIMIT ?4");
        timeline_rows(tx, &sql, params![target.session_id, target.agent_id, window.from_rev, limit, owner])?
    };
    let entries = public_entries(target, cards, rev)?;
    let subagents = if plan.children {
        let config: Option<String> = tx.prepare_cached(
            "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id=?2 AND product_id=?3",
        )?.query_row(params![target.session_id, target.agent_id, owner], |row| row.get(0))?;
        subagent_rows(tx, &owner, &target.session_id, &target.agent_id, rev,
            config.as_deref(), MAX_SUBAGENT_CHANGES as i64 + 1, DirectoryRows::ChangedAfter(window.from_rev))?.items
    } else { Vec::new() };
    if subagents.len() > MAX_SUBAGENT_CHANGES {
        return Err(ObserveError::ChangeLimitExceeded);
    }
    let waits = if !subagents.is_empty() || crate::store::observe::external_waits::changed(&entries) {
        Some(observation_waits(tx, &owner, target, rev, run_id.as_deref(), suspended)?)
    } else {
        None
    };
    let scope = DocsScope::new(ObserveTarget { session_id: &target.session_id, agent_id: &target.agent_id }, &owner);
    Ok(DocsBatch::from_changes(scope, plan.coverage, agent, inbox, subagents, waits, entries)?)
}

/// C-03 / R-06. The public documents a main agent's text-only final batch
/// changed, built only from what the commit already read and wrote: the cards
/// `project_cards` just stored, the row its first statement read, and the values
/// its own UPDATE then wrote. The result is the batch the authorized reader
/// would select for `(previous, version]`.
///
/// Each card goes through the same public projection as a timeline read. `None`
/// means "the reader is the source", never a failed commit — any document that
/// needs a read of its own (a context estimate, the inbox, a pending block, a
/// subagent directory) or any shape this does not rebuild
/// exactly is left to `project_committed_docs`.
pub(super) fn direct_commit_docs(
    session: &str,
    agent: &str,
    run: &str,
    previous: RunVersion,
    version: RunVersion,
    config_seq: u64,
    context_used: Option<u64>,
    model_metrics: Option<&str>,
    step: u64,
    occurred_at: f64,
    parent: Option<&str>,
    source: &AgentDocumentSource,
    projected: &Projected,
) -> Option<std::sync::Arc<DocsBatch>> {
    use crate::store::observe::docs::{CommitDocs, DocsScope};

    let previous = i64::try_from(previous.revision).ok()?;
    let version = i64::try_from(version.revision).ok()?;
    // A subagent's documents reach its watcher through the reader: its commit
    // also moves its parent's directory, which the publisher announces apart.
    if parent.is_some() {
        return None;
    }
    // The reader only finds an agent whose product is enabled, and one with no
    // subagent directory: that document is versioned by this agent's revision,
    // travels with every later batch, and holds rows this commit never read.
    let owner = source.owner.as_deref()?;
    if source.directory {
        return None;
    }
    // A pending block is read from the blocking tables, and the mailbox's rows
    // from the inbox. This batch moved neither: a closed Run holds no open
    // block, and a commit does not touch the mailbox. If the row says
    // otherwise this does not argue with it.
    if source.suspended || !(0..=previous).contains(&source.inbox_rev) {
        return None;
    }
    if projected.withheld {
        return None;
    }
    let scope = DocsScope::new(ObserveTarget { session_id: session, agent_id: agent }, owner);
    let docs = CommitDocs::capture(scope, previous, version, projected.cards.len(), || {
        let target = Target { session_id: session.to_owned(), agent_id: agent.to_owned() };
        projected.cards.iter().map(|card| {
            if !matches!(card.kind, TimelineKind::Run | TimelineKind::ModelContent | TimelineKind::ModelReasoning) {
                return None;
            }
            public_entry(&target, card.clone(), version).ok()
        }).collect()
    })?;
    let document = {
        // The agent row as this batch leaves it. What the commit wrote it
        // knows; the rest came in with its first statement.
        let row = AgentRow {
            agent_id: agent.to_owned(),
            creation_state: "created".into(),
            status: "idle".into(),
            rev: version,
            timeline_reset_rev: source.reset_rev,
            agent_rev: version,
            inbox_rev: source.inbox_rev,
            run_id: Some(run.to_owned()),
            last_title: source.last_title.clone(),
            last_outcome: Some("completed".into()),
            started_at: source.started_at,
            finished_at: Some(occurred_at),
            last_completed: Some(occurred_at),
            metadata: source.metadata.clone(),
            step: i64::try_from(step).ok()?,
            open_tools: None,
            config_request_id: source.config_request_id.clone(),
            config: source.config.clone(),
            suspended: false,
            context_used: context_used.map(i64::try_from).transpose().ok()?,
            tool_sources: source.tool_sources.clone(),
            config_seq: i64::try_from(config_seq).ok()?,
            is_main: true,
            inherited_subagents: source.inherited_subagents.clone(),
            last_input_at: source.last_input_at,
            model_metrics: model_metrics.map(str::to_owned),
            // This row never reaches `snapshot`, so it proves nothing about
            // the archive directory; `false` is the conservative answer.
            no_archives: false,
        };
        // The completed Run the reader's lookup names is the Run this batch
        // ended: its card's end is the `last_completed` this batch wrote.
        let completed = Some(CompletedRun { run_id: run.to_owned(), outcome: "completed".into(), ended_at: occurred_at });
        let snapshot = agent_document(&row, row.summary_at(completed).ok()?).ok()?;
        // The meter is an estimate of the context, which is read from
        // `view_context`. Without a measured meter that read is the reader's.
        if snapshot
            .context_projection_source(row.config.as_deref(), row.config_seq, row.is_main, session, agent)
            .is_some()
        {
            return None;
        }
        snapshot
    };
    docs.finish(Some(document))
}

const SCOPE: &str = "FROM view_agent a
    JOIN view_agent m ON m.session_id = a.session_id AND m.parent_agent_id IS NULL
       AND m.creation_state = 'created' AND m.product_id = ?3
    WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.product_id = ?3
      AND (a.parent_agent_id = m.agent_id OR a.agent_id = m.agent_id) AND a.creation_state = 'created'";

fn scope(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
) -> Result<(String, i64), ObserveError> {
    let result = tx
        .prepare_cached(&format!("SELECT m.agent_id, a.rev {SCOPE}"))?
        .query_row(
            params![target.session_id, target.agent_id, product],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or(StoreError::AgentNotFound)?;
    Ok(result)
}

const AGENT_COLUMNS: &str = "a.agent_id, a.creation_state, a.status, a.rev, a.agent_rev, a.run_id,
    a.last_title, a.last_outcome, a.started_at, a.finished_at, a.last_completed, a.metadata, a.step,
    a.open_tools, a.config_request_id, a.config, a.inbox_rev, a.timeline_reset_rev,
    a.blocks IS NOT NULL, a.context_used, a.tool_sources, a.config_seq, a.parent_agent_id IS NULL,
    a.inherited_subagents, a.last_input_at, a.model_metrics,
    a.context_archive_seq = 0 AND NOT EXISTS (
        SELECT 1 FROM view_timeline c WHERE c.product_id = a.product_id AND c.session_id = a.session_id
          AND c.kind = 'context.compaction')";

struct AgentRow {
    model_metrics: Option<String>,
    agent_id: String,
    creation_state: String,
    status: String,
    rev: i64,
    timeline_reset_rev: i64,
    agent_rev: i64,
    inbox_rev: i64,
    run_id: Option<String>,
    last_title: Option<String>,
    last_outcome: Option<String>,
    started_at: Option<f64>,
    finished_at: Option<f64>,
    last_completed: Option<f64>,
    metadata: Option<String>,
    step: i64,
    open_tools: Option<String>,
    config_request_id: Option<String>,
    config: Option<String>,
    suspended: bool,
    context_used: Option<i64>,
    tool_sources: Option<String>,
    config_seq: i64,
    is_main: bool,
    inherited_subagents: Option<String>,
    last_input_at: Option<f64>,
    /// No compaction has ever archived this session: the archive directory
    /// is exactly its default, so `snapshot` need not read it. Carried by the
    /// same statement as the rest of the row, as PostgreSQL's `no_archives`
    /// and MySQL's `needs_archive_directory` are.
    no_archives: bool,
}

impl AgentRow {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::read_at(row, 0)
    }

    fn read_at(row: &Row<'_>, offset: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            agent_id: row.get(offset)?,
            creation_state: row.get(offset + 1)?,
            status: row.get(offset + 2)?,
            rev: row.get(offset + 3)?,
            agent_rev: row.get(offset + 4)?,
            run_id: row.get(offset + 5)?,
            last_title: row.get(offset + 6)?,
            last_outcome: row.get(offset + 7)?,
            started_at: row.get(offset + 8)?,
            finished_at: row.get(offset + 9)?,
            last_completed: row.get(offset + 10)?,
            metadata: row.get(offset + 11)?,
            step: row.get(offset + 12)?,
            open_tools: row.get(offset + 13)?,
            config_request_id: row.get(offset + 14)?,
            config: row.get(offset + 15)?,
            inbox_rev: row.get(offset + 16)?,
            timeline_reset_rev: row.get(offset + 17)?,
            suspended: row.get(offset + 18)?,
            context_used: row.get(offset + 19)?,
            tool_sources: row.get(offset + 20)?,
            config_seq: row.get(offset + 21)?,
            is_main: row.get(offset + 22)?,
            inherited_subagents: row.get(offset + 23)?,
            last_input_at: row.get(offset + 24)?,
            model_metrics: row.get(offset + 25)?,
            no_archives: row.get(offset + 26)?,
        })
    }

    fn summary(&self, tx: &Transaction<'_>, product_id: &str, session: &str) -> Result<AgentSummary, ObserveError> {
        // The reader names the completed Run through its card's end: the card
        // whose `ended_at` is this row's `last_completed`.
        let completed = match self.last_completed {
            Some(ended_at) => {
                let run_id = tx
                    .prepare_cached(
                        "SELECT entry_key FROM view_timeline
                 WHERE session_id = ?1 AND agent_id = ?2 AND kind = 'run'
                   AND json_extract(payload, '$.outcome') = 'completed'
                   AND json_extract(payload, '$.ended_at') = ?3 AND product_id = ?4
                 ORDER BY last_seq DESC LIMIT 1",
                    )?
                    .query_row(params![session, self.agent_id, ended_at, product_id], |row| row.get(0))
                    .optional()?
                    .ok_or(StoreError::InconsistentState)?;
                Some(CompletedRun { run_id, outcome: "completed".into(), ended_at })
            }
            None => None,
        };
        self.summary_at(completed)
    }

    /// The summary over values the caller already holds. `completed` is the Run
    /// the reader's lookup above would name; a commit that just ended a Run
    /// knows it is that Run, and reads nothing.
    fn summary_at(&self, completed: Option<CompletedRun>) -> Result<AgentSummary, ObserveError> {
        let status = match (self.creation_state.as_str(), self.status.as_str()) {
            ("dispatched", _) => AgentStatus::Dispatched,
            ("created", "idle") => AgentStatus::Idle,
            ("created", "running") => AgentStatus::Running,
            _ => return Err(StoreError::InconsistentState.into()),
        };
        let metadata = self
            .metadata
            .as_deref()
            .map(decode_public_metadata)
            .transpose()?
            .flatten();
        if self.rev < 0 || !(0..=self.rev).contains(&self.agent_rev) {
            return Err(StoreError::InconsistentState.into());
        }
        Ok(AgentSummary {
            rev: self.agent_rev,
            status,
            run_id: self.run_id.clone(),
            suspended: self.suspended,
            last_title: self.last_title.clone(),
            last_outcome: self.last_outcome.clone(),
            started_at: self.started_at,
            finished_at: self.finished_at,
            last_completed: completed,
            metadata,
        })
    }
}

fn agent_row(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
) -> Result<AgentRow, ObserveError> {
    Ok(tx
        .prepare_cached(&format!("SELECT {AGENT_COLUMNS} {SCOPE}"))?
        .query_row(
            params![target.session_id, target.agent_id, product],
            AgentRow::read,
        )
        .optional()?
        .ok_or(StoreError::AgentNotFound)?)
}

fn agent_rows(
    tx: &Transaction<'_>,
    product: &str,
    session: &str,
) -> Result<Vec<AgentRow>, ObserveError> {
    let mut query = tx.prepare_cached(&format!(
        "SELECT {AGENT_COLUMNS}
        FROM view_agent a JOIN view_agent main ON (
            main.session_id = a.session_id AND main.parent_agent_id IS NULL
            AND main.product_id = ?2 AND main.creation_state = 'created')
        WHERE a.session_id = ?1 AND a.product_id = ?2
          AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
        ORDER BY a.parent_agent_id IS NOT NULL, a.agent_id"
    ))?;
    let rows = query
        .query_map(params![session, product], AgentRow::read)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Err(StoreError::AgentNotFound.into());
    }
    Ok(rows)
}

fn subagent_snapshot_with_config(
    tx: &Transaction<'_>,
    product: &str,
    session: &str,
    agent: &str,
    watermark: ObservationWatermark,
    parent_config: Option<&str>,
) -> Result<(crate::store::observe::SubagentsSnapshot, Option<SubagentPageCursor>), ObserveError> {
    let rev = watermark.revision;
    let mut first_page = subagent_rows(tx, product, session, agent, rev, parent_config,
        crate::store::observe::DEFAULT_SUBAGENT_PAGE as i64 + 1, DirectoryRows::PageAfter(""))?;
    let after = first_page.take_opening_cursor(agent, watermark);
    let active = subagent_rows(tx, product, session, agent, rev, parent_config, i64::MAX, DirectoryRows::ActiveAfter(""))?;
    first_page.include_active(active);
    Ok((first_page, after))
}

use crate::store::observe::{DirectoryPlan, DirectoryProbe, DirectoryRows, docs::MAX_SUBAGENT_CHANGES};

fn subagent_rows(
    tx: &Transaction<'_>,
    product: &str,
    session: &str,
    agent: &str,
    rev: i64,
    parent_config: Option<&str>,
    limit: i64,
    selection: DirectoryRows<'_>,
) -> Result<crate::store::observe::SubagentsSnapshot, ObserveError> {
    let parent_config = parent_config.map(raw_fields).transpose()?;
    type ChildRow = (String, Option<String>, Option<String>, String, String, Option<String>,
        Option<String>, Option<String>, Option<f64>, Option<f64>, Option<String>, bool, i64, i64,
        Option<String>, Option<f64>, Option<f64>, Option<i64>, Option<String>, Option<String>);
    let (filter, order) = match selection {
        DirectoryRows::PageAfter(_) | DirectoryRows::ActiveAfter(_) => ("a.agent_id > ?4", "a.agent_id"),
        DirectoryRows::ChangedAfter(_) => ("a.subagent_change_rev > ?4", "a.subagent_change_rev, a.agent_id"),
        DirectoryRows::ActiveThrough(_) => ("a.subagent_change_rev <= ?4", "a.agent_id"),
    };
    let active = if matches!(selection, DirectoryRows::ActiveAfter(_) | DirectoryRows::ActiveThrough(_)) {
        "AND a.parent_agent_id IS NOT NULL AND (a.creation_state = 'dispatched' OR a.status = 'running' OR a.last_outcome IS NULL)"
    } else {
        ""
    };
    let mut query = tx.prepare_cached(&format!(
        "SELECT a.agent_id, a.definition_name, a.parent_call_id, a.creation_state, a.status,
                a.run_id, a.last_title, a.last_outcome, a.started_at, a.finished_at, a.last_reason,
                a.blocks IS NOT NULL, a.agent_rev, a.subagent_change_rev,
                a.dispatch_run, a.first_round_started_at, a.first_round_finished_at,
                a.answer_seq,
                CASE WHEN a.creation_state = 'created' AND a.status = 'idle' AND a.last_outcome = 'completed'
                     THEN (SELECT ans.payload FROM view_timeline ans
                  WHERE ans.product_id = a.product_id AND ans.session_id = a.session_id
                    AND ans.agent_id = a.agent_id AND ans.entry_key = 'card:' || a.answer_seq
                    AND ans.kind = 'model.call.content' AND ans.run_id = a.run_id) END,
                a.agent_name
         FROM view_agent a
         WHERE a.session_id = ?1 AND a.parent_agent_id = ?2 AND a.product_id = ?3
           AND a.creation_state IN ('dispatched', 'created')
           AND {filter} {active}
         ORDER BY {order} LIMIT ?5",
    ))?;
    let position: &dyn rusqlite::ToSql = match &selection {
        DirectoryRows::ChangedAfter(rev) | DirectoryRows::ActiveThrough(rev) => rev,
        DirectoryRows::PageAfter(id) | DirectoryRows::ActiveAfter(id) => id,
    };
    let rows = query
        .query_map(params![session, agent, product, position, limit], |row| {
            Ok((
                row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?,
                row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?, row.get(11)?, row.get(12)?, row.get(13)?, row.get(14)?,
                row.get(15)?, row.get(16)?, row.get(17)?,
                row.get(18)?, row.get(19)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<ChildRow>>>()?;
    let rows = rows
        .into_iter()
        .map(|(agent_id, definition_name, parent_call_id, creation_state, status, run_id,
                  last_title, last_outcome, started_at, finished_at, last_reason, suspended, agent_rev,
                  change_rev, dispatch_run, first_round_started_at, first_round_finished_at,
                  answer_seq, answer_card, agent_name)| {
            // The same state machine as the parent's own row: only an unregistered
            // dispatch reports `dispatched` (V-20).
            let status = match (creation_state.as_str(), status.as_str()) {
                ("dispatched", _) => AgentStatus::Dispatched,
                ("created", "idle") => AgentStatus::Idle,
                ("created", "running") => AgentStatus::Running,
                _ => return Err(ObserveError::Store(StoreError::InconsistentState)),
            };
            // SA-04: the finished Run's answer is the masked card its pointer names.
            // A completed Run without a pointer answered nothing (every model
            // call carried tool calls): an empty preview, never a private value.
            let result_preview = match (completed_run_id(status, last_outcome.as_deref(), run_id.as_deref()), answer_seq, answer_card) {
                (None, _, _) | (_, None, _) | (_, _, None) => String::new(),
                (Some(completed), Some(seq), Some(card)) => crate::store::observe::answer_card_preview(&card, completed, seq)
                    .map_err(ObserveError::Store)?,
            };
            Ok(crate::store::observe::SubagentRow {
                agent_id,
                definition_name,
                agent_name,
                label: None,
                parent_call_id,
                status,
                run_id,
                last_title,
                last_outcome,
                started_at,
                finished_at,
                dispatch_run: dispatch_run.as_deref().map(serde_json::from_str).transpose()
                    .map_err(|_| StoreError::InconsistentState)?,
                first_round_started_at,
                first_round_finished_at,
                last_reason,
                result_preview,
                suspended,
                agent_rev,
                change_rev,
            })
        })
        .collect::<Result<Vec<_>, ObserveError>>()?;
    Ok(crate::store::observe::SubagentsSnapshot::fold(agent, rows, parent_config.as_ref(), rev)?)
}

fn snapshot(
    tx: &Transaction<'_>,
    product_id: &str,
    session: &str,
    row: AgentRow,
) -> Result<AgentSnapshot, ObserveError> {
    let summary = row.summary(tx, product_id, session)?;
    let mut agent = agent_document(&row, summary)?;
    if agent.context_usage.is_some()
        && let Some(mut wire) = crate::store::observe::ContextWireInput::from_effective_config(
            row.config.as_deref(), row.config_seq, row.is_main, row.context_used,
            session, &agent.agent_id,
        ).ok().flatten()
    {
        let target = Target { session_id: session.to_owned(), agent_id: agent.agent_id.clone() };
        let run_id = (agent.summary.status == AgentStatus::Running)
            .then_some(agent.summary.run_id.as_deref()).flatten();
        if !row.no_archives {
            wire.compaction_archives = super::compaction::compaction_archives(tx, product_id, session, &agent.agent_id, run_id, crate::store::compaction::archive_limit(wire.prompt_config()))?;
        }
        if let Some(usage) = agent.context_usage.as_mut() {
            usage.used = wire.usage_baseline();
        }
        if wire.usage_baseline().is_some() || agent.context_usage.is_none() {
            return Ok(agent);
        }
        let fits = tx.query_row(
            "SELECT count(*) < 4096 AND coalesce(sum(bytes), 0) <= 8388608 FROM (
                SELECT octet_length(message) AS bytes FROM view_context
                WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND state = 'active' LIMIT 4096
             ) AS bounded",
            params![target.session_id, target.agent_id, product_id], |row| row.get::<_, bool>(0),
        );
        if matches!(fits, Ok(true))
            && wire.bind_resolved_tools(row.tool_sources.as_deref()).is_some()
            && let Ok(mut context) = context_snapshot(tx, product_id, &target, row.rev)
        {
            context.wire = Some(wire);
            agent.context_usage.as_mut().expect("projection requires usage").projection = Some(Box::new(context));
        }
    }
    Ok(agent)
}

fn model_summary(model: &Fields) -> Option<ModelSummary> {
    Some(ModelSummary {
        id: text(model, "id").map(str::to_owned),
        name: text(model, "name")?.to_owned(),
        provider: text(model, "provider")?.to_owned(),
        thinking_level: text(model, "thinking_level").map(str::to_owned),
    })
}

/// The public agent document over a row and its summary, with no context
/// projection: what the reader and a committing transaction build alike.
fn agent_document(row: &AgentRow, summary: AgentSummary) -> Result<AgentSnapshot, ObserveError> {
    let config = row
        .config
        .as_deref()
        .map(raw_fields)
        .transpose()?
        .unwrap_or_default();
    let catalog = crate::store::observe::catalog_observation_config(&config)?;
    let model = match catalog.as_ref() {
        Some(config) => config.get("model").and_then(Value::as_object).and_then(model_summary),
        None => config.get("model")
            .and_then(|value| raw_fields(value.get()).ok())
            .and_then(|raw| model_summary(&selected_fields(&raw, &["id", "name", "provider", "thinking_level"]))),
    };
    let permission = config
        .get("permission")
        .and_then(|value| raw_fields(value.get()).ok())
        .and_then(|raw| {
            let p = selected_fields(&raw, &["preset", "name", "presence", "attitude"]);
            Some(PermissionSummary {
                preset: text(&p, "preset").map(str::to_owned),
                name: text(&p, "name").map(str::to_owned),
                presence: text(&p, "presence")?.to_owned(),
                attitude: text(&p, "attitude")?.to_owned(),
            })
        });
    let context_used = row.context_used.map(u64::try_from).transpose()
        .map_err(|_| StoreError::InconsistentState)?;
    let context_usage = ContextUsageSummary::from_config(&config, catalog.as_ref(), context_used);
    let mut dispatched = Vec::new();
    if let Some(tools) = row.open_tools.as_deref().map(decode).transpose()? {
        for tool in tools.as_array().ok_or(StoreError::InconsistentState)? {
            if let Some(seq) = tool.get("dispatched").and_then(Value::as_u64)
                && tool.get("ended").is_some_and(Value::is_null)
            {
                let id = tool
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or(StoreError::InconsistentState)?;
                dispatched.push((seq, id.to_owned()));
            }
        }
    }
    dispatched.sort_unstable_by_key(|(seq, _)| *seq);
    let tool_call_ids = dispatched.into_iter().map(|(_, id)| id).collect();
    Ok(AgentSnapshot {
        model_metrics: crate::store::model_metrics::ModelMetrics::read(row.model_metrics.as_deref())?,
        agent_id: row.agent_id.clone(),
        last_activity_at: row.started_at.into_iter().chain(row.last_input_at).reduce(f64::max),
        summary,
        step: row.step,
        tool_call_ids,
        tool_sources: crate::store::tool_sources::ToolSourceSummaries::decode(row.tool_sources.as_deref())?.into_list(),
        inherited_subagents: InheritedSubagent::decode(row.inherited_subagents.as_deref())?,
        config_request_id: row.config_request_id.clone(),
        model,
        permission,
        workspace: crate::store::observe::WorkspaceSummary::from_config(&config),
        context_usage,
    })
}


fn observation_waits(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
    rev: i64,
    run_id: Option<&str>,
    suspended: bool,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    let mut waits = external_waits(tx, product, target, rev, run_id, suspended)?;
    let mut query = tx.prepare_cached(
        "SELECT agent_id, run_id FROM view_agent
         WHERE product_id=?1 AND session_id=?2 AND parent_agent_id=?3
           AND parent_agent_id IS NOT NULL AND creation_state='created' AND blocks IS NOT NULL ORDER BY agent_id",
    )?;
    let children = query.query_map(params![product, target.session_id, target.agent_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
    })?;
    for child in children {
        let (agent_id, run_id) = child?;
        let child = Target { session_id: target.session_id.clone(), agent_id };
        waits.add(external_waits(tx, product, &child, rev, run_id.as_deref(), true)?);
    }
    Ok(waits)
}

fn external_waits(
    tx: &Transaction<'_>, product_id: &str, target: &Target, rev: i64, run_id: Option<&str>, suspended: bool,
) -> Result<crate::store::observe::external_waits::ExternalWaits, ObserveError> {
    use crate::store::observe::external_waits::{ExternalWaits, external_keys};
    if !suspended {
        return Ok(ExternalWaits::new(rev));
    }
    let blocks = super::blocking::read_pending(tx, super::run::Target {
        session_id: &target.session_id, agent_id: &target.agent_id,
    }, product_id)?;
    let mut found = Vec::new();
    for key in external_keys(&blocks) {
        let query = format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline
                            WHERE session_id=?1 AND agent_id=?2 AND entry_key=?3 AND product_id=?4");
        for card in timeline_rows(tx, &query, params![target.session_id, target.agent_id, key, product_id])? {
            found.push((card.last_seq, card.run_id, card.fields));
        }
    }
    Ok(ExternalWaits::from_cards(rev, &target.agent_id, run_id, blocks, found)?)
}

/// The next-generation status read, over the same authorized snapshot as every
/// other observation (`read_snapshot`). One item per requested session, in
/// request order:
///
/// * a hot session the product owns: `activity` follows the Session's own
///   execution facts — any agent of this session whose Run has started and not
///   yet committed its terminal keeps the session `running`; the main agent's
///   identity is the directory's first row (the main row), never a guess;
///   `pending_block_count` counts the product-answerable blocks the session
///   still holds (human approvals and tool waits, SV-12), summed over every
///   agent of the session;
/// * an archived session the product owns: `lifecycle: "archived"`, `idle`, no
///   pending block (AR-01/AR-12 forbid archiving a session with either), and
///   the main agent's identity saved on the archive block;
/// * a cleared archive block (a purge marker, AR-04/AR-05), a session of
///   another product, or an unknown session: `not_found`. The read never
///   tells a foreign session apart from a missing one.
fn session_status_read(
    tx: &Transaction<'_>,
    product: &str,
    ids: Vec<String>,
) -> Result<Vec<SessionStatusItem>, ObserveError> {
    let mut result = Vec::with_capacity(ids.len());
    for session_id in ids {
        result.push(match session_status_read_hot(tx, product, &session_id) {
            Ok(Some(status)) => SessionStatusItem::Found(status),
            Ok(None) => match archived_status(tx, product, &session_id)? {
                Some(status) => SessionStatusItem::Found(status),
                None => SessionStatusItem::NotFound { session_id },
            },
            Err(error) => return Err(error),
        });
    }
    Ok(result)
}

/// The hot-session answer. `Ok(None)` means the session has no hot directory
/// this product may read, which is the caller's cue to look at the archive.
fn session_status_read_hot(
    tx: &Transaction<'_>,
    product: &str,
    session_id: &str,
) -> Result<Option<SessionStatusRead>, ObserveError> {
    let rows = match agent_rows(tx, product, session_id) {
        Ok(rows) => rows,
        Err(ObserveError::Store(StoreError::AgentNotFound)) => return Ok(None),
        Err(error) => return Err(error),
    };
    // An archive marker shadows the hot directory. Packed blocks still name
    // the session, but a cleared marker has no public session behind it.
    let archive: Option<bool> = tx
        .prepare_cached(
            "SELECT max(payload IS NOT NULL) FROM archive_block WHERE session_id = ?1 AND product_id = ?2",
        )?
        .query_row(params![session_id, product], |row| row.get(0))?;
    if archive == Some(false) {
        return Ok(None);
    }
    if archive == Some(true) {
        let main = rows
            .iter()
            .find(|row| row.is_main)
            .map(|row| row.agent_id.clone())
            .ok_or(ObserveError::Store(StoreError::InconsistentState))?;
        return Ok(Some(SessionStatusRead::archived(session_id.to_owned(), main)));
    }
    let (main, children) = rows
        .split_first()
        .filter(|(main, _)| main.is_main)
        .ok_or(ObserveError::Store(StoreError::InconsistentState))?;
    let waits = |row: &AgentRow| {
        let target = Target { session_id: session_id.to_owned(), agent_id: row.agent_id.clone() };
        external_waits(tx, product, &target, row.rev, row.run_id.as_deref(), row.suspended)
    };
    let mut status = SessionStatusRead::active(
        session_id.to_owned(),
        main.agent_id.clone(),
        main.rev,
        main.started_at.into_iter().chain(main.last_input_at).reduce(f64::max),
        main.summary(tx, product, session_id)?,
        waits(main)?,
    );
    for child in children {
        status.include_child(child.summary_at(None)?.status, waits(child)?);
    }
    Ok(Some(status))
}

/// Read the main identity saved when the session was archived.
fn archived_status(
    tx: &Transaction<'_>,
    product: &str,
    session_id: &str,
) -> Result<Option<SessionStatusRead>, ObserveError> {
    let (packed, main, main_count): (bool, Option<String>, i64) = tx.prepare_cached(
        "SELECT count(*) > 0, max(CASE WHEN is_main THEN agent_id END),
                count(CASE WHEN is_main THEN 1 END)
         FROM archive_block
         WHERE product_id = ?1 AND session_id = ?2 AND payload IS NOT NULL",
    )?.query_row(params![product, session_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    match (packed, main, main_count) {
        (false, None, 0) => Ok(None),
        (true, Some(main), 1) => Ok(Some(SessionStatusRead::archived(session_id.to_owned(), main))),
        _ => Err(StoreError::InconsistentState.into()),
    }
}

// This storage materialization budget is separate from the encoded SSE frame limit.
const MAX_INBOX_SNAPSHOT_ROWS: i64 = 512;
const MAX_INBOX_SNAPSHOT_RAW_BYTES: i64 = 2 * 1024 * 1024;

fn inbox_snapshot(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    rev: i64,
) -> Result<InboxSnapshot, ObserveError> {
    // Seek this agent through the inbox identity index. Prove the whole scope fits
    // before ordering or loading any bodies. SQLite can calculate octet_length
    // of a TEXT column from its record header without reading its overflow pages.
    let (count, bytes): (i64, i64) = tx
        .prepare_cached(
            "SELECT count(*), coalesce(sum(bytes), 0) FROM (
            SELECT octet_length(kind) + octet_length(title) + octet_length(body)
                 + octet_length(request_id) + coalesce(octet_length(metadata), 0)
                 + coalesce(octet_length(origin), 0) AS bytes
            FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4 LIMIT ?3
         )",
        )?
        .query_row(
            params![
                target.session_id,
                target.agent_id,
                MAX_INBOX_SNAPSHOT_ROWS + 1,
                product_id,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
    if count > MAX_INBOX_SNAPSHOT_ROWS || bytes > MAX_INBOX_SNAPSHOT_RAW_BYTES {
        return Err(ObserveError::FrameTooLarge);
    }
    let mut query = tx.prepare_cached(
        "SELECT i.arrival, i.received_at, i.kind, i.title, i.body, i.request_id, i.metadata, i.attachments,
                i.origin, coalesce(i.requested_wake, i.wake), i.compaction_intent, i.input_format
         FROM inbox i
         WHERE i.session_id = ?1 AND i.agent_id = ?2 AND i.product_id = ?4 AND i.kind <> 'system_notice'
         ORDER BY i.arrival LIMIT ?3",
    )?;
    let mut rows = query.query(params![target.session_id, target.agent_id, count, product_id])?;
    let mut items = Vec::with_capacity(count as usize);
    while let Some(row) = rows.next()? {
        let kind: String = row.get(2)?;
        let title: String = row.get(3)?;
        let content: String = row.get(4)?;
        let metadata: Option<String> = row.get(6)?;
        let attachments: Option<String> = row.get(7)?;
        let origin: Option<String> = row.get(8)?;
        let origin = if let Some(raw) = origin {
            let category = crate::store::InternalInboxKind::from_stored(&kind)?;
            let (_, origin) = super::delivery_intake::decode_origin(category, row.get(9)?, &raw)?;
            Some(origin)
        } else {
            None
        };
        let compaction_intent = row.get(10)?;
        let compact = crate::store::admission::is_pending_compaction(row.get(11)?, compaction_intent);
        let public_title = title;
        let public_content = inbox_content(&content, compact);
        items.push(InboxItem {
            arrival: row.get(0)?,
            received_at: row.get(1)?,
            kind: if compact { "compact".into() } else { kind },
            title: public_title,
            content: public_content,
            request_id: row.get(5)?,
            compaction_intent,
            origin,
            metadata: metadata
                .as_deref()
                .map(decode_public_metadata)
                .transpose()?
                .flatten(),
            attachments: crate::store::admission::images::decode_images(attachments.as_deref())?,
        });
    }
    Ok(InboxSnapshot { rev, items })
}

const TIMELINE_COLUMNS: &str = "seq, idx, entry_key, last_seq, rev, run_id, step, kind, payload";

#[derive(Clone)]
struct CardRow {
    coordinate: TimelineCoordinate,
    entry_key: String,
    last_seq: i64,
    rev: i64,
    run_id: Option<String>,
    step: Option<i64>,
    kind: TimelineKind,
    fields: Fields,
}

fn timeline_rows(
    tx: &Transaction<'_>,
    sql: &str,
    bindings: impl rusqlite::Params,
) -> Result<Vec<CardRow>, ObserveError> {
    let mut query = tx.prepare_cached(sql)?;
    let mut rows = query.query(bindings)?;
    let mut cards = Vec::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(7)?;
        let fields: String = row.get(8)?;
        let kind = TimelineKind::parse(&kind)?;
        let entry_key: String = row.get(2)?;
        let run_id: Option<String> = row.get(5)?;
        let fields = decode_timeline_card(kind, run_id.as_deref(), &entry_key, &fields)?;
        cards.push(CardRow {
            coordinate: TimelineCoordinate {
                seq: row.get(0)?,
                idx: row.get(1)?,
            },
            entry_key,
            last_seq: row.get(3)?,
            rev: row.get(4)?,
            run_id,
            step: row.get(6)?,
            kind,
            fields,
        });
    }
    Ok(cards)
}

fn read_session_timeline(
    tx: &Transaction<'_>,
    product: &str,
    session_id: String,
    limit: usize,
    before: Option<Option<TimelineCoordinate>>,
) -> Result<SessionTimelinePage, ObserveError> {
    let agent = tx.prepare_cached(&format!(
        "SELECT {AGENT_COLUMNS} FROM view_agent AS a
         WHERE a.session_id = ?1 AND a.product_id = ?2
           AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
           AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)"
    ))?.query_row(params![session_id, product], AgentRow::read)
        .optional()?.ok_or(StoreError::AgentNotFound)?;
    let target = Target { session_id, agent_id: agent.agent_id.clone() };
    let watermark = ObservationWatermark::checked(agent.rev, agent.timeline_reset_rev)?;
    let mut page = session_timeline_cards(tx, product, &target, limit, before.flatten(), watermark.revision)?;
    if before.is_none() {
        page.opening = Some(session_timeline_opening(tx, product, &target, target.agent_id.clone(), None, agent, watermark)?);
    }
    Ok(page)
}

fn session_observation_agent(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
    main_agent_id: &str,
) -> Result<(AgentRow, Option<Fields>), ObserveError> {
    let (agent, metadata): (AgentRow, Option<String>) = tx.prepare_cached(&format!(
        "SELECT main.metadata, {AGENT_COLUMNS} FROM view_agent AS a
         LEFT JOIN view_agent AS main ON main.product_id = a.product_id AND main.session_id = a.session_id
             AND main.agent_id = ?4 AND main.agent_id <> a.agent_id
         WHERE a.product_id = ?1 AND a.session_id = ?2 AND a.agent_id = ?3",
    ))?.query_row(params![product, target.session_id, target.agent_id, main_agent_id], |row| {
        Ok((AgentRow::read_at(row, 1)?, row.get(0)?))
    })?;
    let session_metadata = metadata.as_deref().map(decode_public_metadata).transpose()?.flatten();
    Ok((agent, session_metadata))
}

fn session_timeline_opening(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
    main_agent_id: String,
    session_metadata: Option<Fields>,
    agent: AgentRow,
    watermark: ObservationWatermark,
) -> Result<SessionTimelineOpening, ObserveError> {
    let inbox = inbox_snapshot(tx, product, target, agent.inbox_rev)?;
    let (subagents, subagents_after) = if agent.is_main {
        subagent_snapshot_with_config(tx, product, &target.session_id, &target.agent_id, watermark, agent.config.as_deref())?
    } else {
        (crate::store::observe::SubagentsSnapshot { rev: 0, items: Vec::new() }, None)
    };
    let pending_blocks = observation_waits(tx, product, target, agent.rev, agent.run_id.as_deref(), agent.suspended)?;
    Ok(SessionTimelineOpening {
        main_agent_id,
        session_metadata,
        agent: snapshot(tx, product, &target.session_id, agent)?,
        subagents,
        subagents_after,
        inbox,
        pending_blocks,
        watermark,
    })
}

fn session_timeline_cards(
    tx: &Transaction<'_>,
    product: &str,
    target: &Target,
    limit: usize,
    before: Option<TimelineCoordinate>,
    revision: i64,
) -> Result<SessionTimelinePage, ObserveError> {
    let row_limit = i64::try_from(limit + 1).map_err(|_| ObserveError::InvalidArgument)?;
    let mut cards = match before {
        Some(coordinate) => timeline_rows(
            tx,
            &format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline
                     WHERE session_id = ?1 AND agent_id = ?2 AND (seq, idx) < (?3, ?4) AND product_id = ?6
                     ORDER BY seq DESC, idx DESC LIMIT ?5"),
            params![target.session_id, target.agent_id, coordinate.seq, coordinate.idx, row_limit, product],
        )?,
        None => timeline_rows(
            tx,
            &format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline
                     WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4
                     ORDER BY seq DESC, idx DESC LIMIT ?3"),
            params![target.session_id, target.agent_id, row_limit, product],
        )?,
    };
    let has_more = cards.len() > limit;
    cards.truncate(limit);
    cards.reverse();
    let next = has_more.then(|| cards[0].coordinate);
    let items = cards.into_iter()
        .map(|card| public_entry(target, card, revision))
        .collect::<Result<_, _>>()?;
    Ok(SessionTimelinePage { opening: None, items, before: next, complete_run_ids: Vec::new() })
}

fn timeline_page(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    rev: i64,
    runs: usize,
    input_before: Option<Option<TimelineCoordinate>>,
    expanded: usize,
) -> Result<Timeline, ObserveError> {
    let mut cards = if let Some(Some(before)) = input_before {
        timeline_rows(
            tx,
            &format!(
                "SELECT {TIMELINE_COLUMNS} FROM view_timeline
            WHERE session_id = ?1 AND agent_id = ?2 AND kind = 'run' AND (seq, idx) < (?3, ?4)
              AND product_id = ?6
            ORDER BY seq DESC, idx DESC LIMIT ?5"
            ),
            params![
                target.session_id,
                target.agent_id,
                before.seq,
                before.idx,
                runs as i64 + 1,
                product_id,
            ],
        )?
    } else {
        timeline_rows(tx, &format!("SELECT {TIMELINE_COLUMNS} FROM view_timeline
            WHERE session_id = ?1 AND agent_id = ?2 AND kind = 'run' AND product_id = ?4
            ORDER BY seq DESC, idx DESC LIMIT ?3"),
            params![target.session_id, target.agent_id, runs as i64 + 1, product_id])?
    };
    let has_more = cards.len() > runs;
    cards.truncate(runs);
    cards.reverse();
    let before = has_more.then(|| cards[0].coordinate);
    let mut complete = Vec::new();
    let mut collapsed = Vec::new();
    let expanded_from = cards.len().saturating_sub(expanded);
    for (idx, card) in cards.iter().enumerate() {
        if idx >= expanded_from || card.fields.get("outcome").is_none_or(Value::is_null) {
            complete.push(card.entry_key.as_str());
        } else {
            let request = card
                .fields
                .get("trigger")
                .and_then(|value| value.get("request_id"))
                .and_then(Value::as_str);
            let trigger_seq = card.fields.get("trigger_input_seq").and_then(Value::as_i64);
            collapsed.push((card.entry_key.as_str(), trigger_seq, request));
        }
    }
    let mut by_run: BTreeMap<String, Vec<TimelineEntry>> = BTreeMap::new();
    let mut process = expanded_rows(tx, product_id, target, &complete)?;
    process.extend(collapsed_rows(tx, product_id, target, &collapsed)?);
    for entry in public_entries(target, process, rev)? {
        let run = entry.run_id.clone().ok_or(StoreError::InconsistentState)?;
        by_run.entry(run).or_default().push(entry);
    }
    let mut groups = Vec::with_capacity(cards.len() + 1);
    if !cards.is_empty() || input_before.is_none() {
        let loose = loose_rows(tx, product_id, target, before, input_before.flatten())?;
        if !loose.is_empty() {
            groups.push(TimelineGroup {
                run: None,
                items: public_entries(target, loose, rev)?,
            });
        }
    }
    for card in cards {
        let items = by_run.remove(&card.entry_key).unwrap_or_default();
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
        before,
        expanded,
        agent: None,
    })
}

fn timeline_run(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    run_id: &str,
    rev: i64,
) -> Result<Timeline, ObserveError> {
    let mut card = timeline_rows(
        tx,
        &format!(
            "SELECT {TIMELINE_COLUMNS} FROM view_timeline
        WHERE session_id = ?1 AND agent_id = ?2 AND entry_key = ?3 AND product_id = ?4 AND kind = 'run'"
        ),
        params![target.session_id, target.agent_id, run_id, product_id],
    )?;
    let card = card.pop().ok_or(ObserveError::RunNotFound)?;
    let rows = expanded_rows(tx, product_id, target, &[run_id])?;
    Ok(Timeline::Run {
        rev,
        run: public_entry(target, card, rev)?,
        items: public_entries(target, rows, rev)?,
    })
}

fn expanded_rows(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    runs: &[&str],
) -> Result<Vec<CardRow>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    timeline_rows(
        tx,
        &format!(
            "SELECT {TIMELINE_COLUMNS} FROM view_timeline
        WHERE session_id = ?1 AND agent_id = ?2 AND kind <> 'run'
          AND run_id IN (SELECT value FROM json_each(?3)) AND product_id = ?4 ORDER BY seq, idx"
        ),
        params![target.session_id, target.agent_id, json!(runs).to_string(), product_id],
    )
}

// Old Run cards lack the coordinate. Their opening input is the earliest matching card.
// New cards use the stored coordinate, which is independent of the product request number.
fn collapsed_rows(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    runs: &[(&str, Option<i64>, Option<&str>)],
) -> Result<Vec<CardRow>, ObserveError> {
    if runs.is_empty() {
        return Ok(Vec::new());
    }
    // Index probes return the triggering input and the actual tail, in SQL. A previous
    // model body is never substituted when the tail is a tool or another input.
    timeline_rows(
        tx,
        &format!(
            "WITH selection AS (
          SELECT json_extract(value, '$[0]') AS run, json_extract(value, '$[1]') AS trigger_seq,
                 json_extract(value, '$[2]') AS request FROM json_each(?3)
        ), chosen AS (
          SELECT item.rowid FROM selection s JOIN view_timeline item
             ON item.session_id = ?1 AND item.agent_id = ?2 AND item.product_id = ?4 AND item.run_id = s.run
            AND item.idx = 0 AND item.kind IN ('input.received', 'inbox.message')
            AND item.seq = COALESCE(s.trigger_seq, (
                SELECT old.seq FROM view_timeline old
                WHERE old.session_id = ?1 AND old.agent_id = ?2 AND old.product_id = ?4
                  AND old.run_id = s.run AND old.request_id = s.request
                  AND old.kind IN ('input.received', 'inbox.message') ORDER BY old.seq, old.idx LIMIT 1
            ))
          UNION
          SELECT item.rowid FROM selection s
          CROSS JOIN view_timeline item
          WHERE item.session_id = ?1 AND item.agent_id = ?2 AND item.product_id = ?4 AND item.run_id = s.run
            AND item.kind <> 'run' AND item.kind = 'tools.resolved'
          UNION
          SELECT tail.rowid FROM selection s JOIN view_timeline tail ON tail.rowid = (
             SELECT rowid FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?4
               AND run_id = s.run AND kind <> 'run' ORDER BY seq DESC, idx DESC LIMIT 1
          ) WHERE tail.kind = 'model.call.content'
        ) SELECT {TIMELINE_COLUMNS} FROM view_timeline WHERE rowid IN (SELECT rowid FROM chosen)
          ORDER BY seq, idx"
        ),
        params![target.session_id, target.agent_id, json!(runs).to_string(), product_id],
    )
}

fn loose_rows(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    start: Option<TimelineCoordinate>,
    end: Option<TimelineCoordinate>,
) -> Result<Vec<CardRow>, ObserveError> {
    // No upper bound uses a predicate that is true even at (i64::MAX, i64::MAX).
    let lower = start.unwrap_or(TimelineCoordinate { seq: 0, idx: 0 });
    let sql = format!(
        "SELECT {TIMELINE_COLUMNS} FROM view_timeline
        WHERE session_id = ?1 AND agent_id = ?2 AND run_id IS NULL AND kind <> 'run'
          AND (seq, idx) >= (?3, ?4) AND product_id = ?5{} ORDER BY seq, idx",
        if end.is_some() {
            " AND (seq, idx) < (?6, ?7)"
        } else {
            ""
        }
    );
    if let Some(end) = end {
        timeline_rows(
            tx,
            &sql,
            params![
                target.session_id,
                target.agent_id,
                lower.seq,
                lower.idx,
                product_id,
                end.seq,
                end.idx
            ],
        )
    } else {
        timeline_rows(
            tx,
            &sql,
            params![target.session_id, target.agent_id, lower.seq, lower.idx, product_id],
        )
    }
}

fn public_entries(
    target: &Target,
    cards: Vec<CardRow>,
    rev: i64,
) -> Result<Vec<TimelineEntry>, ObserveError> {
    cards.into_iter().map(|card| public_entry(target, card, rev)).collect()
}

fn public_entry(
    target: &Target,
    mut card: CardRow,
    rev: i64,
) -> Result<TimelineEntry, ObserveError> {
    if card.rev < 0
        || card.rev > rev
        || (card.kind == TimelineKind::Run && card.run_id.as_deref() != Some(&card.entry_key))
    {
        return Err(StoreError::InconsistentState.into());
    }
    let replaces = card
        .fields
        .remove("replaces")
        .map(|value| serde_json::from_value(value).map_err(|_| StoreError::InconsistentState))
        .transpose()?
        .unwrap_or_default();
    validate_tool_card(card.kind, card.run_id.as_deref(), &card.entry_key, card.last_seq, &mut card.fields)?;
    Ok(TimelineEntry {
        agent_id: target.agent_id.clone(),
        coordinate: card.coordinate,
        entry_key: card.entry_key,
        last_seq: card.last_seq,
        rev: card.rev,
        run_id: card.run_id,
        step: card.step,
        kind: card.kind,
        replaces,
        payload: timeline_fields(card.kind, &card.fields),
    })
}

fn journal_page(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    limit: usize,
    before: Option<i64>,
) -> Result<JournalPage, ObserveError> {
    use crate::store::observe::{
        MAX_DEBUG_JOURNAL_PAGE_BYTES, MAX_DEBUG_JOURNAL_ROW_BYTES, expanded_journal_fields, oversized_journal_fields,
    };

    // The read budget is enforced in SQL so neither the transport nor this process ever
    // carries more than the page allows for fact bodies:
    //  * `candidate` selects at most `limit + 1` rows by `seq DESC` and, for each, the bytes its
    //    committed body would add to the page. A body over the row budget contributes 0: it is
    //    returned as the `too_large` placeholder below, not as its bytes.
    //  * `running_bytes` is that contribution accumulated from the top of the page (a window,
    //    not GROUP BY, so every row keeps its own value). `over_page` is set on the first row that
    //    would push the page past the byte budget and on every row after it; the reader stops
    //    there and continues from the previous row, so that row opens the next page unchanged.
    //  * Only the outer SELECT touches `content`, and only for rows inside both budgets.
    //    SQLite computes `octet_length` of a TEXT column from the record header, so an oversized
    //    body's overflow pages are never read (`length` would count characters and decode them).
    let (row_budget, page_budget) = (MAX_DEBUG_JOURNAL_ROW_BYTES as i64, MAX_DEBUG_JOURNAL_PAGE_BYTES as i64);
    let cursor = if before.is_some() { "AND seq < ?7" } else { "" };
    let sql = format!(
        "WITH candidate AS (
            SELECT seq, type, run_id, step, source_key, occurred_at, format_version, content_digest,
                   octet_length(content) AS body_bytes
            FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?6 {cursor}
            ORDER BY seq DESC LIMIT ?3
        ), budgeted AS (
            SELECT *, SUM(CASE WHEN body_bytes <= ?4 THEN body_bytes ELSE 0 END)
                       OVER (ORDER BY seq DESC ROWS UNBOUNDED PRECEDING) AS running_bytes
            FROM candidate
        )
        SELECT b.seq, b.type, b.run_id, b.step, b.source_key, b.occurred_at,
               b.format_version, b.content_digest, j.content, b.running_bytes > ?5 AS over_page
        FROM budgeted b LEFT JOIN journal j
          ON j.session_id = ?1 AND j.agent_id = ?2 AND j.product_id = ?6 AND j.seq = b.seq
         AND b.running_bytes <= ?5 AND b.body_bytes <= ?4
        ORDER BY b.seq DESC"
    );
    let mut query = tx.prepare_cached(&sql)?;
    let mut rows = match before {
        Some(before) => query.query(params![target.session_id, target.agent_id,
            limit as i64 + 1, row_budget, page_budget, product_id, before])?,
        None => query.query(params![target.session_id, target.agent_id,
            limit as i64 + 1, row_budget, page_budget, product_id])?,
    };
    let mut body_bytes = 0;
    let mut items = Vec::with_capacity(limit);
    while let Some(row) = rows.next()? {
        // The row limit and the byte budget both end the page before this row. The cursor is
        // the last returned row, so this row opens the next page unchanged. SQL guarantees a
        // budgeted row can never be the first of a page (its own bytes are within the budget),
        // hence `last()` is Some here; `limit` is positive by `JournalWindow::bounded`.
        if items.len() == limit || row.get::<_, bool>(9)? {
            let next_before_seq = items.last().map(|row: &JournalRow| row.seq);
            return Ok(JournalPage { items, next_before_seq });
        }
        let kind: String = row.get(1)?;
        let seq: i64 = row.get(0)?;
        let raw: Option<String> = row.get(8)?;
        let digest: String = row.get(7)?;
        let (row_bytes, (kind, payload)) = match raw {
            Some(raw) => {
                let source = journal_source(&kind, &checked_fields(&raw, &digest, row.get(6)?)?);
                if kind == "tools.resolved" {
                    let expanded = super::run::expand_tool_sources(tx, super::run::Target {
                        session_id: &target.session_id, agent_id: &target.agent_id,
                    }, product_id, seq.try_into().map_err(|_| StoreError::InconsistentState)?, Value::Object(source))?;
                    expanded_journal_fields(&kind, expanded)?
                } else {
                    (raw.len(), journal_fields(&kind, source)?)
                }
            }
            // NULL with `over_page` false is an oversized body withheld by SQL. Its type is kept.
            None => (0, oversized_journal_fields(&kind)?),
        };
        if body_bytes + row_bytes > MAX_DEBUG_JOURNAL_PAGE_BYTES {
            let next_before_seq = items.last().map(|row: &JournalRow| row.seq);
            return Ok(JournalPage { items, next_before_seq });
        }
        body_bytes += row_bytes;
        items.push(JournalRow {
            seq,
            kind,
            run_id: row.get(2)?,
            step: row.get(3)?,
            source_key: row.get(4)?,
            occurred_at: row.get(5)?,
            payload,
        });
    }
    Ok(JournalPage {
        items,
        next_before_seq: None,
    })
}

fn context_source_cards(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
) -> Result<Vec<ContextSourceCard>, ObserveError> {
    let mut query = tx.prepare_cached(
        "WITH newest AS (
             SELECT seq, idx, entry_key FROM view_timeline
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3 AND kind = 'run'
             ORDER BY seq DESC, idx DESC LIMIT 4
         ), recent AS (
             SELECT seq, idx, entry_key FROM newest ORDER BY seq DESC, idx DESC LIMIT 3
         )
         SELECT seq, idx, entry_key, run_id, last_seq, kind,
                CASE WHEN kind IN ('model.call.tool_call', 'tool.dispatched', 'tool.ended')
                     THEN json_extract(payload, '$.call_id') END
         FROM view_timeline
         WHERE product_id = ?1 AND session_id = ?2 AND agent_id = ?3
           AND kind IN ('input.received', 'inbox.message', 'model.call.content',
                        'model.call.tool_call', 'tool.dispatched', 'tool.ended')
           AND (run_id IN (SELECT entry_key FROM recent) OR
                (run_id IS NULL AND ((SELECT count(*) FROM newest) < 4 OR
                 (seq, idx) >= (SELECT seq, idx FROM recent ORDER BY seq, idx LIMIT 1))))
         ORDER BY seq, idx",
    )?;
    let mut rows = query.query(params![product_id, target.session_id, target.agent_id])?;
    let mut cards = Vec::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(5)?;
        cards.push(ContextSourceCard {
            coordinate: TimelineCoordinate { seq: row.get(0)?, idx: row.get(1)? },
            entry_key: row.get(2)?,
            run_id: row.get(3)?,
            last_seq: row.get(4)?,
            kind: TimelineKind::parse(&kind)?,
            call_id: row.get(6)?,
        });
    }
    Ok(cards)
}

fn context_snapshot(
    tx: &Transaction<'_>,
    product_id: &str,
    target: &Target,
    rev: i64,
) -> Result<ContextSnapshot, ObserveError> {
    let mut query = tx.prepare_cached(
        "SELECT entry_key, message, seq FROM view_context
         WHERE session_id = ?1 AND agent_id = ?2 AND product_id = ?3 AND state = 'active'
         ORDER BY json_extract(message, '$.role') <> 'summary-info', seq, idx",
    )?;
    let mut rows = query.query(params![target.session_id, target.agent_id, product_id])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let raw: Option<String> = row.get(1)?;
        if let Some(entry) = ContextEntry::from_stored(
            row.get(0)?,
            row.get(2)?,
            raw.as_deref(),
        )? {
            entries.push(entry);
        }
    }
    Ok(ContextSnapshot::new(rev, entries))
}

fn decode(raw: &str) -> Result<Value, StoreError> {
    serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)
}

fn text<'a>(source: &'a Fields, key: &str) -> Option<&'a str> {
    source.get(key).and_then(Value::as_str)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use rusqlite::trace::{TraceEvent, TraceEventCodes};

    use super::*;

    #[tokio::test]
    async fn cold_process_history_does_not_increase_directory_read_work() {
        use crate::store::{
            CreateSessionWithBackground, CreationBackground, NewSession, SessionAdmission,
            background_process::BackgroundProcessKey,
            process_reads::{PROCESS_DIRECTORY_PAGE, ProcessDirectoryRead, ProcessDirectoryResult, ProcessReadStore},
        };
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("process-directory.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let mut writer = rusqlite::Connection::open(path).unwrap();
        writer.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('owner', 'fixture', 'fixture', 'fixture')",
            [],
        ).unwrap();
        let SessionAdmission::Created(session) = provider.create_session_current(NewSession {
            product: owner(), request_id: "process-directory", main_agent_id: "main", metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("expected a new session") };
        let key = BackgroundProcessKey {
            product_id: "owner".into(), session_id: session.clone(), agent_id: "main".into(),
            process_id: "fixture-process".into(),
        };
        let samples = Arc::new(AtomicUsize::new(0));
        {
            let mut observations = provider.observations.store.lock().await;
            let reader = observations.connection_mut();
            reader.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
                _ => Authorization::Allow,
            })).unwrap();
            assert!(reader.prepare("SELECT seq FROM journal").is_err());
            let observed = Arc::clone(&samples);
            reader.progress_handler(10, Some(move || {
                observed.fetch_add(1, Ordering::Relaxed);
                false
            })).unwrap();
        }
        writer.execute(
            "UPDATE view_agent SET process_directory_rev = 2
             WHERE product_id = 'owner' AND session_id = ?1 AND agent_id = 'main'",
            [&session],
        ).unwrap();

        let auth = ObserveAuthorization::Request(owner());
        let mut work = Vec::new();
        for (first, last) in [(1001, 1136), (1, 1000)] {
            let write = writer.transaction().unwrap();
            write.execute(
                "WITH RECURSIVE n(i) AS (VALUES (?2) UNION ALL SELECT i + 1 FROM n WHERE i < ?3)
                 INSERT INTO view_process_directory (
                     product_id, session_id, agent_id, process_id, device_id, call_id,
                     note, log_path, start_seq, registered_at, registered, outcome, rev
                 )
                 SELECT 'owner', ?1, 'main', 'fixture-process', 'fixture-device',
                     printf('call-%04d', i), 'Fixture process', printf('/fixture/log-%04d', i),
                     i, i, 0, 'completed', CASE WHEN i = 1136 THEN 2 ELSE 1 END
                 FROM n",
                params![session, first, last],
            ).unwrap();
            write.commit().unwrap();

            samples.store(0, Ordering::Relaxed);
            let ProcessDirectoryResult::Open { position, registered, history } =
                provider.process_directory(auth, &session, ProcessDirectoryRead::Open).await.unwrap()
                else { panic!("expected a directory opening") };
            let open = samples.swap(0, Ordering::Relaxed);
            assert!(registered.entries.is_empty());
            assert_eq!(history.entries.len(), PROCESS_DIRECTORY_PAGE as usize);
            assert_eq!(history.entries[0].record.call_id, "call-1136");
            assert_eq!(history.before, Some(1073));

            let ProcessDirectoryResult::Page(page) = provider.process_directory(
                auth, &session, ProcessDirectoryRead::Page {
                    generation: position.generation, registered: false, before: 1073,
                },
            ).await.unwrap() else { panic!("expected a history page") };
            let page_work = samples.swap(0, Ordering::Relaxed);
            assert_eq!(page.entries.len(), PROCESS_DIRECTORY_PAGE as usize);
            assert_eq!(page.entries[0].record.call_id, "call-1072");
            assert_eq!(page.entries.last().unwrap().record.call_id, "call-1009");

            let ProcessDirectoryResult::Changes { entries, .. } = provider.process_directory(
                auth, &session, ProcessDirectoryRead::Changes { generation: position.generation, after: 1 },
            ).await.unwrap() else { panic!("expected a directory change") };
            let changes = samples.swap(0, Ordering::Relaxed);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].record.call_id, "call-1136");

            let source = provider.process_log_source(auth, &key, Some("call-1001")).await.unwrap().unwrap();
            let log = samples.swap(0, Ordering::Relaxed);
            assert_eq!(source.identity.call_id, "call-1001");
            assert_eq!(source.log_path.as_deref(), Some("/fixture/log-1001"));
            work.push([open, page_work, changes, log]);
        }
        eprintln!("SQLite VM samples (10 instructions per sample), short/long: {work:?}");
        for (short, long) in work[0].into_iter().zip(work[1]) {
            assert!(long <= short + 5, "cold history increased read work: {work:?}");
        }
    }

    #[tokio::test]
    async fn cold_subagent_history_does_not_increase_directory_read_work() {
        use crate::store::{
            CreateSessionWithBackground, CreationBackground, NewSession, SessionAdmission,
            observe::docs::CommittedDocsStore,
        };
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("directory.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let writer = rusqlite::Connection::open(path).unwrap();
        writer.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('owner', 'fixture', 'fixture', 'fixture')", [],
        ).unwrap();
        let operations = Arc::new(AtomicUsize::new(0));
        {
            let mut observations = provider.observations.store.lock().await;
            let reader = observations.connection_mut();
            reader.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
                _ => Authorization::Allow,
            })).unwrap();
            let observed = Arc::clone(&operations);
            reader.progress_handler(100, Some(move || {
                observed.fetch_add(1, Ordering::Relaxed);
                false
            })).unwrap();
            assert!(reader.prepare("SELECT seq FROM journal").is_err());
        }

        let mut work = Vec::new();
        for (request_id, cold_children) in [("short", 72), ("long", 1072)] {
            let SessionAdmission::Created(session) = provider.create_session_current(NewSession {
                product: owner(), request_id, main_agent_id: "main", metadata: None,
            }, CreationBackground::default()).await.unwrap() else { panic!("expected a new session") };
            writer.execute(
                "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?2)
                 INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, parent_call_id,
                     definition_name, creation_state, status, last_outcome, folded_through,
                     rev, agent_rev, inbox_rev, subagent_change_rev)
                 SELECT 'owner', ?1, printf('child-%04d', i), 'main', printf('call-%04d', i),
                     'reader', 'created', 'idle', 'completed', 1, 1, 1, 0, 1 FROM n",
                params![session, cold_children],
            ).unwrap();
            writer.execute(
                "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, parent_call_id,
                     definition_name, creation_state, status, run_id, folded_through,
                     rev, agent_rev, inbox_rev, subagent_change_rev)
                 VALUES ('owner', ?1, 'z-active', 'main', 'active-call', 'reader',
                     'created', 'running', 'active-run', 1, 2, 2, 0, 2)",
                [&session],
            ).unwrap();
            writer.execute(
                "UPDATE view_agent SET rev = 2 WHERE product_id = 'owner' AND session_id = ?1 AND agent_id = 'main'",
                [&session],
            ).unwrap();

            operations.store(0, Ordering::Relaxed);
            let target = SessionObservationTarget { session_id: &session, agent_id: None };
            let SessionHistoryRead::Page { page, .. } = provider
                .session_observation_history(owner(), target, 20, 3, None).await.unwrap()
                else { panic!("expected an opening page") };
            let opening_work = operations.swap(0, Ordering::Relaxed);
            let opening = page.opening.unwrap();
            assert_eq!(opening.subagents.items.len(), crate::store::observe::DEFAULT_SUBAGENT_PAGE + 1);
            assert_eq!(opening.subagents.items.last().unwrap().agent_id, "z-active");
            let page = provider.session_subagents(owner(), &session, 5, opening.subagents_after)
                .await.unwrap().unwrap();
            let paging_work = operations.swap(0, Ordering::Relaxed);
            assert_eq!(page.items.first().unwrap().agent_id, "child-0064");
            assert_eq!(page.items.last().unwrap().agent_id, "child-0068");
            let target = ObserveTarget { session_id: &session, agent_id: "main" };
            let bytes = provider.committed_docs("owner", target, 1, 2).await.unwrap().encode().unwrap();
            let update_work = operations.swap(0, Ordering::Relaxed);
            let update: Value = serde_json::from_slice(&bytes).unwrap();
            let [child] = update["docs"]["subagents"].as_array().unwrap().as_slice()
                else { panic!("exactly one child changed") };
            assert_eq!(child["item"]["agent_id"], "z-active");
            work.push([opening_work, paging_work, update_work]);
        }
        eprintln!("SQLite VM instruction samples (100 instructions per sample), short/long: {work:?}");
        for (short, long) in work[0].into_iter().zip(work[1]) {
            assert!(long <= short + 3, "cold rows increased the read work: {work:?}");
        }
    }

    #[tokio::test]
    async fn sidebar_activity_reads_input_and_run_times_without_journal_access() {
        use crate::store::{
            CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission, NewSession,
            PreparedUserMessage, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
        };
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("activity.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let writer = rusqlite::Connection::open(path).unwrap();
        writer.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('owner', 'fixture', 'fixture', '2026-01-01')",
            [],
        ).unwrap();
        let product = owner();
        let SessionAdmission::Created(session) = provider.create_session_current(NewSession {
            product,
            request_id: "create",
            main_agent_id: "main",
            metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("expected a new session") };
        let ids = std::slice::from_ref(&session);
        {
            let mut observations = provider.observations.store.lock().await;
            let reader = observations.connection_mut();
            reader.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
                _ => Authorization::Allow,
            })).unwrap();
            assert!(reader.query_row("SELECT count(*) FROM journal", [], |row| row.get::<_, i64>(0)).is_err());
        }
        async fn activity(provider: &SqliteProvider, product: ProductSource<'_>, ids: &[String]) -> Option<f64> {
            let statuses = provider.session_status_read(product, ids).await.unwrap();
            let [SessionStatusItem::Found(status)] = statuses.as_slice() else {
                panic!("expected one active session")
            };
            status.summary.as_ref().unwrap().last_activity_at
        }
        assert_eq!(activity(&provider, product, ids).await, None);

        let config = json!({
            "agent": {"model_policy": {"model_id": "fixture"}},
            "models": [{"id":"fixture", "provider":"openai-responses", "name":"fixture",
                        "base_url":"https://model.example.com/v1"}],
            "permission": {"preset":"readonly"}
        });
        let message = |request_id| PreparedUserMessage {
            product,
            session_id: &session,
            agent_id: "main",
            request_id,
            body: "fixture",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        };
        let (_, first) = provider.submit_pending_message(message("message")).await.unwrap();
        let MessageAdmission::Delivered(first) = first.admission else { panic!("expected admission") };
        assert_eq!(activity(&provider, product, ids).await, Some(first.received_at));
        let lease = provider.acquire_lease(&session, "main", "worker").await.unwrap().unwrap().token;
        provider.open_run(&session, "main", "run", &lease).await.unwrap().unwrap();
        let started_at: f64 = writer.query_row(
            "SELECT occurred_at FROM journal WHERE product_id = 'owner' AND session_id = ?1
             AND type = 'run.started'",
            [&session], |row| row.get(0),
        ).unwrap();
        assert_eq!(activity(&provider, product, ids).await, Some(started_at.max(first.received_at)));

        let (_, queued) = provider.submit_pending_message(message("interjection")).await.unwrap();
        let MessageAdmission::Delivered(queued) = queued.admission else { panic!("expected admission") };
        let expected = Some(started_at.max(first.received_at).max(queued.received_at));
        assert_eq!(activity(&provider, product, ids).await, expected);
        provider.intake_step(&session, "main", "run", &lease).await.unwrap();
        assert_eq!(activity(&provider, product, ids).await, expected);
    }

    // @scenario input-receipt-read@093bd1f52c0de275
    #[tokio::test]
    async fn input_receipt_uses_only_the_owned_inbox_and_result_view() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use crate::store::observe::InputReceiptStatus::{Queued, Read, Unknown};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("input-receipt.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let mut fixture = rusqlite::Connection::open(path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('owner', 'fixture', 'fixture', '2026-01-01'),
                    ('other', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (product_id, session_id, agent_id, creation_state,
                                    status, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('owner', 'session', 'main', 'created', 'idle', 1, 1, 1, 0),
                    ('other', 'session', 'main', 'created', 'idle', 1, 1, 1, 0);",
        ).unwrap();
        let tx = fixture.transaction().unwrap();
        super::super::input_result::record(&tx, "owner", "session", "main", 1, ("same-id".into(), false)).unwrap();
        tx.commit().unwrap();
        provider.observations.store.lock().await.connection_mut()
            .authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read { table_name: "journal" | "view_timeline", .. } => Authorization::Deny,
                _ => Authorization::Allow,
            })).unwrap();

        let owner = owner();
        let other = ProductSource { product_id: "other", ..owner };
        assert_eq!(provider.session_input_status(owner, "session", "same-id").await.unwrap(), Read);
        assert_eq!(provider.session_input_status(other, "session", "same-id").await.unwrap(), Unknown);
        fixture.execute(
            "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title,
                               body, wake, config, request_id, source_principal, input_format)
             VALUES ('other', 'session', 'main', 'product-input:fixture', 'user_message',
                     '', '', 0, '{}', 'same-id', '{}', 2)",
            [],
        ).unwrap();
        assert_eq!(provider.session_input_status(other, "session", "same-id").await.unwrap(), Queued);
        assert_eq!(provider.session_input_status(owner, "session", "same-id").await.unwrap(), Read);
    }

    /// A stored model-answer card exactly as the commit projects it: the
    /// masked content under the work-card format, with the digest the reader
    /// verifies. `product` and `run` say which product's agent and which Run
    /// the card belongs to; the agent is always `child` of `session`.
    fn answer_card(
        connection: &rusqlite::Connection,
        product: &str,
        agent: &str,
        run: &str,
        answer_seq: i64,
        content: &str,
    ) {
        let key = crate::store::observe::projection::model_card_key(answer_seq as u64);
        let mut fields = serde_json::Map::new();
        fields.insert("content".into(), json!(content));
        // The current work-card format version; a card under it must carry the digest.
        fields.insert("work_format_version".into(), json!(1));
        let digest = crate::store::observe::tool_card_digest(
            Some(run), &key, &fields.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        ).unwrap();
        fields.insert("result_digest".into(), json!(digest));
        connection.execute(
            "INSERT INTO view_timeline
                 (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step, kind, payload)
             VALUES (?1, 'session', ?2, ?3, 0, ?4, ?3, 5, ?5, 1, 'model.call.content', ?6)",
            params![product, agent, answer_seq, key, run, Value::Object(fields).to_string()],
        ).unwrap();
    }

    #[test]
    fn child_directory_reads_the_committed_preview_without_journal_access() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("directory.db")).unwrap();
        let connection = store.connection_mut();
        connection.execute_batch(
            "INSERT INTO view_agent
                 (product_id, session_id, agent_id, parent_agent_id, creation_state, status,
                  run_id, last_outcome, subagent_result, answer_seq, definition_name, folded_through, rev, agent_rev, inbox_rev)
             VALUES
                 ('owner', 'session', 'main', NULL, 'created', 'idle', NULL, NULL, NULL, NULL, NULL, 1, 6, 6, 0),
                 ('owner', 'session', 'child', 'main', 'created', 'idle', 'run', 'completed', 'raw secret answer', 4, 'reader', 5, 6, 6, 0),
                 -- A finished Run whose every model call carried tool calls: no answer card.
                 ('owner', 'session', 'tools-only', 'main', 'created', 'idle', 'run', 'completed', 'did work', NULL, 'reader', 5, 6, 6, 0),
                 -- Still running: its answer card is not a finished Run's preview.
                 ('owner', 'session', 'running', 'main', 'created', 'running', 'run', NULL, 'draft answer', 7, 'reader', 5, 6, 6, 0),
                 ('other', 'session', 'child', 'main', 'created', 'idle', 'run', 'completed', 'private', 4, 'reader', 5, 6, 6, 0);",
        ).unwrap();
        answer_card(connection, "owner", "child", "run", 4, "public [redacted] answer");
        // Decoys for the same entry key `card:4`: another product's child. And
        // the same product's still-running child has a card of its own. The
        // point read must take neither for the finished child's preview.
        answer_card(connection, "other", "child", "run", 4, "other public");
        answer_card(connection, "owner", "running", "run", 7, "unfinished draft");
        connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
        assert!(connection.query_row("SELECT count(*) FROM journal", [], |row| row.get::<_, i64>(0)).is_err());
        let transaction = connection.transaction().unwrap();
        let (snapshot, _) = subagent_snapshot_with_config(&transaction, "owner", "session", "main", ObservationWatermark::checked(6, 0).unwrap(), None).unwrap();
        let previews: Vec<(&str, &str)> = snapshot.items.iter().map(|row| (row.agent_id.as_str(), row.result_preview.as_str())).collect();
        assert_eq!(previews, [
            ("child", "public [redacted] answer"),
            ("running", ""),
            ("tools-only", ""),
        ]);
    }

    #[tokio::test]
    async fn session_timeline_opens_on_the_owner_snapshot_and_pages_by_item() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("opening.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let fixture = rusqlite::Connection::open(path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01'),
                        ('other', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
                                      status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('session','custom-main','owner','created','idle',4,9,9,8);
             INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, kind, payload)
                 VALUES ('owner','session','custom-main',3,0,'card:3',3,7,'model.call.content','{\"content\":\"older\"}'),
                        ('owner','session','custom-main',4,0,'card:4',4,9,'model.call.content','{\"content\":\"newer\"}');",
        ).unwrap();
        let owner = ProductSource {
            product_id: "owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let page = provider.session_timeline(owner, "session", 1, None).await.unwrap();
        let snapshot = page.opening.unwrap();
        assert_eq!(snapshot.main_agent_id, "custom-main");
        assert_eq!(snapshot.watermark.revision, 9);
        assert_eq!(snapshot.inbox.rev, 8);
        assert_eq!(page.items[0].entry_key, "card:4");
        assert_eq!(page.items[0].last_seq, 4);
        let older = provider.session_timeline(owner, "session", 1, Some(page.before)).await.unwrap();
        assert!(older.opening.is_none());
        assert_eq!(older.items[0].entry_key, "card:3");
        assert!(older.before.is_none());
        let other = ProductSource { product_id: "other", ..owner };
        assert!(matches!(provider.session_timeline(other, "session", 1, None).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))));
    }

    #[tokio::test]
    async fn session_observation_isolates_agent_history_and_uses_one_read_for_run_detail() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("agent-observation.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let fixture = rusqlite::Connection::open(path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01'),
                        ('other', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, creation_state,
                                      status, run_id, definition_name, last_title, metadata, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('owner','session','main',NULL,'created','idle',NULL,NULL,'Main','{\"scope\":\"owner\"}',3,9,9,0),
                        ('owner','session','left','main','created','running','left-run','worker','Left','{\"scope\":\"left\"}',5,11,11,0),
                        ('owner','session','right','main','created','idle',NULL,'worker','Right',NULL,7,13,13,0),
                        ('owner','session','waiting','main','dispatched','idle',NULL,'worker',NULL,NULL,8,14,14,0),
                        ('other','session','main',NULL,'created','idle',NULL,NULL,'Other main','{\"scope\":\"other\"}',1,3,3,0),
                        ('other','session','left','main','created','idle',NULL,'worker','Other left',NULL,3,5,5,0);
             INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, kind, payload)
                 VALUES ('owner','session','main',1,0,'main-older',1,7,'main-older','run','{}'),
                        ('owner','session','left',1,0,'left-older',1,7,'left-older','run','{}'),
                        ('owner','session','right',1,0,'right-older',1,7,'right-older','run','{}'),
                        ('owner','session','main',2,0,'main-run',2,8,'main-run','run','{\"title\":\"Main run\"}'),
                        ('owner','session','main',3,0,'main-card',3,9,'main-run','model.call.content','{\"content\":\"Main card\"}'),
                        ('owner','session','left',4,0,'left-run',4,10,'left-run','run','{\"title\":\"Left run\"}'),
                        ('owner','session','left',5,0,'left-card',5,11,'left-run','model.call.content','{\"content\":\"Left card\"}'),
                        ('owner','session','right',6,0,'right-run',6,12,'right-run','run','{\"title\":\"Right run\"}'),
                        ('owner','session','right',7,0,'right-card',7,13,'right-run','model.call.content','{\"content\":\"Right card\"}'),
                        ('other','session','left',3,0,'other-left-card',3,5,NULL,'model.call.content','{\"content\":\"Other left card\"}');",
        ).unwrap();
        let read_target = |agent_id| SessionObservationTarget { session_id: "session", agent_id };
        let load_page = async |product, target, before| {
            match provider.session_observation_history(product, target, 1, 0, before).await.unwrap() {
                SessionHistoryRead::Page { page, .. } => page,
                SessionHistoryRead::Reset => panic!("unexpected history reset"),
            }
        };
        let owner = owner();
        let other = ProductSource { product_id: "other", ..owner };
        let main = read_target(None);
        let left = read_target(Some("left"));
        let right = read_target(Some("right"));
        for (target, title, entry_key, activity) in [
            (main, "Main", "main-card", "idle"),
            (read_target(Some("main")), "Main", "main-card", "idle"),
            (left, "Left", "left-card", "running"),
            (right, "Right", "right-card", "idle"),
        ] {
            let page = load_page(owner, target, None).await;
            let snapshot = page.opening.unwrap().into_snapshot("session");
            assert_eq!(snapshot["main_agent_id"], "main");
            assert_eq!(snapshot["agent_id"], target.agent_id.unwrap_or("main"));
            assert_eq!(snapshot["metadata"], json!({"scope": "owner"}));
            assert_eq!(snapshot["activity"], activity);
            assert_eq!(snapshot["agents"][0]["last_title"], title);
            assert_eq!(page.items[1].entry_key, entry_key);
            let count = if title == "Main" { 3 } else { 0 };
            assert_eq!(snapshot["subagents"].as_array().unwrap().len(), count);
        }
        let page = load_page(other, left, None).await;
        assert_eq!(page.items[0].entry_key, "other-left-card");
        assert_eq!(page.opening.unwrap().into_snapshot("session")["metadata"]["scope"], "other");
        assert_eq!(status_json(&provider, owner, &["session"]).await[0]["activity"], "running");

        let cursors = [main, left, right];
        let mut before = Vec::new();
        for target in cursors {
            let page = load_page(owner, target, None).await;
            let (agent_id, watermark) = provider.session_observation_watermark(
                ObserveAuthorization::Request(owner), target,
            ).await.unwrap();
            assert_eq!(watermark, page.opening.unwrap().watermark);
            before.push((agent_id, watermark.timeline_reset_rev, page.before.unwrap()));
        }
        let history = |index: usize| SessionHistoryCursor {
            agent_id: &before[index].0,
            timeline_reset_rev: before[index].1,
            before: before[index].2,
        };
        assert!(matches!(provider.session_observation_history(owner, right, 1, 0, Some(history(1))).await,
            Err(ObserveError::InvalidArgument)));
        assert!(matches!(provider.session_observation_history(owner, read_target(Some("waiting")), 1, 0, None).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(provider.session_observation_run(owner, right, "left-run").await,
            Err(ObserveError::RunNotFound)));

        let selects = Arc::new(AtomicUsize::new(0));
        let observed = selects.clone();
        provider.observations.store.lock().await.connection_mut().trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Stmt(_, statement) = event
                    && statement.trim_start().starts_with("SELECT")
                {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
            }),
        ).unwrap();
        let auth = ObserveAuthorization::Request(owner);
        let (main_id, position) = provider.session_watermark(auth, "session").await.unwrap();
        assert_eq!(main_id, before[0].0);
        assert_eq!(position.timeline_reset_rev, before[0].1);
        assert_eq!(selects.load(Ordering::Relaxed), 1, "authorize and locate the main agent in one read");
        provider.timeline(owner, ObserveTarget { session_id: "session", agent_id: "main" },
            TimelineSelection::Run { run_id: "main-run" }).await.unwrap();
        let existing_session_read = selects.swap(0, Ordering::Relaxed);
        let legacy_detail = provider.timeline(owner, ObserveTarget { session_id: "session", agent_id: "main" },
            TimelineSelection::Run { run_id: "main-run" }).await.unwrap();
        let direct_legacy_read = selects.swap(0, Ordering::Relaxed);
        let new_detail = provider.session_observation_run(owner, main, "main-run").await.unwrap();
        let scoped_read = selects.swap(0, Ordering::Relaxed);
        let run_items = |detail| {
            let Timeline::Run { run, items, .. } = detail else { panic!("expected Run detail") };
            (run.into_session_item(), items.into_iter().map(TimelineEntry::into_session_item).collect::<Vec<_>>())
        };
        assert_eq!(run_items(legacy_detail), run_items(new_detail));
        assert_eq!((existing_session_read, direct_legacy_read, scoped_read), (5, 4, 3));
        let detail = provider.session_observation_run(owner, left, "left-run").await.unwrap();
        let Timeline::Run { run, items, .. } = detail else { panic!("expected Run detail") };
        assert_eq!(run.entry_key, "left-run");
        assert_eq!(items[0].entry_key, "left-card");
        assert_eq!(selects.swap(0, Ordering::Relaxed), 3, "authorized child target, Run and Run cards");
        provider.session_observation_watermark(auth, left).await.unwrap();
        assert_eq!(selects.swap(0, Ordering::Relaxed), 1, "authorized child target and committed position");
        let older_left = load_page(owner, left, Some(history(1))).await;
        assert!(older_left.before.is_none());
        assert_eq!(selects.swap(0, Ordering::Relaxed), 4, "authorized target, Run window, process and loose cards");

        fixture.execute("UPDATE view_agent SET rev = 15, timeline_reset_rev = 15
            WHERE product_id = 'owner' AND agent_id = 'main'", []).unwrap();
        assert!(matches!(provider.session_observation_history(owner, main, 1, 0, Some(history(0))).await.unwrap(),
            SessionHistoryRead::Reset));
        assert_eq!(selects.swap(0, Ordering::Relaxed), 1, "history reset avoids loading cards");
        assert_eq!(load_page(owner, left, Some(history(1))).await.items[0].entry_key, "left-older");
        assert_eq!(load_page(owner, right, Some(history(2))).await.items[0].entry_key, "right-older");
        fixture.execute("INSERT INTO archive_block (product_id, session_id, agent_id, packed_at, payload)
            VALUES ('owner', 'session', 'main', 1, X'01')", []).unwrap();
        assert!(matches!(provider.session_observation_history(owner, left, 1, 0, Some(history(1))).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert!(matches!(provider.session_observation_run(owner, left, "left-run").await,
            Err(ObserveError::Store(StoreError::AgentNotFound))));
        fixture.execute("DELETE FROM archive_block WHERE product_id = 'owner' AND session_id = 'session'", []).unwrap();
        fixture.execute("UPDATE view_agent SET rev = 16, timeline_reset_rev = 16
            WHERE product_id = 'owner'", []).unwrap();
        for (index, target) in cursors.into_iter().enumerate() {
            assert!(matches!(provider.session_observation_history(owner, target, 1, 0, Some(history(index))).await.unwrap(),
                SessionHistoryRead::Reset));
        }
        fixture.execute("UPDATE products SET product_auth_version = 2 WHERE id = 'owner'", []).unwrap();
        assert!(matches!(provider.session_observation_run(owner, left, "left-run").await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))));
    }

    // @proves SV-03 SK-09 V-20
    #[tokio::test]
    async fn watermark_authorizes_and_reads_the_current_revision_in_one_statement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("watermark.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap())
            .await
            .unwrap();
        let fixture = rusqlite::Connection::open(path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01'),
                        ('other', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                      status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('session','main',NULL,'owner','created','idle',1,5,3,2),
                        ('session','child','main','owner','created','idle',1,9,3,2),
                        ('session','foreign','main','other','created','idle',1,17,3,2),
                        ('session','dispatch','main','owner','dispatched','idle',1,21,3,2);",
        ).unwrap();
        let statements = Arc::new(AtomicUsize::new(0));
        let observed = statements.clone();
        provider
            .observations
            .store
            .lock()
            .await
            .connection_mut()
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(..) = event {
                        observed.fetch_add(1, Ordering::Relaxed);
                    }
                }),
            )
            .unwrap();
        let owner = ProductSource {
            product_id: "owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let auth = ObserveAuthorization::Request(owner);
        let target = ObserveTarget {
            session_id: "session",
            agent_id: "child",
        };
        assert_eq!(provider.observation_watermark(auth, target).await.unwrap(), 9);
        assert_eq!(statements.swap(0, Ordering::Relaxed), 1);
        fixture
            .execute(
                "UPDATE view_agent SET rev = 10, timeline_reset_rev = 8 WHERE agent_id = 'child'",
                [],
            )
            .unwrap();
        let watermark = provider
            .observation_watermark_with_reset(auth, target)
            .await
            .unwrap();
        assert_eq!(watermark.revision, 10);
        assert_eq!(watermark.timeline_reset_rev, 8);
        assert_eq!(statements.swap(0, Ordering::Relaxed), 1);
        // The two established readers share a single snapshot, not authority.
        let established = |product| ObserveAuthorization::Established(
            crate::store::observe::ObservationSource::from_authenticated(product),
        );
        let revoked = ProductSource { product_key_version: 2, ..owner };
        let (current, denied) = tokio::join!(biased;
            provider.observation_watermark_with_reset(established(owner), target),
            provider.observation_watermark_with_reset(established(revoked), target),
        );
        assert_eq!(current.unwrap(), watermark);
        assert!(matches!(denied, Err(ObserveError::Store(StoreError::UnverifiedProduct))));
        assert_eq!(statements.swap(0, Ordering::Relaxed), 1, "concurrent observer checks");
        let (main, foreign) = tokio::join!(biased;
            provider.observation_watermark(established(owner), ObserveTarget { agent_id: "main", ..target }),
            provider.observation_watermark(established(owner), ObserveTarget { agent_id: "foreign", ..target }),
        );
        assert_eq!(main.unwrap(), 5);
        assert!(matches!(foreign, Err(ObserveError::Store(StoreError::AgentNotFound))));
        assert_eq!(statements.swap(0, Ordering::Relaxed), 1);
        let snapshot = provider.timeline_changes(auth, target, None).await.unwrap();
        assert_eq!(snapshot.rev, watermark.revision);
        assert_eq!(snapshot.timeline_reset_rev, watermark.timeline_reset_rev);
        for denied_target in ["foreign", "dispatch", "missing"] {
            assert!(matches!(
                provider
                    .observation_watermark(auth, ObserveTarget { agent_id: denied_target, ..target })
                    .await,
                Err(ObserveError::Store(StoreError::AgentNotFound))
            ));
        }
        let other = ObserveAuthorization::Request(ProductSource {
            product_id: "other",
            ..owner
        });
        assert!(matches!(
            provider.observation_watermark(other, target).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));

        // A session-level archive marker wins even if a hot row is still present.
        fixture
            .execute(
                "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at, payload)
                 VALUES ('owner', 'session', 'main', 1, X'01')",
                [],
            )
            .unwrap();
        assert!(matches!(
            provider.observation_watermark(auth, target).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        fixture
            .execute("UPDATE archive_block SET payload = NULL", [])
            .unwrap();
        assert!(matches!(
            provider.observation_watermark(auth, target).await,
            Err(ObserveError::Store(StoreError::AgentNotFound))
        ));
        let expired = ObserveAuthorization::Request(ProductSource {
            expires_at: 0.0,
            ..owner
        });
        assert!(matches!(
            provider.observation_watermark(expired, target).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }

    #[test]
    fn inbox_snapshot_rejects_oversized_scopes_before_scanning_or_decoding_their_contents() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&dir.path().join("inbox-budget.db")).unwrap();
        let conn = store.connection_mut();
        conn.pragma_update(None, "foreign_keys", false).unwrap();
        conn.execute_batch(
            "WITH RECURSIVE counter(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM counter WHERE n < 20000)
             INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal)
                SELECT 'owner', 'many', 'm', printf('r-%d', n), 'user_message', 'fixture', 'body', 0, '{}', printf('r-%d', n), '{}' FROM counter;
             INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal, metadata)
                VALUES ('owner', 'large', 'm', 'a', 'user_message', 'fixture', 'body', 0, '{}', 'a', '{}', CAST(zeroblob(1100000) AS TEXT)),
                       ('owner', 'large', 'm', 'b', 'user_message', 'fixture', 'body', 0, '{}', 'b', '{}', CAST(zeroblob(1100000) AS TEXT)),
                       ('owner', 'small', 'm', 'ok', 'user_message', 'fixture', 'body', 0, '{}', 'ok', '{}', '{\"visible\":true}'),
                       ('other', 'small', 'm', 'ok', 'user_message', 'fixture', 'other body', 0, '{}', 'ok', '{}', NULL);",
        ).unwrap();

        // Abort a query that scans the full large directory. The budget probe may seek at most
        // 513 rows, so the overflow reaches the caller within this SQLite instruction budget.
        let checkpoints = Arc::new(AtomicUsize::new(0));
        let observed = checkpoints.clone();
        conn.progress_handler(
            1_000,
            Some(move || observed.fetch_add(1, Ordering::Relaxed) >= 20),
        )
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let target = |session: &str| Target {
            session_id: session.to_owned(),
            agent_id: "m".into(),
        };
        assert!(matches!(
            inbox_snapshot(&tx, "owner", &target("many"), 7),
            Err(ObserveError::FrameTooLarge)
        ));
        // These metadata values cannot be parsed as JSON. Getting FrameTooLarge proves the
        // cumulative byte gate fired before trying to decode either one.
        assert!(matches!(
            inbox_snapshot(&tx, "owner", &target("large"), 7),
            Err(ObserveError::FrameTooLarge)
        ));
        let returned = inbox_snapshot(&tx, "owner", &target("small"), 7).unwrap();
        assert_eq!(returned.rev, 7);
        assert_eq!(returned.items.len(), 1);
        assert_eq!(returned.items[0].content, "body");
        assert_eq!(
            returned.items[0].metadata.as_ref().unwrap()["visible"],
            true
        );
        assert!(checkpoints.load(Ordering::Relaxed) < 20);
        tx.commit().unwrap();
    }

    // The observation snapshot runs on a connection the database itself refuses
    // to write through (N-08); a misrouted write inside the snapshot keeps the
    // raw failure type, is never retried as busy, and leaves no facts behind.
    // @scenario store-read-only-snapshot@9ddcd4e5ea582da0
    #[tokio::test]
    async fn the_observation_snapshot_rejects_writes_natively_and_stays_usable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("readonly.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::new(2).unwrap())
            .await
            .unwrap();
        let owner = ProductSource {
            product_id: "owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let fixture = rusqlite::Connection::open(&path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                      status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('session', 'main', NULL, 'owner', 'created', 'idle', 1, 1, 0, 0);",
        ).unwrap();
        let facts = || -> i64 {
            fixture
                .query_row("SELECT count(*) FROM journal", [], |row| row.get(0))
                .unwrap()
        };
        assert_eq!(facts(), 0);

        // The snapshot's own connection: fact and inbox writes are natively
        // rejected with the database's read-only failure.
        {
            let mut store = provider.observations.store.lock().await;
            let connection = store.connection_mut();
            let attempted = |statement: &str| {
                let error = connection.execute(statement, []).unwrap_err();
                assert_eq!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::ReadOnly),
                    "{statement}"
                );
                let classified = StoreError::from(error);
                assert!(
                    !matches!(classified, StoreError::Retryable(_)),
                    "a read-only rejection is never classified as busy"
                );
            };
            attempted("INSERT INTO journal (product_id, session_id, agent_id, seq, type, format_version, content, content_digest, occurred_at)
                       VALUES ('owner','session','main',1,'run.started',1,'{}','digest',1)");
            attempted("INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake, config, request_id, source_principal)
                       VALUES ('owner','session','main','k','user_message','t','b',0,'{}','r','{}')");

            // A nested snapshot (a transaction inside the read-only connection)
            // cannot lift the guarantee either.
            let nested = connection.unchecked_transaction().unwrap();
            let error = nested
                .execute("INSERT INTO journal (product_id, session_id, agent_id, seq, type, format_version, content, content_digest, occurred_at)
                          VALUES ('owner','session','main',2,'run.started',1,'{}','digest',2)", [])
                .unwrap_err();
            assert_eq!(error.sqlite_error_code(), Some(rusqlite::ErrorCode::ReadOnly));
            drop(nested);
        }
        assert_eq!(facts(), 0, "rejected writes leave no facts");

        // Ordinary writes on the writer path still work, and the observation
        // connection keeps serving reads after the rejections.
        let content = r#"{"title":"fixture"}"#;
        let digest: String = {
            use sha2::{Digest, Sha256};
            Sha256::digest(content.as_bytes()).iter()
                .map(|byte| format!("{byte:02x}")).take(8).collect()
        };
        fixture
            .execute(
                "INSERT INTO journal (product_id, session_id, agent_id, seq, type, format_version, content, content_digest, occurred_at)
                 VALUES ('owner','session','main',1,'run.started',1,?1,?2,1)",
                rusqlite::params![content, digest],
            )
            .unwrap();
        let target = ObserveTarget {
            session_id: "session",
            agent_id: "main",
        };
        let page = provider
            .journal(owner, target, JournalWindow { limit: 10, before_seq: None })
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(facts(), 1);
    }

    fn owner() -> ProductSource<'static> {
        ProductSource {
            product_id: "owner",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        }
    }

    async fn status_json(
        provider: &SqliteProvider,
        product: ProductSource<'_>,
        ids: &[&str],
    ) -> Vec<Value> {
        let ids = ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
        provider
            .session_status_read(product, &ids)
            .await
            .unwrap()
            .into_iter()
            .map(SessionStatusItem::into_json)
            .collect()
    }

    // The status read follows the Session's own execution facts: `running`
    // while a Run of this session has started and not committed its terminal,
    // `idle` otherwise, and the main agent is the directory's main row,
    // whatever its id. Unknown, foreign and de-duplicated ids behave like the
    // legacy read; the archive gate wins over a leftover hot row.
    // @proves SV-01 SK-09 AR-03
    #[tokio::test]
    async fn session_status_read_follows_the_sessions_own_runs() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("status.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let fixture = rusqlite::Connection::open(&path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01'),
                        ('other', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                      folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('idle-session', 'custom-main', 'owner', 'created', 'idle', 1, 1, 0, 0);
             INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                      status, run_id, folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('busy-session', 'z-main', NULL, 'owner', 'created', 'idle', 'z-run-1', 9, 9, 4, 2),
                        ('busy-session', 'a-child', 'z-main', 'owner', 'created', 'running', 'child-run', 9, 9, 4, 2);
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                      folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('foreign', 'custom-main', 'other', 'created', 'idle', 1, 1, 0, 0);",
        ).unwrap();

        // A fresh session: idle, main id echoed, no pending block.
        assert_eq!(
            status_json(&provider, owner(), &["idle-session"]).await,
            [json!({
                "session_id": "idle-session", "result": "ok", "lifecycle": "active",
                "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
                "summary": {"rev": 1, "working": false, "agent_rev": 0, "last_completed": null,
                    "last_outcome": null, "last_activity_at": null, "attention": []},
            })]
        );
        // The main agent is idle but a child of the same session still runs:
        // the Session has a started Run without a terminal, so it is running.
        // The main id is the directory's main row, not the first id in order.
        assert_eq!(
            status_json(&provider, owner(), &["busy-session"]).await,
            [json!({
                "session_id": "busy-session", "result": "ok", "lifecycle": "active",
                "activity": "running", "main_agent_id": "z-main", "pending_block_count": 0,
                "summary": {"rev": 9, "working": true, "agent_rev": 4, "last_completed": null,
                    "last_outcome": null, "last_activity_at": null, "attention": []},
            })]
        );
        // A session of another product is not found; a duplicate is answered once.
        assert_eq!(
            status_json(&provider, owner(), &["foreign", "missing", "idle-session", "idle-session"]).await,
            [
                json!({"session_id": "foreign", "result": "not_found"}),
                json!({"session_id": "missing", "result": "not_found"}),
                json!({
                    "session_id": "idle-session", "result": "ok", "lifecycle": "active",
                    "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
                    "summary": {"rev": 1, "working": false, "agent_rev": 0, "last_completed": null,
                        "last_outcome": null, "last_activity_at": null, "attention": []},
                }),
            ]
        );
        // An archive marker wins over the hot row it still shadows (the gate
        // every other reader applies): archived, idle, no pending block.
        fixture.execute_batch(
            "INSERT INTO archive_block (session_id, agent_id, product_id, packed_at, payload)
             VALUES ('idle-session', 'custom-main', 'owner', 1, X'01');",
        ).unwrap();
        assert_eq!(
            status_json(&provider, owner(), &["idle-session"]).await,
            [json!({
                "session_id": "idle-session", "result": "ok", "lifecycle": "archived",
                "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
            })]
        );
        fixture.execute_batch("DELETE FROM view_agent WHERE session_id = 'idle-session'").unwrap();
        // The packed block alone still names the session: archived, with the
        // main id from the marker-bearing block.
        fixture.execute_batch(
            "UPDATE archive_block SET is_main = 1 WHERE session_id = 'idle-session'",
        ).unwrap();
        assert_eq!(
            status_json(&provider, owner(), &["idle-session"]).await,
            [json!({
                "session_id": "idle-session", "result": "ok", "lifecycle": "archived",
                "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
            })]
        );
        // Another product sees no archived session of this one.
        assert_eq!(
            status_json(&provider, ProductSource { product_id: "other", ..owner() }, &["idle-session"]).await,
            [json!({"session_id": "idle-session", "result": "not_found"})]
        );
        // A cleared block is a purge marker: the session no longer exists.
        fixture.execute_batch(
            "UPDATE archive_block SET payload = NULL, retention_until = NULL WHERE session_id = 'idle-session'",
        ).unwrap();
        assert_eq!(
            status_json(&provider, owner(), &["idle-session"]).await,
            [json!({"session_id": "idle-session", "result": "not_found"})]
        );
        // A cleared marker still wins if a hot row is left behind.
        fixture.execute_batch(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                      folded_through, rev, agent_rev, inbox_rev)
             VALUES ('idle-session', 'custom-main', 'owner', 'created', 'idle', 1, 1, 0, 0);",
        ).unwrap();
        assert_eq!(
            status_json(&provider, owner(), &["idle-session"]).await,
            [json!({"session_id": "idle-session", "result": "not_found"})]
        );
        fixture.execute_batch("DELETE FROM view_agent WHERE session_id = 'idle-session'").unwrap();

    }

    // A human approval is a product-answerable block (SV-12): it counts as a
    // pending block while the Run waits on it, and the session is running.
    // @proves SV-12
    #[tokio::test]
    async fn session_status_read_counts_product_answerable_blocks() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("status-blocks.db");
        let provider = SqliteProvider::open(&path, std::num::NonZeroU16::MIN).await.unwrap();
        let fixture = rusqlite::Connection::open(&path).unwrap();
        fixture.execute_batch(
            "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('owner', 'fixture', 'fixture', '2026-01-01');
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status, run_id,
                                      folded_through, rev, agent_rev, inbox_rev, blocks, tool_sources, config_seq)
                 VALUES ('session', 'm', 'owner', 'created', 'running', 'r-wait', 3, 5, 5, 0,
                         '[{\"block_id\":\"b-ask\",\"call_id\":\"call-ask\",\"kind\":{\"approval\":\"user\"},\"deadline\":1795751271.05}]',
                         '[]', 1);",
        ).unwrap();
        let card = json!({
            "call_id": "call-ask", "name": "Write", "title": "Write File",
            "arguments": {"path": "/desk/out.txt", "content": "x"},
            "approval_request": {"block_id": "b-ask", "call_id": "call-ask", "reviewer": "user",
                "deadline": 1795751271.05, "reason": {"source": "path", "decision": "undecided", "disposition": "ask",
                "reason": "A permission rule requires human approval."}},
        });
        fixture.execute(
            "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step, kind, payload)
             VALUES ('owner', 'session', 'm', 2, 0, 'tool:call-ask', 2, 5, 'r-wait', 1, 'tool.dispatched', ?1)",
            params![card.to_string()],
        ).unwrap();
        assert_eq!(
            status_json(&provider, owner(), &["session"]).await,
            [json!({
                "session_id": "session", "result": "ok", "lifecycle": "active",
                "activity": "running", "main_agent_id": "m", "pending_block_count": 1,
                "summary": {"rev": 5, "working": true, "agent_rev": 5, "last_completed": null,
                    "last_outcome": null, "last_activity_at": null,
                    "attention": [{"agent_id": "m", "block_id": "b-ask", "kind": "approval"}]},
            })]
        );
    }
}
