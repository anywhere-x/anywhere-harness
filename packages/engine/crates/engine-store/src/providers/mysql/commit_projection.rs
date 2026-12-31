//! Batch projections for the rows of one MySQL Run checkpoint.

use std::collections::{BTreeMap, HashMap, HashSet};

use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    RunRowKind, StoreError,
    commit::projection::FoldedRow,
    step_mask::CommitMask,
    observe::{
        TimelineCoordinate, TimelineEntry, TimelineKind,
        projection::{CardWrite, PriorCard, TerminalCoordinates, TextTerminal, TimelineFact, timeline_patches},
        decode_timeline_card, timeline_fields, validate_tool_card,
    },
};

use crate::store::observe::projection::tool_group::{CardKey as CloseCardKey, ToolCardGroup};
use super::close::{CheckpointKind, ClosePlan};
use super::super::{
    database::backend,
    observe::{
        SubagentDetail, insert_subagent_detail_rows, project_timeline_fact, record_subagent_details,
    },
    run_facts::{FactBatch, WriteLimits, append_facts, json_key_bytes},
    run_state::{Target, sql_sequence},
};

pub(super) struct Checkpoint<'a> {
    pub(super) target: Target<'a>,
    pub(super) product_id: &'a str,
    pub(super) run_id: &'a str,
    /// CF-30: the provider's mask state, and the configuration the step's
    /// cards are masked with, read by the guard statement in this transaction.
    pub(super) masks: crate::store::step_mask::MaskState,
    pub(super) mask_config: crate::store::step_mask::MaskConfig<'a>,
    pub(super) batch: FactBatch,
    pub(super) catalogue_facts: &'a BTreeMap<u64, (String, String)>,
    pub(super) limits: WriteLimits,
    pub(super) is_main: bool,
    pub(super) capture_public_entries: bool,
}

/// Project one group of tool checkpoints or step boundaries under their session fences.
/// The caller rolls back the transaction before falling back to single writes.
pub(super) async fn project_closes(
    conn: &mut MySqlConnection,
    closes: &[ClosePlan<'_>],
) -> Result<Vec<Option<Vec<TimelineEntry>>>, StoreError> {
    let Some(first) = closes.first() else {
        return Ok(Vec::new());
    };
    if closes.len() > super::close::MAX_CLOSES {
        return Err(StoreError::InconsistentState);
    }
    let product_id = first.checkpoint.product_id;
    let mut sessions = HashSet::with_capacity(closes.len());
    let mut context = Vec::with_capacity(closes.len());
    let mut details = Vec::new();
    let mut masks = Vec::with_capacity(closes.len());
    for close in closes {
        let checkpoint = &close.checkpoint;
        if checkpoint.product_id != product_id || !close.kind.compatible_with(first.kind)
            || !sessions.insert(checkpoint.target.session_id)
        {
            return Err(StoreError::InconsistentState);
        }
        let messages = checkpoint.context_rows(&close.plan.rows)?;
        let expected = if close.kind == CheckpointKind::ChildDispatch { 2 } else { 1 };
        if close.kind != CheckpointKind::Boundary && messages.len() != expected {
            return Err(StoreError::InconsistentState);
        }
        context.extend(messages);
        let mut masking = checkpoint.projection_mask();
        if !checkpoint.is_main {
            details.extend(checkpoint.child_details(&close.plan.rows, &mut masking)?);
        }
        masks.push(masking);
    }
    let all: Vec<_> = closes.iter().collect();
    require_close_rows(&all, &context, |row| row.bytes(product_id))?;
    require_close_rows(&all, &details, |detail| detail.bytes(product_id))?;
    let entries = if first.kind.uses_tool_card_group() {
        project_tool_group(conn, product_id, &all, &mut masks).await?
    } else {
        project_terminal_group(conn, product_id, &all, &mut masks).await?
    };
    insert_subagent_detail_rows(conn, product_id, &details).await?;
    if !context.is_empty() {
        insert_context_rows(conn, product_id, &context).await?;
    }
    Ok(entries)
}

async fn project_tool_group(
    conn: &mut MySqlConnection,
    product_id: &str,
    closes: &[&ClosePlan<'_>],
    masks: &mut [CommitMask<'_>],
) -> Result<Vec<Option<Vec<TimelineEntry>>>, StoreError> {
    let mut group = ToolCardGroup::default();
    for (close, masking) in closes.iter().zip(masks) {
        let checkpoint = &close.checkpoint;
        let facts = close.plan.rows.iter().map(|row| {
            if row.background_process.is_some() { return Err(StoreError::InconsistentState); }
            Ok((checkpoint.timeline_fact(row), masking.for_fact(row.draft.kind.name())?))
        }).collect::<Result<Vec<_>, StoreError>>()?;
        group.push(product_id, close.kind, &facts)?;
    }
    let keys = group.keys();
    let prior = if keys.is_empty() {
        Vec::new()
    } else {
        let wanted = serde_json::to_string(&keys).map_err(|_| StoreError::InconsistentState)?;
        require_close_packet(closes, wanted.len(), product_id.len() + 768)?;
        prior_close_cards(conn, product_id, wanted).await?
    };
    let writes = group.resolve(product_id, prior)?;
    let mut inserts = Vec::new();
    let mut updates = Vec::new();
    let mut entries = Vec::with_capacity(closes.len());
    for (close, member) in closes.iter().zip(&writes) {
        let checkpoint = &close.checkpoint;
        let cards = &member.cards;
        inserts.extend(cards.inserts.iter().map(|card| checkpoint.card_insert(card, card.rev)));
        for card in &cards.updates {
            updates.push(CardUpdate::encode(checkpoint.target, card, card.rev)?);
        }
        entries.push(checkpoint.entries(&cards.inserts, &cards.updates));
    }
    require_close_rows(closes, &inserts, |row| row.bytes(product_id))?;
    if !inserts.is_empty() { insert_card_rows(conn, product_id, &inserts).await?; }
    if !updates.is_empty() {
        let data = json_array(updates.iter().map(String::as_str));
        require_close_packet(closes, data.len(), product_id.len() + 768)?;
        update_card_batch(conn, product_id, data, None, updates.len()).await?;
    }
    Ok(entries)
}

async fn project_terminal_group(
    conn: &mut MySqlConnection,
    product_id: &str,
    closes: &[&ClosePlan<'_>],
    masks: &mut [CommitMask<'_>],
) -> Result<Vec<Option<Vec<TimelineEntry>>>, StoreError> {
    // Text terminals insert the answer and amend the existing Run card. Read
    // its rewind coordinate in the same scoped lookup as the card, just as
    // the single-session projector does.
    let mut prior = {
        let keys: Vec<_> = closes.iter().map(|close| CloseCardKey {
            session_id: close.checkpoint.target.session_id,
            agent_id: close.checkpoint.target.agent_id,
            entry_key: close.checkpoint.run_id,
        }).collect();
        let wanted = serde_json::to_string(&keys).map_err(|_| StoreError::InconsistentState)?;
        require_close_packet(closes, wanted.len(), product_id.len() + 1536)?;
        let rows = prior_close_cards(conn, product_id, wanted).await?;
        if rows.len() != closes.len() { return Err(StoreError::InconsistentState); }
        rows.into_iter()
    };
    let mut updates = Vec::new();
    let mut cards_by_close = Vec::with_capacity(closes.len());
    let mut entries = Vec::with_capacity(closes.len());
    for (index, (close, masking)) in closes.iter().zip(masks).enumerate() {
        let checkpoint = &close.checkpoint;
        let (ordinal, prior) = prior.next().ok_or(StoreError::InconsistentState)?;
        if ordinal != (index + 1) as i64 {
            return Err(StoreError::InconsistentState);
        }
        let facts = close.plan.rows.iter().map(|row| {
            Ok((checkpoint.timeline_fact(row), masking.for_fact(row.draft.kind.name())?))
        }).collect::<Result<Vec<_>, StoreError>>()?;
        let cards = TextTerminal::plan(&facts, checkpoint.is_main)?.resolve(prior)?.cards;
        for card in &cards.updates {
            updates.push(CardUpdate::encode(checkpoint.target, card, card.rev)?);
        }
        entries.push(checkpoint.entries(&cards.inserts, &cards.updates));
        cards_by_close.push(cards.inserts);
    }
    let mut inserts = Vec::new();
    for (close, cards) in closes.iter().zip(&cards_by_close) {
        let checkpoint = &close.checkpoint;
        inserts.extend(cards.iter().map(|card| checkpoint.card_insert(card, card.rev)));
    }
    require_close_rows(closes, &inserts, |row| row.bytes(product_id))?;
    if !inserts.is_empty() {
        insert_card_rows(conn, product_id, &inserts).await?;
    }
    // One statement sampled the clock for every member of this group.
    let at = closes[0].checkpoint.batch.occurred_at;
    if updates.len() != closes.len() || closes.iter().any(|c| c.checkpoint.batch.occurred_at != at) {
        return Err(StoreError::InconsistentState);
    }
    let data = json_array(updates.iter().map(String::as_str));
    require_close_packet(closes, data.len(), product_id.len() + 768)?;
    update_card_batch(conn, product_id, data, Some(at), closes.len()).await?;
    Ok(entries)
}

fn require_close_rows<T>(
    closes: &[&ClosePlan<'_>],
    rows: &[T],
    bytes: impl Fn(&T) -> usize,
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    require_close_packet(closes, rows.iter().map(bytes).sum(), 256)?;
    // Reuse the normal statement row cap. Packet size was checked above.
    if closes[0].checkpoint.limits.chunks(rows, |_| 0).nth(1).is_some() {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

fn require_close_packet(
    closes: &[&ClosePlan<'_>],
    payload: usize,
    overhead: usize,
) -> Result<(), StoreError> {
    // The overhead is a separate component so an oversized single payload
    // cannot use the usual chunker's exception for one large row.
    if closes.iter().any(|close| {
        close.checkpoint.limits.chunks(&[overhead, payload], |size| *size).nth(1).is_some()
    }) {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

async fn prior_close_cards(
    conn: &mut MySqlConnection,
    product_id: &str,
    wanted: String,
) -> Result<Vec<(i64, PriorCard)>, StoreError> {
    type PriorRow = (i64, i64, i64, Option<String>, i64, String, String, Option<i64>);
    let rows: Vec<PriorRow> = query_as(
        "SELECT CAST(wanted.ordinal AS SIGNED), t.seq, t.idx,
                t.run_id COLLATE utf8mb4_0900_ai_ci, t.last_seq,
                t.kind COLLATE utf8mb4_0900_ai_ci, t.payload,
                CASE WHEN t.kind = 'run' THEN (
                    SELECT older.last_seq FROM view_timeline AS older
                    WHERE older.session_id = t.session_id AND older.agent_id = t.agent_id
                      AND older.product_id = t.product_id AND older.kind = 'run'
                      AND older.seq < t.seq AND older.ended_at IS NOT NULL
                    ORDER BY older.seq DESC, older.idx DESC LIMIT 1
                ) END
         FROM JSON_TABLE(?, '$[*]' COLUMNS (
            ordinal FOR ORDINALITY,
            session_id VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
            agent_id VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
            entry_key VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.entry_key' ERROR ON ERROR
         )) AS wanted
         STRAIGHT_JOIN view_timeline AS t FORCE INDEX (view_timeline_entry)
            ON t.product_id = ? AND t.session_id = wanted.session_id AND t.agent_id = wanted.agent_id
            AND t.entry_key_digest = UNHEX(SHA2(CAST(wanted.entry_key AS BINARY), 256))
            AND t.entry_key = wanted.entry_key
         ORDER BY wanted.ordinal",
    ).bind(wanted).bind(product_id).fetch_all(conn).await.map_err(backend)?;
    Ok(rows.into_iter().map(|(ordinal, seq, idx, run_id, last_seq, kind, payload, rewind_to_seq)| (
        ordinal, PriorCard { seq, idx, run_id, last_seq, kind, payload, rewind_to_seq },
    )).collect())
}

struct ContextWrite<'a> {
    target: Target<'a>,
    seq: i64,
    idx: i64,
    key: String,
    message: String,
}

impl ContextWrite<'_> {
    fn bytes(&self, product_id: &str) -> usize {
        product_id.len() + self.target.session_id.len() + self.target.agent_id.len()
            + self.key.len() + self.message.len() + 96
    }
}

async fn insert_context_rows(
    conn: &mut MySqlConnection,
    product_id: &str,
    rows: &[ContextWrite<'_>],
) -> Result<(), StoreError> {
    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, message) ",
    );
    statement.push_values(rows, |mut out, row| {
        out.push_bind(product_id).push_bind(row.target.session_id)
            .push_bind(row.target.agent_id)
            .push_bind(row.seq)
            .push_bind(row.idx)
            .push_bind(row.key.as_str())
            .push_bind(row.seq)
            .push_bind(row.message.as_str());
    });
    if statement.build().execute(conn).await.map_err(backend)?.rows_affected() != rows.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

impl Checkpoint<'_> {
    pub(super) async fn append(
        &self,
        conn: &mut MySqlConnection,
        rows: &[FoldedRow<'_>],
    ) -> Result<(), StoreError> {
        let facts = rows.iter().map(|row| {
            let fact = row.journal_fact(self.batch.first_seq, self.batch.version, self.catalogue_facts);
            (row.seq, fact)
        }).collect::<Vec<_>>();
        append_facts(conn, self.target, self.product_id, self.run_id, self.batch.occurred_at, &facts, self.limits).await
    }

    pub(super) async fn project(
        &self,
        conn: &mut MySqlConnection,
        rows: &[FoldedRow<'_>],
        masking: &mut CommitMask<'_>,
    ) -> Result<Option<Vec<TimelineEntry>>, StoreError> {
        let entries = self.timeline(conn, rows, masking).await?;
        self.context(conn, rows).await?;
        Ok(entries)
    }

    async fn context(
        &self,
        conn: &mut MySqlConnection,
        rows: &[FoldedRow<'_>],
    ) -> Result<(), StoreError> {
        let messages = self.context_rows(rows)?;
        for chunk in self.limits.chunks(&messages, |row| row.bytes(self.product_id)) {
            insert_context_rows(conn, self.product_id, chunk).await?;
        }
        Ok(())
    }

    fn context_rows(&self, rows: &[FoldedRow<'_>]) -> Result<Vec<ContextWrite<'_>>, StoreError> {
        rows.iter().flat_map(|row| {
            row.context_writes().map(move |write| {
                let mut message = write.message.clone();
                crate::store::commit::projection::stamp_context_message(&mut message, self.batch.occurred_at);
                Ok(ContextWrite {
                    target: self.target,
                    seq: sql_sequence(write.coordinate.seq)?,
                    idx: sql_sequence(write.coordinate.idx)?,
                    key: write.key,
                    message: message.to_string(),
                })
            })
        }).collect()
    }

    pub(super) fn projection_mask(&self) -> CommitMask<'_> {
        self.masks.for_commit(
            self.product_id,
            self.target.session_id,
            self.target.agent_id,
            self.mask_config,
        )
    }

    fn timeline_fact<'a>(&'a self, row: &'a FoldedRow<'a>) -> TimelineFact<'a> {
        TimelineFact {
            session_id: self.target.session_id,
            agent_id: self.target.agent_id,
            seq: row.seq,
            rev: self.batch.version.revision,
            run_id: Some(self.run_id),
            step: row.step,
            kind: row.draft.kind.name(),
            content: row.projected_content(),
            occurred_at: self.batch.occurred_at,
        }
    }

    async fn timeline(
        &self,
        conn: &mut MySqlConnection,
        rows: &[FoldedRow<'_>],
        masking: &mut CommitMask<'_>,
    ) -> Result<Option<Vec<TimelineEntry>>, StoreError> {
        let mut patches = Vec::new();
        let mut terminal = None;
        for row in rows {
            let fact = self.timeline_fact(row);
            if row.draft.kind == RunRowKind::RunEnded {
                terminal = Some(fact);
            } else {
                let mask = masking.for_fact(row.draft.kind.name())?;
                let fact_patches = timeline_patches(fact, None, mask.as_ref())?;
                if !fact_patches.is_empty() {
                    patches.push((fact, fact_patches));
                }
            }
        }
        // Only a merge with no preceding patch needs a persisted card. Read the
        // terminal's rewind coordinate in the same scoped lookup as its card.
        let mut seen = HashSet::new();
        let mut keys = Vec::new();
        let mut colliding_insert = false;
        for (_, fact_patches) in &patches {
            for patch in fact_patches {
                let first = seen.insert(patch.key.as_str());
                if first && patch.merge {
                    keys.push(patch.key.as_str());
                } else if !first && !patch.merge {
                    colliding_insert = true;
                }
            }
        }
        // A caller-chosen Run ID can coincide with a generated entry key. Keep
        // the ordered database errors on ambiguous paths: an insert may never
        // turn into an update, and terminal coordinates require a Run card.
        if colliding_insert || (terminal.is_some() && seen.contains(self.run_id)) {
            // The per-fact projector writes correct cards, but this checkpoint
            // no longer knows their final shapes as one set.
            for row in rows {
                let mask = masking.for_fact(row.draft.kind.name())?;
                project_timeline_fact(conn, self.product_id, self.timeline_fact(row), mask.as_ref()).await?;
            }
            return Ok(None);
        }
        if !self.is_main {
            let details = self.child_details(rows, masking)?;
            record_subagent_details(conn, self.product_id, self.target, &details, self.limits).await?;
        }
        if terminal.is_some() {
            keys.push(self.run_id);
        }
        let mut prior = self.prior_cards(conn, &keys, terminal.is_some()).await?;
        if let Some(fact) = terminal {
            let card = prior.get(self.run_id).filter(|card| card.kind == "run")
                .ok_or(StoreError::InconsistentState)?;
            let coordinates = TerminalCoordinates {
                rewind_to_seq: self.is_main.then_some(card.rewind_to_seq.unwrap_or(0)),
                fork_to_seq: self.is_main.then_some(fact.seq),
            };
            // A Run card carries no model output.
            patches.push((fact, timeline_patches(fact, Some(coordinates), None)?));
        }

        let mut positions = HashMap::<String, usize>::new();
        let mut writes = Vec::<CardWrite>::new();
        for (fact, fact_patches) in patches {
            let mut next_idx = 0;
            for patch in fact_patches {
                if patch.merge && let Some(&index) = positions.get(&patch.key) {
                    writes[index].merge(fact, &patch)?;
                    continue;
                }
                let old = prior.remove(&patch.key);
                let write = CardWrite::new(fact, patch, next_idx, old)?;
                if write.previous_last_seq.is_none() {
                    // The old per-fact projector also consumes an index only
                    // for inserts, including a merge with no prior card.
                    next_idx += 1;
                }
                positions.insert(write.entry_key.clone(), writes.len());
                writes.push(write);
            }
        }
        // R-06. Each card's final shape is known here: an update keeps its stored
        // coordinate and an insert takes the index the batch assigned. Hand them
        // to the caller for the checkpoint's public documents. One card whose
        // public shape is not known leaves the whole set uncollected.
        // The reader bounds stored payload bytes before decoding public cards.
        // Apply the same limit even when the public fields would encode smaller.
        let entries = self.entries(&writes, &[]);
        let (inserts, updates): (Vec<_>, Vec<_>) = writes.iter()
            .partition(|card| card.previous_last_seq.is_none());
        self.insert_cards(conn, &inserts).await?;
        self.update_cards(conn, &updates).await?;
        Ok(entries)
    }

    fn child_details<'a>(
        &'a self,
        rows: &[FoldedRow<'a>],
        masking: &mut CommitMask<'_>,
    ) -> Result<Vec<SubagentDetail>, StoreError> {
        let mut details = Vec::new();
        for row in rows {
            let mask = masking.for_fact(row.draft.kind.name())?;
            if let Some(detail) = SubagentDetail::project(self.timeline_fact(row), mask.as_ref())? {
                details.push(detail);
            }
        }
        Ok(details)
    }

    fn entries(&self, writes: &[CardWrite], updates: &[CardWrite]) -> Option<Vec<TimelineEntry>> {
        if self.capture_public_entries
            && writes.len() + updates.len() <= crate::store::observe::MAX_TIMELINE_CHANGES
            && writes.iter().chain(updates).map(|card| card.payload.len()).sum::<usize>()
                <= crate::store::observe::docs::MAX_DOCS_BATCH_BYTES
        {
            writes.iter().chain(updates).map(|card| self.entry(card)).collect()
        } else {
            None
        }
    }

    async fn prior_cards(
        &self,
        conn: &mut MySqlConnection,
        keys: &[&str],
        terminal: bool,
    ) -> Result<HashMap<String, PriorCard>, StoreError> {
        let mut prior = HashMap::new();
        let limits = self.limits.reserve(self.product_id.len() + self.target.session_id.len() + self.target.agent_id.len() + self.run_id.len());
        for chunk in limits.chunks(keys, |key| json_key_bytes(key)) {
            type PriorRow = (String, i64, i64, Option<String>, i64, String, String, Option<i64>);
            let rows: Vec<PriorRow> = query_as(
                "SELECT t.entry_key COLLATE utf8mb4_0900_ai_ci, t.seq, t.idx,
                        t.run_id COLLATE utf8mb4_0900_ai_ci, t.last_seq,
                        t.kind COLLATE utf8mb4_0900_ai_ci, t.payload,
                        CASE WHEN t.entry_key = ? AND t.kind = 'run' THEN (
                            SELECT older.last_seq FROM view_timeline AS older
                            WHERE older.session_id = t.session_id AND older.agent_id = t.agent_id AND older.product_id = t.product_id
                              AND older.kind = 'run' AND older.seq < t.seq AND older.ended_at IS NOT NULL
                            ORDER BY older.seq DESC, older.idx DESC LIMIT 1
                        ) END
                 FROM JSON_TABLE(?, '$[*]' COLUMNS (
                    id VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$' ERROR ON ERROR
                 )) AS wanted
                 STRAIGHT_JOIN view_timeline AS t FORCE INDEX (view_timeline_entry)
                    ON t.session_id = ? AND t.agent_id = ? AND t.product_id = ?
                    AND t.entry_key_digest = UNHEX(SHA2(CAST(wanted.id AS BINARY), 256))
                    AND t.entry_key = wanted.id",
            )
            .bind((terminal && self.is_main).then_some(self.run_id))
            .bind(serde_json::to_string(chunk).map_err(|_| StoreError::InconsistentState)?)
            .bind(self.target.session_id)
            .bind(self.target.agent_id)
            .bind(self.product_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
            for (key, seq, idx, run_id, last_seq, kind, payload, rewind_to_seq) in rows {
                prior.insert(key, PriorCard { seq, idx, run_id, last_seq, kind, payload, rewind_to_seq });
            }
        }
        Ok(prior)
    }

    fn card_insert<'a>(&'a self, card: &'a CardWrite, rev: i64) -> CardInsert<'a> {
        CardInsert { target: self.target, run_id: self.run_id, rev, card }
    }

    async fn insert_cards(
        &self,
        conn: &mut MySqlConnection,
        cards: &[&CardWrite],
    ) -> Result<(), StoreError> {
        let rev = sql_sequence(self.batch.version.revision)?;
        let inserts: Vec<_> = cards.iter().map(|card| self.card_insert(card, rev)).collect();
        for chunk in self.limits.chunks(&inserts, |row| row.bytes(self.product_id)) {
            insert_card_rows(conn, self.product_id, chunk).await?;
        }
        Ok(())
    }

    async fn update_cards(
        &self,
        conn: &mut MySqlConnection,
        cards: &[&CardWrite],
    ) -> Result<(), StoreError> {
        let rev = sql_sequence(self.batch.version.revision)?;
        match cards {
            [] => return Ok(()),
            [card] => return self.update_card(conn, card, rev).await,
            _ => {}
        }
        // Encode each row before sizing the chunks so that escaped card text
        // counts toward the packet limit. Keep each payload as opaque text.
        let encoded = cards.iter().map(|card| {
            Ok((*card, CardUpdate::encode(self.target, card, rev)?))
        }).collect::<Result<Vec<_>, StoreError>>()?;
        let limits = self.limits.reserve(self.product_id.len() + 768);
        for chunk in limits.chunks(&encoded, |(_, row)| row.len() + 1) {
            if let [(card, _)] = chunk {
                self.update_card(conn, card, rev).await?;
                continue;
            }
            let batch = json_array(chunk.iter().map(|(_, row)| row.as_str()));
            update_card_batch(conn, self.product_id, batch, Some(self.batch.occurred_at), chunk.len()).await?;
        }
        Ok(())
    }

    async fn update_card(
        &self,
        conn: &mut MySqlConnection,
        card: &CardWrite,
        rev: i64,
    ) -> Result<(), StoreError> {
        // The prior-card read already resolved the primary coordinate.
        let updated = query(
            "UPDATE view_timeline SET last_seq = ?, rev = ?, kind = ?, payload = ?,
                 ended_at = COALESCE(?, ended_at), completed = completed OR ?
             WHERE product_id = ? AND session_id = ? AND agent_id = ?
               AND seq = ? AND idx = ? AND last_seq = ?",
        )
        .bind(card.last_seq).bind(rev).bind(card.kind.name()).bind(&card.payload)
        .bind(card.ended_at).bind(card.completed).bind(self.product_id)
        .bind(self.target.session_id).bind(self.target.agent_id)
        .bind(card.seq).bind(card.idx).bind(card.previous_last_seq)
        .execute(conn).await.map_err(backend)?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::InconsistentState);
        }
        Ok(())
    }
}

pub(super) fn json_array<'a>(rows: impl Iterator<Item = &'a str> + Clone) -> String {
    let mut batch = String::with_capacity(2 + rows.clone().map(|row| row.len() + 1).sum::<usize>());
    batch.push('[');
    for (index, row) in rows.enumerate() {
        if index != 0 {
            batch.push(',');
        }
        batch.push_str(row);
    }
    batch.push(']');
    batch
}

async fn update_card_batch(
    conn: &mut MySqlConnection,
    product_id: &str,
    batch: String,
    terminal_at: Option<f64>,
    count: usize,
) -> Result<(), StoreError> {
    // Every terminal in a group shares the post-lock database timestamp.
    let updated = query(
        "UPDATE JSON_TABLE(?, '$[*]' COLUMNS (
            session_id VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session_id' ERROR ON ERROR,
            agent_id VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent_id' ERROR ON ERROR,
            seq BIGINT PATH '$.seq' ERROR ON ERROR,
            idx BIGINT PATH '$.idx' ERROR ON ERROR,
            prior_last_seq BIGINT PATH '$.prior_last_seq' ERROR ON ERROR,
            last_seq BIGINT PATH '$.last_seq' ERROR ON ERROR,
            rev BIGINT PATH '$.rev' ERROR ON ERROR,
            kind VARCHAR(32) PATH '$.kind' ERROR ON ERROR,
            payload LONGTEXT CHARACTER SET utf8mb4 PATH '$.payload' ERROR ON ERROR,
            terminal TINYINT PATH '$.terminal' ERROR ON ERROR,
            completed TINYINT PATH '$.completed' ERROR ON ERROR
         )) AS p
         STRAIGHT_JOIN view_timeline AS t FORCE INDEX (PRIMARY)
            ON t.product_id = ? AND t.session_id = p.session_id AND t.agent_id = p.agent_id
            AND t.seq = p.seq AND t.idx = p.idx AND t.last_seq = p.prior_last_seq
         SET t.last_seq = p.last_seq, t.kind = p.kind, t.payload = p.payload,
             t.ended_at = CASE WHEN p.terminal THEN ? ELSE t.ended_at END,
             t.completed = t.completed OR p.completed, t.rev = p.rev",
    )
    .bind(batch).bind(product_id).bind(terminal_at)
    .execute(conn).await.map_err(backend)?;
    if updated.rows_affected() != count as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct CardUpdate<'a> {
    session_id: &'a str,
    agent_id: &'a str,
    seq: i64,
    idx: i64,
    prior_last_seq: i64,
    last_seq: i64,
    rev: i64,
    kind: &'a str,
    payload: &'a str,
    terminal: bool,
    completed: bool,
}

impl CardUpdate<'_> {
    fn encode(target: Target<'_>, card: &CardWrite, rev: i64) -> Result<String, StoreError> {
        let update = CardUpdate {
            session_id: target.session_id,
            agent_id: target.agent_id,
            seq: card.seq,
            idx: card.idx,
            prior_last_seq: card.previous_last_seq.ok_or(StoreError::InconsistentState)?,
            last_seq: card.last_seq,
            rev,
            kind: card.kind.name(),
            payload: &card.payload,
            terminal: card.ended_at.is_some(),
            completed: card.completed,
        };
        serde_json::to_string(&update).map_err(|_| StoreError::InconsistentState)
    }
}

struct CardInsert<'a> {
    target: Target<'a>,
    run_id: &'a str,
    rev: i64,
    card: &'a CardWrite,
}

impl CardInsert<'_> {
    fn bytes(&self, product_id: &str) -> usize {
        product_id.len() + self.target.session_id.len() + self.target.agent_id.len()
            + self.run_id.len() + self.card.bytes()
    }
}

async fn insert_card_rows(
    conn: &mut MySqlConnection,
    product_id: &str,
    rows: &[CardInsert<'_>],
) -> Result<(), StoreError> {
    let mut statement = QueryBuilder::<MySql>::new(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq,
             rev, run_id, step, kind, request_id, payload, ended_at, completed) ",
    );
    statement.push_values(rows, |mut out, row| {
        let card = row.card;
        out.push_bind(product_id).push_bind(row.target.session_id)
            .push_bind(row.target.agent_id)
            .push_bind(card.seq)
            .push_bind(card.idx)
            .push_bind(card.entry_key.as_str())
            .push_bind(card.last_seq)
            .push_bind(row.rev)
            .push_bind(row.run_id)
            .push_bind(card.step)
            .push_bind(card.kind.name())
            .push_bind(card.request_id.as_deref())
            .push_bind(card.payload.as_str())
            .push_bind(card.ended_at)
            .push_bind(card.completed);
    });
    if statement.build().execute(conn).await.map_err(backend)?.rows_affected() != rows.len() as u64 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

impl CardWrite {
    fn bytes(&self) -> usize {
        self.entry_key.len() + self.kind.name().len() + self.request_id.as_deref().map_or(0, str::len)
            + self.payload.len() + 200
    }
}

impl Checkpoint<'_> {
    /// R-06. The public entry of a card this checkpoint wrote, in the shape the
    /// committed read gives it: the same allowlisted fields, the same revision,
    /// and the stored coordinate an update kept.
    ///
    /// A user input still needs its compaction flag. Other cards go through
    /// the same digest, result-coordinate and field checks as a reader. If the
    /// public shape is unknown, leave this checkpoint to the read path.
    fn entry(&self, card: &CardWrite) -> Option<TimelineEntry> {
        if card.kind == TimelineKind::UserInput {
            return None;
        }
        // The same two steps as the committed read: select what a stored card
        // holds, take `replaces` out as the entry's own field, then keep only
        // what the public projection of this kind shows.
        let run = Some(self.run_id);
        let mut stored = decode_timeline_card(card.kind, run, &card.entry_key, &card.payload).ok()?;
        validate_tool_card(card.kind, run, &card.entry_key, card.last_seq, &mut stored).ok()?;
        let replaces = match stored.remove("replaces") {
            Some(value) => serde_json::from_value::<Vec<String>>(value).ok()?,
            None => Vec::new(),
        };
        Some(TimelineEntry {
            agent_id: self.target.agent_id.to_owned(),
            coordinate: TimelineCoordinate { seq: card.seq, idx: card.idx },
            entry_key: card.entry_key.clone(),
            last_seq: card.last_seq,
            rev: sql_sequence(self.batch.version.revision).ok()?,
            run_id: Some(self.run_id.to_owned()),
            step: card.step,
            kind: card.kind,
            replaces,
            payload: timeline_fields(card.kind, &stored),
        })
    }
}
