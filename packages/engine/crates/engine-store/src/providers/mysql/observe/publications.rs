//! SV-03, MB-01. Concurrent publishers share a consistent read. An ordinal
//! identifies each request, including repeated targets with different floors.
use super::*;
use crate::{
    providers::mysql::database::{Checkout, read_batch::BatchRead},
    store::observe::docs::{DocsBatch, PublicationHead, PublicationPage, PublicationWindow},
};
use std::sync::LazyLock;

pub(in crate::providers::mysql) use crate::store::observe::docs::PublicationRead;

// None requests an independent, freshly authorized snapshot. Never mix the
// results of a partial read with rows read after releasing its transaction.
type Answer = Option<Result<DocsBatch, ObserveError>>;

pub(super) async fn read(
    provider: &MysqlProvider, product: &str, target: &Target, from: i64, min: i64,
) -> Result<Answer, StoreError> {
    let request = PublicationRead(product.into(), target.session.clone(), target.agent.clone(), from, min);
    if !request.bounded() { return Ok(None); }
    provider.publication_batcher.read(provider, request).await
}

const REQUESTS: &str = "JSON_TABLE(?, '$[*]' COLUMNS (
    ordinal FOR ORDINALITY,
    product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[0]' ERROR ON ERROR,
    session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[1]' ERROR ON ERROR,
    agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$[2]' ERROR ON ERROR,
    floor_rev BIGINT PATH '$[3]' ERROR ON ERROR
)) AS r";

static HEADS: LazyLock<String> = LazyLock::new(|| {
    let inbox = inbox_budget_sql(OBSERVED_INBOX);
    let limit = MAX_TIMELINE_CHANGES + 1;
    format!("SELECT /*+ NO_BNL(budget) */ h.*, budget.card_count, budget.payload_bytes
        FROM (
            SELECT CAST(r.ordinal AS SIGNED) AS slot, r.floor_rev,
                   a.product_id AS owner_id, a.session_id AS sid, a.agent_id AS aid,
                   {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID},
                   CASE WHEN a.inbox_rev > r.floor_rev THEN ({inbox}) ELSE 0 END AS inbox_count,
                   EXISTS (SELECT 1 FROM view_agent c FORCE INDEX (view_agent_subagent_changes)
                       WHERE c.product_id = a.product_id AND c.session_id = a.session_id
                         AND c.parent_agent_id = a.agent_id AND c.subagent_change_rev > r.floor_rev) AS changed_children,
                   CASE WHEN OCTET_LENGTH(a.blocks) <= {INLINE_BLOCK_BYTES} THEN a.blocks END AS inline_blocks,
                   {PENDING_CHILDREN} AS pending_children
            FROM {REQUESTS}
            STRAIGHT_JOIN view_agent a ON a.product_id = r.product_id AND a.session_id = r.session_id
                AND a.agent_id = r.agent_id AND a.creation_state = 'created'
            JOIN view_agent main ON main.main_session_id = a.session_id
                AND main.creation_state = 'created' AND main.product_id = a.product_id
                AND (a.agent_id = main.agent_id OR a.parent_agent_id = main.agent_id)
            JOIN products p ON p.id = main.product_id AND p.status = 'enabled'
            WHERE NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.session_id = a.session_id AND b.product_id = a.product_id)
            LIMIT {max}
        ) h
        STRAIGHT_JOIN LATERAL (
            SELECT CAST(COUNT(*) AS SIGNED) AS card_count,
                   CAST(COALESCE(SUM(bytes), 0) AS SIGNED) AS payload_bytes
            FROM (SELECT OCTET_LENGTH(t.payload) AS bytes
                  FROM view_timeline t FORCE INDEX (view_timeline_revision)
                  WHERE t.product_id = h.owner_id AND t.session_id = h.sid AND t.agent_id = h.aid
                    AND t.rev > h.floor_rev ORDER BY t.rev LIMIT {limit}) bounded
        ) budget", max = PublicationRead::MAX_REQUESTS)
});

static CARDS: LazyLock<String> = LazyLock::new(|| format!(
    "SELECT CAST(r.ordinal AS SIGNED) AS slot, {CARD_FIELDS} FROM {REQUESTS}
     STRAIGHT_JOIN view_timeline t FORCE INDEX (view_timeline_revision)
        ON t.product_id = r.product_id AND t.session_id = r.session_id
       AND t.agent_id = r.agent_id AND t.rev > r.floor_rev ORDER BY r.ordinal, t.rev"));

// Before the first usage sample, the publisher needs the small active
// context for estimation. Bound both dimensions before transferring text.
// A sentinel row or an oversized message sends just that member back through
// the normal, independently authorized snapshot. Never use a partial context.
use crate::store::observe::docs::{PUBLICATION_CONTEXT_ROWS as CONTEXT_ROWS, PUBLICATION_CONTEXT_MESSAGE_BYTES};
static CONTEXTS: LazyLock<String> = LazyLock::new(|| format!(
    "SELECT CAST(r.ordinal AS SIGNED) AS slot, c.entry_key, c.message, c.seq
     FROM {REQUESTS}
     STRAIGHT_JOIN LATERAL (
        SELECT v.entry_key COLLATE utf8mb4_0900_ai_ci AS entry_key, v.seq, v.idx,
               CASE WHEN OCTET_LENGTH(v.message) <= {PUBLICATION_CONTEXT_MESSAGE_BYTES} THEN v.message END AS message
        FROM view_context v
        WHERE v.product_id = r.product_id AND v.session_id = r.session_id
          AND v.agent_id = r.agent_id AND v.state = 'active'
        ORDER BY v.seq, v.idx LIMIT {limit}
     ) c ORDER BY r.ordinal, c.seq, c.idx", limit = CONTEXT_ROWS + 1));

fn slot(row: &MySqlRow, len: usize) -> Result<usize, StoreError> {
    let n: i64 = field(row, "slot")?;
    if n < 1 || n > len as i64 { return Err(StoreError::InconsistentState); }
    Ok(n as usize - 1)
}

impl BatchRead for PublicationRead {
    const GATHER_DOCUMENTS: bool = true;
    type Output = Answer;
    const SQL: &'static str = REQUESTS;
    const MAX_REQUESTS: usize = Self::GROUP_LIMIT;
    fn statement_bytes() -> usize { HEADS.len().max(CARDS.len()).max(CONTEXTS.len()) }

    async fn read_one(self, conn: Checkout) -> Result<Answer, StoreError> {
        let Self(product, session, agent, from, min) = self;
        let mut conn = conn.begin_read_snapshot().await?;
        let window = PublicationWindow::new(from, min).map_err(|_| StoreError::InconsistentState)?;
        let result = project_committed_docs(&mut conn, &product, &Target { session, agent }, window).await;
        conn.commit().await?;
        Ok(Some(result))
    }

    async fn read_batch(conn: Checkout, json: String) -> Result<Vec<Answer>, StoreError> {
        let requests: Vec<Self> = serde_json::from_str(&json).map_err(StoreError::backend)?;
        let mut conn = conn.begin_read_snapshot().await?;
        let heads = query(&HEADS).bind(json).fetch_all(&mut *conn).await.map_err(backend)?;
        let mut answers: Vec<Answer> = requests.iter().map(|_| Some(Err(StoreError::AgentNotFound.into()))).collect();
        let mut selected = Vec::new();
        let mut pages = Vec::new();
        let mut unmetered = Vec::new();
        let mut contexts: Vec<Vec<MySqlRow>> = (0..requests.len()).map(|_| Vec::new()).collect();
        let mut budget = crate::store::observe::docs::MAX_DOCS_BATCH_BYTES;
        for head in heads {
            let i = slot(&head, requests.len())?;
            match Page::prepare(&requests[i], &head, &mut budget) {
                Err(error) => answers[i] = Some(Err(error)),
                Ok(None) => answers[i] = None,
                Ok(Some(page)) if page.shared.count == 0 && page.shared.estimate.is_none() => {
                    answers[i] = page.finish(Vec::new(), Vec::new());
                }
                Ok(Some(page)) => {
                    if page.shared.estimate.is_some() {
                        unmetered.push((i, &requests[i]));
                    }
                    selected.push(&requests[i]);
                    pages.push((i, page, Vec::new()));
                }
            }
        }
        // After the heads are known, a broken card read cannot overwrite a
        // refusal or prevent an independent retry. No data leaves an
        // unacknowledged snapshot, including documents with no cards.
        let completion: Result<(), StoreError> = async {
            if pages.iter().any(|(_, page, _)| page.shared.count > 0) {
                let input = serde_json::to_string(&selected).map_err(StoreError::backend)?;
                let rows = query(&CARDS).bind(input).fetch_all(&mut *conn).await.map_err(backend)?;
                for row in rows {
                    let i = slot(&row, pages.len())?;
                    pages[i].2.push(row);
                }
            }
            // Estimate last: a refused optional read can only cause a fresh
            // authorized retry for the members that needed it. A broken
            // connection or failed COMMIT still invalidates the whole snapshot.
            if !unmetered.is_empty() {
                let input: Vec<_> = unmetered.iter().map(|(_, request)| *request).collect();
                let input = serde_json::to_string(&input).map_err(StoreError::backend)?;
                match query(&CONTEXTS).bind(input).fetch_all(&mut *conn).await {
                    Ok(rows) => {
                        for row in rows {
                            let (i, _) = unmetered[slot(&row, unmetered.len())?];
                            contexts[i].push(row);
                        }
                    }
                    Err(sqlx_core::error::Error::Database(_)) => {
                        pages.retain(|(i, page, _)| {
                            if page.shared.estimate.is_none() { return true; }
                            answers[*i] = None;
                            false
                        });
                    }
                    Err(error) => return Err(backend(error)),
                }
            }
            conn.commit().await
        }.await;
        if let Err(error) = completion {
            let error = std::sync::Arc::new(error);
            for (i, _, _) in pages {
                answers[i] = Some(Err(StoreError::backend(error.clone()).into()));
            }
            for answer in &mut answers {
                if matches!(answer, Some(Ok(_))) {
                    *answer = Some(Err(StoreError::backend(error.clone()).into()));
                }
            }
            return Ok(answers);
        }
        for (i, page, rows) in pages {
            answers[i] = page.finish(rows, std::mem::take(&mut contexts[i]));
        }
        Ok(answers)
    }
}

struct Page {
    target: Target,
    shared: PublicationPage,
}

impl Page {
    fn prepare(request: &PublicationRead, row: &MySqlRow, budget: &mut usize) -> Result<Option<Self>, ObserveError> {
        let PublicationRead(_, session, agent_id, _, _) = request;
        let head = PublicationHead {
            rev: field(row, "rev")?,
            agent_rev: field(row, "agent_rev")?,
            inbox_rev: field(row, "inbox_rev")?,
            children_changed: field(row, "changed_children")?,
            inbox_count: field(row, "inbox_count")?,
            card_count: field(row, "card_count")?,
            card_bytes: field(row, "payload_bytes")?,
            needs_archive_directory: field(row, "needs_archive_directory")?,
            pending: wait_head(row)?,
        };
        Ok(PublicationPage::prepare(request, head, budget, field(row, "tool_sources")?,
            || snapshot_head(session, row))?.map(|shared| Self {
                target: Target { session: session.clone(), agent: agent_id.clone() },
                shared,
            }))
    }

    fn finish(self, rows: Vec<MySqlRow>, context: Vec<MySqlRow>) -> Answer {
        let context = if self.shared.estimate.is_some() {
            if context.len() > CONTEXT_ROWS || context.iter().any(|row| {
                !matches!(field::<Option<&str>>(row, "message"), Ok(Some(_)))
            }) {
                return None;
            }
            Some(decode_context_snapshot(context, self.shared.coverage.to_rev).ok()?)
        } else {
            None
        };
        decode_cards(rows)
            .and_then(|cards| public_entries(&self.target, cards, self.shared.coverage.to_rev))
            .and_then(|entries| self.shared.finish(entries, context))
            .transpose()
    }
}
