//! SV-03, MB-01. Concurrent publishers share a consistent read. An ordinal
//! identifies each request, including repeated targets with different floors.
use super::*;
use crate::{
    providers::mysql::database::{Checkout, read_batch::BatchRead},
    store::observe::docs::{DirectoryRead, DocsBatch, PublicationSupplement, PublicationHead, PublicationPage, PUBLICATION_CONTEXT_MESSAGE_BYTES, PUBLICATION_CONTEXT_ROWS},
};
use std::sync::LazyLock;

pub(in crate::providers::mysql) use crate::store::observe::docs::PublicationRead;

// None requests an independent, freshly authorized snapshot. Never mix the
// results of a partial read with rows read after releasing its transaction.
type Answer = Option<Result<DocsBatch, ObserveError>>;

pub(in crate::providers::mysql) enum Probe {
    Answer(Answer),
    Supplement(PublicationSupplement),
}

pub(super) async fn read(
    provider: &MysqlProvider, product: &str, target: &Target, from: i64, min: i64,
) -> Result<Answer, StoreError> {
    let request = PublicationRead(product.into(), target.session.clone(), target.agent.clone(), from, min);
    if !request.bounded() { return Ok(None); }
    match provider.publication_batcher.read(provider, request.clone()).await? {
        Probe::Answer(answer) => Ok(answer),
        Probe::Supplement(kind) => {
            let mut conn = provider.checkout().await?;
            let answer = supplement(&mut conn, request, kind).await;
            if answer.is_ok() { conn.finish_autocommit_read().await?; }
            Ok(answer.transpose())
        }
    }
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
    let context_limit = PUBLICATION_CONTEXT_ROWS + 1;
    // Keep raw message and card bytes inside JSON strings. Packing only small
    // intervals limits escaping and packet expansion even with a cold pool.
    // The count and context LIMITs are unordered on purpose. A sentinel rejects the whole
    // interval, while complete rows are ordered after decoding. A dependent
    // filesort could visit every eligible row just to count the first page.
    // Seek the newest child first. A dynamic range on a JSON_TABLE floor
    // can scan all older children before it finds the first change.
    format!("SELECT /*+ NO_BNL(budget, ctx) */ h.*, budget.card_count, budget.payload_bytes,
            h.sid COLLATE utf8mb4_0900_ai_ci AS subject_session,
            CASE WHEN budget.card_count BETWEEN 1 AND 64
                      AND budget.payload_bytes <= LEAST(131072, @@max_allowed_packet DIV 16)
                      AND h.inbox_count=0 AND NOT h.changed_children THEN (
                SELECT CAST(JSON_ARRAYAGG(JSON_ARRAY(t.seq, t.idx, t.entry_key, t.last_seq, t.rev,
                    t.run_id, t.step, t.kind, t.payload)) AS CHAR CHARACTER SET utf8mb4)
                FROM view_timeline t FORCE INDEX (view_timeline_revision)
                WHERE t.product_id=h.owner_id AND t.session_id=h.sid AND t.agent_id=h.aid AND t.rev>h.floor_rev
            ) END AS interval_cards,
            CAST(ctx.entries AS CHAR CHARACTER SET utf8mb4) AS context_entries
        FROM (
            SELECT CAST(r.ordinal AS SIGNED) AS slot, r.floor_rev,
                   a.product_id AS owner_id, a.session_id AS sid, a.agent_id AS aid,
                   {AGENT_SUMMARY}, {AGENT_EXTRA}, {COMPLETED_ID},
                   CASE WHEN a.inbox_rev > r.floor_rev THEN ({inbox}) ELSE 0 END AS inbox_count,
                   COALESCE((SELECT c.subagent_change_rev FROM view_agent c FORCE INDEX (view_agent_subagent_changes)
                       WHERE c.product_id=a.product_id AND c.session_id=a.session_id AND c.parent_agent_id=a.agent_id
                       ORDER BY c.product_id DESC, c.session_id DESC, c.parent_agent_id DESC, c.subagent_change_rev DESC LIMIT 1), 0) > r.floor_rev AS changed_children,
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
                    AND t.rev > h.floor_rev LIMIT {limit}) bounded
        ) budget
        STRAIGHT_JOIN LATERAL (
            SELECT JSON_ARRAYAGG(JSON_ARRAY(c.entry_key,c.seq,c.idx,c.message)) AS entries FROM (
                SELECT entry_key, seq, idx,
                    CASE WHEN OCTET_LENGTH(message)<={PUBLICATION_CONTEXT_MESSAGE_BYTES} THEN message END AS message
                FROM view_context
                WHERE product_id=h.owner_id AND session_id=h.sid AND agent_id=h.aid
                  AND state='active' AND h.context_used IS NULL AND h.agent_rev>h.floor_rev
                  AND h.inbox_count=0 AND NOT h.changed_children
                LIMIT {context_limit}
            ) c
        ) ctx", max = PublicationRead::MAX_REQUESTS)
});

fn slot(row: &MySqlRow, len: usize) -> Result<usize, StoreError> {
    let n: i64 = field(row, "slot")?;
    if n < 1 || n > len as i64 { return Err(StoreError::InconsistentState); }
    Ok(n as usize - 1)
}

impl BatchRead for PublicationRead {
    const GATHER_DOCUMENTS: bool = true;
    type Output = Probe;
    const SQL: &'static str = REQUESTS;
    const MAX_REQUESTS: usize = Self::GROUP_LIMIT;
    fn statement_bytes() -> usize { HEADS.len() }

    async fn read_one(self, conn: Checkout) -> Result<Probe, StoreError> {
        let json = serde_json::to_string(std::slice::from_ref(&self)).map_err(StoreError::backend)?;
        probe(conn, &[self], &json).await?.pop().ok_or(StoreError::InconsistentState)
    }

    async fn read_batch(conn: Checkout, json: String) -> Result<Vec<Probe>, StoreError> {
        let requests: Vec<Self> = serde_json::from_str(&json).map_err(StoreError::backend)?;
        probe(conn, &requests, &json).await
    }
}

async fn probe(mut conn: Checkout, requests: &[PublicationRead], json: &str) -> Result<Vec<Probe>, StoreError> {
    let heads = match query(&HEADS).bind(json).fetch_all(&mut *conn).await {
        Ok(heads) => heads,
        // The optional context relation can be unavailable. Reauthorize
        // independently so a metered interval does not depend on it.
        Err(sqlx_core::error::Error::Database(error)) if error.code().as_deref() == Some("42S02") => {
            return Ok(requests.iter().map(|_| Probe::Answer(None)).collect());
        }
        Err(error) => return Err(backend(error)),
    };
    conn.finish_autocommit_read().await?;
    let mut rows: Vec<Option<MySqlRow>> = requests.iter().map(|_| None).collect();
    for row in heads {
        let i = slot(&row, requests.len())?;
        let request = &requests[i];
        if rows[i].is_some() || field::<&str>(&row, "catalogue_product")? != request.0
            || field::<&str>(&row, "subject_session")? != request.1
            || field::<&str>(&row, "agent_id")? != request.2
        {
            return Err(StoreError::InconsistentState);
        }
        rows[i] = Some(row);
    }
    let mut budget = crate::store::observe::docs::MAX_DOCS_BATCH_BYTES;
    Ok(requests.iter().zip(rows).map(|(request, row)| match row {
        None => Probe::Answer(Some(Err(StoreError::AgentNotFound.into()))),
        Some(row) => inline(request, &row, &mut budget).unwrap_or_else(|e| Probe::Answer(Some(Err(e)))),
    }).collect())
}

fn inline(
    request: &PublicationRead, row: &MySqlRow, budget: &mut usize,
) -> Result<Probe, ObserveError> {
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
    let supplement = head.supplement(request);
    let answer = PublicationPage::inline(
        request, head, budget, field(row, "tool_sources")?,
        || snapshot_head(&request.1, row),
        field(row, "context_entries")?,
        |count| interval_cards(row, count),
    )?;
    Ok(match (answer, supplement) {
        (None, Some(kind)) => Probe::Supplement(kind),
        (answer, _) => Probe::Answer(answer.map(Ok)),
    })
}

fn interval_cards(row: &MySqlRow, count: i64) -> Result<Option<Vec<Card>>, ObserveError> {
    if count == 0 { return Ok(Some(Vec::new())); }
    let Some(encoded) = field::<Option<&str>>(row, "interval_cards")? else { return Ok(None); };
    let mut records: Vec<CardFields<String>> =
        serde_json::from_str(encoded).map_err(|_| StoreError::InconsistentState)?;
    if usize::try_from(count) != Ok(records.len()) {
        return Err(StoreError::InconsistentState.into());
    }
    // JSON_ARRAYAGG has no order guarantee. The revision index breaks ties
    // with the remaining primary key fields (seq, idx).
    records.sort_unstable_by_key(|r| (r.4, r.0, r.1));
    records.into_iter().map(decode_card).collect::<Result<_, _>>().map(Some)
}

// Recheck the entire interval. A simultaneous parent write, archive, or
// revocation can invalidate the hint. A miss requires a full snapshot.
const UNCHANGED_AGENT: &str = "FROM view_agent a
    JOIN products p ON p.id=a.product_id AND p.status='enabled'
    WHERE a.product_id=? AND a.main_session_id=? AND a.agent_id=? AND a.creation_state='created'
      AND a.rev>=? AND a.agent_rev BETWEEN 0 AND ?
      AND NOT EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id=a.product_id AND b.session_id=a.session_id)
      AND NOT EXISTS (SELECT 1 FROM view_timeline t FORCE INDEX (view_timeline_revision)
          WHERE t.product_id=a.product_id AND t.session_id=a.session_id AND t.agent_id=a.agent_id AND t.rev>?)";

static INBOX_ONLY: LazyLock<String> = LazyLock::new(|| {
    let budget = inbox_budget_sql(OBSERVED_INBOX);
    format!("SELECT h.rev, h.agent_rev, h.inbox_rev, {INBOX_FIELDS}
        FROM (
            SELECT a.product_id, a.session_id, a.agent_id, a.rev, a.agent_rev, a.inbox_rev,
                   ({budget}) AS n
            {UNCHANGED_AGENT} AND a.inbox_rev>? AND NOT {CHANGED_CHILDREN} LIMIT 1
        ) h
        STRAIGHT_JOIN inbox i ON h.n BETWEEN 1 AND {INBOX_ROWS} AND i.product_id=h.product_id
           AND i.session_id=h.session_id AND i.agent_id=h.agent_id AND i.kind <> 'system_notice'
        LEFT JOIN inbox_receipt r ON r.arrival=i.arrival ORDER BY i.arrival LIMIT {INBOX_ROWS}")
});

// Limit the repeated parent columns and refuse a partial directory.
const SMALL_DIRECTORY: usize = 8;
static DIRECTORY_ONLY: LazyLock<String> = LazyLock::new(|| format!(
    "SELECT h.rev AS parent_rev, h.agent_rev AS parent_agent_rev, h.inbox_rev AS parent_inbox_rev,
            h.config AS parent_config, h.blocks AS parent_blocks, {CHILD_FIELDS}
     FROM (
         SELECT a.product_id, a.session_id, a.agent_id, a.rev, a.agent_rev, a.inbox_rev, a.config, a.blocks
         {UNCHANGED_AGENT} AND a.inbox_rev BETWEEN 0 AND ? AND NOT {PENDING_CHILDREN}
         AND COALESCE(OCTET_LENGTH(a.config),0)+COALESCE(OCTET_LENGTH(a.blocks),0)<=65536 LIMIT 1
     ) h
     STRAIGHT_JOIN view_agent a FORCE INDEX (view_agent_subagent_changes)
       ON a.product_id=? AND a.session_id=? AND a.parent_agent_id=?
      AND a.creation_state IN ('dispatched','created') AND a.subagent_change_rev>?
     ORDER BY a.subagent_change_rev, a.agent_id LIMIT {}", SMALL_DIRECTORY + 1));

async fn supplement(
    conn: &mut MySqlConnection, request: PublicationRead, kind: PublicationSupplement,
) -> Result<Option<DocsBatch>, ObserveError> {
    let PublicationRead(product, session, agent, from, min) = &request;
    let sql = match kind {
        PublicationSupplement::Inbox => &*INBOX_ONLY,
        PublicationSupplement::Directory => &*DIRECTORY_ONLY,
    };
    let mut select = query(sql).bind(product).bind(session).bind(agent).bind(min)
        .bind(from).bind(from).bind(from);
    if matches!(kind, PublicationSupplement::Directory) {
        // Bind the same authorized key directly so InnoDB can seek the
        // (product, session, parent, change revision) range, not just its prefix.
        select = select.bind(product).bind(session).bind(agent);
    }
    let rows = select.bind(from).fetch_all(conn).await.map_err(backend)?;
    let Some(row) = rows.first() else { return Ok(None); };
    match kind {
        PublicationSupplement::Inbox => request.inbox_only(
            field(row, "rev")?, field(row, "agent_rev")?, decode_inbox(&rows, field(row, "inbox_rev")?)?,
        ),
        PublicationSupplement::Directory if rows.len() > SMALL_DIRECTORY => Ok(None),
        PublicationSupplement::Directory => DirectoryRead(request).project(
            field(row, "parent_rev")?, field(row, "parent_agent_rev")?, field(row, "parent_inbox_rev")?,
            field(row, "parent_blocks")?, field(row, "parent_config")?,
            |agent, config, rev| decode_subagents(&rows, agent, config, rev),
        ),
    }
}
