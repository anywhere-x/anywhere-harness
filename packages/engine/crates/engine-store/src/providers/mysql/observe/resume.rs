//! Concurrent authorized attachment and resume reads share one bounded MySQL snapshot.

use std::sync::{Arc, LazyLock};

use serde::{Deserialize, Serialize};

use super::{
    CARD_FIELDS, MAX_TIMELINE_CHANGES, ObserveError, Principal, RevisionFloor,
    StoreError, Target, TimelineChangeHead, TimelineChanges, backend, field, finish_timeline_changes,
    bind_timeline_change_head, query, read_timeline_changes, timeline_change_head_sql,
};
use crate::providers::mysql::database::{
    Checkout,
    read_batch::{BatchRead, MAX_IDENTIFIER_BYTES},
};
use crate::store::observe::docs::MAX_DOCS_BATCH_BYTES;

// None asks only this caller to reauthorize and read an independent snapshot.
type Answer = Option<Result<TimelineChanges, ObserveError>>;

#[derive(Deserialize, Serialize)]
pub(in crate::providers::mysql) struct ResumeRead {
    product: String,
    session: String,
    agent: String,
    auth_version: i64,
    key_version: i64,
    floor: i64,
    attach: bool,
}

pub(super) fn accepts(principal: &Principal<'_>, target: &Target) -> bool {
    [principal.product, &target.session, &target.agent]
        .iter()
        .all(|id| id.len() <= MAX_IDENTIFIER_BYTES)
}

impl ResumeRead {
    pub(super) fn new(principal: &Principal<'_>, target: &Target, floor: i64, attach: bool) -> Self {
        Self {
            product: principal.product.to_owned(),
            session: target.session.clone(),
            agent: target.agent.clone(),
            auth_version: principal.auth_version,
            key_version: principal.key_version,
            floor,
            attach,
        }
    }

    fn revision_floor(&self) -> RevisionFloor {
        if self.attach { RevisionFloor::AttachAfter(self.floor) } else { RevisionFloor::ResumeAfter(self.floor) }
    }

    fn target(&self) -> Target {
        Target { session: self.session.clone(), agent: self.agent.clone() }
    }
}

// Each arm keeps the same parameterized index range as a single read. MySQL
// can scan the full range before LIMIT when it takes the keys and revision
// floor from a joined row. UNION ALL keeps one statement and one read view.
static HEADS: LazyLock<Vec<String>> = LazyLock::new(|| {
    let arm = format!("({})", timeline_change_head_sql(true));
    (1..=ResumeRead::MAX_REQUESTS)
        .map(|count| vec![arm.as_str(); count].join(" UNION ALL "))
        .collect()
});

#[derive(Serialize)]
struct CardRequest<'a> {
    slot: usize,
    product: &'a str,
    session: &'a str,
    agent: &'a str,
    floor: i64,
}

static CARDS: LazyLock<String> = LazyLock::new(|| format!(
    "SELECT r.slot, {CARD_FIELDS}
     FROM JSON_TABLE(?, '$[*]' COLUMNS (
        slot BIGINT PATH '$.slot' ERROR ON ERROR,
        product_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.product' ERROR ON ERROR,
        session_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.session' ERROR ON ERROR,
        agent_id LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PATH '$.agent' ERROR ON ERROR,
        card_floor BIGINT PATH '$.floor' ERROR ON ERROR
     )) AS r
     STRAIGHT_JOIN view_timeline t FORCE INDEX (view_timeline_revision)
        ON t.product_id = r.product_id AND t.session_id = r.session_id
       AND t.agent_id = r.agent_id AND t.rev > r.card_floor"
));

fn slot(row: &sqlx_mysql::MySqlRow, len: usize) -> Result<usize, StoreError> {
    let ordinal: i64 = field(row, "slot")?;
    if !(1..=len as i64).contains(&ordinal) {
        return Err(StoreError::InconsistentState);
    }
    Ok(ordinal as usize - 1)
}

impl BatchRead for ResumeRead {
    const GATHER_DOCUMENTS: bool = true;
    type Output = Answer;
    const SQL: &'static str = "";
    const MAX_REQUESTS: usize = 8;

    fn statement_bytes() -> usize {
        HEADS.last().expect("at least one resume query").len().max(CARDS.len())
    }

    async fn read_one(self, conn: Checkout) -> Result<Answer, StoreError> {
        let principal = Principal {
            product: &self.product,
            auth_version: self.auth_version,
            key_version: self.key_version,
            expiry: None,
        };
        read_timeline_changes(
            conn, &principal, &self.target(), Some(self.revision_floor()),
            Some(self.floor), Some(self.floor),
        ).await.map(Some)
    }

    async fn read_batch(conn: Checkout, json: String) -> Result<Vec<Answer>, StoreError> {
        let requests: Vec<Self> = serde_json::from_str(&json).map_err(StoreError::backend)?;
        let len = requests.len();
        let sql = len.checked_sub(1).and_then(|index| HEADS.get(index))
            .ok_or(StoreError::InconsistentState)?;
        let mut conn = conn.begin_read_snapshot().await?;
        let mut statement = query(sql);
        for (index, request) in requests.iter().enumerate() {
            let principal = Principal {
                product: &request.product,
                auth_version: request.auth_version,
                key_version: request.key_version,
                expiry: None,
            };
            statement = bind_timeline_change_head(
                statement, &principal, (&request.session, &request.agent), Some(request.floor),
                Some(request.floor), request.attach, Some(index as i64 + 1),
            );
        }
        let rows = statement.fetch_all(&mut *conn).await.map_err(backend)?;
        let mut heads: Vec<_> = (0..len).map(|_| None).collect();
        let mut cards: Vec<_> = (0..len).map(|_| None).collect();
        let mut selection = Vec::new();
        let mut remaining_bytes = MAX_DOCS_BATCH_BYTES as i64;
        let mut remaining_cards = MAX_TIMELINE_CHANGES as i64;
        for row in rows {
            let index = slot(&row, len)?;
            let head = TimelineChangeHead::decode(row);
            if let Ok(head) = &head
                && head.card_count > 0
                && head.card_count <= remaining_cards
                && head.card_bytes <= remaining_bytes
            {
                let request = &requests[index];
                selection.push(CardRequest {
                    slot: index + 1,
                    product: &request.product,
                    session: &request.session,
                    agent: &request.agent,
                    floor: request.floor,
                });
                cards[index] = Some(Vec::new());
                remaining_cards -= head.card_count;
                remaining_bytes -= head.card_bytes;
            }
            if heads[index].replace(head).is_some() {
                return Err(StoreError::InconsistentState);
            }
        }
        // The inner product join excludes denied requests before accessing
        // the target. Authorized products with missing targets have a row.
        let heads: Vec<_> = heads.into_iter()
            .map(|head| head.unwrap_or_else(|| Err(StoreError::UnverifiedProduct.into())))
            .collect();
        if !selection.is_empty() {
            let input = serde_json::to_string(&selection).map_err(StoreError::backend)?;
            match query(&CARDS).bind(input).fetch_all(&mut *conn).await {
                Ok(rows) => {
                    for row in rows {
                        cards[slot(&row, len)?].as_mut().ok_or(StoreError::InconsistentState)?.push(row);
                    }
                }
                Err(error) => {
                    // A failed card query cannot turn a decided denial into a
                    // backend error or authorize any of the other requests.
                    let error = Arc::new(backend(error));
                    return Ok(heads.into_iter().map(|head| Some(match head {
                        Ok(_) => Err(StoreError::backend(error.clone()).into()),
                        Err(error) => Err(error),
                    })).collect());
                }
            }
        }

        let mut answers = Vec::with_capacity(len);
        for ((request, head), card_rows) in requests.iter().zip(heads).zip(cards) {
            let answer = match head {
                Ok(head) => {
                    // Requests outside the group card budget use their own
                    // bounded SELECT. All additional documents and these
                    // cards still come from the original authorized snapshot.
                    finish_timeline_changes(
                        &mut conn, &request.product, &request.target(),
                        Some(request.revision_floor()), Some(request.floor),
                        Some(request.floor), head, card_rows,
                        Some(crate::store::observe::DEFAULT_SUBAGENT_PAGE),
                    ).await.transpose()
                }
                Err(error) => Some(Err(error)),
            };
            answers.push(answer);
        }
        if let Err(error) = conn.commit().await {
            let error = Arc::new(error);
            for answer in &mut answers {
                if matches!(answer, Some(Ok(_))) {
                    *answer = Some(Err(StoreError::backend(error.clone()).into()));
                }
            }
        }
        Ok(answers)
    }
}
