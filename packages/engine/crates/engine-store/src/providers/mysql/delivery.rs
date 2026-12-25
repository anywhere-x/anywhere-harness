//! DB-clock scan, claim, and atomic target effect for cross-agent deliveries.

use serde_json::{Map, Value};
use sqlx_core::{query::query, query_as::query_as, query_builder::QueryBuilder, query_scalar::query_scalar};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCursor, DeliveryEffect, DeliveryRoute,
    DeliveryFailure, DeliveryFault, DeliveryKind, DeliveryScanBoundary, QueueSubagentStop, StoreError,
    delivery::{AcceptedDelivery, PlannedDelivery, StopSubagentBy, product_stop_id}, valid_identifier,
};

use super::{
    admission::product_predicate,
    database::{Checkout, MysqlProvider, WriteStage, backend, comparison_now, db_now},
    delivery_facts,
    internal_inbox::{identity_insert_error, require_product_unarchived},
    run_state::Target,
};

use crate::store::delivery::MAX_DELIVERIES;

// Stable across processes and restarts. The SQL schema fixes the stride at 32.
fn order_counter(session: &str) -> i64 {
    use sha2::{Digest, Sha256};
    i64::from(Sha256::digest(session.as_bytes())[0] % 32) + 1
}

macro_rules! exact_id {
    () => { "delivery_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
              AND CAST(delivery_id AS BINARY) = CAST(? AS BINARY)" };
}
macro_rules! delivery_columns {
    () => { "delivery_id COLLATE utf8mb4_0900_ai_ci, session_id COLLATE utf8mb4_0900_ai_ci,
              source_agent COLLATE utf8mb4_0900_ai_ci, target_agent COLLATE utf8mb4_0900_ai_ci,
              recorded_seq, kind COLLATE utf8mb4_0900_ai_ci, content, source_principal,
              claim_token COLLATE utf8mb4_0900_ai_ci, claim_until, product_id COLLATE utf8mb4_0900_ai_ci" };
}

#[path = "delivery_children.rs"]
mod children;
#[path = "delivery_locks.rs"]
mod locks;
#[path = "delivery_inbox.rs"]
mod inbox_batch;
pub(super) use inbox_batch::{READ_RECEIPTS, WRITE_RECEIPTS};

/// Apply one child creation through the same batched fact writer used by
/// grouped deliveries. A RequestConflict is intentionally left to the caller
/// so it can preserve the legacy created-replay verification path.
pub(super) async fn create_child_with_batch(
    conn: &mut MySqlConnection,
    row: &StoredDelivery,
    dispatch: &crate::store::delivery::ChildDispatch,
    parent_call_id: &str,
    principal: Option<&Map<String, Value>>,
) -> Result<(), StoreError> {
    let creation = children::Creation::new(
        row, dispatch.clone(), parent_call_id.to_owned(), principal,
    )?;
    children::create(conn, std::slice::from_ref(&creation)).await
}

/// The outer coordinator owns COMMIT and publishes nothing on a failed or
/// uncertain transaction. The normal single-delivery path handles replays,
/// predecessors, expired claims and any unsupported member after rollback.
pub(super) async fn apply_group(
    conn: &mut MySqlConnection,
    claims: &[&DeliveryClaim],
) -> Result<Vec<DeliveryEffect>, StoreError> {
    let rows = locks::lock_group(conn, claims).await?;
    let mut messages = Vec::with_capacity(rows.len());
    let mut creates = Vec::new();
    for row in &rows {
        let action = row.action()?;
        let principal = row.principal()?;
        messages.push(action.message(&row.delivery_id, &row.source_agent, principal.clone())
            .ok_or(StoreError::InconsistentState)?);
        match action {
            AcceptedDelivery::CreateSubagent { dispatch, parent_call_id } => {
                creates.push(children::Creation::new(row, *dispatch, parent_call_id, principal.as_ref())?);
            }
            AcceptedDelivery::ReturnResult(_) | AcceptedDelivery::SubagentMessage(_) => (),
            AcceptedDelivery::Resume(next) if next.child_agent_id == row.target_agent => (),
            _ => return Err(StoreError::RequestConflict),
        }
    }
    children::create(conn, &creates).await?;
    let receipts = inbox_batch::put(conn, &rows, &messages).await?;
    if receipts.len() != claims.len() { return Err(StoreError::InconsistentState); }
    let mut delete = QueryBuilder::<MySql>::new("DELETE FROM delivery_outbox WHERE (recorded_seq, claim_token) IN ");
    delete.push_tuples(rows.iter().zip(claims), |mut out, (row, claim)| {
        out.push_bind(row.recorded_seq).push_bind(&claim.token);
    });
    // Fence the delivery claims themselves, independently of any tool deadline.
    delete.push(concat!(" AND claim_until > ", comparison_now!()));
    let deleted = delete.build().execute(conn).await.map_err(backend)?;
    if deleted.rows_affected() != rows.len() as u64 { return Err(StoreError::RequestConflict); }
    Ok(rows.into_iter().zip(receipts).map(|(row, inbox)| DeliveryEffect::Applied {
        session_id: row.session_id, agent_id: row.target_agent, inbox: Some(inbox), stopped_run: None,
    }).collect())
}

impl CrossAgentDeliveryStore for MysqlProvider {
    const PARALLEL_SESSIONS: bool = true;

    async fn enqueue_subagent_stop(&self, request: QueueSubagentStop<'_>) -> Result<Option<String>, StoreError> {
        let product = request.product.verify_shape()?;
        let session = request.session_id;
        let child = request.child_agent_id;
        if ![session, child].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(session).await?;
            query_scalar::<_, i64>(concat!(
                "SELECT CAST(1 AS SIGNED) FROM products AS p", product_predicate!(),
                " FOR SHARE OF p NOWAIT"
            ))
            .bind(&product.id).bind(product.auth_version).bind(product.key_version).bind(product.expires_at)
            .fetch_optional(&mut *conn).await.map_err(backend)?.ok_or(StoreError::UnverifiedProduct)?;
            require_product_unarchived(&mut conn, &product.id, session).await?;
            let (owner, parent, status, run): (String, Option<String>, String, Option<String>) = query_as(
                "SELECT product_id COLLATE utf8mb4_0900_ai_ci, parent_agent_id COLLATE utf8mb4_0900_ai_ci,
                        status COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci
                 FROM view_agent WHERE session_id = ? AND agent_id = ? AND creation_state = 'created'
                 ORDER BY product_id = ? DESC LIMIT 1",
            ).bind(session).bind(child).bind(&product.id).fetch_optional(&mut *conn).await.map_err(backend)?
                .ok_or(StoreError::AgentNotFound)?;
            if owner != product.id {
                return Err(StoreError::Forbidden);
            }
            let parent = parent.ok_or(StoreError::TargetIsMainAgent)?;
            match (status.as_str(), run.as_deref()) {
                ("idle" | "running", Some(run)) if valid_identifier(run) => (),
                ("idle", None) => (),
                _ => return Err(StoreError::InconsistentState),
            }
            let id = product_stop_id(session, &parent, child, run.as_deref().unwrap_or_default());
            let pending = prepare_insert(&mut conn, &product.id, id.clone(), Target { session_id: session, agent_id: &parent }, child,
                &AcceptedDelivery::StopSubagent {
                    stopped_by: StopSubagentBy::User, hint_run_id: run.clone(), run_id: run,
                }, None).await?;
            if let Some(pending) = pending {
                pending.publish(&mut conn).await?;
            }
            stage.commit(conn, true).await?;
            Ok(Some(id))
        }).await;
        stage.classify(result)
    }

    async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows: Vec<(f64, i64)> = query_as(concat!(
                "SELECT ", comparison_now!(), ", recorded_through FROM delivery_order ORDER BY id"
            )).fetch_all(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            let rows: [(_, _); 32] = rows.try_into().map_err(|_| StoreError::InconsistentState)?;
            let now = rows[0].0;
            let counters = rows.map(|(_, position)| position);
            let recorded_through = counters.into_iter().max().unwrap_or(0);
            Ok(DeliveryScanBoundary { now, recorded_through, counters: Some(counters) })
        }).await
    }

    async fn due_deliveries(&self, boundary: DeliveryScanBoundary, after: Option<DeliveryCursor>, limit: usize)
        -> Result<Vec<DeliveryCandidate>, StoreError>
    {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let rows = scan_page(&mut conn, boundary, after, limit, false).await?;
            conn.finish_autocommit_read().await?;
            Ok(rows.into_iter().map(|(candidate, _, _)| candidate).collect())
        }).await
    }

    async fn delivery_page(&self, boundary: DeliveryScanBoundary, after: Option<DeliveryCursor>, limit: usize)
        -> Result<Vec<(DeliveryCandidate, Option<DeliveryClaim>)>, StoreError>
    {
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_write().await?;
            // Claim only the rows selected and locked here. Other nodes can
            // continue from the next available row without waiting for this page.
            let rows = scan_page(&mut conn, boundary, after, limit, true).await?;
            if rows.is_empty() {
                conn.commit().await?;
                return Ok(Vec::new());
            }
            let mut update = QueryBuilder::<MySql>::new("UPDATE delivery_outbox SET claim_token = CASE recorded_seq");
            let mut page = Vec::with_capacity(rows.len());
            for (candidate, route, stop_scope) in rows {
                let token = claim_token()?;
                update.push(" WHEN ").push_bind(route.recorded_seq).push(" THEN ").push_bind(token.clone());
                page.push(candidate.reserved(token, route, stop_scope));
            }
            update.push(concat!(" END, claim_until = ", db_now!(), " + 30.0 WHERE recorded_seq IN ("));
            let mut keys = update.separated(",");
            for (candidate, _) in &page {
                keys.push_bind(candidate.cursor.recorded_seq);
            }
            update.push(concat!(") AND next_attempt_at <= ", comparison_now!(),
                " AND (claim_until IS NULL OR claim_until <= ", comparison_now!(), ")"));
            let updated = update.build().execute(&mut *conn).await.map_err(backend)?;
            if updated.rows_affected() != page.len() as u64 {
                return Err(StoreError::InconsistentState);
            }
            stage.commit(conn, true).await?;
            Ok(page)
        }).await;
        stage.classify(result)
    }

    async fn claim_delivery(&self, delivery_id: &str) -> Result<Option<DeliveryClaim>, StoreError> {
        self.claim_delivery_row(delivery_id, None).await
    }

    async fn claim_delivery_candidate(
        &self,
        candidate: &DeliveryCandidate,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        self.claim_delivery_row(&candidate.delivery_id, Some(candidate.cursor.recorded_seq)).await
    }

    async fn apply_delivery_with_partial(
        &self, claim: &DeliveryClaim, holder: &str, partial: Option<&crate::store::StopPartialOutput>,
    ) -> Result<DeliveryEffect, StoreError> {
        validate_claim(claim)?;
        if !valid_identifier(holder) {
            return Err(StoreError::InvalidIdentity);
        }
        let mut stage = WriteStage::default();
        let mut group_phase: Option<super::run::StartPhase> = None;
        let result = self.bounded(async {
            if claim.can_group(partial)
                && self.packet_limit() >= 256 * 1024
                && let Some(effect) = self.deliveries.try_group(self, claim.clone(), &mut group_phase).await?
            {
                return Ok(effect);
            }
            let Some((mut conn, row, main_present)) = self.lock_claimed_delivery(claim).await? else {
                return Ok(DeliveryEffect::NotClaimed);
            };
            let Some(until) = row.claim_until.filter(|until| until.is_finite() &&
                row.claim_token.as_deref() == Some(claim.token.as_str())) else {
                conn.commit().await?;
                return Ok(DeliveryEffect::NotClaimed);
            };
            // Both locking reads have completed. Check expiry, archive and
            // predecessor against one database sample under the session fence.
            let (live, archived, pending): (bool, bool, bool) = query_as(concat!(
                "SELECT ? > ", comparison_now!(), ",
                        EXISTS (SELECT 1 FROM archive_block WHERE session_id = ? AND product_id = ?),
                        EXISTS (SELECT 1 FROM delivery_outbox
                                WHERE session_id = ? AND source_agent = ? AND target_agent = ?
                                  AND recorded_seq < ? AND product_id = ?)"
            ))
            .bind(until)
            .bind(&row.session_id)
            .bind(&row.product_id)
            .bind(&row.session_id)
            .bind(&row.source_agent)
            .bind(&row.target_agent)
            .bind(row.recorded_seq)
            .bind(&row.product_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?;
            if !live {
                conn.commit().await?;
                return Ok(DeliveryEffect::NotClaimed);
            }
            if archived {
                return Err(StoreError::SessionArchived);
            }
            if !main_present {
                return Err(StoreError::InconsistentState);
            }
            let (effect, changed) = if pending {
                let changed = retry(&mut conn, row.recorded_seq, claim, DeliveryFailure::WaitingForPredecessor).await?;
                (DeliveryEffect::WaitingForPredecessor, changed)
            } else {
                let effect = delivery_facts::apply(&mut conn, &row, holder, partial, &self.masks).await?;
                delete(&mut conn, row.recorded_seq).await?;
                (effect, true)
            };
            stage.commit(conn, changed).await?;
            Ok(effect)
        }).await;
        match group_phase {
            Some(phase) => phase.classify(result),
            None => stage.classify(result),
        }
    }

    async fn retry_delivery(&self, claim: &DeliveryClaim) -> Result<bool, StoreError> {
        validate_claim(claim)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let Some((mut conn, row)) = self.lock_delivery(&claim.delivery_id, Some(&claim.token)).await? else {
                return Ok(false);
            };
            let changed = retry(&mut conn, row.recorded_seq, claim, DeliveryFailure::DeliveryFailed).await?;
            stage.commit(conn, changed).await?;
            Ok(changed)
        }).await;
        stage.classify(result)
    }

    async fn delivery_faults(&self, limit: usize) -> Result<Vec<DeliveryFault>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            type FaultRow = (String, String, i64, Option<String>, f64);
            let rows: Vec<FaultRow> = query_as(concat!(
                "SELECT delivery_id COLLATE utf8mb4_0900_ai_ci, kind COLLATE utf8mb4_0900_ai_ci,
                        attempts, last_failure COLLATE utf8mb4_0900_ai_ci, GREATEST(0E0, ", db_now!(), " - recorded_at)
                 FROM delivery_outbox WHERE attempts >= 10 OR recorded_at < ", db_now!(), " - 300.0
                 ORDER BY recorded_seq LIMIT ?"
            )).bind(limit.min(MAX_DELIVERIES) as u32).fetch_all(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            rows.into_iter().map(|(delivery_id, kind, attempts, last_failure, waiting_seconds)| Ok(DeliveryFault {
                delivery_id, kind: decode_kind(&kind)?, attempts,
                last_failure: last_failure.as_deref().map(DeliveryFailure::from_code).transpose()?, waiting_seconds,
            })).collect()
        }).await
    }

    async fn has_waitable_delivery(&self, session_id: &str, agent_id: &str) -> Result<bool, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let pending = has_waitable_delivery(&mut conn, Target { session_id, agent_id }).await?;
            conn.finish_autocommit_read().await?;
            Ok(pending)
        }).await
    }
}

fn claim_token() -> Result<String, StoreError> {
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| {
        StoreError::backend(std::io::Error::other("delivery claim randomness unavailable"))
    })?;
    Ok(format!("{:032X}", u128::from_be_bytes(nonce)))
}

async fn scan_page(
    conn: &mut MySqlConnection, boundary: DeliveryScanBoundary, after: Option<DeliveryCursor>,
    limit: usize, reserve: bool,
) -> Result<Vec<(DeliveryCandidate, DeliveryRoute, Option<crate::store::DeliveryStopScope>)>, StoreError> {
    let limit = boundary.page_size(after, limit)?;
    if limit == 0 { return Ok(Vec::new()); }
    let counters = boundary.counters.ok_or(StoreError::InvalidIdentity)?;
    let ceilings = serde_json::to_string(&counters).map_err(|_| StoreError::InconsistentState)?;
    let mut statement = QueryBuilder::<MySql>::new(
        "SELECT delivery_id COLLATE utf8mb4_0900_ai_ci, next_attempt_at, recorded_seq,
                session_id COLLATE utf8mb4_0900_ai_ci, kind COLLATE utf8mb4_0900_ai_ci,
                product_id COLLATE utf8mb4_0900_ai_ci, target_agent COLLATE utf8mb4_0900_ai_ci,
                IF(kind='stop_subagent', content, NULL)
         FROM delivery_outbox FORCE INDEX (delivery_due) WHERE next_attempt_at <= "
    );
    statement.push_bind(boundary.now).push(" AND recorded_seq <= ").push_bind(boundary.recorded_through)
        .push(" AND (claim_until IS NULL OR claim_until <= ").push_bind(boundary.now)
        .push(") AND recorded_seq <= CAST(JSON_EXTRACT(").push_bind(ceilings)
        .push(", CONCAT('$[', MOD(recorded_seq - 1, 32), ']')) AS SIGNED)");
    if let Some(cursor) = after {
        statement.push(" AND (next_attempt_at > ").push_bind(cursor.next_attempt_at)
            .push(" OR (next_attempt_at = ").push_bind(cursor.next_attempt_at)
            .push(" AND recorded_seq > ").push_bind(cursor.recorded_seq).push("))");
    }
    statement.push(" ORDER BY next_attempt_at, recorded_seq LIMIT ").push_bind(limit as u32);
    if reserve { statement.push(" FOR UPDATE SKIP LOCKED"); }
    type ScanRow = (String, f64, i64, String, String, String, String, Option<String>);
    let rows = statement.build_query_as::<ScanRow>().fetch_all(conn).await.map_err(backend)?;
    Ok(rows.into_iter().map(|(delivery_id, next_attempt_at, recorded_seq, session_id, kind, product, target, stop)| {
        let route = DeliveryRoute { product_id: product, session_id: session_id.clone(), recorded_seq };
        let scope = stop.and_then(|content| crate::store::DeliveryStopScope::from_row(
            &kind, &content, route.product_id.clone(), session_id, target,
        ));
        let cursor = DeliveryCursor { next_attempt_at, recorded_seq: route.recorded_seq };
        (DeliveryCandidate { session_id: route.session_id.clone(), delivery_id, cursor }, route, scope)
    }).collect())
}

impl MysqlProvider {
    async fn lock_claimed_delivery(
        &self,
        claim: &DeliveryClaim,
    ) -> Result<Option<(Checkout, StoredDelivery, bool)>, StoreError> {
        let mut conn = self.begin_write().await?;
        // The claim names its row by sequence, product, session, delivery id
        // and token, all declared by the claiming statement. Resolve that one
        // identity without locking the outbox; the product and session it
        // declares are the ones whose fence the following lock takes.
        let located: Option<(String, String, bool)> = query_as(concat!(
            "SELECT p.product_id COLLATE utf8mb4_0900_ai_ci, p.session_id COLLATE utf8mb4_0900_ai_ci,
                    m.agent_id IS NOT NULL
             FROM (
                 SELECT product_id, session_id FROM delivery_outbox
                 WHERE recorded_seq = ? AND delivery_id_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
                   AND CAST(delivery_id AS BINARY) = CAST(? AS BINARY) AND claim_token = ?
                   AND product_id = ? AND session_id = ?
             ) AS p
             LEFT JOIN view_agent AS m FORCE INDEX (view_agent_main)
               ON m.product_id = p.product_id AND m.main_session_id = p.session_id
             FOR UPDATE OF m"
        ))
        .bind(claim.route.recorded_seq).bind(&claim.delivery_id).bind(&claim.delivery_id).bind(&claim.token)
        .bind(&claim.route.product_id).bind(&claim.route.session_id)
        .fetch_optional(&mut *conn).await.map_err(backend)?;
        // A forged or replaced route, delivery id or token names no row: there
        // is nothing to lock and nothing to apply.
        let Some((product, session, main_present)) = located else {
            conn.commit().await?;
            return Ok(None);
        };
        // A missing main row still permits checking whether the claim expired
        // or was archived. Applying an effect always requires its session fence.
        Ok(lock_delivery_row(conn, &claim.delivery_id, &product, &session, claim.route.recorded_seq)
            .await?.map(|(conn, row)| (conn, row, main_present)))
    }

    async fn claim_delivery_row(
        &self,
        delivery_id: &str,
        sequence: Option<i64>,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        if !valid_identifier(delivery_id) || sequence.is_some_and(|seq| seq < 1) {
            return Err(StoreError::InvalidIdentity);
        }
        let token = claim_token()?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            // A scan already located the immutable row. A claim changes only that
            // row and never takes a session lock afterwards. Application and retry
            // still lock the session first and recheck the committed token.
            let (mut conn, row) = if let Some(seq) = sequence {
                let mut conn = self.begin_write().await?;
                let row = query_as(concat!(
                    "SELECT ", delivery_columns!(),
                    " FROM delivery_outbox WHERE recorded_seq = ? AND CAST(delivery_id AS BINARY) = CAST(? AS BINARY)
                     AND (claim_until IS NULL OR claim_until <= ", comparison_now!(), ") FOR UPDATE"
                )).bind(seq).bind(delivery_id).fetch_optional(&mut *conn).await.map_err(backend)?;
                let Some(row) = row else {
                    conn.commit().await?;
                    return Ok(None);
                };
                (conn, StoredDelivery::from_row(row))
            } else {
                let Some(locked) = self.lock_delivery(delivery_id, None).await? else {
                    return Ok(None);
                };
                locked
            };
            // Sample the DB clock after the exact row lock, including any lock wait.
            let updated = query(concat!(
                "UPDATE delivery_outbox SET claim_token = ?, claim_until = ", db_now!(),
                " + 30.0 WHERE recorded_seq = ? AND next_attempt_at <= ", comparison_now!(),
                " AND (claim_until IS NULL OR claim_until <= ", comparison_now!(), ")"
            ))
            .bind(&token)
            .bind(row.recorded_seq)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
            if updated.rows_affected() != 1 {
                conn.commit().await?;
                return Ok(None);
            }
            let route = DeliveryRoute {
                product_id: row.product_id, session_id: row.session_id, recorded_seq: row.recorded_seq,
            };
            let stop_scope = if row.kind == DeliveryKind::StopSubagent.as_str() {
                crate::store::DeliveryStopScope::from_row(
                    &row.kind, &row.content, route.product_id.clone(), route.session_id.clone(), row.target_agent,
                )
            } else {
                None
            };
            stage.commit(conn, true).await?;
            Ok(Some(DeliveryClaim { delivery_id: delivery_id.to_owned(), token, route, stop_scope }))
        }).await;
        stage.classify(result)
    }

    async fn lock_delivery(
        &self,
        id: &str,
        token: Option<&str>,
    ) -> Result<Option<(Checkout, StoredDelivery)>, StoreError> {
        let mut conn = self.checkout().await?;
        // Resolve the session and immutable row coordinate before taking the locks.
        let matches: Vec<(String, String, i64)> = query_as(concat!(
            "SELECT product_id COLLATE utf8mb4_0900_ai_ci, session_id COLLATE utf8mb4_0900_ai_ci, recorded_seq
             FROM delivery_outbox WHERE ", exact_id!(),
            " AND (? IS NULL OR claim_token = ?) LIMIT 2"
        ))
        .bind(id).bind(id)
        .bind(token).bind(token)
        .fetch_all(&mut *conn).await.map_err(backend)?;
        let (product, session, recorded_seq) = match matches.as_slice() {
            [row] => row,
            [] => {
                conn.finish_autocommit_read().await?;
                return Ok(None);
            }
            _ => {
                conn.finish_autocommit_read().await?;
                return Err(StoreError::InvalidIdentity);
            }
        };
        let conn = self.begin_existing_on(conn, session).await?;
        lock_delivery_row(conn, id, product, session, *recorded_seq).await
    }
}

async fn lock_delivery_row(
    mut conn: Checkout, id: &str, product: &str, session: &str, recorded_seq: i64,
) -> Result<Option<(Checkout, StoredDelivery)>, StoreError> {
    let row = query_as(concat!(
        "SELECT ", delivery_columns!(),
        " FROM delivery_outbox WHERE recorded_seq = ? FOR UPDATE"
    ))
    .bind(recorded_seq).fetch_optional(&mut *conn).await.map_err(backend)?
    .map(StoredDelivery::from_row);
    match row {
        None => {
            conn.commit().await?;
            Ok(None)
        }
        Some(row) if row.product_id == product && row.session_id == session && row.delivery_id == id => Ok(Some((conn, row))),
        Some(_) => Err(StoreError::InconsistentState),
    }
}

pub(super) async fn has_waitable_delivery(conn: &mut MySqlConnection, target: Target<'_>) -> Result<bool, StoreError> {
    query_scalar(
        "SELECT EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ? AND target_agent = ?
                         AND kind IN ('resume', 'subagent_message', 'return_result'))
             OR EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ? AND source_agent = ? AND kind = 'create_subagent')",
    ).bind(target.session_id).bind(target.agent_id).bind(target.session_id).bind(target.agent_id)
        .fetch_one(conn).await.map_err(backend)
}

fn validate_claim(claim: &DeliveryClaim) -> Result<(), StoreError> {
    if [claim.delivery_id.as_str(), claim.token.as_str()].into_iter().all(valid_identifier) {
        Ok(())
    } else {
        Err(StoreError::InvalidIdentity)
    }
}

pub(super) struct StoredDelivery {
    pub(super) product_id: String,
    pub(super) delivery_id: String,
    pub(super) session_id: String,
    pub(super) source_agent: String,
    pub(super) target_agent: String,
    recorded_seq: i64,
    kind: String,
    content: String,
    principal: Option<String>,
    claim_token: Option<String>,
    claim_until: Option<f64>,
}

type DeliveryRow = (String, String, String, String, i64, String, String, Option<String>, Option<String>, Option<f64>, String);

impl StoredDelivery {
    fn from_row((delivery_id, session_id, source_agent, target_agent, recorded_seq, kind, content,
                 principal, claim_token, claim_until, product_id): DeliveryRow) -> Self {
        Self { product_id, delivery_id, session_id, source_agent, target_agent, recorded_seq, kind, content,
               principal, claim_token, claim_until }
    }

    pub(super) fn action(&self) -> Result<AcceptedDelivery, StoreError> {
        let action: AcceptedDelivery = serde_json::from_str(&self.content).map_err(|_| StoreError::InconsistentState)?;
        if action.kind().as_str() != self.kind {
            return Err(StoreError::InconsistentState);
        }
        Ok(action)
    }

    pub(super) fn principal(&self) -> Result<Option<Map<String, Value>>, StoreError> {
        self.principal.as_deref().map(|raw| serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)).transpose()
    }
}

fn decode_kind(kind: &str) -> Result<DeliveryKind, StoreError> {
    match kind {
        "create_subagent" => Ok(DeliveryKind::CreateSubagent),
        "resume" => Ok(DeliveryKind::Resume),
        "subagent_message" => Ok(DeliveryKind::SubagentMessage),
        "return_result" => Ok(DeliveryKind::ReturnResult),
        "stop_subagent" => Ok(DeliveryKind::StopSubagent),
        _ => Err(StoreError::InconsistentState),
    }
}

pub(super) struct PendingDelivery<'a> {
    product_id: String,
    id: String,
    source: Target<'a>,
    target_agent: String,
    kind: DeliveryKind,
    content: String,
    principal: Option<String>,
}

/// Check the original identity under the session lock without taking the order row.
/// `None` means the identical delivery is already present in the outbox.
pub(super) async fn prepare_insert<'a>(
    conn: &mut MySqlConnection, product_id: &str, id: String, source: Target<'a>, target: &str,
    action: &AcceptedDelivery, principal: Option<String>,
) -> Result<Option<PendingDelivery<'a>>, StoreError> {
    let content = serde_json::to_string(action).map_err(|_| StoreError::InconsistentState)?;
    let kind = action.kind();
    let existing = query_as(concat!(
        "SELECT ", delivery_columns!(), " FROM delivery_outbox WHERE ", exact_id!(), " AND product_id = ?"
    )).bind(&id).bind(&id).bind(product_id).fetch_optional(conn).await.map_err(backend)?.map(StoredDelivery::from_row);
    if let Some(row) = existing {
        return if row.session_id == source.session_id && row.source_agent == source.agent_id
            && row.target_agent == target && row.kind == kind.as_str() && row.content == content
            && row.principal == principal
        { Ok(None) } else { Err(StoreError::RequestConflict) };
    }
    Ok(Some(PendingDelivery { product_id: product_id.to_owned(), id, source, target_agent: target.to_owned(), kind, content, principal }))
}

/// Check every identity from the common write plan with one indexed set read.
/// The caller holds all source-session fences until the same transaction publishes.
pub(super) async fn prepare_planned_inserts<'a>(
    conn: &mut MySqlConnection,
    rows: Vec<(Target<'a>, PlannedDelivery)>,
) -> Result<Vec<PendingDelivery<'a>>, StoreError> {
    let Some((_, first)) = rows.first() else { return Ok(Vec::new()) };
    let product = first.product_id.as_str();
    if rows.iter().any(|(source, row)| row.product_id != product
        || row.session_id != source.session_id || row.source_agent != source.agent_id)
    {
        return Err(StoreError::InconsistentState);
    }
    let ids: Vec<_> = rows.iter().map(|(_, row)| row.delivery_id.as_str()).collect();
    let payload = serde_json::to_string(&ids).map_err(|_| StoreError::InconsistentState)?;
    type Existing = (i64, String, String, String, String, String, String, String, Option<String>);
    let existing: Vec<Existing> = query_as(
        "SELECT CAST(p.ordinal AS SIGNED), d.product_id COLLATE utf8mb4_0900_ai_ci,
                d.delivery_id COLLATE utf8mb4_0900_ai_ci, d.session_id COLLATE utf8mb4_0900_ai_ci,
                d.source_agent COLLATE utf8mb4_0900_ai_ci, d.target_agent COLLATE utf8mb4_0900_ai_ci,
                d.kind COLLATE utf8mb4_0900_ai_ci, d.content, d.source_principal
         FROM JSON_TABLE(?, '$[*]' COLUMNS (
             ordinal FOR ORDINALITY,
             delivery_id LONGTEXT CHARACTER SET utf8mb4 PATH '$' ERROR ON ERROR
         )) AS p
         JOIN delivery_outbox AS d
           ON d.delivery_id_digest = UNHEX(SHA2(CAST(p.delivery_id AS BINARY), 256))
          AND CAST(d.delivery_id AS BINARY) = CAST(p.delivery_id AS BINARY)
          AND d.product_id = ?",
    ).bind(payload).bind(product).fetch_all(conn).await.map_err(backend)?;
    let mut present = std::collections::HashSet::with_capacity(existing.len());
    for (ordinal, product_id, delivery_id, session_id, source_agent, target_agent, kind, content, source_principal) in existing {
        let index = usize::try_from(ordinal).ok().and_then(|n| n.checked_sub(1))
            .filter(|&index| index < rows.len()).ok_or(StoreError::InconsistentState)?;
        let actual = PlannedDelivery { product_id, delivery_id, session_id, source_agent, target_agent,
            kind, content, source_principal };
        rows[index].1.check_existing(&actual)?;
        if !present.insert(index) { return Err(StoreError::InconsistentState); }
    }
    rows.into_iter().enumerate().filter(|(index, _)| !present.contains(index))
        .map(|(_, (source, row))| Ok(PendingDelivery {
            kind: decode_kind(&row.kind)?, product_id: row.product_id, id: row.delivery_id,
            source, target_agent: row.target_agent, content: row.content, principal: row.source_principal,
        })).collect()
}

impl PendingDelivery<'_> {
    /// Publish near the end of the same locked session transaction as preparation.
    pub(super) async fn publish(self, conn: &mut MySqlConnection) -> Result<(), StoreError> {
        // Allocate and publish in the same transaction. A rollback advances no
        // counter. All members of an O-09 group share the same session.
        let counter = order_counter(self.source.session_id);
        let updated = query("UPDATE delivery_order SET recorded_through =
            IF(recorded_through = 0, id, recorded_through + 32) WHERE id = ?")
            .bind(counter).execute(&mut *conn).await.map_err(backend)?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::InconsistentState);
        }
        write_outbox(conn, OutboxInsert::Single(self, counter)).await
    }
}

const OUTBOX_INSERT: &str = "INSERT INTO delivery_outbox (recorded_seq, product_id, delivery_id, session_id,
    source_agent, target_agent, kind, content, source_principal, recorded_at, next_attempt_at) ";
const GROUP_ROWS: &str = concat!(
    "SELECT o.recorded_through - d.seq_offset, ?, d.delivery_id, d.session_id, d.source_agent,
                d.target_agent, d.kind, d.content, d.source_principal, ", db_now!(), ", ", db_now!(),
        " FROM JSON_TABLE(?, '$[*]' COLUMNS (
            counter_id TINYINT PATH '$.counter_id' ERROR ON ERROR,
            seq_offset BIGINT PATH '$.seq_offset' ERROR ON ERROR,
            delivery_id LONGTEXT CHARACTER SET utf8mb4 PATH '$.delivery_id' ERROR ON ERROR,
            session_id LONGTEXT CHARACTER SET utf8mb4 PATH '$.session_id' ERROR ON ERROR,
            source_agent LONGTEXT CHARACTER SET utf8mb4 PATH '$.source_agent' ERROR ON ERROR,
            target_agent LONGTEXT CHARACTER SET utf8mb4 PATH '$.target_agent' ERROR ON ERROR,
            kind LONGTEXT CHARACTER SET utf8mb4 PATH '$.kind' ERROR ON ERROR,
            content LONGTEXT CHARACTER SET utf8mb4 PATH '$.content' ERROR ON ERROR,
            source_principal LONGTEXT CHARACTER SET utf8mb4 PATH '$.source_principal' ERROR ON ERROR
        )) AS d STRAIGHT_JOIN delivery_order AS o ON o.id = d.counter_id",
    );

enum OutboxInsert<'a> {
    Single(PendingDelivery<'a>, i64),
    Group { product: &'a str, payload: String, expected: usize },
}

// Both publishers allocate under the order lock before entering the same
// insertion and identity-error boundary. Single writes keep direct bindings
// for payloads larger than the group budget.
async fn write_outbox(conn: &mut MySqlConnection, rows: OutboxInsert<'_>) -> Result<(), StoreError> {
    const SINGLE_ROW: &str = concat!(
        "SELECT recorded_through, ?, ?, ?, ?, ?, ?, ?, ?, ", db_now!(), ", ", db_now!(),
        " FROM delivery_order WHERE id = ?"
    );
    let select = match &rows {
        OutboxInsert::Single(..) => SINGLE_ROW,
        OutboxInsert::Group { .. } => GROUP_ROWS,
    };
    let sql = format!("{OUTBOX_INSERT}{select}");
    let statement = query(&sql);
    let (statement, expected) = match rows {
        OutboxInsert::Single(row, counter) => (
            statement.bind(row.product_id).bind(row.id).bind(row.source.session_id)
                .bind(row.source.agent_id).bind(row.target_agent).bind(row.kind.as_str())
                .bind(row.content).bind(row.principal).bind(counter),
            1,
        ),
        OutboxInsert::Group { product, payload, expected } => (statement.bind(product).bind(payload), expected),
    };
    let written = statement.execute(conn).await.map_err(identity_insert_error)?;
    if written.rows_affected() != expected as u64 { return Err(StoreError::InconsistentState); }
    Ok(())
}

/// Publish prepared deliveries for distinct sessions of one product. The caller
/// holds all session fences and rolls the transaction back on any error.
pub(super) async fn publish_independent(
    conn: &mut MySqlConnection,
    deliveries: Vec<PendingDelivery<'_>>,
) -> Result<(), StoreError> {
    let Some(first) = deliveries.first() else { return Ok(()) };
    let product_id = &first.product_id;
    const MAX_PACKET_BYTES: usize = 256 * 1024;

    #[derive(serde::Serialize)]
    struct OutboxRow<'a> {
        counter_id: i8,
        seq_offset: i32,
        delivery_id: &'a str,
        session_id: &'a str,
        source_agent: &'a str,
        target_agent: &'a str,
        kind: &'a str,
        content: &'a str,
        source_principal: Option<&'a str>,
    }

    // Bound the input before allocating the JSON, then measure the encoded
    // payload, including escapes, before sending it to MySQL.
    let mut input_bytes = 0;
    for delivery in &deliveries {
        input_bytes += 128 + delivery.id.len() + delivery.source.session_id.len()
            + delivery.source.agent_id.len() + delivery.target_agent.len() + delivery.content.len()
            + delivery.principal.as_deref().map_or(0, str::len);
        if input_bytes > MAX_PACKET_BYTES || delivery.product_id != *product_id {
            return Err(StoreError::InconsistentState);
        }
    }

    let mut advances = std::collections::BTreeMap::<i8, i32>::new();
    let mut rows = Vec::with_capacity(deliveries.len());
    // Earlier members in each counter use earlier positions in the reservation.
    for delivery in deliveries.iter().rev() {
        let counter_id = order_counter(delivery.source.session_id) as i8;
        let advance = advances.entry(counter_id).or_default();
        rows.push(OutboxRow {
            counter_id,
            seq_offset: *advance,
            delivery_id: &delivery.id,
            session_id: delivery.source.session_id,
            source_agent: delivery.source.agent_id,
            target_agent: &delivery.target_agent,
            kind: delivery.kind.as_str(),
            content: &delivery.content,
            source_principal: delivery.principal.as_deref(),
        });
        *advance += 32;
    }
    let payload = serde_json::to_string(&rows).map_err(|_| StoreError::InconsistentState)?;
    let packet_bytes = OUTBOX_INSERT.len() + GROUP_ROWS.len() + product_id.len() + payload.len() + 256;
    if packet_bytes > MAX_PACKET_BYTES {
        return Err(StoreError::InconsistentState);
    }

    // Take the selected counter locks in primary-key order. Check the actual
    // session packet limit here so an oversized batch can roll back cleanly.
    let mut update = QueryBuilder::<MySql>::new(
        "UPDATE delivery_order FORCE INDEX (PRIMARY)
         SET recorded_through = IF(recorded_through = 0, id - 32, recorded_through) + CASE id",
    );
    for (&counter, &advance) in &advances {
        update.push(" WHEN ").push_bind(counter).push(" THEN ").push_bind(advance);
    }
    update.push(" END WHERE id IN (");
    let mut counters = update.separated(", ");
    for &counter in advances.keys() {
        counters.push_bind(counter);
    }
    update.push(") AND @@SESSION.max_allowed_packet >= ").push_bind(packet_bytes as i64)
        .push(" ORDER BY id");
    let updated = update.build().execute(&mut *conn).await.map_err(backend)?;
    if updated.rows_affected() != advances.len() as u64 {
        return Err(StoreError::InconsistentState);
    }

    write_outbox(conn, OutboxInsert::Group { product: product_id, payload, expected: deliveries.len() }).await
}

async fn retry(conn: &mut MySqlConnection, seq: i64, claim: &DeliveryClaim, reason: DeliveryFailure) -> Result<bool, StoreError> {
    // MySQL assigns columns left to right. Compute the delay using the old attempt count.
    let updated = query(concat!(
        "UPDATE delivery_outbox SET next_attempt_at = ", db_now!(),
        " + CASE WHEN ? THEN 0 WHEN attempts >= 9 THEN 300 ELSE (1 << attempts) END,
           attempts = LEAST(attempts, 9223372036854775806) + 1, last_failure = ?,
           claim_token = NULL, claim_until = NULL
         WHERE recorded_seq = ? AND claim_token = ? AND claim_until > ", comparison_now!()
    )).bind(reason == DeliveryFailure::WaitingForPredecessor).bind(reason.code()).bind(seq).bind(&claim.token)
        .execute(conn).await.map_err(backend)?;
    Ok(updated.rows_affected() == 1)
}

async fn delete(conn: &mut MySqlConnection, seq: i64) -> Result<(), StoreError> {
    let result = query("DELETE FROM delivery_outbox WHERE recorded_seq = ?").bind(seq)
        .execute(conn).await.map_err(backend)?;
    if result.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// Called inside the archive owner's locked session transaction. A stop can
/// add a result, which the next call settles behind the selected deliveries.
pub(super) async fn settle_delivery_for_archive(
    conn: &mut MySqlConnection, product_id: &str, session_id: &str, holder: &str,
) -> Result<usize, StoreError> {
    let rows: Vec<DeliveryRow> = query_as(concat!(
        "SELECT ", delivery_columns!(),
        " FROM delivery_outbox FORCE INDEX (delivery_session) WHERE session_id = ? AND product_id = ? ORDER BY recorded_seq FOR UPDATE"
    )).bind(session_id).bind(product_id).fetch_all(&mut *conn).await.map_err(backend)?;
    let count = rows.len();
    for row in rows.into_iter().map(StoredDelivery::from_row) {
        // An archive settles what is left without a partial output: there is no
        // model-output text to mask, so the unwired default is correct here.
        delivery_facts::apply(conn, &row, holder, None, &Default::default()).await?;
        delete(conn, row.recorded_seq).await?;
    }
    Ok(count)
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "delivery_tests.rs"]
mod tests;
