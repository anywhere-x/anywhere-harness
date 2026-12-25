//! DB-clock scan, claim and atomic delivery effect. O-05's pump lives outside Store.

use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::{Map, Value};

use crate::store::{
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCursor, DeliveryEffect, DeliveryRoute,
    DeliveryFailure, DeliveryFault, DeliveryKind, DeliveryScanBoundary, PendingStop, QueueSubagentStop,
    StoreError,
    admission::VerifiedProduct,
    delivery::{AcceptedDelivery, StopSubagentBy, product_stop_id},
    valid_identifier,
};

use super::{
    SqliteProvider, SqliteStore, database::require_product_unarchived, delivery_facts, run::Target,
};

use crate::store::delivery::MAX_DELIVERIES;

impl CrossAgentDeliveryStore for SqliteProvider {
    async fn enqueue_subagent_stop(
        &self,
        request: QueueSubagentStop<'_>,
    ) -> Result<Option<String>, StoreError> {
        let product = request.product.verify_shape()?;
        let (session_id, child) = (
            request.session_id.to_owned(),
            request.child_agent_id.to_owned(),
        );
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| {
                store.queue_subagent_stop(&product, &session_id, &child)
            })
            .await
    }

    async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, |store| store.delivery_scan_boundary())
            .await
    }

    async fn due_deliveries(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<Vec<DeliveryCandidate>, StoreError> {
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                store.due_deliveries(boundary, after, limit)
            })
            .await
    }

    async fn claim_delivery(&self, delivery_id: &str) -> Result<Option<DeliveryClaim>, StoreError> {
        let delivery_id = delivery_id.to_owned();
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| store.claim_delivery(&delivery_id))
            .await
    }

    async fn claim_delivery_candidate(
        &self,
        candidate: &DeliveryCandidate,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        let reservation = self.admissions.reserve()?;
        let candidate = candidate.clone();
        self.admissions.run(reservation, move |store| {
            store.claim_delivery_row(&candidate.delivery_id, Some(candidate.cursor.recorded_seq))
        }).await
    }

    async fn apply_delivery_with_partial(
        &self,
        claim: &DeliveryClaim,
        holder: &str,
        partial: Option<&crate::store::StopPartialOutput>,
    ) -> Result<DeliveryEffect, StoreError> {
        let (claim, holder) = (claim.clone(), holder.to_owned());
        let partial = partial.filter(|output| output.within_budget()).cloned();
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| {
                store.apply_delivery_with_partial(&claim, &holder, partial.as_ref())
            })
            .await
    }

    async fn retry_delivery(&self, claim: &DeliveryClaim) -> Result<bool, StoreError> {
        let claim = claim.clone();
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| store.retry_delivery(&claim))
            .await
    }

    async fn delivery_faults(&self, limit: usize) -> Result<Vec<DeliveryFault>, StoreError> {
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| store.delivery_faults(limit))
            .await
    }

    async fn has_waitable_delivery(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<bool, StoreError> {
        let (session_id, agent_id) = (session_id.to_owned(), agent_id.to_owned());
        let reservation = self.observations.reserve()?;
        self.observations
            .run(reservation, move |store| {
                let connection = store.connection()?;
                let mut owners = connection.prepare_cached(
                    "SELECT product_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2 LIMIT 2",
                )?;
                let mut rows = owners.query(params![session_id, agent_id])?;
                let Some(owner) = rows.next()? else { return Ok(false) };
                let product_id: String = owner.get(0)?;
                if rows.next()?.is_some() {
                    return Err(StoreError::InvalidIdentity);
                }
                has_waitable_delivery(
                    connection,
                    Target {
                        session_id: &session_id,
                        agent_id: &agent_id,
                    },
                    &product_id,
                )
            })
            .await
    }
}

pub(super) fn has_waitable_delivery(
    connection: &Connection,
    target: Target<'_>,
    product_id: &str,
) -> Result<bool, StoreError> {
    Ok(connection.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM delivery_outbox
            WHERE session_id = ?1 AND target_agent = ?2 AND product_id = ?3
              AND kind IN ('resume', 'subagent_message', 'return_result'))
         OR EXISTS (SELECT 1 FROM delivery_outbox
            WHERE session_id = ?1 AND source_agent = ?2 AND product_id = ?3 AND kind = 'create_subagent')",
    )?.query_row(params![target.session_id, target.agent_id, product_id], |row| row.get(0))?)
}

impl SqliteStore {
    fn queue_subagent_stop(
        &mut self,
        product: &VerifiedProduct,
        session_id: &str,
        child: &str,
    ) -> Result<Option<String>, StoreError> {
        if ![session_id, child].into_iter().all(valid_identifier) {
            return Err(StoreError::InvalidIdentity);
        }
        self.write(|tx| {
            let authorized: bool = tx.prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM products WHERE id = ?1 AND status = 'enabled'
                  AND product_auth_version = ?2 AND product_key_version = ?3 AND unixepoch('subsec') < ?4)",
            )?.query_row(params![product.id, product.auth_version, product.key_version, product.expires_at], |r| r.get(0))?;
            if !authorized { return Err(StoreError::UnverifiedProduct); }
            require_product_unarchived(tx, &product.id, session_id)?;
            let (owner, parent, status, run): (String, Option<String>, String, Option<String>) = tx.prepare_cached(
                "SELECT product_id, parent_agent_id, status, run_id FROM view_agent
                 WHERE session_id = ?1 AND agent_id = ?2 AND creation_state = 'created'
                 ORDER BY product_id = ?3 DESC LIMIT 1",
            )?.query_row(params![session_id, child, product.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .optional()?.ok_or(StoreError::AgentNotFound)?;
            if owner != product.id { return Err(StoreError::Forbidden); }
            let parent = parent.ok_or(StoreError::TargetIsMainAgent)?;
            match (status.as_str(), run.as_deref()) {
                ("running" | "idle", Some(run)) if valid_identifier(run) => {}
                ("idle", None) => {}
                _ => return Err(StoreError::InconsistentState),
            }
            // SK-05 accepts an idle child's stop too. An absent Run has a
            // disjoint id and cannot stop a Run created after this admission.
            let id = product_stop_id(session_id, &parent, child, run.as_deref().unwrap_or_default());
            insert(tx, &product.id, &id, session_id, &parent, child,
                &AcceptedDelivery::StopSubagent {
                    stopped_by: StopSubagentBy::User,
                    hint_run_id: run.clone(),
                    run_id: run,
                }, None)?;
            Ok(Some(id))
        })
    }

    pub(super) fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        Ok(self.connection()?.prepare_cached(
            "SELECT EXISTS (
               SELECT 1 FROM delivery_outbox AS delivery
               JOIN view_agent AS agent
                 ON agent.product_id = delivery.product_id AND agent.session_id = delivery.session_id
                AND agent.agent_id = delivery.target_agent
               WHERE delivery.delivery_id = ?1 AND delivery.product_id = ?2
                 AND delivery.session_id = ?3 AND delivery.target_agent = ?4
                 AND delivery.kind = 'stop_subagent'
                 AND json_extract(delivery.content, '$.data.hint_run_id') = ?5
                 AND agent.run_id = ?5 AND agent.status = 'running'
             )",
        )?.query_row(
            params![hint.delivery_id, hint.product_id, hint.session_id, hint.agent_id, hint.run_id],
            |row| row.get(0),
        )?)
    }

    pub fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
        Ok(self.connection()?.prepare_cached(
            concat!("SELECT ", super::database::comparison_now!(), ", coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'delivery_outbox'), 0)"),
        )?.query_row([], |r| Ok(DeliveryScanBoundary::single(r.get(0)?, r.get(1)?)))?)
    }

    pub fn due_deliveries(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<Vec<DeliveryCandidate>, StoreError> {
        let limit = boundary.page_size(after, limit)?;
        if limit == 0 { return Ok(Vec::new()); }
        let limit = limit as i64;
        let connection = self.connection()?;
        let rows = if let Some(after) = after {
            connection
                .prepare_cached(due_sql!(" AND (next_attempt_at, recorded_seq) > (?4, ?5)"))?
                .query_map(
                    params![
                        boundary.now,
                        boundary.recorded_through,
                        limit,
                        after.next_attempt_at,
                        after.recorded_seq
                    ],
                    candidate,
                )?
                .collect::<rusqlite::Result<_>>()?
        } else {
            connection
                .prepare_cached(due_sql!(""))?
                .query_map(
                    params![boundary.now, boundary.recorded_through, limit],
                    candidate,
                )?
                .collect::<rusqlite::Result<_>>()?
        };
        Ok(rows)
    }

    pub fn claim_delivery(
        &mut self,
        delivery_id: &str,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        self.claim_delivery_row(delivery_id, None)
    }

    fn claim_delivery_row(
        &mut self,
        delivery_id: &str,
        recorded_seq: Option<i64>,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        if !valid_identifier(delivery_id) || recorded_seq.is_some_and(|seq| seq < 1) {
            return Err(StoreError::InvalidIdentity);
        }
        self.write(|tx| {
            let recorded_seq = match recorded_seq {
                Some(seq) => seq,
                None => {
                    let mut statement = tx.prepare_cached(
                        "SELECT recorded_seq FROM delivery_outbox WHERE delivery_id = ?1 LIMIT 2",
                    )?;
                    let mut rows = statement.query([delivery_id])?;
                    let Some(row) = rows.next()? else { return Ok(None) };
                    let seq: i64 = row.get(0)?;
                    if rows.next()?.is_some() {
                        return Err(StoreError::InvalidIdentity);
                    }
                    seq
                }
            };
            tx.prepare_cached(
                concat!("UPDATE delivery_outbox SET claim_token = hex(randomblob(16)), claim_until = unixepoch('subsec') + 30.0
                 WHERE delivery_id = ?1 AND recorded_seq = ?2 AND next_attempt_at <= ", super::database::comparison_now!(), "
                   AND (claim_until IS NULL OR claim_until <= ", super::database::comparison_now!(), ")
                 RETURNING claim_token, recorded_seq, product_id, session_id, target_agent, kind,
                    CASE WHEN kind = 'stop_subagent' THEN content END"),
            )?.query_row(params![delivery_id, recorded_seq], |r| {
                let route = DeliveryRoute { product_id: r.get(2)?, session_id: r.get(3)?, recorded_seq: r.get(1)? };
                // Only a stop selects its content; every other kind has no scope.
                let stop_scope = match r.get::<_, Option<String>>(6)? {
                    Some(content) => {
                        let kind: String = r.get(5)?;
                        let target: String = r.get(4)?;
                        crate::store::DeliveryStopScope::from_row(
                            &kind, &content, route.product_id.clone(), route.session_id.clone(), target,
                        )
                    }
                    None => None,
                };
                Ok(DeliveryClaim { delivery_id: delivery_id.to_owned(), token: r.get(0)?, route, stop_scope })
            }).optional().map_err(Into::into)
        })
    }

    pub fn apply_delivery(
        &mut self,
        claim: &DeliveryClaim,
        holder: &str,
    ) -> Result<DeliveryEffect, StoreError> {
        self.apply_delivery_with_partial(claim, holder, None)
    }

    pub fn apply_delivery_with_partial(
        &mut self,
        claim: &DeliveryClaim,
        holder: &str,
        partial: Option<&crate::store::StopPartialOutput>,
    ) -> Result<DeliveryEffect, StoreError> {
        if ![claim.delivery_id.as_str(), claim.token.as_str(), holder]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        // CF-30: the mask state is shared with the store; clone it out so the
        // transaction closure owns what it borrows.
        let masks = self.masks.clone();
        self.write(|tx| {
            let Some(row) = tx.prepare_cached(concat!(
                "SELECT ", row_columns!(), " FROM delivery_outbox WHERE delivery_id = ?1 AND claim_token = ?2
                    AND claim_until > ", super::database::comparison_now!(), "",
            ))?.query_row(params![claim.delivery_id, claim.token], StoredDelivery::read).optional()? else {
                return Ok(DeliveryEffect::NotClaimed);
            };
            require_product_unarchived(tx, &row.product_id, &row.session_id)?;
            let predecessor: bool = tx.prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM delivery_outbox
                 WHERE session_id = ?1 AND source_agent = ?2 AND target_agent = ?3
                   AND recorded_seq < ?4 AND product_id = ?5)",
            )?.query_row(params![row.session_id, row.source_agent, row.target_agent, row.recorded_seq, row.product_id], |r| r.get(0))?;
            if predecessor {
                retry(tx, claim, DeliveryFailure::WaitingForPredecessor)?;
                return Ok(DeliveryEffect::WaitingForPredecessor);
            }
            let effect = delivery_facts::apply(tx, &row, holder, partial, &masks)?;
            delete(tx, row.recorded_seq)?;
            Ok(effect)
        })
    }

    pub fn retry_delivery(&mut self, claim: &DeliveryClaim) -> Result<bool, StoreError> {
        self.write(|tx| retry(tx, claim, DeliveryFailure::DeliveryFailed))
    }

    pub fn delivery_faults(&self, limit: usize) -> Result<Vec<DeliveryFault>, StoreError> {
        let mut query = self.connection()?.prepare_cached(
            "SELECT delivery_id, kind, attempts, last_failure, max(0.0, unixepoch('subsec') - recorded_at)
             FROM delivery_outbox WHERE attempts >= 10 OR recorded_at < unixepoch('subsec') - 300.0
             ORDER BY recorded_seq LIMIT ?1",
        )?;
        let mut rows = query.query([limit.min(MAX_DELIVERIES) as i64])?;
        let mut faults = Vec::new();
        while let Some(row) = rows.next()? {
            let kind: String = row.get(1)?;
            faults.push(DeliveryFault {
                delivery_id: row.get(0)?,
                kind: decode_kind(&kind)?,
                attempts: row.get(2)?,
                last_failure: row
                    .get::<_, Option<String>>(3)?
                    .as_deref()
                    .map(DeliveryFailure::from_code)
                    .transpose()?,
                waiting_seconds: row.get(4)?,
            });
        }
        Ok(faults)
    }
}

macro_rules! due_sql {
    ($after:literal) => { concat!(
        "SELECT delivery_id, next_attempt_at, recorded_seq, session_id FROM delivery_outbox
         WHERE next_attempt_at <= ?1 AND recorded_seq <= ?2 AND (claim_until IS NULL OR claim_until <= ?1)",
        $after, " ORDER BY next_attempt_at, recorded_seq LIMIT ?3",
    ) };
}
use due_sql;

macro_rules! row_columns {
    () => { "delivery_id, session_id, source_agent, target_agent, recorded_seq, kind, content, source_principal, product_id" };
}
use row_columns;

fn candidate(row: &Row<'_>) -> rusqlite::Result<DeliveryCandidate> {
    Ok(DeliveryCandidate {
        session_id: row.get(3)?,
        delivery_id: row.get(0)?,
        cursor: DeliveryCursor {
            next_attempt_at: row.get(1)?,
            recorded_seq: row.get(2)?,
        },
    })
}

pub(super) struct StoredDelivery {
    pub(super) delivery_id: String,
    pub(super) product_id: String,
    pub(super) session_id: String,
    pub(super) source_agent: String,
    pub(super) target_agent: String,
    recorded_seq: i64,
    kind: String,
    content: String,
    principal: Option<String>,
}

impl StoredDelivery {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            delivery_id: row.get(0)?,
            session_id: row.get(1)?,
            source_agent: row.get(2)?,
            target_agent: row.get(3)?,
            recorded_seq: row.get(4)?,
            kind: row.get(5)?,
            content: row.get(6)?,
            principal: row.get(7)?,
            product_id: row.get(8)?,
        })
    }

    pub(super) fn action(&self) -> Result<AcceptedDelivery, StoreError> {
        let action: AcceptedDelivery =
            serde_json::from_str(&self.content).map_err(|_| StoreError::InconsistentState)?;
        if action.kind().as_str() != self.kind {
            return Err(StoreError::InconsistentState);
        }
        Ok(action)
    }

    pub(super) fn principal(&self) -> Result<Option<Map<String, Value>>, StoreError> {
        self.principal
            .as_deref()
            .map(|raw| serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState))
            .transpose()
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

pub(super) fn insert(
    tx: &Transaction<'_>,
    product_id: &str,
    id: &str,
    session_id: &str,
    from: &str,
    to: &str,
    action: &AcceptedDelivery,
    principal: Option<&str>,
) -> Result<(), StoreError> {
    let content = serde_json::to_string(action).map_err(|_| StoreError::InconsistentState)?;
    let inserted = tx.prepare_cached(
        "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind, content,
               source_principal, recorded_at, next_attempt_at, product_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, unixepoch('subsec'), unixepoch('subsec'), ?8)
         ON CONFLICT (delivery_id, product_id) DO NOTHING",
    )?.execute(params![id, session_id, from, to, action.kind().as_str(), content, principal, product_id])?;
    if inserted == 0 {
        let same: bool = tx.prepare_cached(
            "SELECT session_id = ?2 AND source_agent = ?3 AND target_agent = ?4 AND kind = ?5
                    AND content = ?6 AND source_principal IS ?7
                    FROM delivery_outbox WHERE delivery_id = ?1 AND product_id = ?8",
        )?.query_row(params![id, session_id, from, to, action.kind().as_str(), content, principal, product_id], |r| r.get(0))?;
        if !same {
            return Err(StoreError::RequestConflict);
        }
    }
    Ok(())
}

fn retry(
    tx: &Transaction<'_>,
    claim: &DeliveryClaim,
    reason: DeliveryFailure,
) -> Result<bool, StoreError> {
    let changed = tx
        .prepare_cached(
            concat!("UPDATE delivery_outbox
         SET attempts = min(attempts, 9223372036854775806) + 1, last_failure = ?3,
             next_attempt_at = unixepoch('subsec') + CASE WHEN ?4 THEN 0
                 WHEN attempts >= 9 THEN 300 ELSE (1 << attempts) END,
             claim_token = NULL, claim_until = NULL
         WHERE delivery_id = ?1 AND claim_token = ?2 AND claim_until > ", super::database::comparison_now!(), ""),
        )?
        .execute(params![
            claim.delivery_id,
            claim.token,
            reason.code(),
            reason == DeliveryFailure::WaitingForPredecessor
        ])?;
    Ok(changed == 1)
}

fn delete(tx: &Transaction<'_>, recorded_seq: i64) -> Result<(), StoreError> {
    if tx
        .prepare_cached("DELETE FROM delivery_outbox WHERE recorded_seq = ?1")?
        .execute([recorded_seq])?
        != 1
    {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// AR-15. Reuse the effect inside the archive owner's outer transaction. New
/// results created by a stop are taken on the next call, after current effects.
pub(super) fn settle_delivery_for_archive(
    tx: &Transaction<'_>,
    product_id: &str,
    session_id: &str,
    holder: &str,
) -> Result<usize, StoreError> {
    let rows = tx
        .prepare_cached(concat!(
            "SELECT ",
            row_columns!(),
            " FROM delivery_outbox WHERE session_id = ?1 AND product_id = ?2 ORDER BY recorded_seq"
        ))?
        .query_map(params![session_id, product_id], StoredDelivery::read)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in &rows {
        // Settling at archive time carries no partial: the batch writes no new
        // model-output text.
        let _ = delivery_facts::apply(tx, row, holder, None, &Default::default())?;
        delete(tx, row.recorded_seq)?;
    }
    Ok(rows.len())
}
