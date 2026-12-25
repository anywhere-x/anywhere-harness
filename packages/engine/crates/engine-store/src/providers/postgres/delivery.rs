//! O-05..O-11. Database-clock scans, fenced claims and atomic target effects.

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};
use sqlx_core::{from_row::FromRow, query::query, query_as::query_as, query_scalar::query_scalar, row::Row};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCursor, DeliveryEffect, DeliveryRoute,
    DeliveryFailure, DeliveryFault, DeliveryKind, DeliveryScanBoundary, QueueSubagentStop,
    StoreError,
    delivery::{AcceptedDelivery, PlannedDelivery, StopSubagentBy, product_stop_id},
    start_queue::{GroupRequest, Member},
    valid_identifier,
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
    database::{comparison_now, comparison_time, query_error},
    delivery_facts,
};

use crate::store::delivery::MAX_DELIVERIES;

impl CrossAgentDeliveryStore for PostgresProvider {
    const PARALLEL_SESSIONS: bool = true;

    async fn enqueue_subagent_stop(
        &self,
        request: QueueSubagentStop<'_>,
    ) -> Result<Option<String>, StoreError> {
        if ![request.session_id, request.child_agent_id]
            .into_iter()
            .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let product = request.product.verify_shape()?;
        let scope = request.session_id.to_owned();
        let session = scope.clone();
        let child = request.child_agent_id.to_owned();
        self.write(Some(&scope), move |connection| {
            Box::pin(async move {
                type Child = (
                    bool,
                    bool,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                    Option<String>,
                );
                let (allowed, archived, owner, parent, status, run): Child = product_query(
                    with_product!(
                        " SELECT auth.allowed,
                    EXISTS (SELECT 1 FROM archive_block WHERE session_id = $5 AND product_id = $1),
                    COALESCE(a.product_id, (SELECT other.product_id FROM view_agent other
                       WHERE other.session_id = $5 AND other.agent_id = $6
                         AND other.creation_state = 'created' LIMIT 1)),
                    a.parent_agent_id, a.status, a.run_id
                  FROM auth LEFT JOIN view_agent a ON auth.allowed AND a.session_id = $5
                    AND a.agent_id = $6 AND a.product_id = $1 AND a.creation_state = 'created'"
                    ),
                    &product,
                )
                .bind(&session)
                .bind(&child)
                .fetch_one(&mut *connection)
                .await
                .map_err(query_error)?;
                if !allowed {
                    return Err(StoreError::UnverifiedProduct);
                }
                if archived {
                    return Err(StoreError::SessionArchived);
                }
                if owner.as_deref().ok_or(StoreError::AgentNotFound)? != product.id {
                    return Err(StoreError::Forbidden);
                }
                let parent = parent.ok_or(StoreError::TargetIsMainAgent)?;
                match (status.as_deref(), run.as_deref()) {
                    (Some("running" | "idle"), Some(run)) if valid_identifier(run) => {}
                    (Some("idle"), None) => {}
                    _ => return Err(StoreError::InconsistentState),
                }
                let id = product_stop_id(
                    &session,
                    &parent,
                    &child,
                    run.as_deref().unwrap_or_default(),
                );
                insert(
                    connection,
                    &product.id,
                    &id,
                    &session,
                    &parent,
                    &child,
                    &AcceptedDelivery::StopSubagent {
                        stopped_by: StopSubagentBy::User,
                        hint_run_id: run.clone(),
                        run_id: run,
                    },
                    None,
                )
                .await?;
                Ok(Some(id))
            })
        })
        .await
    }

    async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
        self.read(|connection| {
            Box::pin(async move {
                // An identity value is allocated once. Deletions cannot move the waterline backwards.
                let (now, recorded_through) = query_as(
                    concat!("SELECT ", comparison_now!("statement_timestamp"), ",
                        CASE WHEN is_called THEN last_value ELSE 0 END
                 FROM delivery_outbox_recorded_seq_seq"),
                )
                .fetch_one(connection)
                .await
                .map_err(query_error)?;
                Ok(DeliveryScanBoundary::single(now, recorded_through))
            })
        })
        .await
    }

    async fn begin_delivery_scan(&self) -> Result<Option<DeliveryScanBoundary>, StoreError> {
        self.read(|connection| Box::pin(async move {
            // Sequence values survive deletes and rollbacks. The leading due
            // index entry can rule out the whole page without reserving it.
            // Do not filter on claim_until: a claimed prefix must neither
            // hide a later eligible row nor force an unbounded index walk.
            let (now, through, due): (f64, i64, bool) = query_as(concat!(
                "WITH boundary AS MATERIALIZED (
                    SELECT ", comparison_now!("statement_timestamp"), " AS now,
                           CASE WHEN is_called THEN last_value ELSE 0 END AS ceiling
                    FROM delivery_outbox_recorded_seq_seq
                 )
                 SELECT now, ceiling, ceiling <> 0 AND COALESCE((
                     SELECT next_attempt_at FROM delivery_outbox
                     ORDER BY next_attempt_at, recorded_seq LIMIT 1
                 ) <= boundary.now, false) FROM boundary"
            ))
            .fetch_one(connection)
            .await
            .map_err(query_error)?;
            if !now.is_finite() || through < 0 {
                return Err(StoreError::InvalidIdentity);
            }
            Ok(due.then_some(DeliveryScanBoundary::single(now, through)))
        })).await
    }

    async fn due_deliveries(
        &self,
        boundary: DeliveryScanBoundary,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<Vec<DeliveryCandidate>, StoreError> {
        let limit = boundary.page_size(after, limit)?;
        if limit == 0 { return Ok(Vec::new()); }
        self.read(move |connection| {
            Box::pin(async move {
                let mut query = query_as::<Postgres, (String, f64, i64, String)>(if after.is_some() {
                    due_sql!(" AND (next_attempt_at, recorded_seq) > ($4, $5)")
                } else {
                    due_sql!("")
                })
                .bind(boundary.now)
                .bind(boundary.recorded_through)
                .bind(limit as i64);
                if let Some(after) = after {
                    query = query.bind(after.next_attempt_at).bind(after.recorded_seq);
                }
                Ok(query
                    .fetch_all(connection)
                    .await
                    .map_err(query_error)?
                    .into_iter()
                    .map(
                        |(delivery_id, next_attempt_at, recorded_seq, session_id)| DeliveryCandidate {
                            session_id,
                            delivery_id,
                            cursor: DeliveryCursor {
                                next_attempt_at,
                                recorded_seq,
                            },
                        },
                    )
                    .collect())
            })
        })
        .await
    }

    async fn delivery_page(
        &self, boundary: DeliveryScanBoundary, after: Option<DeliveryCursor>, limit: usize,
    ) -> Result<Vec<(DeliveryCandidate, Option<DeliveryClaim>)>, StoreError> {
        let limit = boundary.page_size(after, limit)?;
        if limit == 0 { return Ok(Vec::new()); }
        // A reservation changes only the outbox row. Never hold a session lock
        // while scanning other sessions. Application still takes that lock and
        // rechecks this token, expiry, ownership and delivery predecessors.
        self.write(None, move |connection| Box::pin(async move {
            type Reserved = (String, f64, i64, String, String, String, String, String, Option<String>);
            let mut statement = query_as::<Postgres, Reserved>(if after.is_some() {
                reserve_sql!(" AND (next_attempt_at, recorded_seq) > ($4, $5)")
            } else {
                reserve_sql!("")
            }).bind(boundary.now).bind(boundary.recorded_through).bind(limit as i64);
            if let Some(after) = after {
                statement = statement.bind(after.next_attempt_at).bind(after.recorded_seq);
            }
            let rows = statement.fetch_all(connection).await.map_err(query_error)?;
            Ok(rows.into_iter().map(|(delivery_id, next_attempt_at, recorded_seq, session_id,
                token, kind, product, target, stop)| {
                let route = DeliveryRoute { product_id: product, session_id: session_id.clone(), recorded_seq };
                let scope = stop.and_then(|content| crate::store::DeliveryStopScope::from_row(
                    &kind, &content, route.product_id.clone(), session_id, target,
                ));
                let cursor = DeliveryCursor { next_attempt_at, recorded_seq };
                DeliveryCandidate { session_id: route.session_id.clone(), delivery_id, cursor }
                    .reserved(token, route, scope)
            }).collect())
        })).await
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
        &self,
        claim: &DeliveryClaim,
        holder: &str,
        partial: Option<&crate::store::StopPartialOutput>,
    ) -> Result<DeliveryEffect, StoreError> {
        validate_claim(claim)?;
        if !valid_identifier(holder) {
            return Err(StoreError::InvalidIdentity);
        }
        let deadline = self.write_deadline()?;
        let groupable = claim.can_group(partial);
        // The claim carries the route its reservation selected. Nothing here
        // reads the outbox: `lock_deliveries` joins the row by sequence,
        // product, session, delivery id and token inside the transaction and
        // reports nothing claimed when any of them no longer matches.
        let request = RoutedDelivery { route: claim.route.clone(), claim: claim.clone(), holder: holder.to_owned() };
        if groupable && request.bounded()
            && let Some(ticket) = self.deliveries.enqueue(request.clone(), None)
            && let Some(effect) = Box::pin(self.write_group(ticket, deadline, move |conn, members| {
                Box::pin(apply_group(conn, members))
            })).await?
        {
            return Ok(effect);
        }
        let scope = request.route.session_id.clone();
        let partial = partial.filter(|output| output.within_budget()).cloned();
        let masks = self.masks.clone();
        // This caller now runs its own single-session transaction. It is the leader
        // of a single-member batch, whether it queued alone or its group released it.
                crate::bench_sql::note_solo_batch(crate::bench_sql::BatchQueue::Start);
        let checkout = self.checkout_write(deadline).await?;
        self.write_on_checkout(&[&scope], checkout, deadline, move |connection| Box::pin(async move {
            let Some((row, predecessor)) = lock_deliveries(connection, &[&request]).await?.pop().flatten() else {
                return Ok(DeliveryEffect::NotClaimed);
            };
            let RoutedDelivery { claim, holder, .. } = request;
            let session = &row.session_id;
            if predecessor {
                let deferred = retry(connection, session, &claim, DeliveryFailure::WaitingForPredecessor).await?;
                return Ok(if deferred { DeliveryEffect::WaitingForPredecessor } else { DeliveryEffect::NotClaimed });
            }
            let effect = delivery_facts::apply(connection, &row, &holder, partial.as_ref(), &masks).await?;
            delete(connection, &row).await?;
            Ok(effect)
        })).await
    }

    async fn retry_delivery(&self, claim: &DeliveryClaim) -> Result<bool, StoreError> {
        validate_claim(claim)?;
        let Some((scope, _)) = self.delivery_scope(&claim.delivery_id, None, Some(&claim.token)).await? else {
            return Ok(false);
        };
        let session = scope.clone();
        let claim = claim.clone();
        self.write(Some(&scope), move |connection| {
            Box::pin(async move {
                retry(
                    connection,
                    &session,
                    &claim,
                    DeliveryFailure::DeliveryFailed,
                )
                .await
            })
        })
        .await
    }

    async fn delivery_faults(&self, limit: usize) -> Result<Vec<DeliveryFault>, StoreError> {
        self.read(move |connection| Box::pin(async move {
            let rows = query_as::<Postgres, (String, String, i64, Option<String>, f64)>(
                "WITH clock AS MATERIALIZED (
                    SELECT EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision AS now
                 )
                 SELECT delivery_id, kind, attempts, last_failure, GREATEST(0.0, clock.now - recorded_at)
                 FROM delivery_outbox CROSS JOIN clock WHERE attempts >= 10 OR recorded_at < clock.now - 300.0
                 ORDER BY recorded_seq LIMIT $1",
            )
            .bind(limit.min(MAX_DELIVERIES) as i64)
            .fetch_all(connection)
            .await
            .map_err(query_error)?;
            rows.into_iter().map(|(delivery_id, kind, attempts, last_failure, waiting_seconds)| Ok(DeliveryFault {
                delivery_id, kind: decode_kind(&kind)?, attempts,
                last_failure: last_failure.as_deref().map(DeliveryFailure::from_code).transpose()?,
                waiting_seconds,
            })).collect()
        })).await
    }

    async fn has_waitable_delivery(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> Result<bool, StoreError> {
        let (session, agent) = (session_id.to_owned(), agent_id.to_owned());
        self.read(move |connection| {
            Box::pin(async move {
                query_scalar(concat!("SELECT ", waitable_delivery!("$1", "$2")))
                    .bind(session)
                    .bind(agent)
                    .fetch_one(connection)
                    .await
                    .map_err(query_error)
            })
        })
        .await
    }
}

impl PostgresProvider {
    async fn claim_delivery_row(
        &self,
        delivery_id: &str,
        sequence: Option<i64>,
    ) -> Result<Option<DeliveryClaim>, StoreError> {
        if !valid_identifier(delivery_id) || sequence.is_some_and(|seq| seq < 1) {
            return Err(StoreError::InvalidIdentity);
        }
        let Some((scope, sequence)) = self.delivery_scope(delivery_id, sequence, None).await? else {
            return Ok(None);
        };
        let session = scope.clone();
        let delivery_id = delivery_id.to_owned();
        self.write(Some(&scope), move |connection| Box::pin(async move {
            let claimed: Option<(String, i64, String, String, String, String, Option<String>, Option<String>)> = query_as(
                concat!("WITH locked AS MATERIALIZED (
                    SELECT recorded_seq, next_attempt_at, claim_until FROM delivery_outbox
                    WHERE delivery_id = $1 AND session_id = $2 AND recorded_seq = $3 FOR UPDATE
                 ), timed AS MATERIALIZED (
                    SELECT *, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
                    FROM locked
                 )
                 UPDATE delivery_outbox AS d SET claim_token = pg_catalog.gen_random_uuid()::text,
                     claim_until = timed.now + 30.0
                 FROM timed WHERE d.recorded_seq = timed.recorded_seq
                    AND timed.next_attempt_at <= ", comparison_time!("timed.now"), "
                    AND (timed.claim_until IS NULL OR timed.claim_until <= ", comparison_time!("timed.now"), ")
                 RETURNING d.claim_token, d.recorded_seq, d.product_id, d.session_id, d.target_agent, d.kind,
                    CASE WHEN d.kind = 'stop_subagent' THEN d.content END,
                    CASE WHEN d.kind = 'stop_subagent' THEN d.product_id END"),
            )
            .bind(&delivery_id)
            .bind(session)
            .bind(sequence)
            .fetch_optional(connection)
            .await
            .map_err(query_error)?;
            Ok(claimed.map(|(token, recorded_seq, product_id, session_id, target, kind, content, stop_product)| {
                let stop_scope = content.as_deref().zip(stop_product).and_then(|(content, product)| {
                    crate::store::DeliveryStopScope::from_row(&kind, content, product, session_id.clone(), target)
                });
                DeliveryClaim {
                    delivery_id, token,
                    route: DeliveryRoute { product_id, session_id, recorded_seq },
                    stop_scope,
                }
            }))
        })).await
    }

    async fn delivery_scope(
        &self,
        delivery_id: &str,
        sequence: Option<i64>,
        token: Option<&str>,
    ) -> Result<Option<(String, i64)>, StoreError> {
        let id = delivery_id.to_owned();
        let token = token.map(str::to_owned);
        self.read(move |connection| {
            Box::pin(async move {
                let rows: Vec<(String, i64)> = query_as(
                    "SELECT session_id, recorded_seq FROM delivery_outbox WHERE delivery_id = $1
                       AND ($2::bigint IS NULL OR recorded_seq = $2)
                       AND ($3::text IS NULL OR claim_token = $3) LIMIT 2",
                )
                .bind(id)
                .bind(sequence)
                .bind(token)
                .fetch_all(connection)
                .await
                .map_err(query_error)?;
                let mut rows = rows.into_iter();
                let first = rows.next();
                if rows.next().is_some() {
                    return Err(StoreError::InvalidIdentity);
                }
                Ok(first)
            })
        })
        .await
    }
}

// The route a claim carries is not authority. Every field is checked again
// under the session fence, including the scan sequence, so replacement cannot
// redirect a claim.
#[derive(Clone)]
pub(super) struct RoutedDelivery {
    route: DeliveryRoute,
    claim: DeliveryClaim,
    holder: String,
}

impl RoutedDelivery {
    fn bounded(&self) -> bool {
        [&self.route.session_id, &self.route.product_id, &self.holder].iter()
            .all(|s| s.len() <= crate::store::read_batch::MAX_IDENTIFIER_BYTES)
    }
}

impl GroupRequest for RoutedDelivery {
    type Outcome = DeliveryEffect;
    const SORT_BY_MEMBER_KEY: bool = true;
    fn group_key(&self) -> &str { &self.route.product_id }
    fn member_key(&self) -> &str { &self.route.session_id }
}

// O-06. Acquire every outbox lock before sampling the database clock. Archive
// and predecessor checks share the same snapshot after all session locks.
// Every route field and the token are matched here; a request whose row is
// not there is `None` in its own position, so the caller can answer it
// `NotClaimed` without disturbing the members that are still claimed.
async fn lock_deliveries(
    conn: &mut PgConnection, requests: &[&RoutedDelivery],
) -> Result<Vec<Option<(StoredDelivery, bool)>>, StoreError> {
    let rows = query(concat!(
        "WITH locked AS MATERIALIZED (
             SELECT d.*, k.pos FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[], $5::text[])
               WITH ORDINALITY k(seq, product, sid, id, token, pos)
             JOIN delivery_outbox d ON d.recorded_seq=k.seq AND d.product_id=k.product
               AND d.session_id=k.sid AND d.delivery_id=k.id AND d.claim_token=k.token
             ORDER BY k.pos FOR UPDATE OF d
         ), clock AS MATERIALIZED (SELECT ", comparison_now!(), " AS now FROM (SELECT count(*) FROM locked) held)
         SELECT ", row_columns!(), ", pos,
            EXISTS (SELECT 1 FROM archive_block b WHERE b.product_id=l.product_id AND b.session_id=l.session_id) AS archived,
            EXISTS (SELECT 1 FROM delivery_outbox p WHERE p.product_id=l.product_id AND p.session_id=l.session_id
                AND p.source_agent=l.source_agent AND p.target_agent=l.target_agent AND p.recorded_seq<l.recorded_seq) AS pending
         FROM locked l CROSS JOIN clock WHERE l.claim_until > clock.now ORDER BY pos"
    )).bind(requests.iter().map(|r| r.route.recorded_seq).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.route.product_id.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.route.session_id.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.claim.delivery_id.as_str()).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.claim.token.as_str()).collect::<Vec<_>>())
        .fetch_all(conn).await.map_err(query_error)?;
    // `pos` is the request's own position. A request may match at most one
    // row: the sequence is the primary key and the delivery id is unique per
    // product, so a repeated position or an unknown one is a corrupt answer.
    let mut locked: Vec<Option<(StoredDelivery, bool)>> = requests.iter().map(|_| None).collect();
    for row in &rows {
        let pos = usize::try_from(row.try_get::<i64, _>("pos").map_err(query_error)?)
            .ok().and_then(|n| n.checked_sub(1)).filter(|&i| i < requests.len())
            .ok_or(StoreError::InconsistentState)?;
        if locked[pos].is_some() { return Err(StoreError::InconsistentState); }
        if row.try_get("archived").map_err(query_error)? { return Err(StoreError::SessionArchived); }
        locked[pos] = Some((StoredDelivery::from_row(OutboxRow::from_row(row).map_err(query_error)?),
            row.try_get("pending").map_err(query_error)?));
    }
    Ok(locked)
}

#[path = "delivery_inbox.rs"]
mod inbox_batch;

async fn apply_group(
    conn: &mut PgConnection, members: &[Member<RoutedDelivery>],
) -> Result<Vec<DeliveryEffect>, StoreError> {
    let requests = members.iter().map(|m| &m.request).collect::<Vec<_>>();
    let mut locked = lock_deliveries(conn, &requests).await?;
    // A member whose claim no longer owns a row (the token is replaced while
    // it waited, or the claim expired) takes no part in this transaction and
    // is answered like the single-delivery path answers it. Its peers keep
    // their shared transaction.
    let claimed: Vec<usize> = locked.iter().enumerate().filter(|(_, row)| row.is_some()).map(|(i, _)| i).collect();
    let mut rows = Vec::with_capacity(claimed.len());
    for index in &claimed {
        rows.push(locked[*index].take().expect("a claimed member has its row"));
    }
    if rows.iter().any(|(row, pending)| *pending || row.kind == DeliveryKind::StopSubagent.as_str()) {
        return Err(StoreError::RequestConflict);
    }
    let delivery_rows = rows.iter().map(|(row, _)| row).collect::<Vec<_>>();
    delivery_facts::create_children(conn, &delivery_rows).await?;
    let mut messages = Vec::with_capacity(rows.len());
    for (row, _) in &rows {
        messages.push(delivery_facts::prepare_message(row, &row.action()?)?);
    }
    let receipts = Box::pin(inbox_batch::put(conn, &rows, &messages)).await?;
    let changed = query("DELETE FROM delivery_outbox WHERE recorded_seq = ANY($1::bigint[])")
        .bind(rows.iter().map(|(row, _)| row.recorded_seq).collect::<Vec<_>>())
        .execute(conn).await.map_err(query_error)?;
    if changed.rows_affected() != rows.len() as u64 { return Err(StoreError::InconsistentState); }
    let applied: Vec<_> = rows.into_iter().zip(receipts).map(|((row, _), inbox)| DeliveryEffect::Applied {
        session_id: row.session_id, agent_id: row.target_agent, inbox: Some(inbox),
        stopped_run: None,
    }).collect();
    // Answer every member in request order: each applied row in the position
    // of the member that owns it, and `NotClaimed` for the rest.
    let mut applied = applied.into_iter();
    let mut claimed = claimed.into_iter().peekable();
    Ok((0..requests.len()).map(|index| match claimed.peek() {
        Some(&i) if i == index => {
            claimed.next();
            applied.next().expect("one receipt per claimed member")
        }
        _ => DeliveryEffect::NotClaimed,
    }).collect())
}

macro_rules! due_sql {
    ($after:literal) => { concat!(
        "SELECT delivery_id, next_attempt_at, recorded_seq, session_id FROM delivery_outbox
         WHERE next_attempt_at <= $1 AND recorded_seq <= $2 AND (claim_until IS NULL OR claim_until <= $1)",
        $after, " ORDER BY next_attempt_at, recorded_seq LIMIT $3",
    ) };
}
use due_sql;

// The scan watermark limits which rows we try. Only a fresh database clock
// after the row lock can prove that the previous claim is no longer live.
macro_rules! reserve_sql {
    ($after:literal) => { concat!(
        "WITH locked AS MATERIALIZED (", due_sql!($after), " FOR UPDATE SKIP LOCKED),
         timed AS MATERIALIZED (
             SELECT recorded_seq, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
             FROM locked
         ), reserved AS (
             UPDATE delivery_outbox d SET claim_token=pg_catalog.gen_random_uuid()::text,
                 claim_until=timed.now + 30.0
             FROM timed WHERE d.recorded_seq=timed.recorded_seq
                 AND d.next_attempt_at <= ", comparison_time!("timed.now"), "
                 AND (d.claim_until IS NULL OR d.claim_until <= ", comparison_time!("timed.now"), ")
             RETURNING d.delivery_id, d.next_attempt_at, d.recorded_seq, d.session_id,
                 d.claim_token, d.kind, d.product_id, d.target_agent,
                 CASE WHEN d.kind='stop_subagent' THEN d.content END AS stop_content
         ) SELECT * FROM reserved ORDER BY next_attempt_at, recorded_seq"
    ) };
}
use reserve_sql;

macro_rules! waitable_delivery {
    ($session:literal, $agent:literal $(, $product:literal)?) => {
        concat!(
            "(EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ",
            $session,
            " AND target_agent = ",
            $agent,
            $(" AND product_id = ", $product,)?
            " AND kind IN ('resume', 'subagent_message', 'return_result'))
        OR EXISTS (SELECT 1 FROM delivery_outbox WHERE session_id = ",
            $session,
            " AND source_agent = ",
            $agent,
            $(" AND product_id = ", $product,)?
            " AND kind = 'create_subagent'))",
        )
    };
}
pub(super) use waitable_delivery;

macro_rules! row_columns {
    () => { "delivery_id, session_id, source_agent, target_agent, recorded_seq, kind, content, source_principal, product_id" };
}
use row_columns;

type OutboxRow = (
    String,
    String,
    String,
    String,
    i64,
    String,
    String,
    Option<String>,
    String,
);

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
}

impl StoredDelivery {
    fn from_row(row: OutboxRow) -> Self {
        let (
            delivery_id,
            session_id,
            source_agent,
            target_agent,
            recorded_seq,
            kind,
            content,
            principal,
            product_id,
        ) = row;
        Self {
            product_id,
            delivery_id,
            session_id,
            source_agent,
            target_agent,
            recorded_seq,
            kind,
            content,
            principal,
        }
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

fn validate_claim(claim: &DeliveryClaim) -> Result<(), StoreError> {
    if [&*claim.delivery_id, &*claim.token]
        .into_iter()
        .all(valid_identifier)
    {
        Ok(())
    } else {
        Err(StoreError::InvalidIdentity)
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

pub(super) async fn insert(
    connection: &mut PgConnection,
    product_id: &str,
    id: &str,
    session_id: &str,
    from: &str,
    to: &str,
    action: &AcceptedDelivery,
    principal: Option<&str>,
) -> Result<(), StoreError> {
    let row = plan_insert(product_id, id, session_id, from, to, action, principal)?;
    insert_planned(connection, &[&row]).await
}

pub(super) fn plan_insert(
    product_id: &str,
    id: &str,
    session_id: &str,
    from: &str,
    to: &str,
    action: &AcceptedDelivery,
    principal: Option<&str>,
) -> Result<PlannedDelivery, StoreError> {
    Ok(PlannedDelivery {
        product_id: product_id.to_owned(), delivery_id: id.to_owned(), session_id: session_id.to_owned(),
        source_agent: from.to_owned(), target_agent: to.to_owned(), kind: action.kind().as_str().to_owned(),
        content: serde_json::to_string(action).map_err(|_| StoreError::InconsistentState)?,
        source_principal: principal.map(str::to_owned),
    })
}

/// The sole PG outbox writer consumes serialized Store plans. Both single and
/// grouped callers use the same INSERT and subsequent conflict boundary.
pub(super) async fn insert_planned(
    connection: &mut PgConnection,
    rows: &[&PlannedDelivery],
) -> Result<(), StoreError> {
    if rows.is_empty() { return Ok(()) }
    let values = || rows.iter().copied();
    let inserted: Vec<(String, String)> = query_as(
        "WITH clock AS MATERIALIZED (
             SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
         )
         INSERT INTO delivery_outbox (product_id, delivery_id, session_id, source_agent,
            target_agent, kind, content, source_principal, recorded_at, next_attempt_at)
         SELECT product_id, delivery_id, session_id, source_agent,
            target_agent, kind, content, source_principal, now, now
         FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
                     $6::text[], $7::text[], $8::text[]) WITH ORDINALITY
              AS input(product_id, delivery_id, session_id, source_agent, target_agent,
                       kind, content, source_principal, ordinal)
         CROSS JOIN clock ORDER BY ordinal
         ON CONFLICT (delivery_id, product_id) DO NOTHING
         RETURNING product_id, delivery_id",
    )
    .bind(values().map(|row| row.product_id.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.delivery_id.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.session_id.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.source_agent.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.target_agent.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.kind.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.content.as_str()).collect::<Vec<_>>())
    .bind(values().map(|row| row.source_principal.as_deref()).collect::<Vec<_>>())
    .fetch_all(&mut *connection).await.map_err(query_error)?;
    if inserted.len() == rows.len() {
        return Ok(());
    }

    let inserted: HashSet<_> = inserted.iter().map(|(product, id)| (product.as_str(), id.as_str())).collect();
    let skipped: Vec<_> = values().filter(|row| !inserted.contains(&row.key())).collect();
    // A conflicting concurrent INSERT can become visible only to the next
    // READ COMMITTED statement, after unique-key arbitration has completed.
    let existing: Vec<(String, String, String, String, String, String, String, Option<String>)> = query_as(
        "SELECT o.product_id, o.delivery_id, o.session_id, o.source_agent,
                o.target_agent, o.kind, o.content, o.source_principal
         FROM delivery_outbox o
         JOIN unnest($1::text[], $2::text[]) AS skipped(product_id, delivery_id)
           ON (o.product_id, o.delivery_id) = (skipped.product_id, skipped.delivery_id)",
    )
    .bind(skipped.iter().map(|row| row.product_id.as_str()).collect::<Vec<_>>())
    .bind(skipped.iter().map(|row| row.delivery_id.as_str()).collect::<Vec<_>>())
    .fetch_all(connection).await.map_err(query_error)?;
    let existing: HashMap<_, _> = existing.into_iter().map(
        |(product_id, delivery_id, session_id, source_agent, target_agent, kind, content, source_principal)| {
            ((product_id.clone(), delivery_id.clone()), PlannedDelivery {
                product_id, delivery_id, session_id, source_agent, target_agent, kind, content, source_principal,
            })
        },
    ).collect();
    for expected in skipped {
        let actual = existing.get(&(expected.product_id.clone(), expected.delivery_id.clone()))
            .ok_or_else(|| query_error(sqlx_core::error::Error::RowNotFound))?;
        expected.check_existing(actual)?;
    }
    Ok(())
}

async fn retry(
    connection: &mut PgConnection,
    session: &str,
    claim: &DeliveryClaim,
    reason: DeliveryFailure,
) -> Result<bool, StoreError> {
    let changed = query(
        concat!("WITH locked AS MATERIALIZED (
             SELECT recorded_seq, attempts, claim_until FROM delivery_outbox
             WHERE delivery_id = $1 AND session_id = $2 AND claim_token = $3 FOR UPDATE
         ), timed AS MATERIALIZED (
             SELECT *, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now FROM locked
         )
         UPDATE delivery_outbox d SET attempts = LEAST(timed.attempts, 9223372036854775806) + 1,
             last_failure = $4, next_attempt_at = timed.now + CASE WHEN $5 THEN 0
                WHEN timed.attempts >= 9 THEN 300 ELSE (1 << timed.attempts::integer) END,
             claim_token = NULL, claim_until = NULL
         FROM timed WHERE d.recorded_seq = timed.recorded_seq AND timed.claim_until > ", comparison_time!("timed.now"), ""),
    )
    .bind(&claim.delivery_id).bind(session).bind(&claim.token).bind(reason.code())
    .bind(reason == DeliveryFailure::WaitingForPredecessor)
    .execute(connection).await.map_err(query_error)?;
    Ok(changed.rows_affected() == 1)
}

async fn delete(connection: &mut PgConnection, row: &StoredDelivery) -> Result<(), StoreError> {
    let changed = query("DELETE FROM delivery_outbox WHERE recorded_seq = $1")
        .bind(row.recorded_seq)
        .execute(connection)
        .await
        .map_err(query_error)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    Ok(())
}

/// AR-15. Apply the current ordered set under the archive caller's session lock.
/// Results produced by stops in this batch are picked up on the next call.
pub(super) async fn settle_delivery_for_archive(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    holder: &str,
) -> Result<usize, StoreError> {
    let rows = query_as::<Postgres, OutboxRow>(concat!(
        "SELECT ",
        row_columns!(),
        " FROM delivery_outbox WHERE session_id = $1 AND product_id = $2 ORDER BY recorded_seq FOR UPDATE",
    ))
    .bind(session_id)
    .bind(product_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(query_error)?;
    let count = rows.len();
    for row in rows.into_iter().map(StoredDelivery::from_row) {
        // Archiving settles pending deliveries with no partial output, so no
        // new model-output text is written.
        delivery_facts::apply(connection, &row, holder, None, &Default::default()).await?;
        delete(connection, &row).await?;
    }
    Ok(count)
}
