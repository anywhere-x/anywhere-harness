use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    LeaseClaim, LeaseGrant, LeaseStatus, LeaseStore, LeaseToken, PendingStop, StoreError,
    read_batch::ReadPolicy,
    lease::{LeaseCheck, LEASE_SECONDS, check_lease_archive, lease_owner_rejection, validate_lease_identity},
};

use super::{PostgresProvider, database::comparison_now};

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "../../../tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

/// The product-checked claim statement. The lock order is archive,
/// then the lease upsert, with the agent's owner read in the same statement and
/// guarding the INSERT's source: a mismatch inserts zero rows.
const ACQUIRE_UNDER: &str = concat!("WITH archive AS MATERIALIZED (
    SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1 AND product_id = $5) AS denied
), owner AS MATERIALIZED (
    -- The agent's committed product, read in the same statement as the upsert.
    SELECT a.product_id FROM view_agent AS a
    WHERE a.session_id = $1 AND a.agent_id = $2 AND a.creation_state = 'created'
    ORDER BY (a.product_id = $5) DESC LIMIT 1
), acquired AS (
    INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
    SELECT $5, $1, $2, pg_catalog.gen_random_uuid()::text, $3,
           EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $4
    FROM archive CROSS JOIN owner
    WHERE NOT denied AND owner.product_id = $5
    ON CONFLICT (product_id, session_id, agent_id) DO UPDATE SET
        token = EXCLUDED.token, holder = EXCLUDED.holder,
        expires_at = EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $4
    WHERE lease.expires_at <= ", comparison_now!(), "
    RETURNING token, LEAST($4, expires_at - ", comparison_now!(), ") AS remaining
)
SELECT archive.denied, owner.product_id, acquired.token, acquired.remaining
FROM archive LEFT JOIN owner ON TRUE LEFT JOIN acquired ON TRUE");

// Evaluate expiry after locking the matching row, including when a database
// writer already holds its row lock. Other engine writers hold the session lock.
const RENEW: &str = concat!("WITH current_lease AS MATERIALIZED (
    SELECT product_id, session_id, agent_id, expires_at FROM lease
    WHERE session_id = $1 AND agent_id = $2 AND token = $3
    FOR NO KEY UPDATE
), renewed AS (
    UPDATE lease AS l SET expires_at = EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $4
    FROM current_lease AS c WHERE l.product_id = c.product_id
       AND l.session_id = c.session_id AND l.agent_id = c.agent_id
       AND c.expires_at > ", comparison_now!(), "
    RETURNING LEAST($4, l.expires_at - ", comparison_now!(), ") AS remaining
)
SELECT remaining FROM renewed");

/// Claim within the caller's session-locked write transaction.
pub(super) async fn claim(
    connection: &mut PgConnection,
    product_id: &str,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<LeaseClaim, StoreError> {
    // One statement, one lock order: archive check, owner check and the lease
    // upsert are the same CTE they always were, with the owner as an extra
    // guard on the INSERT's source so a mismatch inserts zero rows.
    let (archived, owner, token, remaining) =
        query_as::<Postgres, (bool, Option<String>, Option<String>, Option<f64>)>(ACQUIRE_UNDER)
            .bind(session_id)
            .bind(agent_id)
            .bind(holder)
            .bind(LEASE_SECONDS as f64)
            .bind(product_id)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
    check_lease_archive(archived)?;
    // The owner is read under the same session advisory lock that serializes the
    // upsert; product_id is write-once, so no later writer can change it.
    if let Some(rejected) =
        lease_owner_rejection(owner.as_deref() == Some(product_id), owner.is_some())?
    {
        return Ok(rejected);
    }
    match (token, remaining) {
        (Some(token), Some(remaining)) => {
            Ok(LeaseClaim::Granted(LeaseGrant::from_parts(token, remaining)))
        }
        (None, None) => Ok(LeaseClaim::Busy),
        _ => Err(StoreError::InconsistentState),
    }
}

// Install only previously absent credentials for idle agents. Ownership,
// archive and an existing (even expired) lease are decided by SQL, not by
// the scheduling hint. A partial group rolls back to the ordinary claim.
pub(super) async fn install_starts(
    conn: &mut PgConnection,
    members: &[crate::store::start_queue::Member<crate::store::start_queue::StartRequest>],
) -> Result<Vec<LeaseGrant>, StoreError> {
    let rows: Vec<(i64, String, f64)> = query_as(concat!(
        "WITH wanted AS MATERIALIZED (
            SELECT * FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY
                AS k(sid, aid, holder, pos)
         ), acquired AS (
            INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
            SELECT $1, k.sid, k.aid, pg_catalog.gen_random_uuid()::text, k.holder,
                   EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + $5
            FROM wanted k JOIN view_agent a ON a.product_id=$1 AND a.session_id=k.sid
                AND a.agent_id=k.aid AND a.creation_state='created' AND a.status='idle'
            WHERE NOT EXISTS (SELECT 1 FROM archive_block WHERE product_id=$1 AND session_id=k.sid)
            ORDER BY k.pos ON CONFLICT (product_id, session_id, agent_id) DO NOTHING
            RETURNING session_id, agent_id, token, expires_at
         ) SELECT k.pos, l.token, LEAST($5,l.expires_at - ", comparison_now!(), ")
           FROM wanted k JOIN acquired l ON l.session_id=k.sid AND l.agent_id=k.aid ORDER BY k.pos"
    ))
    .bind(&members[0].request.product_id)
    .bind(members.iter().map(|m| m.request.session_id.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.agent_id.as_str()).collect::<Vec<_>>())
    .bind(members.iter().map(|m| m.request.holder.as_str()).collect::<Vec<_>>())
    .bind(LEASE_SECONDS as f64)
    .fetch_all(conn).await.map_err(StoreError::backend)?;
    if rows.len() != members.len() || rows.iter().enumerate().any(|(i, r)| r.0 != i as i64 + 1) {
        return Err(StoreError::RequestConflict);
    }
    Ok(rows.into_iter().map(|(_, token, remaining)| LeaseGrant::from_parts(token, remaining)).collect())
}

// This compatibility entry point can identify the owner only when the local
// coordinates name exactly one agent. Scheduler claims always carry a product.
async fn acquire(
    connection: &mut PgConnection,
    session_id: &str,
    agent_id: &str,
    holder: &str,
) -> Result<Option<LeaseGrant>, StoreError> {
    let owners: Vec<String> = query_scalar(
        "SELECT product_id FROM view_agent WHERE session_id = $1 AND agent_id = $2 LIMIT 2",
    )
    .bind(session_id)
    .bind(agent_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(StoreError::backend)?;
    let product = match owners.as_slice() {
        [product] => product,
        [] => {
            let archived: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1)",
            )
            .bind(session_id)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
            check_lease_archive(archived)?;
            return Err(StoreError::AgentNotFound);
        }
        _ => return Err(StoreError::InvalidIdentity),
    };
    match claim(connection, product, session_id, agent_id, holder).await? {
        LeaseClaim::Granted(grant) => Ok(Some(grant)),
        LeaseClaim::Busy => Ok(None),
        LeaseClaim::ProductMismatch => Err(StoreError::InconsistentState),
    }
}

impl LeaseStore for PostgresProvider {
    async fn acquire_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        validate_lease_identity(&[session_id, agent_id, holder])?;
        let (session, agent, holder) = (
            session_id.to_owned(),
            agent_id.to_owned(),
            holder.to_owned(),
        );
        self.write(Some(session_id), move |connection| {
            Box::pin(async move { acquire(connection, &session, &agent, &holder).await })
        })
        .await
    }

    async fn renew_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        let (session, agent, token) = (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.write(Some(session_id), move |connection| {
            Box::pin(async move {
                let remaining: Option<f64> = query_scalar(RENEW)
                    .bind(session)
                    .bind(agent)
                    .bind(token.0)
                    .bind(LEASE_SECONDS as f64)
                    .fetch_optional(connection)
                    .await
                    .map_err(StoreError::backend)?;
                Ok(LeaseStatus::from_remaining(remaining))
            })
        })
        .await
    }

    async fn lease_status(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        if let Some(check) = LeaseCheck::bounded(session_id, agent_id, token) {
            let provider = self.clone();
            return self.bounded_read(self.lease_reads.read(
                check, ReadPolicy::execution(LeaseCheck::session), move |checks| async move {
                    provider.read(move |conn| Box::pin(read_statuses(conn, checks))).await
                },
            )).await;
        }
        let (session, agent, token) = (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.read(move |connection| {
            Box::pin(async move {
                let remaining = query_scalar::<Postgres, f64>(
                    concat!("WITH status AS MATERIALIZED (
                         SELECT expires_at - ", comparison_now!(), " AS remaining
                         FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3
                     ) SELECT remaining FROM status WHERE remaining > 0"),
                )
                .bind(session)
                .bind(agent)
                .bind(token.0)
                .fetch_optional(connection)
                .await
                .map_err(StoreError::backend)?;
                Ok(LeaseStatus::from_remaining(remaining))
            })
        })
        .await
    }

    async fn has_pending_stop(&self, hint: PendingStop<'_>) -> Result<bool, StoreError> {
        let product_id = hint.product_id.to_owned();
        let session_id = hint.session_id.to_owned();
        let agent_id = hint.agent_id.to_owned();
        let run_id = hint.run_id.to_owned();
        let delivery_id = hint.delivery_id.to_owned();
        self.read(move |connection| Box::pin(async move {
            query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM delivery_outbox AS delivery
                     JOIN view_agent AS agent
                       ON agent.product_id = delivery.product_id AND agent.session_id = delivery.session_id
                      AND agent.agent_id = delivery.target_agent
                     WHERE delivery.delivery_id = $1 AND delivery.product_id = $2
                       AND delivery.session_id = $3 AND delivery.target_agent = $4
                       AND delivery.kind = 'stop_subagent'
                       AND delivery.content::json #>> '{data,hint_run_id}' = $5
                       AND agent.run_id = $5 AND agent.status = 'running'
                 )",
            ).bind(delivery_id).bind(product_id).bind(session_id)
                .bind(agent_id).bind(run_id)
                .fetch_one(connection).await.map_err(StoreError::backend)
        })).await
    }

    /// L-05. Release only the matching credential. A handoff with a CP-09
    /// registration expires the claim and leaves the operation for its successor.
    async fn release_lease(
        &self,
        session_id: &str,
        agent_id: &str,
        token: &LeaseToken,
    ) -> Result<bool, StoreError> {
        let (session, agent, token) = (session_id.to_owned(), agent_id.to_owned(), token.clone());
        self.write(Some(session_id), move |connection| {
            Box::pin(async move {
                let deleted = query(
                    "DELETE FROM lease WHERE session_id = $1 AND agent_id = $2 AND token = $3
                       AND compaction IS NULL",
                )
                .bind(&session)
                .bind(&agent)
                .bind(&token.0)
                .execute(&mut *connection)
                .await
                .map_err(StoreError::backend)?;
                if deleted.rows_affected() == 1 {
                    return Ok(true);
                }
                let expired = query(concat!(
                    "UPDATE lease SET expires_at = EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision",
                    " WHERE session_id = $1 AND agent_id = $2 AND token = $3
                       AND compaction IS NOT NULL AND expires_at > ",
                    comparison_now!()
                ))
                .bind(&session)
                .bind(&agent)
                .bind(&token.0)
                .execute(connection)
                .await
                .map_err(StoreError::backend)?;
                Ok(expired.rows_affected() == 1)
            })
        })
        .await
    }
}

// The unique credential index makes the left join one-to-one. Missing and
// expired leases retain their ordinal so a neighbour can never grant access.
pub(super) async fn read_statuses(conn: &mut PgConnection, checks: Vec<LeaseCheck>) -> Result<Vec<LeaseStatus>, StoreError> {
    let rows = query_scalar::<Postgres, Option<f64>>(concat!(
        "SELECT l.expires_at - ", comparison_now!(), "
         FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS r(session_id,agent_id,token,ord)
         LEFT JOIN lease l ON l.session_id=r.session_id AND l.agent_id=r.agent_id AND l.token=r.token
         ORDER BY r.ord"
    ))
    .bind(checks.iter().map(|c| c.0.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.1.as_str()).collect::<Vec<_>>())
    .bind(checks.iter().map(|c| c.2.as_str()).collect::<Vec<_>>())
    .fetch_all(conn).await.map_err(StoreError::backend)?;
    Ok(rows.into_iter().map(LeaseStatus::from_positive_remaining).collect())
}

#[cfg(all(test, feature = "database-contract-tests"))]
#[path = "lease_tests.rs"]
mod tests;
