use sqlx_postgres::PgConnection;

use crate::store::{
    ReceiptVersions, StoreError, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    withdraw::PendingWithdrawRequest,
};

use super::{
    PostgresProvider,
    admission::{product_query, with_product},
};

impl WithdrawStore for PostgresProvider {
    async fn withdraw_pending_input(
        &self,
        request: WithdrawPendingInput<'_>,
    ) -> Result<WithdrawPendingOutcome, StoreError> {
        let request = PendingWithdrawRequest::try_from(request)?;
        let session_id = request.session_id.clone();
        self.write(Some(&session_id), move |connection| {
            Box::pin(async move { withdraw_pending(connection, &request).await })
        })
        .await
    }
}

// The session lock serializes intake. The authorization CTE fences product
// revocation. A purge marker blocks the hot path even if a hot row survives.
const WITHDRAW_PENDING: &str = with_product!(
    ", archived AS MATERIALIZED (
         SELECT bool_or(payload IS NOT NULL) AS retained FROM archive_block
         WHERE session_id = $5 AND product_id = $1 AND (SELECT allowed FROM auth)
     ), target AS MATERIALIZED (
         SELECT product_id, session_id, agent_id, rev FROM view_agent
         WHERE session_id = $5 AND product_id = $1 AND parent_agent_id IS NULL
           AND creation_state = 'created' AND (SELECT allowed FROM auth)
           AND (SELECT retained FROM archived) IS NULL
         FOR NO KEY UPDATE
     ), pending AS MATERIALIZED (
         SELECT a.product_id, a.session_id, a.agent_id, a.rev, i.arrival
         FROM target a CROSS JOIN LATERAL (
             SELECT arrival FROM inbox WHERE product_id = a.product_id
               AND session_id = a.session_id AND agent_id = a.agent_id
               AND kind = 'user_message' AND request_id = $6 AND request_digest = $7
               AND input_format IN (2, 3, 4, 5, 6)
               AND ($8::bigint IS NULL OR arrival = $8)
             ORDER BY arrival LIMIT 1
         ) i
     ), removed AS (
         DELETE FROM inbox i USING pending p
         WHERE i.arrival = p.arrival AND i.product_id = p.product_id
           AND i.session_id = p.session_id AND i.agent_id = p.agent_id
           AND i.kind = 'user_message'
         RETURNING p.product_id, p.session_id, p.agent_id, p.rev AS previous
     ), revised AS (
         UPDATE view_agent a SET rev = a.rev + 1, agent_rev = a.rev + 1, inbox_rev = a.rev + 1
         FROM removed r WHERE a.session_id = r.session_id AND a.agent_id = r.agent_id
           AND a.product_id = r.product_id AND a.rev = r.previous
         RETURNING r.previous, a.rev AS committed
     )
     SELECT auth.allowed, archived.retained, (SELECT agent_id FROM target),
            (SELECT count(*) FROM pending), (SELECT count(*) FROM removed),
            (SELECT previous FROM revised), (SELECT committed FROM revised)
     FROM auth CROSS JOIN archived"
);

async fn withdraw_pending(
    connection: &mut PgConnection,
    request: &PendingWithdrawRequest,
) -> Result<WithdrawPendingOutcome, StoreError> {
    type State = (bool, Option<bool>, Option<String>, i64, i64, Option<i64>, Option<i64>);
    let (allowed, archived, agent_id, pending, removed, previous, committed): State =
        product_query(WITHDRAW_PENDING, &request.product)
            .bind(&request.session_id)
            .bind(&request.request_id)
            .bind(crate::store::observe::input_result::key(&request.request_id).as_slice())
            .bind(request.expected_arrival)
            .fetch_one(connection)
            .await
            .map_err(StoreError::backend)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    if let Some(retained) = archived {
        return Err(if retained { StoreError::SessionArchived } else { StoreError::AgentNotFound });
    }
    let agent_id = agent_id.ok_or(StoreError::AgentNotFound)?;
    match (pending, removed, previous, committed) {
        (0, 0, None, None) => Ok(WithdrawPendingOutcome::NotFound),
        (1, 1, Some(previous), Some(committed)) => {
            let versions = ReceiptVersions::new(previous, committed)?;
            Ok(WithdrawPendingOutcome::Withdrawn { agent_id, versions })
        }
        _ => Err(StoreError::InconsistentState),
    }
}
