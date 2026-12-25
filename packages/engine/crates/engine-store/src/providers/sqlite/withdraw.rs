use rusqlite::params;

use crate::store::{
    StoreError, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    withdraw::PendingWithdrawRequest,
};

use super::{SqliteProvider, SqliteStore, admission::write_withdraw_revision};

impl WithdrawStore for SqliteProvider {
    async fn withdraw_pending_input(
        &self,
        request: WithdrawPendingInput<'_>,
    ) -> Result<WithdrawPendingOutcome, StoreError> {
        let reservation = self.admissions.reserve()?;
        let prepared = PendingWithdrawRequest::try_from(request)?;
        self.admissions
            .run(reservation, move |store| store.withdraw_pending(&prepared))
            .await
    }
}

impl SqliteStore {
    fn withdraw_pending(
        &mut self,
        request: &PendingWithdrawRequest,
    ) -> Result<WithdrawPendingOutcome, StoreError> {
        // BEGIN IMMEDIATE serializes the lookup and deletion with intake.
        // `inbox_pending_request` makes the request lookup one point probe per
        // agent instead of a scan of the agent's inbox; SQLite compares the
        // request ID byte for byte, and the format predicate keeps
        // engine-internal rows out of a match.
        self.write(|transaction| {
            let product = &request.product;
            let (authorized, archived, agent_id, arrival, previous):
                (bool, Option<bool>, Option<String>, Option<i64>, Option<i64>) = transaction
                .prepare_cached(
                    "SELECT scope.authorized, scope.archived, a.agent_id, i.arrival, a.rev
                     FROM (SELECT EXISTS (SELECT 1 FROM products WHERE id = ?2 AND status = 'enabled'
                                 AND product_auth_version = ?3 AND product_key_version = ?4
                                 AND unixepoch('subsec') < ?5) AS authorized,
                             (SELECT max(payload IS NOT NULL) FROM archive_block
                              WHERE session_id = ?1 AND product_id = ?2) AS archived) AS scope
                     LEFT JOIN view_agent a ON scope.authorized AND scope.archived IS NULL
                       AND a.session_id = ?1 AND a.product_id = ?2
                       AND a.parent_agent_id IS NULL AND a.creation_state = 'created'
                     LEFT JOIN inbox i INDEXED BY inbox_pending_request
                       ON i.session_id = a.session_id AND i.agent_id = a.agent_id
                       AND i.product_id = a.product_id AND i.request_id = ?6
                       AND i.kind = 'user_message' AND i.input_format IN (2, 3, 4, 5, 6)
                       AND (?7 IS NULL OR i.arrival = ?7)
                     ORDER BY i.arrival LIMIT 1",
                )?
                .query_row(
                    params![request.session_id, product.id, product.auth_version,
                            product.key_version, product.expires_at, request.request_id,
                            request.expected_arrival],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
                )?;
            if !authorized {
                return Err(StoreError::UnverifiedProduct);
            }
            if let Some(retained) = archived {
                return Err(if retained { StoreError::SessionArchived } else { StoreError::AgentNotFound });
            }
            let agent_id = agent_id.ok_or(StoreError::AgentNotFound)?;
            let Some(arrival) = arrival else {
                return Ok(WithdrawPendingOutcome::NotFound);
            };
            let previous = previous.ok_or(StoreError::InconsistentState)?;
            let deleted = transaction.execute(
                "DELETE FROM inbox WHERE arrival = ?1 AND session_id = ?2 AND agent_id = ?3
                   AND product_id = ?4 AND kind = 'user_message'",
                params![arrival, request.session_id, agent_id, product.id],
            )?;
            if deleted != 1 {
                return Err(StoreError::InconsistentState);
            }
            let versions = write_withdraw_revision(
                transaction, &product.id, &request.session_id, &agent_id, previous,
            )?;
            Ok(WithdrawPendingOutcome::Withdrawn { agent_id, versions })
        })
    }
}
