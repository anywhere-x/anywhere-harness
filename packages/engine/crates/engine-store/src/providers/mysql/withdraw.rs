use sqlx_core::{query::query, row::Row};
use sqlx_mysql::MySqlConnection;

use crate::store::{
    StoreError, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    observe::input_result, withdraw::PendingWithdrawRequest,
};

use super::{
    admission::write_product_inbox_revision,
    database::{MysqlProvider, WriteStage, backend},
};

impl WithdrawStore for MysqlProvider {
    async fn withdraw_pending_input(
        &self,
        request: WithdrawPendingInput<'_>,
    ) -> Result<WithdrawPendingOutcome, StoreError> {
        let request = PendingWithdrawRequest::try_from(request)?;
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.begin_locked(&request.session_id).await?;
            let outcome = withdraw_pending(&mut conn, &request).await?;
            stage.commit(conn, matches!(outcome, WithdrawPendingOutcome::Withdrawn { .. })).await?;
            Ok(outcome)
        }).await;
        stage.classify(result)
    }
}

async fn withdraw_pending(
    conn: &mut MySqlConnection,
    request: &PendingWithdrawRequest,
) -> Result<WithdrawPendingOutcome, StoreError> {
    // The session lock serializes this lookup and delete with intake. The
    // product share lock protects the authorization through commit.
    let product = &request.product;
    let digest = input_result::key(&request.request_id);
    let row = query(concat!(
        "SELECT scope.retained, a.agent_id COLLATE utf8mb4_0900_ai_ci AS agent_id, a.rev,
                (SELECT i.arrival FROM inbox AS i FORCE INDEX (inbox_input_result_request)
                 WHERE i.product_id = a.product_id AND i.session_id = a.session_id AND i.agent_id = a.agent_id
                   AND i.request_digest = ? AND BINARY i.request_id = BINARY ?
                   AND i.kind = 'user_message' AND i.input_format IN (2, 3, 4, 5, 6)
                   AND (? IS NULL OR i.arrival = ?)
                 ORDER BY i.arrival LIMIT 1) AS arrival
         FROM products AS p
         CROSS JOIN (SELECT CAST(MAX(payload IS NOT NULL) AS SIGNED) AS retained FROM archive_block
                     WHERE session_id = ? AND product_id = ?) AS scope
         LEFT JOIN view_agent AS a ON scope.retained IS NULL AND a.session_id = ?
              AND a.product_id = p.id AND a.parent_agent_id IS NULL AND a.creation_state = 'created'",
        super::admission::product_predicate!(),
        " FOR SHARE OF p NOWAIT"
    ))
    .bind(digest.as_slice())
    .bind(&request.request_id)
    .bind(request.expected_arrival)
    .bind(request.expected_arrival)
    .bind(&request.session_id)
    .bind(&product.id)
    .bind(&request.session_id)
    .bind(&product.id)
    .bind(product.auth_version)
    .bind(product.key_version)
    .bind(product.expires_at)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?
    .ok_or(StoreError::UnverifiedProduct)?;
    if let Some(retained) = row.try_get::<Option<i64>, _>("retained").map_err(backend)? {
        return Err(if retained == 1 { StoreError::SessionArchived } else { StoreError::AgentNotFound });
    }
    let agent_id: String = row.try_get::<Option<String>, _>("agent_id").map_err(backend)?
        .ok_or(StoreError::AgentNotFound)?;
    let Some(arrival) = row.try_get::<Option<i64>, _>("arrival").map_err(backend)? else {
        return Ok(WithdrawPendingOutcome::NotFound);
    };
    let previous = row.try_get("rev").map_err(backend)?;
    // The receipt is deleted by the foreign key in the same transaction.
    let deleted = query(
        "DELETE FROM inbox WHERE arrival = ? AND product_id = ? AND session_id = ? AND agent_id = ?
           AND kind = 'user_message'",
    )
    .bind(arrival)
    .bind(&product.id)
    .bind(&request.session_id)
    .bind(&agent_id)
    .execute(&mut *conn)
    .await
    .map_err(backend)?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::InconsistentState);
    }
    let versions =
        write_product_inbox_revision(conn, &product.id, &request.session_id, &agent_id, previous).await?;
    Ok(WithdrawPendingOutcome::Withdrawn { agent_id, versions })
}
