use sqlx_core::query_as::query_as;
use sqlx_postgres::Postgres;

use crate::store::{
    ApprovalConfig, ApprovalConfigScope, StoreError,
    blocking::approval_config::{AnchorRows, ApprovalConfigRead},
};

use super::{PostgresProvider, Target};
use super::super::{internal_inbox::require_product_unarchived, run::current_lease_product};

impl PostgresProvider {
    pub(super) async fn read_approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> Result<ApprovalConfig, StoreError> {
        let read = ApprovalConfigRead::try_from(scope)?;
        self.read_snapshot(move |connection| {
            Box::pin(async move {
                let target = Target {
                    session_id: &read.session_id,
                    agent_id: &read.agent_id,
                };
                let product_id = current_lease_product(connection, target, &read.lease).await?
                    .ok_or(StoreError::LeaseDenied)?;
                require_product_unarchived(connection, &product_id, &read.session_id).await?;
                let row = query_as::<Postgres, AnchorRows>(ANCHOR)
                    .bind(&read.session_id)
                    .bind(&read.agent_id)
                    .bind(&read.run_id)
                    .bind(read.started_seq)
                    .bind(&read.call_id)
                    .bind(read.start_key())
                    .bind(&read.block_id)
                    .bind(&product_id)
                    .fetch_optional(&mut *connection)
                    .await
                    .map_err(StoreError::backend)?
                    .ok_or(StoreError::InconsistentState)?;
                read.restore(row)
            })
        }).await
    }
}

const ANCHOR: &str = "SELECT a.product_id,
       CASE WHEN p.status = 'enabled' THEN p.product_auth_version ELSE 0 END,
       CASE WHEN p.status = 'enabled' THEN p.product_key_version ELSE 0 END,
       s.content, s.content_digest, s.format_version, e.content, e.content_digest, e.format_version,
       s.approval_config, s.approval_config_digest
  FROM view_agent a
  LEFT JOIN products p ON p.id = a.product_id
  JOIN LATERAL jsonb_array_elements(a.open_tools::jsonb) AS tool(value)
     ON tool.value->>'call_id' = $5
     AND tool.value->'block'->'started' = to_jsonb($4::bigint)
     AND tool.value->'dispatched' = 'null'::jsonb
     AND tool.value->'ended' = 'null'::jsonb
  JOIN view_run_step s ON s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.product_id = a.product_id AND s.seq = $4
     AND s.run_id = a.run_id AND s.step = a.step AND s.type = 'approval.started'
     AND s.source_key = $6 AND s.seq > a.open_model_seq
  JOIN view_run_step e ON e.session_id = a.session_id AND e.agent_id = a.agent_id AND e.product_id = a.product_id
     AND e.seq = (tool.value->'block'->'ended'->>'seq')::bigint AND e.source_key = $7
     AND e.run_id = a.run_id AND e.step = a.step AND e.type = 'approval.ended'
     AND e.seq > s.seq AND e.seq <= a.folded_through
 WHERE a.session_id = $1 AND a.agent_id = $2 AND a.run_id = $3 AND a.product_id = $8
   AND a.status = 'running' AND a.creation_state = 'created'
   AND NOT EXISTS (SELECT 1 FROM archive_block WHERE session_id = a.session_id AND product_id = a.product_id)";
