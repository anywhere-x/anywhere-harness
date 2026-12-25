use sqlx_core::query_as::query_as;

use crate::store::{
    ApprovalConfig, ApprovalConfigScope, StoreError,
    blocking::approval_config::{AnchorRows, ApprovalConfigRead},
};

use super::{MysqlProvider, backend};
use super::super::{internal_inbox::require_product_unarchived, lease::current_lease_product};
use crate::providers::mysql::replay::begin_read_snapshot;

impl MysqlProvider {
    pub(super) async fn read_approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> Result<ApprovalConfig, StoreError> {
        let read = ApprovalConfigRead::try_from(scope)?;
        self.bounded(async {
            let mut conn = begin_read_snapshot(self).await?;
            let product_id = current_lease_product(&mut conn, &read.session_id, &read.agent_id, &read.lease).await?;
            require_product_unarchived(&mut conn, &product_id, &read.session_id).await?;
            let row = query_as::<_, AnchorRows>(ANCHOR)
                .bind(&read.call_id)
                .bind(read.started_seq)
                .bind(read.start_key())
                .bind(&read.block_id)
                .bind(&read.session_id)
                .bind(&read.agent_id)
                .bind(&read.run_id)
                .bind(&product_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(backend)?
                .ok_or(StoreError::InconsistentState)?;
            let config = read.restore(row)?;
            conn.commit().await?;
            Ok(config)
        }).await
    }
}

const ANCHOR: &str = "SELECT a.product_id COLLATE utf8mb4_0900_ai_ci,
       CASE WHEN p.status = 'enabled' THEN p.product_auth_version ELSE 0 END,
       CASE WHEN p.status = 'enabled' THEN p.product_key_version ELSE 0 END,
       s.content, s.content_digest, s.format_version, e.content, e.content_digest, e.format_version,
       s.approval_config, s.approval_config_digest
  FROM view_agent a
  LEFT JOIN products p ON p.id = a.product_id
  JOIN JSON_TABLE(a.open_tools, '$[*]' COLUMNS (
       call_id LONGTEXT PATH '$.call_id' ERROR ON ERROR,
       started BIGINT PATH '$.block.started' ERROR ON ERROR,
       resolved BIGINT PATH '$.block.ended.seq' ERROR ON ERROR,
       dispatched BIGINT PATH '$.dispatched' ERROR ON EMPTY ERROR ON ERROR,
       finished BIGINT PATH '$.ended' ERROR ON EMPTY ERROR ON ERROR
  )) AS tool ON CAST(tool.call_id AS BINARY) = CAST(? AS BINARY)
     AND tool.dispatched IS NULL AND tool.finished IS NULL
  JOIN view_run_step s ON s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.product_id = a.product_id
     AND s.seq = tool.started AND s.seq = ?
     AND s.run_id = a.run_id AND s.step = a.step AND s.type = 'approval.started'
     AND CAST(s.source_key AS BINARY) = CAST(? AS BINARY) AND s.seq > a.open_model_seq
  JOIN view_run_step e ON e.session_id = a.session_id AND e.agent_id = a.agent_id AND e.product_id = a.product_id
     AND e.seq = tool.resolved AND CAST(e.source_key AS BINARY) = CAST(? AS BINARY)
     AND e.run_id = a.run_id AND e.step = a.step AND e.type = 'approval.ended'
     AND e.seq > s.seq AND e.seq <= a.folded_through
 WHERE a.session_id = ? AND a.agent_id = ? AND a.run_id = ? AND a.product_id = ?
   AND a.status = 'running' AND a.creation_state = 'created'";
