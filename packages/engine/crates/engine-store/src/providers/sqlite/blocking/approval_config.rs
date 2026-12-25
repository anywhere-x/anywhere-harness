use rusqlite::{OptionalExtension, params};

use crate::store::{
    ApprovalConfig, ApprovalConfigScope, StoreError,
    blocking::approval_config::{AnchorRows, ApprovalConfigRead},
};

use super::{SqliteProvider, SqliteStore};
use crate::providers::sqlite::database::require_product_unarchived;

impl SqliteProvider {
    pub(super) async fn read_approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> Result<ApprovalConfig, StoreError> {
        let read = ApprovalConfigRead::try_from(scope)?;
        let reservation = self.observations.reserve()?;
        self.observations.run(reservation, move |store| {
            let tx = store.connection()?.unchecked_transaction()?;
            let (product_id, _) = SqliteStore::require_lease_product(&tx, &read.session_id, &read.agent_id, &read.lease)?;
            require_product_unarchived(&tx, &product_id, &read.session_id)?;
            let row: AnchorRows = tx.prepare_cached(ANCHOR)?.query_row(
                params![read.session_id, read.agent_id, read.run_id, read.started_seq,
                        read.call_id, read.start_key(), read.block_id, product_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?,
                    row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?)),
            ).optional()?.ok_or(StoreError::InconsistentState)?;
            let config = read.restore(row)?;
            tx.commit()?;
            Ok(config)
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
  JOIN json_each(a.open_tools) AS tool
     ON json_extract(tool.value, '$.call_id') = ?5
     AND json_extract(tool.value, '$.block.started') = ?4
     AND json_type(tool.value, '$.dispatched') = 'null'
     AND json_type(tool.value, '$.ended') = 'null'
  JOIN view_run_step s ON s.session_id = a.session_id AND s.agent_id = a.agent_id AND s.seq = ?4
     AND s.product_id = a.product_id
     AND s.run_id = a.run_id AND s.step = a.step AND s.type = 'approval.started'
     AND s.source_key = ?6 AND s.seq > a.open_model_seq
  JOIN view_run_step e ON e.session_id = a.session_id AND e.agent_id = a.agent_id
     AND e.seq = json_extract(tool.value, '$.block.ended.seq') AND e.source_key = ?7
     AND e.product_id = a.product_id
     AND e.run_id = a.run_id AND e.step = a.step AND e.type = 'approval.ended'
     AND e.seq > s.seq AND e.seq <= a.folded_through
 WHERE a.session_id = ?1 AND a.agent_id = ?2 AND a.run_id = ?3 AND a.product_id = ?8
   AND a.status = 'running' AND a.creation_state = 'created'";
