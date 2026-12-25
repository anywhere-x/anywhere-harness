use serde_json::{Map, Value};
use sqlx_core::query_scalar::query_scalar;

use crate::store::{NotifyConfigStore, StoreError};

use super::database::{MysqlProvider, backend};

impl NotifyConfigStore for MysqlProvider {
    async fn notify_session_config(
        &self, product_id: &str, session_id: &str,
    ) -> Result<Option<Map<String, Value>>, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let raw: Option<Option<String>> = query_scalar(
                "SELECT a.config FROM view_agent a JOIN products p ON p.id = a.product_id
                 WHERE a.product_id = ? AND a.session_id = ? AND a.parent_agent_id IS NULL
                   AND a.creation_state = 'created' AND p.status = 'enabled'",
            ).bind(product_id).bind(session_id).fetch_optional(&mut *conn).await.map_err(backend)?;
            conn.finish_autocommit_read().await?;
            raw.flatten().as_deref().map(serde_json::from_str).transpose()
                .map_err(|_| StoreError::InconsistentState)
        }).await
    }
}
