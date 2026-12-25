use serde_json::{Map, Value};
use sqlx_core::query_scalar::query_scalar;

use crate::store::{NotifyConfigStore, StoreError};

use super::PostgresProvider;

impl NotifyConfigStore for PostgresProvider {
    async fn notify_session_config(
        &self, product_id: &str, session_id: &str,
    ) -> Result<Option<Map<String, Value>>, StoreError> {
        let (product, session) = (product_id.to_owned(), session_id.to_owned());
        self.read_snapshot(move |connection| {
            Box::pin(async move {
                let raw: Option<Option<String>> = query_scalar(
                    "SELECT a.config FROM view_agent a JOIN products p ON p.id = a.product_id
                     WHERE a.product_id = $1 AND a.session_id = $2 AND a.parent_agent_id IS NULL
                       AND a.creation_state = 'created' AND p.status = 'enabled'",
                ).bind(product).bind(session).fetch_optional(&mut *connection).await
                    .map_err(StoreError::backend)?;
                raw.flatten().as_deref().map(serde_json::from_str).transpose()
                    .map_err(|_| StoreError::InconsistentState)
            })
        }).await
    }
}
