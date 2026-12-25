use rusqlite::OptionalExtension;
use serde_json::Map;

use crate::store::{NotifyConfigStore, StoreError};

use super::SqliteProvider;

impl NotifyConfigStore for SqliteProvider {
    async fn notify_session_config(
        &self, product_id: &str, session_id: &str,
    ) -> Result<Option<Map<String, serde_json::Value>>, StoreError> {
        let reservation = self.observations.reserve()?;
        let (product, session) = (product_id.to_owned(), session_id.to_owned());
        self.observations.run(reservation, move |store| {
            let raw: Option<Option<String>> = store.connection()?.query_row(
                "SELECT a.config FROM view_agent a JOIN products p ON p.id = a.product_id
                 WHERE a.product_id = ?1 AND a.session_id = ?2 AND a.parent_agent_id IS NULL
                   AND a.creation_state = 'created' AND p.status = 'enabled'",
                rusqlite::params![product, session],
                |row| row.get(0),
            ).optional()?;
            raw.flatten().as_deref().map(serde_json::from_str).transpose()
                .map_err(|_| StoreError::InconsistentState)
        }).await
    }
}
