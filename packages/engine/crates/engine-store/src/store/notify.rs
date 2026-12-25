//! H-01: load the main agent configuration for a committed session idle event.

use std::future::Future;

use serde_json::{Map, Value};

use super::StoreError;

pub trait NotifyConfigStore: Send + Sync {
    /// The main agent's effective configuration for this product and session.
    fn notify_session_config(
        &self,
        product_id: &str,
        session_id: &str,
    ) -> impl Future<Output = Result<Option<Map<String, Value>>, StoreError>> + Send;
}
