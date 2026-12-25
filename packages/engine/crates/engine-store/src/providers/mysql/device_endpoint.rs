//! InnoDB ownership and expiry for the reverse Device routing directory.

use serde_json::Value;
use sqlx_core::{
    executor::Executor, query::query, query_as::query_as, query_builder::QueryBuilder,
    query_scalar::query_scalar, raw_sql::raw_sql,
};
use sqlx_mysql::{MySql, MySqlConnection};

use crate::store::{
    StoreError,
    device_endpoint::{
        CLEANUP_BATCH, CONNECTION_TTL_SECONDS, DeviceEndpointStore, IndependentAdmission, EndpointAccess, EndpointAdmission,
        EndpointError, EndpointRoute, SealedRoutingCredential,
    },
};

use super::database::{Checkout, MysqlProvider, WriteStage, backend, db_now};

const CURRENT: &str = concat!(
    "SELECT b.product_id COLLATE utf8mb4_0900_ai_ci, c.connection_id, b.device_id COLLATE utf8mb4_0900_ai_ci,
            c.runtime_instance_id, c.owner_node_id, c.rpc_url,
            CAST(c.rpc_credential AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_0900_ai_ci,
            c.product_auth_version, c.product_key_version
     FROM device_endpoint_connections AS c
     JOIN device_endpoint_bindings AS b ON b.endpoint = c.endpoint
     JOIN products AS caller ON caller.id = ? AND caller.status = 'enabled'
     WHERE c.endpoint = ? AND ((? IS NULL AND b.product_id = caller.id)
       OR (caller.product_auth_version = ? AND caller.product_key_version = ?))
       AND c.expires_at > ",
    db_now!(),
    " AND ((b.binding_kind='device' AND c.product_auth_version IS NULL AND c.product_key_version IS NULL)
       OR (b.binding_kind='product' AND EXISTS (SELECT 1 FROM products AS p WHERE p.id=b.product_id
           AND p.status='enabled' AND p.product_auth_version=c.product_auth_version
           AND p.product_key_version=c.product_key_version)))",
);

impl DeviceEndpointStore for MysqlProvider {
    async fn endpoint_admit(
        &self,
        request: EndpointAdmission,
    ) -> Result<EndpointRoute, EndpointError> {
        if !request.jwt_expires_at.is_finite() {
            return Err(EndpointError::AuthorizationRejected);
        }
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = begin(self).await?;
                let endpoint = admit(&mut conn, &request).await?;
                stage.commit(conn, true).await?;
                Ok(endpoint)
            })
            .await;
        let endpoint = stage.classify(result).map_err(|error| match error {
            StoreError::UnverifiedProduct => EndpointError::AuthorizationRejected,
            StoreError::Forbidden | StoreError::RequestConflict => EndpointError::BindingRejected,
            other => EndpointError::Store(other),
        })?;
        Ok(EndpointRoute {
            endpoint,
            connection_id: request.connection_id,
            product_id: Some(request.product_id),
            device_id: request.device_id,
            runtime_instance_id: request.runtime_instance_id,
            owner_node_id: request.owner_node_id,
            rpc_url: request.rpc_url,
            rpc_credential: request.rpc_credential,
            product_auth_version: Some(request.product_auth_version),
            product_key_version: Some(request.product_key_version),
        })
    }

    async fn endpoint_admit_independent(&self, a: IndependentAdmission) -> Result<EndpointRoute, EndpointError> {
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = begin(self).await?;
            let digest = a.digest();
            if a.existing_endpoint.is_none() {
                query(concat!("INSERT INTO device_endpoint_bindings(endpoint,binding_kind,reconnect_digest,device_id,created_at)
                    VALUES(?,'device',?,?,", db_now!(), ") ON DUPLICATE KEY UPDATE endpoint=device_endpoint_bindings.endpoint"))
                    .bind(a.proposed_endpoint.as_bytes()).bind(&digest).bind(&a.device_id)
                    .execute(&mut *conn).await.map_err(backend)?;
            }
            let endpoint: Vec<u8> = query_scalar("SELECT endpoint FROM device_endpoint_bindings
                WHERE binding_kind='device' AND reconnect_digest=? AND device_id=? FOR UPDATE")
                .bind(digest).bind(&a.device_id).fetch_optional(&mut *conn).await.map_err(backend)?.ok_or(StoreError::Forbidden)?;
            if a.existing_endpoint.as_ref().is_some_and(|id| id.as_bytes() != endpoint) { return Err(StoreError::Forbidden); }
            let previous: Option<Vec<u8>> = query_scalar("SELECT connection_id FROM device_endpoint_connections WHERE endpoint=? FOR UPDATE")
                .bind(&endpoint).fetch_optional(&mut *conn).await.map_err(backend)?;
            if previous.as_deref() == Some(a.connection_id.as_bytes()) { return Err(StoreError::RequestConflict); }
            query(concat!("INSERT INTO device_endpoint_connections(endpoint,connection_id,runtime_instance_id,owner_node_id,
                rpc_url,rpc_credential,connected_at,expires_at) VALUES(?,?,?,?,?,CAST(? AS JSON),", db_now!(), ",",db_now!(),"+?) AS incoming
                ON DUPLICATE KEY UPDATE connection_id=incoming.connection_id,runtime_instance_id=incoming.runtime_instance_id,
                owner_node_id=incoming.owner_node_id,rpc_url=incoming.rpc_url,rpc_credential=incoming.rpc_credential,
                connected_at=incoming.connected_at,expires_at=incoming.expires_at"))
                .bind(&endpoint).bind(a.connection_id.as_bytes()).bind(&a.runtime_instance_id).bind(&a.owner_node_id)
                .bind(&a.rpc_url).bind(a.rpc_credential.as_value().to_string()).bind(f64::from(CONNECTION_TTL_SECONDS))
                .execute(&mut *conn).await.map_err(backend)?;
            let endpoint = decode_id(endpoint)?;
            stage.commit(conn, true).await?;
            Ok(endpoint)
        }).await;
        stage.classify(result).map(|endpoint| a.route(endpoint)).map_err(|e| match e {
            StoreError::Forbidden | StoreError::RequestConflict => EndpointError::BindingRejected,
            other => EndpointError::Store(other),
        })
    }

    async fn endpoint_lookup(
        &self,
        endpoint: &str,
        product_id: &str,
        access: EndpointAccess,
    ) -> Result<Option<EndpointRoute>, StoreError> {
        let result = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                let (auth, key) = access.versions();
                type RouteFields = (Option<String>, Vec<u8>, String, String, String, String, String, Option<i64>, Option<i64>);
                let fields: Option<RouteFields> = query_as(CURRENT)
                    .bind(product_id)
                    .bind(endpoint.as_bytes())
                    .bind(auth)
                    .bind(auth)
                    .bind(key)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(backend)?;
                conn.finish_autocommit_read().await?;
                let Some((
                    product_id,
                    generation,
                    device_id,
                    runtime_instance_id,
                    owner_node_id,
                    rpc_url,
                    sealed,
                    product_auth_version,
                    product_key_version,
                )) = fields
                else {
                    return Ok(None);
                };
                let envelope: Value =
                    serde_json::from_str(&sealed).map_err(|_| StoreError::InconsistentState)?;
                Ok(Some(EndpointRoute {
                    endpoint: endpoint.to_owned(),
                    connection_id: decode_id(generation)?,
                    product_id,
                    device_id,
                    runtime_instance_id,
                    owner_node_id,
                    rpc_url,
                    rpc_credential: SealedRoutingCredential::try_from(envelope)?,
                    product_auth_version,
                    product_key_version,
                }))
            })
            .await;
        WriteStage::BeforeCommit.classify(result)
    }

    async fn endpoint_renew(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<bool, StoreError> {
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = begin(self).await?;
                let renewed =
                    renew(&mut conn, endpoint.as_bytes(), connection_id.as_bytes()).await?;
                stage.commit(conn, renewed).await?;
                Ok(renewed)
            })
            .await;
        stage.classify(result)
    }

    async fn endpoint_release(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<(), StoreError> {
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = begin(self).await?;
                let removed = query(
                    "DELETE FROM device_endpoint_connections WHERE endpoint = ? AND connection_id = ?",
                )
                .bind(endpoint.as_bytes())
                .bind(connection_id.as_bytes())
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                stage.commit(conn, removed.rows_affected() != 0).await
            })
            .await;
        stage.classify(result)
    }

    async fn endpoint_cleanup(&self) -> Result<u64, StoreError> {
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                // Capture a bounded generation list before taking row locks.
                let expired: Vec<(Vec<u8>, Vec<u8>)> = query_as(concat!(
                    "SELECT endpoint, connection_id FROM device_endpoint_connections
                     WHERE expires_at <= ",
                    db_now!(),
                    " ORDER BY expires_at, endpoint LIMIT ?",
                ))
                .bind(i64::from(CLEANUP_BATCH))
                .fetch_all(&mut *conn)
                .await
                .map_err(backend)?;
                if expired.is_empty() {
                    conn.finish_autocommit_read().await?;
                    return Ok(0);
                }
                start_transaction(&mut conn).await?;
                // A newer row can be visible after a lock wait. Recheck the
                // selected generation and expiry on the row that will be deleted.
                let mut delete = QueryBuilder::<MySql>::new(concat!(
                    "DELETE FROM device_endpoint_connections WHERE expires_at <= ",
                    db_now!(),
                    " AND (endpoint, connection_id) IN ",
                ));
                delete.push_tuples(expired, |mut row, (endpoint, generation)| {
                    row.push_bind(endpoint).push_bind(generation);
                });
                let removed = delete
                    .build()
                    .persistent(false)
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                stage.commit(conn, removed != 0).await?;
                Ok(removed)
            })
            .await;
        stage.classify(result)
    }
}

async fn begin(provider: &MysqlProvider) -> Result<Checkout, StoreError> {
    let mut conn = provider.checkout().await?;
    start_transaction(&mut conn).await?;
    Ok(conn)
}

async fn start_transaction(connection: &mut MySqlConnection) -> Result<(), StoreError> {
    connection
        .execute(raw_sql("START TRANSACTION"))
        .await
        .map_err(backend)?;
    Ok(())
}

async fn admit(
    conn: &mut MySqlConnection,
    request: &EndpointAdmission,
) -> Result<String, StoreError> {
    // Keep the enabled product and both versions stable through COMMIT.
    let allowed: Option<i64> = query_scalar(
        "SELECT CAST(1 AS SIGNED) FROM products WHERE id = ? AND status = 'enabled'
           AND product_auth_version = ? AND product_key_version = ? FOR SHARE",
    )
    .bind(&request.product_id)
    .bind(request.product_auth_version)
    .bind(request.product_key_version)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    if allowed.is_none() {
        return Err(StoreError::UnverifiedProduct);
    }

    let endpoint = lock_binding(conn, request).await?;
    // Acquire any contended route lock before sampling MySQL's statement clock.
    // The binding lock fences inserts when there is no connection row yet.
    let previous: Option<Vec<u8>> = query_scalar(
        "SELECT connection_id FROM device_endpoint_connections WHERE endpoint = ? FOR UPDATE",
    )
    .bind(&endpoint)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    if previous.as_deref() == Some(request.connection_id.as_bytes()) {
        return Err(StoreError::RequestConflict);
    }
    let credential = request.rpc_credential.as_value().to_string();
    let changed = query(concat!(
        "INSERT INTO device_endpoint_connections
            (endpoint, connection_id, runtime_instance_id, owner_node_id, rpc_url, rpc_credential,
             product_auth_version, product_key_version, connected_at, expires_at)
         SELECT incoming.* FROM (
            SELECT CAST(? AS BINARY) AS endpoint, CAST(? AS BINARY) AS connection_id,
                   ? AS runtime_instance_id, ? AS owner_node_id, ? AS rpc_url,
                   CAST(? AS JSON) AS rpc_credential, CAST(? AS SIGNED) AS product_auth_version,
                   CAST(? AS SIGNED) AS product_key_version, ",
        db_now!(),
        " AS connected_at, ",
        db_now!(),
        " + ? AS expires_at WHERE ",
        db_now!(),
        " < ?
         ) AS incoming
         ON DUPLICATE KEY UPDATE connection_id = incoming.connection_id,
            runtime_instance_id = incoming.runtime_instance_id, owner_node_id = incoming.owner_node_id,
            rpc_url = incoming.rpc_url, rpc_credential = incoming.rpc_credential,
            product_auth_version = incoming.product_auth_version, product_key_version = incoming.product_key_version,
            connected_at = incoming.connected_at, expires_at = incoming.expires_at",
    ))
    .bind(&endpoint)
    .bind(request.connection_id.as_bytes())
    .bind(&request.runtime_instance_id)
    .bind(&request.owner_node_id)
    .bind(&request.rpc_url)
    .bind(credential)
    .bind(request.product_auth_version)
    .bind(request.product_key_version)
    .bind(f64::from(CONNECTION_TTL_SECONDS))
    .bind(request.jwt_expires_at)
    .execute(conn)
    .await
    .map_err(backend)?
    .rows_affected();
    if changed == 0 {
        return Err(StoreError::UnverifiedProduct);
    }
    decode_id(endpoint)
}

async fn lock_binding(
    conn: &mut MySqlConnection,
    request: &EndpointAdmission,
) -> Result<Vec<u8>, StoreError> {
    let row = if let Some(endpoint) = &request.existing_endpoint {
        query_scalar(
            "SELECT endpoint FROM device_endpoint_bindings
             WHERE endpoint = ? AND product_id = ? AND device_id = ? FOR UPDATE",
        )
        .bind(endpoint.as_bytes())
        .bind(&request.product_id)
        .bind(&request.device_id)
        .fetch_optional(conn)
        .await
    } else {
        query(concat!(
            "INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
             VALUES (?, ?, ?, ",
            db_now!(),
            ") ON DUPLICATE KEY UPDATE endpoint = device_endpoint_bindings.endpoint",
        ))
        .bind(request.proposed_endpoint.as_bytes())
        .bind(&request.product_id)
        .bind(&request.device_id)
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
        // Select by the owner pair so a locator collision cannot adopt a foreign binding.
        query_scalar(
            "SELECT endpoint FROM device_endpoint_bindings
             WHERE product_id = ? AND device_id = ? FOR UPDATE",
        )
        .bind(&request.product_id)
        .bind(&request.device_id)
        .fetch_optional(conn)
        .await
    };
    row.map_err(backend)?.ok_or(StoreError::Forbidden)
}

async fn renew(
    conn: &mut MySqlConnection,
    endpoint: &[u8],
    connection_id: &[u8],
) -> Result<bool, StoreError> {
    let versions: Option<(i64, i64)> = query_as(
        "SELECT p.product_auth_version, p.product_key_version FROM device_endpoint_bindings AS b
         JOIN products AS p ON p.id = b.product_id
         WHERE b.endpoint = ? AND p.status = 'enabled' FOR SHARE OF p",
    )
    .bind(endpoint)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    let (auth, key) = match versions {
        Some((auth, key)) => (Some(auth), Some(key)),
        None => {
            let allowed: Option<i64> = query_scalar("SELECT CAST(1 AS SIGNED) FROM device_endpoint_bindings
                WHERE endpoint=? AND binding_kind='device' FOR SHARE")
                .bind(endpoint).fetch_optional(&mut *conn).await.map_err(backend)?;
            if allowed.is_none() { return Ok(false); }
            (None, None)
        }
    };
    let held: Option<i64> = query_scalar(
        "SELECT CAST(1 AS SIGNED) FROM device_endpoint_connections WHERE endpoint = ?
           AND connection_id = ? AND product_auth_version <=> ? AND product_key_version <=> ? FOR UPDATE",
    )
    .bind(endpoint)
    .bind(connection_id)
    .bind(auth)
    .bind(key)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    if held.is_none() {
        return Ok(false);
    }
    // UTC_TIMESTAMP is fixed at statement start. Take the lock first so this
    // UPDATE compares the deadline to the clock after any row-lock wait.
    let updated = query(concat!(
        "UPDATE device_endpoint_connections SET expires_at = ",
        db_now!(),
        " + ? WHERE endpoint = ? AND connection_id = ? AND expires_at > ",
        db_now!(),
    ))
    .bind(f64::from(CONNECTION_TTL_SECONDS))
    .bind(endpoint)
    .bind(connection_id)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(updated.rows_affected() == 1)
}

fn decode_id(bytes: Vec<u8>) -> Result<String, StoreError> {
    String::from_utf8(bytes).map_err(|_| StoreError::InconsistentState)
}
