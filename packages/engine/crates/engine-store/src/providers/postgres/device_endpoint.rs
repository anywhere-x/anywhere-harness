//! DB-03. Stable reverse Device bindings and one current generation per endpoint.

use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar};
use sqlx_postgres::{PgConnection, Postgres};

use crate::store::{
    StoreError,
    device_endpoint::{
        CLEANUP_BATCH, CONNECTION_TTL_SECONDS, DeviceEndpointStore, IndependentAdmission, EndpointAccess, EndpointAdmission,
        EndpointError, EndpointRoute, SealedRoutingCredential,
    },
    valid_identifier,
};

use super::{PostgresProvider, admission::with_product, database::query_error};

impl DeviceEndpointStore for PostgresProvider {
    async fn endpoint_admit(
        &self,
        admission: EndpointAdmission,
    ) -> Result<EndpointRoute, EndpointError> {
        if !admission.jwt_expires_at.is_finite() {
            return Err(EndpointError::AuthorizationRejected);
        }
        if ![
            admission.product_id.as_str(),
            admission.device_id.as_str(),
            admission.proposed_endpoint.as_str(),
            admission.connection_id.as_str(),
            admission.runtime_instance_id.as_str(),
            admission.owner_node_id.as_str(),
            admission.rpc_url.as_str(),
        ]
        .into_iter()
        .chain(admission.existing_endpoint.as_deref())
        .all(valid_identifier)
        {
            return Err(StoreError::InvalidIdentity.into());
        }
        // A scope outside the session-ID space. The length separates the pair
        // even when either ID contains a delimiter. Unique keys protect both
        // the pair and the proposed locator at insert time.
        let scope = format!(
            "\ndevice-binding:{}:{}{}",
            admission.product_id.len(),
            admission.product_id,
            admission.device_id,
        );
        self.write(Some(&scope), move |connection| {
            Box::pin(admit(connection, admission))
        })
        .await
        .map_err(|error| match error {
            StoreError::RequestConflict => EndpointError::BindingRejected,
            StoreError::UnverifiedProduct => EndpointError::AuthorizationRejected,
            error => EndpointError::Store(error),
        })
    }

    async fn endpoint_admit_independent(&self, a: IndependentAdmission) -> Result<EndpointRoute, EndpointError> {
        let digest = a.digest();
        let scope = format!("\nindependent-binding:{digest}");
        self.write(Some(&scope), move |conn| Box::pin(async move {
            if a.existing_endpoint.is_none() {
                query("INSERT INTO device_endpoint_bindings(endpoint,binding_kind,reconnect_digest,device_id,created_at)
                    VALUES($1,'device',$2,$3,EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision)
                    ON CONFLICT DO NOTHING")
                    .bind(&a.proposed_endpoint).bind(&digest).bind(&a.device_id)
                    .execute(&mut *conn).await.map_err(query_error)?;
            }
            let endpoint: String = query_scalar("SELECT endpoint FROM device_endpoint_bindings
                WHERE binding_kind='device' AND reconnect_digest=$1 AND device_id=$2
                  AND ($3::text IS NULL OR endpoint=$3) FOR NO KEY UPDATE")
                .bind(digest).bind(&a.device_id).bind(a.existing_endpoint.as_deref())
                .fetch_optional(&mut *conn).await.map_err(query_error)?.ok_or(StoreError::RequestConflict)?;
            let _: Option<String> = query_scalar("SELECT connection_id FROM device_endpoint_connections WHERE endpoint=$1 FOR NO KEY UPDATE")
                .bind(&endpoint).fetch_optional(&mut *conn).await.map_err(query_error)?;
            let (_, replaced): (bool, bool) = query_as(REPLACE)
                .bind(&endpoint).bind(&a.connection_id).bind(&a.runtime_instance_id).bind(&a.owner_node_id)
                .bind(&a.rpc_url).bind(a.rpc_credential.as_value().to_string())
                .bind(None::<i64>).bind(None::<i64>).bind(f64::from(CONNECTION_TTL_SECONDS)).bind(f64::MAX)
                .fetch_one(conn).await.map_err(query_error)?;
            if !replaced { return Err(StoreError::RequestConflict); }
            Ok(a.route(endpoint))
        })).await.map_err(|e| match e {
            StoreError::RequestConflict => EndpointError::BindingRejected,
            other => EndpointError::Store(other),
        })
    }

    async fn endpoint_lookup(
        &self,
        endpoint: &str,
        product_id: &str,
        access: EndpointAccess,
    ) -> Result<Option<EndpointRoute>, StoreError> {
        if !valid_identifier(endpoint) || !valid_identifier(product_id) {
            return Ok(None);
        }
        let (endpoint, product_id) = (endpoint.to_owned(), product_id.to_owned());
        self.read(move |connection| Box::pin(read_current(connection, endpoint, product_id, access)))
            .await
    }

    async fn endpoint_renew(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<bool, StoreError> {
        if !valid_identifier(endpoint) || !valid_identifier(connection_id) {
            return Ok(false);
        }
        let scope = connection_scope(endpoint);
        let (endpoint, connection_id) = (endpoint.to_owned(), connection_id.to_owned());
        self.write(Some(&scope), move |connection| {
            Box::pin(async move {
                let renewed = query(RENEW)
                    .bind(endpoint)
                    .bind(connection_id)
                    .bind(f64::from(CONNECTION_TTL_SECONDS))
                    .execute(connection)
                    .await
                    .map_err(query_error)?;
                Ok(renewed.rows_affected() == 1)
            })
        })
        .await
    }

    async fn endpoint_release(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<(), StoreError> {
        if !valid_identifier(endpoint) || !valid_identifier(connection_id) {
            return Ok(());
        }
        let scope = connection_scope(endpoint);
        let (endpoint, connection_id) = (endpoint.to_owned(), connection_id.to_owned());
        self.write(Some(&scope), move |connection| {
            Box::pin(async move {
                query("DELETE FROM device_endpoint_connections WHERE endpoint = $1 AND connection_id = $2")
                    .bind(endpoint)
                    .bind(connection_id)
                    .execute(connection)
                    .await
                    .map_err(query_error)?;
                Ok(())
            })
        })
        .await
    }

    async fn endpoint_cleanup(&self) -> Result<u64, StoreError> {
        self.write(Some("\ndevice-connection-cleanup"), |connection| {
            Box::pin(async move {
                let removed = query(CLEANUP)
                    .bind(i64::from(CLEANUP_BATCH))
                    .execute(connection)
                    .await
                    .map_err(query_error)?;
                Ok(removed.rows_affected())
            })
        })
        .await
    }
}

fn connection_scope(endpoint: &str) -> String {
    format!("\ndevice-connection:{endpoint}")
}

const AUTHORIZE: &str = with_product!(" SELECT allowed FROM auth");

async fn admit(
    connection: &mut PgConnection,
    admission: EndpointAdmission,
) -> Result<EndpointRoute, StoreError> {
    // Take the product share lock first. A product mutation completes either
    // before this authorization or after the whole binding and route commit.
    let allowed: bool = query_scalar(AUTHORIZE)
        .bind(&admission.product_id)
        .bind(admission.product_auth_version)
        .bind(admission.product_key_version)
        .bind(admission.jwt_expires_at)
        .fetch_one(&mut *connection)
        .await
        .map_err(query_error)?;
    if !allowed {
        return Err(StoreError::UnverifiedProduct);
    }
    let endpoint = bind_endpoint(connection, &admission).await?;
    // Renewal, release and cleanup may have a lock on the current row. Wait
    // before checking the JWT lifetime again and sampling the new timestamps.
    let previous: Option<String> = query_scalar(
        "SELECT connection_id FROM device_endpoint_connections WHERE endpoint = $1 FOR NO KEY UPDATE",
    )
    .bind(&endpoint)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?;
    if previous.as_deref() == Some(admission.connection_id.as_str()) {
        return Err(StoreError::RequestConflict);
    }
    let (jwt_current, replaced): (bool, bool) = query_as(REPLACE)
        .bind(&endpoint)
        .bind(&admission.connection_id)
        .bind(&admission.runtime_instance_id)
        .bind(&admission.owner_node_id)
        .bind(&admission.rpc_url)
        .bind(admission.rpc_credential.as_value().to_string())
        .bind(admission.product_auth_version)
        .bind(admission.product_key_version)
        .bind(f64::from(CONNECTION_TTL_SECONDS))
        .bind(admission.jwt_expires_at)
        .fetch_one(connection)
        .await
        .map_err(query_error)?;
    if !jwt_current {
        return Err(StoreError::UnverifiedProduct);
    }
    if !replaced {
        return Err(StoreError::RequestConflict);
    }
    Ok(EndpointRoute {
        endpoint,
        connection_id: admission.connection_id,
        product_id: Some(admission.product_id),
        device_id: admission.device_id,
        runtime_instance_id: admission.runtime_instance_id,
        owner_node_id: admission.owner_node_id,
        rpc_url: admission.rpc_url,
        rpc_credential: admission.rpc_credential,
        product_auth_version: Some(admission.product_auth_version),
        product_key_version: Some(admission.product_key_version),
    })
}

async fn bind_endpoint(
    connection: &mut PgConnection,
    admission: &EndpointAdmission,
) -> Result<String, StoreError> {
    if let Some(endpoint) = lock_binding(connection, admission).await? {
        return Ok(endpoint);
    }
    if admission.existing_endpoint.is_some() {
        return Err(StoreError::RequestConflict);
    }
    let created = query_scalar(
        "INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
         VALUES ($1, $2, $3, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision)
         ON CONFLICT DO NOTHING RETURNING endpoint",
    )
    .bind(&admission.proposed_endpoint)
    .bind(&admission.product_id)
    .bind(&admission.device_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(query_error)?;
    if let Some(endpoint) = created {
        return Ok(endpoint);
    }
    lock_binding(connection, admission)
        .await?
        .ok_or(StoreError::RequestConflict)
}

async fn lock_binding(
    connection: &mut PgConnection,
    admission: &EndpointAdmission,
) -> Result<Option<String>, StoreError> {
    query_scalar(
        "SELECT endpoint FROM device_endpoint_bindings
         WHERE product_id = $1 AND device_id = $2 AND ($3::text IS NULL OR endpoint = $3)
         FOR NO KEY UPDATE",
    )
    .bind(&admission.product_id)
    .bind(&admission.device_id)
    .bind(admission.existing_endpoint.as_deref())
    .fetch_optional(connection)
    .await
    .map_err(query_error)
}

const REPLACE: &str = "WITH clock AS MATERIALIZED (
    SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now
), replaced AS (
    INSERT INTO device_endpoint_connections AS current
        (endpoint, connection_id, runtime_instance_id, owner_node_id, rpc_url, rpc_credential,
         product_auth_version, product_key_version, connected_at, expires_at)
    SELECT $1, $2, $3, $4, $5, $6, $7, $8, now, now + $9 FROM clock WHERE now < $10
    ON CONFLICT (endpoint) DO UPDATE SET
        connection_id = EXCLUDED.connection_id, runtime_instance_id = EXCLUDED.runtime_instance_id,
        owner_node_id = EXCLUDED.owner_node_id, rpc_url = EXCLUDED.rpc_url,
        rpc_credential = EXCLUDED.rpc_credential, product_auth_version = EXCLUDED.product_auth_version,
        product_key_version = EXCLUDED.product_key_version, connected_at = EXCLUDED.connected_at,
        expires_at = EXCLUDED.expires_at
    WHERE current.connection_id <> EXCLUDED.connection_id
    RETURNING endpoint
)
SELECT now < $10, EXISTS (SELECT 1 FROM replaced) FROM clock";

async fn read_current(
    connection: &mut PgConnection,
    endpoint: String,
    product_id: String,
    access: EndpointAccess,
) -> Result<Option<EndpointRoute>, StoreError> {
    let (auth, key) = access.versions();
    type Route = (Option<String>, String, String, String, String, String, String, Option<i64>, Option<i64>);
    let row = query_as::<Postgres, Route>(
        "SELECT b.product_id, b.device_id, c.connection_id, c.runtime_instance_id, c.owner_node_id,
                c.rpc_url, c.rpc_credential, c.product_auth_version, c.product_key_version
         FROM device_endpoint_bindings AS b JOIN device_endpoint_connections AS c USING (endpoint)
         LEFT JOIN products AS p ON p.id = b.product_id AND p.status = 'enabled'
           AND p.product_auth_version = c.product_auth_version AND p.product_key_version = c.product_key_version
         JOIN products AS caller ON caller.id = $2 AND caller.status = 'enabled'
         WHERE b.endpoint = $1 AND ((b.binding_kind='device' AND c.product_auth_version IS NULL AND c.product_key_version IS NULL)
           OR (b.binding_kind='product' AND p.id IS NOT NULL)) AND (($3::bigint IS NULL AND b.product_id = caller.id)
           OR (caller.product_auth_version = $3 AND caller.product_key_version = $4))
           AND c.expires_at > EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision",
    )
    .bind(&endpoint)
    .bind(&product_id)
    .bind(auth)
    .bind(key)
    .fetch_optional(connection)
    .await
    .map_err(query_error)?;
    row.map(
        |(
            product_id,
            device_id,
            connection_id,
            runtime_instance_id,
            owner_node_id,
            rpc_url,
            sealed,
            product_auth_version,
            product_key_version,
        )| {
            let credential = serde_json::from_str::<serde_json::Value>(&sealed)
                .map_err(|_| StoreError::InconsistentState)?;
            Ok(EndpointRoute {
                endpoint,
                connection_id,
                product_id,
                device_id,
                runtime_instance_id,
                owner_node_id,
                rpc_url,
                rpc_credential: SealedRoutingCredential::try_from(credential)?,
                product_auth_version,
                product_key_version,
            })
        },
    )
    .transpose()
}

// Lock the product before the generation. The expiry comparison uses the
// locked row and a DB clock sampled after any row-lock wait.
const RENEW: &str = "WITH authorized AS MATERIALIZED (
    SELECT p.product_auth_version, p.product_key_version
    FROM device_endpoint_bindings AS b JOIN products AS p ON p.id = b.product_id
    WHERE b.endpoint = $1 AND p.status = 'enabled' FOR SHARE OF p
), permits AS MATERIALIZED (
    SELECT * FROM authorized UNION ALL SELECT NULL::bigint,NULL::bigint FROM device_endpoint_bindings WHERE endpoint=$1 AND binding_kind='device'
), locked AS MATERIALIZED (
    SELECT c.endpoint, c.connection_id, c.expires_at
    FROM device_endpoint_connections AS c JOIN permits AS a
      ON a.product_auth_version IS NOT DISTINCT FROM c.product_auth_version AND a.product_key_version IS NOT DISTINCT FROM c.product_key_version
    WHERE c.endpoint = $1 AND c.connection_id = $2 FOR NO KEY UPDATE OF c
), measured AS MATERIALIZED (
    SELECT *, EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS now FROM locked
)
UPDATE device_endpoint_connections AS c SET expires_at = measured.now + $3
FROM measured WHERE c.endpoint = measured.endpoint AND c.connection_id = measured.connection_id
  AND measured.expires_at > measured.now";

const CLEANUP: &str = "WITH candidates AS MATERIALIZED (
    SELECT endpoint, connection_id FROM device_endpoint_connections
    WHERE expires_at <= EXTRACT(EPOCH FROM pg_catalog.statement_timestamp())::double precision
    ORDER BY expires_at, endpoint LIMIT $1 FOR UPDATE SKIP LOCKED
)
DELETE FROM device_endpoint_connections AS c USING candidates
WHERE c.endpoint = candidates.endpoint AND c.connection_id = candidates.connection_id
  AND c.expires_at <= EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision";
