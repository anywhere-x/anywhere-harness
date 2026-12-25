//! DB-03, DE-02..06. SQLite owns stable bindings and short-lived connection routes.

use rusqlite::{OptionalExtension, Row, params, types::Type};
use serde_json::Value;

use crate::store::{
    StoreError,
    device_endpoint::{
        CLEANUP_BATCH, CONNECTION_TTL_SECONDS, DeviceEndpointStore, IndependentAdmission, EndpointAccess, EndpointAdmission,
        EndpointError, EndpointRoute, SealedRoutingCredential,
    },
};

use super::{SqliteProvider, SqliteStore};

const CURRENT: &str = "SELECT c.endpoint, c.connection_id, b.product_id, b.device_id,
        c.runtime_instance_id, c.owner_node_id, c.rpc_url, c.rpc_credential,
        c.product_auth_version, c.product_key_version
    FROM device_endpoint_connections AS c
    JOIN device_endpoint_bindings AS b ON b.endpoint = c.endpoint
    LEFT JOIN products AS p ON p.id = b.product_id
    JOIN products AS caller ON caller.id = ?2 AND caller.status = 'enabled'
    WHERE c.endpoint = ?1 AND ((?3 IS NULL AND b.product_id = caller.id)
      OR (caller.product_auth_version = ?3 AND caller.product_key_version = ?4))
      AND c.expires_at > unixepoch('subsec')
      AND ((b.binding_kind='device' AND c.product_auth_version IS NULL AND c.product_key_version IS NULL)
        OR (b.binding_kind='product' AND p.status='enabled' AND p.product_auth_version=c.product_auth_version
        AND p.product_key_version=c.product_key_version))";

impl DeviceEndpointStore for SqliteProvider {
    async fn endpoint_admit(
        &self,
        admission: EndpointAdmission,
    ) -> Result<EndpointRoute, EndpointError> {
        if !admission.jwt_expires_at.is_finite() {
            return Err(EndpointError::AuthorizationRejected);
        }
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| admit(store, admission))
            .await
            .map_err(|error| match error {
                StoreError::Forbidden => EndpointError::BindingRejected,
                StoreError::UnverifiedProduct => EndpointError::AuthorizationRejected,
                other => EndpointError::Store(other),
            })
    }

    async fn endpoint_admit_independent(&self, a: IndependentAdmission) -> Result<EndpointRoute, EndpointError> {
        let reservation = self.admissions.reserve()?;
        self.admissions.run(reservation, move |store| store.write(|tx| {
            let digest = a.digest();
            if a.existing_endpoint.is_none() {
                tx.execute("INSERT INTO device_endpoint_bindings(endpoint,binding_kind,reconnect_digest,device_id,created_at)
                    VALUES(?1,'device',?2,?3,unixepoch('subsec')) ON CONFLICT DO NOTHING",
                    params![a.proposed_endpoint, digest, a.device_id])?;
            }
            let endpoint: String = tx.query_row("SELECT endpoint FROM device_endpoint_bindings
                WHERE binding_kind='device' AND reconnect_digest=?1 AND device_id=?2 AND (?3 IS NULL OR endpoint=?3)",
                params![digest, a.device_id, a.existing_endpoint], |r| r.get(0)).optional()?.ok_or(StoreError::Forbidden)?;
            let changed = tx.execute("INSERT INTO device_endpoint_connections(endpoint,connection_id,runtime_instance_id,
                owner_node_id,rpc_url,rpc_credential,connected_at,expires_at)
                VALUES(?1,?2,?3,?4,?5,?6,unixepoch('subsec'),unixepoch('subsec')+?7)
                ON CONFLICT(endpoint) DO UPDATE SET connection_id=excluded.connection_id,
                    runtime_instance_id=excluded.runtime_instance_id,owner_node_id=excluded.owner_node_id,
                    rpc_url=excluded.rpc_url,rpc_credential=excluded.rpc_credential,
                    connected_at=excluded.connected_at,expires_at=excluded.expires_at
                WHERE device_endpoint_connections.connection_id<>excluded.connection_id",
                params![endpoint, a.connection_id, a.runtime_instance_id, a.owner_node_id, a.rpc_url,
                        a.rpc_credential.as_value().to_string(), CONNECTION_TTL_SECONDS])?;
            if changed != 1 { return Err(StoreError::Forbidden); }
            Ok(endpoint)
        }).map(|endpoint| a.route(endpoint))).await.map_err(|error| match error {
            StoreError::Forbidden => EndpointError::BindingRejected,
            other => EndpointError::Store(other),
        })
    }

    async fn endpoint_lookup(
        &self,
        endpoint: &str,
        product_id: &str,
        access: EndpointAccess,
    ) -> Result<Option<EndpointRoute>, StoreError> {
        let (auth, key) = access.versions();
        let reservation = self.observations.reserve()?;
        let (endpoint, product_id) = (endpoint.to_owned(), product_id.to_owned());
        self.observations
            .run(reservation, move |store| {
                Ok(store
                    .connection()?
                    .prepare_cached(CURRENT)?
                    .query_row(params![endpoint, product_id, auth, key], read_route)
                    .optional()?)
            })
            .await
    }

    async fn endpoint_renew(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<bool, StoreError> {
        let reservation = self.admissions.reserve()?;
        let (endpoint, connection_id) = (endpoint.to_owned(), connection_id.to_owned());
        self.admissions
            .run(reservation, move |store| {
                store.write(|transaction| {
                    Ok(transaction
                        .prepare_cached(
                            "UPDATE device_endpoint_connections AS c
                             SET expires_at = unixepoch('subsec') + ?3
                             WHERE c.endpoint = ?1 AND c.connection_id = ?2
                               AND c.expires_at > unixepoch('subsec') AND EXISTS (
                                 SELECT 1 FROM device_endpoint_bindings AS b
                                 LEFT JOIN products AS p ON p.id = b.product_id
                                 WHERE b.endpoint = c.endpoint AND ((b.binding_kind='device' AND c.product_auth_version IS NULL AND c.product_key_version IS NULL)
                                   OR (b.binding_kind='product' AND p.status = 'enabled'
                                   AND p.product_auth_version = c.product_auth_version
                                   AND p.product_key_version = c.product_key_version))
                             )",
                        )?
                        .execute(params![endpoint, connection_id, CONNECTION_TTL_SECONDS])?
                        == 1)
                })
            })
            .await
    }

    async fn endpoint_release(
        &self,
        endpoint: &str,
        connection_id: &str,
    ) -> Result<(), StoreError> {
        let reservation = self.admissions.reserve()?;
        let (endpoint, connection_id) = (endpoint.to_owned(), connection_id.to_owned());
        self.admissions
            .run(reservation, move |store| {
                store.write(|transaction| {
                    transaction
                        .prepare_cached(
                            "DELETE FROM device_endpoint_connections
                             WHERE endpoint = ?1 AND connection_id = ?2",
                        )?
                        .execute(params![endpoint, connection_id])?;
                    Ok(())
                })
            })
            .await
    }

    async fn endpoint_cleanup(&self) -> Result<u64, StoreError> {
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| {
                store.write(|transaction| {
                    let removed = transaction
                        .prepare_cached(
                            "WITH expired AS MATERIALIZED (
                                 SELECT endpoint, connection_id FROM device_endpoint_connections
                                 WHERE expires_at <= unixepoch('subsec')
                                 ORDER BY expires_at, endpoint LIMIT ?1
                             )
                             DELETE FROM device_endpoint_connections
                             WHERE (endpoint, connection_id) IN (SELECT endpoint, connection_id FROM expired)
                               AND expires_at <= unixepoch('subsec')",
                        )?
                        .execute([CLEANUP_BATCH])?;
                    Ok(removed as u64)
                })
            })
            .await
    }
}

fn admit(
    store: &mut SqliteStore,
    admission: EndpointAdmission,
) -> Result<EndpointRoute, StoreError> {
    let credential = admission.rpc_credential.as_value().to_string();
    store.write(|transaction| {
        // The immediate transaction holds SQLite's writer lock before taking the
        // clock sample, and product authorization stays stable until commit.
        let now: f64 = transaction
            .prepare_cached(
                "SELECT unixepoch('subsec') FROM products
                 WHERE id = ?1 AND status = 'enabled' AND product_auth_version = ?2
                   AND product_key_version = ?3 AND ?4 > unixepoch('subsec')",
            )?
            .query_row(
                params![
                    admission.product_id,
                    admission.product_auth_version,
                    admission.product_key_version,
                    admission.jwt_expires_at,
                ],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(StoreError::UnverifiedProduct)?;

        let binding: Option<String> = transaction
            .prepare_cached(
                "SELECT endpoint FROM device_endpoint_bindings
                 WHERE product_id = ?1 AND device_id = ?2",
            )?
            .query_row(params![admission.product_id, admission.device_id], |row| {
                row.get(0)
            })
            .optional()?;
        let endpoint = match (binding, admission.existing_endpoint.as_deref()) {
            (Some(endpoint), None) => endpoint,
            (Some(endpoint), Some(asserted)) if endpoint == asserted => endpoint,
            (None, None) => {
                transaction
                    .prepare_cached(
                        "INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
                         VALUES (?1, ?2, ?3, ?4)",
                    )?
                    .execute(params![
                        admission.proposed_endpoint,
                        admission.product_id,
                        admission.device_id,
                        now,
                    ])?;
                admission.proposed_endpoint
            }
            _ => return Err(StoreError::Forbidden),
        };

        transaction
            .prepare_cached(
                "INSERT INTO device_endpoint_connections (
                     endpoint, connection_id, runtime_instance_id, owner_node_id, rpc_url,
                     rpc_credential, product_auth_version, product_key_version, connected_at, expires_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9 + ?10)
                 ON CONFLICT (endpoint) DO UPDATE SET
                     connection_id = excluded.connection_id,
                     runtime_instance_id = excluded.runtime_instance_id,
                     owner_node_id = excluded.owner_node_id,
                     rpc_url = excluded.rpc_url,
                     rpc_credential = excluded.rpc_credential,
                     product_auth_version = excluded.product_auth_version,
                     product_key_version = excluded.product_key_version,
                     connected_at = excluded.connected_at,
                     expires_at = excluded.expires_at",
            )?
            .execute(params![
                endpoint,
                admission.connection_id,
                admission.runtime_instance_id,
                admission.owner_node_id,
                admission.rpc_url,
                credential,
                admission.product_auth_version,
                admission.product_key_version,
                now,
                CONNECTION_TTL_SECONDS,
            ])?;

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
    })
}

fn read_route(row: &Row<'_>) -> rusqlite::Result<EndpointRoute> {
    let credential: String = row.get(7)?;
    let invalid = |error| rusqlite::Error::FromSqlConversionFailure(7, Type::Text, error);
    let value: Value =
        serde_json::from_str(&credential).map_err(|error| invalid(Box::new(error)))?;
    let rpc_credential =
        SealedRoutingCredential::try_from(value).map_err(|error| invalid(Box::new(error)))?;
    Ok(EndpointRoute {
        endpoint: row.get(0)?,
        connection_id: row.get(1)?,
        product_id: row.get(2)?,
        device_id: row.get(3)?,
        runtime_instance_id: row.get(4)?,
        owner_node_id: row.get(5)?,
        rpc_url: row.get(6)?,
        rpc_credential,
        product_auth_version: row.get(8)?,
        product_key_version: row.get(9)?,
    })
}
