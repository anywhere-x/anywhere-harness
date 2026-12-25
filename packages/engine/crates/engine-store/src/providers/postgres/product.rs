use std::io;

use sqlx_core::{error::Error as SqlxError, query::query, query_as::query_as, row::Row};
use sqlx_postgres::PgRow;

use crate::store::{
    ProductAuthSnapshot, ProductRecord, ProductSource, ProductStatus, ProductStore, RotateExpected, RotateOutcome,
    RotationReceipt, StoreError,
    product::{single_public_key_pem, validate_rotation},
    valid_identifier,
};

use super::PostgresProvider;

const PRODUCT_FIELDS: &str = "id, name, public_key_pem, status = 'enabled' AS enabled,
    product_auth_version, product_key_version, product_revision";
const UTC_TIMESTAMP: &str = "pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'UTC',
    'YYYY-MM-DD\"T\"HH24:MI:SS.US') || '+00:00'";

impl ProductStore for PostgresProvider {
    async fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> Result<Option<ProductAuthSnapshot>, StoreError> {
        // A malformed issuer cannot identify a product. PostgreSQL also rejects NUL in TEXT.
        if !valid_identifier(product_id) {
            return Ok(None);
        }
        let id = product_id.to_owned();
        self.read(move |conn| {
            Box::pin(async move {
                let sql = format!(
                    "SELECT {PRODUCT_FIELDS},
                            EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision AS db_now
                     FROM products WHERE id = $1"
                );
                let row = query(&sql)
                    .bind(id)
                    .fetch_optional(conn)
                    .await
                    .map_err(backend)?;
                row.map(|row| {
                    Ok(ProductAuthSnapshot {
                        product: record(&row)?,
                        now: row.try_get("db_now").map_err(backend)?,
                    })
                })
                .transpose()
            })
        })
        .await
    }

    async fn product_put(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        self.write_product(product_id, name, public_key_pem, false)
            .await
    }

    async fn product_register_local(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        self.write_product(product_id, name, public_key_pem, true)
            .await
    }

    async fn product_rotate_cas(
        &self,
        principal: ProductSource<'_>,
        expected: RotateExpected,
        request_id: &str,
        public_key_pem: &str,
    ) -> Result<RotateOutcome, StoreError> {
        let product_id = principal.product_id;
        validate_rotation(product_id, request_id, public_key_pem)?;
        if expected.auth_version != principal.product_auth_version || !principal.expires_at.is_finite() {
            return Ok(RotateOutcome::Conflict);
        }
        let verified_key = principal.product_key_version;
        let expires_at = principal.expires_at;
        let (product_id, request_id, public_key_pem) = (
            product_id.to_owned(),
            request_id.to_owned(),
            public_key_pem.to_owned(),
        );
        self.write(None, move |conn| Box::pin(async move {
            // Serialize all intents for this product before looking at the receipt.
            // The next statement sees a preceding writer's receipt at READ COMMITTED.
            let product = query("SELECT 1 FROM products WHERE id = $1 FOR UPDATE")
                .bind(&product_id).fetch_optional(&mut *conn).await.map_err(backend)?;
            if product.is_none() {
                return Ok(RotateOutcome::Conflict);
            }
            let authorized: bool = query_as::<_, (bool,)>(
                "SELECT status = 'enabled' AND product_auth_version = $2 AND product_key_version = $3
                    AND EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision < $4
                 FROM products WHERE id = $1",
            ).bind(&product_id).bind(expected.auth_version).bind(verified_key).bind(expires_at)
                .fetch_one(&mut *conn).await.map_err(backend)?.0;
            if !authorized {
                return Ok(RotateOutcome::Conflict);
            }
            let replay = query_as::<_, (i64, i64, String, String, i64, i64, i64)>(
                "SELECT key_version, revision, receipt_id, rotated_at, expected_auth_version,
                        expected_key_version, expected_revision
                 FROM product_rotation_receipts
                 WHERE product_id = $1 AND request_id = $2",
            ).bind(&product_id).bind(&request_id).fetch_optional(&mut *conn).await.map_err(backend)?;
            if let Some((key_version, revision, receipt_id, rotated_at, auth, key, rev)) = replay {
                // AM-03: the same request number answers for one declaration. A retry
                // that names different expected versions is a different intent and
                // must not borrow this receipt, whatever credential presents it.
                if (auth, key, rev) != (expected.auth_version, expected.key_version, expected.revision) {
                    return Ok(RotateOutcome::Conflict);
                }
                return Ok(RotateOutcome::Replay { receipt: RotationReceipt { key_version, revision, receipt_id, rotated_at } });
            }
            if expected.key_version != verified_key {
                return Ok(RotateOutcome::Conflict);
            }
            let sql = format!(
                "UPDATE products SET public_key_pem = $4, rotated_at = {UTC_TIMESTAMP},
                    product_key_version = product_key_version + 1, product_revision = product_revision + 1
                 WHERE id = $1 AND product_key_version = $2 AND product_revision = $3
                   AND status = 'enabled' AND product_key_version < $5 AND product_revision < $5
                   AND product_auth_version = $6
                   AND EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision < $7
                 RETURNING product_key_version, product_revision, rotated_at"
            );
            let updated = query_as::<_, (i64, i64, String)>(&sql)
                .bind(&product_id).bind(expected.key_version).bind(expected.revision)
                .bind(&public_key_pem).bind(i64::MAX).bind(expected.auth_version).bind(expires_at)
                .fetch_optional(&mut *conn).await.map_err(backend)?;
            let Some((key_version, revision, rotated_at)) = updated else {
                return Ok(RotateOutcome::Conflict);
            };
            let receipt = RotationReceipt::new(key_version, revision, rotated_at)?;
            query("INSERT INTO product_rotation_receipts
                    (product_id, request_id, key_version, revision, receipt_id, rotated_at,
                     expected_auth_version, expected_key_version, expected_revision)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)")
                .bind(&product_id).bind(&request_id).bind(receipt.key_version).bind(receipt.revision)
                .bind(&receipt.receipt_id).bind(&receipt.rotated_at)
                .bind(expected.auth_version).bind(expected.key_version).bind(expected.revision)
                .execute(conn).await.map_err(backend)?;
            Ok(receipt.executed())
        })).await
    }
}

impl PostgresProvider {
    async fn write_product(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
        rotate_existing: bool,
    ) -> Result<ProductRecord, StoreError> {
        if !valid_identifier(product_id)
            || name.trim().is_empty()
            || name.contains('\0')
            || !single_public_key_pem(public_key_pem)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let (id, name, public_key) = (
            product_id.to_owned(),
            name.to_owned(),
            public_key_pem.to_owned(),
        );
        // Product writes use the provider's schema-scoped transaction. ON CONFLICT also
        // locks the product row, including writers that do not take the advisory lock.
        self.write(None, move |conn| {
            Box::pin(async move {
                let conflict = if rotate_existing {
                    format!("DO UPDATE SET public_key_pem = EXCLUDED.public_key_pem,
                        rotated_at = {UTC_TIMESTAMP}, product_key_version = products.product_key_version + 1,
                        product_revision = products.product_revision + 1
                        WHERE products.product_key_version < $4 AND products.product_revision < $4")
                } else {
                    "DO NOTHING".to_owned()
                };
                let sql = format!("INSERT INTO products (id, name, public_key_pem, created_at)
                    VALUES ($1, $2, $3, {UTC_TIMESTAMP})
                    ON CONFLICT (id) {conflict} RETURNING {PRODUCT_FIELDS}");
                let mut query = query(&sql).bind(id).bind(name).bind(public_key);
                if rotate_existing {
                    query = query.bind(i64::MAX);
                }
                let row = query.fetch_optional(conn).await.map_err(backend)?
                    .ok_or(StoreError::RequestConflict)?;
                record(&row)
            })
        }).await
    }
}

fn record(row: &PgRow) -> Result<ProductRecord, StoreError> {
    Ok(ProductRecord {
        id: row.try_get("id").map_err(backend)?,
        name: row.try_get("name").map_err(backend)?,
        public_key_pem: row.try_get("public_key_pem").map_err(backend)?,
        status: if row.try_get("enabled").map_err(backend)? {
            ProductStatus::Enabled
        } else {
            ProductStatus::Disabled
        },
        product_auth_version: row.try_get("product_auth_version").map_err(backend)?,
        product_key_version: row.try_get("product_key_version").map_err(backend)?,
        product_revision: row.try_get("product_revision").map_err(backend)?,
    })
}

fn backend(error: SqlxError) -> StoreError {
    match error {
        SqlxError::Database(error) => {
            let code = error.code().unwrap_or_else(|| "unknown".into());
            StoreError::backend(io::Error::other(format!("PostgreSQL SQLSTATE {code}")))
        }
        error => StoreError::backend(error),
    }
}
