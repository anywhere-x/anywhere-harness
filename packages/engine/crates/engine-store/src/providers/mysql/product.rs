use sqlx_core::{
    error::Error as SqlxError, executor::Executor, query::query, query_as::query_as,
    raw_sql::raw_sql, row::Row,
};
use sqlx_mysql::{MySqlConnection, MySqlDatabaseError};

use crate::store::{
    ProductAuthSnapshot, ProductRecord, ProductSource, ProductStatus, ProductStore, RotateExpected, RotateOutcome,
    RotationReceipt, StoreError,
    product::{single_public_key_pem, validate_rotation},
    valid_identifier,
};

use super::database::{MysqlProvider, WriteStage, backend, db_now};

const CREATE: &str = "INSERT INTO products (id, name, public_key_pem, created_at)
    VALUES (?, ?, ?, DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00'))";
const REGISTER: &str = "INSERT INTO products (id, name, public_key_pem, created_at)
    VALUES (?, ?, ?, DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00'))
    ON DUPLICATE KEY UPDATE public_key_pem = ?,
        rotated_at = DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00'),
        product_key_version = product_key_version + 1, product_revision = product_revision + 1";

impl ProductStore for MysqlProvider {
    async fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> Result<Option<ProductAuthSnapshot>, StoreError> {
        if !valid_identifier(product_id) || product_id.chars().count() > 190 {
            return Ok(None);
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let snapshot = snapshot(&mut conn, product_id).await?;
            conn.finish_autocommit_read().await?;
            Ok(snapshot)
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
        let mut stage = WriteStage::default();
        let result = self.bounded(async {
            let mut conn = self.checkout().await?;
            conn.execute(raw_sql("START TRANSACTION")).await.map_err(backend)?;
            // Serialize all intents for this product before looking at the receipt.
            let product = query("SELECT 1 FROM products WHERE id = ? FOR UPDATE")
                .bind(product_id).fetch_optional(&mut *conn).await.map_err(backend)?;
            if product.is_none() {
                conn.commit().await?;
                return Ok(RotateOutcome::Conflict);
            }
            let (authorized,): (bool,) = query_as(concat!(
                "SELECT status = 'enabled' AND product_auth_version = ? AND product_key_version = ? AND ",
                db_now!(), " < ? FROM products WHERE id = ?",
            )).bind(expected.auth_version).bind(verified_key).bind(expires_at).bind(product_id)
                .fetch_one(&mut *conn).await.map_err(backend)?;
            if !authorized {
                conn.commit().await?;
                return Ok(RotateOutcome::Conflict);
            }
            let replay = query_as::<_, (i64, i64, String, String, i64, i64, i64)>(
                "SELECT key_version, revision, receipt_id COLLATE utf8mb4_0900_ai_ci,
                        rotated_at COLLATE utf8mb4_0900_ai_ci, expected_auth_version,
                        expected_key_version, expected_revision FROM product_rotation_receipts
                 WHERE product_id = ? AND request_id = ?",
            ).bind(product_id).bind(request_id).fetch_optional(&mut *conn).await.map_err(backend)?;
            if let Some((key_version, revision, receipt_id, rotated_at, auth, key, rev)) = replay {
                // AM-03: the same request number answers for one declaration. A retry
                // that names different expected versions is a different intent and
                // must not borrow this receipt, whatever credential presents it.
                if (auth, key, rev) != (expected.auth_version, expected.key_version, expected.revision) {
                    conn.commit().await?;
                    return Ok(RotateOutcome::Conflict);
                }
                conn.commit().await?;
                return Ok(RotateOutcome::Replay { receipt: RotationReceipt { key_version, revision, receipt_id, rotated_at } });
            }
            if expected.key_version != verified_key {
                conn.commit().await?;
                return Ok(RotateOutcome::Conflict);
            }
            let updated = query(concat!(
                "UPDATE products SET public_key_pem = ?,
                    rotated_at = DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00'),
                    product_key_version = product_key_version + 1, product_revision = product_revision + 1
                 WHERE id = ? AND product_key_version = ? AND product_revision = ?
                   AND status = 'enabled' AND product_key_version < ? AND product_revision < ?
                   AND product_auth_version = ? AND ", db_now!(), " < ?",
            )).bind(public_key_pem).bind(product_id).bind(expected.key_version).bind(expected.revision)
                .bind(i64::MAX).bind(i64::MAX).bind(expected.auth_version).bind(expires_at)
                .execute(&mut *conn).await.map_err(backend)?;
            if updated.rows_affected() == 0 {
                conn.commit().await?;
                return Ok(RotateOutcome::Conflict);
            }
            let (key_version, revision, rotated_at): (i64, i64, String) = query_as(
                "SELECT product_key_version, product_revision, rotated_at COLLATE utf8mb4_0900_ai_ci
                 FROM products WHERE id = ?",
            ).bind(product_id).fetch_one(&mut *conn).await.map_err(backend)?;
            let receipt = RotationReceipt::new(key_version, revision, rotated_at)?;
            query("INSERT INTO product_rotation_receipts
                    (product_id, request_id, key_version, revision, receipt_id, rotated_at,
                     expected_auth_version, expected_key_version, expected_revision)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
                .bind(product_id).bind(request_id).bind(receipt.key_version).bind(receipt.revision)
                .bind(&receipt.receipt_id).bind(&receipt.rotated_at)
                .bind(expected.auth_version).bind(expected.key_version).bind(expected.revision)
                .execute(&mut *conn).await.map_err(backend)?;
            stage.commit(conn, true).await?;
            Ok(receipt.executed())
        }).await;
        stage.classify(result)
    }
}

impl MysqlProvider {
    async fn write_product(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
        rotate_existing: bool,
    ) -> Result<ProductRecord, StoreError> {
        if !valid_identifier(product_id)
            || product_id.chars().count() > 190
            || name.trim().is_empty()
            || name.chars().count() > 200
            || name.contains('\0')
            || !single_public_key_pem(public_key_pem)
        {
            return Err(StoreError::InvalidIdentity);
        }
        self.bounded(async {
            let mut conn = self.checkout().await?;
            conn.execute(raw_sql("START TRANSACTION"))
                .await
                .map_err(backend)?;
            let mut mutation = query(if rotate_existing { REGISTER } else { CREATE })
                .bind(product_id)
                .bind(name)
                .bind(public_key_pem);
            if rotate_existing {
                mutation = mutation.bind(public_key_pem);
            }
            mutation
                .execute(&mut *conn)
                .await
                .map_err(product_write_error)?;
            // Read before releasing the row lock so this reply describes this mutation.
            let product = snapshot(&mut conn, product_id)
                .await?
                .ok_or(StoreError::InconsistentState)?
                .product;
            conn.commit().await?;
            Ok(product)
        })
        .await
    }
}

async fn snapshot(
    conn: &mut MySqlConnection,
    product_id: &str,
) -> Result<Option<ProductAuthSnapshot>, StoreError> {
    let row = query(concat!(
        "SELECT CONVERT(id USING utf8mb4) COLLATE utf8mb4_0900_ai_ci AS id,
                CONVERT(name USING utf8mb4) COLLATE utf8mb4_0900_ai_ci AS name,
                public_key_pem, status = 'enabled' AS enabled,
                product_auth_version, product_key_version, product_revision, ",
        db_now!(),
        " AS db_now FROM products WHERE id = ?"
    ))
    .bind(product_id)
    .fetch_optional(conn)
    .await
    .map_err(backend)?;
    row.map(|row| {
        Ok(ProductAuthSnapshot {
            product: ProductRecord {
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
            },
            now: row.try_get("db_now").map_err(backend)?,
        })
    })
    .transpose()
}

fn product_write_error(error: SqlxError) -> StoreError {
    if let SqlxError::Database(database) = &error {
        // MySQL checks BIGINT addition in the UPSERT and rolls back the statement on overflow.
        let version_overflow = database
            .try_downcast_ref::<MySqlDatabaseError>()
            .is_some_and(|error| error.number() == 1690);
        if database.is_unique_violation() || version_overflow {
            return StoreError::RequestConflict;
        }
    }
    backend(error)
}
