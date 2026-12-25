use rusqlite::{OptionalExtension, Row, params};

use crate::store::{
    ProductAuthSnapshot, ProductRecord, ProductSource, ProductStatus, ProductStore, RotateExpected, RotateOutcome,
    RotationReceipt, StoreError,
    product::{single_public_key_pem, validate_rotation},
    valid_identifier,
};

use super::{SqliteProvider, SqliteStore};

impl ProductStore for SqliteProvider {
    async fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> Result<Option<ProductAuthSnapshot>, StoreError> {
        let reservation = self.observations.reserve()?;
        let product_id = product_id.to_owned();
        self.observations
            .run(reservation, move |store| {
                store.product_auth_snapshot(&product_id)
            })
            .await
    }

    async fn product_put(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        self.write_product(product_id, name, public_key_pem, Registration::CreateOnly)
            .await
    }

    async fn product_register_local(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
    ) -> Result<ProductRecord, StoreError> {
        self.write_product(product_id, name, public_key_pem, Registration::Local)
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
        let reservation = self.admissions.reserve()?;
        let (product_id, request_id, public_key_pem) = (
            product_id.to_owned(),
            request_id.to_owned(),
            public_key_pem.to_owned(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.rotate_product(&product_id, expected, verified_key, expires_at, &request_id, &public_key_pem)
            })
            .await
    }
}

impl SqliteProvider {
    async fn write_product(
        &self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
        registration: Registration,
    ) -> Result<ProductRecord, StoreError> {
        if !valid_identifier(product_id)
            || name.trim().is_empty()
            || !single_public_key_pem(public_key_pem)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let (product_id, name, public_key_pem) = (
            product_id.to_owned(),
            name.to_owned(),
            public_key_pem.to_owned(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.write_product(&product_id, &name, &public_key_pem, registration)
            })
            .await
    }
}

// Only the trusted local entry can rotate by naming the existing product.
#[derive(Clone, Copy)]
enum Registration {
    CreateOnly,
    Local,
}

impl SqliteStore {
    fn product_auth_snapshot(
        &self,
        product_id: &str,
    ) -> Result<Option<ProductAuthSnapshot>, StoreError> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT id, name, public_key_pem, status = 'enabled', product_auth_version,
                    product_key_version, product_revision, unixepoch('subsec')
             FROM products WHERE id = ?1",
                [product_id],
                |row| {
                    Ok(ProductAuthSnapshot {
                        product: product_record(row)?,
                        now: row.get(7)?,
                    })
                },
            )
            .optional()?)
    }

    fn rotate_product(
        &mut self,
        product_id: &str,
        expected: RotateExpected,
        verified_key: i64,
        expires_at: f64,
        request_id: &str,
        public_key_pem: &str,
    ) -> Result<RotateOutcome, StoreError> {
        // `write` takes the immediate write lock before checking the receipt.
        self.write(|tx| {
            let authorized = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM products WHERE id = ?1 AND status = 'enabled'
                    AND product_auth_version = ?2 AND product_key_version = ?3
                    AND unixepoch('subsec') < ?4)",
                params![product_id, expected.auth_version, verified_key, expires_at],
                |row| row.get::<_, bool>(0),
            )?;
            if !authorized {
                return Ok(RotateOutcome::Conflict);
            }
            // AM-03: the same request number answers for one declaration. A retry that
            // names different expected versions is a different intent and must not borrow
            // this receipt, whatever credential presents it.
            let replay = tx.query_row(
                "SELECT key_version, revision, receipt_id, rotated_at,
                        expected_auth_version, expected_key_version, expected_revision
                 FROM product_rotation_receipts
                 WHERE product_id = ?1 AND request_id = ?2",
                params![product_id, request_id],
                |row| Ok((
                    RotationReceipt {
                        key_version: row.get(0)?, revision: row.get(1)?,
                        receipt_id: row.get(2)?, rotated_at: row.get(3)?,
                    },
                    row.get::<_, i64>(4)?, row.get::<_, i64>(5)?, row.get::<_, i64>(6)?,
                )),
            ).optional()?;
            if let Some((receipt, auth, key, rev)) = replay {
                if (auth, key, rev) != (expected.auth_version, expected.key_version, expected.revision) {
                    return Ok(RotateOutcome::Conflict);
                }
                return Ok(RotateOutcome::Replay { receipt });
            }
            if expected.key_version != verified_key {
                return Ok(RotateOutcome::Conflict);
            }
            let updated = tx.query_row(
                "UPDATE products SET public_key_pem = ?4,
                    rotated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now') || '+00:00',
                    product_key_version = product_key_version + 1, product_revision = product_revision + 1
                 WHERE id = ?1 AND product_key_version = ?2 AND product_revision = ?3
                   AND status = 'enabled' AND product_key_version < ?5 AND product_revision < ?5
                   AND product_auth_version = ?6 AND unixepoch('subsec') < ?7
                 RETURNING product_key_version, product_revision, rotated_at",
                params![product_id, expected.key_version, expected.revision, public_key_pem, i64::MAX, expected.auth_version, expires_at],
                |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?)),
            ).optional()?;
            let Some((key_version, revision, rotated_at)) = updated else {
                return Ok(RotateOutcome::Conflict);
            };
            let receipt = RotationReceipt::new(key_version, revision, rotated_at)?;
            tx.execute(
                "INSERT INTO product_rotation_receipts
                    (product_id, request_id, key_version, revision, receipt_id, rotated_at,
                     expected_auth_version, expected_key_version, expected_revision)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![product_id, request_id, receipt.key_version, receipt.revision,
                        receipt.receipt_id, receipt.rotated_at,
                        expected.auth_version, expected.key_version, expected.revision],
            )?;
            Ok(receipt.executed())
        })
    }

    fn write_product(
        &mut self,
        product_id: &str,
        name: &str,
        public_key_pem: &str,
        registration: Registration,
    ) -> Result<ProductRecord, StoreError> {
        let update = match registration {
            Registration::CreateOnly => "DO NOTHING",
            Registration::Local => "DO UPDATE SET public_key_pem = excluded.public_key_pem,
                 rotated_at = excluded.created_at, product_key_version = products.product_key_version + 1,
                 product_revision = products.product_revision + 1
                 WHERE products.product_key_version < 9223372036854775807
                   AND products.product_revision < 9223372036854775807",
        };
        let sql = format!(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, ?2, ?3, strftime('%Y-%m-%dT%H:%M:%f', 'now') || '+00:00')
             ON CONFLICT (id) {update}
             RETURNING id, name, public_key_pem, status = 'enabled', product_auth_version,
                       product_key_version, product_revision"
        );
        self.write(|transaction| {
            transaction
                .query_row(
                    &sql,
                    params![product_id, name, public_key_pem],
                    product_record,
                )
                .optional()?
                .ok_or(StoreError::RequestConflict)
        })
    }
}

fn product_record(row: &Row<'_>) -> rusqlite::Result<ProductRecord> {
    let status = if row.get(3)? {
        ProductStatus::Enabled
    } else {
        ProductStatus::Disabled
    };
    Ok(ProductRecord {
        id: row.get(0)?,
        name: row.get(1)?,
        public_key_pem: row.get(2)?,
        status,
        product_auth_version: row.get(4)?,
        product_key_version: row.get(5)?,
        product_revision: row.get(6)?,
    })
}
