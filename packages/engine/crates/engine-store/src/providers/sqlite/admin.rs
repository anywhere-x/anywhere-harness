use rusqlite::{OptionalExtension, Row, params};

use super::{SqliteProvider, SqliteStore};
use crate::store::{
    AdminAccount, AdminAuditEvent, AdminLoginGate, AdminPasswordState, AdminProductFacts,
    AdminProductOutcome, AdminProductRow, AdminProductTarget, AdminReceipt, AdminSessionView, AdminStore,
    ProductRecord, ProductStatus, StoreError, product::single_public_key_pem, valid_identifier,
};

impl AdminStore for SqliteProvider {
    async fn admin_account(&self) -> Result<Option<AdminAccount>, StoreError> {
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, |store| store.admin_account())
            .await
    }

    async fn admin_account_initialize(
        &self,
        id: &str,
        username: &str,
        verifier: &str,
    ) -> Result<AdminAccount, StoreError> {
        if !valid_identifier(id) || username != "admin" || verifier.is_empty() {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let (id, username, verifier) = (id.to_owned(), username.to_owned(), verifier.to_owned());
        self.admissions
            .run(reservation, move |store| {
                store.admin_account_initialize(&id, &username, &verifier)
            })
            .await
    }

    async fn admin_account_reset_initial(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        if verifier.is_empty() {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let verifier = verifier.to_owned();
        self.admissions
            .run(reservation, move |store| {
                store.admin_account_reset_initial(&verifier, expected_auth_version)
            })
            .await
    }

    async fn admin_login_begin(
        &self,
        window_s: f64,
        attempts_max: i64,
    ) -> Result<AdminLoginGate, StoreError> {
        if !window_s.is_finite() || window_s <= 0.0 || attempts_max < 1 {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        self.admissions
            .run(reservation, move |store| {
                store.admin_login_begin(window_s, attempts_max)
            })
            .await
    }

    async fn admin_session_create(
        &self,
        cookie_digest: &[u8; 32],
        csrf_digest: &[u8; 32],
        expected_auth_version: i64,
        idle_s: f64,
        absolute_s: f64,
    ) -> Result<f64, StoreError> {
        if !idle_s.is_finite() || !absolute_s.is_finite() || idle_s <= 0.0 || absolute_s < idle_s {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let digests = (*cookie_digest, *csrf_digest);
        self.admissions
            .run(reservation, move |store| {
                store.admin_session_create(
                    &digests.0,
                    &digests.1,
                    expected_auth_version,
                    idle_s,
                    absolute_s,
                )
            })
            .await
    }

    async fn admin_session_touch(
        &self,
        cookie_digest: &[u8; 32],
        idle_s: f64,
        restored_csrf_digest: Option<[u8; 32]>,
    ) -> Result<Option<AdminSessionView>, StoreError> {
        if !idle_s.is_finite() || idle_s <= 0.0 {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let digest = *cookie_digest;
        self.admissions
            .run(reservation, move |store| {
                store.admin_session_touch(&digest, idle_s, restored_csrf_digest)
            })
            .await
    }

    async fn admin_session_revoke(&self, cookie_digest: &[u8; 32]) -> Result<(), StoreError> {
        let reservation = self.admissions.reserve()?;
        let digest = *cookie_digest;
        self.admissions
            .run(reservation, move |store| {
                store.admin_session_revoke(&digest)
            })
            .await
    }

    async fn admin_password_setup(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        if verifier.is_empty() {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let verifier = verifier.to_owned();
        self.admissions
            .run(reservation, move |store| {
                store.admin_password_setup(&verifier, expected_auth_version)
            })
            .await
    }

    async fn admin_password_change(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        if verifier.is_empty() {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let verifier = verifier.to_owned();
        self.admissions
            .run(reservation, move |store| store.admin_password_change(&verifier, expected_auth_version))
            .await
    }

    async fn admin_prelogin_create(
        &self,
        token_digest: &[u8; 32],
        ttl_s: f64,
    ) -> Result<(), StoreError> {
        if !ttl_s.is_finite() || ttl_s <= 0.0 {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let digest = *token_digest;
        self.admissions
            .run(reservation, move |store| {
                store.admin_prelogin_create(&digest, ttl_s)
            })
            .await
    }

    async fn admin_prelogin_consume(&self, token_digest: &[u8; 32]) -> Result<bool, StoreError> {
        let reservation = self.admissions.reserve()?;
        let digest = *token_digest;
        self.admissions
            .run(reservation, move |store| {
                store.admin_prelogin_consume(&digest)
            })
            .await
    }

    async fn admin_product_create(
        &self,
        actor_id: &str,
        request_id: &str,
        name: &str,
        product_id: &str,
        public_key_pem: &str,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        if !valid_identifier(actor_id)
            || !valid_identifier(request_id)
            || !valid_identifier(product_id)
            || !valid_identifier(event_id)
            || name.trim().is_empty()
            || !single_public_key_pem(public_key_pem)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let facts = (
            actor_id.to_owned(),
            request_id.to_owned(),
            name.to_owned(),
            product_id.to_owned(),
            public_key_pem.to_owned(),
            event_id.to_owned(),
        );
        self.admissions
            .run(reservation, move |store| {
                store.admin_product_create(
                    &facts.0, &facts.1, &facts.2, &facts.3, &facts.4, &facts.5,
                )
            })
            .await
    }

    async fn admin_product_set_status(
        &self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        enabled: bool,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        if !valid_identifier(actor_id) || !valid_identifier(request_id)
            || !valid_identifier(product_id) || !valid_identifier(event_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let facts = (actor_id.to_owned(), request_id.to_owned(), product_id.to_owned(), expected, enabled, event_id.to_owned());
        self.admissions.run(reservation, move |store| {
            store.admin_product_set_status(&facts.0, &facts.1, &facts.2, facts.3, facts.4, &facts.5)
        }).await
    }

    async fn admin_product_recover_key(
        &self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        public_key_pem: &str,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        if !valid_identifier(actor_id) || !valid_identifier(request_id)
            || !valid_identifier(product_id) || !valid_identifier(event_id)
            || !single_public_key_pem(public_key_pem) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let facts = (actor_id.to_owned(), request_id.to_owned(), product_id.to_owned(), expected,
            public_key_pem.to_owned(), event_id.to_owned());
        self.admissions.run(reservation, move |store| {
            store.admin_product_recover_key(&facts.0, &facts.1, &facts.2, facts.3, &facts.4, &facts.5)
        }).await
    }

    async fn admin_receipt(
        &self,
        actor_id: &str,
        request_id: &str,
    ) -> Result<Option<AdminReceipt>, StoreError> {
        if !valid_identifier(actor_id) || !valid_identifier(request_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let (actor_id, request_id) = (actor_id.to_owned(), request_id.to_owned());
        self.admissions
            .run(reservation, move |store| {
                store.admin_receipt(&actor_id, &request_id)
            })
            .await
    }

    async fn admin_products_page(
        &self,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<AdminProductRow>, StoreError> {
        if !(1..=100).contains(&limit) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let cursor = after_id.map(str::to_owned);
        self.admissions
            .run(reservation, move |store| {
                store.admin_products_page(cursor.as_deref(), limit)
            })
            .await
    }

    async fn admin_audit_page(
        &self,
        after_event_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<AdminAuditEvent>, StoreError> {
        if !(1..=100).contains(&limit) {
            return Err(StoreError::InvalidIdentity);
        }
        let reservation = self.admissions.reserve()?;
        let cursor = after_event_id.map(str::to_owned);
        self.admissions
            .run(reservation, move |store| {
                store.admin_audit_page(cursor.as_deref(), limit)
            })
            .await
    }
}

const ACCOUNT_COLUMNS: &str = "id, username, password_hash, password_state, auth_version";

fn admin_account(row: &Row<'_>) -> rusqlite::Result<AdminAccount> {
    Ok(AdminAccount {
        id: row.get(0)?,
        username: row.get(1)?,
        password_hash: row.get(2)?,
        password_state: AdminPasswordState::parse(&row.get::<_, String>(3)?).ok_or(
            rusqlite::Error::InvalidColumnType(
                3,
                "password_state".into(),
                rusqlite::types::Type::Text,
            ),
        )?,
        auth_version: row.get(4)?,
    })
}

fn product_record(row: &Row<'_>) -> rusqlite::Result<ProductRecord> {
    let status = if row.get::<_, bool>(3)? {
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

fn clock(transaction: &rusqlite::Transaction<'_>) -> Result<f64, StoreError> {
    Ok(transaction.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))?)
}

impl SqliteStore {
    fn admin_account(&self) -> Result<Option<AdminAccount>, StoreError> {
        Ok(self
            .connection()?
            .query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )
            .optional()?)
    }

    fn admin_account_initialize(
        &mut self,
        id: &str,
        username: &str,
        verifier: &str,
    ) -> Result<AdminAccount, StoreError> {
        self.write(|transaction| {
            transaction.execute(
                "INSERT INTO admin_account (id, username, password_hash, password_state)
                 SELECT ?1, ?2, ?3, 'initial' WHERE NOT EXISTS (SELECT 1 FROM admin_account)",
                params![id, username, verifier],
            )?;
            Ok(transaction.query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )?)
        })
    }

    fn admin_account_reset_initial(
        &mut self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        self.write(|transaction| {
            let updated = transaction.execute(
                "UPDATE admin_account SET password_hash = ?1, password_state = 'initial',
                    auth_version = auth_version + 1
                 WHERE auth_version = ?2 AND (password_hash IS NULL OR password_hash = ''
                    OR password_state = 'initial')",
                params![verifier, expected_auth_version],
            )?;
            let account = transaction.query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )?;
            if updated > 0 {
                // The controlled reset and pending-initial regeneration both
                // revoke every earlier session (AM-01).
                transaction.execute("DELETE FROM admin_session", [])?;
            }
            Ok(account)
        })
    }

    fn admin_login_begin(
        &mut self,
        window_s: f64,
        attempts_max: i64,
    ) -> Result<AdminLoginGate, StoreError> {
        self.write(|transaction| {
            let now = clock(transaction)?;
            let (started, attempts): (Option<f64>, i64) = transaction.query_row(
                "SELECT login_window_started_at, login_attempts FROM admin_account LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let (started, attempts) = match started {
                Some(at) if now < at + window_s => (at, attempts.saturating_add(1)),
                _ => (now, 1),
            };
            transaction.execute(
                "UPDATE admin_account SET login_window_started_at = ?1, login_attempts = ?2",
                params![started, attempts],
            )?;
            if attempts > attempts_max {
                return Ok(AdminLoginGate::Limited);
            }
            Ok(AdminLoginGate::Allowed(transaction.query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )?))
        })
    }

    fn admin_session_create(
        &mut self,
        cookie_digest: &[u8; 32],
        csrf_digest: &[u8; 32],
        expected_auth_version: i64,
        idle_s: f64,
        absolute_s: f64,
    ) -> Result<f64, StoreError> {
        self.write(|transaction| {
            let password_state: String = transaction
                .query_row(
                    "SELECT password_state FROM admin_account WHERE auth_version = ?1",
                    [expected_auth_version],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(StoreError::Forbidden)?;
            let now = clock(transaction)?;
            transaction.execute(
                "DELETE FROM admin_session WHERE absolute_expires_at <= ?1",
                [now],
            )?;
            transaction.execute(
                "INSERT INTO admin_session
                    (cookie_digest, csrf_digest, password_state, issued_at, idle_expires_at, absolute_expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?4 + ?5, ?4 + ?6)",
                params![
                    cookie_digest.as_slice(),
                    csrf_digest.as_slice(),
                    password_state,
                    now,
                    idle_s,
                    absolute_s
                ],
            )?;
            transaction.execute(
                "UPDATE admin_account SET login_window_started_at = NULL, login_attempts = 0",
                [],
            )?;
            Ok(now + absolute_s)
        })
    }

    fn admin_session_touch(
        &mut self,
        cookie_digest: &[u8; 32],
        idle_s: f64,
        restored_csrf_digest: Option<[u8; 32]>,
    ) -> Result<Option<AdminSessionView>, StoreError> {
        self.write(|transaction| {
            let now = clock(transaction)?;
            let row = transaction
                .query_row(
                    "SELECT csrf_digest, admin_session.password_state, absolute_expires_at,
                            idle_expires_at, admin_account.auth_version
                     FROM admin_session CROSS JOIN admin_account WHERE cookie_digest = ?1",
                    [cookie_digest.as_slice()],
                    |row| {
                        Ok((
                            row.get::<_, Vec<u8>>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, f64>(2)?,
                            row.get::<_, f64>(3)?,
                            row.get::<_, i64>(4)?,
                        ))
                    },
                )
                .optional()?;
            let Some((csrf, state, absolute, idle, auth_version)) = row else {
                return Ok(None);
            };
            if absolute <= now || idle < now {
                transaction.execute(
                    "DELETE FROM admin_session WHERE cookie_digest = ?1",
                    [cookie_digest.as_slice()],
                )?;
                return Ok(None);
            }
            transaction.execute(
                "UPDATE admin_session SET idle_expires_at = ?2, csrf_digest = COALESCE(?3, csrf_digest) WHERE cookie_digest = ?1",
                params![cookie_digest.as_slice(), now + idle_s, restored_csrf_digest.as_ref().map(|d| d.as_slice())],
            )?;
            Ok(Some(AdminSessionView {
                csrf_digest: restored_csrf_digest.map_or_else(|| csrf.try_into(), Ok)
                    .map_err(|_: Vec<u8>| StoreError::InconsistentState)?,
                password_state: AdminPasswordState::parse(&state)
                    .ok_or(StoreError::InconsistentState)?,
                auth_version,
                absolute_expires_at: absolute,
            }))
        })
    }

    fn admin_session_revoke(&mut self, cookie_digest: &[u8; 32]) -> Result<(), StoreError> {
        self.write(|transaction| {
            transaction.execute(
                "DELETE FROM admin_session WHERE cookie_digest = ?1",
                [cookie_digest.as_slice()],
            )?;
            Ok(())
        })
    }

    fn admin_password_setup(
        &mut self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        self.write(|transaction| {
            let updated = transaction.execute(
                "UPDATE admin_account SET password_hash = ?1, password_state = 'formal',
                    auth_version = auth_version + 1
                 WHERE auth_version = ?2 AND password_state = 'initial'",
                params![verifier, expected_auth_version],
            )?;
            if updated == 0 {
                return Err(StoreError::Forbidden);
            }
            transaction.execute("DELETE FROM admin_session", [])?;
            Ok(transaction.query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )?)
        })
    }

    fn admin_password_change(
        &mut self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        self.write(|transaction| {
            let updated = transaction.execute(
                "UPDATE admin_account SET password_hash = ?1, password_state = 'formal',
                    auth_version = auth_version + 1
                 WHERE auth_version = ?2 AND password_state = 'formal'",
                params![verifier, expected_auth_version],
            )?;
            if updated == 0 {
                return Err(StoreError::Forbidden);
            }
            transaction.execute("DELETE FROM admin_session", [])?;
            Ok(transaction.query_row(
                &format!("SELECT {ACCOUNT_COLUMNS} FROM admin_account LIMIT 1"),
                [],
                admin_account,
            )?)
        })
    }

    fn admin_prelogin_create(
        &mut self,
        token_digest: &[u8; 32],
        ttl_s: f64,
    ) -> Result<(), StoreError> {
        self.write(|transaction| {
            let now = clock(transaction)?;
            transaction.execute("DELETE FROM admin_prelogin WHERE expires_at <= ?1", [now])?;
            transaction.execute(
                "INSERT INTO admin_prelogin (token_digest, expires_at) VALUES (?1, ?2)
                 ON CONFLICT (token_digest) DO UPDATE SET expires_at = excluded.expires_at",
                params![token_digest.as_slice(), now + ttl_s],
            )?;
            Ok(())
        })
    }

    fn admin_prelogin_consume(&mut self, token_digest: &[u8; 32]) -> Result<bool, StoreError> {
        self.write(|transaction| {
            let now = clock(transaction)?;
            let deleted = transaction.execute(
                "DELETE FROM admin_prelogin WHERE token_digest = ?1 AND expires_at > ?2",
                params![token_digest.as_slice(), now],
            )?;
            Ok(deleted > 0)
        })
    }

    fn admin_product_create(
        &mut self,
        actor_id: &str,
        request_id: &str,
        name: &str,
        product_id: &str,
        public_key_pem: &str,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        self.write(|transaction| {
            let now = clock(transaction)?;
            // The receipt is the single idempotency fact for the actor/request pair.
            let existing = transaction
                .query_row(
                    "SELECT result_code, product_auth_version, product_key_version,
                            product_revision, action, product_id, name
                     FROM admin_request WHERE actor_id = ?1 AND request_id = ?2",
                    params![actor_id, request_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, String>(4)?,
                            row.get::<_, String>(5)?,
                            row.get::<_, String>(6)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((
                result_code,
                auth,
                key,
                revision,
                action,
                existing_product,
                existing_name,
            )) = existing
            {
                // The committed product id belongs to the first attempt; the
                // intent fingerprint for create is the action plus the name.
                return Ok(if action == "create" && existing_name == name {
                    AdminProductOutcome::Replayed(AdminReceipt {
                        request_id: request_id.to_owned(),
                        action,
                        product_id: existing_product,
                        name: existing_name,
                        request_digest: None,
                        result_code,
                        product_auth_version: auth,
                        product_key_version: key,
                        product_revision: revision,
                    })
                } else {
                    AdminProductOutcome::Conflict
                });
            }
            let product = transaction
                .query_row(
                    "INSERT INTO products (id, name, public_key_pem, created_at)
                     VALUES (?1, ?2, ?3, strftime('%Y-%m-%dT%H:%M:%f', 'now') || '+00:00')
                     ON CONFLICT (id) DO NOTHING
                     RETURNING id, name, public_key_pem, status = 'enabled', product_auth_version,
                               product_key_version, product_revision",
                    params![product_id, name, public_key_pem],
                    product_record,
                )
                .optional()?
                .ok_or(StoreError::RequestConflict)?;
            transaction.execute(
                "INSERT INTO admin_request
                    (actor_id, request_id, action, product_id, name, result_code,
                     product_auth_version, product_key_version, product_revision, occurred_at)
                 VALUES (?1, ?2, 'create', ?3, ?4, 'OK', ?5, ?6, ?7, ?8)",
                params![
                    actor_id,
                    request_id,
                    product_id,
                    name,
                    product.product_auth_version,
                    product.product_key_version,
                    product.product_revision,
                    now
                ],
            )?;
            // An audit failure must roll the product and receipt back (AM-05).
            transaction
                .execute(
                    "INSERT INTO admin_audit
                        (event_id, actor_id, action, target_product_id, request_id,
                         expected_auth_version, expected_key_version,
                         actual_auth_version, actual_key_version, occurred_at, result_code)
                     VALUES (?1, ?2, 'create', ?3, ?4, NULL, NULL, ?5, ?6, ?7, 'OK')",
                    params![
                        event_id,
                        actor_id,
                        product_id,
                        request_id,
                        product.product_auth_version.to_string(),
                        product.product_key_version.to_string(),
                        now
                    ],
                )
                .map_err(audit_failure)?;
            Ok(AdminProductOutcome::Created(AdminProductFacts {
                receipt: AdminReceipt {
                    request_id: request_id.to_owned(),
                    action: "create".into(),
                    product_id: product.id.clone(),
                    name: name.to_owned(),
                    request_digest: None,
                    result_code: "OK".into(),
                    product_auth_version: Some(product.product_auth_version),
                    product_key_version: Some(product.product_key_version),
                    product_revision: Some(product.product_revision),
                },
                product,
            }))
        })
    }

    fn admin_product_set_status(
        &mut self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        enabled: bool,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        self.admin_cas_mutation(actor_id, request_id, product_id, expected, event_id, "set-status", Some(enabled),
            &|transaction, now| {
                transaction.execute(
                    "UPDATE products SET status = ?1, product_revision = product_revision + 1 WHERE id = ?2",
                    params![if enabled { "enabled" } else { "disabled" }, product_id],
                )?;
                Ok(("set-status", now))
            })
    }

    fn admin_product_recover_key(
        &mut self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        public_key_pem: &str,
        event_id: &str,
    ) -> Result<AdminProductOutcome, StoreError> {
        if !single_public_key_pem(public_key_pem) {
            return Err(StoreError::InvalidIdentity);
        }
        self.admin_cas_mutation(actor_id, request_id, product_id, expected, event_id, "recover-key", None,
            &|transaction, now| {
                transaction.execute(
                    "UPDATE products SET public_key_pem = ?1, product_key_version = product_key_version + 1,
                     product_auth_version = product_auth_version + 1,
                     product_revision = product_revision + 1, rotated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now') || '+00:00' WHERE id = ?2",
                    params![public_key_pem, product_id],
                )?;
                Ok(("recover-key", now))
            })
    }

    /// One AM-04 CAS mutation: receipt idempotency, version verification,
    /// caller update, receipt and audit in a single transaction.
    fn admin_cas_mutation(
        &mut self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        event_id: &str,
        action: &'static str,
        enabled: Option<bool>,
        update: &dyn Fn(&rusqlite::Transaction<'_>, f64) -> Result<(&'static str, f64), StoreError>,
    ) -> Result<AdminProductOutcome, StoreError> {
        let digest = crate::store::admin::mutation_digest(action, product_id, expected, enabled);
        self.write(|transaction| {
            let existing = transaction
                .query_row(
                    "SELECT result_code, product_auth_version, product_key_version,
                            product_revision, action, product_id, name, request_digest
                     FROM admin_request WHERE actor_id = ?1 AND request_id = ?2",
                    params![actor_id, request_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, String>(4)?,
                            row.get::<_, String>(5)?,
                            row.get::<_, String>(6)?,
                            row.get::<_, Option<String>>(7)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((result_code, auth, key, revision, existing_action, existing_product, existing_name, existing_digest)) = existing {
                return Ok(if existing_digest.as_deref() == Some(digest.as_str()) {
                    AdminProductOutcome::Replayed(AdminReceipt {
                        request_id: request_id.to_owned(),
                        action: existing_action,
                        product_id: existing_product,
                        name: existing_name,
                        request_digest: existing_digest,
                        result_code,
                        product_auth_version: auth,
                        product_key_version: key,
                        product_revision: revision,
                    })
                } else {
                    AdminProductOutcome::Conflict
                });
            }
            let now = clock(transaction)?;
            let versions = transaction
                .query_row(
                    "SELECT product_auth_version, product_key_version, product_revision, name
                     FROM products WHERE id = ?1",
                    params![product_id],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, String>(3)?,
                        ))
                    },
                )
                .optional()?;
            let Some((auth, key, revision, name)) = versions else {
                return Ok(AdminProductOutcome::ProductNotFound);
            };
            if (auth, key, revision) != (expected.auth_version, expected.key_version, expected.revision) {
                return Ok(AdminProductOutcome::Conflict);
            }
            update(transaction, now)?;
            let name = name.clone();
            let (auth, key, revision): (i64, i64, i64) = transaction.query_row(
                "SELECT product_auth_version, product_key_version, product_revision FROM products WHERE id = ?1",
                params![product_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            transaction.execute(
                "INSERT INTO admin_request (actor_id, request_id, action, product_id, name,
                 result_code, product_auth_version, product_key_version, product_revision, occurred_at, request_digest)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'OK', ?6, ?7, ?8, ?9, ?10)",
                params![actor_id, request_id, action, product_id, name, auth, key, revision, now, digest],
            )?;
            transaction.execute(
                "INSERT INTO admin_audit (event_id, actor_id, action, target_product_id, request_id,
                 expected_auth_version, expected_key_version, actual_auth_version, actual_key_version,
                 occurred_at, result_code)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'OK')",
                params![event_id, actor_id, action, product_id, request_id,
                        expected.auth_version.to_string(), expected.key_version.to_string(),
                        auth.to_string(), key.to_string(), now],
            )
            .map_err(audit_failure)?;
            Ok(AdminProductOutcome::Created(AdminProductFacts {
                receipt: AdminReceipt {
                    request_id: request_id.to_owned(),
                    action: action.to_owned(),
                    product_id: product_id.to_owned(),
                    name: name.clone(),
                    request_digest: Some(digest.clone()),
                    result_code: "OK".to_owned(),
                    product_auth_version: Some(auth),
                    product_key_version: Some(key),
                    product_revision: Some(revision),
                },
                product: crate::store::ProductRecord {
                    id: product_id.to_owned(),
                    name,
                    public_key_pem: String::new(),
                    status: crate::store::ProductStatus::Enabled,
                    product_auth_version: auth,
                    product_key_version: key,
                    product_revision: revision,
                },
            }))
        })
    }

    fn admin_receipt(
        &self,
        actor_id: &str,
        request_id: &str,
    ) -> Result<Option<AdminReceipt>, StoreError> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT action, product_id, name, result_code, product_auth_version,
                        product_key_version, product_revision, request_digest
                 FROM admin_request WHERE actor_id = ?1 AND request_id = ?2",
                params![actor_id, request_id],
                |row| {
                    Ok(AdminReceipt {
                        request_id: request_id.to_owned(),
                        action: row.get(0)?,
                        product_id: row.get(1)?,
                        name: row.get(2)?,
                        result_code: row.get(3)?,
                        product_auth_version: row.get(4)?,
                        product_key_version: row.get(5)?,
                        product_revision: row.get(6)?,
                        request_digest: row.get(7)?,
                    })
                },
            )
            .optional()?)
    }

    fn admin_products_page(
        &self,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<AdminProductRow>, StoreError> {
        let connection = self.connection()?;
        let sql = format!(
            "SELECT id, name, public_key_pem, status = 'enabled', product_auth_version,
                    product_key_version, product_revision, created_at, rotated_at
             FROM products {} ORDER BY id LIMIT ?",
            after_id.map_or(String::new(), |_| "WHERE id > ?".into()),
        );
        let mut statement = connection.prepare(&sql)?;
        let mut rows = match after_id {
            Some(cursor) => statement.query(params![cursor, limit])?,
            None => statement.query(params![limit])?,
        };
        let mut page = Vec::new();
        while let Some(row) = rows.next()? {
            page.push(AdminProductRow {
                product: product_record(row)?,
                created_at: row.get(7)?,
                rotated_at: row.get(8)?,
            });
        }
        Ok(page)
    }

    fn admin_audit_page(
        &self,
        after_event_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<AdminAuditEvent>, StoreError> {
        let connection = self.connection()?;
        let sql = format!(
            "SELECT event_id, actor_id, action, target_product_id, request_id,
                    expected_auth_version, expected_key_version,
                    actual_auth_version, actual_key_version, occurred_at, result_code
             FROM admin_audit {} ORDER BY event_id LIMIT ?",
            after_event_id.map_or(String::new(), |_| "WHERE event_id > ?".into()),
        );
        let mut statement = connection.prepare(&sql)?;
        let mut rows = match after_event_id {
            Some(cursor) => statement.query(params![cursor, limit])?,
            None => statement.query(params![limit])?,
        };
        let mut page = Vec::new();
        while let Some(row) = rows.next()? {
            page.push(AdminAuditEvent {
                event_id: row.get(0)?,
                actor_id: row.get(1)?,
                action: row.get(2)?,
                target_product_id: row.get(3)?,
                request_id: row.get(4)?,
                expected_auth_version: row.get(5)?,
                expected_key_version: row.get(6)?,
                actual_auth_version: row.get(7)?,
                actual_key_version: row.get(8)?,
                occurred_at: row.get(9)?,
                result_code: row.get(10)?,
            });
        }
        Ok(page)
    }
}

/// Constraint violations on the audit branch classify as AM-05's separate
/// audit-unavailable category, not as a generic store failure.
fn audit_failure(error: rusqlite::Error) -> StoreError {
    match &error {
        rusqlite::Error::SqliteFailure(_, detail)
            if detail.as_ref().is_some_and(|detail| {
                detail.contains("admin_audit") || detail.contains("UNIQUE")
            }) =>
        {
            StoreError::AuditUnavailable
        }
        _ => StoreError::Backend(error.into()),
    }
}
