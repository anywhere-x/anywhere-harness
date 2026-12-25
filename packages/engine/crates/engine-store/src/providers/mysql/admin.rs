//! Shared administrator facts in the deployment schema (AM-01/02/03/05).

use std::{future::Future, pin::Pin};

use sqlx_core::{
    executor::Executor, query::query, query_as::query_as, query_scalar::query_scalar,
    raw_sql::raw_sql, row::Row,
};
use sqlx_mysql::{MySql, MySqlConnection, MySqlRow};

use super::database::{MysqlProvider, WriteStage, backend, db_now};
use crate::store::{
    AdminAccount, AdminAuditEvent, AdminLoginGate, AdminPasswordState, AdminProductFacts, AdminProductTarget,
    AdminProductOutcome, AdminProductRow, AdminReceipt, AdminSessionView, AdminStore,
    ProductRecord, ProductStatus, StoreError, product::single_public_key_pem, valid_identifier,
};

// SQLx decodes MySQL's binary-collated strings as bytes. Project those fields
// as text; predicates and pagination still use the stored binary collation.
const ACCOUNT: &str = "SELECT id COLLATE utf8mb4_0900_ai_ci AS id,
    username COLLATE utf8mb4_0900_ai_ci AS username,
    password_hash COLLATE utf8mb4_0900_ai_ci AS password_hash,
    password_state COLLATE utf8mb4_0900_ai_ci AS password_state,
    auth_version, login_window_started_at, login_attempts FROM admin_account WHERE username = 'admin'";
const RECEIPT: &str = "SELECT request_id COLLATE utf8mb4_0900_ai_ci AS request_id,
    action COLLATE utf8mb4_0900_ai_ci AS action, product_id COLLATE utf8mb4_0900_ai_ci AS product_id,
    name COLLATE utf8mb4_0900_ai_ci AS name, result_code COLLATE utf8mb4_0900_ai_ci AS result_code,
    product_auth_version, product_key_version, product_revision, request_digest COLLATE utf8mb4_0900_ai_ci AS request_digest FROM admin_request
    WHERE actor_id = ? AND request_id = ?";
const PRODUCT_FIELDS: &str = "id COLLATE utf8mb4_0900_ai_ci AS id,
    name COLLATE utf8mb4_0900_ai_ci AS name, public_key_pem, status = 'enabled' AS enabled,
    product_auth_version, product_key_version, product_revision,
    created_at COLLATE utf8mb4_0900_ai_ci AS created_at, rotated_at COLLATE utf8mb4_0900_ai_ci AS rotated_at";
const AUDIT_FIELDS: &str = "event_id, actor_id, action, target_product_id, request_id,
    expected_auth_version, expected_key_version, actual_auth_version, actual_key_version,
    occurred_at, result_code";
const AUDIT_READ_FIELDS: &str = "event_id COLLATE utf8mb4_0900_ai_ci AS event_id,
    actor_id COLLATE utf8mb4_0900_ai_ci AS actor_id, action COLLATE utf8mb4_0900_ai_ci AS action,
    target_product_id COLLATE utf8mb4_0900_ai_ci AS target_product_id,
    request_id COLLATE utf8mb4_0900_ai_ci AS request_id,
    expected_auth_version COLLATE utf8mb4_0900_ai_ci AS expected_auth_version,
    expected_key_version COLLATE utf8mb4_0900_ai_ci AS expected_key_version,
    actual_auth_version COLLATE utf8mb4_0900_ai_ci AS actual_auth_version,
    actual_key_version COLLATE utf8mb4_0900_ai_ci AS actual_key_version,
    occurred_at, result_code COLLATE utf8mb4_0900_ai_ci AS result_code";

/// The concrete column update one admin CAS mutation applies.
enum AdminCasUpdate {
    Status { enabled: bool },
    PublicKey { public_key_pem: String },
}

impl AdminStore for MysqlProvider {
    async fn admin_account(&self) -> Result<Option<AdminAccount>, StoreError> {
        self.admin_read(|conn| {
            Box::pin(async move {
                query(ACCOUNT)
                    .fetch_optional(conn)
                    .await
                    .map_err(backend)?
                    .as_ref()
                    .map(account)
                    .transpose()
            })
        })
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
        let (id, verifier) = (id.to_owned(), verifier.to_owned());
        self.admin_write(|conn| {
            Box::pin(async move {
                query(
                    "INSERT INTO admin_account (id, username, password_hash, password_state)
                   VALUES (?, 'admin', ?, 'initial') ON DUPLICATE KEY UPDATE id = admin_account.id",
                )
                .bind(id)
                .bind(verifier)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                account(&locked_account(conn).await?)
            })
        })
        .await
    }

    async fn admin_account_reset_initial(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        self.change_admin_password(verifier, expected_auth_version, AdminPasswordState::Initial)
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
        self.admin_write(|conn| {
            Box::pin(async move {
                let row = locked_account(conn).await?;
                let now = clock(conn).await?;
                let started: Option<f64> = col(&row, "login_window_started_at")?;
                let attempts: i64 = col(&row, "login_attempts")?;
                let (started, attempts) = match started {
                    Some(at) if now < at + window_s => (at, attempts.saturating_add(1)),
                    _ => (now, 1),
                };
                query(
                    "UPDATE admin_account SET login_window_started_at = ?, login_attempts = ?
                   WHERE username = 'admin'",
                )
                .bind(started)
                .bind(attempts)
                .execute(conn)
                .await
                .map_err(backend)?;
                if attempts > attempts_max {
                    Ok(AdminLoginGate::Limited)
                } else {
                    Ok(AdminLoginGate::Allowed(account(&row)?))
                }
            })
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
        let (cookie_digest, csrf_digest) = (*cookie_digest, *csrf_digest);
        self.admin_write(|conn| {
            Box::pin(async move {
                let current = account(&locked_account(conn).await?)?;
                if current.auth_version != expected_auth_version {
                    return Err(StoreError::Forbidden);
                }
                let now = clock(conn).await?;
                query("DELETE FROM admin_session WHERE absolute_expires_at <= ?")
                    .bind(now)
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?;
                query(
                    "INSERT INTO admin_session (cookie_digest, csrf_digest, password_state,
                   issued_at, idle_expires_at, absolute_expires_at) VALUES (?, ?, ?, ?, ?, ?)",
                )
                .bind(cookie_digest.as_slice())
                .bind(csrf_digest.as_slice())
                .bind(current.password_state.as_str())
                .bind(now)
                .bind(now + idle_s)
                .bind(now + absolute_s)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                query(
                    "UPDATE admin_account SET login_window_started_at = NULL, login_attempts = 0
                   WHERE username = 'admin'",
                )
                .execute(conn)
                .await
                .map_err(backend)?;
                Ok(now + absolute_s)
            })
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
        let cookie_digest = *cookie_digest;
        self.admin_write(|conn| {
            Box::pin(async move {
                // Password changes and session access always lock the account first.
                let auth_version = col(&locked_account(conn).await?, "auth_version")?;
                let row: Option<(Vec<u8>, String, f64, f64)> = query_as(
                    "SELECT csrf_digest, password_state COLLATE utf8mb4_0900_ai_ci,
                        idle_expires_at, absolute_expires_at
                 FROM admin_session WHERE cookie_digest = ? FOR UPDATE",
                )
                .bind(cookie_digest.as_slice())
                .fetch_optional(&mut *conn)
                .await
                .map_err(backend)?;
                let Some((csrf, state, idle, absolute)) = row else {
                    return Ok(None);
                };
                let now = clock(conn).await?;
                if absolute <= now || idle < now {
                    revoke(conn, &cookie_digest).await?;
                    return Ok(None);
                }
                query("UPDATE admin_session SET idle_expires_at = ?, csrf_digest = COALESCE(?, csrf_digest) WHERE cookie_digest = ?")
                    .bind(now + idle_s)
                    .bind(restored_csrf_digest.as_ref().map(|d| d.as_slice()))
                    .bind(cookie_digest.as_slice())
                    .execute(conn)
                    .await
                    .map_err(backend)?;
                Ok(Some(AdminSessionView {
                    csrf_digest: restored_csrf_digest.map_or_else(|| csrf.try_into(), Ok)
                        .map_err(|_| StoreError::InconsistentState)?,
                    password_state: state_of(&state)?,
                    auth_version,
                    absolute_expires_at: absolute,
                }))
            })
        })
        .await
    }

    async fn admin_session_revoke(&self, cookie_digest: &[u8; 32]) -> Result<(), StoreError> {
        let cookie_digest = *cookie_digest;
        self.admin_write(|conn| Box::pin(async move { revoke(conn, &cookie_digest).await }))
            .await
    }

    async fn admin_password_setup(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> Result<AdminAccount, StoreError> {
        self.change_admin_password(verifier, expected_auth_version, AdminPasswordState::Formal)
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
        let verifier = verifier.to_owned();
        self.admin_write(|conn| {
            Box::pin(async move {
                // AM-01: a formal rotation keeps the formal state and only
                // bumps the auth version, revoking every session.
                let current = account(&locked_account(conn).await?)?;
                if current.password_state != AdminPasswordState::Formal
                    || current.auth_version != expected_auth_version
                {
                    return Err(StoreError::Forbidden);
                }
                query(
                    "UPDATE admin_account SET password_hash = ?, password_state = 'formal',
                   auth_version = auth_version + 1 WHERE username = 'admin'",
                )
                .bind(&verifier)
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                query("DELETE FROM admin_session")
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?;
                account(&query(ACCOUNT).fetch_one(&mut *conn).await.map_err(backend)?)
            })
        })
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
        let token_digest = *token_digest;
        self.admin_write(|conn| {
            Box::pin(async move {
                // Serialize expiry sweeps so InnoDB range locks do not deadlock
                // two nodes inserting tokens into the same empty range.
                locked_account(conn).await?;
                let now = clock(conn).await?;
                query("DELETE FROM admin_prelogin WHERE expires_at <= ?")
                    .bind(now)
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?;
                query(
                    "INSERT INTO admin_prelogin (token_digest, expires_at) VALUES (?, ?)
                   AS new_token ON DUPLICATE KEY UPDATE expires_at = new_token.expires_at",
                )
                .bind(token_digest.as_slice())
                .bind(now + ttl_s)
                .execute(conn)
                .await
                .map_err(backend)?;
                Ok(())
            })
        })
        .await
    }

    async fn admin_prelogin_consume(&self, token_digest: &[u8; 32]) -> Result<bool, StoreError> {
        let token_digest = *token_digest;
        self.admin_write(|conn| {
            Box::pin(async move {
                let now = clock(conn).await?;
                Ok(
                    query("DELETE FROM admin_prelogin WHERE token_digest = ? AND expires_at > ?")
                        .bind(token_digest.as_slice())
                        .bind(now)
                        .execute(conn)
                        .await
                        .map_err(backend)?
                        .rows_affected()
                        > 0,
                )
            })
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
        if ![actor_id, request_id, product_id, event_id]
            .into_iter()
            .all(valid_identifier)
            || name.trim().is_empty()
            || !single_public_key_pem(public_key_pem)
        {
            return Err(StoreError::InvalidIdentity);
        }
        let (actor_id, request_id, name, product_id, public_key_pem, event_id) = (
            actor_id.to_owned(),
            request_id.to_owned(),
            name.to_owned(),
            product_id.to_owned(),
            public_key_pem.to_owned(),
            event_id.to_owned(),
        );
        self.admin_write(|conn| Box::pin(async move {
            // The singleton row orders competing writes before reading their receipt.
            locked_account(conn).await?;
            if let Some(existing) = receipt(conn, &actor_id, &request_id).await? {
                return Ok(if existing.action == "create" && existing.name == name {
                    AdminProductOutcome::Replayed(existing)
                } else { AdminProductOutcome::Conflict });
            }
            let now = clock(conn).await?;
            query("INSERT INTO products (id, name, public_key_pem, created_at)
                   VALUES (?, ?, ?, DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00'))")
                .bind(&product_id).bind(&name).bind(&public_key_pem)
                .execute(&mut *conn).await.map_err(product_insert_error)?;
            let sql = format!("SELECT {PRODUCT_FIELDS} FROM products WHERE id = ?");
            let product = product_row(&query(&sql).bind(&product_id)
                .fetch_one(&mut *conn).await.map_err(backend)?)?.product;
            query("INSERT INTO admin_request (actor_id, request_id, action, product_id, name,
                   result_code, product_auth_version, product_key_version, product_revision, occurred_at)
                   VALUES (?, ?, 'create', ?, ?, 'OK', ?, ?, ?, ?)")
                .bind(&actor_id).bind(&request_id).bind(&product_id).bind(&name)
                .bind(product.product_auth_version).bind(product.product_key_version)
                .bind(product.product_revision).bind(now).execute(&mut *conn).await.map_err(backend)?;
            let sql = format!("INSERT INTO admin_audit ({AUDIT_FIELDS})
                               VALUES (?, ?, 'create', ?, ?, NULL, NULL, ?, ?, ?, 'OK')");
            query(&sql).bind(&event_id).bind(&actor_id).bind(&product_id).bind(&request_id)
                .bind(product.product_auth_version.to_string()).bind(product.product_key_version.to_string())
                .bind(now).execute(conn).await.map_err(audit_error)?;
            Ok(AdminProductOutcome::Created(AdminProductFacts {
                receipt: AdminReceipt {
                    request_id: request_id.into(), action: "create".into(), product_id: product_id.into(),
                    name: name.into(), request_digest: None,
                    result_code: "OK".into(),
                    product_auth_version: Some(product.product_auth_version),
                    product_key_version: Some(product.product_key_version),
                    product_revision: Some(product.product_revision),
                },
                product,
            }))
        })).await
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
        self.admin_cas_mutation(actor_id, request_id, product_id, expected, event_id, "set-status",
            AdminCasUpdate::Status { enabled }).await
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
        self.admin_cas_mutation(actor_id, request_id, product_id, expected, event_id, "recover-key",
            AdminCasUpdate::PublicKey { public_key_pem: public_key_pem.to_owned() }).await
    }

    async fn admin_receipt(
        &self,
        actor_id: &str,
        request_id: &str,
    ) -> Result<Option<AdminReceipt>, StoreError> {
        if !valid_identifier(actor_id) || !valid_identifier(request_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let (actor_id, request_id) = (actor_id.to_owned(), request_id.to_owned());
        self.admin_read(|conn| Box::pin(async move { receipt(conn, &actor_id, &request_id).await }))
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
        let after_id = after_id.unwrap_or("").to_owned();
        self.admin_read(|conn| {
            Box::pin(async move {
                let sql = format!(
                    "SELECT {PRODUCT_FIELDS} FROM products
                               WHERE products.id > ? ORDER BY products.id LIMIT ?"
                );
                query(&sql)
                    .bind(after_id)
                    .bind(limit)
                    .fetch_all(conn)
                    .await
                    .map_err(backend)?
                    .iter()
                    .map(product_row)
                    .collect()
            })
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
        let after_event_id = after_event_id.unwrap_or("").to_owned();
        self.admin_read(|conn| {
            Box::pin(async move {
                let sql = format!(
                    "SELECT {AUDIT_READ_FIELDS} FROM admin_audit
                               WHERE admin_audit.event_id > ? ORDER BY admin_audit.event_id LIMIT ?"
                );
                query(&sql)
                    .bind(after_event_id)
                    .bind(limit)
                    .fetch_all(conn)
                    .await
                    .map_err(backend)?
                    .iter()
                    .map(audit_event)
                    .collect()
            })
        })
        .await
    }
}

// Checkout cleanup rolls back failed or cancelled operations.
impl MysqlProvider {
    /// One AM-04 CAS mutation: receipt idempotency, product lock, version
    /// verification, caller update, receipt and audit in a single transaction.
    async fn admin_cas_mutation(
        &self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        event_id: &str,
        action: &'static str,
        update: AdminCasUpdate,
    ) -> Result<AdminProductOutcome, StoreError> {
        if !valid_identifier(actor_id) || !valid_identifier(request_id) || !valid_identifier(product_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let enabled = match &update {
            AdminCasUpdate::Status { enabled } => Some(*enabled),
            AdminCasUpdate::PublicKey { .. } => None,
        };
        let digest = crate::store::admin::mutation_digest(action, product_id, expected, enabled);
        let (actor_id, request_id, product_id, event_id) =
            (actor_id.to_owned(), request_id.to_owned(), product_id.to_owned(), event_id.to_owned());
        self.admin_write(|conn| {
            Box::pin(async move {
                locked_account(conn).await?;
                if let Some(existing) = receipt(conn, &actor_id, &request_id).await? {
                    return Ok(if existing.request_digest.as_deref() == Some(digest.as_str()) {
                        AdminProductOutcome::Replayed(existing)
                    } else { AdminProductOutcome::Conflict });
                }
                let now = clock(conn).await?;
                if query("SELECT 1 FROM products WHERE id = ? FOR UPDATE").bind(&product_id)
                    .fetch_optional(&mut *conn).await.map_err(backend)?.is_none() {
                    return Ok(AdminProductOutcome::ProductNotFound);
                }
                let sql = format!("SELECT {PRODUCT_FIELDS} FROM products WHERE id = ?");
                let product = product_row(&query(&sql).bind(&product_id)
                    .fetch_one(&mut *conn).await.map_err(backend)?)?.product;
                if product.product_auth_version != expected.auth_version
                    || product.product_key_version != expected.key_version
                    || product.product_revision != expected.revision {
                    return Ok(AdminProductOutcome::Conflict);
                }
                match &update {
                    AdminCasUpdate::Status { enabled } => {
                        query("UPDATE products SET status = ?, product_revision = product_revision + 1 WHERE id = ?")
                            .bind(if *enabled { "enabled" } else { "disabled" }).bind(&product_id)
                            .execute(&mut *conn).await.map_err(backend)?;
                    }
                    AdminCasUpdate::PublicKey { public_key_pem } => {
                        query("UPDATE products SET public_key_pem = ?, product_key_version = product_key_version + 1,
                               product_auth_version = product_auth_version + 1,
                               product_revision = product_revision + 1, rotated_at = DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%f+00:00') WHERE id = ?")
                            .bind(public_key_pem).bind(&product_id)
                            .execute(&mut *conn).await.map_err(backend)?;
                    }
                }
                let sql = format!("SELECT {PRODUCT_FIELDS} FROM products WHERE id = ?");
                let product = product_row(&query(&sql).bind(&product_id)
                    .fetch_one(&mut *conn).await.map_err(backend)?)?.product;
                let name = product.name.clone();
                query("INSERT INTO admin_request (actor_id, request_id, action, product_id, name,
                       result_code, product_auth_version, product_key_version, product_revision, occurred_at, request_digest)
                       VALUES (?, ?, ?, ?, ?, 'OK', ?, ?, ?, ?, ?)")
                    .bind(&actor_id).bind(&request_id).bind(action).bind(&product_id).bind(&name)
                    .bind(product.product_auth_version).bind(product.product_key_version)
                    .bind(product.product_revision).bind(now).bind(&digest)
                    .execute(&mut *conn).await.map_err(backend)?;
                let sql = format!("INSERT INTO admin_audit ({AUDIT_FIELDS})
                                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OK')");
                query(&sql).bind(&event_id).bind(&actor_id).bind(action).bind(&product_id)
                    .bind(&request_id)
                    .bind(expected.auth_version.to_string()).bind(expected.key_version.to_string())
                    .bind(product.product_auth_version.to_string()).bind(product.product_key_version.to_string())
                    .bind(now).execute(&mut *conn).await.map_err(audit_error)?;
                Ok(AdminProductOutcome::Created(AdminProductFacts {
                    receipt: AdminReceipt {
                        request_id: request_id.clone(), action: action.to_owned(), product_id: product_id.clone(),
                        name, request_digest: Some(digest), result_code: "OK".into(),
                        product_auth_version: Some(product.product_auth_version),
                        product_key_version: Some(product.product_key_version),
                        product_revision: Some(product.product_revision),
                    },
                    product,
                }))
            })
        }).await
    }

    async fn admin_read<T: Send>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut MySqlConnection) -> AdminOperation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        self.bounded(async {
            let mut conn = self.checkout().await?;
            let value = operation(&mut conn).await?;
            conn.finish_autocommit_read().await?;
            Ok(value)
        })
        .await
    }

    async fn admin_write<T: Send>(
        &self,
        operation: impl for<'c> FnOnce(&'c mut MySqlConnection) -> AdminOperation<'c, T> + Send,
    ) -> Result<T, StoreError> {
        let mut stage = WriteStage::default();
        let result = self
            .bounded(async {
                let mut conn = self.checkout().await?;
                conn.execute(raw_sql("START TRANSACTION"))
                    .await
                    .map_err(backend)?;
                let value = operation(&mut conn).await?;
                stage.commit(conn, true).await?;
                Ok(value)
            })
            .await;
        stage.classify(result)
    }

    async fn change_admin_password(
        &self,
        verifier: &str,
        expected_auth_version: i64,
        state: AdminPasswordState,
    ) -> Result<AdminAccount, StoreError> {
        if verifier.is_empty() {
            return Err(StoreError::InvalidIdentity);
        }
        let verifier = verifier.to_owned();
        self.admin_write(|conn| {
            Box::pin(async move {
                let current = account(&locked_account(conn).await?)?;
                let pending = current.password_state == AdminPasswordState::Initial;
                let reset = state == AdminPasswordState::Initial;
                if current.auth_version != expected_auth_version
                    || !(pending
                        || reset && current.password_hash.as_deref().is_none_or(str::is_empty))
                {
                    return if reset {
                        Ok(current)
                    } else {
                        Err(StoreError::Forbidden)
                    };
                }
                query(
                    "UPDATE admin_account SET password_hash = ?, password_state = ?,
                   auth_version = auth_version + 1 WHERE username = 'admin'",
                )
                .bind(verifier)
                .bind(state.as_str())
                .execute(&mut *conn)
                .await
                .map_err(backend)?;
                query("DELETE FROM admin_session")
                    .execute(&mut *conn)
                    .await
                    .map_err(backend)?;
                account(&query(ACCOUNT).fetch_one(conn).await.map_err(backend)?)
            })
        })
        .await
    }
}

async fn locked_account(conn: &mut MySqlConnection) -> Result<MySqlRow, StoreError> {
    query(&format!("{ACCOUNT} FOR UPDATE"))
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .ok_or(StoreError::InconsistentState)
}

async fn clock(conn: &mut MySqlConnection) -> Result<f64, StoreError> {
    query_scalar(concat!("SELECT ", db_now!()))
        .fetch_one(conn)
        .await
        .map_err(backend)
}

async fn revoke(conn: &mut MySqlConnection, digest: &[u8; 32]) -> Result<(), StoreError> {
    query("DELETE FROM admin_session WHERE cookie_digest = ?")
        .bind(digest.as_slice())
        .execute(conn)
        .await
        .map_err(backend)?;
    Ok(())
}

async fn receipt(
    conn: &mut MySqlConnection,
    actor: &str,
    request: &str,
) -> Result<Option<AdminReceipt>, StoreError> {
    query(RECEIPT)
        .bind(actor)
        .bind(request)
        .fetch_optional(conn)
        .await
        .map_err(backend)?
        .as_ref()
        .map(|row| {
            Ok(AdminReceipt {
                request_id: col(row, "request_id")?,
                action: col(row, "action")?,
                product_id: col(row, "product_id")?,
                name: col(row, "name")?,
                result_code: col(row, "result_code")?,
                product_auth_version: col(row, "product_auth_version")?,
                product_key_version: col(row, "product_key_version")?,
                product_revision: col(row, "product_revision")?,
                request_digest: col(row, "request_digest")?,
            })
        })
        .transpose()
}

fn account(row: &MySqlRow) -> Result<AdminAccount, StoreError> {
    Ok(AdminAccount {
        id: col(row, "id")?,
        username: col(row, "username")?,
        password_hash: col(row, "password_hash")?,
        password_state: state_of(col::<&str>(row, "password_state")?)?,
        auth_version: col(row, "auth_version")?,
    })
}

fn state_of(state: &str) -> Result<AdminPasswordState, StoreError> {
    AdminPasswordState::parse(state).ok_or(StoreError::InconsistentState)
}

fn product_row(row: &MySqlRow) -> Result<AdminProductRow, StoreError> {
    Ok(AdminProductRow {
        product: ProductRecord {
            id: col(row, "id")?,
            name: col(row, "name")?,
            public_key_pem: col(row, "public_key_pem")?,
            status: if col(row, "enabled")? {
                ProductStatus::Enabled
            } else {
                ProductStatus::Disabled
            },
            product_auth_version: col(row, "product_auth_version")?,
            product_key_version: col(row, "product_key_version")?,
            product_revision: col(row, "product_revision")?,
        },
        created_at: col(row, "created_at")?,
        rotated_at: col(row, "rotated_at")?,
    })
}

fn audit_event(row: &MySqlRow) -> Result<AdminAuditEvent, StoreError> {
    Ok(AdminAuditEvent {
        event_id: col(row, "event_id")?,
        actor_id: col(row, "actor_id")?,
        action: col(row, "action")?,
        target_product_id: col(row, "target_product_id")?,
        request_id: col(row, "request_id")?,
        expected_auth_version: col(row, "expected_auth_version")?,
        expected_key_version: col(row, "expected_key_version")?,
        actual_auth_version: col(row, "actual_auth_version")?,
        actual_key_version: col(row, "actual_key_version")?,
        occurred_at: col(row, "occurred_at")?,
        result_code: col(row, "result_code")?,
    })
}

fn col<'r, T>(row: &'r MySqlRow, column: &str) -> Result<T, StoreError>
where
    T: sqlx_core::decode::Decode<'r, MySql> + sqlx_core::types::Type<MySql>,
{
    row.try_get(column).map_err(backend)
}

fn audit_error(error: sqlx_core::error::Error) -> StoreError {
    if error
        .as_database_error()
        .is_some_and(|error| error.kind() != sqlx_core::error::ErrorKind::Other)
    {
        StoreError::AuditUnavailable
    } else {
        backend(error)
    }
}

type AdminOperation<'c, T> = Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'c>>;

fn product_insert_error(error: sqlx_core::error::Error) -> StoreError {
    if error
        .as_database_error()
        .is_some_and(|error| error.is_unique_violation())
    {
        StoreError::RequestConflict
    } else {
        backend(error)
    }
}
