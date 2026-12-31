//! Administrator accounts, restricted sessions, non-secret receipts and the
//! audit trail (AM-01, AM-02, AM-05). Password verifiers cross this port as
//! opaque scrypt PHC strings only; no plaintext password or private key is
//! ever accepted or returned here.

use std::future::Future;

use super::{ProductRecord, StoreError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminPasswordState {
    Initial,
    Formal,
}

impl AdminPasswordState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Formal => "formal",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "initial" => Some(Self::Initial),
            "formal" => Some(Self::Formal),
            _ => None,
        }
    }
}

/// The single administrator account. At most one row exists per database.
pub struct AdminAccount {
    pub id: String,
    pub username: String,
    pub password_hash: Option<String>,
    pub password_state: AdminPasswordState,
    pub auth_version: i64,
}

/// The stored view of one administrator session: digests and deadlines only.
pub struct AdminSessionView {
    pub csrf_digest: [u8; 32],
    pub password_state: AdminPasswordState,
    pub auth_version: i64,
    pub absolute_expires_at: f64,
}

pub enum AdminLoginGate {
    Allowed(AdminAccount),
    Limited,
}

/// The non-secret result of one stable product mutation. `name` carries the
/// committed intent for the replay/conflict comparison and never leaves the
/// service as part of the receipt payload.
pub struct AdminReceipt {
    pub request_id: String,
    pub action: String,
    pub product_id: String,
    pub name: String,
    pub request_digest: Option<String>,
    pub result_code: String,
    pub product_auth_version: Option<i64>,
    pub product_key_version: Option<i64>,
    pub product_revision: Option<i64>,
}

/// The explicit versions an admin mutation must name (AM-04). A mismatch is a
/// conflict, never a silent overwrite.
#[derive(Clone, Copy)]
pub struct AdminProductTarget {
    pub auth_version: i64,
    pub key_version: i64,
    pub revision: i64,
}

/// AM-03. The server-generated public key is not part of the user's recovery intent.
///
/// This is the one definition of the replay digest's format. The engine-server
/// reuses it for its receipt pre-check (a replay answered before any RSA is
/// generated), so it must stay `pub` and the layout must only ever change here.
pub fn mutation_digest(
    action: &str,
    product_id: &str,
    expected: AdminProductTarget,
    enabled: Option<bool>,
) -> String {
    use sha2::{Digest, Sha256};
    let intent = serde_json::json!([
        action,
        product_id,
        expected.auth_version,
        expected.key_version,
        expected.revision,
        enabled,
    ]);
    format!("{:x}", Sha256::digest(intent.to_string().as_bytes()))
}

pub struct AdminProductFacts {
    pub product: ProductRecord,
    pub receipt: AdminReceipt,
}

pub enum AdminProductOutcome {
    Created(AdminProductFacts),
    /// The same actor/request pair already committed the identical intent.
    Replayed(AdminReceipt),
    /// The same actor/request pair committed a different intent.
    Conflict,
    ProductNotFound,
}

/// One audit line with the closed non-secret field set (AM-05).
pub struct AdminAuditEvent {
    pub event_id: String,
    pub actor_id: String,
    pub action: String,
    pub target_product_id: Option<String>,
    pub request_id: Option<String>,
    pub expected_auth_version: Option<String>,
    pub expected_key_version: Option<String>,
    pub actual_auth_version: Option<String>,
    pub actual_key_version: Option<String>,
    pub occurred_at: f64,
    pub result_code: String,
}

/// One products page entry: the signing facts plus the presentation columns.
pub struct AdminProductRow {
    pub product: ProductRecord,
    pub created_at: String,
    pub rotated_at: Option<String>,
}

pub trait AdminStore: Send + Sync {
    fn admin_account(
        &self,
    ) -> impl Future<Output = Result<Option<AdminAccount>, StoreError>> + Send;

    /// Create the only account row. A racing caller reads the winner instead.
    fn admin_account_initialize(
        &self,
        id: &str,
        username: &str,
        verifier: &str,
    ) -> impl Future<Output = Result<AdminAccount, StoreError>> + Send;

    /// The controlled reset (AM-01): only an account whose hash is explicitly
    /// NULL/empty or still in the pending-initial state accepts a new initial
    /// verifier. Bumps the auth version and revokes every session. A newer
    /// account or a formal account with a verifier is returned unchanged.
    fn admin_account_reset_initial(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> impl Future<Output = Result<AdminAccount, StoreError>> + Send;

    /// Consume one attempt from the single shared login window (AM-02).
    fn admin_login_begin(
        &self,
        window_s: f64,
        attempts_max: i64,
    ) -> impl Future<Output = Result<AdminLoginGate, StoreError>> + Send;

    /// Create the session only if the verified account's auth version is still
    /// current. Reset the login window and return the expiry from the storage
    /// clock. A stale verification returns `StoreError::Forbidden`.
    fn admin_session_create(
        &self,
        cookie_digest: &[u8; 32],
        csrf_digest: &[u8; 32],
        expected_auth_version: i64,
        idle_s: f64,
        absolute_s: f64,
    ) -> impl Future<Output = Result<f64, StoreError>> + Send;

    /// Validate a presented cookie against the storage clock; sliding activity
    /// refreshes only the idle deadline, never the absolute one (AM-02). An
    /// explicit recovery may also install the reproducible CSRF digest atomically.
    fn admin_session_touch(
        &self,
        cookie_digest: &[u8; 32],
        idle_s: f64,
        restored_csrf_digest: Option<[u8; 32]>,
    ) -> impl Future<Output = Result<Option<AdminSessionView>, StoreError>> + Send;

    fn admin_session_revoke(
        &self,
        cookie_digest: &[u8; 32],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Promote the pending account to a formal verifier (AM-01). Rotates the
    /// auth version and revokes every session in the same transaction.
    /// `StoreError::Forbidden` when the formal password already exists or the
    /// setup session's auth version is stale.
    fn admin_password_setup(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> impl Future<Output = Result<AdminAccount, StoreError>> + Send;

    /// AM-01: rotate an existing formal verifier. Same transaction semantics
    /// as setup: bump auth_version and revoke every session.
    fn admin_password_change(
        &self,
        verifier: &str,
        expected_auth_version: i64,
    ) -> impl Future<Output = Result<AdminAccount, StoreError>> + Send;

    /// Record one pre-login CSRF token with its single-use lifetime.
    fn admin_prelogin_create(
        &self,
        token_digest: &[u8; 32],
        ttl_s: f64,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Consume a pre-login token; `false` when unknown or expired.
    fn admin_prelogin_consume(
        &self,
        token_digest: &[u8; 32],
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Create one product together with its receipt and audit event in one
    /// transaction (AM-03/AM-05). A receipt or audit failure rolls the product
    /// back. `StoreError::AuditUnavailable` classifies the audit branch.
    fn admin_product_create(
        &self,
        actor_id: &str,
        request_id: &str,
        name: &str,
        product_id: &str,
        public_key_pem: &str,
        event_id: &str,
    ) -> impl Future<Output = Result<AdminProductOutcome, StoreError>> + Send;

    fn admin_receipt(
        &self,
        actor_id: &str,
        request_id: &str,
    ) -> impl Future<Output = Result<Option<AdminReceipt>, StoreError>> + Send;

    /// AM-04: change one product's enabled flag under an explicit revision CAS,
    /// together with its receipt and audit event in the same transaction.
    /// Recovery does not implicitly enable a disabled product.
    fn admin_product_set_status(
        &self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        enabled: bool,
        event_id: &str,
    ) -> impl Future<Output = Result<AdminProductOutcome, StoreError>> + Send;

    /// AM-04/AM-03: rotate one product's signing key under an explicit revision
    /// CAS and deliver the new private key only on the first successful response.
    fn admin_product_recover_key(
        &self,
        actor_id: &str,
        request_id: &str,
        product_id: &str,
        expected: AdminProductTarget,
        public_key_pem: &str,
        event_id: &str,
    ) -> impl Future<Output = Result<AdminProductOutcome, StoreError>> + Send;

    /// One stable page ordered by product id; `after_id` is the previous
    /// page's last id.
    fn admin_products_page(
        &self,
        after_id: Option<&str>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<AdminProductRow>, StoreError>> + Send;

    /// One stable page ordered by event id; `after_event_id` is the previous
    /// page's last id.
    fn admin_audit_page(
        &self,
        after_event_id: Option<&str>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<AdminAuditEvent>, StoreError>> + Send;
}
