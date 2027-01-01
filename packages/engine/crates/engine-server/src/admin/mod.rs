//! The engine administration surface (AM-01/02/03/05 subset of
//! `semantic/specs/05-sdk/contracts/admin.schema.json`). The service owns the
//! unique administrator account, the opaque-cookie sessions, the one-time
//! product key delivery and the shared static whitelist. Deferred in this
//! batch: reauthenticate/change-password, status/recover-key CAS mutations
//! (AM-04).

mod password;
mod static_assets;

use std::{net::IpAddr, sync::Arc, time::Duration};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider, sqlite::SqliteProvider},
    store::{AdminAccount, AdminLoginGate, AdminPasswordState, AdminProductOutcome, AdminReceipt,
        AdminStore, StoreError},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header,
};
use rand::{RngCore, rngs::OsRng};
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs8::{DecodePublicKey, EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{sync::Semaphore, task::spawn_blocking, time::timeout};
use zeroize::Zeroizing;

use crate::{config::AdminSettings, identity::keys};

/// The machine policy (`x-operation-schemas` policy const in the admin
/// contract), declared once for the whole service (AM-01/AM-02).
pub(crate) mod policy {
    /// The contract declares scrypt N directly; the crate takes log2(N).
    pub(super) const SCRYPT_LOG_N: u8 = 15;
    pub(super) const SCRYPT_R: u32 = 8;
    pub(super) const SCRYPT_P: u32 = 1;
    pub(super) const SCRYPT_BYTES: usize = 32;
    pub(crate) const PASSWORD_MIN: usize = 12;
    pub(crate) const PASSWORD_MAX: usize = 1024;
    pub(crate) const SESSION_IDLE_S: f64 = 900.0;
    pub(crate) const SESSION_ABSOLUTE_S: f64 = 28800.0;
    pub(crate) const PRELOGIN_S: f64 = 300.0;
    pub(crate) const LOGIN_WINDOW_S: f64 = 60.0;
    pub(crate) const LOGIN_ATTEMPTS: i64 = 5;
    pub(crate) const PAGE_DEFAULT: i64 = 25;
    pub(crate) const PAGE_MAX: i64 = 100;
}

const BODY_LIMIT: usize = 32768;
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_PARALLEL_KEYS: usize = 2;
const COOKIE_PRODUCTION: &str = "__Host-anywhere_admin";
const COOKIE_DEVELOPMENT: &str = "anywhere_admin_dev";
const CSRF_HEADER: &str = "X-CSRF-Token";
const CSRF_RESTORE_HEADER: &str = "X-Anywhere-Admin-Session";
const PROTO_HEADER: &str = "X-Forwarded-Proto";

type ResponseBody = Full<Bytes>;

/// One named administration failure: a closed catalog code with its status.
pub(crate) struct AdminError {
    status: StatusCode,
    code: &'static str,
}

impl AdminError {
    fn new(status: StatusCode, code: &'static str) -> Self {
        Self { status, code }
    }
    fn from_store(error: &anywhere_engine_store::store::StoreError) -> Self {
        use anywhere_engine_store::store::StoreError;
        match error {
            StoreError::AuditUnavailable => {
                Self::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_AUDIT_UNAVAILABLE")
            }
            _ => Self::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"),
        }
    }
}

/// Parse request-gate settings before opening any Store. The initial password
/// is only required when bootstrap reads an account that still needs it.
pub(crate) struct AdminConfig {
    origin: String,
    allow_insecure_http: bool,
    trusted_proxies: Vec<(IpAddr, u8)>,
    initial_password: Option<Zeroizing<String>>,
}

impl AdminConfig {
    pub(crate) fn prepare(settings: AdminSettings) -> Result<Self, String> {
        let trusted_proxies = settings.trusted_proxy_cidrs.iter()
            .map(|cidr| parse_cidr(cidr)).collect::<Result<Vec<_>, _>>()?;
        let password = Zeroizing::new(settings.initial_password);
        let initial = password.trim();
        Ok(Self {
            origin: settings.origin,
            allow_insecure_http: settings.allow_insecure_http,
            trusted_proxies,
            initial_password: (!initial.is_empty()).then(|| Zeroizing::new(initial.to_owned())),
        })
    }

    fn required_initial(&self) -> Result<Zeroizing<String>, String> {
        self.initial_password.clone().ok_or_else(|| {
            "auth.admin.initial_password: an initial administrator password is required until a formal password exists".into()
        })
    }
}

pub(crate) struct AdminService<S: AdminStore> {
    store: S,
    config: AdminConfig,
    key_slots: Arc<Semaphore>,
}

impl<S: AdminStore> AdminService<S> {
    /// Read or create the unique administrator account before any recovery
    /// work starts (AM-01). Missing configuration is only acceptable once a
    /// formal password exists.
    pub(crate) async fn bootstrap(store: S, config: AdminConfig) -> Result<Self, String> {
        let account = match store.admin_account().await.map_err(bootstrap_store)? {
            Some(account) => account,
            None => {
                let verifier = password::hash(config.required_initial()?).await?;
                let mut identity = [0; 16];
                OsRng.try_fill_bytes(&mut identity)
                    .map_err(|_| "cannot generate the administrator identity".to_owned())?;
                store.admin_account_initialize(&format!("a-{}", hex(&identity)), "admin", &verifier)
                    .await.map_err(bootstrap_store)?
            }
        };
        let hash = account.password_hash.filter(|hash| !hash.is_empty());
        let needs_reset = match (account.password_state, hash) {
            (AdminPasswordState::Formal, Some(_)) => false,
            (AdminPasswordState::Initial, Some(hash)) => {
                !password::verify(config.required_initial()?, hash).await?
            }
            // Only an explicitly NULL or empty verifier requests offline reset.
            (_, None) => true,
        };
        if needs_reset {
            let verifier = password::hash(config.required_initial()?).await?;
            let winner = store.admin_account_reset_initial(&verifier, account.auth_version)
                .await.map_err(bootstrap_store)?;
            // Another starting node may have reset the same epoch, or a user
            // may have finished setup meanwhile. Do not overwrite their result.
            if winner.password_state == AdminPasswordState::Initial {
                let matches = match winner.password_hash {
                    Some(hash) if hash == verifier.as_str() => true,
                    Some(hash) => password::verify(config.required_initial()?, hash).await?,
                    None => false,
                };
                if !matches {
                    return Err("auth.admin.initial_password: concurrent bootstrap used a different password".into());
                }
            }
        }
        Ok(Self { store, config, key_slots: Arc::new(Semaphore::new(MAX_PARALLEL_KEYS)) })
    }

    pub(crate) async fn handle(
        &self,
        peer: std::net::SocketAddr,
        request: Request<Incoming>,
    ) -> Response<ResponseBody> {
        if request.uri().query().is_some() {
            return AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT")
                .into_response(None);
        }
        let method = request.method().clone();
        let path = request.uri().path().to_owned();
        if method == Method::GET {
            if let Some(response) = static_assets::serve(&path) {
                return response;
            }
            let recovery = match path.as_str() {
                "/admin/v1/csrf" => self.csrf(request.headers(), peer, false).await,
                "/admin/v1/session-csrf" => self.csrf(request.headers(), peer, true).await,
                _ => return AdminError::new(StatusCode::NOT_FOUND, "ADMIN_NOT_FOUND").into_response(None),
            };
            return match recovery {
                Ok(response) => response,
                Err(error) => error.into_response(None),
            };
        }
        if method != Method::POST || !path.starts_with("/admin/v1/") {
            return AdminError::new(StatusCode::NOT_FOUND, "ADMIN_NOT_FOUND").into_response(None);
        }
        match self.mutation(peer, request, &path).await {
            Ok(response) => response,
            Err(error) => error.into_response(None),
        }
    }

    async fn mutation(
        &self,
        peer: std::net::SocketAddr,
        request: Request<Incoming>,
        path: &str,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let headers = request.headers().clone();
        // Transport and caller checks come strictly before any session work.
        let cookie_name = self.transport_gate(&headers, peer)?;
        self.origin_gate(&headers)?;
        if !is_json_request(&headers) {
            return Err(AdminError::new(
                StatusCode::BAD_REQUEST,
                "ADMIN_JSON_REQUIRED",
            ));
        }
        let operation = match path {
            "/admin/v1/login" => Operation::Login,
            "/admin/v1/logout" => Operation::Logout,
            "/admin/v1/me" => Operation::Me,
            "/admin/v1/set-password" => Operation::SetPassword,
            "/admin/v1/products/create" => Operation::ProductCreate,
            "/admin/v1/products/list" => Operation::ProductList,
            "/admin/v1/products/set-status" => Operation::ProductSetStatus,
            "/admin/v1/products/recover-key" => Operation::ProductRecoverKey,
            "/admin/v1/requests/get" => Operation::RequestGet,
            "/admin/v1/audit/list" => Operation::AuditList,
            "/admin/v1/reauthenticate" => Operation::Reauthenticate,
            "/admin/v1/change-password" => Operation::ChangePassword,
            _ => return Err(AdminError::new(StatusCode::NOT_FOUND, "ADMIN_NOT_FOUND")),
        };

        // Authenticate: login consumes a pre-login CSRF, everything else needs
        // a live session whose CSRF digest matches (AM-02).
        let session = if operation == Operation::Login {
            let token = self.prelogin_csrf(&headers)?;
            if !self
                .store
                .admin_prelogin_consume(&digest(&token))
                .await
                .map_err(|error| AdminError::from_store(&error))?
            {
                return Err(AdminError::new(
                    StatusCode::FORBIDDEN,
                    "ADMIN_CSRF_REJECTED",
                ));
            }
            None
        } else {
            let cookie = self.cookie_token(&headers, cookie_name)?;
            let view = self
                .store
                .admin_session_touch(&digest(&cookie), policy::SESSION_IDLE_S, None)
                .await
                .map_err(|error| AdminError::from_store(&error))?;
            let Some(view) = view else {
                return Err(AdminError::new(
                    StatusCode::UNAUTHORIZED,
                    "ADMIN_UNAUTHORIZED",
                ));
            };
            let token = self.prelogin_csrf(&headers)?;
            if view.csrf_digest != digest(&token) {
                return Err(AdminError::new(
                    StatusCode::FORBIDDEN,
                    "ADMIN_CSRF_REJECTED",
                ));
            }
            Some(view)
        };

        // The restricted setup session may only reach the setup form.
        if let Some(view) = &session {
            if view.password_state == AdminPasswordState::Initial
                && !matches!(
                    operation,
                    Operation::Me | Operation::Logout | Operation::SetPassword
                )
            {
                return Err(AdminError::new(
                    StatusCode::FORBIDDEN,
                    "ADMIN_PASSWORD_SETUP_REQUIRED",
                ));
            }
        }

        let body = self.read_body(request).await?;
        let payload: Value = serde_json::from_slice(&body)
            .map_err(|_| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        match operation {
            Operation::Login => self.login(payload, cookie_name).await,
            Operation::Logout => {
                let cookie = self.cookie_token(&headers, cookie_name)?;
                self.store
                    .admin_session_revoke(&digest(&cookie))
                    .await
                    .map_err(|error| AdminError::from_store(&error))?;
                Ok(clear_cookie_response(
                    cookie_name,
                    cookie_name == COOKIE_PRODUCTION,
                ))
            }
            Operation::Me => {
                let view = session.expect("me requires a session");
                let account = self.account().await?;
                Ok(json_response(
                    StatusCode::OK,
                    &json!({
                        "admin_id": account.id,
                        "username": account.username,
                        "password_setup_required": view.password_state == AdminPasswordState::Initial,
                        "absolute_expires_at": view.absolute_expires_at,
                        "reauthenticate_by": view.absolute_expires_at,
                    }),
                    None,
                ))
            }
            Operation::SetPassword => {
                let version = session.expect("password setup requires a session").auth_version;
                self.set_password(payload, cookie_name, version).await
            }
            Operation::Reauthenticate => {
                let view = session.expect("reauthenticate requires a session");
                self.reauthenticate(payload, view).await
            }
            Operation::ChangePassword => {
                let view = session.expect("change-password requires a session");
                self.change_password(payload, cookie_name, view.auth_version).await
            }
            Operation::ProductSetStatus => {
                self.require_formal(&session)?;
                self.product_set_status(payload).await
            }
            Operation::ProductRecoverKey => {
                self.require_formal(&session)?;
                self.product_recover_key(payload).await
            }
            Operation::ProductCreate => {
                self.require_formal(&session)?;
                self.product_create(payload).await
            }
            Operation::ProductList => {
                self.require_formal(&session)?;
                self.product_list(payload).await
            }
            Operation::RequestGet => {
                self.require_formal(&session)?;
                self.request_get(payload).await
            }
            Operation::AuditList => {
                self.require_formal(&session)?;
                self.audit_list(payload).await
            }
        }
    }

    /// TLS gate (AM-02): only an explicitly trusted peer may assert the proxy
    /// protocol header, and plain HTTP beyond the declared insecure modes is
    /// refused with ADMIN_TLS_REQUIRED.
    fn transport_gate(
        &self,
        headers: &HeaderMap,
        peer: std::net::SocketAddr,
    ) -> Result<&'static str, AdminError> {
        let mut asserted = headers.get_all(PROTO_HEADER).iter();
        let tls = match (asserted.next(), asserted.next()) {
            (None, _) => false,
            (Some(_), Some(_)) => {
                return Err(AdminError::new(StatusCode::FORBIDDEN, "ADMIN_TLS_REQUIRED"));
            }
            (Some(value), None) => {
                let trusted = self.config
                    .trusted_proxies
                    .iter()
                    .any(|(network, bits)| cidr_contains(*network, *bits, peer.ip()));
                if !trusted {
                    return Err(AdminError::new(StatusCode::FORBIDDEN, "ADMIN_TLS_REQUIRED"));
                }
                value.to_str().map_err(|_| AdminError::tls())? == "https"
            }
        };
        if !tls {
            let loopback = peer.ip().is_loopback();
            if !self.config.allow_insecure_http && !loopback {
                return Err(AdminError::tls());
            }
            if self.config.origin.starts_with("https://") {
                // A declared HTTPS origin is never served over plain HTTP.
                return Err(AdminError::tls());
            }
        } else if !self.config.origin.starts_with("https://") {
            return Err(AdminError::tls());
        }
        Ok(if tls {
            COOKIE_PRODUCTION
        } else {
            COOKIE_DEVELOPMENT
        })
    }

    /// Every POST matches the declared origin exactly (AM-02).
    fn origin_gate(&self, headers: &HeaderMap) -> Result<(), AdminError> {
        let origin = headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AdminError::new(StatusCode::FORBIDDEN, "ADMIN_ORIGIN_REJECTED"))?;
        if origin != self.config.origin {
            return Err(AdminError::new(
                StatusCode::FORBIDDEN,
                "ADMIN_ORIGIN_REJECTED",
            ));
        }
        Ok(())
    }

    /// The session recovery route requires positive same-origin evidence and a live cookie.
    /// The custom fetch header supports configured HTTP origins without Fetch Metadata.
    async fn csrf(
        &self,
        headers: &HeaderMap,
        peer: std::net::SocketAddr,
        restore: bool,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let cookie_name = self.transport_gate(headers, peer)?;
        let [origin, site, restore_header] = ["Origin", "Sec-Fetch-Site", CSRF_RESTORE_HEADER].map(|header| {
            let mut values = headers.get_all(header).iter();
            match (values.next(), values.next()) {
                (None, _) => Ok(None),
                (Some(value), None) => value.to_str().map(Some).map_err(|_| AdminError::origin()),
                (Some(_), Some(_)) => Err(AdminError::origin()),
            }
        });
        let (origin, site, restore_header) = (origin?, site?, restore_header?);
        if origin.is_some_and(|origin| origin != self.config.origin)
            || site.is_some_and(|site| !matches!(site, "same-origin" | "none"))
        {
            return Err(AdminError::origin());
        }
        let token = if restore {
            if origin.is_none() && site != Some("same-origin") && restore_header != Some("restore") {
                return Err(AdminError::origin());
            }
            let cookie = self.cookie_token(headers, cookie_name)?;
            let token = session_csrf(&cookie);
            self.store
                .admin_session_touch(&digest(&cookie), policy::SESSION_IDLE_S, Some(digest(&token)))
                .await
                .map_err(|error| AdminError::from_store(&error))?
                .ok_or_else(|| AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_UNAUTHORIZED"))?;
            token
        } else {
            let token = random_token();
            self.store
                .admin_prelogin_create(&digest(&token), policy::PRELOGIN_S)
                .await
                .map_err(|error| AdminError::from_store(&error))?;
            token
        };
        Ok(json_response(StatusCode::OK, &json!({"csrf_token": token}), None))
    }

    async fn login(
        &self,
        payload: Value,
        cookie_name: &'static str,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let username = string_field(&payload, "username", 128)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        let password = string_field(&payload, "password", policy::PASSWORD_MAX)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        let gate = self
            .store
            .admin_login_begin(policy::LOGIN_WINDOW_S, policy::LOGIN_ATTEMPTS)
            .await
            .map_err(|error| AdminError::from_store(&error))?;
        let account = match gate {
            AdminLoginGate::Limited => {
                return Err(AdminError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "ADMIN_RATE_LIMITED",
                ));
            }
            AdminLoginGate::Allowed(account) => account,
        };
        // One shared answer for unknown user, wrong password and empty state.
        if username != account.username
            || account
                .password_hash
                .as_deref()
                .filter(|hash| !hash.trim().is_empty())
                .is_none()
            || !password::verify(
                Zeroizing::new(password),
                account.password_hash.clone().expect("checked above"),
            )
            .await
            .map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?
        {
            return Err(AdminError::new(
                StatusCode::UNAUTHORIZED,
                "ADMIN_UNAUTHORIZED",
            ));
        }
        let cookie = random_token();
        let csrf = session_csrf(&cookie);
        let absolute = self
            .store
            .admin_session_create(
                &digest(&cookie),
                &digest(&csrf),
                account.auth_version,
                policy::SESSION_IDLE_S,
                policy::SESSION_ABSOLUTE_S,
            )
            .await
            .map_err(|error| match error {
                StoreError::Forbidden => AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_UNAUTHORIZED"),
                _ => AdminError::from_store(&error),
            })?;
        Ok(json_response(
            StatusCode::OK,
            &json!({
                "admin_id": account.id,
                "username": account.username,
                "csrf_token": csrf,
                "password_setup_required": account.password_state == AdminPasswordState::Initial,
                "absolute_expires_at": absolute,
            }),
            Some(set_cookie(
                cookie_name,
                &cookie,
                cookie_name == COOKIE_PRODUCTION,
                false,
            )),
        ))
    }

    async fn set_password(
        &self,
        payload: Value,
        cookie_name: &'static str,
        auth_version: i64,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let new_password = string_field(&payload, "new_password", policy::PASSWORD_MAX)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        if new_password.len() < policy::PASSWORD_MIN
            || self.config
                .initial_password
                .as_ref()
                .is_some_and(|initial| initial.as_str() == new_password)
        {
            return Err(AdminError::new(
                StatusCode::BAD_REQUEST,
                "ADMIN_INVALID_PASSWORD",
            ));
        }
        let verifier = password::hash(Zeroizing::new(new_password))
            .await
            .map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
        match self.store.admin_password_setup(&verifier, auth_version).await {
            // Setup clears the cookie and revoked every earlier session (AM-01).
            Ok(_) => Ok(clear_cookie_response(
                cookie_name,
                cookie_name == COOKIE_PRODUCTION,
            )),
            Err(anywhere_engine_store::store::StoreError::Forbidden) => Err(AdminError::new(
                StatusCode::CONFLICT,
                "ADMIN_PASSWORD_ALREADY_SET",
            )),
            Err(error) => Err(AdminError::from_store(&error)),
        }
    }

    async fn product_create(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let request_id = identifier(&payload, "request_id")?;
        let name = payload
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| (1..=200).contains(&name.chars().count()) && !name.is_empty())
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        let actor = self.account().await?.id;
        // A committed receipt answers without any secret material (AM-03);
        // the same intent replays, a divergent intent conflicts.
        if let Some(receipt) = self
            .store
            .admin_receipt(&actor, &request_id)
            .await
            .map_err(|error| AdminError::from_store(&error))?
        {
            if receipt.action != "create" || receipt.name != name {
                return Err(AdminError::new(
                    StatusCode::CONFLICT,
                    "ADMIN_REQUEST_CONFLICT",
                ));
            }
            return Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&receipt)}),
                None,
            ));
        }
        let slot = self.key_slots.clone().try_acquire_owned().map_err(|_| {
            AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
        })?;
        let (product_id, key, public_pem) = spawn_blocking(move || {
            let _slot = slot;
            let key: RsaPrivateKey = keys::generate_rsa().map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            let public_pem = keys::public_pem(&RsaPublicKey::from(&key)).map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            let product_id = keys::generate_product_id().map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            let private_pem = key.to_pkcs8_pem(LineEnding::LF).map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            Ok::<_, AdminError>((product_id, private_pem.to_string(), public_pem))
        })
        .await
        .map_err(|_| {
            AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
        })??;
        let event = audit_event_id(&actor, &request_id);
        match self
            .store
            .admin_product_create(&actor, &request_id, name, &product_id, &public_pem, &event)
            .await
        {
            Ok(AdminProductOutcome::Created(facts)) => {
                let receipt = receipt_value(&facts.receipt);
                Ok(json_response(
                    StatusCode::OK,
                    // The first successful response is the only key delivery.
                    &json!({"receipt": receipt, "private_key_pem": key}),
                    None,
                ))
            }
            Ok(AdminProductOutcome::Replayed(receipt)) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&receipt)}),
                None,
            )),
            Ok(AdminProductOutcome::ProductNotFound) => Err(AdminError::new(StatusCode::NOT_FOUND, "ADMIN_PRODUCT_NOT_FOUND")),
            Ok(AdminProductOutcome::Conflict) => Err(AdminError::new(
                StatusCode::CONFLICT,
                "ADMIN_REQUEST_CONFLICT",
            )),
            Err(error) => Err(AdminError::from_store(&error)),
        }
    }

    /// AM-02: verify the formal password within the existing session window.
    async fn reauthenticate(
        &self,
        payload: Value,
        view: anywhere_engine_store::store::AdminSessionView,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let password = string_field(&payload, "password", policy::PASSWORD_MAX)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        if !self.verify_session_password(password).await? {
            return Err(AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_INVALID_ARGUMENT"));
        }
        // AM-02 keeps one shared absolute window; a fresh proof never extends it.
        // The session itself is unchanged — verification only re-arms the console.
        Ok(json_response(
            StatusCode::OK,
            &json!({"ok": true, "reauthenticate_by": view.absolute_expires_at}),
            None,
        ))
    }

    /// AM-01/AM-02: a formal password change verifies the current password,
    /// rotates the auth version and revokes every session in one transaction.
    async fn change_password(
        &self,
        payload: Value,
        cookie_name: &'static str,
        auth_version: i64,
    ) -> Result<Response<ResponseBody>, AdminError> {
        let current = string_field(&payload, "password", policy::PASSWORD_MAX)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        let new_password = string_field(&payload, "new_password", policy::PASSWORD_MAX)
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
        if new_password.len() < policy::PASSWORD_MIN
            || new_password == current
            || self.config
                .initial_password
                .as_ref()
                .is_some_and(|initial| initial.as_str() == new_password)
        {
            return Err(AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_PASSWORD"));
        }
        if !self.verify_session_password(current).await? {
            return Err(AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_PASSWORD"));
        }
        let verifier = password::hash(Zeroizing::new(new_password))
            .await
            .map_err(|_| AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"))?;
        match self.store.admin_password_change(&verifier, auth_version).await {
            Ok(_) => Ok(clear_cookie_response(cookie_name, cookie_name == COOKIE_PRODUCTION)),
            Err(anywhere_engine_store::store::StoreError::Forbidden) => Err(AdminError::new(
                StatusCode::CONFLICT,
                "ADMIN_PASSWORD_ALREADY_SET",
            )),
            Err(error) => Err(AdminError::from_store(&error)),
        }
    }

    /// AM-02: every online guess at the formal password — `login`,
    /// `reauthenticate` and `change_password` alike — spends one attempt of the
    /// same shared login window (A11-MINOR-1). An authenticated session is not
    /// a licence for unlimited scrypt verification of the real verifier, so the
    /// gate comes strictly before the first `password::verify` and answers with
    /// the one `ADMIN_RATE_LIMITED` the login route uses. The Store keys the
    /// window on the single administrator account, so the three routes share
    /// one budget; `Allowed` also carries the account, which spares a second read.
    async fn verify_session_password(&self, password: String) -> Result<bool, AdminError> {
        let account = match self
            .store
            .admin_login_begin(policy::LOGIN_WINDOW_S, policy::LOGIN_ATTEMPTS)
            .await
            .map_err(|error| AdminError::from_store(&error))?
        {
            AdminLoginGate::Limited => {
                return Err(AdminError::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "ADMIN_RATE_LIMITED",
                ));
            }
            AdminLoginGate::Allowed(account) => account,
        };
        let hash = account
            .password_hash
            .clone()
            .filter(|hash| !hash.trim().is_empty())
            .ok_or_else(|| AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_UNAUTHORIZED"))?;
        password::verify(Zeroizing::new(password), hash)
            .await
            .map_err(|_| AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"))
    }

    /// AM-04: enable or disable one product under an explicit revision CAS.
    async fn product_set_status(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let request_id = identifier(&payload, "request_id")?;
        let product_id = identifier(&payload, "product_id")?;
        let expected = Self::expected_target(&payload)?;
        let enabled = match payload.get("status").and_then(Value::as_str) {
            Some("enabled") => true,
            Some("disabled") => false,
            _ => return Err(AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT")),
        };
        let actor = self.account().await?.id;
        let event = audit_event_id_for(&actor, &request_id, "set-status");
        match self
            .store
            .admin_product_set_status(&actor, &request_id, &product_id, expected, enabled, &event)
            .await
        {
            Ok(AdminProductOutcome::Created(facts)) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&facts.receipt)}),
                None,
            )),
            Ok(AdminProductOutcome::Replayed(receipt)) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&receipt)}),
                None,
            )),
            Ok(AdminProductOutcome::ProductNotFound) => Err(AdminError::new(StatusCode::NOT_FOUND, "ADMIN_PRODUCT_NOT_FOUND")),
            Ok(AdminProductOutcome::Conflict) => Err(AdminError::new(
                StatusCode::CONFLICT,
                "ADMIN_REQUEST_CONFLICT",
            )),
            Err(error) => Err(AdminError::from_store(&error)),
        }
    }

    /// AM-03/AM-04: rotate one product's signing key; only the first successful
    /// response delivers the new private key.
    async fn product_recover_key(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let request_id = identifier(&payload, "request_id")?;
        let product_id = identifier(&payload, "product_id")?;
        let expected = Self::expected_target(&payload)?;
        let actor = self.account().await?.id;
        // A committed receipt answers before any key is generated, the way
        // `product_create` does (AM-03): every page retry used to pay for an
        // RSA-2048 and hold one of the two key slots only for the Store to
        // answer `Replayed`, and enough concurrent retries could starve a real
        // first-time create into a 503. Only an exact replay of the committed
        // intent is short-circuited — the digest is the Store's own definition,
        // so a match is exactly what the Store would rule. A divergent intent
        // (a different `expected_*`) or a receipt without a digest is left to
        // the Store, whose `Conflict` answer is unchanged.
        let intent = anywhere_engine_store::store::mutation_digest(
            "recover-key",
            &product_id,
            expected,
            None,
        );
        if let Some(receipt) = self
            .store
            .admin_receipt(&actor, &request_id)
            .await
            .map_err(|error| AdminError::from_store(&error))?
        {
            if receipt.action == "recover-key"
                && receipt.request_digest.as_deref() == Some(intent.as_str())
            {
                return Ok(json_response(
                    StatusCode::OK,
                    &json!({"receipt": receipt_value(&receipt)}),
                    None,
                ));
            }
        }
        let slot = self.key_slots.clone().try_acquire_owned().map_err(|_| {
            AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
        })?;
        let (key, public_pem) = spawn_blocking(move || {
            let _slot = slot;
            let key: RsaPrivateKey = keys::generate_rsa().map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            let public_pem = keys::public_pem(&RsaPublicKey::from(&key)).map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            let private_pem = key.to_pkcs8_pem(LineEnding::LF).map_err(|_| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE")
            })?;
            Ok::<_, AdminError>((private_pem.to_string(), public_pem))
        })
        .await
        .map_err(|_| AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"))??;
        let event = audit_event_id_for(&actor, &request_id, "recover-key");
        match self
            .store
            .admin_product_recover_key(&actor, &request_id, &product_id, expected, &public_pem, &event)
            .await
        {
            Ok(AdminProductOutcome::Created(facts)) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&facts.receipt), "private_key_pem": key}),
                None,
            )),
            Ok(AdminProductOutcome::Replayed(receipt)) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&receipt)}),
                None,
            )),
            Ok(AdminProductOutcome::ProductNotFound) => Err(AdminError::new(StatusCode::NOT_FOUND, "ADMIN_PRODUCT_NOT_FOUND")),
            Ok(AdminProductOutcome::Conflict) => Err(AdminError::new(
                StatusCode::CONFLICT,
                "ADMIN_REQUEST_CONFLICT",
            )),
            Err(error) => Err(AdminError::from_store(&error)),
        }
    }

    /// Read the request's explicit version expectations for the Store transaction.
    fn expected_target(
        payload: &Value,
    ) -> Result<anywhere_engine_store::store::AdminProductTarget, AdminError> {
        let parse = |name: &str| -> Result<i64, AdminError> {
            payload
                .get(name)
                .and_then(Value::as_str)
                .and_then(|value| value.parse::<i64>().ok())
                .filter(|value| *value >= 1)
                .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))
        };
        Ok(anywhere_engine_store::store::AdminProductTarget {
            auth_version: parse("expected_product_auth_version")?,
            key_version: parse("expected_product_key_version")?,
            revision: parse("expected_product_revision")?,
        })
    }

    async fn request_get(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let request_id = identifier(&payload, "request_id")?;
        let actor = self.account().await?.id;
        let receipt = self
            .store
            .admin_receipt(&actor, &request_id)
            .await
            .map_err(|error| AdminError::from_store(&error))?;
        match receipt {
            Some(receipt) => Ok(json_response(
                StatusCode::OK,
                &json!({"receipt": receipt_value(&receipt)}),
                None,
            )),
            None => Err(AdminError::new(
                StatusCode::NOT_FOUND,
                "ADMIN_REQUEST_NOT_FOUND",
            )),
        }
    }

    async fn product_list(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let (cursor, limit) = page_args(&payload)?;
        let rows = self
            .store
            .admin_products_page(cursor.as_deref(), limit)
            .await
            .map_err(|error| AdminError::from_store(&error))?;
        let mut items = Vec::with_capacity(rows.len());
        for row in &rows {
            items.push(json!({
                "id": row.product.id,
                "name": row.product.name,
                "status": match row.product.status {
                    anywhere_engine_store::store::ProductStatus::Enabled => "enabled",
                    anywhere_engine_store::store::ProductStatus::Disabled => "disabled",
                },
                "enabled": row.product.status == anywhere_engine_store::store::ProductStatus::Enabled,
                "created_at": row.created_at,
                "rotated_at": row.rotated_at,
                "product_auth_version": row.product.product_auth_version.to_string(),
                "product_key_version": row.product.product_key_version.to_string(),
                "product_revision": row.product.product_revision.to_string(),
                "public_key_fingerprint": fingerprint(&row.product.public_key_pem)?,
            }));
        }
        let next_cursor = (rows.len() as i64 == limit)
            .then(|| rows.last().map(|row| row.product.id.clone()))
            .flatten();
        Ok(json_response(
            StatusCode::OK,
            &json!({"items": items, "next_cursor": next_cursor}),
            None,
        ))
    }

    async fn audit_list(&self, payload: Value) -> Result<Response<ResponseBody>, AdminError> {
        let (cursor, limit) = page_args(&payload)?;
        let rows = self
            .store
            .admin_audit_page(cursor.as_deref(), limit)
            .await
            .map_err(|error| AdminError::from_store(&error))?;
        let items = rows
            .iter()
            .map(|event| {
                json!({
                    "event_id": event.event_id,
                    "actor_id": event.actor_id,
                    "action": event.action,
                    "target_product_id": event.target_product_id,
                    "request_id": event.request_id,
                    "expected_auth_version": event.expected_auth_version,
                    "expected_key_version": event.expected_key_version,
                    "actual_auth_version": event.actual_auth_version,
                    "actual_key_version": event.actual_key_version,
                    "occurred_at": event.occurred_at,
                    "result_code": event.result_code,
                })
            })
            .collect::<Vec<_>>();
        let next_cursor = (rows.len() as i64 == limit)
            .then(|| rows.last().map(|event| event.event_id.clone()))
            .flatten();
        Ok(json_response(
            StatusCode::OK,
            &json!({"items": items, "next_cursor": next_cursor}),
            None,
        ))
    }

    fn require_formal(
        &self,
        session: &Option<anywhere_engine_store::store::AdminSessionView>,
    ) -> Result<(), AdminError> {
        match session {
            Some(view) if view.password_state == AdminPasswordState::Formal => Ok(()),
            Some(_) => Err(AdminError::new(
                StatusCode::FORBIDDEN,
                "ADMIN_PASSWORD_SETUP_REQUIRED",
            )),
            None => Err(AdminError::new(
                StatusCode::UNAUTHORIZED,
                "ADMIN_UNAUTHORIZED",
            )),
        }
    }

    async fn account(&self) -> Result<AdminAccount, AdminError> {
        self.store
            .admin_account()
            .await
            .map_err(|error| AdminError::from_store(&error))?
            .ok_or_else(|| {
                AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_NOT_INITIALIZED")
            })
    }

    /// The presented session cookie, exactly one Cookie header (AM-02).
    fn cookie_token(&self, headers: &HeaderMap, cookie_name: &str) -> Result<String, AdminError> {
        let mut values = headers.get_all(header::COOKIE).iter();
        let header_value = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_UNAUTHORIZED"))?;
        if values.next().is_some() {
            return Err(AdminError::new(
                StatusCode::UNAUTHORIZED,
                "ADMIN_UNAUTHORIZED",
            ));
        }
        header_value
            .split(';')
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(name, _)| name.trim() == cookie_name)
            .map(|(_, value)| value.trim().to_owned())
            .ok_or_else(|| AdminError::new(StatusCode::UNAUTHORIZED, "ADMIN_UNAUTHORIZED"))
    }

    /// The single CSRF header value; duplicates are rejected before any use.
    fn prelogin_csrf(&self, headers: &HeaderMap) -> Result<String, AdminError> {
        let mut values = headers.get_all(CSRF_HEADER).iter();
        let token = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AdminError::new(StatusCode::FORBIDDEN, "ADMIN_CSRF_REJECTED"))?;
        if values.next().is_some() {
            return Err(AdminError::new(
                StatusCode::FORBIDDEN,
                "ADMIN_CSRF_REJECTED",
            ));
        }
        Ok(token.to_owned())
    }

    async fn read_body(&self, request: Request<Incoming>) -> Result<Bytes, AdminError> {
        let data = timeout(
            BODY_READ_TIMEOUT,
            Limited::new(request.into_body(), BODY_LIMIT).collect(),
        )
        .await
        .map_err(|_| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?
        .map_err(|_| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?
        .to_bytes();
        if data.len() > BODY_LIMIT {
            return Err(AdminError::new(
                StatusCode::BAD_REQUEST,
                "ADMIN_INVALID_ARGUMENT",
            ));
        }
        Ok(data)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Login,
    Logout,
    Me,
    SetPassword,
    Reauthenticate,
    ChangePassword,
    ProductSetStatus,
    ProductRecoverKey,
    ProductCreate,
    ProductList,
    RequestGet,
    AuditList,
}

impl AdminError {
    fn tls() -> Self {
        Self::new(StatusCode::FORBIDDEN, "ADMIN_TLS_REQUIRED")
    }
    fn origin() -> Self {
        Self::new(StatusCode::FORBIDDEN, "ADMIN_ORIGIN_REJECTED")
    }

    /// Every administration response carries the no-store, nosniff,
    /// no-referrer and CSP headers (AM-02), including failures.
    fn into_response(&self, cookie: Option<String>) -> Response<ResponseBody> {
        json_response(self.status, &json!({"error": self.code}), cookie)
    }
}

fn receipt_value(receipt: &AdminReceipt) -> Value {
    json!({
        "request_id": receipt.request_id,
        "action": receipt.action,
        "product_id": receipt.product_id,
        "result_code": receipt.result_code,
        "product_auth_version": receipt.product_auth_version.map(|v| v.to_string()),
        "product_key_version": receipt.product_key_version.map(|v| v.to_string()),
        "product_revision": receipt.product_revision.map(|v| v.to_string()),
        "delivery": "first_response_only",
    })
}

/// The deterministic audit id for an arbitrary actor/request/action triple.
fn audit_event_id_for(actor: &str, request_id: &str, action: &str) -> String {
    let digest = Sha256::digest(format!("{actor}\u{1f}{request_id}\u{1f}{action}").as_bytes());
    format!("evt-{}", URL_SAFE_NO_PAD.encode(digest))
}

/// The deterministic closed audit id for one actor/request/action triple.
fn audit_event_id(actor: &str, request_id: &str) -> String {
    let digest = Sha256::digest(format!("{actor}\u{1f}{request_id}\u{1f}create").as_bytes());
    format!("evt-{}", URL_SAFE_NO_PAD.encode(digest))
}

fn fingerprint(public_key_pem: &str) -> Result<String, AdminError> {
    let key = RsaPublicKey::from_public_key_pem(public_key_pem)
        .map_err(|_| AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"))?;
    let der = key
        .to_public_key_der()
        .map_err(|_| AdminError::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_STORE_UNAVAILABLE"))?;
    Ok(format!(
        "sha256-spki-der:{}",
        hex(&Sha256::digest(der.as_bytes()))
    ))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn digest(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

fn session_csrf(cookie: &str) -> String {
    use ring::hmac;
    let key = hmac::Key::new(hmac::HMAC_SHA256, cookie.as_bytes());
    URL_SAFE_NO_PAD.encode(hmac::sign(&key, b"anywhere/admin/session-csrf/v1").as_ref())
}

fn random_token() -> String {
    let mut bytes = [0; 32];
    OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn bootstrap_store(error: anywhere_engine_store::store::StoreError) -> String {
    format!("auth.admin: the administrator store is unavailable: {error}")
}

fn parse_cidr(cidr: &str) -> Result<(IpAddr, u8), String> {
    let (address, bits) = cidr.split_once('/').unwrap_or((cidr, ""));
    let address: IpAddr = address
        .parse()
        .map_err(|_| "auth.admin.trusted_proxy_cidrs: expected network CIDRs".to_owned())?;
    let bits = if bits.is_empty() {
        match address {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        }
    } else {
        bits.parse::<u8>()
            .map_err(|_| "auth.admin.trusted_proxy_cidrs: expected network CIDRs".to_owned())?
    };
    let max = match address {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    if bits > max {
        return Err("auth.admin.trusted_proxy_cidrs: expected network CIDRs".into());
    }
    Ok((address, bits))
}

/// Whether `address` falls inside `network/bits` (AM-02 trusted proxies).
/// A `/0` prefix is the standard "every address of this family" network and
/// is answered before any shift: `32 - 0` and `128 - 0` are not valid shift
/// amounts, which used to panic in a debug build and match nothing in a
/// release one. A network of one family never matches a peer of the other.
fn cidr_contains(network: IpAddr, bits: u8, address: IpAddr) -> bool {
    match (network, address) {
        (IpAddr::V4(network), IpAddr::V4(address)) => {
            match bits {
                0 => true,
                1..=32 => {
                    u32::from(network).trailing_zeros() >= 32 - u32::from(bits)
                        && u32::from(network) >> (32 - bits) == u32::from(address) >> (32 - bits)
                }
                _ => false,
            }
        }
        (IpAddr::V6(network), IpAddr::V6(address)) => {
            match bits {
                0 => true,
                1..=128 => {
                    u128::from(network).trailing_zeros() >= 128 - u32::from(bits)
                        && u128::from(network) >> (128 - bits) == u128::from(address) >> (128 - bits)
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn string_field(payload: &Value, name: &str, max: usize) -> Option<String> {
    payload
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| value.len() <= max)
        .map(str::to_owned)
}

fn identifier(payload: &Value, name: &str) -> Result<String, AdminError> {
    let value = string_field(payload, name, 128)
        .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?;
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:@-".contains(&byte))
    {
        return Err(AdminError::new(
            StatusCode::BAD_REQUEST,
            "ADMIN_INVALID_ARGUMENT",
        ));
    }
    Ok(value)
}

fn page_args(payload: &Value) -> Result<(Option<String>, i64), AdminError> {
    let cursor = match payload.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(cursor)) => Some(cursor.clone()),
        Some(_) => {
            return Err(AdminError::new(
                StatusCode::BAD_REQUEST,
                "ADMIN_INVALID_ARGUMENT",
            ));
        }
    };
    let limit = match payload.get("limit") {
        None | Some(Value::Null) => policy::PAGE_DEFAULT,
        Some(value) => value
            .as_i64()
            .filter(|limit| (1..=policy::PAGE_MAX).contains(limit))
            .ok_or_else(|| AdminError::new(StatusCode::BAD_REQUEST, "ADMIN_INVALID_ARGUMENT"))?,
    };
    Ok((cursor, limit))
}

fn is_json_request(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let media_type = value
        .split_once(';')
        .map_or(value, |(media_type, _)| media_type);
    values.next().is_none() && media_type.trim().eq_ignore_ascii_case("application/json")
}

fn set_cookie(name: &str, token: &str, secure: bool, clear: bool) -> String {
    let mut cookie = format!("{name}={token}; HttpOnly; SameSite=Strict; Path=/");
    if secure {
        cookie.push_str("; Secure");
    }
    if clear {
        cookie.push_str("; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT");
    }
    cookie
}

fn clear_cookie_response(cookie_name: &'static str, secure: bool) -> Response<ResponseBody> {
    json_response(
        StatusCode::OK,
        &json!({"ok": true}),
        Some(set_cookie(cookie_name, "", secure, true)),
    )
}

fn json_response(
    status: StatusCode,
    value: &impl serde::Serialize,
    cookie: Option<String>,
) -> Response<ResponseBody> {
    let builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store");
    let builder = security_headers(builder);
    let builder = match cookie {
        Some(cookie) => builder.header(header::SET_COOKIE, cookie),
        None => builder,
    };
    builder
        .body(Full::new(Bytes::from(
            serde_json::to_vec(value).expect("admin responses are JSON"),
        )))
        .expect("admin response uses static HTTP headers")
}

/// The administration security header set shared by every response.
pub(crate) fn security_headers(
    builder: hyper::http::response::Builder,
) -> hyper::http::response::Builder {
    builder
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::REFERRER_POLICY, "no-referrer")
        .header(
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; \
             connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'none'; \
             form-action 'self'",
        )
}

/// The same administration surface backed by the deployment's Store.
pub(crate) enum AdminRouter {
    Sqlite(AdminService<SqliteProvider>),
    Postgres(AdminService<PostgresProvider>),
    Mysql(AdminService<MysqlProvider>),
}

impl AdminRouter {
    pub(crate) async fn handle(
        &self,
        peer: std::net::SocketAddr,
        request: Request<Incoming>,
    ) -> Response<ResponseBody> {
        match self {
            Self::Sqlite(service) => service.handle(peer, request).await,
            Self::Postgres(service) => service.handle(peer, request).await,
            Self::Mysql(service) => service.handle(peer, request).await,
        }
    }
}

// @proves AM-02
#[cfg(test)]
mod tests {
    use super::*;

    fn v4(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn v6(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn parse(cidr: &str) -> (IpAddr, u8) {
        parse_cidr(cidr).unwrap_or_else(|error| panic!("{cidr}: {error}"))
    }

    // AM-02: a `/0` network is the standard "every address" CIDR. The
    // request path used to shift by 32 / 128 here, which panics in a debug
    // build and silently matches nothing in a release build.
    #[test]
    fn zero_prefix_matches_every_address_of_its_family() {
        let all = parse("0.0.0.0/0");
        for address in ["0.0.0.0", "192.0.2.1", "127.0.0.1", "203.0.113.9", "255.255.255.255"] {
            assert!(cidr_contains(all.0, all.1, v4(address)), "{address}");
        }
        let all = parse("::/0");
        for address in ["::", "::1", "2001:db8::1", "fd00::9", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"] {
            assert!(cidr_contains(all.0, all.1, v6(address)), "{address}");
        }
    }

    #[test]
    fn full_prefix_matches_only_the_exact_address() {
        let host = parse("192.0.2.7/32");
        assert!(cidr_contains(host.0, host.1, v4("192.0.2.7")));
        for address in ["192.0.2.6", "192.0.2.8", "0.0.0.0"] {
            assert!(!cidr_contains(host.0, host.1, v4(address)), "{address}");
        }
        let host = parse("2001:db8::7/128");
        assert!(cidr_contains(host.0, host.1, v6("2001:db8::7")));
        for address in ["2001:db8::6", "2001:db8::8", "::"] {
            assert!(!cidr_contains(host.0, host.1, v6(address)), "{address}");
        }
    }

    #[test]
    fn partial_prefix_matches_its_network_only() {
        let net = parse("192.0.2.0/24");
        for address in ["192.0.2.0", "192.0.2.1", "192.0.2.254", "192.0.2.255"] {
            assert!(cidr_contains(net.0, net.1, v4(address)), "{address}");
        }
        for address in ["192.0.3.0", "198.51.100.1", "198.51.101.0", "127.0.0.1"] {
            assert!(!cidr_contains(net.0, net.1, v4(address)), "{address}");
        }
        let net = parse("2001:db8::/64");
        for address in ["2001:db8::", "2001:db8::ffff", "2001:db8:0:0:1:2:3:4"] {
            assert!(cidr_contains(net.0, net.1, v6(address)), "{address}");
        }
        for address in ["2001:db8:0:1::", "2001:db9::", "::"] {
            assert!(!cidr_contains(net.0, net.1, v6(address)), "{address}");
        }
    }

    #[test]
    fn prefix_boundaries_do_not_panic_and_families_never_mix() {
        for bits in 0..=32u8 {
            let network = v4("192.0.2.0");
            let _ = cidr_contains(network, bits, v4("192.0.2.1"));
            let _ = cidr_contains(network, bits, v4("198.51.100.1"));
        }
        for bits in 0..=128u8 {
            let network = v6("2001:db8::");
            let _ = cidr_contains(network, bits, v6("2001:db8::1"));
            let _ = cidr_contains(network, bits, v6("2001:db9::1"));
        }
        // An out-of-range prefix length is never a match rather than a shift.
        assert!(!cidr_contains(v4("192.0.2.0"), 33, v4("192.0.2.1")));
        assert!(!cidr_contains(v6("2001:db8::"), 129, v6("2001:db8::1")));
        // A network of one family never matches a peer of the other.
        assert!(!cidr_contains(v4("0.0.0.0"), 0, v6("::1")));
        assert!(!cidr_contains(v6("::"), 0, v4("127.0.0.1")));
        assert!(!cidr_contains(v4("127.0.0.1"), 32, v6("::1")));
    }

    #[test]
    fn parse_cidr_accepts_zero_prefix_and_rejects_overlong_prefix() {
        assert_eq!(parse("0.0.0.0/0"), (v4("0.0.0.0"), 0));
        assert_eq!(parse("::/0"), (v6("::"), 0));
        // Without a prefix the host prefix is implied.
        assert_eq!(parse("192.0.2.7"), (v4("192.0.2.7"), 32));
        assert_eq!(parse("2001:db8::7"), (v6("2001:db8::7"), 128));
        assert!(parse_cidr("192.0.2.0/33").is_err());
        assert!(parse_cidr("2001:db8::/129").is_err());
        assert!(parse_cidr("192.0.2.0/abc").is_err());
        assert!(parse_cidr("not-an-address/24").is_err());
    }
}
