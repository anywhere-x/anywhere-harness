// @proves AM-01 AM-02 AM-03 AM-05
// @scenario admin-management-auth-receipts@a959f4e78859ee03
// @scenario admin-static-surface@514eb767ff924ced
// @scenario saas-admin-ws-http-mcp@d240bb73aa3de438
//! The engine administration surface proves the AM-01/02/05 subset of the
//! admin machine contract (`semantic/specs/05-sdk/contracts/admin.schema.json`)
//! over the real engine process and HTTP listener:
//!
//! - AM-01: the unique `admin` account is created from the configured initial
//!   password only; the restricted session may only set the formal password;
//!   setup rotates `auth_version`, revokes every old session and disables the
//!   initial password; env changes never override a formal password; the
//!   explicit offline empty-hash reset keeps the account, requires the
//!   configured initial password again and bumps the auth version; missing
//!   configuration is never a reset instruction.
//! - AM-02: every POST matches the declared Origin exactly, speaks JSON and
//!   carries the session CSRF token; plain HTTP beyond the declared insecure
//!   mode answers ADMIN_TLS_REQUIRED; only an explicitly trusted proxy peer
//!   may assert `X-Forwarded-Proto: https`, which selects the production
//!   `__Host-` cookie; duplicate safety headers are rejected; the login
//!   window is one shared bounded budget.
//! - AM-03/AM-05: product creation is keyed by the actor/request pair, the
//!   private key is delivered only on the first successful response, retries
//!   answer with the non-secret receipt, divergent retries conflict, and the
//!   product row, receipt and audit event commit in one transaction (an audit
//!   failure rolls the product back). Static assets stay on the closed
//!   whitelist with no-store, nosniff, no-referrer and a CSP that forbids
//!   inline script, eval and foreign frames; dynamic names travel as text.
//!
//! Deferred in this batch and therefore not asserted here: reauthenticate and
//! change-password routes and status/recover-key CAS mutations (AM-04).

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{io::Write as _, process::Stdio, time::Duration};

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

#[cfg(feature = "database-contract-tests")]
#[path = "cluster_support/admin.rs"]
mod cluster_admin;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::RngCore;
use reqwest::{
    Client, StatusCode,
    header::{CONTENT_TYPE, COOKIE, ORIGIN},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as IoBufReader},
    net::TcpStream,
    process::{Child, Command},
    task::{JoinSet, spawn_blocking},
    time::timeout,
};

const BUDGET: Duration = Duration::from_secs(120);
const ORIGIN_INSECURE: &str = "http://admin.fixture";
const ORIGIN_SECURE: &str = "https://admin.fixture";
const INITIAL: &str = "fixture-initial-password-1";
const FORMAL: &str = "formal-password-2";

/// Owns the fixture directory and removes it when the test ends.
struct FixtureDir(std::path::PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self(dir.keep())
    }

    fn db_path(&self) -> std::path::PathBuf {
        self.0.join("admin.db")
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Engine {
    child: Child,
    url: String,
    client: Client,
    db_path: std::path::PathBuf,
    admin: Value,
}

impl Engine {
    /// Stop the process but keep the fixture directory for a restart.
    async fn stop(mut self) -> Value {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        self.admin
    }
}

struct StartedEngine {
    child: Child,
    url: String,
    client: Client,
    admin: Value,
}

impl StartedEngine {
    fn with_dir(self, dir: &FixtureDir) -> Engine {
        Engine {
            child: self.child,
            url: self.url,
            client: self.client,
            db_path: dir.db_path(),
            admin: self.admin,
        }
    }
}

/// A running engine with the administration entry open and product
/// registration closed.
async fn start_engine(
    dir: &FixtureDir,
    admin: &Value,
    initial: Option<&str>,
    config_name: &str,
) -> Result<StartedEngine, String> {
    let config = json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM},
        "components":{
            "store":{"type":"sqlite","config":{"path":dir.db_path()}},
            "message_bus":{"type":"in_process"},
        },
    });
    start_configured_engine(dir, admin, initial, config_name, config, &[]).await
}

async fn start_configured_engine(
    dir: &FixtureDir,
    admin: &Value,
    initial: Option<&str>,
    config_name: &str,
    mut settings: Value,
    envs: &[(&str, &str)],
) -> Result<StartedEngine, String> {
    let mut admin_settings = admin.clone();
    if initial.is_some() {
        admin_settings["initial_password"] = json!("${ADMIN_FIXTURE_INITIAL}");
    }
    settings["auth"] = json!({"allow_product_registration": false, "admin": admin_settings});
    let config = dir.0.join(config_name);
    std::fs::write(&config, settings.to_string()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
        .env_clear().envs(fixture_environment::system_environment())
        .env("ADMIN_FIXTURE_INITIAL", initial.unwrap_or(""))
        .envs(envs.iter().copied())
        // Debug builds only; see `admin::password`. The engine binary the test
        // profile builds is a debug build, so the suite runs scrypt at a real
        // but reduced work factor instead of ~2.2s per password operation.
        .env("ANYWHERE_ENGINE_TEST_ADMIN_SCRYPT_LOG_N", "1")
        .current_dir(&dir.0)
        .arg("--config")
        .arg(&config)
        .arg("--parent-control")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start isolated Engine");
    let mut announced = String::new();
    let mut failed = String::new();
    let mut stdout = IoBufReader::new(child.stdout.take().unwrap());
    let mut stderr = IoBufReader::new(child.stderr.take().unwrap());
    let read = timeout(BUDGET, stdout.read_line(&mut announced)).await;
    if !matches!(read, Ok(Ok(n)) if n > 0) {
        // A failing engine closes stdout and explains itself on stderr.
        let _ = timeout(BUDGET, stderr.read_line(&mut failed)).await;
        let _ = child.kill().await;
        let message = failed.trim();
        return Err(if message.is_empty() {
            "engine did not announce a listener".into()
        } else {
            message.to_owned()
        });
    }
    let line = announced.trim_end();
    if !line.starts_with("Engine started: ") {
        let _ = child.kill().await;
        return Err(line.to_owned());
    }
    let url = line.strip_prefix("Engine started: ").unwrap().to_owned();
    let client = Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .timeout(BUDGET)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    Ok(StartedEngine {
        child,
        url,
        client,
        admin: admin.clone(),
    })
}

/// Start in a fresh fixture directory. `initial = None` removes the
/// configuration field entirely.
async fn fresh_engine(dir: &FixtureDir, admin: &Value, initial: Option<&str>) -> Engine {
    match start_engine(dir, admin, initial, "admin.json").await {
        Ok(started) => started.with_dir(dir),
        Err(message) => panic!("engine failed to start: {message}"),
    }
}

/// Restart on the same fixture directory and database.
async fn restart_engine(dir: &FixtureDir, admin: &Value, initial: Option<&str>) -> Engine {
    match start_engine(dir, admin, initial, "admin-restart.json").await {
        Ok(started) => started.with_dir(dir),
        Err(message) => panic!("engine failed to restart: {message}"),
    }
}

fn request_id() -> String {
    let mut bytes = [0; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Fetch a pre-login CSRF token exactly like the console does.
async fn csrf(engine: &Engine, origin: &str) -> String {
    let response = engine
        .client
        .get(format!("{}/admin/v1/csrf", engine.url))
        .header(ORIGIN, origin)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "csrf precondition");
    let data: Value = response.json().await.unwrap();
    data["csrf_token"].as_str().unwrap().to_owned()
}

fn login_body(password: &str) -> Value {
    json!({"username": "admin", "password": password})
}

struct Login {
    status: StatusCode,
    body: Value,
    cookie: Option<String>,
}

async fn login(engine: &Engine, origin: &str, password: &str) -> Login {
    let token = csrf(engine, origin).await;
    let response = engine
        .client
        .post(format!("{}/admin/v1/login", engine.url))
        .header(ORIGIN, origin)
        .header("X-CSRF-Token", token)
        .json(&login_body(password))
        .send()
        .await
        .unwrap();
    let cookie = response
        .headers()
        .get_all("set-cookie")
        .iter()
        .next()
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(';').next().unwrap().to_owned());
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    Login {
        status,
        body,
        cookie,
    }
}

/// An authenticated admin POST straight against the surface.
async fn admin_post(
    engine: &Engine,
    origin: &str,
    cookie: &str,
    csrf_token: &str,
    path: &str,
    body: &Value,
) -> (StatusCode, Value, reqwest::header::HeaderMap) {
    let response = engine
        .client
        .post(format!("{}{}", engine.url, path))
        .header(ORIGIN, origin)
        .header(COOKIE, cookie)
        .header("X-CSRF-Token", csrf_token)
        .json(body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body: Value = response.json().await.unwrap();
    (status, body, headers)
}

/// `admin_post` with the wall time the surface took to answer, for the one
/// test that proves a replay skips key generation.
async fn timed_admin_post(
    engine: &Engine,
    origin: &str,
    cookie: &str,
    csrf_token: &str,
    path: &str,
    body: &Value,
) -> (StatusCode, Value, Duration) {
    let started = std::time::Instant::now();
    let (status, body, _) = admin_post(engine, origin, cookie, csrf_token, path, body).await;
    (status, body, started.elapsed())
}

/// Spawn an authenticated admin POST that owns everything it needs, so many can
/// run at once against the surface; `admin_post` borrows the engine and cannot.
fn spawn_admin_post(
    set: &mut JoinSet<(StatusCode, Value)>,
    engine: &Engine,
    origin: &'static str,
    cookie: &str,
    csrf_token: &str,
    path: &'static str,
    body: Value,
) {
    let client = engine.client.clone();
    let url = format!("{}{}", engine.url, path);
    let (cookie, csrf_token) = (cookie.to_owned(), csrf_token.to_owned());
    set.spawn(async move {
        let response = client
            .post(url)
            .header(ORIGIN, origin)
            .header(COOKIE, cookie)
            .header("X-CSRF-Token", csrf_token)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    });
}

fn session_of(setup: &Login) -> (String, String) {
    (
        setup
            .cookie
            .as_ref()
            .expect("login sets a session cookie")
            .clone(),
        setup.body["csrf_token"].as_str().unwrap().to_owned(),
    )
}

/// Deterministic audit event id for the actor/request/action triple, matching
/// the engine's closed derivation.
fn event_id(actor: &str, request: &str, action: &str) -> String {
    let digest = Sha256::digest(format!("{actor}\u{1f}{request}\u{1f}{action}").as_bytes());
    format!("evt-{}", URL_SAFE_NO_PAD.encode(digest))
}

/// Drive one engine to a formal administrator session.
async fn formal_session(dir: &FixtureDir, admin: &Value) -> (Engine, String, String, String) {
    let engine = fresh_engine(dir, admin, Some(INITIAL)).await;
    let setup = login(&engine, ORIGIN_INSECURE, INITIAL).await;
    assert_eq!(setup.status, StatusCode::OK);
    assert!(setup.body["password_setup_required"].as_bool().unwrap());
    let (cookie, csrf_token) = session_of(&setup);
    let admin_id = setup.body["admin_id"].as_str().unwrap().to_owned();
    let (status, body, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/set-password",
        &json!({"new_password": FORMAL}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let setup = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(setup.status, StatusCode::OK, "{}", setup.body);
    let (cookie, csrf_token) = session_of(&setup);
    (engine, cookie, csrf_token, admin_id)
}

// @proves AM-03 AM-04 AM-05
// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn admin_product_status_and_key_routes_follow_the_cas_and_one_time_key_contract() {
    let dir = FixtureDir::new();
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let (engine, cookie, csrf_token, actor) = formal_session(&dir, &admin).await;
    let intent = json!({"request_id": request_id(), "name": "Cas product"});
    let (status, created, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/create", &intent,
    ).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let product_id = created["receipt"]["product_id"].as_str().unwrap().to_owned();
    // Disable with the current versions.
    let disable = json!({
        "request_id": request_id(), "product_id": product_id,
        "expected_product_auth_version": created["receipt"]["product_auth_version"],
        "expected_product_key_version": created["receipt"]["product_key_version"],
        "expected_product_revision": created["receipt"]["product_revision"],
        "status": "disabled",
    });
    let (status, body, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/set-status", &disable,
    ).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["receipt"]["action"], "set-status");
    // The same intent replays as its committed receipt (AM-03), never a second mutation.
    let (status, replayed, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/set-status", &disable,
    ).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["receipt"]["request_id"], body["receipt"]["request_id"]);
    let mut changed = disable.clone();
    changed["status"] = json!("enabled");
    let (status, conflict, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/set-status", &changed,
    ).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["error"], "ADMIN_REQUEST_CONFLICT");
    // Recover a new key using the fresh revision.
    let recover = json!({
        "request_id": request_id(), "product_id": product_id,
        "expected_product_auth_version": body["receipt"]["product_auth_version"],
        "expected_product_key_version": body["receipt"]["product_key_version"],
        "expected_product_revision": body["receipt"]["product_revision"],
    });
    let (status, key, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &recover,
    ).await;
    assert_eq!(status, StatusCode::OK, "{key}");
    assert!(key["private_key_pem"].as_str().unwrap().starts_with("-----BEGIN PRIVATE KEY-----"));
    let prior_auth = body["receipt"]["product_auth_version"].as_str().unwrap().parse::<i64>().unwrap();
    assert_eq!(key["receipt"]["product_auth_version"], (prior_auth + 1).to_string());
    // A replay of the same intent returns only the receipt.
    let (status, replay, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &recover,
    ).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["receipt"]["request_id"], key["receipt"]["request_id"]);
    assert!(replay.get("private_key_pem").is_none());
    let mut changed = recover.clone();
    changed["expected_product_revision"] = key["receipt"]["product_revision"].clone();
    let (status, conflict, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &changed,
    ).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["error"], "ADMIN_REQUEST_CONFLICT");
    // Reauthenticate accepts the formal password and never extends the absolute window.
    let (status, proof, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/reauthenticate",
        &json!({"password": FORMAL}),
    ).await;
    assert_eq!(status, StatusCode::OK, "{proof}");
    assert_eq!(proof["ok"], true);
    let _ = actor;
    // Change-password verifies the current password and revokes this session.
    let (status, _, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/change-password",
        &json!({"password": FORMAL, "new_password": "rotated-formal-password-3"}),
    ).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/me", &Value::Null,
    ).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "every earlier session is revoked");
}

// @scenario admin-session-refresh@a81e34f69b46f2e7
#[tokio::test]
async fn a_live_admin_session_can_be_restored_after_page_reload() {
    let dir = FixtureDir::new();
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let (engine, cookie, login_csrf, _) = formal_session(&dir, &admin).await;
    let recovery = || engine.client.get(format!("{}/admin/v1/session-csrf", engine.url));
    let same_origin = || recovery().header("Sec-Fetch-Site", "same-origin").header(COOKIE, &cookie);
    for request in [recovery().header(COOKIE, &cookie), recovery().header(ORIGIN, "https://other.invalid").header(COOKIE, &cookie),
        recovery().header(ORIGIN, ORIGIN_INSECURE).header("Sec-Fetch-Site", "cross-site").header(COOKIE, &cookie)] {
        assert_eq!(request.send().await.unwrap().status(), StatusCode::FORBIDDEN);
    }
    let me = |token| admin_post(&engine, ORIGIN_INSECURE, &cookie, token, "/admin/v1/me", &Value::Null);
    let (status, before, _) = me(&login_csrf).await;
    assert_eq!(status, StatusCode::OK);
    // An existing session can have a random CSRF token from a previous engine build.
    let old_token = request_id();
    let stored_digest = Sha256::digest(old_token.as_bytes());
    Connection::open(dir.db_path()).unwrap()
        .execute("UPDATE admin_session SET csrf_digest = ?1", [stored_digest.as_slice()]).unwrap();
    assert_eq!(me(&old_token).await.0, StatusCode::OK);
    let header_only = || recovery().header("X-Anywhere-Admin-Session", "restore").header(COOKIE, &cookie);
    let (first, second) = tokio::join!(same_origin().send(), header_only().send());
    for response in [first.unwrap(), second.unwrap()] {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["Cache-Control"], "no-store");
        assert!(!response.headers().contains_key(reqwest::header::SET_COOKIE));
        assert_eq!(response.json::<Value>().await.unwrap()["csrf_token"], login_csrf);
    }
    assert_eq!(me(&old_token).await.0, StatusCode::FORBIDDEN);
    let (status, after, _) = me(&login_csrf).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(before["absolute_expires_at"], after["absolute_expires_at"]);
    let (status, _, _) = admin_post(&engine, ORIGIN_INSECURE, &cookie, &login_csrf, "/admin/v1/logout", &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(same_origin().send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(recovery().header("Sec-Fetch-Site", "same-origin").send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn initial_password_is_required_before_a_formal_password_exists() {
    let dir = FixtureDir::new();
    let outcome = start_engine(
        &dir,
        &json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true}),
        None,
        "admin.json",
    )
    .await;
    let message = outcome
        .err()
        .expect("a fresh database without an initial password must refuse to start");
    assert!(
        message.to_lowercase().contains("initial"),
        "failure must explain the missing initial password: {message}"
    );
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn restricted_setup_rotates_to_a_formal_password_and_issues_one_time_keys() {
    let dir = FixtureDir::new();
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let (engine, cookie, csrf_token, admin_id) = formal_session(&dir, &admin).await;

    // One-time delivery: the first success carries the key, retries do not.
    let request = request_id();
    let (status, first, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request, "name": "SaaS <b>bold</b> product"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let product_id = first["receipt"]["product_id"].as_str().unwrap().to_owned();
    assert!(
        first["private_key_pem"]
            .as_str()
            .unwrap()
            .contains("PRIVATE KEY")
    );
    assert_eq!(first["receipt"]["result_code"], "OK");
    assert_eq!(first["receipt"]["delivery"], "first_response_only");

    let (status, replay, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request, "name": "SaaS <b>bold</b> product"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert!(
        replay.get("private_key_pem").is_none(),
        "replays never re-deliver"
    );
    assert_eq!(replay["receipt"]["product_id"], product_id.as_str());

    // A divergent retry under the same request id is a conflict, not a second product.
    let (status, conflict, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request, "name": "Different name"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"], "ADMIN_REQUEST_CONFLICT");

    // The receipt lookup answers without any secret material.
    let (status, receipt, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/requests/get",
        &json!({"request_id": request}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert!(receipt.get("private_key_pem").is_none());
    assert_eq!(receipt["receipt"]["product_id"], product_id.as_str());

    // The product page shows the dynamic name as data, with the key fingerprint.
    let (status, page, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/list",
        &json!({"cursor": null, "limit": 25}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["name"], "SaaS <b>bold</b> product");
    assert_eq!(items[0]["status"], "enabled");
    assert!(items[0]["enabled"].as_bool().unwrap());
    assert!(
        items[0]["public_key_fingerprint"]
            .as_str()
            .unwrap()
            .starts_with("sha256-spki-der:")
    );
    assert_eq!(page["next_cursor"], Value::Null);

    // The audit page carries the closed non-secret field set only.
    let (status, audit, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/audit/list",
        &json!({"cursor": null, "limit": 25}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{audit}");
    let events = audit["items"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["action"], "create");
    assert_eq!(event["actor_id"], admin_id.as_str());
    assert_eq!(event["target_product_id"], product_id.as_str());
    assert_eq!(event["request_id"], request.as_str());
    assert_eq!(event["result_code"], "OK");
    let serialized = serde_json::to_string(event).unwrap();
    assert!(!serialized.contains("PRIVATE KEY"));
    assert!(!serialized.to_lowercase().contains("password"));

    // AM-05: an audit write failure rolls the product change back in full.
    let sabotaged = request_id();
    let audit_row = event_id(&admin_id, &sabotaged, "create");
    let path = engine.db_path.clone();
    spawn_blocking(move || {
        let connection = Connection::open(path).unwrap();
        connection.busy_timeout(Duration::from_secs(10)).unwrap();
        connection
            .execute(
                "INSERT INTO admin_audit (event_id, actor_id, action, target_product_id,
                    request_id, expected_auth_version, expected_key_version,
                    actual_auth_version, actual_key_version, occurred_at, result_code)
                 VALUES (?1, 'fixture', 'create', NULL, NULL, NULL, NULL, NULL, NULL,
                     unixepoch('subsec'), 'OK')",
                [&audit_row],
            )
            .unwrap();
    })
    .await
    .unwrap();
    let (status, failed, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": sabotaged, "name": "Rolled back product"}),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{failed}");
    assert_eq!(failed["error"], "ADMIN_AUDIT_UNAVAILABLE");
    let (status, page, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/list",
        &json!({"cursor": null, "limit": 25}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        page["items"].as_array().unwrap().len(),
        1,
        "product rolled back"
    );
    let (status, missing, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/requests/get",
        &json!({"request_id": sabotaged}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");

    // Restart: committed facts and the formal password survive; sessions are
    // governed by their deadlines, not by process restarts.
    let _ = engine.stop().await;
    let engine = restart_engine(&dir, &admin, Some(INITIAL)).await;
    let again = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(again.status, StatusCode::OK, "{}", again.body);
    assert!(!again.body["password_setup_required"].as_bool().unwrap());

    // A changed env initial password never overrides the formal verifier.
    let _ = engine.stop().await;
    let engine = restart_engine(&dir, &admin, Some("other-env-password-3")).await;
    let wrong = login(&engine, ORIGIN_INSECURE, "other-env-password-3").await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED, "{}", wrong.body);
    let formal = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(formal.status, StatusCode::OK, "{}", formal.body);
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn restricted_session_may_only_set_the_formal_password() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let engine = fresh_engine(&dir, &admin, Some(INITIAL)).await;
    let setup = login(&engine, ORIGIN_INSECURE, INITIAL).await;
    assert_eq!(setup.status, StatusCode::OK, "{}", setup.body);
    assert!(setup.body["password_setup_required"].as_bool().unwrap());
    let (cookie, csrf_token) = session_of(&setup);

    // Every management action outside the setup form is refused while pending.
    for path in [
        "/admin/v1/products/create",
        "/admin/v1/products/list",
        "/admin/v1/audit/list",
        "/admin/v1/requests/get",
    ] {
        let body = match path {
            "/admin/v1/products/create" => json!({"request_id": request_id(), "name": "blocked"}),
            "/admin/v1/requests/get" => json!({"request_id": request_id()}),
            _ => json!({"cursor": null, "limit": 25}),
        };
        let (status, answer, _) =
            admin_post(&engine, ORIGIN_INSECURE, &cookie, &csrf_token, path, &body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {answer}");
        assert_eq!(answer["error"], "ADMIN_PASSWORD_SETUP_REQUIRED", "{path}");
    }

    // Reusing the initial password as the formal one is refused.
    let (status, same, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/set-password",
        &json!({"new_password": INITIAL}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{same}");
    assert_eq!(same["error"], "ADMIN_INVALID_PASSWORD");

    let (status, short, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/set-password",
        &json!({"new_password": "short"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{short}");
    assert_eq!(short["error"], "ADMIN_INVALID_PASSWORD");

    // Setup succeeds, clears the cookie and revokes the restricted session.
    let (status, done, headers) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/set-password",
        &json!({"new_password": FORMAL}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(done["ok"], true);
    let cleared = headers
        .get_all("set-cookie")
        .iter()
        .any(|value| value.to_str().unwrap().contains("Max-Age=0"));

    let (status, stale, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/me",
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{stale}");
    assert!(cleared, "setup must clear the session cookie");

    // The initial password is dead; the formal password signs in.
    let repeat = login(&engine, ORIGIN_INSECURE, INITIAL).await;
    assert_eq!(repeat.status, StatusCode::UNAUTHORIZED, "{}", repeat.body);
    let formal = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(formal.status, StatusCode::OK, "{}", formal.body);
    assert!(!formal.body["password_setup_required"].as_bool().unwrap());
    assert_eq!(formal.body["username"], "admin");

    // Wrong passwords never reveal which part failed.
    let wrong = login(&engine, ORIGIN_INSECURE, "formal-password-3").await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    assert_eq!(wrong.body["error"], "ADMIN_UNAUTHORIZED");
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn offline_empty_hash_reset_keeps_the_account_and_requires_the_initial_password() {
    let dir = FixtureDir::new();
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let (engine, old_cookie, old_csrf, _admin_id) = formal_session(&dir, &admin).await;
    let _ = engine.stop().await;

    for empty in ["empty", "null"] {
        let statement = if empty == "null" {
            "UPDATE admin_account SET password_hash = NULL"
        } else {
            "UPDATE admin_account SET password_hash = ''"
        };
        let path = dir.db_path();
        spawn_blocking(move || {
            let connection = Connection::open(path).unwrap();
            connection.busy_timeout(Duration::from_secs(10)).unwrap();
            connection.execute(statement, []).unwrap();
        })
        .await
        .unwrap();
        let engine = restart_engine(&dir, &admin, Some(INITIAL)).await;

        // The old formal password is gone, the old session is revoked, and the
        // account is back to setup.
        let stale = login(&engine, ORIGIN_INSECURE, FORMAL).await;
        assert_eq!(stale.status, StatusCode::UNAUTHORIZED, "{empty}");
        let (status, revoked, _) = admin_post(
            &engine,
            ORIGIN_INSECURE,
            &old_cookie,
            &old_csrf,
            "/admin/v1/me",
            &json!({}),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{revoked}: reset revokes sessions"
        );
        let setup = login(&engine, ORIGIN_INSECURE, INITIAL).await;
        assert_eq!(setup.status, StatusCode::OK, "{empty}");
        assert!(setup.body["password_setup_required"].as_bool().unwrap());
        let (fresh_cookie, fresh_csrf) = session_of(&setup);
        let (status, me, _) = admin_post(
            &engine,
            ORIGIN_INSECURE,
            &fresh_cookie,
            &fresh_csrf,
            "/admin/v1/me",
            &json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{me}");
        let (status, _done, _) = admin_post(
            &engine,
            ORIGIN_INSECURE,
            &fresh_cookie,
            &fresh_csrf,
            "/admin/v1/set-password",
            &json!({"new_password": FORMAL}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let _ = engine.stop().await;
    }

    // Missing configuration is never a reset instruction: the formal account
    // keeps working while the operator has not cleared the hash.
    let engine = restart_engine(&dir, &admin, None).await;
    let formal = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(formal.status, StatusCode::OK, "{}", formal.body);
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn transport_gates_reject_unsafe_admin_requests() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let (engine, cookie, csrf_token, _admin_id) = formal_session(&dir, &admin).await;
    let origin = ORIGIN_INSECURE;
    let path = format!("{}/admin/v1/me", engine.url);

    // Origin is mandatory and exact on POST.
    let response = engine
        .client
        .post(&path)
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", csrf_token.as_str())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_ORIGIN_REJECTED"
    );

    let response = engine
        .client
        .post(&path)
        .header(ORIGIN, "http://elsewhere.fixture")
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", csrf_token.as_str())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_ORIGIN_REJECTED"
    );

    // Only JSON bodies speak the admin protocol.
    let response = engine
        .client
        .post(&path)
        .header(ORIGIN, origin)
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", csrf_token.as_str())
        .header(CONTENT_TYPE, "text/plain")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_JSON_REQUIRED"
    );

    // CSRF is mandatory.
    let response = engine
        .client
        .post(&path)
        .header(ORIGIN, origin)
        .header(COOKIE, cookie.as_str())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_CSRF_REJECTED"
    );

    let response = engine
        .client
        .post(&path)
        .header(ORIGIN, origin)
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", "0".repeat(43))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_CSRF_REJECTED"
    );

    // An untrusted peer may not assert proxy TLS headers at all.
    let response = engine
        .client
        .post(&path)
        .header(ORIGIN, origin)
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", csrf_token.as_str())
        .header("X-Forwarded-Proto", "https")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "untrusted proxy assertion"
    );
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_TLS_REQUIRED"
    );

    // Oversized administration bodies are refused before parsing.
    let response = engine
        .client
        .post(format!("{}/admin/v1/products/create", engine.url))
        .header(ORIGIN, origin)
        .header(COOKIE, cookie.as_str())
        .header("X-CSRF-Token", csrf_token.as_str())
        .header(CONTENT_TYPE, "application/json")
        .body(format!("{{\"name\":\"{}\"}}", "x".repeat(40_000)))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_INVALID_ARGUMENT"
    );

    // A forged administrator cookie is just an unauthenticated stranger.
    let token = csrf(&engine, origin).await;
    let response = engine
        .client
        .post(format!("{}/admin/v1/products/list", engine.url))
        .header(ORIGIN, origin)
        .header("X-CSRF-Token", token)
        .header(COOKIE, "anywhere_admin_dev=attacker-forged-token")
        .json(&json!({"cursor": null, "limit": 25}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_UNAUTHORIZED"
    );

    // Anonymous registration stays closed in the administration form.
    let response = engine
        .client
        .post(format!("{}/v1/products", engine.url))
        .json(&json!({"name": "anonymous"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn trusted_proxy_asserts_https_and_selects_the_production_cookie() {
    let admin = json!({
        "origin": ORIGIN_SECURE,
        "trusted_proxy_cidrs": ["127.0.0.1/32"],
    });
    let dir = FixtureDir::new();
    let engine = fresh_engine(&dir, &admin, Some(INITIAL)).await;

    // A plain HTTP request against an HTTPS origin is never upgraded: not even
    // the pre-login token is issued without the declared TLS.
    let plain = engine
        .client
        .get(format!("{}/admin/v1/csrf", engine.url))
        .header(ORIGIN, ORIGIN_SECURE)
        .send()
        .await
        .unwrap();
    assert_eq!(plain.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        plain.json::<Value>().await.unwrap()["error"],
        "ADMIN_TLS_REQUIRED"
    );

    let response = engine
        .client
        .post(format!("{}/admin/v1/login", engine.url))
        .header(ORIGIN, ORIGIN_SECURE)
        .header("X-CSRF-Token", "0".repeat(43))
        .json(&login_body(INITIAL))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"],
        "ADMIN_TLS_REQUIRED"
    );

    // Only the trusted loopback proxy may assert https; the production cookie follows.
    let trusted = engine
        .client
        .get(format!("{}/admin/v1/csrf", engine.url))
        .header(ORIGIN, ORIGIN_SECURE)
        .header("X-Forwarded-Proto", "https")
        .send()
        .await
        .unwrap();
    assert_eq!(trusted.status(), StatusCode::OK, "trusted proxy csrf");
    let token = trusted.json::<Value>().await.unwrap()["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = engine
        .client
        .post(format!("{}/admin/v1/login", engine.url))
        .header(ORIGIN, ORIGIN_SECURE)
        .header("X-Forwarded-Proto", "https")
        .header("X-CSRF-Token", token)
        .json(&login_body(INITIAL))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.json::<Value>().await.unwrap()
    );
    let cookie = response
        .headers()
        .get_all("set-cookie")
        .iter()
        .map(|value| value.to_str().unwrap().to_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(cookie.contains("__Host-anywhere_admin="), "{cookie}");
    assert!(cookie.contains("Secure"), "{cookie}");
    assert!(cookie.contains("HttpOnly"), "{cookie}");
    assert!(cookie.contains("SameSite=Strict"), "{cookie}");
    assert!(cookie.contains("Path=/"), "{cookie}");
    assert!(!cookie.contains("Domain"), "{cookie}");

    // Duplicate safety headers are rejected before any session work.
    let (status, body) = raw_duplicate_header_probe(engine.url.as_str()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "ADMIN_TLS_REQUIRED");
    let _ = engine.stop().await;
}

/// A raw HTTP conversation that reqwest cannot express: two identical
/// `X-Forwarded-Proto` headers on one request.
async fn raw_duplicate_header_probe(url: &str) -> (StatusCode, Value) {
    let authority = url.trim_start_matches("http://");
    let mut stream = TcpStream::connect(authority).await.unwrap();
    let request = format!(
        "POST /admin/v1/me HTTP/1.1\r\nHost: {authority}\r\nOrigin: {ORIGIN_SECURE}\r\n\
         X-Forwarded-Proto: https\r\nX-Forwarded-Proto: https\r\nContent-Type: application/json\r\n\
         Content-Length: 2\r\nConnection: close\r\n\r\n{{}}"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let text = String::from_utf8_lossy(&response).to_string();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap();
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (
        StatusCode::from_u16(status).unwrap(),
        serde_json::from_str(&body).unwrap_or(Value::Null),
    )
}

/// A raw HTTP conversation that reqwest cannot express: a request target
/// containing literal `..` segments.
async fn raw_traversal_probe(url: &str) -> (StatusCode, ()) {
    let authority = url.trim_start_matches("http://");
    let mut stream = TcpStream::connect(authority).await.unwrap();
    let request = format!(
        "GET /admin/../../engine.db HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let text = String::from_utf8_lossy(&response).to_string();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap();
    (StatusCode::from_u16(status).unwrap(), ())
}

// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn the_login_window_is_one_shared_bounded_budget() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let engine = fresh_engine(&dir, &admin, Some(INITIAL)).await;
    for _ in 0..5 {
        let wrong = login(&engine, ORIGIN_INSECURE, "wrong-password-1").await;
        assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    }
    // The sixth attempt inside the window is limited, even with the right password.
    let limited = login(&engine, ORIGIN_INSECURE, INITIAL).await;
    assert_eq!(
        limited.status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        limited.body
    );
    assert_eq!(limited.body["error"], "ADMIN_RATE_LIMITED");
}

// @proves AM-02
// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn reauthenticate_and_change_password_spend_the_shared_login_window() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    // The last step of `formal_session` is a successful login, which resets the
    // window, so the budget below starts from zero.
    let (engine, cookie, csrf_token, _) = formal_session(&dir, &admin).await;
    let reauth = |password: &str| json!({"password": password});
    // An authenticated session is no licence for unlimited guesses at the real
    // verifier: five wrong answers are spent like any login attempt (A11-MINOR-1).
    for _ in 0..5 {
        let (status, body, _) = admin_post(
            &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/reauthenticate",
            &reauth("wrong-password-1"),
        ).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"], "ADMIN_INVALID_ARGUMENT");
    }
    // The sixth is refused before any verification, even with the right password,
    // and carries the same code the login route uses.
    let (status, limited, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/reauthenticate", &reauth(FORMAL),
    ).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{limited}");
    assert_eq!(limited["error"], "ADMIN_RATE_LIMITED");

    // change-password draws on the same budget: reauthenticate spent it all, so
    // a correct current password here is still refused and no change is made.
    let (status, limited, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/change-password",
        &json!({"password": FORMAL, "new_password": "another-formal-password-4"}),
    ).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{limited}");
    assert_eq!(limited["error"], "ADMIN_RATE_LIMITED");
    // The formal password is unchanged: the session is still live.
    let (status, _, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/me", &Value::Null,
    ).await;
    assert_eq!(status, StatusCode::OK, "a refused change-password revokes nothing");
}

// @proves AM-02
// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn change_password_alone_is_limited_after_the_login_attempts() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let (engine, cookie, csrf_token, _) = formal_session(&dir, &admin).await;
    for _ in 0..5 {
        let (status, body, _) = admin_post(
            &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/change-password",
            &json!({"password": "wrong-password-1", "new_password": "another-formal-password-4"}),
        ).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "ADMIN_INVALID_PASSWORD");
    }
    let (status, limited, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/change-password",
        &json!({"password": FORMAL, "new_password": "another-formal-password-4"}),
    ).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{limited}");
    assert_eq!(limited["error"], "ADMIN_RATE_LIMITED");
    // The refused change never rotated the verifier or revoked the session.
    let (status, _, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/me", &Value::Null,
    ).await;
    assert_eq!(status, StatusCode::OK);
}

// @proves AM-03 AM-04
// @scenario admin-management-auth-receipts@a959f4e78859ee03
#[tokio::test]
async fn a_replayed_recover_key_is_answered_before_any_key_is_generated() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let (engine, cookie, csrf_token, _) = formal_session(&dir, &admin).await;
    let (status, created, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/create",
        &json!({"request_id": request_id(), "name": "Replay product"}),
    ).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let recover = json!({
        "request_id": request_id(),
        "product_id": created["receipt"]["product_id"],
        "expected_product_auth_version": created["receipt"]["product_auth_version"],
        "expected_product_key_version": created["receipt"]["product_key_version"],
        "expected_product_revision": created["receipt"]["product_revision"],
    });
    // The first answer pays for an RSA-2048 and takes a key slot (A11-MINOR-2).
    let (status, first, first_took) = timed_admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &recover,
    ).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert!(first["private_key_pem"].as_str().unwrap().starts_with("-----BEGIN PRIVATE KEY-----"));
    // The same intent replayed is answered from the committed receipt alone: no
    // RSA, no slot. Measured relative to the generating answer so machine load
    // cannot decide it.
    let (status, replay, replay_took) = timed_admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &recover,
    ).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert!(replay.get("private_key_pem").is_none(), "a replay never delivers a key");
    assert_eq!(replay["receipt"], first["receipt"], "the committed receipt is returned as-is");
    assert!(
        replay_took.as_secs_f64() * 8.0 < first_took.as_secs_f64(),
        "replay ({replay_took:?}) should skip the RSA the first answer paid for ({first_took:?})"
    );
    // The structural proof, which does not depend on how long a key takes: only
    // two keys may generate at once (MAX_PARALLEL_KEYS). Before the pre-check,
    // six concurrent replays of this very intent answered 2×200 and 4×503 — the
    // two slots held by useless generation, the rest refused. Replays that skip
    // generation never contend for a slot, so all six answer from the receipt.
    let mut set = JoinSet::new();
    for _ in 0..6 {
        spawn_admin_post(
            &mut set, &engine, ORIGIN_INSECURE, &cookie, &csrf_token,
            "/admin/v1/products/recover-key", recover.clone(),
        );
    }
    let mut answered = 0;
    while let Some(joined) = set.join_next().await {
        let (status, body) = joined.unwrap();
        assert_eq!(status, StatusCode::OK, "concurrent replay: {body}");
        assert_eq!(body["receipt"], first["receipt"], "concurrent replay");
        assert!(body.get("private_key_pem").is_none(), "concurrent replay");
        answered += 1;
    }
    assert_eq!(answered, 6, "every concurrent replay is answered, none refused for a slot");
    // A divergent intent under the same request id is still the Store's conflict:
    // the pre-check only short-circuits an exact replay.
    let mut diverged = recover.clone();
    diverged["expected_product_revision"] = first["receipt"]["product_revision"].clone();
    let (status, conflict, _) = admin_post(
        &engine, ORIGIN_INSECURE, &cookie, &csrf_token, "/admin/v1/products/recover-key", &diverged,
    ).await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"], "ADMIN_REQUEST_CONFLICT");
}

// @scenario admin-static-surface@514eb767ff924ced
#[tokio::test]
async fn static_surface_serves_only_whitelisted_assets() {
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let engine = fresh_engine(&dir, &admin, Some(INITIAL)).await;

    let page = engine
        .client
        .get(format!("{}/admin", engine.url))
        .send()
        .await
        .unwrap();
    assert_eq!(page.status(), StatusCode::OK);
    let headers = page.headers().clone();
    let html = page.text().await.unwrap();
    assert!(html.contains("/admin/assets/admin.js"), "{html}");
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    let csp = headers["content-security-policy"].to_str().unwrap();
    assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
    assert!(!csp.contains("unsafe-inline"), "{csp}");
    assert!(!csp.contains("unsafe-eval"), "{csp}");

    for path in ["/admin", "/admin/"] {
        let page = engine
            .client
            .get(format!("{}{}", engine.url, path))
            .send()
            .await
            .unwrap();
        assert_eq!(page.status(), StatusCode::OK, "{path}");
        assert!(
            page.text()
                .await
                .unwrap()
                .contains("/admin/assets/admin.js"),
            "{path}"
        );
    }

    for (path, kind) in [
        ("/admin/assets/admin.js", "javascript"),
        ("/admin/assets/admin.css", "css"),
    ] {
        let asset = engine
            .client
            .get(format!("{}{}", engine.url, path))
            .send()
            .await
            .unwrap();
        assert_eq!(asset.status(), StatusCode::OK, "{path}");
        assert_eq!(asset.headers()["cache-control"], "no-store", "{path}");
        assert_eq!(
            asset.headers()["x-content-type-options"],
            "nosniff",
            "{path}"
        );
        let mime = asset.headers()["content-type"].to_str().unwrap();
        assert!(mime.contains(kind), "{path}: {mime}");
        assert!(asset.bytes().await.unwrap().len() > 0);
    }

    for path in [
        "/admin/assets",
        "/admin/assets/",
        "/admin/assets/admin.js/",
        "/admin/assets/..%2f..%2fengine.db",
        "/admin/nonexistent",
        "/admin/v1",
    ] {
        let response = engine
            .client
            .get(format!("{}{}", engine.url, path))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            response.headers()["x-content-type-options"],
            "nosniff",
            "{path}"
        );
    }

    // A hand-rolled client can send the dotted traversal verbatim; the raw
    // request target never reaches a whitelisted asset.
    let (status, _) = raw_traversal_probe(engine.url.as_str()).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "directory traversal");

    // Anything outside the administration namespace stays on the ordinary
    // engine surface (here: a plain 404 without the admin security headers).
    let response = engine
        .client
        .get(format!("{}/console", engine.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // The console API is closed for unknown operations and methods.
    let token = csrf(&engine, ORIGIN_INSECURE).await;
    let (status, body, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        "anywhere_admin_dev=whatever",
        &token,
        "/admin/v1/unknown",
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let response = engine
        .client
        .post(format!("{}/admin", engine.url))
        .header(ORIGIN, ORIGIN_INSECURE)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = engine
        .client
        .post(format!("{}/admin/assets/admin.js", engine.url))
        .header(ORIGIN, ORIGIN_INSECURE)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

// @scenario saas-admin-ws-http-mcp@d240bb73aa3de438
#[tokio::test]
async fn saas_admin_setup_create_and_recovery_contract_holds() {
    // The SaaS narrative's administrator part: setup, one-time key delivery,
    // anonymous registration refusal, and admin/product credential isolation.
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});
    let dir = FixtureDir::new();
    let engine = fresh_engine(&dir, &admin, Some(INITIAL)).await;

    let setup = login(&engine, ORIGIN_INSECURE, INITIAL).await;
    assert_eq!(setup.status, StatusCode::OK);
    assert!(setup.body["password_setup_required"].as_bool().unwrap());
    let (cookie, csrf_token) = session_of(&setup);

    // The restricted session cannot create products (AM-01).
    let (status, blocked, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request_id(), "name": "premature"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{blocked}");
    assert_eq!(blocked["error"], "ADMIN_PASSWORD_SETUP_REQUIRED");

    let (status, done, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/set-password",
        &json!({"new_password": FORMAL}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{done}");

    let formal = login(&engine, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(formal.status, StatusCode::OK);
    let (cookie, csrf_token) = session_of(&formal);

    let request = request_id();
    let (status, created, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request, "name": "SaaS fixture"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert!(
        created["private_key_pem"]
            .as_str()
            .unwrap()
            .contains("PRIVATE KEY")
    );
    let product_id = created["receipt"]["product_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Losing the response is safe: the same request id returns the receipt only.
    let (status, receipt, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/create",
        &json!({"request_id": request, "name": "SaaS fixture"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert!(receipt.get("private_key_pem").is_none());
    assert_eq!(receipt["receipt"]["product_id"], product_id.as_str());

    // No second product appeared.
    let (status, page, _) = admin_post(
        &engine,
        ORIGIN_INSECURE,
        &cookie,
        &csrf_token,
        "/admin/v1/products/list",
        &json!({"cursor": null, "limit": 25}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    let _ = engine.stop().await;
}

// Silence the unused-write import when assertion paths evolve.
#[allow(unused)]
fn _touch() {
    let _ = std::io::stdout().write(&[]);
}
