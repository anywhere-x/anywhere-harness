//! `POST /v1/products/rotate-key` (CF-16, SK-09). A product rotates its own signing key with
//! its current business JWT over the real HTTP surface.
//!
//! What is locked here:
//! * the first successful response is the only private-key delivery;
//! * a retry of the same intent is answered with its durable, non-secret receipt, delivers no
//!   key and never advances the key version again. The receipt answers only to the versions
//!   the executed request declared (AM-03: one request number, one intent): the same number
//!   naming different expected versions is a conflict, not a replay;
//! * a new intent against versions that are no longer current is a conflict that writes
//!   nothing: the rotation is one Store compare-and-set (`product_rotate_cas`), reached
//!   through `commit_rotation` in `identity/rotate.rs`;
//! * the old private key stops authenticating at once, and the new one works;
//! * only the key version and the record revision advance: the auth generation, the name,
//!   the status and an already accepted session all survive.
//!
//! The receipt is exactly the closed `receipt` of `admin.schema.json`: a retry carries the
//! same fields as the first delivery, and `private_key_pem` is absent from it.

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;

use std::{process::Stdio, time::Duration};

use rsa::{Pkcs1v15Sign, RsaPrivateKey, RsaPublicKey, pkcs8::DecodePrivateKey};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{io::{AsyncBufReadExt, BufReader}, process::Command, time::timeout};

const BUDGET: Duration = Duration::from_secs(60);
const PRODUCT: &str = "rotate-fixture";

struct Engine {
    _dir: tempfile::TempDir,
    child: tokio::process::Child,
    url: String,
    client: reqwest::Client,
    db: std::path::PathBuf,
}

impl Engine {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("rotate.db");
        let config = dir.path().join("engine.json");
        std::fs::write(
            &config,
            json!({
                "server": {"deployment_mode": "single", "host": "127.0.0.1", "port": 0},
                "components": {
                    "store": {"type": "sqlite", "config": {"path": database}},
                    "message_bus": {"type": "in_process"},
                },
                "auth": {"allow_product_registration": true},
            })
            .to_string(),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
            .env_clear().envs(fixture_environment::system_environment())
            .current_dir(dir.path())
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let mut announced = String::new();
        timeout(
            BUDGET,
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut announced),
        )
        .await
        .unwrap()
        .unwrap();
        let url = announced
            .trim_end()
            .strip_prefix("Engine started: ")
            .expect("Engine listener announcement")
            .to_owned();
        let client = reqwest::Client::builder().no_proxy().pool_max_idle_per_host(0).timeout(BUDGET).build().unwrap();
        Self { _dir: dir, child, url, client, db: database }
    }

    async fn register(&self) -> RsaPrivateKey {
        let registered: Value = self
            .client
            .post(format!("{}/v1/products", self.url))
            .json(&json!({"product_id": PRODUCT, "name": "Rotation fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(registered["product_id"], PRODUCT);
        RsaPrivateKey::from_pkcs8_pem(registered["private_key_pem"].as_str().unwrap()).unwrap()
    }

    /// Signs a business JWT that declares the given auth and key versions.
    fn token(&self, key: &RsaPrivateKey, auth: u64, key_version: u64) -> String {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = URL_SAFE_NO_PAD.encode(
            json!({
                "iss": PRODUCT, "aud": "anywhere-engine", "iat": now, "exp": now + 300,
                "product_auth_version": auth.to_string(),
                "product_key_version": key_version.to_string(),
            })
            .to_string(),
        );
        let signed = format!("{header}.{claims}");
        let signature = key
            .sign(Pkcs1v15Sign::new::<Sha256>(), &Sha256::digest(signed.as_bytes()))
            .unwrap();
        format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    async fn rotate(&self, token: &str, body: Value) -> (reqwest::StatusCode, Value) {
        let response = self
            .client
            .post(format!("{}/v1/products/rotate-key", self.url))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    }

    fn rotation(&self, request_id: &str, auth: u64, key: u64, revision: u64) -> Value {
        json!({
            "request_id": request_id,
            "expected_product_auth_version": auth.to_string(),
            "expected_product_key_version": key.to_string(),
            "expected_product_revision": revision.to_string(),
        })
    }

    /// `(auth, key, revision, status, name, public_key_pem)` straight from the durable row.
    fn product(&self) -> (i64, i64, i64, String, String, String) {
        let db = rusqlite::Connection::open(&self.db).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db.query_row(
            "SELECT product_auth_version, product_key_version, product_revision, status, name, public_key_pem
             FROM products WHERE id = ?1",
            [PRODUCT],
            |row| {
                Ok((
                    row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?,
                ))
            },
        )
        .unwrap()
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// `GET /v1/product-identity` with a probe is the cheapest authenticated read: it proves a key
/// is still the product's current signing key without creating any session.
async fn identity_accepts(engine: &Engine, token: &str) -> bool {
    let response = engine
        .client
        .get(format!("{}/v1/product-identity", engine.url))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    response.status().is_success()
}

fn public_pem(key: &RsaPrivateKey) -> String {
    use rsa::pkcs8::{EncodePublicKey, LineEnding};
    RsaPublicKey::from(key).to_public_key_pem(LineEnding::LF).unwrap()
}

// @proves CF-16 SK-09 DI-03
// @scenario deployment-identity-probe@0c12aadc902f412e
#[tokio::test]
async fn rotate_key_delivers_the_new_key_once_and_answers_a_repeat_with_its_receipt() {
    let engine = Engine::start().await;
    let original = engine.register().await;
    assert_eq!(engine.product().0..=engine.product().2, 1..=1);

    // The route exists and answers the contract's mutation vocabulary, not NOT_FOUND.
    let first = engine
        .rotate(&engine.token(&original, 1, 1), engine.rotation("intent-1", 1, 1, 1))
        .await;
    let (status, body) = first;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    let receipt = &body["receipt"];
    assert_eq!(receipt["request_id"], "intent-1");
    assert_eq!(receipt["action"], "rotate-key");
    assert_eq!(receipt["product_id"], PRODUCT);
    assert_eq!(receipt["result_code"], "OK");
    assert_eq!(receipt["product_auth_version"], "1", "rotation keeps the auth generation");
    assert_eq!(receipt["product_key_version"], "2");
    assert_eq!(receipt["product_revision"], "2");
    assert_eq!(receipt["delivery"], "first_response_only");
    let delivered = body["private_key_pem"].as_str().expect("the first response carries the key");
    let new_key = RsaPrivateKey::from_pkcs8_pem(delivered).expect("a PKCS#8 private key");

    // The durable row holds the public half of exactly the key that was delivered.
    let (auth, key, revision, status, name, stored_pem) = engine.product();
    assert_eq!((auth, key, revision), (1, 2, 2));
    assert_eq!(status, "enabled");
    assert_eq!(name, "Rotation fixture");
    assert_eq!(stored_pem, public_pem(&new_key));

    // The old private key is dead at once; the new one is the product's signing key.
    let (status, _) = engine
        .rotate(&engine.token(&original, 1, 1), engine.rotation("intent-2", 1, 2, 2))
        .await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED, "an old key signs nothing any more");
    let new_token = engine.token(&new_key, 1, 2);
    assert!(identity_accepts(&engine, &new_token).await, "the new key is current");

    // The receipt is kept whole: a retry must answer with exactly this object.
    let first_receipt = receipt.clone();

    // A retry of the same intent that lost its first response: the caller re-sends the
    // original body (the versions it declared before the rotation) under the key it did
    // receive. It is answered with the committed receipt, not with a conflict.
    let (repeat_status, repeat) = engine
        .rotate(&new_token, engine.rotation("intent-1", 1, 1, 1))
        .await;
    assert_eq!(repeat_status, reqwest::StatusCode::OK, "{repeat}");
    assert_eq!(repeat, json!({"receipt": first_receipt}), "the retry carries the receipt and nothing else");
    assert!(repeat.get("private_key_pem").is_none(), "a retry never carries a key");
    let after = engine.product();
    assert_eq!(
        (after.0, after.1, after.2),
        (1, 2, 2),
        "a replayed intent leaves the product exactly where it was"
    );
    assert_eq!(after.5, public_pem(&new_key), "the replay stored no key of its own");

    // AM-03: one request number answers for exactly one declared intent. The receipt
    // is matched together with the versions the executed request declared, so the same
    // number naming the now-current versions (1, 2, 2) instead of the declared ones
    // (1, 1, 1) is a different intent: a conflict, never a replay, even though the
    // credential is still current and a fresh write would have matched the row.
    let (status, body) = engine
        .rotate(&new_token, engine.rotation("intent-1", 1, 2, 2))
        .await;
    assert_eq!(status, reqwest::StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "ADMIN_REQUEST_CONFLICT");
    assert!(body.get("receipt").is_none() && body.get("private_key_pem").is_none(), "{body}");
    assert_eq!(
        (engine.product().0, engine.product().1, engine.product().2),
        (1, 2, 2),
        "the key version did not move again"
    );
    // The refused retry borrowed nothing: the intent still replays under its own declaration.
    let (status, body) = engine
        .rotate(&new_token, engine.rotation("intent-1", 1, 1, 1))
        .await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    assert_eq!(body, json!({"receipt": first_receipt}));

    // A new intent against versions that are no longer current is the real conflict: nothing
    // is written and neither a key nor a receipt is delivered.
    let (status, body) = engine
        .rotate(&new_token, engine.rotation("intent-stale", 1, 1, 1))
        .await;
    assert_eq!(status, reqwest::StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "ADMIN_REQUEST_CONFLICT");
    assert!(body.get("receipt").is_none() && body.get("private_key_pem").is_none(), "{body}");
    assert_eq!(
        (engine.product().0, engine.product().1, engine.product().2),
        (1, 2, 2),
        "a conflicted intent leaves the product exactly where it was"
    );
    // The new key is still the signing key: nothing was rotated behind any of the above.
    assert!(identity_accepts(&engine, &new_token).await);
}

// @proves CF-16 DI-03
#[tokio::test]
async fn rotate_key_requires_the_products_own_current_jwt_and_matching_versions() {
    let engine = Engine::start().await;
    let key = engine.register().await;

    // No credentials, a wrong signer, and a probe-shaped token are all unauthorized.
    let anonymous = engine.client.post(format!("{}/v1/products/rotate-key", engine.url));
    let response = anonymous
        .json(&engine.rotation("anonymous", 1, 1, 1))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    let outsider = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let (status, _) = engine
        .rotate(&engine.token(&outsider, 1, 1), engine.rotation("outsider", 1, 1, 1))
        .await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(engine.product().0..=engine.product().2, 1..=1, "nothing was rotated");

    // A malformed body, and versions that are not canonical positive decimals.
    let token = engine.token(&key, 1, 1);
    let leading_zero = json!({
        "request_id": "x", "expected_product_auth_version": "01",
        "expected_product_key_version": "1", "expected_product_revision": "1",
    });
    for (label, body) in [
        ("unknown field", json!({"request_id": "x", "expected_product_auth_version": "1",
            "expected_product_key_version": "1", "expected_product_revision": "1", "extra": 1})),
        ("missing field", json!({"request_id": "x"})),
        ("leading zero", leading_zero),
        ("zero", engine.rotation("x", 0, 1, 1)),
        ("empty id", engine.rotation("", 1, 1, 1)),
    ] {
        let (status, body) = engine.rotate(&token, body).await;
        assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "{label}");
        assert_eq!(body["error"], "ADMIN_INVALID_ARGUMENT", "{label}");
    }

    // The declared versions must equal the signed credential's and the record's own.
    for (label, body) in [
        ("auth disagrees with the credential", engine.rotation("x", 2, 1, 1)),
        ("key disagrees with the credential", engine.rotation("x", 1, 2, 1)),
        ("revision disagrees with the record", engine.rotation("x", 1, 1, 2)),
    ] {
        let (status, body) = engine.rotate(&token, body).await;
        assert_eq!(status, reqwest::StatusCode::CONFLICT, "{label}");
        assert_eq!(body["error"], "ADMIN_REQUEST_CONFLICT", "{label}");
    }
    assert_eq!(engine.product().0..=engine.product().2, 1..=1, "no request above rotated anything");
}

/// An already accepted source is untouched by a rotation: the auth generation it was admitted
/// under is the one the product still declares.
// @proves CF-16
#[tokio::test]
async fn rotation_keeps_an_already_accepted_session_and_a_disabled_product_cannot_rotate() {
    let engine = Engine::start().await;
    let original = engine.register().await;
    let token = engine.token(&original, 1, 1);
    let created: Value = engine
        .client
        .post(format!("{}/sessions/create", engine.url))
        .bearer_auth(&token)
        .json(&json!({"request_id": "before-rotation", "main_agent_id": "m"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session = created["session_id"].as_str().expect("a session was accepted").to_owned();

    let (status, body) = engine.rotate(&token, engine.rotation("intent", 1, 1, 1)).await;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    let rotated = RsaPrivateKey::from_pkcs8_pem(body["private_key_pem"].as_str().unwrap()).unwrap();
    // The session still reads under the rotated key, with the same auth generation.
    let read: Value = engine
        .client
        .post(format!("{}/sessions/status/read", engine.url))
        .bearer_auth(engine.token(&rotated, 1, 2))
        .json(&json!({"session_ids": [session]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(read["items"][0]["session_id"], session, "the accepted session outlives the rotation: {read}");
    assert_eq!(read["items"][0]["result"], "ok", "{read}");

    // A disabled product cannot rotate itself back in.
    let db = rusqlite::Connection::open(&engine.db).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute("UPDATE products SET status = 'disabled' WHERE id = ?1", [PRODUCT]).unwrap();
    let (status, _) = engine
        .rotate(&engine.token(&rotated, 1, 2), engine.rotation("disabled", 1, 2, 2))
        .await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);
    let after = engine.product();
    assert_eq!((after.1, after.3.as_str()), (2, "disabled"), "a disabled product stays as it is");
}
