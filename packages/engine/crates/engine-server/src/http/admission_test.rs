//! N-12/N-15: an ordinary product route refuses a request for a drain only after its
//! product authentication, and the refusal names the Engine (`ENGINE_UNAVAILABLE`), never
//! the product's Device. Every ordinary route, the product-authenticated key rotation
//! included, reaches that refusal through one admission (`route_json`'s drain arm and the
//! archive route), so the proof is written once, against the admission itself, as the
//! Device path's is (`product_device::admission_test`); the router leaves `/v1/devices/*`
//! to that path's own gate instead of looking at the drain flag first.

use std::{
    num::NonZeroU16,
    path::PathBuf,
    time::{Duration, SystemTime},
};

use anywhere_engine_store::{providers::sqlite::SqliteProvider, store::ProductStore};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Response, StatusCode, body::Bytes, header::{self, HeaderMap}};
use rsa::{Pkcs1v15Sign, RsaPrivateKey, pkcs8::{EncodePublicKey, LineEnding}};
use rusqlite::{Connection, ErrorCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use super::routes::{admit_product, refuses_without_authentication};

const PRODUCT: &str = "fixture-ordinary-drain-product";

struct Fixture {
    // Kept alive for the database file the Store and the lock connections share.
    _directory: tempfile::TempDir,
    db: PathBuf,
    store: SqliteProvider,
    headers: HeaderMap,
}

/// A Store that knows `PRODUCT`, and a business JWT signed by its registered key.
async fn fixture() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("ordinary-drain.db");
    let store = SqliteProvider::open(&db, NonZeroU16::MIN).await.unwrap();
    let key = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(PRODUCT, "Isolated drain fixture", &public_key).await.unwrap();
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
    let claims = URL_SAFE_NO_PAD.encode(json!({
        "iss": PRODUCT, "aud": "anywhere-engine", "iat": now - 1, "exp": now + 120,
        "product_auth_version": "1", "product_key_version": "1",
    }).to_string());
    let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let signing_input = format!("{head}.{claims}");
    let signature = key.sign(Pkcs1v15Sign::new::<Sha256>(), &Sha256::digest(&signing_input)).unwrap();
    let mut headers = HeaderMap::new();
    let mut bearer = format!("Bearer {signing_input}.{}", URL_SAFE_NO_PAD.encode(signature)).parse::<hyper::header::HeaderValue>().unwrap();
    bearer.set_sensitive(true);
    headers.insert(header::AUTHORIZATION, bearer);
    Fixture { _directory: directory, db, store, headers }
}

async fn body_of(response: Response<Full<Bytes>>) -> Value {
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

// @proves N-12 N-15
#[tokio::test]
async fn ordinary_route_waiting_on_authentication_is_refused_on_drain() {
    let Fixture { _directory, db, store, headers } = fixture().await;

    // Match the engine process shutdown fixtures' real SQLite lock. A second
    // connection confirms that this lock prevents concurrent product reads.
    let probe = Connection::open(&db).unwrap();
    probe.busy_timeout(Duration::ZERO).unwrap();
    let blocker = Connection::open(&db).unwrap();
    blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let locked = probe.query_row("SELECT count(*) FROM products", [], |row| row.get::<_, i64>(0)).unwrap_err();
    assert_eq!(locked.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));

    // The lock holds authentication, so the drain below certainly begins before the
    // product is authenticated: the refusal must be read after authentication, never
    // before it. The flag only turns on, so the admission needs no earlier look.
    let (begin_drain, stopping) = watch::channel(false);
    let pending = admit_product(&store, &headers, &stopping);
    tokio::pin!(pending);
    tokio::select! {
        biased;
        _ = &mut pending => panic!("product authentication bypassed the held SQLite lock"),
        _ = tokio::task::yield_now() => {}
    }
    begin_drain.send_replace(true);
    blocker.execute_batch("ROLLBACK").unwrap();

    let refusal = match pending.await {
        Ok(_) => panic!("an authenticated product crossed admission after drain began"),
        Err(refusal) => refusal,
    };
    assert_eq!(refusal.status(), StatusCode::SERVICE_UNAVAILABLE);
    // The Engine is draining: the product must not be sent to check its Device.
    assert_eq!(body_of(refusal).await, json!({ "error": "ENGINE_UNAVAILABLE", "detail": "Engine is draining" }));
}

#[tokio::test]
async fn drain_refuses_only_after_product_authentication() {
    let Fixture { _directory, db: _, store, headers } = fixture().await;
    let (_begin_drain, draining) = watch::channel(true);

    // No credentials: a drain does not hide that the request is unauthenticated.
    let refusal = admit_product(&store, &HeaderMap::new(), &draining).await.err().expect("no credentials to be admitted");
    assert_eq!(refusal.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_of(refusal).await, json!({ "error": "UNAUTHORIZED", "detail": "Missing product credentials" }));

    // A signature no registered key produced: verification still runs before the refusal.
    let mut forged = headers.clone();
    let token = forged.get(header::AUTHORIZATION).unwrap().to_str().unwrap().to_owned();
    forged.insert(header::AUTHORIZATION, token[..token.len() - 1].parse::<hyper::header::HeaderValue>().unwrap());
    let refusal = admit_product(&store, &forged, &draining).await.err().expect("a forged signature to be admitted");
    assert_eq!(refusal.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_of(refusal).await, json!({ "error": "UNAUTHORIZED", "detail": "Invalid product credentials" }));

    // Genuine credentials: refused for the drain in the same body as the overtaken request.
    let refusal = admit_product(&store, &headers, &draining).await.err().expect("a product to be admitted across a drain");
    assert_eq!(refusal.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_of(refusal).await, json!({ "error": "ENGINE_UNAVAILABLE", "detail": "Engine is draining" }));

    // While the Engine accepts, the same request is admitted and its route proceeds.
    let (_begin_drain, accepting) = watch::channel(false);
    let principal = admit_product(&store, &headers, &accepting).await.ok().expect("a genuine product to be refused while accepting");
    assert_eq!(principal.product_source().product_id, PRODUCT);
}

// @proves N-12 N-15
#[tokio::test]
async fn rotate_key_hears_authentication_before_the_drain_refusal() {
    // Only the identity routes without product authentication are refused outright. The
    // key rotation is authenticated, so during a drain its answer is the ordinary
    // admission's, read before any body is; the Device routes go through their own gate.
    for (method, path) in [
        (Method::POST, "/v1/products"),
        (Method::GET, "/v1/transport-key"),
        (Method::GET, "/v1/product-identity"),
    ] {
        assert!(refuses_without_authentication(&method, path), "{method} {path} carries no product authentication");
    }
    for (method, path) in [
        (Method::POST, "/v1/products/rotate-key"),
        (Method::GET, "/v1/products"),
        (Method::POST, "/v1/transport-key"),
        (Method::POST, "/v1/product-identity"),
        (Method::POST, "/sessions/create"),
        (Method::POST, "/v1/devices/probe"),
    ] {
        assert!(!refuses_without_authentication(&method, path), "{method} {path} must authenticate first");
    }

    let Fixture { _directory, db: _, store, headers } = fixture().await;
    let (_begin_drain, draining) = watch::channel(true);
    // Anonymous: the drain does not turn a missing credential into an availability failure.
    let refusal = admit_product(&store, &HeaderMap::new(), &draining).await.err().expect("an anonymous rotation to be admitted");
    assert_eq!(refusal.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(body_of(refusal).await, json!({ "error": "UNAUTHORIZED", "detail": "Missing product credentials" }));
    // Genuine: refused for the drain, before the rotation body is decoded.
    let refusal = admit_product(&store, &headers, &draining).await.err().expect("a key rotation to be admitted across a drain");
    assert_eq!(refusal.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_of(refusal).await, json!({ "error": "ENGINE_UNAVAILABLE", "detail": "Engine is draining" }));
}
