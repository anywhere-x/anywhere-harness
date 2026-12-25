//! N-12/N-15: release a real SQLite lock only after draining overtakes JWT admission.

use std::{num::NonZeroU16, time::SystemTime};

use anywhere_engine_store::providers::sqlite::SqliteProvider;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rsa::{Pkcs1v15Sign, RsaPrivateKey, pkcs8::{EncodePublicKey, LineEnding}};
use rusqlite::{Connection, ErrorCode};
use tokio::sync::Notify;

use super::*;

#[tokio::test]
async fn product_mutation_waiting_on_authentication_is_refused_on_drain() {
    const PRODUCT: &str = "fixture-drain-product";
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("product-drain.db");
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

    // Match the engine process shutdown fixtures' real SQLite lock. A second
    // connection confirms that this lock prevents concurrent product reads.
    let probe = Connection::open(&db).unwrap();
    probe.busy_timeout(Duration::ZERO).unwrap();
    let blocker = Connection::open(&db).unwrap();
    blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let locked = probe.query_row("SELECT count(*) FROM products", [], |row| row.get::<_, i64>(0)).unwrap_err();
    assert_eq!(locked.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));

    let (begin_drain, stopping) = watch::channel(false);
    let auth_polled = Notify::new();
    let pending = admit_product(async {
        auth_polled.notify_one();
        authenticate_product(&store, &headers).await
    }, &stopping);
    tokio::pin!(pending);
    tokio::select! {
        biased;
        _ = &mut pending => panic!("product authentication bypassed the held SQLite lock"),
        _ = auth_polled.notified() => {}
    }
    begin_drain.send_replace(true);
    blocker.execute_batch("ROLLBACK").unwrap();

    let error = match pending.await {
        Ok(_) => panic!("product mutation crossed admission after drain began"),
        Err(error) => error,
    };
    let reply = error.into_response(Operation::Mkdir.side_effect());
    assert_eq!(reply.status(), StatusCode::SERVICE_UNAVAILABLE);
    let output: Value = serde_json::from_slice(&reply.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(output, json!({
        "error": "ENGINE_UNAVAILABLE", "detail": "Engine is draining",
        "dispatch_stage": "not_sent", "result_certainty": "not_executed",
    }));
}
