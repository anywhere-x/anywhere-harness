// @scenario admin-management-auth-receipts@bb0a2b11b0f0f3d6
// @proves AM-01 AM-02 AM-03 AM-05

#[allow(dead_code, reason = "reuse only the isolated database fixture")]
#[path = "db.rs"]
mod db;
#[path = "redis.rs"]
mod redis;

use super::{
    FORMAL, FixtureDir, INITIAL, ORIGIN_INSECURE, admin_post, fixture_transport_key, login,
    request_id, session_of, start_configured_engine,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use db::{Database, Kind, Scoped};
use redis::Redis;
use reqwest::StatusCode;
use serde_json::{Value, json};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_admin_cluster_routes() {
    run(Kind::Postgres, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_admin_cluster_routes() {
    run(Kind::Mysql, 1).await;
}

async fn run(kind: Kind, redis_offset: i64) {
    let redis = Redis::empty(redis_offset).await;
    let database = Database::provision(kind).await;
    let scoped = database.scoped.clone();
    let result = tokio::spawn(async move { contract(scoped, redis).await }).await;
    database.clean().await;
    result.unwrap();
}

async fn contract(scoped: Scoped, redis: Redis) {
    let first_dir = FixtureDir::new();
    let second_dir = FixtureDir::new();
    let master = STANDARD.encode(rand::random::<[u8; 32]>());
    let envs = [
        ("CLUSTER_FIXTURE_MASTER_KEY", master.as_str()),
        ("CLUSTER_FIXTURE_SQL_DSN", scoped.dsn.as_str()),
        ("CLUSTER_FIXTURE_REDIS_PASSWORD", redis.password()),
    ];
    let config = json!({
        "server": {
            "deployment_mode": "cluster", "host": "127.0.0.1", "port": 0,
            "local_devices": "deny", "transport_key": fixture_transport_key::TRANSPORT_KEY_PEM,
            "master_keys": {"active": "fixture", "keys": [
                {"kid": "fixture", "key": "${CLUSTER_FIXTURE_MASTER_KEY}"}
            ]},
        },
        "components": {"store": scoped.config(), "message_bus": redis.config()},
    });
    let admin = json!({"origin": ORIGIN_INSECURE, "allow_insecure_http": true});

    // Start two different processes without seeding tables or the admin row.
    let (first, second) = tokio::join!(
        start_configured_engine(
            &first_dir,
            &admin,
            Some(INITIAL),
            "admin.json",
            config.clone(),
            &envs
        ),
        start_configured_engine(
            &second_dir,
            &admin,
            Some(INITIAL),
            "admin.json",
            config.clone(),
            &envs
        ),
    );
    let first = first
        .expect("first cluster Engine initialized")
        .with_dir(&first_dir);
    let second = second
        .expect("second cluster Engine initialized")
        .with_dir(&second_dir);
    assert_ne!(first.child.id(), second.child.id());
    assert_ne!(first.url, second.url);
    let (a, b) = tokio::join!(
        login(&first, ORIGIN_INSECURE, INITIAL),
        login(&second, ORIGIN_INSECURE, INITIAL)
    );
    assert_eq!(a.status, StatusCode::OK);
    assert_eq!(b.status, StatusCode::OK);
    let admin_id = a.body["admin_id"].as_str().unwrap();
    assert_eq!(b.body["admin_id"], admin_id);
    assert_eq!(a.body["password_setup_required"], true);
    assert_eq!(b.body["password_setup_required"], true);
    let (cookie, token) = session_of(&a);
    let (other_cookie, other_token) = session_of(&b);
    let (status, restricted, _) = admin_post(
        &second,
        ORIGIN_INSECURE,
        &cookie,
        &token,
        "/admin/v1/products/list",
        &json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(restricted["error"], "ADMIN_PASSWORD_SETUP_REQUIRED");
    let (status, _, _) = admin_post(
        &second,
        ORIGIN_INSECURE,
        &cookie,
        &token,
        "/admin/v1/set-password",
        &json!({"new_password": FORMAL}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for (node, old_cookie, old_token) in [
        (&first, &other_cookie, &other_token),
        (&second, &cookie, &token),
    ] {
        let (status, _, _) = admin_post(
            node,
            ORIGIN_INSECURE,
            old_cookie,
            old_token,
            "/admin/v1/me",
            &json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        login(&first, ORIGIN_INSECURE, INITIAL).await.status,
        StatusCode::UNAUTHORIZED
    );

    second.stop().await;
    let second = start_configured_engine(
        &second_dir,
        &admin,
        None,
        "admin-restart.json",
        config,
        &envs,
    )
    .await
    .expect("formal account survives startup without the initial password")
    .with_dir(&second_dir);
    let formal = login(&first, ORIGIN_INSECURE, FORMAL).await;
    assert_eq!(formal.status, StatusCode::OK);
    assert_eq!(formal.body["admin_id"], admin_id);
    assert_eq!(formal.body["password_setup_required"], false);
    let (cookie, token) = session_of(&formal);
    let intent = json!({"request_id": request_id(), "name": "Cluster product"});
    let ((status_a, a, _), (status_b, b, _)) = tokio::join!(
        admin_post(
            &first,
            ORIGIN_INSECURE,
            &cookie,
            &token,
            "/admin/v1/products/create",
            &intent
        ),
        admin_post(
            &second,
            ORIGIN_INSECURE,
            &cookie,
            &token,
            "/admin/v1/products/create",
            &intent
        ),
    );
    assert_eq!((status_a, status_b), (StatusCode::OK, StatusCode::OK));
    assert_eq!(a["receipt"], b["receipt"]);
    assert_ne!(
        a.get("private_key_pem").is_some(),
        b.get("private_key_pem").is_some()
    );
    let (status, audit, _) = admin_post(
        &second,
        ORIGIN_INSECURE,
        &cookie,
        &token,
        "/admin/v1/audit/list",
        &Value::Object(Default::default()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = audit["items"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["request_id"], intent["request_id"]);

    let receipt = &a["receipt"];
    let disable = json!({
        "request_id": request_id(), "product_id": receipt["product_id"],
        "expected_product_auth_version": receipt["product_auth_version"],
        "expected_product_key_version": receipt["product_key_version"],
        "expected_product_revision": receipt["product_revision"],
        "status": "disabled",
    });
    let ((status_a, a, _), (status_b, b, _)) = tokio::join!(
        admin_post(&first, ORIGIN_INSECURE, &cookie, &token, "/admin/v1/products/set-status", &disable),
        admin_post(&second, ORIGIN_INSECURE, &cookie, &token, "/admin/v1/products/set-status", &disable),
    );
    assert_eq!((status_a, status_b), (StatusCode::OK, StatusCode::OK));
    assert_eq!(a["receipt"], b["receipt"]);
    let mut conflicting = disable;
    conflicting["status"] = json!("enabled");
    let (status, error, _) =
        admin_post(&second, ORIGIN_INSECURE, &cookie, &token, "/admin/v1/products/set-status", &conflicting).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"], "ADMIN_REQUEST_CONFLICT");

    let receipt = &a["receipt"];
    let recover = json!({
        "request_id": request_id(), "product_id": receipt["product_id"],
        "expected_product_auth_version": receipt["product_auth_version"],
        "expected_product_key_version": receipt["product_key_version"],
        "expected_product_revision": receipt["product_revision"],
    });
    let (status, recovered, _) =
        admin_post(&first, ORIGIN_INSECURE, &cookie, &token, "/admin/v1/products/recover-key", &recover).await;
    assert_eq!(status, StatusCode::OK);
    assert!(recovered.get("private_key_pem").is_some());
    let prior_auth = receipt["product_auth_version"].as_str().unwrap().parse::<i64>().unwrap();
    assert_eq!(recovered["receipt"]["product_auth_version"], (prior_auth + 1).to_string());
    let (status, replay, _) =
        admin_post(&second, ORIGIN_INSECURE, &cookie, &token, "/admin/v1/products/recover-key", &recover).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(recovered["receipt"], replay["receipt"]);
    assert!(replay.get("private_key_pem").is_none());
    second.stop().await;
    first.stop().await;
}
