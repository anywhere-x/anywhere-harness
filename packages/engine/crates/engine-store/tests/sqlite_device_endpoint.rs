// @proves DB-03 DE-02 DE-03 DE-04 DE-06
use std::{num::NonZeroU16, time::Duration};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::device_endpoint::{
        CLEANUP_BATCH, CONNECTION_TTL_SECONDS, DeviceEndpointStore, EndpointAccess, EndpointAdmission,
        EndpointError, EndpointRoute,
    },
};
use rusqlite::{Connection, params};
use serde_json::json;
use tempfile::TempDir;

struct Fixture {
    db: Connection,
    writer: SqliteProvider,
    peer: SqliteProvider,
    _directory: TempDir,
}

impl Fixture {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("endpoints.db");
        let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let db = Connection::open(path).unwrap();
        db.execute_batch(
            "PRAGMA foreign_keys = ON;
             INSERT INTO products (id, name, public_key_pem, created_at,
                                   product_auth_version, product_key_version)
             VALUES ('product', 'Product', 'fixture-public-key', 'fixture', 3, 7),
                    ('other', 'Other', 'fixture-public-key', 'fixture', 3, 7);",
        )
        .unwrap();
        Self {
            db,
            writer,
            peer,
            _directory: directory,
        }
    }

    fn request(&self, serial: u32) -> EndpointAdmission {
        // The Store sees a correctly shaped envelope. This fixture has no key or bearer.
        let envelope = json!({"$secret": {
            "kid": "fixture", "nonce": format!("{serial:016}"), "ct": format!("{serial:081}A"),
        }});
        EndpointAdmission {
            proposed_endpoint: format!("dep_{serial:032}"),
            existing_endpoint: None,
            connection_id: format!("dcn_{serial:032}"),
            product_id: "product".into(),
            device_id: "device".into(),
            runtime_instance_id: format!("runtime-{serial}"),
            owner_node_id: "same-node".into(),
            rpc_url: format!("http://127.0.0.1:{}", 9000 + serial),
            rpc_credential: envelope.try_into().unwrap(),
            product_auth_version: 3,
            product_key_version: 7,
            jwt_expires_at: self.now() + 60.0,
        }
    }

    fn now(&self) -> f64 {
        self.db
            .query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))
            .unwrap()
    }

    fn count(&self, query: &str) -> i64 {
        self.db.query_row(query, [], |row| row.get(0)).unwrap()
    }

    fn expire(&self, endpoint: &str) {
        self.db
            .execute(
                "UPDATE device_endpoint_connections SET expires_at = unixepoch('subsec')
                 WHERE endpoint = ?1",
                [endpoint],
            )
            .unwrap();
    }

    async fn read(&self, endpoint: &str) -> Option<EndpointRoute> {
        self.peer
            .endpoint_current(endpoint, "product")
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn concurrent_first_admissions_share_one_binding_and_replace_the_generation() {
    let fixture = Fixture::open().await;
    let (node_a, node_b) = (&fixture.writer, &fixture.peer);
    let (first, second) = tokio::join!(
        node_a.endpoint_admit(fixture.request(1)),
        node_b.endpoint_admit(fixture.request(2)),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    let endpoint = first.endpoint.as_str();
    assert_eq!(endpoint, second.endpoint);
    assert_ne!(first.connection_id, second.connection_id);
    assert_ne!(first.runtime_instance_id, second.runtime_instance_id);
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_bindings"),
        1
    );
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_connections"),
        1
    );

    let current = fixture.read(endpoint).await.unwrap();
    let (winner, old) = if current.connection_id == first.connection_id {
        (&first, &second)
    } else {
        (&second, &first)
    };
    assert_eq!(current.connection_id, winner.connection_id);
    assert_eq!(current.product_id, winner.product_id);
    assert_eq!(current.device_id, winner.device_id);
    assert_eq!(current.runtime_instance_id, winner.runtime_instance_id);
    assert_eq!(current.owner_node_id, winner.owner_node_id);
    assert_eq!(current.rpc_url, winner.rpc_url);
    assert_eq!(
        current.rpc_credential.as_value(),
        winner.rpc_credential.as_value()
    );
    assert_eq!(current.product_auth_version, winner.product_auth_version);
    assert_eq!(current.product_key_version, winner.product_key_version);

    // The loser held the same owner_node_id. Only connection_id fences a late operation.
    assert!(
        !node_a
            .endpoint_renew(endpoint, &old.connection_id)
            .await
            .unwrap()
    );
    node_a
        .endpoint_release(endpoint, &old.connection_id)
        .await
        .unwrap();
    assert_eq!(
        fixture.read(endpoint).await.unwrap().connection_id,
        winner.connection_id
    );

    let mut takeover = fixture.request(3);
    takeover.existing_endpoint = Some(endpoint.to_owned());
    let replacement = node_b.endpoint_admit(takeover).await.unwrap();
    assert_eq!(replacement.endpoint, endpoint);
    let visible = node_a
        .endpoint_current(endpoint, "product")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(visible.connection_id, replacement.connection_id);
    node_a
        .endpoint_release(endpoint, &replacement.connection_id)
        .await
        .unwrap();
    assert!(fixture.read(endpoint).await.is_none());
    let reconnected = node_b.endpoint_admit(fixture.request(4)).await.unwrap();
    assert_eq!(reconnected.endpoint, endpoint);
}

#[tokio::test]
async fn exact_binding_and_both_product_versions_gate_current_routes() {
    let fixture = Fixture::open().await;
    let node_b = &fixture.peer;
    let current = fixture
        .writer
        .endpoint_admit(fixture.request(1))
        .await
        .unwrap();
    let endpoint = current.endpoint.as_str();
    assert!(
        node_b
            .endpoint_current(endpoint, "other")
            .await
            .unwrap()
            .is_none()
    );

    // The registration is private, but a separate authenticated caller may dispatch.
    let access = EndpointAccess::Dispatch { auth_version: 3, key_version: 7 };
    let shared = node_b.endpoint_lookup(endpoint, "other", access).await.unwrap().unwrap();
    assert_eq!(shared.product_id.as_deref(), Some("product"));
    assert_eq!(shared.connection_id, current.connection_id);
    for stale in [
        EndpointAccess::Dispatch { auth_version: 3 + 1, key_version: 7 },
        EndpointAccess::Dispatch { auth_version: 3, key_version: 7 + 1 },
    ] {
        assert!(node_b.endpoint_lookup(endpoint, "other", stale).await.unwrap().is_none());
    }

    let mut wrong_device = fixture.request(2);
    wrong_device.existing_endpoint = Some(endpoint.to_owned());
    wrong_device.device_id = "different-device".into();
    let mut wrong_product = fixture.request(3);
    wrong_product.existing_endpoint = Some(endpoint.to_owned());
    wrong_product.product_id = "other".into();
    let mut unknown_locator = fixture.request(4);
    unknown_locator.existing_endpoint = Some(unknown_locator.proposed_endpoint.clone());
    for request in [wrong_device, wrong_product, unknown_locator] {
        assert!(matches!(
            node_b.endpoint_admit(request).await,
            Err(EndpointError::BindingRejected)
        ));
    }

    let mut expired = fixture.request(5);
    expired.jwt_expires_at = fixture.now();
    let mut missing_product = fixture.request(6);
    missing_product.product_id = "missing".into();
    for request in [expired, missing_product] {
        assert!(matches!(
            node_b.endpoint_admit(request).await,
            Err(EndpointError::AuthorizationRejected)
        ));
    }
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_bindings"),
        1
    );
    assert_eq!(
        fixture.read(endpoint).await.unwrap().connection_id,
        current.connection_id
    );

    for (status, auth, key) in [("enabled", 4, 7), ("enabled", 3, 8), ("disabled", 3, 7)] {
        fixture.db.execute(
            "UPDATE products SET status = ?1, product_auth_version = ?2, product_key_version = ?3
             WHERE id = 'product'",
            params![status, auth, key],
        ).unwrap();
        assert!(fixture.read(endpoint).await.is_none());
        assert!(
            !node_b
                .endpoint_renew(endpoint, &current.connection_id)
                .await
                .unwrap()
        );
        assert!(matches!(
            node_b.endpoint_admit(fixture.request(7)).await,
            Err(EndpointError::AuthorizationRejected)
        ));
    }
    fixture.db.execute(
        "UPDATE products SET status = 'enabled', product_auth_version = 4, product_key_version = 8
         WHERE id = 'product'",
        [],
    ).unwrap();
    let mut fresh = fixture.request(8);
    fresh.product_auth_version = 4;
    fresh.product_key_version = 8;
    let fresh = node_b.endpoint_admit(fresh).await.unwrap();
    assert_eq!(fresh.endpoint, endpoint);
    assert_eq!(
        fixture.read(endpoint).await.unwrap().connection_id,
        fresh.connection_id
    );
    fixture
        .db
        .execute("DELETE FROM products WHERE id = 'product'", [])
        .unwrap();
    assert!(fixture.read(endpoint).await.is_none());
    assert!(
        !node_b
            .endpoint_renew(endpoint, &fresh.connection_id)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn database_clock_expires_routes_without_reapplying_jwt_expiry() {
    let fixture = Fixture::open().await;
    let (node_a, node_b) = (&fixture.writer, &fixture.peer);
    let mut request = fixture.request(1);
    let before = fixture.now();
    // The first admission must finish while this JWT is still valid. The
    // writer lock below is taken only for the last slice, so a slow first
    // admission does not stretch that slice.
    let jwt_expires_at = before + 2.0;
    request.jwt_expires_at = jwt_expires_at;
    let route = node_a.endpoint_admit(request).await.unwrap();
    let endpoint = route.endpoint.as_str();
    let (created, connected, expires): (f64, f64, f64) = fixture
        .db
        .query_row(
            "SELECT b.created_at, c.connected_at, c.expires_at FROM device_endpoint_connections c
         JOIN device_endpoint_bindings b ON b.endpoint = c.endpoint WHERE c.endpoint = ?1",
            [endpoint],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!(connected >= before && connected <= fixture.now());
    assert_eq!(created, connected);
    assert_eq!(expires, connected + f64::from(CONNECTION_TTL_SECONDS));

    let mut waiting = fixture.request(2);
    waiting.jwt_expires_at = jwt_expires_at;
    // Spend the bulk of the deadline before BEGIN IMMEDIATE. busy_timeout is
    // 750ms on each lock that statement takes; past that, admission returns
    // SQLITE_BUSY instead of staying blocked until COMMIT. The locked slice
    // stays inside one timeout, with room for a late wake.
    let lock_at = jwt_expires_at - 0.15;
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.now() < lock_at {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("database clock did not reach the locked slice");
    assert!(
        fixture.now() < jwt_expires_at,
        "JWT expired before the writer lock was taken"
    );
    fixture.db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let waiting = node_b.endpoint_admit(waiting);
    tokio::pin!(waiting);
    let wait_for_expiry = tokio::time::timeout(Duration::from_millis(500), async {
        while fixture.now() < jwt_expires_at {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("admission finished while SQLite's writer lock was held"),
        reached = wait_for_expiry => reached.expect("database clock did not pass the JWT deadline while the writer lock was held"),
    }
    fixture.db.execute_batch("COMMIT").unwrap();
    assert!(matches!(
        waiting.await,
        Err(EndpointError::AuthorizationRejected)
    ));
    assert!(fixture.read(endpoint).await.is_some());
    assert!(
        node_b
            .endpoint_renew(endpoint, &route.connection_id)
            .await
            .unwrap()
    );
    let (renewed_connected, renewed_expires): (f64, f64) = fixture
        .db
        .query_row(
            "SELECT connected_at, expires_at FROM device_endpoint_connections WHERE endpoint = ?1",
            [endpoint],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(renewed_connected, connected);
    assert!(renewed_expires > expires);
    assert!(renewed_expires >= jwt_expires_at + f64::from(CONNECTION_TTL_SECONDS));
    assert!(renewed_expires <= fixture.now() + f64::from(CONNECTION_TTL_SECONDS));

    fixture.expire(endpoint);
    assert!(fixture.read(endpoint).await.is_none());
    assert!(
        !node_b
            .endpoint_renew(endpoint, &route.connection_id)
            .await
            .unwrap()
    );
    assert_eq!(node_a.endpoint_cleanup().await.unwrap(), 1);
    assert_eq!(node_a.endpoint_cleanup().await.unwrap(), 0);
    let next = node_b.endpoint_admit(fixture.request(3)).await.unwrap();
    assert_eq!(next.endpoint, endpoint);
    assert_ne!(next.connection_id, route.connection_id);
}

#[tokio::test]
async fn cleanup_is_bounded_and_preserves_live_replacements_and_bindings() {
    let fixture = Fixture::open().await;
    let (node_a, node_b) = (&fixture.writer, &fixture.peer);
    let old = node_a.endpoint_admit(fixture.request(1)).await.unwrap();
    let endpoint = old.endpoint.as_str();
    fixture.expire(endpoint);
    let (removed, replacement) = tokio::join!(
        node_a.endpoint_cleanup(),
        node_b.endpoint_admit(fixture.request(2)),
    );
    assert!(removed.unwrap() <= 1);
    let replacement = replacement.unwrap();
    assert_eq!(replacement.endpoint, endpoint);

    let expired = CLEANUP_BATCH + 5;
    fixture
        .db
        .execute(
            "WITH RECURSIVE ids(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM ids WHERE n < ?1)
         INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
         SELECT 'expired-' || n, 'product', 'fixture-' || n, unixepoch('subsec') - 10 FROM ids",
            [expired],
        )
        .unwrap();
    fixture
        .db
        .execute(
            "INSERT INTO device_endpoint_connections
         (endpoint, connection_id, runtime_instance_id, owner_node_id, rpc_url, rpc_credential,
          product_auth_version, product_key_version, connected_at, expires_at)
         SELECT endpoint, 'generation-' || device_id, 'runtime', 'node', 'http://127.0.0.1:9000',
                ?1, 3, 7, created_at, unixepoch('subsec') - 1
         FROM device_endpoint_bindings WHERE device_id <> 'device'",
            [replacement.rpc_credential.as_value().to_string()],
        )
        .unwrap();

    assert_eq!(
        node_a.endpoint_cleanup().await.unwrap(),
        u64::from(CLEANUP_BATCH)
    );
    assert_eq!(node_b.endpoint_cleanup().await.unwrap(), 5);
    assert_eq!(node_a.endpoint_cleanup().await.unwrap(), 0);
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_bindings"),
        i64::from(expired + 1)
    );
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_connections"),
        1
    );
    assert_eq!(
        fixture.read(endpoint).await.unwrap().connection_id,
        replacement.connection_id
    );
}

#[tokio::test]
async fn connection_write_failure_rolls_back_the_new_binding_and_invalid_rows_fail_closed() {
    let fixture = Fixture::open().await;
    let (node_a, node_b) = (&fixture.writer, &fixture.peer);
    fixture.db.execute_batch(
        "CREATE TRIGGER fixture_deny_connection
         BEFORE INSERT ON device_endpoint_connections BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
    ).unwrap();
    assert!(matches!(
        node_a.endpoint_admit(fixture.request(1)).await,
        Err(EndpointError::Store(_))
    ));
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_bindings"),
        0
    );
    assert_eq!(
        fixture.count("SELECT count(*) FROM device_endpoint_connections"),
        0
    );

    fixture
        .db
        .execute_batch("DROP TRIGGER fixture_deny_connection")
        .unwrap();
    let valid = node_a.endpoint_admit(fixture.request(2)).await.unwrap();
    fixture
        .db
        .execute(
            "UPDATE device_endpoint_connections SET rpc_credential = ?1 WHERE endpoint = ?2",
            params![json!("fixture-plaintext").to_string(), valid.endpoint],
        )
        .unwrap();
    assert!(
        node_b
            .endpoint_current(&valid.endpoint, "product")
            .await
            .is_err()
    );
}

#[path = "support/independent_endpoint.rs"]
mod independent_endpoint;

// @proves DE-01 DE-02 DE-03 DE-04 DE-06
#[tokio::test]
async fn independent_registration_is_stable_and_fences_other_connections() {
    let fixture = Fixture::open().await;
    independent_endpoint::verify(&fixture.writer, &fixture.peer, |n| fixture.request(n)).await;
}
