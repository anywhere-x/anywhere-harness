#![cfg(feature = "database-contract-tests")]

// @proves DB-03 DE-02 DE-03 DE-04 DE-06

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        StoreError,
        device_endpoint::{
            CLEANUP_BATCH, CONNECTION_TTL_SECONDS, DeviceEndpointStore, EndpointAccess, EndpointAdmission,
            EndpointError, EndpointRoute, SealedRoutingCredential,
        },
    },
};
use serde_json::json;
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use tokio::time::{sleep, timeout};

const PRODUCT: &str = "endpoint-fixture-product";
const OTHER: &str = "endpoint-fixture-other";
const BUDGET: Duration = Duration::from_secs(10);

struct Fixture {
    worker: MysqlProvider,
    peer: MysqlProvider,
    inspect: MySqlConnection,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL for a dedicated MySQL fixture")
        .parse()
        .unwrap_or_else(|_| panic!("invalid MySQL fixture options"));
    assert!(options.get_host() == "127.0.0.1" && options.get_socket().is_none());
    let options = options.disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("contract_endpoint_{}", suffix.to_ascii_lowercase());
    admin
        .execute(raw_sql(&format!("CREATE DATABASE {database}")))
        .await
        .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        let worker = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut inspect = MySqlConnection::connect_with(&scoped).await.unwrap();
        for product in [PRODUCT, OTHER] {
            query(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?, 'fixture', 'synthetic', '2026-01-01T00:00:00Z')",
            )
            .bind(product)
            .execute(&mut inspect)
            .await
            .unwrap();
        }
        test(Fixture {
            worker,
            peer,
            inspect,
        })
        .await;
    })
    .await;
    admin
        .execute(raw_sql(&format!("DROP DATABASE {database}")))
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_first_admissions_share_exact_binding_and_fence_replaced_generations() {
    isolated(|mut fixture| async move {
        let device = "🧪".repeat(512);
        let runtime = "🧩".repeat(512);
        let first = EndpointAdmission {
            runtime_instance_id: runtime.clone(),
            ..proposal(1, &device)
        };
        let second = EndpointAdmission {
            runtime_instance_id: runtime,
            ..proposal(2, &device)
        };
        let (first, second) = tokio::join!(
            fixture.worker.endpoint_admit(first),
            fixture.peer.endpoint_admit(second),
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        assert_eq!(first.endpoint, second.endpoint);
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_bindings").await,
            1
        );
        let active = current(&fixture.peer, &first.endpoint).await;
        let (winner, stale) = if active.connection_id == first.connection_id {
            (&first, &second)
        } else {
            assert_eq!(active.connection_id, second.connection_id);
            (&second, &first)
        };
        assert_eq!(active.device_id, device);
        assert_eq!(active.runtime_instance_id, winner.runtime_instance_id);
        assert_eq!(active.owner_node_id, winner.owner_node_id);
        assert_eq!(active.rpc_url, winner.rpc_url);
        assert!(active.rpc_credential.as_value() == winner.rpc_credential.as_value());
        for wrong_generation in [
            stale.connection_id.clone(),
            active.connection_id.to_ascii_uppercase(),
        ] {
            assert!(
                !fixture
                    .worker
                    .endpoint_renew(&active.endpoint, &wrong_generation)
                    .await
                    .unwrap()
            );
            fixture
                .worker
                .endpoint_release(&active.endpoint, &wrong_generation)
                .await
                .unwrap();
        }
        assert_eq!(
            current(&fixture.peer, &active.endpoint).await.connection_id,
            active.connection_id
        );
        for (endpoint, product) in [
            (active.endpoint.to_ascii_uppercase(), PRODUCT.to_owned()),
            (format!("{} ", active.endpoint), PRODUCT.to_owned()),
            (active.endpoint.clone(), PRODUCT.to_ascii_uppercase()),
            (active.endpoint.clone(), OTHER.to_owned()),
        ] {
            assert!(
                fixture
                    .peer
                    .endpoint_current(&endpoint, &product)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        // The registration is private, but a separate authenticated caller may dispatch.
        let access = EndpointAccess::Dispatch { auth_version: 1, key_version: 1 };
        let shared = fixture.peer.endpoint_lookup(&active.endpoint, OTHER, access).await.unwrap().unwrap();
        assert_eq!(shared.product_id.as_deref(), Some(PRODUCT));
        assert_eq!(shared.connection_id, active.connection_id);
        for stale in [
            EndpointAccess::Dispatch { auth_version: 1 + 1, key_version: 1 },
            EndpointAccess::Dispatch { auth_version: 1, key_version: 1 + 1 },
        ] {
            assert!(fixture.peer.endpoint_lookup(&active.endpoint, OTHER, stale).await.unwrap().is_none());
        }

        for rejected in [
            EndpointAdmission {
                product_id: OTHER.into(),
                existing_endpoint: Some(active.endpoint.clone()),
                ..proposal(3, &device)
            },
            EndpointAdmission {
                existing_endpoint: Some(active.endpoint.clone()),
                ..proposal(3, "another-device")
            },
            EndpointAdmission {
                proposed_endpoint: active.endpoint.clone(),
                product_id: OTHER.into(),
                ..proposal(3, &device)
            },
            EndpointAdmission {
                existing_endpoint: Some(active.endpoint.clone()),
                connection_id: active.connection_id.clone(),
                ..proposal(3, &device)
            },
        ] {
            assert!(matches!(
                fixture.peer.endpoint_admit(rejected).await,
                Err(EndpointError::BindingRejected)
            ));
        }
        assert_eq!(
            current(&fixture.worker, &active.endpoint)
                .await
                .owner_node_id,
            active.owner_node_id
        );
        let reconnected = fixture
            .peer
            .endpoint_admit(EndpointAdmission {
                existing_endpoint: Some(active.endpoint.clone()),
                ..proposal(4, &device)
            })
            .await
            .unwrap();
        assert_ne!(reconnected.runtime_instance_id, active.runtime_instance_id);
        assert_eq!(reconnected.endpoint, active.endpoint);
        let observed = current(&fixture.worker, &active.endpoint).await;
        assert_eq!(observed.connection_id, reconnected.connection_id);
        assert_eq!(
            observed.runtime_instance_id,
            reconnected.runtime_instance_id
        );
        assert_eq!(observed.owner_node_id, reconnected.owner_node_id);
        assert_eq!(observed.rpc_url, reconnected.rpc_url);
        assert!(observed.rpc_credential.as_value() == reconnected.rpc_credential.as_value());
        assert!(observed.rpc_credential.as_value() != active.rpc_credential.as_value());
        assert!(
            fixture
                .worker
                .endpoint_renew(&reconnected.endpoint, &reconnected.connection_id)
                .await
                .unwrap()
        );
        fixture
            .worker
            .endpoint_release(&reconnected.endpoint, &reconnected.connection_id)
            .await
            .unwrap();
        assert!(
            fixture
                .peer
                .endpoint_current(&reconnected.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fixture
                .peer
                .endpoint_admit(proposal(5, &device))
                .await
                .unwrap()
                .endpoint,
            active.endpoint
        );

        let mut distinct = std::collections::HashSet::new();
        for (index, device) in [(6, "Device-A"), (7, "device-A"), (8, "Device-A ")] {
            let route = fixture
                .peer
                .endpoint_admit(proposal(index, device))
                .await
                .unwrap();
            assert!(distinct.insert(route.endpoint));
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_routes_recheck_both_product_versions_and_database_expiry() {
    isolated(|mut fixture| async move {
        let jwt_deadline = db_now(&mut fixture.inspect).await + 1.0;
        let original = fixture
            .worker
            .endpoint_admit(EndpointAdmission {
                jwt_expires_at: jwt_deadline,
                ..proposal(1, "device")
            })
            .await
            .unwrap();
        let (connected, expires): (f64, f64) = query_as(
            "SELECT connected_at, expires_at FROM device_endpoint_connections WHERE endpoint = ?",
        )
        .bind(original.endpoint.as_bytes())
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert_eq!(expires - connected, f64::from(CONNECTION_TTL_SECONDS));
        assert!(connected < jwt_deadline);
        wait_for_clock(&mut fixture.inspect, jwt_deadline).await;
        assert!(
            fixture
                .peer
                .endpoint_renew(&original.endpoint, &original.connection_id)
                .await
                .unwrap()
        );
        assert_eq!(
            current(&fixture.peer, &original.endpoint)
                .await
                .connection_id,
            original.connection_id
        );
        assert!(matches!(
            fixture
                .peer
                .endpoint_admit(EndpointAdmission {
                    jwt_expires_at: jwt_deadline,
                    ..proposal(2, "expired-jwt")
                })
                .await,
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_bindings").await,
            1
        );

        let mut rotation = fixture.inspect.begin().await.unwrap();
        query("UPDATE products SET product_key_version = 2 WHERE id = ?")
            .bind(PRODUCT)
            .execute(&mut *rotation)
            .await
            .unwrap();
        let pending = tokio::spawn({
            let peer = fixture.peer.clone();
            async move { peer.endpoint_admit(proposal(3, "old-key")).await }
        });
        wait_for_lock(&mut rotation, "products").await;
        rotation.commit().await.unwrap();
        assert!(matches!(
            pending.await.unwrap(),
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_revoked(&fixture.worker, &original).await;
        let rekeyed = fixture
            .worker
            .endpoint_admit(EndpointAdmission {
                product_key_version: 2,
                ..proposal(4, "device")
            })
            .await
            .unwrap();
        assert_eq!(rekeyed.endpoint, original.endpoint);
        query("UPDATE products SET product_auth_version = 2 WHERE id = ?")
            .bind(PRODUCT)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert_revoked(&fixture.peer, &rekeyed).await;
        assert!(matches!(
            fixture
                .peer
                .endpoint_admit(EndpointAdmission {
                    product_key_version: 2,
                    ..proposal(5, "old-auth")
                })
                .await,
            Err(EndpointError::AuthorizationRejected)
        ));
        let renewed = fixture
            .worker
            .endpoint_admit(EndpointAdmission {
                product_auth_version: 2,
                product_key_version: 2,
                ..proposal(6, "device")
            })
            .await
            .unwrap();
        query("UPDATE products SET status = 'disabled' WHERE id = ?")
            .bind(PRODUCT)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert_revoked(&fixture.peer, &renewed).await;
        assert!(matches!(
            fixture
                .peer
                .endpoint_admit(EndpointAdmission {
                    product_auth_version: 2,
                    product_key_version: 2,
                    ..proposal(7, "disabled")
                })
                .await,
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_bindings").await,
            1
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_admission_rollback_and_renewal_clock_are_fenced_after_row_lock() {
    isolated(|mut fixture| async move {
        fixture
            .inspect
            .execute(raw_sql(
                "CREATE TRIGGER reject_route BEFORE INSERT ON device_endpoint_connections FOR EACH ROW
                 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture abort'",
            ))
            .await
            .unwrap();
        assert!(matches!(
            fixture.worker.endpoint_admit(proposal(1, "device")).await,
            Err(EndpointError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_bindings").await,
            0
        );
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_connections").await,
            0
        );
        fixture
            .inspect
            .execute(raw_sql("DROP TRIGGER reject_route"))
            .await
            .unwrap();
        let route = fixture.peer.endpoint_admit(proposal(2, "device")).await.unwrap();
        assert_eq!(route.endpoint, proposal(2, "device").proposed_endpoint);

        let jwt_deadline = db_now(&mut fixture.inspect).await + 1.0;
        let mut binding = fixture.inspect.begin().await.unwrap();
        binding
            .execute("SELECT endpoint FROM device_endpoint_bindings FOR UPDATE")
            .await
            .unwrap();
        let request = EndpointAdmission {
            existing_endpoint: Some(route.endpoint.clone()),
            jwt_expires_at: jwt_deadline,
            ..proposal(3, "device")
        };
        let pending = tokio::spawn({
            let worker = fixture.worker.clone();
            async move { worker.endpoint_admit(request).await }
        });
        wait_for_lock(&mut binding, "device_endpoint_bindings").await;
        wait_for_clock(&mut binding, jwt_deadline).await;
        binding.commit().await.unwrap();
        assert!(matches!(
            pending.await.unwrap(),
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_eq!(
            current(&fixture.worker, &route.endpoint).await.connection_id,
            route.connection_id
        );

        let deadline = db_now(&mut fixture.inspect).await + 1.0;
        query("UPDATE device_endpoint_connections SET expires_at = ?")
            .bind(deadline)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        let mut locking = fixture.inspect.begin().await.unwrap();
        locking
            .execute("SELECT endpoint FROM device_endpoint_connections FOR UPDATE")
            .await
            .unwrap();
        let pending = tokio::spawn({
            let peer = fixture.peer.clone();
            let route = route.clone();
            async move {
                peer.endpoint_renew(&route.endpoint, &route.connection_id)
                    .await
                    .unwrap()
            }
        });
        wait_for_lock(&mut locking, "device_endpoint_connections").await;
        wait_for_clock(&mut locking, deadline).await;
        locking.commit().await.unwrap();
        assert!(!pending.await.unwrap());
        assert_revoked(&fixture.worker, &route).await;
        assert_eq!(fixture.worker.endpoint_cleanup().await.unwrap(), 1);
        assert_eq!(
            count(&mut fixture.inspect, "device_endpoint_bindings").await,
            1
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_cleanup_caps_its_batch_and_rechecks_generation_and_expiry_after_waiting() {
    isolated(|mut fixture| async move {
        for preserve_generation in [false, true] {
            let route = fixture.peer.endpoint_admit(proposal(1, "race")).await.unwrap();
            query("UPDATE device_endpoint_connections SET expires_at = 0 WHERE endpoint = ?")
                .bind(route.endpoint.as_bytes())
                .execute(&mut fixture.inspect)
                .await
                .unwrap();
            let mut writer = fixture.inspect.begin().await.unwrap();
            let expected = if preserve_generation {
                query(
                    "UPDATE device_endpoint_connections SET expires_at = UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 20E0
                     WHERE endpoint = ?",
                )
                .bind(route.endpoint.as_bytes())
                .execute(&mut *writer)
                .await
                .unwrap();
                route.connection_id.clone()
            } else {
                // Keep the replacement expired to exercise the generation comparison alone.
                let next = proposal(2, "race").connection_id;
                query("UPDATE device_endpoint_connections SET connection_id = ? WHERE endpoint = ?")
                    .bind(next.as_bytes())
                    .bind(route.endpoint.as_bytes())
                    .execute(&mut *writer)
                    .await
                    .unwrap();
                next
            };
            let cleanup = tokio::spawn({
                let worker = fixture.worker.clone();
                async move { worker.endpoint_cleanup().await.unwrap() }
            });
            wait_for_lock(&mut writer, "device_endpoint_connections").await;
            writer.commit().await.unwrap();
            assert_eq!(cleanup.await.unwrap(), 0);
            let actual: Vec<u8> = query_scalar(
                "SELECT connection_id FROM device_endpoint_connections WHERE endpoint = ?",
            )
            .bind(route.endpoint.as_bytes())
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
            assert_eq!(actual, expected.as_bytes());
            fixture
                .peer
                .endpoint_release(&route.endpoint, &expected)
                .await
                .unwrap();
        }

        for i in 0..CLEANUP_BATCH + 2 {
            fixture
                .worker
                .endpoint_admit(proposal(u64::from(i) + 10, &format!("expired-{i}")))
                .await
                .unwrap();
        }
        fixture
            .inspect
            .execute("UPDATE device_endpoint_connections SET expires_at = 0")
            .await
            .unwrap();
        let live = fixture.peer.endpoint_admit(proposal(1000, "live")).await.unwrap();
        assert_eq!(fixture.worker.endpoint_cleanup().await.unwrap(), u64::from(CLEANUP_BATCH));
        assert_eq!(fixture.peer.endpoint_cleanup().await.unwrap(), 2);
        assert_eq!(fixture.worker.endpoint_cleanup().await.unwrap(), 0);
        assert_eq!(current(&fixture.worker, &live.endpoint).await.connection_id, live.connection_id);
        assert_eq!(count(&mut fixture.inspect, "device_endpoint_bindings").await, i64::from(CLEANUP_BATCH) + 4);
        assert_eq!(
            fixture.worker.endpoint_admit(proposal(2000, "expired-0")).await.unwrap().endpoint,
            proposal(10, "expired-0").proposed_endpoint
        );
    })
    .await;
}

fn proposal(id: u64, device: &str) -> EndpointAdmission {
    // Distinct synthetic envelopes exercise whole-route replacement without keys.
    let credential = SealedRoutingCredential::try_from(json!({ "$secret": {
        "kid": format!("endpoint-fixture-{id}"), "nonce": "A".repeat(16),
        "ct": format!("{}A", "B".repeat(81)),
    }}))
    .unwrap();
    EndpointAdmission {
        proposed_endpoint: format!("dep_{id:032x}"),
        existing_endpoint: None,
        connection_id: format!("dcn_{id:032x}"),
        product_id: PRODUCT.into(),
        device_id: device.into(),
        runtime_instance_id: format!("runtime-{id}"),
        owner_node_id: format!("node-{id}"),
        rpc_url: format!("http://127.0.0.1:{}", 56000 + id),
        rpc_credential: credential,
        product_auth_version: 1,
        product_key_version: 1,
        jwt_expires_at: f64::MAX,
    }
}

async fn current(store: &MysqlProvider, endpoint: &str) -> EndpointRoute {
    store
        .endpoint_current(endpoint, PRODUCT)
        .await
        .unwrap()
        .unwrap()
}

async fn assert_revoked(store: &MysqlProvider, route: &EndpointRoute) {
    assert!(
        store
            .endpoint_current(&route.endpoint, PRODUCT)
            .await
            .unwrap()
            .is_none(), "revoked registration remained visible: {:?}/{:?}", route.product_auth_version, route.product_key_version
    );
    assert!(
        !store
            .endpoint_renew(&route.endpoint, &route.connection_id)
            .await
            .unwrap()
    );
}

async fn count(connection: &mut MySqlConnection, table: &str) -> i64 {
    query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn db_now(connection: &mut MySqlConnection) -> f64 {
    query_scalar("SELECT UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0")
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn wait_for_clock(connection: &mut MySqlConnection, until: f64) {
    timeout(BUDGET, async {
        while db_now(connection).await < until {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_lock(connection: &mut MySqlConnection, table: &str) {
    timeout(Duration::from_secs(3), async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits AS w
                JOIN performance_schema.data_locks AS l ON l.ENGINE = w.ENGINE
                   AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
                WHERE l.OBJECT_SCHEMA = DATABASE() AND l.OBJECT_NAME = ?)",
            )
            .bind(table)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected a real InnoDB lock wait");
}

#[path = "support/independent_endpoint.rs"]
mod independent_endpoint;

// @proves DE-01 DE-02 DE-03 DE-04 DE-06
#[tokio::test]
async fn independent_registration_is_stable_and_fences_other_connections() {
    isolated(|fixture| async move {
        independent_endpoint::verify(&fixture.worker, &fixture.peer, |n| proposal(n.into(), "fixture")).await;
    }).await;
}
