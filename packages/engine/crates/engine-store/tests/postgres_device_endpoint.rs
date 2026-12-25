#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

// @proves DB-03 DE-02 DE-03 DE-04 DE-06

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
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
};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use tokio::time::{sleep, timeout};

const PRODUCT: &str = "endpoint-product";
const OTHER: &str = "other-endpoint-product";
const DEVICE: &str = "desktop-fixture";
const AUTH_VERSION: i64 = 3;
const KEY_VERSION: i64 = 5;
const BUDGET: Duration = Duration::from_secs(10);

struct Fixture {
    first: PostgresProvider,
    second: PostgresProvider,
    inspect: PgConnection,
    second_name: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("isolated PostgreSQL test DSN required")
        .parse()
        .expect("invalid PostgreSQL test DSN");
    let options = options.disable_statement_logging();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("dep_test_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let second_name = format!("{schema}-peer");
    let result = tokio::spawn(async move {
        let first = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(
            scoped.clone().application_name(&second_name), NonZeroU32::MIN, BUDGET,
        ).await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
               SELECT id, id, 'fixture', '2026-01-01T00:00:00Z', $2, $3 FROM unnest($1::text[]) AS id")
            .bind([PRODUCT, OTHER].as_slice()).bind(AUTH_VERSION).bind(KEY_VERSION)
            .execute(&mut inspect).await.unwrap();
        test(Fixture { first, second, inspect, second_name }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

fn admission(proposed: u32, generation: u32) -> EndpointAdmission {
    EndpointAdmission {
        proposed_endpoint: format!("dep_{proposed:032x}"),
        existing_endpoint: None,
        connection_id: format!("dcn_{generation:032x}"),
        product_id: PRODUCT.into(),
        device_id: DEVICE.into(),
        runtime_instance_id: format!("runtime-{generation}"),
        owner_node_id: format!("owner-{generation}"),
        rpc_url: format!("http://127.0.0.1:{}", 10000 + generation),
        rpc_credential: SealedRoutingCredential::try_from(json!({
            "$secret": {"kid": "fixture", "nonce": format!("{generation:016x}"),
                        "ct": format!("{generation:080x}AA")},
        }))
        .unwrap(),
        product_auth_version: AUTH_VERSION,
        product_key_version: KEY_VERSION,
        jwt_expires_at: f64::MAX,
    }
}

fn reconnect(route: &EndpointRoute, generation: u32) -> EndpointAdmission {
    EndpointAdmission {
        existing_endpoint: Some(route.endpoint.clone()),
        ..admission(generation, generation)
    }
}

async fn counts(connection: &mut PgConnection) -> (i64, i64) {
    query_as(
        "SELECT (SELECT count(*) FROM device_endpoint_bindings),
                     (SELECT count(*) FROM device_endpoint_connections)",
    )
    .fetch_one(connection)
    .await
    .unwrap()
}

async fn db_now(connection: &mut PgConnection) -> f64 {
    query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision")
        .fetch_one(connection)
        .await
        .unwrap()
}

async fn wait_until_expired(connection: &mut PgConnection, deadline: f64) {
    query(
        "SELECT pg_catalog.pg_sleep(GREATEST(0.0, $1 -
                EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision) + 0.01)",
    )
    .bind(deadline)
    .execute(connection)
    .await
    .unwrap();
}

async fn wait_for_row_lock(connection: &mut PgConnection, name: &str) {
    timeout(Duration::from_secs(6), async {
        loop {
            query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *connection).await.unwrap();
            let waiting: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = $1
                   AND wait_event_type = 'Lock' AND wait_event <> 'advisory')",
            ).bind(name).fetch_one(&mut *connection).await.unwrap();
            if waiting { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("fixture must observe the provider waiting on the PostgreSQL row lock");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_endpoint_concurrent_first_hellos_share_a_binding_and_fence_old_generations() {
    isolated(|mut fixture| async move {
        let (first, second) = tokio::join!(
            fixture.first.endpoint_admit(admission(1, 1)),
            fixture.second.endpoint_admit(admission(2, 2)),
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        assert_eq!(first.endpoint, second.endpoint);
        assert_ne!(first.connection_id, second.connection_id);
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
        let current = fixture
            .first
            .endpoint_current(&first.endpoint, PRODUCT)
            .await
            .unwrap()
            .unwrap();
        assert!([&first.connection_id, &second.connection_id].contains(&&current.connection_id));
        assert!(
            fixture
                .second
                .endpoint_current(&first.endpoint, OTHER)
                .await
                .unwrap()
                .is_none()
        );

        // The registration is private, but a separate authenticated caller may dispatch.
        let access = EndpointAccess::Dispatch { auth_version: AUTH_VERSION, key_version: KEY_VERSION };
        let shared = fixture.second.endpoint_lookup(&first.endpoint, OTHER, access).await.unwrap().unwrap();
        assert_eq!(shared.product_id.as_deref(), Some(PRODUCT));
        assert_eq!(shared.connection_id, current.connection_id);
        for stale in [
            EndpointAccess::Dispatch { auth_version: AUTH_VERSION + 1, key_version: KEY_VERSION },
            EndpointAccess::Dispatch { auth_version: AUTH_VERSION, key_version: KEY_VERSION + 1 },
        ] {
            assert!(fixture.second.endpoint_lookup(&first.endpoint, OTHER, stale).await.unwrap().is_none());
        }

        // Retrying hello without a locator after a lost reply still obtains
        // the stable binding, even with a different proposed locator.
        let retried = fixture
            .second
            .endpoint_admit(admission(3, 3))
            .await
            .unwrap();
        assert_eq!(retried.endpoint, current.endpoint);
        let replacement = fixture
            .first
            .endpoint_admit(reconnect(&retried, 4))
            .await
            .unwrap();
        for old in [&first, &second, &retried] {
            assert!(
                !fixture
                    .second
                    .endpoint_renew(&old.endpoint, &old.connection_id)
                    .await
                    .unwrap()
            );
            fixture
                .second
                .endpoint_release(&old.endpoint, &old.connection_id)
                .await
                .unwrap();
        }
        let current = fixture
            .second
            .endpoint_current(&replacement.endpoint, PRODUCT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.connection_id, replacement.connection_id);
        assert_eq!(current.device_id, DEVICE);
        assert_eq!(current.product_id.as_deref(), Some(PRODUCT));
        assert_eq!(current.runtime_instance_id, "runtime-4");
        assert_eq!(current.owner_node_id, "owner-4");
        assert_eq!(current.rpc_url, "http://127.0.0.1:10004");
        assert_eq!(
            current.rpc_credential.as_value(),
            replacement.rpc_credential.as_value()
        );
        assert_eq!(
            (current.product_auth_version, current.product_key_version),
            (Some(AUTH_VERSION), Some(KEY_VERSION))
        );
        let mut reused = reconnect(&replacement, 4);
        reused.owner_node_id = "different-owner".into();
        assert!(matches!(
            fixture.second.endpoint_admit(reused).await,
            Err(EndpointError::BindingRejected)
        ));
        assert_eq!(
            fixture
                .second
                .endpoint_current(&replacement.endpoint, PRODUCT)
                .await
                .unwrap()
                .unwrap()
                .owner_node_id,
            replacement.owner_node_id
        );

        fixture
            .second
            .endpoint_release(&replacement.endpoint, &replacement.connection_id)
            .await
            .unwrap();
        assert!(
            fixture
                .first
                .endpoint_current(&replacement.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(counts(&mut fixture.inspect).await, (1, 0));
        let later = fixture
            .first
            .endpoint_admit(reconnect(&replacement, 5))
            .await
            .unwrap();
        assert_eq!(later.endpoint, replacement.endpoint);
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_endpoint_never_overwrites_a_different_product_or_device_binding() {
    isolated(|mut fixture| async move {
        let (first, second) = tokio::join!(
            fixture.first.endpoint_admit(admission(11, 11)),
            fixture.second.endpoint_admit(EndpointAdmission {
                product_id: OTHER.into(),
                device_id: "other-desktop".into(),
                ..admission(11, 12)
            }),
        );
        let winner = match (first, second) {
            (Ok(winner), Err(EndpointError::BindingRejected))
            | (Err(EndpointError::BindingRejected), Ok(winner)) => winner,
            _ => panic!("the proposed endpoint can bind only one pair"),
        };
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
        let other_product = if winner.product_id.as_deref() == Some(PRODUCT) {
            OTHER
        } else {
            PRODUCT
        };
        for (product, device, asserted) in [
            (
                other_product,
                winner.device_id.as_str(),
                winner.endpoint.clone(),
            ),
            (
                winner.product_id.as_deref().unwrap(),
                "impostor-device",
                winner.endpoint.clone(),
            ),
            (
                winner.product_id.as_deref().unwrap(),
                winner.device_id.as_str(),
                admission(99, 99).proposed_endpoint,
            ),
        ] {
            assert!(matches!(
                fixture
                    .second
                    .endpoint_admit(EndpointAdmission {
                        product_id: product.into(),
                        device_id: device.into(),
                        existing_endpoint: Some(asserted),
                        ..admission(20, 20)
                    })
                    .await,
                Err(EndpointError::BindingRejected)
            ));
        }
        assert!(
            fixture
                .first
                .endpoint_current(&winner.endpoint, other_product)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fixture
                .first
                .endpoint_current(&winner.endpoint, winner.product_id.as_deref().unwrap())
                .await
                .unwrap()
                .unwrap()
                .connection_id,
            winner.connection_id
        );
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
    })
    .await;
}

#[tokio::test]
async fn postgres_endpoint_current_and_renew_use_live_product_versions() {
    isolated(|mut fixture| async move {
        let mut admission = admission(1, 1);
        let jwt_expires = db_now(&mut fixture.inspect).await + 2.0;
        admission.jwt_expires_at = jwt_expires;
        let before = db_now(&mut fixture.inspect).await;
        let first = fixture.first.endpoint_admit(admission).await.unwrap();
        let (connected, expires): (f64, f64) = query_as(
            "SELECT connected_at, expires_at FROM device_endpoint_connections WHERE endpoint = $1",
        )
        .bind(&first.endpoint)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        assert!(connected >= before && connected <= db_now(&mut fixture.inspect).await);
        assert_eq!(expires - connected, f64::from(CONNECTION_TTL_SECONDS));

        wait_until_expired(&mut fixture.inspect, jwt_expires).await;
        let mut fresh = reconnect(&first, 2);
        fresh.jwt_expires_at = jwt_expires;
        assert!(matches!(
            fixture.first.endpoint_admit(fresh).await,
            Err(EndpointError::AuthorizationRejected)
        ));
        assert!(
            fixture
                .second
                .endpoint_renew(&first.endpoint, &first.connection_id)
                .await
                .unwrap()
        );
        assert!(
            fixture
                .first
                .endpoint_current(&first.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_some()
        );
        let renewed: f64 = query_scalar("SELECT expires_at FROM device_endpoint_connections")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        assert!(renewed > expires);

        for change in [
            "product_auth_version = product_auth_version + 1",
            "product_key_version = product_key_version + 1",
        ] {
            let current = fixture
                .first
                .endpoint_current(&first.endpoint, PRODUCT)
                .await
                .unwrap()
                .unwrap();
            query(&format!("UPDATE products SET {change} WHERE id = $1"))
                .bind(PRODUCT)
                .execute(&mut fixture.inspect)
                .await
                .unwrap();
            assert!(
                fixture
                    .second
                    .endpoint_current(&current.endpoint, PRODUCT)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !fixture
                    .second
                    .endpoint_renew(&current.endpoint, &current.connection_id)
                    .await
                    .unwrap()
            );
            let generation = if change.starts_with("product_auth_version") {
                3
            } else {
                4
            };
            assert!(matches!(
                fixture
                    .second
                    .endpoint_admit(EndpointAdmission {
                        product_auth_version: current.product_auth_version.unwrap(),
                        product_key_version: current.product_key_version.unwrap(),
                        ..reconnect(&first, generation)
                    })
                    .await,
                Err(EndpointError::AuthorizationRejected)
            ));
            let mut fresh = reconnect(&first, generation);
            fresh.product_auth_version = AUTH_VERSION + 1;
            fresh.product_key_version = KEY_VERSION + i64::from(generation == 4);
            let authenticated = fixture.first.endpoint_admit(fresh).await.unwrap();
            assert_eq!(authenticated.endpoint, first.endpoint);
        }
        let current = fixture
            .first
            .endpoint_current(&first.endpoint, PRODUCT)
            .await
            .unwrap()
            .unwrap();
        query("UPDATE products SET status = 'disabled' WHERE id = $1")
            .bind(PRODUCT)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert!(
            fixture
                .second
                .endpoint_current(&current.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !fixture
                .second
                .endpoint_renew(&current.endpoint, &current.connection_id)
                .await
                .unwrap()
        );
        assert!(matches!(
            fixture
                .second
                .endpoint_admit(EndpointAdmission {
                    product_auth_version: AUTH_VERSION + 1,
                    product_key_version: KEY_VERSION + 1,
                    ..reconnect(&current, 5)
                })
                .await,
            Err(EndpointError::AuthorizationRejected)
        ));
        query("DELETE FROM products WHERE id = $1")
            .bind(PRODUCT)
            .execute(&mut fixture.inspect)
            .await
            .unwrap();
        assert!(
            fixture
                .second
                .endpoint_current(&current.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !fixture
                .second
                .endpoint_renew(&current.endpoint, &current.connection_id)
                .await
                .unwrap()
        );
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_endpoint_admission_rechecks_jwt_after_waiting_for_the_binding() {
    isolated(|mut fixture| async move {
        let prior = fixture.first.endpoint_admit(admission(1, 1)).await.unwrap();
        let mut held = fixture.inspect.begin().await.unwrap();
        query("SELECT endpoint FROM device_endpoint_bindings WHERE endpoint = $1 FOR UPDATE")
            .bind(&prior.endpoint)
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let jwt_expires = db_now(&mut held).await + 3.0;
        let mut fresh = reconnect(&prior, 2);
        fresh.jwt_expires_at = jwt_expires;
        let peer = fixture.second.clone();
        let waiting = tokio::spawn(async move { peer.endpoint_admit(fresh).await });
        wait_for_row_lock(&mut held, &fixture.second_name).await;
        assert!(db_now(&mut held).await < jwt_expires);
        wait_until_expired(&mut held, jwt_expires).await;
        held.commit().await.unwrap();

        assert!(matches!(
            waiting.await.unwrap(),
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_eq!(
            fixture
                .first
                .endpoint_current(&prior.endpoint, PRODUCT)
                .await
                .unwrap()
                .unwrap()
                .connection_id,
            prior.connection_id
        );
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_endpoint_admission_rechecks_product_after_waiting_for_revocation() {
    isolated(|mut fixture| async move {
        let mut held = fixture.inspect.begin().await.unwrap();
        query("UPDATE products SET product_auth_version = product_auth_version + 1 WHERE id = $1")
            .bind(PRODUCT)
            .execute(&mut *held)
            .await
            .unwrap();
        let peer = fixture.second.clone();
        let waiting = tokio::spawn(async move { peer.endpoint_admit(admission(1, 1)).await });
        wait_for_row_lock(&mut held, &fixture.second_name).await;
        held.commit().await.unwrap();

        assert!(matches!(
            waiting.await.unwrap(),
            Err(EndpointError::AuthorizationRejected)
        ));
        assert_eq!(counts(&mut fixture.inspect).await, (0, 0));
        let admitted = fixture
            .first
            .endpoint_admit(EndpointAdmission {
                product_auth_version: AUTH_VERSION + 1,
                ..admission(2, 2)
            })
            .await
            .unwrap();
        assert_eq!(admitted.product_auth_version, Some(AUTH_VERSION + 1));
        assert_eq!(counts(&mut fixture.inspect).await, (1, 1));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_endpoint_renew_does_not_revive_a_generation_expired_while_waiting() {
    isolated(|mut fixture| async move {
        let route = fixture.first.endpoint_admit(admission(1, 1)).await.unwrap();
        let expires: f64 = query_scalar(
            "UPDATE device_endpoint_connections SET expires_at =
                EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision + 3
             WHERE endpoint = $1 RETURNING expires_at",
        )
        .bind(&route.endpoint)
        .fetch_one(&mut fixture.inspect)
        .await
        .unwrap();
        let mut held = fixture.inspect.begin().await.unwrap();
        query("SELECT endpoint FROM device_endpoint_connections WHERE endpoint = $1 FOR UPDATE")
            .bind(&route.endpoint)
            .fetch_one(&mut *held)
            .await
            .unwrap();
        let peer = fixture.second.clone();
        let (endpoint, generation) = (route.endpoint.clone(), route.connection_id.clone());
        let waiting =
            tokio::spawn(async move { peer.endpoint_renew(&endpoint, &generation).await });
        wait_for_row_lock(&mut held, &fixture.second_name).await;
        assert!(db_now(&mut held).await < expires);
        wait_until_expired(&mut held, expires).await;
        held.commit().await.unwrap();

        assert!(!waiting.await.unwrap().unwrap());
        assert!(
            fixture
                .first
                .endpoint_current(&route.endpoint, PRODUCT)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(fixture.first.endpoint_cleanup().await.unwrap(), 1);
        assert_eq!(counts(&mut fixture.inspect).await, (1, 0));
        let renewed = fixture
            .first
            .endpoint_admit(reconnect(&route, 2))
            .await
            .unwrap();
        assert_eq!(renewed.endpoint, route.endpoint);
        assert_ne!(renewed.connection_id, route.connection_id);
    })
    .await;
}

#[tokio::test]
async fn postgres_endpoint_cleanup_is_capped_and_preserves_a_replacement_and_bindings() {
    isolated(|mut fixture| async move {
        let route = fixture.first.endpoint_admit(admission(1, 1)).await.unwrap();
        query("UPDATE device_endpoint_connections SET expires_at = 0 WHERE endpoint = $1")
            .bind(&route.endpoint).execute(&mut fixture.inspect).await.unwrap();
        query(
            "WITH bindings AS (
                 INSERT INTO device_endpoint_bindings (endpoint, product_id, device_id, created_at)
                 SELECT 'seed-e' || i, $1, 'seed-d' || i, 0 FROM pg_catalog.generate_series(1, $2::integer) AS i
                 RETURNING endpoint
             ) INSERT INTO device_endpoint_connections
                 (endpoint, connection_id, runtime_instance_id, owner_node_id, rpc_url, rpc_credential,
                  product_auth_version, product_key_version, connected_at, expires_at)
               SELECT endpoint, 'seed-c' || endpoint, 'fixture-runtime', 'fixture-owner',
                      'http://127.0.0.1:10000', $3, $4, $5, 0, 1 FROM bindings",
        )
        .bind(PRODUCT).bind(i32::try_from(CLEANUP_BATCH + 1).unwrap())
        .bind(route.rpc_credential.as_value().to_string()).bind(AUTH_VERSION).bind(KEY_VERSION)
        .execute(&mut fixture.inspect).await.unwrap();
        let expected_bindings = i64::from(CLEANUP_BATCH + 2);
        assert_eq!(counts(&mut fixture.inspect).await, (expected_bindings, expected_bindings));
        let mut held = fixture.inspect.begin().await.unwrap();
        query("SELECT endpoint FROM device_endpoint_connections WHERE endpoint = $1 FOR UPDATE")
            .bind(&route.endpoint).fetch_one(&mut *held).await.unwrap();
        let removed = timeout(Duration::from_secs(3), fixture.second.endpoint_cleanup()).await.unwrap().unwrap();
        assert_eq!(removed, u64::from(CLEANUP_BATCH));
        assert_eq!(counts(&mut held).await, (expected_bindings, 2));
        held.commit().await.unwrap();
        let replacement = fixture.first.endpoint_admit(reconnect(&route, 2)).await.unwrap();
        assert_eq!(fixture.second.endpoint_cleanup().await.unwrap(), 1);
        assert_eq!(fixture.second.endpoint_cleanup().await.unwrap(), 0);
        assert_eq!(counts(&mut fixture.inspect).await, (expected_bindings, 1));
        assert_eq!(fixture.second.endpoint_current(&route.endpoint, PRODUCT).await.unwrap().unwrap().connection_id,
                   replacement.connection_id);
    }).await;
}

#[tokio::test]
async fn postgres_endpoint_current_rejects_an_invalid_stored_credential() {
    isolated(|mut fixture| async move {
        let route = fixture.first.endpoint_admit(admission(1, 1)).await.unwrap();
        query("UPDATE device_endpoint_connections SET rpc_credential = '\"invalid fixture value\"' WHERE endpoint = $1")
            .bind(&route.endpoint).execute(&mut fixture.inspect).await.unwrap();
        assert!(matches!(fixture.second.endpoint_current(&route.endpoint, PRODUCT).await,
            Err(StoreError::InconsistentState)));
    }).await;
}

#[path = "support/independent_endpoint.rs"]
mod independent_endpoint;

// @proves DE-01 DE-02 DE-03 DE-04 DE-06
#[tokio::test]
async fn independent_registration_is_stable_and_fences_other_connections() {
    isolated(|fixture| async move {
        independent_endpoint::verify(&fixture.first, &fixture.second, |n| admission(n,n)).await;
    }).await;
}
