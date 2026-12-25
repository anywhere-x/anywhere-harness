#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves DI-02 DI-04
// @scenario deployment-identity-auth-provenance@10a595da429c1af1

#[path = "support/product_rotation.rs"]
mod rotation;

use std::{
    env,
    num::NonZeroU32,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, ProductRecord, ProductSource,
        ProductStatus, ProductStore, SessionAdmission, StoreError,
    },
};
use sqlx_core::{
    connection::Connection, error::Error as SqlxError, query::query, query_scalar::query_scalar,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const BUDGET: Duration = Duration::from_secs(10);
const POOL_SIZE: NonZeroU32 = NonZeroU32::new(2).unwrap();
const PRODUCT_ID: &str = "FixtureProduct";
// The Store preserves public key material. Cryptographic validation happens at the identity entry.
const FIRST_KEY: &str = "-----BEGIN PUBLIC KEY-----\nZmlyc3Q=\n-----END PUBLIC KEY-----\n";
const SECOND_KEY: &str = "-----BEGIN PUBLIC KEY-----\nc2Vjb25k\n-----END PUBLIC KEY-----\n";
const THIRD_KEY: &str = "-----BEGIN PUBLIC KEY-----\ndGhpcmQ=\n-----END PUBLIC KEY-----\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_product_store_contract() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("PostgreSQL fixture requires ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap_or_else(|_| panic!("invalid PostgreSQL fixture connection options"));
    let mut setup = sql(
        PgConnection::connect_with(&options).await,
        "connect to PostgreSQL fixture",
    );
    let namespace = fresh_namespace();
    let options = pg_statement_counts::isolate_database(&mut setup, &options, &namespace).await;
    let result = tokio::spawn(async move {
        let first = PostgresProvider::connect(options.clone(), POOL_SIZE, BUDGET)
            .await
            .unwrap_or_else(|_| panic!("connect first PostgreSQL provider"));
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(options.clone(), POOL_SIZE, BUDGET)
            .await
            .unwrap_or_else(|_| panic!("connect second PostgreSQL provider"));
        let control = sql(
            PgConnection::connect_with(&options).await,
            "connect PostgreSQL fixture control",
        );
        product_contract(&first, &second, Control::Postgres(control)).await;
        rotation::assert_rotation_contract(&first, &second).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut setup, &namespace, true).await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_product_store_contract() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("MySQL fixture requires ANYWHERE_TEST_MYSQL_URL")
        .parse()
        .unwrap_or_else(|_| panic!("invalid MySQL fixture connection options"));
    let mut setup = sql(
        MySqlConnection::connect_with(&options).await,
        "connect to MySQL fixture",
    );
    let namespace = fresh_namespace();
    sql(
        query(&format!("CREATE DATABASE {namespace}"))
            .execute(&mut setup)
            .await,
        "create MySQL fixture database",
    );
    let namespace_for_test = namespace.clone();
    let result = tokio::spawn(async move {
        let options = options.database(&namespace_for_test);
        let first = MysqlProvider::connect(options.clone(), POOL_SIZE, BUDGET)
            .await
            .unwrap_or_else(|_| panic!("connect first MySQL provider"));
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(options.clone(), POOL_SIZE, BUDGET)
            .await
            .unwrap_or_else(|_| panic!("connect second MySQL provider"));
        let control = sql(
            MySqlConnection::connect_with(&options).await,
            "connect MySQL fixture control",
        );
        product_contract(&first, &second, Control::Mysql(control)).await;
        rotation::assert_rotation_contract(&first, &second).await;
    })
    .await;
    sql(
        query(&format!("DROP DATABASE {namespace}"))
            .execute(&mut setup)
            .await,
        "drop temporary MySQL fixture database",
    );
    result.unwrap();
}

async fn product_contract<T: ProductStore + CreateSessionWithBackground>(
    first: &T,
    second: &T,
    mut control: Control,
) {
    let name = "产".repeat(200);
    assert!(
        second
            .product_auth_snapshot(PRODUCT_ID)
            .await
            .unwrap()
            .is_none()
    );
    let product = first
        .product_put(PRODUCT_ID, &name, FIRST_KEY)
        .await
        .unwrap();
    assert_product(&product, &name, FIRST_KEY, ProductStatus::Enabled, 1, 1);
    assert!(matches!(
        second
            .product_put(PRODUCT_ID, "Duplicate", SECOND_KEY)
            .await,
        Err(StoreError::RequestConflict)
    ));
    for unknown in ["fixtureproduct", "FixtureProduct ", "FixtureProduct\0"] {
        assert!(
            second
                .product_auth_snapshot(unknown)
                .await
                .unwrap()
                .is_none()
        );
    }

    let lower_bound = control.clock().await;
    let snapshot = second
        .product_auth_snapshot(PRODUCT_ID)
        .await
        .unwrap()
        .unwrap();
    let upper_bound = control.clock().await;
    assert!(
        (lower_bound..=upper_bound).contains(&snapshot.now),
        "snapshot must use the database epoch clock"
    );
    assert_product(
        &snapshot.product,
        &name,
        FIRST_KEY,
        ProductStatus::Enabled,
        1,
        1,
    );
    let mut principal = ProductSource {
        product_id: &snapshot.product.id,
        product_auth_version: snapshot.product.product_auth_version,
        product_key_version: snapshot.product.product_key_version,
        expires_at: snapshot.now + 60.0,
    };
    assert!(matches!(
        admit(first, principal, "first").await,
        Ok(SessionAdmission::Created(_))
    ));
    assert!(matches!(
        admit(
            first,
            ProductSource {
                expires_at: lower_bound - 1.0,
                ..principal
            },
            "expired"
        )
        .await,
        Err(StoreError::UnverifiedProduct)
    ));

    let local = second
        .product_register_local("local-create", "Local registration", FIRST_KEY)
        .await
        .unwrap();
    assert_eq!(local.id, "local-create");
    assert_eq!(
        (
            local.product_auth_version,
            local.product_key_version,
            local.product_revision
        ),
        (1, 1, 1)
    );
    assert_eq!(local.status, ProductStatus::Enabled);

    let rotated = second
        .product_register_local(PRODUCT_ID, "Replacement name", SECOND_KEY)
        .await
        .unwrap();
    assert_product(&rotated, &name, SECOND_KEY, ProductStatus::Enabled, 2, 2);
    let stored = first.product_get(PRODUCT_ID).await.unwrap().unwrap();
    assert_product(&stored, &name, SECOND_KEY, ProductStatus::Enabled, 2, 2);
    assert!(matches!(
        admit(first, principal, "after-rotation").await,
        Err(StoreError::UnverifiedProduct)
    ));
    principal.product_key_version = stored.product_key_version;
    let wrong_auth_version = ProductSource {
        product_auth_version: principal.product_auth_version + 1,
        ..principal
    };
    assert!(matches!(
        admit(first, wrong_auth_version, "after-rotation").await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert!(matches!(
        admit(first, principal, "after-rotation").await,
        Ok(SessionAdmission::Created(_))
    ));

    let (left, right) = tokio::join!(
        first.product_register_local(PRODUCT_ID, "Left", FIRST_KEY),
        second.product_register_local(PRODUCT_ID, "Right", THIRD_KEY),
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_eq!(left.public_key_pem, FIRST_KEY);
    assert_eq!(right.public_key_pem, THIRD_KEY);
    let mut receipts = [left, right];
    receipts.sort_by_key(|product| product.product_key_version);
    for (receipt, version) in receipts.iter().zip([3, 4]) {
        assert_product(
            receipt,
            &name,
            &receipt.public_key_pem,
            ProductStatus::Enabled,
            version,
            version,
        );
    }
    let persisted = second.product_get(PRODUCT_ID).await.unwrap().unwrap();
    assert_product(
        &persisted,
        &name,
        &receipts[1].public_key_pem,
        ProductStatus::Enabled,
        4,
        4,
    );
    principal.product_key_version = persisted.product_key_version;
    assert!(matches!(
        admit(second, principal, "before-disable").await,
        Ok(SessionAdmission::Created(_))
    ));

    // Set status through the fixture connection, the same facts an administrator would commit.
    control.disable_product().await;
    let disabled = first
        .product_auth_snapshot(PRODUCT_ID)
        .await
        .unwrap()
        .unwrap();
    assert_product(
        &disabled.product,
        &name,
        &persisted.public_key_pem,
        ProductStatus::Disabled,
        4,
        5,
    );
    assert!(matches!(
        admit(second, principal, "disabled").await,
        Err(StoreError::UnverifiedProduct)
    ));
    let disabled_rotation = first
        .product_register_local(PRODUCT_ID, "Still disabled", SECOND_KEY)
        .await
        .unwrap();
    assert_product(
        &disabled_rotation,
        &name,
        SECOND_KEY,
        ProductStatus::Disabled,
        5,
        6,
    );
    principal.product_key_version = disabled_rotation.product_key_version;
    assert!(matches!(
        admit(second, principal, "disabled-rotated").await,
        Err(StoreError::UnverifiedProduct)
    ));

    control.set_maximum_revision().await;
    assert!(matches!(
        first
            .product_register_local(PRODUCT_ID, "Overflow", THIRD_KEY)
            .await,
        Err(StoreError::RequestConflict)
    ));
    let preserved = second.product_get(PRODUCT_ID).await.unwrap().unwrap();
    assert_product(
        &preserved,
        &name,
        SECOND_KEY,
        ProductStatus::Disabled,
        5,
        i64::MAX,
    );
    let private_key_shape =
        "-----BEGIN PRIVATE KEY-----\nZml4dHVyZQ==\n-----END PRIVATE KEY-----\n";
    assert!(matches!(
        first
            .product_put("invalid-key", "Invalid key", private_key_shape)
            .await,
        Err(StoreError::InvalidIdentity)
    ));
    assert!(second.product_get("invalid-key").await.unwrap().is_none());
}

/// A session creation through the current entry (`POST /sessions/create`): the
/// probe for whether a product's credential is accepted right now.
async fn admit(
    store: &impl CreateSessionWithBackground,
    product: ProductSource<'_>,
    request_id: &str,
) -> Result<SessionAdmission, StoreError> {
    store
        .create_session_current(
            NewSession {
                product,
                request_id,
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
}

fn assert_product(
    product: &ProductRecord,
    name: &str,
    public_key: &str,
    status: ProductStatus,
    key_version: i64,
    revision: i64,
) {
    assert_eq!(product.id, PRODUCT_ID);
    assert_eq!(product.name, name);
    assert_eq!(product.public_key_pem, public_key);
    assert_eq!(product.status, status);
    assert_eq!(
        (
            product.product_auth_version,
            product.product_key_version,
            product.product_revision
        ),
        (1, key_version, revision)
    );
}

enum Control {
    Postgres(PgConnection),
    Mysql(MySqlConnection),
}

impl Control {
    async fn clock(&mut self) -> f64 {
        let result = match self {
            Self::Postgres(conn) => {
                query_scalar("SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision")
                    .fetch_one(conn)
                    .await
            }
            Self::Mysql(conn) => {
                query_scalar("SELECT UNIX_TIMESTAMP(NOW(6)) + 0E0")
                    .fetch_one(conn)
                    .await
            }
        };
        sql(result, "sample fixture database clock")
    }

    async fn disable_product(&mut self) {
        self.update_product("status = 'disabled', product_revision = product_revision + 1")
            .await;
    }

    async fn set_maximum_revision(&mut self) {
        self.update_product("product_revision = 9223372036854775807")
            .await;
    }

    async fn update_product(&mut self, fixed_columns: &str) {
        let result = match self {
            Self::Postgres(conn) => query(&format!(
                "UPDATE products SET {fixed_columns} WHERE id = $1"
            ))
            .bind(PRODUCT_ID)
            .execute(conn)
            .await
            .map(|result| result.rows_affected()),
            Self::Mysql(conn) => {
                query(&format!("UPDATE products SET {fixed_columns} WHERE id = ?"))
                    .bind(PRODUCT_ID)
                    .execute(conn)
                    .await
                    .map(|result| result.rows_affected())
            }
        };
        assert_eq!(sql(result, "mutate isolated product fixture"), 1);
    }
}

fn fresh_namespace() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("product_contract_{}_{now}", std::process::id())
}

fn sql<T>(result: Result<T, SqlxError>, action: &str) -> T {
    result.unwrap_or_else(|error| {
        let code = error.as_database_error().and_then(|error| error.code());
        panic!("{action}: {}", code.as_deref().unwrap_or("driver error"));
    })
}
