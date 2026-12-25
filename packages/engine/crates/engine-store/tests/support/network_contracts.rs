#[path = "pg_statement_counts.rs"]
mod pg_statement_counts;
use std::{
    env,
    future::Future,
    num::NonZeroU32,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
use sqlx_core::{connection::Connection, query::query};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

use super::{
    PRODUCT, admission_contract,
    image_admission::{Fixture as ImageFixture, image_contract},
    lease_contract,
};

const CONNECTION_BUDGET: Duration = Duration::from_secs(10);

// Collect a panic so the fixture can drop its namespace. The SQLx raw DDL
// future stays on the test thread, where it can borrow the fixture connection.
async fn run_fixture(work: impl Future<Output = ()> + 'static) -> Result<(), tokio::task::JoinError> {
    tokio::task::LocalSet::new()
        .run_until(async move { tokio::task::spawn_local(work).await })
        .await
}

fn fresh_test_namespace() -> String {
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("contract_rust_{}_{clock}", std::process::id())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_implements_the_shared_admission_and_lease_contracts() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut setup = PgConnection::connect_with(&options).await.unwrap();
    let schema = fresh_test_namespace();
    let options = pg_statement_counts::isolate_database(&mut setup, &options, &schema).await;
    let run = run_fixture(async move {
        let max = NonZeroU32::new(2).unwrap();
        let first = PostgresProvider::connect(options.clone(), max, CONNECTION_BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let mut setup = PgConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut setup)
        .await
        .unwrap();
        let second = PostgresProvider::connect(options, max, CONNECTION_BUDGET)
            .await
            .unwrap();
        let id = admission_contract(&first, &second).await;
        lease_contract(&first, &second, &id).await;
        image_contract(&first, &second, ImageFixture::Postgres(setup)).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut setup, &schema, true).await;
    run.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_implements_the_shared_admission_and_lease_contracts() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require ANYWHERE_TEST_MYSQL_URL")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
    let database = fresh_test_namespace();
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    let test_database = database.clone();
    let run = run_fixture(async move {
        let options = options.database(&test_database);
        let max = NonZeroU32::new(2).unwrap();
        let first = MysqlProvider::connect(options.clone(), max, CONNECTION_BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let mut setup = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, ?, 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .bind(PRODUCT.product_id)
        .execute(&mut setup)
        .await
        .unwrap();
        let second = MysqlProvider::connect(options, max, CONNECTION_BUDGET)
            .await
            .unwrap();
        let id = admission_contract(&first, &second).await;
        lease_contract(&first, &second, &id).await;
        image_contract(&first, &second, ImageFixture::Mysql(setup)).await;
    })
    .await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut setup)
        .await
        .unwrap();
    run.unwrap();
}
