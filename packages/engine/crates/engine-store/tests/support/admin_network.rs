#[path = "pg_statement_counts.rs"]
mod pg_statement_counts;
use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
use sqlx_core::{connection::Connection, error::Error as SqlxError, query::query};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const BUDGET: Duration = Duration::from_secs(10);
const POOL: NonZeroU32 = NonZeroU32::new(2).unwrap();

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_admin_store_contract() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("set ANYWHERE_TEST_POSTGRES_URL to a dedicated test server")
        .parse()
        .unwrap_or_else(|_| panic!("invalid PostgreSQL fixture URL"));
    let mut setup = sql(
        PgConnection::connect_with(&options).await,
        "connect PostgreSQL fixture",
    );
    let name = namespace();
    let scoped = pg_statement_counts::isolate_database(&mut setup, &options, &name).await;
    let result = tokio::spawn(async move {
        let first = PostgresProvider::connect(scoped.clone(), POOL, BUDGET)
            .await
            .unwrap();
        let second = PostgresProvider::connect(scoped, POOL, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        super::contract(&first, &second).await;
        first.close().await.unwrap();
        second.close().await.unwrap();
    })
    .await;
    pg_statement_counts::drop_database(&mut setup, &name, true).await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_admin_store_contract() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL to a dedicated test server")
        .parse()
        .unwrap_or_else(|_| panic!("invalid MySQL fixture URL"));
    let mut setup = sql(
        MySqlConnection::connect_with(&options).await,
        "connect MySQL fixture",
    );
    let name = namespace();
    sql(
        query(&format!("CREATE DATABASE {name}"))
            .execute(&mut setup)
            .await,
        "provision MySQL fixture",
    );
    let scoped = options.database(&name);
    let result = tokio::spawn(async move {
        let first = MysqlProvider::connect(scoped.clone(), POOL, BUDGET)
            .await
            .unwrap();
        let second = MysqlProvider::connect(scoped, POOL, BUDGET).await.unwrap();
        first.initialize_schema().await.unwrap();
        super::contract(&first, &second).await;
    })
    .await;
    sql(
        query(&format!("DROP DATABASE {name}"))
            .execute(&mut setup)
            .await,
        "retire MySQL fixture",
    );
    result.unwrap();
}

fn namespace() -> String {
    let random = getrandom::u64().unwrap();
    format!("admin_contract_{}_{random:016x}", std::process::id())
}

fn sql<T>(result: Result<T, SqlxError>, action: &str) -> T {
    result.unwrap_or_else(|error| {
        let code = error.as_database_error().and_then(|error| error.code());
        panic!("{action}: {}", code.as_deref().unwrap_or("driver error"));
    })
}
