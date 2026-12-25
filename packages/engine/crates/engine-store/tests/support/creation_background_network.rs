#[path = "pg_statement_counts.rs"]
mod pg_statement_counts;
use std::{
    env,
    num::NonZeroU32,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    error::Error,
    query::query,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

use super::{Fixture, creation_contract, reopen_archive_contract};

const BUDGET: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_creation_background() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("set ANYWHERE_TEST_POSTGRES_URL for a dedicated PostgreSQL fixture")
        .parse()
        .unwrap_or_else(|_| panic!("invalid PostgreSQL fixture options"));
    assert!(
        options.get_host() == "127.0.0.1" && options.get_socket().is_none(),
        "use a dedicated TCP loopback PostgreSQL fixture"
    );
    let options = options.disable_statement_logging();
    let namespace = fresh_namespace();
    let mut connection = sql(
        PgConnection::connect_with(&options).await,
        "connect PostgreSQL fixture",
    );
    let scoped = pg_statement_counts::isolate_database(&mut connection, &options, &namespace).await;
    let outcome = tokio::spawn(async move {
        let first = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let control = sql(
            PgConnection::connect_with(&scoped).await,
            "connect test schema",
        );
        let (session, background) =
            creation_contract(&first, &second, Fixture::Postgres(control)).await;
        drop(first);
        drop(second);
        let reopened = PostgresProvider::connect(scoped, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        reopen_archive_contract(&reopened, &session, background).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut connection, &namespace, true).await;
    outcome.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_creation_background() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL for a dedicated MySQL fixture")
        .parse()
        .unwrap_or_else(|_| panic!("invalid MySQL fixture options"));
    assert!(
        options.get_host() == "127.0.0.1" && options.get_socket().is_none(),
        "use a dedicated TCP loopback MySQL fixture"
    );
    let options = options.disable_statement_logging();
    let namespace = fresh_namespace();
    let mut connection = sql(
        MySqlConnection::connect_with(&options).await,
        "connect MySQL fixture",
    );
    sql(
        query(&format!("CREATE DATABASE {namespace}"))
            .execute(&mut connection)
            .await,
        "create test database",
    );
    let scoped = options.database(&namespace);
    let outcome = tokio::spawn(async move {
        let first = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let control = sql(
            MySqlConnection::connect_with(&scoped).await,
            "connect test database",
        );
        let (session, background) =
            creation_contract(&first, &second, Fixture::Mysql(control)).await;
        drop(first);
        drop(second);
        let reopened = MysqlProvider::connect(scoped, NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        reopen_archive_contract(&reopened, &session, background).await;
    })
    .await;
    sql(
        query(&format!("DROP DATABASE {namespace}"))
            .execute(&mut connection)
            .await,
        "drop test database",
    );
    outcome.unwrap();
}

fn fresh_namespace() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("creation_background_{}_{now}", std::process::id())
}

fn sql<T>(result: Result<T, Error>, action: &str) -> T {
    result.unwrap_or_else(|error| {
        let code = error.as_database_error().and_then(|error| error.code());
        panic!("{action}: {}", code.as_deref().unwrap_or("driver error"));
    })
}
