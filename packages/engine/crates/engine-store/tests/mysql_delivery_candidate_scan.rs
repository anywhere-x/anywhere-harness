//! delivery-fair-scan, candidate side, on MySQL. The scenario lives in
//! `support/delivery_candidate_scenario.rs`; this file supplies the provider
//! and an isolated database. It runs only in the MySQL cluster lane.
#![cfg(feature = "database-contract-tests")]
// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @proves P-02 O-06

#[path = "support/delivery_candidate_scenario.rs"]
mod scenario;

use anywhere_engine_store::providers::mysql::MysqlProvider;
use scenario::{Inspector, Nodes, PRODUCT, BUDGET, claim_scenario, create_main_agent, requeue_scenario, scenario};
use sqlx_core::{connection::{ConnectOptions, Connection}, query::query};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use std::{env, num::NonZeroU32};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_offers_due_deliveries_earliest_first_without_held_or_future_rows() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("set ANYWHERE_TEST_MYSQL_URL for database contract tests")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let nonce: String = sqlx_core::query_scalar::query_scalar(
        "SELECT CAST(HEX(RANDOM_BYTES(16)) AS CHAR CHARACTER SET utf8mb4)",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let database = format!("fair_scan_{}", nonce.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        let first = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        let mut inspector = MySqlConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?, 'fixture', 'fixture', '2026-01-01')")
            .bind(PRODUCT.product_id).execute(&mut inspector).await.unwrap();
        let session = create_main_agent(&MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap()).await;
        let mut nodes = Nodes::new(first, second, Inspector::Mysql(inspector), session);
        scenario(&mut nodes).await;
        claim_scenario(&mut nodes).await;
        requeue_scenario(&mut nodes).await;
    }).await;
    query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
    result.unwrap();
}
