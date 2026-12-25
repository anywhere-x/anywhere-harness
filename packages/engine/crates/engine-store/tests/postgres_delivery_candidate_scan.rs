//! delivery-fair-scan, candidate side, on PostgreSQL. The scenario lives in
//! `support/delivery_candidate_scenario.rs`; this file supplies the provider
//! and an isolated database. It runs only in the PostgreSQL cluster lane.
#![cfg(feature = "database-contract-tests")]
// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @proves P-02 O-06

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

#[path = "support/delivery_candidate_scenario.rs"]
mod scenario;

use anywhere_engine_store::providers::postgres::PostgresProvider;
use scenario::{Inspector, Nodes, PRODUCT, BUDGET, claim_scenario, create_main_agent, requeue_scenario, scenario};
use sqlx_core::{connection::{ConnectOptions, Connection}, query::query};
use sqlx_postgres::{PgConnectOptions, PgConnection};
use std::{env, num::NonZeroU32};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_offers_due_deliveries_earliest_first_without_held_or_future_rows() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("set ANYWHERE_TEST_POSTGRES_URL for database contract tests")
        .parse::<PgConnectOptions>()
        .expect("invalid PostgreSQL test connection configuration")
        .disable_statement_logging();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let nonce: String = sqlx_core::query_scalar::query_scalar(
        "SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    let database = format!("fair_scan_{}", nonce.to_ascii_lowercase());
    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &database).await;
    let result = tokio::spawn(async move {
        let first = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        first.initialize_schema().await.unwrap();
        let second = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
        let mut inspector = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, 'fixture', 'fixture', '2026-01-01')")
            .bind(PRODUCT.product_id).execute(&mut inspector).await.unwrap();
        let session = create_main_agent(&PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET).await.unwrap()).await;
        let mut nodes = Nodes::new(first, second, Inspector::Postgres(inspector), session);
        scenario(&mut nodes).await;
        claim_scenario(&mut nodes).await;
        requeue_scenario(&mut nodes).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}
