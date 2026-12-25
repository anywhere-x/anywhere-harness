//! delivery-fair-scan, candidate side, on SQLite. The scenario itself lives in
//! `support/delivery_candidate_scenario.rs` and is shared with the PostgreSQL
//! and MySQL contract files; this file only supplies the provider.
//!
//! SQLite needs no external fixture, so this target runs in the plain suite
//! and is deliberately not feature-gated: a gate here would make the plain
//! suite skip it silently.
// @scenario delivery-fair-scan@7019fcf51e38c785
// @proves P-02 O-06

#[path = "support/delivery_candidate_scenario.rs"]
mod scenario;

use anywhere_engine_store::providers::sqlite::SqliteProvider;
use scenario::{Inspector, Nodes, PRODUCT, claim_scenario, create_main_agent, requeue_scenario, scenario};
use std::num::NonZeroU16;

#[tokio::test]
async fn sqlite_offers_due_deliveries_earliest_first_without_held_or_future_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fair-scan.sqlite");
    let first = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let second = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let inspector = rusqlite::Connection::open(&path).unwrap();
    inspector
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, 'fixture', 'fixture', '2026-01-01')",
            [PRODUCT.product_id],
        )
        .unwrap();
    let session = create_main_agent(&SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap()).await;
    let mut nodes = Nodes::new(first, second, Inspector::Sqlite(inspector), session);
    scenario(&mut nodes).await;
    claim_scenario(&mut nodes).await;
    requeue_scenario(&mut nodes).await;
}
