#[path = "support/product_rotation.rs"]
mod rotation;

use std::num::NonZeroU16;

use anywhere_engine_store::providers::sqlite::SqliteProvider;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_product_rotate_cas_contract() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("engine.sqlite");
    let first = SqliteProvider::open(&db, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&db, NonZeroU16::MIN).await.unwrap();
    rotation::assert_rotation_contract(&first, &peer).await;
}
