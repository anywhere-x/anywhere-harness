use super::backend;

type Provider = super::MysqlProvider;
type Connection = sqlx_mysql::MySqlConnection;
type DbRow = sqlx_mysql::MySqlRow;
const MYSQL: bool = true;

type DbNote = String;

fn decode_note(note: DbNote) -> Result<String, StoreError> {
    Ok(note)
}

include!("../../process_reads_sqlx.rs");

async fn read_publication_batch(
    provider: &Provider, product_id: &str, session_id: &str, revision: i64,
) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
    provider.bounded(async {
        let mut conn = super::begin_read_snapshot(provider).await?;
        let result = directory(&mut conn, product_id, session_id, ProcessDirectoryRead::Publish { revision }).await;
        conn.commit().await?;
        publication_batch(result)
    }).await
}
