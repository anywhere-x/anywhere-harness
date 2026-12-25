use super::backend;

type Provider = super::PostgresProvider;
type Connection = sqlx_postgres::PgConnection;
type DbRow = sqlx_postgres::PgRow;
const MYSQL: bool = false;

type DbNote = Vec<u8>;

fn decode_note(note: DbNote) -> Result<String, StoreError> {
    String::from_utf8(note).map_err(|_| StoreError::InconsistentState)
}

include!("../../process_reads_sqlx.rs");

async fn read_publication_batch(
    provider: &Provider, product_id: &str, session_id: &str, revision: i64,
) -> Result<Option<ProcessDirectoryBatch>, StoreError> {
    let (owner, session) = (product_id.to_owned(), session_id.to_owned());
    provider.read_snapshot(move |conn| Box::pin(async move {
        publication_batch(directory(conn, &owner, &session, ProcessDirectoryRead::Publish { revision }).await)
    })).await
}
