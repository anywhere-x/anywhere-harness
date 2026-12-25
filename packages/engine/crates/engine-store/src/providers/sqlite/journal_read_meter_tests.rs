use super::{Connection, attach_counter};

#[test]
fn measures_journal_sources_but_not_multi_row_values_or_conflict_checks() {
    let counts = tempfile::NamedTempFile::new().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(super::super::SCHEMA).unwrap();
    let conn = attach_counter(conn, counts.path()).unwrap();
    let insert = "INSERT INTO journal(product_id,session_id,agent_id,seq,type,source_key,
                         occurred_at,format_version,content,content_digest)";
    let conflict = "ON CONFLICT(product_id,session_id,agent_id,source_key)
                    WHERE source_key IS NOT NULL AND imported=0 DO NOTHING";
    let values = format!(
        "{insert} VALUES ('p','s','a',1,'test','one',1,1,'{{}}','d'),
                                         ('p','s','a',2,'test','two',1,1,'{{}}','d') {conflict}"
    );
    assert_eq!(conn.execute(&values, []).unwrap(), 2);
    assert_eq!(conn.execute(&values, []).unwrap(), 0);
    let reads = || {
        std::fs::read_to_string(counts.path())
            .unwrap()
            .lines()
            .count()
    };
    assert_eq!(reads(), 0, "bound values do not read history");
    conn.execute(
        &format!(
            "{insert} SELECT 'p','s','a',3,'test','three',1,1,content,'d'
                           FROM journal WHERE seq=1 {conflict}"
        ),
        [],
    )
    .unwrap();
    assert_eq!(reads(), 1);
    conn.execute(
        &format!(
            "{insert} VALUES ('p','s','a',4,'test','four',1,1,
                               (SELECT content FROM journal WHERE seq=2),'d'),
                               ('p','s','a',5,'test','five',1,1,'{{}}','d') {conflict}"
        ),
        [],
    )
    .unwrap();
    assert_eq!(reads(), 2);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM journal", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        5
    );
    assert_eq!(reads(), 3);
}
