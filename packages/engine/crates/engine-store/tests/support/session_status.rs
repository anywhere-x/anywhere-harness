// Constraints touched here (marks: observe_postgres.rs): SV-01 SV-12 SK-09 AR-03 AR-04
//! The next-generation status read (`POST /sessions/status/read`) on the
//! PostgreSQL image. Every assertion below goes through the real provider
//! against a real database. Archive blocks are packed by the provider's own
//! `archive_session` wherever the test is about the real archive; a hand-built
//! block appears only where a test deliberately needs a shape the provider
//! never writes (two main blocks, a corrupt digest, a very large archive) or a
//! cheaper fixture for a path that must not open the payload.
use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, NewSession, ProductSource,
        SessionAdmission, StoreError,
        observe::{ObserveError, ObserveStore, SessionStatusItem},
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx_core::{connection::Connection, query::query, query_scalar::query_scalar};
use sqlx_postgres::PgConnection;

/// `store::journal::content_digest` is crate-private; this is the same function
/// (sha256, first eight bytes, lowercase hex) so a seeded creation fact carries
/// the digest the provider would have written.
fn content_digest(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))[..16].to_owned()
}

pub async fn assert_session_status_read(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    assert_hot_sessions(reader, fixture, owner, other).await;
    assert_pending_block_count(reader, fixture, owner).await;
    assert_real_archive(writer, reader, fixture, owner, other).await;
    assert_archive_gate(reader, fixture, owner).await;
    assert_archive_projection(writer, reader, fixture, owner).await;
}

async fn status_json(
    reader: &PostgresProvider,
    product: ProductSource<'_>,
    ids: &[&str],
) -> Vec<Value> {
    let ids = ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
    reader
        .session_status_read(product, &ids)
        .await
        .unwrap_or_else(|error| panic!("status for {ids:?}: {error:?}"))
        .into_iter()
        .map(SessionStatusItem::into_json)
        .collect()
}

// The status read follows the Session's own execution facts: `running` while a
// Run of this session has started and not committed its terminal, `idle`
// otherwise, and the main agent is the directory's main row whatever its id.
// Unknown, foreign and de-duplicated ids behave like the legacy read.
// Constraints touched here (marks: observe_postgres.rs): SV-01 SK-09
async fn assert_hot_sessions(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                  folded_through, rev, agent_rev, inbox_rev)
         VALUES ('status-idle', 'custom-main', $1, 'created', 'idle', 1, 1, 0, 0),
                ('status-foreign', 'custom-main', $2, 'created', 'idle', 1, 1, 0, 0)",
    )
    .bind(owner.product_id)
    .bind(other.product_id)
    .execute(&mut *fixture)
    .await
    .unwrap();
    query(
        "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                  status, run_id, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('status-busy', 'z-main', NULL, $1, 'created', 'idle', 'z-run-1', 9, 9, 4, 2),
                ('status-busy', 'a-child', 'z-main', $1, 'created', 'running', 'child-run', 9, 9, 4, 2)",
    )
    .bind(owner.product_id)
    .execute(&mut *fixture)
    .await
    .unwrap();

    // A fresh session: idle, main id echoed, no pending block.
    assert_eq!(
        status_json(reader, owner, &["status-idle"]).await,
        [json!({
            "session_id": "status-idle", "result": "ok", "lifecycle": "active",
            "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
            "summary": {"rev": 1, "working": false, "agent_rev": 0, "last_completed": null,
                "last_outcome": null, "last_activity_at": null, "attention": []},
        })]
    );
    // The main agent is idle but a child of the same session still runs: the
    // Session has a started Run without a terminal, so it is running. The main
    // id is the directory's main row, not the first id in order.
    assert_eq!(
        status_json(reader, owner, &["status-busy"]).await,
        [json!({
            "session_id": "status-busy", "result": "ok", "lifecycle": "active",
            "activity": "running", "main_agent_id": "z-main", "pending_block_count": 0,
            "summary": {"rev": 9, "working": true, "agent_rev": 4, "last_completed": null,
                "last_outcome": null, "last_activity_at": null, "attention": []},
        })]
    );
    // A session of another product is not found; a duplicate is answered once.
    assert_eq!(
        status_json(reader, owner, &["status-foreign", "missing", "status-idle", "status-idle"]).await,
        [
            json!({"session_id": "status-foreign", "result": "not_found"}),
            json!({"session_id": "missing", "result": "not_found"}),
            json!({
                "session_id": "status-idle", "result": "ok", "lifecycle": "active",
                "activity": "idle", "main_agent_id": "custom-main", "pending_block_count": 0,
                "summary": {"rev": 1, "working": false, "agent_rev": 0, "last_completed": null,
                    "last_outcome": null, "last_activity_at": null, "attention": []},
            }),
        ]
    );
    // An expired principal is refused, never answered `not_found`.
    let expired = ProductSource { expires_at: 0.0, ..owner };
    assert!(matches!(
        reader.session_status_read(expired, &["status-idle".to_owned()]).await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));
    // The request bound comes from `validated_sessions`:
    // an identifier is non-empty and free of ASCII control characters, and at
    // most MAX_STATUS_SESSIONS of them travel per request.
    let blank = reader.session_status_read(owner, &["status-idle".to_owned(), String::new()]).await;
    assert!(matches!(blank, Err(ObserveError::InvalidArgument)), "{blank:?}");
    let control = reader.session_status_read(owner, &["status\u{7f}".to_owned()]).await;
    assert!(matches!(control, Err(ObserveError::InvalidArgument)), "{control:?}");
    let too_many = (0..=anywhere_engine_store::store::observe::MAX_STATUS_SESSIONS)
        .map(|index| format!("status-{index}"))
        .collect::<Vec<_>>();
    let too_many = reader.session_status_read(owner, &too_many).await;
    assert!(matches!(too_many, Err(ObserveError::InvalidArgument)), "{too_many:?}");

}

// A human approval is a product-answerable block (SV-12): it counts as a
// pending block while the Run waits on it, and the session is running.
// Constraints touched here (marks: observe_postgres.rs): SV-12
async fn assert_pending_block_count(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
) {
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status, run_id,
                                  folded_through, rev, agent_rev, inbox_rev, blocks, tool_sources, config_seq)
         VALUES ('status-blocks', 'm', $1, 'created', 'running', 'r-wait', 3, 5, 5, 0, $2, NULL, 1)",
    )
    .bind(owner.product_id)
    .bind(json!([{"block_id":"b-ask","call_id":"call-ask","kind":{"approval":"user"},"deadline":1795751271.05}]).to_string())
    .execute(&mut *fixture)
    .await
    .unwrap();
    let card = json!({
        "call_id": "call-ask", "name": "Write", "title": "Write File",
        "arguments": {"path": "/desk/out.txt", "content": "x"},
        "approval_request": {"block_id": "b-ask", "call_id": "call-ask", "reviewer": "user",
            "deadline": 1795751271.05, "reason": {"source": "path", "decision": "undecided", "disposition": "ask",
            "reason": "A permission rule requires human approval."}},
    });
    query(
        "INSERT INTO view_timeline (product_id, session_id, agent_id, seq, idx, entry_key, last_seq, rev, run_id, step, kind, payload)
         VALUES ($1, 'status-blocks', 'm', 2, 0, 'tool:call-ask', 2, 5, 'r-wait', 1, 'tool.dispatched', $2)",
    )
    .bind(owner.product_id)
    .bind(card.to_string())
    .execute(&mut *fixture)
    .await
    .unwrap();
    assert_eq!(
        status_json(reader, owner, &["status-blocks"]).await,
        [json!({
            "session_id": "status-blocks", "result": "ok", "lifecycle": "active",
            "activity": "running", "main_agent_id": "m", "pending_block_count": 1,
            "summary": {"rev": 5, "working": true, "agent_rev": 5, "last_completed": null,
                "last_outcome": null, "last_activity_at": null,
                "attention": [{"agent_id": "m", "block_id": "b-ask", "kind": "approval"}]},
        })]
    );
}

// The real archive, packed by the provider: a main agent and a child, archived
// through `archive_session`. The packed blocks alone name the session: archived,
// idle, no pending block, main id from the block whose creation fact declares
// no parent. Another product sees nothing. Deleting the archive clears the
// blocks into purge markers and the session is `not_found`.
// Constraints touched here (marks: observe_postgres.rs): AR-03 AR-04
async fn assert_real_archive(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    other: ProductSource<'_>,
) {
    let SessionAdmission::Created(session) = (writer
        .create_session_current(NewSession {
            product: owner,
            request_id: "status-archive",
            main_agent_id: "archive-main",
            metadata: None,
        }, CreationBackground::default())
        .await)
        .unwrap()
    else {
        panic!("fresh session")
    };
    seed_child(fixture, &session, "archive-child", "archive-main", owner.product_id).await;
    let one = [session.as_str()];
    assert_eq!(status_json(reader, owner, &one).await[0]["main_agent_id"], "archive-main");
    let target = ArchiveTarget { product: owner, session_id: &session };
    writer
        .archive_current(ArchiveSession {
            target,
            retention_seconds: 300.0,
            close_active: false,
            holder: "status-fixture",
        }, "pack-status-fixture")
        .await
        .unwrap();
    // Two blocks (main + child) packed by the provider; the hot rows are gone.
    let blocks: i64 = query_scalar("SELECT count(*) FROM archive_block WHERE session_id = $1 AND payload IS NOT NULL")
        .bind(&session)
        .fetch_one(&mut *fixture)
        .await
        .unwrap();
    assert_eq!(blocks, 2);
    let hot: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE session_id = $1")
        .bind(&session)
        .fetch_one(&mut *fixture)
        .await
        .unwrap();
    assert_eq!(hot, 0);
    assert_eq!(
        status_json(reader, owner, &one).await,
        [json!({
            "session_id": session, "result": "ok", "lifecycle": "archived",
            "activity": "idle", "main_agent_id": "archive-main", "pending_block_count": 0,
        })]
    );
    // Another product sees no archived session of this one.
    assert_eq!(
        status_json(reader, other, &one).await,
        [json!({"session_id": session, "result": "not_found"})]
    );
    // Deleting the archive clears both blocks: purge markers, and the session
    // no longer exists for any reader.
    writer.delete_current(target, true).await.unwrap();
    let cleared: i64 = query_scalar(
        "SELECT count(*) FROM archive_block WHERE session_id = $1 AND payload IS NULL AND product_id IS NOT NULL",
    )
    .bind(&session)
    .fetch_one(&mut *fixture)
    .await
    .unwrap();
    assert_eq!(cleared, 2, "a cleared block keeps its product and loses its payload");
    assert_eq!(
        status_json(reader, owner, &one).await,
        [json!({"session_id": session, "result": "not_found"})]
    );
}

// The two archive facts are projected apart: a gate (any `archive_block` row
// of the product shadows the hot directory) and an archive (a row that still
// carries its payload). Only a gated session with an archive is `archived`; a
// session gated by cleared rows alone no longer exists and is `not_found`,
// even when a hot row is still present. The payload is never opened on the hot
// path, which is why an opaque payload is enough here.
// Constraints touched here (marks: observe_postgres.rs): AR-03 AR-04 SK-09
async fn assert_archive_gate(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
) {
    for session in ["gate-packed", "gate-cleared", "gate-mixed"] {
        query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                      folded_through, rev, agent_rev, inbox_rev)
             VALUES ($1, 'shadow-main', $2, 'created', 'running', 1, 1, 0, 0)",
        )
        .bind(session)
        .bind(owner.product_id)
        .execute(&mut *fixture)
        .await
        .unwrap();
    }
    query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, payload, packed_at)
         VALUES ('gate-packed', 'shadow-main', $1, '\\x01', 1),
                ('gate-cleared', 'shadow-main', $1, NULL, 1),
                ('gate-mixed', 'shadow-main', $1, NULL, 1),
                ('gate-mixed', 'shadow-child', $1, '\\x01', 1)",
    )
    .bind(owner.product_id)
    .execute(&mut *fixture)
    .await
    .unwrap();
    let archived = |session: &str| {
        json!({
            "session_id": session, "result": "ok", "lifecycle": "archived",
            "activity": "idle", "main_agent_id": "shadow-main", "pending_block_count": 0,
        })
    };
    let not_found = |session: &str| json!({"session_id": session, "result": "not_found"});
    // Packed: the archive row wins over the hot directory.
    assert_eq!(status_json(reader, owner, &["gate-packed"]).await, [archived("gate-packed")]);
    // Cleared rows only: the hot row is shadowed and the session is gone,
    // even though the fixture still holds a hot directory for it.
    assert_eq!(status_json(reader, owner, &["gate-cleared"]).await, [not_found("gate-cleared")]);
    // A cleared row beside a packed one: still an archive.
    assert_eq!(status_json(reader, owner, &["gate-mixed"]).await, [archived("gate-mixed")]);
    // All three in one request, in request order, from one snapshot; the
    // duplicate is answered once.
    assert_eq!(
        status_json(
            reader,
            owner,
            &["gate-cleared", "gate-packed", "gate-mixed", "gate-cleared"]
        )
        .await,
        [not_found("gate-cleared"), archived("gate-packed"), archived("gate-mixed")]
    );
    // A row of another product is neither this product's gate nor its archive.
    query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, payload, packed_at)
         VALUES ('gate-foreign', 'x', 'status-nobody', NULL, 1)",
    )
    .execute(&mut *fixture)
    .await
    .unwrap();
    assert_eq!(
        status_json(reader, owner, &["gate-foreign"]).await,
        [not_found("gate-foreign")]
    );
}

// Status reads only the committed archive directory. Restore owns payload validation.
async fn assert_archive_projection(
    writer: &PostgresProvider,
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
) {
    query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, is_main, payload, retention_until, packed_at)
         VALUES ('status-two-main', 'main-a', $1, TRUE, $2, 1795800000, 1),
                ('status-two-main', 'main-b', $1, TRUE, $2, 1795800000, 1),
                ('status-no-main', 'orphan', $1, FALSE, $2, 1795800000, 1),
                ('status-many', 'zz-main', $1, TRUE, $2, 1795800000, 1)",
    )
    .bind(owner.product_id)
    .bind(&b"opaque fixture payload"[..])
    .execute(&mut *fixture)
    .await
    .unwrap();
    refused(reader, fixture, owner, "status-two-main").await;
    refused(reader, fixture, owner, "status-no-main").await;

    query(
        "INSERT INTO archive_block (session_id, agent_id, product_id, is_main, payload, packed_at)
         SELECT 'status-many', 'child-' || i, $1, FALSE, $2, 1 FROM generate_series(1, 1200) AS i",
    )
    .bind(owner.product_id)
    .bind(&b"opaque fixture payload"[..])
    .execute(&mut *fixture)
    .await
    .unwrap();
    assert_eq!(
        status_json(reader, owner, &["status-many"]).await,
        [json!({
            "session_id": "status-many", "result": "ok", "lifecycle": "archived",
            "activity": "idle", "main_agent_id": "zz-main", "pending_block_count": 0,
        })]
    );

    let target = ArchiveTarget { product: owner, session_id: "status-many" };
    assert!(matches!(
        writer.restore_current(target, "restore-corrupt-status-fixture").await,
        Err(ArchiveError::Store(StoreError::InconsistentState))
    ));
    assert_eq!(
        status_json(reader, owner, &["status-many"]).await[0]["main_agent_id"],
        "zz-main"
    );
}

/// Assert the read refuses the session as inconsistent, then remove its blocks.
async fn refused(
    reader: &PostgresProvider,
    fixture: &mut PgConnection,
    owner: ProductSource<'_>,
    session: &str,
) {
    let result = reader.session_status_read(owner, &[session.to_owned()]).await;
    query("DELETE FROM archive_block WHERE session_id = $1")
        .bind(session)
        .execute(&mut *fixture)
        .await
        .unwrap();
    assert!(
        matches!(result, Err(ObserveError::Store(StoreError::InconsistentState))),
        "{session}: {result:?}"
    );
}

/// Seed a child agent the way the child admission port declares it: a creation
/// fact naming its parent, and the directory row. The archive packs both.
async fn seed_child(
    fixture: &mut PgConnection,
    session: &str,
    child: &str,
    parent: &str,
    product: &str,
) {
    let content = json!({
        "parent_agent_id": parent, "parent_call_id": "fixture-call", "name": "fixture-child",
        "product_id": product,
    })
    .to_string();
    let digest = content_digest(&content);
    let mut transaction = fixture.begin().await.unwrap();
    let sequence: i64 = query_scalar(
        "UPDATE view_agent SET journal_head = journal_head + 1
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND parent_agent_id IS NULL
         RETURNING journal_head",
    )
    .bind(product)
    .bind(session)
    .bind(parent)
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    query(
        "INSERT INTO journal (product_id, session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest)
         VALUES ($1, $2, $3, $4, 'session.created', 1, 3, $5, $6)",
    )
    .bind(product)
    .bind(session)
    .bind(child)
    .bind(sequence)
    .bind(content)
    .bind(digest)
    .execute(&mut *transaction)
    .await
    .unwrap();
    query(
        "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                                  creation_state, status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ($1, $2, $3, $4, 'created', 'idle', $5, 1, 1, 0)",
    )
    .bind(session)
    .bind(child)
    .bind(product)
    .bind(parent)
    .bind(sequence)
    .execute(&mut *transaction)
    .await
    .unwrap();
    transaction.commit().await.unwrap();
}
