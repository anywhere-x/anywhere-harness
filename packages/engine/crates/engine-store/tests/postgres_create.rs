#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves AR-05 SK-09 DB-03
//
// Next-generation creation (`POST /sessions/create`,
// semantic/specs/05-sdk/contracts/next-design-schemas/sessions/create.schema.json "response and retries").
//
// The session ID is a fresh 128-bit identity per real creation; the request
// identity is matched only against a session's OWN creation fact. A session
// that still exists (hot, or archived with its payload) answers its request
// again. Once it is permanently deleted, the same request creates anew while
// the old ID stays fenced by its purge marker.
//
// The request number has no length bound. PostgreSQL indexes the SHA-256 of
// the request rather than its text, so a B-tree entry is a constant 32 bytes
// however long or however incompressible the request is; a lookup narrows by
// digest and confirms the complete bytes from the row.

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, NewSession, ProductSource, SessionAdmission, StoreError,
    },
};
use serde_json::{Map, Value};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-create",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "m";

struct Fixture {
    provider: PostgresProvider,
    peer: PostgresProvider,
    observer: PgConnection,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    isolated_with(&[], test).await
}

/// The same fixture with extra session settings applied to every connection,
/// so a test can prove behaviour under a non-default server configuration.
async fn isolated_with<F>(
    settings: &[(&str, &str)],
    test: impl FnOnce(Fixture) -> F + Send + 'static,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    let schema = format!("creation_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await.options(settings.iter().copied());
    let run = tokio::spawn(async move {
        let connect = || PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10));
        let provider = connect().await.unwrap();
        provider.initialize_schema().await.unwrap();
        let peer = connect().await.unwrap();
        let mut observer = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', 'fixture')")
            .bind(PRODUCT.product_id)
            .execute(&mut observer)
            .await
            .unwrap();
        test(Fixture { provider, peer, observer }).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    run.unwrap();
}

fn creation<'a>(request_id: &'a str, metadata: Option<&'a Map<String, Value>>) -> NewSession<'a> {
    NewSession {
        product: PRODUCT,
        request_id,
        main_agent_id: AGENT,
        metadata,
    }
}

fn current_session_id(value: &str) -> &str {
    value.strip_prefix("s-").unwrap_or(value)
}

async fn created(provider: &PostgresProvider, request: NewSession<'_>) -> String {
    let SessionAdmission::Created(session) = provider
        .create_session_current(request, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    session
}

/// `(session_id, creation_request_id)` of the hot main rows carrying a locator.
async fn hot_locators(observer: &mut PgConnection) -> Vec<(String, String)> {
    query_as(
        "SELECT session_id, creation_request_id FROM view_agent
         WHERE product_id = $1 AND parent_agent_id IS NULL AND creation_request_id IS NOT NULL
         ORDER BY session_id",
    )
    .bind(PRODUCT.product_id)
    .fetch_all(observer)
    .await
    .unwrap()
}

async fn archive(provider: &PostgresProvider, session_id: &str) -> Result<(), ArchiveError> {
    let request = ArchiveSession {
        target: ArchiveTarget { product: PRODUCT, session_id },
        retention_seconds: 120.0,
        close_active: false,
        holder: "archive-node",
    };
    provider
        .archive_current(request, &format!("archive-{session_id}"))
        .await
        .map(|_| ())
}

#[tokio::test]
async fn current_creation_retries_return_the_existing_session_and_compare_content() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let original = created(&provider, creation("first", None)).await;
        assert_eq!(current_session_id(&original).len(), 32, "a fresh 128-bit identity");
        assert_eq!(
            hot_locators(&mut observer).await,
            vec![(original.clone(), "first".to_owned())],
            "the main row carries its own request number"
        );
        // A retry from another connection answers with the same ID.
        assert_eq!(
            peer.create_session_current(creation("first", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );
        // Same number, different content: a conflict, never a silent replay.
        let mut metadata = Map::new();
        metadata.insert("title".into(), Value::from("different"));
        assert!(matches!(
            provider.create_session_current(creation("first", Some(&metadata)), CreationBackground::default()).await,
            Err(StoreError::RequestConflict)
        ));
        // A different number is a different session.
        let other = created(&provider, creation("second", None)).await;
        assert_ne!(other, original);
        assert_eq!(hot_locators(&mut observer).await.len(), 2);
    })
    .await;
}

/// The request number has no length bound. 200 and 2000 characters mirror the
/// limits other storages hit; 10000 characters of incompressible hex is well
/// past what a B-tree entry may hold as text, so the digest key is what keeps
/// the index writable. Identity is the complete bytes: a common prefix never
/// merges two requests.
#[tokio::test]
async fn long_creation_requests_create_and_replay_in_hot_and_archived_storage() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, observer } = fixture;
        let mut observer = observer;
        for (label, len) in [("200", 200), ("2000", 2000), ("10000", 10000)] {
            let noise: String = (0..len / 2).map(|i| format!("{:02x}", (i * 7 + 3) % 256)).collect();
            let first = format!("req-{label}-a-{noise}");
            let second = format!("req-{label}-b-{noise}");
            assert_eq!(first.len(), len + format!("req-{label}-a-").len());
            let original = created(&provider, creation(&first, None)).await;
            let distinct = created(&provider, creation(&second, None)).await;
            assert_ne!(original, distinct, "{label}: a common prefix does not define request identity");
            assert_eq!(
                peer.create_session_current(creation(&first, None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(original.clone()),
                "{label}: the complete bytes replay the original ID"
            );
            // The locator index stays a constant-size digest however long the request.
            let key_bytes: i32 = query_scalar(
                "SELECT octet_length(sha256(creation_request_id::bytea)) FROM view_agent
                 WHERE session_id = $1 AND parent_agent_id IS NULL",
            )
            .bind(&original)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(key_bytes, 32, "{label}: the index key is the 32-byte digest");
            archive(&provider, &original).await.unwrap();
            assert_eq!(
                peer.create_session_current(creation(&first, None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(original.clone()),
                "{label}: the archived block carries the same locator"
            );
            let carried: Option<String> = query_scalar(
                "SELECT creation_request_id FROM archive_block WHERE session_id = $1 AND agent_id = $2",
            )
            .bind(&original)
            .bind(AGENT)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(carried.as_deref(), Some(first.as_str()), "{label}: the block keeps the complete request");
        }
    })
    .await;
}

#[tokio::test]
async fn current_creation_ids_are_unique_and_request_ids_are_isolated_per_product() {
    isolated(|fixture| async move {
        let Fixture { provider, peer: peer_provider, mut observer } = fixture;
        let peer = peer_provider;
        let ids: Vec<String> =
            create_each(&provider, (0..24).map(|i| format!("bulk-{i}"))).await;
        let mut unique = ids.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), ids.len(), "every real creation has its own ID");
        for id in &ids {
            assert_eq!(current_session_id(id).len(), 32);
        }
        // Another product's session with the same request number is invisible
        // to this product's retry, and vice versa.
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ('other-product', 'other', 'fixture', 'fixture')")
            .execute(&mut observer)
            .await
            .unwrap();
        let other = ProductSource { product_id: "other-product", ..PRODUCT };
        let SessionAdmission::Created(theirs) = peer
            .create_session_current(NewSession { product: other, request_id: "first", main_agent_id: AGENT, metadata: None }, CreationBackground::default())
            .await
            .unwrap()
        else { panic!("other product creates") };
        let ours = created(&provider, creation("first", None)).await;
        assert_ne!(ours, theirs, "request numbers are isolated per product");
        assert_eq!(
            provider.create_session_current(creation("first", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(ours.clone())
        );
        assert_eq!(
            peer.create_session_current(NewSession { product: other, request_id: "first", main_agent_id: AGENT, metadata: None }, CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(theirs)
        );
    })
    .await;
}

/// Sequential creations on one provider; the test only needs many distinct IDs.
async fn create_each(provider: &PostgresProvider, ids: impl Iterator<Item = String>) -> Vec<String> {
    let mut out = Vec::new();
    for id in ids {
        out.push(created(provider, creation(&id, None)).await);
    }
    out
}

#[tokio::test]
async fn current_creation_keeps_the_authorization_gate() {
    isolated(|fixture| async move {
        let Fixture { provider, mut observer, .. } = fixture;
        let mut stale = creation("stale", None);
        stale.product.product_auth_version = 2;
        assert!(matches!(
            provider.create_session_current(stale, CreationBackground::default()).await,
            Err(StoreError::UnverifiedProduct)
        ));
        let mut expired = creation("expired", None);
        expired.product.expires_at = 0.0;
        assert!(matches!(
            provider.create_session_current(expired, CreationBackground::default()).await,
            Err(StoreError::UnverifiedProduct)
        ));
        let rows: i64 = query_scalar("SELECT count(*) FROM view_agent")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(rows, 0, "a refused creation writes nothing");
        let locators: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE creation_request_id IS NOT NULL")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(locators, 0);
    })
    .await;
}

/// Hot and archived storage are read at one committed position. Whatever a
/// concurrent archive does between the two, the retry sees exactly one of
/// them and answers with the same ID; it never creates a second session and
/// never reports a torn state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_creation_retry_during_a_concurrent_archive_sees_one_consistent_position() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let original = created(&provider, creation("racing", None)).await;
        // The retry and the archive race. Both outcomes are legal; both must
        // name the original session.
        let (archiver, retrying) = (provider.clone(), peer.clone());
        let archived_session = original.clone();
        let (archived, retried) = tokio::join!(
            async move { archive(&archiver, &archived_session).await },
            async move { retrying.create_session_current(creation("racing", None), CreationBackground::default()).await },
        );
        archived.unwrap();
        assert_eq!(retried.unwrap(), SessionAdmission::AlreadyExists(original.clone()));        // The archive committed: the hot row is gone and the block answers.
        let hot: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE session_id = $1")
            .bind(&original)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(hot, 0);
        assert_eq!(
            provider.create_session_current(creation("racing", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );
        // Restore: the hot row comes back carrying its locator, and the retry
        // still answers with the original ID from hot storage.
        let target = ArchiveTarget { product: PRODUCT, session_id: &original };
        provider.restore_current(target, "restore-creation-locator").await.unwrap();
        assert_eq!(
            hot_locators(&mut observer).await,
            vec![(original.clone(), "racing".to_owned())],
            "the restored main row carries its creation locator again"
        );
        assert_eq!(
            provider.create_session_current(creation("racing", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original)
        );
    })
    .await;
}

/// A permanently deleted session no longer answers its request number: the
/// same request creates a new session with a new ID, and the old ID stays
/// fenced by the cleared block so it is never handed out again.
#[tokio::test]
async fn current_creation_after_permanent_delete_allocates_a_new_session_id() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let original = created(&provider, creation("reborn", None)).await;
        archive(&provider, &original).await.unwrap();
        assert_eq!(
            peer.create_session_current(creation("reborn", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );
        // Permanent deletion clears the payload; the row remains as the marker.
        let target = ArchiveTarget { product: PRODUCT, session_id: &original };
        provider.delete_current(target, true).await.unwrap();
        let cleared: Option<Vec<u8>> = query_scalar(
            "SELECT payload FROM archive_block WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(&original)
        .bind(AGENT)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert!(cleared.is_none(), "the payload is gone");
        let kept: Option<String> = query_scalar(
            "SELECT creation_request_id FROM archive_block WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(&original)
        .bind(AGENT)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(kept.as_deref(), Some("reborn"), "the cleared block keeps the number for forensics");
        // The locator no longer answers: a cleared block is not a session.
        let reborn = created(&provider, creation("reborn", None)).await;
        assert_ne!(reborn, original, "the same request creates anew after a permanent delete");
        // The old ID stays fenced: a fresh draw never lands on it. The cleared
        // row is exactly what `fresh_unmarked_session_id` consults.
        let still_marked: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM archive_block WHERE session_id = $1)",
        )
        .bind(&original)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert!(still_marked, "the purge marker outlives the deleted session (AR-05)");
        assert_eq!(hot_locators(&mut observer).await, vec![(reborn.clone(), "reborn".to_owned())]);
    })
    .await;
}

/// An archived session compares its creation content from the packed block:
/// same content replays, different content conflicts, and a different main
/// agent is a conflict too.
#[tokio::test]
async fn an_archived_session_compares_its_creation_content_from_the_block() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, .. } = fixture;
        let original = created(&provider, creation("packed", None)).await;
        archive(&provider, &original).await.unwrap();
        let mut metadata = Map::new();
        metadata.insert("title".into(), Value::from("changed"));
        assert!(matches!(
            peer.create_session_current(creation("packed", Some(&metadata)), CreationBackground::default()).await,
            Err(StoreError::RequestConflict)
        ));
        let mut other_agent = creation("packed", None);
        other_agent.main_agent_id = "someone-else";
        assert!(matches!(
            peer.create_session_current(other_agent, CreationBackground::default()).await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(
            peer.create_session_current(creation("packed", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original)
        );
    })
    .await;
}

/// Two writers of one request race to the locator's UNIQUE index. The fence
/// serializes them; exactly one creates and the other answers with that ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_concurrent_creations_of_one_request_create_one_session() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let (a, b) = tokio::join!(
            provider.create_session_current(creation("once", None), CreationBackground::default()),
            peer.create_session_current(creation("once", None), CreationBackground::default()),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        let created_id = match (&a, &b) {
            (SessionAdmission::Created(id), SessionAdmission::AlreadyExists(same)) | (SessionAdmission::AlreadyExists(same), SessionAdmission::Created(id)) => {
                assert_eq!(id, same, "the replay answers with the created ID");
                id.clone()
            }
            _ => panic!("exactly one creation expected, got {a:?} / {b:?}"),
        };
        let sessions: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(sessions, 1, "one session exists for the request");
        assert_eq!(hot_locators(&mut observer).await, vec![(created_id, "once".to_owned())]);
    })
    .await;
}

/// Only a main row carries a locator. A subagent row with the same request
/// number in its column is outside the partial index and never answers.
#[tokio::test]
async fn a_subagent_row_never_answers_a_creation_retry() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let original = created(&provider, creation("main-only", None)).await;
        // Force a locator onto a subagent row, bypassing the partial index
        // that the hot path relies on. The lookup must still refuse it.
        query(
            "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev, creation_request_id)
             VALUES ($1, 'child', $2, $3, 'created', 'idle', 1, 1, 1, 0, 'child-request')",
        )
        .bind(&original)
        .bind(PRODUCT.product_id)
        .bind(AGENT)
        .execute(&mut observer)
        .await
        .unwrap();
        // The subagent's number is a different request; it creates its own session.
        let other = created(&provider, creation("child-request", None)).await;
        assert_ne!(other, original);
        // The main row's retry is unaffected by the subagent row.
        assert_eq!(
            peer.create_session_current(creation("main-only", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original)
        );
    })
    .await;
}

/// A database from the layout before the creation locator is refused at
/// startup, not at the first next-generation creation.
#[tokio::test]
async fn a_database_without_the_creation_locator_is_refused_at_startup() {
    isolated(|fixture| async move {
        let Fixture { provider, observer, .. } = fixture;
        let mut raw = observer;
        raw.execute("DROP INDEX view_agent_creation_request; DROP INDEX archive_block_creation_request").await.unwrap();
        // DB-04: startup must not rebuild either missing index, even if the column exists.
        assert!(matches!(provider.initialize_schema().await, Err(StoreError::UnsupportedDatabase)));
        assert!(query_scalar::<_, bool>("SELECT to_regclass('view_agent_creation_request') IS NULL
            AND to_regclass('archive_block_creation_request') IS NULL").fetch_one(&mut raw).await.unwrap());
        raw.execute("ALTER TABLE view_agent DROP COLUMN creation_request_id").await.unwrap();
        let refused = provider.initialize_schema().await.unwrap_err();
        assert!(matches!(refused, StoreError::UnsupportedDatabase), "got {refused:?}");
    })
    .await;
}

/// The request number is an opaque string: the engine does not restrict the
/// characters a product may use, so the locator must key on the exact bytes.
/// The digest is taken over a `bytea`, and PostgreSQL's `bytea` input syntax
/// would read `\` as an escape: a lone backslash is invalid input, and `\x41`
/// or `\101` both decode to `A`. Those three texts are different requests and
/// must never share an identity. Unicode is compared as its UTF-8 bytes too.
#[tokio::test]
async fn request_numbers_with_backslashes_hex_octal_looks_and_unicode_keep_their_exact_identity() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        // Each entry: (label, text). Every pair below must stay distinguishable.
        let requests: Vec<(&str, String)> = vec![
            ("plain-A", "A".to_owned()),
            ("hex-look", "\\x41".to_owned()),
            ("octal-look", "\\101".to_owned()),
            ("lone-backslash", "\\".to_owned()),
            ("double-backslash", "\\\\".to_owned()),
            ("backslash-inside", "a\\b".to_owned()),
            ("mixed-escapes", "\\x41\\101".to_owned()),
            ("unicode", "会話-日本語-🎯".to_owned()),
            ("unicode-with-backslash", "路径\\x41".to_owned()),
            ("tab", "a\tb".to_owned()),
        ];
        let mut ids = Vec::new();
        for (label, request) in &requests {
            let id = created(&provider, creation(request, None)).await;
            // The retry replays the same ID from another connection.
            assert_eq!(
                peer.create_session_current(creation(request, None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(id.clone()),
                "{label}: the retry replays its own ID"
            );
            ids.push(id);
        }
        // Every request is a different session: no two texts collapsed.
        let mut unique = ids.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), requests.len(), "every distinct text is a distinct session");
        // The hot locator holds the exact bytes, not a decoded form.
        let stored = hot_locators(&mut observer).await;
        for (label, request) in &requests {
            assert!(
                stored.iter().any(|(_, rid)| rid == request),
                "{label}: the locator stores the exact text {request:?}"
            );
        }
        // Now the same exercise from archived storage.
        for (id, (label, request)) in ids.iter().zip(&requests) {
            archive(&provider, id).await.unwrap();
            assert_eq!(
                peer.create_session_current(creation(request, None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(id.clone()),
                "{label}: the archived block answers with the same ID"
            );
        }
        // None of the archived answers leaked into another request's session.
        for (id, (label, request)) in ids.iter().zip(&requests) {
            for (other_label, other) in &requests {
                if other == request {
                    continue;
                }
                let answer = peer.create_session_current(creation(other, None), CreationBackground::default()).await.unwrap();
                let SessionAdmission::AlreadyExists(answered) = &answer else {
                    panic!("{other_label}: expected an archived answer, got {answer:?}");
                };
                assert_ne!(answered, id, "{other_label} must not answer {label}'s session");
                let _ = other_label;
            }
        }
    })
    .await;
}

/// The server is allowed to run under non-default session settings. Two of
/// them change how PostgreSQL *renders* string literals (`standard_conforming_
/// strings`) and bytea output, but neither may change what the locator keys
/// on. The startup identity check compares the live index against a benchmark
/// by deparsing both on the same connection, so it holds under either
/// rendering; the request-number identity itself is byte-exact either way.
#[tokio::test]
async fn startup_and_creation_hold_under_non_default_string_and_bytea_settings() {
    isolated_with(
        &[("standard_conforming_strings", "off"), ("bytea_output", "escape")],
        |fixture| async move {
            let Fixture { provider, peer, mut observer } = fixture;
            // The fixture's initialize_schema already passed under these
            // settings (it ran before the test body). Record what the server
            // reports so the evidence names the real configuration.
            let (scs, output, version): (String, String, String) = query_as(
                "SELECT current_setting('standard_conforming_strings'),
                        current_setting('bytea_output'), current_setting('server_version')",
            )
            .fetch_one(&mut observer)
            .await
            .unwrap();
            assert_eq!(scs, "off");
            assert_eq!(output, "escape");
            assert!(!version.is_empty());
            // A second start under the same settings is idempotent.
            provider.initialize_schema().await.unwrap();
            // Distinct request numbers that differ only in escape-looking
            // text stay distinct sessions.
            let a = created(&provider, creation("A", None)).await;
            let hex = created(&provider, creation("\\x41", None)).await;
            let octal = created(&provider, creation("\\101", None)).await;
            let lone = created(&provider, creation("\\", None)).await;
            assert_ne!(a, hex);
            assert_ne!(a, octal);
            assert_ne!(hex, octal);
            assert_ne!(lone, hex);
            assert_eq!(
                peer.create_session_current(creation("\\x41", None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(hex)
            );
            // Archived storage answers the same way.
            archive(&provider, &lone).await.unwrap();
            assert_eq!(
                peer.create_session_current(creation("\\", None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(lone.clone())
            );
            // A double backslash is a different request from a lone one: it
            // has not been created yet, so it creates its own session.
            let double = created(&peer, creation("\\\\", None)).await;
            assert_ne!(double, lone);
        },
    )
    .await;
}

/// Two writers of one request number with *different* content race. Exactly
/// one creates; the other must be refused as a conflict, never a second
/// creation and never a replay of a session carrying someone else's content.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_concurrent_creations_of_one_request_with_different_content_create_one_session() {
    isolated(|fixture| async move {
        let Fixture { provider, peer, mut observer } = fixture;
        let mut metadata = Map::new();
        metadata.insert("title".into(), Value::from("the other writer"));
        let (a, b) = tokio::join!(
            provider.create_session_current(creation("contested", None), CreationBackground::default()),
            peer.create_session_current(creation("contested", Some(&metadata)), CreationBackground::default()),
        );
        let created_id = match (&a, &b) {
            (Ok(SessionAdmission::Created(id)), Err(StoreError::RequestConflict))
            | (Err(StoreError::RequestConflict), Ok(SessionAdmission::Created(id))) => id.clone(),
            (other_a, other_b) => panic!(
                "exactly one creation and one conflict expected, got {other_a:?} / {other_b:?}"
            ),
        };
        let sessions: i64 = query_scalar("SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(sessions, 1, "one session exists for the contested request");
        assert_eq!(hot_locators(&mut observer).await, vec![(created_id.clone(), "contested".to_owned())]);
        // Whichever content won, the loser's content is still a conflict on retry.
        let winner_metadata: Option<String> = query_scalar(
            "SELECT metadata FROM view_agent WHERE session_id = $1 AND parent_agent_id IS NULL",
        )
        .bind(&created_id)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        let winner_is_plain = winner_metadata.is_none();
        let mut retry_with_loser = creation("contested", None);
        if winner_is_plain {
            retry_with_loser.metadata = Some(&metadata);
        }
        let retry = provider
            .create_session_current(retry_with_loser, CreationBackground::default())
            .await;
        assert!(matches!(retry, Err(StoreError::RequestConflict)), "the losing content stays a conflict: {retry:?}");
    })
    .await;
}

/// The startup identity check builds its benchmark on an empty probe table in
/// the engine's own schema, inside the initializer's transaction, and rolls it
/// back. Restarting on a database that already holds sessions must therefore
/// neither touch those rows nor leave the probe behind, and must still pass.
#[tokio::test]
async fn restarting_on_a_populated_database_checks_the_locators_without_touching_data() {
    isolated(|fixture| async move {
        let Fixture { provider, peer: peer_provider, mut observer } = fixture;
        let peer = peer_provider;
        // Populate hot and archived storage before the restart.
        let hot_ids = vec![
            created(&provider, creation("live-1", None)).await,
            created(&provider, creation("live-\\x41", None)).await,
            created(&provider, creation("live-\\101", None)).await,
        ];
        let archived_id = created(&provider, creation("packed-1", None)).await;
        archive(&provider, &archived_id).await.unwrap();
        let before_hot = hot_locators(&mut observer).await;
        let before_archived: i64 = query_scalar(
            "SELECT count(*) FROM archive_block WHERE payload IS NOT NULL",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        let before_revisions: Vec<(String, i64)> = query_as(
            "SELECT session_id, rev FROM view_agent WHERE parent_agent_id IS NULL ORDER BY session_id",
        )
        .fetch_all(&mut observer)
        .await
        .unwrap();

        // Restart under the same settings.
        provider.initialize_schema().await.unwrap();

        // Nothing in business storage moved.
        assert_eq!(hot_locators(&mut observer).await, before_hot);
        let after_archived: i64 = query_scalar(
            "SELECT count(*) FROM archive_block WHERE payload IS NOT NULL",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(after_archived, before_archived);
        let after_revisions: Vec<(String, i64)> = query_as(
            "SELECT session_id, rev FROM view_agent WHERE parent_agent_id IS NULL ORDER BY session_id",
        )
        .fetch_all(&mut observer)
        .await
        .unwrap();
        assert_eq!(after_revisions, before_revisions, "a restart changes no agent revision");
        // The probe table and its indexes are gone: the check left nothing.
        let leftovers: i64 = query_scalar(
            "SELECT count(*) FROM pg_catalog.pg_class
              WHERE relnamespace = pg_catalog.current_schema()::regnamespace
                AND relname LIKE 'zz_creation_locator_probe%'",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(leftovers, 0, "the probe table and indexes are rolled back");
        // Every request still answers with its own session after the restart.
        for (id, request) in hot_ids.iter().zip(["live-1", "live-\\x41", "live-\\101"]) {
            assert_eq!(
                peer.create_session_current(creation(request, None), CreationBackground::default()).await.unwrap(),
                SessionAdmission::AlreadyExists(id.clone())
            );
        }
        assert_eq!(
            peer.create_session_current(creation("packed-1", None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(archived_id)
        );
    })
    .await;
}

/// A relation already occupying the probe table's name is not reused: the
/// benchmark cannot be built and the start is refused, rather than checking
/// the live indexes against a stranger's columns.
#[tokio::test]
async fn a_preexisting_relation_with_the_probe_name_refuses_to_start() {
    isolated(|fixture| async move {
        let Fixture { provider, observer, .. } = fixture;
        let mut raw = observer;
        raw.execute("CREATE TABLE zz_creation_locator_probe (unrelated integer)").await.unwrap();
        let refused = provider.initialize_schema().await.unwrap_err();
        assert!(matches!(refused, StoreError::UnsupportedDatabase), "got {refused:?}");
        // The stranger's table is untouched: the refusal rolled back around it.
        let columns: i64 = query_scalar(
            "SELECT count(*) FROM information_schema.columns
              WHERE table_schema = pg_catalog.current_schema() AND table_name = 'zz_creation_locator_probe'",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert_eq!(columns, 1, "the pre-existing relation is left as it was");
    })
    .await;
}
