// @proves F-09 SK-01 SV-14 V-12
// @scenario sdk-entry@04efaec07c7e23c7
// @scenario sdk-request-idempotent@cfe6e3c54b2034f7

use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, LeaseStore, MessageAdmission, NewSession, PreparedUserMessage, ProductSource,
        ProductStore, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission, StoreError, WakeStore,
        observe::{
            DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
            TimelineSelection,
        },
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};

const OWNER: ProductSource<'static> = ProductSource {
    product_id: "background-fixture-owner",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "background-fixture-other",
    ..OWNER
};
const PUBLIC_KEY_FIXTURE: &str =
    "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";
const AGENT: &str = "m";
const PRIVATE_SENTINEL: &str = "fixture-private-field";

#[tokio::test]
// @scenario initialize-background-messages@5cd82d03c85dd7c7
async fn sqlite_creation_background_and_archive_restore() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("isolated.db");
    let first = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let second = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let control = Fixture::Sqlite(Connection::open(&database).unwrap());
    let (session, background) = creation_contract(&first, &second, control).await;
    drop(first);
    drop(second);
    let reopened = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    reopen_archive_contract(&reopened, &session, background).await;
}

async fn reopen_archive_contract<S>(store: &S, session: &str, background: Value)
where
    S: ArchiveStore + CreateSessionWithBackground + ObserveStore + DebugJournalStore,
{
    let target = target(session);
    let before = context(store, target).await;
    assert_eq!(before["background_messages"], background);
    let archive_target = ArchiveTarget {
        product: OWNER,
        session_id: session,
    };
    store
        .archive_current(
            ArchiveSession {
                target: archive_target,
                close_active: false,
                retention_seconds: 3600.0,
                holder: "archive-fixture",
            },
            "background-archive",
        )
        .await
        .unwrap();
    let exported = || CreationBackground::new(background.as_array().unwrap().clone()).unwrap();
    assert_eq!(
        store
            .create_session_current(new_session("exported"), exported())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(session.to_owned())
    );
    store
        .restore_current(archive_target, "background-restore")
        .await
        .unwrap();
    let restored = context(store, target).await;
    assert_eq!(restored["background_messages"], background);
    assert_eq!(restored["entries"], before["entries"]);
    assert_eq!(
        store
            .create_session_current(new_session("exported"), exported())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(session.to_owned())
    );
}

#[test]
fn strict_background_roles_and_adjacent_batches_reject_invalid_data() {
    let assistant =
        json!({"role":"assistant","content":"","tool_calls":[{"id":"a","name":"Read"}]});
    let result =
        json!({"role":"tool","content":"old result","tool_call_id":"a","tool_name":"Read"});
    let ordinary = json!({"role":"user","content":"next"});
    let mut wrong_tool = result.clone();
    wrong_tool["tool_name"] = json!("Write");
    let mut empty_id = assistant.clone();
    empty_id["tool_calls"][0]["id"] = json!("");
    let mut non_object_arguments = assistant.clone();
    non_object_arguments["tool_calls"][0]["arguments"] = json!([]);
    let malformed = [
        vec![Value::Null],
        vec![json!({"role":"system","content":"no"})],
        vec![json!({"role":"unknown","content":"no"})],
        vec![json!({"role":"user","content":12})],
        vec![json!({"role":"user","content":"x","id":"context:1"})],
        vec![json!({"role":"user","content":"x","metadata":[]})],
        vec![
            json!({"role":"user","content":"x","attachments":[{"device_id":"d","path":"p","size":1.25}]}),
        ],
        vec![json!({"role":"user","content":"x","origin":"agent"})],
        vec![json!({"role":"assistant","content":"","reasoning":PRIVATE_SENTINEL})],
        vec![
            json!({"role":"assistant","content":"","continuation":{"signature":PRIVATE_SENTINEL}}),
        ],
        vec![json!({"role":"assistant","content":"","system_reminders":[ordinary.clone()]})],
        vec![json!({"role":"summary-info","content":"x","covered_until":12})],
        vec![
            json!({"role":"system-reminder","content":"x","payload":{"origin":{"agent_id":"child"}}}),
        ],
        vec![
            json!({"role":"user","content":"x","metadata":{"fixture":[{"$secret":PRIVATE_SENTINEL}]}}),
        ],
        vec![empty_id, result.clone()],
        vec![non_object_arguments, result.clone()],
        vec![result.clone()],
        vec![assistant.clone()],
        vec![assistant.clone(), wrong_tool],
        vec![assistant.clone(), result.clone(), result.clone()],
        vec![assistant.clone(), ordinary.clone(), result.clone()],
        vec![
            assistant.clone(),
            result.clone(),
            ordinary,
            assistant,
            result,
        ],
    ];
    for (index, input) in malformed.into_iter().enumerate() {
        assert!(
            matches!(
                CreationBackground::new(input),
                Err(StoreError::InvalidIdentity)
            ),
            "case {index}"
        );
    }
}

async fn creation_contract<S>(first: &S, second: &S, mut control: Fixture) -> (String, Value)
where
    S: CreateSessionWithBackground
        + ScheduledAdmissionStore
        + ProductStore
        + ObserveStore
        + DebugJournalStore
        + LeaseStore
        + RunIntakeStore
        + WakeStore,
{
    for product in [OWNER, OTHER] {
        first
            .product_put(product.product_id, product.product_id, PUBLIC_KEY_FIXTURE)
            .await
            .unwrap();
    }
    let mut background = messages();
    let metadata = json!({"project":{"flag":true,"counter":1}});
    let request = NewSession {
        metadata: metadata.as_object(),
        ..new_session("creation")
    };
    let first_copy = CreationBackground::new(background.clone()).unwrap();
    let mut explicit_defaults = background.clone();
    explicit_defaults[1]["timestamp"] = json!(0);
    explicit_defaults[1]["origin"] = json!("user");
    explicit_defaults[1]["attachments"][0]["size"] = json!(0.0);
    explicit_defaults[1]["attachments"][0]["tokens_estimated"] = Value::Null;
    explicit_defaults[2]["reasoning"] = json!("");
    explicit_defaults[2]["continuation"] = json!({});
    explicit_defaults[2]["usage"] = json!({});
    explicit_defaults[2]["tool_calls"][0]["side_effect"] = json!(true);
    explicit_defaults[3]["duration_ms"] = Value::Null;
    let (left, right) = tokio::join!(
        first.create_session_current(request, first_copy),
        second.create_session_current(
            request,
            CreationBackground::new(explicit_defaults).unwrap()
        ),
    );
    let session = match (left.unwrap(), right.unwrap()) {
        (SessionAdmission::Created(id), SessionAdmission::AlreadyExists(same))
        | (SessionAdmission::AlreadyExists(same), SessionAdmission::Created(id)) => {
            assert_eq!(id, same);
            id
        }
        _ => panic!("one create and one replay expected"),
    };
    assert!(session.strip_prefix("s-").is_some_and(|id| {
        id.len() == 32 && id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }));
    let first_target = target(&session);
    let stored = control.rows(&session).await;
    assert_eq!(stored.len(), 1);
    let fact: Value = serde_json::from_str(&stored[0]).unwrap();
    assert_eq!(fact["metadata"], metadata);
    assert_eq!(fact["messages"][1]["metadata"]["api_key"], PRIVATE_SENTINEL);
    assert_eq!(
        fact["messages"][2]["tool_calls"][0]["arguments"]["number"].to_string(),
        "18446744073709551617"
    );
    assert_eq!(fact["messages"][3]["outcome"], "invalid_params");
    assert!(fact.get("config").is_none());
    let rows = control.context_rows(&session).await;
    assert_eq!(rows.len(), background.len());
    for (idx, (key, raw)) in rows.into_iter().enumerate() {
        assert_eq!(key, format!("ctx:1:{idx}"));
        assert_eq!(raw, fact["messages"][idx].to_string());
    }

    let snapshot = context(second, first_target).await;
    assert_eq!(snapshot, context(first, first_target).await);
    assert_eq!(snapshot["rev"], 1);
    assert_eq!(snapshot["wire"], Value::Null);
    assert!(!snapshot.to_string().contains(PRIVATE_SENTINEL));
    let exported = snapshot["background_messages"].as_array().unwrap().clone();
    assert_eq!(exported.len(), background.len()); // one old boundary was replaced
    assert_eq!(exported[0]["covered_until"], Value::Null);
    assert_eq!(exported[1]["content"], "Long\0猫".repeat(4_000));
    assert_eq!(exported[1]["attachments"][0]["device_id"], "source-device");
    assert!(exported[2].get("continuation").is_none());
    assert_eq!(exported[2]["reasoning"], "");
    // Portable export restores declaration order even if the stored batch was reversed.
    assert_eq!(exported[3]["tool_call_id"], "a");
    assert_eq!(exported[4]["tool_call_id"], "b");
    assert_eq!(exported[4]["outcome"], "invalid_params");
    assert_eq!(exported.last().unwrap()["kind"], "injection_footer");
    assert_eq!(
        exported
            .iter()
            .filter(|message| message["kind"] == "injection_footer")
            .count(),
        1
    );
    let SessionAdmission::Created(exported_id) = first
        .create_session_current(
            new_session("exported"),
            CreationBackground::new(exported.clone()).unwrap(),
        )
        .await
        .unwrap()
    else {
        panic!("export can seed a fresh session")
    };
    assert_eq!(
        context(second, target(&exported_id)).await["background_messages"],
        json!(exported)
    );
    assert!(matches!(
        second.context(OTHER, first_target).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));

    let delta = second
        .timeline_changes(ObserveAuthorization::Request(OWNER), first_target, None)
        .await
        .unwrap();
    assert_eq!(delta.rev, 1);
    assert_eq!(delta.agent.into_json(false)["status"], "idle");
    assert!(delta.inbox.items.is_empty() && delta.entries.is_empty());
    assert!(second.wake_target(&session, AGENT).await.unwrap().is_none());
    let history = second
        .timeline(
            OWNER,
            first_target,
            TimelineSelection::Page {
                runs: 10,
                before: None,
                expand_recent: 0,
            },
        )
        .await
        .unwrap()
        .into_json();
    assert_eq!(history["runs"], json!([]));
    let journal = second
        .journal(
            OWNER,
            first_target,
            JournalWindow {
                limit: 10,
                before_seq: None,
            },
        )
        .await
        .unwrap()
        .into_json(&session, AGENT);
    assert_eq!(journal["items"].as_array().unwrap().len(), 1);
    assert_eq!(journal["items"][0]["type"], "session.created");
    assert_eq!(journal["items"][0]["run_id"], Value::Null);
    assert!(!journal.to_string().contains(PRIVATE_SENTINEL));

    assert!(matches!(
        first
            .create_session_current(request, CreationBackground::default())
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        first
            .create_session_current(
                NewSession {
                    main_agent_id: "different",
                    ..request
                },
                CreationBackground::new(background.clone()).unwrap()
            )
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        first
            .create_session_current(
                NewSession {
                    metadata: None,
                    ..request
                },
                CreationBackground::new(background.clone()).unwrap()
            )
            .await,
        Err(StoreError::RequestConflict)
    ));
    // Both orders of a complete result batch are valid, but their persisted order differs.
    background.swap(3, 4);
    assert!(matches!(
        first
            .create_session_current(request, CreationBackground::new(background).unwrap())
            .await,
        Err(StoreError::RequestConflict)
    ));
    let mut changed = messages();
    changed[1]["metadata"]["flag"] = json!(1);
    assert!(matches!(
        first
            .create_session_current(request, CreationBackground::new(changed).unwrap())
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(control.rows(&session).await, stored);

    let empty = new_session("empty");
    let SessionAdmission::Created(id) = first
        .create_session_current(empty, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("new empty session")
    };
    assert_eq!(
        second
            .create_session_current(empty, CreationBackground::new(vec![]).unwrap())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(id.clone())
    );
    let raw = control.rows(&id).await;
    assert!(
        serde_json::from_str::<Value>(&raw[0])
            .unwrap()
            .get("messages")
            .is_none()
    );
    assert!(control.context_rows(&id).await.is_empty());

    let failed = new_session("failed-context");
    let before_failed_create = control.creation_row_counts().await;
    control.reject_second_context_entry().await;
    assert!(
        first
            .create_session_current(failed, CreationBackground::new(messages()).unwrap())
            .await
            .is_err()
    );
    assert_eq!(control.creation_row_counts().await, before_failed_create);
    control.allow_context_entries().await;
    let SessionAdmission::Created(retried_id) = second
        .create_session_current(failed, CreationBackground::new(messages()).unwrap())
        .await
        .unwrap()
    else {
        panic!("failed creation must leave the request available for retry")
    };
    assert_eq!(
        first
            .create_session_current(failed, CreationBackground::new(messages()).unwrap())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(retried_id)
    );

    // A real inbox task is the only trigger. The first cold run receives the background in order.
    let config = json!({
        "models": [{"id": "current", "name": "current", "provider": "openai-chat",
            "base_url": "http://example.invalid"}],
        "agent": {"name": "assistant", "label": "Fixture", "system_prompt": "current",
            "model_policy": {"model_id": "current"}, "tools": ["Read"]},
        "permission": {"preset": "readonly"},
    });
    let (_, scheduled) = first
        .submit_pending_message(PreparedUserMessage {
            product: OWNER,
            session_id: &session,
            agent_id: "",
            request_id: "first-task",
            body: "new task",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the first task is a new delivery, got {:?}",
        scheduled.admission
    );
    assert!(second.wake_target(&session, AGENT).await.unwrap().is_some());
    let lease = second
        .acquire_lease(&session, AGENT, "background-fixture-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let started = second
        .open_run(&session, AGENT, "current-run", &lease)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        started.snapshot.context[..fact["messages"].as_array().unwrap().len()],
        *fact["messages"].as_array().unwrap()
    );
    assert_eq!(
        started.snapshot.context.last().unwrap()["content"],
        "new task"
    );
    // The Run's configuration is the declaration plus the keys the resolver
    // derives from it: every declared key survives verbatim, and `model`,
    // `system_prompt` and `tools` come from the selected catalogue entry and the agent.
    let effective = &started.snapshot.config;
    for (key, declared) in config.as_object().unwrap() {
        assert_eq!(effective.get(key), Some(declared), "declared `{key}` survives verbatim");
    }
    assert_eq!(effective["model"]["id"], "current");
    assert_eq!(effective["model"]["provider"], "openai-chat");
    assert_eq!(effective["system_prompt"], "current");
    assert_eq!(effective["tools"], json!(["Read"]));
    assert_eq!(effective["agent_name"], "assistant");
    assert_eq!(effective["agent_label"], "Fixture");
    assert_eq!(started.snapshot.version.journal_seq, 3);
    (exported_id, json!(exported))
}

fn messages() -> Vec<Value> {
    vec![
        json!({"role":"summary-info","content":"older summary"}),
        json!({"role":"user","content":"Long\0猫".repeat(4_000),
            "attachments":[{"device_id":"source-device","path":"/fixture/source.txt"}],
            "metadata":{"flag":true,"api_key":PRIVATE_SENTINEL}}),
        json!({"role":"assistant","content":"checking","tool_calls":[
            {"id":"a","name":"Read","arguments":{"path":"/fixture/reference.txt", "number":serde_json::from_str::<Value>("18446744073709551617").unwrap()}},
            {"id":"b","name":"Write"}
        ]}),
        json!({"role":"tool","content":"parameter diagnostic","tool_call_id":"b","tool_name":"Write","is_error":true,"outcome":"invalid_params"}),
        json!({"role":"tool","content":"file reference","tool_call_id":"a","tool_name":"Read"}),
        json!({"role":"system-reminder","content":"saved fact","kind":"subagent_result","payload":{"origin":{"agent_id":"source-child"}}}),
        json!({"role":"system-reminder","content":"old boundary","kind":"injection_footer"}),
    ]
}

fn target(session_id: &str) -> ObserveTarget<'_> {
    ObserveTarget {
        session_id,
        agent_id: AGENT,
    }
}

fn new_session(request_id: &str) -> NewSession<'_> {
    NewSession {
        product: OWNER,
        request_id,
        main_agent_id: AGENT,
        metadata: None,
    }
}

async fn context(store: &impl ObserveStore, target: ObserveTarget<'_>) -> Value {
    store
        .context(OWNER, target)
        .await
        .unwrap()
        .into_json(target.session_id, target.agent_id, false)
}

// Test-only fault injection changes constraints in a fresh test schema.
enum Fixture {
    Sqlite(Connection),
    #[cfg(feature = "database-contract-tests")]
    Postgres(sqlx_postgres::PgConnection),
    #[cfg(feature = "database-contract-tests")]
    Mysql(sqlx_mysql::MySqlConnection),
}

impl Fixture {
    async fn creation_row_counts(&mut self) -> (i64, i64, i64) {
        const QUERY: &str = "SELECT (SELECT COUNT(*) FROM journal),
                                   (SELECT COUNT(*) FROM view_agent),
                                   (SELECT COUNT(*) FROM view_context)";
        match self {
            Self::Sqlite(db) => db
                .query_row(QUERY, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => sqlx_core::query_as::query_as(QUERY)
                .fetch_one(db)
                .await
                .unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => sqlx_core::query_as::query_as(QUERY)
                .fetch_one(db)
                .await
                .unwrap(),
        }
    }

    async fn rows(&mut self, session: &str) -> Vec<String> {
        match self {
            Self::Sqlite(db) => db
                .prepare("SELECT content FROM journal WHERE session_id = ?1 ORDER BY seq")
                .unwrap()
                .query_map([session], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => sqlx_core::query_scalar::query_scalar(
                "SELECT content FROM journal WHERE session_id = $1 ORDER BY seq",
            )
            .bind(session)
            .fetch_all(db)
            .await
            .unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => sqlx_core::query_scalar::query_scalar(
                "SELECT content FROM journal WHERE session_id = ? ORDER BY seq",
            )
            .bind(session)
            .fetch_all(db)
            .await
            .unwrap(),
        }
    }

    async fn context_rows(&mut self, session: &str) -> Vec<(String, String)> {
        match self {
            Self::Sqlite(db) => db.prepare("SELECT entry_key, message FROM view_context WHERE session_id = ?1 ORDER BY seq,idx").unwrap()
                .query_map([session], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => sqlx_core::query_as::query_as("SELECT entry_key, message FROM view_context WHERE session_id = $1 ORDER BY seq,idx")
                .bind(session).fetch_all(db).await.unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => sqlx_core::query_as::query_as("SELECT entry_key COLLATE utf8mb4_0900_ai_ci, message FROM view_context WHERE session_id = ? ORDER BY seq,idx")
                .bind(session).fetch_all(db).await.unwrap(),
        }
    }

    async fn reject_second_context_entry(&mut self) {
        self.execute(
            "CREATE TRIGGER fixture_reject_context BEFORE INSERT ON view_context WHEN NEW.idx = 1
             BEGIN SELECT RAISE(ABORT, 'fixture rejected context'); END;",
            "ALTER TABLE view_context ADD CONSTRAINT fixture_reject_context CHECK (idx <> 1) NOT VALID",
            "CREATE TRIGGER fixture_reject_context BEFORE INSERT ON view_context FOR EACH ROW
             BEGIN IF NEW.idx = 1 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture rejected context'; END IF; END",
        ).await;
    }

    async fn allow_context_entries(&mut self) {
        self.execute(
            "DROP TRIGGER fixture_reject_context",
            "ALTER TABLE view_context DROP CONSTRAINT fixture_reject_context",
            "DROP TRIGGER fixture_reject_context",
        )
        .await;
    }

    async fn execute(&mut self, sqlite: &str, _postgres: &str, _mysql: &str) {
        match self {
            Self::Sqlite(db) => db.execute_batch(sqlite).unwrap(),
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(db) => {
                sqlx_core::query::query(_postgres)
                    .execute(db)
                    .await
                    .unwrap();
            }
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(db) => {
                sqlx_core::executor::Executor::execute(db, sqlx_core::raw_sql::raw_sql(_mysql))
                    .await
                    .unwrap();
            }
        }
    }
}

#[cfg(feature = "database-contract-tests")]
#[path = "support/creation_background_network.rs"]
mod network;
