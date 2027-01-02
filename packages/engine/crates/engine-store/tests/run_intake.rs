use std::{future::Future, num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        BlockRun, BlockingStore, CreateSessionWithBackground, CreationBackground, InboxReceipt, InboxWaitStatus,
        LeaseStore, MessageAdmission, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
        RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        ScheduledAdmissionStore, SessionAdmission, StoreError,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

#[path = "support/machine_delivery.rs"]
mod machine_delivery;

const AGENT: &str = "main";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// Run a test body from a single runtime. The intake contract is written
/// against the synchronous store, while session creation and product input
/// only exist behind the asynchronous provider entry; a synchronous test
/// opens one runtime for its whole body and drives each current-entry call
/// on it, so no runtime is ever started inside another.
fn current<F: Future>(call: impl FnOnce() -> F) -> F::Output {
    tokio::runtime::Runtime::new().unwrap().block_on(call())
}

/// One catalogue entry the main agent's policy can name.
fn catalogue_model(id: &str) -> Value {
    json!({
        "id": id, "name": "fixture-model", "provider": "openai-responses",
        "base_url": "http://127.0.0.1:9/v1",
    })
}

/// The Runtime view `resolve` derives from a declaration: every declared
/// top-level key is carried verbatim and the model is derived from the
/// policy's catalogue entry (CF-23: `model.id` is the policy's model id).
fn runtime_view(declaration: &Map<String, Value>) -> Map<String, Value> {
    let model_id = declaration["agent"]["model_policy"]["model_id"].as_str().unwrap();
    let agent = declaration["agent"].as_object().unwrap();
    let mut view = declaration.clone();
    view.insert("model".into(), catalogue_model(model_id));
    view.insert("context".into(), json!({}));
    for field in ["system_prompt", "tools", "skills", "budget"] {
        if let Some(value) = agent.get(field) {
            view.insert(field.into(), value.clone());
        }
    }
    view.insert("agent_name".into(), agent["name"].clone());
    view.insert("agent_label".into(), agent["label"].clone());
    view
}

/// A complete next-generation declaration: the catalogue entry the policy
/// names plus the caller's own top-level keys, declared verbatim.
fn declaration(model_id: &str, extra: Value) -> Map<String, Value> {
    let mut declaration = json!({
        "models": [catalogue_model(model_id)],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone();
    declaration.extend(extra.as_object().unwrap().clone());
    declaration
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
}

impl Fixture {
    /// Create the session through the current entry, the way
    /// `POST /sessions/create` does, with a fresh ID the store allocates.
    async fn new() -> (Self, SqliteStore) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("intake.db");
        let producer = SqliteStore::open(&path).unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [PRODUCT.product_id],
            )
            .unwrap();
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let SessionAdmission::Created(session) = provider
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture should create a new session");
        };
        (
            Self {
                _directory: directory,
                path,
                session,
            },
            producer,
        )
    }

    /// One product input through the current entry (`POST /sessions/inputs/submit`).
    /// Each call in this file uses a distinct `request_id`, so every one is a
    /// new delivery.
    async fn admit(
        &self,
        request_id: &str,
        body: &str,
        config: &Map<String, Value>,
        metadata: Option<&Map<String, Value>>,
    ) -> InboxReceipt {
        let provider = SqliteProvider::open(&self.path, NonZeroU16::MIN).await.unwrap();
        let MessageAdmission::Delivered(receipt) = provider
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body,
                title: Some(request_id),
                config,
                metadata,
            })
            .await
            .unwrap()
            .1
            .admission
        else {
            panic!("fixture should admit a new input");
        };
        receipt
    }

    fn store(&self) -> SqliteStore {
        SqliteStore::open(&self.path).unwrap()
    }

    fn inspect(&self) -> Connection {
        let connection = Connection::open(&self.path).unwrap();
        connection
            .pragma_update(None, "foreign_keys", true)
            .unwrap();
        connection
    }
}

fn version(revision: u64, journal_seq: u64) -> RunVersion {
    RunVersion {
        revision,
        journal_seq,
    }
}

/// The length of the random identity inside a product input's source key
/// (`product-input:<128-bit hex>`), or `None` for a key outside that namespace.
fn product_input_key(key: &str) -> Option<usize> {
    let hex = key.strip_prefix("product-input:")?;
    hex.bytes().all(|byte| byte.is_ascii_hexdigit()).then_some(hex.len())
}

fn count(connection: &Connection, statement: &str) -> i64 {
    connection
        .query_row(statement, [], |row| row.get(0))
        .unwrap()
}

fn facts(connection: &Connection) -> Vec<(String, Option<String>, Option<i64>, Value)> {
    connection
        .prepare("SELECT type, source_key, step, content FROM journal WHERE seq > 1 ORDER BY seq")
        .unwrap()
        .query_map([], |row| {
            let content: String = row.get(3)?;
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                serde_json::from_str(&content).unwrap(),
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

// @scenario wake-inbox-selection@c66f78e062b933eb
// @scenario inbox-received-time@234e2c4634fb6c1c
// @scenario message-metadata@2bcd7a2ebb0ad66a
// @proves IB-04 IB-05 IB-11 CF-21 C-10 V-15 V-20
#[tokio::test]
// @scenario config-withdrawn-delta-chain@aa944ea890c2b126
// @scenario inbox-handover-to-timeline@e75ba943e9beeb7a
async fn startup_and_warm_intake_preserve_arrival_time_and_advance_the_config_chain() {
    // IB-04, IB-05, IB-11, CF-21, V-15, V-20: the producer operates on a
    // separate connection and observes only fully committed facts and projections.
    //
    // Scenario intent this test carries, per bound scenario:
    // * wake-inbox-selection: the Run starts on the first eligible input's
    //   identity and title (`run.started` names `z-first`), whatever its body
    //   or configuration, which are only read at intake.
    // * inbox-received-time: each input's `received_at` is the time it first
    //   entered the inbox and becomes the model message's `timestamp`.
    // * message-metadata: the input's declared metadata is kept verbatim on
    //   its Journal row and does not enter the model message.
    // * config-withdrawn-delta-chain: a configuration's difference is recorded
    //   against the authoritative configuration inside the read transaction
    //   (CF-21), in actual read order.
    // * inbox-handover-to-timeline: the read removes the inbox rows and lands
    //   one `input.received` per input with a `request_id`, in one transaction
    //   that advances the agent document revision (V-20).
    let (fixture, mut producer) = Fixture::new().await;
    let worker = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    // Two declarations that differ in the policy's model and in their own
    // top-level keys; `keep` is declared identically by both.
    let first = declaration("a", json!({"old": true, "keep": {"a": 1}}));
    let second = declaration("b", json!({"keep": {"a": 1}, "new": null}));
    let metadata = json!({"trace": {"step": [2, 1]}, "tags": []});
    // Request IDs sort in the opposite order from arrival.
    let z = fixture
        .admit("z-first", "first", &first, metadata.as_object())
        .await;
    let a = fixture.admit("a-second", "second", &second, None).await;
    let token = producer
        .acquire_lease(&fixture.session, AGENT, "worker")
        .unwrap()
        .unwrap()
        .token;
    let opened = worker
        .open_run(&fixture.session, AGENT, "run-1", &token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.run_id, "run-1");
    assert_eq!(opened.kind, OpenedRunKind::Started);
    assert_eq!(opened.snapshot.version, version(4, 4));
    assert_eq!(opened.snapshot.step, 0);
    // The second input changed the configuration, so it is the configuration
    // in force: the Runtime view derived from its declaration.
    assert_eq!(opened.snapshot.config_seq, 4);
    assert_eq!(&opened.snapshot.config, &runtime_view(&second));
    assert_eq!(opened.snapshot.context.len(), 2);
    for (message, body, receipt) in [
        (&opened.snapshot.context[0], "first", z),
        (&opened.snapshot.context[1], "second", a),
    ] {
        assert_eq!(
            message,
            &json!({"role": "user", "content": body, "timestamp": receipt.received_at,
                                    "origin": "user", "attachments": [], "metadata": {}})
        );
    }
    let observer = fixture.inspect();
    let start = facts(&observer);
    assert_eq!(start.len(), 3);
    assert_eq!(start[0].0, "run.started");
    assert_eq!(start[0].2, None);
    assert_eq!(start[0].3["title"], "z-first");
    assert_eq!(
        start[0].3["trigger"],
        json!({"kind": "user_message", "request_id": "z-first"})
    );
    assert_eq!(start[1].0, "input.received");
    assert_eq!(start[1].2, Some(0));
    // Each input keeps its product request number as the identity the product
    // reads it by, and has a stable source key of its own in the product-input
    // namespace: distinct per input, not derived from the request number.
    assert_eq!(start[1].1.as_deref().map(product_input_key), Some(Some(32)));
    assert_eq!(start[2].1.as_deref().map(product_input_key), Some(Some(32)));
    assert_ne!(start[1].1, start[2].1);
    assert!(start[1].1.as_deref().is_none_or(|key| !key.contains("z-first")));
    // The first input has no configuration in force to differ from: its row
    // records the whole declaration it commits, under the next-generation
    // format marker (never a `__delta__`).
    let mut sealed_first = first.clone();
    sealed_first.insert("__input_format".into(), json!(2));
    assert_eq!(start[1].3["config"], json!(sealed_first));
    assert_eq!(start[1].3["metadata"], metadata);
    assert_eq!(start[1].3["messages"][0], opened.snapshot.context[0]);
    assert_eq!(
        start[1].3["source_principal"],
        json!({
            "product_id": PRODUCT.product_id, "product_auth_version": "1", "product_key_version": "1"
        })
    );
    assert_eq!(start[2].0, "input.received");
    assert_eq!(start[2].2, Some(0));
    // CF-21: the second input's difference against the first, as complete
    // top-level values and in actual read order. `agent` and `models` changed
    // because the policy names another catalogue entry; `old` was removed and
    // `new` is an explicitly present null; `keep` and `permission` are equal
    // and therefore absent.
    assert_eq!(
        start[2].3["config"],
        json!({
            "__delta__": true,
            "changed": {
                "agent": second["agent"], "models": second["models"], "new": null,
            },
            "removed": ["old"],
        })
    );
    assert!(start[2].3.get("metadata").is_none(), "an undeclared metadata is absent, not empty");
    assert_eq!(start[2].3["messages"][0], opened.snapshot.context[1]);
    assert_eq!(start[1].3["request_id"], "z-first");
    assert_eq!(start[2].3["request_id"], "a-second");
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
    assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 2);

    // A third input that declares the configuration already in force. It is a
    // new input with its own message; it is not a new configuration source.
    let empty_metadata = Map::new();
    let late = fixture.admit("later", "third", &second, Some(&empty_metadata)).await;
    let boundary = worker
        .intake_step(&fixture.session, AGENT, "run-1", &token)
        .await
        .unwrap();
    assert_eq!(boundary.previous, version(5, 4));
    assert_eq!(boundary.version, version(6, 5));
    assert_eq!(boundary.messages.len(), 1);
    assert_eq!(boundary.messages[0]["content"], "third");
    assert_eq!(boundary.messages[0]["timestamp"], late.received_at);
    assert!(
        boundary.config.is_none(),
        "an input equivalent to the configuration in force changes nothing: {:?}",
        boundary.config
    );
    assert_eq!(
        boundary.config_seq, 4,
        "the configuration source stays the input that last changed it"
    );
    let all = facts(&observer);
    assert_eq!(all[3].0, "input.received");
    assert_eq!(all[3].3["request_id"], "later");
    assert!(
        all[3].3.get("config").is_none(),
        "an equivalent declaration records no configuration difference: {}",
        all[3].3["config"]
    );
    assert_eq!(all[3].3["metadata"], json!({}));
    assert_eq!(all[3].3["messages"][0]["content"], "third");
    let view: (String, i64, i64, i64, i64, String) = observer.query_row(
        "SELECT status, folded_through, rev, agent_rev, inbox_rev, config_request_id FROM view_agent", [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
    ).unwrap();
    assert_eq!(
        view,
        (
            "running".to_owned(),
            5,
            6,
            6,
            6,
            // V-20: the read is one transaction that advances the document.
            // The equivalent input does not become the configuration's source.
            "a-second".to_owned(),
        )
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 3);

    let empty = worker
        .intake_step(&fixture.session, AGENT, "run-1", &token)
        .await
        .unwrap();
    assert!(empty.messages.is_empty());
    assert!(empty.config.is_none());
    assert_eq!(empty.previous, boundary.version);
    assert_eq!(empty.version, boundary.version);
}

// @scenario archive-intake-lock-order@029a486fad293ea1
#[tokio::test]
// @scenario execution-workers-idempotent-config@18e79fe5ae9e288c
async fn reopening_resumes_the_same_run_and_fences_the_old_credential() {
    // R-06, L-04: an expired writer cannot commit even before a new claim.
    let (fixture, _producer) = Fixture::new().await;
    let producer = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let mut first = fixture.store();
    let old = first
        .acquire_lease(&fixture.session, AGENT, "first")
        .unwrap()
        .unwrap()
        .token;
    let prepared = declaration("a", json!({}));
    fixture.admit("start", "committed", &prepared, None).await;
    let start = first
        .open_run(&fixture.session, AGENT, "original", &old)
        .unwrap()
        .unwrap();
    fixture.admit("later", "still pending", &prepared, None).await;
    assert!(
        producer
            .acquire_lease(&fixture.session, AGENT, "second")
            .await
            .unwrap()
            .is_none()
    );
    let observer = fixture.inspect();
    observer
        .execute("UPDATE lease SET expires_at = unixepoch('subsec') - 1", [])
        .unwrap();
    assert!(matches!(
        first.intake_step(&fixture.session, AGENT, "original", &old),
        Err(StoreError::LeaseDenied)
    ));
    drop(first);

    let mut second = fixture.store();
    let new = second
        .acquire_lease(&fixture.session, AGENT, "second")
        .unwrap()
        .unwrap()
        .token;
    assert_ne!(new, old);
    assert!(matches!(
        producer.open_run(&fixture.session, AGENT, "another", &old).await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        producer.intake_step(&fixture.session, AGENT, "original", &old).await,
        Err(StoreError::LeaseDenied)
    ));
    let resumed = second
        .open_run(&fixture.session, AGENT, "another", &new)
        .unwrap()
        .unwrap();
    assert_eq!(resumed.run_id, start.run_id);
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.snapshot.context, start.snapshot.context);
    assert_eq!(resumed.snapshot.config, start.snapshot.config);
    assert_eq!(resumed.snapshot.version, version(4, 3));
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type = 'run.started'"
        ),
        1
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    assert!(matches!(
        second.intake_step(&fixture.session, AGENT, "another", &old),
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        second.intake_step(&fixture.session, AGENT, "another", &new),
        Err(StoreError::RequestConflict)
    ));
    let intake = second
        .intake_step(&fixture.session, AGENT, &resumed.run_id, &new)
        .unwrap();
    assert_eq!(intake.messages.len(), 1);
    assert_eq!(intake.messages[0]["content"], "still pending");
    assert_eq!(intake.version, version(5, 4));
}

// @scenario wake-inbox-selection@c66f78e062b933eb
// @scenario wake-decision@43beb1696f54a838
// @proves IB-06
#[test]
fn no_eligible_wakeup_releases_the_lease_without_opening_a_run() {
    current(|| async {
        // IB-06: another connection withdraws the only supported waking input after acquisition.
        let (fixture, _producer) = Fixture::new().await;
        let mut worker = fixture.store();
        let prepared = declaration("a", json!({}));
        let withdrawn = fixture.admit("withdrawn", "withdraw before start", &prepared, None).await;
        let unsupported = fixture.admit("unsupported", "unsupported kind", &prepared, None).await;
        let ineligible = fixture.admit("ineligible", "does not wake", &prepared, None).await;
        let token = worker
            .acquire_lease(&fixture.session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token;
        let observer = fixture.inspect();
        observer
            .execute(
                "UPDATE inbox SET kind = 'system_notice' WHERE arrival = ?1",
                [unsupported.arrival],
            )
            .unwrap();
        observer
            .execute(
                "UPDATE inbox SET wake = 0 WHERE arrival = ?1",
                [ineligible.arrival],
            )
            .unwrap();
        observer
            .execute("DELETE FROM inbox WHERE arrival = ?1", [withdrawn.arrival])
            .unwrap();
        let before = count(&observer, "SELECT rev FROM view_agent");
        assert!(
            worker
                .open_run(&fixture.session, AGENT, "unused", &token)
                .unwrap()
                .is_none()
        );
        assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
        assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
        assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 0);
        assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 2);
        assert_eq!(count(&observer, "SELECT rev FROM view_agent"), before);
        assert!(
            fixture.store()
                .acquire_lease(&fixture.session, AGENT, "other")
                .unwrap()
                .is_some()
        );
    });
}

// @scenario archive-intake-lock-order@029a486fad293ea1
#[test]
fn projection_sql_failure_rolls_back_start_and_warm_intake() {
    current(|| async {
        // C-01: the failure occurs after the journal, context and inbox updates are attempted.
        let (fixture, _producer) = Fixture::new().await;
        let mut worker = fixture.store();
        let declaration = declaration("a", json!({}));
        let initial = fixture.admit("initial", "first", &declaration, None).await;
        let token = worker
            .acquire_lease(&fixture.session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token;
        let observer = fixture.inspect();
        let install_fault = || {
            observer
                .execute_batch(
                    "CREATE TRIGGER fail_fold BEFORE UPDATE OF folded_through ON view_agent
             BEGIN SELECT RAISE(ABORT, 'fixture projection failure'); END;",
                )
                .unwrap()
        };
        let clear_fault = || observer.execute_batch("DROP TRIGGER fail_fold").unwrap();
        install_fault();
        assert!(matches!(
            worker.open_run(&fixture.session, AGENT, "same", &token),
            Err(StoreError::Backend(_))
        ));
        assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
        assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 0);
        assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
        // The rolled-back start keeps the pending row and the time it first arrived.
        let kept: Option<f64> = observer
            .query_row("SELECT received_at FROM inbox", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, Some(initial.received_at));
        assert_eq!(count(&observer, "SELECT rev FROM view_agent"), 2);
        assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 1);
        clear_fault();
        let run = worker
            .open_run(&fixture.session, AGENT, "same", &token)
            .unwrap()
            .unwrap();
        assert_eq!(run.snapshot.context[0]["timestamp"], initial.received_at);

        let late = fixture.admit("next", "second", &declaration, None).await;
        install_fault();
        assert!(matches!(
            worker.intake_step(&fixture.session, AGENT, "same", &token),
            Err(StoreError::Backend(_))
        ));
        assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 3);
        assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 1);
        assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
        // The rolled-back intake leaves the newer row, with its own original time.
        let kept: Option<f64> = observer
            .query_row("SELECT received_at FROM inbox", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, Some(late.received_at));
        assert_eq!(count(&observer, "SELECT folded_through FROM view_agent"), 3);
        assert_eq!(count(&observer, "SELECT rev FROM view_agent"), 4);
        clear_fault();
        let committed = worker
            .intake_step(&fixture.session, AGENT, "same", &token)
            .unwrap();
        assert_eq!(committed.messages[0]["timestamp"], late.received_at);
        assert_eq!(committed.version, version(5, 4));
    });
}

#[test]
fn a_lease_is_not_proof_of_an_existing_or_writable_agent() {
    current(|| async {
        let (fixture, mut worker) = Fixture::new().await;
        let observer = fixture.inspect();
        let insert_child = || {
            observer.execute(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                                         creation_state, status, folded_through, rev, agent_rev, inbox_rev)
                 VALUES (?1, 'unknown', ?2, ?3, 'created', 'idle', 1, 1, 1, 0)",
                params![fixture.session, PRODUCT.product_id, AGENT],
            ).unwrap();
        };
        insert_child();
        let missing = worker
            .acquire_lease(&fixture.session, "unknown", "worker")
            .unwrap()
            .unwrap()
            .token;
        observer.execute(
            "DELETE FROM view_agent WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'unknown'",
            params![PRODUCT.product_id, fixture.session],
        ).unwrap();
        assert!(matches!(
            worker.open_run(&fixture.session, "unknown", "run", &missing),
            Err(StoreError::AgentNotFound)
        ));
        insert_child();
        assert!(matches!(
            worker.open_run(&fixture.session, "unknown", "run", &missing),
            Err(StoreError::AgentNotFound)
        ));
        let token = worker
            .acquire_lease(&fixture.session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token;
        observer
            .execute(
                "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at) VALUES (?1, ?2, ?3, 1)",
                params![PRODUCT.product_id, fixture.session, AGENT],
            )
            .unwrap();
        assert!(matches!(
            worker.open_run(&fixture.session, AGENT, "run", &token),
            Err(StoreError::SessionArchived)
        ));
        assert!(matches!(
            worker.intake_step(&fixture.session, "unknown", "run", &missing),
            Err(StoreError::SessionArchived)
        ));
        assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
    });
}
// @proves D-07 R-06
// @scenario wake-decision@43beb1696f54a838
#[test]
fn a_run_started_by_a_machine_delivery_reads_and_intakes_before_any_configuration() {
    // D-07, shared three-provider contract. When there is no run outcome yet,
    // a machine delivery carrying the wake flag wakes the idle agent and
    // starts its Run. No product input has declared a configuration at that
    // point, so the running row is at `config_seq = 0`: a legal state, and
    // every read that requires the active Run continues on it. (A provider
    // that answered `InconsistentState` here refused a Run it had just
    // started.)
    current(|| async {
        let (fixture, mut producer) = Fixture::new().await;
        let worker = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
            .await
            .unwrap();
        let observer = fixture.inspect();
        seed_sqlite_machine_delivery(&observer, &fixture.session, AGENT, PRODUCT.product_id, "scope/main/run/call");
        let token = producer
            .acquire_lease(&fixture.session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token;
        let opened = worker
            .open_run(&fixture.session, AGENT, "machine-run", &token)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("the waking machine delivery must start a Run"));
        assert_eq!(opened.run_id, "machine-run");
        assert_eq!(opened.snapshot.config_seq, 0, "no product input declared a configuration yet");
        assert_eq!(
            observer
                .query_row(
                    "SELECT config_seq FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
                    params![fixture.session, AGENT],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            0
        );

        let snapshot = worker
            .read_run_snapshot(&fixture.session, AGENT, "machine-run", &token)
            .await
            .unwrap();
        assert_eq!(snapshot.version, opened.snapshot.version);
        assert_eq!(snapshot.config_seq, 0);
        // The start consumed the waking delivery as its first intake; the
        // context the Run opened with carries it.
        assert_eq!(snapshot.context, opened.snapshot.context);
        assert!(
            snapshot.context.iter().any(|message| {
                message["payload"]["origin"]["call_id"] == "scope/main/run/call"
            }),
            "the waking machine delivery is the Run's first input"
        );
        // The next step boundary reads an empty inbox on the same Run.
        let intake = worker
            .intake_step(&fixture.session, AGENT, "machine-run", &token)
            .await
            .unwrap();
        assert!(intake.messages.is_empty());
        assert_eq!(intake.version, snapshot.version);
        assert!(intake.config.is_none(), "a machine delivery declares no configuration");
        assert_eq!(intake.config_seq, 0);
        // A further machine delivery is read in at the ordinary boundary.
        seed_sqlite_machine_delivery(&observer, &fixture.session, AGENT, PRODUCT.product_id, "scope/main/run/second");
        let intake = worker
            .intake_step(&fixture.session, AGENT, "machine-run", &token)
            .await
            .unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(
            intake.messages[0]["payload"]["origin"]["call_id"],
            "scope/main/run/second"
        );
        assert_eq!(intake.config_seq, 0);
        // Another Run is a conflict with the request, never a damaged store.
        assert!(matches!(
            worker.read_run_snapshot(&fixture.session, AGENT, "another-run", &token).await,
            Err(StoreError::RequestConflict)
        ));
        assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
        // The Run at `config_seq = 0` commits and is asked about its inbox like
        // any active Run. The Runtime ends it `failed` before the model is
        // asked (a Run with no configuration is a business failure), so the
        // one commit this Run makes is its terminal; a provider whose seal
        // still required a configuration position refused that terminal.
        let status = worker.inbox_wait_status(BlockRun {
            session_id: &fixture.session, agent_id: AGENT, run_id: "machine-run", lease: &token,
        }).await.unwrap_or_else(|error| panic!("inbox_wait_status on a Run at config_seq = 0: {error}"));
        assert_eq!(status, InboxWaitStatus::NoSource, "nothing further arrived and no producer is pending");
        let failed = RunCommitRow {
            kind: RunRowKind::RunEnded,
            source_key: "machine-run-end".into(),
            content: json!({
                "outcome": "failed", "stop_reason": {"kind": "failed", "text": "Failure reason: no effective configuration"},
                "message": {"role": "system_reminder", "kind": "run_failed", "content": "The previous run failed and did not complete."},
            }).as_object().unwrap().clone(),
        };
        // The two intakes above moved the Run; the terminal names its current version.
        let current = worker.read_run_snapshot(&fixture.session, AGENT, "machine-run", &token).await.unwrap();
        assert_eq!(current.config_seq, 0, "a machine delivery declares no configuration");
        let committed = worker.commit_run(RunCommit {
            product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: AGENT, run_id: "machine-run",
            lease: &token, expected: current.version, rows: std::slice::from_ref(&failed),
        }).await.unwrap_or_else(|error| panic!("a Run at config_seq = 0 must be able to end: {error}"));
        assert!(matches!(committed, RunCommitOutcome::Committed { .. }), "{committed:?}");
        let (agent_status, last_outcome): (String, Option<String>) = observer
            .query_row(
                "SELECT status, last_outcome FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
                params![fixture.session, AGENT],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(agent_status, "idle", "the failed ending put the agent back to idle");
        assert_eq!(last_outcome.as_deref(), Some("failed"));
    });
}

/// Store the delivery in a SQLite inbox: the synchronous provider's shape.
fn seed_sqlite_machine_delivery(
    observer: &Connection,
    session: &str,
    agent: &str,
    product: &str,
    call_id: &str,
) {
    let delivery = machine_delivery::MachineDelivery::completed(call_id);
    observer
        .execute(
            "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config,
                                request_id, source_principal, origin, input_format, product_id)
             VALUES (?1, ?2, ?3, 'background_process', ?4, ?5, 1, '{}', ?3, '{}', ?6, 1, ?7)",
            params![
                session,
                agent,
                delivery.source_key,
                machine_delivery::TITLE,
                machine_delivery::BODY,
                delivery.origin,
                product
            ],
        )
        .unwrap();
}
