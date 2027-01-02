//! A Run that a machine delivery wakes before any product input declared a
//! configuration (D-07) is an ordinary Run that fails for a business reason:
//! it starts, then ends `failed` before the model is asked, and the agent
//! returns to idle with its lease released. A damaged projection is still
//! refused as one.

use std::num::NonZeroU16;
use std::sync::atomic::{AtomicUsize, Ordering};

use anywhere_engine_core::{AssistantMessage, Message, PortFuture};
use anywhere_engine_runtime::execution::{
    AdvanceOutcome, AdvanceTarget, ModelExchange, RunModel, RunTools, Terminal, advance,
};
use anywhere_engine_runtime::run_state::{EffectiveConfig, RunIdentity};
use anywhere_engine_store::providers::sqlite::SqliteProvider;
use anywhere_engine_store::store::{
    BackgroundProcessNotice, BackgroundProcessOutcome, BackgroundProcessTiming, CreateSessionWithBackground,
    CreationBackground, InternalInboxMessage, LeaseStore, NewSession, ProductSource,
    RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
};
use rusqlite::Connection;
use serde_json::{Value, json};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "config-missing-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// The fixed engine wording of the failure reason (R-05: generated in English
/// by the engine, localised by the product). The test locks the identity so a
/// consumer can match it without reading prose.
const CONFIGURATION_MISSING: &str = "no effective configuration: the Run was started before any input declared one";

struct Fixture {
    _root: tempfile::TempDir,
    db: Connection,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    /// A fresh session whose main agent has never received a product input.
    async fn empty() -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(16).unwrap()).await.unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession { product: PRODUCT, request_id: "create", main_agent_id: "m", metadata: None },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a new session")
        };
        Self { _root: root, db, store, session }
    }

    fn target(&self) -> AdvanceTarget<'_> {
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: "m",
            proposed_run_id: "r-config-missing",
            holder: "node",
        }
    }

    /// One internal-format `background_process` delivery carrying the wake
    /// flag, written the way the Store's own inbox writer stores a row.
    fn seed_machine_delivery(&self, process_id: &str) {
        let message = InternalInboxMessage::background_process(BackgroundProcessNotice {
            process_id,
            device_id: "device",
            call_id: "scope/m/run/call",
            outcome: BackgroundProcessOutcome::Completed,
            title: "Process finished",
            body: "device message",
            wake: true,
            timing: BackgroundProcessTiming { started_at: Some(3.0), finished_at: Some(4.0), duration_ms: Some(1000.0) },
            runtime_ended: None,
        })
        .unwrap();
        self.db
            .execute(
                "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake, config,
                                    request_id, source_principal, origin, input_format, product_id)
                 VALUES (?1, 'm', ?2, 'background_process', ?3, ?4, 1, '{}', ?2, '{}', ?5, 1, ?6)",
                rusqlite::params![
                    self.session,
                    message.source_key(),
                    "Process finished",
                    "device message",
                    serde_json::to_string(&message.origin()).unwrap(),
                    PRODUCT.product_id
                ],
            )
            .unwrap();
    }

    /// One product input declaring a complete configuration, the way the
    /// public entry submits it.
    async fn send_user_message(&self, request_id: &str) {
        let config = json!({
            "models": [{"id": "fixture", "name": "fixture-model", "provider": "openai-responses",
                        "base_url": "http://127.0.0.1:9/v1"}],
            "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": []},
        });
        self.store
            .submit_pending_message(anywhere_engine_store::store::PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "m",
                request_id,
                body: "hello",
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
    }

    fn facts(&self) -> Vec<(String, Value)> {
        self.db
            .prepare("SELECT type, content FROM journal ORDER BY seq")
            .unwrap()
            .query_map([], |row| {
                let kind: String = row.get(0)?;
                let content: String = row.get(1)?;
                Ok((kind, serde_json::from_str(&content).unwrap()))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    /// A count over this session's main agent (`?1` is bound to the session).
    fn count(&self, predicate: &str) -> i64 {
        self.db
            .query_row(&format!("SELECT count(*) FROM {predicate}"), rusqlite::params![self.session], |row| row.get(0))
            .unwrap()
    }

    fn agent_text(&self, column: &str) -> String {
        self.db
            .query_row(
                &format!("SELECT {column} FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'"),
                rusqlite::params![self.session],
                |row| row.get(0),
            )
            .unwrap()
    }
}

/// A model that must never be asked: the Run ends before the first call.
struct NeverAskedModel(AtomicUsize);

impl RunModel for NeverAskedModel {
    type Forwarding = ();
    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            panic!("a Run without a configuration must end before the model is asked")
        })
    }
}

/// A model that answers once with a final reply, for the control case.
struct AnswerOnceModel(AtomicUsize);

impl RunModel for AnswerOnceModel {
    type Forwarding = ();
    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            ModelExchange {
                outcome: Ok(AssistantMessage { content: "done".into(), finished_reason: "stop".into(), ..AssistantMessage::default() }),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

struct NoTools;

impl RunTools for NoTools {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a anywhere_engine_core::ToolCall,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::ToolAuthorization, anywhere_engine_core::PortError>> {
        panic!("no tool is declared")
    }
    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a anywhere_engine_core::ToolCall,
    ) -> PortFuture<'a, anywhere_engine_runtime::execution::ToolCompletion> {
        panic!("no tool is declared")
    }
}

#[tokio::test]
// @scenario run-configuration-missing@8eb715ce058e5690
// @proves D-07 R-05 R-12
async fn a_run_woke_by_a_machine_delivery_without_a_configuration_starts_then_fails_before_the_model() {
    let fixture = Fixture::empty().await;
    fixture.seed_machine_delivery("process-a");
    let model = NeverAskedModel(AtomicUsize::new(0));
    let outcome = advance(&fixture.store, fixture.target(), &model, &NoTools, std::future::pending())
        .await
        .unwrap_or_else(|error| panic!("a Run without a configuration is a business failure, not an error: {error}"));
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::Failed, .. }), "{outcome:?}");

    // The timeline: run.started with the delivery as its trigger, then the
    // failed terminal. Nothing asked the model in between.
    let facts = fixture.facts();
    let kinds: Vec<&str> = facts.iter().map(|(kind, _)| kind.as_str()).collect();
    let started = kinds.iter().position(|kind| *kind == "run.started").expect("run.started");
    let ended = kinds.iter().position(|kind| *kind == "run.ended").expect("run.ended");
    assert!(started < ended, "the Run started before it ended: {kinds:?}");
    assert_eq!(facts[started].1["trigger"]["kind"], "background_process");
    assert!(!facts[started].1["trigger"]["request_id"].as_str().unwrap().is_empty(), "the waking delivery names the trigger");
    assert!(
        kinds.iter().any(|kind| *kind == "input.received"),
        "the waking delivery was intaken with run.started: {kinds:?}"
    );
    assert!(!kinds.contains(&"model.call"), "no model.call row: {kinds:?}");
    assert!(!kinds.contains(&"step.started"), "no step opened: {kinds:?}");
    assert_eq!(model.0.load(Ordering::SeqCst), 0, "the model was never asked");

    // R-05 / R-12: the failure reason is on run.ended in the spec's fixed
    // wording (`Failure reason: {reason}`), with the run-ended reminder.
    let terminal = &facts[ended].1;
    assert_eq!(terminal["outcome"], "failed");
    assert_eq!(terminal["stop_reason"]["kind"], "failed");
    assert_eq!(terminal["stop_reason"]["text"], format!("Failure reason: {CONFIGURATION_MISSING}"));
    assert_eq!(terminal["message"]["kind"], "run_failed");
    assert_eq!(terminal["message"]["title"], "Previous Run Failed");
    assert_eq!(
        terminal["message"]["content"],
        format!("The previous run failed and did not complete. Failure reason: {CONFIGURATION_MISSING}")
    );

    // The agent is idle again and its lease is gone. The row keeps the id of
    // the Run it last ran, as every ended Run does; `status` is what says no
    // Run is in progress.
    assert_eq!(fixture.agent_text("status"), "idle", "the agent is not stuck running");
    assert_eq!(fixture.agent_text("run_id"), "r-config-missing", "the row still names the Run that ended");
    assert_eq!(fixture.agent_text("last_outcome"), "failed");
    assert_eq!(fixture.count("lease WHERE session_id = ?1 AND agent_id = 'm'"), 0, "the lease was released");
    assert_eq!(fixture.count("inbox WHERE session_id = ?1 AND agent_id = 'm'"), 0, "the waking delivery was consumed");

    // A later claim finds nothing to replay: the agent is idle and the last
    // Run ended failed, so a machine delivery can no longer wake it (D-07).
    fixture.seed_machine_delivery("process-b");
    let outcome = advance(&fixture.store, fixture.target(), &model, &NoTools, std::future::pending()).await.unwrap();
    assert_eq!(outcome, AdvanceOutcome::Idle, "an abnormal end is not replayed by a machine delivery");
    assert_eq!(fixture.count("journal WHERE session_id = ?1 AND type = 'run.ended'"), 1, "exactly one Run ended");
    assert_eq!(model.0.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.count("inbox WHERE session_id = ?1 AND agent_id = 'm'"), 1, "the later delivery waits for a user message");
}

#[tokio::test]
// @scenario run-configuration-missing@8eb715ce058e5690
// @proves D-07
async fn a_user_message_first_then_a_machine_delivery_runs_normally() {
    // Control: the same machine delivery, after a user message declared the
    // configuration, runs as an ordinary Run.
    let fixture = Fixture::empty().await;
    fixture.send_user_message("u1").await;
    fixture.seed_machine_delivery("process-a");
    let model = AnswerOnceModel(AtomicUsize::new(0));
    let outcome = advance(&fixture.store, fixture.target(), &model, &NoTools, std::future::pending()).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{outcome:?}");
    assert_eq!(model.0.load(Ordering::SeqCst), 1, "the model was asked exactly once");
    let facts = fixture.facts();
    let (_, terminal) = facts.iter().rev().find(|(kind, _)| kind == "run.ended").unwrap();
    assert_eq!(terminal["outcome"], "completed");
    assert!(terminal.get("message").is_none(), "an ordinary completion carries no reminder");
    assert_eq!(fixture.agent_text("status"), "idle");
}

#[tokio::test]
// @scenario run-configuration-missing@8eb715ce058e5690
// @proves R-05
async fn a_configuration_position_ahead_of_the_journal_is_never_a_business_failure() {
    // Negative control: `config_seq` beyond the Journal is damage, not the
    // business failure of a missing configuration. A running row damaged this
    // way is refused — by the Store's read or by the Runtime's hydration, the
    // test does not care which — and nothing writes it a `failed` terminal.
    let fixture = Fixture::empty().await;
    fixture.send_user_message("u1").await;
    let model = AnswerOnceModel(AtomicUsize::new(0));
    let outcome = advance(&fixture.store, fixture.target(), &model, &NoTools, std::future::pending()).await.unwrap();
    assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
    // Start a second Run normally, then damage the running row before takeover.
    fixture.send_user_message("u2").await;
    let grant = fixture.store.acquire_lease(&fixture.session, "m", "holder").await.unwrap().unwrap();
    fixture.store.open_run(&fixture.session, "m", "r-damaged", &grant.token).await.unwrap().unwrap();
    let journal_head: i64 = fixture.db
        .query_row(
            "SELECT folded_through FROM view_agent WHERE session_id = ?1 AND agent_id = 'm'",
            rusqlite::params![fixture.session],
            |row| row.get(0),
        )
        .unwrap();
    let damaged = fixture.db.execute(
        "UPDATE view_agent SET config_seq = ?2 WHERE session_id = ?1 AND agent_id = 'm'",
        rusqlite::params![fixture.session, journal_head + 7],
    ).unwrap();
    assert_eq!(damaged, 1);
    let ended_before = fixture.count("journal WHERE session_id = ?1 AND type = 'run.ended'");
    let loaded = anywhere_engine_runtime::run_state::RunState::open_from_store(
        &fixture.store, PRODUCT.product_id, &fixture.session, "m", "r-damaged", &grant.token,
    )
    .await;
    let refused = match &loaded {
        Err(_) => true,
        Ok(_) => false,
    };
    assert!(
        refused,
        "a configuration position ahead of the journal is refused as damage, got {}",
        match &loaded { Err(error) => error.to_string(), Ok(_) => "an opened Run".to_owned() }
    );
    // A new holder that claims the damaged agent writes no terminal for it.
    fixture.store.release_lease(&fixture.session, "m", &grant.token).await.unwrap();
    let outcome = advance(&fixture.store, fixture.target(), &model, &NoTools, std::future::pending()).await;
    assert!(
        !matches!(outcome, Ok(AdvanceOutcome::Finished { terminal: Terminal::Failed, .. })),
        "damage is never wound down as the business failure of a missing configuration: {outcome:?}"
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 1, "the damaged Run asked nothing");
    assert_eq!(fixture.count("journal WHERE session_id = ?1 AND type = 'run.ended'"), ended_before, "no terminal was written");
}
