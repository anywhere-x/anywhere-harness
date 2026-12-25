use std::{
    num::NonZeroU16,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, LeaseToken, NewSession, OpenedRun, PreparedUserMessage,
        ScheduledAdmissionStore,
        ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, SessionAdmission,
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

use crate::message_bus::{
    BusFuture, Hint, HintReader, LiveSnapshot, MessageBus, ObservationEvent,
    ObservationSubscription, PublishOutcome, SharedMessageBus, Target,
};

const AGENT: &str = "notify-primary";
const RUN: &str = "notify-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "notify-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

async fn wait_for(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "condition did not become true in time");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct TriggerFixture {
    _dir: tempfile::TempDir,
    store: SqliteProvider,
    session: String,
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn model_step(prefix: &str) -> [RunCommitRow; 2] {
    [
        row(RunRowKind::StepStarted, &format!("{prefix}-step"), json!({})),
        row(
            RunRowKind::ModelCall,
            &format!("{prefix}-model"),
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": []},
            }),
        ),
    ]
}

fn ending() -> [RunCommitRow; 2] {
    [
        row(RunRowKind::StepEnded, "end-step", json!({"outcome": "completed"})),
        row(
            RunRowKind::RunEnded,
            "end-run",
            json!({
                "outcome": "completed",
                "stop_reason": {"kind": "model_completed", "text": "Complete"},
            }),
        ),
    ]
}

async fn trigger_fixture() -> (TriggerFixture, LeaseToken, RunVersion) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notify.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('notify-fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
    let SessionAdmission::Created(session) = store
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
        panic!("fixture should create the agent")
    };
    let config = serde_json::Map::new();
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: AGENT,
            request_id: "first",
            body: "notify fixture",
            title: None,
            config: &pending_config(&config),
            metadata: None,
        })
        .await
        .unwrap();
    // Opening the Run consumes the admitted message as the start input and
    // folds the configuration into the agent's effective state (CF-02).
    let grant = store.acquire_lease(&session, AGENT, "notify-node").await.unwrap().unwrap();
    let opened: OpenedRun = store
        .open_run(&session, AGENT, RUN, &grant.token)
        .await
        .unwrap()
        .expect("the fixture agent must be openable");
    (TriggerFixture { _dir: dir, store, session }, grant.token, opened.snapshot.version)
}

async fn assert_idle_event(
    receiver: &mut mpsc::Receiver<crate::bus_publication::SessionIdle>,
    session: &str,
    terminal: RunVersion,
) {
    use sha2::{Digest, Sha256};

    let event = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await.unwrap().unwrap();
    assert_eq!(event.product_id, PRODUCT.product_id);
    assert_eq!(event.session_id, session);
    let identity = json!([PRODUCT.product_id, session, AGENT, RUN, terminal.journal_seq]);
    let expected = format!("{:x}", Sha256::digest(identity.to_string()));
    assert_eq!(event.event_id(), expected);
}

#[tokio::test]
async fn a_committed_batch_is_announced_once_and_a_replay_never_again() {
    let (fixture, lease, opened) = trigger_fixture().await;
    let (stop, receive) = watch::channel(false);

    let bus: crate::message_bus::SharedMessageBus =
        Arc::new(crate::realtime::LocalObservation::new());
    let (publications, _publishers) =
        crate::bus_publication::Publications::start(fixture.store.clone(), bus.clone(), receive.clone());
    let (publications, mut idle) = publications.with_session_idle();
    let live = crate::run_live::RunLive::start(fixture.store.clone(), bus, receive.clone());
    let retirements = crate::maintenance::ProgressRetirements::detached();
    let delivery_wake = crate::maintenance::DeliveryWake::detached();
    let background_wake =
        crate::maintenance::background_process::BackgroundProcessWake::detached();
    let agent_role = OnceLock::new();
    let (signal_send, _signal_receive) = watch::channel(None);
    let signal = Arc::new(crate::scheduler::StopSignal::new(signal_send));

    fn request<'a>(
        session: &'a str,
        lease: &'a LeaseToken,
        expected: RunVersion,
        rows: &'a [RunCommitRow],
    ) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
            expected,
            rows,
        }
    }

    let store = crate::observed_store::ObservedStore {
        inner: &fixture.store,
        secrets: None,
        product_id: PRODUCT.product_id,
        publications: &publications,
        retirements: &retirements,
        delivery_wake: &delivery_wake,
        background_process_wake: &background_wake,
        agent_role: &agent_role,
        model_tools: None,
        live: &live,
        stop: &signal,
        trace: None,
    };

    let step = model_step("first");
    let RunCommitOutcome::Committed { version, .. } =
        store.commit_run(request(&fixture.session, &lease, opened, &step)).await.unwrap()
    else {
        panic!("expected a fresh commit")
    };
    let end = ending();
    let RunCommitOutcome::Committed { version: terminal, .. } =
        store.commit_run(request(&fixture.session, &lease, version, &end)).await.unwrap()
    else {
        panic!("expected the terminal commit")
    };

    assert_idle_event(&mut idle, &fixture.session, terminal).await;
    let replay = store.commit_run(request(&fixture.session, &lease, version, &end)).await.unwrap();
    assert!(matches!(replay, RunCommitOutcome::AlreadyCommitted { .. }));
    assert!(matches!(idle.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    stop.send_replace(true);
}

#[tokio::test]
async fn a_lost_receipt_is_confirmed_from_the_store_version_and_reannounces_nothing() {
    let (fixture, lease, opened) = trigger_fixture().await;
    let (stop, receive) = watch::channel(false);

    // The real bus, behind a recorder: the recovery path publishes the
    // revision it chose, and only a published `Docs` event can prove which
    // version that was -- the returned receipt alone cannot.
    let bus: SharedMessageBus = Arc::new(crate::realtime::LocalObservation::new());
    let published = Arc::new(Mutex::new(Vec::new()));
    let recording = Arc::new(RecordingDocs {
        bus,
        published: Arc::clone(&published),
    });
    let bus: SharedMessageBus = recording;
    let (publications, _publishers) =
        crate::bus_publication::Publications::start(fixture.store.clone(), bus.clone(), receive.clone());
    let (publications, mut idle) = publications.with_session_idle();
    let live = crate::run_live::RunLive::start(fixture.store.clone(), bus, receive.clone());
    // Production binds the live writer when the Run opens (`observe_opened_run`).
    // A terminal receipt is published through that writer, so the recovery of a
    // lost terminal receipt is only observable on a bound Run.
    live.bind(
        &anywhere_engine_runtime::run_state::RunIdentity {
            product_id: PRODUCT.product_id.to_owned(),
            session_id: fixture.session.clone(),
            agent_id: AGENT.to_owned(),
            run_id: RUN.to_owned(),
        },
        &lease,
        opened,
    );
    let retirements = crate::maintenance::ProgressRetirements::detached();
    let delivery_wake = crate::maintenance::DeliveryWake::detached();
    let background_wake =
        crate::maintenance::background_process::BackgroundProcessWake::detached();
    let agent_role = OnceLock::new();
    let (signal_send, _signal_receive) = watch::channel(None);
    let signal = Arc::new(crate::scheduler::StopSignal::new(signal_send));

    fn request<'a>(
        session: &'a str,
        lease: &'a LeaseToken,
        expected: RunVersion,
        rows: &'a [RunCommitRow],
    ) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
            expected,
            rows,
        }
    }

    let store = crate::observed_store::ObservedStore {
        inner: &fixture.store,
        secrets: None,
        product_id: PRODUCT.product_id,
        publications: &publications,
        retirements: &retirements,
        delivery_wake: &delivery_wake,
        background_process_wake: &background_wake,
        agent_role: &agent_role,
        model_tools: None,
        live: &live,
        stop: &signal,
        trace: None,
    };

    // The terminal batch is durable, exactly as in the test above. Its
    // announcement is attributed to the commit; the confirmation below must
    // not add a second one for the same rows.
    let step = model_step("first");
    let RunCommitOutcome::Committed { version, .. } =
        store.commit_run(request(&fixture.session, &lease, opened, &step)).await.unwrap()
    else {
        panic!("expected a fresh commit")
    };
    let end = ending();
    let RunCommitOutcome::Committed { version: terminal, .. } =
        store.commit_run(request(&fixture.session, &lease, version, &end)).await.unwrap()
    else {
        panic!("expected the terminal commit")
    };
    assert_idle_event(&mut idle, &fixture.session, terminal).await;

    // The receipt was lost: the caller still believes `version` is current and
    // re-asks. A read-only confirmation must recover the original batch from
    // the Store alone, and must name the version the Store recorded, not the
    // stale position the caller brought.
    let confirmed = store
        .confirm_terminal_commit(request(&fixture.session, &lease, version, &end))
        .await
        .unwrap();
    let receipt = confirmed.expect("the durable terminal batch must be confirmed");
    assert_eq!(
        receipt.version, terminal,
        "recovery takes the Store's version, not the caller's expected"
    );
    assert_ne!(receipt.version, version, "the caller's stale expected must not be echoed");
    // The receipt is forwarded as the Store declared it, not rebuilt here.
    assert_eq!(
        receipt.first_seq.get(),
        terminal.journal_seq - 1,
        "two rows: step.ended then run.ended"
    );
    assert_eq!(
        receipt.preceding.map(|seq| seq.get()),
        Some(version.journal_seq)
    );

    assert!(matches!(idle.try_recv(), Err(mpsc::error::TryRecvError::Empty)));

    // The plain read-only confirmation behaves alike and forwards the receipt.
    // This batch does not end the Run, so the lease is still held and its
    // recovery is observable: a confirmation carries no delta, so it cannot
    // raise a cue and goes out as a plain `Docs` hint. That hint must name the
    // Store's version. The caller brings a deliberately stale `expected`, so a
    // recovery that echoed the caller instead of the receipt would show it.
    let before = published.lock().expect("published revisions").len();
    let plain = store
        .confirm_run_commit(request(&fixture.session, &lease, opened, &step))
        .await
        .unwrap();
    let plain = plain.expect("the durable model batch must be confirmed");
    assert_eq!(
        plain.version, version,
        "recovery takes the Store's version, not the caller's expected"
    );
    assert_eq!(
        plain.first_seq.get(),
        version.journal_seq - 1,
        "two rows: step.started then model.call"
    );
    assert_eq!(
        plain.preceding.map(|seq| seq.get()),
        Some(opened.journal_seq)
    );
    // The publication worker drains the hint asynchronously; await it.
    let restored = i64::try_from(version.revision).unwrap();
    let stale = i64::try_from(opened.revision).unwrap();
    wait_for(|| published.lock().expect("published revisions")[before..].contains(&restored)).await;
    let announced = published.lock().expect("published revisions")[before..].to_vec();
    assert_eq!(
        announced,
        vec![restored],
        "the recovery hint names receipt.version ({restored}), \
         never the caller's stale expected ({stale})"
    );

    assert!(matches!(idle.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    stop.send_replace(true);
}

/// A real bus behind a recorder: every published `Docs` hint is noted with its
/// revision, everything else is passed through untouched.
struct RecordingDocs {
    bus: SharedMessageBus,
    published: Arc<Mutex<Vec<i64>>>,
}

impl MessageBus for RecordingDocs {
    fn subscribe<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, ObservationSubscription> {
        self.bus.subscribe(target)
    }

    fn observation_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
        self.bus.observation_snapshot(target)
    }

    fn publish_observation<'a>(
        &'a self,
        target: Target<'a>,
        event: ObservationEvent,
    ) -> BusFuture<'a, PublishOutcome> {
        if let ObservationEvent::Docs { revision } = event {
            self.published
                .lock()
                .expect("published revisions")
                .push(revision);
        }
        self.bus.publish_observation(target, event)
    }

    fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> {
        self.bus.subscribe_hints()
    }

    fn publish_hint(&self, hint: Hint) -> BusFuture<'_, PublishOutcome> {
        self.bus.publish_hint(hint)
    }

    fn ready(&self) -> BusFuture<'_, bool> {
        self.bus.ready()
    }

    fn close(&self) {
        self.bus.close();
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
