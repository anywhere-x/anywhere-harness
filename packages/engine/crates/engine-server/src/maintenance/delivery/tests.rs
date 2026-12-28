// @scenario delivery-failure-safe-classification@541f6e470cf5b206
// @proves O-03 O-04 O-05 O-06 O-07 O-09 P-02 SA-04 SV-07 W-09
use std::{
    future::pending,
    num::NonZeroU16,
    path::Path,
    pin::{Pin, pin},
    sync::atomic::{AtomicUsize, Ordering},
    task::Poll,
};

use anywhere_engine_core::{
    AssistantMessage, Message, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus,
};
use anywhere_engine_runtime::execution::{
    AdvanceTarget, ModelExchange, PreToolFuture, PreToolRequest, RunModel, RunTools,
    ToolAuthorization, ToolCompletion, advance,
};
use anywhere_engine_runtime::run_state::{EffectiveConfig, RunIdentity};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ChildDispatch, ChildPermission, CreateSessionWithBackground, CreationBackground,
        DeliveryCommitStore, DeliveryKind, LeaseStore, LeaseToken, NewSession, PreparedUserMessage,
        ProductSource, QueueSubagentStop, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, ToolDelivery, ToolDeliveryAction,
        child_agent_id_for, delivery_id_for,
        observe::{
            ObserveError, ObserveTarget,
            docs::{CommittedDocsStore, DocsBatch, DocsDelivery},
        },
    },
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

use crate::{
    maintenance::ProgressRetirements,
    message_bus::{
        MessageBus, ObservationRead, ObservationRecord, Target,
        live::{LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation},
    },
    realtime::LocalObservation,
};

use super::*;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "delivery-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "m";
const RUN: &str = "parent-run";
const TIMEOUT: Duration = Duration::from_secs(10);
const NO_TIMER: Duration = Duration::from_secs(3600);

struct Fixture {
    directory: tempfile::TempDir,
    sql: Connection,
    store: SqliteProvider,
    session: String,
    parent_lease: LeaseToken,
    version: RunVersion,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("fixture.sqlite");
        let store = open(&db).await;
        let sql = Connection::open(&db).unwrap();
        sql.busy_timeout(Duration::from_secs(2)).unwrap();
        sql.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, 'Synthetic', 'synthetic', '2026-01-01')",
            [PRODUCT.product_id],
        )
        .unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "make-session",
                    main_agent_id: MAIN,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("isolated database already contains the test session");
        };
        store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &session,
                agent_id: MAIN,
                request_id: "parent-request",
                body: "Prepare a synthetic child",
                title: None,
                metadata: None,
                config: &pending_config(
                    json!({"subagents":[{"name":"reader"}]})
                        .as_object()
                        .unwrap(),
                ),
            })
            .await
            .unwrap();
        let parent_lease = store
            .acquire_lease(&session, MAIN, "parent-node")
            .await
            .unwrap()
            .unwrap()
            .token;
        let version = store
            .open_run(&session, MAIN, RUN, &parent_lease)
            .await
            .unwrap()
            .unwrap()
            .snapshot
            .version;
        Self {
            directory,
            sql,
            store,
            session,
            parent_lease,
            version,
        }
    }

    fn target<'a>(&'a self, agent_id: &'a str) -> Target<'a> {
        Target {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id,
        }
    }

    async fn dispatch(&mut self, suffix: &str) -> (String, String) {
        self.dispatch_with(suffix, serde_json::Map::new()).await
    }

    async fn dispatch_with(
        &mut self,
        suffix: &str,
        config: serde_json::Map<String, Value>,
    ) -> (String, String) {
        let call_id = format!("call-{suffix}");
        self.version = committed(self.store.commit_run(self.request(&[
            row(RunRowKind::StepStarted, format!("step-{suffix}"), json!({})),
            row(RunRowKind::ModelCall, format!("model-{suffix}"), json!({
                "outcome":"completed", "attempts":1, "retries":[], "message": {
                    "role":"assistant", "content":"", "tool_calls":[{"id":call_id,"name":"DispatchSubagent","arguments":{}}],
                },
            })),
        ])).await.unwrap());
        let dispatch = [row(
            RunRowKind::ToolDispatched,
            format!("dispatch-{suffix}"),
            json!({
                "call_id":call_id, "arguments":{}, "allow_basis":{},
            }),
        )];
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(),
            agent_name: None,
            title: Some(format!("Task {suffix}")),
            task: "Synthetic task".into(),
            config,
            permission: ChildPermission::Inherit,
            background: vec![],
            workspaces: None,
        });
        self.version = committed(
            self.store
                .commit_run_with_delivery(
                    self.request(&dispatch),
                    ToolDelivery {
                        dispatch_source_key: &dispatch[0].source_key,
                        action: &action,
                    },
                    RunWriteGuard::unrestricted(),
                )
                .await
                .unwrap(),
        );
        let id = delivery_id_for(
            &self.session,
            MAIN,
            self.version.journal_seq,
            DeliveryKind::CreateSubagent,
        );
        let child = child_agent_id_for(&self.session, &call_id).unwrap();
        self.version = committed(
            self.store
                .commit_run(self.request(&[
                    row(
                        RunRowKind::ToolEnded,
                        format!("tool-end-{suffix}"),
                        json!({
                            "call_id":call_id, "outcome":"completed", "message": {
                                "role":"tool", "content":"Accepted", "tool_call_id":call_id,
                                "tool_name":"DispatchSubagent", "is_error":false,
                            },
                        }),
                    ),
                    row(
                        RunRowKind::StepEnded,
                        format!("step-end-{suffix}"),
                        json!({"outcome":"completed"}),
                    ),
                ]))
                .await
                .unwrap(),
        );
        (child, id)
    }

    fn request<'a>(&'a self, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: MAIN,
            run_id: RUN,
            lease: &self.parent_lease,
            expected: self.version,
            rows,
        }
    }

    fn outbox_count(&self, id: &str) -> i64 {
        self.sql
            .query_row(
                "SELECT count(*) FROM delivery_outbox WHERE delivery_id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn seed_result(&self, id: &str, from: &str) {
        // Accepted synthetic rows let this test control candidate ordering and the
        // fault schedule without a model or product HTTP process in the fixture.
        let notice =
            json!({ "kind":"return_result", "data":{"title":id,"body":"Fixture","wake":false} });
        self.sql.execute(
            "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind, content, recorded_at, next_attempt_at, product_id)
             VALUES (?1, ?2, ?3, ?4, 'return_result', ?5, unixepoch('subsec'), unixepoch('subsec'), ?6)",
            params![id, self.session, from, MAIN, notice.to_string(), PRODUCT.product_id],
        ).unwrap();
    }

    fn reasons(&self, id: &str) -> (i64, String) {
        self.sql
            .query_row(
                "SELECT attempts, last_failure FROM delivery_outbox WHERE delivery_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }
}

async fn open(path: &Path) -> SqliteProvider {
    SqliteProvider::open(path, NonZeroU16::new(8).unwrap())
        .await
        .unwrap()
}

fn row(kind: RunRowKind, source_key: String, value: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key,
        content: value.as_object().unwrap().clone(),
    }
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("fixture expected a fresh Commit");
    };
    version
}

fn timer(period: Duration) -> Interval {
    interval_at(Instant::now() + period, period)
}

struct DocsProbe {
    store: SqliteProvider,
    entered: mpsc::UnboundedSender<(String, i64, i64)>,
    resume: Arc<Semaphore>,
}

impl CommittedDocsStore for DocsProbe {
    async fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        from_rev: i64,
        min_committed_rev: i64,
    ) -> Result<DocsBatch, ObserveError> {
        self.entered
            .send((target.agent_id.to_owned(), from_rev, min_committed_rev))
            .unwrap();
        let permit = self.resume.acquire().await.unwrap();
        permit.forget();
        self.store
            .committed_docs(product_id, target, from_rev, min_committed_rev)
            .await
    }
}

// @proves O-03 SV-10 MB-08 W-09
#[tokio::test]
async fn adjacent_inbox_and_wait_use_one_slot_and_preserve_the_wake() {
    use anywhere_engine_store::store::{BlockStart, BlockingStore, InternalInboxReceipt, WaitStart};
    use crate::message_bus::HINT_CAPACITY;
    let fixture = Fixture::new().await;
    let deadline = fixture.store.block_clock().await.unwrap() + 600.0;
    let parked = committed(fixture.store.commit_run_releasing_lease(fixture.request(&[
        row(RunRowKind::StepStarted, "start".into(), json!({})),
        row(RunRowKind::ModelCall, "model".into(), json!({
            "outcome":"completed", "attempts":1, "retries":[], "message": {
                "role":"assistant", "content":"", "tool_calls":[{"id":"mail","name":"WaitMailbox","arguments":{}}],
            },
        })),
        row(RunRowKind::ToolDispatched, "dispatch".into(), json!({"call_id":"mail","arguments":{},"allow_basis":{}})),
        BlockStart::Wait(WaitStart::Inbox { deadline }).row("b-mail", "mail").unwrap(),
    ])).await.unwrap());
    let (_, admitted) = fixture.store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &fixture.session, agent_id: MAIN,
        request_id: "next", body: "Continue", title: None, metadata: None,
        config: &pending_config(json!({}).as_object().unwrap()),
    }).await.unwrap();
    let change = fixture.store.resolve_inbox_wait(PRODUCT.product_id, &fixture.session, MAIN)
        .await.unwrap().unwrap();
    let from = parked.revision as i64;
    let to = change.version.revision as i64;
    assert_eq!(to, from + 2);
    let bus = Arc::new(LocalObservation::new());
    let mut reader = bus.subscribe(fixture.target(MAIN)).await.unwrap();
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (_stop, stopping) = watch::channel(false);
    let (entered, mut reads) = mpsc::unbounded_channel();
    let (publications, publishers) = Publications::start(DocsProbe {
        store: fixture.store.clone(), entered, resume: Arc::new(Semaphore::new(1)),
    }, bus, stopping);
    let effect = DeliveryEffect::Applied {
        session_id: fixture.session.clone(), agent_id: MAIN.into(), stopped_run: None,
        inbox: Some(InternalInboxReceipt {
            product_id: PRODUCT.product_id.into(), wake: admitted.wake,
            admission: admitted.admission, projection: admitted.projection,
        }),
    };
    for other in [
        BlockPatrolChange { agent_id: "child".into(), ..change.clone() },
        BlockPatrolChange { session_id: "other".into(), ..change.clone() },
        BlockPatrolChange { product_id: "other".into(), ..change.clone() },
        BlockPatrolChange { version: RunVersion { revision: change.version.revision + 1, ..change.version }, ..change.clone() },
    ] {
        assert!(combined_interval(&effect, &other).is_none());
    }
    for _ in 1..HINT_CAPACITY {
        publications.observe(fixture.target("unwatched"), ObservationEvent::Refresh);
    }
    assert!(!publish_effect(&publications, &ProgressRetirements::detached(), Some(&change), effect));
    assert_eq!(publications.queue_drops(), 0);
    assert!(matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Wake { product_id, session_id, agent_id })
            if product_id == PRODUCT.product_id && session_id == fixture.session && agent_id == MAIN));
    drop(publications);
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
    assert_eq!(reads.recv().await.unwrap(), (MAIN.into(), from, to));
    assert_eq!(reads.recv().await, None);
    let ObservationRead::Event { event: ObservationRecord::DocsBatch(batch), .. } =
        timeout(TIMEOUT, reader.reader.next(&reader.start)).await.unwrap().unwrap()
    else { panic!("the watcher must receive the complete interval") };
    assert_eq!((batch.coverage().from_rev, batch.coverage().to_rev), (from, to));
    let docs: Value = serde_json::from_slice(&batch.encode().unwrap()).unwrap();
    assert_eq!(docs["docs"]["external_waits"], json!({"rev":to,"items":[]}));
    assert_eq!(docs["docs"]["inbox"]["rev"], to - 1);
}

// @proves SV-10 MB-08 W-09
#[tokio::test]
async fn versioned_delivery_uses_the_last_observation_slot_for_both_agents() {
    use crate::message_bus::HINT_CAPACITY;

    let mut fixture = Fixture::new().await;
    let (child, delivery_id) = fixture.dispatch("last-slot").await;
    let bus = Arc::new(LocalObservation::new());
    let mut child_observer = bus.subscribe(fixture.target(&child)).await.unwrap();
    let mut parent_observer = bus.subscribe(fixture.target(MAIN)).await.unwrap();
    let claim = fixture
        .store
        .claim_delivery(&delivery_id)
        .await
        .unwrap()
        .unwrap();
    let effect = fixture
        .store
        .apply_delivery(&claim, "last-slot-pump")
        .await
        .unwrap();
    assert!(
        matches!(&effect, DeliveryEffect::Applied { inbox: Some(receipt), .. }
        if receipt.projection.is_some())
    );

    let (_stop, stopping) = watch::channel(false);
    let (publications, publishers) = Publications::start(fixture.store.clone(), bus, stopping);
    // No await between these non-coalescible entries and the real delivery
    // receipt. Exactly one observation slot remains when the pump enqueues it.
    for _ in 1..HINT_CAPACITY {
        publications.observe(fixture.target("unwatched"), ObservationEvent::Refresh);
    }
    let retirements = ProgressRetirements::detached();
    assert!(!publish_effect(&publications, &retirements, None, effect));
    assert_eq!(publications.queue_drops(), 0);
    publications.observe(fixture.target("unwatched"), ObservationEvent::Refresh);
    assert_eq!(
        publications.queue_drops(),
        1,
        "the original capacity is still enforced"
    );

    drop(publications);
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
    let child_update = timeout(TIMEOUT, child_observer.reader.next(&child_observer.start))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(child_update, ObservationRead::Event { event: ObservationRecord::DocsBatch(batch), .. }
        if batch.scope().agent_id == child && batch.coverage().to_rev == 2)
    );
    let parent_update = timeout(TIMEOUT, parent_observer.reader.next(&parent_observer.start))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(parent_update, ObservationRead::Event { event: ObservationRecord::DocsBatch(batch), .. }
        if batch.scope().agent_id == MAIN)
    );
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
// @scenario drive-register-before-start@87a44bf6d0a11348
#[tokio::test]
async fn advances_after_commit_and_projects_an_already_consumed_input_for_a_watcher() {
    let mut fixture = Fixture::new().await;
    let (child, delivery_id) = fixture.dispatch("watched").await;
    let bus = Arc::new(LocalObservation::new());
    let mut observer = bus.subscribe(fixture.target(&child)).await.unwrap();
    let mut sentinel = bus.subscribe(fixture.target(MAIN)).await.unwrap();
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (stop, stopping) = watch::channel(false);
    let (entered, mut reads) = mpsc::unbounded_channel();
    let resume = Arc::new(Semaphore::new(0));
    let (publications, publishers) = Publications::start(
        DocsProbe {
            store: fixture.store.clone(),
            entered,
            resume: resume.clone(),
        },
        bus.clone(),
        stopping.clone(),
    );
    let (wake, worker) = spawn_pump(
        fixture.store.clone(),
        publications.clone(),
        bus.clone(),
        ProgressRetirements::detached(),
        RecoveryBarrier::expired_only(),
        stopping,
        Arc::from("pump-fixture"),
        timer(NO_TIMER),
        FAULT_INTERVAL,
        None,
    );
    // Startup repairs the delivery whose producer cue was lost. The slow
    // observer read must never hold up the independent scheduler hint.
    assert!(
        matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Wake { product_id, session_id, agent_id })
            if product_id == PRODUCT.product_id && session_id == fixture.session && agent_id == child)
    );
    assert_eq!(fixture.outbox_count(&delivery_id), 0);
    let (watched, from, committed_rev) = timeout(TIMEOUT, reads.recv()).await.unwrap().unwrap();
    assert_eq!((watched, from, committed_rev), (child.clone(), 1, 2));
    let lease = fixture
        .store
        .acquire_lease(&fixture.session, &child, "child-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let read = fixture
        .store
        .open_run(&fixture.session, &child, "child-run", &lease)
        .await
        .unwrap()
        .unwrap();
    resume.add_permits(1);
    let ObservationRead::Event {
        event: ObservationRecord::DocsBatch(batch),
        ..
    } = timeout(TIMEOUT, observer.reader.next(&observer.start))
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected a typed committed DocsBatch for the subscribed child")
    };
    assert_eq!(batch.coverage().from_rev, from);
    let observed_rev = i64::try_from(read.snapshot.version.revision).unwrap();
    assert_eq!(batch.coverage().to_rev, observed_rev);
    let DocsDelivery::Send(frame) = batch
        .delivery_after(batch.scope(), from, observed_rev)
        .unwrap()
    else {
        panic!("the committed read must be covered")
    };
    let frame = frame.to_json();
    assert_eq!(frame["inbox"]["items"], json!([]));
    let input = frame["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["kind"] == "input.received")
        .unwrap();
    assert_eq!(input["payload"]["origin"], json!({"agent_id":MAIN}));
    assert_eq!(input["payload"]["request_id"], delivery_id);

    // The fixture patrol tick is an hour away. This later commit has to go
    // through the explicit, coalescing wake handle.
    let (unwatched, _) = fixture.dispatch("unwatched").await;
    wake.trigger();
    wake.trigger();
    assert!(
        matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Wake { agent_id, .. }) if agent_id == unwatched)
    );
    // A watch on a different scope does not count. A refresh in the same
    // publication queue confirms that all earlier inbox cues were handled.
    publications.observe(fixture.target(MAIN), ObservationEvent::Refresh);
    let _ = timeout(TIMEOUT, sentinel.reader.next(&sentinel.start))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        reads.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    stop.send_replace(true);
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario subagent-run-result-boundaries@6fb2092b229162c6
#[tokio::test]
async fn a_stop_announces_the_exact_run_and_scans_the_result_past_the_watermark() {
    let mut fixture = Fixture::new().await;
    let (child, first) = fixture.dispatch("stop").await;
    let claim = fixture.store.claim_delivery(&first).await.unwrap().unwrap();
    fixture
        .store
        .apply_delivery(&claim, "initial-pump")
        .await
        .unwrap();
    let lease = fixture
        .store
        .acquire_lease(&fixture.session, &child, "child-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    fixture
        .store
        .open_run(&fixture.session, &child, "stop-run", &lease)
        .await
        .unwrap()
        .unwrap();
    let bus = Arc::new(LocalObservation::new());
    let mut hints = bus.subscribe_hints().await.unwrap();
    let mut watcher = bus.subscribe(fixture.target(MAIN)).await.unwrap();
    // The child's live pipe carries an executing tool card. The stop must
    // retire it on the fast retirement path, not leave it "executing" until
    // the periodic sweep (the stopped banner and the card must agree).
    let child_target = fixture.target(&child);
    let mut child_watcher = bus.subscribe(child_target).await.unwrap();
    let challenge = bus.prepare_live(child_target).await.unwrap();
    let binding = bus
        .activate_live(child_target, &challenge, &lease.observation_owner())
        .await
        .unwrap();
    let tool_key = "live:tool_call:stop-tool";
    bus.publish_observation(
        child_target,
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "stop-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: tool_key.into(),
                    run_id: "stop-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ToolCall {
                        call_id: "stop-tool".into(),
                        name: "Bash".into(),
                        index: 0,
                        arguments: "{}".into(),
                        title: None,
                    },
                },
            }),
        }),
    )
    .await
    .unwrap();
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) =
        Publications::start(fixture.store.clone(), bus.clone(), stopping.clone());
    let (retirements, retirement_worker) = crate::maintenance::start_progress_retirement(
        fixture.store.clone(),
        bus.clone(),
        stopping.clone(),
    );
    let id = fixture
        .store
        .enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT,
            session_id: &fixture.session,
            child_agent_id: &child,
        })
        .await
        .unwrap()
        .unwrap();
    let (_, worker) = spawn_pump(
        fixture.store.clone(),
        publications,
        bus.clone(),
        retirements,
        RecoveryBarrier::expired_only(),
        stopping.clone(),
        Arc::from("stop-pump"),
        timer(NO_TIMER),
        FAULT_INTERVAL,
        None,
    );
    assert!(
        matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Stopped { product_id, agent_id, run_id: Some(run), delivery_id: Some(delivery), .. })
            if product_id == PRODUCT.product_id && agent_id == child && run == "stop-run" && delivery == id)
    );
    assert!(
        matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Stopped { product_id, agent_id, run_id: Some(run), delivery_id: None, .. })
            if product_id == PRODUCT.product_id && agent_id == child && run == "stop-run")
    );
    // The main agent's pipe now also carries the directory update of the stopped
    // subagent (SV-10: a stop changes the child's state, and the committer appends
    // it to the parent's pipe). That record can arrive ahead of the hand-back, so
    // read on until the batch that carries the hand-back instead of taking the
    // first. Each read continues from the cursor it returned.
    let mut position = watcher.start.clone();
    let deadline = Instant::now() + TIMEOUT;
    let hand_back = loop {
        assert!(
            Instant::now() < deadline,
            "the stop's hand-back did not reach the main agent's pipe in time"
        );
        let ObservationRead::Event {
            cursor,
            event: ObservationRecord::DocsBatch(batch),
        } = timeout_at(deadline, watcher.reader.next(&position))
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("the stop's hand-back should produce a committed inbox document")
        };
        position = cursor;
        let coverage = batch.coverage();
        if let DocsDelivery::Send(frame) = batch
            .delivery_after(batch.scope(), coverage.from_rev, coverage.to_rev)
            .unwrap()
            && frame.to_json()["inbox"]["items"][0]["kind"] == "subagent_result"
        {
            break frame.to_json();
        }
    };
    let items = hand_back["inbox"]["items"].clone();
    let [result] = items.as_array().unwrap().as_slice() else {
        panic!("expected a single interrupted child result");
    };
    assert_eq!(result["kind"], "subagent_result");
    assert_eq!(result["origin"]["agent_id"], child);
    assert_eq!(result["content"], "");
    let ending: i64 = fixture
        .sql
        .query_row(
            "SELECT seq FROM journal WHERE product_id = ?1 AND session_id = ?2
         AND agent_id = ?3 AND run_id = 'stop-run' AND type = 'run.ended'",
            params![PRODUCT.product_id, fixture.session, child],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        result["request_id"],
        delivery_id_for(
            &fixture.session,
            &child,
            u64::try_from(ending).unwrap(),
            DeliveryKind::ReturnResult,
        )
    );
    let pending: i64 = fixture
        .sql
        .query_row("SELECT count(*) FROM delivery_outbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!(pending, 0);
    // The executing tool card is retired through the same fast path a normal
    // commit uses: the child's pipe carries the removal without waiting for
    // the periodic live sweep.
    let mut child_position = child_watcher.start.clone();
    timeout(TIMEOUT, async {
        loop {
            let read = child_watcher.reader.next(&child_position).await.unwrap();
            let ObservationRead::Event { cursor, event } = read else {
                match read {
                    ObservationRead::Idle | ObservationRead::CheckStore => continue,
                    _ => panic!("the child's live pipe closed before the tool card was retired"),
                }
            };
            child_position = cursor;
            if let ObservationRecord::Live(event) = event
                && let crate::message_bus::live::LiveOperation::Remove { keys } = &event.operation
                && keys.iter().any(|key| key == tool_key)
            {
                return;
            }
        }
    })
    .await
    .expect("the stop retires the child's live tool card promptly");
    stop.send_replace(true);
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    timeout(TIMEOUT, retirement_worker).await.unwrap();
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
}

#[tokio::test]
async fn the_delivery_pump_writes_the_buffered_answer_when_live_is_empty() {
    let mut fixture = Fixture::new().await;
    let (child, created) = fixture
        .dispatch_with("buffer", runnable_child_config())
        .await;
    let claim = fixture
        .store
        .claim_delivery(&created)
        .await
        .unwrap()
        .unwrap();
    fixture.store.apply_delivery(&claim, "setup").await.unwrap();
    let entered = Arc::new(Notify::new());
    let model = BufferedAnswer {
        calls: AtomicUsize::new(0),
    };
    let tool = ParkedTool {
        entered: Arc::clone(&entered),
    };
    let mut driver = pin!(advance(
        &fixture.store,
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: &child,
            proposed_run_id: "buffer-run",
            holder: "child-worker",
        },
        &model,
        &tool,
        pending(),
    ));
    until_model_gate(&entered, driver.as_mut()).await;
    let before: i64 = fixture
        .sql
        .query_row(
            "SELECT count(*) FROM journal WHERE agent_id = ?1 AND type = 'model.call'",
            [&child],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        before, 0,
        "the answer is still only in the ride-along buffer"
    );
    let bus = Arc::new(LocalObservation::new());
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) =
        Publications::start(fixture.store.clone(), bus.clone(), stopping.clone());
    let (retirements, retirement_worker) = crate::maintenance::start_progress_retirement(
        fixture.store.clone(),
        bus.clone(),
        stopping.clone(),
    );
    fixture
        .store
        .enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT,
            session_id: &fixture.session,
            child_agent_id: &child,
        })
        .await
        .unwrap()
        .unwrap();
    let (_, worker) = spawn_pump(
        fixture.store.clone(),
        publications,
        bus,
        retirements,
        RecoveryBarrier::expired_only(),
        stopping,
        Arc::from("buffer-stop"),
        timer(NO_TIMER),
        FAULT_INTERVAL,
        None,
    );
    let deadline = Instant::now() + TIMEOUT;
    loop {
        assert!(
            Instant::now() < deadline,
            "the committed stop hint did not arrive"
        );
        let hint = timeout_at(deadline, hints.next()).await.unwrap().unwrap();
        if matches!(hint, Some(Hint::Stopped { delivery_id: None, agent_id, run_id: Some(run), .. }) if agent_id == child && run == "buffer-run")
        {
            break;
        }
    }
    let (content, outcome): (String, String) = fixture
        .sql
        .query_row(
            "SELECT json_extract(content, '$.message.content'), json_extract(content, '$.outcome')
         FROM journal WHERE agent_id = ?1 AND type = 'model.call'",
            [&child],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(content, "缓冲正文");
    assert_eq!(outcome, "interrupted");
    let calls: i64 = fixture
        .sql
        .query_row(
            "SELECT count(*) FROM journal WHERE agent_id = ?1 AND type = 'model.call'",
            [&child],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(calls, 1);
    stop.send_replace(true);
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    timeout(TIMEOUT, retirement_worker).await.unwrap();
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
    drop(driver);
}

fn runnable_child_config() -> serde_json::Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

struct BufferedAnswer {
    calls: AtomicUsize,
}

impl RunModel for BufferedAnswer {
    type Forwarding = ();
    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut reply = AssistantMessage::default();
            reply.content = "缓冲正文".into();
            reply.reasoning = "还在缓冲".into();
            reply.finished_reason = "tool_calls".into();
            reply.tool_calls.push(ToolCall {
                custom: false,
                id: "read-1".into(),
                name: "Read".into(),
                side_effect: true,
                inbox_wait_only: false,
                arguments: Default::default(),
                title: None,
                argument_error: String::new(),
            });
            ModelExchange {
                outcome: Ok(reply),
                retries: Vec::new(),
                forwarding: None,
                timing: None,
                transport: None,
            }
        })
    }
}

struct ParkedTool {
    entered: Arc<Notify>,
}

impl RunTools for ParkedTool {
    fn pre_tool<'a>(&'a self, _: PreToolRequest<'a>) -> PreToolFuture<'a> {
        Box::pin(async move {
            self.entered.notify_one();
            pending::<()>().await;
            Ok(None)
        })
    }
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async {
            Ok(ToolAuthorization::Allow {
                basis: Default::default(),
            })
        })
    }
    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            ToolCompletion::Result(ToolMessage::new(call, "file", ToolStatus::Completed))
        })
    }
}

async fn until_model_gate(
    gate: &Notify,
    mut driver: Pin<
        &mut impl std::future::Future<
            Output = Result<anywhere_engine_runtime::execution::AdvanceOutcome, PortError>,
        >,
    >,
) {
    let mut arrived = pin!(gate.notified());
    std::future::poll_fn(|cx| {
        if arrived.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        match driver.as_mut().poll(cx) {
            Poll::Ready(result) => panic!("advance ended before the gate: {result:?}"),
            Poll::Pending => Poll::Pending,
        }
    })
    .await;
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @scenario delivery-backoff@c201ee2f3cf29f49
#[tokio::test]
async fn fixed_watermark_does_not_skip_a_retry_or_reorder_a_contended_group() {
    let fixture = Fixture::new().await;
    fixture.seed_result("first", "child-a");
    fixture.seed_result("second", "child-a");
    fixture.seed_result("broken", "child-b");
    for number in 0..PAGE_SIZE {
        fixture.seed_result(&format!("unrelated-{number}"), "child-c");
    }
    let second_connection = open(&fixture.directory.path().join("fixture.sqlite")).await;
    let (one, two) = tokio::join!(
        fixture.store.claim_delivery("first"),
        second_connection.claim_delivery("first")
    );
    assert_ne!(one.unwrap().is_some(), two.unwrap().is_some());
    fixture.sql.execute_batch(
        "CREATE TRIGGER reject_delete BEFORE DELETE ON delivery_outbox WHEN OLD.delivery_id = 'broken'
         BEGIN SELECT RAISE(ABORT, 'synthetic effect failure'); END;",
    ).unwrap();
    let bus = Arc::new(LocalObservation::new());
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) =
        Publications::start(fixture.store.clone(), bus.clone(), stopping.clone());
    let cue = DeliveryWake(Arc::new(Notify::new()));
    let retirements = ProgressRetirements::detached();
    let run_page = async |scan: &mut Option<Scan>| {
        for work in read_page(&fixture.store, scan, PAGE_SIZE, &stopping)
            .await
            .unwrap()
        {
            deliver(
                &fixture.store,
                &publications,
                bus.as_ref(),
                &retirements,
                &cue,
                &stopping,
                "fixture",
                None,
                work,
            )
            .await;
        }
        scan.is_some()
    };
    let mut scan = None;
    assert!(run_page(&mut scan).await);
    let after_first = scan.as_ref().unwrap();
    let captured = after_first.until;
    assert!(after_first.after.is_some());
    assert_eq!(fixture.reasons("broken"), (1, "DELIVERY_FAILED".into()));
    let deferred: bool = fixture.sql.query_row(
        "SELECT next_attempt_at >= recorded_at + 1.0 FROM delivery_outbox WHERE delivery_id = 'broken'",
        [],
        |row| row.get(0),
    ).unwrap();
    assert!(deferred);
    assert_eq!(
        fixture.reasons("second"),
        (1, "WAITING_FOR_PREDECESSOR".into())
    );
    assert_eq!(fixture.outbox_count("unrelated-0"), 0);
    fixture.seed_result("inserted-later", "child-d");
    assert!(
        fixture
            .store
            .delivery_scan_boundary()
            .await
            .unwrap()
            .recorded_through
            > captured.recorded_through
    );
    assert!(!run_page(&mut scan).await);
    assert_eq!(
        fixture.outbox_count(&format!("unrelated-{}", PAGE_SIZE - 1)),
        0
    );
    assert_eq!(fixture.outbox_count("inserted-later"), 1);

    fixture
        .sql
        .execute_batch(
            "DROP TRIGGER reject_delete;
         UPDATE delivery_outbox SET claim_until = 0 WHERE delivery_id = 'first';
         UPDATE delivery_outbox SET next_attempt_at = recorded_at WHERE delivery_id = 'broken';",
        )
        .unwrap();
    assert!(!run_page(&mut scan).await);
    let order = fixture
        .sql
        .prepare(
            "SELECT source_key FROM inbox WHERE source_key IN ('first','second') ORDER BY arrival",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(order, ["first", "second"]);
    assert_eq!(fixture.outbox_count("broken"), 0);
    assert_eq!(fixture.outbox_count("inserted-later"), 0);
    stop.send_replace(true);
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
}

/// The route of a scripted claim. These fixtures name every row by its
/// sequence, so the route is that sequence under the script's one product;
/// the scripted `apply` reads only the delivery id.
fn claim_route(seq: i64) -> anywhere_engine_store::store::DeliveryRoute {
    anywhere_engine_store::store::DeliveryRoute {
        product_id: "script".into(),
        session_id: format!("session-{seq}"),
        recorded_seq: seq,
    }
}

// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @proves O-05
#[tokio::test(start_paused = true)]
async fn later_pages_and_a_new_watermark_advance_while_a_group_is_busy() {
    use anywhere_engine_store::store::{
        ApprovalAnswer, ApprovalConfig, ApprovalConfigScope, BlockPatrolCursor, BlockPatrolKind,
        BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, SuspendOutcome, WaitAnswer,
        DeliveryCandidate, DeliveryClaim, DeliveryFault, StopPartialOutput,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    // One full commit group may be stalled. Independent work beyond that
    // group must still advance, including the next scan watermark.
    const BLOCKED: std::ops::RangeInclusive<usize> = 3..=9;

    struct Script {
        watermarks: AtomicUsize,
        first_page: Arc<Notify>,
        resume: Arc<Notify>,
        applied: mpsc::UnboundedSender<(i64, Instant)>,
        release_first: Arc<Notify>,
        first_finished: AtomicUsize,
        blocked: Arc<tokio::sync::Semaphore>,
        applying_at_shutdown: Arc<Notify>,
        finish_at_shutdown: Arc<Notify>,
    }

    // This scan fixture never admits a message, so no observation can start.
    impl BlockingStore for Script {
        async fn resolve_inbox_wait(&self, _: &str, _: &str, _: &str) -> Result<Option<BlockPatrolChange>, StoreError> {
            unreachable!("an unclaimed delivery must not resolve an inbox wait")
        }
        async fn approval_config(&self, _: ApprovalConfigScope<'_>) -> Result<ApprovalConfig, StoreError> {
            unreachable!()
        }
        async fn approve(&self, _: BlockTarget<'_>, _: ApprovalAnswer) -> Result<BlockResolution, StoreError> {
            unreachable!()
        }
        async fn resolve(&self, _: BlockTarget<'_>, _: WaitAnswer) -> Result<BlockResolution, StoreError> {
            unreachable!()
        }
        async fn block_clock(&self) -> Result<f64, StoreError> {
            unreachable!()
        }
        async fn suspend_run_guarded(&self, _: BlockRun<'_>, _: RunWriteGuard) -> Result<SuspendOutcome, StoreError> {
            unreachable!()
        }
        async fn patrol_blocks(
            &self, _: BlockPatrolKind, _: usize, _: Option<&BlockPatrolCursor>,
        ) -> Result<BlockPatrolPage, StoreError> {
            unreachable!()
        }
    }

    impl CrossAgentDeliveryStore for Script {
        const PARALLEL_SESSIONS: bool = true;

        async fn enqueue_subagent_stop(
            &self,
            _: QueueSubagentStop<'_>,
        ) -> Result<Option<String>, StoreError> {
            unreachable!()
        }
        async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
            let number = self.watermarks.fetch_add(1, Ordering::Relaxed);
            let extra = match number {
                0 => 2,
                1 => 3,
                2 => 5,
                _ => panic!("unexpected scan"),
            };
            Ok(DeliveryScanBoundary::single(1.0, PAGE_SIZE as i64 + extra))
        }
        async fn due_deliveries(
            &self,
            boundary: DeliveryScanBoundary,
            after: Option<DeliveryCursor>,
            limit: usize,
        ) -> Result<Vec<DeliveryCandidate>, StoreError> {
            let full = PAGE_SIZE as i64;
            let candidate = |seq| DeliveryCandidate {
                session_id: match seq {
                    seq if BLOCKED.contains(&(seq as usize)) => format!("locked-{seq}"),
                    1 | 2 => "a".into(),
                    seq if seq <= full => "b".into(),
                    seq if seq == full + 1 => "a".into(),
                    _ => "c".into(),
                },
                delivery_id: format!("work-{seq}"),
                cursor: DeliveryCursor {
                    next_attempt_at: 1.0,
                    recorded_seq: seq,
                },
            };
            match (boundary.recorded_through, after) {
                (rows, None) if rows == full + 2 => {
                    assert_eq!(limit, PAGE_SIZE);
                    self.first_page.notify_one();
                    self.resume.notified().await;
                    Ok((1..=full).map(candidate).collect())
                }
                (rows, Some(last)) if rows == full + 2 && last.recorded_seq == full => {
                    // The continuation page is bounded by one page, never wider.
                    assert!((1..=PAGE_SIZE).contains(&limit));
                    Ok(vec![candidate(full + 1), candidate(full + 2)])
                }
                (rows, None) if rows == full + 3 => Ok(vec![candidate(rows)]),
                (rows, None) if rows == full + 5 => Ok(vec![candidate(rows - 1), candidate(rows)]),
                _ => panic!("expected a complete scan under the old watermark before catching up"),
            }
        }
        async fn claim_delivery(&self, id: &str) -> Result<Option<DeliveryClaim>, StoreError> {
            let seq: usize = id.strip_prefix("work-").unwrap().parse().unwrap();
            if BLOCKED.contains(&seq) {
                self.blocked.acquire().await.unwrap().forget();
            }
            if seq == 2 || seq == PAGE_SIZE + 1 {
                assert_eq!(self.first_finished.load(Ordering::SeqCst), 1);
            }
            Ok((seq <= 2 || seq > PAGE_SIZE).then(|| DeliveryClaim {
                delivery_id: id.to_owned(),
                token: "test-claim".into(),
                route: claim_route(seq as i64),
                stop_scope: None,
            }))
        }
        async fn apply_delivery_with_partial(
            &self,
            claim: &DeliveryClaim,
            _: &str,
            _: Option<&StopPartialOutput>,
        ) -> Result<DeliveryEffect, StoreError> {
            let seq = claim
                .delivery_id
                .strip_prefix("work-")
                .unwrap()
                .parse()
                .unwrap();
            if seq == 1_i64 {
                self.release_first.notified().await;
                self.first_finished.store(1, Ordering::SeqCst);
            }
            if seq == PAGE_SIZE as i64 + 4 {
                self.applying_at_shutdown.notify_one();
                self.finish_at_shutdown.notified().await;
            }
            self.applied.send((seq, Instant::now())).unwrap();
            Ok(DeliveryEffect::NotClaimed)
        }
        async fn retry_delivery(&self, _: &DeliveryClaim) -> Result<bool, StoreError> {
            unreachable!()
        }
        async fn delivery_faults(&self, _: usize) -> Result<Vec<DeliveryFault>, StoreError> {
            Ok(vec![])
        }
        async fn has_waitable_delivery(&self, _: &str, _: &str) -> Result<bool, StoreError> {
            unreachable!()
        }
    }

    struct NoDocs;

    impl CommittedDocsStore for NoDocs {
        async fn committed_docs(
            &self,
            _: &str,
            _: ObserveTarget<'_>,
            _: i64,
            _: i64,
        ) -> Result<DocsBatch, ObserveError> {
            unreachable!("this fixture has no observation subscribers")
        }
    }

    let bus = Arc::new(LocalObservation::new());
    let (stop, stopping) = watch::channel(false);
    let (publications, publisher) = Publications::start(NoDocs, bus.clone(), stopping.clone());
    let (applied, mut receipt) = mpsc::unbounded_channel();
    let first_page = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    let applying_at_shutdown = Arc::new(Notify::new());
    let finish_at_shutdown = Arc::new(Notify::new());
    let (wake, mut worker) = spawn_pump(
        Script {
            watermarks: AtomicUsize::new(0),
            first_page: first_page.clone(),
            resume: resume.clone(),
            applied,
            release_first: release_first.clone(),
            first_finished: AtomicUsize::new(0),
            blocked: blocked.clone(),
            applying_at_shutdown: applying_at_shutdown.clone(),
            finish_at_shutdown: finish_at_shutdown.clone(),
        },
        publications,
        bus,
        ProgressRetirements::detached(),
        RecoveryBarrier::expired_only(),
        stopping,
        Arc::from("page-fixture"),
        timer(NO_TIMER),
        FAULT_INTERVAL,
        None,
    );
    timeout(TIMEOUT, first_page.notified()).await.unwrap();
    let received_during_scan = Instant::now();
    wake.trigger();
    resume.notify_one();
    for expected in [PAGE_SIZE + 2, PAGE_SIZE + 3] {
        let received = timeout(TIMEOUT, receipt.recv())
            .await
            .expect("an independent delivery waited for the first session");
        assert_eq!(received, Some((expected as i64, received_during_scan)));
    }
    blocked.add_permits(BLOCKED.count());
    release_first.notify_one();
    for expected in [1, 2, PAGE_SIZE + 1] {
        let received = timeout(TIMEOUT, receipt.recv()).await.unwrap().unwrap();
        assert_eq!(received.0, expected as i64);
    }
    wake.trigger();
    timeout(TIMEOUT, applying_at_shutdown.notified())
        .await
        .unwrap();
    stop.send_replace(true);
    // With the clock paused, the in-flight apply must keep the pump alive.
    assert!(
        timeout(Duration::from_millis(1), &mut worker)
            .await
            .is_err()
    );
    finish_at_shutdown.notify_one();
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    assert_eq!(receipt.try_recv().unwrap().0, PAGE_SIZE as i64 + 4);
    assert_eq!(
        receipt.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
    publisher.join().await.unwrap();
}

// @scenario drive-register-before-start@87a44bf6d0a11348
#[tokio::test]
async fn stopping_leaves_accepted_work_for_recovery() {
    let mut fixture = Fixture::new().await;
    let (_, id) = fixture.dispatch("shutdown").await;
    let bus = Arc::new(LocalObservation::new());
    let (_stop, stopping) = watch::channel(true);
    let (publications, publishers) =
        Publications::start(fixture.store.clone(), bus.clone(), stopping.clone());
    let (wake, worker) = start_delivery_pump(
        fixture.store.clone(),
        publications,
        bus,
        ProgressRetirements::detached(),
        RecoveryBarrier::expired_only(),
        stopping,
        Arc::from("draining-pump"),
        PumpPeriods::DEFAULT,
        None,
    );
    wake.trigger();
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
    assert_eq!(fixture.outbox_count(&id), 1);
    assert!(fixture.store.claim_delivery(&id).await.unwrap().is_some());
}

// @scenario delivery-crash-points@c65cf428a73925a5
#[tokio::test]
async fn periodic_repair_revisits_a_rolled_back_delivery_without_another_commit_signal() {
    let mut fixture = Fixture::new().await;
    let (child, id) = fixture.dispatch("repair").await;
    fixture
        .sql
        .execute_batch(
            "CREATE TRIGGER reject_delete BEFORE DELETE ON delivery_outbox
         BEGIN SELECT RAISE(ABORT, 'synthetic effect failure'); END;",
        )
        .unwrap();
    let bus = Arc::new(LocalObservation::new());
    let mut hints = bus.subscribe_hints().await.unwrap();
    let (stop, stopping) = watch::channel(false);
    let (publications, publishers) =
        Publications::start(fixture.store.clone(), bus.clone(), stopping.clone());
    let (_, worker) = start_delivery_pump(
        fixture.store.clone(),
        publications,
        bus,
        ProgressRetirements::detached(),
        RecoveryBarrier::expired_only(),
        stopping,
        Arc::from("recovery-fixture"),
        PumpPeriods::DEFAULT,
        None,
    );
    timeout(TIMEOUT, async {
        loop {
            let attempts: i64 = fixture
                .sql
                .query_row(
                    "SELECT attempts FROM delivery_outbox WHERE delivery_id = ?1",
                    [&id],
                    |row| row.get(0),
                )
                .unwrap();
            if attempts > 0 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending: i64 = fixture
        .sql
        .query_row(
            "SELECT count(*) FROM inbox WHERE agent_id = ?1",
            [&child],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, 0);
    fixture
        .sql
        .execute_batch(
            "DROP TRIGGER reject_delete;
         UPDATE delivery_outbox SET next_attempt_at = recorded_at;",
        )
        .unwrap();
    assert!(
        matches!(timeout(TIMEOUT, hints.next()).await.unwrap().unwrap(),
        Some(Hint::Wake { agent_id, .. }) if agent_id == child)
    );
    assert_eq!(fixture.outbox_count(&id), 0);
    stop.send_replace(true);
    timeout(TIMEOUT, worker).await.unwrap().unwrap();
    timeout(TIMEOUT, publishers.join()).await.unwrap().unwrap();
}

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;

// A counting Store port: every reserved row parks inside apply until the test
// lets it go, and the port reports each scan page and each row it starts.
mod gated {
    use super::*;
    use anywhere_engine_store::store::{
        ApprovalAnswer, ApprovalConfig, ApprovalConfigScope, BlockPatrolChange, BlockPatrolKind,
        BlockPatrolCursor, BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, SuspendOutcome,
        WaitAnswer, DeliveryCandidate, DeliveryClaim, DeliveryFault, StopPartialOutput,
    };

    #[derive(Debug, PartialEq)]
    pub(super) enum Event {
        Page(Option<i64>, usize),
        Applied(i64),
        Finished(i64),
    }

    pub(super) type SessionOf = Arc<dyn Fn(i64) -> String + Send + Sync>;

    // Every row stays inside apply until the test releases it, so a test
    // decides exactly which rows are in flight and observes the pump's own
    // scheduling. Every page comes back already reserved, as the SQL providers do.
    pub(super) struct GatedStore {
        events: mpsc::UnboundedSender<Event>,
        gates: Vec<Arc<Semaphore>>,
        session_of: SessionOf,
    }

    impl BlockingStore for GatedStore {
        async fn resolve_inbox_wait(&self, _: &str, _: &str, _: &str) -> Result<Option<BlockPatrolChange>, StoreError> { unreachable!() }
        async fn approval_config(&self, _: ApprovalConfigScope<'_>) -> Result<ApprovalConfig, StoreError> { unreachable!() }
        async fn approve(&self, _: BlockTarget<'_>, _: ApprovalAnswer) -> Result<BlockResolution, StoreError> { unreachable!() }
        async fn resolve(&self, _: BlockTarget<'_>, _: WaitAnswer) -> Result<BlockResolution, StoreError> { unreachable!() }
        async fn block_clock(&self) -> Result<f64, StoreError> { unreachable!() }
        async fn suspend_run_guarded(&self, _: BlockRun<'_>, _: RunWriteGuard) -> Result<SuspendOutcome, StoreError> { unreachable!() }
        async fn patrol_blocks(&self, _: BlockPatrolKind, _: usize, _: Option<&BlockPatrolCursor>) -> Result<BlockPatrolPage, StoreError> { unreachable!() }
    }

    impl CrossAgentDeliveryStore for GatedStore {
        const PARALLEL_SESSIONS: bool = true;
        async fn enqueue_subagent_stop(&self, _: QueueSubagentStop<'_>) -> Result<Option<String>, StoreError> { unreachable!() }
        async fn delivery_scan_boundary(&self) -> Result<DeliveryScanBoundary, StoreError> {
            Ok(DeliveryScanBoundary::single(1.0, i64::MAX))
        }
        async fn due_deliveries(&self, _: DeliveryScanBoundary, _: Option<DeliveryCursor>, _: usize) -> Result<Vec<DeliveryCandidate>, StoreError> {
            unreachable!("the provider reserves in the page query")
        }
        async fn delivery_page(&self, _: DeliveryScanBoundary, after: Option<DeliveryCursor>, limit: usize) -> Result<Vec<(DeliveryCandidate, Option<DeliveryClaim>)>, StoreError> {
            self.events.send(Event::Page(after.map(|c| c.recorded_seq), limit)).unwrap();
            let start = after.map_or(1, |c| c.recorded_seq + 1);
            Ok((start..start + limit as i64).map(|seq| {
                let candidate = DeliveryCandidate {
                    session_id: (self.session_of)(seq),
                    delivery_id: format!("d-{seq}"),
                    cursor: DeliveryCursor { next_attempt_at: 1.0, recorded_seq: seq },
                };
                let route = claim_route(seq);
                (candidate, Some(DeliveryClaim {
                    delivery_id: format!("d-{seq}"), token: "t".into(), route, stop_scope: None,
                }))
            }).collect())
        }
        async fn claim_delivery(&self, _: &str) -> Result<Option<DeliveryClaim>, StoreError> { unreachable!() }
        async fn apply_delivery_with_partial(&self, claim: &DeliveryClaim, _: &str, _: Option<&StopPartialOutput>) -> Result<DeliveryEffect, StoreError> {
            let seq: i64 = claim.delivery_id[2..].parse().unwrap();
            self.events.send(Event::Applied(seq)).unwrap();
            let _permit = self.gates[usize::try_from(seq).unwrap() - 1].acquire().await.unwrap();
            self.events.send(Event::Finished(seq)).unwrap();
            Ok(DeliveryEffect::NotClaimed)
        }
        async fn retry_delivery(&self, _: &DeliveryClaim) -> Result<bool, StoreError> { unreachable!() }
        async fn delivery_faults(&self, _: usize) -> Result<Vec<DeliveryFault>, StoreError> { Ok(vec![]) }
        async fn has_waitable_delivery(&self, _: &str, _: &str) -> Result<bool, StoreError> { unreachable!() }
    }

    struct NoDocs;
    impl CommittedDocsStore for NoDocs {
        async fn committed_docs(&self, _: &str, _: ObserveTarget<'_>, _: i64, _: i64) -> Result<DocsBatch, ObserveError> {
            unreachable!("this fixture has no observation subscribers")
        }
    }

    pub(super) struct Pump {
        pub(super) receipt: mpsc::UnboundedReceiver<Event>,
        gates: Vec<Arc<Semaphore>>,
        worker: JoinHandle<()>,
        stop: watch::Sender<bool>,
        publisher: crate::bus_publication::PublicationWorkers,
    }

    impl Pump {
        pub(super) async fn next(&mut self) -> Event {
            timeout(TIMEOUT, self.receipt.recv()).await.unwrap().expect("the pump stays alive")
        }

        /// Let one row leave apply.
        pub(super) fn release(&self, seq: i64) -> impl Future<Output = ()> + Send + '_ {
            self.gates[usize::try_from(seq).unwrap() - 1].add_permits(1);
            std::future::ready(())
        }

        /// The pump drains only what it already polled. Release every row so the
        /// join can return; queued rows start nothing after shutdown.
        pub(super) async fn finish(mut self) {
            self.stop.send_replace(true);
            for gate in &self.gates {
                gate.add_permits(1);
            }
            timeout(TIMEOUT, self.worker).await.unwrap().unwrap();
            timeout(TIMEOUT, self.publisher.join()).await.unwrap().unwrap();
        }
    }

    /// `session_of` names a row's session relative to the pump. The admission
    /// gate is process-wide, so each pump gets its own prefix: tests run in
    /// parallel and a parked row must never block another test's session name.
    pub(super) async fn spawn_gated(rows: usize, session_of: impl Fn(i64) -> bool + Send + Sync + 'static) -> Pump {
        spawn_gated_inner(rows, session_of, None).await
    }

    /// The same pump with a trace, so a test can read the pump's own gauges.
    pub(super) async fn spawn_gated_inner(
        rows: usize,
        session_of: impl Fn(i64) -> bool + Send + Sync + 'static,
        trace: Option<Arc<Trace>>,
    ) -> Pump {
        static PUMPS: AtomicUsize = AtomicUsize::new(0);
        let pump = PUMPS.fetch_add(1, Ordering::SeqCst);
        let session_of: SessionOf = Arc::new(move |seq| {
            if session_of(seq) { "shared".to_owned() } else { format!("p{pump}-s-{seq}") }
        });
        let bus = Arc::new(LocalObservation::new());
        let (stop, stopping) = watch::channel(false);
        let (publications, publisher) = Publications::start(NoDocs, bus.clone(), stopping.clone());
        let (events, receipt) = mpsc::unbounded_channel();
        let gates: Vec<Arc<Semaphore>> = (0..rows).map(|_| Arc::new(Semaphore::new(0))).collect();
        let (_wake, worker) = spawn_pump(
            GatedStore { events, gates: gates.clone(), session_of },
            publications, bus, ProgressRetirements::detached(), RecoveryBarrier::expired_only(), stopping,
            Arc::from("gated-fixture"), timer(NO_TIMER), FAULT_INTERVAL, trace,
        );
        Pump { receipt, gates, worker, stop, publisher }
    }
}
use gated::Event;

/// Rows one pump drives at once for a provider with parallel sessions.
fn slots() -> usize {
    <gated::GatedStore as CrossAgentDeliveryStore>::DELIVERY_PARALLELISM.min(PAGE_SIZE)
}

// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @proves O-05
#[tokio::test]
async fn the_next_reservation_page_does_not_wait_for_the_current_page_to_drain() {
    use gated::spawn_gated;
    let rows = PAGE_SIZE * 2;
    let mut pump = spawn_gated(rows, |_| false).await;
    // Rows the pump drives at once for a provider with parallel sessions.
    let slots = slots();
    let mut pages = Vec::new();
    let mut applied = Vec::new();
    // Nothing is released. Read until every concurrency slot holds a row of the
    // first page; the rest of that page waits in the pump's queue.
    while applied.len() < slots {
        match pump.next().await {
            event @ Event::Page(..) => pages.push(event),
            event @ Event::Applied(_) => applied.push(event),
            // Nothing is released, so a finished row would be a leaked gate.
            other => panic!("unexpected while the first page is parked: {other:?}"),
        }
    }
    assert_eq!(pages.first(), Some(&Event::Page(None, PAGE_SIZE)), "the first reservation is one full page");
    assert_eq!(applied, (1..=slots as i64).map(Event::Applied).collect::<Vec<_>>());
    // Every slot is busy and nothing can finish. The next page must still be
    // reserved now, so a freed slot never waits for a scan round trip.
    let next = pump.next().await;
    assert_eq!(
        next,
        // One page stays one page: the wider budget moves the scan earlier, it
        // does not widen the locked reservation window.
        Event::Page(Some(PAGE_SIZE as i64), PAGE_SIZE),
        "the next page continues the cursor chain while the current page is parked"
    );
    assert_eq!(
        slots + (PAGE_SIZE - slots) + PAGE_SIZE,
        RESERVATION_BUDGET,
        "the parked page, its waiting rows and the refill page fit the budget"
    );
    pump.finish().await;
}

// W13: the pump reports its own two gauges after each loop. With every lane
// parked inside apply and a full page reserved, the high-water marks are the
// lane count and the rows still waiting behind it. A probe read reports them
// once and starts the next wave from zero. This is the evidence that the gauge
// is wired to the pump's real scheduling, not just that the counter type works.
#[cfg(feature = "database-contract-tests")]
#[tokio::test]
async fn the_pump_reports_its_busy_lanes_and_waiting_rows_as_high_water_marks() {
    use gated::spawn_gated_inner;
    let trace = crate::bench_trace::Trace::for_test("gated-fixture");
    let rows = PAGE_SIZE * 2;
    let mut pump = spawn_gated_inner(rows, |_| false, Some(trace.clone())).await;
    let slots = slots();
    assert!(slots < PAGE_SIZE, "the scenario needs rows left waiting behind the busy lanes");
    // Nothing is released, so after `slots` rows have started every lane is
    // parked inside apply and the rest of the first page is waiting.
    let mut started = 0;
    while started < slots {
        if let Event::Applied(_) = pump.next().await {
            started += 1;
        }
    }
    // The gauge is sampled once per pump loop; let the loop turn once more so
    // the sample after the last start is taken before this test reads it.
    tokio::task::yield_now().await;
    let depths = trace.queue_depths();
    assert_eq!(depths.pump_active, slots, "every lane holds a parked row: {depths:?}");
    // The pump refills while the first page is parked, so the waiting rows are
    // the rest of that page plus the whole refill page: together the budget.
    assert_eq!(depths.pump_pending, RESERVATION_BUDGET - slots, "rows wait behind the lanes up to the budget: {depths:?}");
    assert_eq!(depths.pump_active + depths.pump_pending, RESERVATION_BUDGET, "in flight plus waiting is the reservation budget");
    // The dispatcher's three gauges are not this pump's business: a pump sample
    // never raises one.
    assert_eq!((depths.pending_wakes, depths.active, depths.deferred_wakes), (0, 0, 0));
    // Reading is what ends a wave.
    let again = trace.queue_depths();
    assert_eq!((again.pump_active, again.pump_pending), (0, 0), "a read starts the next wave from zero");
    pump.finish().await;
}

// W13: each page read is counted once with the rows it returned, and its
// duration is at least one nanosecond. The totals reset on read.
#[cfg(feature = "database-contract-tests")]
#[tokio::test]
async fn each_page_read_is_counted_with_its_rows_and_duration_and_resets_on_read() {
    use gated::spawn_gated_inner;
    let trace = crate::bench_trace::Trace::for_test("gated-fixture");
    let mut pump = spawn_gated_inner(PAGE_SIZE * 2, |_| false, Some(trace.clone())).await;
    // The first reservation is one full page; wait for the pump to report it.
    // The refill page follows without a release, so wait for that one too and
    // then read both: the pump reads while it applies, and both are counted.
    let mut full_pages = 0;
    while full_pages < 2 {
        if let Event::Page(_, PAGE_SIZE) = pump.next().await {
            full_pages += 1;
        }
    }
    let pages = trace.pump_page_totals();
    assert_eq!((pages.count, pages.rows, pages.max_rows), (2, 2 * PAGE_SIZE as u64, PAGE_SIZE as u64), "{pages:?}");
    assert!(pages.total_ns >= pages.max_ns, "the total is the sum of every page: {pages:?}");
    assert!(pages.total_ns >= 1 && pages.max_ns >= 1, "a read that hit the store took time: {pages:?}");
    assert_eq!(trace.pump_page_totals(), Default::default(), "a read starts the next wave from zero");
    pump.finish().await;
}

// W13: the pump times each delivery at three points: the session admission
// gate, the apply call, and the whole delivery. A sample is written only when
// its await completes, so while rows are parked inside apply nothing is
// counted yet; once they finish, exactly one sample per row exists at each
// point and the whole is at least the sum of its two parts.
#[cfg(feature = "database-contract-tests")]
#[tokio::test]
async fn each_finished_delivery_leaves_one_admission_one_apply_and_one_whole_sample() {
    use crate::bench_trace::WaitKind;
    let trace = crate::bench_trace::Trace::for_test("gated-fixture");
    let slots = slots();
    let mut pump = gated::spawn_gated_inner(PAGE_SIZE, |_| false, Some(trace.clone())).await;
    let mut started = Vec::new();
    while started.len() < slots {
        if let Event::Applied(seq) = pump.next().await {
            started.push(seq);
        }
    }
    // Parked: the apply awaits have not completed, so neither the apply nor the
    // whole delivery has a sample yet. The admission gate is per session and
    // these rows are all different sessions, so each one was admitted before
    // it parked: its samples exist already. A sample is written on completion.
    let parked = trace.wait_counters();
    assert_eq!(parked["deliver_apply"]["count"], serde_json::json!(0), "{parked:?}");
    assert_eq!(parked["deliver_whole"]["count"], serde_json::json!(0), "{parked:?}");
    assert_eq!(parked["deliver_admission"]["count"], serde_json::json!(slots), "{parked:?}");
    // Finish the first two rows only; the rest stay parked.
    for seq in &started[..2] {
        pump.release(*seq).await;
    }
    let mut finished = 0;
    while finished < 2 {
        if let Event::Finished(_) = pump.next().await {
            finished += 1;
        }
    }
    let counters = trace.wait_counters();
    for name in ["deliver_apply", "deliver_whole"] {
        assert_eq!(counters[name]["count"], serde_json::json!(2), "one sample per finished delivery: {name}: {counters:?}");
    }
    // Two lanes came free, so the pump started two waiting rows at once: the
    // admission gate has now been passed by the parked rows plus the refill.
    assert_eq!(counters["deliver_admission"]["count"], serde_json::json!(slots + 2), "{counters:?}");
    // `whole` wraps the apply: each whole delivery took at least its apply.
    let ns = |name: &str| counters[name]["total_ns"].as_u64().unwrap();
    assert!(ns("deliver_whole") >= ns("deliver_apply"), "{counters:?}");
    // The gated fixture applies without a wait to end, so the resolve
    // transaction never runs and that counter stays at zero.
    assert_eq!(counters["deliver_resolve"]["count"], serde_json::json!(0), "{counters:?}");
    pump.finish().await;
}

// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @proves O-05
#[tokio::test]
async fn rows_of_different_sessions_apply_together_without_waiting_for_each_other() {
    use gated::spawn_gated;
    let rows = PAGE_SIZE * 2;
    let mut pump = spawn_gated(rows, |_| false).await;
    let slots = slots();
    assert!(slots >= 2, "this scenario needs a pump that can drive several sessions");
    let mut inside = Vec::new();
    // No row is released, so each started row is still inside apply.
    while inside.len() < slots {
        match pump.next().await {
            Event::Applied(seq) => inside.push(seq),
            Event::Page(..) => {}
            other => panic!("no row can finish before it is released: {other:?}"),
        }
    }
    assert_eq!(inside, (1..=slots as i64).collect::<Vec<_>>());
    let peak = inside.len();
    assert_eq!(peak, slots, "every slot holds a different session at the same time");
    pump.finish().await;
}

// @scenario delivery-fair-scan@7f76f51d1ef5e9f7
// @scenario subagent-result-immediate-resume@1c6600bef9f8e968
// @proves O-09 O-05
#[tokio::test]
async fn rows_of_one_session_take_effect_in_scan_order_while_other_sessions_proceed() {
    use gated::spawn_gated;
    // Four rows share one session; the rows in between belong to others.
    let mut pump = spawn_gated(PAGE_SIZE, |seq| seq % 4 == 1).await;
    let shared = |seq: i64| seq % 4 == 1;
    let slots = slots();
    // The first row of the shared session holds it. Every later row of that
    // session must wait, while the other sessions fill the remaining slots.
    let mut started = Vec::new();
    while started.len() < slots {
        if let Event::Applied(seq) = pump.next().await {
            started.push(seq);
        }
    }
    assert!(!started.contains(&5), "the second row of the shared session waited for the first: {started:?}");
    assert_eq!(started.iter().copied().filter(|seq| *seq != 1).count(), slots - 1);
    // Each shared row starts only after the previous one has finished. Rows of
    // other sessions may start and finish in between: the session is serialized,
    // the pump is not.
    for (previous, next) in [(1, 5), (5, 9), (9, 13)] {
        pump.release(previous).await;
        let mut seen = Vec::new();
        loop {
            let event = pump.next().await;
            if let Event::Applied(row) = event && row == next {
                break;
            }
            seen.push(event);
        }
        assert!(seen.contains(&Event::Finished(previous)), "{previous} must finish before {next} starts; saw {seen:?}");
        assert!(
            !seen.iter().any(|event| matches!(event, Event::Applied(row) if *row != next && shared(*row))),
            "a later row of the shared session overtook {next}: {seen:?}"
        );
    }
    pump.finish().await;
}
