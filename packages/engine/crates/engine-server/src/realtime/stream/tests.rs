// @proves SV-01 SV-03 SV-13 MB-05 MB-08
use std::{
    num::NonZeroU16,
    sync::{Arc, OnceLock},
    time::SystemTime,
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, PreparedUserMessage, ProductStore, RunCommit,
        ScheduledAdmissionStore,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        SessionAdmission, observe::{ObservationWatermark, SessionHistoryRead, SessionObservationTarget, Timeline, TimelineEntry},
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::BodyExt;
use hyper::{HeaderMap, header};
use serde_json::json;
use rand::rngs::OsRng;
use rsa::{
    Pkcs1v15Sign, RsaPrivateKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    identity::authenticate_product,
    message_bus::{
        MessageBus, ObservationEvent,
        live::{AppendField, LiveChange, LiveItem, LiveKind, LiveMutation, LiveOperation, LivePatch, LiveStats},
    },
    realtime::LocalObservation,
};

use super::*;

const PRODUCT: &str = "observation-fixture";
const AGENT: &str = "m";

struct Fixture {
    directory: tempfile::TempDir,
    store: SqliteProvider,
    bus: LocalObservation,
    session: String,
    stop: watch::Sender<bool>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteProvider::open(
            &directory.path().join("engine.db"),
            NonZeroU16::new(4).unwrap(),
        )
        .await
        .unwrap();
        let public_key = fixture_key()
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        store
            .product_put(PRODUCT, "Fixture product", &public_key)
            .await
            .unwrap();
        let principal = authenticate_product(&store, &headers(60.0)).await.unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: principal.product_source(),
                    request_id: "fresh-session",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fresh observation fixture")
        };
        let (stop, _) = watch::channel(false);
        Self {
            directory,
            store,
            bus: LocalObservation::new(),
            session,
            stop,
        }
    }

    fn target(&self) -> Target<'_> {
        Target {
            product_id: PRODUCT,
            session_id: &self.session,
            agent_id: AGENT,
        }
    }

    fn store_target(&self) -> ObserveTarget<'_> {
        store_target(&self.session, AGENT)
    }

    async fn stream(
        &self,
        token: &HeaderMap,
        resume: Option<&str>,
    ) -> ObservationStream<SqliteProvider> {
        let principal = authenticate_product(&self.store, token).await.unwrap();
        let watermark = self.store.observation_watermark_with_reset(
            ObserveAuthorization::Request(principal.product_source()), self.store_target(),
        ).await.unwrap();
        let opening = SessionCursor::encode(PRODUCT, &self.session, AGENT, watermark);
        let cursor = SessionCursor::parse(resume.unwrap_or(&opening), PRODUCT, &self.session, AGENT).unwrap();
        self.attach(principal, cursor, watermark).await
    }

    async fn attach(
        &self,
        principal: AuthPrincipal,
        cursor: SessionCursor,
        watermark: ObservationWatermark,
    ) -> ObservationStream<SqliteProvider> {
        let subscription = self.bus.subscribe(self.target()).await.unwrap();
        ObservationStream::new(
            self.store.clone(),
            Arc::new(self.bus.clone()),
            principal,
            self.stop.subscribe(),
            subscription,
            StreamOpening {
                session_id: self.session.clone(),
                agent_id: AGENT.into(),
                cursor,
                admitted_revision: watermark.revision,
            },
        )
    }

    async fn opening(&self, principal: &AuthPrincipal) -> Value {
        let SessionHistoryRead::Page { page, .. } = self.store.session_observation_history(
            principal.product_source(),
            SessionObservationTarget { session_id: &self.session, agent_id: Some(AGENT) },
            20, 3, None,
        ).await.unwrap() else { panic!("expected session opening") };
        page.opening.unwrap().into_snapshot(&self.session)
    }

    async fn send(&self, principal: &AuthPrincipal, request_id: &str) -> i64 {
        let config = json!({"model": {"id": "fixture","name":"fixture","provider":"openai_chat"}});
        self.send_with_config(principal, request_id, &config).await
    }

    /// Submits under an explicit per-message config. A `context` block is what makes the
    /// agent's observation carry a usage summary, and with it a context projection.
    async fn send_with_config(&self, principal: &AuthPrincipal, request_id: &str, config: &Value) -> i64 {
        self.store
            .submit_pending_message(PreparedUserMessage {
                product: principal.product_source(),
                session_id: &self.session,
                agent_id: AGENT,
                request_id,
                body: "synthetic test input",
                title: None,
                config: &pending_config(config.as_object().unwrap()),
                metadata: None,
            })
            .await
            .unwrap();
        self.store
            .observation_watermark(established(principal), self.store_target())
            .await
            .unwrap()
    }

    fn change_product(&self, sql: &str) {
        rusqlite::Connection::open(self.directory.path().join("engine.db"))
            .unwrap()
            .execute(sql, [PRODUCT])
            .unwrap();
    }
}

fn fixture_key() -> &'static RsaPrivateKey {
    static KEY: OnceLock<RsaPrivateKey> = OnceLock::new();
    KEY.get_or_init(|| RsaPrivateKey::new(&mut OsRng, 2048).expect("synthetic test key"))
}

fn headers(ttl: f64) -> HeaderMap {
    headers_with_key_version(ttl, 1)
}

/// A credential whose `product_key_version` is fixed at open. The stream pins that
/// version in its principal, so a later key rotation is what revokes it.
fn headers_with_key_version(ttl: f64, key_version: i64) -> HeaderMap {
    let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs_f64();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let body = URL_SAFE_NO_PAD.encode(
        json!({
            "iss":PRODUCT,"aud":"anywhere-engine","iat":now - 1.0,"exp":now + ttl,
            "product_auth_version":"1","product_key_version":key_version.to_string(),
        })
        .to_string(),
    );
    let input = format!("{header}.{body}");
    let signature = fixture_key()
        .sign(Pkcs1v15Sign::new::<Sha256>(), &Sha256::digest(&input))
        .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {input}.{}", URL_SAFE_NO_PAD.encode(signature))
            .parse()
            .unwrap(),
    );
    headers
}

fn frame_value(frame: &[u8], event: &str) -> Value {
    let frame = std::str::from_utf8(frame).unwrap();
    assert!(
        frame
            .lines()
            .any(|line| line.strip_prefix("event: ") == Some(event))
    );
    serde_json::from_str(
        frame
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap()
}

fn frame_cursor(frame: &[u8]) -> Option<&str> {
    std::str::from_utf8(frame).unwrap().lines().find_map(|line| line.strip_prefix("id: "))
}

async fn next_update(stream: &mut ObservationStream<SqliteProvider>, revision: i64) -> Value {
    let bytes = stream.next_frame().await.unwrap();
    let update = frame_value(&bytes, "update");
    assert_eq!(frame_cursor(&bytes), Some(stream.session_feed.cursor.at(revision).as_str()));
    update
}

async fn open_preview(stream: &mut ObservationStream<SqliteProvider>) -> Value {
    let bytes = stream.next_frame().await.unwrap();
    assert_eq!(frame_cursor(&bytes), None);
    frame_value(&bytes, "live_snapshot")
}

#[tokio::test]
async fn committed_projection_is_published_without_reading_the_store_again() {
    use anywhere_engine_store::store::observe::docs::{CommittedDocsStore, DocsBatch};
    use crate::committed_docs::{self, CommitCue};

    struct NoRead;
    impl CommittedDocsStore for NoRead {
        async fn committed_docs(&self, _: &str, _: ObserveTarget<'_>, _: i64, _: i64) -> Result<DocsBatch, ObserveError> {
            panic!("publishing a complete committed projection must not read the Store")
        }
    }

    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let previous = stream.safe;
    let revision = fixture.send(&stream.principal, "direct-batch").await;
    let batch = Arc::new(fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), previous, revision).await.unwrap());
    let cue = CommitCue::new(previous, revision).unwrap().with_projection(Some(&batch));
    committed_docs::publish(&NoRead, &fixture.bus, fixture.target(), cue).await.unwrap();
    let docs = next_update(&mut stream, revision).await;
    assert_eq!(docs["snapshot"]["queued_inputs"][0]["request_id"], "direct-batch");

    let next = fixture.send(&stream.principal, "fresh-batch").await;
    let cue = CommitCue::new(revision, next).unwrap().with_projection(Some(&batch));
    committed_docs::publish(&fixture.store, &fixture.bus, fixture.target(), cue).await.unwrap();
    let docs = next_update(&mut stream, next).await;
    assert!(docs["snapshot"]["queued_inputs"].as_array().unwrap().iter()
        .any(|item| item["request_id"] == "fresh-batch"));

    let last = fixture.send(&stream.principal, "revoked-batch").await;
    let batch = Arc::new(fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), next, last).await.unwrap());
    let cue = CommitCue::new(next, last).unwrap().with_projection(Some(&batch));
    committed_docs::publish(&NoRead, &fixture.bus, fixture.target(), cue).await.unwrap();
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    assert!(matches!(stream.next_frame().await, Err(Finish::Control(Terminal::AccessRevoked))));
}

#[tokio::test]
async fn one_committed_sqlite_snapshot_covers_pending_publications() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use anywhere_engine_store::store::observe::docs::{CommittedDocsStore, DocsBatch};
    use tokio::{sync::Notify, time::{Duration, timeout}};
    use crate::{bus_publication::Publications, committed_docs::CommitCue};

    struct ProjectionReads {
        count: AtomicUsize,
        entered: Notify,
        release: Notify,
    }

    struct GatedStore(SqliteProvider, Arc<ProjectionReads>);
    impl CommittedDocsStore for GatedStore {
        async fn committed_docs(&self, product: &str, target: ObserveTarget<'_>, from: i64, to: i64)
            -> Result<DocsBatch, ObserveError>
        {
            if self.1.count.fetch_add(1, Ordering::Relaxed) == 0 {
                self.1.entered.notify_one();
                self.1.release.notified().await;
            }
            self.0.committed_docs(product, target, from, to).await
        }
    }

    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let reads = Arc::new(ProjectionReads { count: 0.into(), entered: Notify::new(), release: Notify::new() });
    let (publications, workers) = Publications::start(
        GatedStore(fixture.store.clone(), reads.clone()), Arc::new(fixture.bus.clone()), fixture.stop.subscribe(),
    );
    let budget = Duration::from_secs(5);
    let request_ids = ["first-snapshot-input", "second-snapshot-input", "third-snapshot-input"];
    let mut previous = stream.safe;
    for (index, request_id) in request_ids.iter().enumerate() {
        let revision = fixture.send(&stream.principal, request_id).await;
        publications.committed(fixture.target(), CommitCue::new(previous, revision).unwrap());
        if index == 0 {
            timeout(budget, reads.entered.notified()).await.unwrap();
        }
        previous = revision;
    }
    reads.release.notify_one();
    drop(publications);
    timeout(budget, workers.join()).await.unwrap().unwrap();
    assert_eq!(reads.count.load(Ordering::Relaxed), 1);

    let docs = timeout(budget, next_update(&mut stream, previous)).await.unwrap();
    let delivered: Vec<_> = docs["snapshot"]["queued_inputs"].as_array().unwrap().iter()
        .map(|item| item["request_id"].as_str().unwrap()).collect();
    assert_eq!(delivered, request_ids);
}

// @proves SV-03 SV-10 MB-05
#[tokio::test]
async fn mailbox_only_deltas_retain_the_directory_and_reauthorize_before_any_change() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let first = fixture.send(&stream.principal, "initial").await;
    register_children(&fixture, first, &[("active-child", "active-call", "created", "running", 1)]);
    fixture.bus.committed(fixture.target(), first);
    next_update(&mut stream, first).await;
    let directory = stream.session_feed.snapshot["subagents"].clone();
    assert_eq!(directory[0]["agent_id"], "active-child");
    let retained = stream.session_feed.snapshot["subagents"][0]["agent_id"].as_str().unwrap().as_ptr() as usize;
    let next = fixture.send(&stream.principal, "mail").await;
    let data = fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), first, next).await.unwrap();
    let bytes = stream.deliver_batch(&data, Cursor::new("mail").unwrap()).await.unwrap().unwrap();
    let update = frame_value(&bytes, "update");
    assert_eq!(update["snapshot"]["subagents"], json!([]));
    assert_eq!(update["subagent_changes"], json!({"upsert":[], "remove":[]}));
    assert_eq!(update["snapshot"]["status_summary"]["working"], true);
    assert_eq!(update["snapshot"]["subagents_rev"], next);
    assert_eq!(stream.session_feed.snapshot["subagents"], directory);
    assert_eq!(stream.session_feed.snapshot["subagents"][0]["agent_id"].as_str().unwrap().as_ptr() as usize,
        retained, "unchanged directory was deep-copied");
    let previous = stream.session_feed.snapshot.clone();
    let revoked = fixture.send(&stream.principal, "revoked").await;
    let data = fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), next, revoked).await.unwrap();
    fixture.change_product("UPDATE products SET status='disabled' WHERE id = ?1");
    assert!(matches!(stream.deliver_batch(&data, Cursor::new("revoked").unwrap()).await,
        Err(Finish::Control(Terminal::AccessRevoked))));
    assert_eq!(stream.session_feed.snapshot, previous);
    assert_eq!(stream.safe, next);
    assert_eq!(stream.position.as_str(), "mail");
}

#[tokio::test]
async fn delivers_authorized_batches_and_fills_a_gap_from_store() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let first = fixture.send(&stream.principal, "first-batch").await;
    let batch = fixture
        .store
        .committed_docs(fixture.target().product_id, fixture.store_target(), stream.safe, first)
        .await
        .unwrap();
    let on_wire = serde_json::to_vec(&ObservationRecord::DocsBatch(Arc::new(batch))).unwrap();
    let ObservationRecord::DocsBatch(batch) = serde_json::from_slice(&on_wire).unwrap() else {
        panic!("expected round-trippable batch")
    };
    fixture
        .bus
        .publish_observation(fixture.target(), ObservationEvent::DocsBatch(batch))
        .await
        .unwrap();
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, "fixture-lease")
        .await
        .unwrap();
    let key = "live:batch-run:1:attempt";
    for operation in [
        LiveOperation::Put {
            item: LiveItem {
                key: key.into(),
                run_id: "batch-run".into(),
                step: 1,
                started_at: 1.0,
                details: LiveKind::ModelAttempt { attempt: 1 },
            },
        },
        LiveOperation::Remove {
            keys: vec![key.into()],
        },
    ] {
        fixture
            .bus
            .publish_observation(
                target,
                ObservationEvent::Live(LiveMutation {
                    binding: binding.clone(),
                    run_id: "batch-run".into(),
                    step: Some(1),
                    operation: LiveChange::Apply(operation),
                }),
            )
            .await
            .unwrap();
    }
    let update = next_update(&mut stream, first).await;
    assert!(update.get("scope").is_none() && update.get("from_rev").is_none());
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "first-batch");
    let put = stream.next_frame().await.unwrap();
    assert_eq!(frame_cursor(&put), None);
    assert_eq!(frame_value(&put, "live")["op"]["put"]["item"]["item_id"], key);
    let remove = stream.next_frame().await.unwrap();
    assert_eq!(frame_cursor(&remove), None);
    assert_eq!(frame_value(&remove, "live_remove")["item_ids"], json!([key]));

    let missed = fixture.send(&stream.principal, "missed-batch").await;
    let later = fixture.send(&stream.principal, "later-batch").await;
    let batch = fixture
        .store
        .committed_docs(fixture.target().product_id, fixture.store_target(), missed, later)
        .await
        .unwrap();
    fixture
        .bus
        .publish_observation(
            fixture.target(),
            ObservationEvent::DocsBatch(Arc::new(batch)),
        )
        .await
        .unwrap();
    let update = next_update(&mut stream, later).await;
    assert_eq!(update["snapshot"]["queued_inputs"][1]["request_id"], "missed-batch");
    assert_eq!(update["snapshot"]["queued_inputs"][2]["request_id"], "later-batch");
    assert_eq!(stream.safe, later);

    let next = fixture
        .send(&stream.principal, "after-authorization-change")
        .await;
    let batch = fixture
        .store
        .committed_docs(fixture.target().product_id, fixture.store_target(), later, next)
        .await
        .unwrap();
    fixture
        .bus
        .publish_observation(
            fixture.target(),
            ObservationEvent::DocsBatch(Arc::new(batch)),
        )
        .await
        .unwrap();
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    assert!(matches!(
        stream.next_frame().await,
        Err(Finish::Control(Terminal::AccessRevoked))
    ));
    assert_eq!(stream.safe, later);
}

#[tokio::test]
// @scenario execution-workers-realtime@42929b6c499b724b
async fn opening_snapshot_covers_racing_commits_then_flows_forward_and_resumes() {
    let fixture = Fixture::new().await;
    let auth = headers(60.0);
    let mut stream = fixture.stream(&auth, None).await;
    let first = fixture.send(&stream.principal, "first").await;
    fixture.bus.committed(fixture.target(), first);
    assert_eq!(open_preview(&mut stream).await["items"], json!([]));
    let first_update = stream.next_frame().await.unwrap();
    assert_eq!(frame_value(&first_update, "update")["snapshot"]["queued_inputs"].as_array().unwrap().len(), 1);
    let first_cursor = frame_cursor(&first_update).unwrap();

    let second = fixture.send(&stream.principal, "second").await;
    fixture.bus.committed(fixture.target(), second);
    let next = next_update(&mut stream, second).await;
    assert!(second > first);
    assert_eq!(next["snapshot"]["queued_inputs"].as_array().unwrap().len(), 2);
    drop(stream);

    let mut resumed = fixture.stream(&auth, Some(first_cursor)).await;
    open_preview(&mut resumed).await;
    assert_eq!(next_update(&mut resumed, second).await["snapshot"], next["snapshot"]);
}

#[tokio::test]
async fn committed_timeline_documents_reuse_the_history_allowlist() {
    const RUN: &str = "shared-projection";
    const INTERNAL_MARKER: &str = "synthetic-nonpublic-provider-field";
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    fixture.send(&stream.principal, "input-for-run").await;
    let lease = fixture
        .store
        .acquire_lease(&fixture.session, AGENT, "fixture")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = fixture
        .store
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .await
        .unwrap()
        .unwrap();
    let row = |kind, source_key: &str, content: Value| RunCommitRow {
        kind,
        source_key: source_key.into(),
        content: content.as_object().unwrap().clone(),
    };
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "response",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "synthetic reply", "tool_calls": [],
                    "continuation": {"encrypted_content": INTERNAL_MARKER}},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            "step-ended",
            json!({"outcome": "completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "run-ended",
            json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            }),
        ),
    ];
    let mut expected = opened.snapshot.version;
    for rows in [&rows[..2], &rows[2..]] {
        let RunCommitOutcome::Committed { version, .. } = fixture
            .store
            .commit_run(RunCommit {
                product_id: PRODUCT,
                session_id: &fixture.session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        else {
            panic!("fresh commit")
        };
        expected = version;
    }
    let revision = i64::try_from(expected.revision).unwrap();
    fixture.bus.committed(fixture.target(), revision);
    let frame = stream.next_frame().await.unwrap();
    assert!(
        !std::str::from_utf8(&frame)
            .unwrap()
            .contains(INTERNAL_MARKER)
    );
    assert_eq!(frame_cursor(&frame), Some(stream.session_feed.cursor.at(revision).as_str()));
    let update = frame_value(&frame, "update");
    let Timeline::Run { items, .. } = fixture.store.session_observation_run(
        stream.principal.product_source(),
        SessionObservationTarget { session_id: &fixture.session, agent_id: Some(AGENT) },
        RUN,
    ).await.unwrap() else { panic!("expected complete Run") };
    let history = items.into_iter().flat_map(TimelineEntry::into_session_items).collect::<Vec<_>>();
    let model_entry = |items: &[Value]| {
        items.iter().find(|item| item["kind"] == "assistant_message")
            .expect("projected model entry").clone()
    };
    assert_eq!(model_entry(update["upsert_items"].as_array().unwrap()), model_entry(&history));
}

#[tokio::test]
async fn opening_catches_a_commit_between_admission_and_attachment() {
    let fixture = Fixture::new().await;
    let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
    let admitted = fixture.store.observation_watermark_with_reset(
        ObserveAuthorization::Request(principal.product_source()), fixture.store_target(),
    ).await.unwrap();
    let encoded = SessionCursor::encode(PRODUCT, &fixture.session, AGENT, admitted);
    let cursor = SessionCursor::parse(&encoded, PRODUCT, &fixture.session, AGENT).unwrap();
    let revision = fixture.send(&principal, "during-attachment").await;
    fixture.bus.changed_without_revision(fixture.target());
    let mut stream = fixture.attach(principal, cursor, admitted).await;
    open_preview(&mut stream).await;
    let update = next_update(&mut stream, revision).await;
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "during-attachment");
}

#[tokio::test]
// @scenario observation-queue-recovery@b98aa4d3de460a61
async fn periodic_watermark_repairs_a_lost_final_hint_without_skipping_the_position() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let original_position = stream.position.clone();
    let old_revision = stream.safe;
    let last = fixture.send(&stream.principal, "never-notified").await;
    stream.watermark_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
    assert!(stream.behind_once);
    assert_eq!(stream.safe, old_revision);
    stream.watermark_at = Instant::now();
    next_update(&mut stream, last).await;
    assert_eq!(stream.position, original_position);
    assert!(!stream.behind_once);

    let nudged = fixture.send(&stream.principal, "without-revision").await;
    fixture
        .bus
        .changed_without_revision(fixture.target());
    next_update(&mut stream, nudged).await;
    assert_eq!(stream.position, original_position);
    fixture.bus.committed(fixture.target(), old_revision);
    stream.heartbeat_at = Instant::now();
    assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
    assert_eq!(stream.safe, nudged);
}

// @scenario p0-terminal-after-commit-notification-loss@d6d6b1de6de9a4ad
#[tokio::test]
async fn session_stream_recovers_a_committed_terminal_batch_without_its_notification() {
    const RUN: &str = "terminal-without-notification";
    let fixture = Fixture::new().await;
    let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
    fixture.send(&principal, "terminal-input").await;
    let lease = fixture.store.acquire_lease(&fixture.session, AGENT, "fixture")
        .await.unwrap().unwrap().token;
    let opened = fixture.store.open_run(&fixture.session, AGENT, RUN, &lease)
        .await.unwrap().unwrap();
    let (_, watermark) = fixture.store.session_watermark(
        established(&principal), &fixture.session,
    ).await.unwrap();
    let cursor = SessionCursor::encode(PRODUCT, &fixture.session, AGENT, watermark);
    let cursor = SessionCursor::parse(&cursor, PRODUCT, &fixture.session, AGENT).unwrap();
    let mut stream = fixture.attach(principal, cursor, watermark).await;
    assert_eq!(frame_value(&stream.next_frame().await.unwrap(), "live_snapshot")["items"], json!([]));

    let row = |kind, source_key: &str, content: Value| RunCommitRow {
        kind, source_key: source_key.into(), content: content.as_object().unwrap().clone(),
    };
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"Durable answer", "tool_calls":[]},
        })),
        row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        row(RunRowKind::RunEnded, "run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        })),
    ];
    let RunCommitOutcome::Committed { version, .. } = fixture.store.commit_run(RunCommit {
        product_id: PRODUCT,
        session_id: &fixture.session, agent_id: AGENT, run_id: RUN,
        lease: &lease, expected: opened.snapshot.version, rows: &rows,
    }).await.unwrap() else {
        panic!("the terminal batch commits");
    };

    // The bus receives no hint. Drive the two existing reconciliation ticks
    // deterministically instead of waiting for wall-clock time.
    let original_position = stream.position.clone();
    stream.watermark_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
    assert!(stream.behind_once);
    assert_eq!(stream.safe, watermark.revision);
    stream.watermark_at = Instant::now();
    let frame = stream.next_frame().await.unwrap();
    let update = frame_value(&frame, "update");
    assert_eq!(update["snapshot"]["activity"], "idle");
    assert!(update["snapshot"]["agents"][0].get("run_id").is_none());
    let items = update["upsert_items"].as_array().unwrap();
    assert_eq!(items.iter().filter(|item| item["kind"] == "run"
        && item["run_id"] == RUN && item["outcome"] == "completed").count(), 1);
    assert_eq!(items.iter().filter(|item| item["kind"] == "assistant_message"
        && item["text"] == "Durable answer").count(), 1);
    assert_eq!(stream.safe, i64::try_from(version.revision).unwrap());
    assert_eq!(stream.position, original_position);
    assert!(!stream.behind_once);
}

#[tokio::test]
// @scenario continuous-live-docs-recovery@021ffb3127eae5aa
// @scenario observation-queue-recovery@b98aa4d3de460a61
async fn continuous_live_traffic_preserves_independent_revisions_and_lost_docs_recovery() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, "fixture-lease")
        .await
        .unwrap();
    let mutate = |attempt| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "test-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: "live:test-run:1:attempt".into(),
                    run_id: "test-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt },
                },
            }),
        })
    };
    fixture.bus.publish_observation(target, mutate(1)).await.unwrap();
    let opening = open_preview(&mut stream).await;
    assert_eq!(opening["items"][0]["attempt"], 1);
    let old_revision = stream.safe;

    let revision = fixture.send(&stream.principal, "lost-docs-with-live-traffic").await;
    stream.watermark_at = Instant::now();
    fixture.bus.publish_observation(target, mutate(2)).await.unwrap();
    let live_received_at = Instant::now();
    let frame = stream.next_frame().await.unwrap();
    assert_eq!(frame_value(&frame, "live")["op"]["put"]["item"]["attempt"], 2);
    assert_eq!(frame_cursor(&frame), None);
    assert!(stream.heartbeat_at >= live_received_at + HEARTBEAT_INTERVAL);
    assert_eq!(stream.safe, old_revision);
    assert!(stream.behind_once);

    let position = stream.position.clone();
    stream.watermark_at = Instant::now();
    fixture.bus.publish_observation(target, mutate(3)).await.unwrap();
    let update_received_at = Instant::now();
    let update = next_update(&mut stream, revision).await;
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "lost-docs-with-live-traffic");
    assert_eq!(stream.position, position);
    assert!(stream.heartbeat_at >= update_received_at + HEARTBEAT_INTERVAL);
    let watermark_at = stream.watermark_at;
    fixture.bus.publish_observation(target, mutate(4)).await.unwrap();
    for attempt in [3, 4] {
        let frame = stream.next_frame().await.unwrap();
        assert_eq!(frame_value(&frame, "live")["op"]["put"]["item"]["attempt"], attempt);
        assert_eq!(frame_cursor(&frame), None);
    }
    assert_eq!(stream.safe, revision);
    assert_eq!(stream.watermark_at, watermark_at, "preview delivery preserves independent database polling");
}

#[tokio::test]
async fn internal_tool_evidence_is_filtered_without_interrupting_public_live_replay() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, "fixture-lease")
        .await
        .unwrap();
    let tool_key = crate::message_bus::live::tool_evidence_key("test-run", 1);
    let put = |key: String, details| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "test-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key,
                    run_id: "test-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details,
                },
            }),
        })
    };
    fixture
        .bus
        .publish_observation(
            target,
            put(tool_key.clone(), LiveKind::ModelToolEvidence { attempt: 1 }),
        )
        .await
        .unwrap();
    assert_eq!(open_preview(&mut stream).await["items"], json!([]));
    fixture
        .bus
        .publish_observation(
            target,
            put(tool_key, LiveKind::ModelToolEvidence { attempt: 2 }),
        )
        .await
        .unwrap();
    fixture
        .bus
        .publish_observation(
            target,
            put(
                "live:test-run:1:attempt".into(),
                LiveKind::ModelAttempt { attempt: 2 },
            ),
        )
        .await
        .unwrap();
    let live = frame_value(&stream.next_frame().await.unwrap(), "live");
    let item = &live["op"]["put"]["item"];
    assert_eq!(item["attempt"], 2);
    assert_eq!(item["kind"], "model_attempt");
}

/// SV-01: authorization is rechecked before **every** live frame, per connection.
/// Two connections subscribe to the same target on one bus. The product key then
/// rotates, which revokes the connection whose principal was established under
/// the old version and leaves the other authorized. The next live record must
/// reach the still-authorized connection and must close the revoked one with
/// `access_revoked` instead of delivering a frame built after the revoke.
///
/// The bus and the Store are shared by both connections, so nothing but each
/// stream's own authorization read can tell these two outcomes apart: if the
/// live arm delivered without rechecking, the revoked connection would receive
/// the frame exactly as the authorized one does.
// @proves SV-01
// @proves SV-03 MB-08
#[tokio::test]
async fn a_ready_batch_cannot_outlive_the_subscribers_authorization() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let before = stream.safe;
    let version = fixture.send(&stream.principal, "pending-authorization").await;
    let batch = fixture.store.committed_docs(
        fixture.target().product_id, fixture.store_target(), before, version,
    ).await.unwrap();
    assert!(batch.ready_for_publication());
    fixture.change_product("UPDATE products SET status = 'disabled' WHERE id = ?1");
    fixture.bus.publish_observation(
        fixture.target(), ObservationEvent::DocsBatch(Arc::new(batch)),
    ).await.unwrap();
    assert!(matches!(stream.next_frame().await, Err(Finish::Control(Terminal::AccessRevoked))));
    assert_eq!(stream.safe, before, "no rejected batch advances the subscriber cursor");
}

// @proves SV-03 SV-13 MB-08
#[tokio::test]
async fn one_authorized_write_retains_both_ready_events_but_cannot_authorize_the_next_write() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let redis = crate::redis_observation::tests::IsolatedRedis::start().await;
    let bus = redis.bus();
    let target = fixture.target();
    let mut stream = fixture.stream(&headers(60.0), None).await;
    let sub = bus.subscribe(target).await.unwrap();
    stream.reader = sub.reader;
    stream.position = sub.start;
    stream.bus = Arc::new(bus.clone());
    open_preview(&mut stream).await;
    let challenge = bus.prepare_live(target).await.unwrap();
    let binding = bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();
    let key = "live:run:1:attempt";
    let put = |attempt| LiveOperation::Put { item: LiveItem {
        key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::ModelAttempt { attempt },
    }};
    let send = |operation| bus.publish_observation(target, ObservationEvent::Live(LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1), operation: LiveChange::Apply(operation),
    }));
    send(put(1)).await.unwrap();
    send(LiveOperation::Remove { keys: vec![key.into()] }).await.unwrap();
    send(put(2)).await.unwrap();
    let first = stream.next_frame().await.unwrap();
    let events: Vec<_> = std::str::from_utf8(&first).unwrap().split_terminator("\n\n").collect();
    assert_eq!(events.len(), 2);
    assert_eq!(frame_value(events[0].as_bytes(), "live")["op"]["put"]["item"]["attempt"], 1);
    assert_eq!(frame_value(events[1].as_bytes(), "live_remove")["item_ids"], json!([key]));
    assert!(frame_cursor(&first).is_none());
    let second = stream.next_frame().await.unwrap();
    assert_eq!(frame_value(&second, "live")["op"]["put"]["item"]["attempt"], 2);
    let revision = fixture.send(&stream.principal, "ready-docs").await;
    let batch = fixture.store.committed_docs(PRODUCT, fixture.store_target(), stream.safe, revision).await.unwrap();
    bus.publish_observation(target, ObservationEvent::DocsBatch(Arc::new(batch))).await.unwrap();
    send(LiveOperation::Remove { keys: vec![key.into()] }).await.unwrap();
    send(put(3)).await.unwrap();
    let bytes = stream.next_frame().await.unwrap();
    let frames: Vec<_> = std::str::from_utf8(&bytes).unwrap().split_terminator("\n\n").collect();
    assert_eq!(frames.len(), 2);
    assert_eq!(frame_cursor(frames[0].as_bytes()), Some(stream.session_feed.cursor.at(revision).as_str()));
    frame_value(frames[0].as_bytes(), "update");
    assert!(frame_cursor(frames[1].as_bytes()).is_none());
    assert_eq!(frame_value(frames[1].as_bytes(), "live_remove")["item_ids"], json!([key]));
    let last = stream.position.clone();
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    assert!(matches!(stream.next_frame().await, Err(Finish::Control(Terminal::AccessRevoked))));
    assert_eq!(stream.position, last);
    assert_eq!(stream.safe, revision);
}

/// A Redis-backed stream with an activated live binding. The caller drives
/// `next_frame` directly, so a revocation between two polls is never masked by
/// the periodic recheck that a real connection would reach first.
struct SameWrite {
    fixture: Fixture,
    redis: crate::redis_observation::tests::IsolatedRedis,
    bus: crate::redis_observation::RedisObservation,
    stream: ObservationStream<SqliteProvider>,
    binding: crate::message_bus::live::LiveBinding,
}

impl SameWrite {
    async fn new() -> Self {
        let fixture = Fixture::new().await;
        let redis = crate::redis_observation::tests::IsolatedRedis::start().await;
        let bus = redis.bus();
        let target = fixture.target();
        let mut stream = fixture.stream(&headers(60.0), None).await;
        let sub = bus.subscribe(target).await.unwrap();
        stream.reader = sub.reader;
        stream.position = sub.start;
        stream.bus = Arc::new(bus.clone());
        open_preview(&mut stream).await;
        let challenge = bus.prepare_live(target).await.unwrap();
        let binding = bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();
        Self { fixture, redis, bus, stream, binding }
    }

    fn target(&self) -> Target<'_> {
        self.fixture.target()
    }

    fn item(&self, key: &str, attempt: u64) -> LiveItem {
        LiveItem {
            key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
            details: LiveKind::ModelAttempt { attempt },
        }
    }

    async fn send(&self, operation: LiveOperation) {
        self.bus.publish_observation(self.target(), ObservationEvent::Live(LiveMutation {
            binding: self.binding.clone(), run_id: "run".into(), step: Some(1),
            operation: LiveChange::Apply(operation),
        })).await.unwrap();
    }

    /// The SSE events of one transport write, in order.
    fn events(bytes: &[u8]) -> Vec<Value> {
        std::str::from_utf8(bytes).unwrap().split_terminator("\n\n")
            .map(|event| serde_json::from_str::<Value>(
                event.lines().find_map(|line| line.strip_prefix("data: ")).unwrap(),
            ).unwrap())
            .collect()
    }

    async fn publish_docs(&self, from: i64, to: i64) {
        use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
        let batch = self.fixture.store.committed_docs(
            PRODUCT, self.fixture.store_target(), from, to,
        ).await.unwrap();
        self.bus.publish_observation(
            self.target(), ObservationEvent::DocsBatch(Arc::new(batch)),
        ).await.unwrap();
    }
}

// The second event of one write was read from Redis before the first was
// authorized. The revocation landed after that read and before the next poll:
// it must refuse the buffered second event at once, not deliver it and not
// wait for the idle timer.
// @proves SV-03 SV-13
#[tokio::test]
async fn a_buffered_second_event_is_refused_by_its_own_fresh_check_not_a_timer() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:attempt";
    same.send(LiveOperation::Put { item: same.item(key, 1) }).await;
    same.send(LiveOperation::Remove { keys: vec![key.into()] }).await;
    let first = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&first).len(), 2, "the ready pair is one write");
    assert_eq!(same.stream.live_revision, Some(2));
    assert_eq!(SameWrite::events(&first)[1]["item_ids"], json!([key]));

    // A third and fourth record are read into the next page together. The
    // revocation is applied before the stream polls, so the idle deadline has
    // not expired and no business frame has been delivered since.
    same.send(LiveOperation::Put { item: same.item(key, 3) }).await;
    same.send(LiveOperation::Remove { keys: vec![key.into()] }).await;
    let revoked_at = Instant::now();
    same.fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    let position = same.stream.position.clone();
    let outcome = same.stream.next_frame().await;
    assert!(
        matches!(outcome, Err(Finish::Control(Terminal::AccessRevoked))),
        "the buffered second event must be refused by a fresh check: {outcome:?}"
    );
    assert!(same.stream.auth_at > revoked_at, "no idle deadline was reached");
    assert_eq!(same.stream.position, position, "a refused pair leaves the pipe position");
}

// Only a Put or a Remove may share one authorized write. Anything else keeps
// its own authorization read and its own cursor decision.
// @proves SV-03 SV-13
#[tokio::test]
async fn an_append_a_patch_and_a_document_never_share_the_write_of_another_event() {
    let mut same = SameWrite::new().await;
    let key = "live:run:1:text";
    let text = |value: &str| LiveItem {
        key: key.into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::Text { attempt: 1, text: value.into(), stats: LiveStats {
            first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: false,
        } },
    };
    let thinking = "live:run:1:thinking";
    let mut thought = text("t");
    thought.key = thinking.into();
    thought.details = LiveKind::Thinking { attempt: 1, text: String::new(), stats: LiveStats {
        first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: false,
    }, ended_at: None };
    same.send(LiveOperation::Put { item: text("") }).await;
    same.send(LiveOperation::Append { key: key.into(), field: AppendField::Text, offset: 0,
        text: "hello".into(), stats: None }).await;
    let first = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&first).len(), 1, "an append is never the second event of a pair");
    assert_eq!(SameWrite::events(&first)[0]["op"]["put"]["item"]["kind"], "assistant_text");
    let second = same.stream.next_frame().await.unwrap();
    let second = SameWrite::events(&second);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0]["op"], json!({"append": {"key": key, "field": "text", "offset": 0, "text": "hello"}}));

    same.send(LiveOperation::Put { item: thought }).await;
    same.send(LiveOperation::Patch { key: thinking.into(), set: LivePatch { ended_at: Some(2.0), ..Default::default() } }).await;
    let third = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&third).len(), 1, "a patch is never the second event of a pair");
    let fourth = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&fourth).len(), 1);
    assert_eq!(SameWrite::events(&fourth)[0]["op"]["patch"]["key"], thinking);

    // A document cue after a live Put keeps its own Store catch-up.
    let revision = same.fixture.send(&same.stream.principal, "docs-after-live").await;
    same.send(LiveOperation::Remove { keys: vec![key.into(), thinking.into()] }).await;
    same.bus.publish_observation(same.target(), ObservationEvent::Docs { revision }).await.unwrap();
    // The live Remove is not paired across the document cue that follows it.
    let removal = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&removal).len(), 1, "a live Remove is not paired across a document cue");
    assert!(frame_cursor(&removal).is_none());
    assert_eq!(SameWrite::events(&removal)[0]["item_ids"], json!([key, thinking]));
    // The document cue then catches up on its own write, with its own cursor.
    let update = same.stream.next_frame().await.unwrap();
    assert_eq!(frame_cursor(&update), Some(same.stream.session_feed.cursor.at(revision).as_str()));
    frame_value(&update, "update");
    assert_eq!(same.stream.safe, revision);
}

// The pair bound is `first.len() <= MAX_FRAME_BYTES / 2`. A live record is
// capped by the live document budget, and a record that does not fit a small
// page travels alone: the next record is left for the following read. This
// pins both facts on the real Redis path, so the bound never splits a pair
// that the page did offer together, and a pair never nears the frame budget.
// @proves SV-03 SV-13
#[tokio::test]
async fn the_largest_single_live_record_travels_alone_and_stays_far_below_the_pair_bound() {
    use crate::message_bus::live::MAX_LIVE_DOCUMENT_BYTES;
    let mut same = SameWrite::new().await;
    // A tool call's arguments have no per-field cap; only the document budget
    // bounds them. Fill half of it so the record exceeds one transport page.
    let arguments = "x".repeat(MAX_LIVE_DOCUMENT_BYTES / 2);
    let item = LiveItem {
        key: "live:run:1:call".into(), run_id: "run".into(), step: 1, started_at: 1.0,
        details: LiveKind::ToolCall {
            call_id: "call".into(), name: "Read".into(), index: 0, arguments, title: None,
        },
    };
    same.send(LiveOperation::Put { item }).await;
    same.send(LiveOperation::Remove { keys: vec!["live:run:1:call".into()] }).await;
    let first = same.stream.next_frame().await.unwrap();
    let events = SameWrite::events(&first);
    assert_eq!(events.len(), 1, "a record that fills a page travels alone");
    assert_eq!(events[0]["op"]["put"]["item"]["item_id"], "live:run:1:call");
    assert_eq!(same.stream.live_revision, Some(1), "the Remove was not taken ahead of its read");
    // The record itself is far below the pair bound.
    assert!(
        first.len() < crate::realtime::wire::MAX_FRAME_BYTES / 4,
        "one live record is {} bytes, far below the pair bound {}",
        first.len(),
        crate::realtime::wire::MAX_FRAME_BYTES / 2,
    );
    // The next poll delivers the Remove on its own.
    let second = same.stream.next_frame().await.unwrap();
    assert_eq!(SameWrite::events(&second)[0]["item_ids"], json!(["live:run:1:call"]));
    assert_eq!(same.stream.live_revision, Some(2));
}

#[tokio::test]
async fn a_live_frame_is_reauthorized_per_connection_before_delivery() {
    let fixture = Fixture::new().await;
    // The connection established under key version 1, while version 1 is current.
    let mut revoked = fixture.stream(&headers_with_key_version(60.0, 1), None).await;
    open_preview(&mut revoked).await;
    // A key rotation revokes the first connection's principal.
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    // A second connection, established under the now-current version 2.
    let mut authorized = fixture.stream(&headers_with_key_version(60.0, 2), None).await;
    open_preview(&mut authorized).await;

    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, "fixture-lease")
        .await
        .unwrap();
    fixture
        .bus
        .publish_observation(
            target,
            ObservationEvent::Live(LiveMutation {
                binding,
                run_id: "shared-run".into(),
                step: Some(1),
                operation: LiveChange::Apply(LiveOperation::Put {
                    item: LiveItem {
                        key: "live:shared-run:1:attempt".into(),
                        run_id: "shared-run".into(),
                        step: 1,
                        started_at: 1.0,
                        details: LiveKind::ModelAttempt { attempt: 1 },
                    },
                }),
            }),
        )
        .await
        .unwrap();

    // No periodic tick and no other record is involved: the live record alone
    // is what each connection reads, so the outcome is the live arm's own.
    assert!(
        matches!(
            revoked.next_frame().await,
            Err(Finish::Control(Terminal::AccessRevoked))
        ),
        "the revoked connection must not receive a live frame"
    );
    let live = frame_value(&authorized.next_frame().await.unwrap(), "live");
    let item = &live["op"]["put"]["item"];
    assert_eq!(item["item_id"], "live:shared-run:1:attempt");
    assert_eq!(item["attempt"], 1);
}

// The re-check before a live frame is not an opening-only formality: every
// live record on an established connection gets its own authorization read,
// so a revocation that lands between two records of one Run is honoured by
// the very next record, with no idle deadline and no newer committed cue
// involved. This pins the design decision against throttling the per-frame
// read (a revision- or time-based reuse of the previous watermark would
// deliver record two here): two connections share one bus pipe, and only
// this read tells a revoked one from an authorized one.
// @proves SV-03
#[tokio::test]
async fn a_revocation_between_two_live_frames_stops_the_next_frame() {
    async fn publish(fixture: &Fixture, binding: &crate::message_bus::live::LiveBinding, attempt: u64) {
        fixture.bus.publish_observation(
            fixture.target(),
            ObservationEvent::Live(LiveMutation {
                binding: binding.clone(),
                run_id: "shared-run".into(),
                step: Some(1),
                operation: LiveChange::Apply(LiveOperation::Put {
                    item: LiveItem {
                        key: format!("live:shared-run:1:attempt-{attempt}"),
                        run_id: "shared-run".into(),
                        step: 1,
                        started_at: 1.0,
                        details: LiveKind::ModelAttempt { attempt },
                    },
                }),
            }),
        ).await.unwrap();
    }

    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture.bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();

    // Record one is delivered under the current authorization.
    publish(&fixture, &binding, 1).await;
    let first = frame_value(&stream.next_frame().await.unwrap(), "live");
    assert_eq!(first["op"]["put"]["item"]["attempt"], 1);
    assert_eq!(stream.live_revision, Some(1));

    // The key rotation lands between the two records, before the next poll.
    publish(&fixture, &binding, 2).await;
    let revoked_at = Instant::now();
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    let position = stream.position.clone();
    let outcome = stream.next_frame().await;
    assert!(
        matches!(outcome, Err(Finish::Control(Terminal::AccessRevoked))),
        "the record after the revocation must be refused by its own read: {outcome:?}"
    );
    assert!(stream.auth_at > revoked_at, "no idle deadline was reached");
    assert_eq!(stream.position, position, "a refused record leaves the pipe position");
    assert_eq!(stream.live_revision, Some(1), "the refused record is not applied to the preview");
}

// @proves RW-01 SV-03
#[tokio::test]
async fn a_lost_rewind_hint_still_requires_replacing_older_timeline_baselines() {
    use anywhere_engine_store::store::{RewindForkStore, SessionRewind};

    let fixture = Fixture::new().await;
    let token = headers(60.0);
    let mut old = fixture.stream(&token, None).await;
    open_preview(&mut old).await;
    let previous = old.safe;
    let cursor = old.session_feed.cursor.at(previous);
    let reset = fixture
        .store
        .rewind_session(SessionRewind {
            product: old.principal.product_source(),
            session_id: &fixture.session,
            request_id: "rewind-to-zero",
            checkpoint_id: "cp-0",
        })
        .await
        .unwrap()
        .timeline_reset
        .revision;
    assert!(reset > previous);

    // No publication. The established connection detects the durable reset.
    old.auth_at = Instant::now();
    assert!(matches!(
        old.next_frame().await,
        Err(Finish::Control(Terminal::TimelineReset))
    ));
    let expired = fixture.stream(&token, Some(&cursor)).await;
    let mut body = AgentBody::new(expired);
    let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(frame_value(&frame, "reset")["reason"], "history_changed");
    assert_eq!(frame_cursor(&frame), None);
    assert!(body.frame().await.is_none());

    let mut fresh = fixture.stream(&token, None).await;
    open_preview(&mut fresh).await;
    assert_eq!(fresh.safe, reset);

    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    old.auth_at = Instant::now();
    assert!(matches!(
        old.next_frame().await,
        Err(Finish::Control(Terminal::AccessRevoked))
    ));
}

#[tokio::test]
async fn session_stream_reports_revocation_after_releasing_the_subscription() {
    let fixture = Fixture::new().await;
    let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
    let (_, watermark) = fixture.store.session_watermark(
        established(&principal), &fixture.session,
    ).await.unwrap();
    let cursor = SessionCursor::encode(PRODUCT, &fixture.session, AGENT, watermark);
    let cursor = SessionCursor::parse(&cursor, PRODUCT, &fixture.session, AGENT).unwrap();
    let mut stream = fixture.attach(principal, cursor, watermark).await;
    let opening = stream.next_frame().await.unwrap();
    assert_eq!(frame_value(&opening, "live_snapshot")["items"], json!([]));

    let revision = fixture.send(&stream.principal, "protected").await;
    fixture.change_product("UPDATE products SET product_auth_version = 2 WHERE id = ?1");
    fixture.bus.committed(fixture.target(), revision);
    let old_position = stream.position.clone();
    let mut body = AgentBody::new(stream);
    let bytes = body.frame().await.expect("session close frame").unwrap().into_data().unwrap();
    assert_eq!(bytes, b"event: closed\ndata: {\"reason\":\"access_revoked\"}\n\n".as_slice());
    assert!(!fixture.bus.has_watch(fixture.target()).await.unwrap());
    assert!(body.frame().await.is_none());
    // The closed connection's position is not resumed by a later subscriber: the bus hands a
    // fresh subscription its own tail cursor (`subscribe` takes no position to resume from).
    let subscription = fixture.bus.subscribe(fixture.target()).await.unwrap();
    assert_ne!(subscription.start, old_position);
}

#[tokio::test]
async fn established_stream_uses_original_versions_after_jwt_expiry() {
    let fixture = Fixture::new().await;
    // A token that is valid while the stream opens and expires shortly after. It cannot be
    // issued already expired: `fixture.stream` authenticates it (and unwraps), and `validate`
    // refuses `exp <= now`, so `iat < exp` with a short positive `ttl` is the smallest token
    // that still lets the stream be established. The store reads the wall clock
    // (`unixepoch('subsec')`), not the test clock, so expiry is a real wait — but it is a
    // precondition of this case, not its subject: the subject is that the established stream
    // keeps its pinned versions once the token has expired. So expiry is polled (an
    // in-process check every 10 ms) rather than assumed after a fixed sleep.
    let token = headers(0.5);
    let mut stream = fixture.stream(&token, None).await;
    open_preview(&mut stream).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while authenticate_product(&fixture.store, &token).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the token must expire while the stream is established");
    assert!(authenticate_product(&fixture.store, &token).await.is_err());
    stream.auth_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
    fixture.change_product("UPDATE products SET status = 'disabled' WHERE id = ?1");
    stream.auth_at = Instant::now();
    assert!(matches!(
        stream.next_frame().await,
        Err(Finish::Control(Terminal::AccessRevoked))
    ));
}

// @scenario live-snapshot-failure-signaling@0ef0938cbf37ff9f
#[tokio::test]
async fn live_snapshot_failure_closes_without_replacing_the_document() {
    use crate::message_bus::{BusError, BusFuture, Hint, HintReader, PublishOutcome};

    struct UnreadableLive(LocalObservation);

    impl MessageBus for UnreadableLive {
        fn subscribe<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, ObservationSubscription> {
            self.0.subscribe(target)
        }

        fn observation_snapshot<'a>(&'a self, _: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
            Box::pin(std::future::ready(Err(BusError::LiveUnavailable)))
        }

        fn publish_observation<'a>(&'a self, target: Target<'a>, event: ObservationEvent) -> BusFuture<'a, PublishOutcome> {
            self.0.publish_observation(target, event)
        }

        fn subscribe_hints(&self) -> BusFuture<'_, Box<dyn HintReader>> {
            self.0.subscribe_hints()
        }

        fn publish_hint(&self, hint: Hint) -> BusFuture<'_, PublishOutcome> {
            self.0.publish_hint(hint)
        }

        fn ready(&self) -> BusFuture<'_, bool> {
            self.0.ready()
        }

        fn close(&self) {
            self.0.close();
        }
    }

    let fixture = Fixture::new().await;
    let token = headers(60.0);
    let mut opening = fixture.stream(&token, None).await;
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture.bus.activate_live(target, &challenge, "fixture-lease").await.unwrap();
    let key = "live:fixture-run:1:attempt";
    fixture.bus.publish_observation(target, ObservationEvent::Live(LiveMutation {
        binding: binding.clone(),
        run_id: "fixture-run".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Put {
            item: LiveItem {
                key: key.into(),
                run_id: "fixture-run".into(),
                step: 1,
                started_at: 1.0,
                details: LiveKind::ModelAttempt { attempt: 1 },
            },
        }),
    })).await.unwrap();
    let displayed = open_preview(&mut opening).await;
    assert_eq!(displayed["items"][0]["item_id"], key);
    assert_eq!(displayed["items"][0]["attempt"], 1);

    let cursor = opening.session_feed.cursor.at(opening.safe);
    let mut replacement = fixture.stream(&token, Some(&cursor)).await;
    replacement.bus = Arc::new(UnreadableLive(fixture.bus.clone()));
    let mut body = AgentBody::new(replacement);
    let failure = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(frame_value(&failure, "closed")["reason"], "stream_unavailable");
    assert_eq!(frame_cursor(&failure), None);
    assert!(body.frame().await.is_none());

    fixture.bus.publish_observation(target, ObservationEvent::Live(LiveMutation {
        binding,
        run_id: "fixture-run".into(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Remove { keys: vec![key.into()] }),
    })).await.unwrap();
    let mut recovered = fixture.stream(&token, Some(&cursor)).await;
    assert_eq!(open_preview(&mut recovered).await["items"], json!([]));
    assert_eq!(recovered.safe, opening.safe);
}

#[test]
fn distinguishes_large_state_from_a_lagged_delta() {
    assert!(matches!(
        store_result::<()>(Ok(Err(ObserveError::FrameTooLarge))),
        Err(Finish::Control(Terminal::FrameTooLarge))
    ));
    assert!(matches!(
        store_result::<()>(Ok(Err(ObserveError::ChangeLimitExceeded))),
        Err(Finish::Control(Terminal::SlowConsumer))
    ));
}

#[tokio::test]
// @scenario event-pipe-cursor-recovery@fc2436095399003f
async fn refuses_a_hint_the_store_does_not_confirm() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let position = stream.position.clone();
    let safe = stream.safe;
    fixture.bus.committed(fixture.target(), safe + 2);
    assert!(matches!(
        stream.next_frame().await,
        Err(Finish::Control(Terminal::StreamUnavailable))
    ));
    assert_eq!(stream.safe, safe);
    assert_eq!(stream.position, position);
}

// @proves SV-03
// @scenario event-pipe-cursor-recovery@fc2436095399003f
#[tokio::test]
async fn a_truncated_pipe_position_backfills_from_the_store_on_the_same_connection() {
    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let safe = stream.safe;
    let lost = stream.position.clone();

    // Continuous live traffic rolls the bounded local retention window past the
    // connection's position while it is not polling (SV-13: heavy model output).
    // No durable commit happened, so the store backlog stays at the safe revision
    // and SV-03 recovers this connection instead of reporting a slow consumer.
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, "fixture-lease")
        .await
        .unwrap();
    let key = "live:recovered-run:1:attempt";
    let put = |attempt| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "recovered-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: key.into(),
                    run_id: "recovered-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt },
                },
            }),
        })
    };
    for attempt in 1..=256u64 {
        fixture.bus.publish_observation(target, put(attempt)).await.unwrap();
    }

    let recovered = open_preview(&mut stream).await;
    assert_eq!(stream.safe, safe);
    assert_eq!(recovered["items"][0]["item_id"], key);
    assert_eq!(recovered["items"][0]["attempt"], 256);
    assert_ne!(stream.position, lost);

    // The re-anchored pipeline keeps delivering subsequent durable records.
    let resumed = fixture.send(&stream.principal, "after-truncation").await;
    fixture.bus.committed(fixture.target(), resumed);
    next_update(&mut stream, resumed).await;
    assert_eq!(stream.safe, resumed);

    // Live traffic flows through the fresh reader too.
    fixture.bus.publish_observation(target, put(257)).await.unwrap();
    let live = frame_value(&stream.next_frame().await.unwrap(), "live");
    let item = &live["op"]["put"]["item"];
    assert_eq!(item["item_id"], key);
    assert_eq!(item["attempt"], 257);
}

/// Register children of the main agent directly in the committed directory, and
/// declare the display label of their definition on the parent's configuration.
fn register_children(fixture: &Fixture, change_rev: i64, children: &[(&str, &str, &str, &str, i64)]) {
    let config = json!({"model": {"id": "fixture", "name": "fixture", "provider": "openai_chat"},
        "subagents": [{"name": "reader", "label": "Reader"}]});
    let mut connection = rusqlite::Connection::open(fixture.directory.path().join("engine.db")).unwrap();
    let tx = connection.transaction().unwrap();
    tx.execute(
        "UPDATE view_agent SET config = ?1 WHERE session_id = ?2 AND agent_id = ?3",
        rusqlite::params![config.to_string(), fixture.session, AGENT],
    ).unwrap();
    for &(agent_id, parent_call_id, creation_state, status, agent_rev) in children {
        let created = creation_state == "created";
        tx.execute(
            "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
                                    definition_name, task_title, creation_state, status, run_id,
                                    started_at, last_title, folded_through, rev, agent_rev, inbox_rev, subagent_change_rev)
             VALUES (?1, ?2, ?3, ?4, ?5, 'reader', 'Fixture task', ?6, ?7, ?8, ?9, ?10, 1, ?11, ?11, 0, ?12)",
            rusqlite::params![
                fixture.session, agent_id, PRODUCT, AGENT, parent_call_id, creation_state, status,
                created.then_some("run-1"), created.then_some(10.0), created.then_some("Fixture task"),
                agent_rev, change_rev,
            ],
        ).unwrap();
    }
    tx.commit().unwrap();
}

#[tokio::test]
async fn long_subagent_directory_opens_with_active_children_and_pages_history() {
    use anywhere_engine_store::store::observe::DEFAULT_SUBAGENT_PAGE;

    let fixture = Fixture::new().await;
    let auth = headers(60.0);
    let mut stream = fixture.stream(&auth, None).await;
    open_preview(&mut stream).await;
    let revision = fixture.send(&stream.principal, "long-directory").await;
    register_children(&fixture, revision, &[("z-active", "active-call", "created", "running", 1)]);
    let db = rusqlite::Connection::open(fixture.directory.path().join("engine.db")).unwrap();
    db.execute(
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM n WHERE i < 299)
         INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id, parent_call_id,
             definition_name, creation_state, status, last_outcome, folded_through, rev, agent_rev, inbox_rev)
         SELECT ?1, printf('child-%03d', i), ?2, ?3, printf('call-%03d', i),
             'reader', 'created', 'idle', 'completed', 1, 1, 1, 0 FROM n",
        rusqlite::params![fixture.session, PRODUCT, AGENT],
    ).unwrap();
    let product = stream.principal.product_source();
    let target = SessionObservationTarget { session_id: &fixture.session, agent_id: Some(AGENT) };
    let SessionHistoryRead::Page { page, .. } =
        fixture.store.session_observation_history(product, target, 20, 3, None).await.unwrap()
    else { panic!("expected session opening") };
    let mut opening = page.opening.unwrap();
    let cursor = opening.subagents_after.take().expect("older children remain");
    assert_eq!(cursor.after_agent_id, "child-063");
    let snapshot = opening.into_snapshot(&fixture.session);
    let rows = snapshot["subagents"].as_array().unwrap();
    assert_eq!(rows.len(), DEFAULT_SUBAGENT_PAGE + 1);
    assert_eq!(rows.last().unwrap()["agent_id"], "z-active");
    assert_eq!(snapshot["status_summary"]["working"], true);
    let second = fixture.store.session_subagents(product, &fixture.session, 2, Some(cursor))
        .await.unwrap().unwrap();
    let ids: Vec<_> = second.items.iter().map(|row| row.agent_id.as_str()).collect();
    assert_eq!(ids, ["child-064", "child-065"]);

    let catch_up = fixture.store.timeline_changes(
        established(&stream.principal), fixture.store_target(), Some(RevisionFloor::AttachAfter(revision)),
    ).await.unwrap();
    assert_eq!(catch_up.subagents.items.len(), 1);
    assert_eq!(catch_up.subagents.items[0].agent_id, "z-active");
    let (_, update) = catch_up.into_resume_update(&fixture.session, revision, &Value::Null);
    assert_eq!(update["subagent_changes"]["upsert"], json!([]));
    assert_eq!(update["snapshot"]["status_summary"]["working"], true);
}

// @proves SV-10 SA-06 CF-11 V-20
// @scenario list-subagents-committed-directory@b95852b368679400
#[tokio::test]
async fn the_opening_snapshot_and_committed_batches_carry_the_subagent_directory() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let auth = headers(60.0);
    // The connection is already open, so every delivery below is an incremental frame.
    let mut stream = fixture.stream(&auth, None).await;
    open_preview(&mut stream).await;
    assert_eq!(fixture.opening(&stream.principal).await["subagents"], json!([]));

    let before = stream.safe;
    // One child is created and running; the other is an accepted dispatch whose
    // `session.created` is not written yet (V-20), and therefore still carries revision 0.
    let after = fixture.send(&stream.principal, "after-children").await;
    register_children(&fixture, after, &[
        ("c-child", "call-77", "created", "running", 7),
        ("c-pending", "call-88", "dispatched", "idle", 0),
    ]);
    fixture.bus.committed(fixture.target(), after);

    // SV-10: rows added after the stream baseline appear once at the parent's revision.
    let update = next_update(&mut stream, after).await;
    let snapshot = &update["snapshot"];
    assert_eq!(snapshot["subagents_rev"], after);
    assert_eq!(snapshot["subagents"], json!([]));
    let items = update["subagent_changes"]["upsert"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{snapshot}");
    let child = items.iter().find(|item| item["agent_id"] == "c-child").expect("registered child");
    assert_eq!(child["parent_call_id"], "call-77");
    assert_eq!(child["status"], "running");
    assert_eq!(child["run_id"], "run-1");
    assert_eq!(child["name"], "reader");
    // CF-11: the label comes from the parent's current configuration, not the row.
    assert_eq!(child["label"], "Reader");
    assert_eq!(child["started_at"], 10.0);
    assert_eq!(child["last_title"], "Fixture task");
    let pending = items.iter().find(|item| item["agent_id"] == "c-pending").expect("unregistered dispatch");
    assert_eq!(pending["status"], "dispatched");
    assert_eq!(pending["parent_call_id"], "call-88");
    assert_eq!(pending["run_id"], Value::Null);
    // The accepted dispatch already names its definition (SA-06) and resolves its label.
    assert_eq!(pending["name"], "reader");
    assert_eq!(pending["label"], "Reader");
    // The main agent is never a row of its own directory.
    assert!(items.iter().all(|item| item["agent_id"] != AGENT));

    // The published batch and the store read carry the same rows.
    let batch = fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), before, after).await.unwrap();
    let envelope = serde_json::to_value(ObservationRecord::DocsBatch(Arc::new(batch))).unwrap();
    let published = envelope["docs"]["subagents"].clone();
    assert_eq!(published, json!(items.iter().map(|item| json!({"rev": after, "item": item})).collect::<Vec<_>>()));
    let opening = fixture.opening(&stream.principal).await;
    assert_eq!(opening["subagents"], update["subagent_changes"]["upsert"]);
    assert_eq!(opening["subagents_rev"], after);

    let connection = rusqlite::Connection::open(fixture.directory.path().join("engine.db")).unwrap();
    let after_title = fixture.send(&stream.principal, "after-child-title").await;
    assert_eq!(connection.execute(
        "UPDATE view_agent SET last_title = 'Refreshed task', subagent_change_rev = ?2 WHERE session_id = ?1 AND agent_id = 'c-child'",
        rusqlite::params![fixture.session, after_title],
    ).unwrap(), 1);
    fixture.bus.committed(fixture.target(), after_title);
    let update = next_update(&mut stream, after_title).await;
    assert_eq!(update["snapshot"]["subagents"], json!([]));
    assert_eq!(update["subagent_changes"]["remove"], json!([]));
    let [changed] = update["subagent_changes"]["upsert"].as_array().unwrap().as_slice()
        else { panic!("one child changed") };
    assert_eq!(changed["agent_id"], "c-child");
    assert_eq!(changed["last_title"], "Refreshed task");
}

// @proves SV-10 V-20
// An accepted dispatch that is not registered yet carries revision 0 on its own row.
// It is still a directory: the directory is versioned by the main agent's revision,
// which the dispatch row raised, so the next incremental batch carries the row. An
// opening snapshot lists it too.
#[tokio::test]
async fn an_unregistered_dispatch_alone_is_carried_by_the_next_incremental_batch() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;
    let fixture = Fixture::new().await;
    let auth = headers(60.0);
    let mut stream = fixture.stream(&auth, None).await;
    open_preview(&mut stream).await;
    let before = stream.safe;
    let after = fixture.send(&stream.principal, "after-dispatch").await;
    register_children(&fixture, after, &[("c-pending", "call-88", "dispatched", "idle", 0)]);

    let batch = fixture.store.committed_docs(fixture.target().product_id, fixture.store_target(), before, after).await.unwrap();
    let envelope = serde_json::to_value(ObservationRecord::DocsBatch(Arc::new(batch))).unwrap();
    let directory = &envelope["docs"]["subagents"];
    assert_eq!(directory[0]["rev"], after, "versioned by the main agent's revision, not by the row's own 0");
    assert_eq!(directory.as_array().unwrap().len(), 1);
    assert_eq!(directory[0]["item"]["agent_id"], "c-pending");
    assert_eq!(directory[0]["item"]["parent_call_id"], "call-88");
    assert_eq!(directory[0]["item"]["status"], "dispatched");
    // A committed batch is incremental: it is not a snapshot and carries no `live`.
    assert!(envelope["docs"].get("live").is_none());

    // The main agent's connection, already open, receives it as an incremental frame.
    fixture.bus.committed(fixture.target(), after);
    let update = next_update(&mut stream, after).await;
    assert_eq!(update["snapshot"]["subagents_rev"], after);
    assert_eq!(update["snapshot"]["subagents"], json!([]));
    assert_eq!(update["subagent_changes"]["upsert"], json!([directory[0]["item"]]));
    assert!(update["upsert_items"].as_array().is_none_or(Vec::is_empty));

    let opening = fixture.opening(&stream.principal).await;
    assert_eq!(opening["subagents"], json!([directory[0]["item"]]));
}

// @proves SV-10
// @scenario list-subagents-committed-directory@b95852b368679400
// The main agent's connection is open. A subagent is dispatched, registered and
// started through the real Store write path, and each of those commits reaches
// that connection as an incremental frame carrying the directory, with no
// timeline change of the main agent's own. This is the whole SV-10 chain: the
// child's commit raises the parent's revision in its transaction, the committer
// appends it to the parent's pipe, and the parent's reader delivers the batch.
#[tokio::test]
async fn a_subagents_commits_reach_the_open_main_agent_connection_as_incremental_frames() {
    check_subagent_start(false).await;
}

#[tokio::test]
async fn a_subagents_failed_start_reaches_the_parent_before_result_delivery() {
    check_subagent_start(true).await;
}

async fn check_subagent_start(fail_start: bool) {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, CrossAgentDeliveryStore, DeliveryCommitStore, DeliveryEffect,
        BoundaryIntake, MessageAdmission, OpenRunMode, RunOpening, RunWriteGuard, StartIntake, ToolDelivery, ToolDeliveryAction,
    };
    use crate::bus_publication::Publications;
    use crate::committed_docs::CommitCue;

    let fixture = Fixture::new().await;
    let bus: Arc<dyn MessageBus> = Arc::new(fixture.bus.clone());
    let (publications, workers) =
        Publications::start(fixture.store.clone(), bus.clone(), fixture.stop.subscribe());

    // The main agent's connection, opened before anything is dispatched.
    let auth = headers(60.0);
    let mut main = fixture.stream(&auth, None).await;
    open_preview(&mut main).await;
    assert_eq!(fixture.opening(&main.principal).await["subagents"], json!([]));

    // The main agent opens a Run and dispatches one subagent.
    let config = json!({"model": {"id": "fixture", "name": "fixture", "provider": "openai_chat"},
        "subagents": [{"name": "reader", "label": "Reader"}]});
    fixture.store.submit_pending_message(PreparedUserMessage {
        product: main.principal.product_source(), session_id: &fixture.session, agent_id: AGENT,
        request_id: "input", body: "dispatch a reader", title: None,
        config: &pending_config(config.as_object().unwrap()), metadata: None,
    }).await.unwrap();
    let main_lease = fixture.store.acquire_lease(&fixture.session, AGENT, "main-node").await.unwrap().unwrap().token;
    let opened = fixture.store.open_run(&fixture.session, AGENT, "main-run", &main_lease).await.unwrap().unwrap();
    // `ObservedStore` announces an opened Run too. Without it the connection is one
    // revision behind the next batch and correctly falls back to a whole snapshot.
    publications.observe(fixture.target(), ObservationEvent::Docs { revision: i64::try_from(opened.snapshot.version.revision).unwrap() });
    next_update(&mut main, i64::try_from(opened.snapshot.version.revision).unwrap()).await;
    let row = |kind, key: &str, content: Value| RunCommitRow {
        kind, source_key: key.into(), content: content.as_object().unwrap().clone(),
    };
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), agent_name: None, title: Some("Read the fixture".into()),
        task: "Read the fixture".into(), config: json!({}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
    });
    let RunCommitOutcome::Committed { previous, version, .. } = fixture.store.commit_run_with_delivery(
        RunCommit {
            product_id: PRODUCT,
            session_id: &fixture.session, agent_id: AGENT, run_id: "main-run", lease: &main_lease,
            expected: opened.snapshot.version,
            rows: &[
                row(RunRowKind::StepStarted, "step", json!({})),
                row(RunRowKind::ModelCall, "model", json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "", "tool_calls": [
                        {"id": "call-1", "name": "DispatchSubagent", "arguments": {}}]},
                })),
                row(RunRowKind::ToolDispatched, "dispatch", json!({
                    "call_id": "call-1", "arguments": {}, "allow_basis": {}})),
            ],
        },
        ToolDelivery { dispatch_source_key: "dispatch", action: &action },
        RunWriteGuard::unrestricted(),
    ).await.unwrap() else {
        panic!("the dispatch commits")
    };
    // Moment 1: the dispatch row is the main agent's own commit, announced on its
    // own pipe as every commit of the main agent is.
    publications.committed(fixture.target(), CommitCue::from_receipt(previous, version).unwrap());
    let first = i64::try_from(version.revision).unwrap();
    let dispatched = next_update(&mut main, first).await;
    let snapshot = &dispatched["snapshot"];
    assert_eq!(snapshot["subagents_rev"], first);
    let [child] = dispatched["subagent_changes"]["upsert"].as_array().unwrap().as_slice()
        else { panic!("expected one child") };
    assert_eq!(child["status"], "dispatched");
    assert_eq!(child["parent_call_id"], "call-1");
    assert_eq!(child["label"], "Reader");
    let child = child["agent_id"].as_str().unwrap().to_owned();

    // Moment 2: the delivery pump registers the child (`session.created`).
    let due = fixture.store.due_deliveries(fixture.store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one real child delivery") };
    let claim = fixture.store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { inbox: Some(inbox), .. } =
        fixture.store.apply_delivery(&claim, "delivery-node").await.unwrap()
    else {
        panic!("the delivery creates the child")
    };
    publications.parent(Target { agent_id: &child, ..fixture.target() }, None);
    let second = fixture.store.observation_watermark(established(&main.principal), fixture.store_target()).await.unwrap();
    let registered = next_update(&mut main, second).await;
    assert!(registered["upsert_items"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(registered["snapshot"]["subagents_rev"], second);
    assert_eq!(registered["subagent_changes"]["upsert"][0]["status"], "idle");
    assert_eq!(registered["subagent_changes"]["upsert"][0]["agent_id"], child.as_str());

    // Moment 3: the subagent starts a Run.
    let child_lease = fixture.store.acquire_lease(&fixture.session, &child, "child-node").await.unwrap().unwrap().token;
    // Exercise the production path. A direct call to publications.parent here
    // would hide a missing startup notification behind periodic SQL catch-up.
    let mut pipe = fixture.bus.subscribe(fixture.target()).await.unwrap();
    let live = crate::run_live::RunLive::start(fixture.store.clone(), bus, fixture.stop.subscribe());
    let observed = crate::observed_store::ObservedStore {
        inner: &fixture.store, product_id: PRODUCT, publications: &publications,
        secrets: None, model_tools: None, trace: None, agent_role: &OnceLock::new(),
        retirements: &crate::maintenance::ProgressRetirements::detached(),
        delivery_wake: &crate::maintenance::DeliveryWake::detached(),
        background_process_wake: &crate::maintenance::background_process::BackgroundProcessWake::detached(),
        live: &live, stop: &crate::scheduler::StopSignal::new(watch::channel(None).0),
    };
    if fail_start {
        let MessageAdmission::Delivered(input) = inbox.admission else { panic!("new task") };
        let start = StartIntake {
            trigger_arrival: input.arrival,
            boundary: BoundaryIntake {
                arrivals: [input.arrival].into(), injections: Vec::new(), applied: Vec::new(),
                terminal: Some(row(RunRowKind::RunEnded, "start-failed", json!({
                    "outcome": "failed", "stop_reason": {"kind": "failed", "text": "fixture failure"},
                    "message": {"role": "system_reminder", "kind": "run_failed", "content": "fixture failure"},
                }))),
            },
        };
        let result = observed.open_run_in_mode(&fixture.session, &child, "child-run", &child_lease,
            OpenRunMode::Frozen(start), RunWriteGuard::unrestricted()).await.unwrap();
        assert!(matches!(result, RunOpening::FailedStart(receipt) if receipt.result_delivery_queued));
    } else {
        observed.open_run(&fixture.session, &child, "child-run", &child_lease).await.unwrap().unwrap();
    }
    live.join().await;
    drop(publications);
    workers.join().await.unwrap();
    let third = fixture.store.observation_watermark(established(&main.principal), fixture.store_target()).await.unwrap();
    let ObservationRead::Event { event: ObservationRecord::DocsBatch(batch), .. } =
        timeout(Duration::from_secs(5), pipe.reader.next(&pipe.start)).await.unwrap().unwrap()
    else { panic!("child start must publish its parent directory change") };
    assert_eq!((batch.coverage().from_rev, batch.coverage().to_rev), (second, third));
    let started = next_update(&mut main, third).await;
    assert!(started["upsert_items"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(started["snapshot"]["subagents_rev"], third);
    if fail_start {
        assert_eq!(started["subagent_changes"]["upsert"][0]["last_outcome"], "failed");
        assert_eq!(third, second + 1);
        return;
    }
    assert_eq!(started["subagent_changes"]["upsert"][0]["status"], "running");
    assert_eq!(started["subagent_changes"]["upsert"][0]["run_id"], "child-run");
    assert!(started["subagent_changes"]["upsert"][0]["started_at"].is_number());
    assert!(first < second && second < third);
}

/// S1 (A-round): catch-up read an authorized snapshot and then waited on the shared usage
/// projection pool (semaphore plus blocking compute) before delivering. A product revoked
/// during that wait still received the frame built from the authorized snapshot.
///
/// The estimate wait is now bounded, and authorization and the history generation are
/// revalidated after the frame is assembled and before any of it becomes stream state.
/// Every projection permit is held here so the estimate is genuinely parked on the pool; the
/// product is revoked inside that window; and no live/update frame may be delivered. The
/// positive control parks the estimate the same way without a revoke and must deliver.
// @proves SV-01 SV-03
// @scenario event-pipe-cursor-recovery@fc2436095399003f
#[tokio::test]
async fn revoking_during_the_catch_up_estimate_wait_delivers_no_frame() {
    use crate::observe::usage::pool;

    for revoke in [true, false] {
        let fixture = Fixture::new().await;
        let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
        // The agent's effective configuration is frozen when a Run opens, and a `context` block
        // is what gives its observation a usage summary. Without an opened Run the agent has no
        // configuration at all, so the catch-up would never reach the estimate wait.
        let context_config = json!({
            "model": {"id": "fixture", "name": "fixture", "provider": "openai_chat"},
            "context": {"window": 4096, "trigger_ratio": 0.8},
        });
        fixture.send_with_config(&principal, "context-config", &context_config).await;
        let lease = fixture.store.acquire_lease(&fixture.session, AGENT, "estimate-window").await.unwrap().unwrap().token;
        fixture.store.open_run(&fixture.session, AGENT, "estimate-window-run", &lease).await.unwrap().unwrap();
        let mut stream = fixture.stream(&headers(60.0), None).await;
        open_preview(&mut stream).await;
        let safe = stream.safe;
        let snapshot_before = stream.session_feed.snapshot.clone();
        // The observation of this agent must actually carry a projection, or the test would
        // pass vacuously without ever entering the window it claims to close.
        let projection_present = {
            let snapshot = fixture.store.timeline_changes(
                established(&stream.principal), fixture.store_target(),
                Some(RevisionFloor::ResumeAfter(stream.safe)),
            ).await.unwrap();
            snapshot.agent.context_usage.is_some()
        };
        assert!(projection_present, "the fixture must attach a context projection to the agent");
        // A durable commit this connection was not told about. The periodic watermark
        // reconciliation turns it into a Store catch-up, which is the path under test.
        let revision = fixture.send_with_config(&stream.principal, "estimate-window-input", &context_config).await;

        // Park the estimate: with every permit of this stream's own pool held, `agent_within`
        // can only wait on it. The pool belongs to this task scope alone, so no other test's
        // estimate is delayed by it and no other test can release it.
        let (private, held) = pool::Pool::exhausted();
        assert!(private.is_exhausted(), "the estimate must be parked on an exhausted pool");
        // Register the arrival before driving the stream so the signal cannot be missed. The
        // signal is this pool's own: it is told only by an estimate that reaches this pool.
        let arriving = private.arriving().wait();
        tokio::pin!(arriving);

        stream.watermark_at = Instant::now();
        stream.heartbeat_at = Instant::now();
        // The first tick notices the gap without reading the Store.
        assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
        assert!(stream.behind_once);

        // The second tick enters catch_up and stops inside the estimate wait. Hold the
        // frame future across the arrival so the parked estimate is observed directly.
        stream.watermark_at = Instant::now();
        // Scope the frame future so it releases `stream` once the outcome is in hand, and
        // drive it on this pool: the estimate it starts waits there and announces its arrival.
        let outcome = pool::driving(private.clone(), async {
            let frame = stream.next_frame();
            tokio::pin!(frame);
            let reached = tokio::select! {
                biased;
                () = &mut arriving => true,
                outcome = &mut frame => panic!("the catch-up finished without waiting on the pool: {outcome:?}"),
            };
            assert!(reached);
            // The estimate is parked now, which is exactly the window the fix closes.
            if revoke {
                fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
            }
            // Release the pool so the estimate completes and the revalidation runs.
            drop(held);
            tokio::time::timeout(SNAPSHOT_BUDGET + Duration::from_secs(5), &mut frame)
                .await
                .expect("the bounded estimate wait must not hang the stream")
        }).await;

        if revoke {
            assert!(
                matches!(outcome, Err(Finish::Control(Terminal::AccessRevoked))),
                "no frame built from the pre-revoke snapshot may be delivered: {outcome:?}"
            );
            // The rejected frame left no trace in the stream state.
            assert_eq!(stream.safe, safe);
            assert!(stream.session_feed.pending.is_none());
            assert_eq!(stream.session_feed.snapshot, snapshot_before, "the revoked snapshot was not installed");
        } else {
            let bytes = outcome.expect("the control delivers its catch-up update");
            let update = frame_value(&bytes, "update");
            assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "estimate-window-input");
            assert_eq!(frame_cursor(&bytes), Some(stream.session_feed.cursor.at(revision).as_str()));
            assert_eq!(stream.safe, revision);
        }
    }
}


/// S1 (bounded estimate): the usage estimate is presentation metadata. When the shared
/// projection pool stays busy past the snapshot budget, the catch-up must still deliver the
/// authorized snapshot — without an estimate — instead of holding the frame open or closing
/// the stream.
///
/// Every permit of the stream's own projection pool is held for the whole catch-up, so
/// `agent_within` can only run into its deadline. The frame is then the real update at the committed revision, the stream
/// advanced to it, and the agent's context usage says the projection was unavailable rather
/// than naming a number nobody computed.
// @proves SV-01 SV-03
// @scenario event-pipe-cursor-recovery@fc2436095399003f
// The clock is paused: the snapshot budget is spent in virtual time, so the pool is held for
// a few milliseconds of real time rather than for the whole budget. The pool held here is
// this stream's own, so the estimates of every test running beside it are never stalled.
#[tokio::test(start_paused = true)]
async fn an_estimate_that_outlives_the_snapshot_budget_delivers_the_snapshot_without_it() {
    use crate::observe::usage::pool;

    let fixture = Fixture::new().await;
    let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
    let context_config = json!({
        "model": {"id": "fixture", "name": "fixture", "provider": "openai_chat"},
        "context": {"window": 4096, "trigger_ratio": 0.8},
    });
    fixture.send_with_config(&principal, "context-config", &context_config).await;
    let lease = fixture.store.acquire_lease(&fixture.session, AGENT, "estimate-timeout").await.unwrap().unwrap().token;
    fixture.store.open_run(&fixture.session, AGENT, "estimate-timeout-run", &lease).await.unwrap().unwrap();
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let safe = stream.safe;
    // The control: with the pool free, the same catch-up does carry a computed estimate, so
    // the case below proves a degradation and not a fixture that never had a projection.
    // The observation must carry a usage summary with a projection, or no catch-up would
    // ever reach the estimate wait and the case below would pass without testing anything.
    let read = || fixture.store.timeline_changes(
        established(&principal), fixture.store_target(),
        Some(RevisionFloor::ResumeAfter(safe)),
    );
    let free = read().await.unwrap();
    let usage = |agent: anywhere_engine_store::store::observe::AgentSnapshot| {
        agent.into_json(false)["context_usage"].clone()
    };
    let bare = usage(free.agent);
    assert_eq!(bare["reason"], "projection_unavailable", "{bare}");
    assert_eq!(bare["window"], 4096, "{bare}");
    let mut free = read().await.unwrap();
    crate::observe::usage::agent(&mut free.agent).await;
    let estimated = usage(free.agent);
    assert!(
        estimated["used"].as_u64().is_some() && estimated["reason"].is_null(),
        "with the pool free the same read yields a computed estimate: {estimated}"
    );

    let revision = fixture.send_with_config(&stream.principal, "estimate-timeout-input", &context_config).await;
    let (private, held) = pool::Pool::exhausted();
    assert!(private.is_exhausted(), "the estimate can only wait on an exhausted pool");
    stream.watermark_at = Instant::now();
    stream.heartbeat_at = Instant::now();
    assert_eq!(stream.next_frame().await.unwrap(), b": ping\n\n".as_slice());
    assert!(stream.behind_once);
    stream.watermark_at = Instant::now();

    // The estimate waits only for the remaining snapshot budget, then gives up. On the paused
    // clock that is the whole budget of virtual time and an instant of real time.
    let started = Instant::now();
    let bytes = tokio::time::timeout(
        SNAPSHOT_BUDGET + Duration::from_secs(5),
        pool::driving(private, stream.next_frame()),
    )
    .await
    .expect("the estimate wait is bounded by the snapshot budget")
    .expect("a busy projection pool never closes the stream");
    assert!(started.elapsed() >= SNAPSHOT_BUDGET, "the wait really ran to the budget");
    // Release the pool before anything else, so the stream's later catch-ups estimate again.
    drop(held);

    let update = frame_value(&bytes, "update");
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], "estimate-timeout-input");
    assert_eq!(frame_cursor(&bytes), Some(stream.session_feed.cursor.at(revision).as_str()));
    assert_eq!(stream.safe, revision, "the authorized snapshot was delivered and the stream advanced");
    assert!(stream.safe > safe);
    let usage = &update["snapshot"]["agents"][0]["context_usage"];
    assert_eq!(
        (usage["used"].is_null(), usage["basis"].as_str(), usage["complete"].as_bool(), usage["reason"].as_str()),
        (true, Some("estimate"), Some(false), Some("projection_unavailable")),
        "no estimate was computed, and the snapshot says so: {usage}"
    );
    assert!(usage["window"].as_u64().is_some() && usage["compact_at"].as_u64().is_some(), "{usage}");

    // The estimate exhausted the old snapshot's budget, but a fresh database
    // check just authorized this frame. A heartbeat is not a business frame
    // and must not immediately trigger another idle check. A key rotation
    // makes any such extra read observable without adding a Store test hook.
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    stream.heartbeat_at = Instant::now();
    let heartbeat = stream.next_frame().await;
    assert!(
        matches!(&heartbeat, Ok(bytes) if bytes == b": ping\n\n".as_slice()),
        "the completed catch-up should not leave an already expired idle deadline: {heartbeat:?}"
    );
    fixture.change_product("UPDATE products SET product_key_version = 1 WHERE id = ?1");

    // The pool is free again: the next catch-up carries a real estimate once more. The commit
    // is announced on the bus, so the stream catches up at once instead of at its next
    // periodic watermark poll (which the paused clock would otherwise have to advance to).
    let later = fixture.send_with_config(&stream.principal, "after-the-pool-freed", &context_config).await;
    fixture.bus.committed(fixture.target(), later);
    let update = next_update(&mut stream, later).await;
    let usage = &update["snapshot"]["agents"][0]["context_usage"];
    assert!(usage["reason"].is_null(), "the degradation is per frame, not sticky: {usage}");

    // A business frame must still observe a revocation before the new idle
    // deadline. Intentionally publish a committed batch, not a refresh/timer.
    let next = fixture.send(&stream.principal, "after-catch-up-revoked").await;
    let batch = anywhere_engine_store::store::observe::docs::CommittedDocsStore::committed_docs(
        &fixture.store, PRODUCT, fixture.store_target(), stream.safe, next,
    ).await.unwrap();
    fixture.change_product("UPDATE products SET product_key_version = 2 WHERE id = ?1");
    fixture.bus.publish_observation(
        fixture.target(), ObservationEvent::DocsBatch(Arc::new(batch)),
    ).await.unwrap();
    assert!(matches!(
        stream.next_frame().await,
        Err(Finish::Control(Terminal::AccessRevoked))
    ));
    assert_eq!(stream.safe, later);
}

/// S3 (A-round): a connection whose pipe position was trimmed recovered by opening a fresh
/// subscription. At the 256-observer cap that is refused, so a healthy connection was closed
/// as `stream_unavailable` although it already held a slot. Recovery now relocates inside the
/// existing subscription, so the same connection backfills from the Store at full capacity.
// @proves SV-03
// @scenario event-pipe-cursor-recovery@fc2436095399003f
// @scenario terminal-live-retirement-recovery@440640bd37b091d7
#[tokio::test]
async fn a_full_bus_still_relocates_a_trimmed_connection_in_place() {
    use crate::message_bus::MAX_OBSERVERS;

    let fixture = Fixture::new().await;
    let mut stream = fixture.stream(&headers(60.0), None).await;
    open_preview(&mut stream).await;
    let safe = stream.safe;
    let lost = stream.position.clone();

    // Fill every remaining observer slot with subscriptions this connection does not own.
    // The local bus admits synchronously, so each subscription completes on await.
    let mut fillers = Vec::with_capacity(MAX_OBSERVERS - 1);
    for index in 1..MAX_OBSERVERS {
        let session = index.to_string();
        fillers.push(
            fixture
                .bus
                .subscribe(Target {
                    session_id: &session,
                    ..fixture.target()
                })
                .await
                .unwrap(),
        );
    }
    // The bus is genuinely full: a fresh subscription would be refused.
    let refused = fixture.bus.subscribe(fixture.target()).await;
    assert!(matches!(refused, Err(crate::message_bus::BusError::AtCapacity)));

    // Roll MAIN's bounded retention window past this connection's position with live
    // traffic only, so the durable backlog stays at the safe revision (SV-13).
    let target = fixture.target();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture.bus.activate_live(target, &challenge, "cap-lease").await.unwrap();
    let put = |attempt| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "cap-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: "live:cap-run:1:attempt".into(),
                    run_id: "cap-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt },
                },
            }),
        })
    };
    for attempt in 1..=256u64 {
        fixture.bus.publish_observation(target, put(attempt)).await.unwrap();
    }
    // This is the frame that used to fail with stream_unavailable at full capacity.
    let recovered = open_preview(&mut stream).await;
    assert_eq!(recovered["items"][0]["item_id"], "live:cap-run:1:attempt");
    assert_eq!(recovered["items"][0]["attempt"], 256);
    assert_eq!(stream.safe, safe);
    assert_ne!(stream.position, lost, "the connection moved to a fresh position");

    // The same connection keeps delivering durable records and live traffic afterwards.
    let resumed = fixture.send(&stream.principal, "after-cap-relocation").await;
    fixture.bus.committed(fixture.target(), resumed);
    next_update(&mut stream, resumed).await;
    fixture.bus.publish_observation(target, put(257)).await.unwrap();
    assert_eq!(frame_value(&stream.next_frame().await.unwrap(), "live")["op"]["put"]["item"]["attempt"], 257);

    drop(stream);
    drop(fillers);
}

/// A test parks its stream's estimate on a pool of its own. Nothing of that is shared: an
/// estimate started outside the scope keeps the pool the whole process shares, so it is
/// neither delayed by the held pool nor able to release it, and it never touches the held
/// pool's arrival signal. The shared pool, the one listener slot and the holder lock that
/// used to make every pool-holding test wait on every other are gone with it.
// @proves SV-01 SV-03
#[tokio::test]
async fn an_estimate_outside_the_scope_is_untouched_by_a_held_private_pool() {
    use crate::observe::usage::{self, pool};
    use std::time::Duration;

    let context_config = json!({
        "model": {"id": "fixture", "name": "fixture", "provider": "openai_chat"},
        "context": {"window": 4096, "trigger_ratio": 0.8},
    });
    // A fixture whose observation carries a context projection: without an opened Run the
    // agent has no configuration, and `usage::agent` returns before it reaches a pool.
    let projected = |request: &'static str| {
        let config = context_config.clone();
        async move {
            let fixture = Fixture::new().await;
            let principal = authenticate_product(&fixture.store, &headers(60.0)).await.unwrap();
            fixture.send_with_config(&principal, request, &config).await;
            let lease = fixture.store.acquire_lease(&fixture.session, AGENT, request).await.unwrap().unwrap().token;
            fixture.store.open_run(&fixture.session, AGENT, request, &lease).await.unwrap().unwrap();
            fixture.send_with_config(&principal, "after-open", &config).await;
            let snapshot = fixture.store.timeline_changes(established(&principal), fixture.store_target(), None)
                .await.unwrap();
            (fixture, snapshot)
        }
    };

    // Both fixtures stay alive to the end: dropping one takes its Store with it.
    let (_holder, mut own) = projected("holder-estimate").await;
    let (_other, mut theirs) = projected("other-estimate").await;
    let (private, held) = pool::Pool::exhausted();
    assert!(private.is_exhausted(), "every permit of the private pool is held");

    // An estimate from another fixture and another task, outside the scope. It takes the
    // shared pool and completes: the held pool is not its pool, so it is never parked on it.
    let bystander = tokio::spawn(async move { usage::agent(&mut theirs.agent).await });
    tokio::time::timeout(Duration::from_secs(5), bystander)
        .await
        .expect("an estimate outside the scope does not wait on the held pool")
        .unwrap();

    // Its arrival was never announced on the held pool: the signal is that pool's own.
    assert!(
        !tokio::time::timeout(Duration::from_millis(300), private.arriving().wait()).await.is_ok(),
        "an estimate outside the scope announced an arrival on the held pool"
    );
    assert!(private.is_exhausted(), "nothing outside the scope released the held pool");

    // The holder's own estimate, started inside its scope, is the one that reaches the pool.
    let arrival = private.arriving().wait();
    tokio::pin!(arrival);
    let own_arrival = pool::driving(private.clone(), async { usage::agent(&mut own.agent).await });
    tokio::pin!(own_arrival);
    // The estimate is polled here, reaches the held pool, and parks; its arrival is what
    // resolves the wait. A poll that completes instead means it never waited on the pool.
    let announced = tokio::select! {
        biased;
        () = &mut arrival => true,
        () = &mut own_arrival => panic!("the scoped estimate finished without reaching the held pool"),
        () = tokio::time::sleep(Duration::from_secs(5)) => false,
    };
    assert!(announced, "the scoped estimate did not announce its arrival");
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), &mut own_arrival)
        .await
        .expect("the estimate completes once its pool is released");
}

// W59: where a stream's watermark reads come from. The tests read the counters
// only through `capture`, which scopes them to the test's own task.
#[cfg(feature = "database-contract-tests")]
#[path = "tests/observe_counters.rs"]
mod observe_counters;

use pending_fixture_config::pending_config;

#[path = "../../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
