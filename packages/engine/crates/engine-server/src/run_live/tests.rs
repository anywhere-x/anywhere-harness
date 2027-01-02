// @proves R-09 SV-13 MB-06
mod activation;
mod compaction;
mod lease_receipt;
mod repair;

use std::{
    num::{NonZeroU16, NonZeroU64},
    sync::OnceLock,
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseGrant, NewSession, PreparedUserMessage, ProductSource, ProductStore, RunCommit,
        ScheduledAdmissionStore,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        SessionAdmission, StoreError,
        observe::{ObserveError, ObserveTarget, docs::DocsBatch},
    },
};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde_json::json;

use crate::{
    message_bus::{Cursor, MessageBus, ObservationRead, ObservationRecord, ObservationSubscription},
    realtime::LocalObservation,
};

use super::*;

struct Fixture {
    _directory: tempfile::TempDir,
    store: SqliteProvider,
    bus: SharedMessageBus,
    stop: watch::Sender<bool>,
    run: RunIdentity,
    lease: LeaseToken,
    version: RunVersion,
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
        store
            .product_put("observation", "Fixture", fixture_public_key())
            .await
            .unwrap();
        let product = ProductSource {
            product_id: "observation",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        let SessionAdmission::Created(session_id) = store
            .create_session_current(
                NewSession {
                    product,
                    request_id: "session",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected new session")
        };
        let config = json!({"model":{"provider":"openai-responses", "name":"fixture"}});
        store
            .submit_pending_message(PreparedUserMessage {
                product,
                session_id: &session_id,
                agent_id: "m",
                request_id: "send",
                body: "fixture",
                title: None,
                config: &pending_config(config.as_object().unwrap()),
                metadata: None,
            })
            .await
            .unwrap();
        let lease = store
            .acquire_lease(&session_id, "m", "fixture")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = store
            .open_run(&session_id, "m", "fixture-run", &lease)
            .await
            .unwrap()
            .unwrap();
        let run = RunIdentity {
            product_id: product.product_id.to_owned(),
            session_id,
            agent_id: "m".into(),
            run_id: opened.run_id,
        };
        let (stop, _) = watch::channel(false);
        Self {
            _directory: directory,
            store,
            bus: Arc::new(LocalObservation::new()),
            stop,
            run,
            lease,
            version: opened.snapshot.version,
        }
    }

    async fn commit(&self, expected: RunVersion, rows: &[RunCommitRow]) -> RunVersion {
        let outcome = self
            .store
            .commit_run(RunCommit {
                product_id: &self.run.product_id,
                session_id: &self.run.session_id,
                agent_id: &self.run.agent_id,
                run_id: &self.run.run_id,
                lease: &self.lease,
                expected,
                rows,
            })
            .await
            .unwrap();
        let RunCommitOutcome::Committed { version, .. } = outcome else {
            panic!("expected committed fixture batch")
        };
        version
    }

    async fn finish(&self) -> RunVersion {
        self.commit(self.version, &[ending()]).await
    }

    async fn open_next_run(&self) -> (RunIdentity, LeaseToken, RunVersion) {
        let product = ProductSource {
            product_id: "observation",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        };
        self.store
            .submit_pending_inherited_config(PreparedUserMessage {
                product,
                session_id: &self.run.session_id,
                agent_id: &self.run.agent_id,
                request_id: "another-input",
                body: "fixture",
                title: None,
                config: &Default::default(),
                metadata: None,
            })
            .await
            .unwrap();
        // RunEnded normally releases the lease. Explicit release is safe if a provider
        // defers releasing it to the Run's teardown.
        self.store
            .release_lease(&self.run.session_id, &self.run.agent_id, &self.lease)
            .await
            .unwrap();
        let grant = self
            .store
            .acquire_lease(&self.run.session_id, &self.run.agent_id, "replacement")
            .await
            .unwrap()
            .unwrap();
        let opened = self
            .store
            .open_run(
                &self.run.session_id,
                &self.run.agent_id,
                "replacement-run",
                &grant.token,
            )
            .await
            .unwrap()
            .unwrap();
        let run = RunIdentity {
            run_id: opened.run_id,
            ..self.run.clone()
        };
        (run, grant.token, opened.snapshot.version)
    }

    fn attach(&self) -> RunLive<SqliteProvider> {
        let live = RunLive::start(self.store.clone(), self.bus.clone(), self.stop.subscribe());
        live.bind(&self.run, &self.lease, self.version);
        live
    }

    fn event<'a>(&'a self, kind: RunProgressKind<'a>) -> RunProgressEvent<'a> {
        RunProgressEvent {
            run: &self.run,
            step: NonZeroU64::new(1).unwrap(),
            attempt: 1,
            kind,
        }
    }
}

fn row(kind: RunRowKind, source_key: &str, content: serde_json::Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

fn ending() -> RunCommitRow {
    row(
        RunRowKind::RunEnded,
        "confirmed-end",
        json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed","text":"Complete"},
        }),
    )
}

fn fixture_public_key() -> &'static str {
    static KEY: OnceLock<String> = OnceLock::new();
    KEY.get_or_init(|| {
        RsaPrivateKey::new(&mut OsRng, 2048)
            .unwrap()
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap()
    })
}

async fn next(subscription: &mut ObservationSubscription, after: &mut Cursor) -> ObservationRecord {
    timeout(Duration::from_secs(5), async {
        loop {
            match subscription.reader.next(after).await.unwrap() {
                ObservationRead::Event { cursor, event } => {
                    *after = cursor;
                    return event;
                }
                ObservationRead::Idle => continue,
                _ => panic!("expected a retained observation event"),
            }
        }
    })
    .await
    .expect("fixture observation deadline")
}

/// The next `text` entry the publisher `put`s: the one proof that the writer is
/// still publishing. Every other record (docs, markers, removals, other kinds)
/// is stepped over, so callers need not know how many preceded it.
async fn next_text(subscription: &mut ObservationSubscription, after: &mut Cursor) -> LiveItem {
    timeout(Duration::from_secs(5), async {
        loop {
            match next(subscription, after).await {
                ObservationRecord::Live(event) => {
                    if let LiveOperation::Put { item } = event.operation
                        && matches!(item.details, LiveKind::Text { .. })
                    {
                        return item;
                    }
                }
                _ => (),
            }
        }
    })
    .await
    .expect("fixture observation deadline")
}

#[tokio::test]
async fn publishes_partial_output_before_commit_and_retires_after_the_docs_receipt() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == fixture.version.revision as i64)
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item } if item.run_id == fixture.run.run_id
            && item.step == 1 && matches!(item.details, LiveKind::ModelAttempt { attempt: 1 })))
    );
    live.progress(fixture.event(RunProgressKind::TextDelta("字")));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(event.operation, LiveOperation::Remove { .. }))
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item } if matches!(item.details, LiveKind::Text { .. })))
    );

    // Drive the publication past a real Store renewal. The immutable binding must survive it.
    let binding = fixture.bus.live_binding(target).await.unwrap().unwrap();
    let renewed = fixture
        .store
        .renew_lease(
            &fixture.run.session_id,
            &fixture.run.agent_id,
            &fixture.lease,
        )
        .await
        .unwrap();
    assert!(
        matches!(renewed, LeaseStatus::Held { remaining_seconds } if remaining_seconds > REQUIRED_LEASE_SECONDS)
    );
    tokio::time::sleep(LEASE_RECHECK_INTERVAL).await;
    let foreign_run = RunIdentity {
        run_id: "other-run".into(),
        ..fixture.run.clone()
    };
    live.progress(RunProgressEvent {
        run: &foreign_run,
        ..fixture.event(RunProgressKind::TextDelta("foreign"))
    });
    live.progress(RunProgressEvent {
        step: NonZeroU64::new(2).unwrap(),
        ..fixture.event(RunProgressKind::TextDelta("foreign"))
    });
    live.progress(fixture.event(RunProgressKind::TextDelta("文")));
    live.progress(fixture.event(RunProgressKind::TextDelta("本")));
    let event = next(&mut reader, &mut position).await;
    assert!(matches!(event, ObservationRecord::Live(event)
        if matches!(event.operation, LiveOperation::Append { offset: 1, .. })));
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(matches!(&snapshot.items.values().next().unwrap().details,
        LiveKind::Text { text, .. } if text.chars().count() == 3));
    assert!(fixture.bus.live_binding(target).await.unwrap() == Some(binding));

    let model = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(RunRowKind::ModelCall, "model-1", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role":"assistant", "content":"synthetic final text", "tool_calls":[]},
        })),
    ]).await;
    live.committed(&fixture.run, model, RunLiveCommit::Step(1));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == model.revision as i64)
    );
    let expected_key = format!("live:{}:1:text", fixture.run.run_id);
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == &[expected_key]))
    );

    // No late callback can reopen a step whose durable ModelCall has retired its live card.
    live.progress(RunProgressEvent {
        attempt: 2,
        ..fixture.event(RunProgressKind::AttemptStarted)
    });
    let terminal = fixture
        .commit(
            model,
            &[
                row(
                    RunRowKind::StepEnded,
                    "step-1-end",
                    json!({"outcome": "completed"}),
                ),
                ending(),
            ],
        )
        .await;
    live.committed(&fixture.run, terminal, RunLiveCommit::Ended);
    live.join().await;
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == terminal.revision as i64)
    );
    assert!(
        fixture
            .bus
            .observation_snapshot(target)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

#[tokio::test]
async fn tool_output_can_follow_model_retirement_and_closes_only_its_call() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    let model = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(RunRowKind::ModelCall, "model-1", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"fixture", "tool_calls":[]},
        })),
    ]).await;
    live.committed(&fixture.run, model, RunLiveCommit::Step(1));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    live.tool_dispatched(&fixture.run, "bash-one");
    live.tool_dispatched(&fixture.run, "bash-two");
    live.tool_output(&fixture.run.run_id, 1, "bash-one", "one");
    live.tool_output(&fixture.run.run_id, 1, "bash-two", "two");
    for id in ["bash-one", "bash-two"] {
        assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
            if matches!(&event.operation, LiveOperation::Put { item }
                if matches!(&item.details, LiveKind::ToolOutput { call_id, .. } if call_id == id))));
    }
    let closed = RunVersion { revision: model.revision + 1, ..model };
    assert!(live.tools_committed(&fixture.run, ["bash-one"].into_iter(), closed, None));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys.as_slice() == ["live:tool_output:bash-one"])));
    assert!(!live.tools_committed(&fixture.run, ["bash-one"].into_iter(), closed, None));
    live.tool_dispatched(&fixture.run, "bash-one");
    live.tool_output(&fixture.run.run_id, 2, "bash-one", "late");
    live.tool_output("old-run", 1, "bash-two", "old run");
    let expected = "字".repeat(PROGRESS_SLOTS * 8);
    for _ in expected.chars() {
        live.tool_output(&fixture.run.run_id, 1, "bash-two", "字");
    }
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Append { key, offset: 3, text, .. }
            if key == "live:tool_output:bash-two" && text == &expected)));
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert_eq!(snapshot.items.len(), 1);
    assert!(snapshot.items.contains_key("live:tool_output:bash-two"));
    live.join().await;
}

// @scenario tool-progress-retires@785a2b5369ee3f55
// @proves SV-13 R-09
// The whole `RunLive::tool_progress` life through the public API and a real bus:
// the first report puts the entry, each later report patches the same entry
// forward (one revision each, no new entry), and committing the call retires
// exactly that entry. Nothing here reaches the Store before the call commits.
#[tokio::test]
async fn tool_progress_is_put_once_patched_forward_and_retired_with_its_call() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    let key = "live:tool_progress:copy-one";
    live.tool_dispatched(&fixture.run, "copy-one");

    // First report: a Put carrying the starting share and the label.
    live.tool_progress(&fixture.run.run_id, 1, "copy-one", 0, Some("copying a.txt"));
    let ObservationRecord::Live(first) = next(&mut reader, &mut position).await else {
        panic!("expected the progress entry")
    };
    assert!(matches!(first.operation, LiveOperation::Put { ref item }
        if item.key == key && item.step == 1
            && matches!(&item.details, LiveKind::ToolProgress { call_id, percent: 0, label }
                if call_id == "copy-one" && label.as_deref() == Some("copying a.txt"))),
        "the first report must put one progress entry at rev {}", first.rev);
    assert_eq!(first.into_public().unwrap().rev, 1, "a progress entry is public");

    // Later reports: Patches of the same key, never a second Put, one revision each.
    for (percent, rev) in [(37, 2), (100, 3)] {
        live.tool_progress(&fixture.run.run_id, 1, "copy-one", percent, None);
        assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
            if event.rev == rev && matches!(&event.operation, LiveOperation::Patch { key: patched, set }
                if patched == key && set.percent == Some(percent) && set.label.is_none())),
            "share {percent} must be one patch at revision {rev}");
    }
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert_eq!(snapshot.items.len(), 1, "one call owns one progress entry");
    assert!(matches!(&snapshot.items[key].details, LiveKind::ToolProgress { percent: 100, label, .. }
        if label.as_deref() == Some("copying a.txt")), "a patch without a label keeps the old one");

    // The call commits: the entry is removed, and only that entry.
    let closed = RunVersion { revision: fixture.version.revision + 1, ..fixture.version };
    assert!(live.tools_committed(&fixture.run, ["copy-one"].into_iter(), closed, None));
    loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Docs { .. } => {}
            ObservationRecord::Live(event) => {
                assert!(matches!(event.operation, LiveOperation::Remove { ref keys } if keys.as_slice() == [key]),
                    "the call's commit must retire exactly its progress entry, at rev {}", event.rev);
                break;
            }
            _ => panic!("expected the progress entry to be retired, got another record kind"),
        }
    }
    assert!(fixture.bus.observation_snapshot(target).await.unwrap().items.is_empty());
    // A report after the call closed publishes nothing.
    live.tool_progress(&fixture.run.run_id, 1, "copy-one", 40, None);
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("after")));
    assert!(matches!(next_text(&mut reader, &mut position).await.details,
        LiveKind::Text { ref text, .. } if text == "after"),
        "a closed call's late report must not precede the next model text");
    live.join().await;
}

// @scenario tool-progress-retires@785a2b5369ee3f55
// @proves SV-13 R-09
// A progress report that arrives after its call is gone must not cost the Run
// its live writer. Two guards drop such a report, and they are consistent with
// each other: the producer refuses a report for a call it already closed, and
// the consumer refuses one for a call in `closed_tools` or a step already
// retired. Because the same consumer guard covers a progress `put` and its
// patches, a dropped `put` always drops the patches that follow — which is why
// the missing-entry case could not be reached through this API at all (the
// document-level fence is
// `a_progress_patch_to_a_missing_entry_is_skipped_and_the_writer_keeps_publishing`).
// What this test locks is the property the guards exist for: the drop is
// silent at the document and leaves the writer publishing — the model text and
// thinking that follow still arrive in full.
#[tokio::test]
async fn progress_reports_after_the_call_is_gone_are_dropped_without_muting_the_writer() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    let key = "live:tool_progress:copy-closed";

    // A real progress entry first, so the call is a progress-bearing one.
    live.tool_dispatched(&fixture.run, "copy-closed");
    live.tool_progress(&fixture.run.run_id, 1, "copy-closed", 10, Some("copying"));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(event.operation, LiveOperation::Put { ref item } if item.key == key)));

    // The call commits: its entry is retired and the call is closed on both sides.
    let closed = RunVersion { revision: fixture.version.revision + 1, ..fixture.version };
    assert!(live.tools_committed(&fixture.run, ["copy-closed"].into_iter(), closed, None));
    let mut retired = false;
    while !retired {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Live(event) => {
                assert!(matches!(event.operation, LiveOperation::Remove { ref keys } if keys.as_slice() == [key]));
                retired = true;
            }
            _ => (),
        }
    }

    // Reports after the call is gone publish nothing and are not a failure.
    live.tool_progress(&fixture.run.run_id, 1, "copy-closed", 10, Some("dropped"));
    live.tool_progress(&fixture.run.run_id, 1, "copy-closed", 90, None);
    assert!(!live.muted.load(Ordering::Relaxed), "a dropped report is not a failed publication");
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(!snapshot.items.contains_key(key));

    // The writer is still live: the next model preview is published in full.
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::ReasoningDelta("still publishing")));
    live.progress(fixture.event(RunProgressKind::TextDelta("still publishing")));
    let mut seen = (false, false);
    while !(seen.0 && seen.1) {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Put { item } = event.operation
        {
            match item.details {
                LiveKind::Thinking { text, .. } if text == "still publishing" => seen.0 = true,
                LiveKind::Text { text, .. } if text == "still publishing" => seen.1 = true,
                _ => (),
            }
        }
    }
    assert!(!live.muted.load(Ordering::Relaxed));
    live.join().await;
}

// @scenario tool-progress-retires@785a2b5369ee3f55
// @proves SV-13 R-09 MB-06
// The defect this guards against is one line wide: a patch sent to a progress
// entry that is not in the document. `RunLive::apply_authorized` mutes the whole
// writer on any publication that is not `Published` or `Skipped`, and the local
// bus maps `LiveError::Invalid` to `Dropped`. Before the document transition
// treated a missing progress patch as "no change", that one patch ended every
// later model text and thinking preview of the run. This goes through the same
// bus call the writer uses (`publish_progress`), with the writer's own binding.
#[tokio::test]
async fn a_progress_patch_to_a_missing_entry_is_skipped_and_the_writer_keeps_publishing() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    // Make the writer publish once so its binding is established and observable.
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(_)));
    let binding = fixture.bus.live_binding(target).await.unwrap().unwrap();

    // The document has no progress entry for this call. A later report of a
    // tool that already moved into `Progress` is exactly this patch.
    let missing = LiveOperation::Patch {
        key: "live:tool_progress:never-put".into(),
        set: LivePatch { percent: Some(40), label: Some("late".into()), ..Default::default() },
    };
    let before = fixture.bus.observation_snapshot(target).await.unwrap();
    let outcome = fixture.bus.publish_progress(target, LiveMutation {
        binding: binding.clone(),
        run_id: fixture.run.run_id.clone(),
        step: Some(1),
        operation: LiveChange::Apply(missing),
    }, &mut None).await;
    assert_eq!(outcome.unwrap(), PublishOutcome::Skipped, "a patch to a missing progress entry is no change, not a dropped publication");
    let after = fixture.bus.observation_snapshot(target).await.unwrap();
    assert_eq!(after.rev, before.rev, "no revision for a no-change patch");
    assert!(!after.items.contains_key("live:tool_progress:never-put"), "a patch never creates its entry");
    assert!(fixture.bus.live_binding(target).await.unwrap() == Some(binding.clone()), "the writer keeps its binding");

    // A patch carrying another kind's field to a missing key is still refused.
    let refused = fixture.bus.publish_progress(target, LiveMutation {
        binding: binding.clone(),
        run_id: fixture.run.run_id.clone(),
        step: Some(1),
        operation: LiveChange::Apply(LiveOperation::Patch {
            key: "live:tool_progress:never-put".into(),
            set: LivePatch { remaining_s: Some(3), ..Default::default() },
        }),
    }, &mut None).await;
    assert_eq!(refused.unwrap(), PublishOutcome::Dropped, "a non-progress field to a missing key stays a protocol fault");

    // The same writer publishes the next model preview in full.
    live.progress(fixture.event(RunProgressKind::TextDelta("after the dropped patch")));
    assert!(matches!(next_text(&mut reader, &mut position).await.details,
        LiveKind::Text { ref text, .. } if text == "after the dropped patch"));
    assert!(!live.muted.load(Ordering::Relaxed));
    live.join().await;
}

#[tokio::test]
async fn redis_step_commit_reuses_one_capture_for_interest_and_exact_removal() {
    use crate::redis_observation::tests::{IsolatedRedis, command_calls, inspect};
    for watched in [false, true] {
        let redis = IsolatedRedis::start().await;
        let bus = Arc::new(redis.bus());
        let mut fixture = Fixture::new().await;
        fixture.bus = bus.clone();
        let target = target(&fixture.run);
        let _watch = if watched { Some(bus.subscribe(target).await.unwrap()) } else { None };
        let live = fixture.attach();
        live.progress(fixture.event(RunProgressKind::AttemptStarted));
        live.progress(fixture.event(RunProgressKind::TextDelta("reply")));
        let before_snapshot = timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = bus.observation_snapshot(target).await.unwrap();
                if snapshot.items.values().any(|i| matches!(i.details, LiveKind::Text { .. })) {
                    break snapshot;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let model = fixture.commit(fixture.version, &[
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"reply", "tool_calls":[]},
            })),
        ]).await;
        let calls = command_calls(&bus, "evalsha").await;
        let snapshots = command_calls(&bus, "hgetall").await;
        let writes = command_calls(&bus, "xadd").await;
        live.committed_with_cue(&fixture.run, model, RunLiveCommit::Step(1),
            CommitCue::from_receipt(fixture.version, model));
        live.join().await;
        let commits = command_calls(&bus, "evalsha").await - calls;
        let reads = command_calls(&bus, "hgetall").await - snapshots;
        let after = bus.observation_snapshot(target).await.unwrap();
        assert!(after.items.is_empty());
        assert_eq!(after.rev, before_snapshot.rev + 1);
        assert_eq!(command_calls(&bus, "xadd").await - writes, if watched { 2 } else { 0 });
        if watched {
            let mut find = redis::cmd("KEYS");
            find.arg("*:stream");
            let streams: Vec<String> = inspect(&bus, find).await;
            assert_eq!(streams.len(), 1);
            let mut last = redis::cmd("XREVRANGE");
            last.arg(&streams[0]).arg("+").arg("-").arg("COUNT").arg(2);
            let rows: Vec<(String, Vec<String>)> = inspect(&bus, last).await;
            assert_eq!(rows[1].1[3], "docs_batch");
            assert_eq!(rows[0].1[3], "live");
            let removal: serde_json::Value = serde_json::from_str(&rows[0].1[7]).unwrap();
            assert_eq!(removal["op"], "remove");
        }
        assert_eq!(reads, 0, "confirmed text should not reload the document");
        assert!(commits <= if watched { 3 } else { 1 }, "watched={watched}: {commits} Redis calls");
    }
}

#[tokio::test]
async fn redis_model_attempt_transitions_use_one_round_trip_each() {
    use crate::redis_observation::tests::{IsolatedRedis, inspect};

    async fn scripts(bus: &crate::redis_observation::RedisObservation) -> u64 {
        let mut command = redis::cmd("INFO");
        command.arg("commandstats");
        let stats: String = inspect(bus, command).await;
        stats.lines()
            .find_map(|line| line.strip_prefix("cmdstat_evalsha:calls="))
            .and_then(|line| line.split(',').next())
            .unwrap()
            .parse()
            .unwrap()
    }

    let redis = IsolatedRedis::start().await;
    let bus = Arc::new(redis.bus());
    let mut fixture = Fixture::new().await;
    fixture.bus = bus.clone();
    let target = target(&fixture.run);
    let mut watch = bus.subscribe(target).await.unwrap();
    let mut keys = redis::cmd("KEYS");
    keys.arg("*:stream");
    let streams: Vec<String> = inspect(&bus, keys).await;
    assert_eq!(streams.len(), 1);

    let before = scripts(&bus).await;
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("字")));
    let events = timeout(Duration::from_secs(5), async {
        loop {
            let mut command = redis::cmd("XRANGE");
            command.arg(&streams[0]).arg("-").arg("+");
            let rows: Vec<(String, Vec<String>)> = inspect(&bus, command).await;
            let events: Vec<serde_json::Value> = rows.iter()
                .flat_map(|(_, fields)| fields.chunks_exact(2))
                .filter(|field| field[0] == "payload")
                .map(|field| serde_json::from_str(&field[1]).unwrap())
                .collect();
            if events.iter().any(|event| event["item"]["text"] == "字") {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    let calls = scripts(&bus).await - before;
    assert_eq!(events.iter().map(|event| event["op"].as_str().unwrap()).collect::<Vec<_>>(),
        ["put", "remove", "put"]);
    assert_eq!(events[1]["keys"][0], events[0]["item"]["key"]);
    assert_eq!(events[2]["item"]["text"], "字");
    let (_, snapshot) = bus.stop_snapshot(target).await.unwrap().unwrap();
    assert_eq!(snapshot.rev, 3);
    assert_eq!(snapshot.items.len(), 1);
    assert!(snapshot.items.contains_key(events[2]["item"]["key"].as_str().unwrap()));
    watch.reader.close().await.unwrap();
    live.join().await;
    assert_eq!(calls, 5, "three activation calls and one call for each transition");
}

// @proves SV-13 MB-06 MB-08
#[tokio::test]
async fn redis_first_identified_tool_delta_is_one_transition_with_an_appendable_base() {
    use crate::redis_observation::tests::{IsolatedRedis, command_calls, inspect};
    for watched in [false, true] {
        let redis = IsolatedRedis::start().await;
        let bus = Arc::new(redis.bus());
        let mut fixture = Fixture::new().await;
        fixture.bus = bus.clone();
        let target = target(&fixture.run);
        let mut watch = if watched { Some(bus.subscribe(target).await.unwrap()) } else { None };
        let live = fixture.attach();
        live.progress(fixture.event(RunProgressKind::AttemptStarted));
        let progress = timeout(Duration::from_secs(10), async {
            loop {
                let mut select = redis::cmd("KEYS");
                select.arg("*:progress");
                let keys: Vec<String> = inspect(&bus, select).await;
                if let [key] = keys.as_slice() {
                    let mut count = redis::cmd("HGET");
                    count.arg(key).arg("rev");
                    if inspect::<Option<u64>>(&bus, count).await == Some(1) {
                        break key.clone();
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let before = command_calls(&bus, "evalsha").await;
        let adds = command_calls(&bus, "xadd").await;
        live.progress(fixture.event(RunProgressKind::ToolCallDelta {
            index: 0, call_id: Some("first"), name: Some("Read"), arguments: "雪", title: Some("读取"),
        }));
        // Adjacent inputs in the producer queue can legally coalesce. Wait
        // for the first visible item before exercising the append path.
        timeout(Duration::from_secs(10), async {
            loop {
                let mut exists = redis::cmd("HEXISTS");
                exists.arg(&progress).arg("i:live:tool_call:first");
                if inspect::<bool>(&bus, exists).await { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        live.progress(fixture.event(RunProgressKind::ToolCallDelta {
            index: 0, call_id: None, name: None, arguments: "花", title: None,
        }));
        timeout(Duration::from_secs(10), async {
            loop {
                let mut count = redis::cmd("HGET");
                count.arg(&progress).arg("rev");
                if inspect::<u64>(&bus, count).await >= 5 { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let scripts = command_calls(&bus, "evalsha").await - before;
        assert_eq!(command_calls(&bus, "xadd").await - adds, if watched { 3 } else { 0 });
        let (_, snapshot) = bus.stop_snapshot(target).await.unwrap().unwrap();
        assert_eq!(snapshot.rev, 5);
        assert_eq!(snapshot.items.len(), 2);
        assert!(snapshot.items.values().any(|item| matches!(item.details, LiveKind::ModelToolEvidence { attempt: 1 })));
        let public = snapshot.into_public();
        assert_eq!(public.items.len(), 1);
        assert!(matches!(&public.items["live:tool_call:first"].details,
            LiveKind::ToolCall { arguments, title, .. } if arguments == "雪花" && title.as_deref() == Some("读取")));
        if let Some(ref mut reader) = watch {
            let mut position = reader.start.clone();
            assert!(matches!(next(reader, &mut position).await, ObservationRecord::Docs { .. }));
            for rev in [1, 3, 4, 5] {
                let ObservationRecord::Live(event) = next(reader, &mut position).await else { panic!("missing event") };
                assert_eq!(event.rev, rev);
                match (rev, event.operation) {
                    (1, LiveOperation::Put { item }) => assert!(matches!(item.details, LiveKind::ModelAttempt { .. })),
                    (3, LiveOperation::Remove { keys }) => assert_eq!(keys.len(), 1),
                    (4, LiveOperation::Put { item }) => assert_eq!(item.key, "live:tool_call:first"),
                    (5, LiveOperation::Append { offset, text, .. }) => assert_eq!((offset, text.as_str()), (1, "花")),
                    _ => panic!("unexpected preview ordering"),
                }
            }
        }
        let model = fixture.commit(fixture.version, &[
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"", "tool_calls":[
                    {"id":"first","name":"Read","arguments":{"path":"雪花"}}
                ]},
            })),
        ]).await;
        let calls = command_calls(&bus, "evalsha").await;
        let snapshots = command_calls(&bus, "hgetall").await;
        let adds = command_calls(&bus, "xadd").await;
        live.committed_with_cue(&fixture.run, model, RunLiveCommit::Step(1),
            CommitCue::from_receipt(fixture.version, model));
        live.join().await;
        assert_eq!(scripts, 2, "one transition and one append, watched={watched}");
        let commits = command_calls(&bus, "evalsha").await - calls;
        let reads = command_calls(&bus, "hgetall").await - snapshots;
        assert_eq!(command_calls(&bus, "xadd").await - adds, if watched { 2 } else { 0 });
        let after = bus.observation_snapshot(target).await.unwrap();
        assert!(after.items.is_empty());
        assert_eq!(after.rev, 6);
        assert_eq!(reads, 0, "confirmed tool and private evidence should not reload the document");
        assert_eq!(commits, if watched { 3 } else { 1 });
        if let Some(mut reader) = watch {
            reader.reader.close().await.unwrap();
        }
    }
}

// @proves SV-03 SV-13 MB-06 MB-08
#[tokio::test]
async fn a_complete_text_close_retires_the_preview_and_writer_in_one_request() {
    use crate::redis_observation::tests::{IsolatedRedis, command_calls};
    let redis = IsolatedRedis::start().await;
    let writer = Arc::new(redis.bus());
    let observer = redis.bus();
    let mut fixture = Fixture::new().await;
    fixture.bus = writer.clone();
    let target = target(&fixture.run);
    let mut watch = observer.subscribe(target).await.unwrap();
    let mut cursor = watch.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("reply")));
    assert!(matches!(next(&mut watch, &mut cursor).await, ObservationRecord::Docs { .. }));
    for rev in [1, 2, 3] {
        assert!(matches!(next(&mut watch, &mut cursor).await, ObservationRecord::Live(e) if e.rev == rev));
    }
    let version = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(RunRowKind::ModelCall, "model-1", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "usage":{"prompt_tokens":42,"completion_tokens":7},
            "message":{"role":"assistant","content":"reply","tool_calls":[]},
        })),
        row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        ending(),
    ]).await;
    let docs = Arc::new(fixture.store.committed_docs(
        target.product_id, ObserveTarget { session_id: target.session_id, agent_id: target.agent_id },
        fixture.version.revision as i64, version.revision as i64,
    ).await.unwrap());
    let cue = CommitCue::from_receipt(fixture.version, version).unwrap().with_projection(Some(&docs));
    let calls = command_calls(&writer, "evalsha").await;
    live.committed_with_cue(&fixture.run, version, RunLiveCommit::Ended, Some(cue));
    live.join().await;
    assert_eq!(command_calls(&writer, "evalsha").await - calls, 1);
    assert!(writer.stop_snapshot(target).await.unwrap().is_none());
    let ObservationRecord::DocsBatch(batch) = next(&mut watch, &mut cursor).await else { panic!("docs first") };
    assert_eq!(batch.encode().unwrap(), docs.encode().unwrap());
    let ObservationRecord::Live(event) = next(&mut watch, &mut cursor).await else { panic!("missing removal") };
    assert!(matches!(event.operation, LiveOperation::Remove { .. }));
    watch.reader.close().await.unwrap();
}

// @proves SV-03 SV-13 MB-06 MB-08
#[tokio::test]
async fn ready_step_documents_and_confirmed_preview_retire_in_order_without_a_preflight() {
    use crate::redis_observation::tests::{IsolatedRedis, command_calls};
    for detach in [false, true] {
        let redis = IsolatedRedis::start().await;
        let writer = Arc::new(redis.bus());
        let observer = redis.bus();
        let mut fixture = Fixture::new().await;
        fixture.bus = writer.clone();
        let target = target(&fixture.run);
        let mut watch = observer.subscribe(target).await.unwrap();
        let mut cursor = watch.start.clone();
        let live = fixture.attach();
        live.progress(fixture.event(RunProgressKind::AttemptStarted));
        live.progress(fixture.event(RunProgressKind::ToolCallDelta {
            index: 0, call_id: Some("first"), name: Some("Read"), arguments: "{}", title: None,
        }));
        assert!(matches!(next(&mut watch, &mut cursor).await, ObservationRecord::Docs { .. }));
        for rev in [1, 3, 4] {
            assert!(matches!(next(&mut watch, &mut cursor).await, ObservationRecord::Live(e) if e.rev == rev));
        }
        let model = fixture.commit(fixture.version, &[
            row(RunRowKind::StepStarted, "step-1", json!({})),
            row(RunRowKind::ModelCall, "model-1", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "usage":{"prompt_tokens":42,"completion_tokens":7},
                "message":{"role":"assistant","content":"","tool_calls":[
                    {"id":"first","name":"Read","arguments":{}}
                ]},
            })),
        ]).await;
        let docs = Arc::new(fixture.store.committed_docs(
            target.product_id, ObserveTarget { session_id: target.session_id, agent_id: target.agent_id },
            fixture.version.revision as i64, model.revision as i64,
        ).await.unwrap());
        assert!(docs.ready_for_publication());
        let cue = CommitCue::from_receipt(fixture.version, model).unwrap().with_projection(Some(&docs));
        if detach { watch.reader.close().await.unwrap(); }
        let before = writer.stats();
        let calls = command_calls(&writer, "evalsha").await;
        let writes = command_calls(&writer, "xadd").await;
        live.committed_with_cue(&fixture.run, model, RunLiveCommit::Step(1), Some(cue));
        live.join().await;
        let requests = command_calls(&writer, "evalsha").await - calls;
        assert_eq!(command_calls(&writer, "xadd").await - writes, if detach { 0 } else { 2 });
        let snapshot = observer.observation_snapshot(target).await.unwrap();
        assert!(snapshot.items.is_empty());
        assert_eq!(snapshot.rev, 5);
        let after = writer.stats();
        if detach {
            assert_eq!(after, before);
        } else {
            assert_eq!(after.docs.count, before.docs.count + 1);
            assert_eq!(after.live.count, before.live.count + 1);
            let ObservationRecord::DocsBatch(batch) = next(&mut watch, &mut cursor).await else { panic!("docs first") };
            assert!(batch.encode().unwrap() == docs.encode().unwrap());
            let ObservationRecord::Live(event) = next(&mut watch, &mut cursor).await else { panic!("missing removal") };
            assert_eq!(event.rev, 5);
            assert!(matches!(event.into_public().unwrap().operation, LiveOperation::Remove { keys } if keys == ["live:tool_call:first"]));
            watch.reader.close().await.unwrap();
        }
        assert_eq!(requests, 1, "a confirmed, directly publishable step needs only one Redis request");
    }
}

#[tokio::test]
async fn first_reasoning_fragment_arrives_before_the_drafting_entry_is_removed() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    // Simulate a long initial wait without sleeping or depending on scheduler speed.
    let started = Instant::now() - Duration::from_secs(5);
    assert!(live.enqueue_progress(&fixture.run, 1, Some(1), true, || Progress::Started(started, None)));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    let ObservationRecord::Live(attempt) = next(&mut reader, &mut position).await else {
        panic!("expected the model attempt");
    };
    let LiveOperation::Put { item: attempt } = attempt.operation else {
        panic!("expected a drafting entry");
    };
    assert!(matches!(attempt.details, LiveKind::ModelAttempt { attempt: 1 }));

    live.progress(fixture.event(RunProgressKind::ReasoningDelta("reasoning")));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if item.run_id == attempt.run_id && item.step == attempt.step
                && matches!(&item.details, LiveKind::Thinking { attempt: 1, text, stats, .. }
                    if text == "reasoning" && stats.first_token_ms.is_some_and(|ms| ms >= 5000)
                        && stats.tokens_per_s.is_some_and(|rate| rate > 0. && rate <= 0.6)
                        && stats.output_tokens == 3)))
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == &[attempt.key]))
    );
    live.join().await;
}

#[tokio::test]
async fn redis_model_transition_preserves_the_current_marker_on_loss_or_failure() {
    use crate::redis_observation::tests::{IsolatedRedis, inspect};

    let redis = IsolatedRedis::start().await;
    let bus = redis.bus();
    let target = Target { product_id: "fixture", session_id: "model-progress", agent_id: "main" };
    let challenge = bus.prepare_live(target).await.unwrap();
    let old = bus.activate_live(target, &challenge, "old-owner").await.unwrap();
    let challenge = bus.prepare_live(target).await.unwrap();
    let current = bus.activate_live(target, &challenge, "new-owner").await.unwrap();
    let marker = LiveItem {
        key: "live:run:1:attempt".into(),
        run_id: "run".into(),
        step: 1,
        started_at: 2.0,
        details: LiveKind::ModelAttempt { attempt: 2 },
    };
    let keys = [marker.key.clone()];
    assert!(matches!(
        bus.try_model_transition(target, &current, &keys, &marker, true, &mut None).await.unwrap(),
        Some(PublishOutcome::Skipped)
    ));
    assert_eq!(bus.stats().live.count, 0);
    let text = |attempt| LiveItem {
        key: "live:run:1:text".into(),
        details: LiveKind::Text {
            attempt, text: "字".into(), stats: LiveStats {
                first_token_ms: Some(1), output_tokens: 1, tokens_per_s: None, estimated: true,
            },
        },
        ..marker.clone()
    };
    let mut watch = bus.subscribe(target).await.unwrap();
    assert!(matches!(
        bus.try_model_transition(target, &old, &keys, &text(2), true, &mut None).await,
        Err(BusError::LiveUnavailable)
    ));
    assert!(matches!(
        bus.try_model_transition(target, &current, &keys, &text(1), true, &mut None).await,
        Err(BusError::LiveUnavailable)
    ));
    let snapshot = bus.observation_snapshot(target).await.unwrap();
    assert_eq!(snapshot.rev, 1);
    assert!(snapshot.items.get(&marker.key) == Some(&marker));
    let mut command = redis::cmd("KEYS");
    command.arg("*:versions");
    let versions: Vec<String> = inspect(&bus, command).await;
    assert_eq!(versions.len(), 1);
    let mut corrupt = redis::cmd("SET");
    corrupt.arg(&versions[0]).arg("wrong type");
    let _: () = inspect(&bus, corrupt).await;
    assert!(matches!(
        bus.try_model_transition(target, &current, &keys, &text(2), true, &mut None).await,
        Err(BusError::LiveUnavailable)
    ));
    let (_, stopped) = bus.stop_snapshot(target).await.unwrap().unwrap();
    assert_eq!(stopped.rev, snapshot.rev);
    assert!(stopped.items == snapshot.items);
    assert_eq!(bus.stats().live.count, 0);
    let mut repair = redis::cmd("DEL");
    repair.arg(&versions[0]);
    let _: u64 = inspect(&bus, repair).await;
    watch.reader.close().await.unwrap();
}

#[tokio::test]
async fn tool_only_output_sets_exact_stop_evidence_and_omits_it_from_public_live() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(
        next(&mut reader, &mut position).await,
        ObservationRecord::Docs { .. }
    ));
    assert!(matches!(
        next(&mut reader, &mut position).await,
        ObservationRecord::Live(_)
    ));
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: None,
        name: None,
        arguments: "{",
        title: None,
    }));
    let ObservationRecord::Live(evidence) = next(&mut reader, &mut position).await else {
        panic!("expected tool fragment evidence")
    };
    assert!(
        matches!(&evidence.operation, LiveOperation::Put { item } if item.run_id == fixture.run.run_id
        && item.step == 1 && matches!(item.details, LiveKind::ModelToolEvidence { attempt: 1 }))
    );
    assert!(evidence.into_public().is_none());
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { .. }))
    );
    let (binding, snapshot) = fixture.bus.stop_snapshot(target).await.unwrap().unwrap();
    assert!(fixture.bus.live_binding(target).await.unwrap() == Some(binding));
    assert_eq!(snapshot.items.len(), 1);
    assert!(snapshot.into_public().items.is_empty());
    let terminal = fixture.finish().await;
    live.committed(&fixture.run, terminal, RunLiveCommit::Ended);
    live.join().await;
    assert!(matches!(
        next(&mut reader, &mut position).await,
        ObservationRecord::Docs { .. }
    ));
    let ObservationRecord::Live(removal) = next(&mut reader, &mut position).await else {
        panic!("expected terminal cleanup")
    };
    assert!(removal.into_public().is_none());
    assert!(fixture.bus.stop_snapshot(target).await.unwrap().is_none());
}

#[tokio::test]
async fn apply_patch_preview_publishes_plain_patch_text_before_completion() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.set_model_redactor(Arc::new(OutputRedactor::from_values(vec![
        zeroize::Zeroizing::new("fixture-secret".to_owned()),
    ])));
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(_)));

    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("patch-live"),
        name: Some("apply_patch"),
        arguments: "*** Begin Patch\n*** Add File: src/live.ts\n+first\n+second",
        title: Some("Apply Patch"),
    }));

    let preview = loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Live(event) => match event.operation {
                LiveOperation::Put { item } if item.key == "live:tool_call:patch-live" => break item,
                LiveOperation::Put { .. } | LiveOperation::Remove { .. } => {}
                _ => panic!("unexpected live operation before apply_patch preview"),
            },
            _ => panic!("unexpected observation record before apply_patch preview"),
        }
    };
    let LiveKind::ToolCall { arguments, name, .. } = preview.details else {
        panic!("expected apply_patch tool preview");
    };
    assert_eq!(name, "apply_patch");
    assert!(arguments.contains("*** Add File: src/live.ts"));
    assert!(arguments.contains("+first"));
    assert!(arguments.contains("+second"));
    live.join().await;
}

// TL-04 / SV-13: the live `tool_call` preview carries the display title from the
// same declaration the persisted `ToolCall` reads, never a derived one.
#[tokio::test]
async fn tool_call_preview_carries_the_declared_title_and_never_rewrites_it() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(_)));

    // The first identity fragment carries call_id, name and title together.
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("fixture-titled-call"),
        name: Some("fixture__choose_fixture_value"),
        arguments: "{\"sub",
        title: Some("Fixture selection"),
    }));
    let mut evidence = false;
    let preview = loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Live(event) => match event.operation {
                LiveOperation::Put { item } if matches!(item.details, LiveKind::ModelToolEvidence { .. }) => {
                    evidence = true;
                }
                LiveOperation::Put { item } if item.key == "live:tool_call:fixture-titled-call" => break item,
                LiveOperation::Remove { .. } => {}
                _ => panic!("unexpected live operation before the preview"),
            },
            _ => panic!("unexpected observation record before the tool_call preview"),
        }
    };
    assert!(evidence, "the tool fragment is recorded as model-output evidence");
    let LiveKind::ToolCall { ref call_id, ref name, index, ref arguments, ref title } = preview.details else {
        panic!("expected a tool_call preview")
    };
    assert_eq!((call_id.as_str(), name.as_str(), index), ("fixture-titled-call", "fixture__choose_fixture_value", 0));
    assert_eq!(arguments, "{\"sub");
    assert_eq!(title.as_deref(), Some("Fixture selection"));
    // The public wire shape is `title` present only when declared.
    let public = serde_json::to_value(&preview).unwrap();
    assert_eq!(public["title"], "Fixture selection");

    // Later fragments append arguments and never carry or change the title.
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: None,
        name: None,
        arguments: "ject\":\"alpha\"}",
        title: None,
    }));
    let appended = loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Live(event) => match event.operation {
                LiveOperation::Append { key, field: AppendField::Arguments, offset, text, .. }
                    if key == preview.key => break (offset, text),
                LiveOperation::Append { .. } => {}
                _ => panic!("unexpected live operation after the preview"),
            },
            _ => panic!("unexpected observation record after the tool_call preview"),
        }
    };
    assert_eq!(appended, (5, "ject\":\"alpha\"}".to_owned()));
    // A repeated identity with a different title does not rewrite the declared one.
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("fixture-titled-call"),
        name: Some("fixture__choose_fixture_value"),
        arguments: "",
        title: Some("Late replacement"),
    }));
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    let stored = &snapshot.items[&preview.key];
    assert!(matches!(&stored.details, LiveKind::ToolCall { title, arguments, .. }
        if title.as_deref() == Some("Fixture selection") && arguments == "{\"subject\":\"alpha\"}"));
    live.join().await;
}

// @proves CF-30 SV-13
#[tokio::test]
async fn oversized_tool_argument_delta_is_redacted_before_limiting_the_preview() {
    let fixture = Fixture::new().await;
    let mut reader = fixture.bus.subscribe(target(&fixture.run)).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    let secret = "synthetic-fixture-secret";
    live.set_model_redactor(Arc::new(OutputRedactor::from_values(vec![
        zeroize::Zeroizing::new(secret.to_owned()),
    ])));
    live.progress(fixture.event(RunProgressKind::AttemptStarted));

    let wire = format!(
        r#"{{"path":"fixture.txt","content":"{}safe\u0020tail"}}"#,
        r"\u0073ynthetic-fixture-secret\n".repeat(2500),
    );
    let expected = format!(
        r#"{{"path":"fixture.txt","content":"{}safe\u0020tail"}}"#,
        r"[redacted]\n".repeat(2500),
    );
    assert!(wire.len() > MAX_TOOL_ARGUMENT_PREVIEW_BYTES);
    assert!(expected.len() < MAX_TOOL_ARGUMENT_PREVIEW_BYTES);
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("large-write"),
        name: Some("Write"),
        arguments: &wire,
        title: None,
    }));
    live.progress(fixture.event(RunProgressKind::TextDelta("fixture delimiter")));

    let key = "live:tool_call:large-write";
    let mut result = String::new();
    loop {
        let ObservationRecord::Live(event) = next(&mut reader, &mut position).await else {
            continue;
        };
        match event.operation {
            LiveOperation::Put { item } => match item.details {
                LiveKind::ToolCall { arguments, .. } if item.key == key => result = arguments,
                LiveKind::Text { text, .. } if text == "fixture delimiter" => break,
                _ => (),
            },
            LiveOperation::Append { key: appended, field: AppendField::Arguments, offset, text, .. }
                if appended == key =>
            {
                assert_eq!(offset, result.chars().count() as u64);
                result.push_str(&text);
            }
            _ => (),
        }
    }
    assert!(
        result == expected,
        "preview must retain the redacted document, including the tail beyond the raw byte limit (got {} bytes)",
        result.len(),
    );
    live.join().await;
}

#[tokio::test]
async fn tool_call_preview_without_a_declared_title_omits_the_field_and_decodes_older_entries() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(_)));
    // An empty string from a producer is treated as an absent title.
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("fixture-untitled-call"),
        name: Some("Read"),
        arguments: "{}",
        title: Some(""),
    }));
    let preview = loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Live(event) => match event.operation {
                LiveOperation::Put { item } if item.key == "live:tool_call:fixture-untitled-call" => break item,
                LiveOperation::Put { .. } | LiveOperation::Remove { .. } => {}
                _ => panic!("unexpected live operation for the untitled call"),
            },
            _ => panic!("unexpected observation record for the untitled call"),
        }
    };
    assert!(matches!(preview.details, LiveKind::ToolCall { title: None, .. }));
    let public = serde_json::to_value(&preview).unwrap();
    assert!(public.get("title").is_none(), "no declared title must not fabricate one: {public}");
    assert!(!public.to_string().contains("\"title\""));
    live.join().await;

    // LiveItem must stay decodable for entries Redis already holds without the field.
    let older = serde_json::json!({
        "key":"live:tool_call:legacy","run_id":fixture.run.run_id,"step":1,"started_at":1.0,
        "kind":"tool_call","call_id":"legacy","name":"Read","index":0,"arguments":"{}"
    });
    let item: LiveItem = serde_json::from_value(older).unwrap();
    assert!(matches!(item.details, LiveKind::ToolCall { title: None, call_id, .. } if call_id == "legacy"));
}

#[tokio::test]
async fn next_run_installs_committed_revision_before_replacing_old_live() {
    let bus: SharedMessageBus = Arc::new(LocalObservation::new());
    ordered_handoff(bus.clone(), bus).await;
}

async fn ordered_handoff(old_bus: SharedMessageBus, new_bus: SharedMessageBus) {
    let mut fixture = Fixture::new().await;
    fixture.bus = old_bus;
    let target = target(&fixture.run);
    let mut reader = new_bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let old = fixture.attach();
    old.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == fixture.version.revision as i64)
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item } if item.run_id == fixture.run.run_id))
    );

    // The old Run ends durably, but its observation callback is delayed until after takeover.
    let terminal = fixture.finish().await;
    let (replacement, lease, opened) = fixture.open_next_run().await;
    assert_ne!(replacement.run_id, fixture.run.run_id);
    assert!(opened.revision > terminal.revision);
    let current = RunLive::start(
        fixture.store.clone(),
        new_bus.clone(),
        fixture.stop.subscribe(),
    );
    current.bind(&replacement, &lease, opened);
    let event = |kind| RunProgressEvent {
        run: &replacement,
        ..fixture.event(kind)
    };
    current.progress(event(RunProgressKind::AttemptStarted));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == opened.revision as i64)
    );
    let old_key = format!("live:{}:1:attempt", fixture.run.run_id);
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == &[old_key]))
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if item.run_id == replacement.run_id && item.step == 1))
    );

    let binding = new_bus.live_binding(target).await.unwrap().unwrap();
    old.mute();
    old.progress(fixture.event(RunProgressKind::TextDelta("late")));
    old.committed(&fixture.run, terminal, RunLiveCommit::Ended);
    old.join().await;
    assert!(new_bus.live_binding(target).await.unwrap() == Some(binding));
    current.progress(event(RunProgressKind::TextDelta("fixture")));
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { .. }))
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if item.run_id == replacement.run_id && item.step == 1
            && matches!(item.details, LiveKind::Text { .. })))
    );
    current.join().await;
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn independent_redis_nodes_observe_ordered_run_handoff() {
    use crate::redis_observation::tests::IsolatedRedis;

    let redis = IsolatedRedis::start().await;
    let node = |namespace| Arc::new(redis.bus_at(0, namespace));
    let first = node("run-live-handoff-fixture");
    let second = node("run-live-handoff-fixture");
    ordered_handoff(first, second).await;
    activation::check_opening_hints(&Fixture::new().await, node("run-live-opening-fixture")).await;
    activation::check_late_activation(
        node("run-live-activation-fixture"),
        node("run-live-activation-fixture"),
    )
    .await;
    compaction::assert_no_watch_appends(node("run-live-compaction-fixture")).await;
}

#[tokio::test]
async fn lost_lease_rejects_activation_and_does_not_create_a_terminal_cue() {
    let fixture = Fixture::new().await;
    assert!(
        fixture
            .store
            .release_lease(
                &fixture.run.session_id,
                &fixture.run.agent_id,
                &fixture.lease
            )
            .await
            .unwrap()
    );
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("fixture")));
    live.join().await;
    assert!(fixture.bus.live_binding(target).await.unwrap().is_none());
    assert_eq!(
        fixture.bus.observation_snapshot(target).await.unwrap().rev,
        0
    );
    assert!(
        tokio::time::timeout(Duration::ZERO, reader.reader.next(&reader.start))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn adjacent_fragments_survive_a_burst_before_the_publisher_runs() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if matches!(item.details, LiveKind::ModelAttempt { .. }))));

    let fragment_count = PROGRESS_SLOTS * 8;
    for _ in 0..fragment_count {
        live.progress(fixture.event(RunProgressKind::TextDelta("字")));
    }
    let expected = "字".repeat(fragment_count);
    let mut observed = String::new();
    while observed.len() < expected.len() {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await {
            match event.operation {
                LiveOperation::Put { item } => {
                    if let LiveKind::Text { text, .. } = item.details {
                        observed = text;
                    }
                }
                LiveOperation::Append { field: AppendField::Text, offset, text, .. } => {
                    assert_eq!(offset, observed.chars().count() as u64);
                    observed.push_str(&text);
                }
                _ => (),
            }
        }
    }
    assert_eq!(observed, expected);
    live.join().await;
}

#[tokio::test]
async fn a_full_progress_queue_does_not_hide_the_next_model_step() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if matches!(item.details, LiveKind::ModelAttempt { .. }))));

    for index in 0..=PROGRESS_SLOTS {
        let kind = if index % 2 == 0 {
            RunProgressKind::ReasoningDelta("thought")
        } else {
            RunProgressKind::TextDelta("part")
        };
        live.progress(fixture.event(kind));
    }
    assert_eq!(live.progress_queue.lock().unwrap().dropped_model_through, Some((1, 1)));
    let version = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "first-step", json!({})),
        row(RunRowKind::ModelCall, "first-call", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "first answer", "tool_calls": []},
        })),
        row(RunRowKind::StepEnded, "first-end", json!({"outcome": "completed"})),
    ]).await;
    live.committed(&fixture.run, version, RunLiveCommit::Step(1));
    loop {
        if matches!(next(&mut reader, &mut position).await,
            ObservationRecord::Docs { revision } if revision == version.revision as i64) {
            break;
        }
    }

    for kind in [RunProgressKind::AttemptStarted, RunProgressKind::ReasoningDelta("next thought"),
        RunProgressKind::TextDelta("next answer")]
    {
        live.progress(RunProgressEvent {
            step: NonZeroU64::new(2).unwrap(),
            ..fixture.event(kind)
        });
    }
    let (mut attempting, mut thinking) = (false, false);
    loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Put { item } = event.operation
            && item.step == 2
        {
            match item.details {
                LiveKind::ModelAttempt { .. } => attempting = true,
                LiveKind::Thinking { text, .. } if text == "next thought" => thinking = true,
                LiveKind::Text { text, .. } if text == "next answer" => break,
                _ => (),
            }
        }
    }
    assert!(attempting && thinking);
    live.join().await;
}

// A fragment that finds a free slot but a full command channel — a publication
// stalled behind control traffic — is refused for the same reason as one that
// finds no slot, and the consequence is the same and is deliberate: the
// refused fragment is gone (its slot permit is dropped with it), so the rest
// of this `(step, attempt)` is dropped too. Delivering a later fragment
// without it would leave a hole in the text that every later `append` offset
// misreports (SV-13). This pins that the two capacity refusals are one
// decision, and that neither leaks a slot.
// @proves SV-13
#[tokio::test]
async fn a_fragment_refused_by_a_full_channel_drops_the_rest_of_the_attempt_like_a_full_slot() {
    let fixture = Fixture::new().await;
    let (resume, held) = watch::channel(false);
    let live = RunLive::start_stalled(fixture.store.clone(), fixture.bus.clone(), fixture.stop.subscribe(), held);
    live.bind(&fixture.run, &fixture.lease, fixture.version);
    // The Bind holds one place. Fill the rest with control traffic, which
    // takes a channel place and no progress slot, until the channel is full
    // while every progress slot is still free.
    while live.commands.capacity() > 0 {
        live.send_control(Command::CompactionDispatched(LiveItem {
            key: "live:run:1:compaction".into(), run_id: fixture.run.run_id.clone(), step: 1,
            started_at: 1.0, details: LiveKind::Compaction { label: "fixture".into() },
        })).expect("room in the channel until it is full");
    }
    assert_eq!(live.commands.capacity(), 0, "the channel is full");
    assert_eq!(live.slots.available_permits(), PROGRESS_SLOTS, "and every progress slot is free");

    // The attempt's own first record is refused here, before any text exists.
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert_eq!(
        live.progress_queue.lock().unwrap().dropped_model_through,
        Some((1, 1)),
        "a refusal with a free slot and a full channel drops the attempt exactly as a full slot does"
    );
    assert_eq!(live.slots.available_permits(), PROGRESS_SLOTS, "the refused fragment's slot goes back at once");
    // Text that follows is refused without touching the channel or a slot, so
    // it can never be published after the refused record as a hole-free prefix.
    live.progress(fixture.event(RunProgressKind::TextDelta("after the refusal")));
    assert_eq!(live.commands.capacity(), 0);
    assert_eq!(live.slots.available_permits(), PROGRESS_SLOTS);

    // Release the publisher: what it drains is the control traffic only. No
    // model record of this attempt was ever queued, so nothing of it is
    // published and no `append` can name an offset the consumer did not see.
    resume.send_replace(true);
    timeout(Duration::from_secs(5), async {
        while live.commands.capacity() < PROGRESS_SLOTS + CONTROL_SLOTS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the publisher drains the held traffic");
    live.join().await;
}

#[tokio::test]
async fn a_dropped_model_fragment_does_not_hide_a_retry_or_later_tools_in_the_same_step() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if matches!(item.details, LiveKind::ModelAttempt { attempt: 1 }))));

    // A burst that outgrows the progress slots drops this attempt's model
    // stream from the first refused fragment on. (An oversized delta no longer
    // does: it is split and queued, see the split-delta tests below.)
    // Alternating kinds: adjacent same-kind deltas coalesce into one fragment.
    for index in 0..=PROGRESS_SLOTS {
        let kind = if index % 2 == 0 {
            RunProgressKind::ReasoningDelta("burst")
        } else {
            RunProgressKind::TextDelta("burst")
        };
        live.progress(fixture.event(kind));
    }
    live.progress(fixture.event(RunProgressKind::TextDelta("after the gap")));
    assert_eq!(
        live.progress_queue.lock().unwrap().dropped_model_through,
        Some((1, 1)),
        "the burst must have put this attempt's model stream into the dropped state"
    );
    // The refused model stream must not stall the worker: the fragments that
    // were admitted before the slots filled are still published, and each one
    // releases its slot as it is handled. Wait for that drain (deterministic:
    // the condition, not a fixed delay) before the tool output below, which
    // needs a free slot like any other progress.
    timeout(Duration::from_secs(5), async {
        while live.slots.available_permits() != PROGRESS_SLOTS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the worker drains the admitted burst and frees every slot");
    for kind in [RunProgressKind::AttemptStarted, RunProgressKind::TextDelta("retry text")] {
        live.progress(RunProgressEvent { attempt: 2, ..fixture.event(kind) });
    }
    live.tool_dispatched(&fixture.run, "first-tool");
    live.tool_dispatched(&fixture.run, "second-tool");
    // Tool output keeps its own size rule: one oversized output is dropped
    // whole, and only for its own call.
    let oversized = "x".repeat(MAX_FRAGMENT_BYTES + 1);
    live.tool_output(&fixture.run.run_id, 1, "first-tool", &oversized);
    live.tool_output(&fixture.run.run_id, 1, "first-tool", "after the gap");
    live.tool_output(&fixture.run.run_id, 1, "second-tool", "tool text");

    let mut retry_visible = false;
    let mut first_attempt_text = String::new();
    loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
        {
            // Collect every body of attempt 1 that reaches the document.
            if !retry_visible {
                match &event.operation {
                    LiveOperation::Put { item } => match &item.details {
                        LiveKind::Text { attempt: 1, text, .. } | LiveKind::Thinking { attempt: 1, text, .. } => {
                            first_attempt_text.push_str(text);
                        }
                        _ => (),
                    },
                    LiveOperation::Append { field: AppendField::Text, text, .. } => {
                        first_attempt_text.push_str(text);
                    }
                    _ => (),
                }
            }
            if let LiveOperation::Put { item } = event.operation {
                match item.details {
                    LiveKind::Text { attempt, text, .. } if attempt == 2 => {
                        assert_eq!(text, "retry text");
                        retry_visible = true;
                    }
                    LiveKind::Text { attempt, .. } => assert_eq!(attempt, 1, "only attempts 1 and 2 exist"),
                    LiveKind::ToolOutput { call_id, text, .. } => {
                        assert_eq!(
                            (call_id.as_str(), text.as_str()),
                            ("second-tool", "tool text"),
                            "first-tool's oversized and post-drop outputs stay dropped; second-tool is untouched"
                        );
                        break;
                    }
                    _ => (),
                }
            }
        }
    }
    assert!(retry_visible);
    assert!(
        !first_attempt_text.contains("after the gap"),
        "a fragment refused at the drop point never reaches the document; got {first_attempt_text:?}"
    );
    assert!(first_attempt_text.contains("burst"), "fragments queued before the drop point stay visible");
    live.join().await;
}

// @proves R-09 SV-13 MB-06
// A single model delta larger than one fragment is split on UTF-8 character
// boundaries and queued piece by piece, exactly like a tool-call argument
// delta, instead of being discarded. Before this, one oversized delta also
// marked every later delta of this `(step, attempt)` as dropped. The 4-byte
// character below straddles the split point, so the first piece has to back up
// to the previous character boundary rather than cut the character in half.
// Both text and thinking deltas take the same path.
fn delta_kind<'a>(thinking: bool, delta: &'a str) -> RunProgressKind<'a> {
    if thinking {
        RunProgressKind::ReasoningDelta(delta)
    } else {
        RunProgressKind::TextDelta(delta)
    }
}

async fn assert_oversized_delta_is_split(thinking: bool) {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    let body = |details: &LiveKind| match details {
        LiveKind::Text { text, .. } if !thinking => Some(text.clone()),
        LiveKind::Thinking { text, .. } if thinking => Some(text.clone()),
        _ => None,
    };
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if matches!(item.details, LiveKind::ModelAttempt { attempt: 1 }))));

    let oversized = format!("{}😀{}", "a".repeat(MAX_FRAGMENT_BYTES - 2), "b".repeat(98));
    assert_eq!(oversized.len(), MAX_FRAGMENT_BYTES + 100);
    assert!(!oversized.is_char_boundary(MAX_FRAGMENT_BYTES), "the 4-byte emoji straddles the split point");

    live.progress(fixture.event(delta_kind(thinking, &oversized)));
    live.progress(fixture.event(delta_kind(thinking, "-after")));
    assert_eq!(
        live.progress_queue.lock().unwrap().dropped_model_through,
        None,
        "a split delta must not mark this attempt's later deltas as dropped"
    );

    // The first `put` carries the first piece; the rest arrive as appends.
    let mut observed = String::new();
    let mut pieces = 0u32;
    loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await {
            match event.operation {
                LiveOperation::Put { item } => {
                    if let Some(text) = body(&item.details) {
                        assert_eq!(text.len(), MAX_FRAGMENT_BYTES - 2, "the first piece ends at the character boundary before MAX");
                        observed = text;
                        pieces += 1;
                    }
                }
                LiveOperation::Append { field: AppendField::Text, offset, text, .. } => {
                    assert_eq!(offset, observed.chars().count() as u64);
                    observed.push_str(&text);
                    pieces += 1;
                }
                _ => (),
            }
        }
        if observed.ends_with("-after") {
            break;
        }
    }
    assert_eq!(observed, format!("{oversized}-after"), "every byte of the split delta reaches the live document, in order");
    // The delta is two queued pieces: the first goes out as the entry's `put`,
    // the second (102 bytes) coalesces with the following delta into one `append`.
    // A dropped delta would have left only the `-after` put.
    assert_eq!(pieces, 2, "the delta is split into two pieces, neither dropped");
    assert!(!live.muted.load(Ordering::Relaxed), "splitting must not mute the writer");
    live.join().await;
}

#[tokio::test]
async fn an_oversized_text_delta_is_split_on_character_boundaries_and_keeps_later_deltas() {
    assert_oversized_delta_is_split(false).await;
}

#[tokio::test]
async fn an_oversized_reasoning_delta_is_split_on_character_boundaries_and_keeps_later_deltas() {
    assert_oversized_delta_is_split(true).await;
}

// @proves R-09 SV-13
// A tool call's identity arrives before any argument does: the model stream
// emits one `ToolCallDelta` carrying `call_id` and `name` with an EMPTY
// `arguments`, and the argument fragments after it carry no identity at all
// (engine-runtime `model_http/stream.rs`: `first_identity || !delta.is_empty()`).
// SV-13 publishes the `tool_call` entry "immediately once a non-empty call id
// and tool name are received". That first delta must therefore be queued even
// though there is nothing to split — a splitter that skips empty input loses
// the identity, and no later fragment can supply it, so the entry never
// appears. Found by `bash_device_process::model_output_redaction::
// mid_run_config_change_updates_live_mask_on_next_step`.
#[tokio::test]
async fn a_tool_call_identity_with_empty_arguments_still_publishes_its_preview() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));

    // Exactly the three deltas the Responses adapter emits for
    // `output_item.added(arguments: "")` followed by two argument deltas.
    let arguments = "{\"command\":\"printf ok > 乙.txt\"}";
    let split = arguments.find('乙').unwrap();
    let (head, tail) = arguments.split_at(split);
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0,
        call_id: Some("identity-call"),
        name: Some("Bash"),
        arguments: "",
        title: None,
    }));
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0, call_id: None, name: None, arguments: head, title: None,
    }));
    live.progress(fixture.event(RunProgressKind::ToolCallDelta {
        index: 0, call_id: None, name: None, arguments: tail, title: None,
    }));

    let key = "live:tool_call:identity-call";
    // Loop until the entry's `put` arrives; a missing one times out in `next`.
    loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Put { item } = event.operation
            && item.key == key
        {
            assert!(matches!(&item.details, LiveKind::ToolCall { call_id, name, index: 0, .. }
                if call_id == "identity-call" && name == "Bash"),
                "the identity-only first delta must publish the tool_call entry for {key}");
            break;
        }
    }
    // The argument fragments then land on that same entry.
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    let Some(item) = snapshot.items.get(key) else {
        panic!("the tool_call entry must still be in the document")
    };
    let LiveKind::ToolCall { arguments: shown, .. } = &item.details else {
        panic!("expected a tool_call entry")
    };
    assert_eq!(shown, arguments, "later argument fragments append to the identified preview");
    assert!(!live.muted.load(Ordering::Relaxed));
    live.join().await;
}

#[tokio::test]
async fn keeps_terminal_delivery_available_when_progress_fills() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    for index in 0..PROGRESS_SLOTS {
        let kind = if index % 2 == 0 {
            RunProgressKind::ReasoningDelta("thought")
        } else {
            RunProgressKind::TextDelta("fixture")
        };
        live.progress(fixture.event(kind));
    }
    assert_eq!(live.progress_queue.lock().unwrap().dropped_model_through, Some((1, 1)));
    assert!(live.commands.capacity() >= CONTROL_SLOTS - 1);
    let terminal = fixture.finish().await;
    live.committed(&fixture.run, terminal, RunLiveCommit::Ended);
    live.join().await;
    loop {
        if matches!(next(&mut reader, &mut position).await,
            ObservationRecord::Docs { revision } if revision == terminal.revision as i64) {
            break;
        }
    }
    assert!(
        fixture
            .bus
            .observation_snapshot(target)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

#[derive(Clone)]
struct PurposeProbe {
    store: SqliteProvider,
    purposes: Arc<Mutex<Vec<Option<LeaseReadPurpose>>>>,
}

impl PurposeProbe {
    fn new(store: &SqliteProvider) -> Self {
        Self { store: store.clone(), purposes: Arc::default() }
    }
}

impl LeaseStore for PurposeProbe {
    async fn acquire_lease(
        &self,
        session: &str,
        agent: &str,
        holder: &str,
    ) -> Result<Option<LeaseGrant>, StoreError> {
        self.store.acquire_lease(session, agent, holder).await
    }

    async fn renew_lease(
        &self,
        session: &str,
        agent: &str,
        lease: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.store.renew_lease(session, agent, lease).await
    }

    async fn lease_status(
        &self,
        session: &str,
        agent: &str,
        lease: &LeaseToken,
    ) -> Result<LeaseStatus, StoreError> {
        self.purposes.lock().unwrap().push(
            anywhere_engine_store::store::current_lease_read_purpose(),
        );
        self.store.lease_status(session, agent, lease).await
    }

    async fn release_lease(
        &self,
        session: &str,
        agent: &str,
        lease: &LeaseToken,
    ) -> Result<bool, StoreError> {
        self.store.release_lease(session, agent, lease).await
    }
}

impl CommittedDocsStore for PurposeProbe {
    async fn committed_docs(
        &self,
        product_id: &str,
        target: ObserveTarget<'_>,
        since: i64,
        through: i64,
    ) -> Result<DocsBatch, ObserveError> {
        self.store.committed_docs(product_id, target, since, through).await
    }
}

// Step 0.4: the live publisher's `held_for` lease check is independent —
// no adjacent commit of this Run covers it.
#[tokio::test]
async fn held_for_labels_its_lease_read_independent() {
    let fixture = Fixture::new().await;
    let probe = PurposeProbe::new(&fixture.store);
    let attachment = Attachment {
        run: fixture.run.clone(),
        lease: fixture.lease.clone(),
        opened_revision: fixture.version.revision as i64,
    };
    assert!(held_for(&probe, &attachment, REQUIRED_LEASE_SECONDS, None).await);
    assert_eq!(
        *probe.purposes.lock().unwrap(),
        [Some(LeaseReadPurpose::Independent)],
    );
}

#[tokio::test]
async fn settling_after_first_output_skips_the_lease_read_but_later_progress_checks_it() {
    use anywhere_engine_runtime::model_port::AttemptOutcome;
    use tokio::time::{advance, pause, resume};

    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let probe = PurposeProbe::new(&fixture.store);
    let read_count = || probe.purposes.lock().unwrap().len();
    let live = RunLive::start(probe.clone(), fixture.bus.clone(), fixture.stop.subscribe());
    live.bind(&fixture.run, &fixture.lease, fixture.version);
    let progress = |attempt, kind| live.progress(RunProgressEvent {
        attempt,
        ..fixture.event(kind)
    });
    let attempt_key = format!("live:{}:1:attempt", fixture.run.run_id);

    progress(1, RunProgressKind::AttemptStarted);
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item } if item.key == attempt_key)));
    progress(1, RunProgressKind::AttemptEnded { outcome: AttemptOutcome::Failed });
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == std::slice::from_ref(&attempt_key))));

    progress(2, RunProgressKind::AttemptStarted);
    progress(2, RunProgressKind::TextDelta("partial"));
    loop {
        if matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
            if matches!(&event.operation, LiveOperation::Put { item } if matches!(item.details, LiveKind::Text { .. })))
        {
            break;
        }
    }
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(!snapshot.items.contains_key(&attempt_key));
    let before_settle = read_count();
    let version = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(RunRowKind::ModelCall, "model-1", json!({
            "outcome": "completed", "attempts": 2,
            "retries": [{"failure_kind": "retryable", "reason": "fixture", "retry_after_ms": 0}],
            "message": {"role": "assistant", "content": "partial", "tool_calls": []},
        })),
    ]).await;
    pause();
    advance(LEASE_RECHECK_INTERVAL).await;
    resume();
    progress(2, RunProgressKind::AttemptEnded { outcome: AttemptOutcome::Completed });
    // A committed docs cue drains the preceding attempt end in queue order.
    live.committed(&fixture.run, version, RunLiveCommit::Step(1));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == version.revision as i64));
    let retired_revision = snapshot.rev + 1;
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if event.rev == retired_revision && matches!(event.operation, LiveOperation::Remove { .. })));
    let after_settle = read_count();
    assert_eq!(after_settle, before_settle, "an already retired marker needs no lease read");

    assert!(fixture.store.release_lease(&fixture.run.session_id, &fixture.run.agent_id, &fixture.lease)
        .await.unwrap());
    live.progress(RunProgressEvent {
        step: NonZeroU64::new(2).unwrap(),
        ..fixture.event(RunProgressKind::AttemptStarted)
    });
    // Drain the queued attempt without join() preemptively muting progress.
    drop(live.commands);
    timeout(DRAIN_BUDGET, live.worker).await.unwrap().unwrap();
    assert_eq!(read_count(), after_settle + 1);
    assert_eq!(fixture.bus.observation_snapshot(target).await.unwrap().rev, retired_revision);
    reader.reader.close().await.unwrap();
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
