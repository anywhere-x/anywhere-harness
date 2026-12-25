// @scenario model-live-retirement-recovery@63e86a1e010d4146
// @scenario terminal-live-retirement-recovery@440640bd37b091d7
// @proves SV-13 MB-06
use std::future::pending;

use anywhere_engine_store::store::{
    LeaseGrant, StoreError,
    observe::{ObserveError, ObserveTarget, docs::{DocsBatch, DocsDelivery}},
};
use tokio::{sync::Notify, time::advance};

use crate::{bus_publication::Publications, maintenance::start_progress_retirement};

use super::*;

/// The normal publisher cannot finish its projection. Lease checks still use SQLite.
#[derive(Clone)]
struct BlockedProjection {
    store: SqliteProvider,
    entered: Arc<Notify>,
}

impl CommittedDocsStore for BlockedProjection {
    async fn committed_docs(
        &self,
        _: &str,
        _: ObserveTarget<'_>,
        _: i64,
        _: i64,
    ) -> Result<DocsBatch, ObserveError> {
        self.entered.notify_one();
        pending().await
    }
}

impl LeaseStore for BlockedProjection {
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

enum Fault {
    ProjectionTimeout,
    Full,
}

#[tokio::test(start_paused = true)]
async fn projection_timeout_recovers_docs_before_exact_step_retirement() {
    check_step_repair(Fault::ProjectionTimeout).await;
}

#[tokio::test(start_paused = true)]
async fn full_queue_recovers_docs_before_exact_step_retirement() {
    check_step_repair(Fault::Full).await;
}

async fn check_step_repair(fault: Fault) {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let projection = BlockedProjection {
        store: fixture.store.clone(),
        entered: Arc::new(Notify::new()),
    };
    let (publications, publisher) = Publications::start(
        fixture.store.clone(),
        fixture.bus.clone(),
        fixture.stop.subscribe(),
    );
    let (retirements, repair) = start_progress_retirement(
        fixture.store.clone(),
        fixture.bus.clone(),
        fixture.stop.subscribe(),
    );
    let live = RunLive::start_with_repair(
        projection.clone(),
        fixture.bus.clone(),
        fixture.stop.subscribe(),
        Some(ObservationRepair { publications, retirements }),
    );
    live.bind(&fixture.run, &fixture.lease, fixture.version);
    let previous = i64::try_from(fixture.version.revision).unwrap();
    assert!(matches!(next(&mut reader, &mut position).await,
        ObservationRecord::Docs { revision } if revision == previous));
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("partial one")));
    let run = &fixture.run.run_id;
    let first_key = expect_text(&mut reader, &mut position, run, 1, "partial one").await;
    let binding = fixture.bus.live_binding(target).await.unwrap().unwrap();

    let version = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(RunRowKind::ModelCall, "model-1", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "committed one", "tool_calls": []},
        })),
    ]).await;
    let committed = i64::try_from(version.revision).unwrap();
    let notify = || live.committed_with_cue(
        &fixture.run, version, RunLiveCommit::Step(1), CommitCue::from_receipt(fixture.version, version),
    );
    match fault {
        Fault::ProjectionTimeout => {
            notify();
            timeout(OPERATION_BUDGET, projection.entered.notified())
                .await
                .expect("the normal publisher entered the blocked projection");
            advance(OPERATION_BUDGET + Duration::from_millis(1)).await;
        }
        Fault::Full => {
            // This test does not yield between occupying the queue and sending.
            let control = live.commands.try_reserve_many(CONTROL_SLOTS).unwrap();
            live.progress(RunProgressEvent {
                attempt: 2,
                ..fixture.event(RunProgressKind::AttemptStarted)
            });
            for index in 1..PROGRESS_SLOTS {
                live.progress(RunProgressEvent {
                    attempt: 2,
                    ..fixture.event(if index % 2 == 0 {
                        RunProgressKind::ReasoningDelta("late thought")
                    } else {
                        RunProgressKind::TextDelta("late step one")
                    })
                });
            }
            assert_eq!(live.commands.capacity(), 0);
            notify();
            drop(control);
        }
    }

    // The reader is already caught up to the opening revision. Its five-second
    // test budget expires before the fifteen-second directory sweep can mask a lost cue.
    assert!(matches!(next(&mut reader, &mut position).await,
        ObservationRecord::Docs { revision } if revision == committed));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys.as_slice() == [first_key.as_str()])));

    let batch = fixture.store.committed_docs(
        target.product_id,
        ObserveTarget { session_id: target.session_id, agent_id: target.agent_id },
        previous,
        committed,
    ).await.unwrap();
    let DocsDelivery::Send(docs) = batch.delivery_after(batch.scope(), previous, committed).unwrap()
    else { panic!("the published revision covers the committed model card") };
    assert!(docs.to_json()["timeline"].as_array().unwrap().iter().any(|item| {
        item["kind"] == "model.call.content"
            && item["run_id"] == run.as_str()
            && item["step"] == 1
            && item["payload"]["content"] == "committed one"
    }));

    fixture.commit(version, &[
        row(RunRowKind::StepEnded, "end-1", json!({"outcome": "completed"})),
    ]).await;
    for kind in [RunProgressKind::AttemptStarted, RunProgressKind::TextDelta("step two")] {
        live.progress(RunProgressEvent { step: NonZeroU64::new(2).unwrap(), ..fixture.event(kind) });
    }
    let next_key = expect_text(&mut reader, &mut position, run, 2, "step two").await;
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(snapshot.items.keys().eq([&next_key]));
    assert!(fixture.bus.live_binding(target).await.unwrap() == Some(binding));

    live.join().await;
    fixture.stop.send_replace(true);
    publisher.join().await.unwrap();
    repair.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn tool_end_repairs_initial_projection_timeout_while_run_stays_open() {
    check_tool_end_repair(Fault::ProjectionTimeout).await;
}

#[tokio::test(start_paused = true)]
async fn tool_end_repairs_full_queue_while_run_stays_open() {
    check_tool_end_repair(Fault::Full).await;
}

async fn check_tool_end_repair(fault: Fault) {
    let fixture = Fixture::new().await;
    let watch_target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(watch_target).await.unwrap();
    let mut position = reader.start.clone();
    let projection = BlockedProjection {
        store: fixture.store.clone(),
        entered: Arc::new(Notify::new()),
    };
    let live = RunLive::start(projection.clone(), fixture.bus.clone(), fixture.stop.subscribe());
    live.bind(&fixture.run, &fixture.lease, fixture.version);
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { .. }));
    let call = "bash-repair";
    let dispatched = fixture.commit(fixture.version, &[
        row(RunRowKind::StepStarted, "tool-step", json!({})),
        row(RunRowKind::ModelCall, "tool-model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[
                {"id":call, "name":"Bash", "arguments":{"command":"echo fixture"}}
            ]},
        })),
        row(RunRowKind::ToolDispatched, "tool-dispatch", json!({"call_id":call,
            "arguments":{"command":"echo fixture"}, "allow_basis":{"kind":"fixture"}})),
    ]).await;
    live.tool_dispatched(&fixture.run, call);
    live.tool_output(&fixture.run.run_id, 1, call, "fixture partial");
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if matches!(&item.details, LiveKind::ToolOutput { call_id, .. } if call_id == call))));
    let ended = fixture.commit(dispatched, &[
        row(RunRowKind::ToolEnded, "tool-end", json!({"call_id":call,"outcome":"completed",
            "message":{"role":"tool","tool_call_id":call,"content":"fixture final"}})),
    ]).await;
    let notify = |cue| {
        assert!(live.tools_committed(&fixture.run, [call].into_iter(), ended, cue));
    };
    match fault {
        Fault::ProjectionTimeout => {
            notify(CommitCue::from_receipt(dispatched, ended));
            timeout(OPERATION_BUDGET, projection.entered.notified()).await.unwrap();
            advance(OPERATION_BUDGET + Duration::from_millis(1)).await;
        }
        Fault::Full => {
            let slots = live.commands.try_reserve_many(CONTROL_SLOTS).unwrap();
            let fragment = "x".repeat(MAX_FRAGMENT_BYTES);
            for _ in 0..PROGRESS_SLOTS {
                live.tool_output(&fixture.run.run_id, 1, call, &fragment);
            }
            assert_eq!(live.commands.capacity(), 0);
            notify(None);
            drop(slots);
        }
    }
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Docs { revision }
        if revision == ended.revision as i64));
    assert!(matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == &[format!("live:tool_output:{call}")])));
    let reopened = fixture.bus.observation_snapshot(watch_target).await.unwrap();
    assert!(reopened.items.is_empty());
    assert!(fixture.store.lease_status(&fixture.run.session_id, &fixture.run.agent_id, &fixture.lease).await
        .is_ok_and(|status| matches!(status, LeaseStatus::Held { .. })));
    live.join().await;
}

async fn expect_text(
    reader: &mut ObservationSubscription,
    position: &mut Cursor,
    run: &str,
    step: u64,
    text: &str,
) -> String {
    let attempt = format!("live:{run}:{step}:attempt");
    assert!(matches!(next(reader, position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if item.key == attempt && matches!(item.details, LiveKind::ModelAttempt { attempt: 1 }))));
    assert!(matches!(next(reader, position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys.as_slice() == [attempt])));
    let key = format!("live:{run}:{step}:text");
    assert!(matches!(next(reader, position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Put { item }
            if item.key == key && item.run_id == run && item.step == step
                && matches!(&item.details, LiveKind::Text { text: observed, .. } if observed == text))));
    key
}
