// @proves SV-13 MB-08
use std::sync::atomic::AtomicUsize;

use crate::message_bus::{BusFuture, Hint, HintReader, LiveChallenge, LiveSnapshot, MessageBus};
use tokio::sync::Notify;

use super::*;

struct FirstActivation {
    bus: SharedMessageBus,
    reached: Notify,
    resume: Notify,
    attempts: AtomicUsize,
    hints: AtomicUsize,
}

impl FirstActivation {
    fn gated(bus: SharedMessageBus) -> Arc<Self> {
        Arc::new(Self {
            bus,
            reached: Notify::new(),
            resume: Notify::new(),
            attempts: AtomicUsize::new(0),
            hints: AtomicUsize::new(0),
        })
    }
}

impl MessageBus for FirstActivation {
    fn subscribe<'a>(
        &'a self,
        target: Target<'a>,
    ) -> BusFuture<'a, ObservationSubscription> {
        self.bus.subscribe(target)
    }

    fn observation_snapshot<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveSnapshot> {
        self.bus.observation_snapshot(target)
    }

    fn prepare_live<'a>(&'a self, target: Target<'a>) -> BusFuture<'a, LiveChallenge> {
        self.bus.prepare_live(target)
    }

    fn activate_live<'a>(
        &'a self,
        target: Target<'a>,
        challenge: &'a LiveChallenge,
        owner: &'a str,
    ) -> BusFuture<'a, LiveBinding> {
        Box::pin(async move {
            if self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                self.reached.notify_one();
                self.resume.notified().await;
            }
            self.bus.activate_live(target, challenge, owner).await
        })
    }

    fn publish_observation<'a>(
        &'a self,
        target: Target<'a>,
        event: ObservationEvent,
    ) -> BusFuture<'a, PublishOutcome> {
        if matches!(event, ObservationEvent::Docs { .. }) {
            self.hints.fetch_add(1, Ordering::Relaxed);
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

pub(super) async fn check_late_activation(old_bus: SharedMessageBus, next_bus: SharedMessageBus) {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = next_bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let old_gate = FirstActivation::gated(old_bus);
    let next_gate = FirstActivation::gated(next_bus.clone());

    let old = RunLive::start(
        fixture.store.clone(),
        old_gate.clone(),
        fixture.stop.subscribe(),
    );
    old.bind(&fixture.run, &fixture.lease, fixture.version);
    old.progress(fixture.event(RunProgressKind::AttemptStarted));
    timeout(HANDSHAKE_BUDGET, old_gate.reached.notified())
        .await
        .unwrap();

    fixture.finish().await;
    let (replacement, lease, opened) = fixture.open_next_run().await;
    let current = RunLive::start(
        fixture.store.clone(),
        next_gate.clone(),
        fixture.stop.subscribe(),
    );
    current.bind(&replacement, &lease, opened);
    current.progress(RunProgressEvent {
        run: &replacement,
        ..fixture.event(RunProgressKind::AttemptStarted)
    });
    timeout(HANDSHAKE_BUDGET, next_gate.reached.notified())
        .await
        .unwrap();

    // The former owner reaches CAS only after the next Run holds the SQL lease.
    old_gate.resume.notify_one();
    old.join().await;
    assert_eq!(old_gate.attempts.load(Ordering::Relaxed), 1);
    assert!(
        next_bus
            .live_binding(target)
            .await
            .unwrap()
            .is_some_and(|binding| { binding.owner == fixture.lease.observation_owner() })
    );
    assert!(
        next_bus
            .observation_snapshot(target)
            .await
            .unwrap()
            .items
            .is_empty()
    );

    next_gate.resume.notify_one();
    loop {
        match next(&mut reader, &mut position).await {
            ObservationRecord::Docs { .. } => continue,
            ObservationRecord::Live(event) => {
                assert!(matches!(&event.operation, LiveOperation::Put { item }
                    if item.run_id == replacement.run_id && item.step == 1));
                break;
            }
            _ => panic!("expected the successor to activate after the stale challenge"),
        }
    }
    assert_eq!(next_gate.attempts.load(Ordering::Relaxed), 2);
    assert!(
        next_bus
            .live_binding(target)
            .await
            .unwrap()
            .is_some_and(|binding| { binding.owner == lease.observation_owner() })
    );
    current.join().await;
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn mcp_burst_preserves_model_and_tool_progress() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let gate = FirstActivation::gated(fixture.bus.clone());
    let live = RunLive::start(fixture.store.clone(), gate.clone(), fixture.stop.subscribe());
    live.bind(&fixture.run, &fixture.lease, fixture.version);
    timeout(HANDSHAKE_BUDGET, gate.reached.notified()).await.unwrap();

    // Keep the consumer blocked until every producer has handed off its progress.
    let mut sources: Vec<_> = (0..MAX_MCP_NOTICES)
        .map(|index| live.mcp_prepare(&fixture.run.run_id, 0, &format!("source-{index}")))
        .collect();
    assert!(MAX_MCP_NOTICES > PROGRESS_SLOTS + CONTROL_SLOTS);
    assert!(live.mcp_prepare(&fixture.run.run_id, 0, "overflow").is_none());
    live.progress(fixture.event(RunProgressKind::AttemptStarted));
    live.progress(fixture.event(RunProgressKind::TextDelta("model output")));
    live.tool_dispatched(&fixture.run, "fixture-call");
    live.tool_output(&fixture.run.run_id, 1, "fixture-call", "tool output");
    assert!(!live.muted.load(Ordering::Relaxed));
    assert!(sources.iter().all(Option::is_some));
    // The finished sources coalesce away while the consumer is still blocked.
    sources.truncate(2);
    gate.resume.notify_one();

    let mut notices = HashMap::new();
    let mut model_seen = false;
    let mut tool_seen = false;
    while !(model_seen && tool_seen && notices.len() == 2) {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Put { item } = event.operation
        {
            match item.details {
                LiveKind::McpPrepare { name } => {
                    assert!(matches!(name.as_str(), "source-0" | "source-1"));
                    assert!(notices.insert(name, item.key).is_none());
                }
                LiveKind::Text { text, .. } => model_seen = text == "model output",
                LiveKind::ToolOutput { text, .. } => tool_seen = text == "tool output",
                _ => {},
            }
        }
    }

    sources.pop();
    let retired = &notices["source-1"];
    loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Remove { keys } = event.operation
            && keys.contains(retired)
        {
            assert!(!keys.contains(&notices["source-0"]));
            break;
        }
    }
    assert!(fixture.bus.observation_snapshot(target).await.unwrap().items.contains_key(&notices["source-0"]));
    let ended = fixture.finish().await;
    live.committed(&fixture.run, ended, RunLiveCommit::Ended);
    live.join().await;
    drop(sources);
    assert!(fixture.bus.observation_snapshot(target).await.unwrap().items.is_empty());
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn mcp_notice_is_withdrawn_when_the_node_drains_an_active_run() {
    let fixture = Fixture::new().await;
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    let source = live.mcp_prepare(&fixture.run.run_id, 0, "stopping").unwrap();
    let key = loop {
        if let ObservationRecord::Live(event) = next(&mut reader, &mut position).await
            && let LiveOperation::Put { item } = event.operation
            && matches!(item.details, LiveKind::McpPrepare { .. })
        {
            break item.key;
        }
    };
    let binding = fixture.bus.live_binding(target).await.unwrap().unwrap();
    fixture.stop.send_replace(true);
    live.join().await;
    drop(source);
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(!snapshot.items.contains_key(&key));
    assert!(fixture.bus.live_binding(target).await.unwrap().is_some_and(|current| current == binding));
    reader.reader.close().await.unwrap();
}

#[tokio::test]
async fn memory_activation_retries_after_a_revoked_owner_wins_cas() {
    let bus: SharedMessageBus = Arc::new(LocalObservation::new());
    check_late_activation(bus.clone(), bus).await;
}

// @proves SV-03 SV-13 MB-08
#[tokio::test]
async fn queued_opening_skips_only_the_initial_unbound_hint() {
    let fixture = Fixture::new().await;
    check_opening_hints(&fixture, fixture.bus.clone()).await;
}

pub(super) async fn check_opening_hints(fixture: &Fixture, bus: SharedMessageBus) {
    let scope = target(&fixture.run);
    let mut reader = bus.subscribe(scope).await.unwrap();
    let mut position = reader.start.clone();
    for expected in [0, 1] {
        let gate = FirstActivation::gated(bus.clone());
        gate.resume.notify_one();
        let live = RunLive::start(fixture.store.clone(), gate.clone(), fixture.stop.subscribe());
        live.bind_opening(&fixture.run, &fixture.lease, fixture.version, true);
        live.progress(fixture.event(RunProgressKind::AttemptStarted));
        timeout(HANDSHAKE_BUDGET, gate.reached.notified()).await.unwrap();
        assert_eq!(gate.hints.load(Ordering::Relaxed), expected);
        if expected == 1 {
            assert!(matches!(next(&mut reader, &mut position).await,
                ObservationRecord::Docs { revision } if revision == fixture.version.revision as i64));
        }
        loop {
            match next(&mut reader, &mut position).await {
                ObservationRecord::Live(event) if matches!(&event.operation, LiveOperation::Put { .. }) => break,
                ObservationRecord::Live(_) => continue,
                _ => panic!("unexpected revision hint"),
            }
        }
        live.join().await;
    }
    reader.reader.close().await.unwrap();
}
