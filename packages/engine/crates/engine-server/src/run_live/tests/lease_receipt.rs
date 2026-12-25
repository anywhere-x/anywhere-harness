// @scenario live-commit-lease-receipt@2e078159657b2251
// @proves L-03 L-04 R-09 SV-13 MB-06
use super::*;
use tokio::{
    sync::oneshot,
    time::{advance, pause, resume},
};

struct LiveProbe<'a> {
    fixture: &'a Fixture,
    live: RunLive<PurposeProbe>,
    probe: PurposeProbe,
    reader: ObservationSubscription,
    position: Cursor,
    activated_at: Instant,
}

impl<'a> LiveProbe<'a> {
    async fn start(fixture: &'a Fixture) -> Self {
        let reader = fixture.bus.subscribe(target(&fixture.run)).await.unwrap();
        let position = reader.start.clone();
        let probe = PurposeProbe::new(&fixture.store);
        let live = RunLive::start(probe.clone(), fixture.bus.clone(), fixture.stop.subscribe());
        live.bind(&fixture.run, &fixture.lease, fixture.version);
        let mut observed = Self {
            fixture,
            live,
            probe,
            reader,
            position,
            activated_at: Instant::now(),
        };
        observed.publish_attempt(1, 1).await;
        observed.activated_at = Instant::now();
        assert_eq!(
            observed.reads(),
            2,
            "activation checks both sides of the binding CAS"
        );
        observed
    }

    fn attempt(&self, step: u64, attempt: u64) {
        self.live.progress(RunProgressEvent {
            step: NonZeroU64::new(step).unwrap(),
            attempt,
            ..self.fixture.event(RunProgressKind::AttemptStarted)
        });
    }

    async fn publish_attempt(&mut self, step: u64, attempt: u64) {
        self.attempt(step, attempt);
        loop {
            if matches!(
                next(&mut self.reader, &mut self.position).await,
                ObservationRecord::Live(event)
                    if matches!(&event.operation, LiveOperation::Put { item }
                        if item.step == step
                            && matches!(&item.details, LiveKind::ModelAttempt { attempt: current } if *current == attempt))
            ) {
                return;
            }
        }
    }

    fn reads(&self) -> usize {
        self.probe.purposes.lock().unwrap().len()
    }

    async fn drain(mut self) {
        // Keep processing progress already queued, without join() muting it.
        drop(self.live.commands);
        timeout(DRAIN_BUDGET, self.live.worker)
            .await
            .unwrap()
            .unwrap();
        self.reader.reader.close().await.unwrap();
    }
}

async fn advance_to(at: Instant) {
    pause();
    advance(at.saturating_duration_since(Instant::now())).await;
    resume();
}

async fn commit_step(fixture: &Fixture, expected: RunVersion, step: u64) -> (RunVersion, f64) {
    let rows = [
        row(RunRowKind::StepStarted, &format!("start-{step}"), json!({})),
        row(
            RunRowKind::ModelCall,
            &format!("model-{step}"),
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "saved", "tool_calls": []},
            }),
        ),
        row(
            RunRowKind::StepEnded,
            &format!("end-{step}"),
            json!({"outcome": "completed"}),
        ),
    ];
    let outcome = fixture
        .store
        .commit_run(RunCommit {
            product_id: &fixture.run.product_id,
            session_id: &fixture.run.session_id,
            agent_id: &fixture.run.agent_id,
            run_id: &fixture.run.run_id,
            lease: &fixture.lease,
            expected,
            rows: &rows,
        })
        .await
        .unwrap();
    let RunCommitOutcome::Committed {
        version,
        lease_remaining_seconds: Some(remaining),
        ..
    } = outcome
    else {
        panic!("expected a fresh committed step with a lease remainder");
    };
    assert!(version.revision > expected.revision);
    (version, remaining)
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_covers_next_attempt_until_original_start_expires() {
    let fixture = Fixture::new().await;
    let mut observed = LiveProbe::start(&fixture).await;
    let reads = observed.reads();

    advance_to(observed.activated_at + Duration::from_millis(800)).await;
    let sampled_from = Instant::now();
    let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;

    // Delay delivery of the real receipt so request time and receipt time
    // give observably different cutoffs.
    advance_to(sampled_from + Duration::from_millis(200)).await;
    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        version,
        sampled_from.into_std(),
        remaining,
    );

    advance_to(observed.activated_at + Duration::from_millis(1200)).await;
    observed.publish_attempt(2, 1).await;
    assert_eq!(
        observed.reads() - reads,
        0,
        "the step 2 marker should use the commit receipt"
    );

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
    advance_to(sampled_from + Duration::from_millis(1050)).await;
    let target = target(&fixture.run);
    let before = fixture.bus.observation_snapshot(target).await.unwrap().rev;
    observed.attempt(2, 2);
    let probe = observed.probe.clone();
    observed.drain().await;
    assert_eq!(
        probe.purposes.lock().unwrap().len(),
        reads + 1,
        "expired receipt requires a real SQL check"
    );
    assert_eq!(
        fixture.bus.observation_snapshot(target).await.unwrap().rev,
        before,
        "lost lease must not publish"
    );
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_already_stale_on_delivery_requires_sql() {
    let fixture = Fixture::new().await;
    let mut observed = LiveProbe::start(&fixture).await;
    let reads = observed.reads();
    let sampled_from = Instant::now();
    let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;

    advance_to(sampled_from + Duration::from_millis(1050)).await;
    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        version,
        sampled_from.into_std(),
        remaining,
    );
    observed.publish_attempt(2, 1).await;
    assert_eq!(observed.reads() - reads, 1);
    observed.drain().await;
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_invalid_or_spent_remainder_requires_sql() {
    for remaining in [f64::NAN, f64::INFINITY, -1.0, 5.0, 5.2] {
        let fixture = Fixture::new().await;
        let mut observed = LiveProbe::start(&fixture).await;
        let reads = observed.reads();
        advance_to(observed.activated_at + Duration::from_millis(800)).await;
        let sampled_from = Instant::now();
        let (version, _) = commit_step(&fixture, fixture.version, 1).await;
        observed.live.confirm_lease(
            &fixture.run,
            &fixture.lease,
            version,
            sampled_from.into_std(),
            remaining,
        );

        advance_to(sampled_from + Duration::from_millis(400)).await;
        observed.publish_attempt(2, 1).await;
        assert_eq!(
            observed.reads() - reads,
            1,
            "remainder {remaining} cannot cover the marker"
        );
        observed.drain().await;
    }
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_wrong_scope_or_token_requires_sql() {
    let other = Fixture::new().await;
    for field in ["product", "session", "agent", "run", "token"] {
        let fixture = Fixture::new().await;
        let mut observed = LiveProbe::start(&fixture).await;
        let reads = observed.reads();
        advance_to(observed.activated_at + Duration::from_millis(800)).await;
        let sampled_from = Instant::now();
        let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;
        let mut run = fixture.run.clone();
        let mut token = &fixture.lease;
        match field {
            "product" => run.product_id = "other-product".into(),
            "session" => run.session_id = "other-session".into(),
            "agent" => run.agent_id = "other-agent".into(),
            "run" => run.run_id = "other-run".into(),
            "token" => token = &other.lease,
            _ => unreachable!(),
        }
        observed
            .live
            .confirm_lease(&run, token, version, sampled_from.into_std(), remaining);

        advance_to(sampled_from + Duration::from_millis(400)).await;
        observed.publish_attempt(2, 1).await;
        assert_eq!(
            observed.reads() - reads,
            1,
            "wrong {field} cannot cover the marker"
        );
        observed.drain().await;
    }
}

#[tokio::test]
async fn sqlite_older_commit_lease_receipt_does_not_extend_newer_revision() {
    let fixture = Fixture::new().await;
    let mut observed = LiveProbe::start(&fixture).await;
    let reads = observed.reads();

    advance_to(observed.activated_at + Duration::from_millis(450)).await;
    // This request starts first but waits for step 1's commit to supply its
    // expected version, so its later revision has the earlier safe cutoff.
    let (send, receive) = oneshot::channel();
    let newer = async {
        let sampled_from = Instant::now();
        let expected = receive.await.unwrap();
        let (version, remaining) = commit_step(&fixture, expected, 2).await;
        (version, sampled_from, remaining)
    };
    let older = async {
        advance_to(observed.activated_at + Duration::from_millis(800)).await;
        let sampled_from = Instant::now();
        let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;
        send.send(version).unwrap();
        (version, sampled_from, remaining)
    };
    let ((new_version, new_start, new_remaining), (old_version, old_start, old_remaining)) =
        tokio::join!(biased; newer, older);

    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        new_version,
        new_start.into_std(),
        new_remaining,
    );
    advance_to(observed.activated_at + Duration::from_millis(1200)).await;
    observed.publish_attempt(3, 1).await;
    assert_eq!(
        observed.reads() - reads,
        0,
        "the newer receipt must first cover a marker"
    );

    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        old_version,
        old_start.into_std(),
        old_remaining,
    );
    advance_to(new_start + Duration::from_millis(1100)).await;
    observed.publish_attempt(3, 2).await;
    assert_eq!(
        observed.reads() - reads,
        1,
        "an older revision cannot extend the newer receipt's window"
    );
    observed.drain().await;
}

#[tokio::test]
async fn sqlite_stale_newer_commit_blocks_a_still_fresh_older_receipt() {
    let fixture = Fixture::new().await;
    let mut observed = LiveProbe::start(&fixture).await;
    let reads = observed.reads();

    advance_to(observed.activated_at + Duration::from_millis(450)).await;
    // This request starts first but waits for step 1's commit to supply its
    // expected version, so its later revision has the earlier safe cutoff.
    let (send, receive) = oneshot::channel();
    let newer = async {
        let sampled_from = Instant::now();
        let expected = receive.await.unwrap();
        let (version, remaining) = commit_step(&fixture, expected, 2).await;
        (version, sampled_from, remaining)
    };
    let older = async {
        advance_to(observed.activated_at + Duration::from_millis(800)).await;
        let sampled_from = Instant::now();
        let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;
        send.send(version).unwrap();
        (version, sampled_from, remaining)
    };
    let ((new_version, new_start, new_remaining), (old_version, old_start, old_remaining)) =
        tokio::join!(biased; newer, older);

    // The higher revision is already stale on delivery and must still advance
    // the known-commit watermark. The lower revision has a later request time.
    advance_to(new_start + Duration::from_millis(1050)).await;
    observed.live.confirm_lease(
        &fixture.run, &fixture.lease, new_version, new_start.into_std(), new_remaining,
    );
    observed.live.confirm_lease(
        &fixture.run, &fixture.lease, old_version, old_start.into_std(), old_remaining,
    );
    observed.publish_attempt(3, 1).await;
    assert_eq!(observed.reads() - reads, 1,
        "a stale newer revision must block receipt reuse by an older revision");
    observed.drain().await;
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_cannot_revive_muted_live() {
    let fixture = Fixture::new().await;
    let observed = LiveProbe::start(&fixture).await;
    let target = target(&fixture.run);
    let before = fixture.bus.observation_snapshot(target).await.unwrap().rev;
    let sampled_from = Instant::now();
    let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;
    observed.live.mute();
    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        version,
        sampled_from.into_std(),
        remaining,
    );
    observed.attempt(2, 1);
    observed.drain().await;
    assert_eq!(
        fixture.bus.observation_snapshot(target).await.unwrap().rev,
        before
    );
}

#[tokio::test]
async fn sqlite_commit_lease_receipt_cannot_revive_terminal_live() {
    let fixture = Fixture::new().await;
    let observed = LiveProbe::start(&fixture).await;
    let target = target(&fixture.run);
    let sampled_from = Instant::now();
    let (version, remaining) = commit_step(&fixture, fixture.version, 1).await;
    let terminal = fixture.commit(version, &[ending()]).await;
    observed
        .live
        .committed(&fixture.run, terminal, RunLiveCommit::Ended);
    observed.live.confirm_lease(
        &fixture.run,
        &fixture.lease,
        version,
        sampled_from.into_std(),
        remaining,
    );
    observed.attempt(2, 1);
    observed.drain().await;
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
async fn observed_store_only_forwards_fresh_nonreleasing_commit_lease_receipts() {
    use anywhere_engine_store::store::{
        ChildDispatch, ChildPermission, DeliveryCommitStore, ReplayReceipt, RunWriteGuard,
        ToolDelivery, ToolDeliveryAction, child_agent_id_for,
    };
    use crate::{
        bus_publication::Publications,
        maintenance::{DeliveryWake, ProgressRetirements, background_process::BackgroundProcessWake},
        observed_store::ObservedStore,
        scheduler::StopSignal,
    };

    for mode in ["ordinary", "delivery", "replay", "confirm", "releasing", "terminal"] {
        let fixture = Fixture::new().await;
        let mut expected = fixture.version;
        if mode == "delivery" {
            let config = pending_config(json!({
                "model":{"provider":"openai-responses","name":"fixture"},
                "subagents":[{"name":"reader","label":"Reader"}],
            }).as_object().unwrap());
            fixture.store.submit_pending_message(PreparedUserMessage {
                product: ProductSource { product_id: &fixture.run.product_id,
                    product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX },
                session_id: &fixture.run.session_id, agent_id: &fixture.run.agent_id,
                request_id: "add-child-definition", body: "read", title: None,
                config: &config, metadata: None,
            }).await.unwrap();
            expected = fixture.store.intake_step(
                &fixture.run.session_id, &fixture.run.agent_id, &fixture.run.run_id, &fixture.lease,
            ).await.unwrap().version;
        }
        let child = child_agent_id_for(&fixture.run.session_id, "lease-child").unwrap();
        let rows = match mode {
            "terminal" => vec![ending()],
            "releasing" => vec![
                row(RunRowKind::StepStarted, "wait-step", json!({})),
                row(RunRowKind::ModelCall, "wait-model", json!({"outcome":"completed","attempts":1,"retries":[],
                    "message":{"role":"assistant","content":"waiting","tool_calls":[{
                        "id":"call-w","name":"WaitMailbox","arguments":{}
                    }]}})),
                row(RunRowKind::ToolDispatched, "wait-dispatch", json!({
                    "call_id":"call-w","arguments":{},"allow_basis":{}
                })),
                row(RunRowKind::WaitStarted, "block-start:b-0123456789abcdef0123456789abcdef", json!({
                    "awaiting":"inbox","deadline":4_000_000_000.0,
                    "block_id":"b-0123456789abcdef0123456789abcdef","call_id":"call-w"
                })),
            ],
            "delivery" => vec![
                row(RunRowKind::StepStarted, "start", json!({})),
                row(RunRowKind::ModelCall, "model", json!({"outcome":"completed","attempts":1,"retries":[],
                    "message":{"role":"assistant","content":"","tool_calls":[{
                        "id":"lease-child","name":"DispatchSubagent","arguments":{"task":"read"}
                    }]}})),
                row(RunRowKind::ToolDispatched, "dispatch", json!({
                    "call_id":"lease-child","arguments":{"task":"read"},"allow_basis":{}
                })),
                row(RunRowKind::ToolEnded, "tool-end", json!({"call_id":"lease-child","outcome":"completed",
                    "message":{"role":"tool","tool_call_id":"lease-child","content":child}})),
                row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
            ],
            _ => vec![
                row(RunRowKind::StepStarted, "start", json!({})),
                row(RunRowKind::ModelCall, "model", json!({"outcome":"completed","attempts":1,"retries":[],
                    "message":{"role":"assistant","content":"saved","tool_calls":[]}})),
                row(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
            ],
        };
        let request = RunCommit {
            product_id: &fixture.run.product_id, session_id: &fixture.run.session_id,
            agent_id: &fixture.run.agent_id, run_id: &fixture.run.run_id,
            lease: &fixture.lease, expected, rows: &rows,
        };
        // A new publisher has no previous authority sample. A replay or a
        // confirmation must not manufacture one from the old durable batch.
        if matches!(mode, "replay" | "confirm") {
            fixture.store.commit_run(request).await.unwrap();
        }
        let (publications, workers) = Publications::start(
            fixture.store.clone(), fixture.bus.clone(), fixture.stop.subscribe(),
        );
        let retirements = ProgressRetirements::detached();
        let delivery_wake = DeliveryWake::detached();
        let background_process_wake = BackgroundProcessWake::detached();
        let role = OnceLock::new();
        let (signal_send, _signal_receive) = watch::channel(None);
        let signal = StopSignal::new(signal_send);
        let live = RunLive::start(fixture.store.clone(), fixture.bus.clone(), fixture.stop.subscribe());
        live.bind(&fixture.run, &fixture.lease, expected);
        let source = ObservedStore {
            inner: &fixture.store, secrets: None, product_id: &fixture.run.product_id,
            publications: &publications, retirements: &retirements,
            delivery_wake: &delivery_wake, background_process_wake: &background_process_wake,
            agent_role: &role, model_tools: None, live: &live, stop: &signal, trace: None,
        };
        let before = std::time::Instant::now();
        let receipt = match mode {
            "delivery" => {
                let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
                    definition_name: "reader".into(), agent_name: None, title: Some("Read".into()), task: "read".into(),
                    config: Default::default(), permission: ChildPermission::Inherit,
                    background: Vec::new(), workspaces: None,
                });
                Some(source.commit_run_with_delivery(request, ToolDelivery {
                    dispatch_source_key: "dispatch", action: &action,
                }, RunWriteGuard::unrestricted()).await.unwrap())
            }
            "confirm" => {
                let confirmed = source.confirm_run_commit(request).await.unwrap();
                assert!(matches!(confirmed, Some(ReplayReceipt { .. })));
                None
            }
            "releasing" => Some(source.commit_run_releasing_lease_guarded(
                request, RunWriteGuard::unrestricted(),
            ).await.unwrap()),
            _ => Some(source.commit_run(request).await.unwrap()),
        };
        let after = std::time::Instant::now();
        let (revision, sample) = {
            let state = live.receipts.borrow();
            (state.lease_revision, state.lease)
        };
        if matches!(mode, "ordinary" | "delivery") {
            let Some(RunCommitOutcome::Committed { version, lease_remaining_seconds: Some(remaining), .. }) = receipt
            else { panic!("expected fresh {mode} receipt") };
            assert_eq!(revision, Some(version.revision as i64));
            let sample = sample.expect("the production wrapper must forward authority");
            assert_eq!(sample.remaining_seconds, remaining);
            assert!(sample.sampled_from.into_std() >= before && sample.sampled_from.into_std() <= after);
        } else {
            assert!(sample.is_none(), "{mode} cannot forward authority");
            assert!(revision.is_none(), "{mode} cannot advance authority receipts");
        }
        fixture.stop.send_replace(true);
        live.join().await;
        workers.join().await.unwrap();
    }
}
