// @proves SV-03 SV-13 MB-05 MB-07 MB-08
use super::*;
use crate::message_bus::live::{LiveItem, LiveKind, LiveOperation};

const MAIN: Target<'_> = Target {
    product_id: "product",
    session_id: "session",
    agent_id: "m",
};

fn local(bus: &LocalObservation, target: Target<'_>) -> Subscription {
    bus.subscribe_local(target)
        .expect("subscription slot")
}

#[tokio::test]
async fn scopes_hints_by_full_target_and_reclaims_the_last_subscription() {
    let bus = LocalObservation::new();
    assert_eq!(bus.committed(Target { session_id: "unwatched", ..MAIN }, 1), PublishOutcome::Skipped);
    assert_eq!(
        bus.changed_without_revision(Target { session_id: "unwatched", ..MAIN }),
        PublishOutcome::Skipped
    );
    assert!(bus.state.lock().unwrap().sessions.is_empty());

    let mut main = bus.subscribe(MAIN).await.unwrap();
    let child_target = Target {
        agent_id: "child",
        ..MAIN
    };
    let child = local(&bus, child_target);
    let other = local(
        &bus,
        Target {
            session_id: "other",
            ..MAIN
        },
    );
    bus.committed(MAIN, 8);
    bus.committed(MAIN, 11);
    bus.committed(MAIN, 9);
    bus.committed(MAIN, 11);
    let ObservationRead::Event {
        cursor,
        event: ObservationRecord::Docs { revision: 11 },
    } = main.reader.next(&main.start).await.unwrap()
    else {
        panic!("expected one coalesced commit hint")
    };
    assert_eq!(Position::parse(cursor.as_str()).unwrap().index, 2);
    assert!(matches!(child.after(child.start), After::Idle));
    assert!(matches!(other.after(other.start), After::Idle));

    let latest = bus.subscribe(MAIN).await.unwrap();
    assert_eq!(latest.start, cursor);
    let mut wrong_scope = bus
        .subscribe(child_target)
        .await
        .unwrap();
    assert!(matches!(wrong_scope.reader.next(&cursor).await.unwrap(), ObservationRead::RetentionLost));
    assert!(wrong_scope.start == child.start.cursor());
    drop(main);
    drop(latest);
    assert!(!bus.state.lock().unwrap().sessions[MAIN.product_id]["session"].contains_key("m"));

    bus.committed(MAIN, 12);
    let reopened = bus.subscribe(MAIN).await.unwrap();
    assert_eq!(Position::parse(reopened.start.as_str()).unwrap().index, 0);
}

#[test]
fn takes_the_anchor_and_reads_retention_atomically_with_a_fixed_window() {
    let bus = LocalObservation::new();
    let first = local(&bus, MAIN);
    for revision in 1..RETAINED_POSITIONS as i64 {
        bus.committed(MAIN, revision);
    }
    assert!(matches!(first.after(first.start), After::Event { .. }));
    bus.committed(MAIN, RETAINED_POSITIONS as i64);
    assert!(matches!(first.after(first.start), After::Lagged));
    let newest = local(&bus, MAIN);
    assert_eq!(newest.start.index, RETAINED_POSITIONS as u64);
    let state = bus.state.lock().unwrap();
    assert_eq!(
        state.sessions[MAIN.product_id]["session"]["m"].history.len(),
        RETAINED_POSITIONS
    );
}

#[tokio::test]
async fn scopes_coalesced_wakes_and_closes_waiters() {
    let bus = LocalObservation::new();
    let mut main = bus.subscribe(MAIN).await.unwrap();
    let other = local(
        &bus,
        Target {
            agent_id: "other",
            ..MAIN
        },
    );
    bus.changed_without_revision(MAIN);
    bus.changed_without_revision(MAIN);
    assert!(matches!(
        main.reader.next(&main.start).await.unwrap(),
        ObservationRead::CheckStore
    ));
    assert!(matches!(other.after(other.start), After::Idle));
    assert!(bus.ready().await.unwrap());
    bus.close();
    assert!(matches!(
        main.reader.next(&main.start).await.unwrap(),
        ObservationRead::Closed
    ));
    assert!(!bus.ready().await.unwrap());
    assert!(bus.subscribe(MAIN).await.is_err());
}

#[test]
fn each_session_in_a_four_hundred_run_wave_can_subscribe() {
    let bus = LocalObservation::new();
    let readers: Vec<_> = (0..400).map(|i| {
        local(&bus, Target { session_id: &format!("session-{i}"), ..MAIN })
    }).collect();
    assert_eq!(readers.len(), 400);
    drop(readers);
    assert!(bus.state.lock().unwrap().sessions.is_empty());
}

#[test]
fn caps_connections_and_releases_slots_on_drop() {
    let bus = LocalObservation::new();
    let mut subscriptions: Vec<_> = (0..MAX_OBSERVERS)
        .map(|index| {
            local(
                &bus,
                Target {
                    session_id: &index.to_string(),
                    ..MAIN
                },
            )
        })
        .collect();
    assert!(
        bus.subscribe_local(Target { session_id: "extra", ..MAIN })
            .is_err()
    );
    drop(subscriptions.pop());
    assert!(
        bus.subscribe_local(Target { session_id: "extra", ..MAIN })
            .is_ok()
    );
    drop(subscriptions);
    let state = bus.state.lock().unwrap();
    assert_eq!(state.subscriptions, 0);
    assert!(state.sessions.is_empty());
}

#[tokio::test]
async fn maintains_live_without_observers_then_delivers_docs_before_terminal_cleanup() {
    let bus = LocalObservation::new();
    let challenge = bus.prepare_live(MAIN).await.unwrap();
    let binding = bus
        .activate_live(MAIN, &challenge, "fixture-lease")
        .await
        .unwrap();
    assert!(
        bus.activate_live(MAIN, &challenge, "old-activation")
            .await
            .is_err()
    );
    let put = || {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: "run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: "live:run:1:attempt".into(),
                    run_id: "run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt: 1 },
                },
            }),
        })
    };
    let retire = |run_id: &str| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: run_id.into(),
            step: None,
            operation: LiveChange::RetireRun {
                run_id: run_id.into(),
            },
        })
    };
    assert_eq!(
        bus.publish_observation(MAIN, retire("old-run"))
            .await
            .unwrap(),
        PublishOutcome::Skipped
    );
    assert!(
        bus.live_binding(MAIN)
            .await
            .unwrap()
            .is_some_and(|current| current == binding)
    );
    assert_eq!(
        bus.publish_observation(MAIN, put()).await.unwrap(),
        PublishOutcome::Skipped
    );
    assert!(bus.state.lock().unwrap().sessions.is_empty());
    let mut subscription = bus.subscribe(MAIN).await.unwrap();
    let snapshot = bus.observation_snapshot(MAIN).await.unwrap();
    assert_eq!(snapshot.rev, 1);
    assert_eq!(snapshot.items.len(), 1);
    assert_eq!(
        bus.publish_observation(MAIN, ObservationEvent::Docs { revision: 19 })
            .await
            .unwrap(),
        PublishOutcome::Published
    );
    assert_eq!(
        bus.publish_observation(MAIN, retire("run")).await.unwrap(),
        PublishOutcome::Published
    );
    assert_eq!(
        bus.publish_observation(MAIN, put()).await.unwrap(),
        PublishOutcome::Skipped
    );
    let ObservationRead::Event {
        cursor,
        event: ObservationRecord::Docs { revision: 19 },
    } = subscription.reader.next(&subscription.start).await.unwrap()
    else {
        panic!("committed docs cue first")
    };
    assert!(matches!(
        subscription.reader.next(&cursor).await.unwrap(),
        ObservationRead::Event {
            event: ObservationRecord::Live(LiveEvent {
                rev: 2,
                operation: LiveOperation::Remove { .. }
            }),
            ..
        }
    ));
    let snapshot = bus.observation_snapshot(MAIN).await.unwrap();
    assert!(snapshot.items.is_empty());
    assert_eq!(snapshot.rev, 2);
}

#[tokio::test]
// @scenario takeover-live-reask@e126d89157fbc8fc
async fn scans_only_nonempty_runs_and_cas_retires_in_stream_order() {
    let bus = LocalObservation::new();
    let challenge = bus.prepare_live(MAIN).await.unwrap();
    let binding = bus.activate_live(MAIN, &challenge, "writer").await.unwrap();
    assert!(bus.live_scan_boundary().await.unwrap().is_none());
    assert!(!bus.has_watch(MAIN).await.unwrap());
    let put = |run: &str, started_at| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: run.into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: format!("fixture:{run}"),
                    run_id: run.into(),
                    step: 1,
                    started_at,
                    details: LiveKind::Compaction {
                        label: "compact".into(),
                    },
                },
            }),
        })
    };
    bus.publish_observation(MAIN, put("old", 1.0))
        .await
        .unwrap();
    let boundary = bus.live_scan_boundary().await.unwrap().unwrap();
    let stale = bus
        .capture_live_retirement(MAIN, "old")
        .await
        .unwrap()
        .unwrap();
    bus.publish_observation(MAIN, put("new", 2.0))
        .await
        .unwrap();
    let current_page = bus.live_scan_page(None, &boundary, 100).await.unwrap();
    assert_eq!(current_page.len(), 1);
    assert_eq!(current_page[0].run_id, "old");
    assert!(
        bus.live_scan_page(Some(&current_page[0].scan_key), &boundary, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        bus.retire_terminal_live(&stale, RetirementCue::Committed(9))
            .await
            .unwrap(),
        LiveRetirementOutcome::Stale
    );

    let mut stream = bus.subscribe(MAIN).await.unwrap();
    assert!(bus.has_watch(MAIN).await.unwrap());
    let old = bus
        .capture_live_retirement(MAIN, "old")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bus.retire_terminal_live(&old, RetirementCue::Committed(10))
            .await
            .unwrap(),
        LiveRetirementOutcome::Retired
    );
    let deadline = std::time::Duration::from_secs(1);
    let first = tokio::time::timeout(deadline, stream.reader.next(&stream.start))
        .await
        .unwrap()
        .unwrap();
    let ObservationRead::Event {
        cursor,
        event: ObservationRecord::Docs { revision: 10 },
    } = first
    else {
        panic!("expected confirmed docs first")
    };
    let second = tokio::time::timeout(deadline, stream.reader.next(&cursor))
        .await
        .unwrap()
        .unwrap();
    let ObservationRead::Event {
        cursor,
        event: ObservationRecord::Live(event),
    } = second
    else {
        panic!("expected removal after docs")
    };
    assert!(matches!(event.operation, LiveOperation::Remove { keys } if keys == ["fixture:old"]));
    let (current_binding, snapshot) = bus.stop_snapshot(MAIN).await.unwrap().unwrap();
    assert!(current_binding == binding && snapshot.items.len() == 1);
    assert!(
        bus.capture_live_retirement(MAIN, "old")
            .await
            .unwrap()
            .is_none()
    );
    let new = bus
        .capture_live_retirement(MAIN, "new")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bus.retire_terminal_live(&new, RetirementCue::Archived)
            .await
            .unwrap(),
        LiveRetirementOutcome::Retired
    );
    assert!(matches!(
        tokio::time::timeout(deadline, stream.reader.next(&cursor))
            .await
            .unwrap()
            .unwrap(),
        ObservationRead::Event {
            event: ObservationRecord::Live(_),
            ..
        }
    ));
    assert!(bus.live_scan_boundary().await.unwrap().is_none());
}

#[tokio::test]
async fn model_retirement_preserves_the_binding_and_checks_snapshot_generation() {
    let bus = LocalObservation::new();
    let challenge = bus.prepare_live(MAIN).await.unwrap();
    let binding = bus.activate_live(MAIN, &challenge, "writer").await.unwrap();
    let put = |key: &str, run: &str, step, started_at, details| {
        bus.publish_observation(
            MAIN,
            ObservationEvent::Live(LiveMutation {
                binding: binding.clone(),
                run_id: run.into(),
                step: Some(step),
                operation: LiveChange::Apply(LiveOperation::Put {
                    item: LiveItem {
                        key: key.into(),
                        run_id: run.into(),
                        step,
                        started_at,
                        details,
                    },
                }),
            }),
        )
    };
    let cue = |revision| RetirementCue::ModelCommitted {
        revision,
        through_step: 1,
    };
    let capture = || async {
        bus.capture_live_retirement(MAIN, "run")
            .await
            .unwrap()
            .unwrap()
    };

    put(
        "attempt",
        "run",
        1,
        1.0,
        LiveKind::ModelAttempt { attempt: 1 },
    )
    .await
    .unwrap();
    assert_eq!(
        bus.retire_terminal_live(&capture().await, cue(5))
            .await
            .unwrap(),
        LiveRetirementOutcome::Retired
    );
    assert!(bus.state.lock().unwrap().sessions.is_empty());
    assert!(bus.live_scan_boundary().await.unwrap().is_none());
    assert!(
        bus.live_binding(MAIN)
            .await
            .unwrap()
            .is_some_and(|current| current == binding)
    );

    put(
        "attempt",
        "run",
        1,
        2.0,
        LiveKind::ModelAttempt { attempt: 2 },
    )
    .await
    .unwrap();
    put(
        "tool",
        "run",
        1,
        2.0,
        LiveKind::ToolOutput {
            call_id: "call".into(),
            text: "fixture".into(),
            dropped: 0,
        },
    )
    .await
    .unwrap();
    put("next", "run", 2, 2.0, LiveKind::ModelAttempt { attempt: 1 })
        .await
        .unwrap();
    put(
        "other",
        "other-run",
        1,
        2.0,
        LiveKind::ModelAttempt { attempt: 1 },
    )
    .await
    .unwrap();
    let stale = capture().await;
    put(
        "attempt",
        "run",
        1,
        3.0,
        LiveKind::ModelAttempt { attempt: 3 },
    )
    .await
    .unwrap();
    let stream = local(&bus, MAIN);
    assert_eq!(
        bus.retire_terminal_live(&stale, cue(6)).await.unwrap(),
        LiveRetirementOutcome::Stale
    );
    assert!(matches!(stream.after(stream.start), After::Idle));

    assert_eq!(
        bus.retire_terminal_live(&capture().await, cue(7))
            .await
            .unwrap(),
        LiveRetirementOutcome::Retired
    );
    let After::Event {
        position,
        event: ObservationRecord::Docs { revision: 7 },
    } = stream.after(stream.start)
    else {
        panic!("expected committed docs first");
    };
    assert!(
        matches!(stream.after(position), After::Event { event: ObservationRecord::Live(event), .. }
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys == &["attempt"]))
    );
    let (current, snapshot) = bus.stop_snapshot(MAIN).await.unwrap().unwrap();
    assert!(current == binding);
    assert_eq!(
        snapshot
            .items
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["next", "other", "tool"]
    );
}

// @proves SV-13 N-13
#[tokio::test]
// @scenario live-execution-lifecycle@e6df67d2d4bf7d71
async fn sqlite_replacement_binding_preserves_same_key_after_delayed_cleanup() {
    use crate::message_bus::live::{LiveIdentity, LiveStats};
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground, LeaseStore, NewSession, ProductSource, ProductStore, SessionAdmission,
        },
    };
    use std::num::NonZeroU16;

    let directory = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(
        &directory.path().join("binding.db"),
        NonZeroU16::new(4).unwrap(),
    )
    .await
    .unwrap();
    let product = ProductSource {
        product_id: "binding-fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let public_key = {
        use rand::rngs::OsRng;
        use rsa::{
            RsaPrivateKey,
            pkcs8::{EncodePublicKey, LineEnding},
        };

        RsaPrivateKey::new(&mut OsRng, 2048)
            .unwrap()
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap()
    };
    store
        .product_put(product.product_id, "Fixture", &public_key)
        .await
        .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product,
                request_id: "binding-rotation",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a fresh fixture session")
    };
    let target = Target {
        product_id: product.product_id,
        session_id: &session,
        agent_id: "m",
    };
    let bus = LocalObservation::new();
    let run = "same-run";
    let step = 2;
    let item = |text: &str| LiveItem {
        key: "same-key".into(),
        run_id: run.into(),
        step,
        started_at: 1.0,
        details: LiveKind::Text {
            attempt: 1,
            text: text.into(),
            stats: LiveStats {
                first_token_ms: None,
                output_tokens: 0,
                tokens_per_s: None,
                estimated: false,
            },
        },
    };
    let put = |binding: &LiveBinding, item| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: run.into(),
            step: Some(step),
            operation: LiveChange::Apply(LiveOperation::Put { item }),
        })
    };

    let old_lease = store
        .acquire_lease(&session, "m", "old-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let challenge = bus.prepare_live(target).await.unwrap();
    let old = bus
        .activate_live(target, &challenge, &old_lease.observation_owner())
        .await
        .unwrap();
    let original = item("old producer text");
    bus.publish_observation(target, put(&old, original.clone()))
        .await
        .unwrap();
    let delayed = bus
        .capture_live_retirement(target, run)
        .await
        .unwrap()
        .unwrap();
    let old_identity = LiveIdentity::from(&original);

    // The former publisher has captured its cleanup. Rotate the SQLite lease,
    // install the new binding and reuse the entire item identity before running it.
    assert!(
        store
            .release_lease(&session, "m", &old_lease)
            .await
            .unwrap()
    );
    let successor = store
        .acquire_lease(&session, "m", "new-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let challenge = bus.prepare_live(target).await.unwrap();
    let new = bus
        .activate_live(target, &challenge, &successor.observation_owner())
        .await
        .unwrap();
    assert!(old != new);
    bus.publish_observation(target, put(&new, item("new producer text")))
        .await
        .unwrap();
    let stream = local(&bus, target);
    let before = bus.observation_snapshot(target).await.unwrap();
    assert!(LiveIdentity::from(&before.items["same-key"]) == old_identity);

    let remove = |binding: &LiveBinding| {
        ObservationEvent::Live(LiveMutation {
            binding: binding.clone(),
            run_id: run.into(),
            step: Some(step),
            operation: LiveChange::RetireItems {
                identities: vec![LiveIdentity::from(&original)],
            },
        })
    };
    assert_eq!(
        bus.publish_observation(target, remove(&old)).await.unwrap(),
        PublishOutcome::Skipped
    );
    for cue in [
        RetirementCue::ModelCommitted {
            revision: 8,
            through_step: step,
        },
        RetirementCue::Committed(9),
        RetirementCue::Archived,
    ] {
        assert_eq!(
            bus.retire_terminal_live(&delayed, cue).await.unwrap(),
            LiveRetirementOutcome::Stale
        );
    }
    let (binding, after) = bus.stop_snapshot(target).await.unwrap().unwrap();
    assert!(binding == new);
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    assert!(matches!(
        &after.items["same-key"].details,
        LiveKind::Text { text, .. } if text == "new producer text"
    ));
    assert!(matches!(stream.after(stream.start), After::Idle));
    eprintln!(
        "SQLite lease replaced: old remove skipped, three old retirement cues stale, successor same-key text and rev {} unchanged, no event appended",
        after.rev,
    );

    // Positive control: the same exact removal can succeed under the current binding.
    assert_eq!(
        bus.publish_observation(target, remove(&new)).await.unwrap(),
        PublishOutcome::Published
    );
    assert!(
        bus.observation_snapshot(target)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

#[tokio::test]
async fn broadcasts_advisory_hints_to_each_reader_and_releases_them_on_close() {
    let bus = LocalObservation::new();
    let mut first = bus.subscribe_hints().await.unwrap();
    let mut second = bus.subscribe_hints().await.unwrap();
    let hint = Hint::Stopped {
        product_id: "product".into(),
        session_id: "session".into(),
        agent_id: "m".into(),
        run_id: Some("run".into()),
        delivery_id: None,
    };
    assert_eq!(
        bus.publish_hint(hint).await.unwrap(),
        PublishOutcome::Published
    );
    for hint in [first.next().await.unwrap(), second.next().await.unwrap()] {
        assert!(matches!(hint, Some(Hint::Stopped { product_id, run_id: Some(run), delivery_id: None, .. })
            if product_id == "product" && run == "run"));
    }
    bus.close();
    assert!(first.next().await.unwrap().is_none());
    assert!(second.next().await.unwrap().is_none());
}

#[tokio::test]
async fn local_observations_isolate_products_with_same_local_ids() {
    crate::message_bus::tests::isolates_same_local_ids(&LocalObservation::new()).await;
}

// @proves SV-03
// @scenario event-pipe-cursor-recovery@fc2436095399003f
/// S3 (A-round): a subscriber whose position was trimmed used to recover by opening a fresh
/// subscription. At the observer cap that subscription is refused with `AtCapacity`, so the
/// connection was closed as unavailable even though it already held a slot of its own.
/// Relocation now happens inside the existing subscription, under one lock with the unversioned
/// hint generation, so it succeeds at the cap and never changes the observer count.
#[tokio::test]
async fn a_trimmed_subscriber_relocates_in_place_at_the_observer_cap() {
    let bus = LocalObservation::new();
    // One watcher on MAIN, then fill every remaining slot with unrelated subscriptions.
    let mut watched = local(&bus, MAIN);
    let others: Vec<_> = (1..MAX_OBSERVERS)
        .map(|index| {
            local(
                &bus,
                Target {
                    session_id: &index.to_string(),
                    ..MAIN
                },
            )
        })
        .collect();
    assert_eq!(bus.state.lock().unwrap().subscriptions, MAX_OBSERVERS);
    // The cap is real: a fresh subscription is refused.
    assert!(matches!(
        bus.subscribe_local(MAIN),
        Err(BusError::AtCapacity)
    ));

    // Roll MAIN's bounded retention window past the watcher's position.
    let lost = watched.start;
    for revision in 1..=RETAINED_POSITIONS as i64 {
        bus.committed(MAIN, revision);
    }
    assert!(matches!(watched.after(lost), After::Lagged));
    assert!(matches!(
        watched.next(&lost.cursor()).await.unwrap(),
        ObservationRead::RetentionLost
    ));

    // Recovery needs no second slot.
    let relocated = watched.reanchor().await.unwrap().expect("relocate in place");
    let position = Position::parse(relocated.as_str()).unwrap();
    assert_eq!(position.index, RETAINED_POSITIONS as u64, "the tail is the new position");
    assert_eq!(position.generation, lost.generation, "the same pipe is kept");
    assert_eq!(watched.start, position, "the subscription itself moved");
    // The observer count is unchanged and no subscriber was displaced.
    {
        let state = bus.state.lock().unwrap();
        assert_eq!(state.subscriptions, MAX_OBSERVERS);
        assert_eq!(state.sessions[MAIN.product_id]["session"]["m"].subscribers, 1);
    }
    // A commit after the relocation is delivered through the same reader.
    bus.committed(MAIN, RETAINED_POSITIONS as i64 + 1);
    let ObservationRead::Event { cursor: advanced, .. } = watched.next(&relocated).await.unwrap()
    else {
        panic!("the commit after relocation is delivered")
    };
    assert_ne!(advanced, relocated, "the reader advanced past the delivered record");
    // An unversioned change that lands after the relocation still wakes this reader:
    // the hint generation was captured under the same lock as the new position, so the
    // reader resumes from the relocated position rather than from a stale one.
    bus.changed_without_revision(MAIN);
    assert!(matches!(
        watched.next(&advanced).await.unwrap(),
        ObservationRead::CheckStore
    ));
    drop(others);
}

/// The default `reanchor` declines, so a provider without in-place relocation makes its
/// caller subscribe anew rather than silently claiming a position it never captured.
#[tokio::test]
async fn a_reader_without_relocation_declines_instead_of_inventing_a_position() {
    struct Plain;
    impl ObservationReader for Plain {
        fn next<'a>(&'a mut self, _: &'a Cursor) -> BusFuture<'a, ObservationRead> {
            Box::pin(std::future::ready(Ok(ObservationRead::Idle)))
        }
    }
    assert!(Plain.reanchor().await.unwrap().is_none());
}

#[tokio::test]
async fn live_byte_budget_matches_the_document_and_rejects_overflow_atomically() {
    use crate::message_bus::live::{AppendField, LiveStats};
    let bus = LocalObservation::new();
    let challenge = bus.prepare_live(MAIN).await.unwrap();
    let binding = bus.activate_live(MAIN, &challenge, "budget-owner").await.unwrap();
    let emit = |operation| bus.publish_observation(MAIN, ObservationEvent::Live(LiveMutation {
        binding: binding.clone(), run_id: "run".into(), step: Some(1),
        operation: LiveChange::Apply(operation),
    }));
    let text = "文\n\"";
    for index in 0..10 {
        let item = LiveItem {
            key: format!("text-\"{index}"), run_id: "run".into(), step: 1, started_at: 42.0,
            details: LiveKind::Text { attempt: 1, text: text.into(), stats: LiveStats {
                first_token_ms: None, output_tokens: 1, tokens_per_s: Some(1.5), estimated: true,
            }},
        };
        assert_eq!(emit(LiveOperation::Put { item }).await.unwrap(), PublishOutcome::Skipped);
        let state = bus.state.lock().unwrap();
        let entry = &state.live[&scope_key(MAIN)];
        assert_eq!(entry.bytes(), serde_json::to_vec(&entry.snapshot).unwrap().len());
        assert_eq!(state.live_bytes, entry.bytes());
    }
    let append = |suffix| LiveOperation::Append {
        key: "text-\"0".into(), field: AppendField::Text, offset: text.chars().count() as u64,
        text: suffix, stats: None,
    };
    let before = bus.observation_snapshot(MAIN).await.unwrap();
    assert_eq!(emit(append("x".repeat(MAX_LIVE_DOCUMENT_BYTES))).await, Err(BusError::AtCapacity));
    let after = bus.observation_snapshot(MAIN).await.unwrap();
    assert_eq!(after.rev, before.rev);
    assert!(after.items == before.items);
    assert_eq!(emit(append("一".into())).await.unwrap(), PublishOutcome::Skipped);
    let state = bus.state.lock().unwrap();
    let entry = &state.live[&scope_key(MAIN)];
    assert_eq!(entry.bytes(), serde_json::to_vec(&entry.snapshot).unwrap().len());
}
