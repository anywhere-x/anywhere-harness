use std::time::Duration;

use super::{
    LiveMutation, LiveRetirementOutcome, MessageBus, ObservationEvent, ObservationRead,
    ObservationRecord, PublishOutcome, RetirementCue, Target,
    live::{LiveChange, LiveItem, LiveKind, LiveOperation},
};

pub(crate) async fn isolates_same_local_ids(bus: &dyn MessageBus) {
    let first = Target { product_id: "first", session_id: "shared", agent_id: "m" };
    let second = Target { product_id: "second", ..first };
    let publish = |target, revision| {
        bus.publish_observation(target, ObservationEvent::Docs { revision })
    };
    let mut first_reader = bus.subscribe(first).await.unwrap();
    assert_eq!(publish(second, 19).await.unwrap(), PublishOutcome::Skipped);
    assert_eq!(publish(first, 11).await.unwrap(), PublishOutcome::Published);
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        first_reader.reader.next(&first_reader.start),
    ).await.unwrap().unwrap();
    let ObservationRead::Event { cursor, event: ObservationRecord::Docs { revision: 11 } } = read
    else {
        panic!("expected the first product's revision");
    };
    let mut second_reader = bus.subscribe(second).await.unwrap();
    assert!(matches!(second_reader.reader.next(&cursor).await.unwrap(), ObservationRead::RetentionLost));
    assert_eq!(publish(second, 3).await.unwrap(), PublishOutcome::Published);
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        second_reader.reader.next(&second_reader.start),
    ).await.unwrap().unwrap();
    assert!(matches!(read, ObservationRead::Event {
        event: ObservationRecord::Docs { revision: 3 }, ..
    }));

    for target in [first, second] {
        let challenge = bus.prepare_live(target).await.unwrap();
        let binding = bus.activate_live(target, &challenge, target.product_id).await.unwrap();
        let event = ObservationEvent::Live(LiveMutation {
            binding,
            run_id: "same-run".into(),
            step: Some(1),
            operation: LiveChange::Apply(LiveOperation::Put {
                item: LiveItem {
                    key: format!("{}-item", target.product_id),
                    run_id: "same-run".into(),
                    step: 1,
                    started_at: 1.0,
                    details: LiveKind::ModelAttempt { attempt: 1 },
                },
            }),
        });
        assert_eq!(bus.publish_observation(target, event).await.unwrap(), PublishOutcome::Published);
    }
    for target in [first, second] {
        let snapshot = bus.observation_snapshot(target).await.unwrap();
        assert_eq!(snapshot.items.len(), 1);
        assert!(snapshot.items.contains_key(&format!("{}-item", target.product_id)));
    }

    let boundary = bus.live_scan_boundary().await.unwrap().unwrap();
    let mut after = None;
    let mut products = Vec::new();
    loop {
        let page = bus.live_scan_page(after.as_ref(), &boundary, 2).await.unwrap();
        let Some(last) = page.last() else { break };
        after = Some(last.scan_key.clone());
        products.extend(page.into_iter().map(|item| item.product_id));
    }
    products.sort();
    assert_eq!(products, ["first", "second"]);

    let fence = bus.capture_live_retirement(first, "same-run").await.unwrap().unwrap();
    assert_eq!(fence.target(), first);
    assert_eq!(bus.retire_terminal_live(&fence, RetirementCue::Committed(12)).await.unwrap(),
        LiveRetirementOutcome::Retired);
    assert!(bus.observation_snapshot(first).await.unwrap().items.is_empty());
    assert!(bus.observation_snapshot(second).await.unwrap().items.contains_key("second-item"));
}
