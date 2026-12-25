// @proves CP-05 SV-13 MB-08
use anywhere_engine_store::store::{
    CompactionOperation, CompactionResult, CompactionStore, CompactionTrigger, RunWriteGuard,
};

use crate::redis_observation::RedisObservation;

use super::*;

fn scope(fixture: &Fixture) -> CompactionScope<'_> {
    CompactionScope {
        product_id: &fixture.run.product_id,
        session_id: &fixture.run.session_id,
        agent_id: &fixture.run.agent_id,
        run_id: &fixture.run.run_id,
        lease: &fixture.lease,
        expected: fixture.version,
        step: 0,
    }
}

async fn declare(fixture: &Fixture) -> CompactionOperation {
    let operation = CompactionOperation {
        operation_id: format!("{}:0:1", fixture.run.run_id),
        trigger: CompactionTrigger::Predictive,
        intent_through: None,
        hook_notes: Vec::new(),
        hook_applied: Vec::new(),
    };
    fixture
        .store
        .begin_compaction(scope(fixture), &operation, RunWriteGuard::unrestricted())
        .await
        .unwrap();
    operation
}

async fn conclude(fixture: &Fixture, operation: &CompactionOperation) -> RunVersion {
    fixture
        .store
        .commit_compaction(
            scope(fixture),
            operation,
            &CompactionResult::Failed {
                reason: "fixture summary failure".into(),
                model: Some("fixture".into()),
                usage: None,
            },
            RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap()
        .version
}

async fn expect_put(
    reader: &mut ObservationSubscription,
    position: &mut Cursor,
    scope: CompactionScope<'_>,
    operation: &CompactionOperation,
) -> LiveItem {
    assert!(matches!(
        next(reader, position).await,
        ObservationRecord::Docs { .. }
    ));
    let ObservationRecord::Live(event) = next(reader, position).await else {
        panic!("expected a live put immediately after activation");
    };
    let LiveOperation::Put { item } = event.operation else {
        panic!("expected a compaction put");
    };
    assert_eq!(
        item.key,
        compaction_key(scope.run_id, &operation.operation_id)
    );
    assert_eq!(item.run_id, scope.run_id);
    assert_eq!(item.step, 0);
    let LiveKind::Compaction { label } = &item.details else {
        panic!("expected a compaction live item");
    };
    assert_eq!(label, "Compacting Context");
    item
}

async fn put(bus: &dyn MessageBus, target: Target<'_>, binding: &LiveBinding, item: LiveItem) {
    assert_eq!(
        bus.publish_observation(
            target,
            ObservationEvent::Live(LiveMutation {
                binding: binding.clone(),
                run_id: item.run_id.clone(),
                step: Some(item.step),
                operation: LiveChange::Apply(LiveOperation::Put { item }),
            }),
        )
        .await
        .unwrap(),
        PublishOutcome::Published
    );
}

#[tokio::test]
async fn compaction_docs_precede_exact_retirement_even_with_terminal_queued() {
    let fixture = Fixture::new().await;
    let operation = declare(&fixture).await;
    let scope = scope(&fixture);
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let live = fixture.attach();
    live.compaction_dispatched(scope, &operation.operation_id);
    live.compaction_dispatched(scope, &operation.operation_id);
    let compaction = expect_put(&mut reader, &mut position, scope, &operation).await;
    let binding = fixture.bus.live_binding(target).await.unwrap().unwrap();
    let neighboring_item = LiveItem {
        key: compaction_key(scope.run_id, "another-operation"),
        ..compaction.clone()
    };
    let other_run = LiveItem {
        key: compaction_key("other-run", "another-operation"),
        run_id: "other-run".into(),
        ..compaction.clone()
    };
    for item in [&neighboring_item, &other_run] {
        put(fixture.bus.as_ref(), target, &binding, item.clone()).await;
        assert!(
            matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
            if matches!(&event.operation, LiveOperation::Put { item: observed } if observed == item))
        );
    }

    let version = conclude(&fixture, &operation).await;
    let terminal = fixture.commit(version, &[ending()]).await;
    assert!(live.compaction_committed(
        scope,
        &operation.operation_id,
        Some(scope.expected),
        version
    ));
    live.committed(&fixture.run, terminal, RunLiveCommit::Ended);
    live.join().await;

    // This read of committed docs starts before the compaction result and can
    // include the newer terminal revision, which is already durable here.
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::DocsBatch(batch)
        if batch.coverage().from_rev == scope.expected.revision as i64
            && batch.coverage().to_rev == terminal.revision as i64)
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys.as_slice() == std::slice::from_ref(&compaction.key)))
    );
    assert!(
        matches!(next(&mut reader, &mut position).await, ObservationRecord::Live(event)
        if matches!(&event.operation, LiveOperation::Remove { keys } if keys.as_slice() == std::slice::from_ref(&neighboring_item.key)))
    );
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert!(snapshot.items.values().eq([&other_run]));
}

#[tokio::test]
async fn compaction_completion_under_old_binding_preserves_a_reused_key() {
    let fixture = Fixture::new().await;
    let operation = declare(&fixture).await;
    let scope = scope(&fixture);
    let target = target(&fixture.run);
    let mut reader = fixture.bus.subscribe(target).await.unwrap();
    let mut position = reader.start.clone();
    let stale = fixture.attach();
    stale.compaction_dispatched(scope, &operation.operation_id);
    let compaction = expect_put(&mut reader, &mut position, scope, &operation).await;
    let version = conclude(&fixture, &operation).await;

    // Rotate both authority and the fence. Reuse the exact visible identity to
    // prove that the old conclusion cannot be applied with the new binding.
    assert!(
        fixture
            .store
            .release_lease(scope.session_id, scope.agent_id, scope.lease)
            .await
            .unwrap()
    );
    let new = fixture
        .store
        .acquire_lease(scope.session_id, scope.agent_id, "replacement")
        .await
        .unwrap()
        .unwrap();
    let challenge = fixture.bus.prepare_live(target).await.unwrap();
    let binding = fixture
        .bus
        .activate_live(target, &challenge, &new.token.observation_owner())
        .await
        .unwrap();
    put(fixture.bus.as_ref(), target, &binding, compaction.clone()).await;
    assert!(!stale.compaction_committed(
        CompactionScope {
            lease: &new.token,
            ..scope
        },
        &operation.operation_id,
        None,
        version
    ));
    assert!(stale.compaction_committed(scope, &operation.operation_id, None, version));
    stale.join().await;
    let snapshot = fixture.bus.observation_snapshot(target).await.unwrap();
    assert_eq!(snapshot.rev, 3);
    assert!(snapshot.items.values().eq([&compaction]));
    assert!(fixture.bus.live_binding(target).await.unwrap() == Some(binding));
}

pub(super) async fn assert_no_watch_appends(bus: Arc<RedisObservation>) {
    let mut fixture = Fixture::new().await;
    fixture.bus = bus.clone();
    let operation = declare(&fixture).await;
    let target = target(&fixture.run);
    assert!(!bus.has_watch(target).await.unwrap());
    let live = fixture.attach();
    let scope = scope(&fixture);
    live.compaction_dispatched(scope, &operation.operation_id);
    let key = compaction_key(scope.run_id, &operation.operation_id);
    timeout(Duration::from_secs(5), async {
        while !bus
            .observation_snapshot(target)
            .await
            .unwrap()
            .items
            .contains_key(&key)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Redis accepted the snapshot put");
    assert_eq!(bus.stats().docs.count, 0);
    assert_eq!(bus.stats().live.count, 0);

    let version = conclude(&fixture, &operation).await;
    assert!(live.compaction_committed(
        scope,
        &operation.operation_id,
        Some(scope.expected),
        version
    ));
    live.join().await;
    let snapshot = bus.observation_snapshot(target).await.unwrap();
    assert_eq!(snapshot.rev, 2);
    assert!(snapshot.items.is_empty());
    assert_eq!(bus.stats(), Default::default());
}
