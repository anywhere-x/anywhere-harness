use anywhere_engine_store::store::{
    CompactionOperation, CompactionResult, CompactionScope, CompactionStore, CompactionTrigger,
    RunVersion, RunWriteGuard,
};

pub async fn resolve_manual_compaction(
    store: &impl CompactionStore,
    scope: CompactionScope<'_>,
    intent: u64,
) -> RunVersion {
    let operation = CompactionOperation {
        operation_id: format!("{}:{}:1", scope.run_id, scope.step),
        trigger: CompactionTrigger::Manual,
        intent_through: Some(intent),
        hook_notes: Vec::new(),
        hook_applied: Vec::new(),
    };
    store
        .begin_compaction(scope, &operation, RunWriteGuard::unrestricted())
        .await
        .unwrap();
    let receipt = store
        .commit_compaction(
            scope,
            &operation,
            &CompactionResult::FitsReserve,
            RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap();
    assert_eq!(receipt.state.intent_through, None);
    receipt.version
}
