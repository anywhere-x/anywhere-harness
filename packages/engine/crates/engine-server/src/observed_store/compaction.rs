//! Publish observation cues from confirmed compaction facts.

use anywhere_engine_store::store::{
    CompactionOperation, CompactionReceipt, CompactionResult, CompactionScope, CompactionStore,
    RunVersion, RunWriteGuard, StepIntake, StoreError, compaction::CompactionInput,
};

use super::ObservedStore;
use crate::{
    bench_trace::{StoreCall, Trace},
    engine_store::EngineStore,
};

impl<S: EngineStore> ObservedStore<'_, S> {
    fn publish_compaction_commit(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        previous: Option<RunVersion>,
        version: RunVersion,
    ) {
        if !self
            .live
            .compaction_committed(scope, &operation.operation_id, previous, version)
        {
            self.committed(scope.session_id, scope.agent_id, previous, version);
        }
    }
}

impl<S: EngineStore + CompactionStore> CompactionStore for ObservedStore<'_, S> {
    async fn read_compaction_archives(
        &self,
        product_id: &str,
        session_id: &str,
        agent_id: &str,
        run_id: &str,
        limit: usize,
    ) -> Result<anywhere_engine_store::store::compaction::CompactionArchiveDirectory, StoreError>
    {
        self.inner
            .read_compaction_archives(product_id, session_id, agent_id, run_id, limit)
            .await
    }

    async fn read_compaction_input(
        &self,
        scope: CompactionScope<'_>,
        intent_through: u64,
    ) -> Result<CompactionInput, StoreError> {
        self.inner
            .read_compaction_input(scope, intent_through)
            .await
    }

    fn compaction_summary_dispatched(&self, scope: CompactionScope<'_>, operation_id: &str) {
        if let Some(trace) = self.trace.filter(|trace| trace.workflow()) {
            trace.incomplete(&super::identity(
                self.product_id,
                scope.session_id,
                scope.agent_id,
                scope.run_id,
            ));
        }
        self.live.compaction_dispatched(scope, operation_id);
    }

    async fn begin_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        guard: RunWriteGuard,
    ) -> Result<(), StoreError> {
        self.inner.begin_compaction(scope, operation, guard).await
    }

    async fn confirm_compaction_started(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<bool, StoreError> {
        self.inner
            .confirm_compaction_started(scope, operation)
            .await
    }

    async fn commit_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
        guard: RunWriteGuard,
    ) -> Result<CompactionReceipt, StoreError> {
        let receipt = self
            .inner
            .commit_compaction(scope, operation, result, guard)
            .await?;
        if receipt.previous.revision != receipt.version.revision {
            self.publish_compaction_commit(
                scope,
                operation,
                Some(receipt.previous),
                receipt.version,
            );
        }
        Ok(receipt)
    }

    async fn confirm_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: &CompactionResult,
    ) -> Result<Option<RunVersion>, StoreError> {
        let confirmed = self
            .inner
            .confirm_compaction(scope, operation, result)
            .await?;
        if let Some(version) = confirmed {
            self.publish_compaction_commit(scope, operation, None, version);
        }
        Ok(confirmed)
    }

    async fn intake_compaction(
        &self,
        scope: CompactionScope<'_>,
        guard: RunWriteGuard,
    ) -> Result<StepIntake, StoreError> {
        let (session_id, agent_id) = (scope.session_id, scope.agent_id);
        let intake = Trace::measure_store(
            self.trace,
            session_id,
            agent_id,
            StoreCall::CompactionCheck,
            self.inner
                .intake_compaction(scope, self.intake_guard(guard)),
        )
        .await?;
        if intake.previous.revision != intake.version.revision {
            self.committed(session_id, agent_id, Some(intake.previous), intake.version);
        }
        Ok(intake)
    }
}
