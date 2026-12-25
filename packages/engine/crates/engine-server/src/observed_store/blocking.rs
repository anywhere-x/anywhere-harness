//! Forward leased wait and approval operations through the Store.

use anywhere_engine_store::store::{
    ApprovalAnswer, ApprovalConfig, ApprovalConfigScope, BlockPatrolCursor, BlockPatrolKind,
    BlockPatrolPage, BlockResolution, BlockRun, BlockTarget, BlockingStore, InboxWaitStatus,
    RunWriteGuard, StoreError, SuspendOutcome, WaitAnswer,
};

use super::ObservedStore;
use crate::{engine_store::EngineStore, message_bus::Hint};

impl<S: EngineStore + BlockingStore> BlockingStore for ObservedStore<'_, S> {
    async fn approval_config(
        &self,
        scope: ApprovalConfigScope<'_>,
    ) -> Result<ApprovalConfig, StoreError> {
        self.inner.approval_config(scope).await
    }

    async fn inbox_wait_status(&self, run: BlockRun<'_>) -> Result<InboxWaitStatus, StoreError> {
        self.inner.inbox_wait_status(run).await
    }

    async fn has_inbox_yield_input(&self, run: BlockRun<'_>) -> Result<bool, StoreError> {
        self.inner.has_inbox_yield_input(run).await
    }

    async fn approve(
        &self,
        target: BlockTarget<'_>,
        answer: ApprovalAnswer,
    ) -> Result<BlockResolution, StoreError> {
        let outcome = self.inner.approve(target, answer).await?;
        self.block_resolved(target, outcome);
        Ok(outcome)
    }

    async fn resolve(
        &self,
        target: BlockTarget<'_>,
        answer: WaitAnswer,
    ) -> Result<BlockResolution, StoreError> {
        let outcome = self.inner.resolve(target, answer).await?;
        self.block_resolved(target, outcome);
        Ok(outcome)
    }

    async fn block_clock(&self) -> Result<f64, StoreError> {
        self.inner.block_clock().await
    }

    async fn suspend_run_guarded(
        &self,
        run: BlockRun<'_>,
        guard: RunWriteGuard,
    ) -> Result<SuspendOutcome, StoreError> {
        let outcome = self.inner.suspend_run_guarded(run, guard).await?;
        if outcome == SuspendOutcome::Parked {
            if let Some(trace) = self.trace.filter(|trace| trace.workflow()) {
                trace.parked(&super::identity(
                    self.product_id,
                    run.session_id,
                    run.agent_id,
                    run.run_id,
                ));
            }
            self.publications.observe_inbox(crate::message_bus::Target {
                product_id: self.product_id,
                session_id: run.session_id,
                agent_id: run.agent_id,
            });
        }
        Ok(outcome)
    }

    async fn patrol_blocks(
        &self,
        kind: BlockPatrolKind,
        limit: usize,
        after: Option<&BlockPatrolCursor>,
    ) -> Result<BlockPatrolPage, StoreError> {
        self.inner.patrol_blocks(kind, limit, after).await
    }
}

impl<S: EngineStore> ObservedStore<'_, S> {
    fn block_resolved(&self, target: BlockTarget<'_>, outcome: BlockResolution) {
        if let BlockResolution::Resolved { version, wake } = outcome {
            self.committed(target.session_id, target.agent_id, None, version);
            if wake {
                self.publications.hint(Hint::Wake {
                    product_id: target.product.product_id.to_owned(),
                    session_id: target.session_id.to_owned(),
                    agent_id: target.agent_id.to_owned(),
                });
            }
        }
    }
}
