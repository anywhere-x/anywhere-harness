use anywhere_engine_store::store::{
    CompactionOperation, CompactionReceipt, CompactionResult, CompactionScope, CompactionStore,
};

use super::{
    COMMIT_WINDOW, CONFIRM_TIMEOUT, Instant, LeaseToken, RunIdentity, RunVersion, RunWriteGuard,
    RunWrites, StepIntake, StoreError, check_commit_window, commit_backoff, timeout_at,
    wait_before_retry,
};

pub(in crate::execution) enum CompactionWrite {
    Committed(CompactionReceipt),
    Confirmed(RunVersion),
}

impl<S: CompactionStore> RunWrites<'_, S> {
    pub(in crate::execution) fn compaction_summary_dispatched(
        &self,
        run: &RunIdentity,
        step: u64,
        expected: RunVersion,
        operation_id: &str,
    ) {
        if self.control.reason().is_none() {
            self.store.compaction_summary_dispatched(
                CompactionScope {
                    product_id: &run.product_id,
                    session_id: &run.session_id,
                    agent_id: &run.agent_id,
                    run_id: &run.run_id,
                    lease: self.token,
                    expected,
                    step,
                },
                operation_id,
            );
        }
    }

    pub(in crate::execution) async fn declare_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
    ) -> Result<Instant, StoreError> {
        let scope = OwnedScope::new(self.product_id, scope);
        let store = self.store;
        let write_by = Instant::now() + COMMIT_WINDOW;
        let mut backoff = commit_backoff();
        loop {
            let scope = scope.clone();
            let operation = operation.clone();
            let attempt = self
                .submit(write_guard(write_by), move |guard| async move {
                    check_commit_window(write_by)?;
                    match store
                        .begin_compaction(scope.borrow(), &operation, guard)
                        .await
                    {
                        Err(unknown @ StoreError::CommitUnknown(_)) => {
                            confirm(
                                async {
                                    let started = store
                                        .confirm_compaction_started(scope.borrow(), &operation)
                                        .await?;
                                    Ok(started.then_some(()))
                                },
                                unknown,
                            )
                            .await
                        }
                        result => result,
                    }
                })
                .await;
            match attempt {
                Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_))) => {
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(self.control, delay, write_by).await? {
                        return Err(error);
                    }
                }
                result => return result.map(|()| write_by),
            }
        }
    }

    pub(in crate::execution) async fn publish_compaction(
        &self,
        scope: CompactionScope<'_>,
        operation: &CompactionOperation,
        result: CompactionResult,
    ) -> Result<CompactionWrite, StoreError> {
        let scope = OwnedScope::new(self.product_id, scope);
        let store = self.store;
        let result = std::sync::Arc::new(result);
        let write_by = Instant::now() + COMMIT_WINDOW;
        let mut backoff = commit_backoff();
        loop {
            let scope = scope.clone();
            let operation = operation.clone();
            let result = result.clone();
            let attempt = self
                .submit(write_guard(write_by), move |guard| async move {
                    check_commit_window(write_by)?;
                    match store
                        .commit_compaction(scope.borrow(), &operation, &result, guard)
                        .await
                    {
                        Ok(receipt) => Ok(CompactionWrite::Committed(receipt)),
                        Err(unknown @ StoreError::CommitUnknown(_)) => {
                            let version = confirm(
                                store.confirm_compaction(scope.borrow(), &operation, &result),
                                unknown,
                            )
                            .await?;
                            Ok(CompactionWrite::Confirmed(version))
                        }
                        Err(error) => Err(error),
                    }
                })
                .await;
            match attempt {
                Err(error @ (StoreError::AtCapacity | StoreError::Retryable(_))) => {
                    let delay = backoff.next().expect("repeating commit backoff");
                    if !wait_before_retry(self.control, delay, write_by).await? {
                        return Err(error);
                    }
                }
                result => return result,
            }
        }
    }

    pub(in crate::execution) async fn read_explicit_compaction(
        &self,
        scope: CompactionScope<'_>,
    ) -> Result<StepIntake, StoreError> {
        let scope = OwnedScope::new(self.product_id, scope);
        let store = self.store;
        self.submit(RunWriteGuard::unrestricted(), move |guard| async move {
            store.intake_compaction(scope.borrow(), guard).await
        })
        .await
    }
}

fn write_guard(write_by: Instant) -> RunWriteGuard {
    RunWriteGuard::new(move || check_commit_window(write_by))
}

async fn confirm<T>(
    read: impl Future<Output = Result<Option<T>, StoreError>>,
    unknown: StoreError,
) -> Result<T, StoreError> {
    // Confirmation ambiguity cannot authorize re-running the write or dispatch.
    match timeout_at(Instant::now() + CONFIRM_TIMEOUT, read).await {
        Ok(Ok(Some(result))) => Ok(result),
        Ok(Err(
            error @ (StoreError::LeaseDenied
            | StoreError::RequestConflict
            | StoreError::InconsistentState),
        )) => Err(error),
        _ => Err(unknown),
    }
}

#[derive(Clone)]
struct OwnedScope {
    run: RunIdentity,
    lease: LeaseToken,
    expected: RunVersion,
    step: u64,
}

impl OwnedScope {
    fn new(product_id: &str, scope: CompactionScope<'_>) -> Self {
        Self {
            run: RunIdentity {
                product_id: product_id.to_owned(),
                session_id: scope.session_id.into(),
                agent_id: scope.agent_id.into(),
                run_id: scope.run_id.into(),
            },
            lease: scope.lease.clone(),
            expected: scope.expected,
            step: scope.step,
        }
    }

    fn borrow(&self) -> CompactionScope<'_> {
        CompactionScope {
            product_id: &self.run.product_id,
            session_id: &self.run.session_id,
            agent_id: &self.run.agent_id,
            run_id: &self.run.run_id,
            lease: &self.lease,
            expected: self.expected,
            step: self.step,
        }
    }
}
