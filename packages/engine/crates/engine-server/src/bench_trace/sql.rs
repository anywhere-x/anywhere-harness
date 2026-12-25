//! Join bounded Store timing samples to the existing benchmark trace.

use std::{future::Future, time::Instant};

use anywhere_engine_store::bench_sql::{self, BatchShape, PhaseSample};
use serde::Serialize;

use super::{Trace, key};

const MAX_CALLS: usize = 32;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StoreCall {
    Admit,
    AcquireLease,
    RenewLease,
    LeaseStatus,
    OpenRun,
    ClaimAndOpenRun,
    IntakeStep,
    CompactionCheck,
    CommitModel,
    CommitTerminal,
    CommitModelTerminal,
    CommitOther,
}

#[derive(Serialize)]
pub(super) struct Sample {
    call: StoreCall,
    elapsed_ns: u64,
    phases: Vec<PhaseSample>,
    // The physical batch this call belonged to, declared by the queue that
    // formed it. Absent when no queue labelled the call.
    #[serde(skip_serializing_if = "Option::is_none")]
    batch: Option<BatchShape>,
}

impl Trace {
    pub(crate) async fn measure_store<T>(
        trace: Option<&Self>,
        session: &str,
        agent: &str,
        call: StoreCall,
        operation: impl Future<Output = T>,
    ) -> T {
        let Some(trace) = trace.filter(|trace| trace.store_timing) else {
            return operation.await;
        };
        // A lease read carries the purpose its caller declared (step 0.4).
        // Reads outside any declared scope are independent by definition.
        if matches!(call, StoreCall::LeaseStatus) {
            let purpose = anywhere_engine_store::store::current_lease_read_purpose()
                .unwrap_or(anywhere_engine_store::store::LeaseReadPurpose::Independent);
            trace.lease_read(session, agent, purpose);
        }
        let started = Instant::now();
        // Poll the measured call from the heap. A nested async state machine
        // (driver → run → commit → provider) multiplies every wrapper frame on
        // the worker stack; pinning removes this layer's own frames.
        let (result, phases, batch) = bench_sql::capture(Box::pin(operation)).await;
        // A queue member that only waited for its batch's executor runs no SQL,
        // so it has no phase. Its batch and its own wait are still the evidence
        // that separates one commit from a group, so the sample is kept.
        if (!phases.is_empty() || batch.is_some())
            && let Ok(elapsed_ns) = u64::try_from(started.elapsed().as_nanos())
            && let Ok(mut pending) = trace.pending.lock()
            && let Some(entry) = pending.main.get_mut(&key(&[session, agent]))
        {
            if entry.sql_samples.len() < MAX_CALLS {
                entry.sql_samples.push(Sample { call, elapsed_ns, phases, batch });
            } else {
                entry.sql_samples_truncated = true;
            }
        }
        result
    }
}
