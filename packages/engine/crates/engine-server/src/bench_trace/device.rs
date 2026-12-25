//! Scope Device HTTP probes to the scheduler's current, committed Run.

use std::{future::Future, sync::Arc};

use anywhere_engine_runtime::{
    model_http::{HttpWait, HttpWaitKind, track_http_wait},
    run_state::RunIdentity,
};

use crate::scheduler::StopSignal;

use super::Trace;

struct Active {
    trace: Arc<Trace>,
    stop: Arc<StopSignal>,
    product: String,
    session: String,
    agent: String,
}

tokio::task_local! {
    static ACTIVE: Active;
}

pub(crate) async fn scope<T>(
    trace: Option<&Arc<Trace>>,
    stop: &Arc<StopSignal>,
    product: &str,
    session: &str,
    agent: &str,
    advance: impl Future<Output = T>,
) -> T {
    let Some(trace) = trace.filter(|trace| trace.workflow()) else {
        return advance.await;
    };
    ACTIVE.scope(Active {
        trace: trace.clone(),
        stop: stop.clone(),
        product: product.to_owned(),
        session: session.to_owned(),
        agent: agent.to_owned(),
    }, advance).await
}

fn current() -> Option<(Arc<Trace>, RunIdentity)> {
    ACTIVE.try_with(|state| {
        Some((state.trace.clone(), RunIdentity {
            product_id: state.product.clone(),
            session_id: state.session.clone(),
            agent_id: state.agent.clone(),
            run_id: state.stop.bound_run()?,
        }))
    }).ok().flatten()
}

pub(crate) async fn await_io<T>(kind: HttpWaitKind, io: impl Future<Output = T>) -> T {
    let Some((trace, run)) = current() else {
        return io.await;
    };
    let record = |wait: HttpWait| trace.http_wait(&run, "device", wait.start, wait.end);
    track_http_wait(kind, &record, io).await
}

pub(crate) fn incomplete() {
    if let Some((trace, run)) = current() {
        trace.incomplete(&run);
    }
}
