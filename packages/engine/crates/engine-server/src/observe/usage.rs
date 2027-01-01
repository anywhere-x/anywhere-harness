use std::sync::Arc;

use anywhere_engine_runtime::{context_projection, run_state::EffectiveConfig};
use anywhere_engine_store::store::observe::{
    AgentSnapshot, ContextSnapshot, ContextUsageEstimate, docs::DocsBatch,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    task::spawn_blocking,
    time::{self, Instant},
};

#[cfg(test)]
use tokio::sync::OwnedSemaphorePermit;

use crate::device_tools::DeviceTools;

/// Permits of the shared projection pool. One estimate is CPU-bound blocking work.
const PROJECTION_PERMITS: usize = 4;
static PROJECTIONS: Semaphore = Semaphore::const_new(PROJECTION_PERMITS);

pub(super) fn declarations(snapshot: &ContextSnapshot) -> Option<(Vec<anywhere_engine_runtime::model_http::ResponsesTool>, usize)> {
    let input = snapshot.wire_source()?;
    let (source_seq, fields) = input.tool_declaration_input();
    let config = EffectiveConfig { source_seq, value: fields.clone().into() };
    let mut tools = DeviceTools::builtin_declarations(&config, input.is_main());
    let builtin_count = tools.len();
    DeviceTools::observe_mcp_declarations(&config, input.resolved_tools(), &mut tools)?;
    Some((tools, builtin_count))
}

pub(crate) fn meter(snapshot: &ContextSnapshot) -> Option<ContextUsageEstimate> {
    let (tools, _) = declarations(snapshot)?;
    context_projection::estimate_snapshot(snapshot, &tools)
}

// Captured inputs never enter the observation packet or Redis. One estimate is
// produced for the batch and can be shared by all subscribers.
pub(crate) async fn committed(mut batch: DocsBatch) -> DocsBatch {
    if let Some(context) = batch.take_context_projection()
        && let Some(estimate) = estimate(context).await
    {
        batch.set_context_estimate(estimate);
    }
    batch
}

pub(crate) async fn agent(snapshot: &mut AgentSnapshot) {
    if let Some(context) = snapshot.take_context_projection()
        && let Some(estimate) = estimate(Arc::from(context)).await
    {
        snapshot.set_context_estimate(estimate);
    }
}

/// Bounded variant for the SSE catch-up path (S1). The estimate is presentation
/// metadata: when the shared projection pool stays busy past `deadline`, the
/// snapshot is delivered without one instead of holding an authorized frame open
/// past its revalidation. The projection is taken either way, so captured inputs
/// never leave this call in the delivered frame.
pub(crate) async fn agent_within(snapshot: &mut AgentSnapshot, deadline: Instant) {
    let Some(context) = snapshot.take_context_projection() else { return };
    let context = Arc::from(context);
    let estimate = tokio::select! {
        biased;
        () = time::sleep_until(deadline) => None,
        estimate = estimate(context) => estimate,
    };
    if let Some(estimate) = estimate {
        snapshot.set_context_estimate(estimate);
    }
}

// Test-only: the projection pool of the task scope that declares one. An estimate started
// inside that scope waits on this pool alone, so a test parks its own stream's estimate
// without touching the pool every other estimate in the process shares. Production never
// declares one and always uses `PROJECTIONS`.
#[cfg(test)]
tokio::task_local! {
    static PRIVATE_POOL: pool::Pool;
}

/// The claim on a projection pool one estimate holds while its projection runs.
/// It is kept alive for that long and never read: dropping it is what returns
/// the permit.
enum Reservation {
    Shared {
        _permit: SemaphorePermit<'static>,
    },
    #[cfg(test)]
    Private { _permit: OwnedSemaphorePermit },
}

async fn estimate(context: Arc<ContextSnapshot>) -> Option<ContextUsageEstimate> {
    // Production always takes the one shared pool. A test may instead scope the stream it
    // drives to a pool of its own (`pool::Pool`); an estimate started inside that scope
    // waits on that pool and on nothing else, which is the only case in which this wait is
    // not shared with the rest of the process.
    #[cfg(test)]
    if let Ok(pool) = PRIVATE_POOL.try_with(pool::Pool::clone) {
        // Announce the arrival before the wait: this pool's own signal, nobody else's.
        pool.arrived();
        let permit = pool.permits.acquire_owned().await.ok()?;
        return project(Reservation::Private { _permit: permit }, context).await;
    }
    let reservation = Reservation::Shared { _permit: PROJECTIONS.acquire().await.ok()? };
    project(reservation, context).await
}

async fn project(
    reservation: Reservation,
    context: Arc<ContextSnapshot>,
) -> Option<ContextUsageEstimate> {
    spawn_blocking(move || {
        let _reservation = reservation;
        meter(&context)
    })
    .await
    .ok()
    .flatten()
}

/// Test-only control over the pool an estimate waits on. A test scopes the stream it drives
/// to a pool of its own, so the estimate it wants to park is parked on that pool and on
/// nothing else: every other estimate in the process keeps the shared pool, and no test
/// holds anything another test has to wait for.
#[cfg(test)]
pub(crate) mod pool {
    use std::sync::Arc;
    use tokio::sync::{Notify, Semaphore};

    /// A projection pool of one test task scope. `permits` is what `estimate` waits on;
    /// `arrivals` is told each time an estimate reaches this pool.
    #[derive(Clone)]
    pub(crate) struct Pool {
        pub(super) permits: Arc<Semaphore>,
        arrivals: Arc<Notify>,
    }

    /// Proof that the pool of one test is still exhausted. Dropping it frees the pool,
    /// which is what releases the estimate parked on it. It holds no lock and no permit of
    /// any other pool, so a test that keeps it until the end of its assertions makes no
    /// other test wait.
    pub(crate) struct Held {
        pool: Pool,
    }

    impl Drop for Held {
        fn drop(&mut self) {
            self.pool.permits.add_permits(1);
            // Wake a waiter that would otherwise wait forever for an arrival that cannot
            // come now that the pool is being released.
            self.pool.arrivals.notify_waiters();
        }
    }

    impl Pool {
        /// A pool with every permit held, so an estimate scoped to it can only wait.
        /// The permit comes back as [`Held`]; drop that to let the estimate through.
        pub(crate) fn exhausted() -> (Pool, Held) {
            let pool = Self { permits: Arc::new(Semaphore::new(0)), arrivals: Arc::new(Notify::new()) };
            (pool.clone(), Held { pool })
        }

        pub(super) fn arrived(&self) {
            // Outside any lock and scoped to this pool: only a waiter on this pool's
            // `arriving` hears it.
            self.arrivals.notify_one();
        }

        /// True while the permit is held, so a test can prove its estimate really is parked
        /// on this pool and not merely slow.
        pub(crate) fn is_exhausted(&self) -> bool {
            self.permits.available_permits() == 0
        }

        /// A waiter that resolves once an estimate scoped to this pool has reached it.
        /// Register it before driving the stream so the arrival cannot be missed.
        pub(crate) fn arriving(&self) -> Arrival {
            Arrival { arrivals: Arc::clone(&self.arrivals) }
        }
    }

    /// Drive `future` with every estimate it starts waiting on `pool`. The scope is the task
    /// that polls the future: drive the stream under test through here and nothing else.
    pub(crate) async fn driving<F: std::future::Future>(pool: Pool, future: F) -> F::Output {
        super::PRIVATE_POOL.scope(pool, future).await
    }

    /// This pool's end of its own arrival signal; see [`Pool::arriving`].
    pub(crate) struct Arrival {
        arrivals: Arc<Notify>,
    }

    impl Arrival {
        /// Resolve once an estimate has reached this pool.
        ///
        /// The waiter registers itself before it first suspends. `notify_one` only wakes a
        /// waiter that is already registered, so an estimate that reaches the pool between
        /// the test's last poll and its first wait would otherwise arrive unobserved and the
        /// test would wait for a signal that was already spent.
        pub(crate) async fn wait(self) {
            let notified = self.arrivals.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            notified.await
        }
    }
}
