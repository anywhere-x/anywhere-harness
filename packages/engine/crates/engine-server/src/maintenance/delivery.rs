//! O-05: run the same Store delivery path for commit signals and periodic repair.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use anywhere_engine_store::store::{
    CrossAgentDeliveryStore, DeliveryCandidate, DeliveryClaim, DeliveryCursor, DeliveryEffect, DeliveryFailure, DeliveryScanBoundary,
    BlockPatrolChange, BlockingStore, MessageAdmission, StoreError,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
    time::{Instant, Interval, MissedTickBehavior, interval_at},
};
use crate::{
    bench_trace::{PRODUCT_ID, Trace},
    bus_publication::Publications,
    committed_docs::CommitCue,
    engine_store::session_admission,
    maintenance::{ProgressRetirements, publish_block_resolution},
    message_bus::{Hint, MessageBus, ObservationEvent, SharedMessageBus, Target},
    recovery::RecoveryBarrier,
    shutdown, stop_observation,
};

const PAGE_SIZE: usize = 32;
const SCAN_REFILL: usize = 8;
/// Rows one pump may hold reserved at once (executing, queued or being read):
/// one full page plus one refill page. With a budget of one page the refill
/// scan waited until nine rows of the current page had finished; the next
/// batch of sessions then paid the reservation round trip from a standstill.
/// One page stays the locked window (`PAGE_SIZE`); this only moves the scan.
const RESERVATION_BUDGET: usize = PAGE_SIZE + PAGE_SIZE;
const PATROL_INTERVAL: Duration = Duration::from_secs(5);
/// How often the pump reports stuck deliveries. It is checked only on a
/// patrol tick, so the report period is at least `PATROL_INTERVAL` whatever
/// this says: a fault interval below the patrol interval would be rounded up
/// by the next tick. Production uses the defaults. A test that waits for the
/// report period itself shortens both through `PumpPeriods::from_env` (the
/// `ANYWHERE_TEST_DELIVERY_*_INTERVAL_MS` variables, read in a debug build
/// only); unset, the defaults apply and no clock behaves differently from
/// before.
const FAULT_INTERVAL: Duration = Duration::from_secs(30);
const FAULT_LIMIT: usize = 16;

/// The two periods the pump runs on. Production reads them through
/// [`PumpPeriods::from_env`], which returns [`PumpPeriods::DEFAULT`] in a release build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PumpPeriods {
    /// The repair tick: periodic rescans, and the only moments at which a
    /// fault report is due.
    pub(crate) patrol: Duration,
    /// The least time between two fault reports.
    pub(crate) fault: Duration,
}

impl PumpPeriods {
    pub(crate) const DEFAULT: Self = Self { patrol: PATROL_INTERVAL, fault: FAULT_INTERVAL };

    /// Test-only process-level entry. Each period is read from its own
    /// variable, in whole milliseconds; an unset, malformed or zero value
    /// leaves that period at its default (a zero period is not a period:
    /// `interval_at` panics on it and the pump task would die silently).
    /// Nothing but a test fixture sets these, and no deployment
    /// configuration key reads them.
    ///
    /// The read is gated the same way as `admin::password`'s test work
    /// factor: under `#[cfg(debug_assertions)]` the two variables are read,
    /// and in a release build the whole environment branch is compiled out
    /// and [`PumpPeriods::DEFAULT`] is returned without touching the
    /// environment, so a release engine runs the 5 s / 30 s periods whatever
    /// its environment says. Integration tests spawn the engine from the dev
    /// profile (`CARGO_BIN_EXE_anywhere-engine`), so their fixture still
    /// takes effect.
    pub(crate) fn from_env() -> Self {
        #[cfg(debug_assertions)]
        {
            let read = |name: &str, default: Duration| {
                period(std::env::var_os(name), default)
            };
            Self {
                patrol: read(TEST_PATROL_VARIABLE, Self::DEFAULT.patrol),
                fault: read(TEST_FAULT_VARIABLE, Self::DEFAULT.fault),
            }
        }
        #[cfg(not(debug_assertions))]
        {
            Self::DEFAULT
        }
    }
}

/// The two test-fixture variables, named only where they are read.
#[cfg(debug_assertions)]
const TEST_PATROL_VARIABLE: &str = "ANYWHERE_TEST_DELIVERY_PATROL_INTERVAL_MS";
#[cfg(debug_assertions)]
const TEST_FAULT_VARIABLE: &str = "ANYWHERE_TEST_DELIVERY_FAULT_INTERVAL_MS";

/// One period from one observed variable value. Pure, so the guard is
/// unit-tested without touching the process environment (which in-process
/// tests share). A whole, strictly positive number of milliseconds is taken
/// as is; anything else (unset, not Unicode, not a number, zero) keeps the
/// default. The zero case is what keeps `interval_at` from panicking.
#[cfg(debug_assertions)]
fn period(value: Option<std::ffi::OsString>, default: Duration) -> Duration {
    value
        .and_then(|value| value.into_string().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|milliseconds| *milliseconds > 0)
        .map_or(default, Duration::from_millis)
}

/// One pending signal is enough: the scan reads all accepted work through its DB watermark.
#[derive(Clone)]
pub(crate) struct DeliveryWake(Arc<Notify>);

impl DeliveryWake {
    /// Call after the outer Store commit succeeds. Delivery runs on the pump task.
    pub(crate) fn trigger(&self) {
        self.0.notify_one();
    }

    /// Test fixture: a wake nobody pumps. Only the notify tests need it.
    #[cfg(test)]
    pub(crate) fn detached() -> Self {
        Self(Arc::new(Notify::new()))
    }
}

pub(crate) fn start_delivery_pump<S: CrossAgentDeliveryStore + BlockingStore + 'static>(
    store: S,
    bus: Publications,
    observation: SharedMessageBus,
    retirements: ProgressRetirements,
    recovery: RecoveryBarrier,
    stopping: watch::Receiver<bool>,
    holder: Arc<str>,
    periods: PumpPeriods,
    trace: Option<Arc<Trace>>,
) -> (DeliveryWake, JoinHandle<()>) {
    // Repair once on opening the barrier, then spread the periodic reads
    // across nodes. The spread never exceeds the period it spreads.
    let spread = periods.patrol.as_millis().min(5_000) as u64;
    let phase = Duration::from_millis(1 + rand::random::<u64>() % spread.max(2));
    let patrol = interval_at(Instant::now() + phase, periods.patrol);
    spawn_pump(store, bus, observation, retirements, recovery, stopping, holder, patrol, periods.fault, trace)
}

fn spawn_pump<S: CrossAgentDeliveryStore + BlockingStore + 'static>(
    store: S,
    bus: Publications,
    observation: SharedMessageBus,
    retirements: ProgressRetirements,
    recovery: RecoveryBarrier,
    mut stopping: watch::Receiver<bool>,
    holder: Arc<str>,
    mut patrol: Interval,
    fault_interval: Duration,
    trace: Option<Arc<Trace>>,
) -> (DeliveryWake, JoinHandle<()>) {
    let wake = DeliveryWake(Arc::new(Notify::new()));
    let cue = wake.clone();
    patrol.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let worker = tokio::spawn(async move {
        let recovered = tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => false,
            recovered = recovery.wait() => recovered,
        };
        if !recovered {
            return;
        }

        let parallelism = if S::PARALLEL_SESSIONS {
            S::DELIVERY_PARALLELISM.clamp(1, PAGE_SIZE)
        } else {
            1
        };
        // A single writer applies one row at a time, so a second reserved page
        // would only wait in the queue and age its claim tokens.
        let budget = if S::PARALLEL_SESSIONS { RESERVATION_BUDGET } else { PAGE_SIZE };
        let worker_stopping = stopping.clone();
        let mut scan = None;
        let mut scan_requested = true;
        let mut pages = FuturesUnordered::new();
        let mut pending: VecDeque<DeliveryWork> = VecDeque::new();
        let mut sessions = HashMap::new();
        let mut active = FuturesUnordered::new();
        let mut diagnostics = FuturesUnordered::new();
        let mut next_diagnostics = Instant::now();

        while !is_stopping(&stopping) {
            // Take the first waiting row for a free session. Earlier rows from that
            // session stay ahead of it even if they came from a different page.
            while active.len() < parallelism {
                let Some(index) = pending.iter().position(|(candidate, _)| {
                    !sessions.contains_key(&candidate.session_id)
                }) else {
                    break;
                };
                let work = pending.remove(index).expect("waiting delivery");
                let session = work.0.session_id.clone();
                sessions.insert(session.clone(), work.0.cursor.recorded_seq);
                let delivery = deliver(
                    &store, &bus, observation.as_ref(), &retirements, &cue, &worker_stopping,
                    &holder, trace.as_deref(), work,
                );
                // W13: one delivery end to end, from the pump starting it to its
                // effect being applied. With the trace feature off `timed` is the
                // bare `await`.
                let delivery = crate::bench_trace::timed_on(trace.as_deref(), crate::bench_trace::WaitKind::DeliverWhole, delivery);
                active.push(async move {
                    delivery.await;
                    session
                });
            }

            // Count executing rows as well as pending ones against the reservation
            // limit. Refill before the last session from the previous page finishes.
            let room = budget - active.len() - pending.len();
            if scan_requested && pages.is_empty() && room >= SCAN_REFILL.min(parallelism)
                && (pending.len() < parallelism || active.len() < parallelism)
            {
                let mut round = scan.take();
                let store = &store;
                let stopping = &worker_stopping;
                #[cfg(feature = "database-contract-tests")]
                let page_trace = trace.clone();
                pages.push(async move {
                    // W13: time one page read and count the rows it returned.
                    // With the feature off no clock is read and `page` is the
                    // bare await's result.
                    #[cfg(feature = "database-contract-tests")]
                    let page = {
                        let started = std::time::Instant::now();
                        let page = read_page(store, &mut round, room.min(PAGE_SIZE), stopping).await;
                        if let Some(trace) = &page_trace {
                            trace.pump_page(crate::bench_trace::nanos_since(started), page.as_ref().map_or(0, |rows| rows.len()));
                        }
                        page
                    };
                    #[cfg(not(feature = "database-contract-tests"))]
                    let page = read_page(store, &mut round, room.min(PAGE_SIZE), stopping).await;
                    (round, page)
                });
                scan_requested = false;
            }

            // W13: the pump's two gauges, read once per loop. With the trace
            // feature off this is not compiled, and nothing here is awaited.
            #[cfg(feature = "database-contract-tests")]
            if let Some(trace) = &trace {
                trace.report_pump_depths(active.len(), pending.len());
            }
            tokio::select! {
                biased;
                () = shutdown::wait(&mut stopping) => break,
                Some(session) = active.next() => {
                    sessions.remove(&session);
                }
                Some((round, page)) = pages.next() => {
                    scan = round;
                    // On a page read error keep the cursor and retry on patrol.
                    if let Ok(page) = page {
                        scan_requested = scan.is_some();
                        for work in page {
                            let (candidate, claim) = &work;
                            let position = candidate.cursor.recorded_seq;
                            if let Some(waiting) = pending.iter_mut().find(|(row, _)| row.cursor.recorded_seq == position) {
                                // A fresh reservation may replace an expired token while queued.
                                if claim.is_some() {
                                    *waiting = work;
                                }
                            } else if claim.is_some() || sessions.get(&candidate.session_id) != Some(&position) {
                                pending.push_back(work);
                            }
                        }
                    }
                }
                _ = patrol.tick() => {
                    scan_requested |= pages.is_empty();
                    if diagnostics.is_empty() && Instant::now() >= next_diagnostics {
                        diagnostics.push(async {
                            if !is_stopping(&worker_stopping) {
                                report_faults(&store).await;
                            }
                        });
                        next_diagnostics = Instant::now() + fault_interval;
                    }
                }
                Some(()) = diagnostics.next() => {}
                // Keep a cue received during a scan for the next watermark.
                () = cue.0.notified(), if scan.is_none() && pages.is_empty() && !scan_requested => {
                    scan_requested = true;
                }
            }
        }

        // Drain operations already polled. The pump starts no queued effect on
        // shutdown. Unused reservations become eligible again when they expire.
        tokio::join!(
            async { while active.next().await.is_some() {} },
            pages.next(),
            diagnostics.next(),
        );
    });
    (wake, worker)
}

struct Scan {
    until: DeliveryScanBoundary,
    after: Option<DeliveryCursor>,
}

async fn read_page(
    store: &impl CrossAgentDeliveryStore,
    scan: &mut Option<Scan>,
    limit: usize,
    stopping: &watch::Receiver<bool>,
) -> Result<Vec<DeliveryWork>, StoreError> {
    if is_stopping(stopping) {
        return Ok(Vec::new());
    }
    let round = match scan {
        Some(round) => round,
        None => {
            let Some(until) = store.begin_delivery_scan().await? else { return Ok(Vec::new()) };
            scan.insert(Scan { until, after: None })
        }
    };
    if is_stopping(stopping) {
        return Ok(Vec::new());
    }
    let page = store.delivery_page(round.until, round.after, limit).await?;
    if page.len() < limit {
        *scan = None;
    } else {
        round.after = page.last().map(|(candidate, _)| candidate.cursor);
    }
    Ok(page)
}

type DeliveryWork = (DeliveryCandidate, Option<DeliveryClaim>);

async fn deliver(
    store: &(impl CrossAgentDeliveryStore + BlockingStore),
    bus: &Publications,
    observation: &dyn MessageBus,
    retirements: &ProgressRetirements,
    cue: &DeliveryWake,
    stopping: &watch::Receiver<bool>,
    holder: &str,
    trace: Option<&Trace>,
    (candidate, reserved): DeliveryWork,
) {
    if is_stopping(stopping) {
        return;
    }
    let claim = match reserved {
        Some(claim) => claim,
        None => {
            let Ok(Some(claim)) = store.claim_delivery_candidate(&candidate).await else { return };
            claim
        }
    };
    if is_stopping(stopping) {
        return;
    }
    let live = if let Some(scope) = &claim.stop_scope {
        stop_observation::capture(
            observation,
            Target {
                product_id: &scope.product_id,
                session_id: &scope.session_id,
                agent_id: &scope.agent_id,
            },
        )
        .await
        .filter(|output| scope.expected_run_id.as_deref().is_none_or(|run| run == output.run_id))
    } else {
        None
    };
    if is_stopping(stopping) {
        return;
    }
    let buffered = claim.stop_scope.as_ref().and_then(|scope| {
        scope
            .expected_run_id
            .as_deref()
            .or(scope.hint_run_id.as_deref())
            .and_then(|run_id| {
                anywhere_engine_runtime::execution::read_stop_partial(
                    &scope.session_id,
                    &scope.agent_id,
                    run_id,
                )
            })
    });
    let partial = buffered.as_ref().map(|read| read.output.clone()).or(live);
    if let Some(scope) = &claim.stop_scope
        && let Some(run_id) = &scope.hint_run_id
    {
        bus.hint(Hint::Stopped {
            product_id: scope.product_id.clone(),
            session_id: scope.session_id.clone(),
            agent_id: scope.agent_id.clone(),
            run_id: Some(run_id.clone()),
            delivery_id: Some(claim.delivery_id.clone()),
        });
    }
    // Let a started Store operation finish before the pump's join returns.
    // Acknowledge only the effect returned by the outer committed transaction.
    // W13: two clocks, one around the session admission gate and one around
    // the whole apply call (routing read, group wait and group write, which
    // the pump cannot see apart). With the trace feature off `timed` is the
    // bare `await` and no clock is read.
    let applied = {
        let admission = crate::bench_trace::timed_on(
            trace,
            crate::bench_trace::WaitKind::DeliverAdmission,
            session_admission().acquire_session(&candidate.session_id),
        );
        let _admission = admission.await;
        crate::bench_trace::timed_on(trace, crate::bench_trace::WaitKind::DeliverApply, async {
            store.apply_delivery_with_partial(&claim, holder, partial.as_ref()).await
        })
        .await
    };
    match applied {
        Ok(effect) => {
            if let Some(read) = &buffered
                && let DeliveryEffect::Applied { stopped_run: Some(stopped), .. } = &effect
                && stopped.run_id == read.output.run_id
            {
                read.release_if_unchanged();
            }
            if let Some(trace) = trace
                && let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(receipt), .. } = &effect
                && matches!(receipt.admission, MessageAdmission::Delivered(_))
                && let Some(versions) = receipt.projection
            {
                trace.inbox_committed(
                    session_id, agent_id, &claim.delivery_id, versions.committed, std::time::Instant::now(),
                );
            }
            // A-06 / C-04: only a committed admission can prompt a separate
            // observation. A failure here must never retry the delivery.
            let fast_wait = match &effect {
                DeliveryEffect::Applied {
                    session_id, agent_id, inbox: Some(receipt), ..
                } if receipt.wake.is_none() && receipt.projection.is_some() => {
                    // W13: time the separate wait-resolution transaction. With
                    // the trace feature off `timed` is the bare `await`.
                    crate::bench_trace::timed_on(trace, crate::bench_trace::WaitKind::DeliverResolve, async {
                        store
                            .resolve_inbox_wait(&receipt.product_id, session_id, agent_id)
                            .await
                            .ok()
                            .flatten()
                    })
                    .await
                }
                _ => None,
            };
            if let Some(change) = &fast_wait {
                if let Some(trace) = trace.filter(|_| change.product_id == PRODUCT_ID) {
                    trace.inbox_wait_ended(&change.session_id, &change.agent_id, change.version, std::time::Instant::now());
                }
            }
            if publish_effect(bus, retirements, fast_wait.as_ref(), effect) {
                // The stop committed a hand-back after the current watermark.
                cue.trigger();
            }
        }
        // An uncertain commit might have taken effect. At claim expiry a fresh
        // scan uses only durable rows, and the Store fences any late claimant.
        Err(StoreError::CommitUnknown(_)) => {}
        Err(_) if !is_stopping(stopping) => {
            let _ = store.retry_delivery(&claim).await;
        }
        Err(_) => {}
    }
}

/// The inbox receipt and the immediate wait resolution can share one
/// authorized interval only for consecutive revisions of the same target.
/// Neither a separate transaction nor a later read proves adjacency.
fn combined_interval(effect: &DeliveryEffect, change: &BlockPatrolChange) -> Option<CommitCue> {
    let DeliveryEffect::Applied { session_id, agent_id, inbox: Some(receipt), .. } = effect else {
        return None;
    };
    let versions = receipt.projection?;
    let revision = i64::try_from(change.version.revision).ok()?;
    if change.product_id != receipt.product_id || change.session_id != *session_id || change.agent_id != *agent_id
        || !matches!(receipt.admission, MessageAdmission::Delivered(_)) || receipt.wake.is_some()
        || versions.previous >= versions.committed || versions.committed.checked_add(1)? != revision
    {
        return None;
    }
    CommitCue::new(versions.previous, revision)
}

/// W-09. Queue disposable publications and leave actual advancement to the scheduler.
fn publish_effect(
    bus: &Publications, retirements: &ProgressRetirements, fast_wait: Option<&BlockPatrolChange>, effect: DeliveryEffect,
) -> bool {
    let combined = fast_wait.and_then(|change| combined_interval(&effect, change));
    if let Some(change) = fast_wait {
        if combined.is_none() {
            publish_block_resolution(
                bus, &change.product_id, &change.session_id, &change.agent_id, change.version, change.wake,
            );
        } else if change.wake {
            // Scheduling is independent of publishing the two document revisions.
            bus.hint(Hint::Wake {
                product_id: change.product_id.clone(), session_id: change.session_id.clone(),
                agent_id: change.agent_id.clone(),
            });
        }
    }
    let DeliveryEffect::Applied {
        session_id,
        agent_id,
        inbox,
        stopped_run,
        ..
    } = effect
    else {
        return false;
    };
    if let Some(receipt) = inbox {
        let target = Target { product_id: &receipt.product_id, session_id: &session_id, agent_id: &agent_id };
        if let Some(versions) = receipt.projection {
            // SV-10: a delivery to a subagent also changes its parent's
            // directory. Reserve the slot for both notifications together.
            if let Some(commit) = combined.or_else(|| CommitCue::new(versions.previous, versions.committed)) {
                bus.committed_with_parent(target, commit);
            } else {
                bus.parent(target, None);
            }
        }
        if let Some(wake) = receipt.wake {
            bus.hint(Hint::Wake {
                product_id: wake.product_id,
                session_id: wake.session_id,
                agent_id: wake.agent_id,
            });
        } else if receipt.projection.is_some() && fast_wait.is_none_or(|change| !change.wake) {
            // The first resolution may leave another Inbox wait in the same
            // step. The observer also retries a missed or failed first probe.
            bus.observe_inbox(target);
        }
    }
    let Some(stopped) = stopped_run else {
        return false;
    };
    // The stop receipt provides a Run identity and the stopped agent's product,
    // both declared by the applying transaction. The authorized reader checks
    // the committed view for its revision, and live retirement owns its fence.
    let target = Target { product_id: &stopped.product_id, session_id: &session_id, agent_id: &agent_id };
    // The stop committed the terminal fact. Retire the run's live progress on
    // the same fast path a normal commit uses — waiting for the periodic sweep
    // would leave tool cards "executing" for seconds after the stopped banner.
    retirements.request(anywhere_engine_runtime::run_state::RunIdentity {
        product_id: stopped.product_id.clone(),
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        run_id: stopped.run_id.clone(),
    });
    if stopped.session_became_idle {
        bus.session_became_idle(target, &stopped.run_id, stopped.version);
    }
    bus.observe(target, ObservationEvent::Refresh);
    // SV-10: a stopped subagent has changed state; its parent's pipe is told too.
    bus.parent(target, None);
    bus.hint(Hint::Stopped {
        product_id: stopped.product_id,
        session_id,
        agent_id,
        run_id: Some(stopped.run_id),
        delivery_id: None,
    });
    true
}

fn is_stopping(stopping: &watch::Receiver<bool>) -> bool {
    *stopping.borrow() || stopping.has_changed().is_err()
}

async fn report_faults(store: &impl CrossAgentDeliveryStore) {
    let Ok(faults) = store.delivery_faults(FAULT_LIMIT).await else {
        return;
    };
    for fault in faults {
        let reason = match fault.last_failure {
            Some(DeliveryFailure::DeliveryFailed) => "DELIVERY_FAILED",
            Some(DeliveryFailure::WaitingForPredecessor) => "WAITING_FOR_PREDECESSOR",
            None => "none",
        };
        eprintln!(
            "[delivery-pump] id={:?} kind={} attempts={} reason={} waiting_seconds={:.1}",
            fault.delivery_id,
            fault.kind.as_str(),
            fault.attempts,
            reason,
            fault.waiting_seconds,
        );
    }
}

/// The zero-period guard of `period`, and the panic it prevents. Compiled
/// only in a debug build, where the variable read itself exists.
#[cfg(all(test, debug_assertions))]
mod period_tests {
    use super::*;

    fn ms(value: u64) -> Duration {
        Duration::from_millis(value)
    }

    #[test]
    fn a_zero_period_keeps_the_default_instead_of_reaching_interval_at() {
        // Before the guard this returned `Duration::ZERO` for "0", and
        // `interval_at(now, period)` panicked on it in every profile.
        assert_eq!(period(Some("0".into()), PATROL_INTERVAL), PATROL_INTERVAL);
        assert_eq!(period(Some("0".into()), FAULT_INTERVAL), FAULT_INTERVAL);
    }

    #[test]
    fn unset_or_malformed_values_keep_the_default() {
        assert_eq!(period(None, FAULT_INTERVAL), FAULT_INTERVAL);
        for raw in ["", " ", "abc", "-1", "1.5", "1ms", "18446744073709551616"] {
            assert_eq!(period(Some(raw.into()), FAULT_INTERVAL), FAULT_INTERVAL, "{raw:?}");
        }
    }

    #[test]
    fn a_whole_positive_number_of_milliseconds_is_taken_as_is() {
        assert_eq!(period(Some("1".into()), PATROL_INTERVAL), ms(1));
        assert_eq!(period(Some("250".into()), PATROL_INTERVAL), ms(250));
        assert_eq!(period(Some("1000".into()), FAULT_INTERVAL), ms(1_000));
        assert_eq!(
            period(Some("18446744073709551615".into()), FAULT_INTERVAL),
            Duration::from_millis(u64::MAX)
        );
    }

    #[test]
    fn from_env_yields_both_periods_in_a_debug_build() {
        // The release branch of `from_env` is `Self::DEFAULT`; this build
        // is the debug one, where the variables are read. Whatever the
        // surrounding test process has set, the result is a positive period.
        let periods = PumpPeriods::from_env();
        assert!(periods.patrol > Duration::ZERO);
        assert!(periods.fault > Duration::ZERO);
    }

    #[tokio::test]
    async fn the_pump_periods_start_a_ticking_interval() {
        // The exact call the pump makes with its period, on the smallest
        // value the guard lets through: it must not panic and must tick.
        let mut interval = interval_at(Instant::now(), period(Some("1".into()), PATROL_INTERVAL));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        assert!(tokio::time::timeout(Duration::from_secs(5), interval.tick()).await.is_ok());
    }
}

#[cfg(test)]
mod tests;
