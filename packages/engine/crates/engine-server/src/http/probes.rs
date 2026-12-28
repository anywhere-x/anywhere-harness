use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes};
use serde_json::json;

use super::routes::json_response;
use crate::AppState;

pub(super) async fn health<S>(state: &AppState<S>) -> Response<Full<Bytes>> {
    let store_ok = !*state.shutdown.borrow() && state.probes.check(false).await;
    let ok = store_ok && !*state.shutdown.borrow();
    // Private benchmark pipe only. No transport details in the health response.
    #[cfg(feature = "database-contract-tests")]
    if let Some(trace) = &state.trace && let Some(stats) = state.bus.publication_stats() {
        // Slow-wave diagnosis rides the same private probe line as two extra
        // keys: monotonic wait counters (a reader subtracts waves) and the last
        // dispatcher queue depths (gauges; a reader takes the wave maximum).
        let mut line = json!(stats);
        if let Some(object) = line.as_object_mut() {
            object.insert("waits".to_owned(), json!(trace.wait_counters()));
            object.insert("queue".to_owned(), json!(trace.queue_depths()));
            // W13: the delivery pump's page reads (a count, a duration and a
            // row count), read and reset by this probe like the gauges above.
            object.insert("pump".to_owned(), json!(trace.pump_page_totals()));
            // W59: where a subscription stream's watermark reads came from and
            // how frame pairing ended. Monotonic like `waits`, but a separate
            // key so a reader that only knows the nine wait counters is unaffected.
            object.insert("observe".to_owned(), json!(crate::bench_trace::observe::counters()));
        }
        eprintln!("ENGINE_BENCH_PUBLICATIONS_V1 {line}");
    }
    json_response(
        status(ok),
        &json!({
            "ok": ok,
            "store": if store_ok { "ok" } else { "unreachable" },
            "components": { "store": state.probes.kind() },
        }),
    )
}

pub(super) async fn readiness<S>(state: &AppState<S>) -> Response<Full<Bytes>> {
    let (store_ok, realtime) = if *state.shutdown.borrow() {
        (false, false)
    } else {
        let (store, bus) = tokio::join!(state.probes.check(true), state.bus.ready());
        (store, bus.unwrap_or(false))
    };
    let accepting = !*state.shutdown.borrow();
    let recovery = accepting && state.recovery.is_open();
    let progress = state.scheduler.snapshot();
    let patrol = accepting && progress.patrol_age_s.is_some_and(|age| age <= 30.0);
    let ok = accepting && store_ok && realtime && recovery && patrol;
    let missing = [
        ("store", store_ok),
        ("realtime", realtime),
        ("recovery", recovery),
        ("patrol", patrol),
    ]
    .into_iter()
    .filter_map(|(component, ready)| (!ready).then_some(component))
    .collect::<Vec<_>>();
    json_response(
        status(ok),
        &json!({
            "ok": ok,
            "checks": {
                "store": store_ok,
                "realtime": realtime,
                "recovery": recovery,
                "patrol": patrol,
                "configuration": true,
                "accepting": accepting,
                "mode_guard": state.mode_guard,
            },
            "configuration": { "local_devices": { "allowed": state.local_devices_allowed } },
            "diagnostics": {
                "missing": missing,
                "tokio_worker_threads": state.worker_threads,
                "active_advancements": progress.active,
                "patrol_rounds": progress.patrol_rounds,
                "patrol_failures": progress.patrol_failures,
                "patrol_age_s": progress.patrol_age_s,
                "bus_dropped": state.publications.dropped(),
                "bus_queue_drops": state.publications.queue_drops(),
                "bus_publish_failures": state.publications.publish_failures(),
                "notifications_discarded": progress.notifications_discarded,
                "execution_failures": progress.execution_failures,
                // R-04: contained engine faults the Runtime handed over (a failed stop check,
                // a veto notice that could not be written). Counters, never Run content.
                "run_diagnostics": state.scheduler.run_diagnostics(),
                "store": store_ok.then(|| json!({ "pool": null, "deliveries_pending": null, "oldest_due_delay_s": null })),
            },
        }),
    )
}

fn status(ok: bool) -> StatusCode {
    if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }
}
