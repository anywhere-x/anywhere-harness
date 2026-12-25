use super::*;
use anywhere_engine_runtime::model_http::HttpWait;
use anywhere_engine_store::store::{DeliveryKind, RunVersion, delivery_id_for};

impl Trace {
    fn finish_at(&self, run: &RunIdentity, at: Instant, queued: bool) -> Option<Record<'_>> {
        self.finish_receipt_at(run, at, queued.then_some(9))
    }
}

fn result_delivery(child: &RunIdentity, seq: u64) -> String {
    delivery_id_for(&child.session_id, &child.agent_id, seq, DeliveryKind::ReturnResult)
}

const SESSION: &str = "s-0000000000000001";
const AGENT: &str = "m";
const REQUEST: &str = "bench-1";
const RUN: &str = "r-1";

fn sample() -> (Trace, RunIdentity) {
    let now = Instant::now();
    (
        Trace::new("node-1", now),
        RunIdentity {
            product_id: "fixture".to_owned(),
            session_id: SESSION.to_owned(),
            agent_id: AGENT.to_owned(),
            run_id: RUN.to_owned(),
        },
    )
}

fn at(trace: &Trace, ns: u64) -> Instant {
    trace.origin + Duration::from_nanos(ns)
}

fn wait(trace: &Trace, run: &RunIdentity, start: u64, end: u64) {
    trace.http_wait(run, "model", at(trace, start), at(trace, end));
}

fn bind(trace: &Trace, run: &RunIdentity) {
    trace.begin(SESSION, AGENT, REQUEST, at(trace, 1));
    trace.bind_opened_at(SESSION, AGENT, RUN, true, at(trace, 7));
    wait(trace, run, 10, 30);
}

#[test]
fn emission_requires_the_test_feature_and_explicit_environment_opt_in() {
    let opted_in =
        std::env::var_os("ANYWHERE_ENGINE_BENCH_TRACE").as_deref() == Some(OsStr::new("1"));
    assert_eq!(
        Trace::from_env("node-1").is_some(),
        cfg!(feature = "database-contract-tests") && opted_in,
    );
    assert!(Trace::from_env("not a node id").is_none());
}

#[test]
fn records_use_only_digest_join_keys_and_the_process_monotonic_clock() {
    let (trace, run) = sample();
    trace.begin(SESSION, AGENT, REQUEST, at(&trace, 1));
    assert!(
        trace
            .confirm_at(SESSION, AGENT, REQUEST, at(&trace, 5))
            .is_none()
    );
    trace.bind_opened_at(SESSION, AGENT, RUN, true, at(&trace, 7));
    wait(&trace, &run, 10, 30);
    wait(&trace, &run, 20, 40);
    let record = trace.finish_at(&run, at(&trace, 50), false).unwrap();
    assert!(record.waits_complete);
    assert_eq!(
        serde_json::to_value(record).unwrap(),
        serde_json::json!({
            "type": "run", "node_id": "node-1",
            "admission": "0be698f8a257d2e24ef01c679e3a64f40fbc5232a2f14bbf60180a3fbddcc877",
            "execution": "65e47ce848f6ec7319f8a050117d5ebdbf131a7efeaf8ae8bb1521967b560011",
            "admitted_ns": 1, "admission_committed_ns": 5, "run_bound_ns": 7,
            "terminal_ns": 50, "waits_complete": true,
            "external_waits": [
                {"kind": "model", "start_ns": 10, "end_ns": 30},
                {"kind": "model", "start_ns": 20, "end_ns": 40}
            ]
        })
    );
    assert!(trace.finish_at(&run, at(&trace, 51), false).is_none());
}

#[test]
fn lease_status_purpose_labels_ride_the_record_as_per_session_counts() {
    use anywhere_engine_store::store::LeaseReadPurpose;
    let (trace, run) = sample();
    bind(&trace, &run);
    // Two receipt-coverable dispatch confirmations, one independent read.
    trace.lease_read(SESSION, AGENT, LeaseReadPurpose::ReceiptCoverable);
    trace.lease_read(SESSION, AGENT, LeaseReadPurpose::ReceiptCoverable);
    trace.lease_read(SESSION, AGENT, LeaseReadPurpose::Independent);
    // An untraced agent contributes nothing and never fails the read.
    trace.lease_read("s-untraced", AGENT, LeaseReadPurpose::Independent);
    trace.confirmed(SESSION, AGENT, REQUEST);
    let record = trace.finish_at(&run, at(&trace, 50), false).unwrap();
    assert_eq!(
        serde_json::to_value(&record).unwrap()["lease_status_reads"],
        serde_json::json!({"receipt_coverable": 2, "independent": 1})
    );
    // A record without any lease read keeps its exact previous wire shape.
    let (plain, run) = sample();
    bind(&plain, &run);
    plain.confirmed(SESSION, AGENT, REQUEST);
    let record = plain.finish_at(&run, at(&plain, 50), false).unwrap();
    assert!(
        serde_json::to_value(&record)
            .unwrap()
            .get("lease_status_reads")
            .is_none()
    );
}

#[test]
fn a_patrol_can_commit_before_confirmation_but_the_receipt_time_is_preserved() {
    let (trace, run) = sample();
    bind(&trace, &run);
    assert!(trace.finish_at(&run, at(&trace, 50), false).is_none());
    let record = trace
        .confirm_at(SESSION, AGENT, REQUEST, at(&trace, 55))
        .unwrap();
    assert!(record.waits_complete);
    assert_eq!(record.terminal_ns, 50);
    assert_eq!(record.admission_committed_ns, 55);
    assert_eq!(record.run_bound_ns, 7);
    assert!(
        trace
            .confirm_at(SESSION, AGENT, REQUEST, at(&trace, 60))
            .is_none()
    );
}

#[test]
fn non_delivered_requests_and_unbound_or_unmatched_runs_have_no_record() {
    let (trace, run) = sample();
    trace.begin(SESSION, AGENT, REQUEST, at(&trace, 1));
    trace.rejected(SESSION, AGENT, REQUEST);
    trace.confirmed(SESSION, AGENT, REQUEST);
    trace.bind(SESSION, AGENT, RUN, true);
    assert!(trace.finish_at(&run, at(&trace, 50), false).is_none());
    assert!(trace.pending.lock().unwrap().main.is_empty());

    bind(&trace, &run);
    trace.confirmed(SESSION, AGENT, REQUEST);
    let other = RunIdentity {
        run_id: "other".to_owned(),
        ..run.clone()
    };
    trace.incomplete(&other);
    assert!(trace.finish_at(&other, at(&trace, 50), false).is_none());
    assert!(
        trace
            .finish_at(&run, at(&trace, 50), false)
            .unwrap()
            .waits_complete
    );
}

#[test]
fn missing_io_invalid_span_duplicate_candidates_or_retry_are_incomplete() {
    for mode in [
        "missing",
        "invalid",
        "crossing",
        "before_bind",
        "duplicate",
        "retry",
    ] {
        let (trace, run) = sample();
        trace.begin(SESSION, AGENT, REQUEST, at(&trace, 1));
        assert!(
            trace
                .confirm_at(SESSION, AGENT, REQUEST, at(&trace, 5))
                .is_none()
        );
        trace.bind_opened_at(SESSION, AGENT, RUN, true, at(&trace, 7));
        if mode != "missing" {
            wait(&trace, &run, 10, 30);
        }
        match mode {
            "invalid" => wait(&trace, &run, 20, 19),
            "crossing" => wait(&trace, &run, 20, 60),
            "before_bind" => wait(&trace, &run, 6, 20),
            "duplicate" => {
                trace.begin(SESSION, AGENT, "other", at(&trace, 2));
                trace.rejected(SESSION, AGENT, "other");
            }
            "retry" => trace.incomplete(&run),
            _ => {}
        }
        assert!(
            !trace
                .finish_at(&run, at(&trace, 50), false)
                .unwrap()
                .waits_complete,
            "{mode}"
        );
    }
}

#[test]
fn independent_concurrent_runs_keep_their_receipts_and_waits_paired() {
    let (trace, _) = sample();
    let in_flight = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let trace = &trace;
            let in_flight = &in_flight;
            scope.spawn(move || {
                let runs: Vec<_> = (0..30)
                    .map(|i| RunIdentity {
                        product_id: "fixture".to_owned(),
                        session_id: format!("s-{worker}-{i}"),
                        agent_id: AGENT.to_owned(),
                        run_id: format!("r-{worker}-{i}"),
                    })
                    .collect();
                for run in &runs {
                    trace.begin(&run.session_id, AGENT, REQUEST, at(trace, 1));
                    trace.bind_opened_at(&run.session_id, AGENT, &run.run_id, true, at(trace, 7));
                    wait(trace, run, 10, 30);
                }
                in_flight.wait();
                for run in &runs {
                    assert!(trace.finish_at(run, at(trace, 50), false).is_none());
                    let record = trace
                        .confirm_at(&run.session_id, AGENT, REQUEST, at(trace, 55))
                        .unwrap();
                    assert!(record.waits_complete);
                    assert_eq!(
                        record.admission,
                        hex(&key(&[&run.session_id, AGENT, REQUEST]))
                    );
                    assert_eq!(
                        record.execution,
                        hex(&key(&[&run.session_id, AGENT, &run.run_id]))
                    );
                    assert_eq!(record.external_waits.len(), 1);
                }
            });
        }
    });
    assert!(trace.pending.lock().unwrap().main.is_empty());
}

#[test]
fn the_pending_and_wait_budgets_are_bounded() {
    let (trace, run) = sample();
    bind(&trace, &run);
    for n in 0..MAX_PENDING {
        trace.begin(&format!("s-other-{n}"), AGENT, REQUEST, at(&trace, 2));
    }
    assert_eq!(trace.pending.lock().unwrap().main.len(), MAX_PENDING);
    trace.begin("s-overflow", AGENT, REQUEST, at(&trace, 3));
    assert!(
        !trace
            .pending
            .lock()
            .unwrap()
            .main
            .contains_key(&key(&["s-overflow", AGENT]))
    );
    for _ in 0..MAX_WAITS {
        wait(&trace, &run, 10, 30);
    }
    trace.confirmed(SESSION, AGENT, REQUEST);
    let record = trace.finish_at(&run, at(&trace, 50), false).unwrap();
    assert_eq!(record.external_waits.len(), MAX_WAITS);
    assert!(!record.waits_complete);
}

#[test]
fn workflow_keeps_both_runs_and_only_transport_waits_across_a_mailbox_park() {
    let (mut trace, parent) = sample();
    trace.workflow = true;
    let child = RunIdentity {
        agent_id: "c-test".into(),
        run_id: "r-child".into(),
        ..parent.clone()
    };
    bind(&trace, &parent);
    trace.stage_child(&parent, &child.agent_id);
    // The child's local Run may start before the parent's commit receipt is scheduled.
    trace.bind_opened_at(SESSION, &child.agent_id, &child.run_id, false, at(&trace, 31));
    trace.accept_child(&parent, &child.agent_id);
    wait(&trace, &parent, 35, 53);
    wait(&trace, &child, 40, 56);
    trace.mailbox(&parent, "block");
    trace.parked(&parent);
    trace.http_wait(&child, "device", at(&trace, 60), at(&trace, 77));
    assert!(trace.finish_at(&child, at(&trace, 90), true).is_none());

    let later = RunIdentity { run_id: "r-later".into(), ..child.clone() };
    trace.bind_opened_at(SESSION, &later.agent_id, &later.run_id, false, at(&trace, 91));
    wait(&trace, &later, 93, 95);
    assert!(trace.finish_at(&later, at(&trace, 96), true).is_none());

    trace.inbox_committed(SESSION, AGENT, &result_delivery(&child, 9), 30, at(&trace, 91));
    let version = RunVersion { journal_seq: 16, revision: 31 };
    trace.inbox_wait_ended(SESSION, AGENT, version, at(&trace, 92));
    trace.resumed(&parent, Some(("block", true)), version, at(&trace, 93));
    trace.child_result(&parent, &child.agent_id, 19);
    wait(&trace, &parent, 100, 105);
    assert!(trace.finish_at(&parent, at(&trace, 110), false).is_none());
    let record = trace.confirm_at(SESSION, AGENT, REQUEST, at(&trace, 112)).unwrap();
    assert!(record.waits_complete);
    assert_eq!(record.terminal_ns, 110);
    assert_eq!(record.children.len(), 1);
    assert_eq!(record.children[0].execution, hex(&run_keys(&child).1));
    assert_eq!(record.children[0].terminal_ns, 90);
    assert_eq!(record.external_waits.iter().map(|w| (w.kind, w.start_ns, w.end_ns)).collect::<Vec<_>>(), [
        ("model", 10, 30), ("model", 35, 53), ("model", 100, 105), ("model", 40, 56), ("device", 60, 77),
    ]);
    assert!(trace.pending.lock().unwrap().child_parents.is_empty());
}

#[test]
fn delayed_receipts_join_the_exact_return_after_parent_terminal() {
    let (mut trace, parent) = sample();
    trace.workflow = true;
    let child = RunIdentity { agent_id: "c-exact".into(), run_id: "r-child".into(), ..parent.clone() };
    bind(&trace, &parent);
    assert!(trace.confirm_at(SESSION, AGENT, REQUEST, at(&trace, 3)).is_none());
    trace.stage_child(&parent, &child.agent_id);
    trace.accept_child(&parent, &child.agent_id);
    trace.bind_opened_at(SESSION, &child.agent_id, &child.run_id, false, at(&trace, 35));
    wait(&trace, &child, 40, 50);
    let wait_version = RunVersion { journal_seq: 17, revision: 31 };

    // The durable writes advance on other tasks while their caller receipts
    // can still be pending. A same-child, wrong terminal sequence is not a join.
    std::thread::scope(|tasks| {
        let trace = &trace;
        let parent = &parent;
        let child = &child;
        let applied = tasks.spawn(move || {
            trace.inbox_committed(SESSION, AGENT, &result_delivery(child, 8), 29, at(trace, 56));
            trace.inbox_committed(SESSION, AGENT, &result_delivery(child, 9), 30, at(trace, 60));
        });
        let continued = tasks.spawn(move || {
            trace.resumed(parent, Some(("block-exact", true)), wait_version, at(trace, 65));
            trace.child_result(parent, &child.agent_id, 20);
            for (kind, start) in [(HttpWaitKind::ResponseBody, 69), (HttpWaitKind::ResponseHead, 72), (HttpWaitKind::ResponseHead, 79)] {
                trace.model_http_wait(RunHttpWait {
                    run: parent, step: 4_u64.try_into().unwrap(), attempt: 1,
                    wait: HttpWait { kind, start: at(trace, start), end: at(trace, start + 1) },
                });
            }
            assert!(trace.finish_at(parent, at(trace, 84), false).is_none());
        });
        applied.join().unwrap();
        continued.join().unwrap();
    });
    trace.mailbox(&parent, "block-exact");
    trace.parked(&parent);
    trace.inbox_wait_ended(SESSION, AGENT, wait_version, at(&trace, 85));
    let record = trace.finish_receipt_at(&child, at(&trace, 89), Some(9)).unwrap();
    assert!(record.waits_complete);
    let wire = serde_json::to_value(record).unwrap();
    assert_eq!(wire["terminal_ns"], 84);
    assert_eq!(wire["children"][0]["terminal_ns"], 89);
    assert_eq!(wire["children"][0]["handoff"], serde_json::json!({
        "delivery": {"status": "observed", "value": hex(&key(&[SESSION, "return_result", &result_delivery(&child, 9)]))},
        "intake_seq": {"status": "observed", "value": 20},
        "inbox": {"status": "observed", "value": {"at_ns": 60, "revision": 30}},
        "wait_block": {"status": "observed", "value": hex(&key(&[SESSION, AGENT, "block-exact"]))},
        "wait_ended": {"status": "observed", "value": {"at_ns": 85, "journal_seq": 17, "revision": 31}},
        "parent_claim": {"status": "observed", "value": {"at_ns": 65, "journal_seq": 17, "revision": 31}},
        "p4_response_head_pending_ns": 72,
    }));
    for raw in [SESSION, AGENT, REQUEST, RUN, "block-exact", &result_delivery(&child, 9)] {
        let wire = wire.to_string();
        assert!(!wire.contains(&format!("\"{raw}\"")), "raw fixture identity appeared: {raw}");
    }
    assert!(trace.pending.lock().unwrap().main.is_empty());
}

#[test]
fn unconfirmed_dispatch_missing_return_or_unobserved_resume_keeps_only_eligible_waits_and_wall_time() {
    for mode in ["unconfirmed", "missing_return", "unobserved_resume", "unsupported_tool"] {
        let (mut trace, parent) = sample();
        trace.workflow = true;
        let child = RunIdentity { agent_id: "c-test".into(), run_id: "r-child".into(), ..parent.clone() };
        bind(&trace, &parent);
        trace.stage_child(&parent, &child.agent_id);
        if mode != "unconfirmed" {
            trace.accept_child(&parent, &child.agent_id);
        }
        trace.bind_opened_at(SESSION, &child.agent_id, &child.run_id, false, at(&trace, 35));
        wait(&trace, &child, 40, 50);
        assert!(trace.finish_at(&child, at(&trace, 55), mode != "missing_return").is_none());
        trace.inbox_committed(SESSION, AGENT, &result_delivery(&child, 9), 30, at(&trace, 58));
        trace.child_result(&parent, &child.agent_id, 19);
        if mode == "unobserved_resume" {
            trace.mailbox(&parent, "different-block");
            trace.parked(&parent);
            trace.inbox_wait_ended(SESSION, AGENT, RunVersion { journal_seq: 16, revision: 31 }, at(&trace, 59));
            trace.resumed(&parent, Some(("not-parked-on-this-node", true)), RunVersion { journal_seq: 16, revision: 31 }, at(&trace, 60));
        }
        if mode == "unsupported_tool" {
            trace.incomplete(&parent);
        }
        assert!(trace.confirm_at(SESSION, AGENT, REQUEST, at(&trace, 5)).is_none());
        let record = trace.finish_at(&parent, at(&trace, 100), false).unwrap();
        assert_eq!((record.admitted_ns, record.terminal_ns), (1, 100), "{mode}");
        assert!(!record.waits_complete, "{mode}");
        assert_eq!(record.children.len(), usize::from(mode != "unconfirmed"));
        assert_eq!(record.external_waits.len(), 1 + usize::from(mode != "unconfirmed"));
    }
}

    // W9: the point of this wave. Two sessions join one physical commit. Both
    // leave a Sample on their own Run record with the same batch. Before this
    // change a peer's Sample was dropped because its phases were empty, so a
    // report could not tell one commit from a group at all.
    //
    // `Phase`, `measure` and `span` stay private to engine-store, so this test
    // cannot run SQL. That a leader's Sample keeps its phases is covered by
    // `bench_sql::capture`'s own test; here the leader stands in for a task the
    // queue labelled as the executor and the peer for one that only waited.
    //
    // Compiled only with the trace feature: without it `note_batch` is a no-op,
    // so there is no label for this test to observe. It is left out of that
    // build, not skipped inside it.
    #[cfg(feature = "database-contract-tests")]
    #[tokio::test]
    async fn a_peer_leaves_a_batch_sample_and_neither_member_borrows_the_others_phases() {
        use anywhere_engine_store::bench_sql::{note_batch, BatchQueue, BatchRole, BatchShape};
        const PEER: &str = "s-0000000000000002";
        let mut trace = Trace::new("node-1", Instant::now());
        trace.store_timing = true;
        for session in [SESSION, PEER] {
            trace.begin(session, AGENT, REQUEST, at(&trace, 1));
            trace.bind_opened_at(session, AGENT, RUN, true, at(&trace, 7));
        }
        let group = BatchShape { id: 41, role: BatchRole::Leader, members: 2, queue: BatchQueue::Commit };
        async fn measured(trace: &Trace, session: &'static str, label: BatchShape) {
            Trace::measure_store(Some(trace), session, AGENT, StoreCall::CommitModel, async {
                note_batch(label);
                tokio::task::yield_now().await;
            })
            .await
        }
        let (leader, peer) = tokio::join!(
            measured(&trace, SESSION, group),
            measured(&trace, PEER, BatchShape { role: BatchRole::Peer, ..group }),
        );
        assert_eq!((leader, peer), ((), ()));
        let samples = |trace: &Trace, session: &str| {
            // The terminal arrives first; the Delivered receipt completes the record.
            assert!(trace.finish_at(&RunIdentity { product_id: "fixture".into(), session_id: session.into(), agent_id: AGENT.into(), run_id: RUN.into() },
                at(trace, 50), false).is_none());
            let record = trace.confirm_at(session, AGENT, REQUEST, at(trace, 55)).unwrap();
            serde_json::to_value(record).unwrap()["sql_samples"].clone()
        };
        let leader = samples(&trace, SESSION);
        let peer = samples(&trace, PEER);
        assert_eq!(leader.as_array().unwrap().len(), 1, "{leader}");
        assert_eq!(peer.as_array().unwrap().len(), 1, "a peer must be visible: {peer}");
        let batch = |role: &str| serde_json::json!({ "id": 41, "role": role, "members": 2, "queue": "commit" });
        assert_eq!(leader[0]["batch"], batch("leader"));
        assert_eq!(peer[0]["batch"], batch("peer"));
        assert_eq!(leader[0]["call"], peer[0]["call"]);
        // Neither task ran SQL, so neither may show a phase: a label alone
        // invents nothing, and a peer never copies the leader's phases.
        assert_eq!(peer[0]["phases"], serde_json::json!([]), "{peer}");
        assert_eq!(leader[0]["phases"], serde_json::json!([]), "{leader}");
        assert_eq!(peer[0].as_object().unwrap().len(), 4, "call, elapsed_ns, phases, batch: {peer}");
        for text in [leader.to_string(), peer.to_string()] {
            assert!(!text.contains(SESSION) && !text.contains("s-0000000000000002"), "a batch sample names no session");
        }
    }

    // W9: a call no queue labelled keeps the exact wire shape it had before, so
    // an old reader of a new engine sees only what it already knows.
    #[tokio::test]
    async fn an_unlabelled_call_with_no_phase_leaves_no_sample_and_a_label_is_never_invented() {
        let mut trace = Trace::new("node-1", Instant::now());
        trace.store_timing = true;
        let (_, run) = sample();
        bind(&trace, &run);
        Trace::measure_store(Some(&trace), SESSION, AGENT, StoreCall::Admit, async {
            tokio::task::yield_now().await;
        })
        .await;
        assert!(trace.finish_at(&run, at(&trace, 50), false).is_none());
        let record = trace.confirm_at(SESSION, AGENT, REQUEST, at(&trace, 55)).unwrap();
        let wire = serde_json::to_value(record).unwrap();
        assert!(wire.get("sql_samples").is_none(), "no phase and no batch is not a sample: {wire}");
    }

    // Slow-wave diagnosis: process-local wait counters. They answer "what was a
    // slow wave waiting on?" from wave-level differences of monotonic counters,
    // so they never touch a Run record's shape. Every sample is a duration in
    // nanoseconds; `count`, `total_ns` and `max_ns` are what a reader needs.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn wait_counters_accumulate_count_total_and_max_per_name_without_touching_run_records() {
        let (mut trace, run) = sample();
        trace.store_timing = true;
        bind(&trace, &run);
        trace.wait_sample(WaitKind::RedisSlot, 5);
        trace.wait_sample(WaitKind::RedisSlot, 20);
        trace.wait_sample(WaitKind::RedisSlot, 7);
        trace.wait_sample(WaitKind::WakeQueue, 100);
        let all = trace.wait_counters();
        assert_eq!(
            (all["redis_slot"].clone(), all["wake_queue"].clone()),
            (serde_json::json!({"count": 3, "total_ns": 32, "max_ns": 20}),
             serde_json::json!({"count": 1, "total_ns": 100, "max_ns": 100}))
        );
        // The counters ride no Run record: the wire of a run is exactly what it was.
        trace.confirmed(SESSION, AGENT, REQUEST);
        let record = trace.finish_at(&run, at(&trace, 50), false).unwrap();
        let wire = serde_json::to_value(record).unwrap();
        let keys: std::collections::BTreeSet<_> = wire.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["admission", "admission_committed_ns", "admitted_ns", "execution", "external_waits",
            "node_id", "run_bound_ns", "terminal_ns", "type", "waits_complete"].into_iter().collect());
    }

    // The vocabulary is declared once, here, by the producer. `wait_sample`
    // indexes the counter array by the variant's discriminant, so the table
    // must list the variants in declaration order and every wire name is unique.
    // A reader then subtracts waves without ever inferring a name.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn every_declared_wait_counter_has_one_unique_wire_name_in_declaration_order() {
        assert_eq!(WAIT_COUNTERS[WaitKind::RedisSlot as usize].name(), "redis_slot");
        assert_eq!(WAIT_COUNTERS[WaitKind::RedisCapacity as usize].name(), "redis_capacity");
        assert_eq!(WAIT_COUNTERS[WaitKind::WakeQueue as usize].name(), "wake_queue");
        assert_eq!(WAIT_COUNTERS[WaitKind::LiveJoin as usize].name(), "live_join");
        assert_eq!(WAIT_COUNTERS.last().copied(), Some(WaitKind::HintForward), "the table has no gap");
        let names: Vec<_> = WAIT_COUNTERS.iter().map(|wait| wait.name()).collect();
        let unique: std::collections::BTreeSet<_> = names.iter().collect();
        assert_eq!(unique.len(), names.len(), "a wire name names exactly one counter: {names:?}");
        // Feeding the last kind must land in its own counter, not a neighbour's.
        let (trace, _) = sample();
        trace.wait_sample(WaitKind::HintForward, 9);
        let all = trace.wait_counters();
        assert_eq!(all["hint_forward"]["total_ns"], 9);
        assert_eq!(all["wake_queue"]["total_ns"], 0);
        assert_eq!(all["deliver_whole"]["total_ns"], 0, "a neighbour of the last kind is untouched");
    }

    // W13: the delivery pump's five counters. Each is its own counter with its
    // own wire name; a sample lands in the counter it names and nowhere else.
    // The names are the ones `scripts/benchmark-engine.mjs` declares, so the
    // producer and the reader agree on the vocabulary before any wave is read.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn delivery_pump_wait_counters_are_declared_once_and_land_in_their_own_counter() {
        let expected = [
            (WaitKind::DeliverAdmission, "deliver_admission"),
            (WaitKind::DeliverApply, "deliver_apply"),
            (WaitKind::DeliverResolve, "deliver_resolve"),
            (WaitKind::DeliverWhole, "deliver_whole"),
            (WaitKind::HintForward, "hint_forward"),
        ];
        for (kind, name) in expected {
            assert_eq!(kind.name(), name, "the wire name is declared by the producer");
            assert!(WAIT_COUNTERS.contains(&kind), "{name} is a declared counter");
        }
        assert_eq!(WAIT_COUNTERS.len(), 9, "four slow-wave counters plus five pump counters");
        let (trace, _) = sample();
        for (index, (kind, _)) in expected.iter().enumerate() {
            trace.wait_sample(*kind, 10 * (index as u64 + 1));
        }
        let all = trace.wait_counters();
        for (index, (kind, name)) in expected.iter().enumerate() {
            let nanos = 10 * (index as u64 + 1);
            assert_eq!(all[*name], serde_json::json!({"count": 1, "total_ns": nanos, "max_ns": nanos}), "{name}");
            assert_eq!(WAIT_COUNTERS[*kind as usize].name(), *name, "the discriminant indexes the declared table");
        }
        // `max` is a high-water mark: a shorter later sample never lowers it.
        trace.wait_sample(WaitKind::DeliverApply, 3);
        trace.wait_sample(WaitKind::DeliverApply, 90);
        assert_eq!(trace.wait_counters()["deliver_apply"], serde_json::json!({"count": 3, "total_ns": 113, "max_ns": 90}));
        // The four slow-wave counters were not fed: still present, still zero.
        assert_eq!(trace.wait_counters()["redis_slot"], serde_json::json!({"count": 0, "total_ns": 0, "max_ns": 0}));
    }

    // W13: the pump's two gauges ride the same high-water struct as the
    // dispatcher's three. A probe read reports each gauge's peak since the last
    // read and then starts every mark from zero, the pump's included.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn pump_gauges_report_their_peak_since_the_last_probe_read_and_reset_with_the_others() {
        let trace = Trace::for_test("node-1");
        let depth = |pump_active, pump_pending| QueueDepths {
            pending_wakes: 0, active: 0, deferred_wakes: 0, pump_active, pump_pending,
        };
        let wire = serde_json::to_value(trace.queue_depths()).unwrap();
        assert_eq!(wire.as_object().unwrap().len(), 5, "three dispatcher gauges and two pump gauges: {wire}");
        assert_eq!((wire["pump_active"].clone(), wire["pump_pending"].clone()), (serde_json::json!(0), serde_json::json!(0)));
        trace.report_depths(depth(24, 31));
        trace.report_depths(depth(3, 64));
        trace.report_depths(depth(24, 5));
        assert_eq!(trace.queue_depths(), depth(24, 64), "each pump gauge keeps its own peak");
        assert_eq!(trace.queue_depths(), depth(0, 0), "reading ends the wave for the pump gauges too");
        // A negative depth cannot be reported: the gauge is an unsigned count.
        // The type refuses it at compile time (`usize`), which this line pins.
        let _: usize = QueueDepths::default().pump_active;
    }

    // Zero samples is a real state (a wave with no waits of that kind): every
    // declared name is always present, so a reader subtracts like from like.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn wait_counters_report_every_declared_name_even_with_no_samples() {
        let (trace, _) = sample();
        let wire = serde_json::to_value(trace.wait_counters()).unwrap();
        assert_eq!(wire.as_object().unwrap().len(), WAIT_COUNTERS.len());
        for name in WAIT_COUNTERS {
            let name = name.name();
            assert_eq!(wire[name], serde_json::json!({"count": 0, "total_ns": 0, "max_ns": 0}), "{name}");
        }
    }

    // The dispatcher gauges are high-water marks, not counters: a depth that
    // rises and falls inside one wave is reported at its peak, and reading the
    // probe starts the next wave's marks from zero.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn queue_depths_report_the_high_water_mark_since_the_last_probe_read() {
        let trace = Trace::for_test("node-1");
        let depth = |pending_wakes, active, deferred_wakes| QueueDepths { pending_wakes, active, deferred_wakes, pump_active: 0, pump_pending: 0 };
        assert_eq!(trace.queue_depths(), depth(0, 0, 0), "nothing was ever reported");
        trace.report_depths(depth(0, 120, 0));
        trace.report_depths(depth(40, 118, 7));
        trace.report_depths(depth(3, 120, 2));
        assert_eq!(trace.queue_depths(), depth(40, 120, 7), "a wave reports each gauge's peak");
        // Reading is what ends a wave: the next read reports only what came after.
        assert_eq!(trace.queue_depths(), depth(0, 0, 0));
        trace.report_depths(depth(5, 1, 0));
        assert_eq!(trace.queue_depths(), depth(5, 1, 0), "a later wave never inherits an earlier peak");
    }

    // Counting waits must be concurrency safe and must not lose a sample when
    // the same counter is fed from many tasks at once.
    #[cfg(feature = "database-contract-tests")]
    #[test]
    fn wait_counters_are_fed_safely_from_many_threads() {
        let (trace, _) = sample();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let trace = &trace;
                scope.spawn(move || {
                    for n in 0..100u64 {
                        trace.wait_sample(WaitKind::LiveJoin, n);
                    }
                });
            }
        });
        let all = trace.wait_counters();
        assert_eq!(all["live_join"], serde_json::json!({"count": 800, "total_ns": 8 * 4_950, "max_ns": 99}));
    }
