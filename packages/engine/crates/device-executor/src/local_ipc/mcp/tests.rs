// @proves DV-24 DV-28 DV-30 DV-32 TL-23 TL-24 TL-25 TL-26
// @scenario mcp-pool-invalid-close@4cb281cbcaba20cc
use std::{
    cell::Cell,
    env, fs,
    path::{Path, PathBuf},
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

use rustix::{
    io::Errno,
    process::{Pid, test_kill_process},
};
use tempfile::TempDir;

use super::super::{Certainty, Outcome};
use super::*;

const RUNTIME: &str = "runtime-one";
const NAMESPACE: &str = "verified-product/session-one";
const PEER: &str = "verified-product/session-two";
const OWNER: &str = "same-owner-label";

struct Fixture {
    root: TempDir,
    script: PathBuf,
    node: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let node = env::var_os("ANYWHERE_TEST_NODE")
            .map(PathBuf::from)
            .or_else(|| {
                env::var_os("PATH")
                    .into_iter()
                    .flat_map(|path| env::split_paths(&path).collect::<Vec<_>>())
                    .map(|entry| entry.join("node"))
                    .find(|entry| entry.is_file())
            })
            .expect("Node is required for the synthetic STDIO MCP test");
        let node = fs::canonicalize(node).unwrap();
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("stdio-fixture.mjs");
        fs::write(&script, include_str!("test_server.mjs")).unwrap();
        Self { root, script, node }
    }

    fn open(&self, cwd: &Path, mode: &str) -> Value {
        json!({"root": self.root.path(), "cwd": cwd, "owner": OWNER, "name": "synthetic-source",
            "command": [&self.node, &self.script, mode], "env": {"FIXTURE": "synthetic"}})
    }
}

fn invoke(
    pool: &McpPool,
    namespace: &str,
    runtime: &str,
    operation: &str,
    params: Value,
    recheck: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Value {
    let params = serde_json::value::to_raw_value(&params).unwrap();
    let call = Invocation {
        runtime_instance_id: runtime,
        request_id: "outer-fixture",
        namespace,
        authorization_domain: None,
        operation,
        params: &params,
    };
    let outcome = match pool.dispatch(call, recheck, cancelled) {
        Ok(result) => Outcome::Completed {
            result,
            result_certainty: Certainty::Known,
            page: None,
        },
        Err(fault) => fault.into(),
    };
    serde_json::to_value(outcome).unwrap()
}

fn call(pool: &McpPool, operation: &str, params: Value) -> Value {
    invoke(
        pool,
        NAMESPACE,
        RUNTIME,
        operation,
        params,
        &|| Ok(()),
        &|| false,
    )
}

fn result(receipt: &Value) -> &Value {
    assert_eq!(receipt["state"], "completed", "{receipt}");
    assert_eq!(receipt["result_certainty"], "known");
    assert!(receipt.get("error").is_none());
    &receipt["result"]
}

fn failure(receipt: &Value, state: &str, certainty: &str, code: &str) {
    assert_eq!(receipt["state"], state, "{receipt}");
    assert_eq!(receipt["result_certainty"], certainty, "{receipt}");
    assert_eq!(receipt["error"]["code"], code, "{receipt}");
    assert!(receipt.get("result").is_none());
}

fn request(id: &Value, caller_id: Value, method: &str, value: &str, timeout_s: f64) -> Value {
    json!({"instance_id": id, "timeout_s": timeout_s,
        "message": {"jsonrpc": "2.0", "id": caller_id, "method": method, "params": {"value": value}}})
}

fn send(
    pool: &McpPool,
    id: &Value,
    caller_id: Value,
    method: &str,
    value: &str,
    timeout_s: f64,
) -> Value {
    let receipt = call(
        pool,
        "mcp.send",
        request(id, caller_id, method, value, timeout_s),
    );
    result(&receipt)["message"].clone()
}

fn wait_held(pool: &McpPool, id: &Value, names: &[&str]) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let inspected = send(pool, id, json!("inspect"), "inspect", "", 5.0);
        let held = inspected["result"]["held"].as_array().unwrap();
        if names
            .iter()
            .all(|name| held.iter().any(|value| value.as_str() == Some(*name)))
        {
            return inspected["result"].clone();
        }
        assert!(
            Instant::now() < deadline,
            "MCP fixture did not observe its held messages"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn reaped(pid: &Value) {
    assert_eq!(
        test_kill_process(Pid::from_raw(pid.as_i64().unwrap() as i32).unwrap()),
        Err(Errno::SRCH)
    );
}

// @scenario mcp-pool-stdio-session@d69ce05b3d0192a3
// @scenario mcp-pool-concurrent-lifecycle@22308b92be16933b
// @scenario mcp-protocol-edges@5bdcc982d6b2f2c0
#[test]
fn stdio_mcp_concurrent_opens_and_same_id_replies_follow_the_original_child() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let real = fixture.root.path().canonicalize().unwrap();
    let alias = real.join("alias");
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    let launch = fixture.open(&real, "normal");
    let alias_launch = fixture.open(&alias, "normal");
    let opens = thread::scope(|scope| {
        let first = scope.spawn(|| call(&pool, "mcp.open", launch));
        let second = scope.spawn(|| call(&pool, "mcp.open", alias_launch));
        [first.join().unwrap(), second.join().unwrap()]
    });
    let first = result(&opens[0]);
    assert_eq!(first, result(&opens[1]));
    assert_eq!(first["resolved_cwd"], json!(real));
    assert_eq!(first["capabilities"], json!({"tools": {}}));
    let id = &first["instance_id"];
    let pair = thread::scope(|scope| {
        let one = scope.spawn(|| send(&pool, id, json!(1), "hold", "first", 10.0));
        let two = scope.spawn(|| send(&pool, id, json!(1), "hold", "second", 10.0));
        wait_held(&pool, id, &["first", "second"]);
        send(&pool, id, json!("release"), "release", "", 5.0);
        [one.join().unwrap(), two.join().unwrap()]
    });
    assert_eq!(pair[0]["id"], 1);
    assert_eq!(pair[1]["id"], 1);
    assert_eq!(pair[0]["result"]["value"], "first");
    assert_eq!(pair[1]["result"]["value"], "second");
    assert_ne!(pair[0]["result"]["wire_id"], pair[1]["result"]["wire_id"]);
    assert_eq!(pair[0]["result"]["pid"], pair[1]["result"]["pid"]);
    assert_eq!(pair[0]["result"]["initialized"], true);
    let rpc_error = send(&pool, id, Value::Null, "rpc-error", "", 5.0);
    assert_eq!(
        rpc_error,
        json!({"jsonrpc":"2.0", "id":null, "error":{"code":-32000,"message":"Fixture error"}})
    );
    let receipt = call(
        &pool,
        "mcp.send",
        json!({"instance_id":id, "timeout_s":5,
        "message":{"jsonrpc":"2.0","method":"notifications/fixture"}}),
    );
    assert_eq!(result(&receipt), &json!({"message":null}));
    assert!(pool.finish());
    reaped(&pair[0]["result"]["pid"]);
}

#[test]
fn stdio_mcp_timeout_and_cancellation_retire_only_their_waiters() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let open = call(
        &pool,
        "mcp.open",
        fixture.open(fixture.root.path(), "normal"),
    );
    let id = &result(&open)["instance_id"];
    let initial = send(&pool, id, json!("before"), "echo", "", 5.0);
    let cancelled = AtomicBool::new(false);
    thread::scope(|scope| {
        let peer = scope.spawn(|| send(&pool, id, json!(1), "hold", "peer", 10.0));
        let timed = scope.spawn(|| {
            call(
                &pool,
                "mcp.send",
                request(id, json!(1), "hold", "timeout", 1.25),
            )
        });
        let aborted = scope.spawn(|| {
            invoke(
                &pool,
                NAMESPACE,
                RUNTIME,
                "mcp.send",
                request(id, json!(1), "hold", "cancelled", 10.0),
                &|| Ok(()),
                &|| cancelled.load(Ordering::Acquire),
            )
        });
        let inspected = wait_held(&pool, id, &["peer", "timeout", "cancelled"]);
        let alias_cancel = call(
            &pool,
            "mcp.send",
            json!({"instance_id":id,"timeout_s":5,
            "message":{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}}),
        );
        failure(
            &alias_cancel,
            "rejected",
            "not_executed",
            "REQUEST_CONFLICT",
        );
        cancelled.store(true, Ordering::Release);
        failure(
            &aborted.join().unwrap(),
            "failed",
            "unknown",
            "RESULT_UNKNOWN",
        );
        failure(
            &timed.join().unwrap(),
            "failed",
            "unknown",
            "RESULT_UNKNOWN",
        );
        let after = send(&pool, id, json!("inspect"), "inspect", "", 5.0);
        assert_eq!(after["result"]["held"], json!(["peer"]));
        assert_eq!(after["result"]["seen"], inspected["seen"]);
        assert_eq!(
            after["result"]["cancelled"],
            json!([inspected["seen"]["cancelled"], inspected["seen"]["timeout"]])
        );
        send(&pool, id, json!("release"), "release", "", 5.0);
        let peer = peer.join().unwrap();
        assert_eq!(peer["result"]["value"], "peer");
        assert_eq!(peer["result"]["pid"], initial["result"]["pid"]);
    });
    assert!(pool.finish());
    reaped(&initial["result"]["pid"]);
}

#[test]
fn stdio_mcp_rechecks_namespace_runtime_and_admission_before_dispatch() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let launch = fixture.open(fixture.root.path(), "normal");
    let one = call(&pool, "mcp.open", launch.clone());
    let two = invoke(
        &pool,
        PEER,
        RUNTIME,
        "mcp.open",
        launch,
        &|| Ok(()),
        &|| false,
    );
    let id = &result(&one)["instance_id"];
    let other_id = &result(&two)["instance_id"];
    assert_ne!(id, other_id);
    for (namespace, runtime) in [(PEER, RUNTIME), (NAMESPACE, "replacement-runtime")] {
        let rejected = invoke(
            &pool,
            namespace,
            runtime,
            "mcp.send",
            request(id, json!(1), "echo", "", 5.0),
            &|| Ok(()),
            &|| false,
        );
        failure(
            &rejected,
            "rejected",
            "not_executed",
            "MCP_INSTANCE_NOT_FOUND",
        );
    }
    let rechecks = Cell::new(0);
    let refused = invoke(
        &pool,
        NAMESPACE,
        RUNTIME,
        "mcp.send",
        request(id, json!(1), "hold", "not-sent", 5.0),
        &|| {
            rechecks.set(rechecks.get() + 1);
            if rechecks.get() > 1 {
                Err(Fault::rejected(
                    "AUTHORIZATION_REVOKED",
                    "Fixture fence closed",
                ))
            } else {
                Ok(())
            }
        },
        &|| false,
    );
    failure(
        &refused,
        "rejected",
        "not_executed",
        "AUTHORIZATION_REVOKED",
    );
    assert!(
        send(&pool, id, json!("inspect"), "inspect", "", 5.0)["result"]["held"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let pid = send(&pool, id, json!("pid"), "echo", "", 5.0)["result"]["pid"].clone();
    assert_eq!(
        result(&call(&pool, "mcp.close_owner", json!({"owner":OWNER}))),
        &json!({"ok":true})
    );
    reaped(&pid);
    failure(
        &call(&pool, "mcp.send", request(id, json!(1), "echo", "", 5.0)),
        "rejected",
        "not_executed",
        "MCP_INSTANCE_NOT_FOUND",
    );
    let peer = invoke(
        &pool,
        PEER,
        RUNTIME,
        "mcp.send",
        request(other_id, json!(1), "echo", "", 5.0),
        &|| Ok(()),
        &|| false,
    );
    assert_eq!(result(&peer)["message"]["id"], 1);
    assert!(pool.finish());
}

// @scenario mcp-protocol-edges@5bdcc982d6b2f2c0
#[test]
fn stdio_mcp_initialization_and_pipe_failures_leave_only_new_explicit_calls_possible() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let missing = fixture.open(&fixture.root.path().join("missing"), "normal");
    failure(
        &call(&pool, "mcp.open", missing),
        "rejected",
        "not_executed",
        "MCP_LOCATION_FAILED",
    );
    let bad = fixture.open(fixture.root.path(), "bad-initialize");
    failure(
        &call(&pool, "mcp.open", bad),
        "failed",
        "unknown",
        "RESULT_UNKNOWN",
    );
    let launch = fixture.open(fixture.root.path(), "normal");
    let one = call(&pool, "mcp.open", launch.clone());
    let id = &result(&one)["instance_id"];
    let lost = call(
        &pool,
        "mcp.send",
        request(id, json!(7), "invalid-response", "", 5.0),
    );
    failure(&lost, "failed", "unknown", "RESULT_UNKNOWN");
    failure(
        &call(&pool, "mcp.send", request(id, json!(7), "echo", "", 5.0)),
        "rejected",
        "not_executed",
        "MCP_INSTANCE_NOT_FOUND",
    );
    let next = call(&pool, "mcp.open", launch);
    assert_ne!(result(&next)["instance_id"], *id);
    assert!(pool.finish());
}

#[test]
fn stdio_mcp_open_is_bounded_when_the_child_withholds_initialize() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let params = serde_json::value::to_raw_value(
        &fixture.open(fixture.root.path(), "hold-initialize"),
    ).unwrap();
    let Ok((owner, launch)) = Launch::prepare(&params, None) else {
        panic!("the fixture must prepare a valid STDIO launch");
    };
    assert_eq!(launch.initialize_timeout, Duration::from_secs(30));
    let call = Invocation {
        runtime_instance_id: RUNTIME,
        request_id: "outer-fixture",
        namespace: NAMESPACE,
        authorization_domain: None,
        operation: "mcp.open",
        params: &params,
    };
    // The launch parser proves the default duration. Drive the same real child
    // and deadline handling with a nearer deadline.
    let budget = Duration::from_secs(1);
    let start = Instant::now();
    let fault = pool.open_stdio(&call, owner, &launch, start + budget, &|| Ok(()), &|| false)
        .err().expect("the child never answers initialize");
    let opened = serde_json::to_value(Outcome::from(fault)).unwrap();
    failure(&opened, "failed", "unknown", "RESULT_UNKNOWN");
    let elapsed = start.elapsed();
    assert!(
        elapsed >= budget,
        "initialization ended before its budget: {elapsed:?}"
    );
    assert!(
        elapsed < budget + Duration::from_secs(10),
        "initialization exceeded its budget: {elapsed:?}"
    );
    assert!(pool.finish());
}

#[test]
fn stdio_mcp_open_honors_an_explicit_initialization_budget() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let budget = Duration::from_secs(1);
    let mut launch = fixture.open(fixture.root.path(), "hold-initialize");
    launch["initialize_timeout_s"] = json!(budget.as_secs_f64());

    let start = Instant::now();
    let opened = call(&pool, "mcp.open", launch);
    failure(&opened, "failed", "unknown", "RESULT_UNKNOWN");
    let elapsed = start.elapsed();
    assert!(elapsed >= budget, "initialization ended early: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(10),
        "initialization exceeded its budget: {elapsed:?}"
    );
    assert!(pool.finish());
}

#[test]
fn stdio_mcp_open_checks_explicit_initialization_budget_before_reusing_a_launch() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let launch = fixture.open(fixture.root.path(), "normal");
    let initial = call(&pool, "mcp.open", launch.clone());
    let id = &result(&initial)["instance_id"];
    for invalid in [json!(null), json!(0), json!(-1), json!(301)] {
        let mut invalid_launch = launch.clone();
        invalid_launch["initialize_timeout_s"] = invalid;
        failure(
            &call(&pool, "mcp.open", invalid_launch),
            "rejected",
            "not_executed",
            "INVALID_ARGUMENT",
        );
    }

    let mut rebudgeted = launch;
    rebudgeted["initialize_timeout_s"] = json!(300);
    let reused = call(&pool, "mcp.open", rebudgeted);
    assert_eq!(&result(&reused)["instance_id"], id);
    assert!(pool.finish());
}

#[test]
fn cancelling_the_only_stdio_open_reaps_its_uninitialized_child() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let marker = fixture.root.path().join("pid");
    fs::write(
        &fixture.script,
        format!(
            "import {{ writeFileSync }} from 'node:fs';\n\
             writeFileSync(new URL('./pid', import.meta.url), String(process.pid));\n{}",
            include_str!("test_server.mjs")
        ),
    )
    .unwrap();
    let cancelled = AtomicBool::new(false);
    let mut launch = fixture.open(fixture.root.path(), "hold-initialize");
    launch["initialize_timeout_s"] = json!(30);

    thread::scope(|scope| {
        let open = scope.spawn(|| {
            invoke(
                &pool,
                NAMESPACE,
                RUNTIME,
                "mcp.open",
                launch,
                &|| Ok(()),
                &|| cancelled.load(Ordering::SeqCst),
            )
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let pid = loop {
            if let Ok(pid) = fs::read_to_string(&marker)
                && let Ok(pid) = pid.parse::<i32>()
            {
                break Pid::from_raw(pid).unwrap();
            }
            if Instant::now() >= deadline {
                cancelled.store(true, Ordering::SeqCst);
                panic!("MCP fixture did not record its PID");
            }
            thread::sleep(Duration::from_millis(10));
        };
        cancelled.store(true, Ordering::SeqCst);
        failure(&open.join().unwrap(), "failed", "unknown", "RESULT_UNKNOWN");

        let deadline = Instant::now() + Duration::from_secs(5);
        while test_kill_process(pid) != Err(Errno::SRCH) {
            assert!(Instant::now() < deadline, "MCP child was not reaped");
            thread::sleep(Duration::from_millis(10));
        }
    });
    assert!(pool.finish());
}

#[test]
fn stdio_mcp_open_wait_respects_shutdown_while_the_child_withholds_initialize() {
    let fixture = Fixture::new();
    let pool = McpPool::default();
    let launch = fixture.open(fixture.root.path(), "hold-initialize");
    let launch_admission = Barrier::new(2);
    thread::scope(|scope| {
        let pool = &pool;
        let launch_admission = &launch_admission;
        let open = scope.spawn(move || {
            let checks = Cell::new(0);
            invoke(
                pool,
                NAMESPACE,
                RUNTIME,
                "mcp.open",
                launch,
                &|| {
                    checks.set(checks.get() + 1);
                    if checks.get() == 2 {
                        launch_admission.wait();
                    }
                    Ok(())
                },
                &|| false,
            )
        });
        // The admission callback precedes spawn while holding the entry lock.
        // finish then takes ownership of the live child during initialization.
        launch_admission.wait();
        assert!(pool.finish());
        failure(&open.join().unwrap(), "failed", "unknown", "RESULT_UNKNOWN");
    });
}
