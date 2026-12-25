// @proves TL-22 TL-24
// @scenario mcp-pool-http-effective-key@0070a6f17e79081c
// @scenario mcp-pool-http-scope@56f20b697a88621e
use std::{
    collections::HashSet,
    env, fs,
    io::{BufRead, BufReader},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tempfile::TempDir;

use super::super::super::{Certainty, Outcome};
use super::super::{Invocation, McpPool};
use super::transport::Endpoint;

const RUNTIME: &str = "runtime-one";
const DOMAIN: &str = "verified-product/authorization";
const SESSION_ONE: &str = "verified-product/session-one";
const SESSION_TWO: &str = "verified-product/session-two";
const TOKEN: &str = "synthetic-upstream-authority";
const ROOT: &str = if cfg!(windows) { "C:\\" } else { "/" };
const OTHER_ROOT: &str = if cfg!(windows) { "C:\\another-root" } else { "/var/empty" };

struct Upstream {
    _root: TempDir,
    child: Child,
    url: String,
}

impl Upstream {
    fn start() -> Self {
        let node = env::var_os("ANYWHERE_TEST_NODE")
            .map(PathBuf::from)
            .or_else(|| {
                env::var_os("PATH")
                    .into_iter()
                    .flat_map(|path| env::split_paths(&path).collect::<Vec<_>>())
                    .map(|entry| entry.join(if cfg!(windows) { "node.exe" } else { "node" }))
                    .find(|entry| entry.is_file())
            })
            .expect("Node is required for the synthetic HTTP MCP fixture");
        let node = std::path::absolute(node).unwrap();
        let root = tempfile::tempdir().unwrap();
        let script = root.path().join("http-fixture-server.mjs");
        fs::write(&script, include_str!("server.mjs")).unwrap();
        let mut child = Command::new(node)
            .arg(&script)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (lines, next) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(|line| line.ok()) {
                if lines.send(line).is_err() {
                    break;
                }
            }
        });
        let started = next
            .recv_timeout(Duration::from_secs(10))
            .expect("the synthetic HTTP MCP fixture did not report its port");
        let port = serde_json::from_str::<Value>(&started).unwrap()["port"]
            .as_u64()
            .unwrap() as u16;
        Self {
            _root: root,
            child,
            url: format!("http://127.0.0.1:{port}/mcp"),
        }
    }

    fn endpoint(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.url)
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Source<'a> {
    namespace: &'a str,
    owner: &'a str,
    name: &'a str,
    root: &'a str,
    url: String,
    headers: Value,
    timeout_s: f64,
    initialize_timeout_s: Option<f64>,
    stateful: bool,
}

impl<'a> Source<'a> {
    fn stateless(namespace: &'a str, url: &str) -> Self {
        Self {
            namespace,
            owner: "owner-one",
            name: "fixture-source",
            root: ROOT,
            url: url.to_owned(),
            headers: json!({"X-Fixture-Upstream": TOKEN}),
            timeout_s: 4.0,
            initialize_timeout_s: None,
            stateful: false,
        }
    }

    fn open(&self, pool: &McpPool) -> Value {
        let mut params = json!({"transport": "http", "root": self.root, "owner": self.owner,
            "name": self.name, "url": self.url, "headers": self.headers,
            "timeout_s": self.timeout_s, "stateful": self.stateful});
        if let Some(timeout) = self.initialize_timeout_s {
            params["initialize_timeout_s"] = json!(timeout);
        }
        dispatch(pool, self.namespace, "mcp.open", params)
    }
}

fn dispatch(pool: &McpPool, namespace: &str, operation: &str, params: Value) -> Value {
    let params = serde_json::value::to_raw_value(&params).unwrap();
    let call = Invocation {
        runtime_instance_id: RUNTIME,
        request_id: "outer-fixture",
        namespace,
        authorization_domain: Some(DOMAIN),
        operation,
        params: &params,
    };
    let outcome = match pool.dispatch(call, &|| Ok(()), &|| false) {
        Ok(result) => Outcome::Completed {
            result,
            result_certainty: Certainty::Known,
            page: None,
        },
        Err(fault) => fault.into(),
    };
    serde_json::to_value(outcome).unwrap()
}

fn result(receipt: &Value) -> &Value {
    assert_eq!(receipt["state"], "completed", "{receipt}");
    assert_eq!(receipt["result_certainty"], "known");
    assert!(receipt.get("error").is_none());
    &receipt["result"]
}

fn failure(receipt: &Value, state: &str, certainty: &str, code: &str) {
    assert_eq!(receipt["state"], state, "{receipt}");
    assert_eq!(receipt["result_certainty"], certainty);
    assert_eq!(receipt["error"]["code"], code);
    assert!(receipt.get("result").is_none());
}

fn instance(receipt: &Value) -> &str {
    result(receipt)["instance_id"].as_str().unwrap()
}

fn call(pool: &McpPool, namespace: &str, id: &str, label: &str) -> Value {
    dispatch(
        pool,
        namespace,
        "mcp.send",
        json!({"instance_id": id, "timeout_s": 4.0,
            "message": {"jsonrpc": "2.0", "id": label, "method": "tools/call",
                "params": {"label": label}}}),
    )
}

fn initializes(pool: &McpPool, namespace: &str, id: &str) -> u64 {
    inspect(pool, namespace, id)["initializes"]
        .as_u64()
        .unwrap()
}

fn inspect(pool: &McpPool, namespace: &str, id: &str) -> Value {
    let receipt = dispatch(
        pool,
        namespace,
        "mcp.send",
        json!({"instance_id": id, "timeout_s": 4.0,
            "message": {"jsonrpc": "2.0", "id": "inspect", "method": "fixture/inspect",
                "params": {}}}),
    );
    result(&receipt)["message"]["result"].clone()
}

fn endpoint_key(spec: Value) -> ([u8; 32], bool) {
    let raw = serde_json::value::to_raw_value(&spec).unwrap();
    let (_, endpoint) =
        Endpoint::parse(&raw).unwrap_or_else(|_| panic!("valid HTTP endpoint rejected"));
    (endpoint.key, endpoint.stateful)
}

#[test]
fn http_key_matches_normalized_parameters_and_splits_on_real_changes() {
    let base = json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
        "url": "http://example.invalid/mcp", "headers": {"X-A": "a", "X-B": "b"},
        "timeout_s": 4.0, "stateful": false});
    let (key, stateful) = endpoint_key(base.clone());
    assert!(!stateful);
    for equivalent in [
        // Header names are case-insensitive and object order carries no meaning.
        json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
            "url": "http://example.invalid/mcp", "headers": {"x-b": "b", "x-a": "a"},
            "timeout_s": 4.0, "stateful": false}),
        // URL scheme, host case, default port and fragment are normalized away.
        json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
            "url": "HTTP://Example.Invalid:80/mcp#section", "headers": {"X-A": "a", "X-B": "b"},
            "timeout_s": 4.0, "stateful": false}),
        // Source name, owner label and root directory never join the HTTP key.
        json!({"transport": "http", "root": OTHER_ROOT, "owner": "owner-two", "name": "beta",
            "url": "http://example.invalid/mcp", "headers": {"X-A": "a", "X-B": "b"},
            "timeout_s": 4.0, "stateful": false}),
    ] {
        let (equivalent, stateful) = endpoint_key(equivalent);
        assert_eq!(key, equivalent);
        assert!(!stateful);
    }
    for changed in [
        json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
            "url": "http://example.invalid/other", "headers": {"X-A": "a", "X-B": "b"},
            "timeout_s": 4.0, "stateful": false}),
        json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
            "url": "http://example.invalid/mcp", "headers": {"X-A": "different", "X-B": "b"},
            "timeout_s": 4.0, "stateful": false}),
        json!({"transport": "http", "root": ROOT, "owner": "owner-one", "name": "alpha",
            "url": "http://example.invalid/mcp", "headers": {"X-A": "a", "X-B": "b"},
            "timeout_s": 5.0, "stateful": false}),
    ] {
        let (changed, _) = endpoint_key(changed);
        assert_ne!(key, changed);
    }
    // A different stateful declaration is itself a real scope change.
    let mut declaration = base;
    declaration["stateful"] = json!(true);
    let (stateful_key, stateful) = endpoint_key(declaration);
    assert!(stateful);
    assert_ne!(key, stateful_key);
}

// @scenario mcp-pool-concurrent-lifecycle@92f704afa51e1dfa
#[test]
fn stateless_http_connections_share_across_consumers_and_survive_consumer_close() {
    let upstream = Upstream::start();
    let pool = McpPool::default();
    let first = Source::stateless(SESSION_ONE, &upstream.url).open(&pool);
    let shared = instance(&first).to_owned();
    // A different session, owner, source name and root, plus reordered headers
    // with different name case, all describe the same effective connection.
    let mut peer = Source::stateless(SESSION_TWO, &upstream.url);
    peer.owner = "owner-two";
    peer.name = "renamed-source";
    peer.root = OTHER_ROOT;
    peer.headers = json!({"x-fixture-upstream": TOKEN});
    let peer_receipt = peer.open(&pool);
    assert_eq!(instance(&peer_receipt), shared);
    assert_eq!(initializes(&pool, SESSION_TWO, &shared), 1);
    // The receipts expose no credential or key material.
    let receipts = format!("{first}{peer_receipt}");
    assert!(!receipts.contains(TOKEN));
    // A consumer ending does not close the stateless connection its peers share.
    assert_eq!(
        result(&dispatch(
            &pool,
            SESSION_TWO,
            "mcp.close_owner",
            json!({"owner": "owner-two"}),
        )),
        &json!({"ok": true})
    );
    let still = call(&pool, SESSION_ONE, &shared, "after-close");
    assert_eq!(result(&still)["message"]["result"]["label"], "after-close");
    assert_eq!(initializes(&pool, SESSION_ONE, &shared), 1);
    assert!(pool.finish());
}

// @scenario mcp-pool-stateful-config@c6216c8bc11ab34d
#[test]
fn stateful_http_connections_isolate_sessions_and_never_mix_with_stateless() {
    let upstream = Upstream::start();
    let pool = McpPool::default();
    let mut stateful = Source::stateless(SESSION_ONE, &upstream.url);
    stateful.stateful = true;
    let session_one_id = instance(&stateful.open(&pool)).to_owned();
    // The same session reuses its connection across later opens and runs.
    assert_eq!(instance(&stateful.open(&pool)), session_one_id);
    assert_eq!(initializes(&pool, SESSION_ONE, &session_one_id), 1);
    // A second session with the same effective parameters stays isolated.
    let mut other_session = Source::stateless(SESSION_TWO, &upstream.url);
    other_session.stateful = true;
    let session_two_id = instance(&other_session.open(&pool)).to_owned();
    assert_ne!(session_two_id, session_one_id);
    failure(
        &call(&pool, SESSION_TWO, &session_one_id, "foreign-session"),
        "rejected",
        "not_executed",
        "MCP_INSTANCE_NOT_FOUND",
    );
    // A different owner inside the same session is another stateful consumer.
    let mut other_owner = Source::stateless(SESSION_ONE, &upstream.url);
    other_owner.stateful = true;
    other_owner.owner = "owner-two";
    let owner_two_id = instance(&other_owner.open(&pool)).to_owned();
    assert_ne!(owner_two_id, session_one_id);
    // Stateless declarations never borrow a stateful connection.
    let stateless_id =
        instance(&Source::stateless(SESSION_ONE, &upstream.url).open(&pool)).to_owned();
    assert_ne!(stateless_id, session_one_id);
    assert_eq!(
        initializes(&pool, SESSION_ONE, &session_one_id),
        4,
        "session, owner and stateless declarations each initialize their own connection"
    );
    // Ending the second session leaves the first session's connection alive.
    assert_eq!(
        result(&dispatch(
            &pool,
            SESSION_TWO,
            "mcp.close_owner",
            json!({"owner": "owner-one"}),
        )),
        &json!({"ok": true})
    );
    failure(
        &call(&pool, SESSION_TWO, &session_two_id, "closed"),
        "rejected",
        "not_executed",
        "MCP_INSTANCE_NOT_FOUND",
    );
    let alive = call(&pool, SESSION_ONE, &session_one_id, "still-here");
    assert_eq!(result(&alive)["message"]["result"]["label"], "still-here");
    assert!(pool.finish());
}

// @scenario mcp-pool-stateful-config@c6216c8bc11ab34d
#[test]
fn changed_effective_http_parameters_open_separate_connections() {
    let upstream = Upstream::start();
    let pool = McpPool::default();
    let base_id = instance(&Source::stateless(SESSION_ONE, &upstream.url).open(&pool)).to_owned();
    let mut changed_header = Source::stateless(SESSION_ONE, &upstream.url);
    changed_header.headers = json!({"X-Fixture-Upstream": "different-effective-header"});
    let mut changed_timeout = Source::stateless(SESSION_ONE, &upstream.url);
    changed_timeout.timeout_s = 3.0;
    let mut changed_initialize_timeout = Source::stateless(SESSION_ONE, &upstream.url);
    changed_initialize_timeout.initialize_timeout_s = Some(4.0);
    let changed_url = Source::stateless(SESSION_ONE, &upstream.endpoint("?v=2"));
    let changed_initialize_id = instance(&changed_initialize_timeout.open(&pool)).to_owned();
    assert_eq!(
        instance(&changed_initialize_timeout.open(&pool)),
        changed_initialize_id
    );
    let ids = [
        base_id.clone(),
        instance(&changed_header.open(&pool)).to_owned(),
        instance(&changed_timeout.open(&pool)).to_owned(),
        changed_initialize_id,
        instance(&changed_url.open(&pool)).to_owned(),
    ];
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 5);
    assert_eq!(initializes(&pool, SESSION_ONE, &base_id), 5);
    assert!(pool.finish());
}

#[test]
fn explicit_http_initialize_budget_covers_both_requests_and_cleans_up_after_timeout() {
    let upstream = Upstream::start();
    let pool = McpPool::default();
    let mut source = Source::stateless(SESSION_ONE, &upstream.endpoint("?slow-handshake"));
    source.timeout_s = 1.2;
    let legacy = source.open(&pool);
    let legacy_id = instance(&legacy);
    assert_eq!(initializes(&pool, SESSION_ONE, legacy_id), 1);

    source.initialize_timeout_s = Some(1.2);
    failure(
        &source.open(&pool),
        "failed",
        "unknown",
        "MCP_INITIALIZE_FAILED",
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let state = inspect(&pool, SESSION_ONE, legacy_id);
        if state["closed"] == json!(["fixture-session-2"]) {
            assert_eq!(state["initializes"], 2);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed-out MCP session was not closed: {state}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    assert!(pool.finish());
}

// @scenario mcp-pool-stateful-config@c6216c8bc11ab34d
#[test]
fn http_open_rejects_parameters_that_omit_normalized_fields() {
    let upstream = Upstream::start();
    let pool = McpPool::default();
    let source = Source::stateless(SESSION_ONE, &upstream.url);
    for omitted in ["stateful", "timeout_s"] {
        let mut params = json!({"transport": "http", "root": source.root, "owner": source.owner,
            "name": source.name, "url": source.url, "headers": source.headers,
            "stateful": source.stateful, "timeout_s": source.timeout_s});
        params.as_object_mut().unwrap().remove(omitted);
        failure(
            &dispatch(&pool, SESSION_ONE, "mcp.open", params),
            "rejected",
            "not_executed",
            "INVALID_ARGUMENT",
        );
    }
    let opened = source.open(&pool);
    assert_eq!(initializes(&pool, SESSION_ONE, instance(&opened)), 1);
    assert!(pool.finish());
}
