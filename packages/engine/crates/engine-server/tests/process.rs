// @proves RT-05 RT-06 RT-07 RT-08 SK-12 SK-13 L-11 N-11 N-12
// @scenario execution-workers-config@69e6fade8eb30d72
// @scenario sqlite-startup-fence@374ce2186176bc21
// @scenario waiter-stop-discovery@10b436fd9df4ebd5
// @scenario node-lock-identity@90b5121d1edffddf
// @scenario runtime-deployment-isomorphism@a67d8c9f83ff2cce
use std::{
    env, fs,
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use tempfile::tempdir;

const CHILD_BUDGET: Duration = Duration::from_secs(20);
const HTTP_BUDGET: Duration = Duration::from_secs(5);
const SECRET: &str = "synthetic-secret-do-not-echo";

fn command(data_dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
    for (key, _) in env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("ANYWHERE_")
        {
            command.env_remove(key);
        }
    }
    command
        .current_dir(data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

struct Process {
    child: Child,
    ready: Receiver<String>,
}

impl Process {
    fn spawn(command: &mut Command) -> Self {
        let mut child = command.spawn().expect("spawn anywhere-engine");
        let stdout = child.stdout.take().expect("captured stdout");
        let (send, ready) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut line = String::new();
            if let Ok(count) = BufReader::new(stdout).read_line(&mut line)
                && count != 0
            {
                let _ = send.send(line);
            }
        });
        Self { child, ready }
    }

    fn address(&mut self) -> SocketAddr {
        let line = match self.ready.recv_timeout(CHILD_BUDGET) {
            Ok(line) => line,
            Err(error) => {
                if let Some(status) = self.child.try_wait().expect("read child status") {
                    let mut stderr = String::new();
                    self.child
                        .stderr
                        .take()
                        .unwrap()
                        .read_to_string(&mut stderr)
                        .unwrap();
                    panic!("engine exited before announcement ({status}): {stderr}");
                }
                panic!("engine did not announce its address: {error}");
            }
        };
        assert!(line.ends_with('\n'));
        let address: SocketAddr = line
            .trim_end()
            .strip_prefix("Engine started: http://")
            .expect("SDK-compatible announcement")
            .parse()
            .expect("numeric bound address");
        assert!(address.ip().is_loopback(), "tests only use loopback");
        assert_ne!(address.port(), 0);
        address
    }

    fn expect_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + CHILD_BUDGET;
        loop {
            if let Some(status) = self.child.try_wait().expect("read child status") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "engine did not exit after shutdown"
            );
            thread::park_timeout(Duration::from_millis(10));
        }
    }

    fn stop(mut self) {
        let mut stdin = self.child.stdin.take().expect("captured stdin");
        stdin
            .write_all(b"shutdown\n")
            .expect("send parent shutdown frame");
        // Keep the write end open until exit so the test proves the frame works independently of EOF.
        assert!(self.expect_exit().success());
    }

    fn expect_startup_failure(mut self, diagnostic: &str) {
        self.expect_failed_exit(diagnostic);
        assert!(
            self.ready.recv_timeout(CHILD_BUDGET).is_err(),
            "no startup announcement expected"
        );
    }

    fn expect_failed_exit(&mut self, diagnostic: &str) {
        assert_eq!(self.expect_exit().code(), Some(2));
        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(
            stderr.contains(diagnostic),
            "unexpected diagnostic: {stderr}"
        );
        assert!(!stderr.contains(SECRET));
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Reply {
    status: u16,
    body: Value,
}

fn connect(address: SocketAddr, budget: Duration) -> TcpStream {
    let socket = TcpStream::connect_timeout(&address, budget).unwrap();
    socket.set_read_timeout(Some(budget)).unwrap();
    socket.set_write_timeout(Some(budget)).unwrap();
    socket
}

fn request(address: SocketAddr, method: &str, path: &str) -> Reply {
    request_with_budget(address, method, path, HTTP_BUDGET)
}

fn request_with_budget(address: SocketAddr, method: &str, path: &str, budget: Duration) -> Reply {
    let mut socket = connect(address, budget);
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    read_reply(&mut socket)
}

fn read_reply(socket: &mut impl Read) -> Reply {
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    parse_reply(&response)
}

fn parse_reply(response: &str) -> Reply {
    assert!(!response.contains(SECRET));
    let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response");
    assert!(headers.contains("content-type: application/json"));
    assert!(headers.contains("cache-control: no-store"));
    Reply {
        status: headers
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap(),
        body: serde_json::from_str(body).unwrap(),
    }
}

fn wait_for_ready(address: SocketAddr) {
    let deadline = Instant::now() + CHILD_BUDGET;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "engine never became ready");
        let reply = request_with_budget(address, "GET", "/readyz", remaining.min(HTTP_BUDGET));
        if reply.status == 200 {
            assert_eq!(reply.body["ok"], true);
            assert_eq!(
                reply.body["checks"],
                json!({
                    "store": true, "realtime": true, "patrol": true, "configuration": true,
                    "accepting": true, "mode_guard": true, "recovery": true,
                })
            );
            let diagnostics = &reply.body["diagnostics"];
            assert_eq!(diagnostics["missing"], json!([]));
            assert!(diagnostics["tokio_worker_threads"].as_u64().unwrap() >= 1);
            assert!(diagnostics["patrol_rounds"].as_u64().unwrap() > 0);
            assert!((0.0..=30.0).contains(&diagnostics["patrol_age_s"].as_f64().unwrap()));
            return;
        }
        assert_eq!(reply.status, 503);
        assert_eq!(reply.body["ok"], false);
        assert!(
            Instant::now() < deadline,
            "engine never became ready: {}",
            reply.body
        );
        thread::park_timeout(Duration::from_millis(50));
    }
}

fn no_file_command(data_dir: &Path) -> Command {
    let mut command = command(data_dir);
    command.env("ANYWHERE_DEPLOYMENT", "single").args([
        "--config",
        "",
        "--host",
        "127.0.0.1",
        "--port",
        "0",
        "--parent-control",
    ]);
    command
}

fn wait_for_listener_closed(address: SocketAddr) {
    let deadline = Instant::now() + HTTP_BUDGET;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "draining listener kept accepting connections"
        );
        match TcpStream::connect_timeout(&address, remaining) {
            Err(error) if error.kind() == ErrorKind::ConnectionRefused => return,
            // Closing a Darwin listener resets completed handshakes in its accept queue.
            // A fresh connection refusal confirms the listener is gone.
            Err(error) if error.kind() == ErrorKind::ConnectionReset => {}
            Ok(_) => {}
            Err(error) => panic!("unexpected listener error: {error}"),
        }
        thread::park_timeout(Duration::from_millis(50));
    }
}

fn open_healthy_keep_alive(address: SocketAddr) -> BufReader<TcpStream> {
    let mut socket = BufReader::new(connect(address, HTTP_BUDGET));
    let reply = keep_alive_health(address, &mut socket).unwrap().expect("health response");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["ok"], true);
    socket
}

fn keep_alive_health(address: SocketAddr, socket: &mut BufReader<TcpStream>) -> std::io::Result<Option<Reply>> {
    write!(
        socket.get_mut(),
        "GET /healthz HTTP/1.1\r\nHost: {address}\r\nConnection: keep-alive\r\n\r\n"
    )?;
    // Read exactly one HTTP response, leaving this accepted socket open for the drain test.
    let mut response = String::new();
    while !response.ends_with("\r\n\r\n") {
        if socket.read_line(&mut response)? == 0 {
            assert!(response.is_empty(), "incomplete health response");
            return Ok(None);
        }
    }
    let length = response
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<u64>().unwrap())
        })
        .expect("health response has a content length");
    let actual = socket.take(length).read_to_string(&mut response)?;
    assert_eq!(actual as u64, length);
    Ok(Some(parse_reply(&response)))
}

fn assert_health_unavailable(address: SocketAddr, mut socket: BufReader<TcpStream>) {
    let mut status = String::new();
    let result = write!(
        socket.get_mut(),
        "GET /healthz HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )
    .and_then(|()| socket.read_line(&mut status));
    match result {
        Ok(0) => {}
        Ok(_) => {
            let response = read_reply(&mut status.as_bytes().chain(socket));
            assert_eq!(response.status, 503);
            assert_eq!(response.body["ok"], false);
        }
        Err(error)
            if status.is_empty()
                && matches!(
                    error.kind(),
                    ErrorKind::BrokenPipe
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::ConnectionReset
                        | ErrorKind::NotConnected
                ) => {}
        Err(error) => panic!("unexpected error on the draining HTTP connection: {error}"),
    }
}

fn assert_profile_locks(directory: &Path, held: bool) {
    let mut node_locks = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| {
            let name = entry.file_name();
            name.to_str()
                .is_some_and(|name| name.starts_with("node-") && name.ends_with(".lock"))
        });
    let node_lock = node_locks.next().expect("node lock was created").path();
    assert!(
        node_locks.next().is_none(),
        "expected one node in the isolated profile"
    );
    for path in [directory.join("deployment-mode.lock"), node_lock] {
        assert_eq!(
            lock_is_held(&path),
            held,
            "unexpected state of {}",
            path.display()
        );
    }
}

fn lock_is_held(path: &Path) -> bool {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    match options.open(path).unwrap().try_lock() {
        Ok(()) => false,
        Err(fs::TryLockError::WouldBlock) => true,
        Err(error) => panic!("unexpected lock error: {error}"),
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(1); // FILE_SHARE_READ, identical to the engine's sharing restriction.
        match options.open(path) {
            Ok(_) => false,
            Err(error) if error.raw_os_error() == Some(32) => true, // ERROR_SHARING_VIOLATION
            Err(error) => panic!("unexpected lock open error: {error}"),
        }
    }
}

fn seed_old_leases(database: &Connection, old_holder: &str) {
    // The fixture spans three pages and stays unexpired throughout the test.
    database
        .execute(
            "WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id + 1 FROM ids WHERE id < 205)
         INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
         SELECT 'fixture', printf('old-%03d', id), 'm', printf('token-%03d', id),
                ?1, unixepoch('subsec') + 3600 FROM ids",
            [old_holder],
        )
        .unwrap();
}

fn assert_store_initialized(path: &Path) {
    let store = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let tables: i32 = store.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name IN ('journal', 'inbox', 'lease')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(tables, 3);
    let count: i32 = store
        .query_row("SELECT count(*) FROM journal", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0, "probes do not write execution facts");
}

// @scenario cluster-readiness@20f5103e90fac2c5
#[test]
fn sdk_no_file_startup_announces_a_real_port_and_patrol_makes_it_ready() {
    let cwd = tempdir().unwrap();
    let mut process = Process::spawn(&mut no_file_command(cwd.path()));
    let address = process.address();
    wait_for_ready(address);
    let health = request(address, "GET", "/healthz");
    assert_eq!(health.status, 200);
    assert_eq!(
        health.body,
        json!({"ok": true, "store": "ok", "components": {"store": "sqlite"}})
    );
    assert_eq!(request(address, "POST", "/healthz").status, 404);
    assert_eq!(
        request(address, "GET", &format!("/healthz?value={SECRET}")).status,
        400
    );
    assert_eq!(request(address, "POST", "/v1/products").status, 404);
    assert_eq!(request(address, "GET", "/v1/product-identity").status, 401);
    assert_store_initialized(&cwd.path().join("engine.db"));
    process.stop();
}

// @scenario sqlite-startup-schema-version@1936df66d22b7929
#[test]
fn incompatible_sqlite_version_reports_both_versions_without_writing_the_database() {
    let cwd = tempdir().unwrap();
    let name = format!("{SECRET}.db");
    let path = cwd.path().join(&name);
    let mut running = Process::spawn(no_file_command(cwd.path()).env("ANYWHERE_DB", &name));
    wait_for_ready(running.address());
    running.stop();

    let connection = Connection::open(&path).unwrap();
    let expected: i32 = connection.query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
    let found = expected - 1;
    connection.pragma_update(None, "user_version", found).unwrap();
    drop(connection);
    let bytes = fs::read(&path).unwrap();
    let diagnostic = format!(
        "Engine failed: cannot initialize SQLite store: SQLite schema version mismatch (found {found}, expected {expected}). Use a compatible engine or back up and upgrade the database."
    );
    Process::spawn(no_file_command(cwd.path()).env("ANYWHERE_DB", &name))
        .expect_startup_failure(&diagnostic);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

// @proves N-11 N-12
// @scenario http-shutdown-ownership@32080d2cf8c51b39
#[test]
fn shutdown_removes_the_ephemeral_sqlite_directory_after_releasing_both_locks() {
    let cwd = tempdir().unwrap();
    let mut process = Process::spawn(no_file_command(cwd.path()).env("ANYWHERE_DB", ":memory:"));
    wait_for_ready(process.address());
    let directory = {
        let mut database_dirs = fs::read_dir(cwd.path())
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| {
                entry.file_name().to_str()
                    .is_some_and(|name| name.starts_with(".engine-ephemeral-"))
            });
        let directory = database_dirs.next().expect("Engine owns a temporary SQLite directory").path();
        assert!(database_dirs.next().is_none());
        directory
    };
    assert!(directory.join("engine.db").is_file());
    assert_profile_locks(&directory, true);
    process.stop();
    assert!(!directory.exists(), "Engine must remove the directory after it releases the locks");
}

#[test]
fn sdk_json_uses_working_directory_and_cli_overrides_its_listener() {
    use rand::rngs::OsRng;
    use rsa::{
        RsaPrivateKey,
        pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
    };

    let cwd = tempdir().unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let private_pem = transport.to_pkcs8_pem(LineEnding::LF).unwrap();
    let expected_public_pem = transport
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    fs::create_dir(cwd.path().join("configuration")).unwrap();
    let config = json!({
        "server": {
            "deployment_mode": "single", "host": "127.0.0.2",
            "port": occupied.local_addr().unwrap().port(), "transport_key": private_pem.as_str(),
            "local_devices": "allow", "master_keys": {
                "active": "current", "keys": [{"kid": "current", "key": "${RUST_ENGINE_TEST_MASTER_KEY}"}],
            },
        },
        "auth": {"allow_product_registration": true},
        "components": {
            "store": {"type": "sqlite", "config": {"path": "sqlite/isolated.db"}},
            "message_bus": {"type": "in_process", "config": {}},
        },
    });
    fs::write(
        cwd.path().join("configuration/engine-config.json"),
        serde_json::to_vec_pretty(&config).unwrap(),
    )
    .unwrap();
    let mut process = Process::spawn(
        command(cwd.path())
            .args([
                "--config",
                "configuration/engine-config.json",
                "--host=localhost",
                "--port=0",
                "--parent-control",
            ])
            .env("ANYWHERE_DEPLOYMENT", "cluster")
            .env("ANYWHERE_DB", "unused.db")
            .env("ANYWHERE_PORT", SECRET)
            .env(
                "RUST_ENGINE_TEST_MASTER_KEY",
                format!("{}=", "A".repeat(43)),
            ),
    );
    let address = process.address();
    assert_eq!(address.ip().to_string(), "127.0.0.1");
    assert_ne!(address.port(), occupied.local_addr().unwrap().port());
    wait_for_ready(address);
    assert_eq!(request(address, "GET", "/healthz").status, 200);
    let discovery = request(address, "GET", "/v1/transport-key");
    assert_eq!(discovery.status, 200);
    assert_eq!(discovery.body["public_key_pem"], expected_public_pem);
    assert!(!discovery.body.to_string().contains("PRIVATE KEY"));
    assert_store_initialized(&cwd.path().join("sqlite/isolated.db"));
    assert!(!cwd.path().join("configuration/sqlite").exists());
    assert!(!cwd.path().join("unused.db").exists());
    process.stop();
}

#[test]
fn yaml_deployment_expands_only_referenced_environment_values_and_parent_eof_drains() {
    let cwd = tempdir().unwrap();
    fs::write(cwd.path().join("deployment.yaml"), "\
server:\n  deployment_mode: single\n  host: 127.0.0.1\n  port: 0\n\
components:\n  store:\n    type: sqlite\n    config:\n      path: '${RUST_ENGINE_TEST_SQLITE_PATH}'\n  message_bus:\n    type: in_process\n").unwrap();
    let mut process = Process::spawn(
        command(cwd.path())
            .args(["--config", "deployment.yaml", "--parent-control"])
            .env("RUST_ENGINE_TEST_SQLITE_PATH", "yaml/cwd-relative.db"),
    );
    let address = process.address();
    wait_for_ready(address);
    assert_eq!(request(address, "GET", "/healthz").status, 200);
    assert_store_initialized(&cwd.path().join("yaml/cwd-relative.db"));
    drop(process.child.stdin.take());
    assert!(process.expect_exit().success());
}

// @scenario cluster-readiness@20f5103e90fac2c5
#[test]
fn real_sqlite_lock_fails_both_probes_and_recovery_is_visible() {
    let cwd = tempdir().unwrap();
    let mut process = Process::spawn(&mut no_file_command(cwd.path()));
    let address = process.address();
    wait_for_ready(address);
    let store = Connection::open_with_flags(
        cwd.path().join("engine.db"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .unwrap();
    store.execute_batch("BEGIN EXCLUSIVE").unwrap();
    thread::scope(|scope| {
        let joins = (0..8)
            .map(|index| {
                scope.spawn(move || {
                    let path = if index % 2 == 0 {
                        "/healthz"
                    } else {
                        "/readyz"
                    };
                    let start = Instant::now();
                    let response = request(address, "GET", path);
                    assert_eq!(response.status, 503);
                    assert_eq!(response.body["ok"], false);
                    assert!(
                        start.elapsed() < Duration::from_secs(2),
                        "locked probe waited past budget"
                    );
                    if path == "/healthz" {
                        assert_eq!(response.body["store"], "unreachable");
                    } else {
                        assert_eq!(response.body["checks"]["store"], false);
                        assert_eq!(response.body["checks"]["accepting"], true);
                    }
                })
            })
            .collect::<Vec<_>>();
        for join in joins {
            join.join().unwrap();
        }
    });
    store.execute_batch("ROLLBACK").unwrap();
    wait_for_ready(address);
    assert_eq!(request(address, "GET", "/healthz").status, 200);
    process.stop();
}

// @scenario http-shutdown-ownership@32080d2cf8c51b39
#[test]
fn conflicting_local_instance_exits_and_shutdown_releases_the_guard() {
    let cwd = tempdir().unwrap();
    let mut first = Process::spawn(&mut no_file_command(cwd.path()));
    first.address();
    assert_profile_locks(cwd.path(), true);
    Process::spawn(&mut no_file_command(cwd.path()))
        .expect_startup_failure("deployment guard is already held");
    first.stop();
    assert_profile_locks(cwd.path(), false);
    let mut next = Process::spawn(&mut no_file_command(cwd.path()));
    next.address();
    next.stop();
}

// @scenario execution-workers-config-reload@62e7e05998456e69
#[test]
fn reloading_an_unchanged_config_takes_a_new_node_id_and_a_second_single_is_refused() {
    let cwd = tempdir().unwrap();
    // One byte-identical file backs every start: the node identity cannot come from the config.
    let config_path = cwd.path().join("deployment.json");
    let config = json!({
        "server": {
            "deployment_mode": "single", "host": "127.0.0.1", "port": 0,
            "max_active_runs": 1, "secret_preparation_slots": 1,
        },
        "components": {"store": {"type": "sqlite", "config": {"path": "engine.db"}}, "message_bus": {"type": "in_process"}},
    });
    fs::write(&config_path, config.to_string()).unwrap();
    let before = fs::read(&config_path).unwrap();
    let start = || {
        let mut command = command(cwd.path());
        command.args(["--config", "deployment.json", "--parent-control"]);
        command
    };
    let node_locks = || {
        let mut locks = fs::read_dir(cwd.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
            .filter(|name| name.starts_with("node-") && name.ends_with(".lock"))
            .collect::<Vec<_>>();
        locks.sort();
        locks
    };

    let mut first = Process::spawn(&mut start());
    let first_address = first.address();
    wait_for_ready(first_address);
    let first_locks = node_locks();
    assert_eq!(first_locks.len(), 1, "exactly one node lock per live node");
    assert_profile_locks(cwd.path(), true);

    // The first node still owns the deployment guard: a same-config second single is refused.
    Process::spawn(&mut start()).expect_startup_failure("local deployment guard is already held");
    assert_eq!(
        node_locks(),
        first_locks,
        "the refused instance must not leave a node lock behind"
    );
    assert_profile_locks(cwd.path(), true);
    assert!(
        first.child.try_wait().unwrap().is_none(),
        "the refused start must not disturb the running node"
    );
    assert_eq!(request(first_address, "GET", "/healthz").status, 200);

    first.stop();
    assert_profile_locks(cwd.path(), false);
    assert_eq!(fs::read(&config_path).unwrap(), before, "the config on disk is unchanged");

    let mut second = Process::spawn(&mut start());
    wait_for_ready(second.address());
    let second_locks = node_locks();
    assert_eq!(second_locks.len(), 2, "the previous node's lock file outlives its process");
    let old_lock = &first_locks[0];
    assert!(second_locks.contains(old_lock), "the old node lock file is untouched");
    let new_lock = second_locks.iter().find(|lock| *lock != old_lock)
        .expect("an unchanged config must not reuse the previous node identity");
    assert!(
        lock_is_held(&cwd.path().join(new_lock)),
        "the restarted node holds its own new lock"
    );
    assert!(
        !lock_is_held(&cwd.path().join(old_lock)),
        "the previous node released its lock on exit"
    );
    second.stop();
    for path in ["deployment-mode.lock", second_locks[0].as_str(), second_locks[1].as_str()] {
        assert!(
            !lock_is_held(&cwd.path().join(path)),
            "{} must be released after exit",
            path
        );
    }
}

#[test]
fn hardlinked_sqlite_file_is_rejected_before_the_alias_directory_gets_a_guard() {
    use anywhere_engine_store::providers::sqlite::SqliteStore;

    let cwd = tempdir().unwrap();
    let original = cwd.path().join("original.db");
    drop(SqliteStore::open(&original).unwrap());
    fs::create_dir(cwd.path().join("alias")).unwrap();
    fs::hard_link(&original, cwd.path().join("alias/engine.db")).unwrap();
    Process::spawn(no_file_command(cwd.path()).env("ANYWHERE_DB", "alias/engine.db"))
        .expect_startup_failure("SQLite file must have exactly one filesystem link");
    assert!(!cwd.path().join("alias/deployment-mode.lock").exists());
    assert_store_initialized(&original);
}

#[test]
// @scenario execution-workers-startup-barrier@8a5751dd76b34f5f
fn restart_after_crash_revokes_all_old_pages_before_readiness() {
    let cwd = tempdir().unwrap();
    let mut first = Process::spawn(&mut no_file_command(cwd.path()));
    wait_for_ready(first.address());
    let node_ids = || {
        fs::read_dir(cwd.path())
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name();
                name.to_str()?
                    .strip_prefix("node-")?
                    .strip_suffix(".lock")
                    .map(str::to_owned)
            })
            .collect::<Vec<_>>()
    };
    let before = node_ids();
    assert_eq!(before.len(), 1);
    let old_holder = &before[0];
    let fixture = Connection::open_with_flags(
        cwd.path().join("engine.db"),
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .unwrap();
    seed_old_leases(&fixture, old_holder);
    first
        .child
        .kill()
        .expect("crash only the isolated engine child");
    assert!(!first.expect_exit().success());

    // Hold a test-only reserved write lock. Reads and HTTP startup may proceed,
    // but the recovery transaction cannot commit before the test releases it.
    fixture.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut next = Process::spawn(&mut no_file_command(cwd.path()));
    let address = next.address();
    let before_release = request(address, "GET", "/readyz");
    assert_eq!(before_release.status, 503);
    assert_eq!(before_release.body["checks"]["accepting"], true);
    assert_eq!(before_release.body["checks"]["store"], true);
    assert_eq!(before_release.body["checks"]["recovery"], false);
    assert_eq!(before_release.body["checks"]["patrol"], false);
    assert_eq!(before_release.body["diagnostics"]["patrol_rounds"], 0);
    fixture.execute_batch("ROLLBACK").unwrap();
    wait_for_ready(address);

    let after = node_ids()
        .into_iter()
        .filter(|id| id != old_holder)
        .collect::<Vec<_>>();
    assert_eq!(after.len(), 1);
    let replaced: i64 = fixture
        .query_row(
            "SELECT count(*) FROM lease WHERE holder = ?1 AND token NOT LIKE 'token-%'
          AND expires_at <= unixepoch('subsec')",
            [&after[0]],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(replaced, 205);
    next.stop();
}

// @scenario cluster-readiness@20f5103e90fac2c5
#[test]
fn recovery_error_drains_and_releases_the_deployment_guard() {
    use anywhere_engine_store::providers::sqlite::SqliteStore;

    let cwd = tempdir().unwrap();
    let path = cwd.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let fixture = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    seed_old_leases(&fixture, "old-holder");
    fixture
        .execute_batch(&format!(
            "CREATE TRIGGER fail_recovery BEFORE UPDATE OF token ON lease
         WHEN OLD.holder = 'old-holder' BEGIN SELECT RAISE(ABORT, '{SECRET}'); END;
         BEGIN IMMEDIATE;"
        ))
        .unwrap();

    let mut process = Process::spawn(&mut no_file_command(cwd.path()));
    let address = process.address();
    let keep_alive = open_healthy_keep_alive(address);
    let pending = request(address, "GET", "/readyz");
    assert_eq!(pending.status, 503);
    assert_eq!(pending.body["checks"]["recovery"], false);
    fixture.execute_batch("ROLLBACK").unwrap();

    process.expect_failed_exit("cannot revoke old SQLite leases");
    wait_for_listener_closed(address);
    assert_health_unavailable(address, keep_alive);
    assert_profile_locks(cwd.path(), false);
    let old_leases: i64 = fixture.query_row(
        "SELECT count(*) FROM lease WHERE holder = 'old-holder' AND expires_at > unixepoch('subsec')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(
        old_leases, 205,
        "the failed transaction leaves the old lease page intact"
    );

    fixture.execute_batch("DROP TRIGGER fail_recovery").unwrap();
    let mut recovered = Process::spawn(&mut no_file_command(cwd.path()));
    wait_for_ready(recovered.address());
    recovered.stop();
}

// @scenario cluster-readiness@20f5103e90fac2c5
#[test]
fn drain_during_recovery_stops_before_the_next_page() {
    use anywhere_engine_store::providers::sqlite::SqliteStore;

    let cwd = tempdir().unwrap();
    let path = cwd.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let fixture = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    seed_old_leases(&fixture, "old-holder");
    fixture.execute_batch("BEGIN IMMEDIATE").unwrap();

    let mut process = Process::spawn(&mut no_file_command(cwd.path()));
    let address = process.address();
    let mut keep_alive = open_healthy_keep_alive(address);
    let pending = request(address, "GET", "/readyz");
    assert_eq!(pending.status, 503);
    assert_eq!(pending.body["checks"]["accepting"], true);
    assert_eq!(pending.body["checks"]["recovery"], false);
    assert_eq!(pending.body["diagnostics"]["patrol_rounds"], 0);
    let mut stdin = process.child.stdin.take().unwrap();
    stdin.write_all(b"shutdown\n").unwrap();
    // Observe drain on the connected socket while SQLite is blocked. A new
    // connection to a closed Windows listener can outlast SQLite's busy budget.
    let deadline = Instant::now() + HTTP_BUDGET;
    loop {
        match keep_alive_health(address, &mut keep_alive) {
            Ok(Some(reply)) if reply.status == 200 => {
                assert!(Instant::now() < deadline, "Engine did not enter drain");
                thread::park_timeout(Duration::from_millis(5));
            }
            Ok(Some(reply)) => {
                assert_eq!(reply.status, 503);
                assert_eq!(reply.body["ok"], false);
                break;
            }
            Ok(None) => break,
            Err(error) if matches!(error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionReset | ErrorKind::NotConnected) => break,
            Err(error) => panic!("unexpected error on the draining HTTP connection: {error}"),
        }
    }

    // A first page already in SQLite can commit atomically. No later page may start.
    fixture.execute_batch("ROLLBACK").unwrap();
    wait_for_listener_closed(address);
    let status = process.expect_exit();
    if !status.success() {
        let mut stderr = String::new();
        process.child.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
        panic!("engine failed to drain recovery ({status}): {stderr}");
    }
    assert_profile_locks(cwd.path(), false);
    let (untouched, tail): (i64, i64) = fixture
        .query_row(
            "SELECT count(*), count(CASE WHEN session_id >= 'old-101' THEN 1 END)
         FROM lease WHERE holder = 'old-holder' AND expires_at > unixepoch('subsec')
           AND token = 'token-' || substr(session_id, 5)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(tail, 105, "recovery touched a later page during drain");
    assert!(
        matches!(untouched, 105 | 205),
        "unexpected partial lease page"
    );
}

#[test]
// @scenario deployment-mode-guard@98d1fce92de6bbc4
fn invalid_config_fails_without_showing_input_or_opening_database() {
    let cwd = tempdir().unwrap();
    fs::write(
        cwd.path().join("invalid.yaml"),
        format!("server: [ {SECRET}\n"),
    )
    .unwrap();
    Process::spawn(command(cwd.path()).args(["--config", "invalid.yaml", "--port", "0"]))
        .expect_startup_failure("invalid deployment config syntax");
    fs::write(
        cwd.path().join("typo.json"),
        format!(r#"{{"server":{{"{SECRET}": 0}}}}"#),
    )
    .unwrap();
    Process::spawn(command(cwd.path()).args(["--config", "typo.json", "--port", "0"]))
        .expect_startup_failure("server: unknown setting");
    let mut single = json!({
        "server": {"deployment_mode": "single", "master_keys": {"active": "current", "keys": [{"kid": "current"}]}},
        "components": {"store": {"type": "sqlite"}, "message_bus": {"type": "in_process"}},
    });
    let path = cwd.path().join("single.json");
    fs::write(&path, serde_json::to_vec(&single).unwrap()).unwrap();
    Process::spawn(command(cwd.path()).args(["--config", "single.json", "--port", "0"]))
        .expect_startup_failure("server.master_keys.keys[].key");
    single["server"]
        .as_object_mut()
        .unwrap()
        .remove("master_keys");
    single["server"]["transport_key"] = json!(SECRET);
    fs::write(path, serde_json::to_vec(&single).unwrap()).unwrap();
    Process::spawn(command(cwd.path()).args(["--config", "single.json", "--port", "0"]))
        .expect_startup_failure("server.transport_key");
    let cluster = json!({
        "server": {"deployment_mode": "cluster"},
        "components": {
            "store": {"type": "postgres", "config": {"dsn": format!("postgres://fixture:{SECRET}@127.0.0.1:1/fixture")}},
            "message_bus": {"type": "redis", "config": {"host": "127.0.0.1", "port": 1, "password": SECRET}},
        },
    });
    fs::write(
        cwd.path().join("cluster.json"),
        serde_json::to_vec(&cluster).unwrap(),
    )
    .unwrap();
    Process::spawn(command(cwd.path()).args(["--config", "cluster.json", "--port", "0"]))
        .expect_startup_failure("auth.allow_product_registration: cluster requires explicit false");
    assert!(!cwd.path().join("engine.db").exists());
    assert!(!cwd.path().join("deployment-mode.lock").exists());
}

#[test]
// @scenario execution-workers-idempotent-config@18e79fe5ae9e288c
// @scenario execution-workers-parallelism@0039cb06e796c532
fn retired_execution_worker_setting_fails_before_creating_local_storage() {
    let cwd = tempdir().unwrap();
    let config = json!({
        "server": {"deployment_mode": "single", "execution_workers": 1},
        "components": {"store": {"type": "sqlite"}, "message_bus": {"type": "in_process"}},
    });
    fs::write(cwd.path().join("legacy.json"), config.to_string()).unwrap();
    Process::spawn(command(cwd.path()).args([
        "--config",
        "legacy.json",
        "--host",
        "127.0.0.1",
        "--port",
        "0",
    ]))
    .expect_startup_failure("server.execution_workers is retired");
    assert_eq!(fs::read_dir(cwd.path()).unwrap().count(), 1);
}

#[test]
fn occupied_port_fails_before_announcement_and_database_creation() {
    let cwd = tempdir().unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = occupied.local_addr().unwrap().port().to_string();
    Process::spawn(command(cwd.path()).args(["--config", "", "--port", &port]))
        .expect_startup_failure("cannot bind HTTP listener");
    assert!(!cwd.path().join("engine.db").exists());
}

#[test]
fn opt_in_file_logging_mirrors_stdout_and_startup_errors_to_separate_node_files() {
    let cwd = tempdir().unwrap();
    let log_dir = cwd.path().join("logs");
    let mut process = Process::spawn(no_file_command(cwd.path()).env("ANYWHERE_LOG_DIR", &log_dir));
    let address = process.address();
    process.stop();

    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = occupied.local_addr().unwrap().port().to_string();
    Process::spawn(
        command(cwd.path())
            .args(["--config", "", "--port", &port])
            .env("ANYWHERE_LOG_DIR", &log_dir),
    )
    .expect_startup_failure("cannot bind HTTP listener");
    let files = fs::read_dir(&log_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 2);
    let mut lines = files
        .iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with("engine-n-") && name.ends_with(".log"));
            fs::read_to_string(path).unwrap().trim_end().to_owned()
        })
        .collect::<Vec<_>>();
    lines.sort();
    assert_eq!(
        lines,
        [
            "Engine failed: cannot bind HTTP listener".to_owned(),
            format!("Engine started: http://{address}"),
        ]
    );
}

#[test]
fn drain_refuses_new_connections_while_finishing_an_admitted_http_request() {
    let cwd = tempdir().unwrap();
    let mut process = Process::spawn(
        no_file_command(cwd.path()).env("ANYWHERE_ALLOW_PRODUCT_REGISTRATION", "true"),
    );
    let address = process.address();
    wait_for_ready(address);

    // An interim 100 confirms the live product handler is waiting for its body.
    let mut inflight = BufReader::new(connect(address, HTTP_BUDGET));
    write!(
        inflight.get_mut(),
        "POST /v1/products HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: 1\r\nExpect: 100-continue\r\n\r\n"
    )
    .unwrap();
    let mut interim = String::new();
    inflight.read_line(&mut interim).unwrap();
    inflight.read_line(&mut interim).unwrap();
    assert_eq!(interim, "HTTP/1.1 100 Continue\r\n\r\n");

    let mut stdin = process.child.stdin.take().unwrap();
    stdin.write_all(b"shutdown\n").unwrap();
    wait_for_listener_closed(address);
    assert!(
        process.child.try_wait().unwrap().is_none(),
        "engine should still be draining the admitted request"
    );
    assert_profile_locks(cwd.path(), true);
    // Completing the malformed body yields the admitted request's normal rejection
    // and closes the HTTP connection, as checked by the reply reader reaching EOF.
    inflight.get_mut().write_all(b"[").unwrap();
    assert_eq!(read_reply(&mut inflight).status, 400);
    assert!(process.expect_exit().success());
    assert_profile_locks(cwd.path(), false);
}

#[tokio::test]
async fn an_admitted_http_body_past_the_shutdown_deadline_reports_failed_exit() {
    let fixture = p0_fault_support::Fixture::seed().await;
    let directory = fixture.directory.path();
    let mut process = Process::spawn(&mut no_file_command(directory));
    let address = process.address();
    wait_for_ready(address);

    let mut inflight = BufReader::new(connect(address, HTTP_BUDGET));
    write!(
        inflight.get_mut(),
        "POST /sessions/create HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: 1\r\nExpect: 100-continue\r\nAuthorization: Bearer {}\r\n\r\n",
        fixture.token,
    )
    .unwrap();
    let mut interim = String::new();
    inflight.read_line(&mut interim).unwrap();
    inflight.read_line(&mut interim).unwrap();
    assert_eq!(interim, "HTTP/1.1 100 Continue\r\n\r\n");

    let mut stdin = process.child.stdin.take().unwrap();
    stdin.write_all(b"shutdown\n").unwrap();
    wait_for_listener_closed(address);
    assert_profile_locks(directory, true);
    // Keep the body incomplete until the server's actual deadline.
    process.expect_failed_exit("HTTP shutdown incomplete");
    assert_profile_locks(directory, false);
}

#[cfg(unix)]
#[path = "process/posix_signal.rs"]
mod posix_signal;

#[path = "p0_fault_support/mod.rs"]
mod p0_fault_support;
// ---------------------------------------------------------------------------
// P0 terminal fault scenarios (SQLite `single`). Fixture: `p0_fault_support`.
// ---------------------------------------------------------------------------

/// Scenario: semantic/scenarios/p0-terminal-before-commit-takeover.md
/// Proves: C-01 C-03 C-07 T-10 S-07 R-01 L-04 L-05
///
/// Where the fault sits (strict): the gate holds `response.completed`, so the
/// model exchange has not returned, `record.rs` has not built the closing rows
/// and **no terminal transaction has begun**. This proves "the closing
/// transaction never started" plus the takeover that follows; it does **not**
/// prove "rows were written before COMMIT" (store-layer only, see
/// `engine-store/tests/run_commit.rs`). The cut is `p0_fault_support`'s model gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_kill_before_closing_commit_takeover_resumes_same_run_with_one_official_result() {
    use p0_fault_support::{
        LEASE_SECONDS, ORIGINAL_REPLY, TAKEOVER_REPLY, TERMINAL_BUDGET, agent, facts, lease, now,
        only, queued_inputs, wait,
    };

    let fixture = p0_fault_support::Fixture::seed().await;
    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY, TAKEOVER_REPLY]);
    let session = fixture.session.clone();

    // ---- 1. The original node reads the input and parks inside the model call.
    //         Nothing of the closing has been written yet.
    let original = fixture.start(&model);
    original.submit("p0-first");
    assert_eq!(original.wait_first_model_call(), ORIGINAL_REPLY);
    let (run_id, initial_run_item) = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let run_id = p0_fault_support::started_run(&facts);
        assert_eq!(
            only(&facts, "run.started").unwrap().run_id.as_deref(),
            Some(run_id.as_str())
        );
        assert!(
            only(&facts, "run.ended").is_err(),
            "no terminal fact may exist while the model reply is held"
        );
        assert!(
            only(&facts, "model.call").is_err(),
            "the model exchange has not returned: no closing batch has begun"
        );
        assert_eq!(queued_inputs(&db, &session), 0, "the input left the queue");
        assert_eq!(agent(&db, &session).0, "running");
        let (holder, _, expires_at) =
            lease(&db, &session).expect("the original node holds the lease");
        assert!(expires_at > now(&db), "original lease is live: {holder}");
        let live = original.session_timeline();
        assert_eq!(live["snapshot"]["activity"], "running");
        let agent = &live["snapshot"]["agents"][0];
        assert_eq!(agent["run_id"], run_id.as_str());
        assert_eq!(agent["status"], "running");
        let run_item = p0_run_item(&live, &run_id).clone();
        (run_id, run_item)
    };

    // ---- 2. Force the exit. The committed lease row keeps the dead node's
    //         credentials; the Run is still open and not in a terminal state.
    let (old_holder, old_token, old_expiry) = {
        let db = fixture.inspect();
        lease(&db, &session).expect("lease row before the kill")
    };
    let killed_at = now(&fixture.inspect());
    original.kill();
    model.wait_cancelled(0);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert!(
            only(&facts, "run.ended").is_err(),
            "a kill must not write a terminal fact"
        );
        assert!(
            only(&facts, "model.call").is_err(),
            "a kill must not commit the held reply"
        );
        assert_eq!(
            only(&facts, "run.started").unwrap().run_id.as_deref(),
            Some(run_id.as_str())
        );
        let (holder, token, _) =
            lease(&db, &session).expect("the committed lease outlives the crashed node");
        assert_eq!(
            (holder.as_str(), token.as_str()),
            (old_holder.as_str(), old_token.as_str())
        );
        assert_eq!(
            agent(&db, &session).0,
            "running",
            "a crash is not a terminal outcome"
        );
        assert_eq!(queued_inputs(&db, &session), 0);
    }

    // ---- 3. Same database file, new process. Startup recovery
    //         (`engine-server/src/recovery.rs` `fence` → `revoke_page`)
    //         replaces every lease held by another node: new token, holder =
    //         this node, expiry = now. Readiness requires `checks.recovery`, so
    //         that has happened once `start` returns.
    //
    //         Readiness proves recovery finished. The model gate separately
    //         proves that the patrol granted a lease and resumed this Run.
    let takeover = fixture.start(&model);
    {
        let db = fixture.inspect();
        assert!(
            lease(&db, &session).is_none_or(|(_, token, _)| token != old_token),
            "readiness requires revoking the original credential"
        );
    }

    // ---- 4. The scheduler's own patrol claims the expired lease and resumes
    //         the *same* Run: a second model exchange for the takeover, still
    //         one `run.started`, the input is not re-read.
    wait("the takeover's model exchange", TERMINAL_BUDGET, || {
        (model.calls() >= 2).then_some(())
    });
    assert_eq!(model.reply_of(1), TAKEOVER_REPLY);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(
            only(&facts, "run.started")
                .expect("still exactly one start")
                .run_id
                .as_deref(),
            Some(run_id.as_str())
        );
        assert!(
            only(&facts, "run.ended").is_err(),
            "not ended before the takeover's reply"
        );
        assert_eq!(
            queued_inputs(&db, &session),
            0,
            "the input is not queued again"
        );
        let (holder, token, expires_at) = lease(&db, &session).expect("the takeover holds a lease");
        assert!(
            expires_at > now(&db),
            "the takeover holds a live lease: {holder}"
        );
        assert_ne!(
            holder, old_holder,
            "the fresh lease belongs to the new node"
        );
        assert_ne!(token, old_token, "the takeover has a fresh credential");
        let granted_at = expires_at - LEASE_SECONDS;
        assert!(
            granted_at >= killed_at,
            "the takeover lease must be granted after the kill: \
             granted_at={granted_at} killed_at={killed_at} old_expiry={old_expiry}"
        );
    }

    // ---- 5. Release the takeover's reply. It alone becomes the official result:
    //         the Run ends exactly once, the lease is released, the agent is idle.
    model.complete(1);
    model.wait_released(1);
    wait("the resumed Run to end", TERMINAL_BUDGET, || {
        only(&facts(&fixture.inspect(), &session), "run.ended")
            .ok()
            .map(|_| ())
    });
    let official_run = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let started = only(&facts, "run.started").expect("exactly one start");
        let ending = only(&facts, "run.ended").expect("exactly one official ending");
        let calls = facts
            .iter()
            .filter(|fact| fact.kind == "model.call")
            .collect::<Vec<_>>();
        assert_eq!(
            calls.len(),
            1,
            "only the takeover's reply became a model.call"
        );
        assert_eq!(
            calls[0].content["message"]["content"], TAKEOVER_REPLY,
            "the original node's held reply is not an official entry"
        );
        assert!(
            !facts
                .iter()
                .any(|fact| fact.content.to_string().contains(ORIGINAL_REPLY)),
            "no durable fact carries the abandoned reply"
        );
        assert_eq!(ending.content["outcome"], "completed");
        assert_eq!(ending.content["stop_reason"]["kind"], "model_completed");
        for fact in [started, ending].into_iter().chain(calls) {
            assert_eq!(fact.run_id.as_deref(), Some(run_id.as_str()));
        }
        let (status, last_outcome, active) = agent(&db, &session);
        assert_eq!(
            (status.as_str(), last_outcome.as_deref()),
            ("idle", Some("completed"))
        );
        assert_eq!(active.as_deref(), Some(run_id.as_str()));
        assert!(
            lease(&db, &session).is_none(),
            "the lease is released with the ending"
        );
        started.run_id.clone().unwrap()
    };

    // ---- 6. Independent read surface agrees: the same Run, one official result.
    let timeline = takeover.session_timeline();
    let completed = assert_p0_completed_timeline(&timeline, &official_run, TAKEOVER_REPLY);
    assert_eq!(completed["item_id"], initial_run_item["item_id"]);
    assert!(completed["rev"].as_u64().unwrap() > initial_run_item["rev"].as_u64().unwrap());
    assert_eq!(
        model.calls(),
        2,
        "exactly two model exchanges: original + takeover"
    );
    takeover.process.stop();
}

/// Scenario: semantic/scenarios/p0-terminal-after-commit-notification-loss.md
/// Proves: C-01 C-02 C-03 T-10 S-07 L-05 MB-02
///
/// The closing transaction has committed (`run.ended` is durable) and the node
/// dies before any observer could consume the notification. Equivalent
/// reproduction: the notification only ever lived in the dead process's memory
/// and the new process does not replay it. The product reads the official result
/// from the durable view alone. The cut is `p0_fault_support`'s `before-publish`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_kill_after_closing_commit_loses_the_notification_but_the_result_is_unique() {
    use p0_fault_support::{ORIGINAL_REPLY, TERMINAL_BUDGET, agent, facts, lease, only, wait};

    let fixture = p0_fault_support::Fixture::seed().await;
    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY]);
    let session = fixture.session.clone();

    let node = fixture.start(&model);
    node.submit("p0-committed");
    assert_eq!(node.wait_first_model_call(), ORIGINAL_REPLY);

    // Confirm the closing commit landed, then kill before anything observed it.
    model.complete(0);
    model.wait_released(0);
    wait("the closing commit", TERMINAL_BUDGET, || {
        only(&facts(&fixture.inspect(), &session), "run.ended")
            .ok()
            .map(|_| ())
    });
    node.kill();
    let (official_run, ending_content) = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let ending = only(&facts, "run.ended").expect("one ending");
        (ending.run_id.clone().unwrap(), ending.content.clone())
    };

    // Same file, new process. Nothing re-runs the model and nothing re-ends.
    let replacement = fixture.start(&model);
    let timeline = replacement.session_timeline();
    assert_p0_completed_timeline(&timeline, &official_run, ORIGINAL_REPLY);
    assert_eq!(model.calls(), 1, "a committed ending is never re-executed");
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(
            only(&facts, "run.ended")
                .expect("still exactly one ending")
                .content,
            ending_content
        );
        assert_eq!(
            only(&facts, "run.started")
                .expect("still exactly one start")
                .run_id
                .as_deref(),
            Some(official_run.as_str())
        );
        assert!(lease(&db, &session).is_none(), "the lease stays released");
        let (status, last_outcome, _) = agent(&db, &session);
        assert_eq!(
            (status.as_str(), last_outcome.as_deref()),
            ("idle", Some("completed"))
        );
    }
    // Repeated reads stay identical: no duplicate result, no second ending.
    for _ in 0..3 {
        assert_eq!(replacement.session_timeline(), timeline);
    }
    assert_eq!(model.calls(), 1, "reads never trigger a model call");
    replacement.process.stop();
}

fn p0_run_item<'a>(timeline: &'a Value, run_id: &str) -> &'a Value {
    let mut runs = timeline["items"]
        .as_array()
        .expect("timeline items")
        .iter()
        .filter(|item| item["kind"] == "run");
    let run = runs.next().expect("one Run item");
    assert!(runs.next().is_none(), "only one Run item");
    assert_eq!(run["run_id"], run_id);
    run
}

fn assert_p0_completed_timeline<'a>(timeline: &'a Value, run_id: &str, reply: &str) -> &'a Value {
    let snapshot = &timeline["snapshot"];
    assert_eq!(snapshot["activity"], "idle");
    let agent = &snapshot["agents"][0];
    assert_eq!(agent["status"], "idle");
    assert_eq!(agent["last_completed"]["run_id"], run_id);
    assert_eq!(agent["last_completed"]["outcome"], "completed");
    let run = p0_run_item(timeline, run_id);
    assert_eq!(run["outcome"], "completed");
    let mut replies = timeline["items"]
        .as_array()
        .expect("timeline items")
        .iter()
        .filter(|item| item["kind"] == "assistant_message");
    let answer = replies.next().expect("one official answer");
    assert_eq!(answer["run_id"], run_id);
    assert_eq!(answer["text"], reply);
    assert!(replies.next().is_none(), "only one official answer");
    run
}

// @scenario database-offline-upgrade@68d356cab11cefa7
#[test]
fn database_upgrade_is_offline_explicit_and_fails_closed() {
    let cwd = tempdir().unwrap();
    let path = cwd.path().join("engine.db");
    let db = |action: &str| command(cwd.path()).args(["db", action, "--sqlite", "engine.db"]).output().unwrap();
    assert!(db("upgrade").status.success());
    assert!(!path.exists());
    let mut running = Process::spawn(&mut no_file_command(cwd.path()));
    wait_for_ready(running.address());
    assert!(!db("upgrade").status.success());
    running.stop();
    let status = db("status");
    assert!(status.status.success());
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&status.stdout).unwrap(),
        serde_json::json!({"current":3,"target":3}));
    let bytes = fs::read(&path).unwrap();
    assert!(db("upgrade").status.success());
    assert_eq!(fs::read(&path).unwrap(), bytes);
    Connection::open(&path).unwrap().pragma_update(None, "user_version", 40).unwrap();
    let bytes = fs::read(&path).unwrap();
    assert!(!db("upgrade").status.success());
    Process::spawn(&mut no_file_command(cwd.path())).expect_startup_failure("Engine failed: cannot initialize SQLite store: SQLite schema version mismatch (found 40, expected 3). Use a compatible engine or back up and upgrade the database.");
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
